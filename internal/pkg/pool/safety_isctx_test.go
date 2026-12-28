package pool

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func TestPoolIsTaskContextNilAndOrdinary(t *testing.T) {
	var nilPool *Pool
	if nilPool.IsTaskContext(context.Background()) {
		t.Fatal("nil Pool IsTaskContext(Background) = true")
	}
	if nilPool.IsTaskContext(nil) { //nolint:staticcheck
		t.Fatal("nil Pool IsTaskContext(nil) = true")
	}

	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	if p.IsTaskContext(nil) { //nolint:staticcheck
		t.Fatal("IsTaskContext(nil) = true")
	}
	if p.IsTaskContext(context.Background()) {
		t.Fatal("IsTaskContext(Background) = true")
	}
	withCancelBase, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	derived, cancel := context.WithTimeout(
		context.WithValue(withCancelBase, guardTestKey{}, "x"),
		time.Minute,
	)
	defer cancel()
	if p.IsTaskContext(derived) {
		t.Fatal("IsTaskContext(ordinary derived ctx) = true")
	}
	if st := p.Stats(); st.Active != 0 || st.Waiting != 0 || st.RetryWaiting != 0 || st.Closed {
		t.Fatalf("Stats() after ordinary IsTaskContext = %+v", st)
	}
}

func TestPoolIsTaskContextActiveDerivedAndLifecycle(t *testing.T) {
	var nilPool *Pool
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	other, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer other.ReleaseTimeoutContext(context.Background(), time.Second)

	escaped := make(chan context.Context, 1)
	taskDone := make(chan error, 1)
	started := make(chan struct{})
	unblockTask := make(chan struct{})
	childDone := make(chan error, 1)
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		escaped <- ctx
		if !p.IsTaskContext(ctx) {
			taskDone <- errors.New("root guarded ctx not recognized")
			return
		}
		if nilPool.IsTaskContext(ctx) {
			taskDone <- errors.New("nil Pool recognized guarded ctx")
			return
		}
		if other.IsTaskContext(ctx) {
			taskDone <- errors.New("cross-pool recognized guarded ctx")
			return
		}
		withValue := context.WithValue(ctx, guardTestKey{}, "derived")
		withCancel, cancel := context.WithCancel(withValue)
		withTimeout, cancelTimeout := context.WithTimeout(withCancel, time.Minute)
		defer cancelTimeout()
		defer cancel()
		for name, dc := range map[string]context.Context{
			"WithValue":   withValue,
			"WithCancel":  withCancel,
			"WithTimeout": withTimeout,
		} {
			if !p.IsTaskContext(dc) {
				taskDone <- errors.New(name + " derived ctx not recognized")
				return
			}
			if dc.Value(guardTestKey{}) != "derived" {
				taskDone <- errors.New(name + " derived value not preserved")
				return
			}
			if err := p.ReleaseContext(dc); !errors.Is(err, ErrReleaseFromTask) {
				taskDone <- err
				return
			}
			if err := p.ReleaseTimeoutContext(dc, time.Millisecond); !errors.Is(err, ErrReleaseFromTask) {
				taskDone <- err
				return
			}
			if err := p.TuneContext(dc, 3); !errors.Is(err, ErrTuneFromTask) {
				taskDone <- err
				return
			}
		}
		// 子协程在任务仍活跃期间继承 ctx 会被识别，与 ReleaseContext 语义一致。
		go func() {
			if !p.IsTaskContext(ctx) || !p.IsTaskContext(withTimeout) {
				childDone <- errors.New("child goroutine ctx not recognized while active")
				return
			}
			if other.IsTaskContext(ctx) {
				childDone <- errors.New("child goroutine cross-pool recognized")
				return
			}
			childDone <- nil
		}()
		// 纯查询不修改池状态。
		st := p.Stats()
		if st.Active != 1 || st.Waiting != 0 || st.RetryWaiting != 0 || st.Closed {
			taskDone <- errors.New("IsTaskContext mutated pool state")
			return
		}
		if p.Cap() != 2 || p.IsClosed() {
			taskDone <- errors.New("IsTaskContext changed lifecycle state")
			return
		}
		close(started)
		<-unblockTask
		taskDone <- nil
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "guarded task started")
	if err := waitErrChan(t, childDone, time.Second, "child goroutine IsTaskContext"); err != nil {
		t.Fatal(err)
	}
	root := <-escaped
	if !p.IsTaskContext(root) {
		t.Fatal("external IsTaskContext(root) = false while task active")
	}
	derived := context.WithValue(root, guardTestKey{}, "external-derived")
	if !p.IsTaskContext(derived) {
		t.Fatal("external IsTaskContext(derived) = false while task active")
	}
	close(unblockTask)
	if err := waitErrChan(t, taskDone, time.Second, "guarded task result"); err != nil {
		t.Fatal(err)
	}
	waitState(t, p, time.Second, "guarded task released", func() bool { return p.Active() == 0 })
	if p.IsTaskContext(root) || p.IsTaskContext(derived) {
		t.Fatal("escaped ctx recognized after task return")
	}
	// 逃逸 ctx 按普通外部调用处理。
	if err := p.TuneContext(derived, 4); err != nil {
		t.Fatalf("external TuneContext(escaped) error = %v", err)
	}
	if p.Cap() != 4 {
		t.Fatalf("Cap() = %d after external TuneContext, want 4", p.Cap())
	}
	if err := p.ReleaseTimeoutContext(root, time.Second); err != nil {
		t.Fatalf("external ReleaseTimeoutContext(escaped) error = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after external ReleaseTimeoutContext")
	}
}

func TestPoolIsTaskContextDerivedCancelWhileRunning(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	unblock := make(chan struct{})
	escaped := make(chan context.Context, 1)
	if err := p.SubmitGuarded(ctx, func(taskCtx context.Context) {
		escaped <- taskCtx
		close(started)
		<-unblock
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "task started")
	esc := <-escaped
	derived := context.WithValue(esc, guardTestKey{}, "v")
	cancel()
	if !p.IsTaskContext(esc) || !p.IsTaskContext(derived) {
		t.Fatal("cancelled running guarded ctx not recognized")
	}
	close(unblock)
	waitState(t, p, time.Second, "cancelled task released", func() bool { return p.Active() == 0 })
	if p.IsTaskContext(esc) || p.IsTaskContext(derived) {
		t.Fatal("escaped ctx recognized after cancelled task returned")
	}
}

func TestPoolIsTaskContextPanicAndSkipAndSubmitFailure(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	escaped := make(chan context.Context, 1)
	started := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		escaped <- ctx
		close(started)
		panic("isctx boom")
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "panic task started")
	waitState(t, p, time.Second, "panic task released", func() bool { return p.Active() == 0 })
	if p.IsTaskContext(<-escaped) {
		t.Fatal("escaped ctx recognized after panic")
	}

	// RunGuarded：活跃期 true，panic 后逃逸 false。
	runCtxCh := make(chan context.Context, 1)
	if err := p.RunGuarded(context.Background(), func(ctx context.Context) error {
		if !p.IsTaskContext(ctx) {
			return errors.New("RunGuarded ctx not recognized while active")
		}
		runCtxCh <- ctx
		panic("run isctx boom")
	}); !errors.Is(err, ErrTaskPanicked) {
		t.Fatalf("RunGuarded(panic) error = %v, want ErrTaskPanicked", err)
	}
	if p.IsTaskContext(<-runCtxCh) {
		t.Fatal("escaped RunGuarded ctx recognized after panic")
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}

	// 取消跳过：任务不执行且不泄漏 active/令牌。
	pSkip, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	custom := &cancelAfterFirstCheck{Context: context.Background()}
	var ran bool
	if err := pSkip.SubmitGuarded(custom, func(context.Context) { ran = true }); err != nil {
		t.Fatalf("SubmitGuarded(skip) error = %v", err)
	}
	waitState(t, pSkip, time.Second, "skip task released", func() bool { return pSkip.Active() == 0 })
	if ran {
		t.Fatal("skipped guarded task ran")
	}
	if pSkip.IsTaskContext(custom) {
		t.Fatal("skipped parent ctx recognized")
	}
	if err := pSkip.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}

	// 提交失败：不激活令牌、不泄漏计数。
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	pFail, err := newWithDeps(Options{Size: 1, Nonblocking: true, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := pFail.SubmitGuarded(context.Background(), func(context.Context) {
		t.Fatal("rejected guarded task ran")
	}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("SubmitGuarded(reject) error = %v, want ErrPoolOverload", err)
	}
	if pFail.IsTaskContext(context.Background()) {
		t.Fatal("ctx recognized after submit failure")
	}
	if st := pFail.Stats(); st.Active != 0 || st.Waiting != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after rejected submit = %+v", st)
	}
	pFail.ReleaseContext(context.Background())

	// 手工构造的非活跃/无效令牌均不被识别。
	pStale, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer pStale.ReleaseTimeoutContext(context.Background(), time.Second)
	inactive := &guardedContext{
		Context: context.Background(),
		guard:   &taskGuard{pool: pStale, id: 1},
	}
	if pStale.IsTaskContext(inactive) {
		t.Fatal("inactive taskGuard recognized")
	}
	zeroID := &taskGuard{pool: pStale}
	zeroID.active.Store(true)
	zeroIDCtx := &guardedContext{Context: context.Background(), guard: zeroID}
	if pStale.IsTaskContext(zeroIDCtx) {
		t.Fatal("zero-id taskGuard recognized")
	}
}

func TestPoolIsTaskContextCrossPoolAndConcurrentTasks(t *testing.T) {
	p1, err := New(Options{Size: 4, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p1.ReleaseTimeoutContext(context.Background(), time.Second)
	p2, err := New(Options{Size: 4, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p2.ReleaseTimeoutContext(context.Background(), time.Second)

	const tasks = 16
	var wg sync.WaitGroup
	errCh := make(chan error, tasks*2)
	for i := 0; i < tasks; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := p1.SubmitGuarded(context.Background(), func(ctx context.Context) {
				if !p1.IsTaskContext(ctx) {
					errCh <- errors.New("p1 did not recognize own task ctx")
				}
				if p2.IsTaskContext(ctx) {
					errCh <- errors.New("p2 recognized p1 task ctx")
				}
				if !p1.IsTaskContext(context.WithValue(ctx, guardTestKey{}, i)) {
					errCh <- errors.New("p1 did not recognize derived task ctx")
				}
			}); err != nil {
				errCh <- err
			}
		}()
		go func() {
			defer wg.Done()
			if err := p2.SubmitGuarded(context.Background(), func(ctx context.Context) {
				if !p2.IsTaskContext(ctx) {
					errCh <- errors.New("p2 did not recognize own task ctx")
				}
				if p1.IsTaskContext(ctx) {
					errCh <- errors.New("p1 recognized p2 task ctx")
				}
			}); err != nil {
				errCh <- err
			}
		}()
	}
	waitGroupTimeout(t, &wg, 10*time.Second)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent IsTaskContext error: %v", err)
	}
	waitState(t, p1, time.Second, "p1 tasks released", func() bool { return p1.Active() == 0 })
	waitState(t, p2, time.Second, "p2 tasks released", func() bool { return p2.Active() == 0 })

	// 显式并发持有两个池的活跃任务，验证外部探测互不干扰。
	ctx1Ch := make(chan context.Context, 1)
	ctx2Ch := make(chan context.Context, 1)
	release1 := make(chan struct{})
	release2 := make(chan struct{})
	started1 := make(chan struct{})
	started2 := make(chan struct{})
	res1 := make(chan error, 1)
	res2 := make(chan error, 1)
	go func() {
		res1 <- p1.SubmitGuarded(context.Background(), func(ctx context.Context) {
			ctx1Ch <- ctx
			close(started1)
			<-release1
		})
	}()
	go func() {
		res2 <- p2.SubmitGuarded(context.Background(), func(ctx context.Context) {
			ctx2Ch <- ctx
			close(started2)
			<-release2
		})
	}()
	waitChan(t, started1, time.Second, "p1 active task started")
	waitChan(t, started2, time.Second, "p2 active task started")
	ctx1 := <-ctx1Ch
	ctx2 := <-ctx2Ch
	if !p1.IsTaskContext(ctx1) || p2.IsTaskContext(ctx1) {
		t.Fatal("concurrent pool1 token mismatch")
	}
	if !p2.IsTaskContext(ctx2) || p1.IsTaskContext(ctx2) {
		t.Fatal("concurrent pool2 token mismatch")
	}
	close(release1)
	close(release2)
	if err := waitErrChan(t, res1, time.Second, "p1 submit result"); err != nil {
		t.Fatal(err)
	}
	if err := waitErrChan(t, res2, time.Second, "p2 submit result"); err != nil {
		t.Fatal(err)
	}
	waitState(t, p1, time.Second, "p1 active task released", func() bool { return p1.Active() == 0 })
	waitState(t, p2, time.Second, "p2 active task released", func() bool { return p2.Active() == 0 })
	if p1.IsTaskContext(ctx1) || p2.IsTaskContext(ctx2) {
		t.Fatal("escaped ctx recognized after concurrent tasks finished")
	}
}

func TestPoolIsTaskContextContextValueOutsideLock(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	// 外部普通 ctx 的阻塞 Value：调用期间池锁仍可获取。
	blocking := &blockingValueCtx{
		Context: context.Background(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	res := make(chan bool, 1)
	go func() { res <- p.IsTaskContext(blocking) }()
	waitChan(t, blocking.entered, time.Second, "blocking ctx.Value entered")
	statsRes := make(chan Stats, 1)
	go func() { statsRes <- p.Stats() }()
	select {
	case st := <-statsRes:
		if st.Active != 0 || st.Closed {
			t.Fatalf("Stats() while Value blocked = %+v", st)
		}
	case <-time.After(time.Second):
		t.Fatal("Stats() blocked while IsTaskContext Value blocked")
	}
	close(blocking.release)
	select {
	case got := <-res:
		if got {
			t.Fatal("ordinary blocking ctx recognized")
		}
	case <-time.After(time.Second):
		t.Fatal("IsTaskContext did not return after releasing Value")
	}

	// 活跃任务内的阻塞派生 ctx：Value 锁外调用且仍能解析 token。
	done := make(chan error, 1)
	started := make(chan struct{})
	unblockTask := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		blocked := &blockingValueCtx{
			Context: ctx,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		inner := make(chan bool, 1)
		go func() { inner <- p.IsTaskContext(blocked) }()
		waitChan(t, blocked.entered, time.Second, "active blocking ctx.Value entered")
		stats := make(chan Stats, 1)
		go func() { stats <- p.Stats() }()
		select {
		case st := <-stats:
			if st.Active != 1 {
				done <- errors.New("unexpected Active while Value blocked")
				return
			}
		case <-time.After(time.Second):
			done <- errors.New("Stats() blocked while active Value blocked")
			return
		}
		close(blocked.release)
		select {
		case got := <-inner:
			if !got {
				done <- errors.New("active blocking ctx not recognized")
				return
			}
		case <-time.After(time.Second):
			done <- errors.New("IsTaskContext did not return after active release")
			return
		}
		close(started)
		<-unblockTask
		done <- nil
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "active blocking task checked")
	close(unblockTask)
	if err := waitErrChan(t, done, time.Second, "active blocking task result"); err != nil {
		t.Fatal(err)
	}
	waitState(t, p, time.Second, "blocking task released", func() bool { return p.Active() == 0 })
}
