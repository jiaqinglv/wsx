package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

type guardTestKey struct{}
type guardTestOtherKey struct{}

// blockingValueCtx 首次调用 Value 时阻塞，用于验证 checked API 在 p.mu
// 之外读取 Context。
type blockingValueCtx struct {
	context.Context
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingValueCtx) Value(key any) any {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
	})
	return c.Context.Value(key)
}

func TestPoolSubmitGuardedValidationAndContextSemantics(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	if err := p.SubmitGuarded(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("SubmitGuarded(nil task) error = %v, want ErrNilTask", err)
	}
	if err := p.SubmitGuarded(nil, nil); !errors.Is(err, ErrNilTask) { //nolint:staticcheck
		t.Fatalf("SubmitGuarded(nil ctx, nil task) error = %v, want ErrNilTask", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	var ran atomic.Bool
	if err := p.SubmitGuarded(canceled, func(context.Context) { ran.Store(true) }); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitGuarded(canceled) error = %v, want context.Canceled", err)
	}
	if ran.Load() {
		t.Fatal("task ran with pre-canceled context")
	}

	// nil ctx 归一化为 Background，任务仍收到非 nil guarded ctx。
	gotNilCtx := make(chan context.Context, 1)
	if err := p.SubmitGuarded(nil, func(ctx context.Context) { //nolint:staticcheck
		gotNilCtx <- ctx
	}); err != nil {
		t.Fatalf("SubmitGuarded(nil ctx) error = %v", err)
	}
	select {
	case ctx := <-gotNilCtx:
		if ctx == nil || ctx.Err() != nil {
			t.Fatalf("guarded ctx from nil parent = %v err=%v", ctx, ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("SubmitGuarded(nil ctx) task did not run")
	}

	// 保留父 ctx 的 Value、Deadline、Done、Err 语义；派生 context 仍可识别令牌。
	parent, cancelParent := context.WithTimeout(
		context.WithValue(context.Background(), guardTestKey{}, "parent-value"),
		time.Minute,
	)
	defer cancelParent()
	parentDeadline, _ := parent.Deadline()

	started := make(chan struct{})
	taskRes := make(chan error, 1)
	if err := p.SubmitGuarded(parent, func(ctx context.Context) {
		if ctx.Value(guardTestKey{}) != "parent-value" {
			taskRes <- errors.New("parent value not preserved")
			return
		}
		if ctx.Value(guardTestOtherKey{}) != nil {
			taskRes <- errors.New("unknown key value should be nil")
			return
		}
		dl, ok := ctx.Deadline()
		if !ok || !dl.Equal(parentDeadline) {
			taskRes <- errors.New("parent deadline not preserved")
			return
		}
		derived := context.WithValue(ctx, guardTestOtherKey{}, "child-value")
		if derived.Value(guardTestOtherKey{}) != "child-value" {
			taskRes <- errors.New("derived value not preserved")
			return
		}
		if err := p.TuneContext(derived, 3); !errors.Is(err, ErrTuneFromTask) {
			taskRes <- err
			return
		}
		close(started)
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.Canceled) {
			taskRes <- ctx.Err()
			return
		}
		taskRes <- nil
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "guarded task started")
	cancelParent()
	if err := waitErrChan(t, taskRes, time.Second, "guarded task result"); err != nil {
		t.Fatalf("guarded task error = %v", err)
	}
	waitState(t, p, time.Second, "guarded task released", func() bool { return p.Active() == 0 })
}

func TestPoolTaskGuardLifecycleAndSelfCalls(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	escaped := make(chan context.Context, 1)
	guardCh := make(chan *taskGuard, 1)
	taskDone := make(chan error, 1)
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		gc, ok := ctx.(*guardedContext)
		if !ok || gc.guard == nil {
			taskDone <- errors.New("task ctx is not guarded")
			return
		}
		g := gc.guard
		if g.pool != p || g.id == 0 || !g.active.Load() || !g.activeFor(p) {
			taskDone <- errors.New("guard not active or malformed")
			return
		}
		if g.activeFor(nil) {
			taskDone <- errors.New("guard activeFor(nil) = true")
			return
		}
		escaped <- ctx
		guardCh <- g

		if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
			taskDone <- err
			return
		}
		if err := p.ReleaseTimeoutContext(ctx, time.Millisecond); !errors.Is(err, ErrReleaseFromTask) {
			taskDone <- err
			return
		}
		if err := p.TuneContext(ctx, 4); !errors.Is(err, ErrTuneFromTask) {
			taskDone <- err
			return
		}
		// 子协程继承 active token 时同样被识别并拒绝，不误伤当前任务槽位。
		childRes := make(chan error, 1)
		go func() {
			if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
				childRes <- err
				return
			}
			if err := p.TuneContext(ctx, 4); !errors.Is(err, ErrTuneFromTask) {
				childRes <- err
				return
			}
			childRes <- nil
		}()
		select {
		case err := <-childRes:
			if err != nil {
				taskDone <- err
				return
			}
		case <-time.After(time.Second):
			taskDone <- errors.New("child checked call blocked")
			return
		}
		if st := p.Stats(); st.Active != 1 || st.Waiting != 0 || st.RetryWaiting != 0 || st.Closed {
			taskDone <- errors.New("unexpected stats during self-call rejection")
			return
		}
		if p.Cap() != 2 {
			taskDone <- errors.New("rejected TuneContext changed Cap")
			return
		}
		taskDone <- nil
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	if err := waitErrChan(t, taskDone, time.Second, "self-call task"); err != nil {
		t.Fatalf("self-call task error = %v", err)
	}
	waitState(t, p, time.Second, "self-call task released", func() bool { return p.Active() == 0 })
	g := <-guardCh
	if g.active.Load() || g.activeFor(p) {
		t.Fatal("guard remained active after task returned")
	}
	if p.IsClosed() {
		t.Fatal("pool closed despite rejected self-call")
	}

	// 逃逸 context 在任务完成后按普通外部调用处理。
	escapedCtx := <-escaped
	if err := p.TuneContext(escapedCtx, 4); err != nil {
		t.Fatalf("escaped TuneContext() error = %v", err)
	}
	if p.Cap() != 4 {
		t.Fatalf("Cap() after escaped TuneContext = %d, want 4", p.Cap())
	}
	if err := p.ReleaseTimeoutContext(escapedCtx, time.Second); err != nil {
		t.Fatalf("escaped ReleaseTimeoutContext() error = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after escaped ReleaseTimeoutContext")
	}

	// 另一次提交必须获得不同 id 的新令牌，前一个过期令牌不影响后续任务。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	var ids [2]uint64
	for i := range ids {
		got := make(chan *taskGuard, 1)
		done := make(chan struct{})
		if err := p2.SubmitGuarded(context.Background(), func(ctx context.Context) {
			g := ctx.(*guardedContext).guard
			got <- g
			close(done)
		}); err != nil {
			t.Fatalf("SubmitGuarded() #%d error = %v", i, err)
		}
		waitChan(t, done, time.Second, "guarded task done")
		waitState(t, p2, time.Second, "guarded task released", func() bool { return p2.Active() == 0 })
		g := <-got
		if g.active.Load() {
			t.Fatalf("guard #%d active after task done", i)
		}
		ids[i] = g.id
	}
	if ids[0] == ids[1] {
		t.Fatalf("task guard ids reused: %d", ids[0])
	}
	if err := p2.ReleaseContext(escapedCtx); err != nil {
		t.Fatalf("cross-pool ReleaseContext() error = %v", err)
	}
	if !p2.IsClosed() {
		t.Fatal("p2 not closed after cross-pool ReleaseContext")
	}
}

func TestPoolSubmitGuardedPanicAndSkipCleanup(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	escaped := make(chan context.Context, 1)
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		escaped <- ctx
		close(started)
		panic("guarded boom")
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	waitChan(t, started, time.Second, "panic task started")
	waitState(t, p, time.Second, "panic task released", func() bool {
		return p.Active() == 0 && p.Waiting() == 0 && p.RetryWaiting() == 0
	})
	ctx := <-escaped
	if p.TuneContext(ctx, 2) != nil {
		t.Fatal("escaped TuneContext after panic should be ordinary external call")
	}
	if p.Cap() != 2 {
		t.Fatalf("Cap() = %d after external TuneContext, want 2", p.Cap())
	}
	if err := p.ReleaseContext(ctx); err != nil {
		t.Fatalf("escaped ReleaseContext after panic error = %v", err)
	}

	// 任务开始前 ctx 已取消：任务被跳过，令牌不激活、active 不泄漏。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	custom := &cancelAfterFirstCheck{Context: context.Background()}
	var called atomic.Bool
	if err := p2.SubmitGuarded(custom, func(context.Context) { called.Store(true) }); err != nil {
		t.Fatalf("SubmitGuarded(skip ctx) error = %v", err)
	}
	if err := p2.ReleaseTimeoutContext(nil, time.Second); err != nil { //nolint:staticcheck
		t.Fatalf("ReleaseTimeoutContext after skip error = %v", err)
	}
	if called.Load() {
		t.Fatal("skipped guarded task ran")
	}
	if st := p2.Stats(); st.Active != 0 || st.Waiting != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after skip = %+v", st)
	}
}

func TestPoolSubmitGuardedAdmissionCancelAndSubmitError(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	blockerStarted := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(blockerStarted)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-blockerStarted

	ctx, cancel := context.WithCancel(context.Background())
	var ran atomic.Bool
	res := make(chan error, 1)
	go func() {
		res <- p.SubmitGuarded(ctx, func(context.Context) { ran.Store(true) })
	}()
	waitState(t, p, time.Second, "guarded admit waiter", func() bool { return p.Waiting() == 1 })
	cancel()
	if err := waitErrChan(t, res, time.Second, "guarded admission cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitGuarded(canceled in admission) error = %v", err)
	}
	select {
	case <-blockerStarted:
	default:
	}
	if ran.Load() {
		t.Fatal("canceled guarded task ran")
	}
	if p.Active() != 1 || p.Waiting() != 0 {
		t.Fatalf("Active/Waiting = %d/%d, want 1/0", p.Active(), p.Waiting())
	}
	close(unblock)
	waitState(t, p, time.Second, "blocker released", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}

	// 提交失败（底层过载拒绝）不激活令牌，不泄漏 active/等待计数。
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p2, err := newWithDeps(Options{Size: 1, Nonblocking: true, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {
		t.Error("rejected guarded task ran")
	}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("SubmitGuarded(overload) error = %v, want ErrPoolOverload", err)
	}
	if err := p2.RunGuarded(context.Background(), func(context.Context) error {
		t.Error("rejected guarded Run task ran")
		return nil
	}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("RunGuarded(overload) error = %v, want ErrPoolOverload", err)
	}
	if st := p2.Stats(); st.Active != 0 || st.Waiting != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after rejected guarded submits = %+v", st)
	}
	p2.ReleaseContext(context.Background())

	// 已关闭池提交失败。
	p3, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p3.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := p3.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("SubmitGuarded(closed) error = %v, want ErrPoolClosed", err)
	}
	if err := p3.RunGuarded(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("RunGuarded(closed) error = %v, want ErrPoolClosed", err)
	}
}

func TestPoolRunGuarded(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	if err := p.RunGuarded(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("RunGuarded(nil task) error = %v, want ErrNilTask", err)
	}
	if err := p.RunGuarded(nil, nil); !errors.Is(err, ErrNilTask) { //nolint:staticcheck
		t.Fatalf("RunGuarded(nil ctx, nil task) error = %v, want ErrNilTask", err)
	}

	if err := p.RunGuarded(nil, func(ctx context.Context) error { //nolint:staticcheck
		if ctx == nil || ctx.Value(guardTestKey{}) != nil {
			return errors.New("nil ctx guarded Run context malformed")
		}
		return nil
	}); err != nil {
		t.Fatalf("RunGuarded(nil ctx) error = %v", err)
	}

	parent, cancel := context.WithCancel(context.WithValue(context.Background(), guardTestKey{}, "v"))
	defer cancel()
	canceled, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()
	if err := p.RunGuarded(canceled, func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunGuarded(canceled) error = %v, want context.Canceled", err)
	}

	// 正常返回错误、保留父 value、任务内自调用被拒绝。
	taskErr := errors.New("guarded run failed")
	var captured *taskGuard
	gotCtx := make(chan context.Context, 1)
	err = p.RunGuarded(parent, func(ctx context.Context) error {
		gc := ctx.(*guardedContext)
		captured = gc.guard
		gotCtx <- ctx
		if ctx.Value(guardTestKey{}) != "v" {
			return errors.New("value missing")
		}
		if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
			return err
		}
		if err := p.ReleaseTimeoutContext(ctx, time.Millisecond); !errors.Is(err, ErrReleaseFromTask) {
			return err
		}
		if err := p.TuneContext(ctx, 2); !errors.Is(err, ErrTuneFromTask) {
			return err
		}
		return taskErr
	})
	if !errors.Is(err, taskErr) {
		t.Fatalf("RunGuarded() error = %v, want %v", err, taskErr)
	}
	if captured == nil || captured.active.Load() {
		t.Fatal("RunGuarded token still active after return")
	}
	escapedCtx := <-gotCtx

	// 任务 panic 返回 ErrTaskPanicked，且令牌在结果返回前已清理。
	var panicGuard *taskGuard
	err = p.RunGuarded(context.Background(), func(ctx context.Context) error {
		panicGuard = ctx.(*guardedContext).guard
		panic("run guarded boom")
	})
	if !errors.Is(err, ErrTaskPanicked) {
		t.Fatalf("RunGuarded(panic) error = %v, want ErrTaskPanicked", err)
	}
	if panicGuard == nil || panicGuard.active.Load() {
		t.Fatal("RunGuarded panic token still active after return")
	}
	if err := p.ReleaseContext(escapedCtx); err != nil {
		t.Fatalf("external ReleaseContext(escaped) error = %v", err)
	}

	// 任务开始前 ctx 取消跳过：不激活令牌并返回取消错误。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	custom := &cancelAfterFirstCheck{Context: context.Background()}
	var called atomic.Bool
	err = p2.RunGuarded(custom, func(context.Context) error {
		called.Store(true)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunGuarded(skip) error = %v, want context.Canceled", err)
	}
	if called.Load() {
		t.Fatal("skipped RunGuarded task ran")
	}
	waitState(t, p2, time.Second, "skipped RunGuarded released", func() bool { return p2.Active() == 0 })
	_ = p2.ReleaseTimeoutContext(context.Background(), time.Second)

	// 运行中取消：RunGuarded 立即返回 ctx.Err，任务完成后令牌清理。
	p3, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	started := make(chan struct{})
	unblock := make(chan struct{})
	var runningGuard *taskGuard
	runDone := make(chan error, 1)
	go func() {
		runDone <- p3.RunGuarded(runCtx, func(ctx context.Context) error {
			runningGuard = ctx.(*guardedContext).guard
			close(started)
			<-unblock
			return nil
		})
	}()
	waitChan(t, started, time.Second, "RunGuarded task started")
	cancelRun()
	if err := waitErrChan(t, runDone, time.Second, "RunGuarded running cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunGuarded(running canceled) error = %v", err)
	}
	if runningGuard == nil || !runningGuard.active.Load() {
		t.Fatal("guard unexpectedly inactive before task returned")
	}
	close(unblock)
	waitState(t, p3, time.Second, "RunGuarded canceled task released", func() bool { return p3.Active() == 0 })
	if runningGuard.active.Load() {
		t.Fatal("guard remained active after canceled task finished")
	}
	if err := p3.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeoutContext() error = %v", err)
	}
}

func TestPoolReleaseContextChecked(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finished := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
		close(finished)
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	res := make(chan error, 1)
	go func() { res <- p.ReleaseContext(context.Background()) }()
	waitState(t, p, time.Second, "ReleaseContext closing", func() bool { return p.IsClosed() })
	select {
	case err := <-res:
		t.Fatalf("ReleaseContext returned early: %v", err)
	default:
	}
	close(unblock)
	if err := waitErrChan(t, res, time.Second, "ReleaseContext result"); err != nil {
		t.Fatalf("ReleaseContext() error = %v", err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("ReleaseContext returned before task finished")
	}

	// 父 ctx 取消时关闭等待返回 ctx.Err，池保持关闭且可重试收敛。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started2 := make(chan struct{})
	unblock2 := make(chan struct{})
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-unblock2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	ctx, cancel := context.WithCancel(context.Background())
	res2 := make(chan error, 1)
	go func() { res2 <- p2.ReleaseContext(ctx) }()
	waitState(t, p2, time.Second, "ReleaseContext(cancel) closing", func() bool { return p2.IsClosed() })
	cancel()
	if err := waitErrChan(t, res2, time.Second, "ReleaseContext(cancel) result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReleaseContext(canceled) error = %v, want context.Canceled", err)
	}
	if p2.Active() != 1 {
		t.Fatalf("Active() = %d while canceled ReleaseContext task still running, want 1", p2.Active())
	}
	close(unblock2)
	waitState(t, p2, time.Second, "canceled ReleaseContext task released", func() bool { return p2.Active() == 0 })
	if err := p2.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("retry ReleaseContext() error = %v", err)
	}

	// nil ctx 等价于 Background。
	p3, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p3.ReleaseContext(nil); err != nil { //nolint:staticcheck
		t.Fatalf("ReleaseContext(nil) error = %v", err)
	}
	if !p3.IsClosed() {
		t.Fatal("IsClosed() = false after ReleaseContext(nil)")
	}
}

func TestPoolReleaseTimeoutContextChecked(t *testing.T) {
	// 等待任务完成后成功返回。
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	res := make(chan error, 1)
	go func() { res <- p.ReleaseTimeoutContext(context.Background(), time.Second) }()
	waitState(t, p, time.Second, "ReleaseTimeoutContext closing", func() bool { return p.IsClosed() })
	select {
	case err := <-res:
		t.Fatalf("ReleaseTimeoutContext returned early: %v", err)
	default:
	}
	close(unblock)
	if err := waitErrChan(t, res, time.Second, "ReleaseTimeoutContext result"); err != nil {
		t.Fatalf("ReleaseTimeoutContext() error = %v", err)
	}

	// 自身 timeout 到期返回 ants.ErrTimeout，关闭后可重试。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started2 := make(chan struct{})
	unblock2 := make(chan struct{})
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-unblock2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	if err := p2.ReleaseTimeoutContext(context.Background(), 20*time.Millisecond); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeoutContext(timeout) error = %v, want ErrTimeout", err)
	}
	if !p2.IsClosed() {
		t.Fatal("IsClosed() = false after timed out ReleaseTimeoutContext")
	}
	close(unblock2)
	waitState(t, p2, time.Second, "timed out task released", func() bool { return p2.Active() == 0 })
	if err := p2.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("retry ReleaseTimeoutContext() error = %v", err)
	}

	// timeout <= 0 的非阻塞语义与 nil ctx 归一化。
	p3, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started3 := make(chan struct{})
	unblock3 := make(chan struct{})
	if err := p3.SubmitGuarded(context.Background(), func(context.Context) {
		close(started3)
		<-unblock3
	}); err != nil {
		t.Fatal(err)
	}
	<-started3
	if err := p3.ReleaseTimeoutContext(nil, 0); !errors.Is(err, ants.ErrTimeout) { //nolint:staticcheck
		t.Fatalf("ReleaseTimeoutContext(nil, 0) error = %v, want ErrTimeout", err)
	}
	close(unblock3)
	waitState(t, p3, time.Second, "nonblocking closed task released", func() bool { return p3.Active() == 0 })
	if err := p3.ReleaseTimeoutContext(context.Background(), -time.Second); err != nil {
		t.Fatalf("ReleaseTimeoutContext(negative timeout) error = %v", err)
	}

	// 父 ctx 先取消时返回 ctx.Err 而非 ants.ErrTimeout。
	p4, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started4 := make(chan struct{})
	unblock4 := make(chan struct{})
	if err := p4.SubmitGuarded(context.Background(), func(context.Context) {
		close(started4)
		<-unblock4
	}); err != nil {
		t.Fatal(err)
	}
	<-started4
	ctx, cancel := context.WithCancel(context.Background())
	res4 := make(chan error, 1)
	go func() { res4 <- p4.ReleaseTimeoutContext(ctx, time.Second) }()
	waitState(t, p4, time.Second, "ReleaseTimeoutContext(parent cancel) closing", func() bool { return p4.IsClosed() })
	cancel()
	if err := waitErrChan(t, res4, time.Second, "ReleaseTimeoutContext(parent cancel) result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReleaseTimeoutContext(parent canceled) error = %v, want context.Canceled", err)
	}
	close(unblock4)
	waitState(t, p4, time.Second, "parent canceled task released", func() bool { return p4.Active() == 0 })
	if err := p4.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("retry after parent cancel error = %v", err)
	}
}

func TestPoolTuneContextExternalAndCrossPool(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.TuneContext(nil, 5); err != nil { //nolint:staticcheck
		t.Fatalf("TuneContext(nil) error = %v", err)
	}
	if p.Cap() != 5 {
		t.Fatalf("Cap() = %d, want 5", p.Cap())
	}
	if err := p.TuneContext(context.Background(), 0); err != nil {
		t.Fatalf("TuneContext(invalid size) error = %v", err)
	}
	if p.Cap() != 5 {
		t.Fatalf("Cap() = %d after invalid TuneContext, want 5", p.Cap())
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	// 跨池令牌按外部调用处理：p2 正常调优/关闭，不影响 p1。
	p2, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	if err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
		if err := p2.TuneContext(ctx, 4); err != nil {
			res <- err
			return
		}
		if p2.Cap() != 4 {
			res <- errors.New("cross-pool TuneContext did not adjust p2")
			return
		}
		if err := p2.ReleaseTimeoutContext(ctx, 0); err != nil {
			res <- err
			return
		}
		if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
			res <- err
			return
		}
		res <- nil
	}); err != nil {
		t.Fatalf("SubmitGuarded() error = %v", err)
	}
	if err := waitErrChan(t, res, time.Second, "cross-pool guarded task"); err != nil {
		t.Fatalf("cross-pool guarded task error = %v", err)
	}
	waitState(t, p, time.Second, "cross-pool task released", func() bool { return p.Active() == 0 })
	if !p2.IsClosed() {
		t.Fatal("p2 not closed by cross-pool ReleaseTimeoutContext")
	}
	if p.IsClosed() {
		t.Fatal("p1 closed despite self-call rejection")
	}
}

func TestPoolCheckedAPIContextValueOutsideLock(t *testing.T) {
	tests := []struct {
		name string
		call func(p *Pool, ctx context.Context) error
		post func(t *testing.T, p *Pool)
	}{
		{
			name: "ReleaseContext",
			call: func(p *Pool, ctx context.Context) error { return p.ReleaseContext(ctx) },
			post: func(t *testing.T, p *Pool) {
				t.Helper()
				if !p.IsClosed() || p.Active() != 0 {
					t.Fatalf("after ReleaseContext closed=%v active=%d", p.IsClosed(), p.Active())
				}
			},
		},
		{
			name: "ReleaseTimeoutContext",
			call: func(p *Pool, ctx context.Context) error { return p.ReleaseTimeoutContext(ctx, 0) },
			post: func(t *testing.T, p *Pool) {
				t.Helper()
				if !p.IsClosed() || p.Active() != 0 {
					t.Fatalf("after ReleaseTimeoutContext closed=%v active=%d", p.IsClosed(), p.Active())
				}
			},
		},
		{
			name: "TuneContext",
			call: func(p *Pool, ctx context.Context) error { return p.TuneContext(ctx, 3) },
			post: func(t *testing.T, p *Pool) {
				t.Helper()
				if p.Cap() != 3 || p.IsClosed() {
					t.Fatalf("after TuneContext cap=%d closed=%v", p.Cap(), p.IsClosed())
				}
				_ = p.ReleaseTimeoutContext(context.Background(), time.Second)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := New(Options{Size: 2, Logger: discardLogger()})
			if err != nil {
				t.Fatal(err)
			}
			ctx := &blockingValueCtx{
				Context: context.Background(),
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			res := make(chan error, 1)
			go func() { res <- tt.call(p, ctx) }()
			waitChan(t, ctx.entered, time.Second, "ctx.Value call")
			// 阻塞 Context.Value 期间池锁仍可获取。
			if st := p.Stats(); st.Active < 0 || st.Cap != 2 {
				t.Fatalf("Stats() while ctx.Value blocked = %+v", st)
			}
			close(ctx.release)
			if err := waitErrChan(t, res, time.Second, tt.name+" result"); err != nil {
				t.Fatalf("%s error = %v", tt.name, err)
			}
			tt.post(t, p)
		})
	}
}

func TestPoolGuardedConcurrentTokensIndependent(t *testing.T) {
	p, err := New(Options{Size: 8, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	const tasks = 32
	var wg sync.WaitGroup
	errCh := make(chan error, tasks)
	for i := 0; i < tasks; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				err := p.SubmitGuarded(context.Background(), func(ctx context.Context) {
					if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
						errCh <- err
						return
					}
					if err := p.ReleaseTimeoutContext(ctx, time.Millisecond); !errors.Is(err, ErrReleaseFromTask) {
						errCh <- err
						return
					}
					if err := p.TuneContext(ctx, 8); !errors.Is(err, ErrTuneFromTask) {
						errCh <- err
						return
					}
				})
				if err != nil {
					errCh <- err
				}
				return
			}
			err := p.RunGuarded(context.Background(), func(ctx context.Context) error {
				if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
					return err
				}
				if err := p.TuneContext(ctx, 8); !errors.Is(err, ErrTuneFromTask) {
					return err
				}
				return nil
			})
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	waitGroupTimeout(t, &wg, 10*time.Second)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent guarded task error: %v", err)
	}
	waitState(t, p, time.Second, "concurrent guarded tasks released", func() bool {
		st := p.Stats()
		return st.Active == 0 && st.Waiting == 0 && st.RetryWaiting == 0 && !st.Closed
	})
	if p.Cap() != 8 {
		t.Fatalf("Cap() = %d, want 8 (all TuneContext self-calls rejected)", p.Cap())
	}
	if err := p.ReleaseTimeoutContext(context.Background(), 5*time.Second); err != nil {
		t.Fatalf("ReleaseTimeoutContext() error = %v", err)
	}
}
