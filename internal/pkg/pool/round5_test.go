package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

type cancelOnThirdCheckCtx struct {
	context.Context
	calls atomic.Int32
}

func (c *cancelOnThirdCheckCtx) Err() error {
	if c.calls.Add(1) >= 3 {
		return context.Canceled
	}
	return nil
}

func (c *cancelOnThirdCheckCtx) Done() <-chan struct{} { return nil }

func TestPoolNonblockingPostAdmissionOverloadInjected(t *testing.T) {
	var calls atomic.Int32
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error {
		calls.Add(1)
		return ants.ErrPoolOverload
	}
	p, err := newWithDeps(Options{Size: 1, Nonblocking: true, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	taskErr := func() error { t.Error("task should not run"); return nil }

	if err := p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") }); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit() error = %v, want ErrPoolOverload", err)
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		t.Error("task should not run")
	}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("SubmitContext() error = %v, want ErrPoolOverload", err)
	}
	if err := p.RunGuarded(context.Background(), func(context.Context) error {
		return taskErr()
	}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Run() error = %v, want ErrPoolOverload", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("underlying submit calls = %d, want 3 (no retry)", got)
	}
	if got := p.Active(); got != 0 {
		t.Fatalf("Active() = %d, want 0 after rejected overload", got)
	}
	if got := p.RetryWaiting(); got != 0 {
		t.Fatalf("RetryWaiting() = %d, want 0", got)
	}
	st := p.Stats()
	if st.OverloadRetry != 0 || st.OverloadReject != 3 || st.Active != 0 || st.Closed {
		t.Fatalf("Stats() = %+v", st)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
	if st := p.Stats(); st.Release != 1 || !st.Closed {
		t.Fatalf("Stats() after release = %+v", st)
	}
}

func TestPoolNonblockingPostAdmissionOverloadRealAnts(t *testing.T) {
	blocked, err := ants.NewPool(1, ants.WithNonblocking(true))
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Release()
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := blocked.Submit(func() {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		return blocked.Submit(task)
	}
	p, err := newWithDeps(Options{Size: 1, Nonblocking: true, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") }); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit() error = %v, want ErrPoolOverload", err)
	}
	if got := p.Active(); got != 0 {
		t.Fatalf("Active() = %d, want 0", got)
	}
	st := p.Stats()
	if st.OverloadReject != 1 || st.OverloadRetry != 0 {
		t.Fatalf("Stats() = %+v", st)
	}
	close(unblock)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolOverloadRetryWindowDefaultFinite(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if p.retryWindow != defaultOverloadRetryWindow {
		t.Fatalf("default retryWindow = %v, want %v", p.retryWindow, defaultOverloadRetryWindow)
	}
	start := time.Now()
	if err := p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") }); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit() error = %v, want ErrPoolOverload", err)
	}
	if elapsed := time.Since(start); elapsed < defaultOverloadRetryWindow/2 {
		t.Fatalf("Submit() returned too early (%v), default window not applied", elapsed)
	}
	st := p.Stats()
	if st.OverloadRetry == 0 || st.OverloadReject == 0 || st.Active != 0 {
		t.Fatalf("Stats() = %+v", st)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolOverloadRetryWindowNegativeUnlimited(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, OverloadRetryWindow: -1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if p.retryWindow >= 0 {
		t.Fatalf("retryWindow = %v, want negative unlimited", p.retryWindow)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(ctx, func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, p, 2*time.Second, "retry attempts", func() bool {
		return p.Stats().OverloadRetry >= 2
	})
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitContext did not abort after cancel")
	}
	if got := p.Active(); got != 0 {
		t.Fatalf("Active() = %d, want 0", got)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolRetryNotifyGenerationLossWindow(t *testing.T) {
	var p *Pool
	var calls atomic.Int32
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if calls.Add(1) == 1 {
			// 在捕获代际后、进入 waitRetry 前推进代际，模拟通知丢失窗口。
			p.TuneContext(context.Background(), 2)
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 5 * time.Second
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(context.Background(), func(context.Context) {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not observe generation change immediately")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("submit calls = %d, want 2", got)
	}
	if got := p.Active(); got != 0 {
		t.Fatalf("Active() = %d, want 0", got)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolRetryWaitingCancelAndStats(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(ctx, func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })
	st := p.Stats()
	if st.RetryWaiting != 1 || st.Active != 1 || st.Waiting != 0 || st.Closed {
		t.Fatalf("Stats() = %+v", st)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SubmitContext did not return after cancel")
	}
	waitState(t, p, time.Second, "retry converged", func() bool {
		return p.RetryWaiting() == 0 && p.Active() == 0
	})
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolRetryTuneWakes(t *testing.T) {
	var succeed atomic.Bool
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if !succeed.Load() {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 5 * time.Second
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(context.Background(), func(context.Context) {})
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })
	succeed.Store(true)
	p.TuneContext(context.Background(), 2)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not wake on Tune")
	}
	waitState(t, p, time.Second, "retry converged", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolReleaseDuringRetryWaitDeterministic(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 5 * time.Second
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })
	released := make(chan struct{})
	go func() {
		p.ReleaseContext(context.Background())
		close(released)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ants.ErrPoolClosed) {
			t.Fatalf("Submit() error = %v, want ErrPoolClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not abort on Release")
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Release did not return after aborting retry")
	}
}

func TestPoolAcquireCanceledAfterGrantReleasesSlot(t *testing.T) {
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

	ctx := &cancelOnThirdCheckCtx{Context: context.Background()}
	var ran atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(ctx, func(context.Context) { ran.Store(true) })
	}()
	waitState(t, p, time.Second, "admission waiter", func() bool { return p.Waiting() == 1 })
	close(unblock)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SubmitContext did not return after grant cancellation")
	}
	if ran.Load() {
		t.Fatal("canceled granted task ran")
	}
	waitState(t, p, time.Second, "slot released", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolRunningIncludesIdleWorkerAndActiveMetrics(t *testing.T) {
	p, err := New(Options{Size: 2, Expiry: 10 * time.Second, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finish := make(chan struct{})
	ran := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-finish
		close(ran)
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	if got := p.Active(); got != 1 {
		t.Fatalf("Active() = %d, want 1", got)
	}
	close(finish)
	<-ran
	waitState(t, p, time.Second, "task released", func() bool { return p.Active() == 0 })
	if got := p.Running(); got < 1 {
		t.Fatalf("Running() = %d, want idle worker to remain before Expiry", got)
	}
	st := p.Stats()
	if st.Active != 0 || st.Cap != 2 || st.Running < 1 || st.Closed {
		t.Fatalf("Stats() = %+v", st)
	}
	p.ReleaseContext(context.Background())
	if st := p.Stats(); !st.Closed || st.Release == 0 {
		t.Fatalf("Stats() after Release = %+v", st)
	}
}

func TestPoolWaitHelpersEdgeBranches(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())

	// waitRetry precheck with already canceled context.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.waitRetry(canceled, 0, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitRetry(canceled) error = %v, want context.Canceled", err)
	}
	// waitRetry precheck with stale generation returns immediately without queueing.
	gen := p.generation()
	p.mu.Lock()
	p.notifyGen.Add(1)
	p.mu.Unlock()
	if err := p.waitRetry(context.Background(), gen, time.Second); err != nil {
		t.Fatalf("waitRetry(stale gen) error = %v, want nil", err)
	}
	if p.RetryWaiting() != 0 {
		t.Fatalf("RetryWaiting() = %d, want 0", p.RetryWaiting())
	}
	// waitRetry on closed pool fails fast with ErrPoolClosed.
	closedPool, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := closedPool.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := closedPool.waitRetry(context.Background(), closedPool.generation(), time.Second); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("waitRetry(closed) error = %v, want ErrPoolClosed", err)
	}

	// Dequeue 以 O(1) 移除队首/队中/队尾等待者并保持 FIFO 链表一致。
	first := newRetryWaiter()
	second := newRetryWaiter()
	third := newRetryWaiter()
	p.mu.Lock()
	p.enqueueRetryLocked(first)
	p.enqueueRetryLocked(second)
	p.enqueueRetryLocked(third)
	p.retryWaiting += 3
	p.dequeueRetryLocked(first)
	gotWaiting := p.retryWaiting
	remaining := retryQueueLenLocked(p)
	p.dequeueRetryLocked(third)
	p.dequeueRetryLocked(second)
	p.dequeueRetryLocked(second) // 重复移除安全
	if p.retryWaiting != 0 || retryQueueLenLocked(p) != 0 || p.retryHead != nil || p.retryTail != nil {
		t.Fatalf("dequeue cleanup waiting=%d queue=%d, want 0/0", p.retryWaiting, retryQueueLenLocked(p))
	}
	p.mu.Unlock()
	if gotWaiting != 2 || remaining != 2 {
		t.Fatalf("dequeue state waiting=%d queue=%d, want 2/2", gotWaiting, remaining)
	}
}

func TestPoolAdmissionFIFOFairness(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), 2*time.Second)

	blocker := make(chan struct{})
	started := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-blocker
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	const waiters = 8
	order := make(chan int, waiters)
	for i := 0; i < waiters; i++ {
		idx := i
		go func() {
			if err := p.SubmitGuarded(context.Background(), func(context.Context) { order <- idx }); err != nil {
				t.Errorf("Submit(%d) error = %v", idx, err)
			}
		}()
		want := i + 1
		waitState(t, p, 2*time.Second, "waiter enqueued", func() bool {
			return p.Waiting() == want
		})
	}
	close(blocker)
	for i := 0; i < waiters; i++ {
		select {
		case got := <-order:
			if got != i {
				t.Fatalf("task order[%d] = %d, want FIFO %d", i, got, i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d did not run", i)
		}
	}
}

func BenchmarkPoolSubmit(b *testing.B) {
	p, err := New(Options{Size: 4, Logger: discardLogger()})
	if err != nil {
		b.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	done := make(chan struct{}, 1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			select {
			case done <- struct{}{}:
			default:
			}
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	_ = done
}

func BenchmarkPoolSlotHandoffWake(b *testing.B) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		b.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	for i := 0; i < b.N; i++ {
		blocker := make(chan struct{})
		started := make(chan struct{})
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			close(started)
			<-blocker
		}); err != nil {
			b.Fatal(err)
		}
		<-started
		done := make(chan error, 1)
		go func() {
			done <- p.SubmitGuarded(context.Background(), func(context.Context) {})
		}()
		close(blocker)
		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
}

func TestPoolWaitersAreFreshOneShot(t *testing.T) {
	a1, a2 := newAdmitWaiter(), newAdmitWaiter()
	if a1 == a2 || a1.ch == a2.ch || a1.state != waiterQueued || a2.state != waiterQueued {
		t.Fatalf("admit waiters not fresh: same=%v chSame=%v states=%v/%v", a1 == a2, a1.ch == a2.ch, a1.state, a2.state)
	}
	close(a1.ch) // 旧等待对象的陈旧信号
	select {
	case <-a2.ch:
		t.Fatal("fresh admit waiter observed stale signal from old waiter")
	default:
	}

	r1, r2 := newRetryWaiter(), newRetryWaiter()
	if r1 == r2 || r1.ch == r2.ch || r1.state != waiterQueued || r2.state != waiterQueued {
		t.Fatalf("retry waiters not fresh: same=%v chSame=%v states=%v/%v", r1 == r2, r1.ch == r2.ch, r1.state, r2.state)
	}
	close(r1.ch)
	select {
	case <-r2.ch:
		t.Fatal("fresh retry waiter observed stale signal from old waiter")
	default:
	}
}

func TestPoolRetryRepeatedAttemptsUseFreshState(t *testing.T) {
	var calls atomic.Int32
	var completed atomic.Int32
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if calls.Add(1)%2 == 1 {
			return ants.ErrPoolOverload
		}
		task()
		completed.Add(1)
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())
	p.retryBackoff = time.Millisecond
	p.retryMaxBackoff = time.Millisecond

	for i := 0; i < 3; i++ {
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
			t.Fatalf("Submit(%d) error = %v", i, err)
		}
	}
	if completed.Load() != 3 {
		t.Fatalf("completed tasks = %d, want 3", completed.Load())
	}
	if got := p.Stats(); got.Active != 0 || got.RetryWaiting != 0 || got.Waiting != 0 {
		t.Fatalf("Stats() after retries = %+v", got)
	}
	p.mu.Lock()
	if p.retryHead != nil || p.retryTail != nil || p.admitHead != nil || p.admitTail != nil {
		t.Fatalf("queues not empty after retries: retry=%v/%v admit=%v/%v", p.retryHead, p.retryTail, p.admitHead, p.admitTail)
	}
	p.mu.Unlock()
}
