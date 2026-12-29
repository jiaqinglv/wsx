package pool

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/panjf2000/ants/v2"
)

type countingClock struct {
	clock.Clock
	nowCalls   atomic.Int64
	sinceCalls atomic.Int64
}

func (c *countingClock) Now() time.Time {
	c.nowCalls.Add(1)
	return c.Clock.Now()
}

func (c *countingClock) Since(t time.Time) time.Duration {
	c.sinceCalls.Add(1)
	return c.Clock.Since(t)
}

type negativeSinceClock struct {
	clock.Clock
}

func (negativeSinceClock) Since(time.Time) time.Duration {
	return -time.Second
}

type manualDeadlineContext struct {
	context.Context
	done chan struct{}
}

func newManualDeadlineContext() *manualDeadlineContext {
	return &manualDeadlineContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *manualDeadlineContext) Done() <-chan struct{} { return c.done }
func (c *manualDeadlineContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func assertNoExtendedMetrics(t *testing.T, st Stats) {
	t.Helper()
	if st.AdmitWaitCount != 0 || st.AdmitWaitNanos != 0 || st.AdmitWaitMaxNanos != 0 ||
		st.RetryWaitCount != 0 || st.RetryWaitNanos != 0 || st.RetryWaitMaxNanos != 0 ||
		st.AdmitWaitCanceled != 0 || st.AdmitWaitTimeout != 0 || st.AdmitWaitClosed != 0 ||
		st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 0 || st.RetryWaitClosed != 0 ||
		st.SelfCallDetected != 0 {
		t.Fatalf("extended metrics should be zero when disabled: %+v", st)
	}
}

// waitErrChanAdvancingFakeClock 等待错误结果；准入成功后底层 ants worker 归还
// 存在瞬态过载窗口，任务可能进入 retry 等待，而注入的 fake clock 不会自动推进。
// 观察到 RetryWaiting > 0 时推进一个最大退避周期触发重试定时器，避免测试在
// 并发/race 调度下因重试定时器未触发而超时（该推进发生在准入等待结束后，不影响
// AdmitWait 指标断言）。
func waitErrChanAdvancingFakeClock(t *testing.T, ch <-chan error, shard *Pool, fake *clock.Fake, timeout time.Duration, desc string) error {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case err := <-ch:
			return err
		default:
		}
		shard.mu.Lock()
		if shard.stateWatch == nil {
			shard.stateWatch = make(chan struct{})
		}
		watch := shard.stateWatch
		retryWaiting := shard.retryWaiting
		shard.mu.Unlock()
		if retryWaiting > 0 {
			fake.Advance(defaultMaxBackoff)
			select {
			case err := <-ch:
				return err
			case <-watch:
			case <-timer.C:
				t.Fatalf("等待%s超时", desc)
			}
			continue
		}
		select {
		case err := <-ch:
			return err
		case <-watch:
		case <-timer.C:
			t.Fatalf("等待%s超时", desc)
		}
	}
}

func TestPoolExtendedMetricsDisabledNoClockCallsAndZeroStats(t *testing.T) {
	base := clock.NewFake(time.Unix(10, 0).UTC())
	cc := &countingClock{Clock: base}
	p, err := New(Options{Size: 1, Clock: cc, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.acquire(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.acquire(ctx, false) }()
	waitState(t, p, time.Second, "disabled admission waiter", func() bool {
		return p.Waiting() == 1
	})
	if cc.nowCalls.Load() != 0 || cc.sinceCalls.Load() != 0 {
		t.Fatalf("disabled metrics called clock: now=%d since=%d", cc.nowCalls.Load(), cc.sinceCalls.Load())
	}
	base.Advance(3 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("acquire error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("disabled waiter did not return")
	}
	if cc.nowCalls.Load() != 0 || cc.sinceCalls.Load() != 0 {
		t.Fatalf("disabled metrics called clock after wait: now=%d since=%d", cc.nowCalls.Load(), cc.sinceCalls.Load())
	}
	p.releaseSlot()
	assertNoExtendedMetrics(t, p.Stats())
	p.ReleaseContext(context.Background())

	// Guarded self-call detection remains functional but uncounted when extended metrics are off.
	p2, err := New(Options{Size: 1, LegacySelfCallDetection: true, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	if err := p2.SubmitGuarded(context.Background(), func(ctx context.Context) {
		res <- p2.ReleaseTimeoutContext(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := waitErrChan(t, res, time.Second, "disabled self-call detection"); !errors.Is(err, ErrReleaseFromTask) {
		t.Fatalf("self-call ReleaseTimeout err = %v, want ErrReleaseFromTask", err)
	}
	assertNoExtendedMetrics(t, p2.Stats())
	if err := p2.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolExtendedMetricsAdmissionWaits(t *testing.T) {
	start := time.Unix(100, 0).UTC()
	fake := clock.NewFake(start)
	baseDeps := defaultPoolDeps()
	deps := baseDeps
	deps.submit = func(ap *ants.Pool, task func()) error {
		for {
			err := baseDeps.submit(ap, task)
			if !errors.Is(err, ants.ErrPoolOverload) {
				return err
			}
			// 准入槽位释放与 ants worker 归还之间存在瞬态窗口；本测试使用
			// fake clock 驱动准入等待，不能让瞬态过载落入不推进时钟的重试等待。
			// 让出调度等待 worker 归还后再提交。
			runtime.Gosched()
		}
	}
	p, err := newWithDeps(Options{Size: 1, ExtendedMetrics: true, Clock: fake, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatal(err)
		}
	}()

	startBlocker := func() chan struct{} {
		started := make(chan struct{})
		gate := make(chan struct{})
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			close(started)
			<-gate
		}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("blocker did not start")
		}
		return gate
	}
	waitForWait := func(ch <-chan error) {
		t.Helper()
		waitState(t, p, time.Second, "admission waiter enqueued", func() bool {
			return p.Waiting() == 1
		})
		assertNotDone(t, ch, "admission waiter returned early")
	}
	waitConverged := func() {
		t.Helper()
		waitState(t, p, time.Second, "admission waiter converged", func() bool {
			return p.Active() == 0 && p.Waiting() == 0
		})
	}

	// Successful admission wait: 5ms.
	gate := startBlocker()
	done := make(chan error, 1)
	go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitForWait(done)
	fake.Advance(5 * time.Millisecond)
	close(gate)
	if err := waitErrChanAdvancingFakeClock(t, done, p, fake, time.Second, "successful admission waiter"); err != nil {
		t.Fatal(err)
	}
	waitConverged()

	// Second successful wait (shorter, exercises max-not-updated path): 2ms.
	gate = startBlocker()
	done = make(chan error, 1)
	go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitForWait(done)
	fake.Advance(2 * time.Millisecond)
	close(gate)
	if err := waitErrChanAdvancingFakeClock(t, done, p, fake, time.Second, "second admission waiter"); err != nil {
		t.Fatal(err)
	}
	waitConverged()

	// Context canceled during admission wait: 3ms.
	gate = startBlocker()
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() { done <- p.SubmitGuarded(ctx, func(context.Context) {}) }()
	waitForWait(done)
	fake.Advance(3 * time.Millisecond)
	cancel()
	if err := waitErrChan(t, done, time.Second, "canceled admission waiter"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter err = %v, want context.Canceled", err)
	}
	waitState(t, p, time.Second, "canceled waiter dequeued", func() bool {
		return p.Waiting() == 0
	})
	close(gate)
	waitConverged()

	// Context deadline exceeded during admission wait: 4ms.
	gate = startBlocker()
	dlCtx := newManualDeadlineContext()
	done = make(chan error, 1)
	go func() { done <- p.SubmitGuarded(dlCtx, func(context.Context) {}) }()
	waitForWait(done)
	fake.Advance(4 * time.Millisecond)
	close(dlCtx.done)
	if err := waitErrChan(t, done, time.Second, "deadline admission waiter"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline waiter err = %v, want context.DeadlineExceeded", err)
	}
	close(gate)
	waitConverged()

	// Pool closed while waiting: 6ms (becomes the new max).
	gate = startBlocker()
	done = make(chan error, 1)
	go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitForWait(done)
	fake.Advance(6 * time.Millisecond)
	p.closeAdmission()
	if err := waitErrChan(t, done, time.Second, "closed admission waiter"); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("closed waiter err = %v, want ErrPoolClosed", err)
	}
	close(gate)
	waitConverged()

	st := p.Stats()
	if st.AdmitWaitCount != 5 ||
		st.AdmitWaitNanos != uint64(20*time.Millisecond) ||
		st.AdmitWaitMaxNanos != uint64(6*time.Millisecond) ||
		st.AdmitWaitCanceled != 1 ||
		st.AdmitWaitTimeout != 1 ||
		st.AdmitWaitClosed != 1 {
		t.Fatalf("admission wait stats = %+v", st)
	}
	if st.RetryWaitCount != 0 || st.RetryWaitNanos != 0 || st.RetryWaitMaxNanos != 0 ||
		st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 0 || st.RetryWaitClosed != 0 {
		t.Fatalf("retry wait stats should stay zero: %+v", st)
	}
}

func alwaysOverloadDeps() poolDeps {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	return deps
}

func TestPoolExtendedMetricsRetrySuccess(t *testing.T) {
	start := time.Unix(200, 0).UTC()
	fake := clock.NewFake(start)
	base := defaultPoolDeps()
	var overload atomic.Bool
	deps := base
	deps.submit = func(ap *ants.Pool, task func()) error {
		if overload.Load() {
			return ants.ErrPoolOverload
		}
		return base.submit(ap, task)
	}
	p, err := newWithDeps(Options{
		Size:                2,
		OverloadRetryWindow: time.Hour,
		ExtendedMetrics:     true,
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatal(err)
		}
	}()
	p.retryBackoff = time.Hour
	p.retryMaxBackoff = time.Hour

	started := make(chan struct{})
	gate := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocker did not start")
	}
	overload.Store(true)
	done := make(chan error, 1)
	go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, p, time.Second, "retry waiter", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
	})
	// 先清除注入过载再推进假时钟，避免定时器到期唤醒的重试协程与测试写入
	// overload 标志竞争而再次进入无人推进时钟的等待。
	overload.Store(false)
	fake.Advance(7 * time.Millisecond)
	close(gate)
	if err := waitErrChan(t, done, time.Second, "retry success waiter"); err != nil {
		t.Fatal(err)
	}
	waitState(t, p, time.Second, "retry success converged", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0
	})
	st := p.Stats()
	if st.RetryWaitCount != 1 ||
		st.RetryWaitNanos != uint64(7*time.Millisecond) ||
		st.RetryWaitMaxNanos != uint64(7*time.Millisecond) ||
		st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 0 || st.RetryWaitClosed != 0 ||
		st.AdmitWaitCount != 0 {
		t.Fatalf("retry success stats = %+v", st)
	}
}

func TestPoolExtendedMetricsRetryCancelTimeoutClosed(t *testing.T) {
	t.Run("ctx cancel", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(300, 0).UTC())
		p, err := newWithDeps(Options{
			Size:                1,
			OverloadRetryWindow: time.Hour,
			ExtendedMetrics:     true,
			Clock:               fake,
			Logger:              discardLogger(),
		}, alwaysOverloadDeps())
		if err != nil {
			t.Fatal(err)
		}
		p.retryBackoff = time.Hour
		p.retryMaxBackoff = time.Hour
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- p.SubmitGuarded(ctx, func(context.Context) {}) }()
		waitState(t, p, time.Second, "retry cancel waiter", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
		})
		fake.Advance(3 * time.Millisecond)
		cancel()
		if err := waitErrChan(t, done, time.Second, "retry cancel waiter"); !errors.Is(err, context.Canceled) {
			t.Fatalf("retry cancel err = %v, want context.Canceled", err)
		}
		waitState(t, p, time.Second, "retry cancel converged", func() bool {
			return p.Active() == 0 && p.RetryWaiting() == 0
		})
		st := p.Stats()
		if st.RetryWaitCount != 1 ||
			st.RetryWaitNanos != uint64(3*time.Millisecond) ||
			st.RetryWaitMaxNanos != uint64(3*time.Millisecond) ||
			st.RetryWaitCanceled != 1 || st.RetryWaitTimeout != 0 || st.RetryWaitClosed != 0 {
			t.Fatalf("retry cancel stats = %+v", st)
		}
		p.ReleaseContext(context.Background())
	})

	t.Run("ctx deadline", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(400, 0).UTC())
		p, err := newWithDeps(Options{
			Size:                1,
			OverloadRetryWindow: time.Hour,
			ExtendedMetrics:     true,
			Clock:               fake,
			Logger:              discardLogger(),
		}, alwaysOverloadDeps())
		if err != nil {
			t.Fatal(err)
		}
		p.retryBackoff = time.Hour
		p.retryMaxBackoff = time.Hour
		dlCtx := newManualDeadlineContext()
		done := make(chan error, 1)
		go func() { done <- p.SubmitGuarded(dlCtx, func(context.Context) {}) }()
		waitState(t, p, time.Second, "retry deadline waiter", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
		})
		fake.Advance(4 * time.Millisecond)
		close(dlCtx.done)
		if err := waitErrChan(t, done, time.Second, "retry deadline waiter"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("retry deadline err = %v, want context.DeadlineExceeded", err)
		}
		waitState(t, p, time.Second, "retry deadline converged", func() bool {
			return p.Active() == 0 && p.RetryWaiting() == 0
		})
		st := p.Stats()
		if st.RetryWaitCount != 1 ||
			st.RetryWaitNanos != uint64(4*time.Millisecond) ||
			st.RetryWaitMaxNanos != uint64(4*time.Millisecond) ||
			st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 1 || st.RetryWaitClosed != 0 {
			t.Fatalf("retry deadline stats = %+v", st)
		}
		p.ReleaseContext(context.Background())
	})

	t.Run("retry timer exhaustion", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(500, 0).UTC())
		p, err := newWithDeps(Options{
			Size:                1,
			OverloadRetryWindow: 25 * time.Millisecond,
			ExtendedMetrics:     true,
			Clock:               fake,
			Logger:              discardLogger(),
		}, alwaysOverloadDeps())
		if err != nil {
			t.Fatal(err)
		}
		p.retryBackoff = 10 * time.Millisecond
		p.retryMaxBackoff = 10 * time.Millisecond
		done := make(chan error, 1)
		go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
		waitState(t, p, time.Second, "retry attempt 1", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
		})
		fake.Advance(10 * time.Millisecond)
		waitState(t, p, time.Second, "retry attempt 2", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 2
		})
		fake.Advance(10 * time.Millisecond)
		waitState(t, p, time.Second, "retry attempt 3", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 3
		})
		fake.Advance(5 * time.Millisecond)
		if err := waitErrChan(t, done, time.Second, "retry exhaustion"); !errors.Is(err, ants.ErrPoolOverload) {
			t.Fatalf("retry exhaustion err = %v, want ErrPoolOverload", err)
		}
		waitState(t, p, time.Second, "retry exhaustion converged", func() bool {
			return p.Active() == 0 && p.RetryWaiting() == 0
		})
		st := p.Stats()
		if st.RetryWaitCount != 3 ||
			st.RetryWaitNanos != uint64(25*time.Millisecond) ||
			st.RetryWaitMaxNanos != uint64(10*time.Millisecond) ||
			st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 3 || st.RetryWaitClosed != 0 ||
			st.OverloadRetry != 4 || st.OverloadReject != 1 {
			t.Fatalf("retry exhaustion stats = %+v", st)
		}
		p.ReleaseContext(context.Background())
	})

	t.Run("pool closed", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(600, 0).UTC())
		p, err := newWithDeps(Options{
			Size:                1,
			OverloadRetryWindow: time.Hour,
			ExtendedMetrics:     true,
			Clock:               fake,
			Logger:              discardLogger(),
		}, alwaysOverloadDeps())
		if err != nil {
			t.Fatal(err)
		}
		p.retryBackoff = time.Hour
		p.retryMaxBackoff = time.Hour
		done := make(chan error, 1)
		go func() { done <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
		waitState(t, p, time.Second, "retry closed waiter", func() bool {
			return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
		})
		fake.Advance(2 * time.Millisecond)
		p.closeAdmission()
		if err := waitErrChan(t, done, time.Second, "retry closed waiter"); !errors.Is(err, ants.ErrPoolClosed) {
			t.Fatalf("retry closed err = %v, want ErrPoolClosed", err)
		}
		waitState(t, p, time.Second, "retry closed converged", func() bool {
			return p.Active() == 0 && p.RetryWaiting() == 0
		})
		st := p.Stats()
		if st.RetryWaitCount != 1 ||
			st.RetryWaitNanos != uint64(2*time.Millisecond) ||
			st.RetryWaitMaxNanos != uint64(2*time.Millisecond) ||
			st.RetryWaitCanceled != 0 || st.RetryWaitTimeout != 0 || st.RetryWaitClosed != 1 {
			t.Fatalf("retry closed stats = %+v", st)
		}
		p.ReleaseContext(context.Background())
	})
}

func TestPoolExtendedMetricsNegativeElapsedClampedToZero(t *testing.T) {
	fake := clock.NewFake(time.Unix(700, 0).UTC())
	p, err := New(Options{
		Size:            1,
		ExtendedMetrics: true,
		Clock:           negativeSinceClock{Clock: fake},
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())
	p.recordAdmitWait(time.Time{}, waitOutcomeOK)
	p.recordRetryWait(time.Time{}, waitOutcomeClosed)
	st := p.Stats()
	if st.AdmitWaitCount != 1 || st.AdmitWaitNanos != 0 || st.AdmitWaitMaxNanos != 0 ||
		st.RetryWaitCount != 1 || st.RetryWaitNanos != 0 || st.RetryWaitMaxNanos != 0 ||
		st.RetryWaitClosed != 1 {
		t.Fatalf("negative elapsed clamp stats = %+v", st)
	}
}

type alwaysFireTimer struct {
	ch chan time.Time
}

func (t *alwaysFireTimer) C() <-chan time.Time {
	select {
	case t.ch <- time.Time{}:
	default:
	}
	return t.ch
}

func (t *alwaysFireTimer) Stop() bool               { return false }
func (t *alwaysFireTimer) Reset(time.Duration) bool { return false }

type alwaysFireClock struct {
	clock.Clock
}

func (alwaysFireClock) NewTimer(time.Duration) clock.Timer {
	return &alwaysFireTimer{ch: make(chan time.Time, 1)}
}

func TestPoolWaitRetryTimerDrainInDefer(t *testing.T) {
	fake := clock.NewFake(time.Unix(750, 0).UTC())
	p, err := New(Options{
		Size:   1,
		Clock:  alwaysFireClock{Clock: fake},
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.waitRetry(context.Background(), p.generation(), time.Second); err != nil {
		t.Fatalf("waitRetry timer timeout err = %v, want nil", err)
	}
	p.ReleaseContext(context.Background())
}

func TestPoolExtendedMetricsSelfCallDetected(t *testing.T) {
	t.Run("deprecated legacy option does not alter guarded detection", func(t *testing.T) {
		p, err := New(Options{
			Size:                    2,
			LegacySelfCallDetection: true,
			ExtendedMetrics:         true,
			Logger:                  discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		err = p.RunGuarded(context.Background(), func(ctx context.Context) error {
			if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := p.ReleaseTimeoutContext(ctx, time.Second); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := p.TuneContext(ctx, 3); !errors.Is(err, ErrTuneFromTask) {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("guarded self-call err = %v", err)
		}
		if p.IsClosed() || p.Cap() != 2 {
			t.Fatalf("guarded self-call mutated pool: closed=%v cap=%d", p.IsClosed(), p.Cap())
		}
		st := p.Stats()
		if st.SelfCallDetected != 3 {
			t.Fatalf("SelfCallDetected = %d, want 3", st.SelfCallDetected)
		}
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatal(err)
		}
		if got := p.Stats().SelfCallDetected; got != 3 {
			t.Fatalf("SelfCallDetected after external release = %d, want 3", got)
		}
	})

	t.Run("guarded context API", func(t *testing.T) {
		p, err := New(Options{Size: 1, ExtendedMetrics: true, Logger: discardLogger()})
		if err != nil {
			t.Fatal(err)
		}
		err = p.RunGuarded(context.Background(), func(ctx context.Context) error {
			if err := p.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := p.ReleaseTimeoutContext(ctx, time.Second); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := p.TuneContext(ctx, 2); !errors.Is(err, ErrTuneFromTask) {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("RunGuarded self-call checks err = %v", err)
		}
		if got := p.Stats().SelfCallDetected; got != 3 {
			t.Fatalf("SelfCallDetected = %d, want 3", got)
		}
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatal(err)
		}
	})
}

func TestShardedPoolExtendedMetricsAggregation(t *testing.T) {
	fake := clock.NewFake(time.Unix(800, 0).UTC())
	sp, err := NewShardedPool(Options{
		Size:            1,
		ExtendedMetrics: true,
		Clock:           fake,
		Logger:          discardLogger(),
	}, 2)
	if err != nil {
		t.Fatal(err)
	}

	started0 := make(chan struct{})
	gate0 := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started0)
		<-gate0
	}); err != nil {
		t.Fatal(err)
	}
	started1 := make(chan struct{})
	gate1 := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started1)
		<-gate1
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started0:
	case <-time.After(2 * time.Second):
		t.Fatal("shard 0 blocker did not start")
	}
	select {
	case <-started1:
	case <-time.After(2 * time.Second):
		t.Fatal("shard 1 blocker did not start")
	}

	done0 := make(chan error, 1)
	go func() { done0 <- sp.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, sp.shards[0], time.Second, "shard 0 waiter", func() bool {
		return sp.shards[0].Waiting() == 1
	})
	fake.Advance(5 * time.Millisecond)
	close(gate0)
	if err := waitErrChanAdvancingFakeClock(t, done0, sp.shards[0], fake, time.Second, "shard 0 waiter"); err != nil {
		t.Fatal(err)
	}
	waitState(t, sp.shards[0], time.Second, "shard 0 converged", func() bool {
		return sp.shards[0].Active() == 0
	})

	done1 := make(chan error, 1)
	go func() { done1 <- sp.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, sp.shards[1], time.Second, "shard 1 waiter", func() bool {
		return sp.shards[1].Waiting() == 1
	})
	fake.Advance(2 * time.Millisecond)
	close(gate1)
	if err := waitErrChanAdvancingFakeClock(t, done1, sp.shards[1], fake, time.Second, "shard 1 waiter"); err != nil {
		t.Fatal(err)
	}
	waitState(t, sp.shards[1], time.Second, "shard 1 converged", func() bool {
		return sp.shards[1].Active() == 0
	})
	st := sp.Stats()
	if st.AdmitWaitCount != 2 ||
		st.AdmitWaitNanos != uint64(7*time.Millisecond) ||
		st.AdmitWaitMaxNanos != uint64(5*time.Millisecond) {
		t.Fatalf("sharded admit aggregation stats = %+v", st)
	}
	sp.ReleaseContext(context.Background())

	// Retry aggregation across both shards with the same fake clock window.
	fake2 := clock.NewFake(time.Unix(900, 0).UTC())
	sp2, err := newShardedPoolWithDeps(Options{
		Size:                1,
		OverloadRetryWindow: 10 * time.Millisecond,
		ExtendedMetrics:     true,
		Clock:               fake2,
		Logger:              discardLogger(),
	}, 2, alwaysOverloadDeps())
	if err != nil {
		t.Fatal(err)
	}
	for _, sh := range sp2.shards {
		sh.retryBackoff = 10 * time.Millisecond
		sh.retryMaxBackoff = 10 * time.Millisecond
	}
	retryDone := make(chan error, 2)
	go func() { retryDone <- sp2.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, sp2.shards[0], time.Second, "shard 0 retry waiter", func() bool {
		return sp2.shards[0].RetryWaiting() == 1 && sp2.shards[0].Stats().OverloadRetry == 1
	})
	go func() { retryDone <- sp2.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, sp2.shards[1], time.Second, "shard 1 retry waiter", func() bool {
		return sp2.shards[1].RetryWaiting() == 1 && sp2.shards[1].Stats().OverloadRetry == 1
	})
	fake2.Advance(10 * time.Millisecond)
	for i := 0; i < 2; i++ {
		select {
		case err := <-retryDone:
			if !errors.Is(err, ants.ErrPoolOverload) {
				t.Fatalf("sharded retry %d err = %v, want ErrPoolOverload", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("sharded retry %d did not finish", i)
		}
	}
	waitState(t, sp2.shards[0], time.Second, "shard 0 retry converged", func() bool {
		return sp2.shards[0].Active() == 0 && sp2.shards[0].RetryWaiting() == 0
	})
	waitState(t, sp2.shards[1], time.Second, "shard 1 retry converged", func() bool {
		return sp2.shards[1].Active() == 0 && sp2.shards[1].RetryWaiting() == 0
	})
	st2 := sp2.Stats()
	if st2.RetryWaitCount != 2 ||
		st2.RetryWaitNanos != uint64(20*time.Millisecond) ||
		st2.RetryWaitMaxNanos != uint64(10*time.Millisecond) ||
		st2.RetryWaitTimeout != 2 {
		t.Fatalf("sharded retry aggregation stats = %+v", st2)
	}
	sp2.ReleaseContext(context.Background())
}

func TestShardedPoolExtendedMetricsSelfCallDetected(t *testing.T) {
	sp, err := NewShardedPool(Options{
		Size:                    2,
		LegacySelfCallDetection: true,
		ExtendedMetrics:         true,
		Logger:                  discardLogger(),
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		err = sp.RunGuarded(context.Background(), func(ctx context.Context) error {
			if err := sp.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := sp.ReleaseTimeoutContext(ctx, time.Second); !errors.Is(err, ErrReleaseFromTask) {
				return err
			}
			if err := sp.TuneContext(ctx, 2); !errors.Is(err, ErrTuneFromTask) {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("sharded guarded self-call err = %v", err)
		}
	}
	if got := sp.Stats().SelfCallDetected; got != 6 {
		t.Fatalf("Sharded SelfCallDetected = %d, want 6", got)
	}
	sp.ReleaseContext(context.Background())
}
