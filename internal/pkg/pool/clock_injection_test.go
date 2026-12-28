package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/panjf2000/ants/v2"
)

func TestPoolClockDefaultsAndShardedInjection(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.clk.(clock.Real); !ok {
		t.Fatalf("default Pool clk = %T, want clock.Real", p.clk)
	}
	p.ReleaseContext(context.Background())

	fake := clock.NewFake(time.Unix(1, 0))
	p2, err := New(Options{Size: 1, Clock: fake, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if p2.clk != fake {
		t.Fatalf("injected Pool clk = %T, want fake", p2.clk)
	}
	p2.ReleaseContext(context.Background())

	spReal, err := NewShardedPool(Options{Size: 1, Logger: discardLogger()}, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i, sh := range spReal.shards {
		if _, ok := sh.clk.(clock.Real); !ok {
			t.Fatalf("shard %d default clk = %T, want clock.Real", i, sh.clk)
		}
	}
	spReal.ReleaseContext(context.Background())

	sp, err := NewShardedPool(Options{Size: 1, Clock: fake, Logger: discardLogger()}, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i, sh := range sp.shards {
		if sh.clk != fake {
			t.Fatalf("shard %d clk = %T, want fake", i, sh.clk)
		}
	}
	sp.ReleaseContext(context.Background())
}

func TestPoolFakeClockRetryWindowExpiry(t *testing.T) {
	start := time.Unix(1000, 0).UTC()
	fake := clock.NewFake(start)
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{
		Size:                1,
		OverloadRetryWindow: 25 * time.Millisecond,
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 10 * time.Millisecond
	p.retryMaxBackoff = 10 * time.Millisecond

	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()

	waitState(t, p, time.Second, "first retry waiter", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
	})
	assertNotDone(t, done, "retry waiter returned before fake advance")

	fake.Advance(9 * time.Millisecond)
	if got := p.RetryWaiting(); got != 1 {
		t.Fatalf("RetryWaiting after 9ms = %d, want 1", got)
	}
	if got := p.Stats().OverloadRetry; got != 1 {
		t.Fatalf("OverloadRetry after 9ms = %d, want 1", got)
	}
	fake.Advance(time.Millisecond)
	waitState(t, p, time.Second, "second retry attempt", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 2
	})

	fake.Advance(10 * time.Millisecond)
	waitState(t, p, time.Second, "third retry attempt", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 3
	})

	// Remaining window is 5ms, capping the 10ms backoff delay.
	fake.Advance(4 * time.Millisecond)
	if got := p.Stats().OverloadRetry; got != 3 {
		t.Fatalf("OverloadRetry after 4ms = %d, want 3", got)
	}
	fake.Advance(time.Millisecond)

	select {
	case err := <-done:
		if !errors.Is(err, ants.ErrPoolOverload) {
			t.Fatalf("Submit() error = %v, want ErrPoolOverload", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Submit did not observe retry window expiry")
	}
	if got, want := fake.Now(), start.Add(25*time.Millisecond); !got.Equal(want) {
		t.Fatalf("fake.Now = %v, want %v", got, want)
	}
	st := p.Stats()
	if st.OverloadRetry != 4 || st.OverloadReject != 1 || st.Active != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() = %+v", st)
	}
	// Advancing past the stopped timers must not produce stale wakeups.
	fake.Advance(time.Hour)
	if got := p.Stats().OverloadRetry; got != 4 {
		t.Fatalf("OverloadRetry after stale advance = %d, want 4", got)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolFakeClockRetryFIFOWakeOrdering(t *testing.T) {
	start := time.Unix(2000, 0).UTC()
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
		Size:                3,
		OverloadRetryWindow: time.Hour,
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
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
	<-started
	overload.Store(true)

	order := make(chan string, 2)
	gateA := make(chan struct{})
	doneA := make(chan error, 1)
	go func() {
		doneA <- p.SubmitGuarded(context.Background(), func(context.Context) {
			order <- "A"
			<-gateA
		})
	}()
	waitState(t, p, time.Second, "waiter A", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
	})

	doneB := make(chan error, 1)
	go func() {
		doneB <- p.SubmitGuarded(context.Background(), func(context.Context) { order <- "B" })
	}()
	waitState(t, p, time.Second, "waiter B", func() bool {
		return p.RetryWaiting() == 2 && p.Stats().OverloadRetry == 2
	})

	// No time passes: wakeups come from slot release, not the fake timers.
	overload.Store(false)
	close(gate)

	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("Submit(A) error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter A was not woken by released slot")
	}
	if got := <-order; got != "A" {
		t.Fatalf("first executed task = %q, want A", got)
	}
	if got := p.RetryWaiting(); got != 1 {
		t.Fatalf("RetryWaiting while A holds slot = %d, want 1", got)
	}
	assertNotDone(t, doneB, "waiter B woke before FIFO head A completed")
	close(gateA)

	select {
	case err := <-doneB:
		if err != nil {
			t.Fatalf("Submit(B) error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter B was not woken after A completed")
	}
	if got := <-order; got != "B" {
		t.Fatalf("second executed task = %q, want B", got)
	}
	if got := fake.Now(); !got.Equal(start) {
		t.Fatalf("fake.Now = %v, want unchanged %v", got, start)
	}
	waitState(t, p, time.Second, "all slots released", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0
	})
	fake.Advance(2 * time.Hour)
	if got := p.Stats(); got.OverloadRetry != 2 || got.Active != 0 {
		t.Fatalf("Stats() after stale advance = %+v", got)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolFakeClockMultipleRetryWaitersTieTimeout(t *testing.T) {
	start := time.Unix(3000, 0).UTC()
	fake := clock.NewFake(start)
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{
		Size:                3,
		OverloadRetryWindow: 10 * time.Millisecond,
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = 10 * time.Millisecond
	p.retryMaxBackoff = 10 * time.Millisecond

	dones := make([]chan error, 3)
	for i := range dones {
		dones[i] = make(chan error, 1)
		done := dones[i]
		go func() {
			done <- p.SubmitGuarded(context.Background(), func(context.Context) {
				t.Error("task should not run")
			})
		}()
		want := uint64(i + 1)
		waitState(t, p, time.Second, "tie waiter", func() bool {
			return p.RetryWaiting() == i+1 && p.Stats().OverloadRetry == want
		})
	}

	fake.Advance(9 * time.Millisecond)
	for i, done := range dones {
		assertNotDone(t, done, "tie waiter returned early")
		_ = i
	}
	fake.Advance(time.Millisecond)
	for i, done := range dones {
		select {
		case err := <-done:
			if !errors.Is(err, ants.ErrPoolOverload) {
				t.Fatalf("waiter %d error = %v, want ErrPoolOverload", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d did not expire with tied deadline", i)
		}
	}
	if got, want := fake.Now(), start.Add(10*time.Millisecond); !got.Equal(want) {
		t.Fatalf("fake.Now = %v, want %v", got, want)
	}
	st := p.Stats()
	if st.OverloadRetry != 6 || st.OverloadReject != 3 || st.Active != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() = %+v", st)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolFakeClockRetryContextCancelBeforeAndAfter(t *testing.T) {
	start := time.Unix(4000, 0).UTC()
	fake := clock.NewFake(start)
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{
		Size:                1,
		OverloadRetryWindow: time.Minute,
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = time.Second
	p.retryMaxBackoff = time.Second

	// Pre-canceled context never enters retention or creates retry timers.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.SubmitGuarded(canceled, func(context.Context) {
		t.Error("task should not run")
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext(canceled) error = %v, want context.Canceled", err)
	}
	if st := p.Stats(); st.OverloadRetry != 0 || st.Active != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after pre-cancel = %+v", st)
	}

	// Cancel while waiting in retry queue; timer expiry afterwards is stale-free.
	ctx, cancel2 := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(ctx, func(context.Context) {
			t.Error("task should not run")
		})
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool {
		return p.RetryWaiting() == 1 && p.Stats().OverloadRetry == 1
	})
	cancel2()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitContext did not abort after cancel")
	}
	waitState(t, p, time.Second, "retry converged", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0
	})
	fake.Advance(2 * time.Hour)
	if st := p.Stats(); st.OverloadRetry != 1 || st.Active != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after stale advance = %+v", st)
	}

	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolFakeClockRetryTuneWakesAll(t *testing.T) {
	start := time.Unix(5000, 0).UTC()
	fake := clock.NewFake(start)
	base := defaultPoolDeps()
	var overload atomic.Bool
	overload.Store(true)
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
		Clock:               fake,
		Logger:              discardLogger(),
	}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryBackoff = time.Hour
	p.retryMaxBackoff = time.Hour

	var ran atomic.Int32
	dones := make([]chan error, 2)
	for i := range dones {
		dones[i] = make(chan error, 1)
		done := dones[i]
		go func() {
			done <- p.SubmitGuarded(context.Background(), func(context.Context) { ran.Add(1) })
		}()
	}
	waitState(t, p, time.Second, "two retry waiters", func() bool {
		return p.RetryWaiting() == 2 && p.Stats().OverloadRetry == 2
	})

	overload.Store(false)
	p.TuneContext(context.Background(), 4)
	for i, done := range dones {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Submit(%d) error = %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d did not wake on Tune", i)
		}
	}
	waitState(t, p, time.Second, "tasks executed", func() bool {
		return ran.Load() == 2 && p.Active() == 0 && p.RetryWaiting() == 0
	})
	if got := fake.Now(); !got.Equal(start) {
		t.Fatalf("fake.Now = %v, want unchanged %v", got, start)
	}
	fake.Advance(2 * time.Hour)
	if st := p.Stats(); st.OverloadRetry != 2 || st.Active != 0 {
		t.Fatalf("Stats() after stale advance = %+v", st)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPoolFakeClockWaitRetryNonPositiveDelay(t *testing.T) {
	start := time.Unix(6000, 0).UTC()
	fake := clock.NewFake(start)
	p, err := New(Options{Size: 1, Clock: fake, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())

	for _, delay := range []time.Duration{0, -time.Second} {
		gen := p.generation()
		done := make(chan error, 1)
		go func(d time.Duration) {
			done <- p.waitRetry(context.Background(), gen, d)
		}(delay)
		waitState(t, p, time.Second, "non-positive retry waiter", func() bool {
			return p.RetryWaiting() == 1
		})
		// Fake timers with d <= 0 are due immediately but fire on Advance(0).
		assertNotDone(t, done, "non-positive timer fired before Advance(0)")
		fake.Advance(0)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("waitRetry(delay=%v) error = %v, want nil timeout", delay, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waitRetry(delay=%v) did not time out on Advance(0)", delay)
		}
		waitState(t, p, time.Second, "retry waiter dequeued", func() bool {
			return p.RetryWaiting() == 0
		})
	}
	if got := fake.Now(); !got.Equal(start) {
		t.Fatalf("fake.Now = %v, want unchanged %v", got, start)
	}
}

func TestShardedPoolFakeClockInjection(t *testing.T) {
	start := time.Unix(7000, 0).UTC()
	fake := clock.NewFake(start)
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	sp, err := newShardedPoolWithDeps(Options{
		Size:                1,
		OverloadRetryWindow: 10 * time.Millisecond,
		Clock:               fake,
		Logger:              discardLogger(),
	}, 2, deps)
	if err != nil {
		t.Fatal(err)
	}
	for i, sh := range sp.shards {
		if sh.clk != fake {
			t.Fatalf("shard %d clk = %T, want fake", i, sh.clk)
		}
		sh.retryBackoff = 10 * time.Millisecond
		sh.retryMaxBackoff = 10 * time.Millisecond
	}

	dones := make([]chan error, 2)
	dones[0] = make(chan error, 1)
	go func() {
		dones[0] <- sp.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, sp.shards[0], time.Second, "shard 0 retry waiter", func() bool {
		return sp.shards[0].RetryWaiting() == 1 && sp.shards[0].Stats().OverloadRetry == 1
	})

	dones[1] = make(chan error, 1)
	go func() {
		dones[1] <- sp.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, sp.shards[1], time.Second, "shard 1 retry waiter", func() bool {
		return sp.shards[1].RetryWaiting() == 1 && sp.shards[1].Stats().OverloadRetry == 1
	})

	fake.Advance(9 * time.Millisecond)
	for i, done := range dones {
		assertNotDone(t, done, "sharded waiter returned early")
		_ = i
	}
	fake.Advance(time.Millisecond)
	for i, done := range dones {
		select {
		case err := <-done:
			if !errors.Is(err, ants.ErrPoolOverload) {
				t.Fatalf("shard %d error = %v, want ErrPoolOverload", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("shard %d waiter did not expire on shared fake clock", i)
		}
	}
	st := sp.Stats()
	if st.OverloadRetry != 4 || st.OverloadReject != 2 || st.Active != 0 || st.RetryWaiting != 0 {
		t.Fatalf("ShardedStats() = %+v", st)
	}
	sp.ReleaseContext(context.Background())
}

func assertNotDone(t *testing.T, done <-chan error, msg string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s: unexpected result %v", msg, err)
	default:
	}
}
