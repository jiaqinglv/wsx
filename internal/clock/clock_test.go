package clock

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRealClockAndNilSafety(t *testing.T) {
	var c Clock = Real{}
	if _, ok := Default().(Real); !ok {
		t.Fatalf("Default() = %T, want Real", Default())
	}
	if _, ok := Or(nil).(Real); !ok {
		t.Fatalf("Or(nil) = %T, want Real", Or(nil))
	}
	fake := NewFake(time.Unix(100, 0))
	if got := Or(fake); got != fake {
		t.Fatalf("Or(fake) did not return the injected clock")
	}

	now := c.Now()
	if now.IsZero() {
		t.Fatal("Real.Now returned zero time")
	}
	if elapsed := c.Since(now.Add(-time.Hour)); elapsed < 59*time.Minute {
		t.Fatalf("Real.Since = %v, want >= 59m", elapsed)
	}

	// Stop true then false, and Reset while stopped reports false.
	timer := c.NewTimer(time.Hour)
	if timer.C() == nil {
		t.Fatal("Real timer channel is nil")
	}
	if !timer.Stop() {
		t.Fatal("first Stop() = false, want true")
	}
	if timer.Stop() {
		t.Fatal("second Stop() = true, want false")
	}
	if timer.Reset(5 * time.Millisecond) {
		t.Fatal("Reset on stopped timer = true, want false")
	}
	select {
	case <-timer.C():
	case <-time.After(2 * time.Second):
		t.Fatal("real timer did not fire after Reset")
	}
}

func TestFakeBasicsAndAdvance(t *testing.T) {
	var zero Fake
	if !zero.Now().IsZero() {
		t.Fatalf("zero Fake.Now = %v, want zero time", zero.Now())
	}
	if got := zero.Since(time.Time{}); got != 0 {
		t.Fatalf("zero Fake.Since = %v, want 0", got)
	}
	// Zero value supports timer creation too.
	zt := zero.NewTimer(time.Second)
	if _, ok := zt.(*fakeTimer); !ok {
		t.Fatalf("zero Fake.NewTimer returned %T", zt)
	}

	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	fake := NewFake(start)
	if !fake.Now().Equal(start) {
		t.Fatalf("Now = %v, want %v", fake.Now(), start)
	}
	if got := fake.Since(start); got != 0 {
		t.Fatalf("Since(start) = %v, want 0", got)
	}
	fake.Advance(1500 * time.Millisecond)
	if got, want := fake.Now(), start.Add(1500*time.Millisecond); !got.Equal(want) {
		t.Fatalf("Now after Advance = %v, want %v", got, want)
	}
	if got, want := fake.Since(start), 1500*time.Millisecond; got != want {
		t.Fatalf("Since after Advance = %v, want %v", got, want)
	}
	fake.Advance(0)
	if got, want := fake.Now(), start.Add(1500*time.Millisecond); !got.Equal(want) {
		t.Fatalf("Now after zero Advance = %v, want %v", got, want)
	}
}

func TestFakeAdvanceNegativePanics(t *testing.T) {
	fake := NewFake(time.Unix(0, 0))
	defer func() {
		if recover() == nil {
			t.Fatal("Advance(-1) did not panic")
		}
	}()
	fake.Advance(-time.Nanosecond)
}

func TestFakeTimersOrderAndValues(t *testing.T) {
	start := time.Unix(1000, 0).UTC()
	fake := NewFake(start)

	// Created out of order to verify chronological firing.
	late := fake.NewTimer(20 * time.Second)
	earlyA := fake.NewTimer(5 * time.Second)
	earlyB := fake.NewTimer(5 * time.Second)

	fake.Advance(4 * time.Second)
	assertNoFire(t, "late", late)
	assertNoFire(t, "earlyA", earlyA)
	assertNoFire(t, "earlyB", earlyB)

	// Timers with d <= 0 are due immediately at creation time; they fire on
	// the next Advance call, including Advance(0).
	atFour := fake.Now()
	zero := fake.NewTimer(0)
	neg := fake.NewTimer(-time.Second)
	assertNoFire(t, "zero", zero)
	assertNoFire(t, "neg", neg)
	fake.Advance(0)
	if got := <-zero.C(); !got.Equal(atFour) {
		t.Fatalf("zero timer fired at %v, want %v", got, atFour)
	}
	if got := <-neg.C(); !got.Equal(atFour.Add(-time.Second)) {
		t.Fatalf("negative timer fired at %v, want %v", got, atFour.Add(-time.Second))
	}

	// Jumping past both early timers delivers both at their exact deadlines.
	fake.Advance(6 * time.Second)
	if got := <-earlyA.C(); !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("earlyA fired at %v", got)
	}
	if got := <-earlyB.C(); !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("earlyB fired at %v", got)
	}
	assertNoFire(t, "late", late)

	fake.Advance(10 * time.Second)
	if got := <-late.C(); !got.Equal(start.Add(20 * time.Second)) {
		t.Fatalf("late fired at %v", got)
	}
	if got, want := fake.Now(), start.Add(20*time.Second); !got.Equal(want) {
		t.Fatalf("final Now = %v, want %v", got, want)
	}
}

func TestFakeTimerStopReset(t *testing.T) {
	start := time.Unix(2000, 0).UTC()
	fake := NewFake(start)

	timer := fake.NewTimer(10 * time.Second)
	if !timer.Stop() {
		t.Fatal("Stop active timer = false, want true")
	}
	if timer.Stop() {
		t.Fatal("Stop stopped timer = true, want false")
	}
	fake.Advance(20 * time.Second)
	// Channel must remain empty after a stopped timer passes its old deadline.
	select {
	case v := <-timer.C():
		t.Fatalf("stopped timer unexpectedly fired %v", v)
	default:
	}

	// Reset stopped timer returns false and arms it from the current time.
	if timer.Reset(3 * time.Second) {
		t.Fatal("Reset stopped timer = true, want false")
	}
	if !timer.Reset(4 * time.Second) {
		t.Fatal("Reset active timer = false, want true")
	}

	// Reset while active reschedules to the latest deadline.
	fake.Advance(3 * time.Second)
	select {
	case v := <-timer.C():
		t.Fatalf("rescheduled timer fired early at %v", v)
	default:
	}
	fake.Advance(time.Second)
	if got, want := <-timer.C(), start.Add(24*time.Second); !got.Equal(want) {
		t.Fatalf("rescheduled timer fired at %v, want %v", got, want)
	}

	// Reset after firing returns false and re-arms; unread channel is replaced
	// with the new deadline when it fires.
	if timer.Reset(2 * time.Second) {
		t.Fatal("Reset expired timer = true, want false")
	}
	fake.Advance(2 * time.Second)
	// Intentionally do not drain yet, then reset and fire again.
	if timer.Reset(5 * time.Second) {
		t.Fatal("Reset unread-but-expired timer = true, want false")
	}
	fake.Advance(5 * time.Second)
	if got, want := <-timer.C(), start.Add(31*time.Second); !got.Equal(want) {
		t.Fatalf("refired timer = %v, want %v", got, want)
	}
	// Channel now empty after read.
	select {
	case v := <-timer.C():
		t.Fatalf("timer fired twice: %v", v)
	default:
	}
}

func TestFakeConcurrentAccess(t *testing.T) {
	fake := NewFake(time.Unix(3000, 0))
	const workers = 8
	const iterations = 200
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				_ = fake.Now()
				_ = fake.Since(fake.Now().Add(-time.Second))
				timer := fake.NewTimer(time.Duration(i%5) * time.Second)
				if i%2 == 0 {
					timer.Stop()
				}
				timer.Reset(time.Duration(id+i%3) * time.Second)
				fake.Advance(time.Duration(i%4) * time.Second)
				select {
				case <-timer.C():
				default:
				}
				timer.Stop()
			}
		}(w)
	}
	wg.Wait()
	if fake.Now().Before(time.Unix(3000, 0)) {
		t.Fatalf("fake time moved backwards: %v", fake.Now())
	}
}

func assertNoFire(t *testing.T, name string, source interface {
	C() <-chan time.Time
}) {
	t.Helper()
	select {
	case v := <-source.C():
		t.Fatalf("%s unexpectedly fired at %v", name, v)
	default:
	}
}

func TestRealTickerAndAfterFunc(t *testing.T) {
	c := Real{}
	ticker := c.NewTicker(5 * time.Millisecond)
	if ticker.C() == nil {
		t.Fatal("Real ticker channel is nil")
	}
	select {
	case <-ticker.C():
	case <-time.After(2 * time.Second):
		t.Fatal("real ticker did not tick")
	}
	ticker.Stop()
	ticker.Stop() // idempotent
	// Drain a tick that may have been buffered around Stop, then ensure no
	// further ticks arrive.
	select {
	case <-ticker.C():
	default:
	}
	select {
	case v := <-ticker.C():
		t.Fatalf("ticker fired after Stop at %v", v)
	case <-time.After(25 * time.Millisecond):
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Real.NewTicker(0) did not panic")
			}
		}()
		c.NewTicker(0)
	}()

	fired := make(chan struct{})
	stopFired := c.AfterFunc(-time.Second, func() { close(fired) })
	select {
	case <-fired:
	case <-time.After(2 * time.Second):
		t.Fatal("real AfterFunc did not fire")
	}
	if stopFired() {
		t.Fatal("Stop after real callback ran = true, want false")
	}
	if stopFired() {
		t.Fatal("second Stop after real callback ran = true, want false")
	}

	never := make(chan struct{}, 1)
	stop := c.AfterFunc(time.Hour, func() { never <- struct{}{} })
	if !stop() {
		t.Fatal("first real Stop = false, want true")
	}
	if stop() {
		t.Fatal("second real Stop = true, want false")
	}
	select {
	case <-never:
		t.Fatal("stopped real AfterFunc ran")
	default:
	}
}

func TestFakeTicker(t *testing.T) {
	var zero Fake
	zt := zero.NewTicker(time.Second)
	if _, ok := zt.(*fakeTicker); !ok {
		t.Fatalf("zero Fake.NewTicker returned %T", zt)
	}
	if zt.C() == nil {
		t.Fatal("zero Fake ticker channel is nil")
	}
	zt.Stop()

	start := time.Unix(4000, 0).UTC()
	fake := NewFake(start)
	ticker := fake.NewTicker(5 * time.Second)
	assertNoFire(t, "ticker", ticker)

	fake.Advance(4 * time.Second)
	assertNoFire(t, "ticker", ticker)
	fake.Advance(time.Second)
	if got := <-ticker.C(); !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("first tick = %v, want %v", got, start.Add(5*time.Second))
	}
	assertNoFire(t, "ticker", ticker)

	// Advancing across two ticks without draining keeps only the latest tick.
	fake.Advance(10 * time.Second)
	if got := <-ticker.C(); !got.Equal(start.Add(15 * time.Second)) {
		t.Fatalf("merged ticks = %v, want %v", got, start.Add(15*time.Second))
	}
	assertNoFire(t, "ticker", ticker)

	fake.Advance(4 * time.Second)
	assertNoFire(t, "ticker", ticker)
	fake.Advance(time.Second)
	if got := <-ticker.C(); !got.Equal(start.Add(20 * time.Second)) {
		t.Fatalf("fourth tick = %v, want %v", got, start.Add(20*time.Second))
	}
	if got, want := fake.Now(), start.Add(20*time.Second); !got.Equal(want) {
		t.Fatalf("Now after ticks = %v, want %v", got, want)
	}

	ticker.Stop()
	ticker.Stop() // idempotent
	fake.Advance(20 * time.Second)
	assertNoFire(t, "stopped ticker", ticker)
}

func TestFakeTickerNonPositive(t *testing.T) {
	start := time.Unix(4500, 0).UTC()
	fake := NewFake(start)
	zeroTicker := fake.NewTicker(0)
	negTicker := fake.NewTicker(-2 * time.Second)
	base := fake.Now()
	assertNoFire(t, "zero ticker", zeroTicker)
	assertNoFire(t, "negative ticker", negTicker)

	fake.Advance(0)
	if got := <-zeroTicker.C(); !got.Equal(base) {
		t.Fatalf("zero ticker tick = %v, want %v", got, base)
	}
	if got := <-negTicker.C(); !got.Equal(base.Add(-2 * time.Second)) {
		t.Fatalf("negative ticker tick = %v, want %v", got, base.Add(-2*time.Second))
	}
	if got, want := fake.Now(), base; !got.Equal(want) {
		t.Fatalf("Now after non-positive ticks = %v, want %v", got, want)
	}

	// Non-positive tickers are one-shot and never fire again.
	fake.Advance(5 * time.Second)
	assertNoFire(t, "zero ticker later", zeroTicker)
	assertNoFire(t, "negative ticker later", negTicker)
	zeroTicker.Stop()
	negTicker.Stop() // stopping inactive ticker is a no-op
}

func TestFakeAfterFuncOrderingAndTieBreak(t *testing.T) {
	start := time.Unix(5000, 0).UTC()
	fake := NewFake(start)
	var order []string
	var observed []time.Time

	fake.AfterFunc(10*time.Second, func() {
		order = append(order, "late")
		observed = append(observed, fake.Now())
	})
	fake.AfterFunc(4*time.Second, func() {
		order = append(order, "tieA")
		observed = append(observed, fake.Now())
	})
	fake.AfterFunc(4*time.Second, func() {
		order = append(order, "tieB")
		observed = append(observed, fake.Now())
	})

	fake.Advance(3 * time.Second)
	if len(order) != 0 {
		t.Fatalf("callbacks fired early: %v", order)
	}
	fake.Advance(time.Second)
	if len(order) != 2 || order[0] != "tieA" || order[1] != "tieB" {
		t.Fatalf("tie order = %v, want [tieA tieB]", order)
	}
	for i, got := range observed {
		if want := start.Add(4 * time.Second); !got.Equal(want) {
			t.Fatalf("callback %d observed %v, want %v", i, got, want)
		}
	}
	fake.Advance(6 * time.Second)
	if len(order) != 3 || order[2] != "late" {
		t.Fatalf("late order = %v, want [tieA tieB late]", order)
	}
	if got, want := observed[2], start.Add(10*time.Second); !got.Equal(want) {
		t.Fatalf("late callback observed %v, want %v", got, want)
	}
	if got, want := fake.Now(), start.Add(10*time.Second); !got.Equal(want) {
		t.Fatalf("Now = %v, want %v", got, want)
	}
}

func TestFakeCrossTypeOrderAndTieBreak(t *testing.T) {
	start := time.Unix(6000, 0).UTC()
	fake := NewFake(start)
	var order []string

	timer := fake.NewTimer(2 * time.Second)
	fake.AfterFunc(2*time.Second, func() {
		select {
		case v := <-timer.C():
			if !v.Equal(start.Add(2 * time.Second)) {
				order = append(order, "cb1-bad-timer")
			} else {
				order = append(order, "cb1-ok")
			}
		default:
			order = append(order, "cb1-missing-timer")
		}
	})
	ticker := fake.NewTicker(2 * time.Second)
	fake.AfterFunc(2*time.Second, func() {
		select {
		case v := <-ticker.C():
			if !v.Equal(start.Add(2 * time.Second)) {
				order = append(order, "cb2-bad-ticker")
			} else {
				order = append(order, "cb2-ok")
			}
		default:
			order = append(order, "cb2-missing-ticker")
		}
	})

	// Creation order: timer (seq1), cb1 (seq2), ticker (seq3), cb2 (seq4).
	// cb1 must run before the ticker fires, cb2 must observe the tick.
	fake.Advance(2 * time.Second)
	if len(order) != 2 || order[0] != "cb1-ok" || order[1] != "cb2-ok" {
		t.Fatalf("cross-type order = %v, want [cb1-ok cb2-ok]", order)
	}
	ticker.Stop()
}

func TestFakeAfterFuncStopAndNonPositive(t *testing.T) {
	start := time.Unix(7000, 0).UTC()
	fake := NewFake(start)

	ran := false
	stop := fake.AfterFunc(5*time.Second, func() { ran = true })
	if !stop() {
		t.Fatal("first Stop = false, want true")
	}
	if stop() {
		t.Fatal("second Stop = true, want false")
	}
	fake.Advance(6 * time.Second)
	if ran {
		t.Fatal("stopped callback ran")
	}

	nowBefore := fake.Now()
	var order []string
	var observed []time.Time
	fake.AfterFunc(-2*time.Second, func() {
		order = append(order, "neg")
		observed = append(observed, fake.Now())
	})
	fake.AfterFunc(0, func() {
		order = append(order, "zeroA")
		observed = append(observed, fake.Now())
	})
	stopZeroB := fake.AfterFunc(0, func() {
		order = append(order, "zeroB")
		observed = append(observed, fake.Now())
	})
	fake.Advance(0)
	if len(order) != 3 || order[0] != "neg" || order[1] != "zeroA" || order[2] != "zeroB" {
		t.Fatalf("non-positive order = %v, want [neg zeroA zeroB]", order)
	}
	for i, got := range observed {
		if !got.Equal(nowBefore) {
			t.Fatalf("non-positive callback %d observed %v, want %v", i, got, nowBefore)
		}
	}
	if stopZeroB() {
		t.Fatal("Stop after callback ran = true, want false")
	}

	var firedNow time.Time
	stopFired := fake.AfterFunc(time.Second, func() { firedNow = fake.Now() })
	fake.Advance(time.Second)
	if want := nowBefore.Add(time.Second); !firedNow.Equal(want) {
		t.Fatalf("callback observed %v, want %v", firedNow, want)
	}
	if stopFired() {
		t.Fatal("Stop on expired callback = true, want false")
	}
}

func TestFakeAfterFuncCallbackCanMutateAndReenter(t *testing.T) {
	start := time.Unix(8000, 0).UTC()
	fake := NewFake(start)
	var order []string
	pendingRan := false
	var stopPending StopFunc

	fake.AfterFunc(time.Second, func() {
		order = append(order, "first")
		if !stopPending() {
			order = append(order, "stopPending-failed")
		}
		fake.AfterFunc(0, func() { order = append(order, "child") })
	})
	stopPending = fake.AfterFunc(2*time.Second, func() { pendingRan = true })
	fake.AfterFunc(3*time.Second, func() {
		order = append(order, "outer3")
		fake.Advance(5 * time.Second)
		order = append(order, "outer3-done")
	})
	fake.AfterFunc(4*time.Second, func() { order = append(order, "inner4") })
	fake.AfterFunc(7*time.Second, func() { order = append(order, "inner7") })
	fake.AfterFunc(9*time.Second, func() { order = append(order, "outer9") })

	fake.Advance(10 * time.Second)
	if pendingRan {
		t.Fatal("callback stopped from another callback ran")
	}
	want := []string{"first", "child", "outer3", "inner4", "inner7", "outer3-done", "outer9"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
	if got, wantNow := fake.Now(), start.Add(10*time.Second); !got.Equal(wantNow) {
		t.Fatalf("Now after reentrant Advance = %v, want %v", got, wantNow)
	}
}

func TestFakeConcurrentTickerAfterFuncAccess(t *testing.T) {
	fake := NewFake(time.Unix(9000, 0))
	const workers = 8
	const iterations = 100
	var callbacks int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				ticker := fake.NewTicker(time.Duration(i%5+1) * time.Second)
				stop := fake.AfterFunc(time.Duration(i%4)*time.Second, func() {
					atomic.AddInt64(&callbacks, 1)
				})
				if i%3 == 0 {
					stop()
				}
				if i%2 == 0 {
					ticker.Stop()
				}
				fake.Advance(time.Duration(i%3) * time.Second)
				timer := fake.NewTimer(time.Duration(i%2) * time.Second)
				timer.Reset(time.Duration(id%3) * time.Second)
				timer.Stop()
				ticker.Stop()
				stop()
				select {
				case <-ticker.C():
				default:
				}
				select {
				case <-timer.C():
				default:
				}
			}
		}(w)
	}
	wg.Wait()
	if fake.Now().Before(time.Unix(9000, 0)) {
		t.Fatalf("fake time moved backwards: %v", fake.Now())
	}
}

func TestFakeNoGoroutineLeaks(t *testing.T) {
	before := runtime.NumGoroutine()
	fake := NewFake(time.Unix(10000, 0))
	tickers := make([]Ticker, 0, 1000)
	for i := 0; i < 1000; i++ {
		fake.NewTimer(time.Second)
		tickers = append(tickers, fake.NewTicker(time.Second))
		stop := fake.AfterFunc(time.Second, func() {})
		if i%2 == 0 {
			stop()
		}
	}
	fake.Advance(time.Second)
	for _, ticker := range tickers {
		ticker.Stop()
	}
	fake.Advance(time.Hour)
	after := runtime.NumGoroutine()
	if after > before+2 {
		t.Fatalf("goroutine count grew from %d to %d", before, after)
	}
}
