package lograte

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestNowNano(t *testing.T) {
	if v := NowNano(nil); v <= 0 {
		t.Fatalf("NowNano(nil) = %d, want > 0", v)
	}
	fake := clock.NewFake(time.Unix(1234, 567))
	if got, want := NowNano(fake), fake.Now().UnixNano(); got != want {
		t.Fatalf("NowNano(fake) = %d, want %d", got, want)
	}
	epoch := clock.NewFake(time.Unix(0, 0))
	if got := NowNano(epoch); got != 1 {
		t.Fatalf("NowNano(epoch) = %d, want 1", got)
	}
}

func TestAllowWindowWithFakeClock(t *testing.T) {
	fake := clock.NewFake(time.Unix(1700000000, 0))
	var last atomic.Int64
	const window = time.Second

	if !AllowWindow(&last, fake.Now(), window) {
		t.Fatal("first event should be allowed")
	}
	if got, want := last.Load(), fake.Now().UnixNano(); got != want {
		t.Fatalf("last = %d, want %d", got, want)
	}

	fake.Advance(500 * time.Millisecond)
	if AllowWindow(&last, fake.Now(), window) {
		t.Fatal("event inside window should be suppressed")
	}
	fake.Advance(499 * time.Millisecond)
	if AllowWindow(&last, fake.Now(), window) {
		t.Fatal("event 999ms after window start should be suppressed")
	}
	fake.Advance(time.Millisecond)
	if !AllowWindow(&last, fake.Now(), window) {
		t.Fatal("event exactly at window boundary should be allowed")
	}
	if got, want := last.Load(), fake.Now().UnixNano(); got != want {
		t.Fatalf("last after boundary = %d, want %d", got, want)
	}
}

func TestAllowWindowEpochAndRollback(t *testing.T) {
	var last atomic.Int64
	window := time.Second

	// Epoch 0 is normalized to sentinel-safe 1.
	if !AllowWindow(&last, time.Unix(0, 0), window) {
		t.Fatal("epoch first event should be allowed")
	}
	if got := last.Load(); got != 1 {
		t.Fatalf("epoch last = %d, want 1", got)
	}
	if AllowWindow(&last, time.Unix(0, 0), window) {
		t.Fatal("same epoch instant should be suppressed")
	}

	// Clock rollback reopens the window and refreshes the stored timestamp.
	future := time.Unix(2000, 0)
	if !AllowWindow(&last, future, window) {
		t.Fatal("forward jump beyond window should be allowed")
	}
	rollback := time.Unix(1999, 0)
	if !AllowWindow(&last, rollback, window) {
		t.Fatal("clock rollback should reopen window")
	}
	if got := last.Load(); got != rollback.UnixNano() {
		t.Fatalf("rollback last = %d, want %d", got, rollback.UnixNano())
	}
	// Advanced from rollback within the window is still suppressed.
	if AllowWindow(&last, rollback.Add(100*time.Millisecond), window) {
		t.Fatal("event inside window after rollback should be suppressed")
	}
}

func TestAllowWindowBoundariesAndSaturation(t *testing.T) {
	window := time.Second

	// nil storage fails open.
	if !AllowWindow(nil, time.Unix(100, 0), window) {
		t.Fatal("nil last should fail open")
	}

	// Uninitialized last opens.
	var last atomic.Int64
	if !AllowWindow(&last, time.Unix(100, 0), window) {
		t.Fatal("zero last should open window")
	}
	// Zero window always opens; repeated same timestamp still updates via CAS.
	if !AllowWindow(&last, time.Unix(100, 0), 0) {
		t.Fatal("zero window should always open")
	}

	// int64 subtraction overflow must not look like an elapsed window.
	maxVal := int64(^uint64(0) >> 1)
	minVal := -maxVal - 1
	last.Store(minVal)
	if !AllowWindow(&last, time.Unix(0, maxVal), window) {
		t.Fatal("int64 range difference should open window without overflow")
	}
	if got := last.Load(); got != maxVal {
		t.Fatalf("saturated last = %d, want %d", got, maxVal)
	}
	// At the maximum representable timestamp no positive window can elapse.
	if AllowWindow(&last, time.Unix(0, maxVal), window) {
		t.Fatal("same saturated timestamp should stay suppressed")
	}
	// A rollback from saturated state reopens.
	if !AllowWindow(&last, time.Unix(0, minVal), window) {
		t.Fatal("rollback from saturated timestamp should open")
	}
	if got := last.Load(); got != minVal {
		t.Fatalf("last after saturated rollback = %d, want %d", got, minVal)
	}
}

func TestAllowWindowConcurrentCAS(t *testing.T) {
	const (
		workers = 32
		rounds  = 200
	)
	var last atomic.Int64
	window := time.Second
	now := time.Unix(3000, 0)

	for round := 0; round < rounds; round++ {
		at := now.Add(time.Duration(round) * 2 * time.Second)
		var wg sync.WaitGroup
		var allowed atomic.Int64
		start := make(chan struct{})
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if AllowWindow(&last, at, window) {
					allowed.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if got := allowed.Load(); got != 1 {
			t.Fatalf("round %d allowed = %d, want 1", round, got)
		}
	}
}

func TestAllowWindowConcurrentSameInstant(t *testing.T) {
	const workers = 64
	var last atomic.Int64
	now := time.Unix(4000, 0)

	var wg sync.WaitGroup
	var allowed atomic.Int64
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if AllowWindow(&last, now, time.Second) {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := allowed.Load(); got != 1 {
		t.Fatalf("allowed = %d, want 1", got)
	}
}

func BenchmarkAllowWindowDecision(b *testing.B) {
	var last atomic.Int64
	now := time.Unix(5000, 0)
	// Prime the window so the benchmark measures the rejected fast path.
	AllowWindow(&last, now, time.Hour)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = AllowWindow(&last, now, time.Hour)
	}
}

func BenchmarkAllowWindowOpenCAS(b *testing.B) {
	var last atomic.Int64
	now := time.Unix(5000, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Zero window always opens, exercising the CAS update path.
		_ = AllowWindow(&last, now, 0)
	}
}
