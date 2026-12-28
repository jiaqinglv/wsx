package lograte

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCoverageNowNanoFunc(t *testing.T) {
	if v := NowNanoFunc(nil); v <= 0 {
		t.Fatalf("NowNanoFunc(nil) = %d", v)
	}
	fixed := time.Unix(1234, 567)
	if got := NowNanoFunc(func() time.Time { return fixed }); got != fixed.UnixNano() {
		t.Fatalf("NowNanoFunc(fixed) = %d, want %d", got, fixed.UnixNano())
	}
	if got := NowNanoFunc(func() time.Time { return time.Unix(0, 0) }); got != 1 {
		t.Fatalf("NowNanoFunc(epoch) = %d, want 1", got)
	}
}

func TestCoverageRollbackToleranceCapped(t *testing.T) {
	if got := rollbackTolerance(0); got != 0 {
		t.Fatalf("rollbackTolerance(0) = %d", got)
	}
	if got := rollbackTolerance(10 * time.Second); got != uint64(defaultRollbackTolerance) {
		t.Fatalf("rollbackTolerance(10s) = %d, want %d", got, uint64(defaultRollbackTolerance))
	}
}

func TestCoverageAllowWindowCASFailures(t *testing.T) {
	base := time.Unix(9000, 0)
	window := time.Second
	run := func(name string, rounds int, setup func(*atomic.Int64), at time.Time, tol time.Duration) {
		t.Helper()
		for round := 0; round < rounds; round++ {
			var last atomic.Int64
			setup(&last)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_ = AllowWindowWithTolerance(&last, at, window, tol)
				}()
			}
			close(start)
			wg.Wait()
		}
		_ = name
	}
	// initial zero CAS failure
	run("zero", 500, func(l *atomic.Int64) {}, base, 0)
	// forward CAS failure
	run("forward", 500, func(l *atomic.Int64) { l.Store(base.UnixNano()) }, base.Add(2*time.Second), 0)
	// backward CAS failure
	run("backward", 500, func(l *atomic.Int64) { l.Store(base.UnixNano()) }, base.Add(-time.Second), 0)
}
