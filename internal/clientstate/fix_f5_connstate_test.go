package clientstate

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestF5SetAuthDeadlineClearsMonoAndStaysAtomic(t *testing.T) {
	s := NewConnState(ConnConnected, "c", true)
	deadline1 := time.Unix(1700000100, 0)
	deadline2 := time.Unix(1700000200, 0)

	if !s.SetAuthDeadline(deadline1, 123, true) {
		t.Fatal("SetAuthDeadline mono failed")
	}
	if rel, ok := s.AuthDeadlineMonoRel(); rel != 123 || !ok {
		t.Fatalf("mono = %d/%v, want 123/true", rel, ok)
	}
	if !s.SetAuthDeadline(deadline2, 456, false) {
		t.Fatal("SetAuthDeadline no-mono failed")
	}
	if rel, ok := s.AuthDeadlineMonoRel(); rel != 0 || ok {
		t.Fatalf("hasMono=false should clear mono flag: %d/%v", rel, ok)
	}
	snap := s.Snapshot()
	if !snap.HasAuthDeadline || !snap.AuthDeadline.Equal(deadline2) ||
		snap.AuthDeadlineMonoSet || snap.AuthDeadlineMonoRel != 0 {
		t.Fatalf("snapshot after no-mono deadline = %+v", snap)
	}

	// concurrent writer/reader: snapshot never mixes deadline A with cleared mono or deadline B with mono.
	var writers, readers sync.WaitGroup
	stop := make(chan struct{})
	var bad atomic.Bool
	for i := 0; i < 4; i++ {
		writers.Add(1)
		go func(i int) {
			defer writers.Done()
			for j := 0; j < 2000; j++ {
				if i%2 == 0 {
					s.SetAuthDeadline(deadline1, 11, true)
				} else {
					s.SetAuthDeadline(deadline2, 0, false)
				}
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				snap := s.Snapshot()
				if snap.HasAuthDeadline && snap.AuthDeadlineMonoSet {
					if !snap.AuthDeadline.Equal(deadline1) || snap.AuthDeadlineMonoRel != 11 {
						bad.Store(true)
					}
				}
				if snap.HasAuthDeadline && !snap.AuthDeadlineMonoSet {
					if !snap.AuthDeadline.Equal(deadline2) || snap.AuthDeadlineMonoRel != 0 {
						bad.Store(true)
					}
				}
			}
		}()
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	if bad.Load() {
		t.Fatal("snapshot observed mixed auth deadline/mono state")
	}
}

func TestF5CloseResultFirstNilRecorded(t *testing.T) {
	firstErr := errors.New("sentinel")
	var r CloseResult
	r.SetFirst(nil)
	if got := r.Get(); got != nil {
		t.Fatalf("Get after first nil = %v, want nil", got)
	}
	r.SetFirst(firstErr)
	if got := r.Get(); got != nil {
		t.Fatalf("first nil result overwritten by %v", got)
	}
	var r2 CloseResult
	r2.SetFirst(firstErr)
	r2.SetFirst(nil)
	if got := r2.Get(); got != firstErr {
		t.Fatalf("first error overwritten: %v", got)
	}
}

func TestF5LocalBudgetOverflowGuards(t *testing.T) {
	b := &LocalBudget{}
	b.SetLimit(10)
	if !b.Reserve(5) {
		t.Fatal("Reserve 5 failed")
	}
	if b.Reserve(math.MaxInt64) {
		t.Fatal("overflowing Reserve should be rejected")
	}
	if b.Used() != 5 || b.Anomalies() != 0 {
		t.Fatalf("after overflow guard: used=%d anomalies=%d", b.Used(), b.Anomalies())
	}

	limitedMax := &LocalBudget{}
	limitedMax.SetLimit(math.MaxInt64)
	if !limitedMax.Reserve(math.MaxInt64) {
		t.Fatal("Reserve exact max limit failed")
	}
	if limitedMax.Reserve(1) {
		t.Fatal("Reserve past max limit should fail")
	}
	if limitedMax.Used() != math.MaxInt64 {
		t.Fatalf("used = %d, want MaxInt64", limitedMax.Used())
	}

	var unlimited LocalBudget
	if !unlimited.Reserve(math.MaxInt64) {
		t.Fatal("unlimited Reserve MaxInt64 failed")
	}
	if unlimited.Reserve(1) {
		t.Fatal("unlimited Reserve overflow should fail")
	}
	if unlimited.Used() != math.MaxInt64 {
		t.Fatalf("unlimited used = %d, want MaxInt64", unlimited.Used())
	}
}
