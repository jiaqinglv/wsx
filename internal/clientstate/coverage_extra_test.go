package clientstate

import (
	"testing"
	"time"
)

func TestCoverageEnsureAuthDeadlinePreservesPendingMono(t *testing.T) {
	s := &ConnState{}
	s.authDeadline.Store(&authDeadlineState{monoRel: 7, monoSet: true})
	want := time.Unix(100, 0)
	if got := s.EnsureAuthDeadline(want, 0, false); !got.Equal(want) {
		t.Fatalf("EnsureAuthDeadline = %v, want %v", got, want)
	}
	if rel, ok := s.AuthDeadlineMonoRel(); !ok || rel != 7 {
		t.Fatalf("mono = %d,%v want 7,true", rel, ok)
	}
}

func TestCoverageSetAuthDeadlineMonoUpdatesExisting(t *testing.T) {
	s := &ConnState{}
	if got := s.EnsureAuthDeadline(time.Unix(100, 0), 5, true); !got.Equal(time.Unix(100, 0)) {
		t.Fatalf("EnsureAuthDeadline = %v", got)
	}
	s.SetAuthDeadlineMono(99, true)
	rel, ok := s.AuthDeadlineMonoRel()
	if !ok || rel != 99 {
		t.Fatalf("mono after set = %d,%v want 99,true", rel, ok)
	}
	if deadline, ok := s.AuthDeadline(); !ok || !deadline.Equal(time.Unix(100, 0)) {
		t.Fatalf("deadline lost after mono update = %v,%v", deadline, ok)
	}
}

func TestCoverageOutboxQueueGrowCapAndShrink(t *testing.T) {
	q := NewOutboxQueue[int](6)
	for i := 0; i < 6; i++ {
		if !q.TryEnqueue(i) {
			t.Fatalf("enqueue %d failed", i)
		}
	}
	if q.TryEnqueue(99) {
		t.Fatal("enqueue beyond capacity should fail")
	}
	direct := &OutboxQueue[int]{enabled: true, capacity: 2, buf: make([]int, 2), size: 1}
	direct.growLocked()
	if len(direct.buf) != 2 {
		t.Fatalf("grow at capacity changed buffer len to %d", len(direct.buf))
	}

	big := NewOutboxQueue[int](32)
	for i := 0; i < 17; i++ {
		if !big.TryEnqueue(i) {
			t.Fatalf("big enqueue %d failed", i)
		}
	}
	for i := 0; i < 17; i++ {
		if v, ok := big.TryDequeue(); !ok || v != i {
			t.Fatalf("big dequeue %d = %d,%v", i, v, ok)
		}
	}
	big.mu.Lock()
	if big.buf != nil || big.head != 0 {
		t.Fatalf("shrink did not release buf: len=%d head=%d", len(big.buf), big.head)
	}
	drained := big.drainLocked()
	big.mu.Unlock()
	if drained != nil {
		t.Fatalf("empty ring drain = %v", drained)
	}

	chq := NewOutboxQueue[int](2)
	chq.Recv()
	if !chq.TryEnqueue(1) || !chq.TryEnqueue(2) {
		t.Fatal("channel enqueue failed")
	}
	got := chq.Drain()
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("channel drain = %v", got)
	}
	if again := chq.Drain(); again != nil {
		t.Fatalf("channel drain again = %v", again)
	}
}
