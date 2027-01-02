package framepool

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestPutRejectsForeignShiftedAndDuplicate(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatal(err)
	}

	// Foreign slices are never accepted.
	if p.Put(make([]byte, 4)) {
		t.Fatal("Put accepted foreign slice")
	}

	buf := p.Acquire(4)
	// A shifted view of a checked-out buffer starts at a different byte and is foreign.
	if p.Put(buf[1:]) {
		t.Fatal("Put accepted shifted foreign view")
	}
	if !p.Put(buf) {
		t.Fatal("Put rejected checked-out buffer")
	}
	// Immediate duplicate Put of the same slice must be rejected (no double free).
	if p.Put(buf) {
		t.Fatal("duplicate Put accepted")
	}
	st := p.Stats()
	want := Stats{Acquire: 1, Put: 4, Release: 1, Discard: 3, CurrentBuffers: 1, CurrentBytes: 4}
	if st != want {
		t.Fatalf("stats = %+v, want %+v", st, want)
	}
	if got := len(p.free); got != 1 {
		t.Fatalf("free buffers = %d, want 1", got)
	}
	reused := p.Acquire(4)
	if &reused[0] != &buf[0] {
		t.Fatal("expected retained buffer to be reused")
	}
}

func TestPutRejectedBufferCanRetryAfterSpaceFrees(t *testing.T) {
	p, err := New(Config{MaxBuffers: 1, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	a := p.Acquire(4)
	b := p.Acquire(4)
	if !p.Put(a) {
		t.Fatal("first Put rejected")
	}
	if p.Put(b) {
		t.Fatal("second Put should be rejected by MaxBuffers")
	}
	// Draining the free slot allows the still-checked-out buffer to be retried.
	drained := p.Acquire(4)
	if &drained[0] != &a[0] {
		t.Fatal("expected a to be reacquired")
	}
	if !p.Put(b) {
		t.Fatal("retry Put after space freed was rejected")
	}
}

func TestConcurrentDoublePutOnlyOneRelease(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	buf := p.Acquire(4)
	ptr := &buf[0]
	const workers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	var releases atomic.Int32
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if p.Put(buf) {
				releases.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := releases.Load(); got != 1 {
		t.Fatalf("successful Puts = %d, want 1", got)
	}
	st := p.Stats()
	if st.Put != workers || st.Release != 1 || st.Discard != workers-1 || st.CurrentBuffers != 1 || st.CurrentBytes != 4 {
		t.Fatalf("stats after concurrent double Put = %+v", st)
	}
	if got := len(p.free); got != 1 {
		t.Fatalf("free buffers = %d, want 1", got)
	}
	again := p.Acquire(4)
	if &again[0] != ptr {
		t.Fatal("expected single retained buffer to be reused")
	}
}
