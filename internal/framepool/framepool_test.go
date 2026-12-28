package framepool

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestNewConfigValidation(t *testing.T) {
	invalid := []Config{
		{MaxBuffers: 0, MaxBufferBytes: 8, MaxTotalBytes: 16},
		{MaxBuffers: -1, MaxBufferBytes: 8, MaxTotalBytes: 16},
		{MaxBuffers: 1, MaxBufferBytes: 0, MaxTotalBytes: 16},
		{MaxBuffers: 1, MaxBufferBytes: -1, MaxTotalBytes: 16},
		{MaxBuffers: 1, MaxBufferBytes: 8, MaxTotalBytes: 0},
		{MaxBuffers: 1, MaxBufferBytes: 8, MaxTotalBytes: -1},
	}
	for i, cfg := range invalid {
		p, err := New(cfg)
		if p != nil {
			t.Fatalf("case %d: expected nil pool, got %#v", i, p)
		}
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("case %d: expected ErrInvalidConfig, got %v", i, err)
		}
	}

	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p == nil {
		t.Fatal("expected non-nil pool")
	}
	if got := p.Stats(); got != (Stats{}) {
		t.Fatalf("expected zero stats, got %+v", got)
	}

	// MaxTotalBytes smaller than MaxBufferBytes is valid; oversized-for-total
	// buffers are simply discarded by Put.
	smallTotal, err := New(Config{MaxBuffers: 1, MaxBufferBytes: 8, MaxTotalBytes: 4})
	if err != nil {
		t.Fatalf("unexpected error for small total: %v", err)
	}
	buf := smallTotal.Acquire(8)
	if len(buf) != 8 {
		t.Fatalf("expected len 8, got %d", len(buf))
	}
	if smallTotal.Put(buf) {
		t.Fatal("expected Put to discard buffer exceeding MaxTotalBytes")
	}
}

func TestZeroValuePoolIsDisabled(t *testing.T) {
	var p Pool
	if got := p.Acquire(1); got != nil {
		t.Fatalf("expected nil from zero-value Acquire, got %v", got)
	}
	if got := p.Acquire(0); got != nil {
		t.Fatalf("expected nil for zero size, got %v", got)
	}
	if p.Put(make([]byte, 1)) {
		t.Fatal("expected zero-value Put to discard")
	}
	got := p.Stats()
	want := Stats{Put: 1, Discard: 2}
	if got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
}

func TestAcquireSizes(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}

	if b := p.Acquire(0); b != nil {
		t.Fatalf("Acquire(0) = %v, want nil", b)
	}
	if b := p.Acquire(-3); b != nil {
		t.Fatalf("Acquire(-3) = %v, want nil", b)
	}
	if got := p.Stats(); got != (Stats{}) {
		t.Fatalf("zero/negative sizes changed stats: %+v", got)
	}

	if b := p.Acquire(9); b != nil {
		t.Fatalf("Acquire(9) = %v, want nil", b)
	}
	got := p.Stats()
	if got != (Stats{Discard: 1}) {
		t.Fatalf("stats after oversized acquire = %+v", got)
	}

	b := p.Acquire(8)
	if b == nil {
		t.Fatal("Acquire(8) returned nil")
	}
	if len(b) != 8 || cap(b) < 8 {
		t.Fatalf("len/cap = %d/%d, want 8/>=8", len(b), cap(b))
	}
	for i, v := range b {
		if v != 0 {
			t.Fatalf("fresh buffer byte %d = %d, want 0", i, v)
		}
	}
	got = p.Stats()
	want := Stats{Acquire: 1, Discard: 1}
	if got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
}

func TestReuseAndClearOnPut(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}

	b := p.Acquire(8)
	for i := range b {
		b[i] = 0xff
	}
	if !p.Put(b) {
		t.Fatal("expected Put to accept buffer")
	}
	got := p.Stats()
	want := Stats{Acquire: 1, Put: 1, Release: 1, CurrentBuffers: 1, CurrentBytes: 8}
	if got != want {
		t.Fatalf("stats after Put = %+v, want %+v", got, want)
	}

	// Reused buffer has len == requested size, retains capacity, and the full
	// capacity (including spare capacity) was zeroed on Put.
	reused := p.Acquire(4)
	if len(reused) != 4 || cap(reused) != 8 {
		t.Fatalf("reused len/cap = %d/%d, want 4/8", len(reused), cap(reused))
	}
	if !allZero(reused[:cap(reused)]) {
		t.Fatal("reused buffer was not fully cleared")
	}

	// Dirty the spare capacity, then Put a shorter view of the buffer. Put must
	// clear the entire capacity, not just len.
	full := reused[:cap(reused)]
	for i := range full {
		full[i] = 0xaa
	}
	if !p.Put(reused[:2]) {
		t.Fatal("expected Put of shortened view to accept")
	}
	again := p.Acquire(8)
	if !allZero(again) {
		t.Fatal("Put did not clear full capacity of shortened view")
	}
	got = p.Stats()
	want = Stats{Acquire: 3, Reuse: 2, Put: 2, Release: 2, CurrentBuffers: 0, CurrentBytes: 0}
	if got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
}

func TestClearOnPutDisabled(t *testing.T) {
	p, err := New(Config{MaxBuffers: 1, MaxBufferBytes: 4, MaxTotalBytes: 4, ClearOnPut: false})
	if err != nil {
		t.Fatal(err)
	}
	b := p.Acquire(4)
	for i := range b {
		b[i] = 0x5a
	}
	if !p.Put(b) {
		t.Fatal("expected Put to accept")
	}
	reused := p.Acquire(4)
	for i, v := range reused {
		if v != 0x5a {
			t.Fatalf("byte %d = %#x, want 0x5a when ClearOnPut is false", i, v)
		}
	}
}

func TestFirstFitReuseSkipsTooSmallBuffer(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}
	small := p.Acquire(4)
	large := p.Acquire(8)
	if !p.Put(small) || !p.Put(large) {
		t.Fatal("expected both Puts to succeed")
	}

	got := p.Acquire(8)
	if len(got) != 8 || cap(got) != 8 {
		t.Fatalf("expected the cap-8 buffer, got len/cap %d/%d", len(got), cap(got))
	}
	if got := p.Acquire(2); cap(got) != 4 {
		t.Fatalf("expected the cap-4 buffer to be reused next, got cap %d", cap(got))
	}
}

func TestPutDiscardPaths(t *testing.T) {
	p, err := New(Config{MaxBuffers: 1, MaxBufferBytes: 8, MaxTotalBytes: 16, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}

	if p.Put(nil) {
		t.Fatal("Put(nil) = true, want false")
	}
	if p.Put([]byte{}) {
		t.Fatal("Put(empty) = true, want false")
	}
	if p.Put(make([]byte, 9)) {
		t.Fatal("Put(over max buffer bytes) = true, want false")
	}
	for _, retained := range p.freeBacking() {
		if retained != nil {
			t.Fatal("discarded buffers were retained")
		}
	}

	// Count limit: first accepted, second rejected due MaxBuffers.
	a := p.Acquire(4)
	b := p.Acquire(4)
	if !p.Put(a) {
		t.Fatal("expected first Put accepted")
	}
	b[0] = 0x7f
	if p.Put(b) {
		t.Fatal("expected Put rejected by MaxBuffers")
	}
	if b[0] != 0x7f {
		t.Fatal("rejected Put modified the caller's buffer")
	}
	stats := p.Stats()
	want := Stats{
		Acquire:        2,
		Reuse:          0,
		Put:            5,
		Release:        1,
		Discard:        4,
		CurrentBuffers: 1,
		CurrentBytes:   4,
	}
	if stats != want {
		t.Fatalf("stats = %+v, want %+v", stats, want)
	}

	// Total bytes limit.
	tp, err := New(Config{MaxBuffers: 4, MaxBufferBytes: 8, MaxTotalBytes: 12, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}
	first := tp.Acquire(8)
	second := tp.Acquire(8)
	if !tp.Put(first) {
		t.Fatal("expected first Put accepted")
	}
	if tp.Put(second) {
		t.Fatal("expected second Put rejected by MaxTotalBytes")
	}
	stats = tp.Stats()
	want = Stats{
		Acquire:        2,
		Put:            2,
		Release:        1,
		Discard:        1,
		CurrentBuffers: 1,
		CurrentBytes:   8,
	}
	if stats != want {
		t.Fatalf("stats = %+v, want %+v", stats, want)
	}
}

func TestLargeBufferNotRetained(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	huge := make([]byte, 16)
	if p.Put(huge) {
		t.Fatal("large buffer should not be retained")
	}
	if p.Stats().CurrentBuffers != 0 || p.Stats().CurrentBytes != 0 {
		t.Fatalf("large buffer affected occupancy: %+v", p.Stats())
	}
	if p.Acquire(8) == nil {
		t.Fatal("pool should still serve normal buffers")
	}
	if p.Acquire(9) != nil {
		t.Fatal("oversized Acquire should fail")
	}
}

func TestStatsMonotonic(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 4, MaxTotalBytes: 8, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}
	prev := p.Stats()
	check := func(step string) {
		t.Helper()
		cur := p.Stats()
		if cur.Acquire < prev.Acquire || cur.Reuse < prev.Reuse ||
			cur.Put < prev.Put || cur.Release < prev.Release ||
			cur.Discard < prev.Discard {
			t.Fatalf("%s: counters decreased: prev=%+v cur=%+v", step, prev, cur)
		}
		if cur.CurrentBuffers > 2 || cur.CurrentBytes > 8 || cur.CurrentBuffers < 0 || cur.CurrentBytes < 0 {
			t.Fatalf("%s: occupancy out of bounds: %+v", step, cur)
		}
		prev = cur
	}

	b := p.Acquire(4)
	check("fresh acquire")
	p.Put(b)
	check("put")
	b = p.Acquire(2)
	check("reuse acquire")
	p.Put(b)
	check("second put")
	_ = p.Acquire(5)
	check("oversized acquire")
	a, c := p.Acquire(4), p.Acquire(4)
	p.Put(a)
	p.Put(c) // rejected by count
	check("overflow put")
	p.Put(nil)
	check("nil put")
}

func TestNoReferenceLeakage(t *testing.T) {
	p, err := New(Config{MaxBuffers: 2, MaxBufferBytes: 8, MaxTotalBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	a := p.Acquire(8)
	b := p.Acquire(8)
	if !p.Put(a) || !p.Put(b) {
		t.Fatal("expected both Puts accepted")
	}
	first := p.Acquire(8)
	firstPtr := &first[0]
	for _, retained := range p.free {
		if retained != nil && &retained[:1][0] == firstPtr {
			t.Fatal("pool retained a reference to a checked-out buffer")
		}
	}
	second := p.Acquire(8)
	secondPtr := &second[0]
	if firstPtr == secondPtr {
		t.Fatal("pool handed out the same backing buffer twice")
	}
	for _, retained := range p.freeBacking() {
		if retained != nil {
			t.Fatal("pool free backing array retained a stale slice")
		}
	}

	// A rejected Put must not store any reference to the caller's buffer.
	rp, err := New(Config{MaxBuffers: 1, MaxBufferBytes: 4, MaxTotalBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	foreign := make([]byte, 4, 8)
	if rp.Put(foreign) {
		t.Fatal("expected cap-8 buffer rejected")
	}
	for _, retained := range rp.freeBacking() {
		if retained != nil {
			t.Fatalf("rejected buffer retained: %v", retained)
		}
	}
}

func TestConcurrentAcquirePut(t *testing.T) {
	const (
		workers    = 8
		iterations = 200
	)
	p, err := New(Config{MaxBuffers: 16, MaxBufferBytes: 64, MaxTotalBytes: 256, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	done := make(chan struct{})
	var statsWG sync.WaitGroup

	statsWG.Add(1)
	go func() {
		defer statsWG.Done()
		prev := p.Stats()
		for {
			select {
			case <-done:
				return
			default:
			}
			cur := p.Stats()
			if cur.Acquire < prev.Acquire || cur.Put < prev.Put ||
				cur.Discard < prev.Discard || cur.Release < prev.Release {
				select {
				case errCh <- fmt.Errorf("non-monotonic stats prev=%+v cur=%+v", prev, cur):
				default:
				}
				return
			}
			if cur.CurrentBuffers < 0 || cur.CurrentBuffers > 16 ||
				cur.CurrentBytes < 0 || cur.CurrentBytes > 256 {
				select {
				case errCh <- fmt.Errorf("stats out of bounds: %+v", cur):
				default:
				}
				return
			}
			prev = cur
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				size := (id*iterations+i)%64 + 1
				buf := p.Acquire(size)
				if buf == nil {
					select {
					case errCh <- fmt.Errorf("worker %d: Acquire(%d) returned nil", id, size):
					default:
					}
					return
				}
				if len(buf) != size {
					select {
					case errCh <- fmt.Errorf("worker %d: len=%d want %d", id, len(buf), size):
					default:
					}
					return
				}
				if !allZero(buf) {
					select {
					case errCh <- fmt.Errorf("worker %d: reused buffer was not clear", id):
					default:
					}
					return
				}
				pat := byte(id + 1)
				for j := range buf {
					buf[j] = pat
				}
				for j, v := range buf {
					if v != pat {
						select {
						case errCh <- fmt.Errorf("worker %d: buffer alias at %d: %#x != %#x", id, j, v, pat):
						default:
						}
						return
					}
				}
				p.Put(buf)
			}
		}(w)
	}

	wg.Wait()
	close(done)
	statsWG.Wait()
	close(errCh)
	for e := range errCh {
		t.Error(e)
	}
	stats := p.Stats()
	if stats.Acquire != workers*iterations {
		t.Fatalf("Acquire = %d, want %d", stats.Acquire, workers*iterations)
	}
	if stats.Put != workers*iterations {
		t.Fatalf("Put = %d, want %d", stats.Put, workers*iterations)
	}
	if stats.Release+stats.Discard != workers*iterations {
		t.Fatalf("Release+Discard = %d, want %d", stats.Release+stats.Discard, workers*iterations)
	}
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// freeBacking exposes the full free-list backing array, including slots beyond
// len, so tests can verify the pool does not keep stale slice references.
func (p *Pool) freeBacking() [][]byte {
	return p.free[:cap(p.free)]
}
