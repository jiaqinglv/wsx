package budget

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestClaimsCapacityAndAllocateRelease(t *testing.T) {
	if c := NewClaims(-3); c.Capacity() != 0 || c.WordCount() != 0 {
		t.Fatalf("negative capacity = %d words=%d", c.Capacity(), c.WordCount())
	}
	if c := NewClaims(0); c.Capacity() != 0 || c.WordCount() != 0 {
		t.Fatalf("zero capacity = %d words=%d", c.Capacity(), c.WordCount())
	}
	if c := NewClaims(1); c.Capacity() != 1 || c.WordCount() != 1 {
		t.Fatalf("capacity 1 = %d words=%d", c.Capacity(), c.WordCount())
	}
	if c := NewClaims(64); c.WordCount() != 1 {
		t.Fatalf("capacity 64 words = %d", c.WordCount())
	}
	if c := NewClaims(65); c.WordCount() != 2 {
		t.Fatalf("capacity 65 words = %d", c.WordCount())
	}
	c := NewClaims(130)
	if c.Capacity() != 130 || c.WordCount() != 3 {
		t.Fatalf("capacity 130 = %d words=%d", c.Capacity(), c.WordCount())
	}
	for i := uint64(0); i < 130; i++ {
		idx, ok := c.Acquire()
		if !ok || idx != i {
			t.Fatalf("Acquire %d = %d,%v", i, idx, ok)
		}
	}
	if _, ok := c.Acquire(); ok {
		t.Fatal("Acquire beyond capacity should fail")
	}
	// 越界、重复释放与合法释放。
	if c.Release(130) || c.Release(^uint64(0)) {
		t.Fatal("out-of-range Release should fail")
	}
	if !c.Release(0) || c.Release(0) {
		t.Fatal("Release first should succeed once")
	}
	if !c.Release(129) {
		t.Fatal("Release last should succeed")
	}
	// 多 word 边界。
	if !c.Release(64) || !c.Release(128) {
		t.Fatal("Release word boundaries should succeed")
	}
}

func TestClaimsInlineBitmapBoundary(t *testing.T) {
	inline := NewClaims(1024)
	if inline.Capacity() != 1024 || inline.WordCount() != 16 {
		t.Fatalf("inline claims capacity=%d words=%d", inline.Capacity(), inline.WordCount())
	}
	for i := 0; i < 1024; i++ {
		idx, ok := inline.Acquire()
		if !ok || idx != uint64(i) {
			t.Fatalf("inline Acquire %d = %d,%v", i, idx, ok)
		}
	}
	if _, ok := inline.Acquire(); ok {
		t.Fatal("inline Acquire beyond capacity should fail")
	}
	for _, idx := range []uint64{0, 63, 64, 1023} {
		if !inline.Release(idx) || inline.Release(idx) {
			t.Fatalf("inline Release(%d) semantics mismatch", idx)
		}
	}

	overflow := NewClaims(1025)
	if overflow.Capacity() != 1025 || overflow.WordCount() != 17 {
		t.Fatalf("overflow claims capacity=%d words=%d", overflow.Capacity(), overflow.WordCount())
	}
	for i := 0; i < 1025; i++ {
		idx, ok := overflow.Acquire()
		if !ok || idx != uint64(i) {
			t.Fatalf("overflow Acquire %d = %d,%v", i, idx, ok)
		}
	}
	if !overflow.Release(1024) || overflow.Release(1024) {
		t.Fatal("overflow Release(1024) semantics mismatch")
	}
}

func TestClaimsConcurrentRelease(t *testing.T) {
	c := NewClaims(256)
	claims := make([]uint64, 0, 256)
	for i := 0; i < 256; i++ {
		idx, ok := c.Acquire()
		if !ok {
			t.Fatalf("Acquire %d failed", i)
		}
		claims = append(claims, idx)
	}
	var wg sync.WaitGroup
	for _, claim := range claims {
		wg.Add(1)
		go func(cl uint64) {
			defer wg.Done()
			if !c.Release(cl) {
				t.Errorf("first Release(%d) failed", cl)
			}
			if c.Release(cl) {
				t.Errorf("second Release(%d) should fail", cl)
			}
		}(claim)
	}
	wg.Wait()
}

func TestClaimsZeroCapacityAcquire(t *testing.T) {
	for _, maxEntries := range []int{-3, 0} {
		c := NewClaims(maxEntries)
		for i := 0; i < 2; i++ {
			if idx, ok := c.Acquire(); ok || idx != 0 {
				t.Fatalf("capacity %d Acquire #%d = %d,%v, want 0,false", maxEntries, i, idx, ok)
			}
		}
		if c.Release(0) || c.Release(^uint64(0)) {
			t.Fatalf("capacity %d Release should fail", maxEntries)
		}
	}
}

func TestClaimsConcurrentDuplicateRelease(t *testing.T) {
	c := NewClaims(64)
	claim, ok := c.Acquire()
	if !ok || claim != 0 {
		t.Fatalf("Acquire = %d,%v, want 0,true", claim, ok)
	}
	const workers = 32
	var wg sync.WaitGroup
	var successes atomic.Int64
	start := make(chan struct{})
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if c.Release(claim) {
				successes.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := successes.Load(); got != 1 {
		t.Fatalf("concurrent duplicate Release successes = %d, want 1", got)
	}
	for i := 1; i < 64; i++ {
		idx, ok := c.Acquire()
		if !ok || idx != uint64(i) {
			t.Fatalf("Acquire %d = %d,%v", i, idx, ok)
		}
		if !c.Release(idx) || c.Release(idx) {
			t.Fatalf("Release(%d) semantics mismatch", idx)
		}
	}
	if c.Release(claim) {
		t.Fatal("duplicate release of original claim should fail")
	}
}
