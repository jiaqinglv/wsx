package framepool

import (
	"runtime"
	"testing"
)

// BenchmarkFramePoolGCPressure compares pooling against fresh allocation while
// forcing periodic GC cycles, so GC/scan overhead from fresh buffers shows up
// in CPU and allocation profiles. It complements BenchmarkFramePoolReuseVsFresh
// by making garbage-collection pressure explicit and measurable.
func BenchmarkFramePoolGCPressure(b *testing.B) {
	const gcEvery = 8
	for _, tc := range benchPayloadSizes {
		b.Run(tc.name+"/reuse", func(b *testing.B) {
			p, err := New(Config{
				MaxBuffers:     1,
				MaxBufferBytes: tc.size,
				MaxTotalBytes:  tc.size,
				ClearOnPut:     false,
			})
			if err != nil {
				b.Fatal(err)
			}
			warm := p.Acquire(tc.size)
			writeBenchPayload(warm)
			if !p.Put(warm) {
				b.Fatal("prewarm Put rejected")
			}
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf := p.Acquire(tc.size)
				writeBenchPayload(buf)
				if !p.Put(buf) {
					b.Fatal("Put rejected")
				}
				if i%gcEvery == 0 {
					runtime.GC()
				}
			}
		})

		b.Run(tc.name+"/fresh", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf := make([]byte, tc.size)
				writeBenchPayload(buf)
				benchPayloadSink = buf
				if i%gcEvery == 0 {
					runtime.GC()
				}
			}
		})
	}
}

// BenchmarkFramePoolCapacityPressure exercises the configured upper bounds:
// a small pool under parallel Acquire/Put (many rejected Put calls and fresh
// allocations), the sequential Put discard path when full, and oversized
// Acquire discards.
func BenchmarkFramePoolCapacityPressure(b *testing.B) {
	const size = 64 << 10

	b.Run("parallel_max1_discard", func(b *testing.B) {
		p, err := New(Config{
			MaxBuffers:     1,
			MaxBufferBytes: size,
			MaxTotalBytes:  size,
			ClearOnPut:     false,
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.SetBytes(size)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				buf := p.Acquire(size)
				writeBenchPayload(buf)
				p.Put(buf) // may be rejected: buffered occupancy / capacity bound
			}
		})
	})

	b.Run("put_discard_full", func(b *testing.B) {
		p, err := New(Config{
			MaxBuffers:     1,
			MaxBufferBytes: size,
			MaxTotalBytes:  size,
			ClearOnPut:     false,
		})
		if err != nil {
			b.Fatal(err)
		}
		// Acquire two buffers up front, retain one, then every Put of the
		// other is rejected because the single slot is already full.
		held := p.Acquire(size)
		other := p.Acquire(size)
		writeBenchPayload(held)
		writeBenchPayload(other)
		if !p.Put(held) {
			b.Fatal("expected initial Put accepted")
		}
		b.ReportAllocs()
		b.SetBytes(size)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if p.Put(other) {
				b.Fatal("expected Put rejected when pool is full")
			}
		}
	})

	b.Run("oversize_acquire_discard", func(b *testing.B) {
		p, err := New(Config{
			MaxBuffers:     2,
			MaxBufferBytes: size,
			MaxTotalBytes:  2 * size,
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if buf := p.Acquire(size + 1); buf != nil {
				b.Fatal("expected oversized Acquire to return nil")
			}
		}
	})
}

// TestFramePoolReuseAvoidsAllocationUnderGC asserts the core GC/memory claim
// deterministically: after warmup the reuse path performs no per-op heap
// allocation, while the fresh path allocates at least the requested bytes.
func TestFramePoolReuseAvoidsAllocationUnderGC(t *testing.T) {
	const (
		size = 1 << 20
		iter = 16
	)

	var before, after runtime.MemStats

	reusePool, err := New(Config{
		MaxBuffers:     1,
		MaxBufferBytes: size,
		MaxTotalBytes:  size,
		ClearOnPut:     false,
	})
	if err != nil {
		t.Fatal(err)
	}
	warm := reusePool.Acquire(size)
	writeBenchPayload(warm)
	if !reusePool.Put(warm) {
		t.Fatal("prewarm Put rejected")
	}

	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < iter; i++ {
		buf := reusePool.Acquire(size)
		writeBenchPayload(buf)
		if !reusePool.Put(buf) {
			t.Fatal("reuse Put rejected")
		}
	}
	runtime.ReadMemStats(&after)
	reuseAlloc := after.TotalAlloc - before.TotalAlloc
	if reuseAlloc >= size {
		t.Fatalf("reuse path allocated %d bytes over %d ops, want < %d", reuseAlloc, iter, size)
	}

	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < iter; i++ {
		buf := make([]byte, size)
		writeBenchPayload(buf)
		benchPayloadSink = buf
	}
	runtime.ReadMemStats(&after)
	freshAlloc := after.TotalAlloc - before.TotalAlloc
	if freshAlloc < uint64(iter*size) {
		t.Fatalf("fresh path allocated %d bytes over %d ops, want >= %d", freshAlloc, iter, iter*size)
	}
	if freshAlloc <= reuseAlloc+uint64((iter-1)*size) {
		t.Fatalf("fresh (%d bytes) should allocate far more than reuse (%d bytes)", freshAlloc, reuseAlloc)
	}
	t.Logf("1MB x %d ops: reuse TotalAlloc delta = %d bytes, fresh TotalAlloc delta = %d bytes", iter, reuseAlloc, freshAlloc)
}
