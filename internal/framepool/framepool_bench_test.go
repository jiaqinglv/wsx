package framepool

import "testing"

var benchPayloadSink []byte

var benchPayloadSizes = []struct {
	name string
	size int
}{
	{name: "1KB", size: 1 << 10},
	{name: "64KB", size: 64 << 10},
	{name: "1MB", size: 1 << 20},
}

func writeBenchPayload(buf []byte) {
	if len(buf) == 0 {
		return
	}
	buf[0] = 0xA5
	buf[len(buf)-1] = 0x5A
}

// BenchmarkFramePoolReuseVsFresh compares reusing a retained pool buffer with
// allocating a fresh buffer for 1KB, 64KB and 1MB payloads, with and without
// ClearOnPut.
func BenchmarkFramePoolReuseVsFresh(b *testing.B) {
	for _, tc := range benchPayloadSizes {
		b.Run(tc.name+"/reuse_clear", func(b *testing.B) {
			p, err := New(Config{
				MaxBuffers:     2,
				MaxBufferBytes: tc.size,
				MaxTotalBytes:  2 * tc.size,
				ClearOnPut:     true,
			})
			if err != nil {
				b.Fatal(err)
			}
			// Warm the pool so the measured loop exercises the reuse path.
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
			}
		})

		b.Run(tc.name+"/reuse_noclear", func(b *testing.B) {
			p, err := New(Config{
				MaxBuffers:     2,
				MaxBufferBytes: tc.size,
				MaxTotalBytes:  2 * tc.size,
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
			}
		})
	}
}

// BenchmarkFramePoolParallelAcquirePut measures concurrent Acquire/Put
// throughput with ClearOnPut enabled.
func BenchmarkFramePoolParallelAcquirePut(b *testing.B) {
	const maxBuffers = 8
	for _, tc := range benchPayloadSizes {
		b.Run(tc.name, func(b *testing.B) {
			p, err := New(Config{
				MaxBuffers:     maxBuffers,
				MaxBufferBytes: tc.size,
				MaxTotalBytes:  maxBuffers * tc.size,
				ClearOnPut:     true,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					buf := p.Acquire(tc.size)
					writeBenchPayload(buf)
					if !p.Put(buf) {
						b.Error("Put rejected")
					}
				}
			})
		})
	}
}
