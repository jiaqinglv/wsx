package concurrentmap

import (
	"fmt"
	"testing"
)

func BenchmarkShardedMapGet(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					m.Get(i & 1023)
					i++
				}
			})
		})
	}
}

func BenchmarkShardedMapSet(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					m.Set(i&1023, i)
					i++
				}
			})
		})
	}
}

func BenchmarkShardedMapRangeCompare(b *testing.B) {
	const n = 1024
	for _, shards := range []int{1, 8, 16} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < n; i++ {
				m.Set(i, i)
			}
			b.Run("Map.Range", func(b *testing.B) {
				sink := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					m.Range(func(k, v int) bool {
						sink += k ^ v
						return true
					})
				}
				mapBufferBenchSink = sink
			})
			b.Run("MapBuffer.Range", func(b *testing.B) {
				buf := NewMapBuffer[int, int](n)
				sink := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					buf.Range(m, func(k, v int) bool {
						sink += k ^ v
						return true
					})
				}
				mapBufferBenchSink = sink
			})
		})
	}
}

func BenchmarkShardedMapSnapshotInto(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var buf []MapEntry[int, int]
				for pb.Next() {
					buf = m.SnapshotInto(buf)
				}
			})
		})
	}
}
