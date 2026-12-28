package concurrentmap

import (
	"fmt"
	"testing"
)

var shardedBenchSink int

func BenchmarkShardedMapInsert(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				inserted := 0
				for pb.Next() {
					if m.Insert(i&1023, i) {
						inserted++
					}
					i++
				}
				if inserted < 0 {
					b.Errorf("unexpected inserted count %d", inserted)
				}
			})
		})
	}
}

func BenchmarkShardedMapGetOrInsert(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				loaded := 0
				for pb.Next() {
					if _, ok := m.GetOrInsert(i&1023, i); ok {
						loaded++
					}
					i++
				}
				if loaded < 0 {
					b.Errorf("unexpected loaded count %d", loaded)
				}
			})
		})
	}
}

func BenchmarkShardedMapDel(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				deleted := 0
				for pb.Next() {
					if m.Del(i & 1023) {
						deleted++
					}
					i++
				}
				if deleted < 0 {
					b.Errorf("unexpected deleted count %d", deleted)
				}
			})
		})
	}
}

func BenchmarkShardedMapLen(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			total := 0
			b.RunParallel(func(pb *testing.PB) {
				sum := 0
				for pb.Next() {
					sum += m.Len()
				}
				if sum < 0 {
					b.Errorf("unexpected len sum %d", sum)
				}
			})
			total += m.Len()
			shardedBenchSink = total
		})
	}
}

func BenchmarkShardedMapRangeInto(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var buf []MapEntry[int, int]
				total := 0
				ran := false
				for pb.Next() {
					ran = true
					buf = m.RangeInto(buf, func(k, v int) bool {
						total += v
						return true
					})
				}
				if ran && len(buf) != 1024 {
					b.Errorf("RangeInto snapshot len=%d, want 1024", len(buf))
				}
				if total < 0 {
					b.Errorf("unexpected total %d", total)
				}
			})
		})
	}
}

func BenchmarkShardedMapMixedReadWrite(b *testing.B) {
	for _, shards := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < 1024; i++ {
				m.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				sum := 0
				for pb.Next() {
					key := i & 1023
					switch i & 7 {
					case 0, 1, 2, 3:
						if v, ok := m.Get(key); ok {
							sum += v
						}
					case 4, 5:
						m.Set(key, i)
					case 6:
						if v, loaded := m.GetOrInsert(key, i); loaded {
							sum += v
						}
					default:
						if m.Del(key) {
							sum++
						}
					}
					if i&31 == 0 {
						sum += m.Len()
					}
					i++
				}
				if sum < 0 {
					b.Errorf("unexpected mixed sum %d", sum)
				}
			})
		})
	}
}
