package serverstate

import (
	"sync/atomic"
	"testing"
)

// BenchmarkMetricsGlobalBudgetReserveRelease 对比分片预算记账的串行与并发
// 预留/归还路径；limit 足够大以体现稳态分片 credit 快路径。
func BenchmarkMetricsGlobalBudgetReserveRelease(b *testing.B) {
	const (
		size  = int64(256)
		limit = int64(1 << 30)
	)
	var failures atomic.Uint64
	for _, parallel := range []bool{false, true} {
		name := "serial"
		if parallel {
			name = "parallel"
		}
		b.Run(name, func(b *testing.B) {
			var m Metrics
			b.ReportAllocs()
			b.ResetTimer()
			if !parallel {
				for i := 0; i < b.N; i++ {
					if charged, reserved := m.ReserveGlobalQueuedBytes(size, limit); !charged || !reserved {
						failures.Add(1)
						continue
					}
					if !m.ReleaseGlobalChargedBytes(size) {
						failures.Add(1)
					}
				}
				return
			}
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if charged, reserved := m.ReserveGlobalQueuedBytes(size, limit); !charged || !reserved {
						failures.Add(1)
						continue
					}
					if !m.ReleaseGlobalChargedBytes(size) {
						failures.Add(1)
					}
				}
			})
		})
	}
	if failures.Load() != 0 {
		b.Fatalf("budget operation failures = %d", failures.Load())
	}
}
