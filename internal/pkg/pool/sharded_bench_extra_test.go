package pool

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkShardedPoolSubmitDistribution compares the ShardedPool submit path
// under a uniform distribution (public round-robin routing) against a skewed
// distribution where every submit is sent directly to shard 0 via the
// package-internal shard handle. This models an externally skewed workload
// concentrating on one shard: per-shard pools are independent, so there is no
// cross-shard migration or fairness and no FIFO assumption across shards.
//
// Metrics:
//   - ns/op: average wall time of one Submit call.
//   - submit/shard: average number of submissions attributed to each shard
//     (b.N/shards for uniform, b.N for the hot shard under skew).
//   - ns/op/shard: avg wall time per shard's own submissions
//     (elapsed / submits-per-shard), which makes the per-shard serialization
//     cost visible for skewed traffic.
func BenchmarkShardedPoolSubmitDistribution(b *testing.B) {
	const size = 8
	shardCounts := []int{1, 2, 8, 64}
	distributions := []struct {
		name string
		// submit performs one submission according to the distribution.
		submit func(p *ShardedPool, task func(context.Context)) error
		// perShard returns the number of submissions expected per shard.
		perShard func(n, shards int) float64
	}{
		{
			name: "uniform",
			submit: func(p *ShardedPool, task func(context.Context)) error {
				return p.SubmitGuarded(context.Background(), task)
			},
			perShard: func(n, shards int) float64 {
				return float64(n) / float64(shards)
			},
		},
		{
			name: "skewed_hot_shard",
			submit: func(p *ShardedPool, task func(context.Context)) error {
				return p.shards[0].SubmitGuarded(context.Background(), task)
			},
			perShard: func(n, shards int) float64 {
				return float64(n)
			},
		},
	}

	for _, shards := range shardCounts {
		for _, dist := range distributions {
			b.Run(fmt.Sprintf("shards=%d/%s", shards, dist.name), func(b *testing.B) {
				p, err := NewShardedPool(Options{Size: size, Logger: discardLogger()}, shards)
				if err != nil {
					b.Fatal(err)
				}
				defer p.ReleaseTimeoutContext(context.Background(), time.Second)

				noop := func(context.Context) {}
				b.ReportAllocs()
				b.ResetTimer()
				start := time.Now()
				for i := 0; i < b.N; i++ {
					if err := dist.submit(p, noop); err != nil {
						b.Fatal(err)
					}
				}
				elapsed := time.Since(start)
				b.StopTimer()

				perShard := dist.perShard(b.N, shards)
				b.ReportMetric(perShard, "submit/shard")
				b.ReportMetric(float64(elapsed.Nanoseconds())/perShard, "ns/op/shard")
			})
		}
	}
}

// BenchmarkShardedPoolSubmitParallel measures submit latency under concurrent
// submitters using b.RunParallel. With shards=1 all submitters contend on a
// single shard (serialized contention); increasing shards spreads submitters
// across independent shards. Metrics:
//   - ns/op: average wall time of one Submit across all parallel submitters.
//   - ns/op/shard: avg wall time per submission attributed to each shard,
//     elapsed / (completed submits / shards).
func BenchmarkShardedPoolSubmitParallel(b *testing.B) {
	for _, shards := range []int{1, 2, 8, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			p, err := NewShardedPool(Options{Size: 8, Logger: discardLogger()}, shards)
			if err != nil {
				b.Fatal(err)
			}
			defer p.ReleaseTimeoutContext(context.Background(), time.Second)

			noop := func(context.Context) {}
			var errCount atomic.Int64
			b.ReportAllocs()
			b.SetParallelism(1)
			b.ResetTimer()
			start := time.Now()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := p.SubmitGuarded(context.Background(), noop); err != nil {
						errCount.Add(1)
						return
					}
				}
			})
			elapsed := time.Since(start)
			b.StopTimer()

			if n := errCount.Load(); n != 0 {
				b.Fatalf("%d parallel submissions failed", n)
			}
			submitsPerShard := float64(b.N) / float64(shards)
			b.ReportMetric(float64(elapsed.Nanoseconds())/submitsPerShard, "ns/op/shard")
		})
	}
}

// BenchmarkShardedPoolSubmitParallelSkewed is the concurrent counterpart to
// the sequential skewed distribution: all parallel submitters target shard 0,
// exposing single-shard lock contention when traffic concentrates on one shard.
func BenchmarkShardedPoolSubmitParallelSkewed(b *testing.B) {
	for _, shards := range []int{1, 2, 8, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			p, err := NewShardedPool(Options{Size: 8, Logger: discardLogger()}, shards)
			if err != nil {
				b.Fatal(err)
			}
			defer p.ReleaseTimeoutContext(context.Background(), time.Second)

			noop := func(context.Context) {}
			var errCount atomic.Int64
			b.ReportAllocs()
			b.SetParallelism(1)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := p.shards[0].SubmitGuarded(context.Background(), noop); err != nil {
						errCount.Add(1)
						return
					}
				}
			})
			b.StopTimer()
			if n := errCount.Load(); n != 0 {
				b.Fatalf("%d parallel skewed submissions failed", n)
			}
		})
	}
}

// BenchmarkShardedPoolStats measures the aggregation cost of ShardedStats
// across shard counts; cost grows linearly with the number of shards.
func BenchmarkShardedPoolStats(b *testing.B) {
	for _, shards := range []int{1, 2, 8, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			p, err := NewShardedPool(Options{Size: 8, Logger: discardLogger()}, shards)
			if err != nil {
				b.Fatal(err)
			}
			defer p.ReleaseTimeoutContext(context.Background(), time.Second)

			b.ReportAllocs()
			b.ResetTimer()
			var sink ShardedStats
			for i := 0; i < b.N; i++ {
				sink = p.Stats()
			}
			b.StopTimer()
			if sink.Shards != shards {
				b.Fatalf("stats shards = %d, want %d", sink.Shards, shards)
			}
		})
	}
}

// BenchmarkShardedPoolReleaseCompleted measures shutdown/release cost when the
// pool has completed tasks across its shards. Pool creation and task submission
// are stopped from the timer; each op measures one ReleaseTimeout(time.Second)
// call with `tasks` already-completed tasks distributed across `shards` shards.
func BenchmarkShardedPoolReleaseCompleted(b *testing.B) {
	for _, shards := range []int{1, 2, 8, 64} {
		for _, tasks := range []int{64, 256} {
			b.Run(fmt.Sprintf("shards=%d/tasks=%d", shards, tasks), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					p, err := NewShardedPool(Options{Size: 8, Logger: discardLogger()}, shards)
					if err != nil {
						b.Fatal(err)
					}
					var wg sync.WaitGroup
					wg.Add(tasks)
					for j := 0; j < tasks; j++ {
						if err := p.SubmitGuarded(context.Background(), func(context.Context) { wg.Done() }); err != nil {
							b.Fatal(err)
						}
					}
					wg.Wait()
					b.StartTimer()

					if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
