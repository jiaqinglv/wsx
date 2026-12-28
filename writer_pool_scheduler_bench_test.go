package ws

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// writerPoolBenchNextToken 以 worker 索引分散扫描起始分片。
func writerPoolBenchNextToken(s *writerPoolScheduler, idx int) (writerPoolToken, bool) {
	return s.nextTokenFor(idx, false)
}

// benchmarkWriterPoolSchedulerContention 在 G 个并发 goroutine（模拟 worker 并发取 token 与
// 重新入队）下测量 submit / nextTokenFor 热路径锁竞争：每个 goroutine 循环取走一个 token
// 后立即以递增 epoch 重新提交同一 client，队列始终保有足够 backlog 而不进入阻塞等待。
// 每次迭代包含一次 nextTokenFor + 一次 submit，因此 ns/op 表示热路径一次取+提交的成本。
func benchmarkWriterPoolSchedulerContention(b *testing.B, goroutines int) {
	sched := newWriterPoolScheduler(goroutines, writerPoolDefaultBatchSize, 0)
	// backlog 设为 4*G，确保最多 G 个 in-flight token 时队列仍非空，nextTokenFor 不会阻塞。
	backlog := 4 * goroutines
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		n := b.N / goroutines
		if g < b.N%goroutines {
			n++
		}
		go func(idx, n int) {
			defer wg.Done()
			<-start
			for i := 0; i < n; i++ {
				token, ok := writerPoolBenchNextToken(sched, idx)
				if !ok {
					return
				}
				token.epoch++
				sched.submit(token)
			}
		}(g, n)
	}
	// 预置 backlog token（所有 epoch=1），分布在不同 client/分片上。
	for i := 0; i < backlog; i++ {
		c := &Client{ID: int64(i + 1)}
		sched.submit(writerPoolToken{client: c, epoch: 1})
	}

	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	wg.Wait()
	b.StopTimer()
	_ = sched.stop(context.Background())
}

func BenchmarkWriterPoolSchedulerContention(b *testing.B) {
	for _, goroutines := range []int{4, 8, 16} {
		b.Run(fmt.Sprintf("goroutines=%d", goroutines), func(b *testing.B) {
			benchmarkWriterPoolSchedulerContention(b, goroutines)
		})
	}
}
