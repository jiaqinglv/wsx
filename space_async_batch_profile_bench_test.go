package ws

// 本文件为 P1-2 opt-in 广播批处理补充可复现基准与 profile 证据（仅测试代码，
// 不修改生产路径与默认值）。通过单 worker + 一次突发多条广播任务，让分片队列
// 有可观测积压，从而比较不同 batchSize 的吞吐与分配；每轮校验所有任务 Enqueued
// 与每个客户端入队条数，且不使用 sleep，依赖任务 Wait 与同步清理保证收敛。

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const (
	broadcastBatchBenchBurst   = 32
	broadcastBatchBenchPayload = "benchmark-batch-payload"
)

func newSpaceBroadcastBatchBench(b *testing.B, members, batchSize int) (*Server, *Space, []*Client) {
	b.Helper()
	cfg := &WSConfig{
		Addr:                       "batch-bench",
		SendQueueSize:              256,
		MaxQueuedBytes:             64 * 1024 * 1024,
		SpaceBroadcastAsyncEnabled: true,
		SpaceBroadcastWorkers:      1,
	}
	srv := &Server{
		cfg:         cfg,
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		OnClosed:    func(*Client) error { return nil },
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Stop(ctx); err != nil {
			b.Errorf("stop server: %v", err)
		}
	})
	sp, err := NewSpace("batch-bench-room", nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		b.Fatal(err)
	}
	clients := make([]*Client, 0, members)
	for i := 0; i < members; i++ {
		c := NewWebSocketClient(int64(i+1), fmt.Sprintf("batch-bench-%d", i+1), "/", PC_WEB, &websocket.Conn{}, srv)
		c.OnError = func(EventError, error) {}
		setRootClientProtocol(c, "v1", false)
		c.sendOnce.Do(func() {})
		if err := sp.Join(c); err != nil {
			b.Fatal(err)
		}
		clients = append(clients, c)
	}
	if err := srv.SetSpaceBroadcastBatchSize(batchSize); err != nil {
		b.Fatal(err)
	}
	return srv, sp, clients
}

// BenchmarkSpaceBroadcastBatchProfile 比较 opt-in 异步广播批处理在固定成员规模
// （1000/5000）和不同 batchSize（1/8/16/64）下的单批突发吞吐与分配。
// 每个 op 连续提交 32 条广播任务后等待完成并排空客户端队列。
func BenchmarkSpaceBroadcastBatchProfile(b *testing.B) {
	for _, members := range []int{1000, 5000} {
		for _, batchSize := range []int{1, 8, 16, 64} {
			b.Run(fmt.Sprintf("members_%d/batch_%d", members, batchSize), func(b *testing.B) {
				srv, _, clients := newSpaceBroadcastBatchBench(b, members, batchSize)
				payload := []byte(broadcastBatchBenchPayload)
				ctx := context.Background()
				tasks := make([]*BroadcastTask, broadcastBatchBenchBurst)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					for j := range tasks {
						task, err := srv.SendAllSpaceBytesAsync(ctx, "batch-bench-room", &payload)
						if err != nil {
							b.Fatalf("submit task %d: %v", j, err)
						}
						tasks[j] = task
					}
					for j, task := range tasks {
						res, err := task.Wait(ctx)
						if err != nil {
							b.Fatalf("wait task %d: %v", j, err)
						}
						if res.Enqueued != members || res.Failed != 0 || res.Skipped != 0 {
							b.Fatalf("task %d result=%+v, want enqueued=%d", j, res, members)
						}
						tasks[j] = nil
					}
					for ci, c := range clients {
						msgs := asyncDrainClient(c)
						if len(msgs) != broadcastBatchBenchBurst {
							b.Fatalf("client %d drained %d messages, want %d", ci+1, len(msgs), broadcastBatchBenchBurst)
						}
					}
				}
			})
		}
	}
}
