package ws

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestWriterPoolBehaviorWatchdogSpawnsOverflowAfterSoftSliceAndRecycles 端到端行为验证：
// 基础 worker 被慢写占用超过软时间片后，事件驱动 watchdog 补位溢出 worker 服务 pending
// 客户端；释放后溢出 worker 空闲回收且无残留计数。
func TestWriterPoolBehaviorWatchdogSpawnsOverflowAfterSoftSliceAndRecycles(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	slowGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseSlow := wpLifecycleRelease(slowGate.release)
	t.Cleanup(releaseSlow)
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, slowGate)
	if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-base"), false); err != nil {
		t.Fatalf("enqueue slow failed: %v", err)
	}
	select {
	case <-slowGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow base write did not start")
	}

	fastGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseFast := wpLifecycleRelease(fastGate.release)
	t.Cleanup(releaseFast)
	fast, _ := writerPoolNewClientWithNetConn(t, srv, 2, fastGate)
	if err := fast.enqueue(websocket.BinaryMessage, []byte("fast-pending"), false); err != nil {
		t.Fatalf("enqueue fast failed: %v", err)
	}

	// 唯一基础 worker 仍阻塞在 slowGate；fast 只能由 watchdog 到期补位的溢出 worker 接手。
	select {
	case <-fastGate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog did not spawn overflow worker to serve pending client after soft slice")
	}
	pool := wpLifecyclePool(t, srv)
	if got := pool.overflowWorkers.Load(); got != 1 {
		t.Fatalf("overflow workers while fast blocked = %d, want 1", got)
	}
	if got := srv.Stats().WriterPoolOverflowWorkers; got != 1 {
		t.Fatalf("stats overflow workers = %d, want 1", got)
	}
	if got := slowGate.writes.Load(); got != 0 {
		t.Fatalf("slow write progressed while gated: %d", got)
	}

	releaseFast()
	releaseSlow()
	waitForCondition(t, 3*time.Second, func() bool {
		st := srv.Stats()
		return fastGate.writes.Load() == 1 && slowGate.writes.Load() == 1 &&
			pool.overflowWorkers.Load() == 0 &&
			st.WriterPoolOverflowWorkers == 0 &&
			st.WriterPoolPendingClients == 0 && st.WriterPoolBusyWorkers == 0
	}, "overflow worker or base task did not converge after release")

	for _, c := range []*Client{slow, fast} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close client %d failed: %v", c.ID, err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool not stop-converged: stopped=%v overflow=%d", pool.isStopped(), pool.overflowWorkers.Load())
	}
}

// TestWriterPoolBehaviorStopChConvergenceAndOverflowExitNoLeak 直接验证调度器生命周期：
// stopCh 关闭后基础/溢出 worker 全部退出、stop 幂等且重复 start/stop 不积累 goroutine 泄漏。
func TestWriterPoolBehaviorStopChConvergenceAndOverflowExitNoLeak(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const cycles = 20
	for i := 0; i < cycles; i++ {
		sched := newWriterPoolScheduler(2, writerPoolDefaultBatchSize, 1)
		sched.start()
		// 触发一个溢出 worker，其在无任务时应通过 stopCh 立即退出并释放额度。
		sched.spawnOverflowWorker()
		if got := sched.overflowWorkers.Load(); got != 1 {
			t.Fatalf("cycle %d overflow workers after spawn = %d, want 1", i, got)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := sched.stop(ctx)
		cancel()
		if err != nil {
			t.Fatalf("cycle %d stop failed: %v", i, err)
		}
		if !sched.stopChClosed() || !sched.isStopped() {
			t.Fatalf("cycle %d stop did not converge: stopChClosed=%v stopped=%v",
				i, sched.stopChClosed(), sched.isStopped())
		}
		if got := sched.overflowWorkers.Load(); got != 0 {
			t.Fatalf("cycle %d overflow worker did not exit: %d", i, got)
		}
		if sched.submit(writerPoolToken{client: &Client{ID: int64(i + 1)}, epoch: 1}) {
			t.Fatalf("cycle %d submit accepted after stop", i)
		}
		if _, ok := sched.nextTokenFor(0, false); ok {
			t.Fatalf("cycle %d base worker popped token after stop", i)
		}
		if _, ok := sched.nextTokenFor(0, true); ok {
			t.Fatalf("cycle %d overflow worker popped token after stop", i)
		}
		if got := sched.pendingCount(); got != 0 {
			t.Fatalf("cycle %d pending count after stop = %d", i, got)
		}
		// 已完成后使用已取消 ctx 重试 stop 仍应观察到 stopDone 并成功返回。
		canceledCtx, cancel2 := context.WithCancel(context.Background())
		cancel2()
		if err := sched.stop(canceledCtx); err != nil {
			t.Fatalf("cycle %d repeated stop with canceled ctx failed: %v", i, err)
		}
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline+8
	}, "writer pool scheduler goroutines leaked across start/stop cycles")
}

// TestWriterPoolBehaviorOverflowNotificationCoalescing 验证 overflowCh 容量 1 的非阻塞
// 通知合并语义：高并发信号不会阻塞，未消费时最多保留一个 token，消费后可再次通知。
func TestWriterPoolBehaviorOverflowNotificationCoalescing(t *testing.T) {
	sched := newWriterPoolScheduler(2, writerPoolDefaultBatchSize, 2)
	const (
		senders = 16
		perSend = 64
	)
	var wg sync.WaitGroup
	wg.Add(senders)
	for i := 0; i < senders; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perSend; j++ {
				sched.signalOverflowCheck()
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("overflow notification signals blocked")
	}
	select {
	case <-sched.overflowCh:
	default:
		t.Fatal("expected one coalesced overflow notification")
	}
	select {
	case <-sched.overflowCh:
		t.Fatal("overflow notifications were not coalesced to capacity 1")
	default:
	}
	sched.signalOverflowCheck()
	select {
	case <-sched.overflowCh:
	default:
		t.Fatal("overflow notification after drain was not enqueued")
	}
}

// TestWriterPoolBehaviorMultiWorkerShardedWakeCoversAllShards 端到端验证分片调度：
// 客户端均匀覆盖全部分片并并发入队，多个 worker 并行处理时不丢任务、每客户端按序完成。
func TestWriterPoolBehaviorMultiWorkerShardedWakeCoversAllShards(t *testing.T) {
	const workers = 8
	srv := writerPoolTestServer(t, true, workers)
	srv.config.WriterPoolBatchSize = 8
	srv.config.WriterPoolOverflowWorkers = 0
	srv.config.MaxTotalQueuedBytes = 1 << 20
	pool := srv.ensureWriterPool(workers, 8, 0)
	if pool == nil {
		t.Fatal("ensureWriterPool returned nil")
	}
	shardCount := len(pool.shards)
	if shardCount != workers {
		t.Fatalf("shard count = %d, want %d", shardCount, workers)
	}
	const perShardClients = 2
	perShard := make([]int, shardCount)
	var ids []int64
	for id := int64(1); len(ids) < shardCount*perShardClients; id++ {
		sh := writerPoolClientShard(&Client{ID: id}, pool.shardMask)
		if perShard[sh] >= perShardClients {
			continue
		}
		perShard[sh]++
		ids = append(ids, id)
	}
	for sh, n := range perShard {
		if n == 0 {
			t.Fatalf("shard %d not covered by test clients", sh)
		}
	}

	type fixture struct {
		c    *Client
		sink *benchWriteSinkConn
	}
	fixtures := make([]fixture, len(ids))
	for i, id := range ids {
		c, sink, _ := writerPoolNewSinkClient(t, srv, id)
		fixtures[i] = fixture{c: c, sink: sink}
	}
	const perClient = 6
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range fixtures {
		wg.Add(1)
		go func(f fixture) {
			defer wg.Done()
			<-start
			for j := 0; j < perClient; j++ {
				if err := f.c.enqueue(websocket.BinaryMessage, []byte("shard-wake"), false); err != nil {
					t.Errorf("client %d enqueue %d failed: %v", f.c.ID, j, err)
					return
				}
			}
		}(fixtures[i])
	}
	close(start)
	wg.Wait()

	waitForCondition(t, 3*time.Second, func() bool {
		for i := range fixtures {
			if fixtures[i].sink.writes.Load() != perClient {
				return false
			}
		}
		st := srv.Stats()
		return pool.pendingCount() == 0 && st.WriterPoolPendingClients == 0 && st.WriterPoolBusyWorkers == 0
	}, "multi-worker sharded scheduling lost tasks or did not drain all shards")

	for i := range fixtures {
		if err := fixtures[i].c.Close(); err != nil {
			t.Fatalf("Close client %d failed: %v", fixtures[i].c.ID, err)
		}
		writerPoolWaitWriterDone(t, fixtures[i].c, 2*time.Second)
	}
}
