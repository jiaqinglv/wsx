package ws

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

func writerPoolWakeClientsForShard(t *testing.T, sched *writerPoolScheduler, shard, count int) []*Client {
	t.Helper()
	clients := make([]*Client, 0, count)
	for id := int64(1); id < 10000 && len(clients) < count; id++ {
		c := &Client{ID: id}
		if writerPoolClientShard(c, sched.shardMask) == shard {
			clients = append(clients, c)
		}
	}
	if len(clients) != count {
		t.Fatalf("found %d clients for shard %d, want %d", len(clients), shard, count)
	}
	return clients
}

// TestWriterPoolShardedWakeTargetsOnlyReadyShard 验证分片空→非空只唤醒目标分片、
// 弹出后剩余 token 补唤醒正确分片并触发全局协助唤醒，以及存在溢出 worker 时的全局唤醒。
func TestWriterPoolShardedWakeTargetsOnlyReadyShard(t *testing.T) {
	sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 0)
	if got := len(sched.shards); got != 4 {
		t.Fatalf("shards = %d, want 4", got)
	}
	shard0 := writerPoolWakeClientsForShard(t, sched, 0, 2)
	c0a, c0b := shard0[0], shard0[1]
	c1 := writerPoolWakeClientsForShard(t, sched, 1, 1)[0]
	for i := range sched.shards {
		sched.shards[i].waiters.Store(1)
	}

	if !sched.submit(writerPoolToken{client: c0a, epoch: 1}) {
		t.Fatal("submit c0a rejected")
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("shard 0 wake len = %d, want 1", got)
	}
	for i := 1; i < len(sched.shards); i++ {
		if got := len(sched.shards[i].wake); got != 0 {
			t.Fatalf("shard %d wake unexpectedly signaled: len=%d", i, got)
		}
	}
	if got := len(sched.globalWake); got != 0 {
		t.Fatalf("globalWake signaled without overflow: len=%d", got)
	}

	if !sched.submit(writerPoolToken{client: c1, epoch: 1}) {
		t.Fatal("submit c1 rejected")
	}
	if got := len(sched.shards[1].wake); got != 1 {
		t.Fatalf("shard 1 wake len = %d, want 1", got)
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("shard 0 wake changed after other-shard submit: len=%d", got)
	}

	// 同一分片 ready 已非空：再提交不重复唤醒。
	if !sched.submit(writerPoolToken{client: c0b, epoch: 1}) {
		t.Fatal("submit c0b rejected")
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("shard 0 wake len after same-shard submit = %d, want 1", got)
	}

	<-sched.shards[0].wake
	token, ok := sched.nextTokenFor(0, false)
	if !ok || token.client != c0a {
		t.Fatalf("first pop = (%+v,%v), want c0a", token, ok)
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("shard 0 wake len after pop with remaining = %d, want 1", got)
	}
	if got := len(sched.globalWake); got != 1 {
		t.Fatalf("globalWake len after pop with remaining = %d, want 1", got)
	}
	if got := len(sched.shards[1].wake); got != 1 {
		t.Fatalf("shard 1 wake changed after shard 0 pop: len=%d", got)
	}
	for i := 2; i < len(sched.shards); i++ {
		if got := len(sched.shards[i].wake); got != 0 {
			t.Fatalf("shard %d wake unexpectedly signaled: len=%d", i, got)
		}
	}

	// 消费补唤醒后弹出最后一个 token，不应再补发任何唤醒。
	<-sched.shards[0].wake
	<-sched.globalWake
	token, ok = sched.nextTokenFor(0, false)
	if !ok || token.client != c0b {
		t.Fatalf("second pop = (%+v,%v), want c0b", token, ok)
	}
	if got := len(sched.shards[0].wake); got != 0 {
		t.Fatalf("shard 0 wake len after final pop = %d, want 0", got)
	}
	if got := len(sched.globalWake); got != 0 {
		t.Fatalf("globalWake len after final pop = %d, want 0", got)
	}
	<-sched.shards[1].wake
	_ = sched.stop(context.Background())

	// 存在活跃溢出 worker 时，分片唤醒同时补发全局唤醒，且全局通道容量 1 合并。
	ov := newWriterPoolScheduler(2, writerPoolDefaultBatchSize, 1)
	ovClient := writerPoolWakeClientsForShard(t, ov, 0, 1)[0]
	ovOther := writerPoolWakeClientsForShard(t, ov, 1, 1)[0]
	ov.overflowWorkers.Store(1)
	if !ov.submit(writerPoolToken{client: ovClient, epoch: 1}) {
		t.Fatal("overflow submit rejected")
	}
	if got := len(ov.shards[0].wake); got != 1 {
		t.Fatalf("overflow shard 0 wake len = %d, want 1", got)
	}
	if got := len(ov.globalWake); got != 1 {
		t.Fatalf("overflow globalWake len = %d, want 1", got)
	}
	ov.signalGlobalWake()
	if got := len(ov.globalWake); got != 1 {
		t.Fatalf("overflow globalWake not coalesced: len=%d", got)
	}
	<-ov.globalWake
	ov.signalGlobalWake()
	if got := len(ov.globalWake); got != 1 {
		t.Fatalf("overflow globalWake after drain len = %d, want 1", got)
	}
	<-ov.globalWake
	ov.overflowWorkers.Store(0)
	if !ov.submit(writerPoolToken{client: ovOther, epoch: 1}) {
		t.Fatal("overflow-disabled other submit rejected")
	}
	if got := len(ov.shards[1].wake); got != 1 {
		t.Fatalf("other shard wake len = %d, want 1", got)
	}
	// home worker 未等待时需全局唤醒空闲 worker 协助该分片。
	if got := len(ov.globalWake); got != 1 {
		t.Fatalf("globalWake without waiting home worker len = %d, want 1", got)
	}
	_ = ov.stop(context.Background())
}

// TestWriterPoolShardedWakeConcurrentNoLostTokens 并发向多分片提交 token，消费者按 home 分片
// 阻塞等待并由补唤醒协作窃取，验证所有 token 恰好消费一次且 stop 后全部退出。
func TestWriterPoolShardedWakeConcurrentNoLostTokens(t *testing.T) {
	const (
		workers   = 4
		producers = 4
		perProc   = 16
	)
	sched := newWriterPoolScheduler(workers, writerPoolDefaultBatchSize, 0)
	clients := make([]*Client, 0, producers*perProc)
	for i := 0; i < producers*perProc; i++ {
		clients = append(clients, &Client{ID: int64(i + 1)})
	}
	got := make(chan *Client, len(clients))
	start := make(chan struct{})
	consumerDone := make(chan struct{})
	var consumers sync.WaitGroup
	consumers.Add(workers)
	for w := 0; w < workers; w++ {
		go func(idx int) {
			defer consumers.Done()
			<-start
			for {
				token, ok := sched.nextTokenFor(idx, false)
				if !ok {
					return
				}
				got <- token.client
			}
		}(w)
	}
	go func() {
		consumers.Wait()
		close(consumerDone)
	}()
	close(start)

	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for p := 0; p < producers; p++ {
		go func(p int) {
			defer producersWG.Done()
			base := p * perProc
			for i := 0; i < perProc; i++ {
				if !sched.submit(writerPoolToken{client: clients[base+i], epoch: 1}) {
					t.Errorf("submit rejected before stop")
					return
				}
			}
		}(p)
	}
	producersWG.Wait()

	seen := make(map[*Client]int, len(clients))
	for len(seen) < len(clients) {
		select {
		case c := <-got:
			seen[c]++
		case <-time.After(3 * time.Second):
			t.Fatalf("lost wake after consuming %d/%d tokens", len(seen), len(clients))
		}
	}
	for c, n := range seen {
		if n != 1 {
			t.Fatalf("client %d consumed %d times, want 1", c.ID, n)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := sched.stop(ctx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	select {
	case <-consumerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("consumers did not exit after stop")
	}
	if got := sched.pendingCount(); got != 0 {
		t.Fatalf("pendingCount after stop = %d, want 0", got)
	}
}

// TestWriterPoolShardedWakeStartStopCyclesNoLeak 验证多分片 wake 调度器重复 start/stop 的
// 收敛与无 goroutine 泄漏，以及停止后提交被拒绝、无法再弹出 token。
func TestWriterPoolShardedWakeStartStopCyclesNoLeak(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const cycles = 24
	for i := 0; i < cycles; i++ {
		sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 1)
		sched.start()
		sched.start()
		for shard := range sched.shards {
			c := writerPoolWakeClientsForShard(t, sched, shard, 1)[0]
			_ = sched.submit(writerPoolToken{client: c, epoch: uint64(i + 1)})
		}
		sched.spawnOverflowWorker()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := sched.stop(ctx)
		cancel()
		if err != nil {
			t.Fatalf("cycle %d stop failed: %v", i, err)
		}
		if !sched.stopChClosed() || !sched.isStopped() {
			t.Fatalf("cycle %d not converged: stopChClosed=%v stopped=%v",
				i, sched.stopChClosed(), sched.isStopped())
		}
		if got := sched.overflowWorkers.Load(); got != 0 {
			t.Fatalf("cycle %d overflow workers = %d, want 0", i, got)
		}
		if sched.submit(writerPoolToken{client: &Client{ID: int64(i + 1)}, epoch: 1}) {
			t.Fatalf("cycle %d submit accepted after stop", i)
		}
		if _, ok := sched.nextTokenFor(0, false); ok {
			t.Fatalf("cycle %d popped token after stop drain", i)
		}
		if got := sched.pendingCount(); got != 0 {
			t.Fatalf("cycle %d pendingCount = %d, want 0", i, got)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline+8
	}, "writer pool sharded wake goroutines leaked across start/stop cycles")
}
