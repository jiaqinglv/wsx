package ws

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestWriterPoolSchedulerShardedDedupAndOrdering 直接驱动分片调度器：
// 多生产者并发提交多个 client 的递增 epoch token，多消费者并发取 token，
// 断言同一 client 的 token 严格递增、不重复、最终最高 epoch 不丢失，且全部排空。
func TestWriterPoolSchedulerShardedDedupAndOrdering(t *testing.T) {
	const (
		workers   = 8
		producers = 4
		perProc   = 24
		rounds    = 40
	)
	sched := newWriterPoolScheduler(workers, writerPoolDefaultBatchSize, 0)
	clients := make([]*Client, 0, producers*perProc)
	for p := 0; p < producers; p++ {
		for i := 0; i < perProc; i++ {
			clients = append(clients, &Client{ID: int64(p*perProc + i + 1)})
		}
	}
	lastSeen := make([]atomic.Uint64, len(clients))
	done := make([]chan struct{}, len(clients))
	for i := range done {
		done[i] = make(chan struct{}, 1)
	}
	var orderErr atomic.Int64

	consumerDone := make(chan struct{})
	var consumers sync.WaitGroup
	consumers.Add(workers)
	for w := 0; w < workers; w++ {
		go func(idx int) {
			defer consumers.Done()
			for {
				token, ok := sched.nextTokenFor(idx, false)
				if !ok {
					return
				}
				pos := int(token.client.ID) - 1
				prev := lastSeen[pos].Load()
				if token.epoch <= prev {
					orderErr.CompareAndSwap(0, int64(token.epoch))
				}
				lastSeen[pos].Store(token.epoch)
				done[pos] <- struct{}{}
			}
		}(w)
	}
	go func() {
		consumers.Wait()
		close(consumerDone)
	}()

	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for p := 0; p < producers; p++ {
		go func(p int) {
			defer producersWG.Done()
			base := p * perProc
			for r := 1; r <= rounds; r++ {
				for i := 0; i < perProc; i++ {
					if !sched.submit(writerPoolToken{client: clients[base+i], epoch: uint64(r)}) {
						t.Errorf("submit rejected before stop")
						return
					}
				}
				// 每 client 同一时刻只允许一个在途 token（与 Client 调度状态机一致）。
				for i := 0; i < perProc; i++ {
					<-done[base+i]
				}
			}
		}(p)
	}
	producersWG.Wait()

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
	consumers.Wait()

	if got := orderErr.Load(); got != 0 {
		t.Fatalf("observed non-increasing epoch %d", got)
	}
	for i := range clients {
		if got := lastSeen[i].Load(); got != rounds {
			t.Fatalf("client %d last processed epoch = %d, want %d", i, got, rounds)
		}
	}
	if got := sched.pendingCount(); got != 0 {
		t.Fatalf("pendingCount after drain = %d, want 0", got)
	}
	for i := range sched.shards {
		if got := sched.shards[i].state.Load() & writerPoolShardReadyMask; got != 0 {
			t.Fatalf("shard %d ready tokens remaining = %d", i, got)
		}
		if got := len(sched.shards[i].ready); got != 0 {
			t.Fatalf("shard %d ready slice len = %d", i, got)
		}
	}
}

// TestWriterPoolSchedulerShardedCoalesceStale 验证同 client 多次更新 epoch 只保留最新有效 token，
// 旧 token 计入 stale/coalesced，且不破坏后续提交。
func TestWriterPoolSchedulerShardedCoalesceStale(t *testing.T) {
	sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 0)
	c := &Client{ID: 7}
	for epoch := uint64(1); epoch <= 3; epoch++ {
		if !sched.submit(writerPoolToken{client: c, epoch: epoch}) {
			t.Fatalf("submit epoch %d rejected", epoch)
		}
	}
	if got := sched.submit(writerPoolToken{client: c, epoch: 2}); !got {
		t.Fatal("older epoch submit should be coalesced as accepted")
	}
	token, ok := sched.nextTokenFor(0, false)
	if !ok || token.client != c || token.epoch != 3 {
		t.Fatalf("popped token = %+v ok=%v, want client %p epoch 3", token, ok, c)
	}
	if got := sched.pendingCount(); got != 0 {
		t.Fatalf("pendingCount = %d, want 0", got)
	}
	sh := &sched.shards[writerPoolClientShard(c, sched.shardMask)]
	if got := sh.state.Load() & writerPoolShardReadyMask; got != 0 {
		t.Fatalf("shard ready tokens remaining = %d, want 0", got)
	}
	if sched.coalesced.Load() < 3 || sched.staleTokens.Load() < 2 {
		t.Fatalf("coalesced=%d stale=%d, want >=3 / >=2", sched.coalesced.Load(), sched.staleTokens.Load())
	}
	// 清理后仍可正常调度同一 client。
	if !sched.submit(writerPoolToken{client: c, epoch: 4}) {
		t.Fatal("submit after drain rejected")
	}
	token, ok = sched.nextTokenFor(2, false)
	if !ok || token.epoch != 4 {
		t.Fatalf("popped epoch=%d ok=%v, want 4", token.epoch, ok)
	}
	_ = sched.stop(context.Background())
}

// TestWriterPoolSchedulerNoLostWakeWaves 验证消费者阻塞后多轮提交都能被唤醒并全部消费。
func TestWriterPoolSchedulerNoLostWakeWaves(t *testing.T) {
	const (
		workers = 4
		waves   = 3
		perWave = 16
	)
	sched := newWriterPoolScheduler(workers, writerPoolDefaultBatchSize, 0)
	got := make(chan *Client, waves*perWave)
	var consumers sync.WaitGroup
	consumers.Add(workers)
	for w := 0; w < workers; w++ {
		go func(idx int) {
			defer consumers.Done()
			for {
				token, ok := sched.nextTokenFor(idx, false)
				if !ok {
					return
				}
				got <- token.client
			}
		}(w)
	}

	seen := make(map[*Client]int, waves*perWave)
	for wave := 0; wave < waves; wave++ {
		for i := 0; i < perWave; i++ {
			c := &Client{ID: int64(wave*perWave + i + 1)}
			seen[c] = 0
			if !sched.submit(writerPoolToken{client: c, epoch: 1}) {
				t.Fatalf("wave %d submit rejected", wave)
			}
		}
		for i := 0; i < perWave; i++ {
			select {
			case c := <-got:
				seen[c]++
			case <-time.After(2 * time.Second):
				t.Fatalf("wave %d lost wake after %d tokens", wave, i)
			}
		}
	}
	for c, n := range seen {
		if n != 1 {
			t.Fatalf("client %d processed %d times, want 1", c.ID, n)
		}
	}
	if err := sched.stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	consumers.Wait()
}

// TestWriterPoolSchedulerStopWithPendingDrains 验证 stop 后已接受 pending token 仍可被排空，
// 且 stop 返回后的新提交被拒绝。
func TestWriterPoolSchedulerStopWithPendingDrains(t *testing.T) {
	sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 0)
	const pending = 8
	for i := 0; i < pending; i++ {
		if !sched.submit(writerPoolToken{client: &Client{ID: int64(i + 1)}, epoch: 1}) {
			t.Fatalf("submit %d rejected before stop", i)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sched.stop(ctx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	if sched.submit(writerPoolToken{client: &Client{ID: 99}, epoch: 1}) {
		t.Fatal("submit after stop should be rejected")
	}
	drained := 0
	for {
		_, ok := sched.nextTokenFor(drained, false)
		if !ok {
			break
		}
		drained++
	}
	if drained != pending {
		t.Fatalf("drained tokens after stop = %d, want %d", drained, pending)
	}
	if got := sched.pendingCount(); got != 0 {
		t.Fatalf("pendingCount after post-stop drain = %d", got)
	}
}

// TestWriterPoolSchedulerConcurrentStopSubmitNoLostToken 在提交与 stop 竞争时验证：
// 被接受的 token 必定能在 stop 返回后排出，不被拒绝的 token 恰好被拒绝。
func TestWriterPoolSchedulerConcurrentStopSubmitNoLostToken(t *testing.T) {
	for i := 0; i < 200; i++ {
		sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 0)
		c := &Client{ID: int64(i + 1)}
		start := make(chan struct{})
		var accepted atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			accepted.Store(sched.submit(writerPoolToken{client: c, epoch: 1}))
		}()
		close(start)
		if err := sched.stop(context.Background()); err != nil {
			t.Fatalf("iteration %d stop failed: %v", i, err)
		}
		wg.Wait()
		token, ok := sched.nextTokenFor(0, false)
		if accepted.Load() {
			if !ok || token.client != c || token.epoch != 1 {
				t.Fatalf("iteration %d accepted token lost after stop (ok=%v token=%+v)", i, ok, token)
			}
		} else if ok {
			t.Fatalf("iteration %d rejected token unexpectedly popped: %+v", i, token)
		}
	}
}

// TestWriterPoolShardedManyClientsNoLostWake 通过真实 Server 池（workers=8, 32 client）
// 并发入队并校验每个 client 最终写入条数与 writerDone 收敛，覆盖分片调度器端到端路径。
func TestWriterPoolShardedManyClientsNoLostWake(t *testing.T) {
	srv := writerPoolTestServer(t, true, 8)
	const (
		clients   = 32
		perClient = 16
	)
	type fixture struct {
		c    *Client
		sink *benchWriteSinkConn
	}
	fixtures := make([]fixture, clients)
	for i := range fixtures {
		c, sink, _ := writerPoolNewSinkClient(t, srv, int64(i+1))
		fixtures[i] = fixture{c: c, sink: sink}
	}
	var wg sync.WaitGroup
	for i := range fixtures {
		wg.Add(1)
		go func(f fixture, id int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				if err := f.c.enqueue(websocket.BinaryMessage, []byte("shard"), false); err != nil {
					t.Errorf("client %d enqueue %d failed: %v", id, j, err)
					return
				}
			}
		}(fixtures[i], i)
	}
	wg.Wait()
	for i := range fixtures {
		f := fixtures[i]
		waitForCondition(t, 3*time.Second, func() bool {
			return f.sink.writes.Load() == perClient
		}, "client did not drain all writes")
		if err := f.c.Close(); err != nil {
			t.Fatalf("client %d Close failed: %v", i, err)
		}
		writerPoolWaitWriterDone(t, f.c, 2*time.Second)
	}
}
