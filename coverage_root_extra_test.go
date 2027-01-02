package ws

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// TestWriterPoolNextTokenForNegativeStartWakesNormalizedShard 验证 worker 起始索引为负时
// 归一化到对应分片并等待该分片 wake，避免负模索引越界或错过唤醒。
func TestWriterPoolNextTokenForNegativeStartWakesNormalizedShard(t *testing.T) {
	sched := newWriterPoolScheduler(4, writerPoolDefaultBatchSize, 0)
	const start = -1
	wantShard := start % len(sched.shards)
	if wantShard < 0 {
		wantShard += len(sched.shards)
	}
	client := writerPoolWakeClientsForShard(t, sched, wantShard, 1)[0]

	type popResult struct {
		token writerPoolToken
		ok    bool
	}
	resCh := make(chan popResult, 1)
	go func() {
		token, ok := sched.nextTokenFor(start, false)
		resCh <- popResult{token: token, ok: ok}
	}()

	waitForCondition(t, time.Second, func() bool {
		return sched.shards[wantShard].waiters.Load() == 1
	}, "nextTokenFor did not wait on normalized shard wake")
	if !sched.submit(writerPoolToken{client: client, epoch: 1}) {
		t.Fatal("submit rejected")
	}
	select {
	case res := <-resCh:
		if !res.ok || res.token.client != client {
			t.Fatalf("nextTokenFor(-1) = (%+v,%v), want client %p", res.token, res.ok, client)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nextTokenFor(-1) did not return after shard wake")
	}
	_ = sched.stop(context.Background())
}

// TestCallbackControllerConcurrentLazyInitReturnsExisting 验证惰性初始化并发时只创建一个
// Controller，后进入临界区的调用方必须经双重检查返回已发布实例。
func TestCallbackControllerConcurrentLazyInitReturnsExisting(t *testing.T) {
	srv := &Server{cfg: &WSConfig{CallbackControlEnabled: true}}

	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)

	const callers = 2
	ready := make(chan struct{})
	results := make(chan *callbackcontrol.Controller, callers)
	var wg sync.WaitGroup

	// 持有互斥锁并让所有调用方越过无锁快路径后阻塞在锁上，解锁后仅首个创建 Controller，
	// 其余调用方走锁内双重检查分支返回同一实例。
	srv.callbackControlMu.Lock()
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			results <- srv.callbackController()
		}()
	}
	for i := 0; i < callers; i++ {
		<-ready
	}
	for i := 0; i < callers*2; i++ {
		runtime.Gosched()
	}
	srv.callbackControlMu.Unlock()

	var ctrl *callbackcontrol.Controller
	for i := 0; i < callers; i++ {
		got := <-results
		if got == nil {
			t.Fatal("concurrent callbackController returned nil")
		}
		if ctrl == nil {
			ctrl = got
		} else if got != ctrl {
			t.Fatalf("concurrent callbackController created distinct controllers: %p vs %p", got, ctrl)
		}
	}
	wg.Wait()
	srv.callbackControlMu.Lock()
	stored := srv.callbackCtrl.Load()
	srv.callbackControlMu.Unlock()
	if stored != ctrl {
		t.Fatalf("stored controller = %p, want %p", stored, ctrl)
	}
	srv.closeCallbackController()
}

// TestSpaceBroadcastEncodedSealFrameValidationErrors 验证广播编码在 v1 超限时于发送前
// 返回 ErrMessageTooLarge，全 v1 与混合 v1/v2 分组路径均不向任何成员入队。
func TestSpaceBroadcastEncodedSealFrameValidationErrors(t *testing.T) {
	sp, err := NewSpace("coverage-encoded-seal-errors", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(7801)
	cV2 := round8BufferClient(7802)
	setRootClientProtocol(cV2, "v2", false)
	for _, c := range []*Client{cV1, cV2} {
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}
	tokens := make(map[*Client]uint64, 2)
	for _, m := range sp.snapshotMembers() {
		if m.client != nil {
			tokens[m.client] = m.token
		}
	}
	memberOf := func(c *Client) spaceMember {
		return spaceMember{id: c.ID, client: c, token: tokens[c]}
	}
	oversizedPayload := make([]byte, protocol.MaxFrameSize-protocol.FrameHeaderSize+1)
	frameBuf := func() []byte {
		buf := make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+len(oversizedPayload))
		return append(buf[:protocol.MaxFrameHeaderSize], oversizedPayload...)
	}
	const msgTyp ClientMessageType = 100

	errs := sp.broadcastEncoded([]spaceMember{memberOf(cV1)}, false, 0, sp.sendPolicy(), msgTyp, frameBuf())
	if len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("all-v1 oversized errs = %v, want single ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, cV1)
	seoNoQueued(t, cV2)

	mixed := []spaceMember{memberOf(cV1), memberOf(cV2)}
	errs = sp.broadcastEncoded(mixed, false, 0, sp.sendPolicy(), msgTyp, frameBuf())
	if len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("mixed oversized errs = %v, want single ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, cV1)
	seoNoQueued(t, cV2)
}

// TestSpaceBroadcastHubEnsureQueueHeadNegativeShardNoop 验证负数分片不会扩容队列头切片，
// 也不影响已有 head 状态。
func TestSpaceBroadcastHubEnsureQueueHeadNegativeShardNoop(t *testing.T) {
	h := &spaceBroadcastHub{
		shardQueues:     make([][]broadcastJob, 1),
		shardQueueHeads: []int{2},
	}
	h.shardQueues[0] = append(h.shardQueues[0], broadcastJob{})
	h.setQueueHeadLocked(-1, []broadcastJob{{}}, 0)
	if len(h.shardQueueHeads) != 1 || h.shardQueueHeads[0] != 2 {
		t.Fatalf("negative shard changed queue heads: %v, want [2]", h.shardQueueHeads)
	}
}
