package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcaststate"
)

// 验证集中超时最小堆的插入上滤、删除下滤/上滤、非法摘除与定时器到期弹出。
func TestSpaceBroadcastAuthTimeoutMinHeapOperations(t *testing.T) {
	base := time.Now().Add(time.Hour)
	at := func(h int) time.Time { return base.Add(time.Duration(h) * time.Hour) }
	mk := func(h int) *broadcastAuthRequest {
		return &broadcastAuthRequest{deadline: at(h), authTimeoutIndex: -1}
	}
	h := &spaceBroadcastHub{}
	r5, r1, r4, r2, r3, r0 := mk(5), mk(1), mk(4), mk(2), mk(3), mk(0)
	h.mu.Lock()
	h.pushAuthTimeoutLocked(r5)
	h.pushAuthTimeoutLocked(r1)
	h.pushAuthTimeoutLocked(r4)
	h.pushAuthTimeoutLocked(r2)
	h.pushAuthTimeoutLocked(r3)
	h.pushAuthTimeoutLocked(r0)
	if h.authTimeouts[0] != r0 {
		h.mu.Unlock()
		t.Fatalf("heap root=%v want earliest", h.authTimeouts[0])
	}
	for i, req := range h.authTimeouts {
		if req.authTimeoutIndex != i {
			h.mu.Unlock()
			t.Fatalf("heap index[%d]=%d", i, req.authTimeoutIndex)
		}
	}
	// 删除最后一个元素：无交换、无 sift。
	last := h.authTimeouts[len(h.authTimeouts)-1]
	if !h.removeAuthTimeoutLocked(last) || last.authTimeoutIndex != -1 {
		h.mu.Unlock()
		t.Fatal("remove last heap element failed")
	}
	h.mu.Unlock()

	// 非法下标/身份不匹配摘除返回 false。
	h.mu.Lock()
	bad := &broadcastAuthRequest{authTimeoutIndex: -1}
	if h.removeAuthTimeoutLocked(bad) {
		h.mu.Unlock()
		t.Fatal("invalid heap index removal should fail")
	}
	bad.authTimeoutIndex = 0
	if h.removeAuthTimeoutLocked(bad) {
		h.mu.Unlock()
		t.Fatal("mismatched heap element removal should fail")
	}
	if h.removeAuthTimeoutLocked(r1) != true {
		h.mu.Unlock()
		t.Fatal("remove root should succeed")
	}
	// 清理剩余堆。
	for len(h.authTimeouts) > 0 {
		h.removeAuthTimeoutLocked(h.authTimeouts[0])
	}
	h.mu.Unlock()

	// 覆盖删除中间元素上滤 + 下滤右子较小分支（手工构造合法堆）。
	mkReq := func(offset time.Duration) *broadcastAuthRequest {
		return &broadcastAuthRequest{deadline: base.Add(offset), authTimeoutIndex: -1}
	}
	h.mu.Lock()
	h.authTimeouts = []*broadcastAuthRequest{mkReq(1), mkReq(10), mkReq(3), mkReq(11), mkReq(12), mkReq(7), mkReq(4)}
	for i, req := range h.authTimeouts {
		req.authTimeoutIndex = i
	}
	removedReq := h.authTimeouts[3]
	if !h.removeAuthTimeoutLocked(removedReq) {
		h.mu.Unlock()
		t.Fatal("remove middle heap element failed")
	}
	if h.authTimeouts[0].deadline != base.Add(1) || h.authTimeouts[1].deadline != base.Add(4) {
		h.mu.Unlock()
		t.Fatalf("heap after up-sift root=%v second=%v", h.authTimeouts[0].deadline, h.authTimeouts[1].deadline)
	}
	// 删除根，覆盖左右子比较与下滤。
	h.authTimeouts = []*broadcastAuthRequest{mkReq(1), mkReq(5), mkReq(2), mkReq(6)}
	for i, req := range h.authTimeouts {
		req.authTimeoutIndex = i
	}
	if !h.removeAuthTimeoutLocked(h.authTimeouts[0]) {
		h.mu.Unlock()
		t.Fatal("remove root with two children failed")
	}
	if h.authTimeouts[0].deadline != base.Add(2) || h.authTimeouts[1].deadline != base.Add(5) {
		h.mu.Unlock()
		t.Fatalf("heap after down-sift root=%v second=%v", h.authTimeouts[0].deadline, h.authTimeouts[1].deadline)
	}
	h.authTimeouts = nil
	h.mu.Unlock()

	// 定时器到期弹出多个请求并重设剩余最早项。
	fired := &spaceBroadcastHub{}
	due1, due2, due3, future := mkReq(-3*time.Hour), mkReq(-2*time.Hour), mkReq(-time.Hour), mkReq(time.Hour)
	for _, req := range []*broadcastAuthRequest{due1, due2, due3} {
		req.mu.Lock()
		req.settled = true // 已 settle：到期路径 claimSettle 直接返回，避免依赖任务状态。
		req.mu.Unlock()
	}
	fired.mu.Lock()
	fired.authTimer = time.NewTimer(time.Hour)
	fired.pushAuthTimeoutLocked(due1)
	fired.pushAuthTimeoutLocked(due2)
	fired.pushAuthTimeoutLocked(due3)
	fired.pushAuthTimeoutLocked(future)
	fired.mu.Unlock()
	fired.authTimeoutTimerFired()
	fired.mu.Lock()
	if len(fired.authTimeouts) != 1 || fired.authTimeouts[0] != future || future.authTimeoutIndex != 0 {
		fired.mu.Unlock()
		t.Fatalf("timer fired leftover=%v", fired.authTimeouts)
	}
	if fired.authTimer != nil {
		fired.authTimer.Stop()
		fired.authTimer = nil
	}
	fired.authTimeouts = nil
	fired.scheduleAuthTimeoutLocked()
	fired.mu.Unlock()
}

// 验证分片队列仅在空->非空时请求唤醒，且合并后的单次唤醒可排空多个 FIFO 任务。
func TestSpaceBroadcastShardWakeTransitionCoalesces(t *testing.T) {
	h := &spaceBroadcastHub{shardQueues: make([][]broadcastJob, 2), shardQueueHeads: make([]int, 2)}
	if !h.pushJobLocked(0, broadcastJob{}) {
		t.Fatal("first push should report empty transition")
	}
	if h.pushJobLocked(0, broadcastJob{}) {
		t.Fatal("second push should not report empty transition")
	}
	if h.pushJobLocked(-1, broadcastJob{}) {
		t.Fatal("out-of-range shard fallback into non-empty shard must not request wake")
	}
}

func TestSpaceBroadcastShardWakeBehavior(t *testing.T) {
	hub := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, batchSize: 1},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{
			Workers: 1, QueueSize: 8, QueueBytes: 1 << 20, MaxSpaces: 8,
			MaxErrorSamples: 4, AuthWorkers: 1, AuthTimeout: time.Second,
		}),
	}
	hub.mu.Lock()
	hub.startWorkersLocked()
	hub.mu.Unlock()

	var orderMu sync.Mutex
	var order []string
	record := func(label string) {
		orderMu.Lock()
		order = append(order, label)
		orderMu.Unlock()
	}
	sp := &Space{name: "wake-coalesce-space"}
	tasks := make([]*broadcastTask, 0, 2)
	for _, label := range []string{"A", "B"} {
		task := newDirectTask(&recordingCanceledCtx{rec: record, label: label}, sp)
		task.hub = hub
		ht, err := hub.hub.SubmitWithValue(sp, 0, task)
		if err != nil {
			t.Fatalf("submit %s: %v", label, err)
		}
		task.mu.Lock()
		task.hubTask = ht
		task.mu.Unlock()
		tasks = append(tasks, task)
	}
	hub.mu.Lock()
	var wake chan struct{}
	if hub.pushJobLocked(0, broadcastJob{space: sp}) {
		wake = hub.wakes[0]
	}
	if hub.pushJobLocked(0, broadcastJob{space: sp}) {
		t.Fatal("coalesced second job should not request a wake")
	}
	hub.mu.Unlock()
	wakeNonBlocking(wake)

	waitForCondition(t, 2*time.Second, func() bool {
		for _, task := range tasks {
			select {
			case <-task.done:
			default:
				return false
			}
		}
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.queuePendingLocked(0) == 0
	}, "coalesced wake did not drain jobs")

	orderMu.Lock()
	got := append([]string(nil), order...)
	orderMu.Unlock()
	if len(got) != 2 || got[0] != "A" || got[1] != "B" {
		t.Fatalf("execution order = %v, want [A B]", got)
	}
	hub.mu.Lock()
	hub.stoppingFlag.Store(true)
	wake = hub.wakes[0]
	hub.mu.Unlock()
	wakeNonBlocking(wake)
	waitForCondition(t, 2*time.Second, func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.workersRunning == 0
	}, "worker did not exit")
}

// 验证批次结果累计器内联样本缓冲与样本上限语义。
func TestSpaceBroadcastOutcomeBatchInlineSamples(t *testing.T) {
	task := &BroadcastTask{maxSamples: 2}
	var b broadcastOutcomeBatch
	b.record(task, asyncSendFailed, 1, errBroadcastRecipientFailed)
	b.record(task, asyncSendFailed, 2, errBroadcastRecipientFailed)
	b.record(task, asyncSendFailed, 3, errBroadcastRecipientFailed)
	b.flush(task)
	if len(task.samples) != 2 {
		t.Fatalf("samples=%d want 2", len(task.samples))
	}
	var nilAcc broadcastOutcomeBatch
	nilAcc.record(nil, asyncSendEnqueued, 1, nil)
	nilAcc.flush(nil)
}

func TestSpaceBroadcastAuthHeapRemoveWrapper(t *testing.T) {
	h := &spaceBroadcastHub{cfg: spaceBroadcastConfig{authTimeout: time.Hour}}
	req := &broadcastAuthRequest{deadline: time.Now().Add(time.Hour), authTimeoutIndex: -1}
	h.registerAuthTimeout(req)
	h.mu.Lock()
	if len(h.authTimeouts) != 1 || h.authTimeouts[0] != req {
		h.mu.Unlock()
		t.Fatalf("register heap len=%d", len(h.authTimeouts))
	}
	h.mu.Unlock()
	h.removeAuthTimeout(req)
	h.mu.Lock()
	if len(h.authTimeouts) != 0 || h.authTimer != nil {
		h.mu.Unlock()
		t.Fatalf("remove wrapper left heap=%v timer=%v", h.authTimeouts, h.authTimer)
	}
	h.mu.Unlock()
	// 已 settle 请求登记后立即摘除。
	settled := &broadcastAuthRequest{deadline: time.Now().Add(time.Hour), authTimeoutIndex: -1}
	settled.mu.Lock()
	settled.settled = true
	settled.mu.Unlock()
	h.registerAuthTimeout(settled)
	h.mu.Lock()
	if len(h.authTimeouts) != 0 || h.authTimer != nil {
		h.mu.Unlock()
		t.Fatalf("settled register left heap=%v timer=%v", h.authTimeouts, h.authTimer)
	}
	h.mu.Unlock()
}
