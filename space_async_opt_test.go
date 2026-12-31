package ws

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcaststate"
)

// 验证分片队列 head 偏移/压缩/清空 helper 的边界与摊还 O(1) 出队语义。
func TestSpaceBroadcastQueueHeadIndexHelpers(t *testing.T) {
	h := &spaceBroadcastHub{
		shardQueues:     make([][]broadcastJob, 2),
		shardQueueHeads: make([]int, 2),
	}
	if h.queueHeadLocked(-1) != 0 || h.queueHeadLocked(2) != 0 {
		t.Fatal("out-of-range queueHeadLocked should be 0")
	}
	if h.queuePendingLocked(-1) != 0 || h.queuePendingLocked(2) != 0 {
		t.Fatal("out-of-range queuePendingLocked should be 0")
	}
	hNoHeads := &spaceBroadcastHub{shardQueues: make([][]broadcastJob, 1)}
	if hNoHeads.queueHeadLocked(0) != 0 || hNoHeads.queuePendingLocked(0) != 0 {
		t.Fatal("missing heads slice should fall back to head 0")
	}
	hNoHeads.setQueueHeadLocked(0, hNoHeads.shardQueues[0], 0)

	// head 超过 len 时 pending 负值保护。
	h.shardQueueHeads[0] = 5
	if h.queuePendingLocked(0) != 0 {
		t.Fatal("negative pending should clamp to 0")
	}
	h.shardQueueHeads[0] = 0

	for i := 0; i < 130; i++ {
		h.pushJobLocked(0, broadcastJob{})
	}
	if got := h.queuePendingLocked(0); got != 130 {
		t.Fatalf("pending after push = %d, want 130", got)
	}
	// 普通 head 前移分支。
	q := h.shardQueues[0]
	h.setQueueHeadLocked(0, q, 1)
	if h.queueHeadLocked(0) != 1 || h.queuePendingLocked(0) != 129 {
		t.Fatalf("head=%d pending=%d want head=1 pending=129", h.queueHeadLocked(0), h.queuePendingLocked(0))
	}
	// 摊还压缩分支（head>=64 且占半数）。
	q = h.shardQueues[0]
	h.setQueueHeadLocked(0, q, 65)
	if h.queueHeadLocked(0) != 0 || h.queuePendingLocked(0) != 65 || len(h.shardQueues[0]) != 65 {
		t.Fatalf("after compact head=%d pending=%d len=%d", h.queueHeadLocked(0), h.queuePendingLocked(0), len(h.shardQueues[0]))
	}
	// 队空复位分支。
	q = h.shardQueues[0]
	h.setQueueHeadLocked(0, q, len(q))
	if len(h.shardQueues[0]) != 0 || h.queueHeadLocked(0) != 0 || h.queuePendingLocked(0) != 0 {
		t.Fatalf("after empty reset len=%d head=%d pending=%d", len(h.shardQueues[0]), h.queueHeadLocked(0), h.queuePendingLocked(0))
	}
}

// 验证 worker 出队后清理槽位引用，不会继续持有广播任务中的 Space 指针。
func TestSpaceBroadcastQueueClearsPoppedReferences(t *testing.T) {
	h := &spaceBroadcastHub{cfg: spaceBroadcastConfig{workers: 1, batchSize: 1}}
	h.mu.Lock()
	h.startWorkersLocked()
	h.mu.Unlock()
	wake := h.wakes[0]

	sp := &Space{}
	h.mu.Lock()
	h.pushJobLocked(0, broadcastJob{space: sp})
	h.mu.Unlock()
	wakeNonBlocking(wake)

	waitForCondition(t, time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.queuePendingLocked(0) == 0
	}, "worker did not drain queued job")

	h.mu.Lock()
	q := h.shardQueues[0]
	var stale *Space
	if cap(q) > 0 {
		stale = q[:cap(q)][0].space
	}
	h.stoppingFlag.Store(true)
	wake = h.wakes[0]
	h.mu.Unlock()
	wakeNonBlocking(wake)
	waitForCondition(t, time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.workersRunning == 0
	}, "worker did not exit")
	if stale != nil {
		t.Fatal("popped queue slot retained payload reference")
	}
}

// 验证认证请求辅助函数的 nil 保护、已 settle 后 ctx 注销以及重复 settle 幂等。
func TestSpaceBroadcastAuthRequestHelpersAndDuplicateSettle(t *testing.T) {
	var nilTask *broadcastTask
	nilTask.trackAuthRequest(nil)
	nilTask.untrackAuthRequest(nil)
	nilTask.abortAuthRequests()
	task := newDirectTask(context.Background(), nil)
	task.trackAuthRequest(nil)
	task.untrackAuthRequest(nil)
	task.abortAuthRequests()

	var nilReq *broadcastAuthRequest
	if nilReq.claimSettle() {
		t.Fatal("nil request must not claim settle")
	}
	nilReq.stopAux()
	nilReq.setStopCtx(nil)

	settledReq := &broadcastAuthRequest{task: task}
	settledReq.mu.Lock()
	settledReq.settled = true
	settledReq.mu.Unlock()
	stopped := false
	settledReq.setStopCtx(func() bool {
		stopped = true
		return true
	})
	if !stopped {
		t.Fatal("settled request should immediately stop ctx hook")
	}

	liveReq := &broadcastAuthRequest{task: task}
	called := false
	liveReq.setStopCtx(func() bool {
		called = true
		return true
	})
	liveReq.stopAux()
	if !called {
		t.Fatal("stopAux should stop registered ctx hook")
	}

	directHub := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, queueSize: 16, queueBytes: 1 << 20, maxSpaces: 8, maxErrorSamples: 64, authWorkers: 2, authTimeout: time.Second},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{AuthWorkers: 2, MaxErrorSamples: 64}),
	}

	timeoutTask := newDirectTask(context.Background(), nil)
	timeoutTask.snapshotTaken = true
	timeoutTask.result.Recipients = 1
	timeoutTask.pendingAuth = 1
	timeoutTask.pendingBatches = 1
	timeoutReq := &broadcastAuthRequest{hub: directHub, task: timeoutTask, space: &Space{}, member: spaceMember{id: 31}}
	directHub.finishAuthTimeout(timeoutReq)
	directHub.finishAuthTimeout(timeoutReq)
	if timeoutTask.result.Failed != 1 || directHub.hub.Stats().AuthTimeouts != 1 {
		t.Fatalf("duplicate timeout settle outcome=%+v stats=%+v", timeoutTask.result, directHub.hub.Stats())
	}
	directHub.completeBatch(timeoutTask)
	if _, err := timeoutTask.Wait(context.Background()); err != nil {
		t.Fatalf("timeout Wait err=%v", err)
	}

	abortTask := newDirectTask(context.Background(), nil)
	abortTask.snapshotTaken = true
	abortTask.result.Recipients = 1
	abortTask.pendingAuth = 1
	abortTask.pendingBatches = 1
	abortReq := &broadcastAuthRequest{hub: directHub, task: abortTask, space: &Space{}, member: spaceMember{id: 32}}
	directHub.finishAuthAborted(abortReq)
	directHub.finishAuthAborted(abortReq)
	if abortTask.result.Canceled != 1 {
		t.Fatalf("duplicate abort settle outcome=%+v", abortTask.result)
	}
	directHub.completeBatch(abortTask)
	if _, err := abortTask.Wait(context.Background()); err != nil {
		t.Fatalf("abort Wait err=%v", err)
	}

	rejectTask := newDirectTask(context.Background(), nil)
	rejectTask.snapshotTaken = true
	rejectTask.result.Recipients = 1
	rejectTask.pendingAuth = 1
	rejectTask.pendingBatches = 1
	rejectReq := &broadcastAuthRequest{hub: directHub, task: rejectTask, space: &Space{}, member: spaceMember{id: 33}}
	beforeRejected := directHub.hub.Stats().AuthRejected
	directHub.finishAuthResult(rejectReq, broadcastAuthResult{allowed: false})
	directHub.finishAuthResult(rejectReq, broadcastAuthResult{allowed: false})
	if rejectTask.result.Failed != 1 || directHub.hub.Stats().AuthRejected-beforeRejected != 1 {
		t.Fatalf("duplicate result settle outcome=%+v stats=%+v", rejectTask.result, directHub.hub.Stats())
	}
	directHub.completeBatch(rejectTask)
	if _, err := rejectTask.Wait(context.Background()); err != nil {
		t.Fatalf("result Wait err=%v", err)
	}
}

// 验证认证请求登记前 abortCh 已关闭时仍启动回调并按中止语义单次收敛、释放残留与槽位。
func TestSpaceBroadcastAuthSubmitPreAborted(t *testing.T) {
	h := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, queueSize: 16, queueBytes: 1 << 20, maxSpaces: 8, maxErrorSamples: 64, authWorkers: 1, authTimeout: time.Second},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{AuthWorkers: 1, MaxErrorSamples: 64}),
	}
	task := newDirectTask(context.Background(), nil)
	task.snapshotTaken = true
	task.result.Recipients = 1
	task.pendingBatches = 1
	task.requestAbort()

	var calls atomic.Int32
	h.submitAuthRequest(task, func(*Client) bool {
		calls.Add(1)
		return true
	}, 0, spaceMember{id: 41})

	waitForCondition(t, time.Second, func() bool {
		st := h.hub.Stats()
		return calls.Load() == 1 && st.AuthActive == 0 && st.AuthResidual == 0
	}, "pre-aborted auth request did not converge")
	if task.result.Canceled != 1 || task.result.Enqueued != 0 {
		t.Fatalf("pre-aborted outcome=%+v", task.result)
	}
	h.completeBatch(task)
	if _, err := task.Wait(context.Background()); err != nil {
		t.Fatalf("pre-aborted Wait err=%v", err)
	}
}
