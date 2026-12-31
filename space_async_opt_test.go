package ws

import (
	"context"
	"sync"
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

	// heads 缺失时推进队首必须扩容补零并可读回，避免重复处理已清空槽位。
	hMissing := &spaceBroadcastHub{shardQueues: make([][]broadcastJob, 1)}
	hMissing.shardQueues[0] = append(hMissing.shardQueues[0], broadcastJob{}, broadcastJob{})
	qMissing := hMissing.shardQueues[0]
	hMissing.setQueueHeadLocked(0, qMissing, 1)
	if len(hMissing.shardQueueHeads) != 1 || hMissing.queueHeadLocked(0) != 1 || hMissing.queuePendingLocked(0) != 1 {
		t.Fatalf("missing heads expand: heads=%v head=%d pending=%d", hMissing.shardQueueHeads, hMissing.queueHeadLocked(0), hMissing.queuePendingLocked(0))
	}
	// heads 比 shards 短时，仅扩容到目标 shard 且已有前缀保持不变。
	hShort := &spaceBroadcastHub{
		shardQueues:     make([][]broadcastJob, 2),
		shardQueueHeads: []int{3},
	}
	hShort.shardQueues[1] = append(hShort.shardQueues[1], broadcastJob{}, broadcastJob{})
	qShort := hShort.shardQueues[1]
	hShort.setQueueHeadLocked(1, qShort, 1)
	if len(hShort.shardQueueHeads) != 2 || hShort.shardQueueHeads[0] != 3 || hShort.queueHeadLocked(1) != 1 || hShort.queuePendingLocked(1) != 1 {
		t.Fatalf("short heads expand: heads=%v head1=%d pending1=%d", hShort.shardQueueHeads, hShort.queueHeadLocked(1), hShort.queuePendingLocked(1))
	}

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

// recordingCanceledCtx 在首次 Err 查询时记录标签并返回 context.Canceled，
// 用于验证 worker 在缺失/短 shardQueueHeads 下按 FIFO 顺序消费多任务且不忙循环。
type recordingCanceledCtx struct {
	once  sync.Once
	rec   func(string)
	label string
}

func (c *recordingCanceledCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *recordingCanceledCtx) Done() <-chan struct{}       { return nil }
func (c *recordingCanceledCtx) Value(any) any               { return nil }
func (c *recordingCanceledCtx) Err() error {
	c.once.Do(func() { c.rec(c.label) })
	return context.Canceled
}

// 验证手工构造缺失/短 shardQueueHeads 且队列长度>=2 时 worker 仍推进队首、
// 不重复处理已清空槽位，任务按 FIFO 顺序执行并正常收敛退出。
func TestSpaceBroadcastWorkerShortHeadsDrainsInOrder(t *testing.T) {
	cases := []struct {
		name  string
		shard int
		heads func() []int
	}{
		{name: "missing-heads", shard: 0, heads: func() []int { return nil }},
		{name: "short-heads", shard: 1, heads: func() []int { return []int{0} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := 1
			if tc.shard > 0 {
				w = 2
			}
			h := &spaceBroadcastHub{
				cfg: spaceBroadcastConfig{workers: w, batchSize: 1},
				hub: broadcaststate.NewHub[*Space](broadcaststate.Config{
					Workers: w, QueueSize: 8, QueueBytes: 1 << 20, MaxSpaces: 8,
					MaxErrorSamples: 4, AuthWorkers: 1, AuthTimeout: time.Second,
				}),
			}
			h.mu.Lock()
			h.startWorkersLocked()
			h.mu.Unlock()

			var orderMu sync.Mutex
			var order []string
			record := func(label string) {
				orderMu.Lock()
				order = append(order, label)
				orderMu.Unlock()
			}
			sp := &Space{name: "short-heads-space"}
			tasks := make([]*broadcastTask, 0, 2)
			for _, label := range []string{"A", "B"} {
				task := newDirectTask(&recordingCanceledCtx{rec: record, label: label}, sp)
				task.hub = h
				ht, err := h.hub.SubmitWithValue(sp, 0, task)
				if err != nil {
					t.Fatalf("submit %s: %v", label, err)
				}
				task.mu.Lock()
				task.hubTask = ht
				task.mu.Unlock()
				tasks = append(tasks, task)
			}

			h.mu.Lock()
			h.shardQueueHeads = tc.heads()
			h.shardQueues[tc.shard] = append(h.shardQueues[tc.shard],
				broadcastJob{space: sp}, broadcastJob{space: sp})
			wake := h.wakes[tc.shard]
			h.mu.Unlock()
			wakeNonBlocking(wake)

			waitForCondition(t, 2*time.Second, func() bool {
				for _, task := range tasks {
					select {
					case <-task.done:
					default:
						return false
					}
				}
				h.mu.Lock()
				defer h.mu.Unlock()
				depth := 0
				for i := range h.shardQueues {
					depth += h.queuePendingLocked(i)
				}
				return depth == 0
			}, "worker did not drain jobs in order with missing/short heads")

			orderMu.Lock()
			got := append([]string(nil), order...)
			orderMu.Unlock()
			if len(got) != 2 || got[0] != "A" || got[1] != "B" {
				t.Fatalf("execution order = %v, want [A B]", got)
			}

			h.mu.Lock()
			h.stoppingFlag.Store(true)
			wakes := append([]chan struct{}(nil), h.wakes...)
			h.mu.Unlock()
			for _, ch := range wakes {
				wakeNonBlocking(ch)
			}
			waitForCondition(t, 2*time.Second, func() bool {
				h.mu.Lock()
				defer h.mu.Unlock()
				return h.workersRunning == 0
			}, "worker did not exit")
		})
	}
}
