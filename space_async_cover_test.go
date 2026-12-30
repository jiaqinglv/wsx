package ws

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcaststate"
)

// ==================== small helpers / nil safety ====================

func TestSpaceBroadcastAsyncSmallHelperCoverage(t *testing.T) {
	// normalize nil / clamp branches。
	if got := normalizeSpaceBroadcastConfig(nil); got.workers != 4 || got.queueSize != 1024 ||
		got.queueBytes != 64*1024*1024 || got.maxSpaces != 64 || got.maxErrorSamples != 64 ||
		got.authWorkers != defaultSpaceBroadcastAuthWorkers ||
		got.authTimeout != time.Duration(defaultSpaceBroadcastAuthTimeout)*time.Second {
		t.Fatalf("normalize nil = %+v", got)
	}
	clamped := normalizeSpaceBroadcastConfig(&WSConfig{
		SpaceBroadcastWorkers:            1000,
		SpaceBroadcastQueueSize:          999999,
		SpaceBroadcastQueueBytes:         1 << 40,
		SpaceBroadcastMaxSpaces:          99999,
		SpaceBroadcastMaxErrorSamples:    99999,
		SpaceBroadcastAuthWorkers:        1000,
		SpaceBroadcastAuthTimeoutSeconds: 1000,
	})
	if clamped.workers != maxSpaceBroadcastWorkers || clamped.queueSize != maxSpaceBroadcastQueueSize ||
		clamped.queueBytes != maxSpaceBroadcastQueueBytes || clamped.maxSpaces != maxSpaceBroadcastMaxSpaces ||
		clamped.maxErrorSamples != maxSpaceBroadcastMaxErrorSamples ||
		clamped.authWorkers != maxSpaceBroadcastAuthWorkers ||
		clamped.authTimeout != time.Duration(maxSpaceBroadcastAuthTimeoutSeconds)*time.Second {
		t.Fatalf("normalize clamp = %+v", clamped)
	}
	custom := normalizeSpaceBroadcastConfig(&WSConfig{SpaceBroadcastAuthWorkers: 2, SpaceBroadcastAuthTimeoutSeconds: 3})
	if custom.authWorkers != 2 || custom.authTimeout != 3*time.Second {
		t.Fatalf("normalize custom auth = %+v", custom)
	}

	var nilTask *BroadcastTask
	if _, err := nilTask.Wait(context.Background()); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("nil task Wait err=%v", err)
	}
	if _, err := (&BroadcastTask{}).Wait(context.Background()); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("task nil done Wait err=%v", err)
	}
	nilTask.Cancel()
	(&BroadcastTask{}).Cancel()
	var nilCtx context.Context
	var nilHub *spaceBroadcastHub
	nilHub.beginStop()
	var nilSpace *Space
	nilHub.detachSpace(nilSpace)
	if err, perr := snapshotContextErr(nil); err != nil || perr != nil {
		t.Fatalf("snapshotContextErr nil = %v/%v", err, perr)
	}
	if spaceBroadcastShardForClient(5, 1) != 0 || spaceBroadcastShardForClient(5, 0) != 0 {
		t.Fatal("shard <=1 mismatch")
	}
	nilTask.requestAbort()
	tNoAbort := &BroadcastTask{}
	tNoAbort.requestAbort()
	tNoAbort.requestAbort()
	nilTask.recordOutcome(asyncSendEnqueued, 1, nil)
	if status, ok, err := nilTask.abortedOutcome(); status != 0 || err != nil || ok {
		t.Fatalf("nil abortedOutcome = %v/%v/%v", status, err, ok)
	}
	if _, perr := snapshotContextErr(&panicErrContext{Context: context.Background(), panicAt: 1}); perr == nil {
		t.Fatal("snapshotContextErr expected panic error")
	}
	_ = nilCtx
	_ = nilSpace

	// addOutcomeLocked 状态/样本 fallback。
	task := &BroadcastTask{maxSamples: 10}
	task.recordOutcome(asyncSendEnqueued, 1, nil)
	task.recordOutcome(asyncSendSkipped, 2, nil)
	task.recordOutcome(asyncSendFailed, 3, nil)
	task.recordOutcome(asyncSendDeleted, 4, nil)
	task.recordOutcome(asyncSendCanceled, 5, nil)
	task.recordOutcome(asyncSendAborted, 6, nil)
	if task.result.Enqueued != 1 || task.result.Skipped != 1 || task.result.Failed != 2 ||
		task.result.Deleted != 1 || task.result.Canceled != 1 || len(task.samples) != 4 {
		t.Fatalf("addOutcome result=%+v samples=%d", task.result, len(task.samples))
	}
	task.requestAbort()
	task.requestAbort()
	task.authUnsupported.Store(true)
	if status, ok, _ := task.abortedOutcome(); !ok || status != asyncSendFailed {
		t.Fatalf("auth unsupported abortedOutcome status=%v ok=%v", status, ok)
	}

	// Wait(nil) 未完成路径 + wait ctx 与完成竞态优先级。
	tWait := &BroadcastTask{done: make(chan struct{})}
	tWait.result.Enqueued = 1
	doneCh := make(chan struct{})
	go func() {
		res, err := tWait.Wait(nil)
		if err != nil || res.Enqueued != 1 {
			t.Errorf("Wait(nil) res=%+v err=%v", res, err)
		}
		close(doneCh)
	}()
	runtime.Gosched()
	close(tWait.done)
	<-doneCh

	// ctx.Done 触发且完成同时就绪：循环覆盖内层完成优先分支。
	for i := 0; i < 64; i++ {
		task := &BroadcastTask{done: make(chan struct{})}
		ctx := &closeDoneOnDoneContext{task: task, ctx: context.Background()}
		res, err := task.Wait(ctx)
		if err != nil || res == nil {
			t.Fatalf("race Wait res=%+v err=%v", res, err)
		}
	}

	// spaceDeletedOrNotFoundError nil/base/Is 分支。
	var nilDNE *spaceDeletedOrNotFoundError
	if nilDNE.Error() == "" || nilDNE.Unwrap() != nil || nilDNE.Is(nil) {
		t.Fatal("nil spaceDeletedOrNotFoundError mismatch")
	}
	emptyDNE := &spaceDeletedOrNotFoundError{}
	if emptyDNE.Error() == "" || emptyDNE.Unwrap() != nil {
		t.Fatal("empty spaceDeletedOrNotFoundError mismatch")
	}
	dne := newSpaceDeletedOrNotFoundError()
	if !dne.(*spaceDeletedOrNotFoundError).Is(ErrSpaceDeleted) ||
		!dne.(*spaceDeletedOrNotFoundError).Is(ErrSpaceNotFound) ||
		dne.(*spaceDeletedOrNotFoundError).Is(errors.New("other")) {
		t.Fatal("spaceDeletedOrNotFoundError Is mismatch")
	}
}

type closeDoneOnDoneContext struct {
	task *BroadcastTask
	ctx  context.Context
}

func (c *closeDoneOnDoneContext) Deadline() (time.Time, bool) { return c.ctx.Deadline() }
func (c *closeDoneOnDoneContext) Value(v any) any             { return c.ctx.Value(v) }
func (c *closeDoneOnDoneContext) Err() error                  { return c.ctx.Err() }
func (c *closeDoneOnDoneContext) Done() <-chan struct{} {
	select {
	case <-c.task.done:
	default:
		close(c.task.done)
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

func TestSpaceBroadcastAsyncRecordDroppedAndStatsNilCoverage(t *testing.T) {
	var nilClient *Client
	nilClient.recordAsyncDropped()
	c := &Client{}
	c.slowConsumerMaxDrops.Store(1)
	c.recordAsyncDropped()
	c.recordAsyncDropped()
	if c.droppedMessages.Load() != 2 || !c.slowConsumerTripped.Load() {
		t.Fatalf("recordAsyncDropped stats=%d tripped=%v", c.droppedMessages.Load(), c.slowConsumerTripped.Load())
	}
	var nilServer *Server
	var nilHub *spaceBroadcastHub
	if nilServer.spaceBroadcastHubSnapshot() != nil || nilHub == nil {
		_ = nilHub
	}
	nilServer.fillSpaceBroadcastStats(&ServerStats{})
	(&Server{}).fillSpaceBroadcastStats(nil)
	enabledNoHub := &Server{cfg: &WSConfig{Addr: "x", SpaceBroadcastAsyncEnabled: true}}
	enabledNoHub.fillSpaceBroadcastStats(&ServerStats{})
	disabled := &Server{cfg: &WSConfig{Addr: "x"}}
	disabled.fillSpaceBroadcastStats(&ServerStats{})
}

// ==================== hub primitives ====================

func TestSpaceBroadcastAsyncHubPrimitiveCoverage(t *testing.T) {
	h := &spaceBroadcastHub{}
	if h.nextDispatchShardLocked() != 0 {
		t.Fatal("workers<=0 shard")
	}
	h.workers = 2
	h.dispatchNextShard = -5
	if h.nextDispatchShardLocked() != 0 {
		t.Fatal("negative dispatch shard")
	}
	h.dispatchNextShard = 1
	if h.nextDispatchShardLocked() != 0 {
		t.Fatal("dispatch shard wrap")
	}

	// startWorkersLocked already-started 与 workers<=0 分支。
	hStarted := &spaceBroadcastHub{cfg: spaceBroadcastConfig{workers: 1}, started: true}
	hStarted.startWorkersLocked()
	hZero := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 0},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{}),
	}
	hZero.stoppingFlag.Store(true)
	hZero.startWorkersLocked()
	deadline := time.Now().Add(2 * time.Second)
	for {
		hZero.mu.Lock()
		running := hZero.workersRunning
		done := hZero.workersDone
		hZero.mu.Unlock()
		if running == 0 {
			if done == nil {
				t.Fatal("workersDone nil")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("zero-worker hub did not exit")
		}
		runtime.Gosched()
	}

	// pushJobLocked 越界与 wakeNonBlocking nil。
	hp := &spaceBroadcastHub{shardQueues: make([][]broadcastJob, 1)}
	hp.pushJobLocked(-1, broadcastJob{})
	hp.pushJobLocked(5, broadcastJob{})
	if len(hp.shardQueues[0]) != 2 {
		t.Fatalf("pushJob default shard len=%d", len(hp.shardQueues[0]))
	}
	wakeNonBlocking(nil)

	// workerExited 分支。
	we := &spaceBroadcastHub{}
	we.workerExited()
	we.stoppingFlag.Store(true)
	we.workerExited()
	we.workersDone = make(chan struct{})
	we.workersRunning = 0
	we.workerExited()

	// waitWorkers 分支。
	if err := hZero.waitWorkers(nil); err != nil {
		t.Fatalf("waitWorkers zero running err=%v", err)
	}
	wh := &spaceBroadcastHub{started: true, workersRunning: 1, workersDone: make(chan struct{})}
	close(wh.workersDone)
	if err := wh.waitWorkers(context.Background()); err != nil {
		t.Fatalf("waitWorkers closed err=%v", err)
	}
	wh2 := &spaceBroadcastHub{started: true, workersRunning: 1, workersDone: make(chan struct{})}
	go func() {
		runtime.Gosched()
		newwh := wh2
		newwh.mu.Lock()
		defer newwh.mu.Unlock()
	}()
	// 关闭 done 并覆盖 nil ctx / Background Done nil 路径。
	doneCh := wh2.workersDone
	go func() {
		time.Sleep(5 * time.Millisecond)
		close(doneCh)
	}()
	if err := wh2.waitWorkers(nil); err != nil {
		t.Fatalf("waitWorkers nil ctx err=%v", err)
	}
	wh3 := &spaceBroadcastHub{started: true, workersRunning: 1, workersDone: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := wh3.waitWorkers(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitWorkers canceled err=%v", err)
	}
	wh4 := &spaceBroadcastHub{started: true, workersRunning: 1, workersDone: make(chan struct{})}
	ctx4, cancel4 := context.WithCancel(context.Background())
	done4 := wh4.workersDone
	go func() {
		time.Sleep(5 * time.Millisecond)
		close(done4)
	}()
	if err := wh4.waitWorkers(ctx4); err != nil {
		t.Fatalf("waitWorkers done select err=%v", err)
	}
	cancel4()

	// beginStop 幂等与 nil Value 任务跳过。
	hb := &spaceBroadcastHub{hub: broadcaststate.NewHub[*Space](broadcaststate.Config{})}
	if _, err := hb.hub.SubmitWithValue(&Space{name: "stop-nil"}, 1, nil); err != nil {
		t.Fatal(err)
	}
	hb.beginStop()
	hb.beginStop()
	if st := hb.hub.Stats(); st.Canceled != 1 {
		t.Fatalf("beginStop stats=%+v", st)
	}
}

func TestSpaceBroadcastAsyncDetachCoverage(t *testing.T) {
	space := &Space{name: "detach-cover", spaceMutex: new(sync.RWMutex)}
	tPending := newDirectTask(context.Background(), space)
	tPending.done = make(chan struct{})
	tActive := newDirectTask(context.Background(), space)
	tActive.done = make(chan struct{})
	h := &spaceBroadcastHub{hub: broadcaststate.NewHub[*Space](broadcaststate.Config{QueueSize: 8, MaxSpaces: 4})}
	htActive, err := h.hub.SubmitWithValue(space, tActive.payloadBytes, tActive)
	if err != nil {
		t.Fatal(err)
	}
	tActive.hubTask = htActive
	tActive.hub = h
	if _, ok := h.hub.Next(space); !ok {
		t.Fatal("Next active failed")
	}
	htPending, err := h.hub.SubmitWithValue(space, tPending.payloadBytes, tPending)
	if err != nil {
		t.Fatal(err)
	}
	tPending.hubTask = htPending
	tPending.hub = h
	h.detachSpace(space)
	if _, err := tPending.Wait(context.Background()); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("pending detached err=%v", err)
	}
	if _, err := tActive.Wait(context.Background()); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("active detached err=%v", err)
	}
	if st := h.hub.Stats(); st.Deleted != 2 || st.ActiveTasks != 0 {
		t.Fatalf("detach stats=%+v", st)
	}
	// 无 coordinator / nil space。
	h.detachSpace(space)
	h.detachSpace(nil)
}

// ==================== runJob / panic helpers / dispatch ====================

type signalErrContext struct {
	ch chan struct{}
}

func (c *signalErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *signalErrContext) Done() <-chan struct{}       { return nil }
func (c *signalErrContext) Value(any) any               { return nil }
func (c *signalErrContext) Err() error {
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestSpaceBroadcastAsyncPanicHelperCoverage(t *testing.T) {
	// runJob 空 job / runBatch nil / handleJobPanic 分支。
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()
	h.runJob(broadcastJob{})
	h.runBatch(nil)
	h.runBatch(&broadcastBatch{})
	h.handleJobPanic(broadcastJob{batch: &broadcastBatch{task: nil}}, errors.New("x"))

	// handleJobPanic batch 未完成与已完成分支。
	task := newDirectTask(context.Background(), nil)
	task.snapshotTaken = true
	task.result.Recipients = 0
	h.handleJobPanic(broadcastJob{batch: &broadcastBatch{task: task}}, errors.New("batch panic"))
	if _, err := task.Wait(context.Background()); err == nil {
		t.Fatal("handleJobPanic batch should complete task with error")
	}
	finished := newDirectTask(context.Background(), nil)
	finished.finished = true
	h.handleJobPanic(broadcastJob{batch: &broadcastBatch{task: finished}}, errors.New("ignored"))
	h.handleJobPanic(broadcastJob{}, errors.New("empty"))

	// handleDispatchPanic 分支。
	h.handleDispatchPanic(nil, errors.New("nil"))

	tFin := newDirectTask(context.Background(), nil)
	tFin.finishing = true
	h.handleDispatchPanic(tFin, errors.New("finishing"))

	tDoneDispatch := newDirectTask(context.Background(), nil)
	tDoneDispatch.dispatchComplete = true
	h.handleDispatchPanic(tDoneDispatch, errors.New("after-dispatch"))
	if tDoneDispatch.fatalErr == nil {
		t.Fatal("dispatchComplete panic should record fatalErr")
	}
	// 再次调用触发 fatalErr 非 nil 分支。
	h.handleDispatchPanic(tDoneDispatch, errors.New("again"))

	tSnap := newDirectTask(context.Background(), nil)
	tSnap.snapshotTaken = true
	tSnap.snapshotMembers = []spaceMember{{id: 1}}
	tSnap.result.Recipients = 1
	h.handleDispatchPanic(tSnap, errors.New("snap-panic"))
	if _, err := tSnap.Wait(context.Background()); err == nil {
		t.Fatal("snapshot dispatch panic should converge with error")
	}
	tPre := newDirectTask(context.Background(), nil)
	tPre.result.Recipients = 1
	h.handleDispatchPanic(tPre, errors.New("pre-panic"))
	if _, err := tPre.Wait(context.Background()); err == nil {
		t.Fatal("pre-snapshot dispatch panic should converge with error")
	}

	// runDispatchJob 分支。
	h.runDispatchJob(nil)
	h.runDispatchJob(&Space{name: "missing"})
	space := &Space{name: "disp-cover", spaceMutex: new(sync.RWMutex)}
	htNil, _ := h.hub.SubmitWithValue(space, 1, nil)
	h.runDispatchJob(space) // nil Value 任务直接 Complete 并清理 coordinator
	if !htNil.Finished() {
		t.Fatal("nil value task should be finished")
	}
	if h.hub.HasPending(space) {
		t.Fatal("empty coord should be removed")
	}

	// pending 中 finishing / cancelRequested 分支。
	space2 := &Space{name: "disp-cover2", spaceMutex: new(sync.RWMutex)}
	tFin2 := newDirectTask(context.Background(), space2)
	tFin2.finishing = true
	htFin2, _ := h.hub.SubmitWithValue(space2, tFin2.payloadBytes, tFin2)
	tFin2.hubTask = htFin2
	tFin2.hub = h
	h.hub.Next(space2) // 让 finishing 任务成为 active 后由 Next 返回？改为直接派发
	h.hub.Complete(htFin2)
	tCancel := newDirectTask(context.Background(), space2)
	tCancel.cancelRequested.Store(true)
	htCancel, _ := h.hub.SubmitWithValue(space2, tCancel.payloadBytes, tCancel)
	tCancel.hubTask = htCancel
	tCancel.hub = h
	h.runDispatchJob(space2)
	if res, err := tCancel.Wait(context.Background()); !errors.Is(err, ErrBroadcastCanceled) || res.Recipients != 0 {
		t.Fatalf("cancel pending dispatch res=%+v err=%v", res, err)
	}

	// runDispatchJob 正常派发到空空间（无成员）走 dispatchTask 空批次完成。
	space3 := &Space{name: "disp-cover3", spaceMutex: new(sync.RWMutex)}
	tEmpty := newDirectTask(context.Background(), space3)
	tEmpty.hub = h
	htEmpty, _ := h.hub.SubmitWithValue(space3, tEmpty.payloadBytes, tEmpty)
	tEmpty.hubTask = htEmpty
	h.runDispatchJob(space3)
	// 上方 runDispatchJob 只认领并派发；空成员批次可能在 worker 队列，直接等待/完成。
	if !htEmpty.Finished() {
		h.dispatchTask(tEmpty)
	}
	if res, err := tEmpty.Wait(context.Background()); err != nil || res.Recipients != 0 {
		t.Fatalf("empty dispatch res=%+v err=%v", res, err)
	}
}

func TestSpaceBroadcastAsyncDispatchTaskEarlyBranches(t *testing.T) {
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()

	// ctx panic / ctx err / flags / space nil / space deleted / auth policy 分支。
	makeTask := func(sp *Space) *BroadcastTask {
		task := newDirectTask(context.Background(), sp)
		task.hub = h
		return task
	}
	taskPanic := makeTask(nil)
	taskPanic.ctx = &seqErrContext{Context: context.Background(), panics: map[int32]bool{1: true}}
	h.dispatchTask(taskPanic)
	if _, err := taskPanic.Wait(context.Background()); err == nil {
		t.Fatal("dispatch ctx panic should error")
	}
	taskErr := makeTask(nil)
	taskErr.ctx = &seqErrContext{Context: context.Background(), results: map[int32]error{1: context.Canceled}}
	h.dispatchTask(taskErr)
	if _, err := taskErr.Wait(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("dispatch ctx err=%v", err)
	}
	taskFlag := makeTask(nil)
	taskFlag.cancelRequested.Store(true)
	h.dispatchTask(taskFlag)
	if _, err := taskFlag.Wait(context.Background()); !errors.Is(err, ErrBroadcastCanceled) {
		t.Fatalf("dispatch flag err=%v", err)
	}
	taskNoSpace := makeTask(nil)
	h.dispatchTask(taskNoSpace)
	if _, err := taskNoSpace.Wait(context.Background()); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("dispatch nil space err=%v", err)
	}
	delSpace := &Space{name: "del-dispatch", spaceMutex: new(sync.RWMutex), deleted: true}
	taskDeleted := makeTask(delSpace)
	h.dispatchTask(taskDeleted)
	if _, err := taskDeleted.Wait(context.Background()); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("dispatch deleted space err=%v", err)
	}
	authSpace := &Space{name: "auth-dispatch", spaceMutex: new(sync.RWMutex), recheckAuthOnSend: true, spaceAuth: func(*Client) bool { return true }}
	taskAuth := makeTask(authSpace)
	h.dispatchTask(taskAuth)
	if res, err := taskAuth.Wait(context.Background()); err != nil || res.Recipients != 0 {
		t.Fatalf("dispatch auth res=%+v err=%v", res, err)
	}
	// space.clients == nil 分支 + 空成员完成。
	nilClients := &Space{name: "nil-clients", spaceMutex: new(sync.RWMutex)}
	taskNilClients := makeTask(nilClients)
	h.dispatchTask(taskNilClients)
	if res, err := taskNilClients.Wait(context.Background()); err != nil || res.Recipients != 0 {
		t.Fatalf("nil clients dispatch res=%+v err=%v", res, err)
	}
	// dispatchTask 中 task 已 finishing 时的 post-snapshot ctx 分支/重复调用保护。
	taskFin := makeTask(nilClients)
	taskFin.finishing = true
	h.dispatchTask(taskFin)
}

// ==================== finishClaimed / helper coverage ====================

func TestSpaceBroadcastAsyncFinishClaimedCoverage(t *testing.T) {
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()
	h.finishClaimed(nil)
	var nilHub *spaceBroadcastHub
	nilHub.finishClaimed(nil)

	// directAbortOutcome 全部分支。
	task := &BroadcastTask{}
	task.deleteRequested.Store(true)
	if s, _ := task.directAbortOutcome(nil, false); s != asyncSendDeleted {
		t.Fatal("direct delete status")
	}
	task = &BroadcastTask{}
	task.stopRequested.Store(true)
	if s, _ := task.directAbortOutcome(nil, false); s != asyncSendCanceled {
		t.Fatal("direct stop status")
	}
	task = &BroadcastTask{}
	if s, _ := task.directAbortOutcome(nil, true); s != asyncSendCanceled {
		t.Fatal("direct hubStopping status")
	}
	task = &BroadcastTask{}
	task.cancelRequested.Store(true)
	if s, _ := task.directAbortOutcome(nil, false); s != asyncSendCanceled {
		t.Fatal("direct cancel status")
	}
	task = &BroadcastTask{}
	task.authUnsupported.Store(true)
	if s, _ := task.directAbortOutcome(nil, false); s != asyncSendFailed {
		t.Fatal("direct auth status")
	}
	task = &BroadcastTask{}
	if s, _ := task.directAbortOutcome(context.Canceled, false); s != asyncSendCanceled {
		t.Fatal("direct ctx status")
	}
	task = &BroadcastTask{}
	if s, _ := task.directAbortOutcome(nil, false); s != asyncSendCanceled {
		t.Fatal("direct default status")
	}

	// finalizeSnapshotDirect 重复调用。
	ft := newDirectTask(context.Background(), nil)
	ft.cancelRequested.Store(true)
	h.finalizeSnapshotDirect(ft, nil, asyncSendCanceled, ErrBroadcastCanceled)
	if _, err := ft.Wait(context.Background()); !errors.Is(err, ErrBroadcastCanceled) {
		t.Fatalf("direct finalize err=%v", err)
	}
	h.finalizeSnapshotDirect(ft, nil, asyncSendCanceled, ErrBroadcastCanceled)

	// finishClaimed 重复调用（首 guard）。
	h.finishClaimed(ft)

	// finishClaimed 并发第二 guard：持有 h.mu 让两者都通过首 guard 后竞争。
	ct := newDirectTask(context.Background(), nil)
	sig := make(chan struct{}, 2)
	ct.ctx = &signalErrContext{ch: sig}
	ct.snapshotTaken = true
	_ = sig
	var wg sync.WaitGroup
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer wg.Done()
			h.finishClaimed(ct)
		}()
	}
	wg.Wait()
	if _, err := ct.Wait(context.Background()); err != nil {
		t.Fatalf("concurrent finish err=%v", err)
	}

	// finishClaimed panic ctx 设置 fatalErr、omitted clamp、dedup、auth flag、join 分支。
	pt := newDirectTask(&panicErrContext{Context: context.Background(), panicAt: 1}, nil)
	pt.snapshotTaken = true
	h.finishClaimed(pt)
	if _, err := pt.Wait(context.Background()); err == nil {
		t.Fatal("finish panic ctx should error")
	}
	ot := newDirectTask(context.Background(), nil)
	ot.snapshotTaken = true
	ot.samples = []*BroadcastRecipientError{
		NewBroadcastRecipientError(1, ErrBroadcastCanceled),
		NewBroadcastRecipientError(2, ErrBroadcastCanceled),
	}
	h.finishClaimed(ot)
	if res, _ := ot.Wait(context.Background()); res.Omitted != 0 {
		t.Fatalf("omitted clamp res=%+v", res)
	}
	dedupTask := newDirectTask(&seqErrContext{Context: context.Background(), results: map[int32]error{1: errors.New("same-text")}}, nil)
	dedupTask.snapshotTaken = true
	dedupTask.fatalErr = errors.New("same-text")
	h.finishClaimed(dedupTask)
	if _, err := dedupTask.Wait(context.Background()); err == nil {
		t.Fatal("dedup finish expected error")
	}
	joinTask := newDirectTask(context.Background(), nil)
	joinTask.snapshotTaken = true
	joinTask.stopRequested.Store(true)
	joinTask.deleteRequested.Store(true)
	joinTask.authUnsupported.Store(true)
	joinTask.cancelRequested.Store(true)
	h.finishClaimed(joinTask)
	if _, err := joinTask.Wait(context.Background()); !errors.Is(err, ErrServerClosed) || !errors.Is(err, ErrSpaceDeleted) ||
		!errors.Is(err, ErrSpaceBroadcastAuthUnsupported) || !errors.Is(err, ErrBroadcastCanceled) {
		t.Fatalf("join finish err=%v", err)
	}
	emptyPayload := newDirectTask(context.Background(), nil)
	emptyPayload.snapshotTaken = true
	emptyPayload.payloadBytes = 0
	h.finishClaimed(emptyPayload)
}
