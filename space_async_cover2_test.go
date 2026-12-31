package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func asyncHelperEnv(t *testing.T) (*Server, *Space, *Client, uint64) {
	t.Helper()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "helper-room")
	c := asyncJoinClient(t, srv, sp, 1)
	token := testSpaceToken(sp, c.ID)
	return srv, sp, c, token
}

func TestSpaceBroadcastAsyncSubmitExtraCoverage(t *testing.T) {
	ctx := context.Background()
	var nilServer *Server
	if _, err := nilServer.SendAllSpaceAsync(ctx, "x", 100, 1); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil server err=%v", err)
	}

	t.Run("object-success-and-new-message-error", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "obj-room")
		c := asyncJoinClient(t, srv, sp, 1)
		p := map[string]int{"a": 1}
		task, err := srv.SendAllSpaceAsync(ctx, "obj-room", 100, p)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := task.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("object res=%+v err=%v", res, err)
		}
		msgs := asyncDrainClient(c)
		if len(msgs) != 1 || len(msgs[0].data) < 4 {
			t.Fatalf("object msgs=%+v", msgs)
		}
		var got map[string]int
		if err := json.Unmarshal(msgs[0].data[4:], &got); err != nil || got["a"] != 1 {
			t.Fatalf("object payload=%q err=%v", msgs[0].data[4:], err)
		}
		// 自定义 marshal 返回空 payload 触发 NewSendMessage 错误。
		sp.spaceLock().Lock()
		sp.jsonMarshal = func(any) ([]byte, error) { return []byte{}, nil }
		sp.spaceLock().Unlock()
		if _, err := srv.SendAllSpaceAsync(ctx, "obj-room", 100, p); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("empty json marshal err=%v", err)
		}
	})

	t.Run("deleted-during-marshal-and-nil-ctx", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "marshal-del")
		sp.spaceLock().Lock()
		sp.jsonMarshal = func(any) ([]byte, error) {
			sp.markDeleted()
			return []byte(`{"ok":true}`), nil
		}
		sp.spaceLock().Unlock()
		if _, err := srv.SendAllSpaceAsync(ctx, "marshal-del", 100, 1); !errors.Is(err, ErrSpaceDeleted) {
			t.Fatalf("deleted during marshal err=%v", err)
		}

		srv2 := asyncTestServer(t, nil)
		sp2 := asyncRegisterSpace(t, srv2, "nil-ctx")
		asyncJoinClient(t, srv2, sp2, 2)
		p := []byte("nil-ctx")
		task, err := srv2.SendAllSpaceBytesAsync(nil, "nil-ctx", &p)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := task.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("nil ctx res=%+v err=%v", res, err)
		}
	})

	t.Run("admission-stopping-flag", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "stop-flag-room")
		asyncJoinClient(t, srv, sp, 1)
		h := srv.spaceBroadcastHubForUse()
		h.stoppingFlag.Store(true)
		p := []byte("x")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "stop-flag-room", &p); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("stopping flag err=%v", err)
		}
	})
}

func TestSpaceBroadcastAsyncRunJobRecoverPanicCoverage(t *testing.T) {
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()
	sp := &Space{name: "panic-dispatch", spaceMutex: new(sync.RWMutex)}
	c := &Client{ID: 1, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	testSeedSpaceMemberAt(sp, c.ID, 1, c)
	task := newDirectTask(context.Background(), sp)
	task.hub = h
	hubTask, err := h.hub.SubmitWithValue(sp, task.payloadBytes, task)
	if err != nil {
		t.Fatal(err)
	}
	task.hubTask = hubTask
	h.mu.Lock()
	h.workers = 0 // 触发 dispatchTask 分片切片越界 panic，由 runJob recover 收敛。
	h.mu.Unlock()
	h.runJob(broadcastJob{space: sp})
	res, err := task.Wait(context.Background())
	if err == nil || res.Recipients != 1 || res.Failed != 1 {
		t.Fatalf("runJob panic res=%+v err=%v", res, err)
	}
	h.mu.Lock()
	h.workers = 1
	h.mu.Unlock()
}

var asyncCover2AuthSpaceSeq atomic.Uint64

func TestSpaceBroadcastAsyncRunBatchExtraCoverage(t *testing.T) {
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()

	t.Run("batch-start-deleted-space", func(t *testing.T) {
		sp := &Space{name: "batch-del", spaceMutex: new(sync.RWMutex), deleted: true}
		task := newDirectTask(context.Background(), sp)
		task.snapshotTaken = true
		task.result.Recipients = 1
		task.dispatchComplete = true
		batch := &broadcastBatch{task: task, members: []spaceMember{{id: 1}}}
		h.runBatch(batch)
		res, err := task.Wait(context.Background())
		if !errors.Is(err, ErrSpaceDeleted) || res.Deleted != 1 {
			t.Fatalf("batch deleted res=%+v err=%v", res, err)
		}
	})

	t.Run("batch-start-auth-policy-not-bound", func(t *testing.T) {
		// 未注册 Space 的 owner 为空，会复用进程级 fallback 适配器；
		// 使用唯一空间名避免 -count 重复运行时复用上一轮建连成员 token 导致跳过。
		sp := &Space{name: fmt.Sprintf("batch-auth-%d", asyncCover2AuthSpaceSeq.Add(1)), spaceMutex: new(sync.RWMutex), recheckAuthOnSend: true, spaceAuth: func(*Client) bool { return true }}
		task := newDirectTask(context.Background(), sp)
		task.hub = h
		task.snapshotTaken = true
		task.result.Recipients = 1
		task.dispatchComplete = true
		c := &Client{ID: 1, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
		testSetSendQueue(c, 4)
		asyncInsertRawMember(sp, 1, c)
		batch := &broadcastBatch{task: task, members: []spaceMember{{id: 1, client: c, token: 1}}}
		h.runBatch(batch)
		res, err := task.Wait(context.Background())
		if err != nil || res.Failed != 1 || len(res.Samples) != 1 ||
			res.Samples[0].Category() != BroadcastErrorCategoryAuth {
			t.Fatalf("batch auth res=%+v err=%v", res, err)
		}
	})
}

func TestSpaceBroadcastAsyncDispatchTaskFinishingGuards(t *testing.T) {
	srv := asyncTestServer(t, nil)
	h := srv.spaceBroadcastHubForUse()
	newTask := func(sp *Space) *BroadcastTask {
		task := newDirectTask(context.Background(), sp)
		task.hub = h
		task.finishing = true
		return task
	}
	// 各 guard 的 !finishing&&!finished 为 false 分支：finishing 任务应原样不派发、不完成。
	assertGuarded := func(name string, task *BroadcastTask) {
		t.Helper()
		task.mu.Lock()
		finished, finishing := task.finished, task.finishing
		fatalErr, recipients := task.fatalErr, task.result.Recipients
		snapshotTaken, snapshotMembers := task.snapshotTaken, len(task.snapshotMembers)
		task.mu.Unlock()
		if finished || !finishing || fatalErr != nil || recipients != 0 || snapshotTaken || snapshotMembers != 0 {
			t.Fatalf("%s: finishing task mutated: finished=%v finishing=%v fatal=%v recipients=%d snapshot=%v/%d",
				name, finished, finishing, fatalErr, recipients, snapshotTaken, snapshotMembers)
		}
		if task.dispatchComplete {
			t.Fatalf("%s: finishing task dispatchComplete changed", name)
		}
		select {
		case <-task.done:
			t.Fatalf("%s: finishing task completed", name)
		default:
		}
	}
	tPanic := newTask(nil)
	tPanic.ctx = &seqErrContext{Context: context.Background(), panics: map[int32]bool{1: true}}
	h.dispatchTask(tPanic)
	assertGuarded("pre-snapshot panic", tPanic)
	tCtx := newTask(nil)
	tCtx.ctx = &seqErrContext{Context: context.Background(), results: map[int32]error{1: context.Canceled}}
	h.dispatchTask(tCtx)
	assertGuarded("pre-snapshot ctx", tCtx)
	tFlag := newTask(nil)
	tFlag.cancelRequested.Store(true)
	h.dispatchTask(tFlag)
	assertGuarded("cancel flag", tFlag)
	tNoSpace := newTask(nil)
	h.dispatchTask(tNoSpace)
	assertGuarded("nil space", tNoSpace)
	delSpace := &Space{name: "guard-del", spaceMutex: new(sync.RWMutex), deleted: true}
	tDel := newTask(delSpace)
	h.dispatchTask(tDel)
	assertGuarded("deleted space", tDel)
	authSpace := &Space{name: "guard-auth", spaceMutex: new(sync.RWMutex), recheckAuthOnSend: true, spaceAuth: func(*Client) bool { return true }}
	tAuth := newTask(authSpace)
	h.dispatchTask(tAuth)
	assertFinalized := func(name string, task *BroadcastTask) {
		t.Helper()
		task.mu.Lock()
		finished, snapshotTaken := task.finished, task.snapshotTaken
		task.mu.Unlock()
		if !snapshotTaken || !finished {
			t.Fatalf("%s: post-snapshot branch snapshot=%v finished=%v, want both true", name, snapshotTaken, finished)
		}
		select {
		case <-task.done:
		default:
			t.Fatalf("%s: finalized task done not closed", name)
		}
	}
	assertFinalized("auth space", tAuth)

	// 快照后 panic 的 finishing 分支。
	space := &Space{name: "guard-post-panic", spaceMutex: new(sync.RWMutex)}
	tPostPanic := newTask(space)
	tPostPanic.ctx = &seqErrContext{Context: context.Background(), panics: map[int32]bool{2: true}}
	h.dispatchTask(tPostPanic)
	tPostPanic.mu.Lock()
	postSnapshot, postFinished, postFatal := tPostPanic.snapshotTaken, tPostPanic.finished, tPostPanic.fatalErr
	tPostPanic.mu.Unlock()
	if !postSnapshot || postFinished || postFatal != nil {
		t.Fatalf("post-snapshot panic guard snapshot=%v finished=%v fatal=%v", postSnapshot, postFinished, postFatal)
	}
	select {
	case <-tPostPanic.done:
		t.Fatal("post-snapshot panic finishing task should not complete")
	default:
	}
}

func TestSpaceBroadcastAsyncWaitFrameBudgetReadyUnit(t *testing.T) {
	if err := waitFrameBudgetReadyAsync(nil, nil, nil, 0); err != nil {
		t.Fatalf("nil frame err=%v", err)
	}
	f := newFrameBudget(nil, 0, 0)
	f.mu.Lock()
	f.readyClosed = true
	f.mu.Unlock()
	if err := waitFrameBudgetReadyAsync(nil, f, nil, 0); err != nil {
		t.Fatalf("readyClosed err=%v", err)
	}
	f2 := newFrameBudget(nil, 0, 0)
	f2.state.Store(uint32(frameBudgetReserved))
	if err := waitFrameBudgetReadyAsync(nil, f2, nil, 0); err != nil {
		t.Fatalf("reserved state err=%v", err)
	}
	f3 := newFrameBudget(nil, 0, 0)
	f3.state.Store(uint32(frameBudgetReserving))
	f3.mu.Lock()
	f3.ready = make(chan struct{})
	f3.mu.Unlock()
	if err := waitFrameBudgetReadyAsync(nil, f3, nil, time.Millisecond); !errors.Is(err, errFrameBudgetWaitTimeout) {
		t.Fatalf("timeout err=%v", err)
	}
	f3.state.Store(uint32(frameBudgetReserving))
	abort := make(chan struct{})
	close(abort)
	if err := waitFrameBudgetReadyAsync(nil, f3, abort, time.Second); !errors.Is(err, errBroadcastTaskAborted) {
		t.Fatalf("abort err=%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f3.state.Store(uint32(frameBudgetReserving))
	if err := waitFrameBudgetReadyAsync(ctx, f3, nil, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx err=%v", err)
	}
	f4 := newFrameBudget(nil, 0, 0)
	f4.state.Store(uint32(frameBudgetReserving))
	go func() {
		for {
			f4.mu.Lock()
			ch := f4.ready
			f4.mu.Unlock()
			if ch != nil {
				close(ch)
				return
			}
			runtime.Gosched()
		}
	}()
	if err := waitFrameBudgetReadyAsync(nil, f4, nil, time.Second); err != nil {
		t.Fatalf("ready wake err=%v", err)
	}
}

func TestSpaceBroadcastAsyncHelperDirectCoverage(t *testing.T) {
	ctx := context.Background()
	srv, sp, c, token := asyncHelperEnv(t)
	task := newDirectTask(ctx, sp)
	nc := (*Client)(nil)
	if res := nc.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, nil, task); res.status != asyncSendSkipped {
		t.Fatalf("nil client status=%v", res.status)
	}
	noMutex := &Client{}
	if res := noMutex.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, nil, task); res.status != asyncSendSkipped {
		t.Fatalf("nil mutex status=%v", res.status)
	}
	if res := c.sendPreparedForSpaceAsync(nil, token, websocket.BinaryMessage, []byte("x"), false, nil, task); res.status != asyncSendDeleted {
		t.Fatalf("nil space status=%v", res.status)
	}
	deadSpace := &Space{name: "dead-helper", spaceMutex: new(sync.RWMutex), deleted: true}
	if res := c.sendPreparedForSpaceAsync(deadSpace, token, websocket.BinaryMessage, []byte("x"), false, nil, task); res.status != asyncSendDeleted {
		t.Fatalf("deleted space status=%v", res.status)
	}
	sp2, err := NewSpace("auth-helper", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := sp2.Join(c); err != nil {
		t.Fatal(err)
	}
	token2 := testSpaceToken(sp2, c.ID)
	sp2.SetSpaceAuth(func(*Client) bool { return true })
	sp2.SetRecheckAuthOnSend(true)
	if res := c.sendPreparedForSpaceAsync(sp2, token2, websocket.BinaryMessage, []byte("x"), false, nil, task); res.status != asyncSendFailed {
		t.Fatalf("auth helper status=%v", res.status)
	}

	// task 原子状态在锁内二次检查（顶层 abortedOutcome 阻塞期间设置标志）。
	flagCases := []struct {
		name   string
		set    func(*BroadcastTask)
		status asyncSendStatus
	}{
		{"delete", func(t *BroadcastTask) { t.deleteRequested.Store(true) }, asyncSendDeleted},
		{"stop", func(t *BroadcastTask) { t.stopRequested.Store(true) }, asyncSendCanceled},
		{"cancel", func(t *BroadcastTask) { t.cancelRequested.Store(true) }, asyncSendCanceled},
		{"auth", func(t *BroadcastTask) { t.authUnsupported.Store(true) }, asyncSendFailed},
	}
	for _, tc := range flagCases {
		blockCtx := newBlockErrContext(1, nil)
		ft := newDirectTask(blockCtx, sp)
		done := make(chan asyncSendResult, 1)
		go func() {
			done <- c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, nil, ft)
		}()
		blockCtx.WaitBlocked(t)
		tc.set(ft)
		blockCtx.Release()
		res := <-done
		if res.status != tc.status {
			t.Fatalf("flag %s status=%v", tc.name, res.status)
		}
	}
	_ = asyncDrainClient(c)

	// TryRLock 等待路径：continue 与等待后 abort 分支。
	c.rwMutex.Lock()
	contTask := newDirectTask(ctx, sp)
	doneCont := make(chan asyncSendResult, 1)
	go func() {
		doneCont <- c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("cont"), false, nil, contTask)
	}()
	for i := 0; i < 200; i++ {
		runtime.Gosched()
	}
	c.rwMutex.Unlock()
	if res := <-doneCont; res.status != asyncSendEnqueued {
		t.Fatalf("TryRLock continue status=%v err=%v", res.status, res.err)
	}
	_ = asyncDrainClient(c)

	c.rwMutex.Lock()
	abortTask := newDirectTask(ctx, sp)
	doneAbort := make(chan asyncSendResult, 1)
	go func() {
		doneAbort <- c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("abort"), false, nil, abortTask)
	}()
	for i := 0; i < 200; i++ {
		runtime.Gosched()
	}
	abortTask.cancelRequested.Store(true)
	c.rwMutex.Unlock()
	if res := <-doneAbort; res.status != asyncSendCanceled {
		t.Fatalf("TryRLock abort status=%v err=%v", res.status, res.err)
	}

	// frame: claim exhausted / default invalid state / wait timeout / wait wake then abort。
	validTask := newDirectTask(ctx, sp)
	fClaim := newFrameBudget(srv, srv.configGeneration(), 0)
	fClaim.state.Store(uint32(frameBudgetReserved))
	if res := c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, fClaim, validTask); res.status != asyncSendFailed || !errors.Is(res.err, errFrameBudgetClaimExhausted) {
		t.Fatalf("claim exhausted res=%+v", res)
	}
	fClaim.releaseBase()

	fBad := newFrameBudget(srv, srv.configGeneration(), 1)
	fBad.state.Store(99)
	if res := c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, fBad, validTask); res.status != asyncSendFailed || !errors.Is(res.err, errFrameBudgetClaimExhausted) {
		t.Fatalf("bad state res=%+v", res)
	}
	fBad.releaseBase()

	fTimeout := newFrameBudget(srv, srv.configGeneration(), 1)
	fTimeout.state.Store(uint32(frameBudgetReserving))
	if res := c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("x"), false, fTimeout, validTask); res.status != asyncSendFailed || !errors.Is(res.err, errFrameBudgetWaitTimeout) {
		t.Fatalf("wait timeout res=%+v", res)
	}
	fTimeout.releaseBase()

	fWake := newFrameBudget(srv, srv.configGeneration(), 1)
	fWake.state.Store(uint32(frameBudgetReserving))
	wakeTask := newDirectTask(ctx, sp)
	wakeDone := make(chan asyncSendResult, 1)
	go func() {
		wakeDone <- c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("wake"), false, fWake, wakeTask)
	}()
	for i := 0; i < 200; i++ {
		fWake.mu.Lock()
		ready := fWake.ready != nil
		fWake.mu.Unlock()
		if ready {
			break
		}
		runtime.Gosched()
	}
	wakeTask.cancelRequested.Store(true)
	fWake.mu.Lock()
	fWake.state.Store(uint32(frameBudgetReserved))
	fWake.readyClosed = true
	if fWake.ready != nil {
		close(fWake.ready)
	}
	fWake.mu.Unlock()
	if res := <-wakeDone; res.status != asyncSendCanceled {
		t.Fatalf("wake abort res=%+v", res)
	}
	fWake.releaseBase()

	// 入队 panic 触发 helper panic recover（pendingMsg 分支与非 frame 分支）。
	closedSpace := &Space{name: "closed-ch", spaceMutex: new(sync.RWMutex)}
	closedClient := newTestAsyncClient(99, &websocket.Conn{}, srv)
	if err := closedSpace.Join(closedClient); err != nil {
		t.Fatal(err)
	}
	closedToken := testSpaceToken(closedSpace, closedClient.ID)
	closedClient.rwMutex.Lock()
	testSetSendQueue(closedClient, 1)
	testSetSendEnqueueHook(closedClient, func(outboundMessage) bool { panic("closed queue enqueue") })
	closedClient.rwMutex.Unlock()

	panicTask := newDirectTask(ctx, closedSpace)
	if res := closedClient.sendPreparedForSpaceAsync(closedSpace, closedToken, websocket.BinaryMessage, []byte("x"), false, nil, panicTask); res.status != asyncSendFailed || res.err == nil {
		t.Fatalf("non-frame panic res=%+v", res)
	}
	fPanic := newFrameBudget(srv, srv.configGeneration(), 1)
	fPanic.state.Store(uint32(frameBudgetReserved))
	panicTask2 := newDirectTask(ctx, closedSpace)
	if res := closedClient.sendPreparedForSpaceAsync(closedSpace, closedToken, websocket.BinaryMessage, []byte("x"), false, fPanic, panicTask2); res.status != asyncSendFailed || res.err == nil {
		t.Fatalf("frame panic res=%+v", res)
	}
	fPanic.releaseBase()
	if closedClient.Stats().QueuedBytes != 0 {
		t.Fatalf("panic helper leaked local bytes=%d", closedClient.Stats().QueuedBytes)
	}

	// Wait 内 Wait(ctx) ctx.Err 分支（自定义 Err 返回错误）与 spaceDeletedOrNotFound 其余方法。
	if !strings.Contains(newSpaceDeletedOrNotFoundError().Error(), "space") {
		t.Fatal("spaceDeletedOrNotFoundError Error mismatch")
	}
	if errors.Unwrap(newSpaceDeletedOrNotFoundError()) == nil {
		t.Fatal("spaceDeletedOrNotFoundError Unwrap nil")
	}
}

func TestSpaceBroadcastAsyncWriterStartAndHookCoverage(t *testing.T) {
	t.Run("writer-start-non-frame", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "writer-plain")
		conn, peer, cleanup := covWSPair(t)
		defer cleanup()
		c := NewWebSocketClient(1, "writer", "/", PC_WEB, conn, srv)
		c.OnError = func(EventError, error) {}
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
		p := []byte("writer-plain")
		task, err := srv.SendAllSpaceBytesAsync(context.Background(), "writer-plain", &p)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
			t.Fatalf("writer task res=%+v err=%v", res, err)
		}
		asyncWaitFor(t, "writer not started", func() bool { return c.writerStarted.Load() })
		_ = peer.Close()
		_ = c.Close()
	})

	t.Run("writer-start-frame-path", func(t *testing.T) {
		srv := asyncTestServer(t, func(cfg *WSConfig) {
			cfg.SharedPayloadSingleCharge = true
			cfg.MaxTotalQueuedBytes = 4096
		})
		sp := asyncRegisterSpace(t, srv, "writer-frame")
		conn1, peer1, cleanup1 := covWSPair(t)
		defer cleanup1()
		conn2, peer2, cleanup2 := covWSPair(t)
		defer cleanup2()
		c1 := NewWebSocketClient(1, "wf1", "/", PC_WEB, conn1, srv)
		c1.OnError = func(EventError, error) {}
		c2 := NewWebSocketClient(2, "wf2", "/", PC_WEB, conn2, srv)
		c2.OnError = func(EventError, error) {}
		if err := sp.Join(c1); err != nil {
			t.Fatal(err)
		}
		if err := sp.Join(c2); err != nil {
			t.Fatal(err)
		}
		p := []byte("writer-frame")
		task, err := srv.SendAllSpaceBytesAsync(context.Background(), "writer-frame", &p)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 2 {
			t.Fatalf("frame writer task res=%+v err=%v", res, err)
		}
		asyncWaitFor(t, "frame writers not started", func() bool {
			return c1.writerStarted.Load() && c2.writerStarted.Load()
		})
		_ = peer1.Close()
		_ = peer2.Close()
		_ = c1.Close()
		_ = c2.Close()
	})

	t.Run("before-reserve-cas-hook-and-failed-state", func(t *testing.T) {
		srv, sp, c, token := asyncHelperEnv(t)
		f := newFrameBudget(srv, srv.configGeneration(), 1)
		f.beforeReserveCAS = func() {
			f.mu.Lock()
			f.err = ErrQueuedBytesExceeded
			f.state.Store(uint32(frameBudgetFailed))
			f.mu.Unlock()
		}
		task := newDirectTask(context.Background(), sp)
		res := c.sendPreparedForSpaceAsync(sp, token, websocket.BinaryMessage, []byte("hook"), false, f, task)
		if res.status != asyncSendFailed || !errors.Is(res.err, ErrQueuedBytesExceeded) {
			t.Fatalf("hook res=%+v", res)
		}
		f.releaseBase()
		if c.Stats().QueuedBytes != 0 {
			t.Fatalf("hook leaked local bytes=%d", c.Stats().QueuedBytes)
		}
	})
}

func TestSpaceBroadcastAsyncRunBatchAbortedElseCoverage(t *testing.T) {
	srv, sp, c, token := asyncHelperEnv(t)
	h := srv.spaceBroadcastHubForUse()
	f := newFrameBudget(srv, srv.configGeneration(), 1)
	f.state.Store(uint32(frameBudgetReserving))
	task := newDirectTask(context.Background(), sp)
	task.hub = h
	task.frame = f
	task.snapshotTaken = true
	task.result.Recipients = 1
	task.dispatchComplete = true
	task.requestAbort() // 无 cancel/stop flag，helper 返回 asyncSendAborted，runBatch 落入 else 分支。
	batch := &broadcastBatch{task: task, members: []spaceMember{{id: c.ID, client: c, token: token}}}
	h.runBatch(batch)
	res, err := task.Wait(context.Background())
	if err != nil || res.Recipients != 1 || res.Failed != 1 {
		t.Fatalf("aborted else res=%+v err=%v", res, err)
	}
	f.releaseBase()
}

func TestSpaceBroadcastAsyncIdleRetireAndRestart(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 2 })
	sp := asyncRegisterSpace(t, srv, "retire-a")
	c := asyncJoinClient(t, srv, sp, 1)
	p := []byte("retire")
	task, err := srv.SendAllSpaceBytesAsync(context.Background(), "retire-a", &p)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("retire task res=%+v err=%v", res, err)
	}
	_ = asyncDrainClient(c)
	if err := srv.DeleteSpace("retire-a"); err != nil {
		t.Fatal(err)
	}
	h := srv.spaceBroadcastHubSnapshot()
	asyncWaitFor(t, "idle workers did not retire", func() bool {
		h.mu.Lock()
		running := h.workersRunning
		started := h.started
		h.mu.Unlock()
		return !started && running == 0
	})
	// 回收后新任务按需重启固定 worker。
	sp2 := asyncRegisterSpace(t, srv, "retire-b")
	c2 := asyncJoinClient(t, srv, sp2, 2)
	task2, err := srv.SendAllSpaceBytesAsync(context.Background(), "retire-b", &p)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := task2.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("restart task res=%+v err=%v", res, err)
	}
	_ = asyncDrainClient(c2)
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	asyncVerifyNoLeaks(t)
}

func TestSpaceBroadcastAsyncDeleteRetiresWorkersWithoutStopNoLeak(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 2 })
	sp := asyncRegisterSpace(t, srv, "retire-leak")
	c := asyncJoinClient(t, srv, sp, 1)
	p := []byte("retire-leak")
	task, err := srv.SendAllSpaceBytesAsync(context.Background(), "retire-leak", &p)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("task res=%+v err=%v", res, err)
	}
	_ = asyncDrainClient(c)
	if err := srv.DeleteSpace("retire-leak"); err != nil {
		t.Fatal(err)
	}
	h := srv.spaceBroadcastHubSnapshot()
	asyncWaitFor(t, "workers did not retire after delete", func() bool {
		h.mu.Lock()
		running := h.workersRunning
		h.mu.Unlock()
		return running == 0
	})
	asyncVerifyNoLeaks(t)
}
