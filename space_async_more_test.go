package ws

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockErrContext struct {
	context.Context
	calls    atomic.Int32
	target   int32
	waitOnce sync.Once
	waiting  chan struct{}
	release  chan struct{}
	result   error
}

func newBlockErrContext(target int32, result error) *blockErrContext {
	return &blockErrContext{
		Context: context.Background(),
		target:  target,
		waiting: make(chan struct{}),
		release: make(chan struct{}),
		result:  result,
	}
}

func (c *blockErrContext) Err() error {
	n := c.calls.Add(1)
	if n < c.target {
		return nil
	}
	if n == c.target {
		c.waitOnce.Do(func() { close(c.waiting) })
		<-c.release
		return c.result
	}
	return c.result
}

func (c *blockErrContext) WaitBlocked(t *testing.T) {
	t.Helper()
	select {
	case <-c.waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not reach blocking context")
	}
}

func (c *blockErrContext) Release() {
	select {
	case <-c.release:
	default:
		close(c.release)
	}
}

// ==================== Wait / Cancel / ctx ====================

func TestSpaceBroadcastAsyncWaitAndCancel(t *testing.T) {
	ctx := context.Background()

	t.Run("wait-ctx-cancel-does-not-cancel-task-and-completed-priority", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "wait-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, nil)
		p := []byte("wait")
		task, err := srv.SendAllSpaceBytesAsync(blockCtx, "wait-room", &p)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, task)
		blockCtx.WaitBlocked(t)
		waitCtx, cancel := context.WithCancel(context.Background())
		cancel()
		res, err := task.Wait(waitCtx)
		if res != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("wait canceled res=%+v err=%v", res, err)
		}
		select {
		case <-task.done:
			t.Fatal("wait ctx cancel must not cancel task")
		default:
		}
		blockCtx.Release()
		res, err = task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Enqueued != 1 {
			t.Fatalf("completed res=%+v err=%v", res, err)
		}
		// 已完成时即使 wait ctx 已取消也优先返回结果。
		res2, err2 := task.Wait(waitCtx)
		if err2 != nil || res2.Enqueued != 1 {
			t.Fatalf("completed priority res=%+v err=%v", res2, err2)
		}
		// 多调用方并发等待。
		var wg sync.WaitGroup
		results := make(chan *BroadcastResult, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, e := task.Wait(ctx)
				if e != nil || r.Enqueued != 1 {
					t.Errorf("concurrent wait r=%+v e=%v", r, e)
					return
				}
				results <- r
			}()
		}
		wg.Wait()
		close(results)
		count := 0
		for range results {
			count++
		}
		if count != 4 {
			t.Fatalf("concurrent wait results=%d", count)
		}
		_ = asyncDrainClient(locked)
	})

	t.Run("cancel-active-and-completed-noop", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "cancel-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, nil)
		p := []byte("cancel")
		task, err := srv.SendAllSpaceBytesAsync(blockCtx, "cancel-room", &p)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, task)
		blockCtx.WaitBlocked(t)
		task.Cancel()
		task.Cancel()
		blockCtx.Release()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || res.Recipients != 1 || res.Canceled != 1 || res.Enqueued != 0 {
			t.Fatalf("cancel result res=%+v err=%v", res, err)
		}
		if len(res.Samples) != 1 || res.Samples[0].Category() != BroadcastErrorCategoryCanceled ||
			!errors.Is(res.Samples[0], ErrBroadcastCanceled) {
			t.Fatalf("cancel sample=%#v", res.Samples)
		}
		// 已完成 Cancel no-op；每次 Wait 返回切片克隆。
		res.Samples = append(res.Samples, nil)
		task.Cancel()
		again, err2 := task.Wait(ctx)
		if !errors.Is(err2, ErrBroadcastCanceled) || len(again.Samples) != 1 || again.Canceled != 1 {
			t.Fatalf("cancel after complete again=%+v err=%v", again, err2)
		}
		if len(asyncDrainClient(locked)) != 0 {
			t.Fatal("canceled recipient must not enqueue")
		}
	})

	t.Run("cancel-before-snapshot-zero-counts", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "cancel-pre-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, nil)
		p1 := []byte("one")
		t1, err := srv.SendAllSpaceBytesAsync(blockCtx, "cancel-pre-room", &p1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, t1)
		blockCtx.WaitBlocked(t)
		p2 := []byte("two")
		t2, err := srv.SendAllSpaceBytesAsync(ctx, "cancel-pre-room", &p2)
		if err != nil {
			t.Fatal(err)
		}
		t2.Cancel()
		res, err := t2.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || res.Recipients != 0 || res.Canceled != 0 || res.Deleted != 0 {
			t.Fatalf("pre-snapshot cancel res=%+v err=%v", res, err)
		}
		blockCtx.Release()
		if r1, e1 := t1.Wait(ctx); e1 != nil || r1.Enqueued != 1 {
			t.Fatalf("t1 res=%+v err=%v", r1, e1)
		}
		_ = asyncDrainClient(locked)
	})

	t.Run("task-ctx-cancel-counts-canceled-without-sentinel", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "ctx-cancel-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, context.Canceled)
		p := []byte("ctx")
		task, err := srv.SendAllSpaceBytesAsync(blockCtx, "ctx-cancel-room", &p)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, task)
		blockCtx.WaitBlocked(t)
		blockCtx.Release()
		res, err := task.Wait(ctx)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrBroadcastCanceled) ||
			res.Recipients != 1 || res.Canceled != 1 {
			t.Fatalf("ctx cancel res=%+v err=%v", res, err)
		}
		if len(res.Samples) != 1 || !errors.Is(res.Samples[0], context.Canceled) {
			t.Fatalf("ctx cancel sample=%#v", res.Samples)
		}
		// 提交前 ctx 已取消：快照前取消零计数。
		canceledCtx, cancel2 := context.WithCancel(context.Background())
		cancel2()
		task2, err := srv.SendAllSpaceBytesAsync(canceledCtx, "ctx-cancel-room", &p)
		if err != nil {
			t.Fatal(err)
		}
		res2, err2 := task2.Wait(ctx)
		if !errors.Is(err2, context.Canceled) || res2.Recipients != 0 || res2.Canceled != 0 {
			t.Fatalf("pre-canceled ctx res=%+v err=%v", res2, err2)
		}
		_ = asyncDrainClient(locked)
	})

	t.Run("cancel-and-ctx-cancel-join-order", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "both-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, context.Canceled)
		p := []byte("both")
		task, err := srv.SendAllSpaceBytesAsync(blockCtx, "both-room", &p)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, task)
		blockCtx.WaitBlocked(t)
		task.Cancel()
		blockCtx.Release()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || !errors.Is(err, context.Canceled) {
			t.Fatalf("join err=%v", err)
		}
		if idxCancel, idxCtx := strings.Index(err.Error(), "broadcast canceled"), strings.Index(err.Error(), "context canceled"); idxCancel < 0 || idxCtx < 0 || idxCancel > idxCtx {
			t.Fatalf("join order unexpected: %q", err.Error())
		}
		if res.Canceled != 1 {
			t.Fatalf("both cancel res=%+v", res)
		}
		_ = asyncDrainClient(locked)
	})
}

// ==================== Delete / Stop / Close / Rename ====================

func TestSpaceBroadcastAsyncDeleteSemanticsAndMaxSpacesRelease(t *testing.T) {
	ctx := context.Background()

	t.Run("delete-active-and-pending", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "del-room")
		locked := asyncJoinClient(t, srv, sp, 1)
		blockCtx := newBlockErrContext(3, nil)
		p1 := []byte("one")
		t1, err := srv.SendAllSpaceBytesAsync(blockCtx, "del-room", &p1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, t1)
		blockCtx.WaitBlocked(t)
		p2 := []byte("two")
		t2, err := srv.SendAllSpaceBytesAsync(ctx, "del-room", &p2)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- srv.DeleteSpace("del-room") }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("DeleteSpace: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DeleteSpace blocked")
		}
		// 未快照任务零计数 + ErrSpaceDeleted，且无需等待 worker 解锁。
		res2, err2 := t2.Wait(ctx)
		if !errors.Is(err2, ErrSpaceDeleted) || res2.Recipients != 0 || res2.Deleted != 0 {
			t.Fatalf("pending delete res=%+v err=%v", res2, err2)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastActiveSpaces != 0 || stats.SpaceBroadcastActiveTasks != 1 {
			t.Fatalf("stats after detach: %+v", stats)
		}
		blockCtx.Release()
		res1, err1 := t1.Wait(ctx)
		if !errors.Is(err1, ErrSpaceDeleted) || res1.Recipients != 1 || res1.Deleted != 1 || res1.Enqueued != 0 {
			t.Fatalf("active delete res=%+v err=%v", res1, err1)
		}
		if len(res1.Samples) != 1 || res1.Samples[0].Category() != BroadcastErrorCategoryDeleted ||
			!errors.Is(res1.Samples[0], ErrSpaceDeleted) {
			t.Fatalf("delete sample=%#v", res1.Samples)
		}
		if len(asyncDrainClient(locked)) != 0 {
			t.Fatal("deleted space task must not enqueue")
		}
		stats = srv.Stats()
		if stats.SpaceBroadcastDeleted != 2 || stats.SpaceBroadcastActiveTasks != 0 ||
			stats.SpaceBroadcastQueueBytes != 0 || stats.SpaceBroadcastActiveSpaces != 0 {
			t.Fatalf("stats after delete completion: %+v", stats)
		}
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "del-room", &p1); !errors.Is(err, ErrSpaceDeleted) {
			t.Fatalf("submit deleted err=%v", err)
		}
	})

	t.Run("delete-releases-max-spaces-and-completed-result-unchanged", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastMaxSpaces = 1
		})
		spA := asyncRegisterSpace(t, srv, "del-a")
		asyncJoinClient(t, srv, spA, 1)
		blockCtxA := newBlockErrContext(3, nil)
		pA := []byte("a")
		taskA, err := srv.SendAllSpaceBytesAsync(blockCtxA, "del-a", &pA)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskDispatched(t, taskA)
		blockCtxA.WaitBlocked(t)
		asyncRegisterSpace(t, srv, "del-b")
		if err := srv.DeleteSpace("del-a"); err != nil {
			t.Fatal(err)
		}
		spB := srv.GetSpace("del-b")
		clientB := asyncJoinClient(t, srv, spB, 2)
		pB := []byte("b")
		taskB, err := srv.SendAllSpaceBytesAsync(ctx, "del-b", &pB)
		if err != nil {
			t.Fatalf("space slot not released after DeleteSpace: %v", err)
		}
		blockCtxA.Release()
		if resA, errA := taskA.Wait(ctx); !errors.Is(errA, ErrSpaceDeleted) || resA.Deleted != 1 {
			t.Fatalf("taskA res=%+v err=%v", resA, errA)
		}
		if resB, errB := taskB.Wait(ctx); errB != nil || resB.Enqueued != 1 {
			t.Fatalf("taskB res=%+v err=%v", resB, errB)
		}
		_ = asyncDrainClient(clientB)

		// 已完成任务不受后续 DeleteSpace 影响。
		spC := asyncRegisterSpace(t, srv, "del-c")
		asyncJoinClient(t, srv, spC, 3)
		pC := []byte("c")
		taskC, err := srv.SendAllSpaceBytesAsync(ctx, "del-c", &pC)
		if err != nil {
			t.Fatal(err)
		}
		resC, errC := taskC.Wait(ctx)
		if errC != nil || resC.Enqueued != 1 {
			t.Fatalf("taskC res=%+v err=%v", resC, errC)
		}
		if err := srv.DeleteSpace("del-c"); err != nil {
			t.Fatal(err)
		}
		resC2, errC2 := taskC.Wait(ctx)
		if errC2 != nil || resC2.Enqueued != 1 {
			t.Fatalf("completed result changed after delete: %+v err=%v", resC2, errC2)
		}
	})
}

func TestSpaceBroadcastAsyncStopTimeoutRetryAndCancel(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "stop-room")
	locked := asyncJoinClient(t, srv, sp, 1)
	blockCtx := newBlockErrContext(3, nil)
	p1 := []byte("stop-one")
	task1, err := srv.SendAllSpaceBytesAsync(blockCtx, "stop-room", &p1)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task1)
	blockCtx.WaitBlocked(t)
	p2 := []byte("stop-two")
	task2, err := srv.SendAllSpaceBytesAsync(context.Background(), "stop-room", &p2)
	if err != nil {
		t.Fatal(err)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stopCancel()
	err = srv.Stop(stopCtx)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop timeout err=%v", err)
	}
	stats := srv.Stats()
	if stats.StopLastErrorStage == "" || stats.State != serverStateStopping {
		t.Fatalf("Stop timeout stats=%+v", stats)
	}
	// 未开始任务以 ErrServerClosed 完成且零计数。
	res2, err2 := task2.Wait(context.Background())
	if !errors.Is(err2, ErrServerClosed) || res2.Recipients != 0 || res2.Canceled != 0 {
		t.Fatalf("task2 stop res=%+v err=%v", res2, err2)
	}
	// Stop 后拒绝新接纳。
	if _, err := srv.SendAllSpaceBytesAsync(context.Background(), "stop-room", &p1); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("submit after Stop err=%v", err)
	}
	// 已快照阻塞任务在 Stop 时未完成。
	select {
	case <-task1.done:
		t.Fatal("task1 should remain blocked until client lock released")
	default:
	}
	blockCtx.Release()
	res1, err1 := task1.Wait(context.Background())
	if !errors.Is(err1, ErrServerClosed) || res1.Recipients != 1 || res1.Canceled != 1 || res1.Enqueued != 0 {
		t.Fatalf("task1 stop res=%+v err=%v", res1, err1)
	}
	// 超时后可重试成功，且 Stop 幂等。
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop retry: %v", err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop idempotent: %v", err)
	}
	stats = srv.Stats()
	if stats.State != serverStateStopped || stats.SpaceBroadcastActiveTasks != 0 ||
		stats.SpaceBroadcastActiveSpaces != 0 || stats.SpaceBroadcastQueueBytes != 0 ||
		stats.SpaceBroadcastCanceled < 2 || stats.StopLastErrorStage != "" {
		t.Fatalf("final stop stats=%+v", stats)
	}
	if len(asyncDrainClient(locked)) != 0 {
		t.Fatal("stopped task must not enqueue")
	}
}

func TestSpaceBroadcastAsyncClientCloseSkipsRecipient(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "close-room")
	conn, peer, cleanup := covWSPair(t)
	defer cleanup()
	c := NewWebSocketClient(1, "closer", "/", PC_WEB, conn, srv)
	c.OnError = func(EventError, error) {}
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	blockCtx := newBlockErrContext(3, nil)
	p := []byte("closed")
	task, err := srv.SendAllSpaceBytesAsync(blockCtx, "close-room", &p)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task)
	blockCtx.WaitBlocked(t)
	if err := c.Close(); err != nil {
		t.Fatalf("client close: %v", err)
	}
	_ = peer.Close()
	blockCtx.Release()
	res, err := task.Wait(context.Background())
	if err != nil || res.Recipients != 1 || res.Skipped != 1 || res.Enqueued != 0 {
		t.Fatalf("closed client res=%+v err=%v", res, err)
	}
}

func TestSpaceBroadcastAsyncRenameUsesSpacePointer(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	block := asyncRegisterSpace(t, srv, "block-space")
	locked := asyncJoinClient(t, srv, block, 1)
	locked.rwMutex.Lock()
	pBlock := []byte("block")
	taskBlock, err := srv.SendAllSpaceBytesAsync(ctx, "block-space", &pBlock)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, taskBlock)

	oldSpace := asyncRegisterSpace(t, srv, "old-name")
	pOld := []byte("old-task")
	taskOld, err := srv.SendAllSpaceBytesAsync(ctx, "old-name", &pOld)
	if err != nil {
		t.Fatal(err)
	}
	if err := oldSpace.Rename("new-name"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	newOldSpace := asyncRegisterSpace(t, srv, "old-name")
	b := asyncJoinClient(t, srv, newOldSpace, 2)

	locked.rwMutex.Unlock()
	if res, err := taskBlock.Wait(ctx); err != nil || res.Recipients != 1 || res.Enqueued < 1 {
		t.Fatalf("block task res=%+v err=%v", res, err)
	}
	resOld, errOld := taskOld.Wait(ctx)
	if errOld != nil || resOld.Recipients != 0 || resOld.Enqueued != 0 {
		t.Fatalf("old pointer task res=%+v err=%v", resOld, errOld)
	}
	if len(asyncDrainClient(b)) != 0 {
		t.Fatal("renamed task must not be sent to newly registered same-name space")
	}
	_ = asyncDrainClient(locked)
	if srv.GetSpace("new-name") != oldSpace || srv.GetSpace("old-name") != newOldSpace {
		t.Fatal("space registry rename mismatch")
	}
}

func TestSpaceBroadcastAsyncClearSpacesDetachFallback(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "clear-room")
	asyncJoinClient(t, srv, sp, 1)
	blockCtx := newBlockErrContext(3, nil)
	p := []byte("clear")
	task, err := srv.SendAllSpaceBytesAsync(blockCtx, "clear-room", &p)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task)
	blockCtx.WaitBlocked(t)
	srv.clearSpaces()
	blockCtx.Release()
	res, err := task.Wait(ctx)
	if !errors.Is(err, ErrSpaceDeleted) || res.Recipients != 1 || res.Deleted != 1 {
		t.Fatalf("clearSpaces task res=%+v err=%v", res, err)
	}
	if srv.GetSpace("clear-room") != nil {
		t.Fatal("clearSpaces did not remove space")
	}
}

// ==================== shared frame budget ====================

func TestSpaceBroadcastAsyncSharedFrameBudget(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SharedPayloadSingleCharge = true
		c.MaxTotalQueuedBytes = 4096
		c.SpaceBroadcastWorkers = 2
	})
	sp := asyncRegisterSpace(t, srv, "frame-room")
	c1 := asyncJoinClient(t, srv, sp, 1)
	c2 := asyncJoinClient(t, srv, sp, 2)
	c3 := asyncJoinClient(t, srv, sp, 3)
	payload := []byte("shared-frame")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "frame-room", &payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != 3 || res.Enqueued != 3 {
		t.Fatalf("frame task res=%+v err=%v", res, err)
	}
	stats := srv.Stats()
	if stats.BudgetMode != "single_charge" || stats.SharedFramesActive != 1 ||
		stats.SharedFrameBytes != int64(len(payload)) || stats.FrameBudgetReserves != 1 ||
		stats.FrameBudgetReleases != 0 || stats.BudgetAnomalies != 0 {
		t.Fatalf("frame active stats=%+v", stats)
	}
	if got := srv.GlobalQueuedBytes(); got != int64(len(payload)) {
		t.Fatalf("GlobalQueuedBytes=%d want %d", got, len(payload))
	}
	for _, c := range []*Client{c1, c2, c3} {
		msgs := asyncDrainClient(c)
		if len(msgs) != 1 || msgs[0].frame == nil || msgs[0].frameClaim >= 3 {
			t.Fatalf("client %d frame msgs=%+v", c.ID, msgs)
		}
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("GlobalQueuedBytes after drain=%d", got)
	}
	stats = srv.Stats()
	if stats.SharedFramesActive != 0 || stats.SharedFrameBytes != 0 ||
		stats.FrameBudgetReleases != 1 || stats.BudgetAnomalies != 0 {
		t.Fatalf("frame final stats=%+v", stats)
	}

	// 本地预算失败不影响共享帧全局单次计费，收件人级失败不升顶层。
	small := asyncJoinClient(t, srv, sp, 4)
	small.rwMutex.Lock()
	small.localBudget.SetLimit(1)
	small.rwMutex.Unlock()
	normal := asyncJoinClient(t, srv, sp, 5)
	task2, err := srv.SendAllSpaceBytesAsync(ctx, "frame-room", &payload)
	if err != nil {
		t.Fatal(err)
	}
	res2, err2 := task2.Wait(ctx)
	if err2 != nil || res2.Recipients != 5 || res2.Enqueued != 4 || res2.Failed != 1 {
		t.Fatalf("frame mixed res=%+v err=%v", res2, err2)
	}
	if small.Stats().DroppedMessages != 1 {
		t.Fatalf("small dropped=%d", small.Stats().DroppedMessages)
	}
	for _, c := range []*Client{c1, c2, c3, normal, small} {
		_ = asyncDrainClient(c)
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("mixed GlobalQueuedBytes=%d", got)
	}
}

// ==================== leak / benchmark ====================

func TestSpaceBroadcastAsyncStopExitsWorkersNoLeak(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 2 })
	sp := asyncRegisterSpace(t, srv, "leak-room")
	c := asyncJoinClient(t, srv, sp, 1)
	p := []byte("leak")
	task, err := srv.SendAllSpaceBytesAsync(context.Background(), "leak-room", &p)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("task res=%+v err=%v", res, err)
	}
	_ = asyncDrainClient(c)
	if err := srv.DeleteSpace("leak-room"); err != nil {
		t.Fatal(err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	asyncVerifyNoLeaks(t)
}
