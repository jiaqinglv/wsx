package ws

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type seqErrContext struct {
	context.Context
	calls   atomic.Int32
	results map[int32]error
	panics  map[int32]bool
}

func (c *seqErrContext) Err() error {
	n := c.calls.Add(1)
	if c.panics[n] {
		panic("seq context panic")
	}
	if e, ok := c.results[n]; ok {
		return e
	}
	return nil
}

func newDirectTask(ctx context.Context, sp *Space) *BroadcastTask {
	if ctx == nil {
		ctx = context.Background()
	}
	return &BroadcastTask{
		ctx:          ctx,
		space:        sp,
		maxSamples:   64,
		messageType:  websocket.BinaryMessage,
		data:         []byte("direct"),
		payloadBytes: int64(len("direct")),
		done:         make(chan struct{}),
		abortCh:      make(chan struct{}),
	}
}

func asyncWaitFrameWaiter(t *testing.T, task *BroadcastTask) *frameBudget {
	t.Helper()
	var fb *frameBudget
	deadline := time.Now().Add(2 * time.Second)
	for {
		task.mu.Lock()
		fb = task.frame
		task.mu.Unlock()
		if fb != nil {
			fb.mu.Lock()
			ready := fb.ready != nil
			fb.mu.Unlock()
			if ready {
				return fb
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("frame waiter not observed")
		}
		runtime.Gosched()
	}
}

func asyncPickDifferentShardIDs(shards int) (int64, int64) {
	id1 := int64(1001)
	s1 := spaceBroadcastShardForClient(id1, shards)
	for id2 := int64(1002); id2 < 2000; id2++ {
		if spaceBroadcastShardForClient(id2, shards) != s1 {
			return id1, id2
		}
	}
	return id1, id1 + 1
}

func TestSpaceBroadcastAsyncDispatchPostSnapshotAbortAndPanics(t *testing.T) {
	ctx := context.Background()

	t.Run("dispatch-panic-before-snapshot", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "dpanic1")
		c := asyncJoinClient(t, srv, sp, 1)
		p := []byte("x")
		seq := &seqErrContext{Context: context.Background(), panics: map[int32]bool{1: true}}
		task, err := srv.SendAllSpaceBytesAsync(seq, "dpanic1", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err == nil || res.Recipients != 0 {
			t.Fatalf("panic1 res=%+v err=%v", res, err)
		}
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "dpanic1", &p)
		if err != nil {
			t.Fatal(err)
		}
		if r, e := task2.Wait(ctx); e != nil || r.Enqueued != 1 {
			t.Fatalf("after panic1 r=%+v e=%v", r, e)
		}
		_ = asyncDrainClient(c)
	})

	t.Run("dispatch-panic-after-snapshot", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "dpanic2")
		c := asyncJoinClient(t, srv, sp, 1)
		p := []byte("x")
		seq := &seqErrContext{Context: context.Background(), panics: map[int32]bool{2: true}}
		task, err := srv.SendAllSpaceBytesAsync(seq, "dpanic2", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err == nil || res.Recipients != 1 || res.Failed != 1 {
			t.Fatalf("panic2 res=%+v err=%v", res, err)
		}
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "dpanic2", &p)
		if err != nil {
			t.Fatal(err)
		}
		if r, e := task2.Wait(ctx); e != nil || r.Enqueued != 1 {
			t.Fatalf("after panic2 r=%+v e=%v", r, e)
		}
		_ = asyncDrainClient(c)
	})

	t.Run("ctx-cancel-after-snapshot-direct-finalize", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		sp := asyncRegisterSpace(t, srv, "dcancel2")
		c := asyncJoinClient(t, srv, sp, 1)
		p := []byte("x")
		seq := &seqErrContext{Context: context.Background(), results: map[int32]error{2: context.Canceled}}
		task, err := srv.SendAllSpaceBytesAsync(seq, "dcancel2", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if !errors.Is(err, context.Canceled) || res.Recipients != 1 || res.Canceled != 1 {
			t.Fatalf("cancel2 res=%+v err=%v", res, err)
		}
		if len(asyncDrainClient(c)) != 0 {
			t.Fatal("canceled after snapshot must not enqueue")
		}
	})
}

func TestSpaceBroadcastAsyncAuthChangedAfterSnapshot(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "auth-late")
	c := asyncJoinClient(t, srv, sp, 1)
	blockCtx := newBlockErrContext(4, nil)
	p := []byte("auth-late")
	task, err := srv.SendAllSpaceBytesAsync(blockCtx, "auth-late", &p)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task)
	blockCtx.WaitBlocked(t)
	var calls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		calls.Add(1)
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	blockCtx.Release()
	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != 1 || res.Failed != 1 || len(res.Samples) != 1 ||
		res.Samples[0].Category() != BroadcastErrorCategoryAuth {
		t.Fatalf("late auth res=%+v err=%v", res, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("SpaceAuth called %d times", calls.Load())
	}
	if srv.Stats().SpaceBroadcastCompleted < 1 {
		t.Fatalf("completed stat not incremented: %+v", srv.Stats())
	}
	_ = asyncDrainClient(c)
}

func TestSpaceBroadcastAsyncGlobalQueuedBytesAccounting(t *testing.T) {
	ctx := context.Background()

	t.Run("global-failure-after-local-reserve", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.MaxTotalQueuedBytes = 2 })
		sp := asyncRegisterSpace(t, srv, "global-fail")
		c := asyncJoinClient(t, srv, sp, 1)
		p := []byte("1234")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "global-fail", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Failed != 1 {
			t.Fatalf("global fail res=%+v err=%v", res, err)
		}
		if c.Stats().DroppedMessages != 1 || srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("global fail stats dropped=%d global=%d", c.Stats().DroppedMessages, srv.GlobalQueuedBytes())
		}
	})

	t.Run("global-charged-and-released", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.MaxTotalQueuedBytes = 100 })
		sp := asyncRegisterSpace(t, srv, "global-ok")
		c := asyncJoinClient(t, srv, sp, 1)
		p := []byte("1234")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "global-ok", &p)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := task.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("global ok res=%+v err=%v", res, err)
		}
		if srv.GlobalQueuedBytes() != int64(len(p)) {
			t.Fatalf("global charged=%d", srv.GlobalQueuedBytes())
		}
		_ = asyncDrainClient(c)
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("global released=%d", srv.GlobalQueuedBytes())
		}
	})
}

func TestSpaceBroadcastAsyncFrameReserveFailureAndQueueFull(t *testing.T) {
	ctx := context.Background()

	t.Run("frame-reserve-fails-consistently", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SharedPayloadSingleCharge = true
			c.MaxTotalQueuedBytes = 4096
			c.SpaceBroadcastWorkers = 2
		})
		srv.frameBudgetReserveHook = func(int64) (bool, bool) { return false, false }
		sp := asyncRegisterSpace(t, srv, "frame-fail")
		id1, id2 := asyncPickDifferentShardIDs(2)
		c1 := asyncJoinClient(t, srv, sp, id1)
		c2 := asyncJoinClient(t, srv, sp, id2)
		p := []byte("frame-fail")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "frame-fail", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 2 || res.Failed != 2 {
			t.Fatalf("frame fail res=%+v err=%v", res, err)
		}
		if len(res.Samples) != 2 || !errors.Is(res.Samples[0], ErrQueuedBytesExceeded) {
			t.Fatalf("frame fail samples=%#v", res.Samples)
		}
		stats := srv.Stats()
		if stats.SharedFramesActive != 0 || stats.SharedFrameBytes != 0 || stats.BudgetAnomalies != 0 {
			t.Fatalf("frame fail stats=%+v", stats)
		}
		_ = asyncDrainClient(c1)
		_ = asyncDrainClient(c2)
	})

	t.Run("frame-send-queue-full", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SharedPayloadSingleCharge = true
			c.MaxTotalQueuedBytes = 4096
		})
		sp := asyncRegisterSpace(t, srv, "frame-qfull")
		normal := asyncJoinClient(t, srv, sp, 1)
		full := asyncJoinClient(t, srv, sp, 2)
		full.rwMutex.Lock()
		testSetSendQueue(full, 1)
		testFillSendQueue(full, 1)
		full.rwMutex.Unlock()
		p := []byte("frame-qfull")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "frame-qfull", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 2 || res.Enqueued != 1 || res.Failed != 1 {
			t.Fatalf("frame qfull res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(normal)
		if srv.GlobalQueuedBytes() != 0 || srv.Stats().SharedFramesActive != 0 {
			t.Fatalf("frame qfull residual global=%d stats=%+v", srv.GlobalQueuedBytes(), srv.Stats())
		}
	})
}

func TestSpaceBroadcastAsyncFrameReservingWait(t *testing.T) {
	ctx := context.Background()

	setup := func(t *testing.T, taskCtx context.Context) (*Server, *Client, *Client, *BroadcastTask, chan struct{}) {
		t.Helper()
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SharedPayloadSingleCharge = true
			c.MaxTotalQueuedBytes = 4096
			c.SpaceBroadcastWorkers = 2
		})
		release := make(chan struct{})
		var hookOnce sync.Once
		srv.frameBudgetReserveHook = func(int64) (bool, bool) {
			hookOnce.Do(func() { <-release })
			return true, true
		}
		sp := asyncRegisterSpace(t, srv, "frame-wait")
		id1, id2 := asyncPickDifferentShardIDs(2)
		c1 := asyncJoinClient(t, srv, sp, id1)
		c2 := asyncJoinClient(t, srv, sp, id2)
		p := []byte("frame-wait")
		task, err := srv.SendAllSpaceBytesAsync(taskCtx, "frame-wait", &p)
		if err != nil {
			t.Fatal(err)
		}
		return srv, c1, c2, task, release
	}

	t.Run("waiter-wakes-after-ready", func(t *testing.T) {
		srv, c1, c2, task, release := setup(t, ctx)
		asyncWaitFrameWaiter(t, task)
		close(release)
		res, err := task.Wait(ctx)
		if err != nil || res.Enqueued != 2 {
			t.Fatalf("frame wait res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(c1)
		_ = asyncDrainClient(c2)
		if srv.Stats().SharedFramesActive != 0 {
			t.Fatalf("frame wait residual stats=%+v", srv.Stats())
		}
	})

	t.Run("waiter-aborted-by-cancel", func(t *testing.T) {
		srv, c1, c2, task, release := setup(t, ctx)
		asyncWaitFrameWaiter(t, task)
		task.Cancel()
		close(release)
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || res.Recipients != 2 ||
			res.Enqueued+res.Canceled != 2 || res.Canceled < 1 {
			t.Fatalf("frame abort res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(c1)
		_ = asyncDrainClient(c2)
		if srv.Stats().SharedFramesActive != 0 {
			t.Fatalf("frame abort residual stats=%+v", srv.Stats())
		}
	})

	t.Run("waiter-aborted-by-task-ctx", func(t *testing.T) {
		taskCtx, cancel := context.WithCancel(context.Background())
		srv, c1, c2, task, release := setup(t, taskCtx)
		asyncWaitFrameWaiter(t, task)
		cancel()
		close(release)
		res, err := task.Wait(ctx)
		if !errors.Is(err, context.Canceled) || res.Canceled < 1 {
			t.Fatalf("frame ctx abort res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(c1)
		_ = asyncDrainClient(c2)
		if srv.Stats().SharedFramesActive != 0 {
			t.Fatalf("frame ctx abort residual stats=%+v", srv.Stats())
		}
	})
}
