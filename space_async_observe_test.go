package ws

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSpaceBroadcastObservationSyncAndDisabledDefaults(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastAsyncEnabled = false })
	sp := asyncRegisterSpace(t, srv, "obs-sync")
	for i := 1; i <= 4; i++ {
		asyncJoinClient(t, srv, sp, int64(i))
	}
	payload := []byte("sync-observe")

	// 异步关闭时批处理开关也关闭且不创建 hub；同步广播仍记录观测。
	if err := srv.SetSpaceBroadcastBatchSize(4); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("batch setter disabled err=%v, want ErrSpaceBroadcastDisabled", err)
	}
	if srv.spaceBroadcastHubSnapshot() != nil {
		t.Fatal("disabled server must not create hub on batch setter")
	}
	sp.SetRequireAuth(false)
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(*Client) bool {
		time.Sleep(2 * time.Millisecond)
		return true
	})
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("sync broadcast errs=%v", errs)
	}
	stats := srv.Stats()
	if stats.SpaceBroadcastSyncCalls != 1 {
		t.Fatalf("sync calls=%d, want 1", stats.SpaceBroadcastSyncCalls)
	}
	if stats.SpaceBroadcastSyncSnapshotNanos == 0 || stats.SpaceBroadcastSyncFanoutNanos == 0 {
		t.Fatalf("sync phase timing not recorded: %+v", stats)
	}
	if stats.SpaceBroadcastSyncMaxNanos < stats.SpaceBroadcastSyncFanoutMaxNanos {
		t.Fatalf("sync max/total mismatch: %+v", stats)
	}
	if stats.SpaceBroadcastSyncFanoutMaxNanos < int64(time.Millisecond) {
		t.Fatalf("sync fanout max=%d, want >= 1ms", stats.SpaceBroadcastSyncFanoutMaxNanos)
	}
	if stats.SpaceBroadcastQueueWaitNanos != 0 || stats.SpaceBroadcastFanoutNanos != 0 ||
		stats.SpaceBroadcastBatchSize != 0 || stats.SpaceBroadcastWorkerQueueDepth != 0 ||
		stats.SpaceBroadcastWorkerDrains != 0 || stats.SpaceBroadcastWorkerDrainedJobs != 0 {
		t.Fatalf("async observation fields must stay zero when disabled: %+v", stats)
	}
	// 参数校验失败不计入同步广播调用。
	if errs := srv.SendAllSpace("obs-sync", 0, nil); len(errs) != 1 {
		t.Fatalf("invalid type errs=%v", errs)
	}
	if got := srv.Stats().SpaceBroadcastSyncCalls; got != 1 {
		t.Fatalf("invalid sync broadcast counted: %d", got)
	}
	// 再次异步提交依然禁用且不创建 hub。
	if _, err := srv.SendAllSpaceBytesAsync(ctx, "obs-sync", &payload); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("async submit disabled err=%v", err)
	}
	if srv.spaceBroadcastHubSnapshot() != nil {
		t.Fatal("disabled server must not create hub on async submit")
	}
}

func TestSpaceBroadcastObservationAsyncPhasesAndBatchSwitch(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 2
		c.SpaceBroadcastAuthWorkers = 8
		c.SpaceBroadcastAuthTimeoutSeconds = 2
	})
	sp := asyncRegisterSpace(t, srv, "obs-async")
	const members = 6
	clients := make([]*Client, 0, members)
	for i := 1; i <= members; i++ {
		clients = append(clients, asyncJoinClient(t, srv, sp, int64(i)))
	}
	sp.SetRequireAuth(false)
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(*Client) bool {
		time.Sleep(2 * time.Millisecond)
		return true
	})

	// 默认批处理关闭（1）。
	p1 := []byte("first")
	t1, err := srv.SendAllSpaceBytesAsync(ctx, "obs-async", &p1)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskSnapshot(t, t1)
	if got := srv.Stats().SpaceBroadcastBatchSize; got != 1 {
		t.Fatalf("default batch size=%d, want 1", got)
	}
	// 第二个任务排队等待，用于覆盖队列等待指标与同空间 FIFO。
	p2 := []byte("second")
	t2, err := srv.SendAllSpaceBytesAsync(ctx, "obs-async", &p2)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := t1.Wait(ctx); err != nil || res.Enqueued != members {
		t.Fatalf("task1 res=%+v err=%v", res, err)
	}
	if res, err := t2.Wait(ctx); err != nil || res.Enqueued != members {
		t.Fatalf("task2 res=%+v err=%v", res, err)
	}
	for _, c := range clients {
		msgs := asyncDrainClient(c)
		if len(msgs) != 2 || string(msgs[0].data) != "first" || string(msgs[1].data) != "second" {
			t.Fatalf("client %d FIFO mismatch: %+v", c.ID, msgs)
		}
	}
	stats := srv.Stats()
	if stats.SpaceBroadcastCompleted < 2 || stats.SpaceBroadcastFailed != 0 ||
		stats.SpaceBroadcastQueueWaitNanos == 0 || stats.SpaceBroadcastQueueWaitMaxNanos == 0 ||
		stats.SpaceBroadcastSnapshotNanos == 0 || stats.SpaceBroadcastFanoutNanos == 0 ||
		stats.SpaceBroadcastFanoutMaxNanos < int64(time.Millisecond) ||
		stats.SpaceBroadcastBatches == 0 || stats.SpaceBroadcastWorkerDrains == 0 ||
		stats.SpaceBroadcastWorkerDrainedJobs < stats.SpaceBroadcastWorkerDrains ||
		stats.SpaceBroadcastWorkerQueueDepth < 0 {
		t.Fatalf("async observation stats incomplete: %+v", stats)
	}

	// opt-in 批处理开关归一化与生效验证。
	if err := srv.SetSpaceBroadcastBatchSize(0); err != nil {
		t.Fatal(err)
	}
	if got := srv.Stats().SpaceBroadcastBatchSize; got != 1 {
		t.Fatalf("batch size 0 normalized to %d", got)
	}
	if err := srv.SetSpaceBroadcastBatchSize(1000); err != nil {
		t.Fatal(err)
	}
	if got := srv.Stats().SpaceBroadcastBatchSize; got != 64 {
		t.Fatalf("batch size clamped to %d", got)
	}
	if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
		t.Fatal(err)
	}
	if got := srv.Stats().SpaceBroadcastBatchSize; got != 4 {
		t.Fatalf("batch size=%d, want 4", got)
	}

	// 批处理开启后连续提交多条消息，仍保持每客户端严格 FIFO。
	const total = 5
	tasks := make([]*BroadcastTask, 0, total)
	for i := 0; i < total; i++ {
		payload := []byte{'m', byte('0' + i)}
		task, err := srv.SendAllSpaceBytesAsync(ctx, "obs-async", &payload)
		if err != nil {
			t.Fatal(err)
		}
		tasks = append(tasks, task)
	}
	for i, task := range tasks {
		if res, err := task.Wait(ctx); err != nil || res.Enqueued != members {
			t.Fatalf("batched task %d res=%+v err=%v", i, res, err)
		}
	}
	for _, c := range clients {
		msgs := asyncDrainClient(c)
		if len(msgs) != total {
			t.Fatalf("client %d batched msgs=%d, want %d", c.ID, len(msgs), total)
		}
		for i := 0; i < total; i++ {
			want := string([]byte{'m', byte('0' + i)})
			if string(msgs[i].data) != want {
				t.Fatalf("client %d batched FIFO[%d]=%q, want %q", c.ID, i, msgs[i].data, want)
			}
		}
	}
	stats = srv.Stats()
	if stats.SpaceBroadcastWorkerDrainedJobs == 0 || stats.SpaceBroadcastWorkerDrains == 0 {
		t.Fatalf("batched worker stats missing: %+v", stats)
	}
}

func TestSpaceBroadcastBatchingCancelQueueFullDeleteAndStop(t *testing.T) {
	ctx := context.Background()
	t.Run("queue-full", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastQueueSize = 1
		})
		if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
			t.Fatal(err)
		}
		sp := asyncRegisterSpace(t, srv, "batch-qfull")
		c := asyncJoinClient(t, srv, sp, 1)
		c.rwMutex.Lock()
		p1 := []byte("one")
		t1, err := srv.SendAllSpaceBytesAsync(ctx, "batch-qfull", &p1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, t1)
		p2 := []byte("two")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "batch-qfull", &p2); !errors.Is(err, ErrSpaceBroadcastQueueFull) {
			t.Fatalf("queue full err=%v", err)
		}
		st := srv.Stats()
		if st.SpaceBroadcastQueueFull != 1 || st.SpaceBroadcastBatchSize != 4 {
			t.Fatalf("queue full stats=%+v", st)
		}
		c.rwMutex.Unlock()
		if res, err := t1.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("task1 res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(c)
	})

	t.Run("cancel", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
			t.Fatal(err)
		}
		sp := asyncRegisterSpace(t, srv, "batch-cancel")
		c := asyncJoinClient(t, srv, sp, 1)
		c.rwMutex.Lock()
		payload := []byte("cancel")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "batch-cancel", &payload)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task)
		task.Cancel()
		c.rwMutex.Unlock()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || res.Canceled < 1 {
			t.Fatalf("cancel res=%+v err=%v", res, err)
		}
		if srv.Stats().SpaceBroadcastCanceled < 1 {
			t.Fatalf("cancel stats=%+v", srv.Stats())
		}
	})

	t.Run("delete-space", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
			t.Fatal(err)
		}
		sp := asyncRegisterSpace(t, srv, "batch-delete")
		c := asyncJoinClient(t, srv, sp, 1)
		c.rwMutex.Lock()
		payload := []byte("delete")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "batch-delete", &payload)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task)
		done := make(chan error, 1)
		go func() { done <- srv.DeleteSpace("batch-delete") }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("DeleteSpace: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DeleteSpace blocked")
		}
		c.rwMutex.Unlock()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrSpaceDeleted) || res.Deleted < 1 {
			t.Fatalf("delete res=%+v err=%v", res, err)
		}
		if srv.Stats().SpaceBroadcastDeleted < 1 {
			t.Fatalf("delete stats=%+v", srv.Stats())
		}
	})

	t.Run("stop", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
			t.Fatal(err)
		}
		sp := asyncRegisterSpace(t, srv, "batch-stop")
		c := asyncJoinClient(t, srv, sp, 1)
		c.rwMutex.Lock()
		payload := []byte("stop")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "batch-stop", &payload)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task)
		stopCtx, stopCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer stopCancel()
		if err := srv.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop timeout err=%v, want deadline exceeded", err)
		}
		c.rwMutex.Unlock()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrServerClosed) || res.Canceled < 1 {
			t.Fatalf("stop res=%+v err=%v", res, err)
		}
		if err := srv.Stop(ctx); err != nil {
			t.Fatalf("Stop retry: %v", err)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.SpaceBroadcastActiveTasks != 0 ||
			st.SpaceBroadcastQueueDepth != 0 || st.SpaceBroadcastCanceled < 1 ||
			st.SpaceBroadcastBatchSize != 4 {
			t.Fatalf("stop stats=%+v", st)
		}
	})

	t.Run("panic-isolation", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		if err := srv.SetSpaceBroadcastBatchSize(4); err != nil {
			t.Fatal(err)
		}
		sp := asyncRegisterSpace(t, srv, "batch-panic")
		c := asyncJoinClient(t, srv, sp, 1)
		payload := []byte("panic")
		panicCtx := &panicErrContext{Context: context.Background(), panicAt: 3}
		t1, err := srv.SendAllSpaceBytesAsync(panicCtx, "batch-panic", &payload)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := t1.Wait(ctx); err == nil || res.Failed != 1 {
			t.Fatalf("panic task res=%+v err=%v", res, err)
		}
		t2, err := srv.SendAllSpaceBytesAsync(ctx, "batch-panic", &payload)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := t2.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("post-panic task res=%+v err=%v", res, err)
		}
		_ = asyncDrainClient(c)
	})
}

func TestBroadcastObservationsNilAndZeroDurations(t *testing.T) {
	var nilObs *broadcastObservations
	nilObs.recordSync(time.Second, time.Second)
	obs := &broadcastObservations{}
	obs.recordSync(0, 0)
	if obs.syncCalls.Load() != 1 || obs.syncNanos.Load() != 0 || obs.syncMaxNanos.Load() != 0 ||
		obs.syncSnapshotNanos.Load() != 0 || obs.syncFanoutNanos.Load() != 0 {
		t.Fatalf("zero duration observation = %+v", obs)
	}
}

func TestSpaceBroadcastBatchSizeAndHubSnapshotEdges(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.SetSpaceBroadcastBatchSize(2); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("nil server batch size err=%v, want ErrServerClosed", err)
	}
	if err := (&Server{}).SetSpaceBroadcastBatchSize(2); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("unconfigured server batch size err=%v, want ErrSpaceBroadcastDisabled", err)
	}
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	if err := srv.SetSpaceBroadcastBatchSize(2); err != nil {
		t.Fatal(err)
	}
	hub := srv.spaceBroadcastHubForUse()
	hub.stoppingFlag.Store(true)
	if err := srv.SetSpaceBroadcastBatchSize(3); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopping hub batch size err=%v, want ErrServerClosed", err)
	}
	hub.stoppingFlag.Store(false)

	srvNoHub := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	srvNoHub.spaceBroadcastInitMu.Lock()
	srvNoHub.spaceBroadcast = &spaceBroadcastHub{}
	srvNoHub.spaceBroadcastInitMu.Unlock()
	if err := srvNoHub.SetSpaceBroadcastBatchSize(2); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("nil hub batch size err=%v, want ErrSpaceBroadcastDisabled", err)
	}
	srvNoHub.spaceBroadcastInitMu.Lock()
	srvNoHub.spaceBroadcast = nil
	srvNoHub.spaceBroadcastInitMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = srv.Stop(ctx)
	if err := srv.SetSpaceBroadcastBatchSize(2); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopped server batch size err=%v, want ErrServerClosed", err)
	}

	var nilHub *spaceBroadcastHub
	if depth, batch := nilHub.observabilitySnapshot(); depth != 0 || batch != 0 {
		t.Fatalf("nil hub snapshot = (%d,%d), want (0,0)", depth, batch)
	}
	h := &spaceBroadcastHub{shardQueues: [][]broadcastJob{{}, {}}}
	if depth, batch := h.observabilitySnapshot(); depth != 0 || batch != 1 {
		t.Fatalf("zero batch snapshot = (%d,%d), want (0,1)", depth, batch)
	}
}
