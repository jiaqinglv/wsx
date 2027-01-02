package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcaststate"
)

// waitAuthCallbackStarted 等待回调入口信号或测试超时失败。
func waitAuthCallbackStarted(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not start", what)
	}
}

// 验证固定认证 worker 池复用空闲 worker、容量拒绝、并发上限与同空间 FIFO。
func TestSpaceBroadcastAuthWorkerPoolConcurrentReuseAndFIFO(t *testing.T) {
	ctx := context.Background()

	t.Run("idle-worker-reused-while-callback-blocked", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastAuthWorkers = 2
		})
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-pool-reuse")
		_ = asyncJoinClient(t, srv, sp, 1)
		_ = asyncJoinClient(t, srv, sp, 2)
		entered1 := make(chan struct{})
		done2 := make(chan struct{})
		release1, release1Fn := asyncReleaseOnce()
		defer release1Fn()
		var once1, once2 sync.Once
		sp.SetSpaceAuth(func(got *Client) bool {
			switch got.ID {
			case 1:
				once1.Do(func() { close(entered1) })
				<-release1
				return true
			case 2:
				once2.Do(func() { close(done2) })
				return true
			default:
				return false
			}
		})
		sp.SetRecheckAuthOnSend(true)
		p1 := []byte("reuse-1")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-reuse", &p1)
		if err != nil {
			t.Fatal(err)
		}
		waitAuthCallbackStarted(t, entered1, "blocked callback")
		waitAuthCallbackStarted(t, done2, "completing callback")
		// 两个槽位均已启动：等待 client2 回调真实返回并释放槽位，client1 仍挂起。
		asyncWaitFor(t, "client2 auth slot not released", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 1 && st.SpaceBroadcastAuthResidual == 0
		})

		sp2 := asyncRegisterSpace(t, srv, "auth-pool-reuse-2")
		_ = asyncJoinClient(t, srv, sp2, 3)
		var calls3 atomic.Int32
		sp2.SetSpaceAuth(func(got *Client) bool {
			if got.ID != 3 {
				return false
			}
			calls3.Add(1)
			return true
		})
		sp2.SetRecheckAuthOnSend(true)
		p2 := []byte("reuse-2")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-reuse-2", &p2)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := task2.Wait(ctx)
		if err != nil || res2.Enqueued != 1 || calls3.Load() != 1 {
			t.Fatalf("reuse task2 res=%+v err=%v calls=%d", res2, err, calls3.Load())
		}
		st := srv.Stats()
		if st.SpaceBroadcastAuthActive != 1 || st.SpaceBroadcastAuthResidual != 0 {
			t.Fatalf("reuse stats before release=%+v", st)
		}
		release1Fn()
		res1, err := task1.Wait(ctx)
		if err != nil || res1.Recipients != 2 || res1.Enqueued != 2 {
			t.Fatalf("reuse task1 res=%+v err=%v", res1, err)
		}
		asyncWaitFor(t, "auth workers did not release slots", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
	})

	t.Run("concurrent-callbacks-panic-and-allow", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastAuthWorkers = 2
		})
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-pool-panic")
		_ = asyncJoinClient(t, srv, sp, 1)
		_ = asyncJoinClient(t, srv, sp, 2)
		entered := make(chan struct{}, 2)
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		sp.SetSpaceAuth(func(got *Client) bool {
			entered <- struct{}{}
			<-release
			if got.ID == 2 {
				panic("pool callback panic")
			}
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("pool-panic")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-panic", &p)
		if err != nil {
			t.Fatal(err)
		}
		waitAuthCallbackStarted(t, entered, "panic callback 1")
		waitAuthCallbackStarted(t, entered, "panic callback 2")
		releaseFn()
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 2 || res.Enqueued != 1 || res.Failed != 1 {
			t.Fatalf("panic pool res=%+v err=%v", res, err)
		}
		var panicSamples int
		for _, sample := range res.Samples {
			if sample.Category() != BroadcastErrorCategoryAuth {
				t.Fatalf("panic sample category=%v", sample.Category())
			}
			if errors.Is(sample, errSpaceBroadcastAuthPanic) {
				panicSamples++
			}
		}
		if panicSamples != 1 {
			t.Fatalf("panic samples=%d %#v", panicSamples, res.Samples)
		}
		// 池 worker 未被 panic 杀死，后续请求仍可正常认证。
		sp.SetSpaceAuth(func(*Client) bool { return true })
		p2 := []byte("pool-after-panic")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-panic", &p2)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := task2.Wait(ctx)
		if err != nil || res2.Enqueued != 2 {
			t.Fatalf("after panic res=%+v err=%v", res2, err)
		}
		asyncWaitFor(t, "panic pool auth stats not clean", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
	})

	t.Run("same-space-fifo-order-preserved", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastAuthWorkers = 2
		})
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-pool-fifo")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var calls atomic.Int32
		sp.SetSpaceAuth(func(*Client) bool {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p1 := []byte("fifo-first")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-fifo", &p1)
		if err != nil {
			t.Fatal(err)
		}
		waitAuthCallbackStarted(t, entered, "first fifo callback")
		p2 := []byte("fifo-second")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-fifo", &p2)
		if err != nil {
			t.Fatal(err)
		}
		task2.mu.Lock()
		started := task2.snapshotStarted
		task2.mu.Unlock()
		if started {
			t.Fatal("second fifo task started before first auth settled")
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("fifo second task enqueued before first settled: %d", len(msgs))
		}
		releaseFn()
		res1, err1 := task1.Wait(ctx)
		if err1 != nil || res1.Enqueued != 1 {
			t.Fatalf("fifo task1 res=%+v err=%v", res1, err1)
		}
		res2, err2 := task2.Wait(ctx)
		if err2 != nil || res2.Enqueued != 1 {
			t.Fatalf("fifo task2 res=%+v err=%v", res2, err2)
		}
		msgs := asyncDrainClient(c)
		if len(msgs) != 2 || string(msgs[0].data) != "fifo-first" || string(msgs[1].data) != "fifo-second" {
			t.Fatalf("fifo msgs=%+v", msgs)
		}
		if calls.Load() != 2 {
			t.Fatalf("fifo calls=%d", calls.Load())
		}
	})
}

// 验证固定池下的超时释放、残留上界、容量拒绝与 Stop 清理无泄漏。
func TestSpaceBroadcastAuthWorkerPoolTimeoutCapacityStopNoLeak(t *testing.T) {
	ctx := context.Background()

	t.Run("timeout-residual-capacity-and-recovery", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastAuthWorkers = 2
		})
		asyncSetAuthTimeout(srv, 80*time.Millisecond)
		sp := asyncRegisterSpace(t, srv, "auth-pool-timeout")
		c1 := asyncJoinClient(t, srv, sp, 1)
		c2 := asyncJoinClient(t, srv, sp, 2)
		entered := make(chan struct{}, 2)
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		sp.SetSpaceAuth(func(*Client) bool {
			entered <- struct{}{}
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("pool-timeout")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-timeout", &p)
		if err != nil {
			t.Fatal(err)
		}
		waitAuthCallbackStarted(t, entered, "timeout callback 1")
		waitAuthCallbackStarted(t, entered, "timeout callback 2")
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 2 || res.Failed != 2 || res.Enqueued != 0 {
			t.Fatalf("timeout res=%+v err=%v", res, err)
		}
		for _, sample := range res.Samples {
			if sample.Category() != BroadcastErrorCategoryAuth || !errors.Is(sample, errSpaceBroadcastAuthTimeout) {
				t.Fatalf("timeout sample=%#v", sample)
			}
		}
		st := srv.Stats()
		if st.SpaceBroadcastAuthActive != 2 || st.SpaceBroadcastAuthResidual != 2 ||
			st.SpaceBroadcastAuthTimeouts != 2 || st.SpaceBroadcastAuthCapacityExhausted != 0 {
			t.Fatalf("timeout stats=%+v", st)
		}
		// 槽位仍被两个挂起回调占用：后续任务全部容量拒绝。
		p2 := []byte("pool-capacity")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-timeout", &p2)
		if err != nil {
			t.Fatal(err)
		}
		res2, err2 := task2.Wait(ctx)
		if err2 != nil || res2.Failed != 2 {
			t.Fatalf("capacity res=%+v err=%v", res2, err2)
		}
		for _, sample := range res2.Samples {
			if !errors.Is(sample, ErrSpaceBroadcastAuthCapacity) || sample.Category() != BroadcastErrorCategoryAuth {
				t.Fatalf("capacity sample=%#v", sample)
			}
		}
		st = srv.Stats()
		if st.SpaceBroadcastAuthCapacityExhausted != 2 || st.SpaceBroadcastAuthRejected != 4 ||
			st.SpaceBroadcastAuthActive != 2 || st.SpaceBroadcastAuthResidual != 2 {
			t.Fatalf("capacity stats=%+v", st)
		}
		releaseFn()
		asyncWaitFor(t, "timeout callbacks did not release", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c1); len(msgs) != 0 {
			t.Fatalf("late client1 msgs=%d", len(msgs))
		}
		if msgs := asyncDrainClient(c2); len(msgs) != 0 {
			t.Fatalf("late client2 msgs=%d", len(msgs))
		}
		// 槽位恢复后固定池仍可正常执行认证。
		sp.SetSpaceAuth(func(*Client) bool { return true })
		p3 := []byte("pool-recovered")
		task3, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-timeout", &p3)
		if err != nil {
			t.Fatal(err)
		}
		res3, err3 := task3.Wait(ctx)
		if err3 != nil || res3.Enqueued != 2 {
			t.Fatalf("recovered res=%+v err=%v", res3, err3)
		}
	})

	t.Run("stop-with-multiple-blocked-callbacks-no-leak", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastWorkers = 1
			c.SpaceBroadcastAuthWorkers = 2
		})
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-pool-stop")
		_ = asyncJoinClient(t, srv, sp, 1)
		_ = asyncJoinClient(t, srv, sp, 2)
		entered := make(chan struct{}, 2)
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		sp.SetSpaceAuth(func(*Client) bool {
			entered <- struct{}{}
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("pool-stop")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-stop", &p)
		if err != nil {
			t.Fatal(err)
		}
		waitAuthCallbackStarted(t, entered, "stop callback 1")
		waitAuthCallbackStarted(t, entered, "stop callback 2")
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := srv.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrServerClosed) || res.Canceled != 2 || res.Enqueued != 0 {
			t.Fatalf("stop res=%+v err=%v", res, err)
		}
		st := srv.Stats()
		if st.SpaceBroadcastAuthActive != 2 || st.SpaceBroadcastAuthResidual != 2 {
			t.Fatalf("stop stats=%+v", st)
		}
		releaseFn()
		asyncWaitFor(t, "stop callbacks did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		asyncVerifyNoLeaks(t)
	})
}

// 验证固定池与集中超时轮内部状态辅助分支（边界归一、排队登记、摘除与定时器重设）。
func TestSpaceBroadcastAuthPoolInternalBranches(t *testing.T) {
	h := &spaceBroadcastHub{}
	if got := h.authWorkerLimit(); got != defaultSpaceBroadcastAuthWorkers {
		t.Fatalf("zero authWorkers limit=%d", got)
	}
	h.cfg.authWorkers = maxSpaceBroadcastAuthWorkers + 1
	if got := h.authWorkerLimit(); got != maxSpaceBroadcastAuthWorkers {
		t.Fatalf("high authWorkers limit=%d", got)
	}
	h.cfg.authWorkers = 2
	if got := h.authWorkerLimit(); got != 2 {
		t.Fatalf("custom authWorkers limit=%d", got)
	}

	// wakeAuthLocked：nil 通道创建与已有关闭唤醒。
	h.wakeAuthLocked()
	if h.authWake == nil {
		t.Fatal("wakeAuthLocked did not create channel")
	}
	wake := h.authWake
	h.wakeAuthLocked()
	select {
	case <-wake:
	default:
		t.Fatal("old auth wake channel was not closed")
	}

	hub := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{authWorkers: 1, authTimeout: time.Hour},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{AuthWorkers: 1}),
	}
	now := time.Now()
	// 集中超时轮：逆序插入触发有序移动，已 settle 请求登记后立即摘除。
	r1 := &broadcastAuthRequest{deadline: now.Add(2 * time.Hour)}
	hub.registerAuthTimeout(r1)
	r2 := &broadcastAuthRequest{deadline: now.Add(time.Hour)}
	hub.registerAuthTimeout(r2)
	hub.mu.Lock()
	if len(hub.authTimeouts) != 2 || hub.authTimeouts[0] != r2 || hub.authTimeouts[1] != r1 {
		hub.mu.Unlock()
		t.Fatalf("auth timeout order=%v", hub.authTimeouts)
	}
	hub.mu.Unlock()
	r3 := &broadcastAuthRequest{deadline: now.Add(3 * time.Hour)}
	r3.mu.Lock()
	r3.settled = true
	r3.mu.Unlock()
	hub.registerAuthTimeout(r3)
	hub.mu.Lock()
	if len(hub.authTimeouts) != 2 || hub.authTimeouts[0] != r2 || hub.authTimeouts[1] != r1 {
		hub.mu.Unlock()
		t.Fatalf("settled auth timeout not removed: %v", hub.authTimeouts)
	}
	hub.mu.Unlock()
	hub.removeAuthTimeout(&broadcastAuthRequest{})
	hub.removeAuthTimeout(r2)
	hub.removeAuthTimeout(r1)
	hub.mu.Lock()
	if len(hub.authTimeouts) != 0 || hub.authTimer != nil {
		hub.mu.Unlock()
		t.Fatalf("auth timeout wheel not empty: list=%v timer=%v", hub.authTimeouts, hub.authTimer)
	}
	hub.mu.Unlock()

	// 使用普通 timer 直接驱动 schedule/timerFired 边界，避免引入真实回调竞态。
	hub.mu.Lock()
	hub.authTimer = time.NewTimer(time.Hour)
	hub.authTimeouts = []*broadcastAuthRequest{{deadline: now.Add(time.Hour)}}
	hub.scheduleAuthTimeoutLocked()
	hub.authTimeouts = []*broadcastAuthRequest{{deadline: now.Add(-time.Hour)}}
	hub.scheduleAuthTimeoutLocked()
	hub.authTimeouts = []*broadcastAuthRequest{{deadline: now.Add(time.Hour)}}
	hub.mu.Unlock()
	hub.authTimeoutTimerFired()
	hub.mu.Lock()
	if hub.authTimer != nil {
		hub.authTimer.Stop()
		hub.authTimer = nil
	}
	hub.authTimeouts = nil
	hub.scheduleAuthTimeoutLocked()
	hub.mu.Unlock()

	// 未登记请求摘除与无在途时入队/唤醒分支。
	hub.removeAuthTimeout(&broadcastAuthRequest{})
	hub.mu.Lock()
	hub.authWorkersRunning = hub.authWorkerLimit()
	hub.mu.Unlock()
	req := &broadcastAuthRequest{deadline: now.Add(time.Hour)}
	hub.enqueueAuthRequest(req)
	hub.mu.Lock()
	if hub.authInFlight != 1 || len(hub.authQueue) != 1 || hub.authQueue[0] != req {
		hub.mu.Unlock()
		t.Fatalf("enqueue state inFlight=%d queue=%v", hub.authInFlight, hub.authQueue)
	}
	hub.authQueue = nil
	hub.authInFlight = 0
	hub.authWorkersRunning = 0
	hub.authWake = nil
	hub.mu.Unlock()
}

// 验证 auth worker 池在 Stop 时对空闲 worker 唤醒退出的同步收敛与并发 Stop 无泄漏。
func TestSpaceBroadcastAuthWorkerPoolStopConvergenceNoLeak(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 1
		c.SpaceBroadcastAuthWorkers = 4
	})
	asyncSetAuthTimeout(srv, 5*time.Second)
	sp := asyncRegisterSpace(t, srv, "auth-pool-stop-idle")
	for i := int64(1); i <= 4; i++ {
		_ = asyncJoinClient(t, srv, sp, i)
	}
	entered := make(chan int, 4)
	releases := make([]chan struct{}, 4)
	for i := range releases {
		releases[i] = make(chan struct{})
	}
	var calls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		idx := int(calls.Add(1)) - 1
		if idx < 0 || idx >= len(releases) {
			return false
		}
		entered <- idx
		<-releases[idx]
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	p := []byte("pool-stop-idle")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-pool-stop-idle", &p)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("auth callback %d did not start", i)
		}
	}
	hub := srv.spaceBroadcastHubSnapshot()
	if hub == nil {
		t.Fatal("auth hub missing")
	}
	for i := 0; i < 3; i++ {
		close(releases[i])
	}
	// 三个回调返回后，对应 worker 在停止前进入空闲等待；仅剩一个阻塞回调保持 busy。
	asyncWaitFor(t, "auth workers did not become partially idle", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.authWorkersRunning == 4 && hub.authWorkersBusy == 1 && hub.authInFlight == 1
	})
	stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	errs := make(chan error, 4)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- srv.Stop(stopCtx)
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent Stop did not return")
	}
	close(errs)
	for stopErr := range errs {
		if stopErr != nil {
			t.Fatalf("concurrent Stop: %v", stopErr)
		}
	}
	hub.mu.Lock()
	running, busy := hub.authWorkersRunning, hub.authWorkersBusy
	hub.mu.Unlock()
	if running != busy || busy != 1 {
		t.Fatalf("idle auth workers not converged before Stop return: running=%d busy=%d", running, busy)
	}
	close(releases[3])
	asyncWaitFor(t, "released auth worker did not exit", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.authWorkersRunning == 0 && hub.authWorkersBusy == 0
	})
	res, waitErr := task.Wait(ctx)
	if !errors.Is(waitErr, ErrServerClosed) || res.Canceled != 1 || res.Enqueued != 3 {
		t.Fatalf("stopped auth task res=%+v err=%v", res, waitErr)
	}
	asyncVerifyNoLeaks(t)
}

// 验证 stopAux 幂等清理（timer 死路径移除后）与认证 worker 等待的收敛边界分支。
func TestSpaceBroadcastAuthStopAuxTimerAndWaitCoverage(t *testing.T) {
	req := &broadcastAuthRequest{}
	req.stopAux()
	req.stopAux()

	// waitWorkers 在 workersDone 为空时创建通知并响应已取消 ctx。
	wh := &spaceBroadcastHub{stoppingFlag: atomic.Bool{}}
	wh.stoppingFlag.Store(true)
	wh.authWorkersRunning = 1
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if err := wh.waitWorkers(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitWorkers canceled with nil done err=%v", err)
	}
	if wh.workersDone == nil {
		t.Fatal("waitWorkers did not initialize workersDone")
	}

	// authWorkerExited 关闭通知，重复调用命中已关闭分支且不 panic。
	hub := &spaceBroadcastHub{stoppingFlag: atomic.Bool{}}
	hub.stoppingFlag.Store(true)
	hub.authWorkersRunning = 1
	hub.workersDone = make(chan struct{})
	hub.authWorkerExited()
	hub.authWorkerExited()
	select {
	case <-hub.workersDone:
	default:
		t.Fatal("authWorkerExited did not close workersDone")
	}
}
