package ws

// 本文件为“阻塞 OnClosed / 超时残留”专项补齐可复现基准与测试（仅测试代码，
// 不修改生产路径与默认值）。覆盖：
//   - 同步 OnClosed 有界阻塞（短 sleep；测试使用可控 channel 释放）与残留统计；
//   - 异步 StopNotify 慢 OnClosed、并行小终端队列、小错误队列的吞吐与分配；
//   - 异步超时残留生命周期（使用内部短 timeout 约束每迭代时长；生产配置校验
//     最小为 1s，命中的超时统计/残留清理路径与生产一致）。
// 所有场景在迭代内释放阻塞回调并等待 slot/finalize 收敛；结束后 Stop 排空
// notifier 并校验无残留、无 goroutine 泄漏。

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/goleakutil"
	"go.uber.org/goleak"
)

const (
	stopNotifyProfBlockDelay = 100 * time.Microsecond
	stopNotifyProfWaitGuard  = 5 * time.Second
)

func newStopNotifyProfServer(tb testing.TB, mode string, mutate func(*WSConfig)) *Server {
	tb.Helper()
	srv := covManualServer()
	cfg := covValidConfig()
	cfg.StopNotifyMode = mode
	if mutate != nil {
		mutate(cfg)
	}
	if err := cfg.Validate(); err != nil {
		tb.Fatalf("stop-notify profile config invalid: %v", err)
	}
	srv.config = cfg
	srv.cfg = nil
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
		// 兜底等待本次创建的异步通知 worker 退出（防止 Stop 早期失败路径或
		// 故障注入下残留 worker 影响包级 goleak 校验）。
		srv.shutdownStopNotifier(time.Now().Add(time.Second))
	})
	return srv
}

func stopNotifyProfStop(tb testing.TB, srv *Server) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		tb.Fatalf("Stop after stop-notify profile scenario: %v", err)
	}
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
}

// stopNotifyProfWaitChan 复用 guard timer 做有界等待并安全停止 timer，避免基准每迭代遗留计时器。
func stopNotifyProfWaitChan(tb testing.TB, guard *time.Timer, ch <-chan struct{}, what string) {
	tb.Helper()
	guard.Reset(stopNotifyProfWaitGuard)
	select {
	case <-ch:
		if !guard.Stop() {
			select {
			case <-guard.C:
			default:
			}
		}
	case <-guard.C:
		tb.Fatalf("%s timed out after %s", what, stopNotifyProfWaitGuard)
	}
}

func stopNotifyProfCheckResidual(tb testing.TB, srv *Server, allowDropped, allowQueueFull bool) {
	tb.Helper()
	st := srv.Stats()
	if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 || st.StopCallbackWaitTimeout != 0 {
		tb.Fatalf("stop-notify profile residual: %+v", st)
	}
	if !allowQueueFull && st.StopNotifyQueueFull != 0 {
		tb.Fatalf("unexpected stop-notify queue full: %+v", st)
	}
	if !allowDropped && st.StopNotifyDropped != 0 {
		tb.Fatalf("unexpected stop-notify dropped: %+v", st)
	}
}

// BenchmarkStopNotifyProfileSyncBlockedOnClosed 测量同步模式（默认）下 OnClosed
// 有界阻塞时的 Close 吞吐与分配；每次 Close 在回调返回后才提交终态，结束时校验
// pending/timeout/queuefull/dropped 均为 0。
func BenchmarkStopNotifyProfileSyncBlockedOnClosed(b *testing.B) {
	srv := newStopNotifyProfServer(b, "sync", nil)
	srv.OnClosed = func(*Client) error {
		time.Sleep(stopNotifyProfBlockDelay)
		return nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := covNewClient(int64(i+1), nil, srv)
		srv.clients.Insert(c.ID, c)
		if err := c.Close(); err != nil {
			b.Fatalf("sync blocked Close: %v", err)
		}
	}
	b.StopTimer()
	stopNotifyProfStop(b, srv)
	stopNotifyProfCheckResidual(b, srv, false, false)
}

// BenchmarkStopNotifyProfileAsyncSlowOnClosed 测量异步模式慢 OnClosed 配合小队列
// 的吞吐与分配：串行慢回调、并行抢占小终端队列、以及小错误队列错误上报。
func BenchmarkStopNotifyProfileAsyncSlowOnClosed(b *testing.B) {
	sentinel := errors.New("stop-notify profile callback error")
	mutate := func(cfg *WSConfig) {
		cfg.StopNotifyWorkers = 1
		cfg.StopNotifyQueueSize = 2
		cfg.StopNotifyErrorQueueSize = 1
		cfg.StopNotifyTimeoutSeconds = 1
	}

	b.Run("slow_nil_small_queue", func(b *testing.B) {
		srv := newStopNotifyProfServer(b, "async", mutate)
		srv.OnClosed = func(*Client) error {
			time.Sleep(stopNotifyProfBlockDelay)
			return nil
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			c := covNewClient(int64(i+1), nil, srv)
			c.OnError = func(EventError, error) {}
			srv.clients.Insert(c.ID, c)
			if err := c.Close(); err != nil {
				b.Fatalf("async slow Close: %v", err)
			}
		}
		b.StopTimer()
		stopNotifyProfStop(b, srv)
		stopNotifyProfCheckResidual(b, srv, false, false)
	})

	b.Run("parallel_small_queue", func(b *testing.B) {
		srv := newStopNotifyProfServer(b, "async", mutate)
		srv.OnClosed = func(*Client) error {
			time.Sleep(stopNotifyProfBlockDelay)
			return nil
		}
		var ids atomic.Int64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c := covNewClient(ids.Add(1), nil, srv)
				c.OnError = func(EventError, error) {}
				srv.clients.Insert(c.ID, c)
				if err := c.Close(); err != nil {
					b.Errorf("parallel async Close: %v", err)
				}
			}
		})
		b.StopTimer()
		stopNotifyProfStop(b, srv)
		// 并行抢占小终端队列会命中 queue full admission 等待（预期），但应无超时/残留。
		stopNotifyProfCheckResidual(b, srv, false, true)
	})

	b.Run("slow_error_small_error_queue", func(b *testing.B) {
		srv := newStopNotifyProfServer(b, "async", mutate)
		srv.OnClosed = func(*Client) error {
			time.Sleep(stopNotifyProfBlockDelay)
			return sentinel
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			c := covNewClient(int64(i+1), nil, srv)
			c.OnError = func(EventError, error) {}
			srv.clients.Insert(c.ID, c)
			err := c.Close()
			if !errors.Is(err, sentinel) {
				b.Fatalf("async slow error Close err = %v, want sentinel", err)
			}
		}
		b.StopTimer()
		stopNotifyProfStop(b, srv)
		// errorQueueSize=1 下允许非阻塞丢弃并计数，但最终 pending/timeout/depth 必须清净。
		stopNotifyProfCheckResidual(b, srv, true, false)
	})
}

// BenchmarkStopNotifyProfileAsyncTimeoutResidual 测量异步关闭等待超时后的残留
// 统计与清理路径：OnClosed 阻塞直到 benchmark 释放，Close 超时返回
// ErrStopCallbacksPending（pending=1、waitTimeout+1），释放后 entry 收敛且 slot 归零。
//
// 为使单迭代时长可控，这里直接使用内部 stopNotifyConfig 短 timeout；生产配置
// 由 stopnotify.Normalize 约束最小 1s，但超时分支与残留释放逻辑相同。
func BenchmarkStopNotifyProfileAsyncTimeoutResidual(b *testing.B) {
	srv := newStopNotifyProfServer(b, "async", func(cfg *WSConfig) {
		cfg.StopNotifyWorkers = 1
		cfg.StopNotifyQueueSize = 1
		cfg.StopNotifyErrorQueueSize = 1
		cfg.StopNotifyTimeoutSeconds = 1
	})
	fastCfg := stopNotifyConfig{
		mode:           "async",
		workers:        1,
		queueSize:      1,
		errorQueueSize: 1,
		timeout:        250 * time.Microsecond,
	}
	notify, ok := srv.prepareStopNotifier(fastCfg)
	if !ok || notify == nil {
		b.Fatal("prepare async stop notifier failed")
	}
	guard := time.NewTimer(time.Hour)
	defer guard.Stop()
	var calls atomic.Int64
	beforeTimeout := srv.stopCallbackWaitTimeout.Load()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		started := make(chan struct{})
		release := make(chan struct{})
		srv.OnClosed = func(*Client) error {
			calls.Add(1)
			close(started)
			<-release
			return nil
		}
		c := covNewClient(int64(i+1), nil, srv)
		c.OnError = func(EventError, error) {}
		srv.clients.Insert(c.ID, c)
		outcome := c.ensureCloseOutcome()
		deadline := time.Now().Add(fastCfg.timeout)
		entry, owner, err := srv.admitStopCallback(nil, c, outcome, notify, deadline, 0)
		if err != nil || !owner {
			b.Fatalf("timeout scenario admit: owner=%v err=%v", owner, err)
		}
		done := make(chan struct{})
		var closeErr error
		go func() {
			closeErr = c.runAsyncCloseOwner(fastCfg, entry, outcome, deadline, true)
			close(done)
		}()
		stopNotifyProfWaitChan(b, guard, started, "async timeout OnClosed start")
		stopNotifyProfWaitChan(b, guard, done, "async timeout Close return")
		if !errors.Is(closeErr, ErrStopCallbacksPending) {
			b.Fatalf("timeout Close err = %v, want ErrStopCallbacksPending", closeErr)
		}
		notify.mu.Lock()
		pending := notify.slotsInUse
		notify.mu.Unlock()
		if pending != 1 {
			b.Fatalf("pending slots after timeout = %d, want 1", pending)
		}
		nowTimeout := srv.stopCallbackWaitTimeout.Load()
		if nowTimeout != beforeTimeout+1 {
			b.Fatalf("stop callback wait timeout delta = %d, want 1", nowTimeout-beforeTimeout)
		}
		beforeTimeout = nowTimeout
		close(release)
		stopNotifyProfWaitChan(b, guard, entry.done, "async timeout entry finalize")
		notify.mu.Lock()
		pending = notify.slotsInUse
		notify.mu.Unlock()
		if pending != 0 {
			b.Fatalf("pending slots after release = %d, want 0", pending)
		}
	}
	b.StopTimer()
	stopNotifyProfStop(b, srv)
	if got := calls.Load(); got != int64(b.N) {
		b.Fatalf("OnClosed calls = %d, want %d", got, b.N)
	}
	st := srv.Stats()
	if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 {
		b.Fatalf("timeout residual not cleaned: %+v", st)
	}
	if st.StopNotifyDropped != 0 || st.StopNotifyQueueFull != 0 {
		b.Fatalf("unexpected timeout scenario drops/full: %+v", st)
	}
	if st.StopCallbackWaitTimeout < uint64(b.N) {
		b.Fatalf("wait timeout stat = %d, want >= %d", st.StopCallbackWaitTimeout, b.N)
	}
}

func TestStopNotifyProfileBlockedOnClosedTimeoutResidual(t *testing.T) {
	t.Run("sync_blocking_channel_residual", func(t *testing.T) {
		srv := newStopNotifyProfServer(t, "sync", nil)
		started := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		srv.OnClosed = func(*Client) error {
			calls.Add(1)
			close(started)
			<-release
			return nil
		}
		c := covNewClient(1, nil, srv)
		srv.clients.Insert(c.ID, c)
		done := make(chan struct{})
		var closeErr error
		go func() {
			closeErr = c.Close()
			close(done)
		}()
		guard := time.NewTimer(time.Hour)
		defer guard.Stop()
		stopNotifyProfWaitChan(t, guard, started, "sync OnClosed start")
		select {
		case <-done:
			t.Fatal("sync Close returned while OnClosed still blocked")
		default:
		}
		if !c.Stats().OnClosedRunning {
			t.Fatal("sync OnClosed should be marked running while blocked")
		}
		st := srv.Stats()
		if st.StopNotifyMode != "sync" || st.StopCallbacksPending != 0 ||
			st.StopNotifyQueueDepth != 0 || st.StopNotifyQueueFull != 0 ||
			st.StopNotifyDropped != 0 || st.StopCallbackWaitTimeout != 0 {
			t.Fatalf("sync blocked stats = %+v", st)
		}
		close(release)
		stopNotifyProfWaitChan(t, guard, done, "sync Close completion")
		if closeErr != nil {
			t.Fatalf("sync blocked Close err = %v", closeErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("sync OnClosed calls = %d, want 1", calls.Load())
		}
		if c.GetStatus() != CLOSED || !c.Stats().CloseDone {
			t.Fatalf("sync blocked Close not finalized: status=%v closeDone=%v", c.GetStatus(), c.Stats().CloseDone)
		}
		stopNotifyProfStop(t, srv)
		stopNotifyProfCheckResidual(t, srv, false, false)
	})

	t.Run("async_timeout_residual", func(t *testing.T) {
		srv := newStopNotifyProfServer(t, "async", func(cfg *WSConfig) {
			cfg.StopNotifyWorkers = 1
			cfg.StopNotifyQueueSize = 1
			cfg.StopNotifyErrorQueueSize = 1
			cfg.StopNotifyTimeoutSeconds = 1
		})
		fastCfg := stopNotifyConfig{
			mode:           "async",
			workers:        1,
			queueSize:      1,
			errorQueueSize: 1,
			timeout:        25 * time.Millisecond,
		}
		notify, ok := srv.prepareStopNotifier(fastCfg)
		if !ok || notify == nil {
			t.Fatal("prepare async stop notifier failed")
		}
		started := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		srv.OnClosed = func(*Client) error {
			calls.Add(1)
			close(started)
			<-release
			return nil
		}
		c := covNewClient(2, nil, srv)
		c.OnError = func(EventError, error) {}
		srv.clients.Insert(c.ID, c)
		outcome := c.ensureCloseOutcome()
		deadline := time.Now().Add(fastCfg.timeout)
		entry, owner, err := srv.admitStopCallback(nil, c, outcome, notify, deadline, 0)
		if err != nil || !owner {
			t.Fatalf("timeout admit: owner=%v err=%v", owner, err)
		}
		done := make(chan struct{})
		var closeErr error
		go func() {
			closeErr = c.runAsyncCloseOwner(fastCfg, entry, outcome, deadline, true)
			close(done)
		}()
		guard := time.NewTimer(time.Hour)
		defer guard.Stop()
		stopNotifyProfWaitChan(t, guard, started, "async OnClosed start")
		stopNotifyProfWaitChan(t, guard, done, "async timeout Close return")
		if !errors.Is(closeErr, ErrStopCallbacksPending) {
			t.Fatalf("timeout Close err = %v, want ErrStopCallbacksPending", closeErr)
		}
		if c.GetStatus() != CLOSED {
			t.Fatalf("status after resource done = %v, want CLOSED", c.GetStatus())
		}
		select {
		case <-c.closeDone:
			t.Fatal("closeDone closed while callback still blocked")
		default:
		}
		st := srv.Stats()
		if st.StopCallbacksPending != 1 || st.StopCallbackWaitTimeout < 1 ||
			st.StopNotifyQueueFull != 0 || st.StopNotifyDropped != 0 {
			t.Fatalf("timeout residual stats = %+v", st)
		}
		close(release)
		stopNotifyProfWaitChan(t, guard, entry.done, "async timeout entry finalize")
		if calls.Load() != 1 {
			t.Fatalf("async OnClosed calls = %d, want 1", calls.Load())
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatal("closeDone not closed after callback release")
		}
		st = srv.Stats()
		if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 {
			t.Fatalf("timeout residual not released: %+v", st)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("retry async Close: %v", err)
		}
		stopNotifyProfStop(t, srv)
		st = srv.Stats()
		if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 ||
			st.StopNotifyQueueFull != 0 || st.StopNotifyDropped != 0 || st.StopCallbackWaitTimeout < 1 {
			t.Fatalf("timeout residual cleanup stats = %+v", st)
		}
	})

	t.Run("async_slow_small_error_queue_cleanup", func(t *testing.T) {
		srv := newStopNotifyProfServer(t, "async", func(cfg *WSConfig) {
			cfg.StopNotifyWorkers = 1
			cfg.StopNotifyQueueSize = 2
			cfg.StopNotifyErrorQueueSize = 1
			cfg.StopNotifyTimeoutSeconds = 1
		})
		sentinel := errors.New("stop-notify profile error")
		srv.OnClosed = func(*Client) error {
			time.Sleep(20 * time.Microsecond)
			return sentinel
		}
		var onErrorCalls atomic.Int32
		for i := 0; i < 6; i++ {
			c := covNewClient(int64(100+i), nil, srv)
			c.OnError = func(EventError, error) { onErrorCalls.Add(1) }
			srv.clients.Insert(c.ID, c)
			if err := c.Close(); !errors.Is(err, sentinel) {
				t.Fatalf("close %d err = %v, want sentinel", i, err)
			}
		}
		stopNotifyProfStop(t, srv)
		st := srv.Stats()
		if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 ||
			st.StopCallbackWaitTimeout != 0 || st.StopNotifyQueueFull != 0 {
			t.Fatalf("async slow error residual = %+v", st)
		}
		// 小错误队列允许非阻塞丢弃；Stop 已排空 notifier，OnError 次数只做观测。
		_ = onErrorCalls.Load()
	})

	goleakutil.VerifyNone(t,
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).purgeStaleWorkers"),
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).ticktock"),
		// 与包内 asyncVerifyNoLeaks 约定一致：其他用例可能仍有受 1s CloseTimeout 约束的
		// 并发 Close 等待协程在 race 慢速下未退出；本项仅放宽该既有关闭等待。
		goleak.IgnoreAnyFunction("github.com/jiaqinglv/wsx.(*Client).waitCloseDone"),
		// 其他 stop-notify 用例在 faultinject/shuffle 组合下可能仍持有延迟退出 worker；
		// 本用例已通过 Stop + shutdownStopNotifier 显式等待自身 notifier 退出并校验
		// pending/queue 残留，这里忽略 worker 以免受包内其他用例执行顺序影响。
		goleak.IgnoreAnyFunction("github.com/jiaqinglv/wsx.(*stopNotifier).worker"),
	)
}
