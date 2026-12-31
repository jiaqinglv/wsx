package ws

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// wpExtraGateConn 在首个数据写上阻塞直到 release，并在该次写真实完成后关闭 done，
// 供行为测试以 channel 观察真实写完成而不是轮询内部计数。
type wpExtraGateConn struct {
	*benchWriteSinkConn
	blockOnce sync.Once
	doneOnce  sync.Once
	started   chan struct{}
	release   chan struct{}
	done      chan struct{}
}

func newWPExtraGateConn() *wpExtraGateConn {
	return &wpExtraGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
		done:               make(chan struct{}),
	}
}

func (c *wpExtraGateConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		c.blockOnce.Do(func() {
			close(c.started)
			<-c.release
		})
		n, err := c.benchWriteSinkConn.Write(p)
		c.doneOnce.Do(func() { close(c.done) })
		return n, err
	}
	return c.benchWriteSinkConn.Write(p)
}

func wpExtraWait(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

// TestWriterPoolBehaviorExtraOverflowMultiRoundServeAndRecycle 端到端验证 watchdog 补位的
// 溢出 worker 在真实写完成/回收后，后续轮次仍能再次补位并服务多个 pending 任务，
// 且每轮写入内容真实落到连接、溢出额度回收后可重复使用。
func TestWriterPoolBehaviorExtraOverflowMultiRoundServeAndRecycle(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	const rounds = 2
	for round := 0; round < rounds; round++ {
		baseID := int64(round*100 + 1)
		slowGate := newWPExtraGateConn()
		releaseSlow := wpLifecycleRelease(slowGate.release)
		t.Cleanup(releaseSlow)
		slow, _ := writerPoolNewClientWithNetConn(t, srv, baseID, slowGate)
		if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-base"), false); err != nil {
			t.Fatalf("round %d enqueue slow failed: %v", round, err)
		}
		wpExtraWait(t, slowGate.started, 3*time.Second, "slow base write did not occupy base worker")
		pool := wpLifecyclePool(t, srv)

		// 两个 fast client 依次由同一个溢出 worker 服务：第二个在第一个释放后才被接手，
		// 覆盖“溢出 worker 服务后续任务”以及 maxOverflow=1 下的真实串行写完成。
		fast1Gate := newWPExtraGateConn()
		releaseFast1 := wpLifecycleRelease(fast1Gate.release)
		t.Cleanup(releaseFast1)
		fast1, _ := writerPoolNewClientWithNetConn(t, srv, baseID+1, fast1Gate)
		fast2Gate := newWPExtraGateConn()
		releaseFast2 := wpLifecycleRelease(fast2Gate.release)
		t.Cleanup(releaseFast2)
		fast2, _ := writerPoolNewClientWithNetConn(t, srv, baseID+2, fast2Gate)
		if err := fast1.enqueue(websocket.BinaryMessage, []byte("fast-1"), false); err != nil {
			t.Fatalf("round %d enqueue fast1 failed: %v", round, err)
		}
		wpExtraWait(t, fast1Gate.started, 4*time.Second,
			"watchdog did not spawn overflow worker to serve fast1 after soft slice")
		if err := fast2.enqueue(websocket.BinaryMessage, []byte("fast-2"), false); err != nil {
			t.Fatalf("round %d enqueue fast2 failed: %v", round, err)
		}
		select {
		case <-fast2Gate.started:
			t.Fatalf("round %d fast2 started on overflow while fast1 still held it", round)
		default:
		}

		releaseFast1()
		wpExtraWait(t, fast1Gate.done, 3*time.Second, "fast1 real write did not complete")
		wpExtraWait(t, fast2Gate.started, 3*time.Second,
			"overflow worker did not continue serving fast2 after fast1 completed")
		releaseFast2()
		wpExtraWait(t, fast2Gate.done, 3*time.Second, "fast2 real write did not complete")
		if got := fast1Gate.writes.Load(); got != 1 {
			t.Fatalf("round %d fast1 real writes = %d, want 1", round, got)
		}
		if got := fast2Gate.writes.Load(); got != 1 {
			t.Fatalf("round %d fast2 real writes = %d, want 1", round, got)
		}
		if got := slowGate.writes.Load(); got != 0 {
			t.Fatalf("round %d slow write progressed while gated: %d", round, got)
		}

		// 溢出 worker 在无 pending 后必须真实回收，额度归零后下一轮才能再次补位。
		waitForCondition(t, 3*time.Second, func() bool {
			return pool.overflowWorkers.Load() == 0 && srv.Stats().WriterPoolOverflowWorkers == 0
		}, "overflow worker did not recycle after round")

		releaseSlow()
		wpExtraWait(t, slowGate.done, 3*time.Second, "slow base write did not complete")
		if got := slowGate.writes.Load(); got != 1 {
			t.Fatalf("round %d slow real writes = %d, want 1", round, got)
		}
		for _, c := range []*Client{slow, fast1, fast2} {
			if err := c.Close(); err != nil {
				t.Fatalf("round %d Close client %d failed: %v", round, c.ID, err)
			}
			writerPoolWaitWriterDone(t, c, 3*time.Second)
		}
		waitForCondition(t, 3*time.Second, func() bool {
			st := srv.Stats()
			return st.WriterPoolPendingClients == 0 && st.WriterPoolBusyWorkers == 0 &&
				st.WriterPoolActiveClients == 0
		}, "round did not quiesce before next round")
	}

	pool := wpLifecyclePool(t, srv)
	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool not stop-converged: stopped=%v overflow=%d", pool.isStopped(), pool.overflowWorkers.Load())
	}
}

// TestWriterPoolBehaviorExtraStopErrorSemanticsAndPendingConvergence 覆盖停止路径的行为语义：
// 活跃溢写阻塞时预取消/超时 ctx 的错误返回、stopping 屏障后新入队客户端以终端态收敛且无写、
// 释放后重试停止收敛为 nil，以及 nil ctx 幂等停止。
func TestWriterPoolBehaviorExtraStopErrorSemanticsAndPendingConvergence(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	slowGate := newWPExtraGateConn()
	releaseSlow := wpLifecycleRelease(slowGate.release)
	t.Cleanup(releaseSlow)
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, slowGate)
	if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-base"), false); err != nil {
		t.Fatalf("enqueue slow failed: %v", err)
	}
	wpExtraWait(t, slowGate.started, 3*time.Second, "slow base write did not start")
	pool := wpLifecyclePool(t, srv)

	fastGate := newWPExtraGateConn()
	releaseFast := wpLifecycleRelease(fastGate.release)
	t.Cleanup(releaseFast)
	fast, _ := writerPoolNewClientWithNetConn(t, srv, 2, fastGate)
	if err := fast.enqueue(websocket.BinaryMessage, []byte("fast-overflow"), false); err != nil {
		t.Fatalf("enqueue fast failed: %v", err)
	}
	wpExtraWait(t, fastGate.started, 4*time.Second, "overflow worker did not serve fast client")
	if got := pool.overflowWorkers.Load(); got != 1 {
		t.Fatalf("overflow workers = %d, want 1 while both workers blocked", got)
	}

	// 活跃阻塞时预取消 ctx 必须立即返回 context.Canceled，而不是阻塞等待。
	canceled, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()
	if err := srv.stopWriterPool(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop with pre-canceled ctx err = %v, want context.Canceled", err)
	}
	if pool.isStopped() {
		t.Fatal("pool reported stopped while base and overflow workers still blocked")
	}

	// 活跃阻塞时有界 ctx 超时返回 DeadlineExceeded。
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
	err := srv.stopWriterPool(shortCtx)
	cancelShort()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop with expiring ctx err = %v, want context.DeadlineExceeded", err)
	}
	if pool.isStopped() {
		t.Fatal("pool reported stopped after timed-out stop while workers blocked")
	}

	// 停止屏障之后的新入队不得产生新写或永久阻塞：客户端应收敛终端态并关闭 writerDone。
	late, lateSink, _ := writerPoolNewSinkClient(t, srv, 3)
	if err := late.enqueue(websocket.BinaryMessage, []byte("after-stop"), false); err != nil && !errors.Is(err, ErrClientClosed) {
		t.Fatalf("late enqueue err = %v, want nil or ErrClientClosed", err)
	}
	select {
	case <-late.writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("late client did not converge writerDone after pool stop began")
	}
	if got := writerPoolState(late.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("late client state = %d, want terminal", got)
	}
	if got := lateSink.writes.Load(); got != 0 {
		t.Fatalf("late client wrote %d messages after pool stop began", got)
	}
	if err := late.Close(); err != nil {
		t.Fatalf("Close late client failed: %v", err)
	}

	// 释放阻塞写后重试停止必须成功收敛且统计静默。
	releaseFast()
	releaseSlow()
	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err = srv.stopWriterPool(stopCtx)
	cancel()
	if err != nil {
		t.Fatalf("retry stop after releasing blocked writes failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool did not converge after retry stop: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
	if err := srv.stopWriterPool(nil); err != nil {
		t.Fatalf("idempotent stop with nil ctx failed: %v", err)
	}
	stats := srv.Stats()
	if stats.WriterPoolBusyWorkers != 0 || stats.WriterPoolPendingClients != 0 ||
		stats.WriterPoolActiveClients != 0 || stats.WriterPoolOverflowWorkers != 0 {
		t.Fatalf("post-Stop pool stats not quiescent: %+v", stats)
	}
	for _, c := range []*Client{slow, fast} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close client %d failed: %v", c.ID, err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked after clients closed: %d", used)
	}
}

// TestWriterPoolBehaviorExtraServerStartStopCyclesNoGoroutineLeak 用真实客户端写入与溢出
// 补位跑多轮池启停：每轮都让 watchdog 启动溢出 worker 并真实完成写，随后停止池并关闭客户端，
// 验证 worker/watchdog/stop waiter goroutine 不跨轮泄漏。
func TestWriterPoolBehaviorExtraServerStartStopCyclesNoGoroutineLeak(t *testing.T) {
	// 让此测试先前的临时 goroutine 收敛后再取基线。
	runtime.GC()
	baseline := runtime.NumGoroutine()
	const cycles = 8
	for round := 0; round < cycles; round++ {
		srv := writerPoolTestServer(t, true, 1)
		srv.config.WriterPoolBatchSize = 32
		srv.config.WriterPoolOverflowWorkers = 1
		srv.config.MaxTotalQueuedBytes = 1 << 20

		slowGate := newWPExtraGateConn()
		releaseSlow := wpLifecycleRelease(slowGate.release)
		t.Cleanup(releaseSlow)
		slow, _ := writerPoolNewClientWithNetConn(t, srv, int64(round*10+1), slowGate)
		if err := slow.enqueue(websocket.BinaryMessage, []byte("cycle-slow"), false); err != nil {
			releaseSlow()
			t.Fatalf("cycle %d enqueue slow failed: %v", round, err)
		}
		wpExtraWait(t, slowGate.started, 3*time.Second, "cycle slow write did not start")

		fastGate := newWPExtraGateConn()
		releaseFast := wpLifecycleRelease(fastGate.release)
		t.Cleanup(releaseFast)
		fast, _ := writerPoolNewClientWithNetConn(t, srv, int64(round*10+2), fastGate)
		if err := fast.enqueue(websocket.BinaryMessage, []byte("cycle-fast"), false); err != nil {
			releaseSlow()
			releaseFast()
			t.Fatalf("cycle %d enqueue fast failed: %v", round, err)
		}
		wpExtraWait(t, fastGate.started, 4*time.Second, "cycle overflow worker did not serve fast client")

		releaseFast()
		releaseSlow()
		wpExtraWait(t, fastGate.done, 3*time.Second, "cycle fast write did not complete")
		wpExtraWait(t, slowGate.done, 3*time.Second, "cycle slow write did not complete")

		for _, c := range []*Client{slow, fast} {
			if err := c.Close(); err != nil {
				t.Fatalf("cycle %d Close client %d failed: %v", round, c.ID, err)
			}
			writerPoolWaitWriterDone(t, c, 3*time.Second)
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := srv.stopWriterPool(stopCtx)
		cancel()
		if err != nil {
			t.Fatalf("cycle %d stopWriterPool failed: %v", round, err)
		}
		pool := wpLifecyclePool(t, srv)
		if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
			t.Fatalf("cycle %d pool not stop-converged: stopped=%v overflow=%d",
				round, pool.isStopped(), pool.overflowWorkers.Load())
		}
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline+8
	}, "writer pool goroutines leaked across server start/stop cycles")
}
