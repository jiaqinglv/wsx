package ws

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== lifecycle/isolation helpers ====================

func wpLifecyclePool(t *testing.T, srv *Server) *writerPoolScheduler {
	t.Helper()
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool == nil {
		t.Fatal("writer pool was not created")
	}
	return pool
}

func wpLifecycleRelease(ch chan struct{}) func() {
	var once sync.Once
	return func() {
		once.Do(func() { close(ch) })
	}
}

// wpLifecyclePanicGateConn 在握手后的首个数据写阻塞到 release，随后 panic。
type wpLifecyclePanicGateConn struct {
	*benchWriteSinkConn
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *wpLifecyclePanicGateConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	c.once.Do(func() {
		close(c.started)
		<-c.release
	})
	panic("writer pool lifecycle overflow panic")
}

// ==================== overflow spawn bound / idle recycle ====================

func TestWriterPoolLifecycleOverflowSpawnBoundedAndRecycle(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1

	baseGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseBase := wpLifecycleRelease(baseGate.release)
	t.Cleanup(releaseBase)
	base, _ := writerPoolNewClientWithNetConn(t, srv, 1, baseGate)
	if err := base.enqueue(websocket.BinaryMessage, []byte("base-slow"), false); err != nil {
		t.Fatalf("enqueue base failed: %v", err)
	}
	select {
	case <-baseGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("base slow write did not start")
	}

	overflowGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseOverflow := wpLifecycleRelease(overflowGate.release)
	t.Cleanup(releaseOverflow)
	overflow, _ := writerPoolNewClientWithNetConn(t, srv, 2, overflowGate)
	if err := overflow.enqueue(websocket.BinaryMessage, []byte("overflow-held"), false); err != nil {
		t.Fatalf("enqueue overflow client failed: %v", err)
	}
	// 同时排队两个 fast client，保持 pending>0，让 watchdog 持续尝试补溢出 worker。
	fastC, sinkC, _ := writerPoolNewSinkClient(t, srv, 3)
	fastD, sinkD, _ := writerPoolNewSinkClient(t, srv, 4)
	if err := fastC.enqueue(websocket.BinaryMessage, []byte("fast-c"), false); err != nil {
		t.Fatalf("enqueue fast C failed: %v", err)
	}
	if err := fastD.enqueue(websocket.BinaryMessage, []byte("fast-d"), false); err != nil {
		t.Fatalf("enqueue fast D failed: %v", err)
	}
	select {
	case <-overflowGate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("overflow worker did not serve pending client")
	}

	pool := wpLifecyclePool(t, srv)
	if got := srv.Stats().WriterPoolOverflowWorkers; got != 1 {
		t.Fatalf("overflow workers = %d, want 1", got)
	}
	slowBefore := pool.slowWriters.Load()
	// 覆盖多个 watchdog 周期，验证上限 1 不会被后续 pending 突破。
	time.Sleep(3*writerPoolWatchdogPeriod + 20*time.Millisecond)
	if got := pool.overflowWorkers.Load(); got != 1 {
		t.Fatalf("overflow workers grew past maxOverflow=1: %d", got)
	}
	if got := pool.slowWriters.Load(); got != slowBefore {
		t.Fatalf("slowWriters changed while at overflow cap: %d -> %d", slowBefore, got)
	}
	if got := srv.Stats().WriterPoolPendingClients; got < 2 {
		t.Fatalf("pending clients = %d, want >=2 while overflow held", got)
	}

	releaseOverflow()
	waitForCondition(t, 3*time.Second, func() bool {
		return overflowGate.writes.Load() == 1 && sinkC.writes.Load() == 1 && sinkD.writes.Load() == 1
	}, "overflow worker did not continue serving queued clients")
	waitForCondition(t, 2*time.Second, func() bool {
		return pool.overflowWorkers.Load() == 0 && srv.Stats().WriterPoolOverflowWorkers == 0
	}, "idle overflow worker did not recycle")

	releaseBase()
	waitForCondition(t, 2*time.Second, func() bool { return baseGate.writes.Load() == 1 }, "base write did not finish")
	for _, c := range []*Client{base, overflow, fastC, fastD} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
}

// ==================== Stop with active overflow / pending requeue ====================

func TestWriterPoolLifecycleStopWaitsActiveOverflowWorker(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1

	baseGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseBase := wpLifecycleRelease(baseGate.release)
	t.Cleanup(releaseBase)
	base, _ := writerPoolNewClientWithNetConn(t, srv, 1, baseGate)
	if err := base.enqueue(websocket.BinaryMessage, []byte("base-slow"), false); err != nil {
		t.Fatalf("enqueue base failed: %v", err)
	}
	select {
	case <-baseGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("base write did not start")
	}

	overflowGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseOverflow := wpLifecycleRelease(overflowGate.release)
	t.Cleanup(releaseOverflow)
	overflow, _ := writerPoolNewClientWithNetConn(t, srv, 2, overflowGate)
	if err := overflow.enqueue(websocket.BinaryMessage, []byte("overflow-slow"), false); err != nil {
		t.Fatalf("enqueue overflow client failed: %v", err)
	}
	select {
	case <-overflowGate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("overflow write did not start")
	}
	pool := wpLifecyclePool(t, srv)
	if got := pool.overflowWorkers.Load(); got != 1 {
		t.Fatalf("overflow workers = %d, want 1", got)
	}

	stopCtx1, cancel1 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	err := srv.stopWriterPool(stopCtx1)
	cancel1()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop with active overflow worker err = %v, want DeadlineExceeded", err)
	}
	if pool.isStopped() {
		t.Fatal("pool reported stopped while active overflow worker was blocked")
	}

	releaseOverflow()
	releaseBase()
	stopCtx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	err = srv.stopWriterPool(stopCtx2)
	cancel2()
	if err != nil {
		t.Fatalf("retry stop after releasing overflow worker failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool did not converge on retry stop: stopped=%v overflow=%d", pool.isStopped(), pool.overflowWorkers.Load())
	}
	stats := srv.Stats()
	if stats.WriterPoolBusyWorkers != 0 || stats.WriterPoolPendingClients != 0 ||
		stats.WriterPoolActiveClients != 0 || stats.WriterPoolOverflowWorkers != 0 {
		t.Fatalf("post-Stop pool stats not quiescent: %+v", stats)
	}

	// pool 停止后关闭 client 必须收敛，不得回退写协程。
	for _, c := range []*Client{base, overflow} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close after pool stop failed: %v", err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
	stopCtx3, cancel3 := context.WithTimeout(context.Background(), time.Second)
	err = srv.stopWriterPool(stopCtx3)
	cancel3()
	if err != nil {
		t.Fatalf("second idempotent stop failed: %v", err)
	}
}

func TestWriterPoolLifecycleStopWithBatchRequeuePending(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 1
	srv.config.WriterPoolOverflowWorkers = 0

	gateA := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseA := wpLifecycleRelease(gateA.release)
	t.Cleanup(releaseA)
	a, _ := writerPoolNewClientWithNetConn(t, srv, 1, gateA)
	if err := a.enqueue(websocket.BinaryMessage, []byte("a-first"), false); err != nil {
		t.Fatalf("enqueue a-first failed: %v", err)
	}
	select {
	case <-gateA.started:
	case <-time.After(2 * time.Second):
		t.Fatal("A first write did not start")
	}
	// A 队列保留 > batchSize 条消息，达到批量上限后将重新排队。
	if err := a.enqueue(websocket.BinaryMessage, []byte("a-second"), false); err != nil {
		t.Fatalf("enqueue a-second failed: %v", err)
	}

	gateB := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseB := wpLifecycleRelease(gateB.release)
	t.Cleanup(releaseB)
	b, _ := writerPoolNewClientWithNetConn(t, srv, 2, gateB)
	if err := b.enqueue(websocket.BinaryMessage, []byte("b-first"), false); err != nil {
		t.Fatalf("enqueue B failed: %v", err)
	}

	releaseA()
	select {
	case <-gateB.started:
	case <-time.After(3 * time.Second):
		t.Fatal("B did not occupy worker ahead of A requeue")
	}
	pool := wpLifecyclePool(t, srv)
	waitForCondition(t, 2*time.Second, func() bool {
		stats := srv.Stats()
		return stats.WriterPoolBatchRequeues >= 1 && stats.WriterPoolPendingClients >= 1
	}, "A batch requeue token was not pending while B occupied worker")

	stopCtx1, cancel1 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	err := srv.stopWriterPool(stopCtx1)
	cancel1()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop with blocked worker + pending requeue err = %v, want DeadlineExceeded", err)
	}

	// 释放 B 后，停止中的 worker 仍应先消费已入 ready 队列的 A token 再退出。
	releaseB()
	waitForCondition(t, 3*time.Second, func() bool {
		return gateA.writes.Load() == 2 && gateB.writes.Load() == 1
	}, "pending requeued A token was not drained during stop")

	stopCtx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	err = srv.stopWriterPool(stopCtx2)
	cancel2()
	if err != nil {
		t.Fatalf("retry stop failed: %v", err)
	}
	if !pool.isStopped() {
		t.Fatal("pool not stopped after retry")
	}
	stats := srv.Stats()
	if stats.WriterPoolPendingClients != 0 || stats.WriterPoolBusyWorkers != 0 ||
		stats.WriterPoolActiveClients != 0 || stats.WriterPoolOverflowWorkers != 0 {
		t.Fatalf("post-Stop stats not quiescent: %+v", stats)
	}

	for _, c := range []*Client{a, b} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
}

// ==================== Close during batch requeue ====================

func TestWriterPoolLifecycleCloseDuringBatchRequeueDrainsAndReleases(t *testing.T) {
	cases := []struct {
		name      string
		batchSize int
		holdFirst time.Duration
	}{
		{name: "batch_limit", batchSize: 1},
		{name: "soft_slice", batchSize: writerPoolDefaultBatchSize, holdFirst: writerPoolSoftSlice + 40*time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := writerPoolTestServer(t, true, 1)
			srv.config.WriterPoolBatchSize = tc.batchSize
			srv.config.WriterPoolOverflowWorkers = 0
			srv.config.MaxTotalQueuedBytes = 1 << 20

			gateA := &wpGateConn{
				benchWriteSinkConn: newBenchWriteSinkConn(),
				started:            make(chan struct{}),
				release:            make(chan struct{}),
			}
			releaseA := wpLifecycleRelease(gateA.release)
			t.Cleanup(releaseA)
			a, _ := writerPoolNewClientWithNetConn(t, srv, 1, gateA)
			if !srv.clients.Insert(a.ID, a) {
				t.Fatalf("register client A failed")
			}
			const total = 5
			payload := []byte("lifecycle-requeue-payload-000000")
			if err := a.enqueue(websocket.BinaryMessage, payload, false); err != nil {
				t.Fatalf("enqueue a[0] failed: %v", err)
			}
			select {
			case <-gateA.started:
			case <-time.After(2 * time.Second):
				t.Fatal("A first write did not start")
			}
			for i := 1; i < total; i++ {
				if err := a.enqueue(websocket.BinaryMessage, payload, false); err != nil {
					t.Fatalf("enqueue a[%d] failed: %v", i, err)
				}
			}

			gateB := &wpGateConn{
				benchWriteSinkConn: newBenchWriteSinkConn(),
				started:            make(chan struct{}),
				release:            make(chan struct{}),
			}
			releaseB := wpLifecycleRelease(gateB.release)
			t.Cleanup(releaseB)
			b, _ := writerPoolNewClientWithNetConn(t, srv, 2, gateB)
			if err := b.enqueue(websocket.BinaryMessage, []byte("b-hold"), false); err != nil {
				t.Fatalf("enqueue B failed: %v", err)
			}
			if tc.holdFirst > 0 {
				time.Sleep(tc.holdFirst)
			}
			releaseA()
			select {
			case <-gateB.started:
			case <-time.After(3 * time.Second):
				t.Fatal("B did not block worker after A batch requeue")
			}
			waitForCondition(t, 2*time.Second, func() bool {
				stats := srv.Stats()
				return stats.WriterPoolBatchRequeues >= 1 && stats.WriterPoolPendingClients >= 1
			}, "A requeued token not pending before Close")
			if got := writerPoolState(a.writerPoolState.Load()); got != writerPoolScheduled {
				t.Fatalf("A state before Close = %d, want scheduled (pending requeue)", got)
			}
			queuedBefore := a.sendCh.Len()
			if queuedBefore == 0 {
				t.Fatal("A queue empty before Close, requeue scenario not exercised")
			}
			if tc.name == "batch_limit" && queuedBefore <= tc.batchSize {
				t.Fatalf("A queued=%d, want > batchSize=%d", queuedBefore, tc.batchSize)
			}

			if used := a.localBudget.Used(); used <= 0 {
				t.Fatalf("expected queued local bytes before Close, got %d", used)
			}
			if used := srv.GlobalQueuedBytes(); used <= 0 {
				t.Fatalf("expected global queued bytes before Close, got %d", used)
			}
			if got := srv.Stats().Clients; got != 1 {
				t.Fatalf("Stats.Clients before Close = %d, want 1", got)
			}

			closeDone := make(chan error, 1)
			go func() { closeDone <- a.Close() }()
			select {
			case <-a.closedCh:
			case <-time.After(2 * time.Second):
				t.Fatal("A Close did not signal closedCh")
			}
			// A 的 requeue token 必须仍 pending，随后由 B 释放后的 worker 排空剩余队列。
			releaseB()
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("A Close failed: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("A Close did not finish within drain deadline")
			}
			if got := gateA.writes.Load(); got != total {
				t.Fatalf("A drained writes = %d, want %d", got, total)
			}
			writerPoolWaitWriterDone(t, a, 2*time.Second)
			// writerDone 幂等：重复 signal 不得二次 close panic。
			a.signalWriterDone()
			if got := writerPoolState(a.writerPoolState.Load()); got != writerPoolTerminal {
				t.Fatalf("A state after Close = %d, want terminal", got)
			}
			if a.sendCh.Len() != 0 || !a.sendCh.Closed() {
				t.Fatalf("A queue not drained/closed after Close: len=%d closed=%v", a.sendCh.Len(), a.sendCh.Closed())
			}
			if used := a.localBudget.Used(); used != 0 {
				t.Fatalf("A local queued bytes leaked: %d", used)
			}
			if anomalies := a.localBudget.Anomalies(); anomalies != 0 {
				t.Fatalf("A local budget anomalies = %d, want 0", anomalies)
			}
			if used := srv.GlobalQueuedBytes(); used != 0 {
				t.Fatalf("global queued bytes leaked: %d", used)
			}
			stats := srv.Stats()
			if stats.Clients != 0 {
				t.Fatalf("Stats.Clients after Close = %d, want 0", stats.Clients)
			}
			if stats.GlobalQueuedBytes != 0 {
				t.Fatalf("Stats.GlobalQueuedBytes after Close = %d, want 0", stats.GlobalQueuedBytes)
			}

			waitForCondition(t, 2*time.Second, func() bool { return gateB.writes.Load() == 1 }, "B write did not finish")
			if err := b.Close(); err != nil {
				t.Fatalf("B Close failed: %v", err)
			}
			writerPoolWaitWriterDone(t, b, 2*time.Second)
		})
	}
}

// ==================== overflow worker panic isolation ====================

func TestWriterPoolLifecycleOverflowPanicIsolatedAndWorkerContinues(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1

	baseGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseBase := wpLifecycleRelease(baseGate.release)
	t.Cleanup(releaseBase)
	base, _ := writerPoolNewClientWithNetConn(t, srv, 1, baseGate)
	if err := base.enqueue(websocket.BinaryMessage, []byte("base-slow"), false); err != nil {
		t.Fatalf("enqueue base failed: %v", err)
	}
	select {
	case <-baseGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("base write did not start")
	}

	panicGate := &wpLifecyclePanicGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releasePanic := wpLifecycleRelease(panicGate.release)
	t.Cleanup(releasePanic)
	panicClient, _ := writerPoolNewClientWithNetConn(t, srv, 2, panicGate)
	reported := make(chan EventError, 4)
	panicClient.OnError = func(et EventError, _ error) {
		select {
		case reported <- et:
		default:
		}
	}
	if err := panicClient.enqueue(websocket.BinaryMessage, []byte("panic-now"), false); err != nil {
		t.Fatalf("enqueue panic client failed: %v", err)
	}
	select {
	case <-panicGate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("overflow worker did not start panic task")
	}
	pool := wpLifecyclePool(t, srv)
	if got := pool.overflowWorkers.Load(); got != 1 {
		t.Fatalf("overflow workers = %d, want 1", got)
	}

	// panic client 阻塞在溢出 worker 时排队另一个 client，释放后必须由同一溢出 worker 继续服务。
	good, goodSink, _ := writerPoolNewSinkClient(t, srv, 3)
	if err := good.enqueue(websocket.BinaryMessage, []byte("after-panic"), false); err != nil {
		t.Fatalf("enqueue good client failed: %v", err)
	}

	releasePanic()
	writerPoolWaitWriterDone(t, panicClient, 2*time.Second)
	waitForCondition(t, 3*time.Second, func() bool { return goodSink.writes.Load() == 1 },
		"overflow worker did not continue serving another client after panic")
	waitForCondition(t, 2*time.Second, func() bool { return srv.Stats().WriterPoolPanics >= 1 },
		"panic stat not recorded")
	if got := writerPoolState(panicClient.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("panic client state = %d, want terminal", got)
	}
	select {
	case et := <-reported:
		if et != WRITE_MESSAGE_ERROR {
			t.Fatalf("panic event = %d, want WRITE_MESSAGE_ERROR", et)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("panic error event not reported")
	}

	// 等待异步关闭收尾并确认溢出 worker 在空闲后回收。
	_ = panicClient.Close()
	waitForCondition(t, 2*time.Second, func() bool {
		return pool.overflowWorkers.Load() == 0
	}, "overflow worker did not recycle after panic task")

	releaseBase()
	waitForCondition(t, 2*time.Second, func() bool { return baseGate.writes.Load() == 1 }, "base write did not finish")
	for _, c := range []*Client{base, good} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	}
}

// ==================== double Close/Stop idempotency + post-Stop stats ====================

func TestWriterPoolLifecycleDoubleCloseAndStopIdempotent(t *testing.T) {
	cfg := testServerConfig()
	cfg.WriterPoolEnabled = true
	cfg.WriterPoolWorkers = 2
	cfg.WriterPoolBatchSize = 32
	cfg.WriterPoolOverflowWorkers = 1
	cfg.MaxTotalQueuedBytes = 1 << 20
	clientCh := make(chan *Client, 1)
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(_ *http.Request, c *Client) error {
		select {
		case clientCh <- c:
		default:
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	peer, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	var c *Client
	select {
	case c = <-clientCh:
	case <-time.After(2 * time.Second):
		t.Fatal("client not received")
	}
	waitForCondition(t, 2*time.Second, func() bool { return srv.Stats().Clients == 1 }, "client not registered")
	if err := c.enqueue(websocket.BinaryMessage, []byte("double-idempotent"), false); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, data, err := peer.ReadMessage(); err != nil || string(data) != "double-idempotent" {
		t.Fatalf("peer read data=%q err=%v", data, err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		srv.writerPoolMu.Lock()
		pool := srv.writerPool
		srv.writerPoolMu.Unlock()
		return pool != nil && pool.wakeCount() > 0
	}, "writer pool not used")

	if err := c.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
	c.signalWriterDone()
	if got := writerPoolState(c.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("client state after double Close = %d, want terminal", got)
	}
	if got := srv.Stats().Clients; got != 0 {
		t.Fatalf("Stats.Clients after Close = %d, want 0", got)
	}
	if used := c.localBudget.Used(); used != 0 {
		t.Fatalf("local queued bytes after Close = %d", used)
	}

	stopCtx1, cancel1 := context.WithTimeout(context.Background(), 3*time.Second)
	err = srv.Stop(stopCtx1)
	cancel1()
	if err != nil {
		t.Fatalf("first Stop failed: %v", err)
	}
	stopCtx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	err = srv.Stop(stopCtx2)
	cancel2()
	if err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool == nil || !pool.isStopped() {
		t.Fatalf("writer pool not stopped after Stop: pool=%v", pool)
	}
	stats := srv.Stats()
	if stats.Clients != 0 || stats.WriterPoolBusyWorkers != 0 ||
		stats.WriterPoolPendingClients != 0 || stats.WriterPoolActiveClients != 0 ||
		stats.WriterPoolOverflowWorkers != 0 || stats.GlobalQueuedBytes != 0 {
		t.Fatalf("post-Stop stats inconsistent: %+v", stats)
	}
	if !stats.WriterPoolEnabled || stats.WriterPoolMode != "pool" || stats.WriterPoolWorkers != 2 || stats.WriterPoolWrites < 1 {
		t.Fatalf("post-Stop writer pool stats lost: %+v", stats)
	}
}

// ==================== default-off path ====================

func TestWriterPoolLifecycleDefaultOffPerConnWritersZeroPoolAndStats(t *testing.T) {
	srv := writerPoolTestServer(t, false, 1)

	const clients = 3
	type fixture struct {
		c       *Client
		gate    *wpGateConn
		release func()
	}
	fs := make([]fixture, 0, clients)
	for i := 0; i < clients; i++ {
		gate := &wpGateConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			started:            make(chan struct{}),
			release:            make(chan struct{}),
		}
		release := wpLifecycleRelease(gate.release)
		t.Cleanup(release)
		c, _ := writerPoolNewClientWithNetConn(t, srv, int64(i+1), gate)
		if err := c.enqueue(websocket.BinaryMessage, []byte("default-off"), false); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
		fs = append(fs, fixture{c: c, gate: gate, release: release})
	}
	// 配置 writer pool workers=1 即使开启也会串行；3 个写同时阻塞证明走默认每连接 writeLoop。
	for i := range fs {
		select {
		case <-fs[i].gate.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d default writeLoop did not start concurrently", i)
		}
	}
	for i := range fs {
		if fs[i].c.writerPoolMode {
			t.Fatalf("client %d unexpectedly enabled writer pool mode", i)
		}
		if fs[i].c.writerPoolSched.Load() != nil {
			t.Fatalf("client %d unexpectedly attached scheduler", i)
		}
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool != nil || srv.writerPoolView.Load() != nil {
		t.Fatal("default-off path created writer pool scheduler")
	}
	assertWriterPoolStatsZero(t, srv.Stats())
	for i := range fs {
		fs[i].release()
	}
	waitForCondition(t, 2*time.Second, func() bool {
		for i := range fs {
			if fs[i].gate.writes.Load() != 1 {
				return false
			}
		}
		return true
	}, "default writeLoops did not finish")
	for i := range fs {
		if err := fs[i].c.Close(); err != nil {
			t.Fatalf("Close %d failed: %v", i, err)
		}
		writerPoolWaitWriterDone(t, fs[i].c, 2*time.Second)
	}
	assertWriterPoolStatsZero(t, srv.Stats())
}

// ==================== coalesced wake / start failure enqueue ====================

func TestWriterPoolLifecycleCoalescedWakeCounted(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	gate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	release := wpLifecycleRelease(gate.release)
	t.Cleanup(release)
	c, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
	if err := c.enqueue(websocket.BinaryMessage, []byte("first"), false); err != nil {
		t.Fatalf("enqueue first failed: %v", err)
	}
	select {
	case <-gate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("first write did not start")
	}
	// 执行中再次入队应合并到已有唤醒并计数，而不是重复提交 token。
	if err := c.enqueue(websocket.BinaryMessage, []byte("second"), false); err != nil {
		t.Fatalf("enqueue second failed: %v", err)
	}
	if got := srv.Stats().WriterPoolCoalescedWakes; got == 0 {
		t.Fatal("WriterPoolCoalescedWakes = 0, want >= 1 for enqueue while running")
	}
	release()
	waitForCondition(t, 3*time.Second, func() bool { return gate.writes.Load() == 2 }, "coalesced writes did not finish")
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

func TestWriterPoolLifecycleStartFailureRejectsEnqueue(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	// 服务端进入 stopping 后池尚未创建：ensureWriterPool 返回 nil，startPoolWriter 收敛终端态。
	atomic.StoreInt32(&srv.state, serverStateStopping)
	c, sink, _ := writerPoolNewSinkClient(t, srv, 1)
	err := c.enqueue(websocket.BinaryMessage, []byte("stop-era"), false)
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("enqueue after pool start failure err = %v, want ErrClientClosed", err)
	}
	if got := writerPoolState(c.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("writerPoolState = %d, want terminal", got)
	}
	if !c.writerStarted.Load() {
		t.Fatal("writerStarted = false, want true after sendOnce convergence")
	}
	if sink.writes.Load() != 0 {
		t.Fatalf("sink writes = %d, want 0", sink.writes.Load())
	}
	if stats := c.Stats(); stats.QueuedBytes != 0 || stats.BudgetAnomalies != 0 {
		t.Fatalf("client stats after rejected enqueue = %+v, want zero queued bytes/anomalies", stats)
	}
	if c.sendCh.Len() != 0 {
		t.Fatalf("send queue len = %d, want 0", c.sendCh.Len())
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool != nil {
		t.Fatal("writer pool should not be created while server stopping")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close after rejected enqueue failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}
