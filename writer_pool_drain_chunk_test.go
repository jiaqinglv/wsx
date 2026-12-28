package ws

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type wpOrderLog struct {
	mu     sync.Mutex
	events []string
}

func (l *wpOrderLog) add(tag string) {
	l.mu.Lock()
	l.events = append(l.events, tag)
	l.mu.Unlock()
}

func (l *wpOrderLog) snapshot() []string {
	l.mu.Lock()
	out := append([]string(nil), l.events...)
	l.mu.Unlock()
	return out
}

// wpOrderedConn 记录非握手写顺序；可选阻塞首个数据写直到 release。
type wpOrderedConn struct {
	*benchWriteSinkConn
	tag        string
	log        *wpOrderLog
	blockFirst bool
	once       sync.Once
	started    chan struct{}
	release    chan struct{}
}

func (c *wpOrderedConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		if c.blockFirst {
			c.once.Do(func() {
				close(c.started)
				<-c.release
			})
		}
		c.log.add(c.tag)
	}
	return c.benchWriteSinkConn.Write(p)
}

// TestWriterPoolClosedDrainYieldsBetweenChunks 验证关闭排空按 batchSize 分块让出：
// 一个关闭中且有大 backlog 的 client 不能独占基础 worker，其他 client 可优先获得写入。
func TestWriterPoolClosedDrainYieldsBetweenChunks(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 2
	srv.config.WriterPoolOverflowWorkers = 0
	srv.config.MaxTotalQueuedBytes = 1 << 20

	log := &wpOrderLog{}
	gateA := &wpOrderedConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		tag:                "A",
		log:                log,
		blockFirst:         true,
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseA := wpLifecycleRelease(gateA.release)
	t.Cleanup(releaseA)
	a, _ := writerPoolNewClientWithNetConn(t, srv, 1, gateA)
	if !srv.clients.Insert(a.ID, a) {
		t.Fatal("register client A failed")
	}
	const total = 9
	payload := []byte("closed-drain-chunk-payload")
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
	bConn := &wpOrderedConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		tag:                "B",
		log:                log,
	}
	b, _ := writerPoolNewClientWithNetConn(t, srv, 2, bConn)
	if err := b.enqueue(websocket.BinaryMessage, []byte("b-msg"), false); err != nil {
		t.Fatalf("enqueue B failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return srv.Stats().WriterPoolPendingClients >= 1
	}, "B token not pending behind blocked A")

	closeDone := make(chan error, 1)
	go func() { closeDone <- a.Close() }()
	select {
	case <-a.closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("A Close did not signal closedCh")
	}
	releaseA()

	waitForCondition(t, 3*time.Second, func() bool {
		return bConn.writes.Load() == 1
	}, "B starved behind closing A backlog")
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("A Close failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("A Close did not finish draining")
	}
	writerPoolWaitWriterDone(t, a, 2*time.Second)

	if got := gateA.writes.Load(); got != total {
		t.Fatalf("A drained writes = %d, want %d", got, total)
	}
	events := log.snapshot()
	seenB := -1
	aBeforeB := 0
	for i, e := range events {
		if e == "B" {
			seenB = i
			break
		}
		if e == "A" {
			aBeforeB++
		}
	}
	if seenB < 0 {
		t.Fatalf("B write missing from order log: %v", events)
	}
	if aBeforeB < 1 || aBeforeB > 2 {
		t.Fatalf("A writes before B = %d, want bounded <= batchSize 2 (events=%v)", aBeforeB, events)
	}
	if got := writerPoolState(a.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("A state after Close = %d, want terminal", got)
	}
	a.signalWriterDone()
	if a.sendCh.Len() != 0 || !a.sendCh.Closed() {
		t.Fatalf("A queue not drained/closed: len=%d closed=%v", a.sendCh.Len(), a.sendCh.Closed())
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
	if stats := srv.Stats(); stats.WriterPoolBatchRequeues < 1 {
		t.Fatalf("closed drain did not count batch requeues: %+v", stats)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("B Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, b, 2*time.Second)
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
}

// TestWriterPoolClosedSlowClientOverflowServesFast 验证关闭中的慢 client 阻塞基础 worker 时，
// overflow watchdog 仍可补 worker 服务快 client，解除后关闭排空在截止时间内收敛。
func TestWriterPoolClosedSlowClientOverflowServesFast(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 2
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	gateA := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseA := wpLifecycleRelease(gateA.release)
	t.Cleanup(releaseA)
	a, _ := writerPoolNewClientWithNetConn(t, srv, 1, gateA)
	const total = 8
	if err := a.enqueue(websocket.BinaryMessage, []byte("slow-first"), false); err != nil {
		t.Fatalf("enqueue slow first failed: %v", err)
	}
	select {
	case <-gateA.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow closing write did not start")
	}
	for i := 1; i < total; i++ {
		if err := a.enqueue(websocket.BinaryMessage, []byte("slow-backlog"), false); err != nil {
			t.Fatalf("enqueue slow backlog %d failed: %v", i, err)
		}
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- a.Close() }()
	select {
	case <-a.closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("A Close did not signal closedCh")
	}

	fast, fastSink, _ := writerPoolNewSinkClient(t, srv, 2)
	if err := fast.enqueue(websocket.BinaryMessage, []byte("fast-msg"), false); err != nil {
		t.Fatalf("enqueue fast failed: %v", err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return fastSink.writes.Load() == 1
	}, "overflow worker did not serve fast client while closing client blocked base worker")
	if got := gateA.writes.Load(); got != 0 {
		t.Fatalf("closing slow client finished unexpectedly while still gated: writes=%d", got)
	}

	releaseA()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("A Close failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("A Close did not finish after unblocking")
	}
	writerPoolWaitWriterDone(t, a, 2*time.Second)
	if got := gateA.writes.Load(); got != total {
		t.Fatalf("A drained writes = %d, want %d", got, total)
	}
	if used := a.localBudget.Used(); used != 0 {
		t.Fatalf("A local queued bytes leaked: %d", used)
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked: %d", used)
	}
	if err := fast.Close(); err != nil {
		t.Fatalf("fast Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, fast, 2*time.Second)
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
}
