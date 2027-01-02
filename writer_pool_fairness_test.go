package ws

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestWriterPoolFairnessSlowFastCohortAndQueueWait 验证多 slow/fast 客户端场景下：
// 慢客户端占满基础 worker 时，fast cohort 由溢出 worker 持续服务且不被饿死、
// 各客户端保持严格 FIFO 且无重复写；队列等待与快/慢写 cohort 计数可观测；
// 释放慢写后全部排空，预算归零且池可干净停止。
func TestWriterPoolFairnessSlowFastCohortAndQueueWait(t *testing.T) {
	srv := writerPoolTestServer(t, true, 2)
	srv.config.WriterPoolBatchSize = 4
	srv.config.WriterPoolOverflowWorkers = 2
	srv.config.MaxTotalQueuedBytes = 1 << 20

	const slowClients = 2
	slowConn := make([]*wpGateConn, slowClients)
	slowReleaseOnce := make([]sync.Once, slowClients)
	slowRelease := make([]func(), slowClients)
	slow := make([]*Client, slowClients)
	for i := 0; i < slowClients; i++ {
		gate := &wpGateConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			started:            make(chan struct{}),
			release:            make(chan struct{}),
		}
		idx := i
		slowRelease[i] = func() { slowReleaseOnce[idx].Do(func() { close(gate.release) }) }
		t.Cleanup(slowRelease[i])
		c, _ := writerPoolNewClientWithNetConn(t, srv, int64(1+i), gate)
		if err := c.enqueue(websocket.BinaryMessage, []byte("slow-first"), false); err != nil {
			t.Fatalf("enqueue slow %d first failed: %v", i, err)
		}
		slowConn[i] = gate
		slow[i] = c
	}
	for i := range slowConn {
		select {
		case <-slowConn[i].started:
		case <-time.After(2 * time.Second):
			t.Fatalf("slow client %d did not occupy base worker", i)
		}
	}
	for i := range slow {
		for j := 0; j < 3; j++ {
			if err := slow[i].enqueue(websocket.BinaryMessage, []byte("slow-backlog"), false); err != nil {
				t.Fatalf("enqueue slow %d backlog %d failed: %v", i, j, err)
			}
		}
	}

	const (
		fastClients = 3
		perClient   = 4
	)
	log := &wpSlowPayloadLog{}
	type fastFixture struct {
		c    *Client
		conn *wpSlowPayloadConn
	}
	fast := make([]fastFixture, 0, fastClients)
	for i := 0; i < fastClients; i++ {
		tag := fmt.Sprintf("F%d", i)
		conn := &wpSlowPayloadConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			tag:                tag,
			log:                log,
		}
		c, _ := writerPoolNewClientWithNetConn(t, srv, int64(10+i), conn)
		for j := 0; j < perClient; j++ {
			payload := []byte(fmt.Sprintf("%s-%03d", tag, j))
			if err := c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
				t.Fatalf("enqueue fast %s[%d] failed: %v", tag, j, err)
			}
		}
		fast = append(fast, fastFixture{c: c, conn: conn})
	}

	// no fixed sleep: 溢出 worker 在软时间片后由 watchdog 启动，fast cohort 必须全部完成。
	waitForCondition(t, 3*time.Second, func() bool {
		for i := range fast {
			if fast[i].conn.writes.Load() != perClient {
				return false
			}
		}
		return true
	}, "fast cohort was starved behind blocked slow clients")
	for i := range slowConn {
		if got := slowConn[i].writes.Load(); got != 0 {
			t.Fatalf("slow client %d progressed while blocked: writes=%d", i, got)
		}
	}

	// 每个 fast client 严格 FIFO、无重复/丢失消息。
	events := log.snapshot()
	next := map[string]int{}
	for _, ev := range events {
		parts := strings.SplitN(ev, ":", 2)
		if len(parts) != 2 {
			t.Fatalf("malformed payload event %q", ev)
		}
		tag, payload := parts[0], parts[1]
		want := fmt.Sprintf("%s-%03d", tag, next[tag])
		if payload != want {
			t.Fatalf("fast client %s FIFO violation: got %q want %q (events=%v)", tag, payload, want, events)
		}
		next[tag]++
	}
	for i := 0; i < fastClients; i++ {
		tag := fmt.Sprintf("F%d", i)
		if next[tag] != perClient {
			t.Fatalf("fast client %s wrote %d messages, want %d", tag, next[tag], perClient)
		}
	}

	pool := wpLifecyclePool(t, srv)
	if pool.waitNanos.Load() == 0 {
		t.Fatal("queue wait was not recorded for queued fast tokens")
	}
	if got := pool.fastWriters.Load(); got < fastClients*perClient {
		t.Fatalf("fastWriters = %d, want >= %d", got, fastClients*perClient)
	}

	for i := range slowRelease {
		slowRelease[i]()
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for i := range slowConn {
			if slowConn[i].writes.Load() != 4 {
				return false
			}
		}
		return srv.Stats().WriterPoolPendingClients == 0 && pool.overflowWorkers.Load() == 0
	}, "slow/fast cohorts did not drain after slow release")
	waitForCondition(t, 2*time.Second, func() bool {
		snap := pool.snapshot()
		return snap.slowWriters >= slowClients && snap.slowWriteNanos > 0
	}, "slow write cohort metrics did not record blocked writes")
	snap := pool.snapshot()
	if snap.fastWriters+snap.slowWriters != snap.writes {
		t.Fatalf("cohort write counts do not sum to writes: fast=%d slow=%d writes=%d",
			snap.fastWriters, snap.slowWriters, snap.writes)
	}
	if snap.fastWriteNanos+snap.slowWriteNanos != snap.writeNanos {
		t.Fatalf("cohort write nanos do not sum to total: fast=%d slow=%d total=%d",
			snap.fastWriteNanos, snap.slowWriteNanos, snap.writeNanos)
	}

	allClients := append(append([]*Client(nil), slow...), func() []*Client {
		out := make([]*Client, 0, len(fast))
		for i := range fast {
			out = append(out, fast[i].c)
		}
		return out
	}()...)
	for _, c := range allClients {
		if err := c.Close(); err != nil {
			t.Fatalf("Close client %d failed: %v", c.ID, err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
		if used := c.localBudget.Used(); used != 0 {
			t.Fatalf("client %d local budget leaked: %d", c.ID, used)
		}
		if anomalies := c.localBudget.Anomalies(); anomalies != 0 {
			t.Fatalf("client %d local budget anomalies = %d", c.ID, anomalies)
		}
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked: %d", used)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool did not stop cleanly: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
	st := srv.Stats()
	if st.WriterPoolBusyWorkers != 0 || st.WriterPoolPendingClients != 0 ||
		st.WriterPoolActiveClients != 0 || st.WriterPoolOverflowWorkers != 0 ||
		st.GlobalQueuedBytes != 0 {
		t.Fatalf("post-stop writer pool stats not quiescent: %+v", st)
	}
}

// TestWriterPoolFairnessForceCloseTimeoutWithOverflow 验证慢写阻塞期间 fast 队列由
// 溢出 worker 服务；排空截止超时触发强关后阻塞写返回错误、异步清理收敛、剩余队列
// 不再尝试写且预算归零，溢出 worker 回收且池停止无泄漏。
func TestWriterPoolFairnessForceCloseTimeoutWithOverflow(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 8
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	blockConn := &wpSlowDrainBlockConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
	}
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, blockConn)
	if !srv.clients.Insert(slow.ID, slow) {
		t.Fatal("register client failed")
	}
	payload := []byte("drain-timeout-payload-000000000000")
	if err := slow.enqueue(websocket.BinaryMessage, payload, false); err != nil {
		t.Fatalf("enqueue blocked message failed: %v", err)
	}
	select {
	case <-blockConn.started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked write did not start")
	}
	const backlog = 4
	for i := 0; i < backlog; i++ {
		if err := slow.enqueue(websocket.BinaryMessage, payload, false); err != nil {
			t.Fatalf("enqueue backlog %d failed: %v", i, err)
		}
	}

	fast, fastSink, _ := writerPoolNewSinkClient(t, srv, 2)
	const fastTotal = 3
	for i := 0; i < fastTotal; i++ {
		if err := fast.enqueue(websocket.BinaryMessage, []byte("fast-msg"), false); err != nil {
			t.Fatalf("enqueue fast %d failed: %v", i, err)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return fastSink.writes.Load() == fastTotal
	}, "overflow worker did not serve fast client while base blocked")

	const drainBudget = 60 * time.Millisecond
	slow.drainDeadline.Store(time.Now().Add(drainBudget).UnixNano())
	slow.waitWriterDrain(time.Unix(0, slow.drainDeadline.Load()))
	if !slow.connForceClosed.Load() {
		t.Fatal("drain timeout did not mark force close")
	}
	select {
	case <-blockConn.closed:
	default:
		t.Fatal("underlying connection was not force closed")
	}
	writerPoolWaitWriterDone(t, slow, 2*time.Second)
	if got := blockConn.dataAttempts.Load(); got != 1 {
		t.Fatalf("data write attempts = %d, want 1", got)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return slow.GetStatus() == CLOSED && srv.Stats().Clients == 0
	}, "async force-close cleanup did not converge")
	if err := slow.Close(); err != nil {
		t.Fatalf("Close after force close failed: %v", err)
	}
	if got := writerPoolState(slow.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("slow writer state = %d, want terminal", got)
	}

	if err := fast.Close(); err != nil {
		t.Fatalf("fast Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, fast, 2*time.Second)

	pool := wpLifecyclePool(t, srv)
	waitForCondition(t, 2*time.Second, func() bool {
		return pool.overflowWorkers.Load() == 0
	}, "overflow worker did not recycle after force close")
	snap := pool.snapshot()
	if snap.fastWriters < fastTotal || snap.fastWriters+snap.slowWriters != snap.writes {
		t.Fatalf("cohort metrics inconsistent after force close: %+v", snap)
	}
	st := srv.Stats()
	if st.WriterPoolDrainTimeouts != 1 || st.WriterPoolForceClosed != 1 {
		t.Fatalf("drain timeout/force close stats = (%d,%d), want (1,1): %+v",
			st.WriterPoolDrainTimeouts, st.WriterPoolForceClosed, st)
	}
	for _, c := range []*Client{slow, fast} {
		if used := c.localBudget.Used(); used != 0 {
			t.Fatalf("client %d local budget leaked: %d", c.ID, used)
		}
		if anomalies := c.localBudget.Anomalies(); anomalies != 0 {
			t.Fatalf("client %d local budget anomalies = %d", c.ID, anomalies)
		}
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked: %d", used)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool did not stop cleanly: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
}

// TestWriterPoolFairnessCohortWriteMetrics 校验快/慢写 cohort 计数与耗时分界：
// 负耗时归零并计 fast，恰好 writerPoolSoftSlice 归 slow，汇总与总量一致。
func TestWriterPoolFairnessCohortWriteMetrics(t *testing.T) {
	s := newWriterPoolScheduler(1)
	fastEdge := writerPoolSoftSlice - time.Nanosecond
	slowEdge := writerPoolSoftSlice
	slowDouble := 2 * writerPoolSoftSlice
	s.recordWrite(-time.Second)
	s.recordWrite(0)
	s.recordWrite(fastEdge)
	s.recordWrite(slowEdge)
	s.recordWrite(slowDouble)

	snap := s.snapshot()
	if snap.writes != 5 || snap.fastWriters != 3 || snap.slowWriters != 2 {
		t.Fatalf("cohort counts = writes:%d fast:%d slow:%d, want 5/3/2",
			snap.writes, snap.fastWriters, snap.slowWriters)
	}
	wantFastNanos := uint64(fastEdge.Nanoseconds())
	wantSlowNanos := uint64((slowEdge + slowDouble).Nanoseconds())
	if snap.fastWriteNanos != wantFastNanos || snap.slowWriteNanos != wantSlowNanos {
		t.Fatalf("cohort nanos = fast:%d slow:%d, want %d/%d",
			snap.fastWriteNanos, snap.slowWriteNanos, wantFastNanos, wantSlowNanos)
	}
	if snap.fastWriteNanos+snap.slowWriteNanos != snap.writeNanos {
		t.Fatalf("cohort nanos sum %d != writeNanos %d",
			snap.fastWriteNanos+snap.slowWriteNanos, snap.writeNanos)
	}
}
