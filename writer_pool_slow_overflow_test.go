package ws

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// wpSlowPayloadLog records decoded client data payloads in write order.
type wpSlowPayloadLog struct {
	mu     sync.Mutex
	events []string
}

func (l *wpSlowPayloadLog) add(tag, payload string) {
	l.mu.Lock()
	l.events = append(l.events, tag+":"+payload)
	l.mu.Unlock()
}

func (l *wpSlowPayloadLog) snapshot() []string {
	l.mu.Lock()
	out := append([]string(nil), l.events...)
	l.mu.Unlock()
	return out
}

// wpSlowDecodeClientBinaryFrame extracts the payload from a single masked
// client-to-server websocket binary frame produced by gorilla/websocket.
func wpSlowDecodeClientBinaryFrame(p []byte) (string, bool) {
	if len(p) < 6 || p[0]&0x0f != 2 || p[1]&0x80 == 0 {
		return "", false
	}
	length := int(p[1] & 0x7f)
	if length >= 126 || len(p) < 6+length {
		return "", false
	}
	mask := p[2:6]
	out := make([]byte, length)
	for i := 0; i < length; i++ {
		out[i] = p[6+i] ^ mask[i%4]
	}
	return string(out), true
}

// wpSlowPayloadConn records ordered data payloads while delegating handshake and
// write accounting to the shared sink conn.
type wpSlowPayloadConn struct {
	*benchWriteSinkConn
	tag string
	log *wpSlowPayloadLog
}

func (c *wpSlowPayloadConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		if payload, ok := wpSlowDecodeClientBinaryFrame(p); ok {
			c.log.add(c.tag, payload)
		}
	}
	return c.benchWriteSinkConn.Write(p)
}

// wpSlowDrainBlockConn blocks the first data write until the underlying conn is
// closed by the force-close path, then returns net.ErrClosed so the pool writer
// converges without any external unblock channel or fixed sleep.
type wpSlowDrainBlockConn struct {
	*benchWriteSinkConn
	once         sync.Once
	started      chan struct{}
	dataAttempts atomic.Int64
}

func (c *wpSlowDrainBlockConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	c.dataAttempts.Add(1)
	c.once.Do(func() { close(c.started) })
	<-c.closed
	return 0, net.ErrClosed
}

// TestWriterPoolSlowOverflowBaseSaturatedPendingBounded 用 1 个慢 client 占满唯一
// 基础 worker，并用受门控的 fast clients 占满有界 overflow 上限，剩余 pending fast
// client 在多个 watchdog 周期内保持排队：断言 overflow 不超过 maxOverflow、fast 进度
// 在慢写释放前推进、释放后 pending 正常排空且池停止后计数收敛。
func TestWriterPoolSlowOverflowBaseSaturatedPendingBounded(t *testing.T) {
	for _, maxOverflow := range []int{1, 2} {
		maxOverflow := maxOverflow
		t.Run(fmt.Sprintf("max_overflow_%d", maxOverflow), func(t *testing.T) {
			srv := writerPoolTestServer(t, true, 1)
			srv.config.WriterPoolBatchSize = 32
			srv.config.WriterPoolOverflowWorkers = maxOverflow
			srv.config.MaxTotalQueuedBytes = 1 << 20

			slowGate := &wpGateConn{
				benchWriteSinkConn: newBenchWriteSinkConn(),
				started:            make(chan struct{}),
				release:            make(chan struct{}),
			}
			releaseSlow := wpLifecycleRelease(slowGate.release)
			t.Cleanup(releaseSlow)
			slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, slowGate)
			const slowTotal = 4
			if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-first"), false); err != nil {
				t.Fatalf("enqueue slow first failed: %v", err)
			}
			select {
			case <-slowGate.started:
			case <-time.After(2 * time.Second):
				t.Fatal("slow write did not block base worker")
			}
			for i := 1; i < slowTotal; i++ {
				if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-backlog"), false); err != nil {
					t.Fatalf("enqueue slow backlog %d failed: %v", i, err)
				}
			}

			heldGates := make([]*wpGateConn, 0, maxOverflow)
			heldClients := make([]*Client, 0, maxOverflow)
			heldReleases := make([]func(), 0, maxOverflow)
			for i := 0; i < maxOverflow; i++ {
				gate := &wpGateConn{
					benchWriteSinkConn: newBenchWriteSinkConn(),
					started:            make(chan struct{}),
					release:            make(chan struct{}),
				}
				release := wpLifecycleRelease(gate.release)
				t.Cleanup(release)
				c, _ := writerPoolNewClientWithNetConn(t, srv, int64(10+i), gate)
				if err := c.enqueue(websocket.BinaryMessage, []byte(fmt.Sprintf("held-%d", i)), false); err != nil {
					t.Fatalf("enqueue held client %d failed: %v", i, err)
				}
				heldGates = append(heldGates, gate)
				heldClients = append(heldClients, c)
				heldReleases = append(heldReleases, release)
			}
			for i := range heldGates {
				select {
				case <-heldGates[i].started:
				case <-time.After(3 * time.Second):
					t.Fatalf("overflow worker %d did not pick held fast client", i)
				}
			}

			// 额外 pending fast client 持续制造溢出压力，即使 overflow 已达上限也不能再多建。
			pendingFast, pendingSink, _ := writerPoolNewSinkClient(t, srv, 100)
			if err := pendingFast.enqueue(websocket.BinaryMessage, []byte("pending-fast"), false); err != nil {
				t.Fatalf("enqueue pending fast failed: %v", err)
			}
			pool := wpLifecyclePool(t, srv)
			waitForCondition(t, 3*time.Second, func() bool {
				st := srv.Stats()
				return pool.overflowWorkers.Load() == int64(maxOverflow) &&
					st.WriterPoolOverflowWorkers == maxOverflow &&
					st.WriterPoolPendingClients >= 1
			}, "overflow workers did not reach configured bound with pending fast client")
			time.Sleep(3*writerPoolWatchdogPeriod + 20*time.Millisecond)
			if got := pool.overflowWorkers.Load(); got != int64(maxOverflow) {
				t.Fatalf("overflow workers grew past maxOverflow=%d: got %d", maxOverflow, got)
			}
			if got := srv.Stats().WriterPoolOverflowWorkers; got != maxOverflow {
				t.Fatalf("WriterPoolOverflowWorkers = %d, want %d", got, maxOverflow)
			}
			if got := pendingSink.writes.Load(); got != 0 {
				t.Fatalf("pending fast client served while overflow cap saturated: writes=%d", got)
			}

			for i := range heldReleases {
				heldReleases[i]()
			}
			waitForCondition(t, 3*time.Second, func() bool {
				for i := range heldGates {
					if heldGates[i].writes.Load() != 1 {
						return false
					}
				}
				return pendingSink.writes.Load() == 1 &&
					srv.Stats().WriterPoolPendingClients == 0 &&
					pool.overflowWorkers.Load() == 0
			}, "held/pending fast clients did not drain after overflow release")

			// 慢 client 仍被门控时 fast 已全部完成；释放后慢 backlog 必须排空。
			if got := slowGate.writes.Load(); got != 0 {
				t.Fatalf("slow writes completed while still gated: %d", got)
			}
			releaseSlow()
			waitForCondition(t, 3*time.Second, func() bool {
				return slowGate.writes.Load() == slowTotal &&
					srv.Stats().WriterPoolPendingClients == 0
			}, "slow backlog did not drain after release")

			allClients := append([]*Client{slow, pendingFast}, heldClients...)
			for _, c := range allClients {
				if err := c.Close(); err != nil {
					t.Fatalf("Close client %d failed: %v", c.ID, err)
				}
				writerPoolWaitWriterDone(t, c, 2*time.Second)
			}
			if used := srv.GlobalQueuedBytes(); used != 0 {
				t.Fatalf("global queued bytes leaked before stop: %d", used)
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := srv.stopWriterPool(stopCtx); err != nil {
				t.Fatalf("stopWriterPool failed: %v", err)
			}
			if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
				t.Fatalf("writer pool did not stop cleanly: stopped=%v overflow=%d",
					pool.isStopped(), pool.overflowWorkers.Load())
			}
			st := srv.Stats()
			if st.WriterPoolBusyWorkers != 0 || st.WriterPoolPendingClients != 0 ||
				st.WriterPoolActiveClients != 0 || st.WriterPoolOverflowWorkers != 0 ||
				st.GlobalQueuedBytes != 0 {
				t.Fatalf("post-stop writer pool stats not quiescent: %+v", st)
			}
		})
	}
}

// TestWriterPoolSlowOverflowForceCloseDrainTimeout 覆盖写阻塞超出排空截止时间后的强关路径：
// 为避免 Close 内部固定 1s 的 clientDrainTimeout 拖慢测试，这里用同一 drainDeadline 原子
// 与 waitWriterDrain 以短截止触发真实强关/关连接与统计累计；连接被关闭后阻塞写返回错误，
// 由 triggerAsyncClose 完成真实 Close 清理并释放剩余队列预算。
func TestWriterPoolSlowOverflowForceCloseDrainTimeout(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 8
	srv.config.WriterPoolOverflowWorkers = 0
	srv.config.MaxTotalQueuedBytes = 1 << 20

	blockConn := &wpSlowDrainBlockConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
	}
	c, _ := writerPoolNewClientWithNetConn(t, srv, 1, blockConn)
	if !srv.clients.Insert(c.ID, c) {
		t.Fatal("register client failed")
	}
	payload := []byte("drain-timeout-payload-000000000000")
	if err := c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
		t.Fatalf("enqueue blocked message failed: %v", err)
	}
	select {
	case <-blockConn.started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked write did not start")
	}
	const backlog = 5
	for i := 0; i < backlog; i++ {
		if err := c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
			t.Fatalf("enqueue backlog %d failed: %v", i, err)
		}
	}
	if used := c.localBudget.Used(); used <= 0 {
		t.Fatalf("expected local queued bytes before force close, got %d", used)
	}
	if used := srv.GlobalQueuedBytes(); used <= 0 {
		t.Fatalf("expected global queued bytes before force close, got %d", used)
	}
	if got := c.sendCh.Len(); got != backlog {
		t.Fatalf("queued backlog len = %d, want %d", got, backlog)
	}

	const drainBudget = 60 * time.Millisecond
	c.drainDeadline.Store(time.Now().Add(drainBudget).UnixNano())
	start := time.Now()
	c.waitWriterDrain(time.Unix(0, c.drainDeadline.Load()))
	elapsed := time.Since(start)
	if elapsed < drainBudget/2 {
		t.Fatalf("waitWriterDrain returned too early: %v", elapsed)
	}
	if elapsed >= 800*time.Millisecond {
		t.Fatalf("waitWriterDrain did not use short drain deadline: %v", elapsed)
	}
	if !c.connForceClosed.Load() {
		t.Fatal("connForceClosed flag not set by drain timeout force close")
	}
	select {
	case <-blockConn.closed:
	default:
		t.Fatal("underlying connection was not force closed")
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
	if got := blockConn.dataAttempts.Load(); got != 1 {
		t.Fatalf("data write attempts = %d, want 1 (remaining backlog must not be attempted)", got)
	}

	// 阻塞写因强关连接返回错误后触发真实异步 Close；等待完整清理收敛。
	waitForCondition(t, 2*time.Second, func() bool {
		return c.GetStatus() == CLOSED && srv.Stats().Clients == 0
	}, "async force-close cleanup did not converge")
	if err := c.Close(); err != nil {
		t.Fatalf("Close after force close failed: %v", err)
	}
	// writerDone 已关闭且重复 signalWriterDone 幂等（不得二次 close panic）。
	select {
	case <-c.writerDone:
	default:
		t.Fatal("writerDone not closed after force close cleanup")
	}
	c.signalWriterDone()
	if got := writerPoolState(c.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("writer pool state after force close = %d, want terminal", got)
	}

	st := srv.Stats()
	if st.WriterPoolDrainTimeouts != 1 || st.WriterPoolForceClosed != 1 {
		t.Fatalf("drain timeout/force close stats = (%d,%d), want (1,1): %+v",
			st.WriterPoolDrainTimeouts, st.WriterPoolForceClosed, st)
	}
	if used := c.localBudget.Used(); used != 0 {
		t.Fatalf("local queued bytes leaked after force close: %d", used)
	}
	if anomalies := c.localBudget.Anomalies(); anomalies != 0 {
		t.Fatalf("local budget anomalies = %d, want 0", anomalies)
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked after force close: %d", used)
	}
	if c.sendCh.Len() != 0 || !c.sendCh.Closed() {
		t.Fatalf("send queue not closed/drained: len=%d closed=%v", c.sendCh.Len(), c.sendCh.Closed())
	}
	c.inFlightMu.Lock()
	busy := c.inFlightBusy
	c.inFlightMu.Unlock()
	if busy {
		t.Fatal("in-flight budget should be settled after force close")
	}
	if st.Clients != 0 || st.GlobalQueuedBytes != 0 {
		t.Fatalf("client/global stats after force close cleanup: %+v", st)
	}

	pool := wpLifecyclePool(t, srv)
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("writer pool did not stop cleanly: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
}

// TestWriterPoolSlowOverflowIsolationFastFIFO 验证慢 client 阻塞唯一基础 worker 时，
// fast cohort 仍由 overflow worker 服务且各自消息保持严格 FIFO 顺序；释放慢 client 并
// 关闭全部连接后，本地/全局预算归零、pool 干净停止。
func TestWriterPoolSlowOverflowIsolationFastFIFO(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 1
	srv.config.MaxTotalQueuedBytes = 1 << 20

	slowGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseSlow := wpLifecycleRelease(slowGate.release)
	t.Cleanup(releaseSlow)
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, slowGate)
	const slowTotal = 5
	if err := slow.enqueue(websocket.BinaryMessage, []byte("slow-000"), false); err != nil {
		t.Fatalf("enqueue slow first failed: %v", err)
	}
	select {
	case <-slowGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow write did not block base worker")
	}
	for i := 1; i < slowTotal; i++ {
		if err := slow.enqueue(websocket.BinaryMessage, []byte(fmt.Sprintf("slow-%03d", i)), false); err != nil {
			t.Fatalf("enqueue slow %d failed: %v", i, err)
		}
	}

	log := &wpSlowPayloadLog{}
	const (
		fastClients = 2
		perClient   = 8
	)
	type fastFixture struct {
		c    *Client
		conn *wpSlowPayloadConn
	}
	fast := make([]fastFixture, 0, fastClients)
	for i := 0; i < fastClients; i++ {
		tag := string(rune('A' + i))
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

	waitForCondition(t, 3*time.Second, func() bool {
		for i := range fast {
			if fast[i].conn.writes.Load() != perClient {
				return false
			}
		}
		return true
	}, "fast cohort did not complete while slow client still blocked")
	if got := slowGate.writes.Load(); got != 0 {
		t.Fatalf("slow client made progress before release: writes=%d", got)
	}

	events := log.snapshot()
	next := map[string]int{}
	for _, ev := range events {
		parts := strings.SplitN(ev, ":", 2)
		if len(parts) != 2 {
			t.Fatalf("malformed payload log event %q", ev)
		}
		tag, payload := parts[0], parts[1]
		want := fmt.Sprintf("%s-%03d", tag, next[tag])
		if payload != want {
			t.Fatalf("fast client %s FIFO violation: got %q want %q (events=%v)", tag, payload, want, events)
		}
		next[tag]++
	}
	for i := 0; i < fastClients; i++ {
		tag := string(rune('A' + i))
		if next[tag] != perClient {
			t.Fatalf("fast client %s wrote %d messages, want %d (events=%v)", tag, next[tag], perClient, events)
		}
	}

	releaseSlow()
	waitForCondition(t, 3*time.Second, func() bool {
		return slowGate.writes.Load() == slowTotal && srv.Stats().WriterPoolPendingClients == 0
	}, "slow backlog did not drain after release")

	allClients := []*Client{slow}
	for i := range fast {
		allClients = append(allClients, fast[i].c)
	}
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
	if st := srv.Stats(); st.Clients != 0 || st.GlobalQueuedBytes != 0 {
		t.Fatalf("client/global stats not zero after close: %+v", st)
	}

	pool := wpLifecyclePool(t, srv)
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("writer pool did not stop cleanly: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
	stats := srv.Stats()
	if stats.WriterPoolBusyWorkers != 0 || stats.WriterPoolPendingClients != 0 ||
		stats.WriterPoolActiveClients != 0 || stats.WriterPoolOverflowWorkers != 0 ||
		stats.GlobalQueuedBytes != 0 {
		t.Fatalf("post-stop writer pool stats not quiescent: %+v", stats)
	}
}
