//go:build ws_faultinject

package ws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/jiaqinglv/wsx/internal/goleakutil"
	"go.uber.org/goleak"
)

// p0ssf 前缀用于 Server/Stop 生命周期故障注入测试，避免与其它测试命名冲突。

var errP0SSFTimeout = errors.New("p0ssf helper timeout")

func p0ssfWaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("p0ssf: timeout waiting for %s", what)
	}
}

func p0ssfWaitCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("p0ssf: condition not met: %s", what)
		}
		runtime.Gosched()
	}
}

func p0ssfStopWithTimeout(srv *Server, timeout time.Duration) (error, time.Duration) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := srv.Stop(ctx)
	return err, time.Since(start)
}

func p0ssfStopFromGoroutine(srv *Server, ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- srv.Stop(ctx) }()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		return errP0SSFTimeout
	}
}

func p0ssfNewSinkClient(t *testing.T, srv *Server, id int64, disableWriter bool) (*Client, *benchWriteSinkConn, *websocket.Conn) {
	t.Helper()
	sink := newBenchWriteSinkConn()
	wsConn, _, err := websocket.NewClient(sink, &url.URL{Scheme: "ws", Host: "p0ssf.local", Path: "/"}, nil, 0, 0)
	if err != nil {
		t.Fatalf("p0ssf websocket client handshake: %v", err)
	}
	c := NewWebSocketClient(id, fmt.Sprintf("p0ssf-%d", id), "/", PC_WEB, wsConn, srv)
	c.OnError = func(EventError, error) {}
	setRootClientProtocol(c, "v1", false)
	if disableWriter {
		c.sendOnce.Do(func() {})
	}
	t.Cleanup(func() {
		_ = wsConn.Close()
		_ = sink.Close()
	})
	return c, sink, wsConn
}

// p0ssfTrackedConn 在真实 websocket 写路径上观测数据帧写入、短写故障与关闭后写入。
type p0ssfTrackedConn struct {
	*benchWriteSinkConn
	closed          atomic.Bool
	dataWrites      atomic.Int64
	postCloseWrites atomic.Int64
	shortFirst      atomic.Bool
}

func (c *p0ssfTrackedConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	if c.closed.Load() {
		c.postCloseWrites.Add(1)
		return 0, net.ErrClosed
	}
	c.dataWrites.Add(1)
	if c.shortFirst.CompareAndSwap(true, false) {
		return len(p) / 2, io.ErrShortWrite
	}
	return c.benchWriteSinkConn.Write(p)
}

func (c *p0ssfTrackedConn) Close() error {
	c.closed.Store(true)
	return c.benchWriteSinkConn.Close()
}

// p0ssfGateConn 在首个数据帧写处阻塞，直到 release 关闭；Close 不会主动解除阻塞，
// 用于模拟卡死 writer，验证 Stop 的 ctx 有界返回与释放后的重试收敛。
type p0ssfGateConn struct {
	*benchWriteSinkConn
	closed          atomic.Bool
	dataWrites      atomic.Int64
	postCloseWrites atomic.Int64
	startOnce       sync.Once
	started         chan struct{}
	release         chan struct{}
	releaseOnce     sync.Once
}

func newP0SSFGateConn() *p0ssfGateConn {
	return &p0ssfGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
}

func (c *p0ssfGateConn) releaseWrite() {
	c.releaseOnce.Do(func() { close(c.release) })
}

func (c *p0ssfGateConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	if c.closed.Load() {
		c.postCloseWrites.Add(1)
		return 0, net.ErrClosed
	}
	c.dataWrites.Add(1)
	c.startOnce.Do(func() { close(c.started) })
	<-c.release
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	return len(p), nil
}

func (c *p0ssfGateConn) Close() error {
	c.closed.Store(true)
	return c.benchWriteSinkConn.Close()
}

func p0ssfOpenFDCount() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}

// TestP0ServerStopFaultMultiClientCloseNoPostCloseFrames 覆盖多客户端 Stop：
// 短写触发连接关闭、OnClosed 业务错误聚合、空间清理、预算归还与关闭后无数据帧写出。
func TestP0ServerStopFaultMultiClientCloseNoPostCloseFrames(t *testing.T) {
	srv := covManualServer()
	srv.config.SendQueueSize = 8
	srv.config.MaxQueuedBytes = 64 * 1024
	srv.config.MaxTotalQueuedBytes = 1 << 20

	sp, err := NewSpace("p0ssf-multi-room", nil)
	if err != nil {
		t.Fatalf("NewSpace: %v", err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatalf("JoinSpace: %v", err)
	}

	errA := errors.New("p0ssf onclosed client A")
	errB := errors.New("p0ssf onclosed client B")
	var onClosedA, onClosedB, onClosedC atomic.Int32
	srv.OnClosed = func(c *Client) error {
		switch c.ID {
		case 101:
			onClosedA.Add(1)
			return errA
		case 102:
			onClosedB.Add(1)
			return errB
		case 103:
			onClosedC.Add(1)
		}
		return nil
	}

	newTracked := func(id int64, short bool) (*Client, *p0ssfTrackedConn) {
		conn := &p0ssfTrackedConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		conn.shortFirst.Store(short)
		wsConn, _, err := websocket.NewClient(conn, &url.URL{Scheme: "ws", Host: "p0ssf.local", Path: "/"}, nil, 0, 0)
		if err != nil {
			t.Fatalf("websocket handshake id=%d: %v", id, err)
		}
		c := NewWebSocketClient(id, fmt.Sprintf("p0ssf-%d", id), "/", PC_WEB, wsConn, srv)
		c.OnError = func(EventError, error) {}
		setRootClientProtocol(c, "v1", false)
		srv.clients.Insert(c.ID, c)
		if err := sp.Join(c); err != nil {
			t.Fatalf("join space id=%d: %v", id, err)
		}
		t.Cleanup(func() {
			_ = wsConn.Close()
			_ = conn.Close()
		})
		return c, conn
	}

	c1, conn1 := newTracked(101, false)
	c2, conn2 := newTracked(102, false)
	c3, conn3 := newTracked(103, true)

	shortPayload := []byte("p0ssf-short-write")
	if err := c3.SendBytes(&shortPayload); err != nil {
		t.Fatalf("short client SendBytes: %v", err)
	}
	select {
	case <-c3.closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("short-write client did not converge close")
	}
	if onClosedC.Load() != 1 {
		t.Fatalf("short-write OnClosed calls=%d, want 1", onClosedC.Load())
	}
	if conn3.dataWrites.Load() != 1 {
		t.Fatalf("short-write conn data writes=%d, want 1", conn3.dataWrites.Load())
	}

	// 预置正常数据帧，确保 Stop 关闭时存在真实写路径与队列预算。
	for _, item := range []struct {
		c    *Client
		conn *p0ssfTrackedConn
		msg  string
	}{
		{c1, conn1, "p0ssf-before-stop-1"},
		{c2, conn2, "p0ssf-before-stop-2"},
	} {
		payload := []byte(item.msg)
		if err := item.c.SendBytes(&payload); err != nil {
			t.Fatalf("SendBytes id=%d: %v", item.c.ID, err)
		}
		p0ssfWaitCondition(t, fmt.Sprintf("client %d first data write", item.c.ID), func() bool {
			return item.conn.dataWrites.Load() >= 1
		})
	}

	stopErr, elapsed := p0ssfStopWithTimeout(srv, 5*time.Second)
	if stopErr == nil || !errors.Is(stopErr, errA) || !errors.Is(stopErr, errB) {
		t.Fatalf("Stop err=%v, want joined errA+errB", stopErr)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("Stop not bounded: elapsed=%v", elapsed)
	}
	if onClosedA.Load() != 1 || onClosedB.Load() != 1 || onClosedC.Load() != 1 {
		t.Fatalf("OnClosed calls A=%d B=%d C=%d, want 1/1/1", onClosedA.Load(), onClosedB.Load(), onClosedC.Load())
	}

	st := srv.Stats()
	if st.State != serverStateStopped || st.StopAttempts != 1 || st.Clients != 0 || st.Spaces != 0 ||
		st.ClosingClients != 0 || st.StopRemainingClients != 0 {
		t.Fatalf("unexpected stats after Stop: %+v", st)
	}
	for _, c := range []*Client{c1, c2, c3} {
		if c.GetStatus() != CLOSED {
			t.Fatalf("client %d status=%v, want CLOSED", c.ID, c.GetStatus())
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatalf("client %d closeDone not closed", c.ID)
		}
		if used := c.localBudget.Used(); used != 0 {
			t.Fatalf("client %d local budget used=%d", c.ID, used)
		}
		if n := testSendLen(c); n != 0 {
			t.Fatalf("client %d queue len=%d, want 0", c.ID, n)
		}
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global queued bytes after Stop=%d, want 0", got)
	}
	if !sp.isDeleted() {
		t.Fatal("space not marked deleted after Stop")
	}

	for _, conn := range []*p0ssfTrackedConn{conn1, conn2, conn3} {
		if got := conn.postCloseWrites.Load(); got != 0 {
			t.Fatalf("data writes after connection close=%d, want 0", got)
		}
	}
	snapWrites := []int64{conn1.dataWrites.Load(), conn2.dataWrites.Load(), conn3.dataWrites.Load()}

	post := []byte("p0ssf-post-stop-frame")
	if err := c1.SendBytes(&post); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("post-stop client SendBytes err=%v, want ErrClientClosed", err)
	}
	if errs := sp.SendAllBytes(0, &post); len(errs) == 0 || !errors.Is(errs[len(errs)-1], ErrSpaceDeleted) {
		t.Fatalf("post-stop space broadcast errs=%v, want ErrSpaceDeleted", errs)
	}
	if errs := srv.SendAllSpace("p0ssf-multi-room", 100, map[string]string{"k": "v"}); len(errs) == 0 || !errors.Is(errs[0], ErrServerClosed) {
		t.Fatalf("post-stop SendAllSpace errs=%v, want ErrServerClosed", errs)
	}
	for i, conn := range []*p0ssfTrackedConn{conn1, conn2, conn3} {
		if got := conn.dataWrites.Load(); got != snapWrites[i] {
			t.Fatalf("conn %d wrote after Stop: before=%d after=%d", i, snapWrites[i], got)
		}
		if got := conn.postCloseWrites.Load(); got != 0 {
			t.Fatalf("conn %d post-close writes=%d, want 0", i, got)
		}
	}
}

// TestP0ServerStopFaultBlockedWriteTimeoutRetry 覆盖阻塞写导致 Stop 超时、有界返回、
// 释放后重试收敛，以及 writer_pool pendingClients 在超时重试后清零与错误聚合。
func TestP0ServerStopFaultBlockedWriteTimeoutRetry(t *testing.T) {
	t.Run("legacy_blocked_write_ctx_timeout_retry", func(t *testing.T) {
		srv := writerPoolTestServer(t, false, 0)
		gate := newP0SSFGateConn()
		t.Cleanup(gate.releaseWrite)
		c, _ := writerPoolNewClientWithNetConn(t, srv, 201, gate)
		c.OnError = func(EventError, error) {}
		setRootClientProtocol(c, "v1", false)
		srv.clients.Insert(c.ID, c)

		payload := []byte("p0ssf-blocked-write")
		if err := c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		p0ssfWaitSignal(t, gate.started, "blocked write start")

		stopErr, elapsed := p0ssfStopWithTimeout(srv, 150*time.Millisecond)
		if !errors.Is(stopErr, context.DeadlineExceeded) {
			t.Fatalf("first Stop err=%v, want context.DeadlineExceeded", stopErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("bounded Stop took too long: %v", elapsed)
		}
		st := srv.Stats()
		if st.State != serverStateStopping || st.StopAttempts != 1 || st.StopLastErrorStage != "closeClients" {
			t.Fatalf("stats after timed-out Stop: %+v", st)
		}

		gate.releaseWrite()
		select {
		case <-c.closeDone:
		case <-time.After(3 * time.Second):
			t.Fatal("client close did not converge after releasing blocked write")
		}
		select {
		case <-c.writerDone:
		case <-time.After(3 * time.Second):
			t.Fatal("client writerDone did not converge after releasing blocked write")
		}

		retryErr, retryElapsed := p0ssfStopWithTimeout(srv, 3*time.Second)
		if retryErr != nil {
			t.Fatalf("retry Stop err=%v", retryErr)
		}
		if retryElapsed > 2*time.Second {
			t.Fatalf("retry Stop took too long: %v", retryElapsed)
		}
		st = srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" ||
			st.Clients != 0 || st.Spaces != 0 || st.ClosingClients != 0 || st.StopRemainingClients != 0 {
			t.Fatalf("stats after retry Stop: %+v", st)
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("global queued bytes after retry=%d, want 0", got)
		}
		if got := c.localBudget.Used(); got != 0 {
			t.Fatalf("client local budget after retry=%d, want 0", got)
		}
		if got := gate.postCloseWrites.Load(); got != 0 {
			t.Fatalf("post-close writes=%d, want 0", got)
		}
	})

	t.Run("writer_pool_pending_clients_retry", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		srv.config.WriterPoolOverflowWorkers = 0
		srv.config.WriterPoolBatchSize = 1

		bizErr := errors.New("p0ssf pending client close error")
		var onClosedB atomic.Int32
		srv.OnClosed = func(c *Client) error {
			if c.ID == 202 {
				onClosedB.Add(1)
				return bizErr
			}
			return nil
		}

		gateA := newP0SSFGateConn()
		t.Cleanup(gateA.releaseWrite)
		a, _ := writerPoolNewClientWithNetConn(t, srv, 201, gateA)
		a.OnError = func(EventError, error) {}
		setRootClientProtocol(a, "v1", false)
		srv.clients.Insert(a.ID, a)
		payloadA := []byte("p0ssf-pool-blocked")
		if err := a.enqueue(websocket.BinaryMessage, payloadA, false); err != nil {
			t.Fatalf("enqueue A: %v", err)
		}
		p0ssfWaitSignal(t, gateA.started, "writer pool blocked write start")

		b, sinkB, _ := p0ssfNewSinkClient(t, srv, 202, false)
		if err := b.enqueue(websocket.BinaryMessage, []byte("p0ssf-pool-pending"), false); err != nil {
			t.Fatalf("enqueue B: %v", err)
		}
		srv.clients.Insert(b.ID, b)
		p0ssfWaitCondition(t, "writer pool pending client visible", func() bool {
			return srv.Stats().WriterPoolPendingClients >= 1
		})

		stopErr, elapsed := p0ssfStopWithTimeout(srv, 150*time.Millisecond)
		if !errors.Is(stopErr, context.DeadlineExceeded) {
			t.Fatalf("first Stop err=%v, want context.DeadlineExceeded", stopErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("bounded Stop took too long: %v", elapsed)
		}
		if st := srv.Stats(); st.State != serverStateStopping || st.StopAttempts != 1 || st.StopLastErrorStage != "closeClients" {
			t.Fatalf("stats after timed-out pool Stop: %+v", st)
		}

		gateA.releaseWrite()
		for _, c := range []*Client{a, b} {
			select {
			case <-c.closeDone:
			case <-time.After(3 * time.Second):
				t.Fatalf("client %d closeDone did not converge", c.ID)
			}
		}
		if onClosedB.Load() != 1 {
			t.Fatalf("OnClosed B calls=%d, want 1", onClosedB.Load())
		}

		retryErr, retryElapsed := p0ssfStopWithTimeout(srv, 3*time.Second)
		if !errors.Is(retryErr, bizErr) {
			t.Fatalf("retry Stop err=%v, want aggregated %v", retryErr, bizErr)
		}
		if retryElapsed > 2*time.Second {
			t.Fatalf("retry Stop took too long: %v", retryElapsed)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" ||
			st.Clients != 0 || st.Spaces != 0 || st.ClosingClients != 0 || st.StopRemainingClients != 0 ||
			st.WriterPoolPendingClients != 0 || st.WriterPoolActiveClients != 0 ||
			st.WriterPoolBusyWorkers != 0 || st.WriterPoolOverflowWorkers != 0 {
			t.Fatalf("stats after retry pool Stop: %+v", st)
		}
		pool := wpLifecyclePool(t, srv)
		if !pool.isStopped() {
			t.Fatal("writer pool not stopped after retry Stop")
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("global queued bytes after pool retry=%d, want 0", got)
		}
		if got := a.localBudget.Used(); got != 0 {
			t.Fatalf("A local budget after pool retry=%d, want 0", got)
		}
		if got := b.localBudget.Used(); got != 0 {
			t.Fatalf("B local budget after pool retry=%d, want 0", got)
		}
		if sinkB.writes.Load() != 0 && b.GetStatus() != CLOSED {
			t.Fatalf("B status=%v, want CLOSED", b.GetStatus())
		}
	})
}

// TestP0ServerStopFaultContextCancelAndPanicIsolation 覆盖 Stop ctx 取消/重试，
// 以及 OnClosed/OnError/OnClose 回调 panic 的隔离与终态 finalize。
func TestP0ServerStopFaultContextCancelAndPanicIsolation(t *testing.T) {
	t.Run("ctx_cancel_precheck_and_retry", func(t *testing.T) {
		srv := covManualServer()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Stop err=%v, want context.Canceled", err)
		}
		if got := srv.stateValue(); got != serverStateStopping {
			t.Fatalf("state after canceled Stop=%d, want Stopping", got)
		}
		if st := srv.Stats(); st.State != serverStateStopping || st.StopAttempts != 1 || st.StopLastErrorStage != "precheck" {
			t.Fatalf("stats after canceled Stop: %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("retry Stop err=%v", err)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" {
			t.Fatalf("stats after retry Stop: %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("idempotent Stop err=%v", err)
		}
		if got := srv.Stats().StopAttempts; got != 2 {
			t.Fatalf("idempotent Stop attempts=%d, want 2", got)
		}
	})

	t.Run("panic_in_onclosed_onerror_isolated_and_finalized", func(t *testing.T) {
		srv := covManualServer()
		bizErr := errors.New("p0ssf onclosed business")
		var panicCalls, bizCalls atomic.Int32
		var onErrorA, onErrorB atomic.Int32
		srv.OnClosed = func(c *Client) error {
			switch c.ID {
			case 301:
				panicCalls.Add(1)
				panic("p0ssf onclosed panic")
			case 302:
				bizCalls.Add(1)
				return bizErr
			}
			return nil
		}
		cA := covNewClient(301, nil, srv)
		cB := covNewClient(302, nil, srv)
		cA.OnError = func(EventError, error) {
			onErrorA.Add(1)
			panic("p0ssf onerror panic")
		}
		cB.OnError = func(EventError, error) {
			onErrorB.Add(1)
			panic("p0ssf onerror panic")
		}
		srv.clients.Insert(cA.ID, cA)
		srv.clients.Insert(cB.ID, cB)

		stopErr, elapsed := p0ssfStopWithTimeout(srv, 3*time.Second)
		if stopErr == nil || !errors.Is(stopErr, bizErr) || !strings.Contains(stopErr.Error(), "p0ssf onclosed panic") {
			t.Fatalf("Stop err=%v, want bizErr + panic error", stopErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("panic Stop took too long: %v", elapsed)
		}
		if panicCalls.Load() != 1 || bizCalls.Load() != 1 {
			t.Fatalf("OnClosed calls panic=%d biz=%d, want 1/1", panicCalls.Load(), bizCalls.Load())
		}
		p0ssfWaitCondition(t, "panic-error OnError callbacks isolated and executed", func() bool {
			return onErrorA.Load() == 1 && onErrorB.Load() == 1
		})
		st := srv.Stats()
		if st.State != serverStateStopped || st.Clients != 0 || st.Spaces != 0 ||
			st.ClosingClients != 0 || st.StopRemainingClients != 0 || st.StopNotifyPanics < 1 {
			t.Fatalf("stats after panic Stop: %+v", st)
		}
		for _, c := range []*Client{cA, cB} {
			if c.GetStatus() != CLOSED {
				t.Fatalf("client %d status=%v, want CLOSED", c.ID, c.GetStatus())
			}
			select {
			case <-c.closeDone:
			default:
				t.Fatalf("client %d closeDone not finalized", c.ID)
			}
		}
		// 重复 Stop 复用聚合错误，不重复执行回调。
		repeatErr, _ := p0ssfStopWithTimeout(srv, time.Second)
		if !errors.Is(repeatErr, bizErr) || !strings.Contains(repeatErr.Error(), "p0ssf onclosed panic") {
			t.Fatalf("repeated Stop err=%v, want cached aggregated error", repeatErr)
		}
		if panicCalls.Load() != 1 || bizCalls.Load() != 1 {
			t.Fatalf("repeated Stop re-ran OnClosed: panic=%d biz=%d", panicCalls.Load(), bizCalls.Load())
		}
	})

	t.Run("panic_in_client_onclose_isolated_and_closed", func(t *testing.T) {
		srv := covManualServer()
		var panicReported atomic.Bool
		reported := make(chan error, 1)
		c := covNewClient(401, nil, srv)
		c.OnError = func(et EventError, err error) {
			if et == CLOSE_ERROR {
				panicReported.Store(true)
				select {
				case reported <- err:
				default:
				}
			}
		}
		c.OnClose = func(*[]byte) error {
			panic("p0ssf client onclose panic")
		}
		c.notifyPeerClose([]byte("p0ssf-bye"))
		if c.GetStatus() != CLOSED {
			t.Fatalf("client status after OnClose panic=%v, want CLOSED", c.GetStatus())
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatal("client closeDone not finalized after OnClose panic")
		}
		select {
		case err := <-reported:
			if err == nil || !strings.Contains(err.Error(), "p0ssf client onclose panic") {
				t.Fatalf("reported err=%v, want onclose panic error", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("OnClose panic error not reported")
		}
		if !panicReported.Load() {
			t.Fatal("OnError CLOSE_ERROR not observed")
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop after OnClose panic err=%v", err)
		}
	})
}

// TestP0ServerStopFaultReentrantStopFromCallbacks 覆盖 OnClosed/OnClose 回调内重入 Stop：
// 返回 ErrStopFromCallback、不包含自等待、外层 Stop 有界完成且关闭终态不重复。
func TestP0ServerStopFaultReentrantStopFromCallbacks(t *testing.T) {
	t.Run("onclosed_direct_and_callback_context", func(t *testing.T) {
		srv := covManualServer()
		type reentryResult struct {
			direct   error
			child    error
			closeErr error
		}
		results := make(chan reentryResult, 1)
		var onClosedCalls atomic.Int32
		srv.OnClosed = func(c *Client) error {
			onClosedCalls.Add(1)
			ctx := srv.CallbackContext(context.Background())
			childErr := p0ssfStopFromGoroutine(srv, ctx)
			results <- reentryResult{
				direct:   srv.Stop(context.Background()),
				child:    childErr,
				closeErr: c.Close(),
			}
			return nil
		}
		c := covNewClient(501, nil, srv)
		srv.clients.Insert(c.ID, c)

		stopErr, elapsed := p0ssfStopWithTimeout(srv, 3*time.Second)
		if stopErr != nil {
			t.Fatalf("outer Stop err=%v", stopErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("outer Stop self-waited: %v", elapsed)
		}
		var res reentryResult
		select {
		case res = <-results:
		case <-time.After(2 * time.Second):
			t.Fatal("OnClosed reentry result missing")
		}
		if !errors.Is(res.direct, ErrStopFromCallback) {
			t.Fatalf("direct reentrant Stop err=%v, want ErrStopFromCallback", res.direct)
		}
		if !errors.Is(res.child, ErrStopFromCallback) {
			t.Fatalf("child CallbackContext Stop err=%v, want ErrStopFromCallback", res.child)
		}
		if !errors.Is(res.closeErr, ErrCloseInProgress) {
			t.Fatalf("reentrant Close err=%v, want ErrCloseInProgress", res.closeErr)
		}
		if onClosedCalls.Load() != 1 {
			t.Fatalf("OnClosed calls=%d, want 1", onClosedCalls.Load())
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" || st.Clients != 0 {
			t.Fatalf("stats after reentrant Stop: %+v", st)
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatal("client closeDone not closed after reentrant Stop")
		}
	})

	t.Run("client_onclose_reentrant_stop", func(t *testing.T) {
		srv := covManualServer()
		stopResult := make(chan error, 1)
		var onClosedCalls atomic.Int32
		srv.OnClosed = func(*Client) error {
			onClosedCalls.Add(1)
			return nil
		}
		c := covNewClient(502, nil, srv)
		srv.clients.Insert(c.ID, c)
		c.OnClose = func(*[]byte) error {
			stopResult <- srv.Stop(context.Background())
			return nil
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.notifyPeerClose([]byte("p0ssf-peer-close"))
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("OnClose reentrant Stop self-waited")
		}
		select {
		case err := <-stopResult:
			if !errors.Is(err, ErrStopFromCallback) {
				t.Fatalf("OnClose reentrant Stop err=%v, want ErrStopFromCallback", err)
			}
		default:
			t.Fatal("OnClose reentrant Stop result missing")
		}
		if c.GetStatus() != CLOSED {
			t.Fatalf("client status=%v, want CLOSED", c.GetStatus())
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatal("client closeDone not closed")
		}
		if onClosedCalls.Load() != 1 {
			t.Fatalf("OnClosed calls=%d, want 1", onClosedCalls.Load())
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("outer Stop after OnClose reentry err=%v", err)
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 || st.Clients != 0 {
			t.Fatalf("stats after OnClose reentry: %+v", st)
		}
	})
}

// TestP0ServerStopFaultFaultpointsNoDuplicateClose 覆盖 PointStateTransition/PointClose
// 在 Stop/Close 路径的注册触发、精确计数以及无重复关闭处理。
func TestP0ServerStopFaultFaultpointsNoDuplicateClose(t *testing.T) {
	var stateHits, closeHits atomic.Int64
	unregisterState := faultpoint.Register(faultpoint.PointStateTransition, func() { stateHits.Add(1) })
	unregisterClose := faultpoint.Register(faultpoint.PointClose, func() { closeHits.Add(1) })
	defer unregisterState()
	defer unregisterClose()

	t.Run("normal_stop_and_idempotent_repeats", func(t *testing.T) {
		srv := covManualServer()
		sp, err := NewSpace("p0ssf-fp-room", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.JoinSpace(sp); err != nil {
			t.Fatal(err)
		}
		clients := make([]*Client, 0, 3)
		for i := 0; i < 3; i++ {
			c := covNewClient(int64(601+i), nil, srv)
			srv.clients.Insert(c.ID, c)
			if err := sp.Join(c); err != nil {
				t.Fatalf("join client %d: %v", c.ID, err)
			}
			clients = append(clients, c)
		}
		baseState, baseClose := stateHits.Load(), closeHits.Load()
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if got := stateHits.Load() - baseState; got != 2 {
			t.Fatalf("PointStateTransition delta=%d, want 2 (begin+finish)", got)
		}
		if got := closeHits.Load() - baseClose; got != 3 {
			t.Fatalf("PointClose delta=%d, want 3 (once per client)", got)
		}

		// 重复 Stop / 客户端重复 Close 不得重复触发关闭点。
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("repeat Stop: %v", err)
		}
		for _, c := range clients {
			_ = c.Close()
		}
		if got := stateHits.Load() - baseState; got != 2 {
			t.Fatalf("repeat Stop changed PointStateTransition delta=%d, want 2", got)
		}
		if got := closeHits.Load() - baseClose; got != 3 {
			t.Fatalf("repeat Stop/Close changed PointClose delta=%d, want 3", got)
		}
	})

	t.Run("failed_attempt_and_retry_counts", func(t *testing.T) {
		srv := covManualServer()
		c := covNewClient(611, nil, srv)
		srv.clients.Insert(c.ID, c)
		baseState, baseClose := stateHits.Load(), closeHits.Load()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Stop err=%v", err)
		}
		if got := stateHits.Load() - baseState; got != 1 {
			t.Fatalf("failed Stop PointStateTransition delta=%d, want 1", got)
		}
		if got := closeHits.Load() - baseClose; got != 0 {
			t.Fatalf("failed precheck Stop PointClose delta=%d, want 0", got)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("retry Stop: %v", err)
		}
		if got := stateHits.Load() - baseState; got != 3 {
			t.Fatalf("retry PointStateTransition total delta=%d, want 3", got)
		}
		if got := closeHits.Load() - baseClose; got != 1 {
			t.Fatalf("retry PointClose delta=%d, want 1", got)
		}
	})

	t.Run("concurrent_stop_single_transition_and_close", func(t *testing.T) {
		srv := covManualServer()
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		srv.OnClosed = func(*Client) error {
			once.Do(func() { close(started) })
			<-release
			return nil
		}
		c := covNewClient(621, nil, srv)
		srv.clients.Insert(c.ID, c)
		baseState, baseClose := stateHits.Load(), closeHits.Load()

		ownerDone := make(chan error, 1)
		go func() { ownerDone <- srv.Stop(context.Background()) }()
		p0ssfWaitSignal(t, started, "OnClosed start under concurrent Stop")

		const joiners = 3
		joinerDone := make(chan error, joiners)
		for i := 0; i < joiners; i++ {
			go func() { joinerDone <- srv.Stop(context.Background()) }()
		}
		close(release)
		select {
		case err := <-ownerDone:
			if err != nil {
				t.Fatalf("owner Stop err=%v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("owner Stop did not converge")
		}
		for i := 0; i < joiners; i++ {
			select {
			case err := <-joinerDone:
				if err != nil {
					t.Fatalf("joiner Stop err=%v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("joiner Stop did not converge")
			}
		}
		if got := stateHits.Load() - baseState; got != 2 {
			t.Fatalf("concurrent Stop PointStateTransition delta=%d, want 2", got)
		}
		if got := closeHits.Load() - baseClose; got != 1 {
			t.Fatalf("concurrent Stop PointClose delta=%d, want 1", got)
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 || st.Clients != 0 {
			t.Fatalf("stats after concurrent Stop: %+v", st)
		}
	})
}

// TestP0ServerStopFaultSharedSpaceBroadcastDuringStop 覆盖共享 Space 广播与 Stop 并发：
// 停止后不再入队/写出、队列与共享帧/全局预算归零，以及异步空间广播的停止收敛。
func TestP0ServerStopFaultSharedSpaceBroadcastDuringStop(t *testing.T) {
	t.Run("sync_broadcast_blocked_at_enqueue_then_stop", func(t *testing.T) {
		srv := covManualServer()
		srv.config.SendQueueSize = 8
		srv.config.MaxQueuedBytes = 4096
		srv.config.MaxTotalQueuedBytes = 4096
		srv.config.SharedPayloadSingleCharge = true
		sp, err := NewSpace("p0ssf-sync-race-room", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.JoinSpace(sp); err != nil {
			t.Fatal(err)
		}
		clients := make([]*Client, 0, 2)
		for i := 0; i < 2; i++ {
			c, _, _ := p0ssfNewSinkClient(t, srv, int64(701+i), true)
			srv.clients.Insert(c.ID, c)
			if err := sp.Join(c); err != nil {
				t.Fatalf("join client %d: %v", c.ID, err)
			}
			clients = append(clients, c)
		}

		pre := []byte("p0ssf-pre-stop-shared")
		if errs := sp.SendAllBytes(0, &pre); len(errs) != 0 {
			t.Fatalf("pre-stop broadcast errs=%v", errs)
		}
		if got := srv.GlobalQueuedBytes(); got <= 0 {
			t.Fatalf("expected nonzero global queued bytes before Stop, got %d", got)
		}
		for _, c := range clients {
			if got := c.localBudget.Used(); got <= 0 {
				t.Fatalf("client %d expected nonzero local budget before Stop, got %d", c.ID, got)
			}
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var arm atomic.Bool
		arm.Store(true)
		unregister := faultpoint.Register(faultpoint.PointEnqueueBefore, func() {
			if arm.CompareAndSwap(true, false) {
				close(entered)
				<-release
			}
		})
		defer unregister()

		racePayload := []byte("p0ssf-race-shared")
		sendDone := make(chan []error, 1)
		go func() { sendDone <- sp.SendAllBytes(0, &racePayload) }()
		p0ssfWaitSignal(t, entered, "blocked broadcast enqueue hook")

		stopDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stopDone <- srv.Stop(ctx)
		}()
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop while broadcast blocked err=%v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Stop did not complete while broadcast was blocked before enqueue")
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.Clients != 0 || st.Spaces != 0 {
			t.Fatalf("stats after Stop while broadcast blocked: %+v", st)
		}
		close(release)
		select {
		case errs := <-sendDone:
			if len(errs) == 0 {
				t.Fatalf("broadcast resumed after Stop unexpectedly succeeded with no error")
			}
			foundDeleted := false
			for _, err := range errs {
				if errors.Is(err, ErrSpaceDeleted) || errors.Is(err, ErrClientClosed) || errors.Is(err, ErrServerClosed) {
					foundDeleted = true
				}
			}
			if !foundDeleted {
				t.Fatalf("broadcast resumed after Stop errs=%v, want closed/deleted error", errs)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("blocked broadcast did not return after release")
		}

		for _, c := range clients {
			if c.GetStatus() != CLOSED {
				t.Fatalf("client %d status=%v, want CLOSED", c.ID, c.GetStatus())
			}
			if n := testSendLen(c); n != 0 {
				t.Fatalf("client %d post-stop queue len=%d, want 0", c.ID, n)
			}
			if used := c.localBudget.Used(); used != 0 {
				t.Fatalf("client %d post-stop local budget=%d, want 0", c.ID, used)
			}
		}
		st := srv.Stats()
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("global queued bytes after Stop=%d, want 0", got)
		}
		if st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 || st.BudgetAnomalies != 0 ||
			st.FrameBudgetReserves != st.FrameBudgetReleases {
			t.Fatalf("shared frame budget not clean after Stop: %+v", st)
		}

		if errs := sp.SendAllBytes(0, &racePayload); len(errs) == 0 || !errors.Is(errs[len(errs)-1], ErrSpaceDeleted) {
			t.Fatalf("post-stop space broadcast errs=%v, want ErrSpaceDeleted", errs)
		}
		for _, c := range clients {
			if n := testSendLen(c); n != 0 {
				t.Fatalf("client %d enqueued after Stop: len=%d", c.ID, n)
			}
		}
	})

	t.Run("async_space_broadcast_stop_drains_and_rejects", func(t *testing.T) {
		srv := covManualServer()
		srv.config.SendQueueSize = 8
		srv.config.MaxQueuedBytes = 4096
		srv.config.MaxTotalQueuedBytes = 4096
		srv.config.SpaceBroadcastAsyncEnabled = true
		srv.config.SpaceBroadcastWorkers = 1
		sp, err := NewSpace("p0ssf-async-stop-room", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.JoinSpace(sp); err != nil {
			t.Fatal(err)
		}
		c, _, _ := p0ssfNewSinkClient(t, srv, 711, true)
		srv.clients.Insert(c.ID, c)
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}

		payload := []byte("p0ssf-async-stop-frame")
		task, err := srv.SendAllSpaceBytesAsync(context.Background(), "p0ssf-async-stop-room", &payload)
		if err != nil {
			t.Fatalf("SendAllSpaceBytesAsync: %v", err)
		}
		waitCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		res, err := task.Wait(waitCtx)
		cancel()
		if err != nil {
			t.Fatalf("async task Wait: %v", err)
		}
		if res == nil || res.Enqueued != 1 {
			t.Fatalf("async task result=%+v, want Enqueued=1", res)
		}
		if got := srv.GlobalQueuedBytes(); got <= 0 {
			t.Fatalf("expected nonzero global budget after async enqueue, got %d", got)
		}
		if n := testSendLen(c); n != 1 {
			t.Fatalf("client queue len=%d, want 1", n)
		}

		stopErr, _ := p0ssfStopWithTimeout(srv, 3*time.Second)
		if stopErr != nil {
			t.Fatalf("Stop with async broadcast err=%v", stopErr)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.Clients != 0 || st.Spaces != 0 ||
			st.SpaceBroadcastQueueDepth != 0 || st.SpaceBroadcastQueueBytes != 0 ||
			st.SpaceBroadcastActiveTasks != 0 || st.SpaceBroadcastActiveSpaces != 0 ||
			st.SpaceBroadcastWorkerQueueDepth != 0 {
			t.Fatalf("async broadcast stats not clean after Stop: %+v", st)
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("global queued bytes after async Stop=%d, want 0", got)
		}
		if got := c.localBudget.Used(); got != 0 {
			t.Fatalf("client local budget after async Stop=%d, want 0", got)
		}
		if n := testSendLen(c); n != 0 {
			t.Fatalf("client queue len after async Stop=%d, want 0", n)
		}

		if _, err := srv.SendAllSpaceBytesAsync(context.Background(), "p0ssf-async-stop-room", &payload); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("post-stop async submit err=%v, want ErrServerClosed", err)
		}
		var releaseCalls atomic.Int32
		if errs := srv.SendAllSpaceBytesOwned("p0ssf-async-stop-room", []byte("p0ssf-owned-post-stop"), func() {
			releaseCalls.Add(1)
		}); len(errs) == 0 || !errors.Is(errs[0], ErrServerClosed) {
			t.Fatalf("post-stop owned broadcast errs=%v, want ErrServerClosed", errs)
		}
		if releaseCalls.Load() != 1 {
			t.Fatalf("post-stop owned onRelease calls=%d, want 1", releaseCalls.Load())
		}
		if errs := sp.SendAllBytes(0, &payload); len(errs) == 0 || !errors.Is(errs[len(errs)-1], ErrSpaceDeleted) {
			t.Fatalf("post-stop sync send errs=%v, want ErrSpaceDeleted", errs)
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("global budget changed after rejected post-stop sends: %d", got)
		}
	})
}

// TestP0ServerStopFaultRealServerMultiClientFDAndGoroutines 通过真实监听与多客户端连接
// 验证 Stop 关闭全部连接后客户端/空间归零、无数据帧泄漏、FD 与 goroutine 收敛无泄漏。
func TestP0ServerStopFaultRealServerMultiClientFDAndGoroutines(t *testing.T) {
	beforeFD, fdOK := p0ssfOpenFDCount()

	cfg := &WSConfig{
		Addr:              "127.0.0.1:0",
		DefaultAcceptAuth: true,
		IdleTimeout:       -1,
		ProtocolVersion:   "v1",
	}
	connected := make(chan *Client, 4)
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(*http.Request, *Client) error {
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.OnConnect = func(_ *http.Request, c *Client) error {
		connected <- c
		return nil
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	sp, err := NewSpace("p0ssf-real-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatalf("JoinSpace: %v", err)
	}

	const connCount = 3
	peers := make([]*websocket.Conn, 0, connCount)
	for i := 0; i < connCount; i++ {
		conn, _, dialErr := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
		if dialErr != nil {
			t.Fatalf("dial peer %d: %v", i, dialErr)
		}
		peers = append(peers, conn)
	}
	clients := make([]*Client, 0, connCount)
	for i := 0; i < connCount; i++ {
		select {
		case c := <-connected:
			clients = append(clients, c)
		case <-time.After(3 * time.Second):
			t.Fatalf("OnConnect did not deliver client %d", i)
		}
	}
	p0ssfWaitCondition(t, "all real clients registered", func() bool {
		return srv.Stats().Clients == connCount
	})
	for _, c := range clients {
		if err := sp.Join(c); err != nil {
			t.Fatalf("join real client %d: %v", c.ID, err)
		}
	}

	stopErr, elapsed := p0ssfStopWithTimeout(srv, 5*time.Second)
	if stopErr != nil {
		t.Fatalf("real server Stop err=%v", stopErr)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("real server Stop took too long: %v", elapsed)
	}
	st := srv.Stats()
	if st.State != serverStateStopped || st.Clients != 0 || st.Spaces != 0 ||
		st.ClosingClients != 0 || st.StopRemainingClients != 0 || st.StopAttempts != 1 {
		t.Fatalf("real server stats after Stop: %+v", st)
	}
	for _, c := range clients {
		if c.GetStatus() != CLOSED {
			t.Fatalf("real client %d status=%v, want CLOSED", c.ID, c.GetStatus())
		}
		select {
		case <-c.closeDone:
		default:
			t.Fatalf("real client %d closeDone not closed", c.ID)
		}
		payload := []byte("p0ssf-post-stop-real")
		if err := c.SendBytes(&payload); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("post-stop send on real client %d err=%v, want ErrClientClosed", c.ID, err)
		}
	}

	// 服务端连接已关闭：对端读取不得收到任何数据帧。
	for i, peer := range peers {
		_ = peer.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, data, readErr := peer.ReadMessage(); readErr == nil {
			t.Fatalf("peer %d received data frame after Stop: %q", i, data)
		}
		_ = peer.Close()
	}

	if fdOK {
		p0ssfWaitCondition(t, "file descriptors returned to baseline after Stop", func() bool {
			n, ok := p0ssfOpenFDCount()
			return !ok || n <= beforeFD
		})
	}
	goleakutil.VerifyNone(t,
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).purgeStaleWorkers"),
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).ticktock"),
	)
}
