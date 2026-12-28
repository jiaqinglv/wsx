package ws

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func designWaitStatus(t *testing.T, c *Client, want ClientStatus, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.GetStatus() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("status wait timeout: got %v want %v", c.GetStatus(), want)
}

func TestClientDesignSendPreparedAndQueueBytes(t *testing.T) {
	var nilClient *Client
	if err := nilClient.enqueueWithGuard(websocket.TextMessage, []byte("x"), false, nil, 0); err == nil {
		t.Fatal("nil sendPreparedText should error")
	}

	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	q := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	testSetSendQueue(q, 8)
	q.localBudget.SetLimit(10)
	q.sendOnce.Do(func() {})
	if err := q.enqueueWithGuard(websocket.TextMessage, []byte("123456"), false, nil, 0); err != nil {
		t.Fatalf("sendPreparedText: %v", err)
	}
	if got := q.localBudget.Used(); got != 6 {
		t.Fatalf("queuedBytes = %d, want 6", got)
	}
	if err := q.enqueueWithGuard(websocket.BinaryMessage, []byte("12345"), false, nil, 0); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("expected ErrQueuedBytesExceeded, got %v", err)
	}
	if got := q.localBudget.Used(); got != 6 {
		t.Fatalf("queuedBytes after reject = %d, want 6", got)
	}
	if err := q.enqueueWithGuard(websocket.BinaryMessage, []byte("1234"), false, nil, 0); err != nil {
		t.Fatalf("sendPreparedBinary: %v", err)
	}
	if err := q.enqueueWithGuard(websocket.TextMessage, nil, false, nil, 0); err != nil {
		t.Fatalf("zero length send: %v", err)
	}
	if got := q.localBudget.Used(); got != 10 {
		t.Fatalf("queuedBytes full = %d, want 10", got)
	}
	if err := q.enqueueWithGuard(websocket.BinaryMessage, []byte("x"), false, nil, 0); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("over limit err = %v", err)
	}

	// Queue full rollback of reserved bytes.
	qfull := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	testSetSendQueue(qfull, 1)
	qfull.localBudget.SetLimit(100)
	qfull.sendOnce.Do(func() {})
	if err := qfull.enqueueWithGuard(websocket.TextMessage, []byte("abc"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := qfull.enqueueWithGuard(websocket.TextMessage, []byte("de"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("expected ErrSendQueueFull, got %v", err)
	}
	if got := qfull.localBudget.Used(); got != 3 {
		t.Fatalf("queuedBytes rollback = %d, want 3", got)
	}

	// Byte accounting edge branches.
	var nilReserve *Client
	if !nilReserve.reserveQueuedBytes(10) {
		t.Fatal("nil reserve should succeed")
	}
	nilReserve.releaseQueuedBytes(10)
	if !q.reserveQueuedBytes(0) {
		t.Fatal("zero reserve should succeed")
	}
	q.releaseQueuedBytes(0)
	q.releaseLocalQueuedBytes(q.localBudget.Used())
	anomaliesBefore := q.localBudget.Anomalies()
	q.releaseQueuedBytes(5)
	if q.localBudget.Used() != 0 {
		t.Fatal("underflow release must keep count unchanged")
	}
	if q.localBudget.Anomalies() != anomaliesBefore+1 {
		t.Fatalf("underflow anomaly = %d, want %d", q.localBudget.Anomalies(), anomaliesBefore+1)
	}
	unlimited := &Client{}
	if !unlimited.reserveQueuedBytes(7) || unlimited.localBudget.Used() != 7 {
		t.Fatal("unlimited reserve failed")
	}
	anomaliesBefore = unlimited.localBudget.Anomalies()
	unlimited.releaseQueuedBytes(9)
	if got := unlimited.localBudget.Used(); got != 7 {
		t.Fatalf("over-release must not modify count: got %d, want 7", got)
	}
	if unlimited.localBudget.Anomalies() != anomaliesBefore+1 {
		t.Fatalf("over-release anomaly = %d, want %d", unlimited.localBudget.Anomalies(), anomaliesBefore+1)
	}
	unlimited.releaseQueuedBytes(1)
	if got := unlimited.localBudget.Used(); got != 6 {
		t.Fatalf("queued after valid release = %d, want 6", got)
	}
	unlimited.releaseQueuedBytes(6)
	if got := unlimited.localBudget.Used(); got != 0 {
		t.Fatalf("queued after full release = %d, want 0", got)
	}
	anomaliesBefore = unlimited.localBudget.Anomalies()
	unlimited.releaseQueuedBytes(1) // 重复释放幂等 no-op，不下溢
	if got := unlimited.localBudget.Used(); got != 0 || unlimited.localBudget.Anomalies() != anomaliesBefore+1 {
		t.Fatalf("duplicate release: queued=%d anomalies=%d", got, unlimited.localBudget.Anomalies())
	}

	// Real prepared text send through writer.
	qc, qs, qcleanup := covWSPair(t)
	defer qcleanup()
	cq := covNewClient(1, qc, nil)
	if err := cq.enqueueWithGuard(websocket.TextMessage, []byte("prepared-text"), false, nil, 0); err != nil {
		t.Fatalf("queued sendPreparedText: %v", err)
	}
	mt, data := supportReadMessage(t, qs)
	if mt != websocket.TextMessage || string(data) != "prepared-text" {
		t.Fatalf("prepared text frame = %d %q", mt, data)
	}
	if err := cq.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClientDesignWriteFailureAndAsyncClose(t *testing.T) {
	var nilClient *Client
	nilClient.triggerAsyncClose()
	(&Client{}).triggerAsyncClose()

	// triggerAsyncClose on closed status and already-triggered state.
	closedC := covNewClient(1, nil, nil)
	supportSetStatus(closedC, CLOSED)
	closedC.triggerAsyncClose()
	busy := &Client{rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	busy.asyncCloseStarted.Store(true)
	busy.triggerAsyncClose()
	if busy.GetStatus() != CONNECTED {
		t.Fatal("already triggered async close should not start another")
	}
	// Normal async close.
	asyncC := &Client{rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), closeDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}
	asyncC.triggerAsyncClose()
	designWaitStatus(t, asyncC, CLOSED, time.Second)

	// Fallback send path write failure reports WRITE_MESSAGE_ERROR and closes.
	fbCC, _, fbCleanup := covWSPair(t)
	defer fbCleanup()
	fbErr := make(chan EventError, 1)
	fallback := &Client{conn: fbCC, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), closeDone: make(chan struct{}), writeTimeout: time.Second, connState: testClientConnState(CONNECTED, false, (fbCC != nil), "")}
	testDisableSendQueue(fallback)
	fallback.OnError = func(et EventError, err error) { fbErr <- et }
	_ = fbCC.Close()
	if err := fallback.enqueue(websocket.BinaryMessage, []byte("x"), true); err == nil {
		t.Fatal("fallback write on closed conn should error")
	}
	if et := <-fbErr; et != WRITE_MESSAGE_ERROR {
		t.Fatalf("fallback error event = %v", et)
	}
	designWaitStatus(t, fallback, CLOSED, time.Second)

	// writeLoop panic recovery for error and non-error panic values.
	for _, panicVal := range []any{errors.New("write panic"), "write panic string"} {
		pc, _, pcleanup := covWSPair(t)
		lc := covNewClient(2, pc, nil)
		lc.OnError = func(EventError, error) { panic(panicVal) }
		_ = pc.Close()
		if !testSendEnqueue(lc, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}) {
			t.Fatal("enqueue writeLoop panic message failed")
		}
		lc.writeLoop()
		designWaitStatus(t, lc, CLOSED, time.Second)
		pcleanup()
	}

	// Expired drain deadline closes conn promptly.
	ec, _, ecleanup := covWSPair(t)
	defer ecleanup()
	expired := covNewClient(3, ec, nil)
	if expired.writeMessageWithDeadline(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}, time.Now().Add(-time.Second)) {
		t.Fatal("expired deadline write should fail")
	}
	designWaitStatus(t, expired, CLOSED, time.Second)

	// Future drain deadline earlier than write timeout is used.
	fc, fs, fcleanup := covWSPair(t)
	defer fcleanup()
	future := covNewClient(4, fc, nil)
	if !future.writeMessageWithDeadline(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("y")}, time.Now().Add(time.Second)) {
		t.Fatal("future deadline write should succeed")
	}
	if _, data := supportReadMessage(t, fs); string(data) != "y" {
		t.Fatalf("future deadline data = %q", data)
	}
	_ = future.Close()

	// writeMessage without SendMutex.
	nc, ns, ncleanup := covWSPair(t)
	defer ncleanup()
	noMutex := &Client{conn: nc, rwMutex: new(sync.RWMutex), closedCh: make(chan struct{}), closeDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (nc != nil), "")}
	if !noMutex.writeMessage(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("z")}) {
		t.Fatal("writeMessage without SendMutex failed")
	}
	if _, data := supportReadMessage(t, ns); string(data) != "z" {
		t.Fatalf("no mutex data = %q", data)
	}
	_ = noMutex.Close()

	// Write failure while CLOSEING suppresses error callback.
	clc, _, clcleanup := covWSPair(t)
	defer clcleanup()
	closing := covNewClient(5, clc, nil)
	var closingReports int
	closing.OnError = func(EventError, error) { closingReports++ }
	_ = clc.Close()
	supportSetStatus(closing, CLOSEING)
	if closing.writeMessage(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}) {
		t.Fatal("write should fail on closed conn")
	}
	if closingReports != 0 {
		t.Fatalf("closing write should not report, got %d", closingReports)
	}
}

func TestClientDesignCloseLifecycle(t *testing.T) {
	// Concurrent Close waits for the first cleanup to complete.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	c := covNewClient(10, cc, srv)
	srv.clients.Insert(c.ID, c)
	c.writerStarted.Store(true)
	first := make(chan error, 1)
	go func() { first <- c.Close() }()
	designWaitStatus(t, c, CLOSEING, time.Second)
	second := make(chan error, 1)
	go func() { second <- c.Close() }()
	select {
	case <-second:
		t.Fatal("second Close should wait for first cleanup")
	case <-time.After(50 * time.Millisecond):
	}
	c.signalWriterDone()
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("first close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first close timeout")
	}
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second close timeout")
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c.GetStatus())
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("client should be removed from server clients")
	}

	// Recursive Close from OnClosed callback must not self-deadlock.
	recSrv := covServer()
	var recursiveErr error
	recSrv.OnClosed = func(c *Client) error {
		recursiveErr = c.Close()
		return nil
	}
	rec := covNewClient(11, nil, recSrv)
	start := time.Now()
	if err := rec.Close(); err != nil {
		t.Fatalf("recursive close outer: %v", err)
	}
	if !errors.Is(recursiveErr, ErrCloseInProgress) {
		t.Fatalf("recursive close inner err = %v, want ErrCloseInProgress", recursiveErr)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("recursive close blocked for %v", time.Since(start))
	}

	// OnClosed panic returns error, advances state and removes client.
	for _, panicVal := range []any{errors.New("closed panic"), "closed panic string"} {
		psrv := covServer()
		psrv.OnClosed = func(*Client) error { panic(panicVal) }
		pc := covNewClient(12, nil, psrv)
		psrv.clients.Insert(pc.ID, pc)
		if err := pc.closeInternal(true); err == nil {
			t.Fatal("OnClosed panic should return error")
		}
		if pc.GetStatus() != CLOSED {
			t.Fatalf("status after panic = %v, want CLOSED", pc.GetStatus())
		}
		if _, ok := psrv.clients.Get(pc.ID); ok {
			t.Fatal("client should be removed after recover")
		}
	}

	// Panic while holding the client lock (logger panic during exitSpaceLocked).
	panicCount := 0
	var panicMu sync.Mutex
	ph := &clientDesignPanicHandler{
		panicInfo: func() bool {
			panicMu.Lock()
			defer panicMu.Unlock()
			panicCount++
			return panicCount <= 2
		},
	}
	psrv := covServer()
	psrv.logger = slog.New(ph)
	pcl := covNewClient(13, nil, psrv)
	psrv.clients.Insert(pcl.ID, pcl)
	sp, err := NewSpace("panic-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pcl.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := pcl.closeInternal(true); err == nil {
		t.Fatal("locked panic should return error")
	}
	if pcl.GetStatus() != CLOSED {
		t.Fatalf("status after locked panic = %v, want CLOSED", pcl.GetStatus())
	}
	if _, ok := psrv.clients.Get(pcl.ID); ok {
		t.Fatal("client should be removed after locked panic")
	}
	if _, ok := sp.GetClients().Get(pcl.ID); ok {
		t.Fatal("client should be removed from space after panic")
	}
	if pcl.GetSpace("panic-space") != nil {
		t.Fatal("space should be removed from client after panic")
	}

	// notify=false skips OnClosed.
	nsrv := covServer()
	called := false
	nsrv.OnClosed = func(*Client) error { called = true; return nil }
	nc := covNewClient(14, nil, nsrv)
	if err := nc.closeInternal(false); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("closeInternal(false) should not call OnClosed")
	}

	// ServerMutex nil fallback deletion.
	msrv := covServer()
	msrv.serverMutex = nil
	mc := covNewClient(15, nil, msrv)
	msrv.clients.Insert(mc.ID, mc)
	if err := mc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := msrv.clients.Get(mc.ID); ok {
		t.Fatal("client should be removed with nil ServerMutex")
	}

	// waitWriterDrain branches.
	wc, _, wcleanup := covWSPair(t)
	defer wcleanup()
	wd := covNewClient(16, wc, nil)
	wd.writerDone = make(chan struct{})
	wd.waitWriterDrain(time.Now().Add(-time.Second))
	_ = wd.Close()

	wc2, _, wcleanup2 := covWSPair(t)
	defer wcleanup2()
	wd2 := covNewClient(17, wc2, nil)
	wd2.writerDone = make(chan struct{})
	wd2.waitWriterDrain(time.Now().Add(30 * time.Millisecond))
	_ = wd2.Close()

	noConn := &Client{rwMutex: new(sync.RWMutex), writerDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}
	noConn.waitWriterDrain(time.Now().Add(-time.Second))
	noConn.waitWriterDrain(time.Now().Add(20 * time.Millisecond))

	doneClient := covNewClient(18, nil, nil)
	close(doneClient.writerDone)
	doneClient.waitWriterDrain(time.Now().Add(time.Second))

	// waitCloseDone timeout / signaled / nil paths.
	var nilWait *Client
	nilWait.waitCloseDone()
	nilWait.signalClosedCh()
	nilWait.signalCloseDone()
	nilWait.signalWriterDone()
	empty := &Client{}
	empty.waitCloseDone()
	empty.signalClosedCh()
	empty.signalCloseDone()
	empty.signalWriterDone()

	already := covNewClient(19, nil, nil)
	already.signalClosedCh()
	already.signalCloseDone()
	already.signalWriterDone()
	already.signalClosedCh()
	already.signalCloseDone()
	already.signalWriterDone()
	already.waitCloseDone()

	timeoutClient := covNewClient(20, nil, nil)
	supportSetStatus(timeoutClient, CLOSEING)
	start = time.Now()
	if err := timeoutClient.closeInternal(true); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("close wait timeout err = %v, want ErrCloseTimeout", err)
	}
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("expected waitCloseDone timeout")
	}

	// finishCloseAfterPanic nil mutex branch.
	finNil := &Client{closeDone: make(chan struct{})}
	finNil.finishClosePanic(true, nil, nil, nil)
	select {
	case <-finNil.closeDone:
	default:
		t.Fatal("finishCloseAfterPanic should signal closeDone")
	}

	// finishCloseAfterPanic outer recover branch (panic inside per-space cleanup).
	errPanics := 0
	fh := &clientDesignPanicHandler{
		panicInfo: func() bool { return true },
		panicError: func() bool {
			errPanics++
			return errPanics == 1
		},
	}
	fsrv := covServer()
	fsrv.logger = slog.New(fh)
	fcl := covNewClient(21, nil, fsrv)
	fsp, err := NewSpace("finish-panic-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := fcl.JoinSpace(fsp); err != nil {
		t.Fatal(err)
	}
	fcl.finishClosePanic(true, nil, nil, nil)
	// Mutex must be unlocked.
	fcl.rwMutex.Lock()
	fcl.rwMutex.Unlock()
	select {
	case <-fcl.closeDone:
	default:
		t.Fatal("finishCloseAfterPanic recover should signal closeDone")
	}

	// safeReportError isolates panicking OnError.
	safeC := covNewClient(22, nil, nil)
	safeC.OnError = func(EventError, error) { panic("onerror panic") }
	safeC.safeReportError(CLOSE_ERROR, errors.New("x"))
}

type clientDesignPanicHandler struct {
	panicInfo  func() bool
	panicError func() bool
}

func (h *clientDesignPanicHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *clientDesignPanicHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level == slog.LevelInfo && h.panicInfo != nil && h.panicInfo() {
		panic("info panic")
	}
	if r.Level == slog.LevelError && h.panicError != nil && h.panicError() {
		panic("error panic")
	}
	return nil
}
func (h *clientDesignPanicHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *clientDesignPanicHandler) WithGroup(string) slog.Handler      { return h }

func TestClientDesignListenAndIdleTimeout(t *testing.T) {
	// idleTimeout nil/config branches.
	var nilC *Client
	if nilC.idleTimeout() != 0 {
		t.Fatal("nil idleTimeout")
	}
	if (&Client{}).idleTimeout() != 0 {
		t.Fatal("no server idleTimeout")
	}
	if (&Client{WSServer: &Server{}}).idleTimeout() != 0 {
		t.Fatal("no config idleTimeout")
	}
	if (&Client{WSServer: &Server{config: &WSConfig{IdleTimeout: 0}}}).idleTimeout() != 0 {
		t.Fatal("zero idleTimeout")
	}
	if (&Client{WSServer: &Server{config: &WSConfig{IdleTimeout: -1}}}).idleTimeout() != 0 {
		t.Fatal("negative idleTimeout")
	}
	if got := (&Client{WSServer: &Server{config: &WSConfig{IdleTimeout: 2}}}).idleTimeout(); got != 2*time.Second {
		t.Fatalf("idleTimeout = %v", got)
	}

	// refreshReadDeadline nil/idle branches.
	idleC := &Client{rwMutex: new(sync.RWMutex), WSServer: &Server{config: &WSConfig{IdleTimeout: 1}}, connState: testClientConnState(CONNECTED, false, false, "")}
	idleC.refreshReadDeadline(nil)
	icc, _, icleanup := covWSPair(t)
	testSetClientConn(idleC, icc)
	idleC.refreshReadDeadline(icc)
	icleanup()

	// Listen skips conn nil and stopping/stopped states.
	srvStop := covServer()
	srvStop.state = serverStateStopping
	scc, ssc, scleanup := covWSPair(t)
	stopC := covNewClient(30, scc, srvStop)
	stopC.Listen()
	_ = ssc.Close()
	scleanup()

	srvStopped := covServer()
	srvStopped.state = serverStateStopped
	stopC2 := covNewClient(31, nil, srvStopped)
	stopC2.Listen()

	noMutexListen := &Client{WSServer: covServer(), conn: scc, connState: testClientConnState(NO_CONN, false, (scc != nil), "")}
	noMutexListen.Listen()

	// Listen once with wg nil on real connection.
	lcc, lsc, lcleanup := covWSPair(t)
	defer lcleanup()
	lsrv := covServer()
	lc := covNewClient(32, lcc, lsrv)
	lc.SetAuth(true)
	hb := make(chan struct{}, 2)
	lc.OnHeartbeat = func(*[]byte) error { hb <- struct{}{}; return nil }
	lc.Listen()
	lc.Listen()
	if err := lsc.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hb:
	case <-time.After(2 * time.Second):
		t.Fatal("Listen heartbeat timeout")
	}
	_ = lsc.Close()
	designWaitStatus(t, lc, CLOSED, 2*time.Second)

	// Listen with wait group.
	wcc, wsc, wcleanup := covWSPair(t)
	defer wcleanup()
	wsrv := covServer()
	wsrv.wg = new(sync.WaitGroup)
	wsrv.state = serverStateRunning
	wc := covNewClient(33, wcc, wsrv)
	wc.SetAuth(true)
	whb := make(chan struct{}, 1)
	wc.OnHeartbeat = func(*[]byte) error { whb <- struct{}{}; return nil }
	wc.Listen()
	wc.Listen()
	if err := wsc.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-whb:
	case <-time.After(2 * time.Second):
		t.Fatal("Listen wg heartbeat timeout")
	}
	_ = wsc.Close()
	wsrv.wg.Wait()

	// Unauthenticated connection preserves pre-set auth deadline.
	acc, asc, acleanup := covWSPair(t)
	defer acleanup()
	asrv := covServer()
	asrv.config = &WSConfig{IdleTimeout: 10}
	ac := covNewClient(34, acc, asrv)
	// 绝对认证截止时间独立于 IdleTimeout，且不会被后续成功读取续期
	ac.setAuthDeadline(time.Now().Add(150 * time.Millisecond))
	_ = acc.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	adone := make(chan struct{})
	go func() {
		ac.reciveData()
		close(adone)
	}()
	select {
	case <-adone:
	case <-time.After(2 * time.Second):
		t.Fatal("auth timeout was overwritten by idle timeout")
	}
	_ = asc.Close()

	// Authenticated idle timeout refreshes after successful read.
	bcc, bsc, bcleanup := covWSPair(t)
	defer bcleanup()
	bsrv := covServer()
	bsrv.config = &WSConfig{IdleTimeout: 1}
	bc := covNewClient(35, bcc, bsrv)
	bc.SetAuth(true)
	bhb := make(chan struct{}, 1)
	bc.OnHeartbeat = func(*[]byte) error { bhb <- struct{}{}; return nil }
	bstart := time.Now()
	bdone := make(chan struct{})
	go func() {
		bc.reciveData()
		close(bdone)
	}()
	if err := bsc.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-bhb:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat timeout")
	}
	select {
	case <-bdone:
	case <-time.After(3 * time.Second):
		t.Fatal("idle timeout did not close reciveData")
	}
	if time.Since(bstart) < 900*time.Millisecond {
		t.Fatal("reciveData closed before idle timeout")
	}
	_ = bsc.Close()
}

func TestClientDesignControlFramesAndAuth(t *testing.T) {
	// Default OnPing replies Pong once through control PingHandler.
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	c := covNewClient(40, cc, srv)
	c.SetAuth(true)
	pongCh := make(chan string, 2)
	sc.SetPongHandler(func(appData string) error {
		pongCh <- appData
		return nil
	})
	serverReadDone := make(chan struct{})
	go func() {
		defer close(serverReadDone)
		_ = sc.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, _ = sc.ReadMessage()
	}()
	before := c.GetHeartbeatTime()
	recvDone := make(chan struct{})
	go func() {
		c.reciveData()
		close(recvDone)
	}()
	if err := sc.WriteControl(websocket.PingMessage, []byte("pingdata"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-pongCh:
		if got != "pingdata" {
			t.Fatalf("pong data = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pong not received")
	}
	hb := c.GetHeartbeatTime()
	if !hb.After(before) {
		t.Fatal("ping did not update heartbeat time")
	}
	_ = sc.Close()
	<-serverReadDone
	<-recvDone
	_ = c.Close()

	// Custom OnPing error still triggers automatic Pong reply.
	pcc, psc, pcleanup := covWSPair(t)
	defer pcleanup()
	pc := covNewClient(41, pcc, covServer())
	pc.SetAuth(true)
	pc.OnPing = func(*[]byte) error { return errors.New("custom ping error") }
	pingErrCh := make(chan EventError, 1)
	pc.OnError = func(et EventError, err error) { pingErrCh <- et }
	pong2 := make(chan string, 1)
	psc.SetPongHandler(func(appData string) error {
		pong2 <- appData
		return nil
	})
	pdone := make(chan struct{})
	go func() {
		pc.reciveData()
		close(pdone)
	}()
	pReadDone := make(chan struct{})
	go func() {
		defer close(pReadDone)
		_ = psc.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, _ = psc.ReadMessage()
	}()
	if err := psc.WriteControl(websocket.PingMessage, []byte("p2"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-pong2:
		if got != "p2" {
			t.Fatalf("auto pong = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("auto pong not received")
	}
	select {
	case et := <-pingErrCh:
		if et != PING_ERROR {
			t.Fatalf("ping callback error event = %v", et)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ping callback error not reported")
	}
	_ = psc.Close()
	<-pReadDone
	<-pdone
	_ = pc.Close()

	// PingHandler closed-status branch: Pong fails with closed status, no report.
	qcc, qsc, qcleanup := covWSPair(t)
	defer qcleanup()
	qc := covNewClient(42, qcc, covServer())
	qc.OnPing = nil
	supportSetStatus(qc, CLOSED)
	if err := qsc.WriteControl(websocket.PingMessage, []byte("q"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := qsc.WriteMessage(websocket.BinaryMessage, []byte("after")); err != nil {
		t.Fatal(err)
	}
	_ = qcc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := qcc.ReadMessage()
	if err != nil || string(data) != "after" {
		t.Fatalf("closed-status ping handler read err=%v data=%q", err, data)
	}

	// PingHandler error branch: Pong fails while CONNECTED reports PING_ERROR.
	rcc, rsc, rcleanup := covWSPair(t)
	defer rcleanup()
	rc := covNewClient(43, rcc, covServer())
	rc.OnPing = nil
	rerr := make(chan EventError, 1)
	rc.OnError = func(et EventError, err error) { rerr <- et }
	rc.rwMutex.Lock()
	testSetClientConn(rc, nil)
	rc.rwMutex.Unlock()
	if err := rsc.WriteControl(websocket.PingMessage, []byte("r"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_ = rcc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := rcc.ReadMessage(); err == nil {
		t.Fatal("expected ping handler error")
	}
	select {
	case et := <-rerr:
		if et != PING_ERROR {
			t.Fatalf("ping handler error event = %v", et)
		}
	case <-time.After(time.Second):
		t.Fatal("ping handler error not reported")
	}

	// PongHandler: error report + heartbeat update, and nil callback branch.
	tcc, tsc, tcleanup := covWSPair(t)
	defer tcleanup()
	tc := covNewClient(44, tcc, covServer())
	tc.OnPong = func(*[]byte) error { return errors.New("pong cb") }
	terr := make(chan EventError, 1)
	tc.OnError = func(et EventError, err error) { terr <- et }
	tbefore := tc.GetHeartbeatTime()
	if err := tsc.WriteControl(websocket.PongMessage, []byte("po"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := tsc.WriteMessage(websocket.BinaryMessage, []byte("tail")); err != nil {
		t.Fatal(err)
	}
	_ = tcc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, data, err := tcc.ReadMessage(); err != nil || string(data) != "tail" {
		t.Fatalf("pong handler read err=%v data=%q", err, data)
	}
	select {
	case et := <-terr:
		if et != WS_READ_MESSAGE_ERROR {
			t.Fatalf("pong callback error event = %v", et)
		}
	case <-time.After(time.Second):
		t.Fatal("pong callback error not reported")
	}
	thb := tc.GetHeartbeatTime()
	if !thb.After(tbefore) {
		t.Fatal("pong did not update heartbeat time")
	}

	ucc, usc, ucleanup := covWSPair(t)
	defer ucleanup()
	uc := covNewClient(45, ucc, covServer())
	uc.OnPong = nil
	ubefore := uc.GetHeartbeatTime()
	if err := usc.WriteControl(websocket.PongMessage, []byte("po2"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := usc.WriteMessage(websocket.BinaryMessage, []byte("tail2")); err != nil {
		t.Fatal(err)
	}
	_ = ucc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, data, err := ucc.ReadMessage(); err != nil || string(data) != "tail2" {
		t.Fatalf("nil pong handler read err=%v data=%q", err, data)
	}
	uhb := uc.GetHeartbeatTime()
	if !uhb.After(ubefore) {
		t.Fatal("nil pong handler did not update heartbeat time")
	}
	_ = uc.Close()
}

func TestClientDesignAuthBranches(t *testing.T) {
	// Already authenticated AUTH is rejected.
	srv := covServer()
	c := covNewClient(50, nil, srv)
	c.SetAuth(true)
	gotErr := make(chan error, 1)
	c.OnError = func(et EventError, err error) {
		if et == DATA_SCHEMA_ERROR {
			gotErr <- err
		}
	}
	if c.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil) {
		t.Fatal("repeated AUTH should stop reading")
	}
	select {
	case err := <-gotErr:
		if !errors.Is(err, ErrAlreadyAuthenticated) {
			t.Fatalf("auth error = %v", err)
		}
	default:
		t.Fatal("expected DATA_SCHEMA_ERROR for repeated auth")
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("repeated auth status = %v", c.GetStatus())
	}

	// OnAuth error closes connection and stops reading.
	ecc, esc, ecleanup := covWSPair(t)
	defer ecleanup()
	esrv := covServer()
	esrv.OnAuth = func(*Client, *[]byte) error { return errors.New("auth failed") }
	ec := covNewClient(51, ecc, esrv)
	var es EventError
	ec.OnError = func(et EventError, err error) { es = et }
	if ec.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), ecc, nil) {
		t.Fatal("AUTH error should stop reading")
	}
	if es != AUTH_ERROR {
		t.Fatalf("AUTH error event = %v", es)
	}
	if ec.GetStatus() != CLOSED {
		t.Fatalf("AUTH error status = %v", ec.GetStatus())
	}
	_ = esc.Close()

	// AUTH success with IdleTimeout > 0 sets idle deadline.
	scc, ssc, scleanup := covWSPair(t)
	defer scleanup()
	isrv := covServer()
	isrv.config = &WSConfig{IdleTimeout: 1}
	isrv.OnAuth = func(c *Client, _ *[]byte) error {
		c.SetAuth(true)
		return nil
	}
	ic := covNewClient(52, scc, isrv)
	if !ic.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), scc, nil) {
		t.Fatal("AUTH success should continue")
	}
	if !ic.IsAuthenticated() {
		t.Fatal("client should be authenticated")
	}
	_ = ssc.Close()
	_ = ic.Close()

	// AUTH success with nil config clears read deadline.
	ncc, nsc, ncleanup := covWSPair(t)
	defer ncleanup()
	nsrv := covServer()
	nsrv.config = nil
	nsrv.OnAuth = func(c *Client, _ *[]byte) error {
		c.SetAuth(true)
		return nil
	}
	nc := covNewClient(53, ncc, nsrv)
	if !nc.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), ncc, nil) {
		t.Fatal("AUTH success nil config should continue")
	}
	_ = nsc.Close()
	_ = nc.Close()

	// reciveData handles real messages with unexported helper edges.
	var nilClient *Client
	nilClient.refreshReadDeadline(nil)
	noServerIdle := &Client{rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	noServerIdle.refreshReadDeadline(nil)
}

func TestClientDesignFinishCloseAfterPanicResources(t *testing.T) {
	// finishCloseAfterPanic closes conn and deletes from server clients with nil ServerMutex.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.serverMutex = nil
	c := covNewClient(60, cc, srv)
	srv.clients.Insert(c.ID, c)
	c.finishClosePanic(true, nil, nil, nil)
	if c.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c.GetStatus())
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("finishCloseAfterPanic should remove client")
	}
	if c.conn != nil {
		t.Fatal("finishCloseAfterPanic should clear Conn")
	}

	// closeInternal panic with existing close error joins errors.
	pcc, _, pcleanup := covWSPair(t)
	defer pcleanup()
	psrv := covServer()
	psrv.OnClosed = func(*Client) error { panic(errors.New("closed panic")) }
	pc := covNewClient(61, pcc, psrv)
	_ = pcc.Close()
	if err := pc.closeInternal(true); err == nil {
		t.Fatal("expected joined error from close panic")
	}
	if pc.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", pc.GetStatus())
	}
}

func TestClientDesignRefreshReadDeadlineNoIdle(t *testing.T) {
	// nil 客户端/nil 连接分支无副作用。
	var nilClient *Client
	nilClient.refreshReadDeadline(nil)
	if nilClient.idleTimeout() != 0 {
		t.Fatalf("nil client idleTimeout = %v, want 0", nilClient.idleTimeout())
	}

	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	c := &Client{conn: cc, rwMutex: new(sync.RWMutex), closedCh: make(chan struct{}), closeDone: make(chan struct{}), WSServer: &Server{}, connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	if c.idleTimeout() != 0 {
		t.Fatalf("idleTimeout = %v, want 0", c.idleTimeout())
	}
	// 先设置已过期读截止，NoIdle 路径必须将其清除为无截止，后续读取才能成功。
	if err := cc.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	c.refreshReadDeadline(cc)
	c.SetAuth(true)
	hb := make(chan struct{}, 1)
	c.OnHeartbeat = func(*[]byte) error {
		hb <- struct{}{}
		return nil
	}
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	if err := sc.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hb:
	case <-time.After(2 * time.Second):
		t.Fatal("no-idle refresh did not clear read deadline")
	}
	_ = sc.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData did not exit after peer close")
	}

	// 无 WSServer 客户端同样使用零空闲超时并清除连接读截止。
	ncc, nsc, ncleanup := covWSPair(t)
	defer ncleanup()
	noServerIdle := &Client{conn: ncc, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, (ncc != nil), "")}
	if noServerIdle.idleTimeout() != 0 {
		t.Fatalf("no-server idleTimeout = %v, want 0", noServerIdle.idleTimeout())
	}
	if err := ncc.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	noServerIdle.refreshReadDeadline(ncc)
	if err := nsc.WriteMessage(websocket.BinaryMessage, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if _, data, err := ncc.ReadMessage(); err != nil || string(data) != "ok" {
		t.Fatalf("refreshReadDeadline kept expired deadline: data=%q err=%v", data, err)
	}
	_ = nsc.Close()
	_ = c.Close()
}
