package ws

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
)

func callbackEnabledServer(timeoutSec, maxConc int) *Server {
	srv := covServer()
	srv.cfg = &WSConfig{
		CallbackControlEnabled: true,
		CallbackTimeoutSeconds: timeoutSec,
		CallbackMaxConcurrency: maxConc,
	}
	return srv
}

func TestCallbackControlHelperBranches(t *testing.T) {
	var nilSrv *Server
	if nilSrv.callbackControlEnabled() {
		t.Fatal("nil server callback control must be disabled")
	}
	if (&Server{}).callbackControlEnabled() {
		t.Fatal("server without config callback control must be disabled")
	}
	if (&Server{cfg: &WSConfig{}}).callbackControlEnabled() {
		t.Fatal("default callback control must be disabled")
	}
	if !(&Server{cfg: &WSConfig{CallbackControlEnabled: true}}).callbackControlEnabled() {
		t.Fatal("enabled callback control not detected")
	}

	if got := callbackMaxConcurrency(nil); got != 64 {
		t.Fatalf("default callback max concurrency = %d, want 64", got)
	}
	if got := callbackMaxConcurrency(&WSConfig{}); got != 64 {
		t.Fatalf("zero callback max concurrency = %d, want 64", got)
	}
	if got := callbackMaxConcurrency(&WSConfig{CallbackMaxConcurrency: 7}); got != 7 {
		t.Fatalf("configured callback max concurrency = %d, want 7", got)
	}

	if got := nilSrv.callbackTimeoutDuration(); got != 10*time.Second {
		t.Fatalf("nil server callback timeout = %v", got)
	}
	if got := (&Server{cfg: &WSConfig{}}).callbackTimeoutDuration(); got != 10*time.Second {
		t.Fatalf("zero callback timeout = %v", got)
	}
	if got := (&Server{cfg: &WSConfig{CallbackTimeoutSeconds: 3}}).callbackTimeoutDuration(); got != 3*time.Second {
		t.Fatalf("configured callback timeout = %v", got)
	}

	if nilSrv.callbackController() != nil {
		t.Fatal("disabled nil server must not create controller")
	}
	disabled := covServer()
	if disabled.callbackController() != nil {
		t.Fatal("disabled server must not create controller")
	}
	disabled.closeCallbackController()
	nilSrv.closeCallbackController()

	enabled := &Server{cfg: &WSConfig{CallbackControlEnabled: true}}
	ctrl := enabled.callbackController()
	if ctrl == nil || ctrl.Capacity() != 64 {
		t.Fatalf("enabled controller = %v", ctrl)
	}
	if enabled.callbackController() != ctrl {
		t.Fatal("callback controller must be reused")
	}
	enabled.closeCallbackController()
	if err := ctrl.Do(context.Background(), 0, func() {}); !errors.Is(err, callbackcontrol.ErrClosed) {
		t.Fatalf("closed controller Do = %v", err)
	}

	closedFirst := &Server{cfg: &WSConfig{CallbackControlEnabled: true, CallbackMaxConcurrency: 3}}
	closedFirst.closeCallbackController()
	closedCtrl := closedFirst.callbackController()
	if closedCtrl == nil || closedCtrl.Capacity() != 3 {
		t.Fatalf("closed-first controller = %v", closedCtrl)
	}
	if err := closedCtrl.Do(context.Background(), 0, func() {}); !errors.Is(err, callbackcontrol.ErrClosed) {
		t.Fatalf("closed-first controller Do = %v", err)
	}

	var nilClient *Client
	if nilClient.callbackSequencer() != nil {
		t.Fatal("nil client must not create sequencer")
	}
	nilClient.closeCallbackSequencer()
	if (&Client{}).callbackSequencer() != nil {
		t.Fatal("client without server must not create sequencer")
	}
	(&Client{}).closeCallbackSequencer()
	disabledClient := &Client{WSServer: disabled}
	if disabledClient.callbackSequencer() != nil {
		t.Fatal("disabled server must not create sequencer")
	}
	disabledClient.closeCallbackSequencer()

	preClosed := &Client{WSServer: &Server{cfg: &WSConfig{CallbackControlEnabled: true, CallbackTimeoutSeconds: 1, CallbackMaxConcurrency: 2}}}
	preClosed.closeCallbackSequencer()
	seq := preClosed.callbackSequencer()
	if seq == nil {
		t.Fatal("closed-before-create sequencer missing")
	}
	if err := seq.Do(context.Background(), 0, func() {}); !errors.Is(err, callbackcontrol.ErrClosed) {
		t.Fatalf("closed-before-create Do = %v", err)
	}

	srv := callbackEnabledServer(1, 2)
	c := covNewClient(1, nil, srv)
	seq1 := c.callbackSequencer()
	seq2 := c.callbackSequencer()
	if seq1 == nil || seq1 != seq2 {
		t.Fatal("sequencer must be lazily created and reused")
	}
	if err := seq1.Do(context.Background(), 0, func() {}); err != nil {
		t.Fatalf("sequencer Do = %v", err)
	}
	c.closeCallbackSequencer()
	if err := seq1.Do(context.Background(), 0, func() {}); !errors.Is(err, callbackcontrol.ErrClosed) {
		t.Fatalf("closed sequencer Do = %v", err)
	}

	// nil / no-server guards of inbound callback helper.
	nilClient.runInboundCallback("x", 0, func() error { return nil })
	(&Client{}).runInboundCallback("x", 0, func() error { return nil })
}

func TestCallbackControlStatsDisabledDefault(t *testing.T) {
	srv := covServer()
	st := srv.Stats()
	if st.CallbackActive != 0 || st.CallbackResidual != 0 || st.CallbackTimeouts != 0 ||
		st.CallbackAcquired != 0 || st.CallbackRejected != 0 {
		t.Fatalf("default callback stats = %+v", st)
	}
	if srv.callbackCtrl.Load() != nil {
		t.Fatal("default server must not create callback controller")
	}
	client := covNewClient(1, nil, srv)
	if client.callbackSeq != nil {
		t.Fatal("default client must not create callback sequencer")
	}
	_ = client.Close()
	if client.callbackSeq != nil {
		t.Fatal("disabled close must not create callback sequencer")
	}
}

func TestCallbackControlOnHandshakeEnabled(t *testing.T) {
	srv := covManualServer()
	srv.cfg = &WSConfig{CallbackControlEnabled: true, CallbackTimeoutSeconds: 1, CallbackMaxConcurrency: 2}
	var headerSet, inCallback, lockFree bool
	srv.OnHandshake = func(_ *http.Request, h Header) {
		inCallback = srv.inUserCallback()
		lock := srv.serverLock()
		lock.Lock()
		lock.Unlock()
		lockFree = true
		h.Set("X-Callback-Control", "ok")
		headerSet = true
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	tr := newTransport("ws://example.com/ws", "GET /ws", req.Header.Clone(), nil, req, "/ws")
	srv.invokeOnHandshake(req, tr)
	if !headerSet || !inCallback || !lockFree {
		t.Fatalf("OnHandshake state header=%v callback=%v lockFree=%v", headerSet, inCallback, lockFree)
	}
	if got := tr.ReplyHeaderHTTP().Get("X-Callback-Control"); got != "ok" {
		t.Fatalf("reply header = %q", got)
	}
	st := srv.Stats()
	if st.CallbackAcquired != 1 || st.CallbackActive != 0 || st.CallbackResidual != 0 ||
		st.CallbackTimeouts != 0 || st.CallbackRejected != 0 {
		t.Fatalf("OnHandshake stats = %+v", st)
	}

	// Panic isolation keeps existing logging/ignored-error semantics.
	var logBuf bytes.Buffer
	srv.logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	srv.OnHandshake = func(*http.Request, Header) { panic("handshake panic") }
	srv.invokeOnHandshake(req, tr)
	if !strings.Contains(logBuf.String(), "user callback panic recovered") {
		t.Fatalf("OnHandshake panic log = %q", logBuf.String())
	}
	st = srv.Stats()
	if st.CallbackAcquired != 2 || st.CallbackActive != 0 {
		t.Fatalf("OnHandshake panic stats = %+v", st)
	}
}

func TestCallbackControlOnHandshakeTimeoutAndClose(t *testing.T) {
	srv := covManualServer()
	srv.cfg = &WSConfig{CallbackControlEnabled: true, CallbackTimeoutSeconds: 1, CallbackMaxConcurrency: 2}
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	srv.OnHandshake = func(*http.Request, Header) {
		close(started)
		<-release
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	tr := newTransport("ws://example.com/ws", "GET /ws", req.Header.Clone(), nil, req, "/ws")
	begin := time.Now()
	srv.invokeOnHandshake(req, tr)
	elapsed := time.Since(begin)
	if elapsed < 800*time.Millisecond {
		t.Fatalf("OnHandshake timeout returned too early: %v", elapsed)
	}
	<-started
	var lastStats ServerStats
	deadline := time.Now().Add(5 * time.Second)
	for {
		lastStats = srv.Stats()
		if lastStats.CallbackTimeouts == 1 && lastStats.CallbackResidual == 1 && lastStats.CallbackActive == 1 && lastStats.CallbackAcquired == 1 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("OnHandshake timeout stats did not settle: %+v", lastStats)
		}
		time.Sleep(2 * time.Millisecond)
	}
	releaseFn()
	waitForCondition(t, 2*time.Second, func() bool {
		st := srv.Stats()
		return st.CallbackResidual == 0 && st.CallbackActive == 0
	}, "OnHandshake residual did not drain")

	// Closed controller rejects subsequent callbacks and counts Rejected.
	closedSrv := covManualServer()
	closedSrv.cfg = &WSConfig{CallbackControlEnabled: true, CallbackTimeoutSeconds: 1, CallbackMaxConcurrency: 1}
	ran := false
	closedSrv.OnHandshake = func(*http.Request, Header) { ran = true }
	closedSrv.closeCallbackController()
	closedSrv.invokeOnHandshake(req, tr)
	if ran {
		t.Fatal("OnHandshake callback ran after controller close")
	}
	if st := closedSrv.Stats(); st.CallbackRejected != 1 || st.CallbackAcquired != 0 {
		t.Fatalf("closed controller stats = %+v", st)
	}
}

func TestCallbackControlOnHandshakeBoundedConcurrency(t *testing.T) {
	srv := covManualServer()
	srv.cfg = &WSConfig{CallbackControlEnabled: true, CallbackTimeoutSeconds: 3, CallbackMaxConcurrency: 1}
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	var active, maxActive atomic.Int32
	var calls atomic.Int32
	srv.OnHandshake = func(*http.Request, Header) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-firstRelease
		}
		active.Add(-1)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	makeTr := func() *Transport {
		return newTransport("ws://example.com/ws", "GET /ws", req.Header.Clone(), nil, req, "/ws")
	}
	firstDone := make(chan struct{})
	go func() {
		srv.invokeOnHandshake(req, makeTr())
		close(firstDone)
	}()
	<-firstStarted
	secondDone := make(chan struct{})
	go func() {
		srv.invokeOnHandshake(req, makeTr())
		close(secondDone)
	}()
	waitGoroutineStackContains(t, "callbackcontrol.(*Gate).", 1, 2*time.Second, "second OnHandshake did not block on Gate")
	if calls.Load() != 1 {
		t.Fatalf("second OnHandshake entered despite capacity 1: calls=%d", calls.Load())
	}
	close(firstRelease)
	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("first OnHandshake did not finish")
	}
	select {
	case <-secondDone:
	case <-time.After(2 * time.Second):
		t.Fatal("second OnHandshake did not finish")
	}
	if maxActive.Load() != 1 {
		t.Fatalf("max concurrent OnHandshake = %d, want 1", maxActive.Load())
	}
	st := srv.Stats()
	if st.CallbackAcquired != 2 || st.CallbackActive != 0 || st.CallbackRejected != 0 {
		t.Fatalf("bounded concurrency stats = %+v", st)
	}
}

func TestCallbackControlInboundCallbacksEnabled(t *testing.T) {
	srv := callbackEnabledServer(1, 4)
	var lockFree, inCallback atomic.Bool
	errEvents := make(chan EventError, 16)
	errsSeen := make(chan error, 16)
	sentinel := errors.New("cb sentinel")
	checkContext := func() {
		inCallback.Store(srv.inUserCallback())
		lock := srv.serverLock()
		lock.Lock()
		lock.Unlock()
		lockFree.Store(true)
	}

	c := covNewClient(10, nil, srv)
	c.SetAuth(true)
	c.OnError = func(et EventError, err error) {
		errEvents <- et
		errsSeen <- err
	}
	eventPayload := func(name string) []byte {
		return emitEventFrame(t, EventMessage{EventName: name, Data: []byte("d")})
	}
	var calls atomic.Int32
	srv.OnEventMessage = func(*Client, *EventMessage) error {
		calls.Add(1)
		checkContext()
		return sentinel
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, eventPayload("evt")), nil, nil) {
		t.Fatal("binary SYS event should continue")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("event callback error event = %v", et)
	}
	if err := <-errsSeen; !errors.Is(err, sentinel) {
		t.Fatalf("event callback error = %v", err)
	}
	if !c.handleMessageWithScope(websocket.TextMessage, eventPayload("evt"), nil, nil) {
		t.Fatal("text event should continue")
	}
	if err := <-errsSeen; !errors.Is(err, sentinel) {
		t.Fatalf("text event callback error = %v", err)
	}
	if !inCallback.Load() || !lockFree.Load() {
		t.Fatalf("inbound callback tracking/context callback=%v lockFree=%v", inCallback.Load(), lockFree.Load())
	}

	// Panic isolation reports CALLBACK_ERROR.
	srv.OnEventMessage = func(*Client, *EventMessage) error {
		calls.Add(1)
		panic("inbound panic")
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, eventPayload("panic")), nil, nil) {
		t.Fatal("panic event should continue")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("panic event = %v", et)
	}
	if err := <-errsSeen; err == nil || !strings.Contains(err.Error(), "inbound panic") {
		t.Fatalf("panic callback error = %v", err)
	}

	// Legacy Sys/Text callbacks also pass through the sequencer/controller path.
	srv.OnEventMessage = nil
	srv.OnSystemMessage = func(*Client, string, *[]byte) error {
		calls.Add(1)
		return nil
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, eventPayload("sys")), nil, nil) {
		t.Fatal("system message should continue")
	}
	srv.OnTextMessage = func(*Client, string, *[]byte) error {
		calls.Add(1)
		return nil
	}
	if !c.handleMessageWithScope(websocket.TextMessage, eventPayload("text"), nil, nil) {
		t.Fatal("text message should continue")
	}
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		calls.Add(1)
		return nil
	})
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(120), []byte("x")), nil, nil) {
		t.Fatal("binary message should continue")
	}
	if calls.Load() != 6 {
		t.Fatalf("inbound controlled callback calls = %d, want 6", calls.Load())
	}
	st := srv.Stats()
	if st.CallbackAcquired != 6 || st.CallbackActive != 0 || st.CallbackResidual != 0 ||
		st.CallbackTimeouts != 0 || st.CallbackRejected != 0 {
		t.Fatalf("inbound callback stats = %+v", st)
	}
}

func TestCallbackControlInboundTimeoutResidualOrder(t *testing.T) {
	srv := callbackEnabledServer(1, 2)
	c := covNewClient(11, nil, srv)
	c.SetAuth(true)
	started := make(chan struct{})
	release := make(chan struct{})
	var firstFinished, secondRan atomic.Bool
	var orderMu sync.Mutex
	var order []string
	srv.OnEventMessage = func(_ *Client, msg *EventMessage) error {
		if msg.EventName == "first" {
			close(started)
			<-release
			orderMu.Lock()
			order = append(order, "first")
			orderMu.Unlock()
			firstFinished.Store(true)
			return nil
		}
		secondRan.Store(true)
		orderMu.Lock()
		order = append(order, "second")
		orderMu.Unlock()
		return nil
	}
	firstPayload := emitEventFrame(t, EventMessage{EventName: "first"})
	secondPayload := emitEventFrame(t, EventMessage{EventName: "second"})

	firstDone := make(chan bool, 1)
	go func() {
		firstDone <- c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, firstPayload), nil, nil)
	}()
	<-started
	waitForCondition(t, 3*time.Second, func() bool {
		return srv.Stats().CallbackTimeouts == 1
	}, "first inbound callback did not time out")
	if !<-firstDone {
		t.Fatal("timed-out message handling should continue")
	}
	st := srv.Stats()
	if st.CallbackTimeouts != 1 || st.CallbackResidual != 1 || st.CallbackActive != 1 || st.CallbackAcquired != 1 {
		t.Fatalf("timeout residual stats = %+v", st)
	}
	if firstFinished.Load() {
		t.Fatal("timeout must not preempt running callback")
	}

	secondDone := make(chan bool, 1)
	go func() {
		secondDone <- c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, secondPayload), nil, nil)
	}()
	waitGoroutineStackContains(t, "callbackcontrol.(*Sequencer).Do", 1, 2*time.Second, "second message did not queue on Sequencer")
	if secondRan.Load() {
		t.Fatal("second callback ran before residual predecessor finished")
	}
	close(release)
	select {
	case ok := <-secondDone:
		if !ok {
			t.Fatal("second message handling should continue")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("second callback did not run after residual drain")
	}
	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "first" || gotOrder[1] != "second" {
		t.Fatalf("callback order = %v, want [first second]", gotOrder)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		st := srv.Stats()
		return st.CallbackResidual == 0 && st.CallbackActive == 0
	}, "residual did not drain")
	st = srv.Stats()
	if st.CallbackAcquired != 2 || st.CallbackTimeouts != 1 || st.CallbackRejected != 0 {
		t.Fatalf("final timeout stats = %+v", st)
	}
}

func TestCallbackControlInboundCloseRejectsSequencer(t *testing.T) {
	srv := callbackEnabledServer(5, 2)
	c := covNewClient(12, nil, srv)
	c.SetAuth(true)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls, finished atomic.Int32
	srv.OnEventMessage = func(*Client, *EventMessage) error {
		calls.Add(1)
		close(started)
		<-release
		finished.Add(1)
		return nil
	}
	payload := emitEventFrame(t, EventMessage{EventName: "block"})
	firstDone := make(chan bool, 1)
	go func() {
		firstDone <- c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, payload), nil, nil)
	}()
	<-started

	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Client.Close blocked on running callback/sequencer")
	}

	begin := time.Now()
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, payload), nil, nil) {
		t.Fatal("message after close should continue")
	}
	if elapsed := time.Since(begin); elapsed > time.Second {
		t.Fatalf("closed sequencer rejected message too slowly: %v", elapsed)
	}
	if calls.Load() != 1 {
		t.Fatalf("closed sequencer executed callback: calls=%d", calls.Load())
	}
	if finished.Load() != 0 {
		t.Fatal("close must not preempt running callback")
	}
	close(release)
	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("running callback did not finish after release")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return finished.Load() == 1 && srv.Stats().CallbackActive == 0
	}, "running residual callback did not finish")
	st := srv.Stats()
	if st.CallbackAcquired != 1 || st.CallbackRejected != 1 || st.CallbackTimeouts != 0 {
		t.Fatalf("close rejection stats = %+v", st)
	}
}

func TestCallbackControlUpgradeHTTPIntegration(t *testing.T) {
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.CallbackControlEnabled = true
	cfg.CallbackTimeoutSeconds = 1
	cfg.CallbackMaxConcurrency = 2
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnHandshake = func(_ *http.Request, h Header) {
			h.Set("X-B17b", "enabled")
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()
	defer resp.Body.Close()
	if got := resp.Header.Get("X-B17b"); got != "enabled" {
		t.Fatalf("handshake header = %q, want enabled", got)
	}
	st := srv.Stats()
	if st.CallbackAcquired != 1 || st.CallbackActive != 0 || st.CallbackResidual != 0 {
		t.Fatalf("integration callback stats = %+v", st)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Stop(ctx)
}

func TestCallbackControlUpgradeHTTPAbortOnHandshakeFailure(t *testing.T) {
	// 超时：必须中止升级（504），避免残留 OnHandshake 与升级读取 ReplyHeader 并发。
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.CallbackControlEnabled = true
	cfg.CallbackTimeoutSeconds = 1
	cfg.CallbackMaxConcurrency = 2
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnHandshake = func(*http.Request, Header) {
			<-release
		}
	}, nil)
	if err == nil {
		t.Cleanup(releaseFn)
	}
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatal("dial should fail when OnHandshake times out")
	}
	if resp == nil || resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("timeout response = %#v, want 504", resp)
	}
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	releaseFn()
	waitForCondition(t, 5*time.Second, func() bool {
		st := srv.Stats()
		return st.CallbackTimeouts == 1 && st.CallbackResidual == 0 && st.CallbackActive == 0
	}, "timed out handshake callback did not drain")

	// 已关闭/拒绝：同样中止升级（503），不继续 Upgrade。
	closedCfg := covValidConfig()
	closedCfg.AllowAllOrigins = true
	closedCfg.CallbackControlEnabled = true
	closedCfg.CallbackTimeoutSeconds = 1
	closedCfg.CallbackMaxConcurrency = 1
	closedSrv, err := NewServer(context.Background(), closedCfg, covDiscardLogger(), func(s *Server) {
		s.OnHandshake = func(*http.Request, Header) {
			t.Error("OnHandshake must not run after controller close")
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closedSrv.closeCallbackController()
	tsClosed := httptest.NewServer(http.HandlerFunc(closedSrv.UpgradeHTTP))
	defer tsClosed.Close()
	conn, resp, err = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(tsClosed.URL, "http"), nil)
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatal("dial should fail when callback controller is closed")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("closed response = %#v, want 503", resp)
	}
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	if st := closedSrv.Stats(); st.CallbackRejected != 1 || st.CallbackAcquired != 0 {
		t.Fatalf("closed handshake stats = %+v", st)
	}
}
