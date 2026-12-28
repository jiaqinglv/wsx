package connect

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

type panicErrContext struct{}

func (panicErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (panicErrContext) Done() <-chan struct{}       { return nil }
func (panicErrContext) Err() error                  { panic("err panic") }
func (panicErrContext) Value(any) any               { return nil }

type readGateConn struct {
	net.Conn
	once    sync.Once
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *readGateConn) Read(p []byte) (int, error) {
	if c.armed.Load() {
		c.once.Do(func() {
			close(c.entered)
			<-c.release
		})
	}
	return c.Conn.Read(p)
}

func TestConnectStartLifecycleAndCloseBoundaries(t *testing.T) {
	t.Run("constructor does not auto listen and callbacks set before Start", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ID:              100,
			Name:            "lifecycle",
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		serverConn := <-ts.newConn
		raw, err := json.Marshal(ws.EventMessage{EventName: "early", Data: []byte("ok")})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatal(err)
		}
		c.rwMutex.RLock()
		listenDone := c.listenDone
		c.rwMutex.RUnlock()
		if listenDone != nil {
			t.Fatal("constructor must not start listeners")
		}
		eventCh := make(chan string, 1)
		closedCh := make(chan struct{}, 1)
		rec := &connectCovErrRecorder{}
		c.On("early", func(data *[]byte) error {
			if data != nil {
				eventCh <- string(*data)
			}
			return nil
		})
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
		c.OnError = rec.record
		c.OnClose = func(int64, string) error {
			select {
			case closedCh <- struct{}{}:
			default:
			}
			return nil
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("second Start should be idempotent: %v", err)
		}
		select {
		case got := <-eventCh:
			if got != "ok" {
				t.Fatalf("event data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("event written before Start was not delivered")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		select {
		case <-closedCh:
		default:
			t.Fatal("OnClose should run on explicit Close")
		}
		if err := c.Start(); !errors.Is(err, errConnectionClosed) {
			t.Fatalf("Start after Close err=%v", err)
		}
	})

	t.Run("Start error branches", func(t *testing.T) {
		var nilClient *ClientConnect
		if err := nilClient.Start(); err == nil {
			t.Fatal("nil Start should fail")
		}
		if err := (&ClientConnect{}).Start(); err == nil {
			t.Fatal("zero Start should fail")
		}
		closedCh := make(chan struct{})
		close(closedCh)
		manual := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: closedCh}
		if err := manual.Start(); !errors.Is(err, errConnectionClosed) {
			t.Fatalf("closed Start err=%v", err)
		}

		ts := newTestWSServer(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{ConnectUrl: ts.wsURL}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		cancel()
		if conn, status := c.getConn(); conn == nil || status != ws.CONNECTED {
			t.Fatal("watchContext must not close client before Start")
		}
		if err := c.Start(); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx Start err=%v", err)
		}
		_ = c.Close()

		c2, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			t.Fatalf("second dial failed: %v", err)
		}
		c2.baseContext = panicErrContext{}
		if err := c2.Start(); err != nil {
			t.Fatalf("panic context Err should be isolated, got %v", err)
		}
		if err := c2.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		connectCovWaitClient(t, c2)
	})

	t.Run("Close reentrant, wait timeout and nil helpers", func(t *testing.T) {
		reentrant := connectCovManualClient()
		var innerErr error
		reentrant.OnClose = func(int64, string) error {
			innerErr = reentrant.Close()
			return nil
		}
		if err := reentrant.Close(); err != nil {
			t.Fatalf("outer Close err=%v", err)
		}
		if !errors.Is(innerErr, ws.ErrCloseInProgress) {
			t.Fatalf("reentrant Close err=%v", innerErr)
		}

		blocked := connectCovManualClient()
		entered := make(chan struct{})
		release := make(chan struct{})
		blocked.OnClose = func(int64, string) error {
			close(entered)
			<-release
			return nil
		}
		first := make(chan error, 1)
		go func() { first <- blocked.Close() }()
		<-entered
		waitCtx, cancelWait := context.WithCancel(context.Background())
		cancelWait()
		if err := blocked.CloseContext(waitCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("CloseContext canceled err=%v", err)
		}
		close(release)
		if err := <-first; err != nil {
			t.Fatalf("first Close err=%v", err)
		}

		if err := waitCloseDone(nil, make(chan struct{}), time.Millisecond); !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("waitCloseDone timeout err=%v", err)
		}
		var nilClient *ClientConnect
		if owner, _ := nilClient.beginClose(); owner {
			t.Fatal("nil beginClose should not own")
		}
		if owner, _ := (&ClientConnect{}).beginClose(); owner {
			t.Fatal("zero beginClose should not own")
		}
		if err := nilClient.closeResult(); err != nil {
			t.Fatalf("nil closeResult err=%v", err)
		}
		if err := (&ClientConnect{}).closeResult(); err != nil {
			t.Fatalf("zero closeResult err=%v", err)
		}
		if ch := nilClient.closeDoneChan(); ch != nil {
			t.Fatal("nil closeDoneChan should be nil")
		}
		if ch := (&ClientConnect{}).closeDoneChan(); ch != nil {
			t.Fatal("zero closeDoneChan should be nil")
		}
		zero := &ClientConnect{}
		if err := zero.finishClose(closeState{}, nil); err != nil {
			t.Fatalf("zero finishClose err=%v", err)
		}
		nilClient.markAuthReady()
		zeroAuth := &ClientConnect{}
		zeroAuth.markAuthReady()
		if !zeroAuth.authReady {
			t.Fatal("zero markAuthReady should mark ready")
		}
	})
}

func TestConnectErrorIsolationReentrantAndPanics(t *testing.T) {
	t.Run("reportError reentrant and persistent panic", func(t *testing.T) {
		c := connectCovManualClient()
		var calls atomic.Int32
		c.OnError = func(et ws.EventError, err error) {
			calls.Add(1)
			if et == ws.CLOSE_ERROR {
				c.reportError(ws.RECOVER_ERROR, errors.New("nested"))
			}
			panic("always panic")
		}
		for i := 0; i < 3; i++ {
			c.reportError(ws.CLOSE_ERROR, errors.New("boom"))
		}
		if calls.Load() != 3 {
			t.Fatalf("OnError calls = %d, want 3", calls.Load())
		}
	})

	t.Run("callback panic isolation across handlers", func(t *testing.T) {
		c := connectCovManualClient()
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		c.OnAuth = func(*[]byte) error { panic("auth panic") }
		c.OnHeartbeat = func(*[]byte) error { panic("heartbeat panic") }
		c.OnPing = func(*[]byte) error { panic("ping panic") }
		c.OnPong = func(*[]byte) error { panic("pong panic") }
		c.OnReConnect = func(*[]byte) error { panic("reconnect panic") }
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { panic("binary panic") }
		payload := []byte("p")
		for _, typ := range []ws.ClientMessageType{ws.AUTH, ws.HEARTBEAT, ws.PING, ws.PONG, ws.RES_CONNECT} {
			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, payload)) {
				t.Fatalf("panic in %v should not stop loop", typ)
			}
		}
		if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.ClientMessageType(99), payload)) {
			t.Fatal("panic in OnBinaryMessage should not stop loop")
		}
		// OnReConnect handler panic should be reported as RECOVER_ERROR.
		if !rec.has(ws.RECOVER_ERROR) {
			t.Fatalf("expected RECOVER_ERROR reports, got %v", rec.errs)
		}
		if _, status := c.getConn(); c.isClosedStatus(status) {
			t.Fatal("client should remain open after isolated callback panics")
		}
	})
}

func TestConnectHandleMessageCoverageAndStrictEvents(t *testing.T) {
	t.Run("nil client and whitelist branches", func(t *testing.T) {
		var nilClient *ClientConnect
		if nilClient.handleMessage(websocket.TextMessage, nil) {
			t.Fatal("nil client handleMessage should return false")
		}
		if (&ClientConnect{}).handleMessage(websocket.TextMessage, nil) {
			t.Fatal("zero client handleMessage should return false")
		}
		closed := connectCovManualClient()
		closed.status = ws.CLOSED
		if closed.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.RES_CONNECT, nil)) {
			t.Fatal("closed client should discard RES_CONNECT")
		}
		if _, status := closed.getConn(); status != ws.CLOSED {
			t.Fatalf("closed status changed to %v", status)
		}

		c := connectCovManualClient()
		c.malformedFramePolicy = "lenient"
		c.eventNameWhitelist = []string{"allowed", "local"}
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		c.On("allowed", func(*[]byte) error { return nil })
		allowedRaw, _ := json.Marshal(ws.EventMessage{EventName: "allowed"})
		deniedRaw, _ := json.Marshal(ws.EventMessage{EventName: "denied"})
		if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, allowedRaw)) {
			t.Fatal("allowed event should continue")
		}
		if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, deniedRaw)) {
			t.Fatal("denied event should continue")
		}
		if !c.handleMessage(websocket.TextMessage, deniedRaw) {
			t.Fatal("denied text event should continue")
		}
		if !rec.has(ws.DATA_SCHEMA_ERROR) {
			t.Fatal("expected DATA_SCHEMA_ERROR for denied events")
		}

		// RES_CONNECT with nil handler on connected client is a no-op path.
		c.OnReConnect = nil
		if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.RES_CONNECT, nil)) {
			t.Fatal("RES_CONNECT should continue")
		}
		if _, status := c.getConn(); status != ws.CONNECTED {
			t.Fatalf("status=%v", status)
		}

		// Event resolver miss falls back to local event table.
		c.eventResolver = func(string) *ws.ClientEvent { return nil }
		localCalled := false
		c.On("local", func(*[]byte) error { localCalled = true; return nil })
		localRaw, _ := json.Marshal(ws.EventMessage{EventName: "local"})
		_ = c.handleMessage(websocket.TextMessage, localRaw)
		if !localCalled {
			t.Fatal("local event should be dispatched when resolver misses")
		}
		if err := c.Emit("missing", nil); !errors.Is(err, ws.ErrEventNotFound) {
			t.Fatalf("Emit missing err=%v", err)
		}
	})

	t.Run("heartbeat nil conn and receive loop false branch", func(t *testing.T) {
		manual := connectCovManualClient()
		manual.conn = nil
		if err := manual.Heartbeat(); err != nil {
			t.Fatalf("Heartbeat nil conn err=%v", err)
		}

		// Force handleMessage to observe CLOSED after ReadMessage returns.
		ts := newTestWSServer(t, nil)
		gate := &readGateConn{entered: make(chan struct{}), release: make(chan struct{})}
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				gate.Conn = conn
				return gate, nil
			},
		}
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: ts.wsURL,
			Dialer:     dialer,
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		gate.armed.Store(true)
		serverConn := <-ts.newConn
		defer serverConn.Close()
		frame := connectCovRawFrame(ws.ClientMessageType(100), []byte("x"))
		if err := serverConn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.reciveData()
		}()
		select {
		case <-gate.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("read gate not entered")
		}
		c.rwMutex.Lock()
		c.status = ws.CLOSED
		c.rwMutex.Unlock()
		close(gate.release)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("reciveData did not exit on closed handleMessage result")
		}
	})

	t.Run("reciveData recover via resolver panic", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(t, context.Background(), &ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true})
		serverConn := <-ts.newConn
		defer serverConn.Close()
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		c.eventResolver = func(string) *ws.ClientEvent { panic("resolver panic") }
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.reciveData()
		}()
		raw, _ := json.Marshal(ws.EventMessage{EventName: "evt"})
		frame, _ := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("reciveData did not exit after resolver panic")
		}
		if !rec.has(ws.RECOVER_ERROR) {
			t.Fatal("expected RECOVER_ERROR from reciveData panic")
		}
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatal("client should close after reciveData panic")
		}
	})

	t.Run("strict event parser and helpers", func(t *testing.T) {
		if got := parseGoroutineID(""); got != 0 {
			t.Fatalf("parseGoroutineID empty = %d", got)
		}
		if got := parseGoroutineID("goroutine 42 [running]:"); got != 42 {
			t.Fatalf("parseGoroutineID = %d", got)
		}
		if safeContextErr(nil) != nil {
			t.Fatal("safeContextErr(nil) should be nil")
		}
		if safeContextErr(context.Background()) != nil {
			t.Fatal("safeContextErr(background) should be nil")
		}
		if safeContextErr(panicErrContext{}) != nil {
			t.Fatal("safeContextErr panic should be isolated")
		}

		if got := redactURL("ws://example.com/ws/abcdefghijklmnop"); strings.Contains(got, "abcdefghijklmnop") {
			t.Fatalf("long path not redacted: %q", got)
		}
		if got := redactURL("ws://example.com/token/abc"); strings.Contains(got, "abc") {
			t.Fatalf("token path segment not redacted: %q", got)
		}
		if got := redactURL("ws://example.com/tokensecretx"); strings.Contains(got, "tokensecretx") {
			t.Fatalf("marker path not redacted: %q", got)
		}
		if got := redactURL("ws://example.com/a=b"); strings.Contains(got, "a=b") {
			t.Fatalf("param path not redacted: %q", got)
		}
		if !segmentMarksFollowingSecret("token") || segmentMarksFollowingSecret("path") {
			t.Fatal("segmentMarksFollowingSecret results mismatch")
		}
		if err := redactError(nil, "ws://example.com"); err != nil {
			t.Fatalf("redactError(nil) = %v", err)
		}
		cause := errors.New("dial ws://user:pass@example.com/ws/abcdefghijklmnop?token=secret failed")
		red := redactError(cause, "ws://user:pass@example.com/ws/abcdefghijklmnop?token=secret")
		if red.Error() == cause.Error() || strings.Contains(red.Error(), "secret") || !errors.Is(red, cause) {
			t.Fatalf("redactError mismatch: %v", red)
		}
		var re *redactedError
		if !errors.As(red, &re) {
			t.Fatalf("redactedError type mismatch: %v", red)
		}
		causeView := re.Unwrap()
		if causeView == nil || causeView == cause || !errors.Is(causeView, cause) {
			t.Fatalf("redactedError safe unwrap mismatch: %v", red)
		}
		if strings.Contains(causeView.Error(), "secret") {
			t.Fatalf("redactedError safe unwrap leaked secret: %v", causeView)
		}
		unchanged := errors.New("plain")
		if got := redactError(unchanged, "ws://example.com/socket"); got != unchanged {
			t.Fatalf("unchanged error should return original: %v", got)
		}
		if got := redactLogError(errors.New("retry 1 token=1 failed"), "ws://example.com/socket"); got != "retry 1 token=REDACTED failed" {
			t.Fatalf("short query value redaction corrupted text: %q", got)
		}

		for _, name := range []string{"", "   ", strings.Repeat("a", 257), string([]byte{0xff}), "bad\x00name"} {
			if err := ws.ValidateEventName(name); err == nil || !errors.Is(err, ws.ErrInvalidMessage) {
				t.Fatalf("ValidateEventName(%q) err=%v", name, err)
			}
		}
		if err := ws.ValidateEventName("ok"); err != nil {
			t.Fatalf("ValidateEventName(ok) = %v", err)
		}
		for _, raw := range [][]byte{
			nil,
			[]byte("{"),
			[]byte(`{"event_name":"e","unknown":1}`),
			[]byte(`{"event_name":"e"} {}`),
			[]byte(`{"event_name":"e"} x`),
		} {
			if _, err := ws.ParseEventMessage(raw); err == nil || !errors.Is(err, ws.ErrInvalidMessage) {
				t.Fatalf("ParseEventMessage(%q) err=%v", raw, err)
			}
		}
		if _, err := ws.ParseEventMessage([]byte(`{"event_name":"e","data":"aGVsbG8="}`)); err != nil {
			t.Fatalf("valid event parse err=%v", err)
		}
		if !ws.EventNameAllowed(nil, "x") || !ws.EventNameAllowed([]string{"x"}, "x") || ws.EventNameAllowed([]string{"y"}, "x") {
			t.Fatal("EventNameAllowed mismatch")
		}

		// safe logger helpers must tolerate a panicking handler.
		badLogger := slog.New(panicHandler{})
		safeLogPanic(badLogger, "test", "panic", []byte("stack"))
		safeLogError(badLogger, "test")
		safeLogInfo(badLogger, "test")
	})
}

type panicHandler struct{}

func (panicHandler) Enabled(context.Context, slog.Level) bool { return true }
func (panicHandler) Handle(context.Context, slog.Record) error {
	panic("log panic")
}
func (h panicHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h panicHandler) WithGroup(string) slog.Handler      { return h }

func TestConnectLocksDoNotBlockControlOrCallbacks(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c := connectCovDial(t, context.Background(), &ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true})
	defer c.Close()
	callbackCh := make(chan struct{}, 1)
	c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error {
		select {
		case callbackCh <- struct{}{}:
		default:
		}
		return nil
	}
	c.sendMutex.Lock()
	defer c.sendMutex.Unlock()

	done := make(chan error, 1)
	go func() {
		if err := c.Ping("p"); err != nil {
			done <- err
			return
		}
		if err := c.Pong("q"); err != nil {
			done <- err
			return
		}
		c.On("evt", func(*[]byte) error { return nil })
		_ = c.Emit("evt", nil)
		c.Off("evt")
		if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.ClientMessageType(100), []byte("x"))) {
			done <- errors.New("handleMessage returned false")
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("control/callback path blocked or failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control/callback path blocked by SendMutex")
	}
	select {
	case <-callbackCh:
	case <-time.After(time.Second):
		t.Fatal("OnBinaryMessage not invoked")
	}
}

func TestClientServerCoverageAndZombieProtection(t *testing.T) {
	t.Run("helper branches", func(t *testing.T) {
		ctx := context.Background()
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := validateNewClientState(canceled, &ClientConnect{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("validate canceled err=%v", err)
		}
		if err := validateNewClientState(ctx, nil); err == nil {
			t.Fatal("validate nil client should fail")
		}
		closed := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex)}
		if err := validateNewClientState(ctx, closed); err == nil {
			t.Fatal("validate closed client should fail")
		}
		open := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex)}
		if err := validateNewClientState(ctx, open); err != nil {
			t.Fatalf("validate open client err=%v", err)
		}

		var nilClient *ClientConnect
		if !nilClient.closeComplete() {
			t.Fatal("nil closeComplete should be true")
		}
		if !(&ClientConnect{}).closeComplete() {
			t.Fatal("zero closeComplete should be true")
		}
		if !closed.closeComplete() {
			t.Fatal("closed status closeComplete should be true")
		}
		if open.closeComplete() {
			t.Fatal("connected status closeComplete should be false")
		}
		openDone := &ClientConnect{rwMutex: new(sync.RWMutex), closeDone: make(chan struct{})}
		if openDone.closeComplete() {
			t.Fatal("open closeDone should be false")
		}
		close(openDone.closeDone)
		if !openDone.closeComplete() {
			t.Fatal("closed closeDone should be true")
		}

		manualClosed := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex)}
		if err := closeClientWithContextLogger(nil, manualClosed, nil); err != nil {
			t.Fatalf("nil ctx close closed client err=%v", err)
		}
		manualOpen := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
		if err := closeClientWithContextLogger(context.Background(), manualOpen, nil); err != nil {
			t.Fatalf("close open manual client err=%v", err)
		}
	})

	t.Run("NewClientConnect lifecycle and no-auth heartbeat", func(t *testing.T) {
		authFrames := atomic.Int32{}
		heartbeatCh := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType != websocket.BinaryMessage || len(data) < 4 {
				return
			}
			switch ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) {
			case ws.AUTH:
				authFrames.Add(1)
			case ws.HEARTBEAT:
				select {
				case heartbeatCh <- struct{}{}:
				default:
				}
			}
		})
		var server WebSocketClientServer
		if err := server.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		c, err := server.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 10 * time.Millisecond, ProtocolVersion: "v1"}, nil, nil)
		if err != nil {
			t.Fatalf("NewClientConnect nil auth failed: %v", err)
		}
		if c.listenDone != nil {
			t.Fatal("NewClientConnect must not auto-start listeners")
		}
		serverConn := <-ts.newConn
		gotBinary := make(chan struct{}, 1)
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error {
			select {
			case gotBinary <- struct{}{}:
			default:
			}
			return nil
		}
		frame := connectCovRawFrame(ws.ClientMessageType(100), []byte("x"))
		if err := serverConn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
			t.Fatal(err)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		select {
		case <-gotBinary:
		case <-time.After(2 * time.Second):
			t.Fatal("message before/after Start not delivered")
		}
		select {
		case <-heartbeatCh:
		case <-time.After(2 * time.Second):
			t.Fatal("no-auth client heartbeat did not start")
		}
		if authFrames.Load() != 0 {
			t.Fatalf("nil auth should not send AUTH frame, got %d", authFrames.Load())
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		waitFor(t, time.Second, func() bool {
			server.RWMutex.RLock()
			defer server.RWMutex.RUnlock()
			return len(server.Clients) == 0
		}, "client not removed after close")
		if err := server.Stop(context.Background()); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	})

	t.Run("auth send failure and zombie ctx cancellation", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var s WebSocketClientServer
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		conf := &ClientConfig{
			ConnectUrl: ts.wsURL,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				conn, resp, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				if err != nil {
					return nil, nil, err
				}
				_ = conn.UnderlyingConn().Close()
				return conn, resp, nil
			},
		}
		auth := []byte("auth")
		if c, err := s.NewClientConnect(conf, &auth, nil); err == nil || c != nil {
			t.Fatalf("auth send failure expected error, c=%v err=%v", c, err)
		}
		s.RWMutex.RLock()
		if len(s.Clients) != 0 {
			s.RWMutex.RUnlock()
			t.Fatal("failed auth client must not be registered")
		}
		s.RWMutex.RUnlock()

		serverCtx, cancelServer := context.WithCancel(context.Background())
		var s2 WebSocketClientServer
		if err := s2.Start(serverCtx); err != nil {
			t.Fatal(err)
		}
		zombieConf := &ClientConfig{
			ConnectUrl: ts.wsURL,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				conn, resp, err := websocket.DefaultDialer.DialContext(context.Background(), rawURL, nil)
				if err != nil {
					return nil, nil, err
				}
				cancelServer()
				return conn, resp, nil
			},
		}
		if c, err := s2.NewClientConnect(zombieConf, nil, nil); err == nil || c != nil {
			t.Fatalf("canceled ctx should fail NewClientConnect, c=%v err=%v", c, err)
		}
		s2.RWMutex.RLock()
		if len(s2.Clients) != 0 {
			s2.RWMutex.RUnlock()
			t.Fatal("zombie client must not be registered")
		}
		s2.RWMutex.RUnlock()
	})

	t.Run("reentrant Stop from close callback and timeout retry", func(t *testing.T) {
		var s WebSocketClientServer
		innerErr := make(chan error, 1)
		c := &ClientConnect{
			status:  ws.CONNECTED,
			rwMutex: new(sync.RWMutex),
			closed:  make(chan struct{}),
			OnClose: func(int64, string) error {
				innerErr <- s.Stop(context.Background())
				return nil
			},
		}
		s.Clients = []*ClientConnect{c}
		s.RWMutex = new(sync.RWMutex)
		outer := make(chan error, 1)
		go func() { outer <- s.Stop(context.Background()) }()
		select {
		case err := <-innerErr:
			if err != nil {
				t.Fatalf("inner Stop err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("reentrant Stop deadlocked")
		}
		select {
		case err := <-outer:
			if err != nil {
				t.Fatalf("outer Stop err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("outer Stop did not finish")
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var onCloseCalls atomic.Int32
		blocked := &ClientConnect{
			status:  ws.CONNECTED,
			rwMutex: new(sync.RWMutex),
			closed:  make(chan struct{}),
			OnClose: func(int64, string) error {
				onCloseCalls.Add(1)
				close(entered)
				<-release
				return errors.New("close callback error")
			},
		}
		var s2 WebSocketClientServer
		s2.Clients = []*ClientConnect{blocked}
		s2.RWMutex = new(sync.RWMutex)
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelStop()
		firstErr := make(chan error, 1)
		go func() { firstErr <- s2.Stop(stopCtx) }()
		<-entered
		if err := <-firstErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop timeout err=%v", err)
		}
		close(release)
		if err := s2.Stop(context.Background()); err == nil {
			t.Fatal("retry Stop should return close callback error")
		}
		if onCloseCalls.Load() != 1 {
			t.Fatalf("OnClose invoked %d times across Stop retry", onCloseCalls.Load())
		}
		waitFor(t, time.Second, func() bool {
			return len(s2.Clients) == 0
		}, "retried Stop did not remove closed client")

		// Aggregate errors from multiple clients.
		errA := errors.New("close A")
		errB := errors.New("close B")
		cA := &ClientConnect{
			status:  ws.CONNECTED,
			rwMutex: new(sync.RWMutex),
			closed:  make(chan struct{}),
			OnClose: func(int64, string) error { return errA },
		}
		cB := &ClientConnect{
			status:  ws.CONNECTED,
			rwMutex: new(sync.RWMutex),
			closed:  make(chan struct{}),
			OnClose: func(int64, string) error { return errB },
		}
		var s3 WebSocketClientServer
		s3.Clients = []*ClientConnect{cA, cB}
		s3.RWMutex = new(sync.RWMutex)
		if err := s3.Stop(context.Background()); !errors.Is(err, errA) || !errors.Is(err, errB) {
			t.Fatalf("Stop aggregate err=%v", err)
		}
	})
}

func TestReconnectLifecycleCoverageAndSemantics(t *testing.T) {
	t.Run("explicit Start, pre-start events and helpers", func(t *testing.T) {
		eventFrame := func(name, payload string) []byte {
			raw, _ := json.Marshal(ws.EventMessage{EventName: name, Data: []byte(payload)})
			frame, _ := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
			return *frame.Message
		}
		sent := make(chan struct{}, 1)
		ts := newTestWSServer(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rc, err := NewReconnectClient(ctx, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, ProtocolVersion: "v1"},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(ts.newConn) != 0 {
			t.Fatal("constructor must not dial before Start")
		}
		events := make(chan string, 1)
		rc.On("pre", func(data *[]byte) error {
			if data != nil {
				events <- string(*data)
			}
			return nil
		})
		if err := rc.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("second Start failed: %v", err)
		}
		serverConn := <-ts.newConn
		serverConn.WriteMessage(websocket.BinaryMessage, eventFrame("pre", "before-callback"))
		select {
		case got := <-events:
			if got != "before-callback" {
				t.Fatalf("event data=%q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pre-Start event not delivered")
		}
		select {
		case sent <- struct{}{}:
		default:
		}
		_ = rc.Close()
		if err := rc.Start(); !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("Start after Close err=%v", err)
		}

		var nilClient *ReconnectClient
		if err := nilClient.Start(); !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("nil Start err=%v", err)
		}
		if nilClient.logger() == nil || !nilClient.isStopped() || nilClient.isCtxDone() {
			t.Fatal("nil reconnect helper mismatch")
		}
		nilClient.failReconnect(1, nil)
		if (&ReconnectClient{}).isCtxDone() {
			t.Fatal("zero ctx should not be done")
		}
		customLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
		rcLogger := &ReconnectClient{conf: ReconnectConfig{Client: ClientConfig{Logger: customLogger}}}
		if rcLogger.logger() != customLogger {
			t.Fatal("Client.Logger fallback not used")
		}
		rcLogger.conf.Logger = customLogger
		if rcLogger.logger() != customLogger {
			t.Fatal("Reconnect Logger not used")
		}
	})

	t.Run("Start aborted by stop or ctx cancellation", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		entered := make(chan struct{})
		release := make(chan struct{})
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			AuthData:   []byte("auth"),
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
			close(entered)
			<-release
			return client.SendAuthData(data)
		}
		startErr := make(chan error, 1)
		go func() { startErr <- rc.Start() }()
		<-entered
		_ = rc.Close()
		close(release)
		if err := <-startErr; !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("Start aborted by Close err=%v", err)
		}

		ts2 := newTestWSServer(t, nil)
		parentCtx, cancelParent := context.WithCancel(context.Background())
		entered2 := make(chan struct{})
		release2 := make(chan struct{})
		rc2, err := NewReconnectClient(parentCtx, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts2.wsURL},
			AuthData:   []byte("auth"),
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		rc2.sendAuthData = func(client *ClientConnect, data *[]byte) error {
			close(entered2)
			<-release2
			return client.SendAuthData(data)
		}
		startErr2 := make(chan error, 1)
		go func() { startErr2 <- rc2.Start() }()
		<-entered2
		cancelParent()
		close(release2)
		if err := <-startErr2; !errors.Is(err, context.Canceled) {
			t.Fatalf("Start aborted by ctx err=%v", err)
		}
	})

	t.Run("explicit Close OnClose once and clean cancel no failed callback", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: 50 * time.Millisecond,
			MaxBackoff: 50 * time.Millisecond,
			Jitter:     -1,
			OnReconnectFailed: func(int, error) {
				t.Error("OnReconnectFailed should not fire on explicit Close")
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		closeCh := make(chan int64, 4)
		rc.SetOnClose(func(id int64, name string) error {
			closeCh <- id
			return nil
		})
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		_ = <-ts.newConn
		_ = rc.Close()
		select {
		case id := <-closeCh:
			if id != 0 {
				t.Fatalf("close id=%d", id)
			}
		case <-time.After(time.Second):
			t.Fatal("explicit Close did not trigger OnClose")
		}
		_ = rc.Close()
		select {
		case <-closeCh:
			t.Fatal("OnClose should trigger only once")
		case <-time.After(20 * time.Millisecond):
		}

		// ctx cancel while connected triggers OnClose once.
		tsCancel := newTestWSServer(t, nil)
		parentCtx, cancelParent := context.WithCancel(context.Background())
		cancelRC, err := NewReconnectClient(parentCtx, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: tsCancel.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		cancelCloseCh := make(chan struct{}, 2)
		cancelRC.SetOnClose(func(int64, string) error {
			cancelCloseCh <- struct{}{}
			return nil
		})
		if err := cancelRC.Start(); err != nil {
			t.Fatal(err)
		}
		_ = <-tsCancel.newConn
		cancelParent()
		reconnectWaitDone(t, cancelRC.Done(), "Done not closed after parent ctx cancel")
		select {
		case <-cancelCloseCh:
		case <-time.After(time.Second):
			t.Fatal("ctx cancel while connected should trigger OnClose")
		}
		_ = cancelRC.Close()
		select {
		case <-cancelCloseCh:
			t.Fatal("ctx cancel OnClose triggered more than once")
		case <-time.After(20 * time.Millisecond):
		}

		// Cancel during reconnect backoff should not fire OnReconnectFailed.
		ts2 := newTestWSServer(t, nil)
		ctx2, cancel2 := context.WithCancel(context.Background())
		failed := make(chan struct{}, 1)
		rc2, err := NewReconnectClient(ctx2, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts2.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Jitter:     -1,
			MaxRetries: 1,
			OnReconnectFailed: func(int, error) {
				select {
				case failed <- struct{}{}:
				default:
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc2.Start(); err != nil {
			t.Fatal(err)
		}
		conn := <-ts2.newConn
		_ = conn.Close()
		reconnectWait(t, time.Second, func() bool { return rc2.Current() == nil }, "disconnect not observed")
		cancel2()
		reconnectWaitDone(t, rc2.Done(), "Done not closed after cancel")
		select {
		case <-failed:
			t.Fatal("OnReconnectFailed should not fire on ctx cancel")
		default:
		}
	})
}

func TestReconnectRetryNetworkAuthAndEmptyAuth(t *testing.T) {
	t.Run("auth write failure retried", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var calls atomic.Int32
		reconnected := make(chan int, 4)
		failed := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			AuthData:   []byte("auth"),
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			OnReconnect: func(attempt int) {
				reconnected <- attempt
			},
			OnReconnectFailed: func(_ int, err error) { failed <- err },
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
			if calls.Add(1) == 2 {
				return errors.New("temporary write failure")
			}
			return client.SendAuthData(data)
		}
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		first := <-ts.newConn
		_ = first.Close()
		select {
		case attempt := <-reconnected:
			if attempt != 2 {
				t.Fatalf("retry after auth write failure attempt=%d, want 2", attempt)
			}
		case err := <-failed:
			t.Fatalf("auth write failure should be retryable, failed=%v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("reconnect retry timeout")
		}
		_ = rc.Close()
	})

	t.Run("empty auth data works and accepts messages", func(t *testing.T) {
		authCount := atomic.Int32{}
		hbCh := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType != websocket.BinaryMessage || len(data) < 4 {
				return
			}
			switch ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) {
			case ws.AUTH:
				authCount.Add(1)
			case ws.HEARTBEAT:
				select {
				case hbCh <- struct{}{}:
				default:
				}
			}
		})
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:       ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 10 * time.Millisecond, ProtocolVersion: "v1"},
			AuthProvider: func() ([]byte, error) { return []byte{}, nil },
			MinBackoff:   time.Millisecond,
			MaxBackoff:   time.Millisecond,
			Jitter:       -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		eventCh := make(chan string, 1)
		rc.On("evt", func(data *[]byte) error {
			if data != nil {
				eventCh <- string(*data)
			}
			return nil
		})
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		serverConn := <-ts.newConn
		select {
		case <-hbCh:
		case <-time.After(2 * time.Second):
			t.Fatal("empty auth reconnect client heartbeat not sent")
		}
		if authCount.Load() != 0 {
			t.Fatalf("empty auth should not send AUTH frame, got %d", authCount.Load())
		}
		raw, _ := json.Marshal(ws.EventMessage{EventName: "evt", Data: []byte("hello")})
		frame, _ := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-eventCh:
			if got != "hello" {
				t.Fatalf("event data=%q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("server message not accepted without local auth")
		}
	})

	t.Run("reconnect loop stops after setCurrent when ctx canceled", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		rc, err := NewReconnectClient(ctx, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			AuthData:   []byte("auth"),
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			OnReconnect: func(int) {
				t.Error("unexpected OnReconnect after ctx cancel")
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
			if calls.Add(1) == 2 {
				close(entered)
				<-release
			}
			return client.SendAuthData(data)
		}
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		first := <-ts.newConn
		_ = first.Close()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("second connect session did not block")
		}
		cancel()
		close(release)
		reconnectWaitDone(t, rc.Done(), "Done not closed after ctx cancel in reconnect loop")
	})

	t.Run("reconnect reportError and proxy panic isolation", func(t *testing.T) {
		rc := &ReconnectClient{
			events: make(map[string]ws.ClientEvent),
			closed: make(chan struct{}),
		}
		var calls atomic.Int32
		rc.onError = func(ws.EventError, error) {
			calls.Add(1)
			rc.reportError(ws.RECOVER_ERROR, errors.New("nested"))
			panic("panic on error")
		}
		for i := 0; i < 3; i++ {
			rc.reportError(ws.CLOSE_ERROR, errors.New("outer"))
		}
		if calls.Load() != 3 {
			t.Fatalf("reentrant reportError calls=%d, want 3", calls.Load())
		}
		rc.reportError(ws.CLOSE_ERROR, nil)
		noHandler := &ReconnectClient{events: make(map[string]ws.ClientEvent)}
		noHandler.reportError(ws.CLOSE_ERROR, errors.New("logged"))
		var nilRC *ReconnectClient
		nilRC.reportError(ws.CLOSE_ERROR, errors.New("ignored"))
		stoppedRC := &ReconnectClient{events: make(map[string]ws.ClientEvent)}
		stoppedRC.mu.Lock()
		stoppedRC.stopped = true
		stoppedRC.mu.Unlock()
		stoppedRC.stoppedAtomic.Store(true)
		stoppedRC.conf.OnReconnect = func(int) { t.Error("stopped fireOnReconnect should not enqueue") }
		stoppedRC.fireOnReconnect(1)
		stoppedRC.enqueueCallback(func() { t.Error("stopped callback should not enqueue") })
		stoppedRC.failReconnect(1, errors.New("ignored"))

		ts := newTestWSServer(t, nil)
		rc2, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		errorCalls := atomic.Int32{}
		rc2.SetOnError(func(ws.EventError, error) {
			errorCalls.Add(1)
			panic("user onError panic")
		})
		if err := rc2.Start(); err != nil {
			t.Fatal(err)
		}
		_ = <-ts.newConn
		rc2.Current().OnError(ws.DATA_SCHEMA_ERROR, errors.New("proxy panic"))
		rc2.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error {
			panic("binary panic")
		})
		// Trigger proxy error directly on session; proxy must isolate user panic.
		rc2.Current().reportError(ws.DATA_SCHEMA_ERROR, errors.New("again"))
		if errorCalls.Load() == 0 {
			t.Fatal("OnError proxy not called")
		}
		_ = rc2.Close()
	})

	t.Run("invalid config rejected by constructor", func(t *testing.T) {
		if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{ConnectUrl: "ws://example.invalid", MaxMessageSize: 3},
		}); err == nil {
			t.Fatal("invalid MaxMessageSize should fail constructor")
		}
		for _, raw := range []string{"://bad", "http://example.com/socket", "ws:///no-host"} {
			if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
				Client: ClientConfig{ConnectUrl: raw},
			}); err == nil {
				t.Fatalf("invalid connect url %q should fail constructor", raw)
			}
		}
	})

	t.Run("AuthProvider panic and event fallback on Current", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, ProtocolVersion: "v1"},
			AuthProvider: func() ([]byte, error) {
				panic("provider panic")
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Start(); !errors.Is(err, ErrReconnectAuthFailed) {
			t.Fatalf("AuthProvider panic err=%v", err)
		}

		ts2 := newTestWSServer(t, nil)
		rc2, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts2.wsURL, HeartbeatTime: time.Hour, ProtocolVersion: "v1"},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc2.Start(); err != nil {
			t.Fatal(err)
		}
		defer rc2.Close()
		serverConn := <-ts2.newConn
		session := rc2.Current()
		if session == nil {
			t.Fatal("current session nil")
		}
		localCh := make(chan string, 2)
		session.On("local", func(data *[]byte) error {
			if data != nil {
				localCh <- string(*data)
			}
			return nil
		})
		rc2.On("both", func(data *[]byte) error {
			localCh <- "dynamic"
			return nil
		})
		session.On("both", func(data *[]byte) error {
			localCh <- "local"
			return nil
		})
		writeEvent := func(name, value string) {
			raw, _ := json.Marshal(ws.EventMessage{EventName: name, Data: []byte(value)})
			frame, _ := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
			if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
				t.Fatal(err)
			}
		}
		writeEvent("local", "session-local")
		select {
		case got := <-localCh:
			if got != "session-local" {
				t.Fatalf("local event data=%q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("session-local event not delivered")
		}
		writeEvent("both", "x")
		select {
		case got := <-localCh:
			if got != "dynamic" {
				t.Fatalf("dynamic resolver should take priority, got %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("dynamic event not delivered")
		}
		payload := []byte("emit")
		if err := session.Emit("local", &payload); err != nil {
			t.Fatalf("session Emit failed: %v", err)
		}
		select {
		case got := <-localCh:
			if got != "emit" {
				t.Fatalf("emit data=%q", got)
			}
		default:
			t.Fatal("session Emit did not invoke local handler")
		}
		session.Off("local")
		if err := session.Emit("local", &payload); !errors.Is(err, ws.ErrEventNotFound) {
			t.Fatalf("Emit after Off err=%v", err)
		}
	})
}

func TestReconnectRedactionAndErrors(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rawURL := "ws://user:pass@example.invalid/ws/abcdefghijklmnop?token=supersecret"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad", http.StatusInternalServerError)
	}))
	defer ts.Close()
	badURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	_, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: badURL, Logger: logger},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: rawURL,
		Logger:     logger,
		dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
			return nil, nil, errors.New("dial " + rawURL + " failed")
		},
	}, nil); err == nil {
		t.Fatal("expected redacted dial error")
	} else if strings.Contains(err.Error(), "pass") || strings.Contains(err.Error(), "supersecret") || strings.Contains(err.Error(), "abcdefghijklmnop") {
		t.Fatalf("returned error leaked secret: %v", err)
	}
	if logged := buf.String(); strings.Contains(logged, "pass") || strings.Contains(logged, "supersecret") {
		t.Fatalf("log leaked secret: %s", logged)
	}
	// Reconnect auth provider failure should also be redacted and preserve cause.
	cause := errors.New("provider " + rawURL)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:       ClientConfig{ConnectUrl: rawURL, Logger: logger},
		AuthProvider: func() ([]byte, error) { return nil, cause },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Start(); !errors.Is(err, ErrReconnectAuthFailed) || !errors.Is(err, cause) {
		t.Fatalf("auth provider error chain broken: %v", err)
	} else if strings.Contains(err.Error(), "supersecret") {
		t.Fatalf("auth provider error leaked secret: %v", err)
	}
}
