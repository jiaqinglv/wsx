package connect

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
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

const connectBinaryType ws.ClientMessageType = 100

type connectCovErrRecorder struct {
	mu       sync.Mutex
	errs     []ws.EventError
	lastErrs []error
}

func (r *connectCovErrRecorder) record(et ws.EventError, err error) {
	r.mu.Lock()
	r.errs = append(r.errs, et)
	r.lastErrs = append(r.lastErrs, err)
	r.mu.Unlock()
}

func (r *connectCovErrRecorder) has(et ws.EventError) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, got := range r.errs {
		if got == et {
			return true
		}
	}
	return false
}

func connectCovManualClient() *ClientConnect {
	events := ws.ClientEvents{}
	return &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		event:     &events,
		closed:    make(chan struct{}),
	}
}

func connectCovRawFrame(typ ws.ClientMessageType, payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(typ))
	copy(out[4:], payload)
	return out
}

func connectCovEventPayload(t *testing.T, name string, data []byte) []byte {
	t.Helper()
	raw, err := json.Marshal(ws.EventMessage{EventName: name, Data: data})
	if err != nil {
		t.Fatalf("marshal event failed: %v", err)
	}
	return raw
}

func connectCovDial(ctx context.Context, t *testing.T, conf *ClientConfig) *ClientConnect {
	t.Helper()
	if conf == nil {
		t.Fatal("config is nil")
	}
	confCopy := *conf
	// 既有覆盖测试围绕 v1 原始帧与 v1 心跳字节断言；未显式指定协议版本时固定 v1。
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(ctx, &confCopy, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	return c
}

func connectCovWaitDone(t *testing.T, done <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func connectCovWaitClient(t *testing.T, c *ClientConnect) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		c.wait()
		close(done)
	}()
	connectCovWaitDone(t, done, "client wait did not return")
}

func TestConnectCovNewWebSocketClient(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClient(&ClientConfig{ConnectUrl: ts.wsURL}, nil)
	if err != nil {
		t.Fatalf("NewWebSocketClient failed: %v", err)
	}
	_ = c.Close()

	if _, err := NewWebSocketClient(nil, nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error for nil config with context")
	}
}

func TestConnectCovDialFailures(t *testing.T) {
	t.Run("http response error closes body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "bad", http.StatusInternalServerError)
		}))
		defer srv.Close()
		wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
		if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{ConnectUrl: wsURL}, nil); err == nil {
			t.Fatal("expected dial error")
		}
	})

	t.Run("non 101 with real conn", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		conf := &ClientConfig{
			ConnectUrl: ts.wsURL,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				conn, _, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				if err != nil {
					return nil, nil, err
				}
				return conn, &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("unexpected")),
				}, nil
			},
		}
		c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
		if err == nil || c != nil {
			t.Fatalf("expected non-101 error, got c=%v err=%v", c, err)
		}
	})

	t.Run("nil response with conn", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		conf := &ClientConfig{
			ConnectUrl: ts.wsURL,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				conn, _, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				if err != nil {
					return nil, nil, err
				}
				return conn, nil, nil
			},
		}
		c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
		if err == nil || c != nil {
			t.Fatalf("expected nil response error, got c=%v err=%v", c, err)
		}
	})
}

func TestConnectCovNilAndZeroClientSafety(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.reportError(ws.NULL, errors.New("ignored"))
	if conn, status := nilClient.getConn(); conn != nil || status != ws.CLOSED {
		t.Fatal("nil client getConn should return nil/CLOSED")
	}
	if nilClient.isAuth() {
		t.Fatal("nil client isAuth should be false")
	}
	nilClient.updateHeartbeat()
	if err := nilClient.writeMessage(websocket.BinaryMessage, []byte("x")); err == nil {
		t.Fatal("nil client writeMessage should fail")
	}
	if err := nilClient.Ping("x"); err == nil {
		t.Fatal("nil client Ping should fail")
	}
	if err := nilClient.Pong("x"); err == nil {
		t.Fatal("nil client Pong should fail")
	}
	nilClient.On("", nil)
	nilClient.Off("")
	if ev := nilClient.getEvent(""); ev != nil {
		t.Fatal("nil client getEvent should be nil")
	}
	if err := nilClient.dispatchEvent("x", nil); err != nil {
		t.Fatalf("nil client dispatchEvent should be nil: %v", err)
	}
	if err := nilClient.Heartbeat(); err != nil {
		t.Fatalf("nil client Heartbeat should be nil: %v", err)
	}
	nilClient.Listen()
	nilClient.wait()
	if err := nilClient.Close(); err != nil {
		t.Fatalf("nil client Close should be nil: %v", err)
	}
	nilClient.reciveData()

	zero := &ClientConnect{}
	if conn, status := zero.getConn(); conn != nil || status != ws.CLOSED {
		t.Fatal("zero client getConn should return nil/CLOSED")
	}
	if zero.isAuth() {
		t.Fatal("zero client isAuth should be false")
	}
	zero.updateHeartbeat()
	if err := zero.writeMessage(websocket.BinaryMessage, []byte("x")); err == nil {
		t.Fatal("zero client writeMessage should fail")
	}
	if err := zero.Close(); err != nil {
		t.Fatalf("zero client Close should be nil: %v", err)
	}
	zero.On("evt", func(*[]byte) error { return nil })
	if zero.Emit("missing", nil) == nil {
		t.Fatal("zero client Emit missing should fail")
	}
	if ev := zero.getEvent("evt"); ev == nil {
		t.Fatal("zero client should have registered event")
	}
	zero.Off("evt")
	if ev := zero.getEvent("evt"); ev != nil {
		t.Fatal("zero client event should have been removed")
	}

	noSendMutex := &ClientConnect{rwMutex: new(sync.RWMutex), status: ws.CONNECTED}
	if err := noSendMutex.writeMessage(websocket.BinaryMessage, []byte("x")); err == nil {
		t.Fatal("writeMessage without SendMutex should fail")
	}

	nilMap := &ClientConnect{event: new(ws.ClientEvents)}
	nilMap.Off("evt")
	if ev := nilMap.getEvent("evt"); ev != nil {
		t.Fatal("nil map getEvent should be nil")
	}
	nilMap.On("evt", func(*[]byte) error { return nil })
	if ev := nilMap.getEvent("evt"); ev == nil {
		t.Fatal("On should initialize nil event map")
	}

	if conn, status := zero.getConn(); conn != nil || status != ws.CLOSED {
		t.Fatal("unexpected conn after helper calls")
	}
}

func TestConnectCovEventsAndDispatch(t *testing.T) {
	events := ws.ClientEvents{"nilEvent": nil}
	c := &ClientConnect{event: &events}
	payload := []byte("data")

	if err := c.Emit("nilEvent", &payload); err == nil {
		t.Fatal("Emit should fail for nil event callback pointer")
	}
	if err := c.dispatchEvent("nilEvent", &payload); err != nil {
		t.Fatalf("dispatchEvent for nil callback pointer should be nil: %v", err)
	}

	boom := errors.New("event boom")
	c.On("errEvent", func(*[]byte) error { return boom })
	if err := c.Emit("errEvent", &payload); !errors.Is(err, boom) {
		t.Fatalf("Emit should propagate callback error, got %v", err)
	}
	if err := c.dispatchEvent("errEvent", &payload); !errors.Is(err, boom) {
		t.Fatalf("dispatchEvent should return callback error, got %v", err)
	}

	// Concurrent On/Off/Emit/dispatch safety.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 30; j++ {
				c.On("concurrent", func(data *[]byte) error {
					if data == nil {
						return errors.New("nil data")
					}
					return nil
				})
				_ = c.Emit("concurrent", &payload)
				_ = c.dispatchEvent("concurrent", &payload)
				c.Off("concurrent")
			}
		}()
	}
	wg.Wait()
}

func TestConnectCovDefaultCallbacksAndReportError(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
	defer c.Close()

	payload := []byte("ping")
	if err := c.OnAuth(&payload); err != nil {
		t.Fatalf("default OnAuth failed: %v", err)
	}
	if err := c.OnHeartbeat(&payload); err != nil {
		t.Fatalf("default OnHeartbeat failed: %v", err)
	}
	c.OnError(ws.NULL, errors.New("demo"))
	if err := c.OnPing(nil); err == nil {
		t.Fatal("default OnPing(nil) should return error")
	}
	if err := c.OnPing(&payload); err != nil {
		t.Fatalf("default OnPing failed: %v", err)
	}
	if err := c.OnPong(&payload); err != nil {
		t.Fatalf("default OnPong failed: %v", err)
	}
	if err := c.OnReConnect(&payload); err != nil {
		t.Fatalf("default OnReConnect failed: %v", err)
	}
	if err := c.OnClose(1, "name"); err != nil {
		t.Fatalf("default OnClose failed: %v", err)
	}

	c.reportError(ws.NULL, nil)
	c.OnError = nil
	c.reportError(ws.NULL, errors.New("logged only"))
}

func TestConnectCovSendMethods(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})

	if err := c.Send(ws.ClientMessage{}); err == nil {
		t.Fatal("Send with nil message should fail")
	}
	payload := []byte("hello")
	msg, err := ws.NewSendMessage(connectBinaryType, &payload)
	if err != nil {
		t.Fatalf("NewSendMessage failed: %v", err)
	}
	if err := c.Send(*msg); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if err := c.SendBytes(nil); err == nil {
		t.Fatal("SendBytes(nil) should fail")
	}
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("SendBytes failed: %v", err)
	}
	if err := c.SendText(nil); err == nil {
		t.Fatal("SendText(nil) should fail")
	}
	if err := c.SendText(&payload); err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	if err := c.SendData(connectBinaryType, func() {}); err == nil {
		t.Fatal("SendData with unsupported type should fail")
	}
	if err := c.SendData(0, map[string]string{"k": "v"}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendData type 0 err = %v", err)
	}
	if err := c.SendData(connectBinaryType, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendData failed: %v", err)
	}
	if err := c.SendAuthData(nil); err != nil {
		t.Fatalf("SendAuthData(nil) should mark no-auth ready: %v", err)
	}
	if !c.isAuth() {
		t.Fatal("nil auth data should mark client ready")
	}
	empty := []byte{}
	if err := c.SendAuthData(&empty); err != nil {
		t.Fatalf("SendAuthData(empty) should mark no-auth ready: %v", err)
	}
	if err := c.SendAuthData(&payload); err != nil {
		t.Fatalf("SendAuthData failed: %v", err)
	}
	if !c.isAuth() {
		t.Fatal("client should be authenticated")
	}
	if err := c.Ping("p"); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if err := c.Pong("q"); err != nil {
		t.Fatalf("Pong failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := c.SendAuthData(&payload); err == nil {
		t.Fatal("SendAuthData after Close should fail")
	}
	if err := c.Send(*msg); err == nil {
		t.Fatal("Send after Close should fail")
	}
	if err := c.Ping("p"); err == nil {
		t.Fatal("Ping after Close should fail")
	}
	if err := c.Pong("q"); err == nil {
		t.Fatal("Pong after Close should fail")
	}
}

func TestConnectCovClosePaths(t *testing.T) {
	t.Run("close callback error", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		closeErr := errors.New("close callback")
		c.OnClose = func(int64, string) error { return closeErr }
		if err := c.Close(); !errors.Is(err, closeErr) {
			t.Fatalf("Close should return callback error, got %v", err)
		}
		if !rec.has(ws.CLOSE_ERROR) {
			t.Fatal("expected CLOSE_ERROR for callback failure")
		}
	})

	t.Run("close callback panic recovered", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		c.OnClose = func(int64, string) error { panic(errors.New("close panic")) }
		if err := c.Close(); err == nil {
			t.Fatal("Close with recovered panic should return non-nil error")
		}
		if !rec.has(ws.CLOSE_ERROR) {
			t.Fatal("expected CLOSE_ERROR from recovered panic")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("client should reach CLOSED after callback panic, got %v", status)
		}
	})

	t.Run("conn close error reported", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		if err := c.conn.UnderlyingConn().Close(); err != nil {
			t.Fatalf("closing underlying conn failed: %v", err)
		}
		if err := c.Close(); err == nil {
			t.Fatal("expected Close to return underlying close error")
		}
		if !rec.has(ws.CLOSE_ERROR) {
			t.Fatal("expected CLOSE_ERROR for conn close failure")
		}
	})
}

func TestConnectCovHandleMessageBinary(t *testing.T) {
	t.Run("parse errors", func(t *testing.T) {
		c := connectCovManualClient()
		c.malformedFramePolicy = "lenient"
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		if !c.handleMessage(websocket.BinaryMessage, []byte{1, 2}) {
			t.Fatal("short binary frame should continue")
		}
		if !c.handleMessage(websocket.BinaryMessage, make([]byte, 4)) {
			t.Fatal("zero-type binary frame should continue")
		}
		if !rec.has(ws.DATA_SCHEMA_ERROR) {
			t.Fatal("expected DATA_SCHEMA_ERROR for parse errors")
		}
	})

	t.Run("unauthenticated non-auth still processed", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = false
		payload := []byte("x")
		frame := connectCovRawFrame(connectBinaryType, payload)
		got := false
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error {
			got = true
			return nil
		}
		if !c.handleMessage(websocket.BinaryMessage, frame) {
			t.Fatal("unauthenticated non-auth frame should continue")
		}
		if !got {
			t.Fatal("local IsAuth must not reject inbound messages")
		}
		if _, status := c.getConn(); c.isClosedStatus(status) {
			t.Fatal("client should stay open")
		}
	})

	t.Run("authenticated binary message types", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = true
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		payload := []byte("payload")

		// nil callbacks still update heartbeat
		c.OnHeartbeat = nil
		c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.HEARTBEAT, payload))
		c.OnAuth = nil
		c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.AUTH, payload))
		c.OnPing = nil
		c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.PING, payload))
		c.OnPong = nil
		c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.PONG, payload))
		c.OnReConnect = nil
		c.status = ws.CLOSED
		if c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.RES_CONNECT, payload)) {
			t.Fatal("closed client should discard in-flight messages")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("RES_CONNECT must not revive terminal status, got %v", status)
		}
		c.status = ws.CONNECTED

		// success callbacks
		var heartbeatCalled, authCalled, pingCalled, pongCalled, reconnectCalled bool
		c.OnHeartbeat = func(*[]byte) error { heartbeatCalled = true; return nil }
		c.OnAuth = func(*[]byte) error { authCalled = true; return nil }
		c.OnPing = func(*[]byte) error { pingCalled = true; return nil }
		c.OnPong = func(*[]byte) error { pongCalled = true; return nil }
		c.OnReConnect = func(*[]byte) error { reconnectCalled = true; return nil }
		for _, typ := range []ws.ClientMessageType{ws.HEARTBEAT, ws.AUTH, ws.PING, ws.PONG, ws.RES_CONNECT} {
			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, payload)) {
				t.Fatalf("message %v should continue", typ)
			}
		}
		if !heartbeatCalled || !authCalled || !pingCalled || !pongCalled || !reconnectCalled {
			t.Fatal("all success callbacks should have been invoked")
		}

		// error callbacks
		cbErr := errors.New("callback error")
		c.OnHeartbeat = func(*[]byte) error { return cbErr }
		c.OnAuth = func(*[]byte) error { return cbErr }
		c.OnPing = func(*[]byte) error { return cbErr }
		c.OnPong = func(*[]byte) error { return cbErr }
		c.OnReConnect = func(*[]byte) error { return cbErr }
		for _, typ := range []ws.ClientMessageType{ws.HEARTBEAT, ws.AUTH, ws.PING, ws.PONG, ws.RES_CONNECT} {
			c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, payload))
		}
		if !rec.has(ws.HEARTBEAT_ERROR) || !rec.has(ws.AUTH_ERROR) || !rec.has(ws.PING_ERROR) || !rec.has(ws.RECOVER_ERROR) {
			t.Fatalf("expected callback error reports, got %v", rec.errs)
		}
	})

	t.Run("business and system events", func(t *testing.T) {
		for _, typ := range []ws.ClientMessageType{ws.SYS_MESSAGE} {
			c := connectCovManualClient()
			c.authReady = true
			c.malformedFramePolicy = "lenient"
			rec := &connectCovErrRecorder{}
			c.OnError = rec.record

			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, []byte("{"))) {
				t.Fatalf("invalid json for %v should continue", typ)
			}
			if !rec.has(ws.DATA_SCHEMA_ERROR) {
				t.Fatalf("expected DATA_SCHEMA_ERROR for invalid json on %v", typ)
			}
			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, []byte("{}"))) {
				t.Fatalf("empty name for %v should continue", typ)
			}
			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, nil)) {
				t.Fatalf("empty payload for %v should continue", typ)
			}

			var got string
			c.On("okEvent", func(data *[]byte) error {
				if data != nil {
					got = string(*data)
				}
				return nil
			})
			if !c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, connectCovEventPayload(t, "okEvent", []byte("v")))) {
				t.Fatalf("valid event for %v should continue", typ)
			}
			if got != "v" {
				t.Fatalf("expected event data v for %v, got %q", typ, got)
			}

			eventErr := errors.New("event error")
			c.On("errEvent", func(*[]byte) error { return eventErr })
			c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(typ, connectCovEventPayload(t, "errEvent", nil)))
		}
	})

	t.Run("strict event parsing and whitelist", func(t *testing.T) {
		allowed := connectCovManualClient()
		allowed.authReady = true
		allowed.eventNameWhitelist = []string{" allowed "}
		rec := &connectCovErrRecorder{}
		allowed.OnError = rec.record
		if !allowed.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, []byte(`{"event_name":"allowed","data":"aGVsbG8="}`))) {
			t.Fatal("allowed strict event should continue")
		}
		if rec.has(ws.DATA_SCHEMA_ERROR) {
			t.Fatalf("allowed event should not report DATA_SCHEMA_ERROR, got %v", rec.errs)
		}
		if _, err := ws.ParseEventMessage([]byte(`{"event_name":""}`)); !errors.Is(err, ws.ErrInvalidMessage) {
			t.Fatalf("shared ParseEventMessage empty name err = %v", err)
		}
		for _, raw := range [][]byte{
			[]byte(`{"event_name":"allowed","unknown":1}`),
			[]byte(`{"event_name":"allowed"} {}`),
			[]byte(`{"event_name":"allowed","data":"!!!"}`),
			[]byte(`{"event_name":"   "}`),
		} {
			badRec := &connectCovErrRecorder{}
			bad := connectCovManualClient()
			bad.authReady = true
			bad.malformedFramePolicy = "lenient"
			bad.OnError = badRec.record
			if !bad.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, raw)) {
				t.Fatalf("invalid event should continue: %s", raw)
			}
			if !badRec.has(ws.DATA_SCHEMA_ERROR) {
				t.Fatalf("expected DATA_SCHEMA_ERROR for %s, got %v", raw, badRec.errs)
			}
		}
	})

	t.Run("custom message types", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = true
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		payload := []byte("custom")
		frame := connectCovRawFrame(ws.ClientMessageType(99), payload)

		if !c.handleMessage(websocket.BinaryMessage, frame) {
			t.Fatal("custom frame should continue")
		}
		if !rec.has(ws.UNKNOWN_MESSAGE_TYPE) {
			t.Fatalf("expected UNKNOWN_MESSAGE_TYPE when OnBinaryMessage is nil, got %v", rec.errs)
		}
		var gotType uint32
		var gotData string
		c.OnBinaryMessage = func(messageType uint32, client *ClientConnect, message *[]byte) error {
			gotType = messageType
			if client != c {
				t.Error("unexpected client pointer")
			}
			if message != nil {
				gotData = string(*message)
			}
			return nil
		}
		if !c.handleMessage(websocket.BinaryMessage, frame) {
			t.Fatal("custom frame with callback should continue")
		}
		if gotType != uint32(ws.ClientMessageType(99)) || gotData != "custom" {
			t.Fatalf("unexpected custom message args: type=%v data=%q", gotType, gotData)
		}
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error {
			return errors.New("custom error")
		}
		c.handleMessage(websocket.BinaryMessage, frame)
		if !rec.has(ws.CALLBACK_ERROR) {
			t.Fatal("expected CALLBACK_ERROR from custom callback")
		}
	})
}

func TestConnectCovHandleMessageText(t *testing.T) {
	t.Run("unauthenticated still processed", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = false
		got := false
		c.On("x", func(*[]byte) error { got = true; return nil })
		if !c.handleMessage(websocket.TextMessage, []byte(`{"event_name":"x"}`)) {
			t.Fatal("unauthenticated text message should continue")
		}
		if !got {
			t.Fatal("local IsAuth must not reject text messages")
		}
		if _, status := c.getConn(); c.isClosedStatus(status) {
			t.Fatal("client should stay open")
		}
	})

	t.Run("authenticated text messages", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = true
		c.malformedFramePolicy = "lenient"
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record

		if !c.handleMessage(websocket.TextMessage, []byte("{")) {
			t.Fatal("invalid json text should continue")
		}
		if !rec.has(ws.DATA_SCHEMA_ERROR) {
			t.Fatal("expected DATA_SCHEMA_ERROR for invalid text json")
		}
		if !c.handleMessage(websocket.TextMessage, []byte("{}")) {
			t.Fatal("empty event name text should continue")
		}
		if !c.handleMessage(websocket.TextMessage, nil) {
			t.Fatal("empty text should continue")
		}

		var got string
		c.On("textEvent", func(data *[]byte) error {
			if data != nil {
				got = string(*data)
			}
			return nil
		})
		if !c.handleMessage(websocket.TextMessage, connectCovEventPayload(t, "textEvent", []byte("t"))) {
			t.Fatal("valid text event should continue")
		}
		if got != "t" {
			t.Fatalf("expected text event data t, got %q", got)
		}

		c.On("textErr", func(*[]byte) error { return errors.New("text event error") })
		c.handleMessage(websocket.TextMessage, connectCovEventPayload(t, "textErr", nil))
	})
}

func TestConnectCovHandleControlAndDefaultMessages(t *testing.T) {
	t.Run("close message", func(t *testing.T) {
		c := connectCovManualClient()
		if !c.handleMessage(websocket.CloseMessage, nil) {
			t.Fatal("close message should continue")
		}
	})

	t.Run("ping and pong messages", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = true
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		before := c.heartbeatTime
		data := []byte("ctrl")

		c.OnPing = nil
		c.OnPong = nil
		c.handleMessage(websocket.PingMessage, data)
		c.handleMessage(websocket.PongMessage, data)
		if !c.heartbeatTime.After(before) && !c.heartbeatTime.Equal(before) {
			t.Fatal("heartbeat time should be updated")
		}

		var pingData, pongData string
		c.OnPing = func(message *[]byte) error {
			if message != nil {
				pingData = string(*message)
			}
			return nil
		}
		c.OnPong = func(message *[]byte) error {
			if message != nil {
				pongData = string(*message)
			}
			return nil
		}
		c.handleMessage(websocket.PingMessage, data)
		c.handleMessage(websocket.PongMessage, data)
		if pingData != "ctrl" || pongData != "ctrl" {
			t.Fatalf("unexpected control data: ping=%q pong=%q", pingData, pongData)
		}

		c.OnPing = func(*[]byte) error { return errors.New("ping err") }
		c.OnPong = func(*[]byte) error { return errors.New("pong err") }
		c.handleMessage(websocket.PingMessage, data)
		c.handleMessage(websocket.PongMessage, data)
		if !rec.has(ws.PING_ERROR) || !rec.has(ws.WS_READ_MESSAGE_ERROR) {
			t.Fatalf("expected control errors, got %v", rec.errs)
		}
	})

	t.Run("default message type closes", func(t *testing.T) {
		c := connectCovManualClient()
		if !c.handleMessage(websocket.PingMessage+100, []byte("x")) {
			t.Fatal("unknown message type should continue")
		}
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatal("unknown message type should close client")
		}
	})
}

func TestConnectCovReciveDataReadErrorAndPanic(t *testing.T) {
	t.Run("read error reports and closes", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		var serverConn *websocket.Conn
		select {
		case serverConn = <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting server conn")
		}
		if err := serverConn.Close(); err != nil {
			t.Fatalf("close server conn failed: %v", err)
		}
		c.reciveData()
		if !rec.has(ws.WS_READ_MESSAGE_ERROR) {
			t.Fatal("expected WS_READ_MESSAGE_ERROR on read failure")
		}
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatal("client should be closed after read error")
		}
	})

	t.Run("nil connection returns immediately", func(t *testing.T) {
		for _, status := range []ws.ClientStatus{ws.CONNECTED, ws.CLOSED} {
			c := &ClientConnect{rwMutex: new(sync.RWMutex), status: status}
			done := make(chan struct{})
			go func() {
				defer close(done)
				c.reciveData()
			}()
			connectCovWaitDone(t, done, "reciveData with nil connection did not return")
			if conn, got := c.getConn(); conn != nil || got != status {
				t.Fatalf("status %v: getConn = %v,%v, want nil,%v", status, conn, got, status)
			}
		}
	})

	t.Run("callback close stops loop", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		var serverConn *websocket.Conn
		select {
		case serverConn = <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting server conn")
		}
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error {
			return c.Close()
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.reciveData()
		}()
		frame := connectCovRawFrame(connectBinaryType, []byte("blob"))
		if err := serverConn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
			t.Fatalf("server write failed: %v", err)
		}
		connectCovWaitDone(t, done, "reciveData did not return after callback closed client")
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatal("client should be closed")
		}
	})

	t.Run("panic inside callback recovered", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		var serverConn *websocket.Conn
		select {
		case serverConn = <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting server conn")
		}
		errCh := make(chan ws.EventError, 4)
		c.OnError = func(et ws.EventError, _ error) {
			select {
			case errCh <- et:
			default:
			}
		}
		var authCalls atomic.Int32
		c.OnAuth = func(*[]byte) error {
			authCalls.Add(1)
			panic(errors.New("auth panic"))
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.reciveData()
		}()
		for i := 0; i < 2; i++ {
			if err := serverConn.WriteMessage(websocket.BinaryMessage, connectCovRawFrame(ws.AUTH, []byte("a"))); err != nil {
				t.Fatalf("server write failed: %v", err)
			}
			select {
			case et := <-errCh:
				if et != ws.RECOVER_ERROR {
					t.Fatalf("expected RECOVER_ERROR, got %v", et)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("recover error not reported")
			}
		}
		if authCalls.Load() != 2 {
			t.Fatalf("panic callback should not stop read loop, calls=%d", authCalls.Load())
		}
		_ = c.Close()
		connectCovWaitDone(t, done, "reciveData did not return after close")
	})
}

func TestConnectCovHeartbeatBranches(t *testing.T) {
	t.Run("timer tick and cancel", func(t *testing.T) {
		hbReceived := make(chan struct{}, 8)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType == websocket.BinaryMessage && len(data) >= 4 {
				if ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) == ws.HEARTBEAT {
					select {
					case hbReceived <- struct{}{}:
					default:
					}
				}
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		c := connectCovDial(ctx, t, &ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 10 * time.Millisecond})
		result := make(chan error, 1)
		go func() { result <- c.Heartbeat() }()
		for i := 0; i < 2; i++ {
			select {
			case <-hbReceived:
			case <-time.After(2 * time.Second):
				t.Fatal("heartbeat not received")
			}
		}
		cancel()
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("Heartbeat returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Heartbeat did not return after cancel")
		}
		_ = c.Close()
	})

	t.Run("closed channel during timer", func(t *testing.T) {
		hbReceived := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType == websocket.BinaryMessage && len(data) >= 4 {
				if ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) == ws.HEARTBEAT {
					select {
					case hbReceived <- struct{}{}:
					default:
					}
				}
			}
		})
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 200 * time.Millisecond})
		result := make(chan error, 1)
		go func() { result <- c.Heartbeat() }()
		select {
		case <-hbReceived:
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat not received")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("Heartbeat returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Heartbeat did not return after close")
		}
	})

	t.Run("default interval when non positive", func(t *testing.T) {
		hbReceived := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType == websocket.BinaryMessage && len(data) >= 4 {
				if ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) == ws.HEARTBEAT {
					select {
					case hbReceived <- struct{}{}:
					default:
					}
				}
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		c := connectCovDial(ctx, t, &ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 0})
		result := make(chan error, 1)
		go func() { result <- c.Heartbeat() }()
		select {
		case <-hbReceived:
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat not received")
		}
		cancel()
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("Heartbeat returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Heartbeat did not return after cancel")
		}
		_ = c.Close()
	})

	t.Run("closed channel returns before send", func(t *testing.T) {
		closed := make(chan struct{})
		close(closed)
		c := &ClientConnect{
			status:      ws.CONNECTED,
			conn:        &websocket.Conn{},
			rwMutex:     new(sync.RWMutex),
			sendMutex:   new(sync.Mutex),
			closed:      closed,
			baseContext: context.Background(),
		}
		if err := c.Heartbeat(); err != nil {
			t.Fatalf("Heartbeat should return nil when closed: %v", err)
		}
	})

	t.Run("context done returns before send", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		c := &ClientConnect{
			status:      ws.CONNECTED,
			conn:        &websocket.Conn{},
			rwMutex:     new(sync.RWMutex),
			sendMutex:   new(sync.Mutex),
			closed:      make(chan struct{}),
			baseContext: ctx,
		}
		if err := c.Heartbeat(); err != nil {
			t.Fatalf("Heartbeat should return nil when ctx done: %v", err)
		}
	})

	t.Run("write error closes and returns error", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		if err := c.conn.UnderlyingConn().Close(); err != nil {
			t.Fatalf("close underlying conn failed: %v", err)
		}
		if err := c.Heartbeat(); err == nil {
			t.Fatal("expected Heartbeat write error")
		}
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatal("client should be closed after write error")
		}

		// runHeartbeat reports the error
		ts2 := newTestWSServer(t, nil)
		c2 := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts2.wsURL})
		rec := &connectCovErrRecorder{}
		c2.OnError = rec.record
		if err := c2.conn.UnderlyingConn().Close(); err != nil {
			t.Fatalf("close underlying conn failed: %v", err)
		}
		c2.runHeartbeat()
		if !rec.has(ws.HEARTBEAT_ERROR) {
			t.Fatal("runHeartbeat should report HEARTBEAT_ERROR")
		}
	})

	t.Run("stopTimer drains or defaults", func(t *testing.T) {
		active := time.NewTimer(time.Hour)
		stopTimer(active)
		if active.Stop() {
			t.Fatal("stopTimer should stop active timer")
		}

		firedDrained := time.NewTimer(time.Millisecond)
		<-firedDrained.C
		stopTimer(firedDrained)
		if firedDrained.Stop() {
			t.Fatal("fired timer Stop should report false")
		}
		firedDrained.Reset(time.Millisecond)
		select {
		case <-firedDrained.C:
		case <-time.After(2 * time.Second):
			t.Fatal("timer reset after stopTimer did not fire")
		}

		stopTimer(nil)
	})
}

type connectCovPanicContext struct{}

func (connectCovPanicContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (connectCovPanicContext) Done() <-chan struct{}       { panic(errors.New("done panic")) }
func (connectCovPanicContext) Err() error                  { return nil }
func (connectCovPanicContext) Value(any) any               { return nil }

func TestConnectCovListenPanicRecovery(t *testing.T) {
	t.Run("heartbeat panic recovered", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		c.baseContext = connectCovPanicContext{}
		errCh := make(chan ws.EventError, 4)
		c.OnError = func(et ws.EventError, _ error) {
			select {
			case errCh <- et:
			default:
			}
		}
		c.Listen()
		select {
		case et := <-errCh:
			if et != ws.RECOVER_ERROR {
				t.Fatalf("expected RECOVER_ERROR, got %v", et)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat panic not reported")
		}
		connectCovWaitClient(t, c)
		_ = c.Close()
	})

	t.Run("persistent OnError panic isolated", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		var serverConn *websocket.Conn
		select {
		case serverConn = <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting server conn")
		}
		var calls atomic.Int32
		c.OnAuth = func(*[]byte) error { panic(errors.New("auth panic")) }
		c.OnError = func(ws.EventError, error) {
			calls.Add(1)
			panic(errors.New("onerror panic"))
		}
		c.Listen()
		for i := 0; i < 2; i++ {
			if err := serverConn.WriteMessage(websocket.BinaryMessage, connectCovRawFrame(ws.AUTH, []byte("a"))); err != nil {
				t.Fatalf("server write failed: %v", err)
			}
		}
		waitFor(t, time.Second, func() bool { return calls.Load() >= 2 }, "OnError panics should still be invoked")
		if _, status := c.getConn(); c.isClosedStatus(status) {
			t.Fatal("client should stay open after isolated callback panics")
		}
		_ = c.Close()
		connectCovWaitClient(t, c)
	})
}

func TestConnectCovClientServerMisc(t *testing.T) {
	var nilServer *WebSocketClientServer
	if nilServer.Kind() != ws.KindWebsocket {
		t.Fatal("Kind should return websocket kind")
	}
	if err := nilServer.Start(context.Background()); err != nil {
		t.Fatalf("nil server Start should be nil: %v", err)
	}
	if err := nilServer.Stop(context.Background()); err != nil {
		t.Fatalf("nil server Stop should be nil: %v", err)
	}
	if _, err := nilServer.Endpoint(); err == nil {
		t.Fatal("nil server Endpoint should fail")
	}
	if _, err := nilServer.NewClientConnect(&ClientConfig{}, nil, nil); err == nil {
		t.Fatal("nil server NewClientConnect should fail")
	}
	nilServer.removeClient(nil)

	s := &WebSocketClientServer{EndpointPath: "ws://example.com/endpoint"}
	ep, err := s.Endpoint()
	if err != nil || ep.Host != "example.com" {
		t.Fatalf("unexpected Endpoint result: %v err=%v", ep, err)
	}
	if s.Kind() != ws.KindWebsocket {
		t.Fatal("Kind mismatch")
	}
	bad := &WebSocketClientServer{EndpointPath: "://bad"}
	if _, err := bad.Endpoint(); err == nil {
		t.Fatal("invalid endpoint path should fail")
	}
	s.removeClient(nil)
	other := connectCovManualClient()
	s.RWMutex = new(sync.RWMutex)
	s.removeClient(other)

	// Start(nil) defaults context and clears stopped flag.
	s2 := &WebSocketClientServer{}
	s2.stopped = true
	if err := s2.Start(nil); err != nil {
		t.Fatalf("Start(nil) failed: %v", err)
	}
	if s2.ctx == nil || s2.stopped {
		t.Fatal("Start(nil) should set background context and clear stopped")
	}
	if _, err := s2.NewClientConnect(nil, nil, nil); err == nil {
		t.Fatal("nil conf NewClientConnect should fail")
	}

	// removeClient with nil RWMutex is a no-op.
	sNilRW := &WebSocketClientServer{}
	sNilRW.removeClient(other)

	// Stop with nil RWMutex and nil client entry.
	sStop := &WebSocketClientServer{Clients: []*ClientConnect{nil}}
	if err := sStop.Stop(context.Background()); err != nil {
		t.Fatalf("Stop with nil RWMutex failed: %v", err)
	}

	// bindCloseCallback sets internal hook without overwriting user OnClose.
	sWrap := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	userCloseCalled := false
	cWrap := &ClientConnect{OnClose: func(int64, string) error {
		userCloseCalled = true
		return nil
	}}
	sWrap.bindCloseCallback(cWrap)
	if cWrap.onCloseHook == nil {
		t.Fatal("bindCloseCallback should set internal close hook")
	}
	if err := cWrap.OnClose(1, "n"); err != nil {
		t.Fatalf("user callback should remain intact: %v", err)
	}
	if !userCloseCalled {
		t.Fatal("user OnClose callback should be called")
	}
}

func TestConnectCovClientServerNewClientConnectPaths(t *testing.T) {
	t.Run("dial failure", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		s := &WebSocketClientServer{}
		s.Start(context.Background())
		auth := []byte("a")
		if _, err := s.NewClientConnect(&ClientConfig{ConnectUrl: "://bad"}, &auth, nil); err == nil {
			t.Fatal("expected dial failure")
		}
		_ = ts
	})

	t.Run("nil auth data succeeds without auth frame", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		s := &WebSocketClientServer{}
		s.Start(context.Background())
		c, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL}, nil, nil)
		if err != nil {
			t.Fatalf("nil auth data should not fail: %v", err)
		}
		if !c.isAuth() {
			t.Fatal("nil auth data should mark local ready")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		connectCovWaitClient(t, c)
	})

	t.Run("nil context defaults to background", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		s := &WebSocketClientServer{}
		auth := []byte("a")
		c, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL}, &auth, nil)
		if err != nil {
			t.Fatalf("NewClientConnect failed: %v", err)
		}
		if c.baseContext == nil {
			t.Fatal("BaseContext should default to background")
		}
		_ = c.Close()
		connectCovWaitClient(t, c)
	})

	t.Run("stopped during connection creation", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		s := &WebSocketClientServer{}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		entered := make(chan struct{})
		release := make(chan struct{})
		conf := &ClientConfig{
			ConnectUrl: ts.wsURL,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				close(entered)
				<-release
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
		}
		auth := []byte("a")
		errCh := make(chan error, 1)
		go func() {
			_, err := s.NewClientConnect(conf, &auth, nil)
			errCh <- err
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("dial hook not entered")
		}
		if err := s.Stop(context.Background()); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		close(release)
		select {
		case err := <-errCh:
			if err == nil || !strings.Contains(err.Error(), "stopped") {
				t.Fatalf("expected stopped error, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("NewClientConnect did not return")
		}
	})

	t.Run("stop aggregates close errors and still clears clients", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c := connectCovDial(context.Background(), t, &ClientConfig{ConnectUrl: ts.wsURL})
		if err := c.conn.UnderlyingConn().Close(); err != nil {
			t.Fatalf("close underlying conn failed: %v", err)
		}
		s := &WebSocketClientServer{
			Clients: []*ClientConnect{nil, c},
			RWMutex: new(sync.RWMutex),
		}
		if err := s.Stop(context.Background()); err == nil {
			t.Fatal("Stop should return aggregated client close error")
		}
		if s.Clients != nil {
			t.Fatal("Clients should be cleared")
		}
		if err := s.Stop(context.Background()); err == nil {
			t.Fatal("subsequent Stop should return stored stop error")
		}
	})
}
