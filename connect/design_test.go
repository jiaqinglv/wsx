package connect

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

type testWSServer struct {
	srv     *httptest.Server
	wsURL   string
	mu      sync.Mutex
	conns   []*websocket.Conn
	wg      sync.WaitGroup
	onRead  func(messageType int, data []byte)
	newConn chan *websocket.Conn
}

func newTestWSServer(t *testing.T, onRead func(messageType int, data []byte)) *testWSServer {
	t.Helper()
	ts := &testWSServer{
		onRead:  onRead,
		newConn: make(chan *websocket.Conn, 8),
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}
	ts.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ts.wg.Add(1)
		defer ts.wg.Done()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ts.mu.Lock()
		ts.conns = append(ts.conns, conn)
		ts.mu.Unlock()
		select {
		case ts.newConn <- conn:
		default:
		}
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if ts.onRead != nil {
				ts.onRead(messageType, data)
			}
		}
	}))
	ts.wsURL = "ws" + strings.TrimPrefix(ts.srv.URL, "http")
	t.Cleanup(func() {
		ts.mu.Lock()
		for _, conn := range ts.conns {
			_ = conn.Close()
		}
		ts.mu.Unlock()
		ts.srv.Close()
		done := make(chan struct{})
		go func() {
			ts.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("test websocket server handlers did not exit")
		}
	})
	return ts
}

func TestNewWebSocketClientWithContext(t *testing.T) {
	ts := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	conf := &ClientConfig{
		ID:            1,
		Name:          "ctx-client",
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: 20 * time.Millisecond,
	}

	c, err := NewWebSocketClientWithContext(ctx, conf, nil)
	if err != nil {
		t.Fatalf("NewWebSocketClientWithContext failed: %v", err)
	}
	defer c.Close()
	if c.baseContext != ctx {
		t.Fatal("BaseContext was not set to provided context")
	}

	cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.Heartbeat()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Heartbeat returned error after cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Heartbeat did not return after context cancel")
	}
}

func TestNewWebSocketClientNilContext(t *testing.T) {
	ts := newTestWSServer(t, nil)
	conf := &ClientConfig{
		ID:         2,
		Name:       "nil-ctx",
		ConnectUrl: ts.wsURL,
	}
	c, err := NewWebSocketClientWithContext(nil, conf, nil)
	if err != nil {
		t.Fatalf("NewWebSocketClientWithContext failed: %v", err)
	}
	defer c.Close()
	if c.baseContext == nil {
		t.Fatal("BaseContext should default to background context")
	}
}

func TestClientEventsOnEmitOff(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.On("evt", func(*[]byte) error { return nil })
	nilClient.Off("evt")
	if err := nilClient.Emit("evt", nil); err == nil {
		t.Fatal("nil client Emit should return error")
	}

	c := &ClientConnect{}
	c.On("evt", func(data *[]byte) error {
		if data == nil || string(*data) != "hello" {
			t.Fatalf("unexpected event data: %v", data)
		}
		return nil
	})
	payload := []byte("hello")
	if err := c.Emit("evt", &payload); err != nil {
		t.Fatalf("Emit failed: %v", err)
	}
	if err := c.Emit("missing", &payload); err == nil {
		t.Fatal("Emit for unregistered event should return error")
	}
	if err := c.dispatchEvent("missing", &payload); err != nil {
		t.Fatalf("dispatchEvent for unregistered event should be nil, got: %v", err)
	}

	c.Off("evt")
	if err := c.Emit("evt", &payload); err == nil {
		t.Fatal("Emit after Off should return error")
	}
	// nil-event safe
	c.On("evt", nil)
}

func TestSendAuthDataMarksAuthAndSendAfterClose(t *testing.T) {
	received := make(chan []byte, 4)
	ts := newTestWSServer(t, func(messageType int, data []byte) {
		if messageType == websocket.BinaryMessage {
			select {
			case received <- append([]byte(nil), data...):
			default:
			}
		}
	})
	conf := &ClientConfig{
		ID:              3,
		Name:            "auth-client",
		ConnectUrl:      ts.wsURL,
		ProtocolVersion: "v1",
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	if c.isAuth() {
		t.Fatal("new client should not be authenticated")
	}
	authData := []byte(`{"token":"t"}`)
	if err := c.SendAuthData(&authData); err != nil {
		t.Fatalf("SendAuthData failed: %v", err)
	}
	if !c.isAuth() {
		t.Fatal("IsAuth should be true after SendAuthData success")
	}

	select {
	case msg := <-received:
		if len(msg) < 4 || ws.ClientMessageType(binary.BigEndian.Uint32(msg[:4])) != ws.AUTH {
			t.Fatalf("unexpected auth frame: %v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not receive auth frame")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
	data := []byte("x")
	if err := c.SendBytes(&data); err == nil {
		t.Fatal("SendBytes after Close should return error")
	}
	if err := c.SendText(&data); err == nil {
		t.Fatal("SendText after Close should return error")
	}
	if err := c.SendData(connectBinaryType, "x"); err == nil {
		t.Fatal("SendData after Close should return error")
	}
}

func TestClientServerStopAndCloseRemoval(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var server WebSocketClientServer
	serverCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := server.Start(serverCtx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	auth := []byte("auth")
	conf := &ClientConfig{
		ID:         10,
		Name:       "server-client",
		ConnectUrl: ts.wsURL,
	}
	c, err := server.NewClientConnect(conf, &auth, nil)
	if err != nil {
		t.Fatalf("NewClientConnect failed: %v", err)
	}
	server.RWMutex.RLock()
	gotClients := len(server.Clients)
	server.RWMutex.RUnlock()
	if gotClients != 1 {
		t.Fatalf("expected 1 client, got %d", gotClients)
	}
	if c.baseContext != serverCtx {
		t.Fatal("NewClientConnect should use context saved by Start")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, time.Second, func() bool {
		server.RWMutex.RLock()
		defer server.RWMutex.RUnlock()
		return len(server.Clients) == 0
	}, "client was not removed from Clients on close")

	conf2 := &ClientConfig{
		ID:         11,
		Name:       "server-client-2",
		ConnectUrl: ts.wsURL,
	}
	c2, err := server.NewClientConnect(conf2, &auth, nil)
	if err != nil {
		t.Fatalf("second NewClientConnect failed: %v", err)
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop should be idempotent: %v", err)
	}
	server.RWMutex.RLock()
	if len(server.Clients) != 0 {
		server.RWMutex.RUnlock()
		t.Fatalf("Clients should be empty after Stop")
	}
	server.RWMutex.RUnlock()
	conn, status := c2.getConn()
	if conn != nil || !c2.isClosedStatus(status) {
		t.Fatal("client should be closed by Stop")
	}
	if _, err := server.NewClientConnect(conf2, &auth, nil); err == nil {
		t.Fatal("NewClientConnect after Stop should return error")
	}
}

func TestClientConcurrentCloseAndSend(t *testing.T) {
	ts := newTestWSServer(t, nil)
	conf := &ClientConfig{
		ID:         20,
		Name:       "race-client",
		ConnectUrl: ts.wsURL,
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	payload := []byte("payload")
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = c.SendBytes(&payload)
				_ = c.SendData(connectBinaryType, "x")
				_ = c.Ping("p")
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.Close()
		}()
	}
	wg.Wait()
}

func TestListenDispatchesEventWithTaskPool(t *testing.T) {
	authReceived := make(chan struct{}, 1)
	ts := newTestWSServer(t, func(messageType int, data []byte) {
		if messageType == websocket.BinaryMessage && len(data) >= 4 {
			if ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) == ws.AUTH {
				select {
				case authReceived <- struct{}{}:
				default:
				}
			}
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	taskPool, err := pool.New(pool.Options{Size: 4})
	if err != nil {
		t.Fatalf("create pool failed: %v", err)
	}
	defer func() { _ = taskPool.ReleaseContext(context.Background()) }()

	conf := &ClientConfig{
		ID:              30,
		Name:            "listen-client",
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   50 * time.Millisecond,
		ProtocolVersion: "v1",
	}
	c, err := NewWebSocketClientWithContext(ctx, conf, taskPool)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	eventCh := make(chan string, 1)
	c.On("my-event", func(data *[]byte) error {
		if data != nil {
			eventCh <- string(*data)
		}
		return nil
	})
	auth := []byte("token")
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData failed: %v", err)
	}
	select {
	case <-authReceived:
	case <-time.After(2 * time.Second):
		t.Fatal("auth not received")
	}

	c.Listen()

	var serverConn *websocket.Conn
	select {
	case serverConn = <-ts.newConn:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting server connection")
	}
	eventMsg := ws.EventMessage{EventName: "my-event", Data: []byte("hello")}
	raw, err := json.Marshal(eventMsg)
	if err != nil {
		t.Fatalf("marshal event failed: %v", err)
	}
	frame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
	if err != nil {
		t.Fatalf("NewSendMessage failed: %v", err)
	}
	if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("server write failed: %v", err)
	}

	select {
	case got := <-eventCh:
		if got != "hello" {
			t.Fatalf("expected hello, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event was not dispatched")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-timer.C:
			if cond() {
				return
			}
			t.Fatal(msg)
		default:
			runtime.Gosched()
		}
	}
}

func TestNewWebSocketClientAutoListen(t *testing.T) {
	ts := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
		ID:              40,
		Name:            "auto-listen",
		ConnectUrl:      ts.wsURL,
		ProtocolVersion: "v1",
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	eventCh := make(chan string, 2)
	c.On("auto-event", func(data *[]byte) error {
		if data != nil {
			eventCh <- string(*data)
		}
		return nil
	})
	// Listen 必须幂等，重复调用不能产生第二个读协程。
	c.Listen()
	auth := []byte(`{"token":"t"}`)
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData failed: %v", err)
	}
	var serverConn *websocket.Conn
	select {
	case serverConn = <-ts.newConn:
	case <-time.After(2 * time.Second):
		t.Fatal("server connection not observed")
	}
	raw, err := json.Marshal(ws.EventMessage{EventName: "auto-event", Data: []byte("auto")})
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
	select {
	case got := <-eventCh:
		if got != "auto" {
			t.Fatalf("auto event data = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("standalone client did not read event without explicit Listen")
	}
}

func TestClientReadLimitBoundary(t *testing.T) {
	t.Run("invalid config", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:     ts.wsURL,
			MaxMessageSize: 3,
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "max message size") {
			t.Fatalf("expected max message size config error, got %v", err)
		}
	})

	t.Run("default and negative limit", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		for _, limit := range []int64{0, -1} {
			conf := &ClientConfig{ConnectUrl: ts.wsURL, MaxMessageSize: limit}
			c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
			if err != nil {
				t.Fatalf("dial with limit %d failed: %v", limit, err)
			}
			if c.readLimit != defaultMaxMessageSize {
				t.Fatalf("readLimit = %d, want %d", c.readLimit, defaultMaxMessageSize)
			}
			_ = c.Close()
		}
	})

	t.Run("manual frame boundary includes header", func(t *testing.T) {
		c := connectCovManualClient()
		c.authReady = true
		c.malformedFramePolicy = "lenient"
		c.readLimit = 8 // 4 字节类型头 + 4 字节 payload
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		var gotType uint32
		var got string
		c.OnBinaryMessage = func(messageType uint32, _ *ClientConnect, message *[]byte) error {
			gotType = messageType
			if message != nil {
				got = string(*message)
			}
			return nil
		}
		payload := []byte("1234")
		frame := connectCovRawFrame(connectBinaryType, payload)
		if len(frame) != 8 {
			t.Fatalf("frame len = %d", len(frame))
		}
		if !c.handleMessage(websocket.BinaryMessage, frame) {
			t.Fatal("frame at limit should continue")
		}
		if gotType != uint32(connectBinaryType) || got != "1234" {
			t.Fatalf("callback args type=%v data=%q", gotType, got)
		}
		tooLarge := connectCovRawFrame(connectBinaryType, []byte("12345"))
		if !c.handleMessage(websocket.BinaryMessage, tooLarge) {
			t.Fatal("oversized frame should continue")
		}
		if !errors.Is(lastError(rec), ws.ErrMessageTooLarge) {
			t.Fatalf("expected ErrMessageTooLarge, got %v", lastError(rec))
		}
		// 文本消息同样按完整帧上限校验。
		c.handleMessage(websocket.TextMessage, []byte("123456789"))
		if !errors.Is(lastError(rec), ws.ErrMessageTooLarge) {
			t.Fatalf("expected text ErrMessageTooLarge, got %v", lastError(rec))
		}
	})

	t.Run("websocket read limit enforces frame", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:     ts.wsURL,
			MaxMessageSize: 8,
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		defer c.Close()
		c.rwMutex.Lock()
		c.authReady = true
		c.rwMutex.Unlock()
		recv := make(chan string, 1)
		c.OnBinaryMessage = func(_ uint32, _ *ClientConnect, message *[]byte) error {
			if message != nil {
				recv <- string(*message)
			}
			return nil
		}
		errCh := make(chan error, 1)
		c.OnError = func(et ws.EventError, err error) {
			if et == ws.WS_READ_MESSAGE_ERROR {
				select {
				case errCh <- err:
				default:
				}
			}
		}
		c.Listen()
		serverConn := <-ts.newConn
		defer serverConn.Close()
		payload := []byte("1234")
		frame, err := ws.NewSendMessage(connectBinaryType, &payload)
		if err != nil {
			t.Fatal(err)
		}
		if len(*frame.Message) != 8 {
			t.Fatalf("frame len = %d", len(*frame.Message))
		}
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-recv:
			if got != "1234" {
				t.Fatalf("payload = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("frame at read limit not delivered")
		}
		big := []byte("12345")
		bigFrame, err := ws.NewSendMessage(connectBinaryType, &big)
		if err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *bigFrame.Message); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-errCh:
			if !errors.Is(err, websocket.ErrReadLimit) {
				t.Fatalf("expected ErrReadLimit, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("oversized frame did not trigger read limit error")
		}
	})
}

func lastError(rec *connectCovErrRecorder) error {
	if rec == nil {
		return nil
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.lastErrs) == 0 {
		return nil
	}
	return rec.lastErrs[len(rec.lastErrs)-1]
}

func TestConnectLoggerRedaction(t *testing.T) {
	if got := redactURL(""); got != "" {
		t.Fatalf("redactURL empty = %q", got)
	}
	if got := redactURL("://bad"); got != "<redacted-url>" {
		t.Fatalf("redactURL invalid = %q", got)
	}
	raw := "ws://user:secret@example.com/path?token=supersecret&other=value#frag"
	redacted := redactURL(raw)
	for _, secret := range []string{"user", "secret", "supersecret", "value", "frag"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("redacted URL %q still contains %q", redacted, secret)
		}
	}
	if !strings.Contains(redacted, "example.com") || !strings.Contains(redacted, "REDACTED") {
		t.Fatalf("unexpected redacted URL: %q", redacted)
	}
	if got := redactURL("ws://example.com/socket"); got != "ws://example.com/socket" {
		t.Fatalf("plain URL changed: %q", got)
	}
	if got := redactLogError(nil, raw); got != "" {
		t.Fatalf("nil error = %q", got)
	}
	if got := redactLogError(errors.New("boom"), ""); got != "boom" {
		t.Fatalf("empty url error = %q", got)
	}
	if got := redactLogError(errors.New("boom"), "://bad"); got != "boom" {
		t.Fatalf("invalid url error = %q", got)
	}
	errText := redactLogError(fmt.Errorf("dial %s failed token=%s", raw, "supersecret"), raw)
	if strings.Contains(errText, "secret") || strings.Contains(errText, "supersecret") {
		t.Fatalf("error not redacted: %q", errText)
	}
	if loggerOr(nil) == nil {
		t.Fatal("loggerOr(nil) returned nil")
	}
	custom := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	if loggerOr(custom) != custom {
		t.Fatal("loggerOr did not return provided logger")
	}
	var nilClient *ClientConnect
	if nilClient.logger() == nil {
		t.Fatal("nil client logger is nil")
	}
	if (&ClientConnect{Logger: custom}).logger() != custom {
		t.Fatal("client logger not used")
	}
	var nilServer *WebSocketClientServer
	if nilServer.logger() == nil {
		t.Fatal("nil server logger is nil")
	}
	if (&WebSocketClientServer{Logger: custom}).logger() != custom {
		t.Fatal("server logger not used")
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	dialURL := "ws://alice:topsecret@example.invalid/ws?token=leakme"
	_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: dialURL,
		Logger:     logger,
		dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
			return nil, nil, fmt.Errorf("custom dial %s token=%s", dialURL, "leakme")
		},
	}, nil)
	if err == nil {
		t.Fatal("expected dial error")
	}
	logged := buf.String()
	for _, secret := range []string{"alice", "topsecret", "leakme"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("log output leaked %q: %s", secret, logged)
		}
	}
	if !strings.Contains(logged, "REDACTED") {
		t.Fatalf("log output missing redaction marker: %s", logged)
	}
}

func TestWaitAuthOrClosed(t *testing.T) {
	var nilClient *ClientConnect
	if nilClient.waitAuthOrClosed() {
		t.Fatal("nil client should not proceed")
	}
	manual := &ClientConnect{}
	if !manual.waitAuthOrClosed() {
		t.Fatal("manual client without authCh should proceed")
	}
	closed := make(chan struct{})
	close(closed)
	closedClient := &ClientConnect{
		rwMutex:     new(sync.RWMutex),
		closed:      closed,
		authCh:      make(chan struct{}),
		baseContext: context.Background(),
	}
	if closedClient.waitAuthOrClosed() {
		t.Fatal("closed client should not proceed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ctxClient := &ClientConnect{
		rwMutex:     new(sync.RWMutex),
		closed:      make(chan struct{}),
		authCh:      make(chan struct{}),
		baseContext: ctx,
	}
	if ctxClient.waitAuthOrClosed() {
		t.Fatal("canceled context should not proceed")
	}
	authClient := &ClientConnect{
		rwMutex:     new(sync.RWMutex),
		closed:      make(chan struct{}),
		authCh:      make(chan struct{}),
		baseContext: context.Background(),
	}
	close(authClient.authCh)
	if !authClient.waitAuthOrClosed() {
		t.Fatal("ready client should proceed")
	}
	authClient2 := &ClientConnect{
		rwMutex:     new(sync.RWMutex),
		closed:      make(chan struct{}),
		authCh:      make(chan struct{}),
		baseContext: context.Background(),
	}
	go func() {
		close(authClient2.authCh)
	}()
	if !authClient2.waitAuthOrClosed() {
		t.Fatal("client should proceed after auth channel closes")
	}
}
