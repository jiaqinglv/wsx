package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func reconnectTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeReconnectClient struct {
	sendErr  error
	startErr error
}

func (f *fakeReconnectClient) On(string, ws.ClientEvent) {}
func (f *fakeReconnectClient) SetOnBinaryMessage(func(uint32, *connect.ClientConnect, *[]byte) error) {
}
func (f *fakeReconnectClient) SetOnError(func(ws.EventError, error)) {}
func (f *fakeReconnectClient) Start() error                          { return f.startErr }
func (f *fakeReconnectClient) SendData(ws.ClientMessageType, any) error {
	return f.sendErr
}
func (f *fakeReconnectClient) Close() error { return nil }

func newLocalWSServer(t *testing.T) (string, <-chan *websocket.Conn) {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conns := make(chan *websocket.Conn, 4)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conns <- conn
		go func() {
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}()
	}))
	t.Cleanup(ts.Close)
	return "ws" + strings.TrimPrefix(ts.URL, "http"), conns
}

func TestReconnectHandlers(t *testing.T) {
	h := &reconnectHandlers{logger: reconnectTestLogger()}
	if err := h.onNews(nil); err != nil {
		t.Fatal(err)
	}
	data := []byte("hello")
	if err := h.onNews(&data); err != nil {
		t.Fatal(err)
	}
	if err := h.onBinary(100, &connect.ClientConnect{}, &data); err != nil {
		t.Fatal(err)
	}
	h.onError(ws.CLOSE_ERROR, errors.New("err"))
	h.onReconnected(2)
	h.onReconnectFailed(3, errors.New("failed"))
}

func TestReconnectRunBranches(t *testing.T) {
	ctx := context.Background()

	if code := runWithDeps(ctx, []string{"-bad-flag"}, defaultReconnectDeps()); code != 1 {
		t.Fatalf("parse error code = %d", code)
	}

	deps := defaultReconnectDeps()
	deps.marshal = func(any) ([]byte, error) { return nil, errors.New("marshal fail") }
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("marshal error code = %d", code)
	}

	deps = defaultReconnectDeps()
	deps.newClient = func(context.Context, connect.ReconnectConfig) (reconnectClient, error) {
		return nil, errors.New("dial fail")
	}
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("newClient error code = %d", code)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	deps = defaultReconnectDeps()
	deps.newClient = func(context.Context, connect.ReconnectConfig) (reconnectClient, error) {
		return &fakeReconnectClient{sendErr: errors.New("send fail")}, nil
	}
	if code := runWithDeps(canceled, nil, deps); code != 0 {
		t.Fatalf("sendData error run code = %d", code)
	}

	deps = defaultReconnectDeps()
	deps.newClient = func(context.Context, connect.ReconnectConfig) (reconnectClient, error) {
		return &fakeReconnectClient{startErr: errors.New("start fail")}, nil
	}
	if code := runWithDeps(canceled, nil, deps); code != 1 {
		t.Fatalf("start error run code = %d", code)
	}
}

func TestReconnectRunSuccessWithFakeClient(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	deps := defaultReconnectDeps()
	deps.newClient = func(context.Context, connect.ReconnectConfig) (reconnectClient, error) {
		return &fakeReconnectClient{}, nil
	}
	if code := runWithDeps(canceled, nil, deps); code != 0 {
		t.Fatalf("success run code = %d", code)
	}
}

func TestReconnectDefaultDeps(t *testing.T) {
	url, conns := newLocalWSServer(t)
	deps := defaultReconnectDeps()
	if data, err := deps.marshal(map[string]string{"a": "b"}); err != nil || len(data) == 0 {
		t.Fatalf("default marshal err=%v data=%q", err, data)
	}
	ctx, cancel := context.WithCancel(context.Background())
	client, err := deps.newClient(ctx, connect.ReconnectConfig{
		Client:     connect.ClientConfig{ConnectUrl: url, HeartbeatTime: 50 * time.Millisecond},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		cancel()
		t.Fatalf("default newClient err = %v", err)
	}
	if err := client.Start(); err != nil {
		cancel()
		t.Fatalf("default Start err = %v", err)
	}
	select {
	case conn := <-conns:
		defer conn.Close()
	case <-time.After(3 * time.Second):
		_ = client.Close()
		cancel()
		t.Fatal("default reconnect client did not connect")
	}
	_ = client.Close()
	cancel()
}

func TestReconnectMain(t *testing.T) {
	oldArgs := os.Args
	oldExit := exitFunc
	defer func() {
		exitFunc = oldExit
		os.Args = oldArgs
	}()
	os.Args = []string{"reconnect", "-bad-flag"}
	var got int
	exitFunc = func(code int) { got = code }
	main()
	if got != 1 {
		t.Fatalf("main exit code = %d, want 1", got)
	}
}

func TestReconnectRunAuthProviderRefreshesOnReconnect(t *testing.T) {
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conns := make(chan *websocket.Conn, 4)
	authCh := make(chan ws.ClientAuthMessage, 4)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conns <- conn
		go func() {
			for {
				messageType, data, err := conn.ReadMessage()
				if err != nil {
					return
				}
				if messageType != websocket.BinaryMessage {
					continue
				}
				// 默认 reconnect 客户端使用 v2 帧（8 字节头）。
				typ, payload, err := (protocol.CodecV2{}).DecodeFrame(data)
				if err != nil || typ != ws.AUTH {
					continue
				}
				auth, err := ws.ParseClientAuthMessage(payload)
				if err != nil {
					continue
				}
				authCh <- *auth
			}
		}()
	}))
	t.Cleanup(ts.Close)
	url := "ws" + strings.TrimPrefix(ts.URL, "http")

	var marshalCalls atomic.Int32
	deps := defaultReconnectDeps()
	deps.marshal = func(v any) ([]byte, error) {
		marshalCalls.Add(1)
		return json.Marshal(v)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- runWithDeps(ctx, []string{"-url", url, "-token", "fresh-token"}, deps)
	}()

	var serverConns []*websocket.Conn
	defer func() {
		for _, conn := range serverConns {
			_ = conn.Close()
		}
	}()
	select {
	case conn := <-conns:
		serverConns = append(serverConns, conn)
	case <-time.After(3 * time.Second):
		t.Fatal("初始连接未建立")
	}
	select {
	case auth := <-authCh:
		if auth.Token != "fresh-token" || auth.ID != 1002 || auth.Timestamp <= 0 {
			t.Fatalf("首次认证数据 = %+v", auth)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("首次认证帧未收到")
	}
	if marshalCalls.Load() < 1 {
		t.Fatal("AuthProvider 未被调用")
	}

	// 关闭首个服务端连接触发自动重连，确认再次调用 AuthProvider 生成认证数据。
	_ = serverConns[0].Close()
	select {
	case conn := <-conns:
		serverConns = append(serverConns, conn)
	case <-time.After(4 * time.Second):
		t.Fatal("重连未建立")
	}
	select {
	case auth := <-authCh:
		if auth.Token != "fresh-token" || auth.Timestamp <= 0 {
			t.Fatalf("重连认证数据 = %+v", auth)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("重连认证帧未收到")
	}
	if marshalCalls.Load() < 2 {
		t.Fatalf("AuthProvider 调用次数 = %d, want >= 2", marshalCalls.Load())
	}

	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("reconnect 示例退出码 = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect 示例未在取消后退出")
	}
}
