package ws_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func e2eDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type e2eServerMsg struct {
	client *ws.Client
	typ    uint32
	data   []byte
}

func startProtocolE2EServer(
	t *testing.T,
	mutate func(*ws.WSConfig),
	onAuth func(),
	onBinary func(*ws.Client, uint32, []byte),
) (string, *ws.Server) {
	t.Helper()
	cfg := &ws.WSConfig{Addr: "127.0.0.1:0", IdleTimeout: -1}
	if mutate != nil {
		mutate(cfg)
	}
	srv, err := ws.NewServer(context.Background(), cfg, e2eDiscardLogger(), func(s *ws.Server) {
		s.OnAuth = func(*ws.Client, *[]byte) error {
			if onAuth != nil {
				onAuth()
			}
			return nil
		}
		s.SetOnBinaryMessage(func(messageType uint32, c *ws.Client, message *[]byte) error {
			if onBinary != nil {
				var payload []byte
				if message != nil {
					payload = append([]byte(nil), (*message)...)
				}
				onBinary(c, messageType, payload)
			}
			return nil
		})
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return "ws" + strings.TrimPrefix(ts.URL, "http"), srv
}

func TestProtocolDefaultE2EConnectToServerV2(t *testing.T) {
	authCh := make(chan struct{}, 4)
	binCh := make(chan e2eServerMsg, 4)
	url, _ := startProtocolE2EServer(t, nil,
		func() {
			select {
			case authCh <- struct{}{}:
			default:
			}
		},
		func(c *ws.Client, typ uint32, data []byte) {
			binCh <- e2eServerMsg{client: c, typ: typ, data: data}
		},
	)

	// 默认配置（不设置 ProtocolVersion/MalformedFramePolicy）应协商 v2 并互通。
	c, err := connect.NewWebSocketClientWithContext(context.Background(), &connect.ClientConfig{
		ConnectUrl:    url,
		HeartbeatTime: time.Hour,
		Logger:        e2eDiscardLogger(),
	}, nil)
	if err != nil {
		t.Fatalf("connect dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	gotCh := make(chan e2eClientMsg, 4)
	c.SetOnBinaryMessage(func(messageType uint32, _ *connect.ClientConnect, message *[]byte) error {
		var payload []byte
		if message != nil {
			payload = append([]byte(nil), (*message)...)
		}
		gotCh <- e2eClientMsg{typ: messageType, data: payload}
		return nil
	})
	if err := c.Start(); err != nil {
		t.Fatalf("connect Start: %v", err)
	}
	auth := []byte(`{"token":"t"}`)
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData: %v", err)
	}
	select {
	case <-authCh:
	case <-time.After(2 * time.Second):
		t.Fatal("default server did not receive v2 AUTH")
	}
	if err := c.SendData(100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendData: %v", err)
	}
	var srvMsg e2eServerMsg
	select {
	case srvMsg = <-binCh:
	case <-time.After(2 * time.Second):
		t.Fatal("default server did not receive v2 binary frame")
	}
	if srvMsg.typ != 100 || !strings.Contains(string(srvMsg.data), `"k":"v"`) {
		t.Fatalf("server binary type=%d data=%q", srvMsg.typ, srvMsg.data)
	}
	if err := srvMsg.client.SendData(101, map[string]string{"echo": "ok"}); err != nil {
		t.Fatalf("server SendData: %v", err)
	}
	select {
	case got := <-gotCh:
		if got.typ != 101 || !strings.Contains(string(got.data), `"echo":"ok"`) {
			t.Fatalf("client binary type=%d data=%q", got.typ, got.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("default connect client did not receive v2 server response")
	}
}

type e2eClientMsg struct {
	typ  uint32
	data []byte
}

func TestProtocolDefaultE2EConnectSendsV2Frame(t *testing.T) {
	// 默认 connect 配置（空 ProtocolVersion）未收到入站前发送的首个心跳为 v2 帧。
	ts, recv := startRawE2EServer(t)
	c, err := connect.NewWebSocketClientWithContext(context.Background(), &connect.ClientConfig{
		ConnectUrl:    ts,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        e2eDiscardLogger(),
	}, nil)
	if err != nil {
		t.Fatalf("connect dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	if err := c.Start(); err != nil {
		t.Fatalf("connect Start: %v", err)
	}
	select {
	case f := <-recv:
		typ, payload, err := (protocol.CodecV2{}).DecodeFrame(f)
		if err != nil || typ != ws.HEARTBEAT || string(payload) != string([]byte{20}) {
			t.Fatalf("default heartbeat decode=(%d,%q,%v) raw=%v", typ, payload, err, f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("default connect did not send heartbeat frame")
	}
}

func TestProtocolDefaultE2EV1ClientToAutoServer(t *testing.T) {
	authCh := make(chan struct{}, 4)
	binCh := make(chan e2eServerMsg, 4)
	url, _ := startProtocolE2EServer(t, nil,
		func() {
			select {
			case authCh <- struct{}{}:
			default:
			}
		},
		func(c *ws.Client, typ uint32, data []byte) {
			binCh <- e2eServerMsg{client: c, typ: typ, data: data}
		},
	)

	// 旧 v1 客户端（原始 4 字节头）连接默认 auto 服务器：首帧锁定 v1 并正常互通。
	raw, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial raw v1 client: %v", err)
	}
	defer raw.Close()
	auth := protocol.EncodeFrame(ws.AUTH, []byte("v1-auth"))
	if err := raw.WriteMessage(websocket.BinaryMessage, auth); err != nil {
		t.Fatal(err)
	}
	select {
	case <-authCh:
	case <-time.After(2 * time.Second):
		t.Fatal("default auto server did not accept v1 AUTH")
	}
	dataFrame := protocol.EncodeFrame(100, []byte("hello-v1"))
	if err := raw.WriteMessage(websocket.BinaryMessage, dataFrame); err != nil {
		t.Fatal(err)
	}
	var srvMsg e2eServerMsg
	select {
	case srvMsg = <-binCh:
	case <-time.After(2 * time.Second):
		t.Fatal("default auto server did not receive v1 binary frame")
	}
	if srvMsg.typ != 100 || string(srvMsg.data) != "hello-v1" {
		t.Fatalf("server v1 binary type=%d data=%q", srvMsg.typ, srvMsg.data)
	}
	if err := srvMsg.client.SendData(101, map[string]string{"from": "v1"}); err != nil {
		t.Fatalf("server SendData to v1: %v", err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	mt, payload, err := raw.ReadMessage()
	if err != nil || mt != websocket.BinaryMessage {
		t.Fatalf("raw v1 client read mt=%d err=%v", mt, err)
	}
	typ, body, err := (protocol.CodecV1{}).DecodeFrame(payload)
	if err != nil || typ != 101 || !strings.Contains(string(body), `"from":"v1"`) {
		t.Fatalf("server response for v1 client=(%d,%q,%v)", typ, body, err)
	}
}

func TestProtocolExplicitV1E2E(t *testing.T) {
	authCh := make(chan struct{}, 4)
	binCh := make(chan e2eServerMsg, 4)
	url, _ := startProtocolE2EServer(t,
		func(cfg *ws.WSConfig) { cfg.ProtocolVersion = "v1" },
		func() {
			select {
			case authCh <- struct{}{}:
			default:
			}
		},
		func(c *ws.Client, typ uint32, data []byte) {
			binCh <- e2eServerMsg{client: c, typ: typ, data: data}
		},
	)
	c, err := connect.NewWebSocketClientWithContext(context.Background(), &connect.ClientConfig{
		ConnectUrl:      url,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		Logger:          e2eDiscardLogger(),
	}, nil)
	if err != nil {
		t.Fatalf("connect dial v1: %v", err)
	}
	defer func() { _ = c.Close() }()
	gotCh := make(chan e2eClientMsg, 4)
	c.SetOnBinaryMessage(func(messageType uint32, _ *connect.ClientConnect, message *[]byte) error {
		var payload []byte
		if message != nil {
			payload = append([]byte(nil), (*message)...)
		}
		gotCh <- e2eClientMsg{typ: messageType, data: payload}
		return nil
	})
	if err := c.Start(); err != nil {
		t.Fatalf("connect Start v1: %v", err)
	}
	auth := []byte("v1-auth")
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData v1: %v", err)
	}
	select {
	case <-authCh:
	case <-time.After(2 * time.Second):
		t.Fatal("explicit v1 server did not receive AUTH")
	}
	if err := c.SendData(100, map[string]string{"v1": "yes"}); err != nil {
		t.Fatalf("SendData v1: %v", err)
	}
	var srvMsg e2eServerMsg
	select {
	case srvMsg = <-binCh:
	case <-time.After(2 * time.Second):
		t.Fatal("explicit v1 server did not receive binary")
	}
	if srvMsg.typ != 100 || !strings.Contains(string(srvMsg.data), `"v1":"yes"`) {
		t.Fatalf("explicit v1 binary type=%d data=%q", srvMsg.typ, srvMsg.data)
	}
	if err := srvMsg.client.SendData(101, map[string]string{"v1": "back"}); err != nil {
		t.Fatalf("server SendData v1: %v", err)
	}
	select {
	case got := <-gotCh:
		if got.typ != 101 || !strings.Contains(string(got.data), `"v1":"back"`) {
			t.Fatalf("explicit v1 client response type=%d data=%q", got.typ, got.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("explicit v1 client did not receive response")
	}
}

func TestProtocolDefaultE2EAutoMixingRejected(t *testing.T) {
	url, _ := startProtocolE2EServer(t, nil, nil, nil)
	for _, tc := range []struct {
		name  string
		first []byte
		mixed []byte
	}{
		{
			name:  "v1-then-v2",
			first: protocol.EncodeFrame(ws.AUTH, []byte("v1-auth")),
			mixed: func() []byte {
				f, err := protocol.CodecV2{}.EncodeFrame(100, []byte("v2"))
				if err != nil {
					t.Fatal(err)
				}
				return f
			}(),
		},
		{
			name: "v2-then-v1",
			first: func() []byte {
				f, err := protocol.CodecV2{}.EncodeFrame(ws.AUTH, []byte("v2-auth"))
				if err != nil {
					t.Fatal(err)
				}
				return f
			}(),
			mixed: protocol.EncodeFrame(100, []byte("v1")),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, _, err := websocket.DefaultDialer.Dial(url, nil)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer raw.Close()
			if err := raw.WriteMessage(websocket.BinaryMessage, tc.first); err != nil {
				t.Fatal(err)
			}
			if err := raw.WriteMessage(websocket.BinaryMessage, tc.mixed); err != nil {
				t.Fatal(err)
			}
			// 默认 auto + strict 策略：锁定后混用版本应断开连接。
			_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
			deadline := time.Now().Add(2 * time.Second)
			closed := false
			for time.Now().Before(deadline) {
				if _, _, err := raw.ReadMessage(); err != nil {
					closed = true
					break
				}
			}
			if !closed {
				t.Fatal("auto server should close connection on protocol mixing")
			}
		})
	}
}

// 本地原始 WebSocket 测试服务，仅记录客户端首帧供默认 v2 报文断言。
func startRawE2EServer(t *testing.T) (string, <-chan []byte) {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ch := make(chan []byte, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			select {
			case ch <- append([]byte(nil), data...):
			default:
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), ch
}
