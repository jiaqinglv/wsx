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
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func connectTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type connectServerMessage struct {
	messageType int
	data        []byte
}

func startConnectTestServer(t *testing.T) (string, <-chan connectServerMessage) {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	msgs := make(chan connectServerMessage, 32)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		go func() {
			for {
				messageType, data, err := conn.ReadMessage()
				if err != nil {
					_ = conn.Close()
					return
				}
				cp := append([]byte(nil), data...)
				select {
				case msgs <- connectServerMessage{messageType: messageType, data: cp}:
				default:
				}
			}
		}()
	}))
	t.Cleanup(ts.Close)
	return "ws" + strings.TrimPrefix(ts.URL, "http"), msgs
}

func TestConnectHandlers(t *testing.T) {
	h := &connectHandlers{logger: connectTestLogger()}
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
}

func TestConnectRunBranches(t *testing.T) {
	ctx := context.Background()
	if code := runWithDeps(ctx, []string{"-bad-flag"}, defaultConnectDeps()); code != 1 {
		t.Fatalf("parse error code = %d", code)
	}

	deps := defaultConnectDeps()
	deps.dial = func(context.Context, *connect.ClientConfig) (*connect.ClientConnect, error) {
		return nil, errors.New("dial fail")
	}
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("dial error code = %d", code)
	}

	url, _ := startConnectTestServer(t)
	deps = defaultConnectDeps()
	deps.marshal = func(any) ([]byte, error) { return nil, errors.New("auth marshal fail") }
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("auth marshal error code = %d", code)
	}

	url, _ = startConnectTestServer(t)
	deps = defaultConnectDeps()
	deps.sendAuth = func(*connect.ClientConnect, *[]byte) error { return errors.New("send auth fail") }
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("send auth error code = %d", code)
	}

	url, _ = startConnectTestServer(t)
	deps = defaultConnectDeps()
	deps.sendData = func(*connect.ClientConnect, ws.ClientMessageType, any) error {
		return errors.New("send data fail")
	}
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("send data error code = %d", code)
	}

	url, _ = startConnectTestServer(t)
	deps = defaultConnectDeps()
	calls := 0
	deps.marshal = func(v any) ([]byte, error) {
		calls++
		if calls == 2 {
			return nil, errors.New("text marshal fail")
		}
		return json.Marshal(v)
	}
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("text marshal error code = %d", code)
	}

	url, _ = startConnectTestServer(t)
	deps = defaultConnectDeps()
	deps.sendText = func(*connect.ClientConnect, *[]byte) error { return errors.New("send text fail") }
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("send text error code = %d", code)
	}

	url, _ = startConnectTestServer(t)
	deps = defaultConnectDeps()
	deps.start = func(*connect.ClientConnect) error { return errors.New("start fail") }
	if code := runWithDeps(ctx, []string{"-url", url}, deps); code != 1 {
		t.Fatalf("start error code = %d", code)
	}
}

func TestConnectRunSuccessWithRealServer(t *testing.T) {
	url, msgs := startConnectTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- run(ctx, []string{"-url", url, "-token", "tok"})
	}()
	var sawAuth, sawData, sawText bool
	for !(sawAuth && sawData && sawText) {
		select {
		case msg := <-msgs:
			switch {
			case msg.messageType == websocket.BinaryMessage:
				// 默认 connect 配置使用 v2 帧（8 字节头）。
				typ, _, err := (protocol.CodecV2{}).DecodeFrame(msg.data)
				if err != nil {
					break
				}
				if typ == ws.AUTH {
					sawAuth = true
				} else if typ == customBinaryType {
					sawData = true
				}
			case msg.messageType == websocket.TextMessage && strings.Contains(string(msg.data), "news"):
				sawText = true
			}
		case code := <-codeCh:
			t.Fatalf("run exited early with code %d", code)
		case <-time.After(3 * time.Second):
			t.Fatalf("server did not receive expected frames: auth=%v data=%v text=%v", sawAuth, sawData, sawText)
		}
	}
	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("success run code = %d", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not finish after cancel")
	}
}

func TestConnectMain(t *testing.T) {
	oldArgs := os.Args
	oldExit := exitFunc
	defer func() {
		exitFunc = oldExit
		os.Args = oldArgs
	}()
	os.Args = []string{"connect", "-bad-flag"}
	var got int
	exitFunc = func(code int) { got = code }
	main()
	if got != 1 {
		t.Fatalf("main exit code = %d, want 1", got)
	}
}
