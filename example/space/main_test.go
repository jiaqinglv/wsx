package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
)

func spaceTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestSpaceHandlers(t *testing.T) {
	// 覆盖 defaultSpaceDeps.newSpace 构造的认证回调。
	room, err := ws.NewSpace("lobby", func(c *ws.Client) bool { return c.IsAuthenticated() })
	if err != nil {
		t.Fatal(err)
	}
	defRoom, err := defaultSpaceDeps().newSpace()
	if err != nil {
		t.Fatal(err)
	}
	authClient := ws.NewWebSocketClient(99, "auth", "/", ws.PC_WEB, nil, nil)
	authClient.SetAuth(true)
	if !defRoom.GetSpaceAuth()(authClient) {
		t.Fatal("default room auth should accept authenticated client")
	}
	h := &spaceHandlers{logger: spaceTestLogger(), room: room, roomName: room.GetName()}
	c := ws.NewWebSocketClient(1, "n", "/", ws.PC_WEB, nil, nil)
	if err := h.onAuth(c, nil); err == nil {
		t.Fatal("nil auth should error")
	}
	bad := []byte("bad")
	if err := h.onAuth(c, &bad); err == nil {
		t.Fatal("invalid auth JSON should error")
	}
	wrong := []byte(`{"token":"bad"}`)
	if err := h.onAuth(c, &wrong); err == nil {
		t.Fatal("wrong token should error")
	}
	good := []byte(`{"token":"demo-token"}`)
	if err := h.onAuth(c, &good); err != nil {
		t.Fatalf("valid auth error = %v", err)
	}
	if c.GetSpace("lobby") != room {
		t.Fatal("client should join lobby")
	}
	if c.GetName() != "room-client" {
		t.Fatalf("client name = %q, want room-client", c.GetName())
	}
	// JoinSpace 失败分支：room 为 nil。
	hNoRoom := &spaceHandlers{logger: spaceTestLogger(), room: nil, roomName: "lobby"}
	c2 := ws.NewWebSocketClient(2, "n2", "/", ws.PC_WEB, nil, nil)
	if err := hNoRoom.onAuth(c2, &good); err == nil {
		t.Fatal("join nil room should error")
	}

	payload := []byte("chat")
	if err := h.onBinary(1, c, &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onBinary(uint32(chatMessageType), c, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.onBinary(uint32(chatMessageType), c, &payload); err != nil {
		t.Fatal(err)
	}
	// 未加入任何空间的客户端触发 SendAllSpace 广播错误日志分支。
	if err := h.onBinary(uint32(chatMessageType), c2, &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onText(c, "news", &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onClosed(c); err != nil {
		t.Fatal(err)
	}
	if err := h.onConnect(&http.Request{}, c); err != nil {
		t.Fatal(err)
	}
}

func TestSpaceRunErrorBranches(t *testing.T) {
	ctx := context.Background()
	if code := runWithDeps(ctx, []string{"-bad-flag"}, defaultSpaceDeps()); code != 1 {
		t.Fatalf("parse error code = %d", code)
	}

	deps := defaultSpaceDeps()
	deps.newSpace = func() (*ws.Space, error) { return nil, errors.New("new space fail") }
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("newSpace error code = %d", code)
	}

	deps = defaultSpaceDeps()
	deps.newServer = func(context.Context, *ws.WSConfig, *slog.Logger, ws.ServerOption, ws.OnConnectHandle) (*ws.Server, error) {
		return nil, errors.New("new server fail")
	}
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("newServer error code = %d", code)
	}

	// JoinSpace 错误。
	var joinSrv *ws.Server
	deps = defaultSpaceDeps()
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		joinSrv = srv
		return srv, nil
	}
	deps.joinSpace = func(*ws.Server, *ws.Space) error { return errors.New("join space fail") }
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("joinSpace error code = %d", code)
	}
	if joinSrv != nil {
		_ = joinSrv.Stop(context.Background())
	}

	// Start 错误：服务器已停止，joinSpace 放行。
	deps = defaultSpaceDeps()
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		_ = srv.Stop(context.Background())
		return srv, nil
	}
	deps.joinSpace = func(*ws.Server, *ws.Space) error { return nil }
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("start error code = %d", code)
	}
}

func TestSpaceRunSuccessAndStopError(t *testing.T) {
	srvCh := make(chan *ws.Server, 1)
	deps := defaultSpaceDeps()
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		srvCh <- srv
		return srv, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	codeCh := make(chan int, 1)
	go func() { codeCh <- runWithDeps(ctx, []string{"-addr", "127.0.0.1:0"}, deps) }()
	srv := <-srvCh
	waitSpaceAddr(t, srv)
	cancel()
	if code := <-codeCh; code != 0 {
		t.Fatalf("success run code = %d", code)
	}

	srvCh2 := make(chan *ws.Server, 1)
	deps2 := defaultSpaceDeps()
	deps2.stopTimeout = 10 * time.Millisecond
	deps2.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		srvCh2 <- srv
		return srv, nil
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	codeCh2 := make(chan int, 1)
	go func() { codeCh2 <- runWithDeps(ctx2, []string{"-addr", "127.0.0.1:0"}, deps2) }()
	srv2 := <-srvCh2
	waitSpaceAddr(t, srv2)
	started := make(chan struct{})
	block := make(chan struct{})
	task := srv2.GetTask()
	if task == nil {
		t.Fatal("server task pool is nil")
	}
	if err := task.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	cancel2()
	if code := <-codeCh2; code != 1 {
		t.Fatalf("stop error code = %d", code)
	}
	close(block)
	_ = srv2.Stop(context.Background())
}

func TestSpaceMain(t *testing.T) {
	oldArgs := os.Args
	oldExit := exitFunc
	defer func() {
		exitFunc = oldExit
		os.Args = oldArgs
	}()
	os.Args = []string{"space", "-bad-flag"}
	var got int
	exitFunc = func(code int) { got = code }
	main()
	if got != 1 {
		t.Fatalf("main exit code = %d, want 1", got)
	}
}

func waitSpaceCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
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
			t.Fatalf("等待%s超时", desc)
		default:
			runtime.Gosched()
		}
	}
}

func waitSpaceAddr(t *testing.T, srv *ws.Server) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for srv.Addr() == "" {
		select {
		case <-timer.C:
			return
		default:
			runtime.Gosched()
		}
	}
}

func TestSpaceRealTwoClientBroadcast(t *testing.T) {
	const roomName = "dynamic-room"
	roomCh := make(chan *ws.Space, 1)
	srvCh := make(chan *ws.Server, 1)
	deps := defaultSpaceDeps()
	deps.newSpace = func() (*ws.Space, error) {
		room, err := ws.NewSpace(roomName, func(c *ws.Client) bool { return c.IsAuthenticated() })
		if err != nil {
			return nil, err
		}
		roomCh <- room
		return room, nil
	}
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		srvCh <- srv
		return srv, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- runWithDeps(ctx, []string{"-addr", "127.0.0.1:0"}, deps)
	}()
	room := <-roomCh
	srv := <-srvCh
	waitSpaceCondition(t, 2*time.Second, "服务器监听地址", func() bool { return srv.Addr() != "" })

	dial := func() *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
		if err != nil {
			t.Fatalf("连接空间示例服务器失败: %v", err)
		}
		return conn
	}
	auth := func(conn *websocket.Conn, id int64) {
		t.Helper()
		payload, err := json.Marshal(ws.ClientAuthMessage{
			ClientType: ws.PC_WEB,
			ID:         id,
			Timestamp:  time.Now().Unix(),
			Token:      "demo-token",
		})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := ws.NewClientAuthMessage(payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatalf("发送认证帧失败: %v", err)
		}
	}

	conn1 := dial()
	defer conn1.Close()
	conn2 := dial()
	defer conn2.Close()
	auth(conn1, 1)
	auth(conn2, 2)
	waitSpaceCondition(t, 2*time.Second, "两个客户端加入动态房间", func() bool {
		return len(room.GetClientsId()) == 2
	})

	payload := []byte("hello-space")
	frame, err := ws.NewSendMessage(chatMessageType, &payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn1.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("发送聊天消息失败: %v", err)
	}

	if err := conn2.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	messageType, data, err := conn2.ReadMessage()
	if err != nil {
		t.Fatalf("读取广播消息失败: %v", err)
	}
	if messageType != websocket.BinaryMessage {
		t.Fatalf("广播帧类型 = %d, want BinaryMessage", messageType)
	}
	parsed, err := ws.NewClientMessage(&data)
	if err != nil {
		t.Fatalf("解析广播帧失败: %v", err)
	}
	if parsed.Type != chatMessageType {
		t.Fatalf("广播类型 = %d, want %d", parsed.Type, chatMessageType)
	}
	var body map[string]any
	if err := json.Unmarshal(*parsed.Data, &body); err != nil {
		t.Fatalf("解析广播 JSON 失败: %v", err)
	}
	if body["data"] != "hello-space" {
		t.Fatalf("广播内容 = %v, want hello-space", body["data"])
	}

	_ = conn1.Close()
	_ = conn2.Close()
	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("空间示例退出码 = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("空间示例未在取消后退出")
	}
}
