package test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

type receivedEvent struct {
	clientID int64
	name     string
	data     string
}

type receivedBinary struct {
	clientID int64
	typ      uint32
	data     string
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitChannel[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatalf("等待%s超时", what)
		var zero T
		return zero
	}
}

func dialServer(t *testing.T, srv *ws.Server) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	conn, resp, err := dialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		if resp != nil {
			t.Fatalf("连接服务器失败 (status=%s): %v", resp.Status, err)
		}
		t.Fatalf("连接服务器失败: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func sendAuth(t *testing.T, conn *websocket.Conn, id int64, token string) {
	t.Helper()
	payload, err := json.Marshal(ws.ClientAuthMessage{
		ClientType: ws.PHONE,
		ID:         id,
		Timestamp:  time.Now().Unix(),
		Token:      token,
	})
	if err != nil {
		t.Fatalf("序列化认证消息失败: %v", err)
	}
	frame, err := ws.NewClientAuthMessage(payload)
	if err != nil {
		t.Fatalf("构造认证帧失败: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("设置写截止时间失败: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("发送认证帧失败: %v", err)
	}
}

func writeBinaryFrame(t *testing.T, conn *websocket.Conn, typ ws.ClientMessageType, payload *[]byte) {
	t.Helper()
	frame, err := ws.NewSendMessage(typ, payload)
	if err != nil {
		t.Fatalf("构造消息帧失败: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("设置写截止时间失败: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("发送二进制帧失败: %v", err)
	}
}

func readFrame(t *testing.T, conn *websocket.Conn) (*ws.ClientMessage, error) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("设置读截止时间失败: %v", err)
	}
	messageType, data, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	if messageType != websocket.BinaryMessage {
		t.Fatalf("收到帧类型 = %d, want BinaryMessage", messageType)
	}
	frame, err := ws.NewClientMessage(&data)
	if err != nil {
		t.Fatalf("解析服务端消息失败: %v", err)
	}
	return frame, nil
}

func TestServerIntegrationAuthMessagesHeartbeatSpace(t *testing.T) {
	conf := &ws.WSConfig{
		Addr:                 "127.0.0.1:0",
		ServerID:             1,
		GoRoutineSize:        4,
		GoRoutineBlockSize:   16,
		IdleTimeout:          5,
		HeartbeatSleepTime:   50,
		HeartbeatTimeSeconds: 5,
		EnableHeartbeat:      true,
		AuthTimeoutSeconds:   3,
	}

	connectedCh := make(chan *ws.Client, 4)
	authCh := make(chan *ws.Client, 4)
	heartbeatCh := make(chan string, 4)
	systemCh := make(chan receivedEvent, 4)
	textCh := make(chan receivedEvent, 4)
	binaryCh := make(chan receivedBinary, 4)
	errorCh := make(chan ws.EventError, 8)
	closedCh := make(chan int64, 8)

	space, err := ws.NewSpace("integration", nil)
	if err != nil {
		t.Fatalf("创建空间失败: %v", err)
	}

	srv, err := ws.NewServer(context.Background(), conf, testLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, data *[]byte) error {
			if data == nil {
				return errors.New("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*data)
			if err != nil {
				return err
			}
			if auth.Token != "secret-token" {
				return errors.New("invalid token")
			}
			c.SetAuth(true)
			if err := c.ReName("integration-client"); err != nil {
				return err
			}
			authCh <- c
			return nil
		}
		s.OnSystemMessage = func(c *ws.Client, name string, message *[]byte) error {
			systemCh <- receivedEvent{clientID: c.ID, name: name, data: string(*message)}
			return nil
		}
		s.OnTextMessage = func(c *ws.Client, name string, message *[]byte) error {
			textCh <- receivedEvent{clientID: c.ID, name: name, data: string(*message)}
			return nil
		}
		s.SetOnBinaryMessage(func(messageType uint32, c *ws.Client, message *[]byte) error {
			binaryCh <- receivedBinary{clientID: c.ID, typ: messageType, data: string(*message)}
			return nil
		})
		s.OnClosed = func(c *ws.Client) error {
			closedCh <- c.ID
			return nil
		}
	}, func(_ *http.Request, c *ws.Client) error {
		c.OnHeartbeat = func(data *[]byte) error {
			heartbeatCh <- string(*data)
			return nil
		}
		c.OnError = func(lever ws.EventError, _ error) {
			errorCh <- lever
		}
		connectedCh <- c
		return nil
	})
	if err != nil {
		t.Fatalf("创建服务器失败: %v", err)
	}
	if err := srv.JoinSpace(space); err != nil {
		t.Fatalf("注册空间失败: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = srv.Stop(stopCtx)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("启动服务器失败: %v", err)
	}
	if srv.Addr() == "" {
		t.Fatal("服务器监听地址为空")
	}

	// 错误 token 认证应被拒绝并关闭连接。
	badConn := dialServer(t, srv)
	badClient := waitChannel(t, connectedCh, "连接回调")
	sendAuth(t, badConn, 1, "wrong-token")
	if got := waitChannel(t, errorCh, "认证错误事件"); got != ws.AUTH_ERROR {
		t.Fatalf("认证失败错误类型 = %v, want AUTH_ERROR", got)
	}
	if got := waitChannel(t, closedCh, "认证失败关闭回调"); got != badClient.ID {
		t.Fatalf("认证失败关闭客户端 ID = %d, want %d", got, badClient.ID)
	}
	if err := badConn.Close(); err != nil {
		t.Fatalf("关闭失败连接错误: %v", err)
	}

	// 正常认证并覆盖心跳、系统/文本/二进制消息与空间路径。
	conn1 := dialServer(t, srv)
	serverClient1 := waitChannel(t, connectedCh, "连接回调")
	sendAuth(t, conn1, 101, "secret-token")
	client1 := waitChannel(t, authCh, "认证回调")
	if client1.ID != serverClient1.ID {
		t.Fatalf("认证客户端 ID = %d, want %d", client1.ID, serverClient1.ID)
	}
	if !client1.IsAuthenticated() {
		t.Fatal("认证成功后 IsAuthenticated() = false")
	}

	hbPayload := []byte("hb")
	writeBinaryFrame(t, conn1, ws.HEARTBEAT, &hbPayload)
	if got := waitChannel(t, heartbeatCh, "心跳回调"); got != "hb" {
		t.Fatalf("心跳 payload = %q, want hb", got)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat() error = %v", err)
	}

	sysEvent := ws.EventMessage{EventName: "sys-event", Data: []byte("sys-data")}
	sysPayload, err := json.Marshal(sysEvent)
	if err != nil {
		t.Fatalf("序列化系统事件失败: %v", err)
	}
	writeBinaryFrame(t, conn1, ws.SYS_MESSAGE, &sysPayload)
	gotSys := waitChannel(t, systemCh, "系统消息回调")
	if gotSys.clientID != client1.ID || gotSys.name != "sys-event" || gotSys.data != "sys-data" {
		t.Fatalf("系统消息 = %+v", gotSys)
	}

	textEvent := ws.EventMessage{EventName: "text-event", Data: []byte("text-data")}
	textPayload, err := json.Marshal(textEvent)
	if err != nil {
		t.Fatalf("序列化文本事件失败: %v", err)
	}
	if err := conn1.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("设置写截止时间失败: %v", err)
	}
	if err := conn1.WriteMessage(websocket.TextMessage, textPayload); err != nil {
		t.Fatalf("发送文本消息失败: %v", err)
	}
	gotText := waitChannel(t, textCh, "文本消息回调")
	if gotText.clientID != client1.ID || gotText.name != "text-event" || gotText.data != "text-data" {
		t.Fatalf("文本消息 = %+v", gotText)
	}

	customPayload := []byte("custom-binary")
	writeBinaryFrame(t, conn1, ws.ClientMessageType(100), &customPayload)
	gotBinary := waitChannel(t, binaryCh, "二进制消息回调")
	if gotBinary.clientID != client1.ID || gotBinary.typ != 100 || gotBinary.data != "custom-binary" {
		t.Fatalf("二进制消息 = %+v", gotBinary)
	}

	// 两个客户端加入同一空间，验证广播与单播路径。
	conn2 := dialServer(t, srv)
	serverClient2 := waitChannel(t, connectedCh, "第二连接回调")
	sendAuth(t, conn2, 102, "secret-token")
	client2 := waitChannel(t, authCh, "第二认证回调")
	if client2.ID != serverClient2.ID {
		t.Fatalf("第二认证客户端 ID = %d, want %d", client2.ID, serverClient2.ID)
	}
	if err := client1.JoinSpace(space); err != nil {
		t.Fatalf("客户端 1 加入空间失败: %v", err)
	}
	if err := client2.JoinSpace(space); err != nil {
		t.Fatalf("客户端 2 加入空间失败: %v", err)
	}
	ids := space.GetClientsId()
	if len(ids) != 2 {
		t.Fatalf("空间成员数 = %d, want 2", len(ids))
	}
	srvSpace := srv.GetSpace("integration")
	if srvSpace != space {
		t.Fatal("GetSpace() 未返回已注册空间")
	}

	broadcastEvent := ws.EventMessage{EventName: "broadcast-event", Data: []byte("hello")}
	if errs := space.SendAll(client1.ID, ws.SYS_MESSAGE, broadcastEvent); len(errs) != 0 {
		t.Fatalf("空间广播错误 = %v", errs)
	}
	broadcastFrame, err := readFrame(t, conn2)
	if err != nil {
		t.Fatalf("读取广播帧失败: %v", err)
	}
	if broadcastFrame.Type != ws.SYS_MESSAGE {
		t.Fatalf("广播帧类型 = %v, want SYS_MESSAGE", broadcastFrame.Type)
	}
	broadcastBody, err := ws.ParseEventMessage(*broadcastFrame.Data)
	if err != nil {
		t.Fatalf("解析广播事件失败: %v", err)
	}
	if broadcastBody.EventName != "broadcast-event" || string(broadcastBody.Data) != "hello" {
		t.Fatalf("广播事件 = %+v", broadcastBody)
	}

	directEvent := ws.EventMessage{EventName: "direct-event", Data: []byte("ok")}
	if err := space.SendData(client1.ID, ws.SYS_MESSAGE, directEvent); err != nil {
		t.Fatalf("空间单播失败: %v", err)
	}
	directFrame, err := readFrame(t, conn1)
	if err != nil {
		t.Fatalf("读取单播帧失败: %v", err)
	}
	if directFrame.Type != ws.SYS_MESSAGE {
		t.Fatalf("单播帧类型 = %v, want SYS_MESSAGE", directFrame.Type)
	}
	directBody, err := ws.ParseEventMessage(*directFrame.Data)
	if err != nil {
		t.Fatalf("解析单播事件失败: %v", err)
	}
	if directBody.EventName != "direct-event" || string(directBody.Data) != "ok" {
		t.Fatalf("单播事件 = %+v", directBody)
	}

	if err := client2.ExitSpace("integration"); err != nil {
		t.Fatalf("客户端 2 退出空间失败: %v", err)
	}
	if got := len(space.GetClientsId()); got != 1 {
		t.Fatalf("退出后空间成员数 = %d, want 1", got)
	}

	if err := conn1.Close(); err != nil {
		t.Fatalf("关闭连接 1 失败: %v", err)
	}
	if err := conn2.Close(); err != nil {
		t.Fatalf("关闭连接 2 失败: %v", err)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("停止服务器失败: %v", err)
	}
	if srv.GetSpace("integration") != nil {
		t.Fatal("停止服务器后空间未清理")
	}
}
