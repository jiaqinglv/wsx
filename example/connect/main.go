// Command connect 演示独立客户端连接与事件回调。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

const customBinaryType ws.ClientMessageType = 100

var exitFunc = os.Exit

// connectHandlers 实现 connect 示例的回调处理。
type connectHandlers struct {
	logger *slog.Logger
}

// onNews 处理 news 事件。
func (h *connectHandlers) onNews(data *[]byte) error {
	if data == nil {
		h.logger.Info("收到 news 事件")
		return nil
	}
	h.logger.Info("收到 news 事件", "data", string(*data))
	return nil
}

// onBinary 处理二进制消息。
func (h *connectHandlers) onBinary(messageType uint32, c *connect.ClientConnect, _ *[]byte) error {
	h.logger.Info("收到二进制消息", "message_type", messageType, "client_id", c.GetID())
	return nil
}

// onError 记录客户端错误事件。
func (h *connectHandlers) onError(event ws.EventError, err error) {
	h.logger.Error("客户端错误", "event", event, "error", err)
}

// connectDeps 汇总 connect 示例的可注入依赖。
type connectDeps struct {
	marshal  func(any) ([]byte, error)
	dial     func(context.Context, *connect.ClientConfig) (*connect.ClientConnect, error)
	start    func(*connect.ClientConnect) error
	sendAuth func(*connect.ClientConnect, *[]byte) error
	sendData func(*connect.ClientConnect, ws.ClientMessageType, any) error
	sendText func(*connect.ClientConnect, *[]byte) error
}

// defaultConnectDeps 返回默认依赖集合。
func defaultConnectDeps() connectDeps {
	return connectDeps{
		marshal: json.Marshal,
		dial: func(ctx context.Context, conf *connect.ClientConfig) (*connect.ClientConnect, error) {
			return connect.NewWebSocketClientWithContext(ctx, conf, nil)
		},
		start:    func(c *connect.ClientConnect) error { return c.Start() },
		sendAuth: func(c *connect.ClientConnect, data *[]byte) error { return c.SendAuthData(data) },
		sendData: func(c *connect.ClientConnect, t ws.ClientMessageType, data any) error {
			return c.SendData(t, data)
		},
		sendText: func(c *connect.ClientConnect, data *[]byte) error { return c.SendText(data) },
	}
}

// main 启动 connect 示例。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitFunc(code)
	}
}

// run 按默认依赖运行示例。
func run(ctx context.Context, args []string) int {
	return runWithDeps(ctx, args, defaultConnectDeps())
}

// runWithDeps 以指定依赖运行示例。
func runWithDeps(ctx context.Context, args []string, deps connectDeps) int {
	fs := flag.NewFlagSet("connect", flag.ContinueOnError)
	url := fs.String("url", "ws://127.0.0.1:8080/", "WebSocket 服务地址")
	token := fs.String("token", "demo-token", "认证 token")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	client, err := deps.dial(ctx, &connect.ClientConfig{
		ID:            1001,
		Name:          "connect-demo",
		ConnectUrl:    *url,
		HeartbeatTime: 5 * time.Second,
		WriteTimeout:  5 * time.Second,
		Logger:        logger,
	})
	if err != nil {
		logger.Error("连接服务器失败", "error", err)
		return 1
	}
	defer func() { _ = client.Close() }()

	h := &connectHandlers{logger: logger}
	// 事件订阅（用于 SYS_MESSAGE / 文本消息中的 event_name 分发）
	client.On("news", h.onNews)

	// 未命中事件的二进制消息回调
	client.SetOnBinaryMessage(h.onBinary)
	client.SetOnError(h.onError)

	// 回调/事件安装完成后再显式启动读循环、心跳与上下文监听
	if err := deps.start(client); err != nil {
		logger.Error("启动客户端监听失败", "error", err)
		return 1
	}

	// 发送认证消息
	authData, err := deps.marshal(ws.ClientAuthMessage{
		ClientType: ws.PC_WEB,
		ID:         client.GetID(),
		Timestamp:  time.Now().Unix(),
		Token:      *token,
	})
	if err != nil {
		logger.Error("序列化认证信息失败", "error", err)
		return 1
	}
	if err := deps.sendAuth(client, &authData); err != nil {
		logger.Error("发送认证信息失败", "error", err)
		return 1
	}

	// 发送二进制业务消息；服务端通过 SetOnBinaryMessage 处理器接收原始 payload
	if err := deps.sendData(client, customBinaryType, map[string]any{
		"hello": "world",
		"time":  time.Now().Unix(),
	}); err != nil {
		logger.Error("发送二进制消息失败", "error", err)
		return 1
	}

	// 发送文本事件消息
	textPayload, err := deps.marshal(ws.EventMessage{
		EventName: "news",
		Data:      []byte("hello from connect-client"),
	})
	if err != nil {
		logger.Error("序列化文本消息失败", "error", err)
		return 1
	}
	if err := deps.sendText(client, &textPayload); err != nil {
		logger.Error("发送文本消息失败", "error", err)
		return 1
	}

	<-ctx.Done()
	_ = client.Close()
	logger.Info("客户端已退出")
	return 0
}
