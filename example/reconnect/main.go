// Command reconnect 演示自动重连客户端与状态回调。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

var exitFunc = os.Exit

// reconnectClient 封装示例使用的重连客户端。
type reconnectClient interface {
	On(eventName string, event ws.ClientEvent)
	SetOnBinaryMessage(handler func(messageType uint32, client *connect.ClientConnect, message *[]byte) error)
	SetOnError(handler func(err ws.EventError, em error))
	Start() error
	SendData(Type ws.ClientMessageType, data any) error
	Close() error
}

// reconnectHandlers 实现重连示例回调。
type reconnectHandlers struct {
	logger *slog.Logger
}

// onNews 处理 news 事件。
func (h *reconnectHandlers) onNews(data *[]byte) error {
	if data != nil {
		h.logger.Info("收到事件", "data", string(*data))
	}
	return nil
}

// onBinary 处理二进制消息。
func (h *reconnectHandlers) onBinary(messageType uint32, c *connect.ClientConnect, _ *[]byte) error {
	h.logger.Info("收到二进制消息", "type", messageType, "client_id", c.GetID())
	return nil
}

// onError 记录错误事件。
func (h *reconnectHandlers) onError(event ws.EventError, err error) {
	h.logger.Error("客户端错误", "event", event, "error", err)
}

// onReconnected 记录重连成功。
func (h *reconnectHandlers) onReconnected(attempt int) {
	h.logger.Info("重连成功", "attempt", attempt)
}

// onReconnectFailed 记录重连失败。
func (h *reconnectHandlers) onReconnectFailed(attempt int, err error) {
	h.logger.Error("重连失败", "attempt", attempt, "error", err)
}

// reconnectDeps 汇总重连示例的可注入依赖。
type reconnectDeps struct {
	marshal   func(any) ([]byte, error)
	newClient func(context.Context, connect.ReconnectConfig) (reconnectClient, error)
}

// defaultReconnectDeps 返回默认依赖集合。
func defaultReconnectDeps() reconnectDeps {
	return reconnectDeps{
		marshal: json.Marshal,
		newClient: func(ctx context.Context, conf connect.ReconnectConfig) (reconnectClient, error) {
			return connect.NewReconnectClient(ctx, conf)
		},
	}
}

// main 启动重连示例。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitFunc(code)
	}
}

// run 按默认依赖运行示例。
func run(ctx context.Context, args []string) int {
	return runWithDeps(ctx, args, defaultReconnectDeps())
}

// runWithDeps 以指定依赖运行示例。
func runWithDeps(ctx context.Context, args []string, deps reconnectDeps) int {
	fs := flag.NewFlagSet("reconnect", flag.ContinueOnError)
	url := fs.String("url", "ws://127.0.0.1:8080/", "WebSocket 服务地址")
	token := fs.String("token", "demo-token", "认证 token")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	h := &reconnectHandlers{logger: logger}
	client, err := deps.newClient(ctx, connect.ReconnectConfig{
		Client: connect.ClientConfig{
			ID:            1002,
			Name:          "reconnect-demo",
			ConnectUrl:    *url,
			HeartbeatTime: 5 * time.Second,
			WriteTimeout:  5 * time.Second,
			Logger:        logger,
		},
		Logger: logger,
		// 每次建连/重连动态生成带当前时间戳的认证数据；若使用静态 AuthData，
		// 重连会原样重放首次构造时的旧载荷与时间戳，无法刷新凭据/时间。
		AuthProvider: func() ([]byte, error) {
			authData, err := deps.marshal(ws.ClientAuthMessage{
				ClientType: ws.PC_WEB,
				ID:         1002,
				Timestamp:  time.Now().Unix(),
				Token:      *token,
			})
			if err != nil {
				return nil, fmt.Errorf("序列化认证信息失败: %w", err)
			}
			return authData, nil
		},
		MinBackoff: time.Second,
		MaxBackoff: 30 * time.Second,
		Multiplier: 2,
		Jitter:     0.2,
		MaxRetries: 5,
		// 回调异步派发，可在回调内安全调用 Close；重连成功前无服务端 AUTH ack 语义。
		OnReconnect:       h.onReconnected,
		OnReconnectFailed: h.onReconnectFailed,
	})
	if err != nil {
		logger.Error("创建自动重连客户端失败", "error", err)
		return 1
	}
	defer func() { _ = client.Close() }()

	client.On("news", h.onNews)
	client.SetOnBinaryMessage(h.onBinary)
	client.SetOnError(h.onError)

	// 事件/回调注册完成后再建立初始连接并启动监听（避免首批消息丢失）
	if err := client.Start(); err != nil {
		logger.Error("启动自动重连客户端失败", "error", err)
		return 1
	}

	if err := client.SendData(ws.ClientMessageType(100), map[string]any{
		"hello": "world",
		"time":  time.Now().Unix(),
	}); err != nil {
		logger.Error("发送二进制消息失败", "error", err)
	}

	<-ctx.Done()
	_ = client.Close()
	logger.Info("自动重连客户端已退出")
	return 0
}
