// Command basic 演示基础服务端接入、认证与消息回调。
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

var exitFunc = os.Exit

// basicHandlers 实现基础示例的认证、消息与连接生命周期回调。
type basicHandlers struct {
	logger *slog.Logger
}

// onAuth 接受认证请求。
func (h *basicHandlers) onAuth(c *ws.Client, authData *[]byte) error {
	if authData == nil {
		return errors.New("empty auth data")
	}
	auth, err := ws.ParseClientAuthMessage(*authData)
	if err != nil {
		return err
	}
	if auth.Token != "demo-token" {
		return errors.New("invalid token")
	}
	c.SetAuth(true)
	// 通过 ReName 在锁保护下更新名称，避免与框架读写产生竞态
	_ = c.ReName("demo-client")
	h.logger.Info("客户端认证成功", "client_id", c.ID)

	// 认证成功后发送一条 news 系统事件，供 connect/reconnect 示例订阅演示
	if err := c.SendData(ws.SYS_MESSAGE, ws.EventMessage{
		EventName: "news",
		Data:      []byte("hello from example/basic"),
	}); err != nil {
		h.logger.Warn("发送 news 事件失败", "error", err)
	}
	return nil
}

// onBinary 处理客户端二进制消息。
func (h *basicHandlers) onBinary(messageType uint32, client *ws.Client, message *[]byte) error {
	size := 0
	if message != nil {
		size = len(*message)
	}
	h.logger.Info("收到二进制消息", "message_type", messageType, "client_id", client.ID, "size", size)
	return nil
}

// onText 处理客户端文本事件消息。
func (h *basicHandlers) onText(client *ws.Client, eventName string, _ *[]byte) error {
	h.logger.Info("收到文本消息", "event_name", eventName, "client_id", client.ID)
	return nil
}

// onSystem 处理系统事件消息。
func (h *basicHandlers) onSystem(client *ws.Client, eventName string, _ *[]byte) error {
	h.logger.Info("收到系统消息", "event_name", eventName, "client_id", client.ID)
	return nil
}

// onClosed 记录客户端关闭。
func (h *basicHandlers) onClosed(c *ws.Client) error {
	h.logger.Info("客户端断开连接", "client_id", c.ID)
	return nil
}

// onConnect 记录新客户端连接。
func (h *basicHandlers) onConnect(_ *http.Request, c *ws.Client) error {
	h.logger.Info("新客户端连接", "client_id", c.ID, "remote_addr", c.RemoteAddr)
	return nil
}

// basicDeps 汇总基础示例的可注入依赖。
type basicDeps struct {
	loadConfig  func(string) (*ws.WSConfig, error)
	newServer   func(context.Context, *ws.WSConfig, *slog.Logger, ws.ServerOption, ws.OnConnectHandle) (*ws.Server, error)
	stopTimeout time.Duration
}

// defaultBasicDeps 返回使用标准实现的依赖集合。
func defaultBasicDeps() basicDeps {
	return basicDeps{
		loadConfig:  ws.LoadConfig,
		newServer:   ws.NewServer,
		stopTimeout: 5 * time.Second,
	}
}

// main 启动基础示例服务。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitFunc(code)
	}
}

// run 按默认依赖运行基础示例。
func run(ctx context.Context, args []string) int {
	return runWithDeps(ctx, args, defaultBasicDeps())
}

// runWithDeps 以指定依赖运行基础示例。
func runWithDeps(ctx context.Context, args []string, deps basicDeps) int {
	fs := flag.NewFlagSet("basic", flag.ContinueOnError)
	configPath := fs.String("config", "example/config.json", "配置文件路径")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	conf, err := deps.loadConfig(*configPath)
	if err != nil {
		slog.Error("加载配置失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	h := &basicHandlers{logger: logger}

	srv, err := deps.newServer(ctx, conf, logger, func(s *ws.Server) {
		// 自定义认证：客户端需发送 AUTH 帧，token 为 demo-token
		s.OnAuth = h.onAuth
		// 所有二进制消息统一在这里处理，message 为原始 payload
		s.SetOnBinaryMessage(h.onBinary)
		// 文本消息按 EventMessage JSON 解析，message 为 data 字段
		s.OnTextMessage = h.onText
		s.OnSystemMessage = h.onSystem
		s.OnClosed = h.onClosed
	}, h.onConnect)
	if err != nil {
		logger.Error("创建服务器失败", "error", err)
		return 1
	}

	if err := srv.Start(ctx); err != nil {
		logger.Error("启动服务器失败", "error", err)
		return 1
	}
	logger.Info("服务器已启动", "addr", srv.Addr())

	<-ctx.Done()

	stopCtx, cancel := context.WithTimeout(context.Background(), deps.stopTimeout)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		logger.Error("停止服务器失败", "error", err)
		return 1
	}
	logger.Info("服务器已停止")
	return 0
}
