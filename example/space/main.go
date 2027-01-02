// Command space 演示空间加入、广播与成员管理。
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

const chatMessageType ws.ClientMessageType = 100

var exitFunc = os.Exit

// spaceHandlers 实现空间示例的回调处理。
type spaceHandlers struct {
	logger   *slog.Logger
	room     *ws.Space
	roomName string // 创建时快照，避免并发读写空间名称
}

// onAuth 接受认证请求。
func (h *spaceHandlers) onAuth(c *ws.Client, authData *[]byte) error {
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
	_ = c.ReName("room-client")

	// 认证成功后加入房间
	if err := c.JoinSpace(h.room); err != nil {
		return err
	}
	h.logger.Info("客户端加入房间", "client_id", c.ID)
	return nil
}

// onBinary 处理二进制消息。
func (h *spaceHandlers) onBinary(messageType uint32, client *ws.Client, message *[]byte) error {
	if messageType != uint32(chatMessageType) || message == nil {
		return nil
	}
	errs := client.SendAllSpace(h.roomName, chatMessageType, map[string]any{
		"from": client.ID,
		"data": string(*message),
	})
	for _, err := range errs {
		h.logger.Error("广播失败", "error", err)
	}
	return nil
}

// onText 处理文本事件消息。
func (h *spaceHandlers) onText(client *ws.Client, eventName string, _ *[]byte) error {
	h.logger.Info("收到文本消息", "event_name", eventName, "client_id", client.ID)
	return nil
}

// onClosed 记录客户端关闭。
func (h *spaceHandlers) onClosed(c *ws.Client) error {
	h.logger.Info("客户端断开连接", "client_id", c.ID)
	return nil
}

// onConnect 记录新连接。
func (h *spaceHandlers) onConnect(_ *http.Request, c *ws.Client) error {
	h.logger.Info("新客户端连接", "client_id", c.ID, "remote_addr", c.RemoteAddr)
	return nil
}

// spaceDeps 汇总空间示例的可注入依赖。
type spaceDeps struct {
	newSpace    func() (*ws.Space, error)
	newServer   func(context.Context, *ws.WSConfig, *slog.Logger, ws.ServerOption, ws.OnConnectHandle) (*ws.Server, error)
	joinSpace   func(*ws.Server, *ws.Space) error
	stopTimeout time.Duration
}

// defaultSpaceDeps 返回默认依赖集合。
func defaultSpaceDeps() spaceDeps {
	return spaceDeps{
		newSpace: func() (*ws.Space, error) {
			return ws.NewSpace("lobby", func(c *ws.Client) bool {
				return c.IsAuthenticated()
			})
		},
		newServer: ws.NewServer,
		joinSpace: func(srv *ws.Server, room *ws.Space) error {
			return srv.JoinSpace(room)
		},
		stopTimeout: 5 * time.Second,
	}
}

// main 启动空间示例。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitFunc(code)
	}
}

// run 按默认依赖运行示例。
func run(ctx context.Context, args []string) int {
	return runWithDeps(ctx, args, defaultSpaceDeps())
}

// runWithDeps 以指定依赖运行示例。
func runWithDeps(ctx context.Context, args []string, deps spaceDeps) int {
	fs := flag.NewFlagSet("space", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8081", "监听地址")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 创建空间，要求客户端已认证才允许加入
	room, err := deps.newSpace()
	if err != nil {
		logger.Error("创建空间失败", "error", err)
		return 1
	}

	conf := &ws.WSConfig{
		ServerID:             1,
		Addr:                 *addr,
		GoRoutineSize:        16,
		GoRoutineBlockSize:   64,
		IdleTimeout:          60,
		HeartbeatSleepTime:   1000,
		HeartbeatTimeSeconds: 10,
		EnableHeartbeat:      true,
		// 保持默认同源校验；本地非浏览器客户端不带 Origin 可正常连接，
		// 浏览器跨源演示请显式配置 CheckOrigin/来源白名单，不要默认放开。
	}

	h := &spaceHandlers{logger: logger, room: room, roomName: room.GetName()}
	srv, err := deps.newServer(ctx, conf, logger, func(s *ws.Server) {
		s.OnAuth = h.onAuth
		// 二进制消息：将自定义类型 100 的消息原样广播给房间内其他客户端
		s.SetOnBinaryMessage(h.onBinary)
		s.OnTextMessage = h.onText
		s.OnClosed = h.onClosed
	}, h.onConnect)
	if err != nil {
		logger.Error("创建服务器失败", "error", err)
		return 1
	}

	if err := deps.joinSpace(srv, room); err != nil {
		logger.Error("注册空间失败", "error", err)
		return 1
	}
	if err := srv.Start(ctx); err != nil {
		logger.Error("启动服务器失败", "error", err)
		return 1
	}
	logger.Info("空间示例服务器已启动", "addr", srv.Addr())

	<-ctx.Done()

	stopCtx, cancel := context.WithTimeout(context.Background(), deps.stopTimeout)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		logger.Error("停止服务器失败", "error", err)
		return 1
	}
	return 0
}
