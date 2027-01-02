// Command kratos-http 演示 Kratos HTTP 混合挂载形态：wsx WebSocket 只占用
// Kratos HTTP Server 的一个路由入口（固定 /ws），升级后的二进制/文本/系统消息
// 仍由 wsx 按消息类型/event_name 在协议层内部路由，不是 URL path 消息路由。
//
// 生命周期由 kratos.App 统一管理：
//   - khttp.Server：唯一对外 HTTP 监听（含 /ws 升级入口与 /health 普通 API）；
//   - kratosadapter.NewMountedServer(wsSrv)：Start 调用 wsSrv.StartHandlerOnly，
//     只启动状态机/心跳，不绑定任何隐藏监听；Stop 调用 wsSrv.Stop。
//     它不实现 Endpoint()，不会向注册中心发布 wsx 内部地址。
//
// 握手前鉴权使用 khttp.Filter 做非包装式校验，保留 http.Hijacker 供 Upgrade 使用。
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-kratos/kratos/v3"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	ws "github.com/jiaqinglv/wsx"
	kratosadapter "github.com/jiaqinglv/wsx/adapters/kratos"
)

const wsPath = "/ws"

var exitFunc = os.Exit

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitFunc(code)
	}
}

func run(ctx context.Context, args []string) int {
	if ctx == nil {
		ctx = context.Background()
	}
	fs := flag.NewFlagSet("kratos-http", flag.ContinueOnError)
	httpAddr := fs.String("http-addr", "127.0.0.1:18080", "Kratos HTTP 监听地址（对外唯一监听，同时承载 /ws 与普通 HTTP API）")
	demoToken := fs.String("demo-token", "demo-token", "示例握手前鉴权请求头 X-Demo-Token 期望值")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// wsx Server 只负责 WebSocket 协议状态机/心跳/消息路由，不绑定监听。
	// Addr 仅用于满足配置校验（必须非空合法），MountedServer 启动时调用
	// StartHandlerOnly，不会绑定该地址，也不会自行开启 127.0.0.1:0 监听；
	// 对外监听/TLS/路由完全由 Kratos HTTP Server 负责。
	wsSrv, err := ws.NewServer(ctx, &ws.WSConfig{
		Addr:              "127.0.0.1:0",
		MaxConnections:    1000,
		EnableHeartbeat:   true,
		DefaultAcceptAuth: true, // 仅示例；生产请配置 OnAuth 校验 token/签名/过期
	}, logger, func(s *ws.Server) {
		// 二进制消息按 ClientMessageType 分发（非 URL path）。
		s.SetOnBinaryMessage(func(messageType uint32, c *ws.Client, payload *[]byte) error {
			if payload == nil || messageType == 0 {
				return nil
			}
			logger.Info("WS 二进制消息", "client_id", c.GetID(), "type", messageType)
			// demo 回显：使用相同消息类型返回原始 payload
			return c.SendData(ws.ClientMessageType(messageType), string(*payload))
		})
		// 文本消息按 EventMessage JSON 的 event_name 分发。
		s.OnTextMessage = func(c *ws.Client, eventName string, data *[]byte) error {
			logger.Info("WS 文本消息", "client_id", c.GetID(), "event", eventName)
			return nil
		}
		s.OnSystemMessage = func(c *ws.Client, eventName string, data *[]byte) error {
			logger.Info("WS 系统消息", "client_id", c.GetID(), "event", eventName)
			return nil
		}
	}, nil)
	if err != nil {
		logger.Error("创建 wsx Server 失败", "error", err)
		return 1
	}

	khttpSrv := khttp.NewServer(
		khttp.Address(*httpAddr),
		// Kratos v3 HTTP Server 默认有 1s 请求超时中间件；混合挂载时 WebSocket
		// 慢握手/OnHandshake/OnConnect 可能超过 1s，因此这里 Timeout(0) 全局关闭
		// 同一 Kratos HTTP Server 上所有路由的超时。这是全局折中（普通 HTTP 路由
		// 同样失去该超时保护）；若需要严格区分，应拆独立 Kratos HTTP Server。
		khttp.Timeout(0),
		// 握手前简单鉴权：只对 /ws 校验 X-Demo-Token 请求头，其他路径直接放行。
		// 关键：不包装、不替换 http.ResponseWriter，原样传到 next.ServeHTTP(w, r)，
		// 以保留底层 http.Hijacker，否则 WebSocket Upgrade 无法接管连接。
		khttp.Filter(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == wsPath && r.Header.Get("X-Demo-Token") != *demoToken {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				next.ServeHTTP(w, r)
			})
		}),
	)

	// 把 wsx 升级入口注册到 Kratos HTTP 的固定路由 /ws（绑定 HTTP 路由，不是 gRPC）。
	kratosadapter.RegisterPath(khttpSrv, wsPath, wsSrv)

	// 普通 HTTP API（同样经过 Filter，/health 不在鉴权路径内直接放行）。
	khttpSrv.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// kratos.App 统一启停：MountedServer.Start 调用 StartHandlerOnly，
	// Kratos HTTP Server 负责唯一监听与 TLS；退出时两者由 App 并发 Stop。
	app := kratos.New(
		kratos.Name("kratos-http"),
		kratos.Logger(logger),
		kratos.Context(ctx),
		kratos.StopTimeout(5*time.Second),
		kratos.AfterStart(func(context.Context) error {
			logger.Info("Kratos HTTP 混合挂载服务已启动", "addr", *httpAddr, "ws_path", wsPath)
			return nil
		}),
		kratos.Server(khttpSrv, kratosadapter.NewMountedServer(wsSrv)),
	)
	if err := app.Run(); err != nil {
		logger.Error("Kratos App 退出", "error", err)
		return 1
	}
	logger.Info("Kratos HTTP 混合挂载服务已停止")
	return 0
}
