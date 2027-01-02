// Command kratos-separate 演示 Kratos HTTP、Kratos gRPC、wsx WebSocket
// 三套入口完全独立、不共享路由表的部署形态：
//
//   - Kratos HTTP Server  : 仅普通 HTTP API（/health、/api/v1/info）
//   - Kratos gRPC Server  : 仅 gRPC API（内置 health/reflection，未注册业务 proto 服务）
//   - wsx WebSocket Server: 独立监听，WebSocket 升级与二进制/文本消息路由全部由 wsx 处理
//
// 三个服务均作为 Kratos transport.Server 交给 kratos.App 统一启停与信号管理；
// wsx 独立服务通过 kratosadapter.NewStandaloneServer 包装（不实现额外隐藏监听）。
// 不使用 adapters/kratos 把 WebSocket 挂进 Kratos HTTP 路由，也不把 WS 注册为
// gRPC service。三者监听端口、TLS/中间件/鉴权彼此独立。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	ws "github.com/jiaqinglv/wsx"
	kratosadapter "github.com/jiaqinglv/wsx/adapters/kratos"
)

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
	fs := flag.NewFlagSet("kratos-separate", flag.ContinueOnError)
	kratosHTTPAddr := fs.String("http-addr", "127.0.0.1:18080", "Kratos HTTP API 监听地址（仅 HTTP）")
	kratosGRPCAddr := fs.String("grpc-addr", "127.0.0.1:19090", "Kratos gRPC API 监听地址（仅 gRPC）")
	wsAddr := fs.String("ws-addr", "127.0.0.1:18081", "wsx WebSocket 独立监听地址")
	if err := fs.Parse(args); err != nil {
		slog.Error("解析参数失败", "error", err)
		return 1
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 1) WebSocket：独立 wsx Server，自己监听、自己升级、自己路由二进制/文本消息。
	// Address 固定为本机独立端口：StandaloneServer.Endpoint() 基于该配置 Addr 直接返回
	// 端点，:0 会生成无效端点而不适合注册发现。测试请使用固定回环端口；生产需配置固定
	// 且可注册的具体非 :0 地址。若由网关/反向代理终止 TLS，对外地址由代理/网关提供，
	// 但本示例的配置地址仍需是固定具体地址，不能改为 :0。
	// 这里不手动调用 wsSrv.Start/Stop，交给 kratos.App 通过 StandaloneServer 管理。
	wsSrv, err := ws.NewServer(ctx, &ws.WSConfig{
		Addr:              *wsAddr,
		MaxConnections:    1000,
		EnableHeartbeat:   true,
		DefaultAcceptAuth: true, // 仅本地示例；生产请配置 OnAuth 校验 token/签名/过期
	}, logger, func(s *ws.Server) {
		// 二进制消息只由 wsx 的二进制路由处理，按 ClientMessageType 分发。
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

	// 2) Kratos HTTP：只注册 HTTP API，不注册任何 WebSocket 路由。
	kratosHTTP := khttp.NewServer(khttp.Address(*kratosHTTPAddr))
	kratosHTTP.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	kratosHTTP.HandleFunc("/api/v1/info", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocol": "http",
			"path":     r.URL.Path,
		})
	})

	// 3) Kratos gRPC：只注册 gRPC 服务/方法；健康检查与 reflection 由 Kratos 自动注册。
	kratosGRPC := kgrpc.NewServer(kgrpc.Address(*kratosGRPCAddr))

	// 4) wsx 独立 transport 包装：StandaloneServer 满足 Kratos transport.Server +
	// transport.Endpointer，Start/Stop 委托 ws.Server，Endpoint() 基于配置 addr 返回
	// ws:// 或 wss://（不额外创建隐藏监听）。
	standaloneWS := kratosadapter.NewStandaloneServer(wsSrv)

	// kratos.App 统一负责启动、优雅停止与信号管理。
	// 注意 Endpoint() 在 Start 前被调用，配置 addr 需为可注册的具体地址；动态 :0
	// 临时端口不适合用于注册发现。
	app := kratos.New(
		kratos.Name("kratos-separate"),
		kratos.Logger(logger),
		kratos.Context(ctx),
		kratos.StopTimeout(5*time.Second),
		kratos.AfterStart(func(context.Context) error {
			logger.Info("三个独立服务已启动",
				"http_addr", *kratosHTTPAddr,
				"grpc_addr", *kratosGRPCAddr,
				"ws_addr", *wsAddr,
			)
			return nil
		}),
		kratos.Server(kratosHTTP, kratosGRPC, standaloneWS),
	)
	if err := app.Run(); err != nil {
		logger.Error("Kratos App 退出", "error", err)
		return 1
	}
	logger.Info("三个独立服务已停止")
	return 0
}
