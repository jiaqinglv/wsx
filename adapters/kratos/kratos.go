// Package kratosadapter 提供 Kratos 可选适配层：核心包保持标准库 net/http 入口
// （ws.Server.UpgradeHTTP/ServeHTTP），本包仅负责把升级入口适配到 Kratos HTTP 服务。
// v2 根包已移除 Kratos 依赖与公开类型（自有 Kind/Header/Transporter），
// 使用 Kratos 的调用方通过本适配包接入。
//
// Kratos HTTP Server（github.com/go-kratos/kratos/v3/transport/http.Server）的
// Handle(path string, h http.Handler) 方法直接满足本包的 Registrar 接口，因此无需在
// 本适配包内引入额外的 Kratos HTTP 依赖（或把该依赖扩散到核心包）。
package kratosadapter

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	ws "github.com/jiaqinglv/wsx"
)

// Registrar 是 Kratos HTTP Server / 通用 HTTP 路由的最小注册接口：
// Kratos *http.Server 的 Handle(path string, h http.Handler) 方法满足该接口。
type Registrar interface {
	// Handle 在指定路径注册 http.Handler。
	Handle(path string, h http.Handler)
}

// Handler 返回执行 WebSocket 升级的标准库 http.Handler，委托给框架无关的
// Server.UpgradeHTTP。s 为 nil 时返回 503 文本响应，避免空指针 panic。
//
// 当请求确实是 WebSocket 升级意图（GET、Connection 包含 upgrade token、Upgrade
// 为 websocket，且 Sec-WebSocket-Key 与 Sec-WebSocket-Version 非空）而 w 未直接
// 实现 http.Hijacker 时，提前返回 500 与清晰提示；其余请求（如 Upgrade: h2c、
// POST 或缺握手头）交给 Server.UpgradeHTTP 保持原有 4xx 语义。
// 仅保留直接 http.Hijacker：gorilla/websocket 直接断言 http.Hijacker，仅有
// Unwrap() 的包装 ResponseWriter 不足以完成升级，中间件需显式暴露 Hijacker。
func Handler(s *ws.Server) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s == nil {
			http.Error(w, "server is nil", http.StatusServiceUnavailable)
			return
		}
		// 升级握手需要 hijack 底层连接。某些 HTTP 中间件会包装 ResponseWriter
		// 并丢失 http.Hijacker；仅在明确 WebSocket 升级请求时提前返回清晰错误，
		// 避免误伤非 WebSocket 升级请求或掩盖 UpgradeHTTP 原有 4xx 语义。
		if isWebSocketUpgradeRequest(r) {
			if _, ok := w.(http.Hijacker); !ok {
				http.Error(w, "websocket upgrade requires http.Hijacker", http.StatusInternalServerError)
				return
			}
		}
		s.UpgradeHTTP(w, r)
	})
}

// isWebSocketUpgradeRequest 判断请求是否具有 WebSocket 升级意图（GET 方法、
// Connection 含 upgrade token、Upgrade 为 websocket，且 Key/Version 头非空）。
func isWebSocketUpgradeRequest(r *http.Request) bool {
	if r == nil || r.Method != http.MethodGet {
		return false
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	return strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key")) != "" &&
		strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != ""
}

// headerContainsToken 判断 HTTP 头（多值/逗号列表，大小写不敏感）是否包含指定 token。
func headerContainsToken(h http.Header, name, token string) bool {
	for _, value := range h.Values(name) {
		for _, part := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// Register 将 WebSocket 升级入口注册到 Registrar（Kratos HTTP Server）的 "/" 路径并返回
// 该 Registrar；server 为 nil 时返回 nil。s 为 nil 时挂载的处理器返回 503。
// 仅注册路由，不启动监听；调用方仍负责 Kratos server 生命周期与中间件配置。
func Register(server Registrar, s *ws.Server) Registrar {
	if server == nil {
		return nil
	}
	server.Handle("/", Handler(s))
	return server
}

// RegisterPath 将 WebSocket 升级入口注册到 Registrar 的指定路径并返回该 Registrar；
// server 为 nil 时返回 nil，path 为空时回退 "/"；s 为 nil 时挂载的处理器返回 503
// （与 Register 一致）。
func RegisterPath(server Registrar, path string, s *ws.Server) Registrar {
	if server == nil {
		return nil
	}
	if path == "" {
		path = "/"
	}
	server.Handle(path, Handler(s))
	return server
}

// MountedServer 将挂载到 Kratos HTTP 路由的 ws.Server 适配为 Kratos transport.Server：
// Start 调用 StartHandlerOnly（不绑定监听），Stop 调用 Stop；不实现 Endpoint()，
// 避免向注册中心发布 wsx 内部地址。混合挂载时交给 kratos.Server(...)。
//
// 本包不引入 Kratos 依赖：Kratos transport.Server 是结构接口
// （Start(context.Context) error / Stop(context.Context) error），
// 本类型与其结构兼容。
type MountedServer struct {
	srv *ws.Server
}

// NewMountedServer 包装已挂载到 Kratos HTTP 路由的 ws.Server。
func NewMountedServer(s *ws.Server) *MountedServer {
	return &MountedServer{srv: s}
}

// Start 启动 wsx 生命周期但不监听网络端口（委托 StartHandlerOnly）。
func (m *MountedServer) Start(ctx context.Context) error {
	if m == nil || m.srv == nil {
		return errors.New("kratos adapter: mounted server is nil")
	}
	return m.srv.StartHandlerOnly(ctx)
}

// Stop 停止 wsx 生命周期；nil 接收者或 nil server 返回 nil。
func (m *MountedServer) Stop(ctx context.Context) error {
	if m == nil || m.srv == nil {
		return nil
	}
	return m.srv.Stop(ctx)
}

// StandaloneServer 将独立监听的 ws.Server 适配为 Kratos transport.Server + Endpointer：
// Start/Stop 委托 ws.Server；Endpoint() 复用 ws.Server.Endpoint（包含自定义 tls.Config
// 与 TLS 证书文件判断，已 Start 时使用实际监听地址，未 Start 时回退配置 Addr）。
//
// 本包不引入 Kratos 依赖：Kratos transport.Server 与 transport.Endpointer 为结构接口，
// 本类型的方法集与其结构兼容。
type StandaloneServer struct {
	srv *ws.Server
}

// NewStandaloneServer 包装独立监听的 ws.Server。
func NewStandaloneServer(s *ws.Server) *StandaloneServer {
	return &StandaloneServer{srv: s}
}

// Start 启动独立监听的 wsx Server（委托 ws.Server.Start）。
func (s *StandaloneServer) Start(ctx context.Context) error {
	if s == nil || s.srv == nil {
		return errors.New("kratos adapter: standalone server is nil")
	}
	return s.srv.Start(ctx)
}

// Stop 停止独立监听的 wsx Server；nil 接收者或 nil server 返回 nil。
func (s *StandaloneServer) Stop(ctx context.Context) error {
	if s == nil || s.srv == nil {
		return nil
	}
	return s.srv.Stop(ctx)
}

// Endpoint 复用 ws.Server.Endpoint 返回 ws:// 或 wss:// 端点，供 Kratos 注册发现使用。
// 仅做简单 host=地址 组装，不为 ":port" 等地址补全 host，保持行为可预测；
// 自定义 TLS 配置或 TLS 证书/私钥文件均返回 wss，否则为 ws。调用方应配置具体非 :0 地址。
func (s *StandaloneServer) Endpoint() (*url.URL, error) {
	if s == nil || s.srv == nil {
		return nil, errors.New("kratos adapter: standalone server is nil")
	}
	return s.srv.Endpoint()
}
