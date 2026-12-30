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
	"net/http"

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
func Handler(s *ws.Server) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s == nil {
			http.Error(w, "server is nil", http.StatusServiceUnavailable)
			return
		}
		s.UpgradeHTTP(w, r)
	})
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
// server 为 nil 时返回 nil，path 为空时回退 "/"。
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
