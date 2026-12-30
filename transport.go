// transport.go 是 Transport 公开 API 适配层：类型/常量/辅助函数委托给 internal/transport。

package ws

import (
	"context"
	"net/http"

	wstransport "github.com/jiaqinglv/wsx/internal/transport"
)

// Kind 是自有 transport 类型标识（替代已移除的 Kratos transport.Kind）。
type Kind = wstransport.Kind

// Header 是握手请求/响应头接口（替代已移除的 Kratos transport.Header）。
type Header = wstransport.Header

const (
	// KindWebsocket WebSocket transport 类型标识（公开别名）。
	KindWebsocket = wstransport.KindWebsocket
)

// Transporter 是 Transport 的接口约束。
type Transporter = wstransport.Transporter

// Transport 是 websocket transport（仅服务端握手阶段可用），实现位于 internal/transport。
type Transport = wstransport.Transport

// newTransport 委托 internal/transport 创建 Transport。
func newTransport(endpoint, operation string, reqHeader, replyHeader http.Header, request *http.Request, pathTemplate string) *Transport {
	return wstransport.New(endpoint, operation, reqHeader, replyHeader, request, pathTemplate)
}

// NewServerContext 将 *Transport/Transporter 注入服务端请求上下文。
// 自定义 HTTP 中间件可借此在调用 UpgradeHTTP/ServeHTTP 前注入或读取 Transport。
func NewServerContext(ctx context.Context, tr Transporter) context.Context {
	return wstransport.NewServerContext(ctx, tr)
}

// FromServerContext 从服务端请求上下文读取 Transport。
func FromServerContext(ctx context.Context) (Transporter, bool) {
	return wstransport.FromServerContext(ctx)
}

// SetOperation sets the transport operation.
func SetOperation(ctx context.Context, op string) {
	wstransport.SetOperation(ctx, op)
}
