// Package wstransport 实现自有（无第三方依赖）的 WebSocket Transport、
// HeaderCarrier、上下文注入与 SetOperation 辅助；根包保留公开类型/常量别名。
package wstransport

import (
	"context"
	"net/http"
	"strings"
	"sync"
)

// Kind 是 transport 类型标识（自有类型，不再依赖 Kratos）。
type Kind string

const (
	// KindWebsocket WebSocket transport 类型标识。
	KindWebsocket Kind = "websocket"
)

// Header 是握手请求/响应头的轻量抽象（自有接口，语义对齐 Get/Set/Add/Values/Keys）。
type Header interface {
	// Get 返回 key 对应的第一个 header 值。
	Get(key string) string
	// Set 覆盖设置 key 对应的 header 值。
	Set(key, value string)
	// Add 向 key 追加一个 header 值。
	Add(key, value string)
	// Values 返回 key 对应的全部 header 值。
	Values(key string) []string
	// Keys 返回当前所有 header 名称。
	Keys() []string
}

// Transporter 是 WebSocket Transport 的接口约束（含请求/路径模板读取）。
type Transporter interface {
	// Kind 返回 transport 类型标识。
	Kind() Kind
	// Endpoint 返回当前握手请求的 endpoint。
	Endpoint() string
	// Operation 返回 transport 操作名。
	Operation() string
	// RequestHeader 返回握手请求头。
	RequestHeader() Header
	// ReplyHeader 返回握手响应头。
	ReplyHeader() Header
	// Request 返回当前 HTTP 握手请求。
	Request() *http.Request
	// PathTemplate 返回请求路径模板。
	PathTemplate() string
}

var _ Transporter = &Transport{}

// serverContextKey 是 Transport 服务端上下文值的私有 key 类型。
type serverContextKey struct{}

// NewServerContext 将 Transport 注入服务端请求上下文。
func NewServerContext(ctx context.Context, tr Transporter) context.Context {
	return context.WithValue(ctx, serverContextKey{}, tr)
}

// FromServerContext 从服务端请求上下文读取 Transport。
func FromServerContext(ctx context.Context) (Transporter, bool) {
	tr, ok := ctx.Value(serverContextKey{}).(Transporter)
	return tr, ok
}

// Transport is a websocket transport（仅服务端握手阶段可用）。
// mu 保护 operation 与 request 等可变字段；Transport 使用后不应按值复制（包含已使用的锁）。
// 其余字段在构造发布后视为只读。ReplyHeader 的底层 header map 会作为 WebSocket
// 握手响应头传给 gorilla Upgrader（在 ServeHTTP/自定义中间件注入后可提前设置），
// Request/RequestHeader/Endpoint/PathTemplate 来自当前握手阶段的 HTTP 请求上下文；复用已有
// Transport 时会按当前请求刷新这些字段（保留 operation/ReplyHeader），并发访问请使用
// Request/Operation/Endpoint/RequestHeader/PathTemplate。
// Endpoint 返回 "scheme://host+path"（含当前请求路径），Server.Endpoint() 返回不含 path 的基地址。
// PathTemplate 当前直接返回请求 URL.Path（框架未做路由模板替换）。
type Transport struct {
	endpoint     string
	operation    string
	reqHeader    HeaderCarrier
	replyHeader  HeaderCarrier
	request      *http.Request
	pathTemplate string

	mu sync.RWMutex
}

// New 创建 Transport 实例。
func New(endpoint, operation string, reqHeader, replyHeader http.Header, request *http.Request, pathTemplate string) *Transport {
	return &Transport{
		endpoint:     endpoint,
		operation:    operation,
		reqHeader:    NewHeaderCarrier(reqHeader),
		replyHeader:  NewHeaderCarrier(replyHeader),
		request:      request,
		pathTemplate: pathTemplate,
	}
}

// RefreshHandshake 按当前握手请求刷新 RequestHeader/Endpoint/PathTemplate/Request，
// 保留 operation（为空时使用 defaultOperation）与 ReplyHeader。
func (tr *Transport) RefreshHandshake(endpoint, pathTemplate string, reqHeader http.Header, request *http.Request, defaultOperation string) {
	tr.mu.Lock()
	tr.request = request
	tr.endpoint = endpoint
	tr.reqHeader = NewHeaderCarrier(reqHeader)
	tr.pathTemplate = pathTemplate
	if tr.operation == "" {
		tr.operation = defaultOperation
	}
	tr.mu.Unlock()
}

// ReplyHeaderHTTP 返回握手响应头底层 http.Header 的清洗副本（剔除保留的 WS 头与非法头名/值）。
// 返回值与原 map 无别名，调用方修改不会影响 Transport。
func (tr *Transport) ReplyHeaderHTTP() http.Header {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return SanitizeResponseHeader(tr.replyHeader.header)
}

// SetOperation 并发安全地设置 transport operation。
func (tr *Transport) SetOperation(op string) {
	tr.mu.Lock()
	tr.operation = op
	tr.mu.Unlock()
}

// ReplaceReplyHeader 用清洗后的副本替换握手响应头（供 OnHandshake 成功返回后合并独立副本）。
func (tr *Transport) ReplaceReplyHeader(h http.Header) {
	sanitized := SanitizeResponseHeader(h)
	tr.mu.Lock()
	tr.replyHeader = NewHeaderCarrier(sanitized)
	tr.mu.Unlock()
}

// reservedResponseHeaders 是 gorilla/websocket 握手响应保留头（小写），用户 ReplyHeader 不得覆盖。
var reservedResponseHeaders = map[string]struct{}{
	"sec-websocket-accept":     {},
	"sec-websocket-protocol":   {},
	"sec-websocket-extensions": {},
	"sec-websocket-version":    {},
	"upgrade":                  {},
	"connection":               {},
	"keep-alive":               {},
	"proxy-connection":         {},
	"transfer-encoding":        {},
	"te":                       {},
	"trailer":                  {},
}

// isTokenHeaderName 校验 RFC 7230 header 名 token 字符，拒绝空白/控制字符/分隔符。
func isTokenHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '!' || c == '#' || c == '$' || c == '%' || c == '&' || c == '\'' ||
			c == '*' || c == '+' || c == '-' || c == '.' || c == '^' || c == '_' ||
			c == '`' || c == '|' || c == '~':
		default:
			return false
		}
	}
	return true
}

// sanitizeHeaderValue 替换控制字符（含 CR/LF/DEL），避免响应拆分。
func sanitizeHeaderValue(v string) string {
	clean := true
	for i := 0; i < len(v); i++ {
		if v[i] < 0x20 || v[i] == 0x7f {
			clean = false
			break
		}
	}
	if clean {
		return v
	}
	b := []byte(v)
	for i := range b {
		if b[i] < 0x20 || b[i] == 0x7f {
			b[i] = ' '
		}
	}
	return string(b)
}

// SanitizeResponseHeader 返回 src 的清洗副本：剔除 WS 保留头、非法 header 名与控制字符。
func SanitizeResponseHeader(src http.Header) http.Header {
	if len(src) == 0 {
		return make(http.Header)
	}
	out := make(http.Header, len(src))
	for k, values := range src {
		if !isTokenHeaderName(k) {
			continue
		}
		if _, reserved := reservedResponseHeaders[strings.ToLower(k)]; reserved {
			continue
		}
		if len(values) == 0 {
			continue
		}
		cleanValues := make([]string, len(values))
		for i, v := range values {
			cleanValues[i] = sanitizeHeaderValue(v)
		}
		out[http.CanonicalHeaderKey(k)] = append(out[http.CanonicalHeaderKey(k)], cleanValues...)
	}
	return out
}

// Header 返回底层 http.Header map。
func (hc HeaderCarrier) Header() http.Header {
	return hc.header
}

// Kind returns the transport kind.
func (tr *Transport) Kind() Kind {
	return KindWebsocket
}

// Endpoint returns the transport endpoint.
func (tr *Transport) Endpoint() string {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.endpoint
}

// Operation returns the transport operation.
func (tr *Transport) Operation() string {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.operation
}

// Request returns the HTTP request（并发安全读取）。
func (tr *Transport) Request() *http.Request {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.request
}

// SetRequest 并发安全更新握手请求引用。
func (tr *Transport) SetRequest(req *http.Request) {
	tr.mu.Lock()
	tr.request = req
	tr.mu.Unlock()
}

// RequestHeader returns the request header.
func (tr *Transport) RequestHeader() Header {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.reqHeader
}

// ReplyHeader returns the reply header.
func (tr *Transport) ReplyHeader() Header {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.replyHeader
}

// PathTemplate returns the http path template（当前实现为请求 URL.Path）。
func (tr *Transport) PathTemplate() string {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.pathTemplate
}

// SetOperation sets the transport operation.
func SetOperation(ctx context.Context, op string) {
	if tr, ok := FromServerContext(ctx); ok {
		if tr, ok := tr.(*Transport); ok && tr != nil {
			tr.mu.Lock()
			tr.operation = op
			tr.mu.Unlock()
		}
	}
}

// HeaderCarrier 是 Header 的轻量实现，包装 http.Header。
type HeaderCarrier struct {
	header http.Header
}

// NewHeaderCarrier 创建 HeaderCarrier；nil header 会初始化为空 map。
func NewHeaderCarrier(h http.Header) HeaderCarrier {
	if h == nil {
		h = make(http.Header)
	}
	return HeaderCarrier{header: h}
}

// Get returns the value associated with the passed key.
func (hc HeaderCarrier) Get(key string) string {
	if hc.header == nil {
		return ""
	}
	return hc.header.Get(key)
}

// Set stores the key-value pair.
func (hc HeaderCarrier) Set(key, value string) {
	if hc.header != nil {
		hc.header.Set(key, value)
	}
}

// Keys lists the keys stored in this carrier.
func (hc HeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(hc.header))
	for k := range hc.header {
		keys = append(keys, k)
	}
	return keys
}

// Add append value to key-values pair.
func (hc HeaderCarrier) Add(key string, value string) {
	if hc.header != nil {
		hc.header.Add(key, value)
	}
}

// Values returns a slice of values associated with the passed key.
func (hc HeaderCarrier) Values(key string) []string {
	if hc.header == nil {
		return nil
	}
	return hc.header.Values(key)
}
