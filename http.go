package ws

import "net/http"

// writeHTTPString 复刻 gin.Context.String 的基础响应语义：
// 仅当 Content-Type 缺省时设置 text/plain; charset=utf-8，空 body 不写内容。
func writeHTTPString(w http.ResponseWriter, status int, body string) {
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	w.WriteHeader(status)
	// 始终调用 Write（空 body 也写入空切片），确保 gin 等延迟刷新 ResponseWriter 提交状态码。
	_, _ = w.Write([]byte(body))
}

// UpgradeHTTP 是与 HTTP 框架无关的 WebSocket 升级入口，直接接收标准库
// http.ResponseWriter/*http.Request；OnHandshake 仍用于设置握手响应头/Operation。
func (s *Server) UpgradeHTTP(w http.ResponseWriter, r *http.Request) {
	s.upgradeHTTP(w, r, nil)
}

// ServeHTTP 实现 http.Handler：在分发前为请求注入 *Transport 上下文（等价原 gin
// 中间件效果，OnHandshake/自定义中间件可通过 SetOperation/ReplyHeader 生效），
// 仅处理 GET / 的 WebSocket 升级，其余路径/方法保持与 gin 默认 404 一致的响应内容；
// 不自动注册健康检查或业务路由。自定义挂载路径请直接使用 UpgradeHTTP。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, r = s.ensureTransport(r)
	if r.Method == http.MethodGet && r.URL.Path == "/" {
		s.upgradeHTTP(w, r, nil)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte("404 page not found"))
}
