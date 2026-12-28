// Package ginadapter 提供 gin 可选适配层：核心包保持标准库 net/http 入口
// （ws.Server.UpgradeHTTP/ServeHTTP），本包仅负责把升级入口挂到 gin 路由。
// v2 根包已移除 gin 依赖与公开类型（Server.Router/Upgrade(*gin.Context)），
// 使用 gin 的调用方通过本适配包接入。
package ginadapter

import (
	"net/http"

	"github.com/gin-gonic/gin"
	ws "github.com/jiaqinglv/wsx"
)

// Handler 返回执行 WebSocket 升级的 gin.HandlerFunc，委托给框架无关的 Server.UpgradeHTTP。
// s 为 nil 时返回 503 文本响应，避免空指针 panic。
func Handler(s *ws.Server) gin.HandlerFunc {
	return func(c *gin.Context) {
		if s == nil {
			c.String(http.StatusServiceUnavailable, "server is nil")
			c.Abort()
			return
		}
		s.UpgradeHTTP(c.Writer, c.Request)
		// 升级入口可能已劫持/写入响应，终止后续 handler，避免写已劫持响应。
		c.Abort()
	}
}

// Register 将 WebSocket 升级入口挂载到 engine 的 GET / 路由并返回 engine。
// engine 为 nil 时新建 gin.New()；s 为 nil 时挂载的处理器返回 503。
func Register(engine *gin.Engine, s *ws.Server) *gin.Engine {
	if engine == nil {
		engine = gin.New()
	}
	engine.GET("/", Handler(s))
	return engine
}
