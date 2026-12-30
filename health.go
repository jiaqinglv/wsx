package ws

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync/atomic"
)

// ServerHealth 是轻量健康快照（不获取业务锁、不依赖业务 clock、不调用 Stats）。
type ServerHealth struct {
	// Healthy 是否处于健康（running）状态。
	Healthy bool `json:"healthy"`
	// State 生命周期状态字符串："created" | "running" | "stopping" | "stopped" | "unknown"。
	State string `json:"state"`
}

// Health 返回基于原子 state 的健康快照；nil Server 返回 unknown/不健康。
func (ws *Server) Health() ServerHealth {
	if ws == nil {
		return ServerHealth{Healthy: false, State: "unknown"}
	}
	switch atomic.LoadInt32(&ws.state) {
	case serverStateCreated:
		return ServerHealth{Healthy: false, State: "created"}
	case serverStateRunning:
		return ServerHealth{Healthy: true, State: "running"}
	case serverStateStopping:
		return ServerHealth{Healthy: false, State: "stopping"}
	case serverStateStopped:
		return ServerHealth{Healthy: false, State: "stopped"}
	default:
		return ServerHealth{Healthy: false, State: "unknown"}
	}
}

// HealthHandler 返回可直接挂载的健康检查 HTTP handler（不自动注册路由）。
// GET/HEAD 返回 JSON；健康为 200，否则 503；其他方法返回 405 + Allow: GET, HEAD。
func (ws *Server) HealthHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		health := ws.Health()
		body, _ := json.Marshal(health)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		if health.Healthy {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		if r.Method != http.MethodHead {
			_, _ = w.Write(body)
		}
	}
}
