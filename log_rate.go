package ws

import (
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/lograte"
)

// rateLimitNow 返回限频日志窗口使用的当前时间，nil 注入回退真实时钟。
func rateLimitNow(now func() time.Time) time.Time {
	if now != nil {
		return now()
	}
	return time.Now()
}

// rateLimitNowNano 为限频日志/上报窗口提供可选时间注入（nil 回退真实时间）。
// 独立于业务心跳/认证 clock，避免 fake clock 跳变或零值哨兵影响日志限频。
// 返回 UnixNano 并将 0 规范化为 1：0 用作“尚未记录”的原子哨兵，
// 避免注入时钟恰好为 Unix epoch 0 时窗口失效。
func rateLimitNowNano(now func() time.Time) int64 {
	return lograte.NowNanoFunc(now)
}

// rateLimitAllowWindow 是根包时间窗限频的薄封装：将历史 func 时间注入转为
// 当前时间并委托 internal/lograte.AllowWindow，统一窗口边界、时钟回拨、
// 无符号差值、epoch 归一化与 CAS 防重复语义；nil last 表示无状态直接放行。
func rateLimitAllowWindow(last *atomic.Int64, now func() time.Time, window time.Duration) bool {
	if last == nil {
		return true
	}
	return lograte.AllowWindow(last, rateLimitNow(now), window)
}

// rateLimitWindowOpen 判断 now 相对 last 是否已超出 window：
// last==0 表示尚未记录（窗口开放）；now<last 超过回拨容忍阈值时视为时钟回拨并重新开放
// 刷新记录，小幅度向后时间戳按并发抖动抑制，避免长时间抑制或并发双放行；
// 使用无符号差值避免 int64 相减溢出误判。
// 保留历史纯函数签名供测试/调用兼容，判定语义全部委托 internal/lograte，
// 使用本地临时原子槽保证不修改调用方状态。
func rateLimitWindowOpen(now, last int64, window time.Duration) bool {
	var state atomic.Int64
	state.Store(last)
	return lograte.AllowWindow(&state, time.Unix(0, now), window)
}
