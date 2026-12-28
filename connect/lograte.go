package connect

import (
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/lograte"
)

// logRateNowNano 返回限频日志窗口使用的纳秒时间，复用 internal/lograte 的
// 真实时钟回退与 Unix epoch 0 归一化语义，便于测试注入确定性 clock。
func logRateNowNano(clk clock.Clock) int64 {
	return lograte.NowNano(clk)
}

// logRateAllowWindow 是 internal/lograte.AllowWindow 的 connect 侧薄封装：
// nil clock 回退真实时钟；窗口边界、时钟回拨、int64 溢出与 CAS 并发语义
// 均由 lograte 统一保证，调用方无需重复实现时间窗判断。
func logRateAllowWindow(last *atomic.Int64, clk clock.Clock, window time.Duration) bool {
	if last == nil {
		return lograte.AllowWindow(nil, time.Time{}, window)
	}
	if clk == nil {
		clk = clock.Real{}
	}
	return lograte.AllowWindow(last, clk.Now(), window)
}

// logRateCountHit 统一“首条 + 每 N 条”计数型限频判定：
// count 从 1 开始累加，第 1 条与每个 N 的整数倍返回 true。
// internal/lograte 暂未提供等价 AllowEvery，此处保留 connect 侧统一 helper。
func logRateCountHit(count, every uint64) bool {
	return count == 1 || count%every == 0
}
