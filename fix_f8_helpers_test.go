package ws

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

// waitGoroutineStackContains 轮询全部 goroutine 栈，直到至少 min 个该子串。
// 用于替代脆弱的固定 time.Sleep 负断言：确认目标任务确实阻塞在指定等待点。
func waitGoroutineStackContains(t *testing.T, substr string, minCount int, timeout time.Duration, msg string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	waitForCondition(t, timeout, func() bool {
		n := runtime.Stack(buf, true)
		return strings.Count(string(buf[:n]), substr) >= minCount
	}, msg)
}
