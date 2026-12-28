// Package safecall 提供 panic 隔离调用封装、安全日志、goroutine ID 解析、
// 预算下界扣减与可取消等待的在途任务计数器。
package safecall

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// PanicToError 将 panic 值转换为 error，并对错误文本做敏感信息脱敏。
func PanicToError(r any) error {
	if err, ok := r.(error); ok {
		return redactError(err)
	}
	return fmt.Errorf("panic recovered: %s", RedactString(fmt.Sprint(r)))
}

// SafeLogPanic 记录回调 panic 栈；logger 自身 panic 时静默忽略，避免二次击穿。
// panic 值与栈文本做敏感信息脱敏，栈深度与长度有界。
func SafeLogPanic(logger *slog.Logger, where string, r any, stack []byte) {
	defer func() {
		_ = recover()
	}()
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("user callback panic recovered",
		"where", RedactString(where),
		"panic", sanitizePanicValue(r),
		"stack", BoundStack(stack))
}

// SafeLogError 记录错误日志；logger 自身 panic 时静默忽略。
// 消息与参数中的 string/error/字节/文本属性做敏感信息脱敏与长度截断。
func SafeLogError(logger *slog.Logger, msg string, args ...any) {
	defer func() {
		_ = recover()
	}()
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error(RedactString(msg), sanitizeLogArgs(args)...)
}

// RunUserCallback 执行无返回值的用户回调并隔离 panic。
func RunUserCallback(logger *slog.Logger, where string, fn func()) (panicErr error) {
	defer func() {
		if r := recover(); r != nil {
			panicErr = PanicToError(r)
			SafeLogPanic(logger, where, r, debug.Stack())
		}
	}()
	fn()
	return nil
}

// RunUserCallbackErr 执行返回 error 的用户回调并隔离 panic。
// 返回正常回调错误与 panic 转换错误两个值，便于调用方区分上报语义。
func RunUserCallbackErr(logger *slog.Logger, where string, fn func() error) (callbackErr error, panicErr error) {
	panicErr = RunUserCallback(logger, where, func() {
		callbackErr = fn()
	})
	return callbackErr, panicErr
}

// RunUserCallbackBool 执行返回 bool 的用户回调并隔离 panic；panic 时返回默认 false。
func RunUserCallbackBool(logger *slog.Logger, where string, fn func() bool) (result bool, panicErr error) {
	panicErr = RunUserCallback(logger, where, func() {
		result = fn()
	})
	return result, panicErr
}

// ParseGoroutineID 从 runtime.Stack 首行 "goroutine <id> [" 中零分配解析 goroutine ID。
// 解析失败返回 0，调用方不应将 0 写入 goroutine 集合或作为有效 ID 比较。
func ParseGoroutineID(stack []byte) uint64 {
	space := bytes.IndexByte(stack, ' ')
	if space < 0 {
		return 0
	}
	i := space + 1
	start := i
	var id uint64
	for i < len(stack) && stack[i] >= '0' && stack[i] <= '9' {
		id = id*10 + uint64(stack[i]-'0')
		i++
	}
	if i == start {
		return 0
	}
	return id
}

// CurrentGoroutineID 返回当前 goroutine ID；仅用于回调重入/自等待检测。
func CurrentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	return ParseGoroutineID(buf[:n])
}

// SubtractLowerBound 原子扣减计数且保证不下溢：仅当当前值 >= size 时执行 CAS 扣减；
// 否则不修改计数并递增异常计数（用于重复释放/越界释放观测）。调用方需保证 size > 0。
func SubtractLowerBound(counter *atomic.Int64, size int64, anomalies *atomic.Uint64) bool {
	for {
		cur := counter.Load()
		if cur < size {
			anomalies.Add(1)
			return false
		}
		if counter.CompareAndSwap(cur, cur-size) {
			return true
		}
	}
}

// FlightTracker 是可带 context 等待的在途任务计数器。
// 零值可用；不启动后台等待 goroutine，ctx 超时返回后不会泄漏 goroutine。
type FlightTracker struct {
	mu      sync.Mutex
	n       int
	waiters map[chan struct{}]struct{}
}

// Add 增加一个在途任务计数。
func (t *FlightTracker) Add() {
	t.mu.Lock()
	t.n++
	t.mu.Unlock()
}

// Done 完成一个在途任务并唤醒全部等待者（计数归零时）。
func (t *FlightTracker) Done() {
	t.mu.Lock()
	if t.n > 0 {
		t.n--
	}
	if t.n == 0 && len(t.waiters) > 0 {
		for ch := range t.waiters {
			close(ch)
		}
		t.waiters = nil
	}
	t.mu.Unlock()
}

// wait 等待计数归零；取消优先：ctx 已取消/超时始终返回 ctx.Err()（即使计数为 0）。
// Wait 等待在途计数归零；ctx 取消/超时优先返回 ctx.Err()。
func (t *FlightTracker) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	if t.n == 0 {
		t.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	if t.waiters == nil {
		t.waiters = make(map[chan struct{}]struct{})
	}
	t.waiters[ch] = struct{}{}
	t.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		t.mu.Lock()
		delete(t.waiters, ch)
		t.mu.Unlock()
		return ctx.Err()
	}
}
