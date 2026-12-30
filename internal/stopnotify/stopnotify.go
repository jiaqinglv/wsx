// Package stopnotify 提供 Stop/Close 异步通知的纯配置归一化与等待辅助。
package stopnotify

import (
	"context"
	"errors"
	"time"
)

// Stop/Close 异步通知默认值与合法范围。
const (
	DefaultWorkers    = 4
	DefaultQueueSize  = 1024
	DefaultErrorQueue = 256
	DefaultTimeout    = 5 * time.Second
	MinWorkers        = 1
	MaxWorkers        = 64
	MinQueueSize      = 1
	MaxQueueSize      = 65536
	MinErrorQueueSize = 1
	MaxErrorQueueSize = 4096
	MinTimeoutSeconds = 1
	MaxTimeoutSeconds = 300
)

// ErrSlotWaitTimeout 表示等待 Stop 终端槽超时。
var ErrSlotWaitTimeout = errors.New("stop slot wait timeout")

// ErrNotifierStopped 表示异步 Stop 通知器已 shutting down/stopped，不再接收新任务。
var ErrNotifierStopped = errors.New("stop notifier is stopped")

// Config 是归一化后的 Stop/Close 异步通知配置。
type Config struct {
	Mode           string        // 通知模式：sync/async
	Workers        int           // 异步通知 worker 数
	QueueSize      int           // 终端槽/终端队列容量
	ErrorQueueSize int           // 异步错误队列容量
	Timeout        time.Duration // 单次客户端终端回调等待预算
}

// Normalize 将原始配置值归一化为有效值（非正值使用默认，超上限钳制）。
func Normalize(mode string, workers, queueSize, errorQueueSize, timeoutSeconds int) Config {
	out := Config{
		Mode:           "sync",
		Workers:        DefaultWorkers,
		QueueSize:      DefaultQueueSize,
		ErrorQueueSize: DefaultErrorQueue,
		Timeout:        DefaultTimeout,
	}
	switch mode {
	case "", "sync":
		out.Mode = "sync"
	case "async":
		out.Mode = "async"
	default:
		out.Mode = "sync"
	}
	if workers > 0 {
		w := workers
		if w > MaxWorkers {
			w = MaxWorkers
		}
		out.Workers = w
	}
	if queueSize > 0 {
		q := queueSize
		if q > MaxQueueSize {
			q = MaxQueueSize
		}
		out.QueueSize = q
	}
	if errorQueueSize > 0 {
		q := errorQueueSize
		if q > MaxErrorQueueSize {
			q = MaxErrorQueueSize
		}
		out.ErrorQueueSize = q
	}
	if timeoutSeconds > 0 {
		sec := timeoutSeconds
		if sec > MaxTimeoutSeconds {
			sec = MaxTimeoutSeconds
		}
		out.Timeout = time.Duration(sec) * time.Second
	}
	return out
}

// WaitForSlot 等待终端槽唤醒、ctx 取消或 deadline 到期。
func WaitForSlot(ctx context.Context, wake <-chan struct{}, deadline time.Time) error {
	var timer *time.Timer
	var timerC <-chan time.Time
	if !deadline.IsZero() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			return ErrSlotWaitTimeout
		}
		timer = time.NewTimer(remaining)
		defer timer.Stop()
		timerC = timer.C
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-wake:
		return nil
	case <-ctxDone:
		return ctx.Err()
	case <-timerC:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return ErrSlotWaitTimeout
	}
}

// JoinPending 过滤 nil 与重复的待定哨兵后合并错误；无附加错误时只返回待定哨兵。
func JoinPending(pending error, base ...error) error {
	errs := make([]error, 0, len(base)+1)
	errs = append(errs, pending)
	for _, err := range base {
		if err != nil && !errors.Is(err, pending) {
			errs = append(errs, err)
		}
	}
	if len(errs) == 1 {
		return pending
	}
	return errors.Join(errs...)
}
