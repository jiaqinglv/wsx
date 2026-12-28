// Package lograte provides lock-free, CAS-based rate-limit decision helpers
// for logging paths.
//
// The helpers only decide whether an event should be emitted; they never write
// logs, own a logger, or allocate on the decision path. Callers keep their own
// atomic timestamp/counter state and pass it in explicitly, so there is no
// package-level mutable state and tests can inject deterministic clocks.
//
// AllowWindow mirrors the legacy root-package helpers in log_rate.go:
//   - an uninitialized last value (0) opens the window;
//   - Unix epoch 0 is normalized to 1 so it cannot collide with the sentinel 0;
//   - a clock rollback (now earlier than last) reopens the window and refreshes
//     the stored timestamp;
//   - the elapsed check uses unsigned subtraction to avoid int64 overflow.
//
// On top of those semantics AllowWindow updates last with CompareAndSwap, so
// concurrent callers racing on the same window produce exactly one allow.
//
// A concurrent caller may observe a timestamp slightly behind the value just
// published by another goroutine. AllowWindow never overwrites last backwards
// after its own CAS failed, and treats only a backwards delta exceeding the
// rollback tolerance as a genuine clock rollback; smaller backwards deltas are
// suppressed instead of reopening the same window.
package lograte

import (
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// defaultRollbackTolerance caps the backwards delta treated as concurrent
// clock-reading jitter rather than a genuine clock rollback.
const defaultRollbackTolerance = 100 * time.Millisecond

func rollbackTolerance(window time.Duration) uint64 {
	if window <= 0 {
		return 0
	}
	tol := window / 10
	if tol > defaultRollbackTolerance {
		tol = defaultRollbackTolerance
	}
	return uint64(tol)
}

// NowNano returns UnixNano for c.Now(), normalizing Unix epoch 0 to 1 so it
// never collides with the "never recorded" sentinel. A nil Clock falls back to
// the real clock.
func NowNano(c clock.Clock) int64 {
	var t time.Time
	if c != nil {
		t = c.Now()
	} else {
		t = time.Now()
	}
	return normalizeNano(t.UnixNano())
}

// NowNanoFunc 与 NowNano 语义一致，但接收 func() time.Time 注入，避免将
// 闭包适配为 clock.Clock 接口时的接口装箱逃逸分配。nil 回退真实时钟。
func NowNanoFunc(now func() time.Time) int64 {
	if now != nil {
		return normalizeNano(now().UnixNano())
	}
	return normalizeNano(time.Now().UnixNano())
}

// AllowWindow reports whether a windowed event is allowed at now and, when it
// is, records now in last. It is safe for concurrent use by multiple
// goroutines sharing last: exactly one caller can open a given window because
// the timestamp update uses CompareAndSwap.
//
// A nil last pointer fails open (returns true) without recording anything.
// A non-positive window behaves like the legacy helper: window == 0 always
// opens, while a negative window is compared as its unsigned representation.
func AllowWindow(last *atomic.Int64, now time.Time, window time.Duration) bool {
	return allowWindow(last, now, window, rollbackTolerance(window))
}

// AllowWindowWithTolerance is AllowWindow with an explicit backwards tolerance
// (nanoseconds) below which a backwards timestamp is treated as concurrent
// contention rather than a clock rollback. tolerance <= 0 disables the
// tolerance (every backwards delta is considered a rollback).
func AllowWindowWithTolerance(last *atomic.Int64, now time.Time, window, tolerance time.Duration) bool {
	var tol uint64
	if tolerance > 0 {
		tol = uint64(tolerance)
	}
	return allowWindow(last, now, window, tol)
}

func allowWindow(last *atomic.Int64, now time.Time, window time.Duration, tolerance uint64) bool {
	if last == nil {
		return true
	}
	nano := normalizeNano(now.UnixNano())
	cur := last.Load()
	casFailed := false
	for {
		if cur != 0 {
			if nano >= cur {
				if uint64(nano)-uint64(cur) < uint64(window) {
					return false
				}
				if last.CompareAndSwap(cur, nano) {
					return true
				}
				casFailed = true
				cur = last.Load()
				continue
			}
			// nano < cur: either a genuine clock rollback or another goroutine
			// advanced cur concurrently. Never overwrite cur backwards after a
			// failed CAS, or for deltas within the jitter tolerance.
			backward := uint64(cur) - uint64(nano)
			if casFailed || backward <= tolerance {
				return false
			}
			if last.CompareAndSwap(cur, nano) {
				return true
			}
			casFailed = true
			cur = last.Load()
			continue
		}
		if last.CompareAndSwap(0, nano) {
			return true
		}
		casFailed = true
		cur = last.Load()
	}
}

func normalizeNano(nano int64) int64 {
	if nano == 0 {
		return 1
	}
	return nano
}
