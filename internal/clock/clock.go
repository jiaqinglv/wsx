// Package clock provides a minimal, instance-scoped time abstraction for
// deterministic testing of time-dependent code.
//
// There is deliberately no package-level mutable clock variable: callers own
// their Clock value and inject it explicitly, so parallel tests cannot pollute
// each other. Use Real (or Default) for the real clock and Or to treat a nil
// Clock as the real clock.
//
// Clock exposes one-shot timers (NewTimer), repeating tickers (NewTicker), and
// deferred callbacks (AfterFunc). Fake drives all of them deterministically
// through Advance without spawning goroutines.
package clock

import "time"

// Timer is the minimal subset of *time.Timer used by the codebase.
type Timer interface {
	// C returns the channel that receives the timer expiration time.
	C() <-chan time.Time // 返回到期通知 channel
	// Stop prevents the Timer from firing. It reports whether the call
	// stopped an active timer.
	Stop() bool // 停止计时器并返回是否阻止了触发
	// Reset changes an active or stopped Timer to expire after d,
	// returning whether the Timer was active when Reset was called.
	Reset(d time.Duration) bool // 重置计时器并返回之前是否处于活动状态
}

// Ticker is the minimal subset of *time.Ticker used by the codebase.
type Ticker interface {
	// C returns the channel that receives periodic tick times.
	C() <-chan time.Time // 返回周期性触发通知 channel
	// Stop turns off the Ticker. It does not close C and is idempotent.
	Stop() // 停止周期性触发器
}

// StopFunc stops work scheduled by AfterFunc. It reports whether it stopped
// the work before it ran.
type StopFunc func() bool

// Clock is a minimal injectable time source.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// Since returns the time elapsed since t.
	Since(t time.Time) time.Duration
	// NewTimer creates a Timer that will fire after d.
	NewTimer(d time.Duration) Timer
	// NewTicker creates a Ticker that ticks every d. Implementations may
	// panic when d <= 0, matching time.NewTicker.
	NewTicker(d time.Duration) Ticker
	// AfterFunc schedules f to run after d and returns a function that can
	// cancel the pending callback.
	AfterFunc(d time.Duration, f func()) StopFunc
}

// Real is the stateless real-time Clock implementation. Its zero value is
// ready to use.
type Real struct{}

var (
	_ Clock  = Real{}
	_ Timer  = realTimer{}
	_ Ticker = realTicker{}
)

// Now returns the current wall time.
func (Real) Now() time.Time { return time.Now() }

// Since returns the elapsed time since t using the monotonic clock when
// available.
func (Real) Since(t time.Time) time.Duration { return time.Since(t) }

// NewTimer creates a new real-time Timer.
func (Real) NewTimer(d time.Duration) Timer { return realTimer{timer: time.NewTimer(d)} }

// NewTicker creates a new real-time Ticker. Like time.NewTicker, it panics
// when d <= 0.
func (Real) NewTicker(d time.Duration) Ticker {
	return realTicker{ticker: time.NewTicker(d)}
}

// AfterFunc schedules f to run in its own goroutine after d on the real
// clock, mirroring time.AfterFunc. Durations <= 0 schedule f to run
// immediately. The returned StopFunc reports whether it prevented f from
// running; it returns false once the callback has already started or was
// stopped previously.
func (Real) AfterFunc(d time.Duration, f func()) StopFunc {
	timer := time.AfterFunc(d, f)
	return func() bool { return timer.Stop() }
}

// Default returns the real-time Clock. It returns a value rather than a
// package-level variable to keep the clock non-replaceable.
func Default() Clock { return Real{} }

// Or returns c when non-nil, otherwise the real-time clock. It is the explicit
// nil-safety policy for optional injected clocks.
func Or(c Clock) Clock {
	if c == nil {
		return Real{}
	}
	return c
}

// realTimer 是真实 time.Timer 的 Clock Timer 适配。
type realTimer struct {
	timer *time.Timer
}

// C 返回到期通知 channel。
func (t realTimer) C() <-chan time.Time { return t.timer.C }

// Stop 停止计时器并返回是否阻止触发。
func (t realTimer) Stop() bool { return t.timer.Stop() }

// Reset 重置计时器并返回之前是否活动。
func (t realTimer) Reset(d time.Duration) bool { return t.timer.Reset(d) }

// realTicker 是真实 time.Ticker 的 Clock Ticker 适配。
type realTicker struct {
	ticker *time.Ticker
}

// C 返回周期性触发通知 channel。
func (t realTicker) C() <-chan time.Time { return t.ticker.C }

// Stop 停止周期性触发器。
func (t realTicker) Stop() { t.ticker.Stop() }
