//go:build !ws_faultinject

package faultpoint

// Trigger is a no-op in normal builds. Keeping it empty allows the compiler to
// inline it away completely on hot paths.
func Trigger(Point) {}

// Register is a no-op in normal builds. It returns a non-nil no-op unregister
// function so callers can use the same pattern in both builds.
func Register(Point, Hook) func() { return noop }

// noop 是空操作钩子函数。
func noop() {}
