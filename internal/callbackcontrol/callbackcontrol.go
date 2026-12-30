// Package callbackcontrol 提供回调执行控制的纯内部原语：
// 有界并发信号量 Gate、带超时/残余统计的执行控制器 Controller，
// 以及按逻辑通道（如单连接）保证串行顺序与残留屏障的 Sequencer。
// 本包不执行具体业务回调逻辑，也不依赖 Server/协议类型。
package callbackcontrol

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidCapacity 表示构造时容量不是正整数。
	ErrInvalidCapacity = errors.New("callbackcontrol: invalid capacity")
	// ErrWouldBlock 表示非阻塞获取槽位失败，或零值 Gate 无容量。
	ErrWouldBlock = errors.New("callbackcontrol: would block")
	// ErrClosed 表示 Gate/Controller 已关闭。
	ErrClosed = errors.New("callbackcontrol: closed")
	// ErrTimeout 表示回调执行超过指定超时时间。
	ErrTimeout = errors.New("callbackcontrol: timeout")
	// ErrNilFunc 表示 Do 收到 nil 回调。
	ErrNilFunc = errors.New("callbackcontrol: nil func")
)

// PanicError 将回调 panic 转换为错误，不向调用方传播 panic。
type PanicError struct {
	// Value 捕获的 panic 值。
	Value any
}

// Error 实现 error。
func (e *PanicError) Error() string {
	return fmt.Sprintf("callbackcontrol: panic: %v", e.Value)
}

// invoke 执行回调并捕获 panic 转为错误。
func invoke(fn func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r}
		}
	}()
	fn()
	return nil
}

// invokeGID 以指定 goroutine ID 执行回调并捕获 panic。
func invokeGID(fn func(uint64), gid uint64) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r}
		}
	}()
	fn(gid)
	return nil
}

// invokeTask 按 fnGID/fn 二选一执行回调并捕获 panic。
func invokeTask(fnGID func(uint64), fn func(), gid uint64) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r}
		}
	}()
	if fnGID != nil {
		fnGID(gid)
	} else {
		fn()
	}
	return nil
}
