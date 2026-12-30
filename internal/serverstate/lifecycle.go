package serverstate

import (
	"errors"
	"sync/atomic"
)

// Lifecycle 状态迁移错误。Try* 方法用 bool 表达同样的结果，错误版本提供原因。
var (
	// ErrAlreadyStarted 表示 Lifecycle 已处于 Running，不能重复 Start。
	ErrAlreadyStarted = errors.New("serverstate: lifecycle already started")
	// ErrClosed 表示 Lifecycle 正在停止或已停止，不能再 Start。
	ErrClosed = errors.New("serverstate: lifecycle stopping or stopped")
	// ErrNotStopping 表示 Lifecycle 未处于 Stopping，不能 FinishStop/StopFailed。
	ErrNotStopping = errors.New("serverstate: lifecycle not stopping")
	// ErrCannotReset 表示 Lifecycle 处于 Running/Stopping 时不能 Reset。
	ErrCannotReset = errors.New("serverstate: lifecycle reset requires created or stopped state")
	// ErrInvalidState 表示内部状态值不属于任何合法 State 常量。
	ErrInvalidState = errors.New("serverstate: invalid lifecycle state")
)

// String 返回状态名；非法状态值返回空字符串（与 Stage.String 容错一致）。
func (s State) String() string {
	switch s {
	case StateCreated:
		return "created"
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	case StateStopped:
		return "stopped"
	default:
		return ""
	}
}

// Lifecycle 是基于原子 CAS 的纯并发安全服务端生命周期状态机。
//
// 零值可用且初始状态为 StateCreated。合法迁移只有：
//
//	Created -> Running   (Start / TryStart)
//	Created -> Stopping  (BeginStop，覆盖零值直接 Stop 的路径)
//	Running -> Stopping  (BeginStop)
//	Stopping -> Stopping (StopFailed，校验可重试失败仍留在 Stopping)
//	Stopping -> Stopped  (FinishStop)
//	Stopped -> Created   (Reset，供状态复用；Created 上 Reset 幂等)
//
// BeginStop 在 Stopping/Stopped 上幂等成功；FinishStop 在 Stopped 上幂等成功。
// Start 在 Running 返回 ErrAlreadyStarted，在 Stopping/Stopped 返回 ErrClosed。
// FinishStop 在未处于 Stopping 时返回 ErrNotStopping；StopFailed 仅在 Stopping
// 成功且不改变状态（失败仍可重试），其余状态返回 ErrNotStopping。Reset 仅在
// Created/Stopped 成功，Running/Stopping 返回 ErrCannotReset。状态只按上述合法
// 迁移推进，CAS 以精确旧值校验，不存在 ABA 或隐式回退。Lifecycle 不触发回调、
// 不启动 goroutine，首次使用后不得复制。
type Lifecycle struct {
	state atomic.Int32
	// bound 可绑定到外部 int32 原子存储（根包 Server.state 兼容投影，使用
	// atomic.LoadInt32/CompareAndSwapInt32 访问）；绑定仅允许在首次使用前完成。
	bound atomic.Pointer[int32]
}

// NewLifecycle 返回初始为 StateCreated 的 Lifecycle。
func NewLifecycle() *Lifecycle {
	return &Lifecycle{}
}

// BindState 将 Lifecycle 绑定到外部原子状态存储并返回接收者；st==nil 忽略。
// 用于让根包兼容字段 state 与 Lifecycle 共享同一原子存储（外部直接原子写入
// 也能被 Lifecycle 观测），必须在首次使用前调用；重复调用保留首次绑定。
func (l *Lifecycle) BindState(st *int32) *Lifecycle {
	if st != nil {
		l.bound.CompareAndSwap(nil, st)
	}
	return l
}

// loadState 读取绑定或内部原子状态值。
func (l *Lifecycle) loadState() int32 {
	if p := l.bound.Load(); p != nil {
		return atomic.LoadInt32(p)
	}
	return l.state.Load()
}

// casState 对绑定或内部原子状态执行 CAS。
func (l *Lifecycle) casState(old, newState int32) bool {
	if p := l.bound.Load(); p != nil {
		return atomic.CompareAndSwapInt32(p, old, newState)
	}
	return l.state.CompareAndSwap(old, newState)
}

// Load 原子读取当前 State。
func (l *Lifecycle) Load() State {
	return State(l.loadState())
}

// State 是 Load 的别名，原子读取当前 State。
func (l *Lifecycle) State() State {
	return l.Load()
}

// CanStart 报告当前是否允许 Start（仅 Created）。
func (l *Lifecycle) CanStart() bool {
	return l.Load().CanStart()
}

// IsRunning 报告当前是否处于 Running。
func (l *Lifecycle) IsRunning() bool {
	return l.Load().IsRunning()
}

// IsStopped 报告当前是否处于 Stopped。
func (l *Lifecycle) IsStopped() bool {
	return l.Load().IsStopped()
}

// IsStoppingOrStopped 报告当前是否处于 Stopping 或 Stopped。
func (l *Lifecycle) IsStoppingOrStopped() bool {
	return l.Load().IsStoppingOrStopped()
}

// String 返回当前状态名；非法内部状态值返回空字符串。
func (l *Lifecycle) String() string {
	return l.Load().String()
}

// Start 将 Created 迁移到 Running。
// Running 返回 ErrAlreadyStarted；Stopping/Stopped 返回 ErrClosed。
func (l *Lifecycle) Start() error {
	for {
		cur := l.Load()
		switch cur {
		case StateCreated:
			if l.casState(int32(cur), int32(StateRunning)) {
				return nil
			}
		case StateRunning:
			return ErrAlreadyStarted
		case StateStopping, StateStopped:
			return ErrClosed
		default:
			return ErrInvalidState
		}
	}
}

// TryStart 尝试将 Created 迁移到 Running，成功返回 true。
func (l *Lifecycle) TryStart() bool {
	return l.Start() == nil
}

// BeginStop 将 Created 或 Running 迁移到 Stopping。
// 处于 Stopping/Stopped 时幂等返回 nil；允许零值 Created 直接进入 Stopping。
func (l *Lifecycle) BeginStop() error {
	for {
		cur := l.Load()
		switch cur {
		case StateCreated, StateRunning:
			if l.casState(int32(cur), int32(StateStopping)) {
				return nil
			}
		case StateStopping, StateStopped:
			return nil
		default:
			return ErrInvalidState
		}
	}
}

// TryBeginStop 尝试进入 Stopping，已在 Stopping/Stopped 或无非法状态时返回 true。
func (l *Lifecycle) TryBeginStop() bool {
	return l.BeginStop() == nil
}

// FinishStop 将 Stopping 迁移到 Stopped。
// 处于 Stopped 时幂等返回 nil；处于 Created/Running 返回 ErrNotStopping。
func (l *Lifecycle) FinishStop() error {
	for {
		cur := l.Load()
		switch cur {
		case StateStopping:
			if l.casState(int32(cur), int32(StateStopped)) {
				return nil
			}
		case StateStopped:
			return nil
		case StateCreated, StateRunning:
			return ErrNotStopping
		default:
			return ErrInvalidState
		}
	}
}

// TryFinishStop 尝试完成停止，已在 Stopped 或成功迁移时返回 true。
func (l *Lifecycle) TryFinishStop() bool {
	return l.FinishStop() == nil
}

// StopFailed 校验一次 Stop 尝试失败后仍处于 Stopping（可再次 BeginStop/重试）。
// 仅在 Stopping 上返回 nil 且不改变状态；其他合法状态返回 ErrNotStopping。
func (l *Lifecycle) StopFailed() error {
	for {
		cur := l.Load()
		switch cur {
		case StateStopping:
			// 以 CAS 线性化校验：若并发 FinishStop 已迁移到 Stopped，则本次失败。
			if l.casState(int32(cur), int32(StateStopping)) {
				return nil
			}
		case StateCreated, StateRunning, StateStopped:
			return ErrNotStopping
		default:
			return ErrInvalidState
		}
	}
}

// TryStopFailed 尝试校验可重试失败状态，当前为 Stopping 时返回 true。
func (l *Lifecycle) TryStopFailed() bool {
	return l.StopFailed() == nil
}

// Reset 将 Stopped 或 Created 重置为 Created，供生命周期复用；Running/Stopping
// 返回 ErrCannotReset，非法内部状态返回 ErrInvalidState。
func (l *Lifecycle) Reset() error {
	for {
		cur := l.Load()
		switch cur {
		case StateCreated:
			if l.casState(int32(cur), int32(StateCreated)) {
				return nil
			}
		case StateStopped:
			if l.casState(int32(cur), int32(StateCreated)) {
				return nil
			}
		case StateRunning, StateStopping:
			return ErrCannotReset
		default:
			return ErrInvalidState
		}
	}
}

// TryReset 尝试重置生命周期，成功返回 true。
func (l *Lifecycle) TryReset() bool {
	return l.Reset() == nil
}
