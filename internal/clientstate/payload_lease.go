package clientstate

import "sync"

// LeaseState 描述 payload/frame 租约的单一所有权生命周期。
type LeaseState uint8

const (
	// LeaseOwned 是初始状态（也是零值）：调用方独占 payload 所有权，尚未移交队列。
	LeaseOwned LeaseState = iota
	// LeaseQueued 表示租约已移交发送队列，等待 writer 接管。
	LeaseQueued
	// LeaseInFlight 表示 writer 已接管并正在写入 payload；此状态下 writer 尚未退出。
	LeaseInFlight
	// LeaseWritten 表示 writer 已成功完成写入并退出。
	LeaseWritten
	// LeaseFailed 表示 writer 写入失败并退出。
	LeaseFailed
	// LeaseAborted 表示写入前被中止，或 in-flight 强关在 writer 退出后确认中止。
	LeaseAborted
	// LeaseReleased 表示 payload 已完成恰好一次释放。
	LeaseReleased
)

// PayloadLease 是 payload/frame 的单一所有权租约状态机，为后续 Outbox/零拷贝/帧池
// 提供纯生命周期基础。零值可用（处于 LeaseOwned，释放回调为 nil）。租约以指针共享，
// 首次使用后不得复制；不使用 finalizer，不依赖 GC 触发释放。
//
// 状态迁移表（未列出的迁移均被拒绝并返回 false）：
//
//	LeaseOwned    --Enqueue-----------> LeaseQueued
//	LeaseOwned    --Abort-------------> LeaseAborted
//	LeaseOwned    --ForceAbort--------> LeaseAborted
//	LeaseQueued   --StartWrite--------> LeaseInFlight（writer 持有 payload）
//	LeaseQueued   --Abort-------------> LeaseAborted
//	LeaseQueued   --ForceAbort--------> LeaseAborted
//	LeaseInFlight --WriteDone(nil)----> LeaseWritten（writer 已退出）
//	LeaseInFlight --WriteDone(err)----> LeaseFailed（writer 已退出）
//	LeaseInFlight --ForceAbort--------> 保持 LeaseInFlight，记录 abortRequested 并关闭 AbortCh 通知；
//	                                   Wait 仍等待 WriteDone；writer 调用 WriteDone 后进入 LeaseAborted
//	LeaseWritten / LeaseFailed / LeaseAborted --Release--> LeaseReleased（恰好一次）
//
// 不变量：
//   - 单一所有权：任一时刻只有一个有效状态；LeaseInFlight 期间 writer 独占 payload，
//     禁止释放/清零/池化，直到显式调用 WriteDone 标记 writer 退出。
//   - 释放边界：Release 仅在 writer 已退出的终态（written/failed/aborted）成功；过早在
//     owned/queued/in-flight 或重复 Release 均返回 false。ForceAbort 在 in-flight 期间仅
//     通知中止并拒绝 Release，Wait 仍等待 WriteDone，调用方须在 WriteDone 后重试 Release（延迟归还）。
//   - 恰好一次释放：状态迁移与回调摘除在锁内原子提交，释放回调仅在 LeaseReleased 提交后、
//     内部锁外执行一次；回调 panic 会被 recover 吞掉，已提交状态与恰好一次语义不受影响。
//   - 预算结算解耦：MarkSettled/IsSettled 与生命周期独立，任意状态及释放前后均可调用。
type PayloadLease struct {
	mu             sync.Mutex
	state          LeaseState
	abortRequested bool
	settled        bool
	onRelease      func()
	done           chan struct{}
	doneClosed     bool
	abortCh        chan struct{}
	abortClosed    bool
}

// NewPayloadLease 创建处于 LeaseOwned 的租约并绑定可选释放回调；onRelease 可为 nil。
// done/abortCh 在首次 Wait/Abort/Release 时惰性创建，避免未等待租约的额外 channel 分配。
func NewPayloadLease(onRelease func()) *PayloadLease {
	return &PayloadLease{
		onRelease: onRelease,
	}
}

// State 返回当前状态快照。
func (l *PayloadLease) State() LeaseState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state
}

// Enqueue 将租约从 owned 移交队列；仅 owned 成功。
func (l *PayloadLease) Enqueue() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != LeaseOwned {
		return false
	}
	l.state = LeaseQueued
	return true
}

// StartWrite 由 writer 接管已入队租约；仅 queued 成功，成功后进入 in-flight。
func (l *PayloadLease) StartWrite() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != LeaseQueued {
		return false
	}
	l.state = LeaseInFlight
	return true
}

// WriteDone 标记 writer 已退出并提交写入结果；仅 in-flight 成功。
// err == nil 进入 written，err != nil 进入 failed；若期间已 ForceAbort，则无论 err 均进入
// aborted。该调用是 writer 退出边界，之后才允许 Release。
func (l *PayloadLease) WriteDone(err error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != LeaseInFlight {
		return false
	}
	switch {
	case l.abortRequested:
		l.state = LeaseAborted
	case err == nil:
		l.state = LeaseWritten
	default:
		l.state = LeaseFailed
	}
	if l.abortRequested {
		l.wakeLocked()
	} else {
		// 正常写入完成不提前唤醒 Wait：最终释放等待由 Release 结束。
		l.signalAbortLocked()
	}
	return true
}

// Abort 在 writer 尚未接管（owned/queued）时中止租约并唤醒 Wait；in-flight 阶段
// writer 仍持有 payload，必须改用 ForceAbort + WriteDone。其余状态返回 false。
func (l *PayloadLease) Abort() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch l.state {
	case LeaseOwned, LeaseQueued:
		l.state = LeaseAborted
		l.signalAbortLocked()
		l.wakeLocked()
		return true
	default:
		return false
	}
}

// ForceAbort 是 Close/强关路径：owned/queued 立即进入 aborted 并唤醒 Wait；
// in-flight 记录中止请求并关闭 AbortCh 通知，但保持 in-flight 直到 WriteDone，期间 Release 被拒绝，
// 从而保证 writer 未退出前不归还/复用 payload；Wait 仍阻塞到 WriteDone，避免调用方忙旋。
func (l *PayloadLease) ForceAbort() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch l.state {
	case LeaseOwned, LeaseQueued:
		l.state = LeaseAborted
		l.signalAbortLocked()
		l.wakeLocked()
		return true
	case LeaseInFlight:
		if l.abortRequested {
			return false
		}
		l.abortRequested = true
		l.signalAbortLocked()
		return true
	default:
		return false
	}
}

// Release 执行恰好一次 payload 释放：仅 written/failed/aborted 成功；过早、重复或
// 已释放状态返回 false 且不触发回调。成功时先在锁内提交 LeaseReleased 并摘除回调，
// 解锁后执行回调；回调 panic 被 recover 吞掉。
func (l *PayloadLease) Release() bool {
	l.mu.Lock()
	switch l.state {
	case LeaseWritten, LeaseFailed, LeaseAborted:
		l.state = LeaseReleased
		callback := l.onRelease
		l.onRelease = nil
		l.wakeLocked()
		l.mu.Unlock()
		if callback != nil {
			invokeReleaseCallback(callback)
		}
		return true
	default:
		l.mu.Unlock()
		return false
	}
}

// MarkSettled 标记预算已结算；幂等，仅首次返回 true。与 Release 完全独立，
// 任意状态（包括释放后）均可调用。
func (l *PayloadLease) MarkSettled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.settled {
		return false
	}
	l.settled = true
	return true
}

// IsSettled 报告预算是否已结算。
func (l *PayloadLease) IsSettled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.settled
}

// Wait 阻塞直到租约被释放或中止进入终态（written/failed 仍等待 Release；aborted 立即返回）
// 并返回唤醒时的状态快照。in-flight 期间 ForceAbort 只关闭 AbortCh 通知，不会提前唤醒 Wait；
// Wait 继续等待 WriteDone 使租约进入 aborted 终态，避免返回 InFlight 引发忙旋。
// 支持并发多 waiter，零值安全。
func (l *PayloadLease) Wait() LeaseState {
	l.mu.Lock()
	if l.doneClosed {
		state := l.state
		l.mu.Unlock()
		return state
	}
	if l.done == nil {
		l.done = make(chan struct{})
	}
	ch := l.done
	l.mu.Unlock()
	<-ch
	l.mu.Lock()
	state := l.state
	l.mu.Unlock()
	return state
}

// AbortCh 返回中止通知通道：Abort/ForceAbort 请求中止或租约进入终态时关闭；
// 与最终状态等待 Wait 解耦，便于 Close 路径在不阻塞于 writer 退出时感知中止。
func (l *PayloadLease) AbortCh() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.abortCh == nil {
		l.abortCh = make(chan struct{})
	}
	return l.abortCh
}

// signalAbortLocked 关闭中止通知通道；调用方必须持有 l.mu，重复调用无副作用。
func (l *PayloadLease) signalAbortLocked() {
	if l.abortCh == nil {
		l.abortCh = make(chan struct{})
	}
	if l.abortClosed {
		return
	}
	close(l.abortCh)
	l.abortClosed = true
}

// wakeLocked 关闭终态等待 channel 以唤醒全部 Wait；调用方必须持有 l.mu，重复调用无副作用。
func (l *PayloadLease) wakeLocked() {
	l.signalAbortLocked()
	if l.doneClosed {
		return
	}
	if l.done == nil {
		l.done = make(chan struct{})
	}
	close(l.done)
	l.doneClosed = true
}

// invokeReleaseCallback 在锁外执行释放回调并隔离 panic，保证已提交的释放状态不被破坏。
func invokeReleaseCallback(callback func()) {
	defer func() { _ = recover() }()
	callback()
}
