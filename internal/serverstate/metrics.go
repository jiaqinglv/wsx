package serverstate

import "sync/atomic"

// Metrics 是服务端全局预算、共享帧与 Stop 统计的纯原子计数容器。
//
// 零值可用；所有方法并发安全，不持有业务锁、不触发回调、不启动 goroutine。
// 全局排队字节使用 CAS 上界预留与 CAS 下界归还：下溢/重复释放只递增
// budgetAnomalies 且不改变计数，保证计数非负与收支平衡。共享帧预留/释放
// 同样维护 active/bytes/reserves/releases 的平衡关系。Stop 统计为最近一次
// 值的快照语义（耗时/剩余数量可被下一次 Stop 覆盖），累计次数单调递增。
// 首次使用后不得复制。
type Metrics struct {
	globalQueued        atomic.Int64
	budgetAnomalies     atomic.Uint64
	forceSettledEntries atomic.Uint64
	sharedFramesActive  atomic.Int64
	sharedFrameBytes    atomic.Int64
	frameBudgetReserves atomic.Uint64
	frameBudgetReleases atomic.Uint64
	stopAttempts        atomic.Uint64
	stopRemaining       atomic.Int64
	stopCloseNanos      atomic.Int64
	stopTotalNanos      atomic.Int64
	stopStageNanos      [StageCount]atomic.Int64
}

// MetricsSnapshot 是 Metrics 的只读值快照；字段均为单次原子读取的观测值。
type MetricsSnapshot struct {
	// GlobalQueuedBytes 当前全局排队字节占用。
	GlobalQueuedBytes int64
	// BudgetAnomalies 预算计数异常次数。
	BudgetAnomalies uint64
	// ForceSettledEntries 强制结算条目数。
	ForceSettledEntries uint64
	// SharedFramesActive 当前活跃共享广播帧数。
	SharedFramesActive int64
	// SharedFrameBytes 当前共享广播帧字节数。
	SharedFrameBytes int64
	// FrameBudgetReserves 共享帧预算预留次数。
	FrameBudgetReserves uint64
	// FrameBudgetReleases 共享帧预算释放次数。
	FrameBudgetReleases uint64
	// StopAttempts Stop 尝试次数。
	StopAttempts uint64
	// StopRemaining Stop 剩余未关闭客户端数。
	StopRemaining int64
	// StopCloseNanos Stop 关闭客户端阶段耗时（纳秒）。
	StopCloseNanos int64
	// StopTotalNanos Stop 总耗时（纳秒）。
	StopTotalNanos int64
	// StopStageNanos 各 Stop 阶段耗时（纳秒），按 Stage 索引。
	StopStageNanos [StageCount]int64
}

// ReserveGlobalQueuedBytes 在 limit 上限内以 CAS 预留 size 字节全局排队预算。
// size<=0 或 limit<=0 表示不启用计费：返回 charged=false, reserved=true 且不改计数。
// 超过上限返回 false, false；成功占用返回 true, true。
func (m *Metrics) ReserveGlobalQueuedBytes(size, limit int64) (charged, reserved bool) {
	if size <= 0 || limit <= 0 {
		return false, true
	}
	if size > limit {
		return false, false
	}
	// limit-size 在 size<=limit 时不会溢出；提到循环外避免每次 CAS 重试重复计算。
	maxBefore := limit - size
	for {
		cur := m.globalQueued.Load()
		if cur > maxBefore {
			return false, false
		}
		if m.globalQueued.CompareAndSwap(cur, cur+size) {
			return true, true
		}
	}
}

// ReleaseGlobalChargedBytes 以 CAS 下界归还已实际占用的全局预算；下溢计异常且不修改计数。
// size<=0 忽略并返回 false。
func (m *Metrics) ReleaseGlobalChargedBytes(size int64) bool {
	if size <= 0 {
		return false
	}
	return subtractLowerBound(&m.globalQueued, size, &m.budgetAnomalies)
}

// GlobalQueuedBytes 原子读取当前全局排队字节占用。
func (m *Metrics) GlobalQueuedBytes() int64 {
	return m.globalQueued.Load()
}

// RecordBudgetAnomaly 递增全局预算下溢/重复释放异常计数。
func (m *Metrics) RecordBudgetAnomaly() {
	m.budgetAnomalies.Add(1)
}

// RecordForceSettledEntry 递增强关/panic 路径结算的在途帧预算计数。
func (m *Metrics) RecordForceSettledEntry() {
	m.forceSettledEntries.Add(1)
}

// ReserveSharedFrame 记录一次共享帧全局预留成功并累加活跃帧数与字节数；size<=0 忽略。
func (m *Metrics) ReserveSharedFrame(size int64) bool {
	if size <= 0 {
		return false
	}
	m.sharedFramesActive.Add(1)
	m.sharedFrameBytes.Add(size)
	m.frameBudgetReserves.Add(1)
	return true
}

// ReleaseSharedFrame 释放一次共享帧全局预留并累加释放计数。
// size<=0 忽略；活跃帧数或字节数下溢时计异常且不修改对应计数，失败时回滚已扣减部分。
func (m *Metrics) ReleaseSharedFrame(size int64) bool {
	if size <= 0 {
		return false
	}
	if !subtractLowerBound(&m.sharedFramesActive, 1, &m.budgetAnomalies) {
		return false
	}
	if !subtractLowerBound(&m.sharedFrameBytes, size, &m.budgetAnomalies) {
		m.sharedFramesActive.Add(1)
		return false
	}
	m.frameBudgetReleases.Add(1)
	return true
}

// RecordStopAttempt 递增 Stop 实际尝试次数。
func (m *Metrics) RecordStopAttempt() {
	m.stopAttempts.Add(1)
}

// SetStopCloseNanos 记录最近一次 Stop 客户端关闭阶段耗时（纳秒）；负值按 0 处理。
func (m *Metrics) SetStopCloseNanos(nanos int64) {
	if nanos < 0 {
		nanos = 0
	}
	m.stopCloseNanos.Store(nanos)
}

// SetStopTotalNanos 记录最近一次 Stop 流程总耗时（纳秒）；负值按 0 处理。
func (m *Metrics) SetStopTotalNanos(nanos int64) {
	if nanos < 0 {
		nanos = 0
	}
	m.stopTotalNanos.Store(nanos)
}

// SetStopRemainingClients 记录最近一次 Stop 客户端关闭后仍待完成数量；负值按 0 处理。
func (m *Metrics) SetStopRemainingClients(remaining int64) {
	if remaining < 0 {
		remaining = 0
	}
	m.stopRemaining.Store(remaining)
}

// SetStopStageNanos 记录指定 Stop 阶段最近一次耗时（纳秒）；非法阶段忽略，负值按 0 处理。
func (m *Metrics) SetStopStageNanos(stage Stage, nanos int64) {
	if stage >= StageCount {
		return
	}
	if nanos < 0 {
		nanos = 0
	}
	m.stopStageNanos[stage].Store(nanos)
}

// Snapshot 返回所有计数与 Stop 统计的只读值快照。
func (m *Metrics) Snapshot() MetricsSnapshot {
	snap := MetricsSnapshot{
		GlobalQueuedBytes:   m.globalQueued.Load(),
		BudgetAnomalies:     m.budgetAnomalies.Load(),
		ForceSettledEntries: m.forceSettledEntries.Load(),
		SharedFramesActive:  m.sharedFramesActive.Load(),
		SharedFrameBytes:    m.sharedFrameBytes.Load(),
		FrameBudgetReserves: m.frameBudgetReserves.Load(),
		FrameBudgetReleases: m.frameBudgetReleases.Load(),
		StopAttempts:        m.stopAttempts.Load(),
		StopRemaining:       m.stopRemaining.Load(),
		StopCloseNanos:      m.stopCloseNanos.Load(),
		StopTotalNanos:      m.stopTotalNanos.Load(),
	}
	for i := range snap.StopStageNanos {
		snap.StopStageNanos[i] = m.stopStageNanos[i].Load()
	}
	return snap
}

// subtractLowerBound 以 CAS 下界扣减 counter；不足时递增 anomalies 并返回 false。
func subtractLowerBound(counter *atomic.Int64, delta int64, anomalies *atomic.Uint64) bool {
	for {
		cur := counter.Load()
		if cur < delta {
			anomalies.Add(1)
			return false
		}
		if counter.CompareAndSwap(cur, cur-delta) {
			return true
		}
	}
}
