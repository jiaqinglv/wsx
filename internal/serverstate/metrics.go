package serverstate

import (
	"sync"
	"sync/atomic"
)

const (
	// budgetShardCount 为全局排队字节预算的分片数（2 的幂，便于位掩码路由）。
	budgetShardCount = 16
	// budgetBatchBytes 为慢路径从中央可用配额批量下发到分片的容量上限，
	// 使稳态预留可在分片本地完成，同时避免一次占满小额预算。
	budgetBatchBytes = 64 << 10
)

// budgetShard 是全局排队字节预算的本地分片：used 为实际占用，credit 为已从
// 中央可用配额批量领取但尚未占用的容量；used+credit 计入全局已承诺额度。
type budgetShard struct {
	used   atomic.Int64
	credit atomic.Int64
}

// Metrics 是服务端全局预算、共享帧与 Stop 统计的纯原子计数容器。
//
// 零值可用；所有方法并发安全，不持有业务锁、不触发回调、不启动 goroutine。
// 全局排队字节按 budgetShardCount 个分片记账并在分片内批量领取配额：
// 预留快路径无锁 CAS 消费本地 credit，慢路径通过中央可用配额批量补充并在
// 不足时回收其它分片闲置 credit，保证成功预留的精确上限（总占用+size<=limit）
// 且不会因闲置 credit 误拒；归还按分片扣减（下溢/重复释放只递增
// budgetAnomalies 且不改变计数），保证计数非负与收支平衡。
// 共享帧预留/释放同样维护 active/bytes/reserves/releases 的平衡关系。Stop 统计
// 为最近一次值的快照语义（耗时/剩余数量可被下一次 Stop 覆盖），累计次数单调递增。
// 首次使用后不得复制。
type Metrics struct {
	budgetShards        [budgetShardCount]budgetShard
	budgetMu            sync.Mutex
	budgetAvailable     int64
	activeLimit         atomic.Int64
	budgetNext          atomic.Uint64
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

// ReserveGlobalQueuedBytes 在 limit 上限内预留 size 字节全局排队预算。
// size<=0 或 limit<=0 表示不启用计费：返回 charged=false, reserved=true 且不改计数。
// 超过上限返回 false, false；成功占用返回 true, true。快路径在分片本地消费批量
// credit，慢路径经中央可用配额补充/回收，保证全局精确上限与守恒语义。
func (m *Metrics) ReserveGlobalQueuedBytes(size, limit int64) (charged, reserved bool) {
	if size <= 0 || limit <= 0 {
		return false, true
	}
	if size > limit {
		return false, false
	}
	idx := m.nextBudgetShard()
	if m.activeLimit.Load() == limit {
		sh := &m.budgetShards[idx]
		if credit := sh.credit.Load(); credit >= size && sh.credit.CompareAndSwap(credit, credit-size) {
			sh.used.Add(size)
			return true, true
		}
	}
	return m.reserveGlobalSlow(size, limit, idx)
}

// nextBudgetShard 轮转选择预算分片（2 的幂掩码）。
func (m *Metrics) nextBudgetShard() uint64 {
	return m.budgetNext.Add(1) & (budgetShardCount - 1)
}

// reserveGlobalSlow 在中央预算锁内补充批量配额或回收闲置 credit 后预留。
// idx 为本次预留选定的分片，批量补充直接落到该分片避免重复轮转错开。
func (m *Metrics) reserveGlobalSlow(size, limit int64, idx uint64) (bool, bool) {
	m.budgetMu.Lock()
	defer m.budgetMu.Unlock()
	if m.activeLimit.Load() != limit {
		m.resetBudgetLimitLocked(limit)
	}
	if m.budgetAvailable < size {
		m.budgetAvailable += m.reclaimBudgetCreditsLocked()
		if m.budgetAvailable < size {
			return false, false
		}
	}
	m.allocateBudgetBatchLocked(size, idx)
	return true, true
}

// resetBudgetLimitLocked 在 limit 变化时清零分片 credit 并按已占用重算中央可用配额。
// 调用方持 budgetMu；分片按索引升序加锁。
func (m *Metrics) resetBudgetLimitLocked(limit int64) {
	var totalUsed int64
	for i := range m.budgetShards {
		sh := &m.budgetShards[i]
		sh.credit.Store(0)
		totalUsed += sh.used.Load()
	}
	m.budgetAvailable = limit - totalUsed
	m.activeLimit.Store(limit)
}

// reclaimBudgetCreditsLocked 回收全部分片闲置 credit 到中央可用配额；调用方持 budgetMu。
func (m *Metrics) reclaimBudgetCreditsLocked() int64 {
	var reclaimed int64
	for i := range m.budgetShards {
		reclaimed += m.budgetShards[i].credit.Swap(0)
	}
	return reclaimed
}

// allocateBudgetBatchLocked 从中央可用配额批量发放到目标分片并完成本次预留；
// 调用方持 budgetMu 且已确认 budgetAvailable >= size。
func (m *Metrics) allocateBudgetBatchLocked(size int64, idx uint64) {
	batch := int64(budgetBatchBytes)
	if batch < size {
		batch = size
	}
	if batch > m.budgetAvailable {
		batch = m.budgetAvailable
	}
	sh := &m.budgetShards[idx]
	m.budgetAvailable -= batch
	sh.credit.Add(batch - size)
	sh.used.Add(size)
}

// ReleaseGlobalChargedBytes 按分片占用扣减已实际占用的全局预算并转为分片 credit；
// 下溢/重复释放计异常且不修改计数。size<=0 忽略并返回 false。
func (m *Metrics) ReleaseGlobalChargedBytes(size int64) bool {
	if size <= 0 {
		return false
	}
	m.budgetMu.Lock()
	defer m.budgetMu.Unlock()
	total := int64(0)
	for i := range m.budgetShards {
		total += m.budgetShards[i].used.Load()
	}
	if total < size {
		m.budgetAnomalies.Add(1)
		return false
	}
	remaining := size
	for i := range m.budgetShards {
		sh := &m.budgetShards[i]
		used := sh.used.Load()
		take := remaining
		if used < take {
			take = used
		}
		sh.used.Add(-take)
		remaining -= take
	}
	m.budgetAvailable += size
	return true
}

// GlobalQueuedBytes 原子读取当前全局排队字节占用（汇总各分片 used）。
func (m *Metrics) GlobalQueuedBytes() int64 {
	total := int64(0)
	for i := range m.budgetShards {
		total += m.budgetShards[i].used.Load()
	}
	return total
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
		GlobalQueuedBytes:   m.GlobalQueuedBytes(),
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
