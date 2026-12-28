package pool

import (
	"math"
	"sync/atomic"
	"time"
)

// saturatingAddUint64 以 CAS 饱和累加，避免计数回绕；达到 math.MaxUint64 后
// 保持最大值不再增长。
func saturatingAddUint64(dst *atomic.Uint64, delta uint64) {
	for {
		cur := dst.Load()
		if cur == math.MaxUint64 {
			return
		}
		next := cur + delta
		if next < cur {
			next = math.MaxUint64
		}
		if dst.CompareAndSwap(cur, next) {
			return
		}
	}
}

// saturatingAddUint64Value 是非原子的饱和加法，用于聚合快照。
func saturatingAddUint64Value(a, b uint64) uint64 {
	if a == math.MaxUint64 || b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}

// lock 获取池状态锁。默认（LockSampleEnabled=false）直接走原有 p.mu.Lock，
// 不调用 Clock、不更新原子计数、不分配。开启采样后先用 TryLock 判断是否
// 存在竞争：无竞争快速路径仅累计 acquire 次数；竞争路径（TryLock 失败）
// 记录等待开始时间后阻塞加锁，并在获得锁后累计等待次数与耗时。采样不改变
// 锁本身、锁顺序或临界区语义。
func (p *Pool) lock() {
	if !p.lockSampleEnabled {
		p.mu.Lock()
		return
	}
	saturatingAddUint64(&p.lockAcquireCount, 1)
	if p.mu.TryLock() {
		return
	}
	start := p.clk.Now()
	p.mu.Lock()
	p.recordLockWait(start)
}

// unlock 释放池状态锁，与 lock 一一对应。
func (p *Pool) unlock() {
	p.mu.Unlock()
}

// recordLockWait 在已获得 p.mu 后记录一次竞争等待；负耗时按 0 钳制。
func (p *Pool) recordLockWait(start time.Time) {
	elapsed := p.clk.Since(start)
	if elapsed < 0 {
		elapsed = 0
	}
	nanos := uint64(elapsed)
	saturatingAddUint64(&p.lockWaitCount, 1)
	saturatingAddUint64(&p.lockWaitNanos, nanos)
	updateMaxUint64(&p.lockWaitMaxNanos, nanos)
}
