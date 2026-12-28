package clientstate

import (
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/safecall"
)

// LocalBudget 管理单客户端本地排队字节预算；零值可用。
// limit <= 0 表示不限制上限但仍继续记账；limit 仅在首次并发使用前配置。
type LocalBudget struct {
	limit     int64
	used      atomic.Int64
	anomalies atomic.Uint64
}

// SetLimit 设置本地字节上限；<=0 表示无限制。仅允许在构造/首次使用前调用，
// 不得与 Reserve/Release 并发调用。
func (b *LocalBudget) SetLimit(maxBytes int64) { b.limit = maxBytes }

// Limit 返回当前上限。
func (b *LocalBudget) Limit() int64 { return b.limit }

// Reserve 预留 size 字节；size<=0 直接成功；超限或计数溢出返回 false 且不产生异常计数。
func (b *LocalBudget) Reserve(size int64) bool {
	if size <= 0 {
		return true
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if b.limit > 0 {
		for {
			cur := b.used.Load()
			if cur > b.limit || size > b.limit-cur {
				return false
			}
			if b.used.CompareAndSwap(cur, cur+size) {
				return true
			}
		}
	}
	for {
		cur := b.used.Load()
		if cur > maxInt64-size {
			return false
		}
		if b.used.CompareAndSwap(cur, cur+size) {
			return true
		}
	}
}

// Release 归还 size 字节；下界不足时记录异常且不修改 used；size<=0 no-op。
func (b *LocalBudget) Release(size int64) {
	if size <= 0 {
		return
	}
	safecall.SubtractLowerBound(&b.used, size, &b.anomalies)
}

// RecordAnomaly 记录一次本地预算异常（供 busy 入队等非释放路径使用）。
func (b *LocalBudget) RecordAnomaly() { b.anomalies.Add(1) }

// Used 返回当前已占用字节数快照。
func (b *LocalBudget) Used() int64 { return b.used.Load() }

// Anomalies 返回本地预算下溢/重复释放异常计数。
func (b *LocalBudget) Anomalies() uint64 { return b.anomalies.Load() }
