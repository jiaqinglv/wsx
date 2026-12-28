// Package budget 提供共享帧预算的纯并发数据结构（无 Server/锁/统计耦合）。
package budget

import "sync/atomic"

const inlineClaimWords = 16 // 内联覆盖至 1024 个 claim，避免小帧额外分配 bitmap 切片

// Claims 是紧凑的 claim 位图：为每个条目分配唯一单调递增索引，并可幂等标记释放。
// 零值不可用，需通过 NewClaims 创建；所有方法并发安全。
type Claims struct {
	next   atomic.Uint64
	limit  int
	words  []atomic.Uint64
	inline [inlineClaimWords]atomic.Uint64
}

// NewClaims 创建最多 maxEntries 个 claim 的位图；maxEntries < 0 归一化为 0。
// word 数按 ceil(maxEntries/64) 非溢出方式计算，避免 maxEntries+63 整数溢出。
func NewClaims(maxEntries int) *Claims {
	if maxEntries < 0 {
		maxEntries = 0
	}
	c := &Claims{limit: maxEntries}
	words := maxEntries / 64
	if maxEntries%64 != 0 {
		words++
	}
	if words > 0 {
		if words <= len(c.inline) {
			c.words = c.inline[:words]
		} else {
			c.words = make([]atomic.Uint64, words)
		}
	}
	return c
}

// Acquire 分配下一个 claim 索引；超过容量时返回 false（索引不保证可复用）。
func (c *Claims) Acquire() (uint64, bool) {
	idx := c.next.Add(1) - 1
	if idx >= uint64(c.limit) {
		return 0, false
	}
	return idx, true
}

// Release 将 claim 标记为已释放；越界或重复释放返回 false。
func (c *Claims) Release(claim uint64) bool {
	if claim >= uint64(c.limit) {
		return false
	}
	word := &c.words[claim/64]
	mask := uint64(1) << (claim % 64)
	for {
		old := word.Load()
		if old&mask != 0 {
			return false
		}
		if word.CompareAndSwap(old, old|mask) {
			return true
		}
	}
}

// Capacity 返回 claim 容量。
func (c *Claims) Capacity() int { return c.limit }

// WordCount 返回位图 word 数（0 表示容量为 0）。
func (c *Claims) WordCount() int { return len(c.words) }
