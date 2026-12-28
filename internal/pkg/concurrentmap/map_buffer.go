package concurrentmap

// MapBuffer 是可复用的 Map 快照/遍历缓冲区，用于 opt-in 减少高频 Range/Snapshot
// 场景的切片分配。它不持有 Map，也不含锁：单个 MapBuffer 同一时刻只能由一个
// goroutine 使用，不可并发共享；Map 本身仍保持并发安全。
//
// 零值 MapBuffer 可用（初始容量为 0，首次快照按需分配）。
type MapBuffer[K comparable, V any] struct {
	buf []MapEntry[K, V]
}

// NewMapBuffer 创建预分配指定容量的 MapBuffer。
// capacity < 0 时按 0 处理（不 panic）；capacity == 0 与零值等价。
func NewMapBuffer[K comparable, V any](capacity int) *MapBuffer[K, V] {
	b := &MapBuffer[K, V]{}
	if capacity > 0 {
		b.buf = make([]MapEntry[K, V], 0, capacity)
	}
	return b
}

// Snapshot 将 Map 当前键值快照写入内部复用缓冲区并返回。
//
// 返回切片是只读视图，直接别名内部缓冲区，仅在下一次对同一 MapBuffer 调用
// Snapshot/Range/Clear 之前有效；调用方不得修改其元素或长期持有。后续调用
// 可能覆盖同一底层数组，或扩容时先清理旧可见元素再分配新数组。
// 每个 MapEntry 为值拷贝，但 V 若含引用类型仍与 Map 中存储值共享底层对象。
//
// nil buffer 安全：不缓存结果，返回一次性的新快照切片。
// nil Map 返回空切片并清理缓冲区中的旧元素。
func (b *MapBuffer[K, V]) Snapshot(m *Map[K, V]) []MapEntry[K, V] {
	if b == nil {
		return m.SnapshotInto(nil)
	}
	b.buf = m.SnapshotInto(b.buf)
	return b.buf
}

// Range 使用内部复用缓冲区做一次性快照后遍历，语义与 Map.RangeInto 一致：
// fn 返回 false 时提前结束；fn 为 nil 时仅生成快照不遍历；回调在锁外执行，
// 允许在回调中再次访问或修改 Map。回调内不得重入同一 MapBuffer 的
// Snapshot/Range/Clear，否则会破坏当前遍历视图。
//
// 回调 panic 时 map 锁已释放且 panic 原样向上传播；内部缓冲区在调用回调前
// 已更新为本次快照，panic 后缓冲区保持可用但内容为本次快照（下一次
// Snapshot/Range/Clear 会清理/覆盖）。nil buffer 安全，退化为一次性快照。
func (b *MapBuffer[K, V]) Range(m *Map[K, V], fn func(K, V) bool) {
	if b == nil {
		m.RangeInto(nil, fn)
		return
	}
	items := m.SnapshotInto(b.buf)
	b.buf = items
	if fn == nil {
		return
	}
	for _, it := range items {
		if !fn(it.Key, it.Value) {
			break
		}
	}
}

// Clear 清理缓冲区全部底层容量中的条目引用并将可见长度归零，避免快照对象被
// 缓冲区长驻引用；容量保留以供后续复用。nil buffer 安全（no-op）。
// Clear 后此前由 Snapshot 返回的别名切片内容也被清零，不可再使用。
func (b *MapBuffer[K, V]) Clear() {
	if b == nil {
		return
	}
	clear(b.buf[:cap(b.buf)])
	b.buf = b.buf[:0]
}

// Len 返回当前可见快照条目数；nil buffer 返回 0。
func (b *MapBuffer[K, V]) Len() int {
	if b == nil {
		return 0
	}
	return len(b.buf)
}

// Cap 返回内部缓冲区容量；nil buffer 返回 0。
func (b *MapBuffer[K, V]) Cap() int {
	if b == nil {
		return 0
	}
	return cap(b.buf)
}
