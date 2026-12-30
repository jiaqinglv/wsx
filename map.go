// map.go 是公开并发集合 API 的适配层：类型与 NewMap 委托给 internal/pkg/concurrentmap。
// 包内保留 mapEntry 与 snapshotMapInto 兼容名称，避免调用方与既有测试源破坏。

package ws

import "github.com/jiaqinglv/wsx/internal/pkg/concurrentmap"

// Map 是并发安全的泛型 map；实现位于 internal/pkg/concurrentmap，根包保留公开 API 别名。
type Map[K comparable, V any] = concurrentmap.Map[K, V]

// MapEntry 是 Map 快照的键值条目。
type MapEntry[K comparable, V any] = concurrentmap.MapEntry[K, V]

// mapEntry 是 MapEntry 的包内兼容别名，供现有包内代码与测试源兼容使用。
type mapEntry[K comparable, V any] = concurrentmap.MapEntry[K, V]

// NewMap 创建一个空的并发安全 Map。
func NewMap[K comparable, V any]() *Map[K, V] {
	return concurrentmap.NewMap[K, V]()
}

// MapBuffer 是可复用的 Map 快照/遍历缓冲区，用于 opt-in 减少高频 Snapshot/Range
// 场景的切片分配；公开实现别名自 internal/pkg/concurrentmap。
//
// 生命周期与复用：MapBuffer 不持有 Map，也不含锁；单个 MapBuffer 同一时刻只能由
// 一个 goroutine 使用，不可并发共享（Map 本身仍并发安全）。零值可用，初始容量为 0，
// 首次快照按需分配；Clear 会清零全部底层容量中的条目引用并保留容量供后续复用。
//
// Snapshot 返回的切片直接别名内部缓冲区，是只读视图，仅在下一次对同一 MapBuffer
// 调用 Snapshot/Range/Clear 之前有效；调用方不得修改其元素或长期持有（Clear 后内容
// 也会被清零）。Range 回调内不得重入同一 MapBuffer 的 Snapshot/Range/Clear。
type MapBuffer[K comparable, V any] = concurrentmap.MapBuffer[K, V]

// NewMapBuffer 创建预分配指定容量的公开 MapBuffer；capacity < 0 按 0 处理，
// capacity == 0 与零值等价。文档与生命周期约束见 MapBuffer。
func NewMapBuffer[K comparable, V any](capacity int) *MapBuffer[K, V] {
	return concurrentmap.NewMapBuffer[K, V](capacity)
}

// NewShardedMap 创建一个 opt-in 分片并发安全 Map；shards <= 1 等价单分片，
// 其余向上取最近 2 的幂（最大 64）。实际分片数可通过 Map.ShardCount() 查询。
func NewShardedMap[K comparable, V any](shards int) *Map[K, V] {
	return concurrentmap.NewShardedMap[K, V](shards)
}

// snapshotMapInto 将 Map 当前条目经 convert 转换后写入 dst（复用容量），仅供包内使用。
func snapshotMapInto[K comparable, V any, T any](m *Map[K, V], dst []T, convert func(K, V) T) []T {
	return concurrentmap.SnapshotTransform(m, dst, convert)
}
