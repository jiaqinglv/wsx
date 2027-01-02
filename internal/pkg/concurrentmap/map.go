// Package concurrentmap 实现带读写锁的泛型并发安全 map。
// 根包通过类型/函数别名对外暴露为 ws.Map，内部保持方法语义与零值安全。
package concurrentmap

import (
	"fmt"
	"hash/maphash"
	"reflect"
	"sync"
	"sync/atomic"
)

const (
	maxShardCount = 64
	// DefaultShardCount 是 NewMap 默认创建的分片数（2 的幂）。
	DefaultShardCount = 16
)

// maxRangePoolCap 限制 Range 默认路径复用缓冲的容量上限；超限缓冲清理后
// 丢弃而非归还 sync.Pool，避免单个 Map 长期占用超大数组。
const maxRangePoolCap = 16384

// mapRangeBuf 包装 Range 复用的快照切片，避免把切片头装箱进 sync.Pool
// 产生额外堆分配；由所属 Map 的 sync.Pool 独占复用，不跨 Map/类型共享。
type mapRangeBuf[K comparable, V any] struct {
	items []MapEntry[K, V]
}

// Map 是带读写锁保护的泛型 map，保证并发读写安全且零值可用。
// 用于替代第三方无锁 hashmap 在高并发删除/扩容组合下的不一致行为，
// 同时保持 Insert/Set/Get/Del/Len/Range 的常用接口语义。
//
// NewMap 默认创建 DefaultShardCount 分片的 Map；零值 Map 走单分片路径
// （shards == nil）；NewShardedMap(<=1) 显式创建单分片 Map，>1 使用按 key 哈希
// 的独立分片锁，保持单 key 操作与全量快照语义一致。
// Map 含锁，不应复制。
type Map[K comparable, V any] struct {
	mu        sync.RWMutex
	m         map[K]V
	shards    []*mapShard[K, V]
	seed      maphash.Seed
	count     atomic.Int64
	rangePool sync.Pool
}

// mapShard 是分片 Map 的单个分片（独立读写锁与 map）。
type mapShard[K comparable, V any] struct {
	mu sync.RWMutex
	m  map[K]V
}

// MapEntry 是 Map 快照的键值条目；RangeInto/SnapshotInto 复用调用方切片以减少热路径分配。
type MapEntry[K comparable, V any] struct {
	// Key 键。
	Key K
	// Value 值。
	Value V
}

// NewMap 创建一个空的并发安全 Map（默认 DefaultShardCount 分片路径）。
func NewMap[K comparable, V any]() *Map[K, V] {
	return newShardedMap[K, V](DefaultShardCount)
}

// newSingleShardMap 创建单分片路径 Map（兼容零值布局，shards == nil）。
func newSingleShardMap[K comparable, V any]() *Map[K, V] {
	return &Map[K, V]{m: make(map[K]V)}
}

// normalizeShardCount 将分片数归一化为 [1, maxShardCount] 内 2 的幂：
// <=1 归一化为 1，>=maxShardCount 归一化为 maxShardCount，其余向上取最近 2 的幂。
func normalizeShardCount(shards int) int {
	if shards <= 1 {
		return 1
	}
	if shards >= maxShardCount {
		return maxShardCount
	}
	n := 1
	for n < shards {
		n <<= 1
	}
	return n
}

// NewShardedMap 创建一个 opt-in 分片 Map。
// shards <= 1 时等价于 NewMap；其余按 normalizeShardCount 归一化为 2 的幂（最大 64）。
func NewShardedMap[K comparable, V any](shards int) *Map[K, V] {
	count := normalizeShardCount(shards)
	if count == 1 {
		return newSingleShardMap[K, V]()
	}
	return newShardedMap[K, V](count)
}

// newShardedMap 创建指定分片数（>=2）的分片 Map。
func newShardedMap[K comparable, V any](count int) *Map[K, V] {
	m := &Map[K, V]{
		shards: make([]*mapShard[K, V], count),
		seed:   maphash.MakeSeed(),
	}
	for i := range m.shards {
		m.shards[i] = &mapShard[K, V]{m: make(map[K]V)}
	}
	return m
}

// ShardCount 返回实际分片数：nil 接收者返回 0；零值或 NewMap 返回 1；分片 Map 返回分片数。
func (m *Map[K, V]) ShardCount() int {
	if m == nil {
		return 0
	}
	if m.shards == nil {
		return 1
	}
	return len(m.shards)
}

// initLocked 在持锁状态下惰性初始化底层 map。
func (m *Map[K, V]) initLocked() {
	if m.m == nil {
		m.m = make(map[K]V)
	}
}

// shardFor 按 key 哈希选择目标分片；仅由 NewShardedMap 创建的分片 Map 调用。
func (m *Map[K, V]) shardFor(key K) *mapShard[K, V] {
	idx := maphash.Comparable(m.seed, key) & uint64(len(m.shards)-1)
	return m.shards[idx]
}

// withAllShardsRLocked 按分片索引升序获取全部分片读锁，执行 fn 后逆序释放。
// fn 执行期间禁止重入 Map 或获取其他锁（与 SnapshotTransform convert 约定一致），
// panic 时由 defer 保证释放全部读锁。
func (m *Map[K, V]) withAllShardsRLocked(fn func()) {
	for _, sh := range m.shards {
		sh.mu.RLock()
	}
	defer func() {
		for i := len(m.shards) - 1; i >= 0; i-- {
			m.shards[i].mu.RUnlock()
		}
	}()
	fn()
}

// Insert 在 key 不存在时插入并返回 true；已存在时返回 false。
func (m *Map[K, V]) Insert(key K, value V) bool {
	if m == nil {
		return false
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if _, exists := sh.m[key]; exists {
			return false
		}
		sh.m[key] = value
		m.count.Add(1)
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	if _, exists := m.m[key]; exists {
		return false
	}
	m.m[key] = value
	return true
}

// Set 写入或覆盖 key 对应的值。
func (m *Map[K, V]) Set(key K, value V) {
	if m == nil {
		return
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if _, exists := sh.m[key]; !exists {
			m.count.Add(1)
		}
		sh.m[key] = value
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	m.m[key] = value
}

// GetOrInsert 在 key 不存在时插入 value 并返回 (value, false)；
// 已存在时返回现有值并返回 (existing, true)。
func (m *Map[K, V]) GetOrInsert(key K, value V) (V, bool) {
	var zero V
	if m == nil {
		return zero, false
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if existing, ok := sh.m[key]; ok {
			return existing, true
		}
		sh.m[key] = value
		m.count.Add(1)
		return value, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	if existing, ok := m.m[key]; ok {
		return existing, true
	}
	m.m[key] = value
	return value, false
}

// String 返回当前 map 内容的字符串表示（快照后格式化，便于日志/调试）。
// 分片 Map 在全部读锁内合并为单个 map，解锁后格式化，保证输出格式与排序一致。
func (m *Map[K, V]) String() string {
	if m == nil {
		return "{}"
	}
	if m.shards != nil {
		var snapshot map[K]V
		m.withAllShardsRLocked(func() {
			snapshot = make(map[K]V, int(m.count.Load()))
			for _, sh := range m.shards {
				for k, v := range sh.m {
					snapshot[k] = v
				}
			}
		})
		return fmt.Sprint(snapshot)
	}
	m.mu.RLock()
	snapshot := make(map[K]V, len(m.m))
	for k, v := range m.m {
		snapshot[k] = v
	}
	m.mu.RUnlock()
	return fmt.Sprint(snapshot)
}

// Get 获取 key 对应的值。
func (m *Map[K, V]) Get(key K) (V, bool) {
	var zero V
	if m == nil {
		return zero, false
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.RLock()
		defer sh.mu.RUnlock()
		value, ok := sh.m[key]
		return value, ok
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	value, ok := m.m[key]
	return value, ok
}

// Del 删除 key，返回是否删除成功。
func (m *Map[K, V]) Del(key K) bool {
	if m == nil {
		return false
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if _, exists := sh.m[key]; !exists {
			return false
		}
		delete(sh.m, key)
		m.count.Add(-1)
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.m[key]; !exists {
		return false
	}
	delete(m.m, key)
	return true
}

// sameMapValue 判断两个动态值类型相同、可比较且值相等。
// nil 接口值彼此相等；动态类型不同或不可比较（slice/map/func 等）返回 false，不触发 panic。
// 结构体含 interface 字段且动态值不可比较时顶层 Comparable 仍可能为 true，比较会 panic，
// 因此用 recover 将这类情况安全归一为不相等。
func sameMapValue[V any](existing, expected V) (equal bool) {
	a, b := any(existing), any(expected)
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	defer func() {
		if recover() != nil {
			equal = false
		}
	}()
	return a == b
}

// CompareAndDelete 仅在 key 存在且存储值与 expected 动态类型相同、可比较且值相等时删除该 key。
// 不存在、类型不同、不可比较或值不相等时返回 false；不调用任何回调，仅持有目标分片锁。
func (m *Map[K, V]) CompareAndDelete(key K, expected V) bool {
	if m == nil {
		return false
	}
	if m.shards != nil {
		sh := m.shardFor(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		value, exists := sh.m[key]
		if !exists || !sameMapValue(value, expected) {
			return false
		}
		delete(sh.m, key)
		m.count.Add(-1)
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, exists := m.m[key]
	if !exists || !sameMapValue(value, expected) {
		return false
	}
	delete(m.m, key)
	return true
}

// Len 返回元素数量。分片路径返回计数维护的并发观测值，
// 保证最终与实际条目数一致，但不承诺与随后 Get/Snapshot 属于同一时点。
func (m *Map[K, V]) Len() int {
	if m == nil {
		return 0
	}
	if m.shards != nil {
		return int(m.count.Load())
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.m)
}

// Range 按快照遍历所有元素；fn 返回 false 时提前结束。
// 回调在锁外执行，允许在回调中再次访问或修改该 Map。
// 默认路径通过所属 Map 的 sync.Pool 复用有界快照缓冲以减少临时分配；
// 每次调用仍生成独立快照，语义与原先按需分配一致。回调 panic 时锁已释放、
// panic 原样向上传播，缓冲不再归还而交由 GC 回收。
func (m *Map[K, V]) Range(fn func(K, V) bool) {
	if m == nil || fn == nil {
		return
	}
	var rb *mapRangeBuf[K, V]
	if v := m.rangePool.Get(); v != nil {
		rb = v.(*mapRangeBuf[K, V])
	} else {
		rb = &mapRangeBuf[K, V]{}
	}
	items := m.SnapshotInto(rb.items)
	for _, it := range items {
		if !fn(it.Key, it.Value) {
			break
		}
	}
	clear(items)
	if cap(items) <= maxRangePoolCap {
		rb.items = items[:0]
		m.rangePool.Put(rb)
	}
}

// SnapshotTransform 将 Map 当前条目经 convert 转换后写入 dst（复用容量）。
// 写入前清理 dst 旧 len 范围内的元素，避免缩容/复用残留旧引用；
// nil Map 同样清理旧元素后返回空切片。分片 Map 按升序获取全部分片读锁，
// 在全部持锁期间执行 convert 复制，再统一释放；convert 仅供包内纯 O(1) 转换使用，
// 不得重入 Map 或获取其他锁。
func SnapshotTransform[K comparable, V any, T any](m *Map[K, V], dst []T, convert func(K, V) T) []T {
	// 清理调用方旧可见元素不涉及 Map 状态，放在取锁前完成以缩短持锁时间。
	clear(dst)
	if m == nil {
		return dst[:0]
	}
	if m.shards != nil {
		dst = dst[:0]
		m.withAllShardsRLocked(func() {
			total := 0
			for _, sh := range m.shards {
				total += len(sh.m)
			}
			if dst == nil || cap(dst) < total {
				dst = make([]T, 0, total)
			}
			for _, sh := range m.shards {
				for k, v := range sh.m {
					dst = append(dst, convert(k, v))
				}
			}
		})
		return dst
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	dst = dst[:0]
	if dst == nil || cap(dst) < len(m.m) {
		dst = make([]T, 0, len(m.m))
	}
	for k, v := range m.m {
		dst = append(dst, convert(k, v))
	}
	return dst
}

// SnapshotInto 将当前键值快照写入 buf 并返回（复用其容量），在锁内完成复制后返回；
// 返回切片可在锁外安全读取，调用方仍可正常访问或修改 Map。nil Map 返回空切片。
// 为清理旧引用，调用方下次复用时应原样传回上次返回的切片（不要截断或改变 len）；
// 实现只清理 buf 当前可见 len 范围内的旧元素，不会对整个 cap 做 O(cap) 清理。
func (m *Map[K, V]) SnapshotInto(buf []MapEntry[K, V]) []MapEntry[K, V] {
	// 清理旧可见元素与 Map 状态无关，放在取锁前完成以减少持锁时间。
	clear(buf)
	if m == nil {
		return buf[:0]
	}
	if m.shards != nil {
		buf = buf[:0]
		m.withAllShardsRLocked(func() {
			total := 0
			for _, sh := range m.shards {
				total += len(sh.m)
			}
			if buf == nil || cap(buf) < total {
				buf = make([]MapEntry[K, V], 0, total)
			}
			for _, sh := range m.shards {
				for k, v := range sh.m {
					buf = append(buf, MapEntry[K, V]{Key: k, Value: v})
				}
			}
		})
		return buf
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	buf = buf[:0]
	if buf == nil || cap(buf) < len(m.m) {
		buf = make([]MapEntry[K, V], 0, len(m.m))
	}
	for k, v := range m.m {
		buf = append(buf, MapEntry[K, V]{Key: k, Value: v})
	}
	return buf
}

// RangeInto 使用调用方复用切片做一次性快照后遍历；fn 返回 false 时提前结束。
// 与 Range 相同，回调在锁外执行，允许在回调中再次访问或修改该 Map。
// 返回的切片保留复用容量，调用方下次可原样保存并传回以复用；同样只清理可见 len 范围。
func (m *Map[K, V]) RangeInto(buf []MapEntry[K, V], fn func(K, V) bool) []MapEntry[K, V] {
	items := m.SnapshotInto(buf)
	if fn == nil {
		return items
	}
	for _, it := range items {
		if !fn(it.Key, it.Value) {
			break
		}
	}
	return items
}
