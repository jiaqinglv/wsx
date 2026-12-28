// Package router 提供并发安全的处理器注册表，供根包 BinaryRouter 复用。
package router

import "sync"

// Table 是带读写锁保护的 key -> handler 表；零值可用，但 nil *Table 安全无操作。
type Table[K comparable, V any] struct {
	mu    sync.RWMutex
	items map[K]V
}

// NewTable 创建已初始化底层 map 的 Table。
func NewTable[K comparable, V any]() *Table[K, V] {
	return &Table[K, V]{items: make(map[K]V)}
}

// Set 写入或覆盖 key 对应的值。
// Set 写入或覆盖指定 key 的处理函数。
func (t *Table[K, V]) Set(key K, value V) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.items == nil {
		t.items = make(map[K]V)
	}
	t.items[key] = value
	t.mu.Unlock()
}

// Del 删除 key。
// Del 删除指定 key 的处理函数。
func (t *Table[K, V]) Del(key K) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.items, key)
	t.mu.Unlock()
}

// Get 查询 key 对应的值。
// Get 查询指定 key 的处理函数。
func (t *Table[K, V]) Get(key K) (V, bool) {
	var zero V
	if t == nil {
		return zero, false
	}
	t.mu.RLock()
	value, ok := t.items[key]
	t.mu.RUnlock()
	return value, ok
}

// Len 返回条目数。
// Len 返回已注册处理函数数量。
func (t *Table[K, V]) Len() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.items)
	t.mu.RUnlock()
	return n
}

// Snapshot 返回浅拷贝快照；nil Table 或未初始化 map 返回 nil。
// Snapshot 返回处理函数表的浅拷贝快照。
func (t *Table[K, V]) Snapshot() map[K]V {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.items == nil {
		return nil
	}
	out := make(map[K]V, len(t.items))
	for k, v := range t.items {
		out[k] = v
	}
	return out
}
