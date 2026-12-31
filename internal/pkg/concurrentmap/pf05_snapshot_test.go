package concurrentmap

import (
	"sync"
	"testing"
)

// TestPF05ShardedSnapshotIntoConcurrentReuse 验证分片 Map 在并发写入下
// SnapshotInto 复用缓冲仍返回完整且不残留旧引用的快照。
func TestPF05ShardedSnapshotIntoConcurrentReuse(t *testing.T) {
	for _, m := range []*Map[int, *int]{
		NewMap[int, *int](),
		NewShardedMap[int, *int](16),
	} {
		const keys = 64
		vals := make([]int, keys)
		for i := 0; i < keys; i++ {
			vals[i] = i
			m.Set(i, &vals[i])
		}
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(seed int) {
				defer wg.Done()
				var buf []MapEntry[int, *int]
				for i := 0; i < 100; i++ {
					key := (seed + i) % keys
					if i%2 == 0 {
						m.Set(key, &vals[key])
					} else {
						m.Del(key)
					}
					buf = m.SnapshotInto(buf)
					for _, it := range buf {
						if it.Value == nil || *it.Value != it.Key {
							t.Errorf("corrupt snapshot entry: %+v", it)
							return
						}
					}
				}
			}(g)
		}
		wg.Wait()

		// 缩容复用应清理旧可见元素。
		var stale []MapEntry[int, *int]
		for i := 0; i < keys; i++ {
			m.Set(i, &vals[i])
		}
		stale = m.SnapshotInto(stale)
		for i := 0; i < keys; i++ {
			m.Del(i)
		}
		shrunk := m.SnapshotInto(stale)
		if len(shrunk) != 0 {
			t.Fatalf("shrunk snapshot len = %d, want 0", len(shrunk))
		}
		for i := range stale {
			if stale[i].Key != 0 || stale[i].Value != nil {
				t.Fatalf("stale entry retained at %d: %+v", i, stale[i])
			}
		}
	}
}
