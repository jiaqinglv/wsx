package concurrentmap

import (
	"fmt"
	"sync"
	"testing"
)

type shardStructKey struct {
	A int
	B string
}

func TestShardedMapNormalizeAndShardCount(t *testing.T) {
	var nilMap *Map[int, int]
	if nilMap.ShardCount() != 0 {
		t.Fatalf("nil ShardCount = %d, want 0", nilMap.ShardCount())
	}
	var zero Map[int, int]
	if zero.ShardCount() != 1 {
		t.Fatalf("zero ShardCount = %d, want 1", zero.ShardCount())
	}
	if got := NewMap[int, int]().ShardCount(); got != DefaultShardCount {
		t.Fatalf("NewMap ShardCount = %d, want %d", got, DefaultShardCount)
	}
	if NewMap[int, int]().shards == nil {
		t.Fatal("NewMap should use sharded path by default")
	}

	cases := []struct {
		in   int
		want int
	}{
		{-10, 1}, {0, 1}, {1, 1}, {2, 2}, {3, 4}, {5, 8},
		{8, 8}, {33, 64}, {63, 64}, {64, 64}, {65, 64}, {1000, 64},
	}
	for _, tc := range cases {
		m := NewShardedMap[int, int](tc.in)
		if got := m.ShardCount(); got != tc.want {
			t.Fatalf("NewShardedMap(%d).ShardCount = %d, want %d", tc.in, got, tc.want)
		}
		if tc.want == 1 {
			if m.shards != nil {
				t.Fatalf("NewShardedMap(%d) should use single-shard path", tc.in)
			}
			m.Set(1, 2)
			if v, ok := m.Get(1); !ok || v != 2 {
				t.Fatalf("single normalized map Get = %d,%v", v, ok)
			}
		} else if m.shards == nil || len(m.shards) != tc.want {
			t.Fatalf("NewShardedMap(%d) shards len mismatch", tc.in)
		}
	}
}

func TestShardedMapOperations(t *testing.T) {
	m := NewShardedMap[int, string](8)

	// Insert/Set/Get/GetOrInsert/Del 返回值语义。
	if !m.Insert(1, "one") {
		t.Fatal("sharded Insert new failed")
	}
	if m.Insert(1, "dup") {
		t.Fatal("sharded Insert duplicate should fail")
	}
	m.Set(1, "updated")
	m.Set(2, "two")
	if m.Len() != 2 {
		t.Fatalf("sharded Len = %d, want 2", m.Len())
	}
	if v, ok := m.Get(1); !ok || v != "updated" {
		t.Fatalf("sharded Get = %q,%v", v, ok)
	}
	if v, ok := m.Get(99); ok || v != "" {
		t.Fatalf("sharded missing Get = %q,%v", v, ok)
	}
	if v, loaded := m.GetOrInsert(2, "new"); v != "two" || !loaded {
		t.Fatalf("sharded GetOrInsert existing = %q,%v", v, loaded)
	}
	if v, loaded := m.GetOrInsert(3, "three"); v != "three" || loaded {
		t.Fatalf("sharded GetOrInsert new = %q,%v", v, loaded)
	}
	if !m.Del(2) {
		t.Fatal("sharded Del existing failed")
	}
	if m.Del(2) {
		t.Fatal("sharded Del missing should fail")
	}
	if m.Len() != 2 {
		t.Fatalf("sharded Len after del = %d, want 2", m.Len())
	}

	// 多种可比较 key（string/struct/pointer/any）。
	sm := NewShardedMap[string, int](4)
	if !sm.Insert("k", 1) {
		t.Fatal("string key insert failed")
	}
	sm.Set("k", 2)
	if v, ok := sm.Get("k"); !ok || v != 2 {
		t.Fatalf("string key get = %d,%v", v, ok)
	}

	st := NewShardedMap[shardStructKey, int](4)
	k1 := shardStructKey{A: 1, B: "x"}
	k2 := shardStructKey{A: 2, B: "y"}
	st.Set(k1, 10)
	st.Set(k2, 20)
	if st.Len() != 2 {
		t.Fatalf("struct key len = %d", st.Len())
	}

	pm := NewShardedMap[*shardStructKey, int](4)
	pm.Set(&k1, 7)
	if v, ok := pm.Get(&k1); !ok || v != 7 {
		t.Fatalf("pointer key get = %d,%v", v, ok)
	}

	am := NewShardedMap[any, any](4)
	am.Set("a", 1)
	am.Set(shardStructKey{A: 3}, []int{1, 2})
	if v, ok := am.Get("a"); !ok || v != 1 {
		t.Fatalf("any key get = %v,%v", v, ok)
	}
}

func TestShardedMapCompareAndDelete(t *testing.T) {
	m := NewShardedMap[int, any](8)
	m.Set(1, 10)
	if m.CompareAndDelete(2, 10) {
		t.Fatal("sharded missing CompareAndDelete should fail")
	}
	if m.CompareAndDelete(1, 11) {
		t.Fatal("sharded mismatch CompareAndDelete should fail")
	}
	if m.Len() != 1 {
		t.Fatalf("failed CompareAndDelete changed len = %d", m.Len())
	}
	if !m.CompareAndDelete(1, 10) {
		t.Fatal("sharded matching CompareAndDelete failed")
	}
	if _, ok := m.Get(1); ok || m.Len() != 0 {
		t.Fatalf("CompareAndDelete did not delete / len=%d", m.Len())
	}
	// 不可比较值与 nil 语义复用 sameMapValue。
	m.Set(2, []int{1})
	if m.CompareAndDelete(2, []int{1}) {
		t.Fatal("sharded incomparable should not match")
	}
	m.Set(3, nil)
	if !m.CompareAndDelete(3, nil) {
		t.Fatal("sharded nil value should match")
	}
	if m.Len() != 1 {
		t.Fatalf("sharded len after cases = %d, want 1", m.Len())
	}
}

func TestShardedMapSnapshotAndString(t *testing.T) {
	m := NewShardedMap[int, string](16)
	for i := 0; i < 100; i++ {
		m.Set(i, fmt.Sprintf("v%d", i))
	}
	if m.Len() != 100 {
		t.Fatalf("len = %d, want 100", m.Len())
	}
	snap := m.SnapshotInto(nil)
	if len(snap) != 100 {
		t.Fatalf("snapshot len = %d, want 100", len(snap))
	}
	seen := make(map[int]string, len(snap))
	for _, e := range snap {
		if _, dup := seen[e.Key]; dup {
			t.Fatalf("duplicate key %d in snapshot", e.Key)
		}
		seen[e.Key] = e.Value
	}
	if len(seen) != 100 || seen[42] != "v42" {
		t.Fatalf("snapshot content mismatch len=%d", len(seen))
	}

	// 复用缓冲并清理旧 len 可见元素。
	stale := make([]MapEntry[int, string], 3, 128)
	for i := range stale {
		stale[i] = MapEntry[int, string]{Key: -1, Value: "old"}
	}
	m2 := NewShardedMap[int, string](4)
	m2.Set(1, "a")
	out := m2.SnapshotInto(stale)
	if len(out) != 1 || &out[0] != &stale[0] {
		t.Fatalf("sharded snapshot reuse len=%d", len(out))
	}
	for i := 1; i < 3; i++ {
		if stale[i].Key != 0 || stale[i].Value != "" {
			t.Fatalf("stale entry not cleared at %d: %#v", i, stale[i])
		}
	}
	// 空分片 Map 复用非空切片清理旧元素并返回非 nil 空切片。
	m3 := NewShardedMap[int, string](4)
	empty := m3.SnapshotInto(stale)
	if empty == nil || len(empty) != 0 || stale[0].Key != 0 {
		t.Fatalf("sharded empty snapshot = %#v / stale=%#v", empty, stale[0])
	}

	// RangeInto / Range 回调在锁外执行，允许重入修改与嵌套快照。
	m4 := NewShardedMap[int, int](8)
	for i := 0; i < 20; i++ {
		m4.Set(i, i)
	}
	var buf []MapEntry[int, int]
	buf = m4.RangeInto(buf, func(k, v int) bool {
		m4.Set(k, v+1)
		nested := m4.RangeInto(nil, func(int, int) bool { return false })
		if len(nested) != 20 {
			t.Errorf("nested snapshot len = %d", len(nested))
		}
		return k < 19
	})
	if len(buf) != 20 {
		t.Fatalf("RangeInto len = %d", len(buf))
	}
	if got := m4.RangeInto(buf, nil); len(got) != 20 {
		t.Fatalf("RangeInto nil fn len = %d", len(got))
	}
	called := 0
	m4.Range(func(k, _ int) bool {
		called++
		if called == 1 {
			m4.Del(k)
		}
		return true
	})
	if called != 20 {
		t.Fatalf("Range called = %d, want 20", called)
	}

	// String 与插入顺序无关，并与单分片等价内容格式一致。
	orderA := NewShardedMap[int, string](8)
	orderB := NewShardedMap[int, string](8)
	for i := 0; i < 10; i++ {
		orderA.Set(i, fmt.Sprintf("v%d", i))
	}
	for i := 9; i >= 0; i-- {
		orderB.Set(i, fmt.Sprintf("v%d", i))
	}
	if orderA.String() != orderB.String() {
		t.Fatalf("sharded String differs by insertion order:\n%s\n%s", orderA.String(), orderB.String())
	}
	single := NewMap[int, string]()
	for i := 0; i < 10; i++ {
		single.Set(i, fmt.Sprintf("v%d", i))
	}
	if orderA.String() != single.String() {
		t.Fatalf("sharded String differs from single map:\n%s\n%s", orderA.String(), single.String())
	}
	var nilMap *Map[int, string]
	if nilMap.String() != "{}" {
		t.Fatalf("nil sharded String = %q", nilMap.String())
	}
	if got := NewShardedMap[int, string](8).String(); got != "map[]" {
		t.Fatalf("empty sharded String = %q, want map[]", got)
	}
	if got := NewMap[int, string]().String(); got != "map[]" {
		t.Fatalf("empty single String = %q, want map[]", got)
	}
}

func TestShardedMapSnapshotTransformPanicReleasesLocks(t *testing.T) {
	m := NewShardedMap[int, int](4)
	m.Set(1, 1)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected convert panic")
			}
		}()
		_ = SnapshotTransform(m, []int(nil), func(_, _ int) int {
			panic("boom")
		})
	}()
	// panic 后所有分片锁必须已释放。
	if v, ok := m.Get(1); !ok || v != 1 {
		t.Fatalf("post-panic Get = %d,%v", v, ok)
	}
	if !m.Insert(2, 2) || m.Len() != 2 {
		t.Fatal("post-panic Insert failed")
	}
}

func TestShardedMapConcurrent(t *testing.T) {
	m := NewShardedMap[int, int](16)
	const keys = 128
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 300; j++ {
				k := (base*31 + j) % keys
				m.Set(k, j)
				m.GetOrInsert(k, j)
				_, _ = m.Get(k)
				_ = m.Len()
				_ = m.String()
				snapshot := m.SnapshotInto(nil)
				seen := make(map[int]struct{}, len(snapshot))
				for _, e := range snapshot {
					if _, dup := seen[e.Key]; dup {
						t.Errorf("duplicate key %d in concurrent snapshot", e.Key)
					}
					seen[e.Key] = struct{}{}
				}
				m.CompareAndDelete(k, j)
				if j%3 == 0 {
					m.Del(k)
				}
			}
		}(g)
	}
	wg.Wait()

	// 静默后 Len 与快照条数一致。
	snap := m.SnapshotInto(nil)
	if m.Len() != len(snap) {
		t.Fatalf("final Len = %d, snapshot = %d", m.Len(), len(snap))
	}
}
