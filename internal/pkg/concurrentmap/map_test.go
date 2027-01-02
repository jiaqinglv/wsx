package concurrentmap

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"weak"
)

type mapTestValue struct{ ID int }

func TestMapOperations(t *testing.T) {
	var nilMap *Map[int, string]
	if nilMap.Insert(1, "a") || nilMap.Len() != 0 {
		t.Fatal("nil map insert/len failed")
	}
	nilMap.Set(1, "a")
	if v, ok := nilMap.Get(1); v != "" || ok {
		t.Fatal("nil map get should fail")
	}
	if nilMap.Del(1) {
		t.Fatal("nil map del should be false")
	}
	nilMap.Range(func(int, string) bool { return true })

	// 零值 Map 可用。
	var zero Map[int, string]
	if zero.Len() != 0 {
		t.Fatal("zero map len should be 0")
	}
	zero.Set(1, "a")
	zero.Range(nil)
	if v, ok := zero.Get(1); !ok || v != "a" {
		t.Fatalf("zero map get = %q,%v", v, ok)
	}
	zero.Range(func(k int, _ string) bool {
		zero.Del(k)
		return true
	})
	if zero.Get(1); zero.Len() != 0 {
		t.Fatal("range delete should work")
	}
}

func TestMapInsertSetDelRange(t *testing.T) {
	m := NewMap[int, string]()
	if !m.Insert(1, "one") {
		t.Fatal("insert new failed")
	}
	if m.Insert(1, "dup") {
		t.Fatal("insert duplicate should fail")
	}
	m.Set(1, "updated")
	if v, ok := m.Get(1); !ok || v != "updated" {
		t.Fatalf("get updated = %q,%v", v, ok)
	}
	m.Set(2, "two")
	m.Set(3, "three")
	count := 0
	m.Range(func(int, string) bool {
		count++
		return count < 2
	})
	if count != 2 {
		t.Fatalf("range early stop count = %d", count)
	}
	if !m.Del(1) {
		t.Fatal("del existing should succeed")
	}
	if m.Del(1) {
		t.Fatal("del missing should fail")
	}
	if _, ok := m.Get(1); ok {
		t.Fatal("deleted key still present")
	}
	if m.Len() != 2 {
		t.Fatalf("len = %d", m.Len())
	}
}

func TestMapGetOrInsertAndString(t *testing.T) {
	var nilMap *Map[int, string]
	if v, loaded := nilMap.GetOrInsert(1, "a"); v != "" || loaded {
		t.Fatalf("nil GetOrInsert = %q,%v", v, loaded)
	}
	if got := nilMap.String(); got != "{}" {
		t.Fatalf("nil String = %q", got)
	}

	m := NewMap[int, string]()
	if v, loaded := m.GetOrInsert(1, "first"); v != "first" || loaded {
		t.Fatalf("new GetOrInsert = %q,%v", v, loaded)
	}
	if v, loaded := m.GetOrInsert(1, "second"); v != "first" || !loaded {
		t.Fatalf("existing GetOrInsert = %q,%v", v, loaded)
	}
	if got := m.String(); got == "" || got == "{}" {
		t.Fatalf("String = %q", got)
	}

	// 零值 Map 同样支持 GetOrInsert。
	var zero Map[int, string]
	if v, loaded := zero.GetOrInsert(2, "z"); v != "z" || loaded {
		t.Fatalf("zero GetOrInsert = %q,%v", v, loaded)
	}
}

func TestMapSnapshotIntoAndRangeInto(t *testing.T) {
	var nilMap *Map[int, string]
	if got := nilMap.SnapshotInto(make([]MapEntry[int, string], 0, 4)); len(got) != 0 {
		t.Fatalf("nil SnapshotInto len = %d", len(got))
	}
	called := false
	if got := nilMap.RangeInto(nil, func(int, string) bool {
		called = true
		return true
	}); len(got) != 0 || called {
		t.Fatalf("nil RangeInto len=%d called=%v", len(got), called)
	}

	m := NewMap[int, string]()
	m.Set(1, "a")
	m.Set(2, "b")
	m.Set(3, "c")

	snap := m.SnapshotInto(make([]MapEntry[int, string], 0, 8))
	if len(snap) != 3 || cap(snap) < 8 {
		t.Fatalf("SnapshotInto len=%d cap=%d", len(snap), cap(snap))
	}
	// 复用足够容量的切片不应重新分配底层数组。
	reused := m.SnapshotInto(snap)
	if len(reused) != 3 || &reused[0] != &snap[0] {
		t.Fatalf("SnapshotInto did not reuse buffer: len=%d", len(reused))
	}

	// fn 为 nil 时仅返回快照，不执行遍历。
	got := m.RangeInto(reused, nil)
	if len(got) != 3 {
		t.Fatalf("RangeInto nil fn len = %d", len(got))
	}
	// fn 返回 false 提前结束。
	count := 0
	m.RangeInto(got, func(int, string) bool {
		count++
		return false
	})
	if count != 1 {
		t.Fatalf("RangeInto early stop count = %d, want 1", count)
	}
	// 回调在锁外执行，允许修改 Map。
	deleted := 0
	m.RangeInto(got, func(k int, _ string) bool {
		if m.Del(k) {
			deleted++
		}
		return true
	})
	if deleted != 3 || m.Len() != 0 {
		t.Fatalf("RangeInto mutation deleted=%d len=%d", deleted, m.Len())
	}
}

func TestMapConcurrentReadWrite(t *testing.T) {
	m := NewMap[int, int]()
	const workers = 8
	const perWorker = 200
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				key := base*perWorker + j
				// 新 key 并发插入走 GetOrInsert loaded=false 路径。
				if v, loaded := m.GetOrInsert(key, key); v != key || loaded {
					t.Errorf("GetOrInsert new(%d) = %d,%v, want %d,false", key, v, loaded, key)
				}
				if m.Insert(key, key) {
					t.Errorf("Insert existing(%d) = true, want false", key)
				}
				if v, loaded := m.GetOrInsert(key, key); v != key || !loaded {
					t.Errorf("GetOrInsert existing(%d) = %d,%v, want %d,true", key, v, loaded, key)
				}
				if v, ok := m.Get(key); !ok || v != key {
					t.Errorf("Get(%d) = %d,%v, want %d,true", key, v, ok, key)
				}
				// 每个 goroutine 最多持有一个未删除的 key，Len 必须落在 [1, workers]。
				if got := m.Len(); got < 1 || got > workers {
					t.Errorf("Len() = %d, want in [1,%d] while key %d live", got, workers, key)
				}
				if got := m.String(); !strings.HasPrefix(got, "map[") || !strings.HasSuffix(got, "]") || !strings.Contains(got, fmt.Sprintf("%d:%d", key, key)) {
					t.Errorf("String() = %q, want map[...] containing %d:%d", got, key, key)
				}
				if !m.Del(key) {
					t.Errorf("Del(%d) = false, want true", key)
				}
			}
		}(i)
	}
	wg.Wait()
	if got := m.Len(); got != 0 {
		t.Fatalf("len after concurrent read/write = %d, want 0", got)
	}

	// 多个 goroutine 竞争同一批新 key：每个 key 恰好一次 loaded=false，其余为 loaded=true。
	const sharedKeys = 32
	var fresh atomic.Int64
	var raceWG sync.WaitGroup
	for i := 0; i < workers; i++ {
		raceWG.Add(1)
		go func() {
			defer raceWG.Done()
			for k := 0; k < sharedKeys; k++ {
				key := 100000 + k
				v, loaded := m.GetOrInsert(key, key)
				if v != key {
					t.Errorf("GetOrInsert shared(%d) = %d, want %d", key, v, key)
				}
				if !loaded {
					fresh.Add(1)
				}
			}
		}()
	}
	raceWG.Wait()
	if got := fresh.Load(); got != sharedKeys {
		t.Fatalf("concurrent fresh GetOrInsert count = %d, want %d", got, sharedKeys)
	}
	if got := m.Len(); got != sharedKeys {
		t.Fatalf("len after concurrent inserts = %d, want %d", got, sharedKeys)
	}
}

func TestMapSnapshotClearsOldReferencesAndNilMap(t *testing.T) {
	c1 := &mapTestValue{ID: 1}
	c2 := &mapTestValue{ID: 2}
	c3 := &mapTestValue{ID: 3}
	m := NewMap[int, *mapTestValue]()
	m.Set(1, c1)
	m.Set(2, c2)
	m.Set(3, c3)

	buf := m.SnapshotInto(make([]MapEntry[int, *mapTestValue], 0, 8))
	if len(buf) != 3 {
		t.Fatalf("snapshot len = %d, want 3", len(buf))
	}
	full := buf[:cap(buf)]

	// 缩容复用时，旧 len 范围内的尾部条目必须清零，不能残留旧 *mapTestValue 引用。
	m.Del(2)
	m.Del(3)
	shrunk := m.SnapshotInto(buf)
	if len(shrunk) != 1 || shrunk[0].Key != 1 || shrunk[0].Value != c1 {
		t.Fatalf("shrunk snapshot = %#v", shrunk)
	}
	if &shrunk[0] != &buf[0] {
		t.Fatal("SnapshotInto should reuse caller buffer")
	}
	for i := 1; i < len(full); i++ {
		if full[i].Key != 0 || full[i].Value != nil {
			t.Fatalf("stale entry at index %d after shrink: %#v", i, full[i])
		}
	}

	// nil Map 复用非空切片也必须清理旧元素并返回空切片。
	var nilMap *Map[int, *mapTestValue]
	stale := []MapEntry[int, *mapTestValue]{
		{Key: 7, Value: c1},
		{Key: 8, Value: c2},
	}
	got := nilMap.SnapshotInto(stale)
	if len(got) != 0 {
		t.Fatalf("nil map snapshot len = %d", len(got))
	}
	for i := range stale {
		if stale[i].Key != 0 || stale[i].Value != nil {
			t.Fatalf("nil map snapshot retained stale entry %d: %#v", i, stale[i])
		}
	}

	// 零值 Map 也支持快照与复用清理。
	var zero Map[int, string]
	if got := zero.SnapshotInto(nil); got == nil || len(got) != 0 {
		t.Fatalf("zero map snapshot = %#v, want non-nil empty", got)
	}
	zeroStale := []MapEntry[int, string]{{Key: 1, Value: "old"}}
	if got := zero.SnapshotInto(zeroStale); len(got) != 0 || zeroStale[0].Key != 0 || zeroStale[0].Value != "" {
		t.Fatalf("zero map reuse = %#v / %#v", got, zeroStale)
	}
}

func TestMapCompareAndDelete(t *testing.T) {
	var nilMap *Map[int, int]
	if nilMap.CompareAndDelete(1, 1) {
		t.Fatal("nil map CompareAndDelete should be false")
	}

	m := NewMap[int, int]()
	m.Set(1, 10)
	if m.CompareAndDelete(2, 10) {
		t.Fatal("missing key CompareAndDelete should be false")
	}
	if m.CompareAndDelete(1, 11) {
		t.Fatal("mismatch CompareAndDelete should be false")
	}
	if v, ok := m.Get(1); !ok || v != 10 {
		t.Fatalf("failed CompareAndDelete changed value = %d,%v", v, ok)
	}
	if !m.CompareAndDelete(1, 10) {
		t.Fatal("matching CompareAndDelete should return true")
	}
	if _, ok := m.Get(1); ok {
		t.Fatal("matching CompareAndDelete did not delete key")
	}
	if m.CompareAndDelete(1, 10) {
		t.Fatal("repeated CompareAndDelete should be false")
	}

	var zero Map[int, int]
	if zero.CompareAndDelete(1, 0) {
		t.Fatal("zero map missing CompareAndDelete should be false")
	}
	zero.Set(5, 0)
	if !zero.CompareAndDelete(5, 0) || zero.Len() != 0 {
		t.Fatal("zero map zero value CompareAndDelete should succeed")
	}

	// nil 指针 expected 能匹配存储的 nil 指针。
	clients := NewMap[int, *mapTestValue]()
	clients.Set(1, nil)
	if clients.CompareAndDelete(1, &mapTestValue{ID: 2}) {
		t.Fatal("nil stored value should not match non-nil pointer expected")
	}
	if !clients.CompareAndDelete(1, nil) {
		t.Fatal("nil pointer expected should match stored nil")
	}
	if _, ok := clients.Get(1); ok {
		t.Fatal("nil pointer CompareAndDelete did not delete key")
	}

	// 指针按身份比较，同一地址才匹配。
	c1 := &mapTestValue{ID: 1}
	c2 := &mapTestValue{ID: 1}
	pm := NewMap[int, *mapTestValue]()
	pm.Set(1, c1)
	if pm.CompareAndDelete(1, c2) {
		t.Fatal("different pointer identity should not match")
	}
	if _, ok := pm.Get(1); !ok {
		t.Fatal("failed pointer CompareAndDelete should keep key")
	}
	if !pm.CompareAndDelete(1, c1) {
		t.Fatal("same pointer identity should match")
	}
	if _, ok := pm.Get(1); ok {
		t.Fatal("pointer CompareAndDelete did not delete key")
	}

	// any 值：动态类型不同或不可比较值应返回 false 且不 panic。
	am := NewMap[int, any]()
	am.Set(1, int(42))
	if am.CompareAndDelete(1, "42") || am.CompareAndDelete(1, int64(42)) {
		t.Fatal("different dynamic types should not match")
	}
	am.Set(2, []int{1, 2})
	if am.CompareAndDelete(2, []int{1, 2}) {
		t.Fatal("incomparable slice should not match")
	}
	if _, ok := am.Get(2); !ok {
		t.Fatal("incomparable slice CompareAndDelete should keep key")
	}
	am.Set(3, map[string]int{"a": 1})
	if am.CompareAndDelete(3, map[string]int{"a": 1}) {
		t.Fatal("incomparable map should not match")
	}
	am.Set(4, func() {})
	if am.CompareAndDelete(4, func() {}) {
		t.Fatal("incomparable func should not match")
	}
	am.Set(5, nil)
	if am.CompareAndDelete(5, 1) {
		t.Fatal("nil stored value should not match non-nil expected")
	}
	am.Set(6, 1)
	if am.CompareAndDelete(6, nil) {
		t.Fatal("non-nil stored value should not match nil expected")
	}
	if !am.CompareAndDelete(5, nil) {
		t.Fatal("nil stored value should match nil expected")
	}
	am.Set(7, "x")
	if !am.CompareAndDelete(7, "x") {
		t.Fatal("equal comparable dynamic value should match")
	}
}

func TestMapCompareAndDeleteConcurrent(t *testing.T) {
	m := NewMap[int, int]()
	const keys = 16
	for i := 0; i < keys; i++ {
		m.Set(i, i)
	}

	// 同一批 key 上的并发 CompareAndDelete：每个 key 仅首个匹配调用成功返回 true，
	// 不匹配期望值的调用必须恒返回 false。
	var successes [keys]atomic.Int32
	var mismatchSuccess atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for k := 0; k < keys; k++ {
				if m.CompareAndDelete(k, k+1) {
					mismatchSuccess.Add(1)
				}
				if m.CompareAndDelete(k, k) {
					successes[k].Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := mismatchSuccess.Load(); got != 0 {
		t.Fatalf("mismatched CompareAndDelete succeeded %d times, want 0", got)
	}
	for k := 0; k < keys; k++ {
		if got := successes[k].Load(); got != 1 {
			t.Fatalf("key %d CompareAndDelete success count = %d, want 1", k, got)
		}
	}
	if got := m.Len(); got != 0 {
		t.Fatalf("len after per-key race = %d, want 0", got)
	}

	// 混合 Set/CompareAndDelete/Get 并发压力：保留返回值统计，并持续校验值域合法。
	const rounds = 200
	var mixedSuccess atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				k := (base + j) % keys
				v := (k + j) % 3
				m.Set(k, v)
				if m.CompareAndDelete(k, v) {
					mixedSuccess.Add(1)
				}
				if m.CompareAndDelete(k, v+1) {
					mixedSuccess.Add(1)
				}
				got, ok := m.Get(k)
				if ok && (got < 0 || got > 2) {
					t.Errorf("Get(%d) returned out-of-range value %d", k, got)
				}
			}
		}(g)
	}
	wg.Wait()
	if got := mixedSuccess.Load(); got > 8*rounds*2 {
		t.Fatalf("successful CompareAndDelete count = %d exceeds attempts %d", got, 8*rounds*2)
	}

	// 并发结束后状态必须自洽：容器内值域合法、无重复键、Len 与快照一致，
	// 且对快照中每个条目按当前值 CompareAndDelete 必须成功并最终清空。
	snap := m.SnapshotInto(nil)
	if got := m.Len(); got != len(snap) {
		t.Fatalf("len after concurrent CompareAndDelete = %d, snapshot len = %d", got, len(snap))
	}
	seen := make(map[int]struct{}, len(snap))
	for _, entry := range snap {
		if entry.Key < 0 || entry.Key >= keys {
			t.Fatalf("unexpected key %d in final snapshot", entry.Key)
		}
		if entry.Value < 0 || entry.Value > 2 {
			t.Fatalf("unexpected value %d for key %d in final snapshot", entry.Value, entry.Key)
		}
		if _, dup := seen[entry.Key]; dup {
			t.Fatalf("duplicate key %d in final snapshot", entry.Key)
		}
		seen[entry.Key] = struct{}{}
		if !m.CompareAndDelete(entry.Key, entry.Value) {
			t.Fatalf("final CompareAndDelete(%d, %d) = false, want true", entry.Key, entry.Value)
		}
	}
	if got := m.Len(); got != 0 {
		t.Fatalf("len after final CompareAndDelete = %d, want 0", got)
	}
}

func TestMapRangeIntoSnapshotConcurrentReentrant(t *testing.T) {
	m := NewMap[int, int]()
	for i := 0; i < 32; i++ {
		m.Set(i, i)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			var buf []MapEntry[int, int]
			for i := 0; i < 40; i++ {
				buf = m.RangeInto(buf, func(k, v int) bool {
					// 回调在锁外执行：允许读写 Map 与嵌套快照。
					m.Set(k, v+1)
					var nested []MapEntry[int, int]
					nested = m.RangeInto(nested, func(int, int) bool { return false })
					if len(nested) > 32 {
						t.Errorf("unexpected nested snapshot len = %d", len(nested))
					}
					m.Del((k + base) % 32)
					return true
				})
				if len(buf) > 32 {
					t.Errorf("snapshot len = %d, want <= 32", len(buf))
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestMapSnapshotOldReferenceGCReclaimable(t *testing.T) {
	type mapGCValue struct{ payload [512]byte }
	m := NewMap[int, *mapGCValue]()
	v := &mapGCValue{}
	w := weak.Make(v)
	m.Set(1, v)
	buf := m.SnapshotInto(make([]MapEntry[int, *mapGCValue], 0, 4))
	if len(buf) != 1 || buf[0].Value != v {
		t.Fatalf("snapshot = %#v", buf)
	}
	m.Del(1)
	// 复用同一 buf 快照空 Map，必须清除旧元素引用。
	buf = m.SnapshotInto(buf)
	if len(buf) != 0 {
		t.Fatalf("empty snapshot len = %d", len(buf))
	}
	v = nil
	for i := 0; i < 10 && w.Value() != nil; i++ {
		runtime.GC()
		runtime.Gosched()
	}
	if w.Value() != nil {
		t.Fatal("map snapshot buffer retained old value after reuse cleanup")
	}
	runtime.KeepAlive(buf)
}

func TestMapCompareAndDeleteNestedIncomparableNoPanic(t *testing.T) {
	type box struct{ Value any }
	m := NewMap[int, box]()
	m.Set(1, box{Value: []int{1, 2}})
	if m.CompareAndDelete(1, box{Value: []int{1, 2}}) {
		t.Fatal("nested incomparable slice should not compare equal")
	}
	if _, ok := m.Get(1); !ok {
		t.Fatal("failed nested incomparable CompareAndDelete removed key")
	}
	m.Set(2, box{Value: 7})
	if !m.CompareAndDelete(2, box{Value: 7}) {
		t.Fatal("comparable nested box should compare equal")
	}
	if _, ok := m.Get(2); ok {
		t.Fatal("matching nested box was not deleted")
	}
}

func TestMapRangeReuseClearsReferencesAndDropsOversizeBuffer(t *testing.T) {
	type rangeGCValue struct{ payload [512]byte }
	m := NewMap[int, *rangeGCValue]()
	v := &rangeGCValue{}
	w := weak.Make(v)
	m.Set(1, v)
	seen := 0
	m.Range(func(k int, val *rangeGCValue) bool {
		seen++
		if k != 1 || val != v {
			t.Errorf("unexpected range entry %d=%p", k, val)
		}
		return true
	})
	if seen != 1 {
		t.Fatalf("range seen = %d, want 1", seen)
	}
	m.Del(1)
	v = nil
	for i := 0; i < 10 && w.Value() != nil; i++ {
		runtime.GC()
		runtime.Gosched()
	}
	if w.Value() != nil {
		t.Fatal("Map.Range pooled buffer retained old value reference")
	}
	runtime.KeepAlive(m)

	// 超过单缓冲容量上限的遍历仍正确，且缓冲清理后丢弃、下次重新分配。
	big := NewMap[int, int]()
	for i := 0; i < maxRangePoolCap+1; i++ {
		big.Set(i, i)
	}
	for round := 0; round < 2; round++ {
		count := 0
		big.Range(func(k, val int) bool {
			if k != val {
				t.Errorf("big range entry %d=%d", k, val)
			}
			count++
			return true
		})
		if count != maxRangePoolCap+1 {
			t.Fatalf("big range round %d count = %d, want %d", round, count, maxRangePoolCap+1)
		}
	}
}

func TestMapRangePanicReentrantPanicAndConcurrent(t *testing.T) {
	m := NewMap[int, int]()
	for i := 0; i < 8; i++ {
		m.Set(i, i)
	}

	// 回调 panic 原样传播，锁已释放且 Map 仍可用。
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		calls := 0
		m.Range(func(int, int) bool {
			calls++
			if calls == 2 {
				panic("range-boom")
			}
			return true
		})
	}()
	if recovered != "range-boom" {
		t.Fatalf("recovered = %#v, want range-boom", recovered)
	}
	m.Set(100, 100)
	if v, ok := m.Get(100); !ok || v != 100 {
		t.Fatalf("map unusable after callback panic: %d,%v", v, ok)
	}

	// 提前结束语义。
	count := 0
	m.Range(func(int, int) bool {
		count++
		return false
	})
	if count != 1 {
		t.Fatalf("early stop count = %d, want 1", count)
	}

	// 回调在锁外执行：可删除当前项并重入 Range（嵌套使用独立缓冲）。
	seen, deleted, nestedRuns := 0, 0, 0
	m.Range(func(k int, _ int) bool {
		seen++
		if m.Del(k) {
			deleted++
		}
		nested := 0
		m.Range(func(int, int) bool {
			nested++
			return false
		})
		if nested > 1 {
			t.Errorf("nested early stop count = %d, want <= 1", nested)
		}
		if nested == 1 {
			nestedRuns++
		}
		return true
	})
	if seen != 9 || deleted != 9 || nestedRuns == 0 || m.Len() != 0 {
		t.Fatalf("reentrant range seen=%d deleted=%d nestedRuns=%d len=%d", seen, deleted, nestedRuns, m.Len())
	}

	// 并发读写下 Range 快照一致、无重复键且不 panic。
	const keys = 64
	cm := NewMap[int, int]()
	for i := 0; i < keys; i++ {
		cm.Set(i, i)
	}
	done := make(chan struct{})
	var readers sync.WaitGroup
	for g := 0; g < 4; g++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for iter := 0; iter < 200; iter++ {
				seen := make(map[int]struct{}, keys)
				cm.Range(func(k, v int) bool {
					if k != v {
						t.Errorf("inconsistent range entry %d=%d", k, v)
						return false
					}
					if _, dup := seen[k]; dup {
						t.Errorf("duplicate key %d in range snapshot", k)
						return false
					}
					seen[k] = struct{}{}
					return true
				})
				cm.Range(func(int, int) bool { return false })
			}
		}()
	}
	var writers sync.WaitGroup
	writers.Add(1)
	go func() {
		defer writers.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			for i := 0; i < keys; i++ {
				cm.Set(i, i)
				if i%3 == 0 {
					cm.Del(i)
				}
			}
		}
	}()
	readers.Wait()
	close(done)
	writers.Wait()
}
