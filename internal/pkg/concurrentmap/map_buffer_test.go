package concurrentmap

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"weak"
)

var mapBufferBenchSink int

func TestMapBufferZeroValueConstructorAndNilSafety(t *testing.T) {
	// 零值可用。
	var zero MapBuffer[int, string]
	if zero.Len() != 0 || zero.Cap() != 0 {
		t.Fatalf("zero buffer len=%d cap=%d", zero.Len(), zero.Cap())
	}
	m := NewMap[int, string]()
	m.Set(1, "one")
	if snap := zero.Snapshot(m); len(snap) != 1 || snap[0].Key != 1 || snap[0].Value != "one" {
		t.Fatalf("zero buffer snapshot = %#v", snap)
	}
	if zero.Len() != 1 || zero.Cap() < 1 {
		t.Fatalf("zero buffer after snapshot len=%d cap=%d", zero.Len(), zero.Cap())
	}
	zero.Clear()
	if zero.Len() != 0 || zero.Cap() < 1 {
		t.Fatalf("zero buffer after clear len=%d cap=%d", zero.Len(), zero.Cap())
	}

	// 构造函数：正容量预分配、零容量等价零值、负容量按 0 安全处理。
	b := NewMapBuffer[int, string](4)
	if b.Len() != 0 || b.Cap() != 4 {
		t.Fatalf("NewMapBuffer(4) len=%d cap=%d", b.Len(), b.Cap())
	}
	if got := NewMapBuffer[int, string](0); got.Len() != 0 || got.Cap() != 0 {
		t.Fatalf("NewMapBuffer(0) len=%d cap=%d", got.Len(), got.Cap())
	}
	if got := NewMapBuffer[int, string](-7); got.Len() != 0 || got.Cap() != 0 {
		t.Fatalf("NewMapBuffer(-7) len=%d cap=%d", got.Len(), got.Cap())
	}

	// 非空 buffer 对 nil Map：清理旧元素并返回空切片。
	stale := b.Snapshot(m)
	if len(stale) != 1 {
		t.Fatalf("stale snapshot len = %d", len(stale))
	}
	var nilMap *Map[int, string]
	if got := b.Snapshot(nilMap); len(got) != 0 {
		t.Fatalf("nil map snapshot len = %d", len(got))
	}
	if b.Len() != 0 {
		t.Fatalf("nil map snapshot buffer len = %d", b.Len())
	}
	if stale[0].Key != 0 || stale[0].Value != "" {
		t.Fatalf("nil map snapshot retained stale entry: %#v", stale[0])
	}
	called := false
	b.Range(nilMap, func(int, string) bool {
		called = true
		return true
	})
	if called || b.Len() != 0 {
		t.Fatalf("nil map range called=%v len=%d", called, b.Len())
	}

	// nil buffer 的所有方法均安全。
	var nilBuf *MapBuffer[int, string]
	if nilBuf.Len() != 0 || nilBuf.Cap() != 0 {
		t.Fatalf("nil buffer len=%d cap=%d", nilBuf.Len(), nilBuf.Cap())
	}
	nilBuf.Clear()
	if got := nilBuf.Snapshot(nilMap); len(got) != 0 {
		t.Fatalf("nil buffer nil map snapshot len = %d", len(got))
	}
	fresh := nilBuf.Snapshot(m)
	if len(fresh) != 1 || fresh[0].Key != 1 || fresh[0].Value != "one" {
		t.Fatalf("nil buffer snapshot = %#v", fresh)
	}
	seen := 0
	nilBuf.Range(m, func(k int, v string) bool {
		seen++
		if k != 1 || v != "one" {
			t.Fatalf("nil buffer range got %d=%q", k, v)
		}
		return true
	})
	if seen != 1 {
		t.Fatalf("nil buffer range seen = %d", seen)
	}
	nilBuf.Range(nilMap, nil)
}

func TestMapBufferSnapshotReuseShrinkAliasAndClear(t *testing.T) {
	m := NewMap[int, string]()
	m.Set(1, "a")
	m.Set(2, "b")
	m.Set(3, "c")
	m.Set(4, "d")

	b := NewMapBuffer[int, string](4)
	first := b.Snapshot(m)
	if len(first) != 4 || b.Len() != 4 || b.Cap() < 4 {
		t.Fatalf("first snapshot len=%d buffer len=%d cap=%d", len(first), b.Len(), b.Cap())
	}
	full := first[:cap(first)]

	// 缩容复用：复用底层数组，并清理旧可见长度范围内的残留条目。
	m.Del(3)
	m.Del(4)
	second := b.Snapshot(m)
	if len(second) != 2 || b.Len() != 2 {
		t.Fatalf("shrunk snapshot len=%d buffer len=%d", len(second), b.Len())
	}
	if &second[0] != &first[0] {
		t.Fatal("snapshot should reuse buffer backing array")
	}
	for i := 2; i < len(full); i++ {
		if full[i].Key != 0 || full[i].Value != "" {
			t.Fatalf("stale entry at index %d after shrink: %#v", i, full[i])
		}
	}

	// 返回切片是内部缓冲区别名：下一次 Snapshot 会覆盖旧视图。
	m.Set(1, "updated")
	third := b.Snapshot(m)
	if &third[0] != &first[0] {
		t.Fatal("snapshot should still reuse backing array")
	}
	// 快照顺序由并发 Map 内部迭代顺序决定，按 key 定位更新后的条目，避免依赖索引顺序。
	idx := -1
	for i, entry := range third {
		if entry.Key == 1 {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.Fatalf("updated key 1 not found in third snapshot: %#v", third)
	}
	if third[idx].Value != "updated" || first[idx].Value != "updated" {
		t.Fatalf("aliasing not observed: third=%q first=%q", third[idx].Value, first[idx].Value)
	}

	// Clear 清零全部底层容量（包括旧别名可见条目），保留容量。
	capBefore := b.Cap()
	b.Clear()
	if b.Len() != 0 || b.Cap() != capBefore {
		t.Fatalf("after clear len=%d cap=%d want cap=%d", b.Len(), b.Cap(), capBefore)
	}
	for i := 0; i < len(full); i++ {
		if full[i].Key != 0 || full[i].Value != "" {
			t.Fatalf("Clear retained entry at index %d: %#v", i, full[i])
		}
	}
	// Clear 后仍可继续复用。
	if got := b.Snapshot(m); len(got) != 2 || b.Len() != 2 {
		t.Fatalf("snapshot after clear len=%d buffer len=%d", len(got), b.Len())
	}
}

func TestMapBufferSnapshotExpansionClearsOldArray(t *testing.T) {
	m := NewMap[int, int]()
	m.Set(1, 10)
	m.Set(2, 20)
	b := NewMapBuffer[int, int](2)
	old := b.Snapshot(m)
	if len(old) != 2 || old[0].Value == 0 || old[1].Value == 0 {
		t.Fatalf("old snapshot = %#v", old)
	}

	for i := 3; i <= 6; i++ {
		m.Set(i, i*10)
	}
	grew := b.Snapshot(m)
	if len(grew) != 6 || len(grew) != b.Len() || b.Cap() < 6 {
		t.Fatalf("grown snapshot len=%d cap=%d", len(grew), b.Cap())
	}
	if &grew[0] == &old[0] {
		t.Fatal("expansion should allocate a new backing array")
	}
	for i := range old {
		if old[i].Key != 0 || old[i].Value != 0 {
			t.Fatalf("old backing array retained entry %d: %#v", i, old[i])
		}
	}
	gotValues := make(map[int]int, len(grew))
	for _, it := range grew {
		gotValues[it.Key] = it.Value
	}
	for i := 1; i <= 6; i++ {
		want := i * 10
		if gotValues[i] != want {
			t.Fatalf("grown entry %d = %d, want %d", i, gotValues[i], want)
		}
	}
}

func TestMapBufferClearReleasesReferences(t *testing.T) {
	type mapBufferGCValue struct{ payload [512]byte }
	m := NewMap[int, *mapBufferGCValue]()
	v := &mapBufferGCValue{}
	w := weak.Make(v)
	m.Set(1, v)

	b := NewMapBuffer[int, *mapBufferGCValue](4)
	snap := b.Snapshot(m)
	if len(snap) != 1 || snap[0].Value != v {
		t.Fatalf("snapshot = %#v", snap)
	}
	m.Del(1)
	b.Clear()
	if b.Len() != 0 || b.Cap() != 4 {
		t.Fatalf("after clear len=%d cap=%d", b.Len(), b.Cap())
	}
	if snap[0].Key != 0 || snap[0].Value != nil {
		t.Fatalf("clear did not zero aliased snapshot: %#v", snap[0])
	}
	v = nil
	snap = nil
	for i := 0; i < 10 && w.Value() != nil; i++ {
		runtime.GC()
		runtime.Gosched()
	}
	if w.Value() != nil {
		t.Fatal("MapBuffer retained value reference after Clear")
	}
	runtime.KeepAlive(b)
}

func TestMapBufferRangeSemanticsParity(t *testing.T) {
	m := NewMap[int, string]()
	m.Set(1, "a")
	m.Set(2, "b")
	m.Set(3, "c")

	b := NewMapBuffer[int, string](2)
	// fn 为 nil 时仅生成快照。
	b.Range(m, nil)
	if b.Len() != 3 {
		t.Fatalf("nil fn buffer len = %d", b.Len())
	}

	// 提前结束语义与 RangeInto 一致。
	count := 0
	b.Range(m, func(int, string) bool {
		count++
		return count < 2
	})
	if count != 2 {
		t.Fatalf("early stop count = %d, want 2", count)
	}
	count = 0
	b.Range(m, func(int, string) bool {
		count++
		return false
	})
	if count != 1 {
		t.Fatalf("immediate stop count = %d, want 1", count)
	}

	// 回调在锁外执行：允许修改 Map 与嵌套快照，且本次遍历使用固定快照。
	seen := 0
	b.Range(m, func(k int, v string) bool {
		seen++
		m.Set(k+100, v)
		if !m.Del(k) {
			t.Errorf("expected key %d present during range", k)
		}
		var nested []MapEntry[int, string]
		nested = m.RangeInto(nested, func(int, string) bool { return true })
		if len(nested) != 3 {
			t.Errorf("nested snapshot len = %d, want 3", len(nested))
		}
		return true
	})
	if seen != 3 || b.Len() != 3 || m.Len() != 3 {
		t.Fatalf("reentrant range seen=%d buffer len=%d map len=%d", seen, b.Len(), m.Len())
	}
	for _, k := range []int{1, 2, 3} {
		if _, ok := m.Get(k); ok {
			t.Fatalf("old key %d should be deleted", k)
		}
	}
	for _, k := range []int{101, 102, 103} {
		if _, ok := m.Get(k); !ok {
			t.Fatalf("new key %d should exist", k)
		}
	}

	// 复用 buffer 遍历空 Map 时清理旧快照。
	empty := NewMap[int, string]()
	b.Range(empty, func(int, string) bool {
		t.Fatal("callback should not run for empty map")
		return true
	})
	if b.Len() != 0 {
		t.Fatalf("empty map range buffer len = %d", b.Len())
	}
}

func TestMapBufferRangePanicPropagationAndRecovery(t *testing.T) {
	m := NewMap[int, int]()
	for i := 1; i <= 4; i++ {
		m.Set(i, i)
	}
	b := NewMapBuffer[int, int](4)

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		calls := 0
		b.Range(m, func(k, v int) bool {
			calls++
			if calls == 2 {
				panic("boom")
			}
			m.Set(k, v+100)
			return true
		})
	}()
	if recovered != "boom" {
		t.Fatalf("recovered = %#v, want boom", recovered)
	}
	// Map 锁未泄漏：仍可正常读写。
	m.Set(5, 5)
	if v, ok := m.Get(5); !ok || v != 5 {
		t.Fatalf("map unusable after callback panic: %d,%v", v, ok)
	}
	// panic 后缓冲区保持一致（本次遍历的固定快照，长度 4 且键唯一）。
	if b.Len() != 4 {
		t.Fatalf("buffer len after panic = %d, want 4", b.Len())
	}
	uniq := make(map[int]bool, b.Len())
	for _, it := range b.buf {
		if uniq[it.Key] {
			t.Fatalf("duplicate key %d in buffer after panic", it.Key)
		}
		uniq[it.Key] = true
	}
	// 后续调用仍可正常使用并清理。
	if got := b.Snapshot(m); len(got) != 5 {
		t.Fatalf("snapshot after panic len = %d, want 5", len(got))
	}
	b.Clear()
	if b.Len() != 0 {
		t.Fatalf("clear after panic len = %d", b.Len())
	}

	// nil buffer 的回调 panic 同样传播。
	var nilBuf *MapBuffer[int, int]
	recovered = nil
	func() {
		defer func() { recovered = recover() }()
		nilBuf.Range(m, func(int, int) bool { panic("nil-buffer-boom") })
	}()
	if recovered != "nil-buffer-boom" {
		t.Fatalf("nil buffer recovered = %#v", recovered)
	}
}

func TestMapBufferConcurrentMapMutation(t *testing.T) {
	const keys = 64
	m := NewMap[int, int]()
	for i := 0; i < keys; i++ {
		m.Set(i, i)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			for i := 0; i < keys; i++ {
				m.Set(i, i)
				if i%3 == 0 {
					m.Del(i)
				}
			}
		}
	}()

	b := NewMapBuffer[int, int](keys)
	var failure error
	for iter := 0; iter < 500 && failure == nil; iter++ {
		seen := make(map[int]struct{}, keys)
		b.Range(m, func(k, v int) bool {
			if k != v {
				failure = fmt.Errorf("inconsistent entry %d=%d", k, v)
				return false
			}
			if _, dup := seen[k]; dup {
				failure = fmt.Errorf("duplicate key %d in snapshot", k)
				return false
			}
			seen[k] = struct{}{}
			return true
		})
		if failure == nil && b.Len() > keys {
			failure = fmt.Errorf("buffer len %d exceeds keys %d", b.Len(), keys)
		}
		if failure == nil {
			snap := b.Snapshot(m)
			if len(snap) > keys {
				failure = fmt.Errorf("snapshot len %d exceeds keys %d", len(snap), keys)
			}
			for _, it := range snap {
				if it.Key != it.Value {
					failure = fmt.Errorf("inconsistent snap entry %d=%d", it.Key, it.Value)
					break
				}
			}
		}
	}
	close(done)
	wg.Wait()
	if failure != nil {
		t.Fatal(failure)
	}
}

func BenchmarkMapSnapshotCompare(b *testing.B) {
	for _, n := range []int{100, 1000} {
		m := NewMap[int, int]()
		for i := 0; i < n; i++ {
			m.Set(i, i)
		}
		b.Run(fmt.Sprintf("n=%d/Map.SnapshotInto(nil)", n), func(b *testing.B) {
			sink := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap := m.SnapshotInto(nil)
				sink += len(snap)
			}
			mapBufferBenchSink = sink
		})
		b.Run(fmt.Sprintf("n=%d/Map.SnapshotInto(reuse)", n), func(b *testing.B) {
			var buf []MapEntry[int, int]
			sink := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf = m.SnapshotInto(buf)
				sink += len(buf)
			}
			mapBufferBenchSink = sink
		})
		b.Run(fmt.Sprintf("n=%d/MapBuffer.Snapshot", n), func(b *testing.B) {
			buf := NewMapBuffer[int, int](n)
			sink := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap := buf.Snapshot(m)
				sink += len(snap)
			}
			mapBufferBenchSink = sink
		})
	}
}

func BenchmarkMapBufferRange(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		m := NewMap[int, int]()
		for i := 0; i < n; i++ {
			m.Set(i, i)
		}
		b.Run(fmt.Sprintf("n=%d/Map.Range", n), func(b *testing.B) {
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.Range(func(k, v int) bool {
					sink += k ^ v
					return true
				})
			}
			mapBufferBenchSink = sink
		})
		b.Run(fmt.Sprintf("n=%d/MapBuffer.Range", n), func(b *testing.B) {
			buf := NewMapBuffer[int, int](n)
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf.Range(m, func(k, v int) bool {
					sink += k ^ v
					return true
				})
			}
			mapBufferBenchSink = sink
		})
	}
}
