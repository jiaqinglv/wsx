package ws_test

import (
	"testing"

	"github.com/jiaqinglv/wsx"
)

func TestPublicMapBufferExternalUsage(t *testing.T) {
	// 编译兼容：零值、构造函数与公开方法表达式均可从外部包使用。
	var zero ws.MapBuffer[int, string]
	if zero.Len() != 0 || zero.Cap() != 0 {
		t.Fatalf("zero buffer len=%d cap=%d", zero.Len(), zero.Cap())
	}
	var _ *ws.MapBuffer[int, string] = ws.NewMapBuffer[int, string](4)
	var snapshotFn func(*ws.MapBuffer[int, string], *ws.Map[int, string]) []ws.MapEntry[int, string] = (*ws.MapBuffer[int, string]).Snapshot
	var rangeFn func(*ws.MapBuffer[int, string], *ws.Map[int, string], func(int, string) bool) = (*ws.MapBuffer[int, string]).Range
	_ = snapshotFn
	_ = rangeFn

	m := ws.NewMap[int, string]()
	m.Set(1, "one")
	m.Set(2, "two")

	// 零值 Snapshot 可用。
	if got := zero.Snapshot(m); len(got) != 2 || zero.Len() != 2 || zero.Cap() < 2 {
		t.Fatalf("zero snapshot len=%d bufLen=%d cap=%d", len(got), zero.Len(), zero.Cap())
	}

	// 构造函数容量语义：负容量/零容量按 0 处理。
	b := ws.NewMapBuffer[int, string](4)
	if b.Len() != 0 || b.Cap() != 4 {
		t.Fatalf("NewMapBuffer(4) len=%d cap=%d", b.Len(), b.Cap())
	}
	if neg := ws.NewMapBuffer[int, string](-3); neg.Len() != 0 || neg.Cap() != 0 {
		t.Fatalf("NewMapBuffer(-3) len=%d cap=%d", neg.Len(), neg.Cap())
	}
	if z := ws.NewMapBuffer[int, string](0); z.Len() != 0 || z.Cap() != 0 {
		t.Fatalf("NewMapBuffer(0) len=%d cap=%d", z.Len(), z.Cap())
	}

	// 复用底层数组且与 Map 存储值互不别名。
	first := b.Snapshot(m)
	if len(first) != 2 || b.Len() != 2 {
		t.Fatalf("first snapshot len=%d bufLen=%d", len(first), b.Len())
	}
	firstKey := first[0].Key
	first[0].Value = "mutated-local"
	if v, _ := m.Get(firstKey); v == "mutated-local" {
		t.Fatalf("mutating snapshot alias changed map value for key %d", firstKey)
	}
	m.Set(1, "updated")
	m.Del(2)
	second := b.Snapshot(m)
	if len(second) != 1 || &second[0] != &first[0] {
		t.Fatal("snapshot should reuse buffer backing array")
	}
	if second[0].Value != "updated" {
		t.Fatalf("refreshed snapshot value = %q", second[0].Value)
	}

	// Range 复用缓冲、支持提前结束与 nil 回调。
	m.Set(2, "two")
	seen := 0
	b.Range(m, func(k int, v string) bool {
		seen++
		if want, ok := m.Get(k); !ok || v != want {
			t.Fatalf("range got %d=%q", k, v)
		}
		return false
	})
	if seen != 1 {
		t.Fatalf("range early stop seen=%d", seen)
	}
	b.Range(m, nil)

	// Clear 清理可见长度与别名内容并保留容量。
	b.Clear()
	if b.Len() != 0 || b.Cap() < 2 {
		t.Fatalf("after clear len=%d cap=%d", b.Len(), b.Cap())
	}
	if first[0].Key != 0 || first[0].Value != "" {
		t.Fatalf("clear retained stale entry: %#v", first[0])
	}

	// nil Map：Snapshot/Range 返回/遍历空且清理旧缓冲。
	m.Del(1)
	m.Del(2)
	m.Set(3, "three")
	if got := b.Snapshot(m); len(got) != 1 || b.Len() != 1 {
		t.Fatalf("pre-nil snapshot len=%d bufLen=%d", len(got), b.Len())
	}
	var nilMap *ws.Map[int, string]
	if got := b.Snapshot(nilMap); len(got) != 0 || b.Len() != 0 {
		t.Fatalf("nil map snapshot len=%d bufLen=%d", len(got), b.Len())
	}
	called := false
	b.Range(nilMap, func(int, string) bool {
		called = true
		return true
	})
	if called || b.Len() != 0 {
		t.Fatalf("nil map range called=%v len=%d", called, b.Len())
	}

	// nil *MapBuffer 所有方法均安全。
	var nilBuf *ws.MapBuffer[int, string]
	if nilBuf.Len() != 0 || nilBuf.Cap() != 0 {
		t.Fatalf("nil buffer len=%d cap=%d", nilBuf.Len(), nilBuf.Cap())
	}
	nilBuf.Clear()
	if got := nilBuf.Snapshot(nilMap); len(got) != 0 {
		t.Fatalf("nil buffer nil map snapshot len=%d", len(got))
	}
	if got := nilBuf.Snapshot(m); len(got) != 1 || got[0].Key != 3 || got[0].Value != "three" {
		t.Fatalf("nil buffer snapshot = %#v", got)
	}
	seen = 0
	nilBuf.Range(m, func(k int, v string) bool {
		seen++
		if k != 3 || v != "three" {
			t.Fatalf("nil buffer range got %d=%q", k, v)
		}
		return true
	})
	if seen != 1 {
		t.Fatalf("nil buffer range seen=%d", seen)
	}
	nilBuf.Range(nilMap, nil)
}
