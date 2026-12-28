package ws_test

import (
	"testing"

	"github.com/jiaqinglv/wsx"
)

func TestMapEntryExternalPackageUsage(t *testing.T) {
	m := ws.NewMap[int, string]()
	m.Set(1, "one")
	m.Set(2, "two")

	buf := make([]ws.MapEntry[int, string], 0, 4)
	snap := m.SnapshotInto(buf)
	if len(snap) != 2 || cap(snap) < 4 {
		t.Fatalf("external snapshot len=%d cap=%d", len(snap), cap(snap))
	}
	seen := make(map[int]string, len(snap))
	for _, entry := range snap {
		seen[entry.Key] = entry.Value
	}
	if seen[1] != "one" || seen[2] != "two" {
		t.Fatalf("external snapshot entries = %#v", seen)
	}

	called := 0
	var reuse []ws.MapEntry[int, string] = snap
	out := m.RangeInto(reuse, func(k int, v string) bool {
		called++
		if seen[k] != v {
			t.Errorf("RangeInto entry %d=%q, want %q", k, v, seen[k])
		}
		return called < 2
	})
	if len(out) != 2 || called != 2 {
		t.Fatalf("external RangeInto len=%d called=%d", len(out), called)
	}

	if !m.CompareAndDelete(1, "one") {
		t.Fatal("external CompareAndDelete matching should succeed")
	}
	if _, ok := m.Get(1); ok {
		t.Fatal("external CompareAndDelete did not delete key")
	}
	if m.CompareAndDelete(2, "other") {
		t.Fatal("external CompareAndDelete mismatch should fail")
	}
	if !m.CompareAndDelete(2, "two") {
		t.Fatal("external CompareAndDelete remaining entry should succeed")
	}
	var nilMap *ws.Map[int, string]
	if nilMap.CompareAndDelete(1, "one") {
		t.Fatal("external nil map CompareAndDelete should be false")
	}
	if nilMap.ShardCount() != 0 {
		t.Fatalf("external nil map ShardCount = %d, want 0", nilMap.ShardCount())
	}

	sharded := ws.NewShardedMap[int, string](8)
	if sharded.ShardCount() != 8 {
		t.Fatalf("external sharded ShardCount = %d, want 8", sharded.ShardCount())
	}
	sharded.Set(1, "one")
	if v, ok := sharded.Get(1); !ok || v != "one" {
		t.Fatalf("external sharded Get = %q,%v", v, ok)
	}
	if ws.NewShardedMap[int, string](0).ShardCount() != 1 {
		t.Fatal("external sharded normalization should fall back to single shard")
	}
}
