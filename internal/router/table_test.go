package router

import (
	"testing"
)

func TestTable(t *testing.T) {
	var nilTable *Table[int, string]
	nilTable.Set(1, "a")
	nilTable.Del(1)
	if _, ok := nilTable.Get(1); ok || nilTable.Len() != 0 || nilTable.Snapshot() != nil {
		t.Fatal("nil table methods mismatch")
	}

	var zero Table[int, string]
	if zero.Len() != 0 || zero.Snapshot() != nil {
		t.Fatal("zero table should be empty with nil snapshot")
	}
	zero.Set(1, "a")
	zero.Set(2, "b")
	if v, ok := zero.Get(1); !ok || v != "a" || zero.Len() != 2 {
		t.Fatal("zero table set/get mismatch")
	}
	snap := zero.Snapshot()
	if len(snap) != 2 || snap[1] != "a" || snap[2] != "b" {
		t.Fatalf("snapshot=%v", snap)
	}
	snap[1] = "changed"
	if v, _ := zero.Get(1); v != "a" {
		t.Fatal("snapshot mutation affected table")
	}
	zero.Del(1)
	if _, ok := zero.Get(1); ok || zero.Len() != 1 {
		t.Fatal("del mismatch")
	}

	initTable := NewTable[int, string]()
	if initTable.Snapshot() == nil || initTable.Len() != 0 {
		t.Fatal("new table should have non-nil snapshot")
	}
	initTable.Set(3, "c")
	del := make(chan struct{})
	go func() {
		defer close(del)
		for i := 0; i < 100; i++ {
			initTable.Set(i, "v")
			_, _ = initTable.Get(i)
			_ = initTable.Len()
			_ = initTable.Snapshot()
			initTable.Del(i)
		}
	}()
	<-del
}
