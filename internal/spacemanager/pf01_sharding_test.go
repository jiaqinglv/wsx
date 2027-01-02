package spacemanager

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestPF01CheckMembersAndShardedPaths(t *testing.T) {
	var nilM *Manager
	if got := nilM.CheckMembers("s", []Member{{ClientID: 1, Token: 1}}); !reflect.DeepEqual(got, []bool{false}) {
		t.Fatalf("nil manager CheckMembers = %v, want [false]", got)
	}
	m := New()
	if got := m.CheckMembers(" ", []Member{{ClientID: 1, Token: 1}}); !reflect.DeepEqual(got, []bool{false}) {
		t.Fatalf("blank key CheckMembers = %v, want [false]", got)
	}
	if got := m.CheckMembers("s", nil); len(got) != 0 {
		t.Fatalf("empty CheckMembers len = %d, want 0", len(got))
	}
	if got := m.CheckMembers("missing", []Member{{ClientID: 1, Token: 1}}); !reflect.DeepEqual(got, []bool{false}) {
		t.Fatalf("missing space CheckMembers = %v, want [false]", got)
	}
	mustJoin(t, m, "s", 1, 5)
	mustJoin(t, m, "s", 2, 7)
	got := m.CheckMembers("s", []Member{
		{ClientID: 1, Token: 5},
		{ClientID: 1, Token: 6},
		{ClientID: 2, Token: 7},
		{ClientID: 3, Token: 9},
	})
	if !reflect.DeepEqual(got, []bool{true, false, true, false}) {
		t.Fatalf("CheckMembers = %v, want [true false true false]", got)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
}

func TestPF01ShardingCrossShardOperations(t *testing.T) {
	m := New()
	mustCreateSpace(t, m, "pf-root")
	keys := make([]string, 0, 64)
	seen := make(map[int]bool)
	for i := 0; len(keys) < 8; i++ {
		key := fmt.Sprintf("pf01-space-%d", i)
		idx := shardIndex(key)
		if !seen[idx] {
			seen[idx] = true
			keys = append(keys, key)
		}
	}
	for i, key := range keys {
		mustCreateSpace(t, m, key)
		mustJoin(t, m, key, int64(i+1), uint64(i+1))
		mustSetParent(t, m, key, "pf-root")
	}
	// 跨分片重命名、ReplaceClientSpaces、RemoveClient 与全分片快照保持一致。
	moved := keys[0] + "-renamed"
	if err := m.RenameSpace(keys[0], moved); err != nil {
		t.Fatalf("RenameSpace cross shard = %v", err)
	}
	if !m.HasSpace(moved) || m.HasSpace(keys[0]) {
		t.Fatalf("rename did not move space visibility")
	}
	removed, err := m.ReplaceClientSpaces(1, []SpaceMembership{{SpaceKey: keys[1], Token: 11}, {SpaceKey: moved, Token: 1}})
	if err != nil {
		t.Fatalf("ReplaceClientSpaces = %v", err)
	}
	if removed != nil {
		t.Fatalf("ReplaceClientSpaces removed = %v, want nil", removed)
	}
	if got := m.RemoveClient(1); got != 2 {
		t.Fatalf("RemoveClient(1) = %d, want 2", got)
	}
	if err := m.DeleteSpace("pf-root"); err != nil {
		t.Fatalf("DeleteSpace root = %v", err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
	if got := m.SnapshotSpaces(); len(got) != len(keys) {
		t.Fatalf("SnapshotSpaces len = %d, want %d", len(got), len(keys))
	}
	if got := m.SnapshotState("ns"); got.Namespace != "ns" || len(got.Spaces) != len(keys) {
		t.Fatalf("SnapshotState = %+v", got)
	}
	if tombstones := m.SnapshotTombstones(); len(tombstones) != 1 || tombstones[0].SpaceKey != "pf-root" {
		t.Fatalf("SnapshotTombstones = %+v", tombstones)
	}
}

func TestPF01ShardingConcurrentReadWrite(t *testing.T) {
	m := New()
	for i := 0; i < 16; i++ {
		mustJoin(t, m, fmt.Sprintf("pf01-room-%d", i), int64(i+1), uint64(i+1))
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				key := fmt.Sprintf("pf01-room-%d", (w+i)%16)
				m.WalkSpaceMembers(key, func(int64, uint64) bool { return true })
				m.SnapshotSpace(key)
				_ = m.SpaceNames()
				_ = m.SnapshotSpaces()
				_ = m.MemberVersion(key)
				if err := m.Validate(); err != nil {
					t.Errorf("Validate = %v", err)
					return
				}
			}
		}(w)
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				id := int64(1000 + w*100 + i)
				key := fmt.Sprintf("pf01-room-%d", (w+i)%16)
				_ = m.Join(key, id, uint64(id))
				_, _ = m.Exit(key, id)
				_, _ = m.ReplaceMembers(key, []Member{{ClientID: id, Token: uint64(id + 1)}})
				_, _ = m.ReplaceMembers(key, nil)
				_ = m.RemoveClient(id)
				_ = m.DeleteSpace(fmt.Sprintf("pf01-transient-%d-%d", w, i))
			}
		}(w)
	}
	wg.Wait()
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate after concurrency = %v", err)
	}
}
