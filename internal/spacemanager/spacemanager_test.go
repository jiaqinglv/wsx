package spacemanager

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func mustJoin(t *testing.T, m *Manager, spaceKey string, clientID int64, token uint64) {
	t.Helper()
	if err := m.Join(spaceKey, clientID, token); err != nil {
		t.Fatalf("Join(%q, %d, %d) error = %v", spaceKey, clientID, token, err)
	}
}

func mustSetParent(t *testing.T, m *Manager, child, parent string) {
	t.Helper()
	if err := m.SetParent(child, parent); err != nil {
		t.Fatalf("SetParent(%q, %q) error = %v", child, parent, err)
	}
}

func mustCreateSpace(t *testing.T, m *Manager, spaceKey string) {
	t.Helper()
	if err := m.CreateSpace(spaceKey); err != nil {
		t.Fatalf("CreateSpace(%q) error = %v", spaceKey, err)
	}
}

func testSetSpace(m *Manager, spaceKey string, members map[int64]uint64) {
	shard := m.shardFor(spaceKey)
	ensureShardLocked(shard)
	shard.spaces[spaceKey] = members
}

func testSetMemberSeq(m *Manager, spaceKey string, seq uint64) {
	shard := m.shardFor(spaceKey)
	ensureShardLocked(shard)
	shard.memberSeq[spaceKey] = seq
}

func testResetSpaces(m *Manager, spaces map[string]map[int64]uint64) {
	for i := range m.shards {
		m.shards[i].spaces = nil
		m.shards[i].memberSeq = nil
		m.shards[i].memberVersion = nil
	}
	for spaceKey, members := range spaces {
		testSetSpace(m, spaceKey, members)
	}
}

func checkInvariants(t *testing.T, m *Manager) {
	t.Helper()
	m.mu.RLock()
	m.rlockAllShards()
	defer m.runlockAllShards()
	defer m.mu.RUnlock()

	forward := 0
	for i := range m.shards {
		shard := &m.shards[i]
		for spaceKey, members := range shard.spaces {
			if members == nil {
				t.Fatalf("space %q has nil members map", spaceKey)
			}
			for clientID, token := range members {
				forward++
				reverse := m.clientSpaces[clientID]
				got, ok := reverse[spaceKey]
				if !ok || got != token {
					t.Fatalf("reverse mismatch for client %d space %q: got (%d,%v), want (%d,true)", clientID, spaceKey, got, ok, token)
				}
			}
		}
	}

	reverseCount := 0
	for clientID, spaces := range m.clientSpaces {
		if len(spaces) == 0 {
			t.Fatalf("client %d has empty reverse space map", clientID)
		}
		for spaceKey, token := range spaces {
			reverseCount++
			members := m.shardFor(spaceKey).spaces[spaceKey]
			got, ok := members[clientID]
			if !ok || got != token {
				t.Fatalf("forward mismatch for client %d space %q: got (%d,%v), want (%d,true)", clientID, spaceKey, got, ok, token)
			}
		}
	}
	if forward != reverseCount {
		t.Fatalf("member relation count mismatch: forward=%d reverse=%d", forward, reverseCount)
	}

	parentLinks := 0
	for child, parent := range m.parents {
		parentLinks++
		if !m.spaceKnownLocked(child) {
			t.Fatalf("parent link child %q is not a known space", child)
		}
		if !m.spaceKnownLocked(parent) {
			t.Fatalf("parent link parent %q is not a known space", parent)
		}
		kids := m.children[parent]
		if _, ok := kids[child]; !ok {
			t.Fatalf("parent link %q -> %q missing in children index", child, parent)
		}
	}

	childLinks := 0
	for parent, kids := range m.children {
		if len(kids) == 0 {
			t.Fatalf("parent %q has empty children set", parent)
		}
		if !m.spaceKnownLocked(parent) {
			t.Fatalf("children index parent %q is not a known space", parent)
		}
		for child := range kids {
			childLinks++
			got, ok := m.parents[child]
			if !ok || got != parent {
				t.Fatalf("children link %q -> %q mismatch: got (%q,%v)", child, parent, got, ok)
			}
		}
	}
	if parentLinks != childLinks {
		t.Fatalf("parent link count mismatch: parents=%d children=%d", parentLinks, childLinks)
	}
}

func TestNilManager(t *testing.T) {
	var m *Manager

	if err := m.CreateSpace("s"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("CreateSpace error = %v, want ErrNilManager", err)
	}
	if err := m.Join("s", 1, 1); !errors.Is(err, ErrNilManager) {
		t.Fatalf("Join error = %v, want ErrNilManager", err)
	}
	if ok, err := m.Exit("s", 1); ok || !errors.Is(err, ErrNilManager) {
		t.Fatalf("Exit = (%v,%v), want (false,ErrNilManager)", ok, err)
	}
	if m.RemoveMemberIfMatch("s", 1, 1) {
		t.Fatal("RemoveMemberIfMatch = true, want false")
	}
	if n := m.RemoveClient(1); n != 0 {
		t.Fatalf("RemoveClient = %d, want 0", n)
	}
	if err := m.DeleteSpace("s"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("DeleteSpace error = %v, want ErrNilManager", err)
	}
	if err := m.RenameSpace("a", "b"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("RenameSpace error = %v, want ErrNilManager", err)
	}
	if err := m.SetParent("a", "b"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("SetParent error = %v, want ErrNilManager", err)
	}
	if ok, err := m.ClearParent("a"); ok || !errors.Is(err, ErrNilManager) {
		t.Fatalf("ClearParent = (%v,%v), want (false,ErrNilManager)", ok, err)
	}
	if parent, ok := m.Parent("a"); ok || parent != "" {
		t.Fatalf("Parent = (%q,%v), want (\"\",false)", parent, ok)
	}
	if got := m.Children("a"); got != nil {
		t.Fatalf("Children = %#v, want nil", got)
	}
	if got := m.SnapshotParents(); got != nil {
		t.Fatalf("SnapshotParents = %#v, want nil", got)
	}
	if got := m.SnapshotMembers("a"); got != nil {
		t.Fatalf("SnapshotMembers = %#v, want nil", got)
	}
	if got := m.SpacesOf(1); got != nil {
		t.Fatalf("SpacesOf = %#v, want nil", got)
	}
	if m.HasSpace("a") {
		t.Fatal("HasSpace = true, want false")
	}
	if m.HasMember("a", 1) {
		t.Fatal("HasMember = true, want false")
	}
	if token, ok := m.MemberToken("a", 1); ok || token != 0 {
		t.Fatalf("MemberToken = (%d,%v), want (0,false)", token, ok)
	}
	if n := m.Len("a"); n != 0 {
		t.Fatalf("Len = %d, want 0", n)
	}
	if token, err := m.JoinAllocated("a", 1); token != 0 || !errors.Is(err, ErrNilManager) {
		t.Fatalf("JoinAllocated = (%d,%v), want (0,ErrNilManager)", token, err)
	}
	if err := m.RenameSpaceIfEmpty("a", "b"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("RenameSpaceIfEmpty error = %v, want ErrNilManager", err)
	}
	if removed, err := m.ReplaceMembers("a", []Member{{ClientID: 1, Token: 1}}); removed != nil || !errors.Is(err, ErrNilManager) {
		t.Fatalf("ReplaceMembers = (%v,%v), want (nil,ErrNilManager)", removed, err)
	}
	if removed, err := m.ReplaceClientSpaces(1, []SpaceMembership{{SpaceKey: "a", Token: 1}}); removed != nil || !errors.Is(err, ErrNilManager) {
		t.Fatalf("ReplaceClientSpaces = (%v,%v), want (nil,ErrNilManager)", removed, err)
	}
	if snap, ok := m.SnapshotSpace("a"); ok || snap.SpaceKey != "" || snap.Version != 0 || snap.Members != nil {
		t.Fatalf("SnapshotSpace = (%+v,%v), want zero/false", snap, ok)
	}
	if got := m.SnapshotSpaces(); got != nil {
		t.Fatalf("SnapshotSpaces = %#v, want nil", got)
	}
	if got := m.SpaceNames(); got != nil {
		t.Fatalf("SpaceNames = %#v, want nil", got)
	}
	if got := m.MembershipsOf(1); got != nil {
		t.Fatalf("MembershipsOf = %#v, want nil", got)
	}
	if v := m.MemberVersion("a"); v != 0 {
		t.Fatalf("MemberVersion = %d, want 0", v)
	}
	if err := m.Validate(); !errors.Is(err, ErrNilManager) {
		t.Fatalf("Validate error = %v, want ErrNilManager", err)
	}
}

func TestNewAndZeroValue(t *testing.T) {
	var zero Manager
	if err := zero.CreateSpace("zero"); err != nil {
		t.Fatalf("zero CreateSpace error = %v", err)
	}
	mustJoin(t, &zero, "zero", 1, 9)
	if token, ok := zero.MemberToken("zero", 1); !ok || token != 9 {
		t.Fatalf("zero MemberToken = (%d,%v), want (9,true)", token, ok)
	}
	if got := zero.SnapshotMembers("zero"); !reflect.DeepEqual(got, []Member{{ClientID: 1, Token: 9}}) {
		t.Fatalf("zero SnapshotMembers = %#v", got)
	}
	checkInvariants(t, &zero)

	m := New()
	if m == nil {
		t.Fatal("New returned nil")
	}
	mustCreateSpace(t, m, "s")
	if got := m.SnapshotMembers("s"); got != nil {
		t.Fatalf("empty SnapshotMembers = %#v, want nil", got)
	}
	checkInvariants(t, m)
}

func TestCreateSpaceValidationAndConflict(t *testing.T) {
	m := New()
	for _, key := range []string{"", "   "} {
		if err := m.CreateSpace(key); !errors.Is(err, ErrInvalidSpace) {
			t.Fatalf("CreateSpace(%q) error = %v, want ErrInvalidSpace", key, err)
		}
	}
	mustCreateSpace(t, m, "s1")
	if err := m.CreateSpace("s1"); !errors.Is(err, ErrSpaceExists) {
		t.Fatalf("duplicate CreateSpace error = %v, want ErrSpaceExists", err)
	}
	if !m.HasSpace("s1") {
		t.Fatal("HasSpace(s1) = false, want true")
	}
	if m.HasSpace("") || m.HasSpace("   ") || m.HasSpace("missing") {
		t.Fatal("HasSpace returned true for invalid/missing key")
	}
	if m.Len("s1") != 0 || m.Len("missing") != 0 || m.Len("") != 0 {
		t.Fatal("Len returned non-zero for empty/missing/invalid space")
	}
	checkInvariants(t, m)
}

func TestJoinValidationAndDuplicate(t *testing.T) {
	m := New()
	for _, key := range []string{"", "  "} {
		if err := m.Join(key, 1, 1); !errors.Is(err, ErrInvalidSpace) {
			t.Fatalf("Join(%q,1,1) error = %v, want ErrInvalidSpace", key, err)
		}
	}
	for _, id := range []int64{0, -1} {
		if err := m.Join("s", id, 1); !errors.Is(err, ErrInvalidClient) {
			t.Fatalf("Join(s,%d,1) error = %v, want ErrInvalidClient", id, err)
		}
	}

	// Join 隐式登记空间；token 允许为 0，不同客户端可以复用同一 token。
	mustJoin(t, m, "s", 1, 0)
	if !m.HasSpace("s") {
		t.Fatal("Join did not implicitly register space")
	}
	if token, ok := m.MemberToken("s", 1); !ok || token != 0 {
		t.Fatalf("MemberToken = (%d,%v), want (0,true)", token, ok)
	}
	if err := m.Join("s", 1, 0); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate Join same token error = %v, want ErrMemberExists", err)
	}
	if err := m.Join("s", 1, 2); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate Join different token error = %v, want ErrMemberExists", err)
	}
	if token, ok := m.MemberToken("s", 1); !ok || token != 0 {
		t.Fatalf("duplicate Join changed token to (%d,%v)", token, ok)
	}
	mustJoin(t, m, "s", 2, 0)

	// 同一客户端加入第二个空间覆盖反向索引已存在的路径。
	mustJoin(t, m, "s2", 1, 5)
	if token, ok := m.MemberToken("s2", 1); !ok || token != 5 {
		t.Fatalf("MemberToken(s2,1) = (%d,%v), want (5,true)", token, ok)
	}
	if !m.HasMember("s", 1) || !m.HasMember("s", 2) || m.HasMember("s", 3) {
		t.Fatal("HasMember returned unexpected result")
	}
	if m.HasMember("missing", 1) || m.HasMember("", 1) || m.HasMember("s", 0) {
		t.Fatal("HasMember returned true for invalid or missing input")
	}
	if token, ok := m.MemberToken("missing", 1); ok || token != 0 {
		t.Fatalf("MemberToken(missing) = (%d,%v), want (0,false)", token, ok)
	}
	if token, ok := m.MemberToken("s", 99); ok || token != 0 {
		t.Fatalf("MemberToken absent = (%d,%v), want (0,false)", token, ok)
	}
	if token, ok := m.MemberToken("", 1); ok || token != 0 {
		t.Fatalf("MemberToken invalid space = (%d,%v), want (0,false)", token, ok)
	}
	if token, ok := m.MemberToken("s", 0); ok || token != 0 {
		t.Fatalf("MemberToken invalid client = (%d,%v), want (0,false)", token, ok)
	}
	if n := m.Len("s"); n != 2 {
		t.Fatalf("Len(s) = %d, want 2", n)
	}
	checkInvariants(t, m)
}

func TestExitSemantics(t *testing.T) {
	m := New()
	for _, key := range []string{"", " "} {
		if ok, err := m.Exit(key, 1); ok || !errors.Is(err, ErrInvalidSpace) {
			t.Fatalf("Exit(%q,1) = (%v,%v), want (false,ErrInvalidSpace)", key, ok, err)
		}
	}
	for _, id := range []int64{0, -3} {
		if ok, err := m.Exit("s", id); ok || !errors.Is(err, ErrInvalidClient) {
			t.Fatalf("Exit(s,%d) = (%v,%v), want (false,ErrInvalidClient)", id, ok, err)
		}
	}
	if ok, err := m.Exit("missing", 1); ok || err != nil {
		t.Fatalf("Exit missing space = (%v,%v), want (false,nil)", ok, err)
	}

	mustJoin(t, m, "s", 1, 1)
	if ok, err := m.Exit("s", 99); ok || err != nil {
		t.Fatalf("Exit non-member = (%v,%v), want (false,nil)", ok, err)
	}
	if ok, err := m.Exit("s", 1); !ok || err != nil {
		t.Fatalf("Exit member = (%v,%v), want (true,nil)", ok, err)
	}
	if m.HasMember("s", 1) || m.Len("s") != 0 {
		t.Fatal("member still present after Exit")
	}
	if !m.HasSpace("s") {
		t.Fatal("empty space should remain known after Exit")
	}
	if ok, err := m.Exit("s", 1); ok || err != nil {
		t.Fatalf("repeated Exit = (%v,%v), want (false,nil)", ok, err)
	}
	checkInvariants(t, m)

	// 客户端属于多个空间时退出一个空间后反向索引仍需保留。
	mustJoin(t, m, "a", 2, 3)
	mustJoin(t, m, "b", 2, 4)
	if ok, err := m.Exit("a", 2); !ok || err != nil {
		t.Fatalf("Exit(a,2) = (%v,%v)", ok, err)
	}
	if got := m.SpacesOf(2); !reflect.DeepEqual(got, []string{"b"}) {
		t.Fatalf("SpacesOf(2) = %#v, want [b]", got)
	}
	if ok, err := m.Exit("b", 2); !ok || err != nil {
		t.Fatalf("Exit(b,2) = (%v,%v)", ok, err)
	}
	if got := m.SpacesOf(2); got != nil {
		t.Fatalf("SpacesOf(2) = %#v, want nil", got)
	}
	checkInvariants(t, m)
}

func TestRemoveMemberIfMatch(t *testing.T) {
	m := New()
	if m.RemoveMemberIfMatch("", 1, 1) {
		t.Fatal("invalid space returned true")
	}
	if m.RemoveMemberIfMatch("s", 0, 1) || m.RemoveMemberIfMatch("s", -1, 1) {
		t.Fatal("invalid client returned true")
	}
	if m.RemoveMemberIfMatch("missing", 1, 1) {
		t.Fatal("missing space returned true")
	}

	mustJoin(t, m, "s", 1, 10)
	mustJoin(t, m, "s2", 1, 11)
	mustJoin(t, m, "s", 2, 20)

	if m.RemoveMemberIfMatch("s", 99, 10) {
		t.Fatal("absent member returned true")
	}
	if m.RemoveMemberIfMatch("s", 1, 9) {
		t.Fatal("token mismatch returned true")
	}
	if token, ok := m.MemberToken("s", 1); !ok || token != 10 {
		t.Fatalf("token mismatch modified state: (%d,%v)", token, ok)
	}
	if !m.RemoveMemberIfMatch("s", 1, 10) {
		t.Fatal("matching token removal returned false")
	}
	if m.HasMember("s", 1) {
		t.Fatal("member still present after CAS removal")
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"s2"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [s2]", got)
	}
	if !m.HasMember("s", 2) {
		t.Fatal("unrelated member removed")
	}
	if !m.RemoveMemberIfMatch("s2", 1, 11) {
		t.Fatal("last-space CAS removal returned false")
	}
	if got := m.SpacesOf(1); got != nil {
		t.Fatalf("SpacesOf(1) = %#v, want nil", got)
	}
	if !m.HasSpace("s") || !m.HasSpace("s2") {
		t.Fatal("CAS removal deleted known spaces")
	}
	checkInvariants(t, m)
}

func TestRemoveClient(t *testing.T) {
	m := New()
	if n := m.RemoveClient(0); n != 0 {
		t.Fatalf("RemoveClient(0) = %d, want 0", n)
	}
	if n := m.RemoveClient(-2); n != 0 {
		t.Fatalf("RemoveClient(-2) = %d, want 0", n)
	}
	if n := m.RemoveClient(1); n != 0 {
		t.Fatalf("RemoveClient unknown = %d, want 0", n)
	}

	mustJoin(t, m, "a", 1, 1)
	mustJoin(t, m, "b", 1, 2)
	mustJoin(t, m, "c", 1, 3)
	mustJoin(t, m, "a", 2, 4)
	if n := m.RemoveClient(1); n != 3 {
		t.Fatalf("RemoveClient(1) = %d, want 3", n)
	}
	if m.HasMember("a", 1) || m.HasMember("b", 1) || m.HasMember("c", 1) {
		t.Fatal("membership remains after RemoveClient")
	}
	if got := m.SpacesOf(1); got != nil {
		t.Fatalf("SpacesOf(1) = %#v, want nil", got)
	}
	if !m.HasMember("a", 2) {
		t.Fatal("other client membership removed")
	}
	if !m.HasSpace("b") || !m.HasSpace("c") {
		t.Fatal("RemoveClient deleted empty spaces")
	}
	if n := m.RemoveClient(1); n != 0 {
		t.Fatalf("repeated RemoveClient = %d, want 0", n)
	}
	checkInvariants(t, m)
}

func TestDeleteSpaceCleanupAndErrors(t *testing.T) {
	m := New()
	for _, key := range []string{"", "   "} {
		if err := m.DeleteSpace(key); !errors.Is(err, ErrInvalidSpace) {
			t.Fatalf("DeleteSpace(%q) error = %v, want ErrInvalidSpace", key, err)
		}
	}
	if err := m.DeleteSpace("missing"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("DeleteSpace(missing) error = %v, want ErrSpaceNotFound", err)
	}

	// 无父子链接：覆盖删除成员时反向索引仍有其他空间与变为空两种分支。
	mustJoin(t, m, "solo", 1, 1)
	mustJoin(t, m, "solo", 2, 2)
	mustJoin(t, m, "keep", 1, 3)
	if err := m.DeleteSpace("solo"); err != nil {
		t.Fatalf("DeleteSpace(solo) error = %v", err)
	}
	if m.HasSpace("solo") || m.HasMember("solo", 1) || m.HasMember("solo", 2) {
		t.Fatal("solo space or members remain after DeleteSpace")
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"keep"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [keep]", got)
	}
	if got := m.SpacesOf(2); got != nil {
		t.Fatalf("SpacesOf(2) = %#v, want nil", got)
	}
	if err := m.DeleteSpace("solo"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("repeated DeleteSpace error = %v, want ErrSpaceNotFound", err)
	}

	// 同时作为子空间与父空间：删除子空间时更新父的子列表，并清空其子空间的父链接。
	mustCreateSpace(t, m, "p")
	for _, name := range []string{"c1", "c2", "gc"} {
		mustCreateSpace(t, m, name)
	}
	mustSetParent(t, m, "c1", "p")
	mustSetParent(t, m, "c2", "p")
	mustSetParent(t, m, "gc", "c1")

	if err := m.DeleteSpace("c1"); err != nil {
		t.Fatalf("DeleteSpace(c1) error = %v", err)
	}
	if m.HasSpace("c1") {
		t.Fatal("c1 still known")
	}
	if parent, ok := m.Parent("c1"); ok || parent != "" {
		t.Fatalf("Parent(c1) = (%q,%v), want empty", parent, ok)
	}
	if got := m.Children("p"); !reflect.DeepEqual(got, []string{"c2"}) {
		t.Fatalf("Children(p) = %#v, want [c2]", got)
	}
	if !m.HasSpace("gc") {
		t.Fatal("child space gc was recursively deleted")
	}
	if parent, ok := m.Parent("gc"); ok || parent != "" {
		t.Fatalf("Parent(gc) = (%q,%v), want empty", parent, ok)
	}
	checkInvariants(t, m)

	// 删除父空间：清除所有子空间的父链接，子空间保留为已知根空间。
	mustCreateSpace(t, m, "q")
	mustCreateSpace(t, m, "q1")
	mustCreateSpace(t, m, "q2")
	mustSetParent(t, m, "q1", "q")
	mustSetParent(t, m, "q2", "q")
	if err := m.DeleteSpace("q"); err != nil {
		t.Fatalf("DeleteSpace(q) error = %v", err)
	}
	for _, child := range []string{"q1", "q2"} {
		if parent, ok := m.Parent(child); ok || parent != "" {
			t.Fatalf("Parent(%q) = (%q,%v), want empty", child, parent, ok)
		}
		if !m.HasSpace(child) {
			t.Fatalf("child %q should remain known", child)
		}
	}
	if got := m.Children("q"); got != nil {
		t.Fatalf("Children(q) = %#v, want nil", got)
	}

	// c2 是 p 的唯一子空间，删除后 p 的子集合也被清理（len==0 分支）。
	if err := m.DeleteSpace("c2"); err != nil {
		t.Fatalf("DeleteSpace(c2) error = %v", err)
	}
	if got := m.Children("p"); got != nil {
		t.Fatalf("Children(p) = %#v, want nil", got)
	}
	if parent, ok := m.Parent("p"); ok || parent != "" {
		t.Fatalf("Parent(p) = (%q,%v), want empty", parent, ok)
	}
	checkInvariants(t, m)
}

func TestRenameSpaceSemantics(t *testing.T) {
	m := New()
	if err := m.RenameSpace("", "b"); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("RenameSpace empty old error = %v", err)
	}
	if err := m.RenameSpace("a", "  "); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("RenameSpace blank new error = %v", err)
	}
	if err := m.RenameSpace("missing", "x"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("RenameSpace missing error = %v", err)
	}
	if err := m.RenameSpace("missing", "missing"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("RenameSpace missing same-key error = %v", err)
	}

	mustCreateSpace(t, m, "a")
	if err := m.RenameSpace("a", "a"); err != nil {
		t.Fatalf("RenameSpace same-key idempotent error = %v", err)
	}
	mustCreateSpace(t, m, "taken")
	if err := m.RenameSpace("a", "taken"); !errors.Is(err, ErrSpaceExists) {
		t.Fatalf("RenameSpace conflict error = %v", err)
	}

	// 空空间重命名覆盖无成员、无父、无子分支。
	mustCreateSpace(t, m, "empty")
	if err := m.RenameSpace("empty", "empty2"); err != nil {
		t.Fatalf("RenameSpace empty error = %v", err)
	}
	if m.HasSpace("empty") || !m.HasSpace("empty2") {
		t.Fatal("empty space rename did not move key")
	}

	// 复杂图：mid 既有成员、父空间又有子空间。
	for _, name := range []string{"root", "mid", "leaf"} {
		mustCreateSpace(t, m, name)
	}
	mustJoin(t, m, "root", 1, 9)
	mustJoin(t, m, "mid", 1, 7)
	mustJoin(t, m, "mid", 2, 8)
	mustSetParent(t, m, "mid", "root")
	mustSetParent(t, m, "leaf", "mid")

	if err := m.RenameSpace("mid", "mid2"); err != nil {
		t.Fatalf("RenameSpace(mid,mid2) error = %v", err)
	}
	if m.HasSpace("mid") || !m.HasSpace("mid2") {
		t.Fatal("RenameSpace did not move membership map")
	}
	if m.HasMember("mid", 1) || m.HasMember("mid2", 1) == false {
		t.Fatal("RenameSpace did not preserve member lookup")
	}
	if token, ok := m.MemberToken("mid2", 1); !ok || token != 7 {
		t.Fatalf("MemberToken(mid2,1) = (%d,%v), want (7,true)", token, ok)
	}
	wantMembers := []Member{{ClientID: 1, Token: 7}, {ClientID: 2, Token: 8}}
	if got := m.SnapshotMembers("mid2"); !reflect.DeepEqual(got, wantMembers) {
		t.Fatalf("SnapshotMembers(mid2) = %#v, want %#v", got, wantMembers)
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"mid2", "root"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [mid2 root]", got)
	}
	if got := m.SpacesOf(2); !reflect.DeepEqual(got, []string{"mid2"}) {
		t.Fatalf("SpacesOf(2) = %#v, want [mid2]", got)
	}
	if parent, ok := m.Parent("mid2"); !ok || parent != "root" {
		t.Fatalf("Parent(mid2) = (%q,%v), want (root,true)", parent, ok)
	}
	if parent, ok := m.Parent("leaf"); !ok || parent != "mid2" {
		t.Fatalf("Parent(leaf) = (%q,%v), want (mid2,true)", parent, ok)
	}
	if got := m.Children("root"); !reflect.DeepEqual(got, []string{"mid2"}) {
		t.Fatalf("Children(root) = %#v, want [mid2]", got)
	}
	if got := m.Children("mid2"); !reflect.DeepEqual(got, []string{"leaf"}) {
		t.Fatalf("Children(mid2) = %#v, want [leaf]", got)
	}
	if got := m.SnapshotParents(); !reflect.DeepEqual(got, []ParentLink{{Child: "leaf", Parent: "mid2"}, {Child: "mid2", Parent: "root"}}) {
		t.Fatalf("SnapshotParents = %#v", got)
	}
	checkInvariants(t, m)
}

func TestSetParentValidationAndCycles(t *testing.T) {
	m := New()
	if err := m.SetParent("", "p"); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("SetParent empty child error = %v", err)
	}
	if err := m.SetParent("c", " "); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("SetParent blank parent error = %v", err)
	}
	if err := m.SetParent("ghost", "ghost"); !errors.Is(err, ErrSelfParent) {
		t.Fatalf("SetParent self error = %v, want ErrSelfParent", err)
	}

	mustCreateSpace(t, m, "p")
	if err := m.SetParent("child", "p"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("SetParent missing child error = %v", err)
	}
	mustCreateSpace(t, m, "child")
	if err := m.SetParent("child", "p2"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("SetParent missing parent error = %v", err)
	}

	// 正常设置、幂等、同一父下多个子、替换父子关系及旧父集合清理。
	for _, name := range []string{"a", "b", "c", "d"} {
		mustCreateSpace(t, m, name)
	}
	mustSetParent(t, m, "a", "b")
	if parent, ok := m.Parent("a"); !ok || parent != "b" {
		t.Fatalf("Parent(a) = (%q,%v), want (b,true)", parent, ok)
	}
	if got := m.Children("b"); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("Children(b) = %#v, want [a]", got)
	}
	if err := m.SetParent("a", "b"); err != nil {
		t.Fatalf("same-parent SetParent error = %v", err)
	}
	mustSetParent(t, m, "d", "b")
	if got := m.Children("b"); !reflect.DeepEqual(got, []string{"a", "d"}) {
		t.Fatalf("Children(b) = %#v, want [a d]", got)
	}
	mustSetParent(t, m, "d", "c")
	if got := m.Children("b"); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("Children(b) after reparent = %#v, want [a]", got)
	}
	if got := m.Children("c"); !reflect.DeepEqual(got, []string{"d"}) {
		t.Fatalf("Children(c) = %#v, want [d]", got)
	}
	// 重新挂接唯一子空间 a：旧父 b 的子集合被删除，新父 c 子集合追加。
	mustSetParent(t, m, "a", "c")
	if got := m.Children("b"); got != nil {
		t.Fatalf("Children(b) = %#v, want nil", got)
	}
	if got := m.Children("c"); !reflect.DeepEqual(got, []string{"a", "d"}) {
		t.Fatalf("Children(c) = %#v, want [a d]", got)
	}
	checkInvariants(t, m)

	// 二节点环：c -> a -> c。
	if err := m.SetParent("c", "a"); !errors.Is(err, ErrParentCycle) {
		t.Fatalf("SetParent 2-node cycle error = %v, want ErrParentCycle", err)
	}
	if parent, ok := m.Parent("c"); ok || parent != "" {
		t.Fatalf("cycle attempt mutated Parent(c) = (%q,%v)", parent, ok)
	}
	if parent, ok := m.Parent("a"); !ok || parent != "c" {
		t.Fatalf("Parent(a) = (%q,%v), want (c,true)", parent, ok)
	}
	checkInvariants(t, m)

	// 间接环：x -> z -> y -> x。
	for _, name := range []string{"x", "y", "z"} {
		mustCreateSpace(t, m, name)
	}
	mustSetParent(t, m, "y", "x")
	mustSetParent(t, m, "z", "y")
	if err := m.SetParent("x", "z"); !errors.Is(err, ErrParentCycle) {
		t.Fatalf("SetParent indirect cycle error = %v, want ErrParentCycle", err)
	}
	if parent, ok := m.Parent("x"); ok || parent != "" {
		t.Fatalf("indirect cycle attempt mutated Parent(x) = (%q,%v)", parent, ok)
	}
	checkInvariants(t, m)

	// 已有父链接的子空间触发环检测时，必须保持旧父关系不变（环检测先于旧链接清理）。
	for _, name := range []string{"n1", "n2", "n3"} {
		mustCreateSpace(t, m, name)
	}
	mustSetParent(t, m, "n1", "n2") // n1 -> n2
	mustSetParent(t, m, "n2", "n3") // n2 -> n3
	if err := m.SetParent("n2", "n1"); !errors.Is(err, ErrParentCycle) {
		t.Fatalf("SetParent cycle preserving old parent error = %v, want ErrParentCycle", err)
	}
	if parent, ok := m.Parent("n2"); !ok || parent != "n3" {
		t.Fatalf("cycle attempt corrupted Parent(n2) = (%q,%v), want (n3,true)", parent, ok)
	}
	if got := m.Children("n3"); !reflect.DeepEqual(got, []string{"n2"}) {
		t.Fatalf("cycle attempt corrupted Children(n3) = %#v", got)
	}
	checkInvariants(t, m)
}

func TestClearParentSemantics(t *testing.T) {
	m := New()
	if ok, err := m.ClearParent(""); ok || !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("ClearParent empty = (%v,%v), want (false,ErrInvalidSpace)", ok, err)
	}
	if ok, err := m.ClearParent("  "); ok || !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("ClearParent blank = (%v,%v), want (false,ErrInvalidSpace)", ok, err)
	}
	if ok, err := m.ClearParent("missing"); ok || err != nil {
		t.Fatalf("ClearParent missing = (%v,%v), want (false,nil)", ok, err)
	}

	for _, name := range []string{"p", "c1", "c2"} {
		mustCreateSpace(t, m, name)
	}
	if ok, err := m.ClearParent("c1"); ok || err != nil {
		t.Fatalf("ClearParent no parent = (%v,%v), want (false,nil)", ok, err)
	}
	mustSetParent(t, m, "c1", "p")
	mustSetParent(t, m, "c2", "p")
	if ok, err := m.ClearParent("c1"); !ok || err != nil {
		t.Fatalf("ClearParent(c1) = (%v,%v), want (true,nil)", ok, err)
	}
	if parent, ok := m.Parent("c1"); ok || parent != "" {
		t.Fatalf("Parent(c1) = (%q,%v), want empty", parent, ok)
	}
	if got := m.Children("p"); !reflect.DeepEqual(got, []string{"c2"}) {
		t.Fatalf("Children(p) = %#v, want [c2]", got)
	}
	if ok, err := m.ClearParent("c2"); !ok || err != nil {
		t.Fatalf("ClearParent(c2) = (%v,%v), want (true,nil)", ok, err)
	}
	if got := m.Children("p"); got != nil {
		t.Fatalf("Children(p) = %#v, want nil", got)
	}
	if ok, err := m.ClearParent("c2"); ok || err != nil {
		t.Fatalf("repeated ClearParent = (%v,%v), want (false,nil)", ok, err)
	}
	checkInvariants(t, m)
}

func TestSnapshotsDeterministicAndDetached(t *testing.T) {
	m := New()

	if got := m.SnapshotMembers(""); got != nil {
		t.Fatalf("SnapshotMembers invalid = %#v, want nil", got)
	}
	if got := m.SnapshotMembers("missing"); got != nil {
		t.Fatalf("SnapshotMembers missing = %#v, want nil", got)
	}
	if got := m.SpacesOf(0); got != nil {
		t.Fatalf("SpacesOf(0) = %#v, want nil", got)
	}
	if got := m.SpacesOf(-1); got != nil {
		t.Fatalf("SpacesOf(-1) = %#v, want nil", got)
	}
	if got := m.Children(""); got != nil {
		t.Fatalf("Children invalid = %#v, want nil", got)
	}
	if got := m.Children("missing"); got != nil {
		t.Fatalf("Children missing = %#v, want nil", got)
	}
	if parent, ok := m.Parent(""); ok || parent != "" {
		t.Fatalf("Parent invalid = (%q,%v), want empty", parent, ok)
	}
	if parent, ok := m.Parent("missing"); ok || parent != "" {
		t.Fatalf("Parent missing = (%q,%v), want empty", parent, ok)
	}
	if got := m.SnapshotParents(); got != nil {
		t.Fatalf("SnapshotParents empty = %#v, want nil", got)
	}

	// 乱序加入以验证快照按 ClientID 升序。
	mustJoin(t, m, "s", 30, 3)
	mustJoin(t, m, "s", 10, 1)
	mustJoin(t, m, "s", 20, 2)
	wantMembers := []Member{{ClientID: 10, Token: 1}, {ClientID: 20, Token: 2}, {ClientID: 30, Token: 3}}
	gotMembers := m.SnapshotMembers("s")
	if !reflect.DeepEqual(gotMembers, wantMembers) {
		t.Fatalf("SnapshotMembers = %#v, want %#v", gotMembers, wantMembers)
	}
	gotMembers[0].ClientID = 999
	gotMembers[0].Token = 999
	gotMembers = append(gotMembers, Member{ClientID: 40, Token: 4})
	if got := m.SnapshotMembers("s"); !reflect.DeepEqual(got, wantMembers) {
		t.Fatalf("SnapshotMembers aliased internal state: %#v", got)
	}

	// SpacesOf 乱序插入，验证字典序与切片无别名。
	mustJoin(t, m, "z", 5, 1)
	mustJoin(t, m, "a", 5, 2)
	mustJoin(t, m, "m", 5, 3)
	wantSpaces := []string{"a", "m", "z"}
	gotSpaces := m.SpacesOf(5)
	if !reflect.DeepEqual(gotSpaces, wantSpaces) {
		t.Fatalf("SpacesOf(5) = %#v, want %#v", gotSpaces, wantSpaces)
	}
	gotSpaces[0] = "changed"
	if got := m.SpacesOf(5); !reflect.DeepEqual(got, wantSpaces) {
		t.Fatalf("SpacesOf aliased internal state: %#v", got)
	}

	// Children 与 SnapshotParents 排序与无别名验证。
	for _, name := range []string{"root", "zchild", "achild", "parent2"} {
		mustCreateSpace(t, m, name)
	}
	mustSetParent(t, m, "zchild", "root")
	mustSetParent(t, m, "achild", "root")
	mustSetParent(t, m, "parent2", "root")

	wantChildren := []string{"achild", "parent2", "zchild"}
	gotChildren := m.Children("root")
	if !reflect.DeepEqual(gotChildren, wantChildren) {
		t.Fatalf("Children(root) = %#v, want %#v", gotChildren, wantChildren)
	}
	gotChildren[0] = "changed"
	if got := m.Children("root"); !reflect.DeepEqual(got, wantChildren) {
		t.Fatalf("Children aliased internal state: %#v", got)
	}

	wantParents := []ParentLink{
		{Child: "achild", Parent: "root"},
		{Child: "parent2", Parent: "root"},
		{Child: "zchild", Parent: "root"},
	}
	gotParents := m.SnapshotParents()
	if !reflect.DeepEqual(gotParents, wantParents) {
		t.Fatalf("SnapshotParents = %#v, want %#v", gotParents, wantParents)
	}
	gotParents[0].Parent = "changed"
	if got := m.SnapshotParents(); !reflect.DeepEqual(got, wantParents) {
		t.Fatalf("SnapshotParents aliased internal state: %#v", got)
	}
	checkInvariants(t, m)
}

func runConcurrent(t *testing.T, m *Manager) {
	t.Helper()
	mustCreateSpace(t, m, "base")
	mustCreateSpace(t, m, "base2")
	const (
		spaceCount = 6
		workers    = 8
		loops      = 120
	)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				clientID := int64(w%4 + 1)
				spaceKey := fmt.Sprintf("s%d", (w+i)%spaceCount)
				otherSpace := fmt.Sprintf("s%d", (w+i+1)%spaceCount)
				token := uint64(i + 1)
				switch (w + i) % 18 {
				case 0:
					_ = m.CreateSpace(spaceKey)
				case 1:
					_ = m.Join(spaceKey, clientID, token)
				case 2:
					_, _ = m.Exit(spaceKey, clientID)
				case 3:
					_ = m.RemoveMemberIfMatch(spaceKey, clientID, token)
				case 4:
					_ = m.RemoveClient(clientID)
				case 5:
					_ = m.DeleteSpace(spaceKey)
				case 6:
					_ = m.RenameSpace(spaceKey, fmt.Sprintf("r_%d_%d", w, i))
				case 7:
					_ = m.SetParent(spaceKey, otherSpace)
				case 8:
					_, _ = m.ClearParent(spaceKey)
				case 9:
					_ = m.SnapshotMembers(spaceKey)
					_ = m.SpacesOf(clientID)
				case 10:
					_ = m.Children(spaceKey)
					_ = m.SnapshotParents()
				case 11:
					_, _ = m.Parent(spaceKey)
					_ = m.HasMember(spaceKey, clientID)
					_ = m.Len(spaceKey)
					_, _ = m.MemberToken(spaceKey, clientID)
					_ = m.HasSpace(spaceKey)
				case 12:
					_, _ = m.JoinAllocated(spaceKey, clientID)
				case 13:
					_, _ = m.ReplaceMembers("base", []Member{
						{ClientID: clientID, Token: token},
						{ClientID: clientID + 100, Token: token + 100},
					})
				case 14:
					_, _ = m.ReplaceClientSpaces(clientID, []SpaceMembership{
						{SpaceKey: "base", Token: token},
						{SpaceKey: "base2", Token: token + 1},
					})
				case 15:
					_, _ = m.SnapshotSpace(spaceKey)
					_ = m.SnapshotSpaces()
				case 16:
					_ = m.SpaceNames()
					_ = m.MembershipsOf(clientID)
					_ = m.MemberVersion(spaceKey)
				default:
					_ = m.RenameSpaceIfEmpty(spaceKey, fmt.Sprintf("re_%d_%d", w, i))
					if err := m.Validate(); err != nil {
						t.Errorf("concurrent Validate error = %v", err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	checkInvariants(t, m)
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate after concurrent operations error = %v", err)
	}
}

func TestConcurrentOperations(t *testing.T) {
	t.Run("New", func(t *testing.T) {
		runConcurrent(t, New())
	})
	t.Run("ZeroValue", func(t *testing.T) {
		var m Manager
		runConcurrent(t, &m)
	})
}

func TestJoinAllocatedTokensAndVersions(t *testing.T) {
	m := New()
	if _, err := m.JoinAllocated("", 1); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("JoinAllocated invalid space error = %v, want ErrInvalidSpace", err)
	}
	for _, id := range []int64{0, -1} {
		if _, err := m.JoinAllocated("s", id); !errors.Is(err, ErrInvalidClient) {
			t.Fatalf("JoinAllocated invalid client %d error = %v, want ErrInvalidClient", id, err)
		}
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("empty Validate error = %v", err)
	}

	t1, err := m.JoinAllocated("s", 1)
	if err != nil || t1 != 1 {
		t.Fatalf("first JoinAllocated = (%d,%v), want (1,nil)", t1, err)
	}
	if !m.HasSpace("s") {
		t.Fatal("JoinAllocated did not implicitly register space")
	}
	if v := m.MemberVersion("s"); v != 1 {
		t.Fatalf("MemberVersion after first join = %d, want 1", v)
	}
	if _, err := m.JoinAllocated("s", 1); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate JoinAllocated error = %v, want ErrMemberExists", err)
	}
	if v := m.MemberVersion("s"); v != 1 {
		t.Fatalf("duplicate JoinAllocated changed version to %d", v)
	}
	t2, err := m.JoinAllocated("s", 2)
	if err != nil || t2 != 2 {
		t.Fatalf("second JoinAllocated = (%d,%v), want (2,nil)", t2, err)
	}
	// 不同空间拥有独立的 token 序列。
	tOther, err := m.JoinAllocated("other", 1)
	if err != nil || tOther != 1 {
		t.Fatalf("other space JoinAllocated = (%d,%v), want (1,nil)", tOther, err)
	}
	// 显式 Join 抬高自动分配上界，显式 0 不改变上界。
	mustJoin(t, m, "s", 3, 10)
	t4, err := m.JoinAllocated("s", 4)
	if err != nil || t4 != 11 {
		t.Fatalf("JoinAllocated after explicit token = (%d,%v), want (11,nil)", t4, err)
	}
	mustJoin(t, m, "s", 5, 0)
	t6, err := m.JoinAllocated("s", 6)
	if err != nil || t6 != 12 {
		t.Fatalf("JoinAllocated after explicit zero = (%d,%v), want (12,nil)", t6, err)
	}

	// 退出后重加入分配新 token，旧 token CAS 不能删除新关系。
	if ok, err := m.Exit("s", 1); !ok || err != nil {
		t.Fatalf("Exit = (%v,%v), want (true,nil)", ok, err)
	}
	t1b, err := m.JoinAllocated("s", 1)
	if err != nil || t1b != 13 {
		t.Fatalf("rejoin JoinAllocated = (%d,%v), want (13,nil)", t1b, err)
	}
	if m.RemoveMemberIfMatch("s", 1, t1) {
		t.Fatal("stale token CAS removed reallocated member")
	}
	if !m.RemoveMemberIfMatch("s", 1, t1b) {
		t.Fatal("fresh token CAS failed")
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"other"}) {
		t.Fatalf("SpacesOf after CAS = %#v, want [other]", got)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}

	// 参数非法/未知空间的版本查询返回 0。
	if v := m.MemberVersion(""); v != 0 {
		t.Fatalf("MemberVersion invalid = %d, want 0", v)
	}
	if v := m.MemberVersion("missing"); v != 0 {
		t.Fatalf("MemberVersion missing = %d, want 0", v)
	}
}

func TestRenameSpaceIfEmptyAndMetaMove(t *testing.T) {
	m := New()
	if err := m.RenameSpaceIfEmpty("", "b"); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("empty old error = %v", err)
	}
	if err := m.RenameSpaceIfEmpty("a", " "); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("blank new error = %v", err)
	}
	if err := m.RenameSpaceIfEmpty("missing", "x"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("missing error = %v", err)
	}

	mustCreateSpace(t, m, "p")
	mustCreateSpace(t, m, "c")
	mustSetParent(t, m, "c", "p")
	if err := m.RenameSpaceIfEmpty("c", "c"); err != nil {
		t.Fatalf("same-key idempotent error = %v", err)
	}
	mustJoin(t, m, "c", 1, 1)
	if err := m.RenameSpaceIfEmpty("c", "c"); err != nil {
		t.Fatalf("same-key idempotent with member error = %v", err)
	}
	version := m.MemberVersion("c")
	if err := m.RenameSpaceIfEmpty("c", "c2"); !errors.Is(err, ErrSpaceNotEmpty) {
		t.Fatalf("non-empty rename error = %v, want ErrSpaceNotEmpty", err)
	}
	if !m.HasSpace("c") || m.HasSpace("c2") {
		t.Fatal("rejected rename mutated space keys")
	}
	if parent, ok := m.Parent("c"); !ok || parent != "p" {
		t.Fatalf("rejected rename mutated parent = (%q,%v)", parent, ok)
	}
	if v := m.MemberVersion("c"); v != version {
		t.Fatalf("rejected rename changed version to %d, want %d", v, version)
	}

	mustCreateSpace(t, m, "empty")
	mustSetParent(t, m, "empty", "p")
	mustCreateSpace(t, m, "taken")
	if err := m.RenameSpaceIfEmpty("empty", "taken"); !errors.Is(err, ErrSpaceExists) {
		t.Fatalf("conflict error = %v, want ErrSpaceExists", err)
	}
	if err := m.RenameSpaceIfEmpty("empty", "empty2"); err != nil {
		t.Fatalf("empty rename error = %v", err)
	}
	if m.HasSpace("empty") || !m.HasSpace("empty2") {
		t.Fatal("empty rename did not move key")
	}
	if parent, ok := m.Parent("empty2"); !ok || parent != "p" {
		t.Fatalf("Parent(empty2) = (%q,%v), want (p,true)", parent, ok)
	}
	if got := m.Children("p"); !reflect.DeepEqual(got, []string{"c", "empty2"}) {
		t.Fatalf("Children(p) = %#v, want [c empty2]", got)
	}

	// RenameSpace 迁移 token 上界与成员版本。
	mustCreateSpace(t, m, "mid")
	mustSetParent(t, m, "mid", "p")
	mustJoin(t, m, "mid", 7, 4)
	midVersion := m.MemberVersion("mid")
	if err := m.RenameSpace("mid", "mid2"); err != nil {
		t.Fatalf("RenameSpace(mid,mid2) error = %v", err)
	}
	if m.MemberVersion("mid") != 0 || m.MemberVersion("mid2") != midVersion {
		t.Fatalf("renamed versions = (old=%d,new=%d), want (0,%d)", m.MemberVersion("mid"), m.MemberVersion("mid2"), midVersion)
	}
	next, err := m.JoinAllocated("mid2", 8)
	if err != nil || next != 5 {
		t.Fatalf("JoinAllocated after rename = (%d,%v), want (5,nil)", next, err)
	}
	if got := m.MembershipsOf(7); !reflect.DeepEqual(got, []SpaceMembership{{SpaceKey: "mid2", Token: 4}}) {
		t.Fatalf("MembershipsOf(7) = %#v", got)
	}

	// 重命名到曾删除键时覆盖历史元数据，保证新空间 token/版本不被旧历史污染。
	mustCreateSpace(t, m, "gone")
	goneToken, err := m.JoinAllocated("gone", 1)
	if err != nil || goneToken != 1 {
		t.Fatalf("gone join = (%d,%v)", goneToken, err)
	}
	if err := m.DeleteSpace("gone"); err != nil {
		t.Fatalf("DeleteSpace(gone) error = %v", err)
	}
	if v := m.MemberVersion("gone"); v != 2 {
		t.Fatalf("deleted space version = %d, want 2", v)
	}
	mustCreateSpace(t, m, "fresh")
	if err := m.RenameSpace("fresh", "gone"); err != nil {
		t.Fatalf("RenameSpace(fresh,gone) error = %v", err)
	}
	if v := m.MemberVersion("gone"); v != 0 {
		t.Fatalf("renamed onto deleted key version = %d, want 0", v)
	}
	token, err := m.JoinAllocated("gone", 1)
	if err != nil || token != 1 {
		t.Fatalf("join fresh gone = (%d,%v), want (1,nil)", token, err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestReplaceMembersAtomicAndReverseIndex(t *testing.T) {
	m := New()
	if _, err := m.ReplaceMembers("", nil); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("invalid space error = %v", err)
	}
	if _, err := m.ReplaceMembers("s", []Member{{ClientID: 0, Token: 1}}); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("invalid client error = %v", err)
	}
	if _, err := m.ReplaceMembers("s", []Member{{ClientID: 1, Token: 1}, {ClientID: 1, Token: 2}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate client error = %v", err)
	}
	if _, err := m.ReplaceMembers("missing", []Member{{ClientID: 1, Token: 1}}); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("missing space error = %v", err)
	}

	mustJoin(t, m, "s", 1, 1)
	mustJoin(t, m, "s", 2, 2)
	mustJoin(t, m, "s", 3, 3)
	mustJoin(t, m, "other", 3, 9)
	baseVersion := m.MemberVersion("s")
	otherVersion := m.MemberVersion("other")

	// 校验失败不得产生部分修改。
	if _, err := m.ReplaceMembers("s", []Member{{ClientID: 2, Token: 20}, {ClientID: -1, Token: 30}}); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("mixed validation error = %v", err)
	}
	if got := m.SnapshotMembers("s"); !reflect.DeepEqual(got, []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 2}, {ClientID: 3, Token: 3}}) {
		t.Fatalf("failed replace mutated members: %#v", got)
	}
	if m.MemberVersion("s") != baseVersion {
		t.Fatal("failed replace bumped version")
	}

	// 原子替换：移除 3、新增 4、更新 2 token、保留 1；输入乱序。
	removed, err := m.ReplaceMembers("s", []Member{
		{ClientID: 4, Token: 40},
		{ClientID: 2, Token: 20},
		{ClientID: 1, Token: 1},
	})
	if err != nil {
		t.Fatalf("ReplaceMembers error = %v", err)
	}
	if !reflect.DeepEqual(removed, []Member{{ClientID: 3, Token: 3}}) {
		t.Fatalf("ReplaceMembers removed = %#v, want [{3 3}]", removed)
	}
	wantMembers := []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 20}, {ClientID: 4, Token: 40}}
	if got := m.SnapshotMembers("s"); !reflect.DeepEqual(got, wantMembers) {
		t.Fatalf("SnapshotMembers(s) = %#v, want %#v", got, wantMembers)
	}
	if !reflect.DeepEqual(m.SpacesOf(3), []string{"other"}) || m.HasMember("s", 3) {
		t.Fatalf("removed member reverse index = %#v, s has %v", m.SpacesOf(3), m.HasMember("s", 3))
	}
	if got := m.SpacesOf(4); !reflect.DeepEqual(got, []string{"s"}) {
		t.Fatalf("added member reverse index = %#v", got)
	}
	if tok, ok := m.MemberToken("s", 2); !ok || tok != 20 {
		t.Fatalf("updated token = (%d,%v), want (20,true)", tok, ok)
	}
	if m.MemberVersion("s") != baseVersion+1 {
		t.Fatalf("version after replace = %d, want %d", m.MemberVersion("s"), baseVersion+1)
	}
	if m.MemberVersion("other") != otherVersion {
		t.Fatal("replace changed unrelated space version")
	}
	if tok, err := m.JoinAllocated("s", 5); err != nil || tok != 41 {
		t.Fatalf("JoinAllocated after replace = (%d,%v), want (41,nil)", tok, err)
	}
	// 清理新增成员以继续断言版本/幂等。
	if ok, err := m.Exit("s", 5); !ok || err != nil {
		t.Fatalf("Exit(5) = (%v,%v)", ok, err)
	}
	versionAfterReplace := m.MemberVersion("s")

	// 幂等：相同成员与 token 不变更版本。
	removed, err = m.ReplaceMembers("s", wantMembers)
	if err != nil || removed != nil {
		t.Fatalf("idempotent ReplaceMembers = (%v,%v), want (nil,nil)", removed, err)
	}
	if m.MemberVersion("s") != versionAfterReplace {
		t.Fatal("idempotent replace bumped version")
	}

	// 仅 token 变化不返回 removed，但更新双侧索引与版本。
	removed, err = m.ReplaceMembers("s", []Member{
		{ClientID: 1, Token: 11},
		{ClientID: 2, Token: 20},
		{ClientID: 4, Token: 40},
	})
	if err != nil || removed != nil {
		t.Fatalf("token-only replace = (%v,%v), want (nil,nil)", removed, err)
	}
	if tok, ok := m.MemberToken("s", 1); !ok || tok != 11 {
		t.Fatalf("token-only replace token = (%d,%v)", tok, ok)
	}
	if got := m.MembershipsOf(1); !reflect.DeepEqual(got, []SpaceMembership{{SpaceKey: "s", Token: 11}}) {
		t.Fatalf("MembershipsOf(1) = %#v", got)
	}
	if m.MemberVersion("s") != versionAfterReplace+1 {
		t.Fatal("token-only replace did not bump version")
	}
	versionAfterToken := m.MemberVersion("s")

	// 空输入清空全部成员，返回按 ClientID 排序的 removed，空间保持已知。
	removed, err = m.ReplaceMembers("s", nil)
	if err != nil {
		t.Fatalf("clear ReplaceMembers error = %v", err)
	}
	wantRemoved := []Member{{ClientID: 1, Token: 11}, {ClientID: 2, Token: 20}, {ClientID: 4, Token: 40}}
	if !reflect.DeepEqual(removed, wantRemoved) {
		t.Fatalf("clear removed = %#v, want %#v", removed, wantRemoved)
	}
	if !m.HasSpace("s") || m.Len("s") != 0 {
		t.Fatal("clear replace removed known space or left members")
	}
	for _, id := range []int64{1, 2, 4} {
		if got := m.SpacesOf(id); got != nil {
			t.Fatalf("SpacesOf(%d) after clear = %#v, want nil", id, got)
		}
	}
	if m.MemberVersion("s") != versionAfterToken+1 {
		t.Fatal("clear replace did not bump version")
	}
	// 空空间再次清空为幂等 no-op。
	versionAfterClear := m.MemberVersion("s")
	removed, err = m.ReplaceMembers("s", []Member{})
	if err != nil || removed != nil {
		t.Fatalf("clear empty space = (%v,%v), want (nil,nil)", removed, err)
	}
	if m.MemberVersion("s") != versionAfterClear {
		t.Fatal("clear empty space bumped version")
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
	// 移除成员时若反向索引仍有其他空间需保留该客户端映射。
	if got := m.SpacesOf(3); !reflect.DeepEqual(got, []string{"other"}) {
		t.Fatalf("SpacesOf(3) = %#v, want [other]", got)
	}
}

func TestReplaceClientSpacesAtomic(t *testing.T) {
	m := New()
	if _, err := m.ReplaceClientSpaces(0, nil); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("invalid client error = %v", err)
	}
	if _, err := m.ReplaceClientSpaces(1, []SpaceMembership{{SpaceKey: " ", Token: 1}}); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("invalid space error = %v", err)
	}
	if _, err := m.ReplaceClientSpaces(1, []SpaceMembership{{SpaceKey: "s1", Token: 1}, {SpaceKey: "s1", Token: 2}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate space error = %v", err)
	}
	// 目标空间不存在时整批原子失败。
	mustJoin(t, m, "s1", 1, 1)
	mustCreateSpace(t, m, "s2")
	mustCreateSpace(t, m, "s3")
	mustJoin(t, m, "s1", 2, 5)
	beforeVersion := m.MemberVersion("s1")
	if _, err := m.ReplaceClientSpaces(1, []SpaceMembership{{SpaceKey: "s2", Token: 2}, {SpaceKey: "missing", Token: 3}}); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("missing target error = %v", err)
	}
	if got := m.MembershipsOf(1); !reflect.DeepEqual(got, []SpaceMembership{{SpaceKey: "s1", Token: 1}}) {
		t.Fatalf("failed replace mutated memberships: %#v", got)
	}
	if !m.HasMember("s1", 2) || m.MemberVersion("s1") != beforeVersion {
		t.Fatal("failed replace mutated state/version")
	}

	// 添加 s2、更新 s1 token、保留其他客户端。
	removed, err := m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s2", Token: 20},
		{SpaceKey: "s1", Token: 10},
	})
	if err != nil || removed != nil {
		t.Fatalf("ReplaceClientSpaces = (%v,%v), want (nil,nil)", removed, err)
	}
	if !reflect.DeepEqual(m.MembershipsOf(1), []SpaceMembership{{SpaceKey: "s1", Token: 10}, {SpaceKey: "s2", Token: 20}}) {
		t.Fatalf("MembershipsOf(1) = %#v", m.MembershipsOf(1))
	}
	if tok, ok := m.MemberToken("s1", 1); !ok || tok != 10 {
		t.Fatalf("s1 token = (%d,%v)", tok, ok)
	}
	if !m.HasMember("s1", 2) {
		t.Fatal("unrelated member removed")
	}
	// token 上界同步抬高。
	if tok, err := m.JoinAllocated("s2", 9); err != nil || tok != 21 {
		t.Fatalf("JoinAllocated(s2) after replace = (%d,%v), want (21,nil)", tok, err)
	}
	if ok, err := m.Exit("s2", 9); !ok || err != nil {
		t.Fatalf("Exit(s2,9) = (%v,%v)", ok, err)
	}
	versionAfterAdd := m.MemberVersion("s2")

	// 幂等：相同集合与 token 不变更版本。
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s2", Token: 20},
		{SpaceKey: "s1", Token: 10},
	})
	if err != nil || removed != nil {
		t.Fatalf("idempotent ReplaceClientSpaces = (%v,%v)", removed, err)
	}
	if m.MemberVersion("s1") == 0 || m.MemberVersion("s2") != versionAfterAdd {
		t.Fatal("idempotent replace changed versions unexpectedly")
	}

	// 仅 token 变化不返回 removed。
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s1", Token: 11},
		{SpaceKey: "s2", Token: 20},
	})
	if err != nil || removed != nil {
		t.Fatalf("token-only ReplaceClientSpaces = (%v,%v)", removed, err)
	}
	if tok, ok := m.MemberToken("s1", 1); !ok || tok != 11 {
		t.Fatalf("token-only token = (%d,%v)", tok, ok)
	}

	// 移除 s1 并添加 s3，返回被移除空间键；s1 中其他客户端与已知空间保留。
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s8", Token: 1}, // 先验证下面的未知空间失败
	})
	if !errors.Is(err, ErrSpaceNotFound) || removed != nil {
		t.Fatalf("unknown replace = (%v,%v)", removed, err)
	}
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s2", Token: 20},
		{SpaceKey: "s3", Token: 30},
	})
	if err != nil {
		t.Fatalf("remove/add ReplaceClientSpaces error = %v", err)
	}
	if !reflect.DeepEqual(removed, []string{"s1"}) {
		t.Fatalf("removed = %#v, want [s1]", removed)
	}
	if m.HasMember("s1", 1) || !m.HasMember("s1", 2) || !m.HasSpace("s1") {
		t.Fatal("s1 cleanup mismatch")
	}
	if got := m.SpacesOf(2); !reflect.DeepEqual(got, []string{"s1"}) {
		t.Fatalf("SpacesOf(2) = %#v, want [s1]", got)
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"s2", "s3"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [s2 s3]", got)
	}
	if !m.HasMember("s3", 1) {
		t.Fatal("s3 forward member missing")
	}
	// 移除多个空间返回排序结果。
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{
		{SpaceKey: "s2", Token: 20},
	})
	if err != nil || !reflect.DeepEqual(removed, []string{"s3"}) {
		t.Fatalf("multi remove = (%v,%v), want [s3]", removed, err)
	}
	// 空输入清空客户端全部关系。
	removed, err = m.ReplaceClientSpaces(1, nil)
	if err != nil || !reflect.DeepEqual(removed, []string{"s2"}) {
		t.Fatalf("clear client = (%v,%v), want [s2]", removed, err)
	}
	if m.MembershipsOf(1) != nil || m.HasMember("s2", 1) {
		t.Fatal("clear client left membership")
	}
	versionAfterClear := m.MemberVersion("s2")
	removed, err = m.ReplaceClientSpaces(1, []SpaceMembership{})
	if err != nil || removed != nil {
		t.Fatalf("clear absent client = (%v,%v)", removed, err)
	}
	if m.MemberVersion("s2") != versionAfterClear {
		t.Fatal("clear absent client bumped version")
	}
	// 从无关系客户端新增关系覆盖 reverse 懒创建分支。
	removed, err = m.ReplaceClientSpaces(7, []SpaceMembership{{SpaceKey: "s3", Token: 70}})
	if err != nil || removed != nil {
		t.Fatalf("fresh client replace = (%v,%v)", removed, err)
	}
	if !m.HasMember("s3", 7) {
		t.Fatal("fresh client membership missing")
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestDeterministicSnapshotsAndQueries(t *testing.T) {
	m := New()
	if got := m.SnapshotSpaces(); got != nil {
		t.Fatalf("empty SnapshotSpaces = %#v, want nil", got)
	}
	if got := m.SpaceNames(); got != nil {
		t.Fatalf("empty SpaceNames = %#v, want nil", got)
	}
	if snap, ok := m.SnapshotSpace(""); ok {
		t.Fatalf("invalid SnapshotSpace = (%+v,%v)", snap, ok)
	}
	if snap, ok := m.SnapshotSpace("missing"); ok {
		t.Fatalf("missing SnapshotSpace = (%+v,%v)", snap, ok)
	}
	if got := m.MembershipsOf(0); got != nil {
		t.Fatalf("MembershipsOf(0) = %#v, want nil", got)
	}
	if got := m.MembershipsOf(1); got != nil {
		t.Fatalf("MembershipsOf absent = %#v, want nil", got)
	}

	mustCreateSpace(t, m, "empty")
	snap, ok := m.SnapshotSpace("empty")
	if !ok || snap.SpaceKey != "empty" || snap.Version != 0 || snap.Members != nil {
		t.Fatalf("empty SnapshotSpace = (%+v,%v)", snap, ok)
	}

	mustJoin(t, m, "z", 30, 3)
	mustJoin(t, m, "z", 10, 1)
	mustJoin(t, m, "a", 20, 2)
	mustJoin(t, m, "a", 5, 9)
	if tok, err := m.JoinAllocated("m", 1); err != nil || tok != 1 {
		t.Fatalf("JoinAllocated(m) = (%d,%v)", tok, err)
	}
	mustSetParent(t, m, "z", "a")

	if got := m.SpaceNames(); !reflect.DeepEqual(got, []string{"a", "empty", "m", "z"}) {
		t.Fatalf("SpaceNames = %#v", got)
	}
	names := m.SpaceNames()
	names[0] = "changed"
	if got := m.SpaceNames(); !reflect.DeepEqual(got, []string{"a", "empty", "m", "z"}) {
		t.Fatalf("SpaceNames aliased state: %#v", got)
	}

	wantZ := SpaceSnapshot{
		SpaceKey: "z",
		Version:  m.MemberVersion("z"),
		Members:  []Member{{ClientID: 10, Token: 1}, {ClientID: 30, Token: 3}},
	}
	gotZ, ok := m.SnapshotSpace("z")
	if !ok || !reflect.DeepEqual(gotZ, wantZ) {
		t.Fatalf("SnapshotSpace(z) = (%+v,%v), want %+v", gotZ, ok, wantZ)
	}
	gotZ.Members[0].ClientID = 999
	gotZ.Members = append(gotZ.Members, Member{ClientID: 99, Token: 99})
	if again, _ := m.SnapshotSpace("z"); !reflect.DeepEqual(again, wantZ) {
		t.Fatalf("SnapshotSpace aliased state: %+v", again)
	}

	wantSpaces := []SpaceSnapshot{
		{SpaceKey: "a", Version: m.MemberVersion("a"), Members: []Member{{ClientID: 5, Token: 9}, {ClientID: 20, Token: 2}}},
		{SpaceKey: "empty", Version: 0, Members: nil},
		{SpaceKey: "m", Version: m.MemberVersion("m"), Members: []Member{{ClientID: 1, Token: 1}}},
		wantZ,
	}
	gotSpaces := m.SnapshotSpaces()
	if !reflect.DeepEqual(gotSpaces, wantSpaces) {
		t.Fatalf("SnapshotSpaces = %#v, want %#v", gotSpaces, wantSpaces)
	}
	gotSpaces[0].SpaceKey = "changed"
	gotSpaces[0].Members[0].ClientID = 888
	gotSpaces = append(gotSpaces, SpaceSnapshot{SpaceKey: "extra"})
	if again := m.SnapshotSpaces(); !reflect.DeepEqual(again, wantSpaces) {
		t.Fatalf("SnapshotSpaces aliased state: %#v", again)
	}

	gotMemberships := m.MembershipsOf(10)
	if !reflect.DeepEqual(gotMemberships, []SpaceMembership{{SpaceKey: "z", Token: 1}}) {
		t.Fatalf("MembershipsOf(10) = %#v", gotMemberships)
	}
	got5 := m.MembershipsOf(5)
	if !reflect.DeepEqual(got5, []SpaceMembership{{SpaceKey: "a", Token: 9}}) {
		t.Fatalf("MembershipsOf(5) = %#v", got5)
	}
	got5[0].Token = 123
	if again := m.MembershipsOf(5); !reflect.DeepEqual(again, []SpaceMembership{{SpaceKey: "a", Token: 9}}) {
		t.Fatalf("MembershipsOf aliased state: %#v", again)
	}

	// 成员变化后版本递增，旧快照版本不匹配。
	if ok, err := m.Exit("z", 10); !ok || err != nil {
		t.Fatalf("Exit(z,10) = (%v,%v)", ok, err)
	}
	if m.MemberVersion("z") != wantZ.Version+1 {
		t.Fatalf("version after exit = %d, want %d", m.MemberVersion("z"), wantZ.Version+1)
	}
	// RemoveClient 对被移除成员涉及的每个空间递增版本。
	v1 := m.MemberVersion("a")
	v2 := m.MemberVersion("z")
	if n := m.RemoveClient(30); n != 1 {
		t.Fatalf("RemoveClient(30) = %d, want 1", n)
	}
	if m.MemberVersion("z") != v2+1 {
		t.Fatalf("RemoveClient did not bump z version")
	}
	if m.MemberVersion("a") != v1 {
		t.Fatalf("RemoveClient bumped unrelated a version")
	}
	// 删除空间保留版本并递增，快照返回未找到。
	deleteVersion := m.MemberVersion("m")
	if err := m.DeleteSpace("m"); err != nil {
		t.Fatalf("DeleteSpace(m) error = %v", err)
	}
	if m.MemberVersion("m") != deleteVersion+1 {
		t.Fatalf("DeleteSpace version = %d, want %d", m.MemberVersion("m"), deleteVersion+1)
	}
	if snap, ok := m.SnapshotSpace("m"); ok {
		t.Fatalf("deleted SnapshotSpace = (%+v,%v)", snap, ok)
	}
	if got := m.SpaceNames(); !reflect.DeepEqual(got, []string{"a", "empty", "z"}) {
		t.Fatalf("SpaceNames after delete = %#v", got)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestValidateDetectsInconsistentState(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*Manager)
	}{
		{
			name: "invalid space key",
			setup: func(m *Manager) {
				testSetSpace(m, "", map[int64]uint64{})
			},
		},
		{
			name: "nil members map",
			setup: func(m *Manager) {
				testSetSpace(m, "s", nil)
			},
		},
		{
			name: "invalid forward client",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{0: 1})
				testSetMemberSeq(m, "s", 1)
			},
		},
		{
			name: "token exceeds seq",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{1: 5})
				testSetMemberSeq(m, "s", 4)
			},
		},
		{
			name: "missing reverse index",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{1: 1})
				testSetMemberSeq(m, "s", 1)
				m.clientSpaces = map[int64]map[string]uint64{}
			},
		},
		{
			name: "reverse token mismatch",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{1: 1})
				testSetMemberSeq(m, "s", 1)
				m.clientSpaces[1] = map[string]uint64{"s": 2}
			},
		},
		{
			name: "reverse missing space key",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{1: 1})
				testSetMemberSeq(m, "s", 1)
				m.clientSpaces[1] = map[string]uint64{}
			},
		},
		{
			name: "invalid reverse client",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces[0] = map[string]uint64{"s": 1}
			},
		},
		{
			name: "empty reverse map",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces[1] = map[string]uint64{}
			},
		},
		{
			name: "reverse unknown space",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces[1] = map[string]uint64{"missing": 1}
			},
		},
		{
			name: "reverse forward mismatch",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{})
				m.clientSpaces[1] = map[string]uint64{"s": 1}
			},
		},
		{
			name: "reverse forward token mismatch",
			setup: func(m *Manager) {
				testSetSpace(m, "s", map[int64]uint64{1: 2})
				testSetMemberSeq(m, "s", 2)
				m.clientSpaces[1] = map[string]uint64{"s": 1}
			},
		},
		{
			name: "invalid parent child key",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents[""] = "p"
			},
		},
		{
			name: "parent link unknown child",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"p": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents["c"] = "p"
			},
		},
		{
			name: "parent link unknown parent",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"c": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents["c"] = "p"
			},
		},
		{
			name: "self parent",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"c": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents["c"] = "c"
			},
		},
		{
			name: "missing child in children index",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"c": {}, "p": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents["c"] = "p"
				m.children = map[string]map[string]struct{}{}
			},
		},
		{
			name: "empty children set",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents = map[string]string{}
				m.children["p"] = map[string]struct{}{}
			},
		},
		{
			name: "children index unknown parent",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents = map[string]string{}
				m.children["p"] = map[string]struct{}{"c": {}}
			},
		},
		{
			name: "children link missing parent link",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"c": {}, "p": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents = map[string]string{}
				m.children["p"] = map[string]struct{}{"c": {}}
			},
		},
		{
			name: "parent cycle",
			setup: func(m *Manager) {
				testResetSpaces(m, map[string]map[int64]uint64{"c": {}, "p": {}})
				m.clientSpaces = map[int64]map[string]uint64{}
				m.parents = map[string]string{"c": "p", "p": "c"}
				m.children = map[string]map[string]struct{}{
					"c": {"p": {}},
					"p": {"c": {}},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New()
			tc.setup(m)
			err := m.Validate()
			if !errors.Is(err, ErrInconsistent) {
				t.Fatalf("Validate error = %v, want ErrInconsistent", err)
			}
		})
	}

	// 零值 Manager 与完整合法状态均通过校验。
	var zero Manager
	if err := zero.Validate(); err != nil {
		t.Fatalf("zero Validate error = %v", err)
	}
	m := New()
	mustCreateSpace(t, m, "p")
	mustCreateSpace(t, m, "c")
	mustJoin(t, m, "p", 1, 1)
	mustJoin(t, m, "c", 1, 2)
	mustSetParent(t, m, "c", "p")
	if err := m.Validate(); err != nil {
		t.Fatalf("valid Validate error = %v", err)
	}
}
func TestConcurrentParentCycleDetection(t *testing.T) {
	m := New()
	const nodes = 8
	for i := 0; i < nodes; i++ {
		mustCreateSpace(t, m, fmt.Sprintf("n%d", i))
	}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				child := fmt.Sprintf("n%d", (w+i)%nodes)
				parent := fmt.Sprintf("n%d", (w+i+1)%nodes)
				if child == parent {
					continue
				}
				_ = m.SetParent(child, parent)
				_, _ = m.ClearParent(child)
				_ = m.Validate()
			}
		}(w)
	}
	wg.Wait()
	checkInvariants(t, m)
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate after concurrent parent updates error = %v", err)
	}
	// 显式构造 attempted 环必须保持失败且不破坏现有图。
	mustSetParent(t, m, "n0", "n1")
	mustSetParent(t, m, "n1", "n2")
	if err := m.SetParent("n2", "n0"); !errors.Is(err, ErrParentCycle) {
		t.Fatalf("SetParent cycle error = %v, want ErrParentCycle", err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate after cycle rejection error = %v", err)
	}
}
