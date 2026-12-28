package spacemanager

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestScopedSpaceKeyAndNamespaceIsolation(t *testing.T) {
	const nsA = "server-a"
	const nsB = UnregisteredNamespace
	keyA := ScopedSpaceKey(nsA, "room")
	keyB := ScopedSpaceKey(nsB, "room")
	if keyA == keyB {
		t.Fatalf("scoped keys collided: %q", keyA)
	}
	if keyA != ScopedSpaceKey(nsA, "room") {
		t.Fatalf("scoped key not deterministic: %q", keyA)
	}
	// 长度前缀避免命名空间/分隔符注入造成歧义。
	if ScopedSpaceKey("a:b", "c") == ScopedSpaceKey("a", "b:c") {
		t.Fatal("scoped key ambiguous for delimiter injection")
	}
	if ScopedSpaceKey("", "s") == "" {
		t.Fatal("empty namespace scoped key must not be empty")
	}

	m := New()
	tokA, err := m.JoinAllocated(keyA, 1)
	if err != nil || tokA != 1 {
		t.Fatalf("JoinAllocated A = (%d,%v)", tokA, err)
	}
	tokB, err := m.JoinAllocated(keyB, 1)
	if err != nil || tokB != 1 {
		t.Fatalf("JoinAllocated B = (%d,%v)", tokB, err)
	}
	if err := m.DeleteSpace(keyA); err != nil {
		t.Fatalf("DeleteSpace A error = %v", err)
	}
	if _, ok := m.Tombstone(keyA); !ok {
		t.Fatal("namespace A tombstone missing")
	}
	if _, ok := m.Tombstone(keyB); ok {
		t.Fatal("namespace B must not see namespace A tombstone")
	}
	if !m.HasSpace(keyB) || !m.HasMember(keyB, 1) {
		t.Fatal("namespace B state affected by namespace A delete")
	}
	if !m.ClearTombstone(keyA) {
		t.Fatal("ClearTombstone A = false")
	}
	if !m.HasSpace(keyB) || !m.HasMember(keyB, 1) {
		t.Fatal("clearing namespace A tombstone affected namespace B")
	}
	tokA2, err := m.JoinAllocated(keyA, 1)
	if err != nil || tokA2 != 1 {
		t.Fatalf("recreated namespace A token = (%d,%v), want (1,nil)", tokA2, err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestJoinManyAtomic(t *testing.T) {
	var nilM *Manager
	if err := nilM.JoinMany("s", []Member{{ClientID: 1, Token: 1}}); !errors.Is(err, ErrNilManager) {
		t.Fatalf("nil JoinMany error = %v", err)
	}
	m := New()
	if err := m.JoinMany("", nil); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("invalid space error = %v", err)
	}
	if err := m.JoinMany("s", nil); err != nil {
		t.Fatalf("empty JoinMany error = %v", err)
	}
	if m.HasSpace("s") {
		t.Fatal("empty JoinMany registered space")
	}
	if err := m.JoinMany("s", []Member{{ClientID: 0, Token: 1}}); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("invalid client error = %v", err)
	}
	if err := m.JoinMany("s", []Member{{ClientID: 1, Token: 1}, {ClientID: 1, Token: 2}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("duplicate input error = %v", err)
	}
	if m.HasSpace("s") {
		t.Fatal("failed JoinMany mutated state")
	}

	// 新空间隐式登记，乱序输入后快照仍按 ClientID 排序，版本只递增一次。
	if err := m.JoinMany("s", []Member{{ClientID: 30, Token: 3}, {ClientID: 10, Token: 1}, {ClientID: 20, Token: 2}}); err != nil {
		t.Fatalf("JoinMany new space error = %v", err)
	}
	want := []Member{{ClientID: 10, Token: 1}, {ClientID: 20, Token: 2}, {ClientID: 30, Token: 3}}
	if got := m.SnapshotMembers("s"); !reflect.DeepEqual(got, want) {
		t.Fatalf("members = %#v, want %#v", got, want)
	}
	if v := m.MemberVersion("s"); v != 1 {
		t.Fatalf("version = %d, want 1", v)
	}
	if got := m.SpacesOf(10); !reflect.DeepEqual(got, []string{"s"}) {
		t.Fatalf("SpacesOf(10) = %#v", got)
	}

	// 已有空间冲突：整批失败，不产生部分成员，不递增版本。
	if err := m.JoinMany("s", []Member{{ClientID: 40, Token: 4}, {ClientID: 10, Token: 9}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("conflict JoinMany error = %v, want ErrMemberExists", err)
	}
	if m.HasMember("s", 40) || m.MemberVersion("s") != 1 {
		t.Fatalf("failed JoinMany mutated state: has40=%v version=%d", m.HasMember("s", 40), m.MemberVersion("s"))
	}
	// 已有客户端与新客户端混合加入（已有客户端反向索引已存在，新客户端懒创建）。
	m2 := New()
	mustCreateSpace(t, m2, "other")
	mustJoin(t, m2, "other", 1, 1)
	if err := m2.JoinMany("fresh", []Member{{ClientID: 1, Token: 9}, {ClientID: 2, Token: 3}}); err != nil {
		t.Fatalf("JoinMany fresh error = %v", err)
	}
	if got := m2.SpacesOf(1); !reflect.DeepEqual(got, []string{"fresh", "other"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [fresh other]", got)
	}
	if tok, err := m2.JoinAllocated("fresh", 3); err != nil || tok != 10 {
		t.Fatalf("JoinAllocated after JoinMany = (%d,%v), want (10,nil)", tok, err)
	}
	if err := m2.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestJoinManyConflictsAndReverseBranches(t *testing.T) {
	m := New()
	mustCreateSpace(t, m, "other")
	mustJoin(t, m, "other", 1, 1)
	if err := m.JoinMany("s", []Member{{ClientID: 1, Token: 2}, {ClientID: 2, Token: 3}}); err != nil {
		t.Fatalf("JoinMany existing reverse branch error = %v", err)
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"other", "s"}) {
		t.Fatalf("SpacesOf(1) = %#v", got)
	}
	if err := m.JoinMany("s", []Member{{ClientID: 2, Token: 9}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("conflict error = %v", err)
	}
	if tok, ok := m.MemberToken("s", 2); !ok || tok != 3 {
		t.Fatalf("conflict changed token = (%d,%v)", tok, ok)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestExitManyAndRemoveMembersIfMatch(t *testing.T) {
	var nilM *Manager
	if _, err := nilM.ExitMany("s", []int64{1}); !errors.Is(err, ErrNilManager) {
		t.Fatalf("nil ExitMany error = %v", err)
	}
	if _, err := nilM.RemoveMembersIfMatch("s", []Member{{ClientID: 1, Token: 1}}); !errors.Is(err, ErrNilManager) {
		t.Fatalf("nil RemoveMembersIfMatch error = %v", err)
	}
	m := New()
	if _, err := m.ExitMany("", []int64{1}); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("ExitMany invalid space error = %v", err)
	}
	if _, err := m.RemoveMembersIfMatch("", []Member{{ClientID: 1, Token: 1}}); !errors.Is(err, ErrInvalidSpace) {
		t.Fatalf("RemoveMembersIfMatch invalid space error = %v", err)
	}
	if got, err := m.ExitMany("s", nil); got != nil || err != nil {
		t.Fatalf("ExitMany empty = (%v,%v)", got, err)
	}
	if got, err := m.RemoveMembersIfMatch("s", nil); got != nil || err != nil {
		t.Fatalf("RemoveMembersIfMatch empty = (%v,%v)", got, err)
	}
	if _, err := m.ExitMany("s", []int64{0}); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("ExitMany invalid client error = %v", err)
	}
	if _, err := m.ExitMany("s", []int64{1, 1}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("ExitMany duplicate input error = %v", err)
	}
	if _, err := m.RemoveMembersIfMatch("s", []Member{{ClientID: 0, Token: 1}}); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("RemoveMembersIfMatch invalid client error = %v", err)
	}
	if _, err := m.RemoveMembersIfMatch("s", []Member{{ClientID: 1, Token: 1}, {ClientID: 1, Token: 2}}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("RemoveMembersIfMatch duplicate input error = %v", err)
	}
	if got, err := m.ExitMany("missing", []int64{1}); got != nil || err != nil {
		t.Fatalf("ExitMany missing = (%v,%v)", got, err)
	}
	if got, err := m.RemoveMembersIfMatch("missing", []Member{{ClientID: 1, Token: 1}}); got != nil || err != nil {
		t.Fatalf("RemoveMembersIfMatch missing = (%v,%v)", got, err)
	}

	mustJoin(t, m, "s", 1, 10)
	mustJoin(t, m, "s", 2, 20)
	mustJoin(t, m, "s", 3, 30)
	mustJoin(t, m, "other", 1, 100)
	version := m.MemberVersion("s")
	removed, err := m.ExitMany("s", []int64{3, 1, 99})
	if err != nil {
		t.Fatalf("ExitMany error = %v", err)
	}
	wantRemoved := []Member{{ClientID: 1, Token: 10}, {ClientID: 3, Token: 30}}
	if !reflect.DeepEqual(removed, wantRemoved) {
		t.Fatalf("ExitMany removed = %#v, want %#v", removed, wantRemoved)
	}
	if m.MemberVersion("s") != version+1 {
		t.Fatalf("ExitMany version = %d, want %d", m.MemberVersion("s"), version+1)
	}
	if got := m.SpacesOf(1); !reflect.DeepEqual(got, []string{"other"}) {
		t.Fatalf("SpacesOf(1) = %#v, want [other]", got)
	}
	if got := m.SpacesOf(3); got != nil {
		t.Fatalf("SpacesOf(3) = %#v, want nil", got)
	}
	version = m.MemberVersion("s")
	if got, err := m.ExitMany("s", []int64{99}); got != nil || err != nil {
		t.Fatalf("ExitMany no-op = (%v,%v)", got, err)
	}
	if m.MemberVersion("s") != version {
		t.Fatal("ExitMany no-op bumped version")
	}

	mustJoin(t, m, "s", 4, 40)
	mustJoin(t, m, "s", 5, 50)
	mustJoin(t, m, "other", 4, 400)
	version = m.MemberVersion("s")
	removed, err = m.RemoveMembersIfMatch("s", []Member{
		{ClientID: 4, Token: 40},
		{ClientID: 2, Token: 20},
		{ClientID: 99, Token: 1},
	})
	if err != nil {
		t.Fatalf("RemoveMembersIfMatch error = %v", err)
	}
	wantCASRemoved := []Member{{ClientID: 2, Token: 20}, {ClientID: 4, Token: 40}}
	if !reflect.DeepEqual(removed, wantCASRemoved) {
		t.Fatalf("RemoveMembersIfMatch removed = %#v, want %#v", removed, wantCASRemoved)
	}
	if m.MemberVersion("s") != version+1 {
		t.Fatalf("RemoveMembersIfMatch version = %d, want %d", m.MemberVersion("s"), version+1)
	}
	if m.HasMember("s", 2) || m.HasMember("s", 4) || !m.HasMember("s", 5) {
		t.Fatal("RemoveMembersIfMatch membership mismatch")
	}
	if got := m.SpacesOf(2); got != nil {
		t.Fatalf("SpacesOf(2) = %#v, want nil", got)
	}
	if got := m.SpacesOf(4); !reflect.DeepEqual(got, []string{"other"}) {
		t.Fatalf("SpacesOf(4) = %#v, want [other]", got)
	}
	version = m.MemberVersion("s")
	if got, err := m.RemoveMembersIfMatch("s", []Member{{ClientID: 5, Token: 1}}); got != nil || err != nil {
		t.Fatalf("RemoveMembersIfMatch mismatch = (%v,%v)", got, err)
	}
	if m.MemberVersion("s") != version {
		t.Fatal("RemoveMembersIfMatch mismatch bumped version")
	}
	// 空成员的已知空间走 len(current)==0 分支。
	if got, err := m.ExitMany("s", []int64{5}); err != nil || len(got) != 1 {
		t.Fatalf("ExitMany last member = (%v,%v)", got, err)
	}
	if got, err := m.RemoveMembersIfMatch("s", []Member{{ClientID: 5, Token: 50}}); got != nil || err != nil {
		t.Fatalf("RemoveMembersIfMatch empty space = (%v,%v)", got, err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestCompareAndSwapMemberToken(t *testing.T) {
	var nilM *Manager
	if nilM.CompareAndSwapMemberToken("s", 1, 1, 2) {
		t.Fatal("nil manager CAS = true")
	}
	m := New()
	if m.CompareAndSwapMemberToken("", 1, 1, 2) || m.CompareAndSwapMemberToken("s", 0, 1, 2) {
		t.Fatal("invalid CAS = true")
	}
	if m.CompareAndSwapMemberToken("missing", 1, 1, 2) {
		t.Fatal("missing space CAS = true")
	}
	mustJoin(t, m, "s", 1, 10)
	if m.CompareAndSwapMemberToken("s", 2, 1, 2) {
		t.Fatal("missing member CAS = true")
	}
	if m.CompareAndSwapMemberToken("s", 1, 11, 12) {
		t.Fatal("stale token CAS = true")
	}
	if tok, ok := m.MemberToken("s", 1); !ok || tok != 10 {
		t.Fatalf("stale CAS changed token = (%d,%v)", tok, ok)
	}
	version := m.MemberVersion("s")
	if !m.CompareAndSwapMemberToken("s", 1, 10, 10) {
		t.Fatal("same token CAS = false")
	}
	if m.MemberVersion("s") != version {
		t.Fatal("same token CAS bumped version")
	}
	if !m.CompareAndSwapMemberToken("s", 1, 10, 25) {
		t.Fatal("CAS update = false")
	}
	if tok, ok := m.MemberToken("s", 1); !ok || tok != 25 {
		t.Fatalf("token after CAS = (%d,%v)", tok, ok)
	}
	if got := m.MembershipsOf(1); !reflect.DeepEqual(got, []SpaceMembership{{SpaceKey: "s", Token: 25}}) {
		t.Fatalf("reverse after CAS = %#v", got)
	}
	if m.MemberVersion("s") != version+1 {
		t.Fatalf("version after CAS = %d, want %d", m.MemberVersion("s"), version+1)
	}
	next, err := m.JoinAllocated("s", 2)
	if err != nil || next != 26 {
		t.Fatalf("JoinAllocated after CAS = (%d,%v), want (26,nil)", next, err)
	}
	if !m.CompareAndSwapMemberToken("s", 1, 25, 5) {
		t.Fatal("lower token CAS = false")
	}
	if next, err := m.JoinAllocated("s", 3); err != nil || next != 27 {
		t.Fatalf("token seq must not decrease: (%d,%v)", next, err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestTombstoneLifecycleAndSnapshot(t *testing.T) {
	var nilM *Manager
	if _, ok := nilM.Tombstone("s"); ok {
		t.Fatal("nil Tombstone = true")
	}
	if nilM.SnapshotTombstones() != nil || nilM.ClearTombstone("s") {
		t.Fatal("nil tombstone methods = non-zero")
	}
	m := New()
	if _, ok := m.Tombstone(""); ok {
		t.Fatal("invalid Tombstone = true")
	}
	if m.ClearTombstone("") {
		t.Fatal("invalid ClearTombstone = true")
	}
	mustCreateSpace(t, m, "live")
	mustJoin(t, m, "live", 1, 1)
	if _, ok := m.Tombstone("live"); ok {
		t.Fatal("live space reported tombstone")
	}
	if m.ClearTombstone("live") || m.ClearTombstone("missing") {
		t.Fatal("ClearTombstone live/missing = true")
	}
	if got := m.SnapshotTombstones(); got != nil {
		t.Fatalf("no tombstones = %#v, want nil", got)
	}

	mustJoin(t, m, "z", 1, 1)
	mustJoin(t, m, "a", 1, 1)
	if err := m.DeleteSpace("z"); err != nil {
		t.Fatalf("DeleteSpace z error = %v", err)
	}
	if err := m.DeleteSpace("a"); err != nil {
		t.Fatalf("DeleteSpace a error = %v", err)
	}
	want := []Tombstone{{SpaceKey: "a", Version: 2}, {SpaceKey: "z", Version: 2}}
	got := m.SnapshotTombstones()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SnapshotTombstones = %#v, want %#v", got, want)
	}
	got[0].Version = 999
	if again := m.SnapshotTombstones(); !reflect.DeepEqual(again, want) {
		t.Fatalf("SnapshotTombstones aliased state: %#v", again)
	}
	if version, ok := m.Tombstone("z"); !ok || version != 2 {
		t.Fatalf("Tombstone(z) = (%d,%v), want (2,true)", version, ok)
	}
	// 存活空间版本变化不应被当成墓碑。
	if version, ok := m.Tombstone("live"); ok || version != 0 {
		t.Fatalf("Tombstone(live) = (%d,%v)", version, ok)
	}
	if !m.ClearTombstone("z") {
		t.Fatal("ClearTombstone(z) = false")
	}
	if _, ok := m.Tombstone("z"); ok {
		t.Fatal("cleared tombstone still present")
	}
	if m.ClearTombstone("z") {
		t.Fatal("repeated ClearTombstone = true")
	}
	// 清除后 token/版本可从头重新分配。
	tok, err := m.JoinAllocated("z", 1)
	if err != nil || tok != 1 || m.MemberVersion("z") != 1 {
		t.Fatalf("recreated z = token %d version %d err %v", tok, m.MemberVersion("z"), err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestSnapshotClientsAndState(t *testing.T) {
	var nilM *Manager
	if nilM.SnapshotClients() != nil {
		t.Fatal("nil SnapshotClients != nil")
	}
	nilState := nilM.SnapshotState(UnregisteredNamespace)
	if nilState.Namespace != UnregisteredNamespace || nilState.Spaces != nil || nilState.Reverse != nil ||
		nilState.Parents != nil || nilState.Tombstones != nil {
		t.Fatalf("nil SnapshotState = %+v", nilState)
	}

	m := New()
	if got := m.SnapshotClients(); got != nil {
		t.Fatalf("empty SnapshotClients = %#v", got)
	}
	emptyState := m.SnapshotState(UnregisteredNamespace)
	if !reflect.DeepEqual(emptyState, StateSnapshot{Namespace: UnregisteredNamespace}) {
		t.Fatalf("empty SnapshotState = %+v", emptyState)
	}

	mustCreateSpace(t, m, "empty")
	mustJoin(t, m, "z", 30, 3)
	mustJoin(t, m, "z", 10, 1)
	mustJoin(t, m, "a", 20, 2)
	mustJoin(t, m, "a", 5, 9)
	mustJoin(t, m, "m", 1, 7)
	mustSetParent(t, m, "z", "a")
	mustSetParent(t, m, "m", "a")
	if err := m.DeleteSpace("gone"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("unexpected delete missing error = %v", err)
	}
	mustJoin(t, m, "deleted", 2, 4)
	if err := m.DeleteSpace("deleted"); err != nil {
		t.Fatalf("DeleteSpace deleted error = %v", err)
	}
	mustJoin(t, m, "deleted2", 3, 6)
	if err := m.DeleteSpace("deleted2"); err != nil {
		t.Fatalf("DeleteSpace deleted2 error = %v", err)
	}

	wantClients := []ClientMemberships{
		{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "m", Token: 7}}},
		{ClientID: 5, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 9}}},
		{ClientID: 10, Spaces: []SpaceMembership{{SpaceKey: "z", Token: 1}}},
		{ClientID: 20, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 2}}},
		{ClientID: 30, Spaces: []SpaceMembership{{SpaceKey: "z", Token: 3}}},
	}
	gotClients := m.SnapshotClients()
	if !reflect.DeepEqual(gotClients, wantClients) {
		t.Fatalf("SnapshotClients = %#v, want %#v", gotClients, wantClients)
	}
	gotClients[0].Spaces[0].Token = 999
	if again := m.SnapshotClients(); !reflect.DeepEqual(again, wantClients) {
		t.Fatalf("SnapshotClients aliased state: %#v", again)
	}

	// 多空间反向关系乱序验证：客户端 1 同时加 m 与 a。
	mustJoin(t, m, "a", 1, 8)
	if got := m.SnapshotClients(); len(got) != 5 || len(got[0].Spaces) != 2 || got[0].Spaces[0].SpaceKey != "a" {
		t.Fatalf("multi-space SnapshotClients = %#v", got)
	}
	wantState := StateSnapshot{
		Namespace: UnregisteredNamespace,
		Spaces: []SpaceSnapshot{
			{SpaceKey: "a", Version: m.MemberVersion("a"), Members: []Member{{ClientID: 1, Token: 8}, {ClientID: 5, Token: 9}, {ClientID: 20, Token: 2}}},
			{SpaceKey: "empty", Version: 0, Members: nil},
			{SpaceKey: "m", Version: m.MemberVersion("m"), Members: []Member{{ClientID: 1, Token: 7}}},
			{SpaceKey: "z", Version: m.MemberVersion("z"), Members: []Member{{ClientID: 10, Token: 1}, {ClientID: 30, Token: 3}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 8}, {SpaceKey: "m", Token: 7}}},
			{ClientID: 5, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 9}}},
			{ClientID: 10, Spaces: []SpaceMembership{{SpaceKey: "z", Token: 1}}},
			{ClientID: 20, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 2}}},
			{ClientID: 30, Spaces: []SpaceMembership{{SpaceKey: "z", Token: 3}}},
		},
		Parents:    []ParentLink{{Child: "m", Parent: "a"}, {Child: "z", Parent: "a"}},
		Tombstones: []Tombstone{{SpaceKey: "deleted", Version: 2}, {SpaceKey: "deleted2", Version: 2}},
	}
	gotState := m.SnapshotState(UnregisteredNamespace)
	if !reflect.DeepEqual(gotState, wantState) {
		t.Fatalf("SnapshotState = %+v, want %+v", gotState, wantState)
	}
	gotState.Spaces[0].SpaceKey = "changed"
	gotState.Spaces[0].Members[0].Token = 999
	gotState.Reverse[0].Spaces[0].Token = 999
	gotState.Parents[0].Parent = "changed"
	gotState.Tombstones[0].Version = 999
	if again := m.SnapshotState(UnregisteredNamespace); !reflect.DeepEqual(again, wantState) {
		t.Fatalf("SnapshotState aliased state: %+v", again)
	}

	// 空反向映射在破坏不变量时被跳过（防御性分支覆盖）。
	corrupt := New()
	corrupt.clientSpaces[1] = map[string]uint64{}
	if got := corrupt.SnapshotClients(); got != nil {
		t.Fatalf("empty reverse map snapshot = %#v, want nil", got)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func TestCompareStatesEqualAndNamespace(t *testing.T) {
	m := New()
	mustJoin(t, m, "s", 2, 2)
	mustJoin(t, m, "s", 1, 1)
	mustCreateSpace(t, m, "empty")
	mustJoin(t, m, "child", 3, 3)
	mustSetParent(t, m, "child", "s")
	mustJoin(t, m, "gone", 4, 4)
	if err := m.DeleteSpace("gone"); err != nil {
		t.Fatalf("DeleteSpace error = %v", err)
	}
	state := m.SnapshotState(UnregisteredNamespace)
	result := CompareStates(state, state)
	if !result.Equal() || result.String() != "equal" {
		t.Fatalf("self compare = %+v / %q", result, result.String())
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if !CompareStates(state, state).Equal() {
			t.Fatal("unexpected diff")
		}
	}); allocs != 0 {
		t.Fatalf("canonical equal CompareStates allocs = %v, want 0", allocs)
	}

	// nil 与空切片等价。
	emptyA := StateSnapshot{Namespace: "ns"}
	emptyB := StateSnapshot{
		Namespace:  "ns",
		Spaces:     []SpaceSnapshot{},
		Reverse:    []ClientMemberships{},
		Parents:    []ParentLink{},
		Tombstones: []Tombstone{},
	}
	if !CompareStates(emptyA, emptyB).Equal() {
		t.Fatal("nil/empty slices should compare equal")
	}

	// 命名空间不同（包括未注册命名空间与注册命名空间同名空间）不做键级比较。
	otherNS := state
	otherNS.Namespace = "registered"
	nsDiff := CompareStates(state, otherNS)
	wantNS := []DiffEntry{{Kind: DiffNamespace, OldNamespace: UnregisteredNamespace, NewNamespace: "registered"}}
	if !reflect.DeepEqual(nsDiff.Entries, wantNS) {
		t.Fatalf("namespace diff = %#v, want %#v", nsDiff.Entries, wantNS)
	}
	if nsDiff.Equal() || nsDiff.String() == "equal" {
		t.Fatal("namespace mismatch must not be equal")
	}

	// 乱序输入结果相等（包含乱序成员/反向/父子/墓碑）。
	mustJoin(t, m, "empty", 1, 5)
	state = m.SnapshotState(UnregisteredNamespace)
	shuffled := StateSnapshot{
		Namespace: state.Namespace,
		Spaces: []SpaceSnapshot{
			{SpaceKey: "s", Version: m.MemberVersion("s"), Members: []Member{{ClientID: 2, Token: 2}, {ClientID: 1, Token: 1}}},
			{SpaceKey: "empty", Version: m.MemberVersion("empty"), Members: []Member{{ClientID: 1, Token: 5}}},
			{SpaceKey: "child", Version: m.MemberVersion("child"), Members: []Member{{ClientID: 3, Token: 3}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 3, Spaces: []SpaceMembership{{SpaceKey: "child", Token: 3}}},
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "empty", Token: 5}, {SpaceKey: "s", Token: 1}}},
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "s", Token: 2}}},
		},
		Parents:    []ParentLink{{Child: "child", Parent: "s"}},
		Tombstones: []Tombstone{{SpaceKey: "gone", Version: 2}},
	}
	if diff := CompareStates(state, shuffled); !diff.Equal() {
		t.Fatalf("order-independent compare diff = %s", diff.String())
	}
}

func TestCompareStatesDiffClassification(t *testing.T) {
	expected := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "a", Version: 1, Members: []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 2}}},
			{SpaceKey: "onlyexp", Version: 3},
			{SpaceKey: "v", Version: 1, Members: []Member{{ClientID: 1, Token: 1}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 1}, {SpaceKey: "b", Token: 2}, {SpaceKey: "d", Token: 4}}},
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 1}}},
			{ClientID: 4, Spaces: []SpaceMembership{{SpaceKey: "z", Token: 1}}},
			{ClientID: 6, Spaces: []SpaceMembership{{SpaceKey: "tail", Token: 1}}},
		},
		Parents:    []ParentLink{{Child: "a", Parent: "p"}, {Child: "b", Parent: "p"}, {Child: "c", Parent: "p"}, {Child: "same", Parent: "p"}},
		Tombstones: []Tombstone{{SpaceKey: "a", Version: 1}, {SpaceKey: "b", Version: 2}, {SpaceKey: "c", Version: 3}, {SpaceKey: "same", Version: 1}},
	}
	actual := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "a", Version: 1, Members: []Member{{ClientID: 1, Token: 9}, {ClientID: 3, Token: 3}}},
			{SpaceKey: "onlyact", Version: 4},
			{SpaceKey: "v", Version: 2, Members: []Member{{ClientID: 1, Token: 1}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 9}, {SpaceKey: "c", Token: 3}, {SpaceKey: "d", Token: 4}}},
			{ClientID: 2, Spaces: []SpaceMembership{}},
			{ClientID: 3, Spaces: []SpaceMembership{{SpaceKey: "x", Token: 5}}},
			{ClientID: 5, Spaces: []SpaceMembership{{SpaceKey: "y", Token: 6}}},
			{ClientID: 7, Spaces: []SpaceMembership{{SpaceKey: "tail2", Token: 7}}},
		},
		Parents:    []ParentLink{{Child: "b", Parent: "p"}, {Child: "c", Parent: "q"}, {Child: "d", Parent: "p"}, {Child: "same", Parent: "p"}},
		Tombstones: []Tombstone{{SpaceKey: "b", Version: 2}, {SpaceKey: "c", Version: 4}, {SpaceKey: "d", Version: 5}, {SpaceKey: "same", Version: 1}},
	}
	diff := CompareStates(expected, actual)
	want := []DiffEntry{
		{Kind: DiffMemberToken, Namespace: "ns", SpaceKey: "a", ClientID: 1, OldToken: 1, NewToken: 9},
		{Kind: DiffMemberRemoved, Namespace: "ns", SpaceKey: "a", ClientID: 2, OldToken: 2},
		{Kind: DiffMemberAdded, Namespace: "ns", SpaceKey: "a", ClientID: 3, NewToken: 3},
		{Kind: DiffSpaceAdded, Namespace: "ns", SpaceKey: "onlyact", NewVersion: 4},
		{Kind: DiffSpaceRemoved, Namespace: "ns", SpaceKey: "onlyexp", OldVersion: 3},
		{Kind: DiffSpaceVersion, Namespace: "ns", SpaceKey: "v", OldVersion: 1, NewVersion: 2},
		{Kind: DiffReverseToken, Namespace: "ns", SpaceKey: "a", ClientID: 1, OldToken: 1, NewToken: 9},
		{Kind: DiffReverseRemoved, Namespace: "ns", SpaceKey: "b", ClientID: 1, OldToken: 2},
		{Kind: DiffReverseAdded, Namespace: "ns", SpaceKey: "c", ClientID: 1, NewToken: 3},
		{Kind: DiffReverseRemoved, Namespace: "ns", SpaceKey: "a", ClientID: 2, OldToken: 1},
		{Kind: DiffReverseAdded, Namespace: "ns", SpaceKey: "x", ClientID: 3, NewToken: 5},
		{Kind: DiffReverseRemoved, Namespace: "ns", SpaceKey: "z", ClientID: 4, OldToken: 1},
		{Kind: DiffReverseAdded, Namespace: "ns", SpaceKey: "y", ClientID: 5, NewToken: 6},
		{Kind: DiffReverseRemoved, Namespace: "ns", SpaceKey: "tail", ClientID: 6, OldToken: 1},
		{Kind: DiffReverseAdded, Namespace: "ns", SpaceKey: "tail2", ClientID: 7, NewToken: 7},
		{Kind: DiffParentRemoved, Namespace: "ns", Child: "a", OldParent: "p"},
		{Kind: DiffParentChanged, Namespace: "ns", Child: "c", OldParent: "p", NewParent: "q"},
		{Kind: DiffParentAdded, Namespace: "ns", Child: "d", NewParent: "p"},
		{Kind: DiffTombstoneRemoved, Namespace: "ns", SpaceKey: "a", OldVersion: 1},
		{Kind: DiffTombstoneVersion, Namespace: "ns", SpaceKey: "c", OldVersion: 3, NewVersion: 4},
		{Kind: DiffTombstoneAdded, Namespace: "ns", SpaceKey: "d", NewVersion: 5},
	}
	if !reflect.DeepEqual(diff.Entries, want) {
		t.Fatalf("diff entries =\n%#v\nwant\n%#v", diff.Entries, want)
	}
	text := diff.String()
	if text == "equal" {
		t.Fatal("non-empty diff string = equal")
	}
	if len(diff.Entries) != 21 {
		t.Fatalf("entry count = %d, want 21", len(diff.Entries))
	}
}

func TestCompareStatesTailBranches(t *testing.T) {
	// 纯删除/纯新增方向覆盖各组件尾部循环与空集合分支。
	left := StateSnapshot{
		Namespace:  "n",
		Spaces:     []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 1, Token: 1}}}},
		Reverse:    []ClientMemberships{{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "s", Token: 1}}}},
		Parents:    []ParentLink{{Child: "c", Parent: "p"}},
		Tombstones: []Tombstone{{SpaceKey: "gone", Version: 1}},
	}
	right := StateSnapshot{
		Namespace:  "n",
		Spaces:     []SpaceSnapshot{{SpaceKey: "t", Members: []Member{{ClientID: 2, Token: 2}}}},
		Reverse:    []ClientMemberships{{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "t", Token: 2}}}},
		Parents:    []ParentLink{{Child: "d", Parent: "q"}},
		Tombstones: []Tombstone{{SpaceKey: "gone2", Version: 2}},
	}
	diff := CompareStates(left, StateSnapshot{Namespace: "n"})
	if diff.Equal() {
		t.Fatal("removing all must differ")
	}
	for _, kind := range []DiffKind{DiffSpaceRemoved, DiffReverseRemoved, DiffParentRemoved, DiffTombstoneRemoved} {
		found := false
		for _, entry := range diff.Entries {
			if entry.Kind == kind {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %s in %#v", kind, diff.Entries)
		}
	}
	diff = CompareStates(StateSnapshot{Namespace: "n"}, right)
	for _, kind := range []DiffKind{DiffSpaceAdded, DiffReverseAdded, DiffParentAdded, DiffTombstoneAdded} {
		found := false
		for _, entry := range diff.Entries {
			if entry.Kind == kind {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %s in %#v", kind, diff.Entries)
		}
	}
	// 同空间成员尾部循环：expected 多一成员 / actual 多一成员。
	memberRemoved := CompareStates(
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 2}}}}},
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 1, Token: 1}}}}},
	)
	if !reflect.DeepEqual(memberRemoved.Entries, []DiffEntry{{Kind: DiffMemberRemoved, Namespace: "n", SpaceKey: "s", ClientID: 2, OldToken: 2}}) {
		t.Fatalf("member removed tail = %#v", memberRemoved.Entries)
	}
	memberAdded := CompareStates(
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 1, Token: 1}}}}},
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 2}}}}},
	)
	if !reflect.DeepEqual(memberAdded.Entries, []DiffEntry{{Kind: DiffMemberAdded, Namespace: "n", SpaceKey: "s", ClientID: 2, NewToken: 2}}) {
		t.Fatalf("member added tail = %#v", memberAdded.Entries)
	}
	// 同循环内新增分支：actual 成员 ID 更小。
	addedInLoop := CompareStates(
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 3, Token: 3}}}}},
		StateSnapshot{Namespace: "n", Spaces: []SpaceSnapshot{{SpaceKey: "s", Members: []Member{{ClientID: 2, Token: 2}}}}},
	)
	if !reflect.DeepEqual(addedInLoop.Entries, []DiffEntry{
		{Kind: DiffMemberAdded, Namespace: "n", SpaceKey: "s", ClientID: 2, NewToken: 2},
		{Kind: DiffMemberRemoved, Namespace: "n", SpaceKey: "s", ClientID: 3, OldToken: 3},
	}) {
		t.Fatalf("member added in loop = %#v", addedInLoop.Entries)
	}
	// 同一客户端反向关系尾部新增分支。
	reverseTail := CompareStates(
		StateSnapshot{Namespace: "n", Reverse: []ClientMemberships{{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 1}}}}},
		StateSnapshot{Namespace: "n", Reverse: []ClientMemberships{{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 1}, {SpaceKey: "b", Token: 2}}}}},
	)
	if !reflect.DeepEqual(reverseTail.Entries, []DiffEntry{{Kind: DiffReverseAdded, Namespace: "n", SpaceKey: "b", ClientID: 1, NewToken: 2}}) {
		t.Fatalf("reverse added tail = %#v", reverseTail.Entries)
	}
}

func TestCompareStatesDuplicates(t *testing.T) {
	// expected 侧乱序 + 重复空间/成员/反向/父子/墓碑；actual 侧也不同排列。
	expected := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "b", Version: 1, Members: []Member{{ClientID: 2, Token: 20}, {ClientID: 1, Token: 10}, {ClientID: 1, Token: 11}}},
			{SpaceKey: "a", Version: 1, Members: nil},
			{SpaceKey: "b", Version: 2, Members: []Member{{ClientID: 1, Token: 1}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 20}}},
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 11}, {SpaceKey: "b", Token: 10}, {SpaceKey: "a", Token: 5}}},
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 12}, {SpaceKey: "c", Token: 3}}},
		},
		Parents:    []ParentLink{{Child: "b", Parent: "p"}, {Child: "b", Parent: "q"}, {Child: "a", Parent: "p"}},
		Tombstones: []Tombstone{{SpaceKey: "b", Version: 2}, {SpaceKey: "b", Version: 1}, {SpaceKey: "a", Version: 1}},
	}
	actual := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "a", Version: 1, Members: []Member{{ClientID: 9, Token: 9}, {ClientID: 9, Token: 8}, {ClientID: 10, Token: 1}}},
			{SpaceKey: "b", Version: 2, Members: []Member{{ClientID: 1, Token: 1}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a", Token: 5}, {SpaceKey: "c", Token: 3}}},
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 20}}},
		},
		Parents:    []ParentLink{{Child: "a", Parent: "p"}, {Child: "b", Parent: "p"}},
		Tombstones: []Tombstone{{SpaceKey: "a", Version: 1}, {SpaceKey: "b", Version: 1}},
	}
	diff := CompareStates(expected, actual)
	counts := make(map[DiffKind]int)
	for _, entry := range diff.Entries {
		counts[entry.Kind]++
		if entry.String() == "" {
			t.Fatalf("empty string for %+v", entry)
		}
	}
	if counts[DiffDuplicateSpace] != 1 || counts[DiffDuplicateMember] != 2 ||
		counts[DiffDuplicateReverse] != 2 || counts[DiffDuplicateParent] != 1 ||
		counts[DiffDuplicateTombstone] != 1 {
		t.Fatalf("duplicate counts = %#v entries=%#v", counts, diff.Entries)
	}
	if diff.Equal() {
		t.Fatal("duplicate input must not compare equal")
	}

	// 重复语义与排列无关：同样输入的两种排列产生相同条目序列。
	reordered := expected
	reordered.Spaces = []SpaceSnapshot{expected.Spaces[2], expected.Spaces[0], expected.Spaces[1]}
	reordered.Reverse = []ClientMemberships{expected.Reverse[2], expected.Reverse[0], expected.Reverse[1]}
	reordered.Parents = []ParentLink{expected.Parents[2], expected.Parents[1], expected.Parents[0]}
	reordered.Tombstones = []Tombstone{expected.Tombstones[2], expected.Tombstones[0], expected.Tombstones[1]}
	if diff2 := CompareStates(reordered, actual); !reflect.DeepEqual(diff2.Entries, diff.Entries) {
		t.Fatalf("duplicate diff order dependent:\n%#v\n%#v", diff2.Entries, diff.Entries)
	}

	// 双方都含重复（覆盖 actual 侧 normalize 分支）。
	sameDup := CompareStates(expected, expected)
	if sameDup.Equal() {
		t.Fatal("identical duplicate snapshots must not be equal")
	}
}

func TestCompareStatesNormalizeEdgeBranches(t *testing.T) {
	// 非规范反向关系但没有任何成员关系 -> 规范化为空。
	emptyReverse := []ClientMemberships{{ClientID: 1}, {ClientID: 1}}
	normalized, diffs := normalizeReverse(emptyReverse, "ns")
	if normalized != nil || len(diffs) != 0 {
		t.Fatalf("normalizeReverse empty = (%#v,%#v)", normalized, diffs)
	}
	// 单条反向关系直接规范化。
	normalized, diffs = normalizeReverse([]ClientMemberships{{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 1}}}}, "ns")
	if diffs != nil || len(normalized) != 1 || normalized[0].Spaces[0].SpaceKey != "b" {
		t.Fatalf("normalizeReverse canonical = (%#v,%#v)", normalized, diffs)
	}

	// spacesCanonical 各路径。
	if spacesCanonical([]SpaceSnapshot{{SpaceKey: "a"}, {SpaceKey: "a"}}) {
		t.Fatal("duplicate space key considered canonical")
	}
	if spacesCanonical([]SpaceSnapshot{{SpaceKey: "a", Members: []Member{{ClientID: 2}, {ClientID: 1}}}}) {
		t.Fatal("unsorted members considered canonical")
	}
	if !spacesCanonical([]SpaceSnapshot{{SpaceKey: "a", Members: []Member{{ClientID: 1}, {ClientID: 2}}}}) {
		t.Fatal("sorted canonical rejected")
	}
	// reverseCanonical 各路径。
	if reverseCanonical([]ClientMemberships{{ClientID: 1}, {ClientID: 1}}) {
		t.Fatal("duplicate client blocks considered canonical")
	}
	if reverseCanonical([]ClientMemberships{{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "b"}, {SpaceKey: "a"}}}}) {
		t.Fatal("unsorted reverse spaces considered canonical")
	}
	if !reverseCanonical([]ClientMemberships{{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "a"}}}}) {
		t.Fatal("sorted reverse rejected")
	}
	// parentsCanonical / tombstonesCanonical。
	if parentsCanonical([]ParentLink{{Child: "b"}, {Child: "a"}}) {
		t.Fatal("unsorted parents canonical")
	}
	if !parentsCanonical([]ParentLink{{Child: "a"}, {Child: "b"}}) {
		t.Fatal("sorted parents rejected")
	}
	if tombstonesCanonical([]Tombstone{{SpaceKey: "b"}, {SpaceKey: "a"}}) {
		t.Fatal("unsorted tombstones canonical")
	}
	if !tombstonesCanonical([]Tombstone{{SpaceKey: "a"}, {SpaceKey: "b"}}) {
		t.Fatal("sorted tombstones rejected")
	}

	// lessSpaceSnapshot 全比较路径。
	base := SpaceSnapshot{SpaceKey: "a", Version: 1, Members: []Member{{ClientID: 1, Token: 1}}}
	cases := []struct {
		a, b SpaceSnapshot
		want bool
	}{
		{SpaceSnapshot{SpaceKey: "a"}, SpaceSnapshot{SpaceKey: "b"}, true},
		{SpaceSnapshot{SpaceKey: "b"}, SpaceSnapshot{SpaceKey: "a"}, false},
		{SpaceSnapshot{SpaceKey: "a", Version: 1}, SpaceSnapshot{SpaceKey: "a", Version: 2}, true},
		{SpaceSnapshot{SpaceKey: "a", Version: 2}, SpaceSnapshot{SpaceKey: "a", Version: 1}, false},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}, {ClientID: 2}}}, true},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}, {ClientID: 2}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}}}, false},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 2}}}, true},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 2}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1}}}, false},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1, Token: 1}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1, Token: 2}}}, true},
		{SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1, Token: 2}}}, SpaceSnapshot{SpaceKey: "a", Members: []Member{{ClientID: 1, Token: 1}}}, false},
		{base, base, false},
	}
	for i, tc := range cases {
		if got := lessSpaceSnapshot(tc.a, tc.b); got != tc.want {
			t.Fatalf("lessSpaceSnapshot case %d = %v, want %v", i, got, tc.want)
		}
	}

	// 非规范空空间成员归一为 nil；重复成员保留最小 token。
	spaces, diffs := normalizeSpaces([]SpaceSnapshot{{
		SpaceKey: "s",
		Members:  []Member{{ClientID: 2, Token: 9}, {ClientID: 1, Token: 5}, {ClientID: 1, Token: 4}},
	}, {
		SpaceKey: "empty",
		Members:  []Member{},
	}}, "ns")
	if len(diffs) != 1 || diffs[0].Kind != DiffDuplicateMember || diffs[0].OldToken != 4 || diffs[0].NewToken != 5 {
		t.Fatalf("duplicate member normalization diffs = %#v", diffs)
	}
	if len(spaces) != 2 || spaces[0].SpaceKey != "empty" || spaces[0].Members != nil ||
		spaces[1].SpaceKey != "s" || spaces[1].Members[1].ClientID != 2 {
		t.Fatalf("normalized spaces = %#v", spaces)
	}
}

func TestDiffEntryAndResultString(t *testing.T) {
	entries := []DiffEntry{
		{Kind: DiffNamespace, OldNamespace: "a", NewNamespace: "b"},
		{Kind: DiffDuplicateSpace, Namespace: "ns", SpaceKey: "s", OldVersion: 1, NewVersion: 2},
		{Kind: DiffDuplicateMember, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1, NewToken: 2},
		{Kind: DiffDuplicateReverse, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1, NewToken: 2},
		{Kind: DiffDuplicateParent, Namespace: "ns", Child: "c", OldParent: "p", NewParent: "q"},
		{Kind: DiffDuplicateTombstone, Namespace: "ns", SpaceKey: "s", OldVersion: 1, NewVersion: 2},
		{Kind: DiffSpaceAdded, Namespace: "ns", SpaceKey: "s", NewVersion: 1},
		{Kind: DiffSpaceRemoved, Namespace: "ns", SpaceKey: "s", OldVersion: 1},
		{Kind: DiffSpaceVersion, Namespace: "ns", SpaceKey: "s", OldVersion: 1, NewVersion: 2},
		{Kind: DiffMemberAdded, Namespace: "ns", SpaceKey: "s", ClientID: 1, NewToken: 1},
		{Kind: DiffMemberRemoved, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1},
		{Kind: DiffMemberToken, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1, NewToken: 2},
		{Kind: DiffReverseAdded, Namespace: "ns", SpaceKey: "s", ClientID: 1, NewToken: 1},
		{Kind: DiffReverseRemoved, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1},
		{Kind: DiffReverseToken, Namespace: "ns", SpaceKey: "s", ClientID: 1, OldToken: 1, NewToken: 2},
		{Kind: DiffParentAdded, Namespace: "ns", Child: "c", NewParent: "p"},
		{Kind: DiffParentRemoved, Namespace: "ns", Child: "c", OldParent: "p"},
		{Kind: DiffParentChanged, Namespace: "ns", Child: "c", OldParent: "p", NewParent: "q"},
		{Kind: DiffTombstoneAdded, Namespace: "ns", SpaceKey: "s", NewVersion: 1},
		{Kind: DiffTombstoneRemoved, Namespace: "ns", SpaceKey: "s", OldVersion: 1},
		{Kind: DiffTombstoneVersion, Namespace: "ns", SpaceKey: "s", OldVersion: 1, NewVersion: 2},
		{Kind: DiffKind("custom"), Namespace: "ns", SpaceKey: "s"},
	}
	for i, entry := range entries {
		got := entry.String()
		if got == "" || got == "unknown diff" {
			t.Fatalf("entry %d string = %q", i, got)
		}
	}
	result := DiffResult{Entries: entries[:2]}
	text := result.String()
	if text == "equal" || !containsString(text, "\n") || !containsString(text, "namespace") {
		t.Fatalf("DiffResult.String = %q", text)
	}
	if (DiffResult{}).String() != "equal" || !(DiffResult{}).Equal() {
		t.Fatal("empty DiffResult mismatch")
	}
}

func containsString(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestShadowSnapshotConcurrentWithMutations(t *testing.T) {
	m := New()
	for i := 0; i < 4; i++ {
		mustCreateSpace(t, m, fmt.Sprintf("s%d", i))
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				clientID := int64(w%4 + 1)
				spaceKey := fmt.Sprintf("s%d", (w+i)%4)
				switch (w + i) % 9 {
				case 0:
					_ = m.JoinMany(spaceKey, []Member{{ClientID: clientID, Token: uint64(i + 1)}})
				case 1:
					_, _ = m.ExitMany(spaceKey, []int64{clientID})
				case 2:
					_, _ = m.RemoveMembersIfMatch(spaceKey, []Member{{ClientID: clientID, Token: uint64(i + 1)}})
				case 3:
					_ = m.CompareAndSwapMemberToken(spaceKey, clientID, uint64(i), uint64(i+1))
				case 4:
					_ = m.SnapshotState(UnregisteredNamespace)
				case 5:
					_ = m.SnapshotClients()
				case 6:
					_ = m.SnapshotTombstones()
				case 7:
					_, _ = m.Tombstone(spaceKey)
				default:
					_ = m.DeleteSpace(spaceKey)
					_ = m.ClearTombstone(spaceKey)
				}
			}
		}(w)
	}
	var snap StateSnapshot
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			snap = m.SnapshotState(UnregisteredNamespace)
			_ = CompareStates(snap, snap).Equal()
		}
	}()
	wg.Wait()
	if !CompareStates(snap, snap).Equal() {
		t.Fatal("snapshot self compare not equal")
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate error = %v", err)
	}
}

func BenchmarkSnapshotState(b *testing.B) {
	m := New()
	for i := 0; i < 64; i++ {
		spaceKey := fmt.Sprintf("s%d", i%8)
		_ = m.JoinMany(spaceKey, []Member{{ClientID: int64(i + 1), Token: uint64(i + 1)}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.SnapshotState(UnregisteredNamespace)
	}
}

func BenchmarkCompareStatesEqual(b *testing.B) {
	m := New()
	for i := 0; i < 64; i++ {
		spaceKey := fmt.Sprintf("s%d", i%8)
		_ = m.JoinMany(spaceKey, []Member{{ClientID: int64(i + 1), Token: uint64(i + 1)}})
	}
	state := m.SnapshotState(UnregisteredNamespace)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !CompareStates(state, state).Equal() {
			b.Fatal("unexpected diff")
		}
	}
}

func BenchmarkCompareStatesUnsorted(b *testing.B) {
	state := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "b", Members: []Member{{ClientID: 2, Token: 2}, {ClientID: 1, Token: 1}}},
			{SpaceKey: "a", Members: []Member{{ClientID: 3, Token: 3}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 2}}},
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 1}}},
		},
		Parents: []ParentLink{{Child: "b", Parent: "a"}},
	}
	canonical := StateSnapshot{
		Namespace: "ns",
		Spaces: []SpaceSnapshot{
			{SpaceKey: "a", Members: []Member{{ClientID: 3, Token: 3}}},
			{SpaceKey: "b", Members: []Member{{ClientID: 1, Token: 1}, {ClientID: 2, Token: 2}}},
		},
		Reverse: []ClientMemberships{
			{ClientID: 1, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 1}}},
			{ClientID: 2, Spaces: []SpaceMembership{{SpaceKey: "b", Token: 2}}},
		},
		Parents: []ParentLink{{Child: "b", Parent: "a"}},
	}
	if !CompareStates(state, canonical).Equal() {
		b.Fatal("unsorted state not equal to canonical")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !CompareStates(state, canonical).Equal() {
			b.Fatal("unexpected diff")
		}
	}
}

func TestEnsureSpaceAndTombstoneImplicitGuard(t *testing.T) {
	var nilM *Manager
	if err := nilM.EnsureSpace("s"); !errors.Is(err, ErrNilManager) {
		t.Fatalf("nil EnsureSpace err = %v", err)
	}
	m := New()
	for _, key := range []string{"", "  "} {
		if err := m.EnsureSpace(key); !errors.Is(err, ErrInvalidSpace) {
			t.Fatalf("EnsureSpace(%q) err = %v", key, err)
		}
	}
	if err := m.EnsureSpace("s"); err != nil {
		t.Fatalf("EnsureSpace create err = %v", err)
	}
	if err := m.EnsureSpace("s"); err != nil {
		t.Fatalf("EnsureSpace live err = %v", err)
	}
	if !m.HasSpace("s") || m.Len("s") != 0 {
		t.Fatal("EnsureSpace did not create empty live space")
	}
	if _, err := m.JoinAllocated("s", 1); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteSpace("s"); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Tombstone("s"); !ok {
		t.Fatal("tombstone missing after delete")
	}
	// 墓碑阻断隐式登记（Join/JoinAllocated/JoinMany）。
	if err := m.Join("s", 2, 1); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("Join on tombstone err = %v", err)
	}
	if _, err := m.JoinAllocated("s", 2); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("JoinAllocated on tombstone err = %v", err)
	}
	if err := m.JoinMany("s", []Member{{ClientID: 2, Token: 1}}); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("JoinMany on tombstone err = %v", err)
	}
	if _, ok := m.Tombstone("s"); !ok {
		t.Fatal("failed implicit joins must keep tombstone")
	}
	// 显式 EnsureSpace 清除墓碑开启新代。
	if err := m.EnsureSpace("s"); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Tombstone("s"); ok {
		t.Fatal("EnsureSpace did not clear tombstone")
	}
	if m.MemberVersion("s") != 0 {
		t.Fatalf("recreated version = %d, want 0", m.MemberVersion("s"))
	}
	tok, err := m.JoinAllocated("s", 1)
	if err != nil || tok != 1 {
		t.Fatalf("recreated JoinAllocated = (%d,%v), want (1,nil)", tok, err)
	}
	// CreateSpace 对已删除键同样开启新代：先删除再显式 CreateSpace。
	if err := m.DeleteSpace("s"); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateSpace("s"); err != nil {
		t.Fatalf("CreateSpace after delete err = %v", err)
	}
	if _, ok := m.Tombstone("s"); ok || m.MemberVersion("s") != 0 {
		t.Fatalf("CreateSpace after delete kept metadata: %v version=%d", ok, m.MemberVersion("s"))
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
}
