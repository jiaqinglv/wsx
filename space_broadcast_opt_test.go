package ws

import (
	"sync"
	"testing"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

// TestSpaceBroadcastOptMemberStateBranches 覆盖单适配器锁内 shadow 版本比对与成员复核的
// 各分支：空名称、nil 空间、非主同名空间指针、删除标记、nil 客户端与版本失配。
func TestSpaceBroadcastOptMemberStateBranches(t *testing.T) {
	sp, err := NewSpace("pf01-member-state-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(7101)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	a := testSpaceAdapter(sp)
	name := sp.GetName()
	token := testSpaceToken(sp, c.ID)
	snap := sp.snapshotMembers()
	if len(snap) != 1 {
		t.Fatalf("snapshot members = %d, want 1", len(snap))
	}
	version := snap[0].version

	if current, mismatch := a.memberStateFor(sp, "", c.ID, c, token, version, false); current || mismatch {
		t.Fatalf("empty name state = (%v,%v), want (false,false)", current, mismatch)
	}
	if current, mismatch := a.memberStateFor(nil, name, c.ID, c, token, version, false); !current || mismatch {
		t.Fatalf("nil space state = (%v,%v), want (true,false)", current, mismatch)
	}
	if current, mismatch := a.memberStateFor(sp, name, c.ID, c, token, version+1, false); !current || !mismatch {
		t.Fatalf("stale version state = (%v,%v), want (true,true)", current, mismatch)
	}
	if current, mismatch := a.memberStateFor(sp, name, c.ID, c, token, version, true); current || mismatch {
		t.Fatalf("deleted state = (%v,%v), want (false,false)", current, mismatch)
	}
	if current, mismatch := a.memberStateFor(sp, name, c.ID, nil, token, version, false); current || mismatch {
		t.Fatalf("nil client state = (%v,%v), want (false,false)", current, mismatch)
	}

	// 同名第二空间成为 byName 主指针后，非主指针走独立 lookupKey 影子版本分支。
	dupName := "pf01-member-state-dup"
	primary, err := NewSpace(dupName, nil)
	if err != nil {
		t.Fatal(err)
	}
	primaryClient := spaceRound2Client(7102)
	if err := primary.Join(primaryClient); err != nil {
		t.Fatal(err)
	}
	secondary, err := NewSpace(dupName, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondaryClient := spaceRound2Client(7103)
	if err := secondary.Join(secondaryClient); err != nil {
		t.Fatal(err)
	}
	drain := testSpaceAdapter(primary)
	primaryToken := testSpaceToken(primary, primaryClient.ID)
	primaryVersion := primary.snapshotMembers()[0].version
	current, mismatch := drain.memberStateFor(primary, dupName, primaryClient.ID, primaryClient, primaryToken, primaryVersion+5, false)
	if !current || !mismatch {
		t.Fatalf("secondary primary shadow state = (%v,%v), want (true,true)", current, mismatch)
	}

	// 空名空间走 broadcastMemberState 时跳过适配器解析并返回非当前成员。
	unnamed := &Space{spaceMutex: new(sync.RWMutex)}
	probe := spaceRound2Client(7104)
	closing, _, current := unnamed.broadcastMemberState(probe, 0, 0)
	if closing || current {
		t.Fatalf("unnamed broadcast state = closing %v current %v, want false/false", closing, current)
	}
}

// TestSpaceBroadcastOptSnapshotTailAndRealloc 覆盖快照复用缓冲扩容后的旧底层数组清理
// 以及成员收缩时的尾部清理。
func TestSpaceBroadcastOptSnapshotTailAndRealloc(t *testing.T) {
	sp, err := NewSpace("pf01-snap-realloc", nil)
	if err != nil {
		t.Fatal(err)
	}
	clients := make([]*Client, 0, 3)
	for i := 0; i < 3; i++ {
		c := spaceRound2Client(int64(7300 + i))
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	a := testSpaceAdapter(sp)
	staleClient := &Client{ID: 999}
	old := make([]spaceMember, 1, 1)
	old[0] = spaceMember{id: 999, client: staleClient, token: 1}
	out, version := a.snapshotMembersFor(sp, sp.GetName(), old)
	if len(out) != 3 || version == 0 {
		t.Fatalf("grown snapshot len=%d version=%d, want 3/nonzero", len(out), version)
	}
	if old[0].client != nil || old[0].id != 0 || old[0].token != 0 {
		t.Fatalf("detached old buffer retained entry: %+v", old[0])
	}

	if err := sp.DeleteClient(clients[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := sp.DeleteClient(clients[1].ID); err != nil {
		t.Fatal(err)
	}
	oldLen := len(out)
	shrunk, _ := a.snapshotMembersFor(sp, sp.GetName(), out)
	if len(shrunk) != 1 {
		t.Fatalf("shrunk snapshot len=%d, want 1", len(shrunk))
	}
	if len(out) > 0 && &shrunk[0] != &out[0] {
		t.Fatal("shrunk snapshot should reuse destination buffer")
	}
	for i := 1; i < oldLen; i++ {
		if out[i].client != nil || out[i].id != 0 || out[i].token != 0 {
			t.Fatalf("stale tail at %d not cleared: %+v", i, out[i])
		}
	}
}

// TestSpaceBroadcastOptSnapshotPolicy 覆盖单锁成员+策略快照的 nil/空名/已删除分支与策略字段读取。
func TestSpaceBroadcastOptSnapshotPolicy(t *testing.T) {
	var nilSpace *Space
	stale := []spaceMember{{id: 1, client: &Client{ID: 1}, token: 1}}
	out, policy := nilSpace.snapshotMembersPolicyInto(stale)
	if len(out) != 0 || stale[0].client != nil || policy.requireAuth || policy.recheck || policy.auth != nil || policy.version != 0 {
		t.Fatalf("nil space snapshot/policy = len %d stale %+v policy %+v", len(out), stale[0], policy)
	}

	empty := &Space{spaceMutex: new(sync.RWMutex), name: "pf01-policy-empty"}
	stale2 := []spaceMember{{id: 2, client: &Client{ID: 2}, token: 2}}
	out, policy = empty.snapshotMembersPolicyInto(stale2)
	if len(out) != 0 || stale2[0].client != nil || policy.requireAuth || policy.recheck || policy.auth != nil || policy.version != 0 {
		t.Fatalf("empty space snapshot/policy = len %d stale %+v policy %+v", len(out), stale2[0], policy)
	}

	deleted := &Space{spaceMutex: new(sync.RWMutex), name: "pf01-policy-deleted", deleted: true}
	stale3 := []spaceMember{{id: 3, client: &Client{ID: 3}, token: 3}}
	out, policy = deleted.snapshotMembersPolicyInto(stale3)
	if len(out) != 0 || stale3[0].client != nil || policy.requireAuth || policy.recheck || policy.auth != nil || policy.version != 0 {
		t.Fatalf("deleted space snapshot/policy = len %d stale %+v policy %+v", len(out), stale3[0], policy)
	}

	sp, err := NewSpace("pf01-policy-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	auth := func(*Client) bool { return true }
	sp.SetSpaceAuth(auth)
	sp.SetRecheckAuthOnSend(true)
	sp.SetRequireAuth(true)
	out, policy = sp.snapshotMembersPolicyInto(nil)
	if out == nil || len(out) != 0 {
		t.Fatalf("empty policy snapshot = %#v, want non-nil empty", out)
	}
	if !policy.requireAuth || !policy.recheck || policy.auth == nil || policy.version == 0 {
		t.Fatalf("policy snapshot = %+v, want requireAuth/recheck/auth/version set", policy)
	}
}

// TestSpaceBroadcastOptEncodedVariants 覆盖全 v2 与混合（含 nil 客户端成员）分组封帧路径。
func TestSpaceBroadcastOptEncodedVariants(t *testing.T) {
	sp, err := NewSpace("pf01-encoded-variants", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(7401)
	cV2 := round8BufferClient(7402)
	cV2b := round8BufferClient(7403)
	setRootClientProtocol(cV2, "v2", false)
	setRootClientProtocol(cV2b, "v2", false)

	payload := []byte(`{"k":1}`)
	frameBuf := func() []byte {
		buf := make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+len(payload))
		return append(buf[:protocol.MaxFrameHeaderSize], payload...)
	}

	allV2 := []spaceMember{
		{id: cV2.ID, client: cV2},
		{id: cV2b.ID, client: cV2b},
	}
	if errs := sp.broadcastEncoded(allV2, false, 0, sp.sendPolicy(), 100, frameBuf()); len(errs) != 0 {
		t.Fatalf("all-v2 broadcast errs = %v", errs)
	}
	mixed := []spaceMember{
		{id: 0, client: nil},
		{id: cV1.ID, client: cV1},
		{id: cV2.ID, client: cV2},
	}
	if errs := sp.broadcastEncoded(mixed, true, cV1.ID, sp.sendPolicy(), 100, frameBuf()); len(errs) != 0 {
		t.Fatalf("mixed broadcast errs = %v", errs)
	}
	allV1 := []spaceMember{
		{id: cV1.ID, client: cV1},
		{id: 0, client: nil},
	}
	if errs := sp.broadcastEncoded(allV1, true, 0, sp.sendPolicy(), 100, frameBuf()); len(errs) != 0 {
		t.Fatalf("all-v1 broadcast errs = %v", errs)
	}
}
