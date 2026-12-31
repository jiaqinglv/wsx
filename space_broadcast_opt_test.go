package ws

import (
	"bytes"
	"errors"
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
	// 向 secondary 追加成员推进其成员版本，使 primary/secondary 版本可区分，
	// 以证明非主同名空间的 shadow 比对读取的是 byName 主指针（secondary）对应键的版本。
	secondaryClient2 := spaceRound2Client(7105)
	if err := secondary.Join(secondaryClient2); err != nil {
		t.Fatal(err)
	}
	drain := testSpaceAdapter(primary)
	primaryToken := testSpaceToken(primary, primaryClient.ID)
	primaryVersion := primary.snapshotMembers()[0].version
	secondarySnap := secondary.snapshotMembers()
	if len(secondarySnap) != 2 {
		t.Fatalf("secondary snapshot members = %d, want 2", len(secondarySnap))
	}
	secondaryVersion := secondarySnap[0].version
	if primaryVersion == secondaryVersion {
		t.Fatalf("primary/secondary versions both %d, want distinct", primaryVersion)
	}
	// 非主同名空间 primary：传 secondary 真实版本 -> mismatch=false；传推进版本 -> mismatch=true。
	current, mismatch := drain.memberStateFor(primary, dupName, primaryClient.ID, primaryClient, primaryToken, secondaryVersion, false)
	if !current || mismatch {
		t.Fatalf("secondary primary shadow state (match) = (%v,%v), want (true,false)", current, mismatch)
	}
	current, mismatch = drain.memberStateFor(primary, dupName, primaryClient.ID, primaryClient, primaryToken, secondaryVersion+1, false)
	if !current || !mismatch {
		t.Fatalf("secondary primary shadow state (mismatch) = (%v,%v), want (true,true)", current, mismatch)
	}
	// 同名主指针 secondary 自身按自身 key 比对：真实版本匹配/推进失配。
	var secondaryClientMember spaceMember
	for _, m := range secondarySnap {
		if m.id == secondaryClient.ID {
			secondaryClientMember = m
		}
	}
	if secondaryClientMember.client != secondaryClient {
		t.Fatalf("secondary member = %+v, want client %p", secondaryClientMember, secondaryClient)
	}
	current, mismatch = drain.memberStateFor(secondary, dupName, secondaryClient.ID, secondaryClient, secondaryClientMember.token, secondaryVersion, false)
	if !current || mismatch {
		t.Fatalf("secondary self shadow state (match) = (%v,%v), want (true,false)", current, mismatch)
	}
	current, mismatch = drain.memberStateFor(secondary, dupName, secondaryClient.ID, secondaryClient, secondaryClientMember.token, secondaryVersion+1, false)
	if !current || !mismatch {
		t.Fatalf("secondary self shadow state (mismatch) = (%v,%v), want (true,true)", current, mismatch)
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

// sboAssertBroadcastFrame 弹出客户端队列帧并断言帧头/版本/类型/payload 字节与规范编码一致。
func sboAssertBroadcastFrame(t *testing.T, c *Client, codec protocol.Codec, wantVersion protocol.CodecVersion, typ ClientMessageType, payload []byte) {
	t.Helper()
	frame := seoPopFrame(t, c)
	want, err := codec.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("encode expected frame: %v", err)
	}
	if !bytes.Equal(frame, want) {
		t.Fatalf("client %d frame = %x, want %x", c.ID, frame, want)
	}
	detected, err := protocol.DetectCodec(frame)
	if err != nil {
		t.Fatalf("client %d detect frame: %v", c.ID, err)
	}
	if detected.Version() != wantVersion {
		t.Fatalf("client %d frame version = %v, want %v", c.ID, detected.Version(), wantVersion)
	}
	gotType, gotPayload, err := detected.DecodeFrame(frame)
	if err != nil {
		t.Fatalf("client %d decode frame: %v", c.ID, err)
	}
	if gotType != typ || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("client %d decoded type=%d payload=%q, want type=%d payload=%q", c.ID, gotType, gotPayload, typ, payload)
	}
	seoNoQueued(t, c)
}

// TestSpaceBroadcastOptEncodedVariants 覆盖全 v1/全 v2/混合（含 nil 客户端成员）分组封帧路径，
// 逐成员断言帧头、协议版本与 payload 字节，而非仅断言无错误。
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
	for _, c := range []*Client{cV1, cV2, cV2b} {
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}
	tokens := make(map[*Client]uint64, 3)
	for _, m := range sp.snapshotMembers() {
		if m.client != nil {
			tokens[m.client] = m.token
		}
	}
	if len(tokens) != 3 {
		t.Fatalf("snapshot tokens = %d, want 3", len(tokens))
	}
	memberOf := func(c *Client) spaceMember {
		return spaceMember{id: c.ID, client: c, token: tokens[c]}
	}

	payload := []byte(`{"k":1}`)
	const msgTyp ClientMessageType = 100
	frameBuf := func() []byte {
		buf := make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+len(payload))
		return append(buf[:protocol.MaxFrameHeaderSize], payload...)
	}

	allV2 := []spaceMember{memberOf(cV2), memberOf(cV2b)}
	if errs := sp.broadcastEncoded(allV2, false, 0, sp.sendPolicy(), msgTyp, frameBuf()); len(errs) != 0 {
		t.Fatalf("all-v2 broadcast errs = %v", errs)
	}
	sboAssertBroadcastFrame(t, cV2, protocol.CodecV2{}, protocol.CodecVersionV2, msgTyp, payload)
	sboAssertBroadcastFrame(t, cV2b, protocol.CodecV2{}, protocol.CodecVersionV2, msgTyp, payload)
	seoNoQueued(t, cV1)

	mixed := []spaceMember{
		{id: 0, client: nil},
		memberOf(cV1),
		memberOf(cV2),
	}
	if errs := sp.broadcastEncoded(mixed, true, 0, sp.sendPolicy(), msgTyp, frameBuf()); len(errs) != 0 {
		t.Fatalf("mixed broadcast errs = %v", errs)
	}
	sboAssertBroadcastFrame(t, cV1, protocol.CodecV1{}, protocol.CodecVersionV1, msgTyp, payload)
	sboAssertBroadcastFrame(t, cV2, protocol.CodecV2{}, protocol.CodecVersionV2, msgTyp, payload)
	seoNoQueued(t, cV2b)

	allV1 := []spaceMember{
		memberOf(cV1),
		{id: 0, client: nil},
	}
	if errs := sp.broadcastEncoded(allV1, true, 0, sp.sendPolicy(), msgTyp, frameBuf()); len(errs) != 0 {
		t.Fatalf("all-v1 broadcast errs = %v", errs)
	}
	sboAssertBroadcastFrame(t, cV1, protocol.CodecV1{}, protocol.CodecVersionV1, msgTyp, payload)
	seoNoQueued(t, cV2)
	seoNoQueued(t, cV2b)
}

// TestSpaceBroadcastOptEmptyOversizeSemantics 覆盖 M5 前置大小校验边界：
// 空空间与非空空间对普遍超限 payload 返回同类 ErrMessageTooLarge；v1/v2 各自上限
// 及合法边界 payload 语义保持不变，且超限时不向任何成员入队。
func TestSpaceBroadcastOptEmptyOversizeSemantics(t *testing.T) {
	v1MaxPayload := protocol.MaxFrameSize - protocol.FrameHeaderSize
	v2MaxPayload := protocol.MaxFrameSize - protocol.FrameHeaderV2Size

	setPayload := func(sp *Space, payload []byte) {
		sp.spaceLock().Lock()
		sp.jsonMarshal = func(any) ([]byte, error) { return payload, nil }
		sp.spaceLock().Unlock()
	}

	empty, err := NewSpace("pf01-m5-empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	// 空空间：v1 上限边界仍成功；超过 v1 上限及 5MB payload 前置返回 ErrMessageTooLarge。
	setPayload(empty, make([]byte, v1MaxPayload))
	if errs := empty.SendAll(0, 100, 1); errs != nil {
		t.Fatalf("empty v1-max boundary errs = %v", errs)
	}
	for _, n := range []int{v1MaxPayload + 1, 5 * 1024 * 1024} {
		setPayload(empty, make([]byte, n))
		errs := empty.SendAll(0, 100, 1)
		if len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
			t.Fatalf("empty payload %d errs = %v, want ErrMessageTooLarge", n, errs)
		}
	}
	// 空空间空 payload 非控制类型仍保持 ErrInvalidMessage 优先级。
	setPayload(empty, []byte{})
	if errs := empty.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("empty zero-payload errs = %v, want ErrInvalidMessage", errs)
	}

	// 非空全 v1 空间：v1 上限 payload（完整帧恰为 MaxFrameSize）仍合法并正确封帧。
	spV1, err := NewSpace("pf01-m5-v1", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(7501)
	setRootClientProtocol(cV1, "v1", false)
	if err := spV1.Join(cV1); err != nil {
		t.Fatal(err)
	}
	v1Payload := make([]byte, v1MaxPayload)
	setPayload(spV1, v1Payload)
	if errs := spV1.SendAll(0, 100, 1); len(errs) != 0 {
		t.Fatalf("v1-max boundary errs = %v", errs)
	}
	frame := seoPopFrame(t, cV1)
	if len(frame) != protocol.MaxFrameSize {
		t.Fatalf("v1-max frame len = %d, want %d", len(frame), protocol.MaxFrameSize)
	}
	detected, err := protocol.DetectCodec(frame)
	if err != nil || detected.Version() != protocol.CodecVersionV1 {
		t.Fatalf("v1-max frame detect = %v/%v", detected, err)
	}
	gotType, gotPayload, err := detected.DecodeFrame(frame)
	if err != nil || gotType != 100 || !bytes.Equal(gotPayload, v1Payload) {
		t.Fatalf("v1-max frame decode type=%d payloadLen=%d err=%v", gotType, len(gotPayload), err)
	}
	seoNoQueued(t, cV1)
	// 非空 v1 空间 +1 字节：与空空间同样返回 ErrMessageTooLarge 且不入队。
	setPayload(spV1, make([]byte, v1MaxPayload+1))
	if errs := spV1.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("v1 oversize errs = %v, want ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, cV1)

	// 非空全 v2 空间：v2 上限（帧长 MaxFrameSize）合法；+1 字节返回 ErrMessageTooLarge。
	spV2, err := NewSpace("pf01-m5-v2", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV2 := round8BufferClient(7502)
	setRootClientProtocol(cV2, "v2", false)
	if err := spV2.Join(cV2); err != nil {
		t.Fatal(err)
	}
	v2Payload := make([]byte, v2MaxPayload)
	setPayload(spV2, v2Payload)
	if errs := spV2.SendAll(0, 100, 1); len(errs) != 0 {
		t.Fatalf("v2-max boundary errs = %v", errs)
	}
	v2Frame := seoPopFrame(t, cV2)
	if len(v2Frame) != protocol.MaxFrameSize {
		t.Fatalf("v2-max frame len = %d, want %d", len(v2Frame), protocol.MaxFrameSize)
	}
	detected, err = protocol.DetectCodec(v2Frame)
	if err != nil || detected.Version() != protocol.CodecVersionV2 {
		t.Fatalf("v2-max frame detect = %v/%v", detected, err)
	}
	gotType, gotPayload, err = detected.DecodeFrame(v2Frame)
	if err != nil || gotType != 100 || !bytes.Equal(gotPayload, v2Payload) {
		t.Fatalf("v2-max frame decode type=%d payloadLen=%d err=%v", gotType, len(gotPayload), err)
	}
	seoNoQueued(t, cV2)
	setPayload(spV2, make([]byte, v2MaxPayload+1))
	if errs := spV2.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("v2 oversize errs = %v, want ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, cV2)
}
