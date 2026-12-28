package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func spaceRound2Client(id int64) *Client {
	return NewWebSocketClient(id, "round2", "/", PC_WEB, nil, nil)
}

func TestSpaceRound2DeleteClientStaleVersionDoesNotDeleteRejoin(t *testing.T) {
	s, err := NewSpace("stale-version", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(1)
	if err := s.Join(c); err != nil {
		t.Fatal(err)
	}
	oldToken := testSpaceToken(s, c.ID)
	if oldToken == 0 {
		t.Fatal("joined member should have non-zero token")
	}

	// 退出并重新加入后成员关系版本必须变化。
	if err := c.ExitSpace("stale-version"); err != nil {
		t.Fatal(err)
	}
	if err := s.Join(c); err != nil {
		t.Fatal(err)
	}
	newToken := testSpaceToken(s, c.ID)
	if newToken == oldToken {
		t.Fatal("rejoin should allocate new member token")
	}

	// 旧删除（携带旧 token）不得误删重加入的新关系。
	if s.removeMemberIfMatch(c.ID, c, oldToken) {
		t.Fatal("stale remove with old token should not delete rejoined member")
	}
	if cur, ok := s.getClient(c.ID); !ok || cur != c {
		t.Fatal("rejoined membership lost after stale delete")
	}
	if c.GetSpace("stale-version") != s {
		t.Fatal("client side membership lost after stale delete")
	}

	// 正常 DeleteClient 清理新关系，并保持双侧一致。
	if err := s.DeleteClient(c.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.getClient(c.ID); ok {
		t.Fatal("DeleteClient did not remove member")
	}
	if c.GetSpace("stale-version") != nil {
		t.Fatal("DeleteClient did not clean client space map")
	}
	// 重复删除与不存在成员删除安全返回。
	if err := s.DeleteClient(c.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteClient(999999); err != nil {
		t.Fatal(err)
	}
}

func TestSpaceRound2FatherLockAndExitSemantics(t *testing.T) {
	parent, err := NewSpace("father-semantics", nil)
	if err != nil {
		t.Fatal(err)
	}
	child, err := NewSpace("child-semantics", nil)
	if err != nil {
		t.Fatal(err)
	}
	child.SetFatherSpace(parent)
	if child.fatherSpace() != parent {
		t.Fatal("SetFatherSpace/fatherSpace mismatch")
	}

	c := spaceRound2Client(10)
	if err := parent.Join(c); err != nil {
		t.Fatal(err)
	}
	if err := child.Join(c); err != nil {
		t.Fatal(err)
	}

	// 退出子空间只移除子空间成员关系，不得破坏独立父空间成员资格。
	if err := c.ExitSpace(child.GetName()); err != nil {
		t.Fatal(err)
	}
	if c.GetSpace(parent.GetName()) != parent {
		t.Fatal("exiting child removed father from client")
	}
	if _, ok := parent.getClient(c.ID); !ok {
		t.Fatal("exiting child removed client from father")
	}
	if _, ok := child.getClient(c.ID); ok {
		t.Fatal("exiting child did not remove child membership")
	}

	// 并发 FatherSpace 读取/清理/退出/删除不再产生数据竞争。
	for i := 0; i < 32; i++ {
		sp, err := NewSpace("race-child", nil)
		if err != nil {
			t.Fatal(err)
		}
		sp.SetFatherSpace(parent)
		cl := spaceRound2Client(int64(1000 + i))
		if err := sp.Join(cl); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			sp.clearFatherIf(parent)
		}()
		go func() {
			defer wg.Done()
			_ = sp.fatherSpace()
		}()
		go func() {
			defer wg.Done()
			_ = cl.ExitSpace(sp.GetName())
		}()
		go func() {
			defer wg.Done()
			_ = sp.DeleteClient(cl.ID)
		}()
		wg.Wait()
	}
}

func TestSpaceRound2DeleteSpaceAtomicAndLifecycle(t *testing.T) {
	srv := covServer()
	sp, err := NewSpace("atomic-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	existing := spaceRound2Client(20)
	if err := existing.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}

	const joiners = 16
	clients := make([]*Client, 0, joiners)
	for i := 0; i < joiners; i++ {
		clients = append(clients, spaceRound2Client(int64(21+i)))
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			<-start
			_ = c.JoinSpace(sp)
		}(c)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_ = srv.DeleteSpace(sp.GetName())
	}()
	close(start)
	wg.Wait()

	if !sp.isDeleted() {
		t.Fatal("deleted space must be marked deleted")
	}
	if srv.GetSpace(sp.GetName()) != nil {
		t.Fatal("deleted space still present in registry")
	}
	if _, ok := sp.getClient(existing.ID); ok {
		t.Fatal("existing member not cleaned after DeleteSpace")
	}
	if existing.GetSpace(sp.GetName()) != nil {
		t.Fatal("existing client space map not cleaned after DeleteSpace")
	}
	for _, c := range clients {
		if c.GetSpace(sp.GetName()) != nil {
			t.Fatalf("client %d retained deleted space", c.ID)
		}
		if _, ok := sp.getClient(c.ID); ok {
			t.Fatalf("space retained member %d after DeleteSpace", c.ID)
		}
	}

	// 已删除空间不可再 Join/注册/发送。
	if err := spaceRound2Client(99).JoinSpace(sp); err == nil {
		t.Fatal("Join on deleted space should fail")
	}
	if err := srv.JoinSpace(sp); err == nil {
		t.Fatal("Server.JoinSpace should reject deleted space")
	}
	if errs := sp.SendAll(0, covBinaryType, map[string]string{"a": "b"}); len(errs) != 1 || errs[0] == nil || errs[0].Error() != "space is deleted" {
		t.Fatalf("deleted space SendAll errs = %v", errs)
	}
	payload := []byte("x")
	if err := sp.Send(20, ClientMessage{Message: &payload}); err == nil {
		t.Fatal("deleted space Send should error")
	}
	if err := sp.SendBytes(20, &payload); err == nil {
		t.Fatal("deleted space SendBytes should error")
	}
	if err := sp.SendText(20, &payload); err == nil {
		t.Fatal("deleted space SendText should error")
	}
	if err := sp.SendData(20, covBinaryType, "x"); err == nil {
		t.Fatal("deleted space SendData should error")
	}
	if err := srv.DeleteSpace(sp.GetName()); err == nil {
		t.Fatal("double DeleteSpace should error")
	}

	// 父子语义：删除父空间清理当前注册表子空间的 FatherSpace 引用但不级联删除子空间。
	parent, _ := NewSpace("atomic-parent", nil)
	child, _ := NewSpace("atomic-child", nil)
	if err := srv.JoinSpace(parent); err != nil {
		t.Fatal(err)
	}
	child.SetFatherSpace(parent)
	if err := srv.JoinSpace(child); err != nil {
		t.Fatal(err)
	}
	childClient := spaceRound2Client(60)
	if err := child.Join(childClient); err != nil {
		t.Fatal(err)
	}
	if err := srv.DeleteSpace(parent.GetName()); err != nil {
		t.Fatal(err)
	}
	if child.fatherSpace() != nil {
		t.Fatal("child FatherSpace not cleared after parent delete")
	}
	if child.isDeleted() {
		t.Fatal("child should not be cascade-deleted")
	}
	if _, ok := child.getClient(childClient.ID); !ok {
		t.Fatal("child membership should be preserved")
	}
	if err := srv.DeleteSpace(child.GetName()); err != nil {
		t.Fatal(err)
	}

	// 父子同域/自引用/跨 Server 注册校验。
	selfSpace, _ := NewSpace("self-ref", nil)
	selfSpace.SetFatherSpace(selfSpace)
	if selfSpace.fatherSpace() != nil {
		t.Fatal("SetFatherSpace should ignore self reference")
	}
	if err := validateFatherRelation(selfSpace, selfSpace, nil, true); err == nil {
		t.Fatal("self father validation should reject")
	}
	unregisteredChild, _ := NewSpace("orphan-child", nil)
	unregisteredParent, _ := NewSpace("orphan-parent", nil)
	unregisteredChild.SetFatherSpace(unregisteredParent)
	if err := srv.JoinSpace(unregisteredChild); err == nil {
		t.Fatal("child with unregistered father should be rejected")
	}
	srv2 := covServer()
	crossParent, _ := NewSpace("cross-parent", nil)
	if err := srv.JoinSpace(crossParent); err != nil {
		t.Fatal(err)
	}
	if err := srv2.JoinSpace(crossParent); err == nil {
		t.Fatal("space registered on another server should be rejected")
	}
	crossChild, _ := NewSpace("cross-child", nil)
	crossChild.SetFatherSpace(crossParent)
	if err := srv2.JoinSpace(crossChild); err == nil {
		t.Fatal("child with father on another server should be rejected")
	}

	// Stop 会 markDeleted 外部保留的空间引用，之后不可再 Join/Send。
	stopSrv := covServer()
	stopSpace, _ := NewSpace("stop-lifecycle", nil)
	if err := stopSrv.JoinSpace(stopSpace); err != nil {
		t.Fatal(err)
	}
	stopClient := spaceRound2Client(70)
	if err := stopClient.JoinSpace(stopSpace); err != nil {
		t.Fatal(err)
	}
	if err := stopSrv.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !stopSpace.isDeleted() {
		t.Fatal("Stop should mark retained space deleted")
	}
	if stopClient.GetSpace(stopSpace.GetName()) != nil {
		t.Fatal("Stop clearSpaces should detach client membership")
	}
	if err := spaceRound2Client(71).JoinSpace(stopSpace); err == nil {
		t.Fatal("Join on stopped space should fail")
	}
	if errs := stopSpace.SendAll(0, covBinaryType, "x"); len(errs) != 1 {
		t.Fatalf("SendAll on stopped space errs = %v", errs)
	}
	if err := stopSpace.SendData(70, covBinaryType, "x"); err == nil {
		t.Fatal("SendData on stopped space should error")
	}
}

func TestSpaceRound2AuthPolicyAndRevocation(t *testing.T) {
	// nil auth 为显式开放路径。
	openSpace, err := NewSpace("open-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if openSpace.RequireAuth() {
		t.Fatal("NewSpace with nil auth should be explicit open")
	}
	openClient := spaceRound2Client(30)
	if err := openSpace.Join(openClient); err != nil {
		t.Fatalf("open space Join failed: %v", err)
	}

	// 非空 SpaceAuth 默认要求已认证。
	var allowed atomic.Bool
	allowed.Store(true)
	authSpace, err := NewSpace("auth-space", func(*Client) bool { return allowed.Load() })
	if err != nil {
		t.Fatal(err)
	}
	if !authSpace.RequireAuth() {
		t.Fatal("space with auth callback should require authentication by default")
	}
	unauth := spaceRound2Client(31)
	if err := authSpace.Join(unauth); err == nil {
		t.Fatal("unauthenticated client should be rejected")
	}
	authClient := spaceRound2Client(32)
	authClient.SetAuth(true)
	if err := authSpace.Join(authClient); err != nil {
		t.Fatalf("authenticated Join failed: %v", err)
	}

	// 可通过 SetRequireAuth 显式关闭 IsAuthenticated 前置要求，SpaceAuth 仍执行。
	openWithCallback, _ := NewSpace("open-with-callback", func(*Client) bool { return true })
	openWithCallback.SetRequireAuth(false)
	if openWithCallback.RequireAuth() {
		t.Fatal("SetRequireAuth(false) should disable require auth")
	}
	if err := openWithCallback.Join(spaceRound2Client(33)); err != nil {
		t.Fatalf("explicit open callback space Join failed: %v", err)
	}

	// SpaceAuth panic 隔离（已认证客户端才进入回调）。
	panicSpace, _ := NewSpace("panic-auth", func(*Client) bool { panic("boom") })
	panicClient := spaceRound2Client(34)
	panicClient.SetAuth(true)
	if err := panicSpace.Join(panicClient); err == nil {
		t.Fatal("panicking SpaceAuth should reject Join")
	}
	if _, ok := panicSpace.getClient(panicClient.ID); ok {
		t.Fatal("panicking SpaceAuth must not insert member")
	}
	if panicClient.GetSpace(panicSpace.GetName()) != nil {
		t.Fatal("panicking SpaceAuth must not write client space")
	}

	// 权限撤销：requireAuth 下 IsAuth=false 会阻止发送；开启 recheck 后回调拒绝阻止发送。
	if err := authSpace.SendData(authClient.ID, covBinaryType, map[string]string{"k": "v"}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("send with nil conn err = %v, want ErrClientClosed", err)
	}
	authSpace.SetRecheckAuthOnSend(true)
	allowed.Store(false)
	if err := authSpace.SendData(authClient.ID, covBinaryType, map[string]string{"k": "v"}); err == nil || err.Error() != "auth verifiy error" {
		t.Fatalf("recheck denied unicast err = %v", err)
	}
	if errs := authSpace.SendAll(0, covBinaryType, map[string]string{"k": "v"}); len(errs) != 1 || errs[0].Error() != "auth verifiy error" {
		t.Fatalf("recheck denied broadcast errs = %v", errs)
	}
	allowed.Store(true)
	if err := authSpace.SendData(authClient.ID, covBinaryType, map[string]string{"k": "v"}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("recheck allowed send err = %v, want ErrClientClosed", err)
	}
	authSpace.SetRecheckAuthOnSend(false)
	authClient.SetAuth(false)
	if err := authSpace.SendData(authClient.ID, covBinaryType, map[string]string{"k": "v"}); err == nil || err.Error() != "client is not authenticated" {
		t.Fatalf("revoked auth send err = %v", err)
	}
	if errs := authSpace.SendAll(0, covBinaryType, map[string]string{"k": "v"}); len(errs) != 1 || errs[0].Error() != "client is not authenticated" {
		t.Fatalf("revoked auth broadcast errs = %v", errs)
	}

	// SetSpaceAuth 并发安全更新并在后续 Join 生效。
	raceSpace, _ := NewSpace("race-auth", func(*Client) bool { return false })
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		raceSpace.SetSpaceAuth(func(*Client) bool { return true })
	}()
	go func() {
		defer wg.Done()
		_ = raceSpace.authFunc()
	}()
	wg.Wait()
}

func TestSpaceRound2BroadcastContractsAndMembershipSnapshot(t *testing.T) {
	s, err := NewSpace("contract-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	sender := spaceRound2Client(40)
	closed := &Client{ID: 41, rwMutex: new(sync.RWMutex), spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CLOSED, false, false, "")}
	setRootClientProtocol(closed, "v1", false)
	if err := s.Join(sender); err != nil {
		t.Fatal(err)
	}
	// 直接插入关闭成员覆盖广播静默跳过语义。
	testSeedSpaceMember(s, closed.ID, closed)

	// nil payload / 无效类型前置校验：与成员数无关，只返回一条错误。
	if errs := s.SendAllBytes(0, nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAllBytes nil errs = %v", errs)
	}
	if errs := s.SendAllText(0, nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAllText nil errs = %v", errs)
	}
	if errs := s.SendAll(0, 0, map[string]string{"k": "v"}); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAll invalid type errs = %v", errs)
	}
	if errs := s.SendAll(sender.ID, covBinaryType, map[string]string{"k": "v"}); len(errs) != 0 {
		t.Fatalf("broadcast to closed-only member errs = %v", errs)
	}
	if errs := s.SendAllBytes(0, nil); len(errs) != 1 {
		t.Fatalf("nil payload error count must be independent of members: %v", errs)
	}
	payload := []byte("x")
	if err := s.SendBytes(closed.ID, &payload); err == nil || err.Error() != "client is close" {
		t.Fatalf("unicast closed err = %v", err)
	}
	if err := s.SendData(closed.ID, covBinaryType, "x"); err == nil || err.Error() != "client is close" {
		t.Fatalf("unicast closed data err = %v", err)
	}

	// 空成员空间 nil payload 同样前置校验。
	empty, _ := NewSpace("empty-contract", nil)
	if errs := empty.SendAllBytes(0, nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("empty SendAllBytes nil errs = %v", errs)
	}
	if errs := empty.SendAll(0, 0, nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("empty SendAll invalid type errs = %v", errs)
	}

	// 成员快照带版本：快照后退出/重加入，旧快照不再命中新成员关系。
	snapSpace, _ := NewSpace("snapshot-space", nil)
	c := spaceRound2Client(42)
	if err := snapSpace.Join(c); err != nil {
		t.Fatal(err)
	}
	members := snapSpace.snapshotMembers()
	if len(members) != 1 || !snapSpace.isCurrentMember(members[0].client, members[0].token) {
		t.Fatal("fresh member snapshot should be current")
	}
	if err := c.ExitSpace(snapSpace.GetName()); err != nil {
		t.Fatal(err)
	}
	if snapSpace.isCurrentMember(members[0].client, members[0].token) {
		t.Fatal("old snapshot should not match after exit")
	}
	if err := snapSpace.Join(c); err != nil {
		t.Fatal(err)
	}
	if snapSpace.isCurrentMember(members[0].client, members[0].token) {
		t.Fatal("old snapshot should not match rejoined member with new token")
	}

	// 慢消费者（队列字节超限）错误按收件人聚合，且沿用丢弃计数。
	conn, peer := spaceDesignNewWSPair(t)
	slow := NewWebSocketClient(43, "slow", "/", PC_WEB, conn, nil)
	slow.localBudget.SetLimit(1)
	t.Cleanup(func() {
		_ = slow.Close()
		_ = peer.Close()
	})
	slowSpace, _ := NewSpace("slow-space", nil)
	if err := slowSpace.Join(slow); err != nil {
		t.Fatal(err)
	}
	big := []byte("payload-too-large")
	if errs := slowSpace.SendAllBytes(0, &big); len(errs) != 1 || !errors.Is(errs[0], ErrQueuedBytesExceeded) {
		t.Fatalf("slow consumer broadcast errs = %v", errs)
	}
	if slow.DroppedMessageCount() != 1 {
		t.Fatalf("slow consumer dropped count = %d, want 1", slow.DroppedMessageCount())
	}

	// Server 层前置校验：无效类型返回单项错误。
	srv := covServer()
	if err := srv.JoinSpace(s); err != nil {
		t.Fatal(err)
	}
	if errs := srv.SendAllSpace(s.GetName(), 0, nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("Server.SendAllSpace invalid type errs = %v", errs)
	}
	if err := srv.SendClient(s.GetName(), closed.ID, 0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Server.SendClient invalid type err = %v", err)
	}
}
