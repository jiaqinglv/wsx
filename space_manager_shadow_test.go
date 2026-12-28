package ws

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/quick"
	"time"

	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

func resetSpaceManagerShadowGlobals() {
	unregisteredSpaceAdapterMu.Lock()
	unregisteredSpaceAdapterPt.Store(nil)
	unregisteredSpaceAdapterMu.Unlock()
	spaceManagerShadowServers.Store(0)
}

func newSpaceManagerShadowServer(t *testing.T, mode string) *Server {
	t.Helper()
	srv := covManualServer()
	cfg := covValidConfig().Clone()
	cfg.SpaceManagerMode = mode
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config validate: %v", err)
	}
	srv.cfg = cfg
	srv.config = cfg.Clone()
	return srv
}

func shadowServerAdapter(t *testing.T, srv *Server) *spaceManagerAdapter {
	t.Helper()
	a := srv.spaceAdapter()
	if a == nil {
		t.Fatal("space adapter is nil")
	}
	return a
}

func TestSpaceManagerModeParseAndStats(t *testing.T) {
	if got := parseSpaceManagerMode(""); got != spaceManagerModeManager || got.String() != "manager" {
		t.Fatalf("empty mode = %v/%q", got, got.String())
	}
	if got := parseSpaceManagerMode("off"); got != spaceManagerModeOff || got.String() != "off" {
		t.Fatalf("off mode = %v/%q", got, got.String())
	}
	if got := parseSpaceManagerMode("shadow"); got != spaceManagerModeShadow || got.String() != "shadow" {
		t.Fatalf("shadow mode = %v/%q", got, got.String())
	}
	if got := parseSpaceManagerMode("manager"); got != spaceManagerModeManager || got.String() != "manager" {
		t.Fatalf("manager mode = %v/%q", got, got.String())
	}
	if got := parseSpaceManagerMode("unknown"); got != spaceManagerModeManager {
		t.Fatalf("unknown mode = %v, want manager", got)
	}
	var nilSrv *Server
	if nilSrv.spaceManagerMode() != spaceManagerModeOff || nilSrv.spaceAdapter() != nil {
		t.Fatal("nil server mode/adapter mismatch")
	}
	srv := newSpaceManagerShadowServer(t, "manager")
	if srv.spaceManagerMode() != spaceManagerModeManager {
		t.Fatalf("server mode = %v", srv.spaceManagerMode())
	}
	// 诊断模式仍以 Manager 为权威：off/shadow 均创建适配器且不能绕过 Manager。
	for _, mode := range []string{"off", "shadow", "manager"} {
		s := newSpaceManagerShadowServer(t, mode)
		a := shadowServerAdapter(t, s)
		if a == nil || a.manager == nil {
			t.Fatalf("mode %q adapter manager nil", mode)
		}
		sp, _ := NewSpace("mode-room-"+mode, nil)
		if err := s.JoinSpace(sp); err != nil {
			t.Fatalf("mode %q JoinSpace: %v", mode, err)
		}
		c := spaceRound2Client(9001)
		if err := c.JoinSpace(sp); err != nil {
			t.Fatalf("mode %q Join: %v", mode, err)
		}
		if got := a.memberVersion(sp.GetName()); got == 0 {
			t.Fatalf("mode %q authoritative manager version 0", mode)
		}
		if err := c.ExitSpace(sp.GetName()); err != nil {
			t.Fatalf("mode %q Exit: %v", mode, err)
		}
		st := s.Stats()
		if st.SpaceManagerShadowMismatches != 0 {
			t.Fatalf("mode %q mismatches = %d", mode, st.SpaceManagerShadowMismatches)
		}
	}
}

func TestSpaceManagerAuthoritativeLifecycle(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	srv := newSpaceManagerShadowServer(t, "shadow")
	adapter := shadowServerAdapter(t, srv)

	sp, err := NewSpace("room", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	c1 := spaceRound2Client(101)
	c2 := spaceRound2Client(102)
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	got := adapter.snapshotMembers("room")
	if len(got) != 2 || got[0].ClientID != 101 || got[1].ClientID != 102 || got[0].Token == 0 || got[1].Token == 0 {
		t.Fatalf("authoritative members = %+v", got)
	}
	if resolved, ok := adapter.resolveClient(101); !ok || resolved != c1 {
		t.Fatalf("resolveClient(101) = (%p,%v)", resolved, ok)
	}
	if got := adapter.memberVersion("room"); got != sp.MemberVersion() {
		t.Fatalf("memberVersion = %d, want %d", got, sp.MemberVersion())
	}

	// Exit + rejoin 保持 token 单调。
	firstToken := testSpaceToken(sp, c1.ID)
	if err := c1.ExitSpace("room"); err != nil {
		t.Fatal(err)
	}
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	secondToken := testSpaceToken(sp, c1.ID)
	if secondToken <= firstToken {
		t.Fatalf("token not monotonic: %d -> %d", firstToken, secondToken)
	}

	// DeleteClient 与 Server.ExitSpace 均走 Manager。
	if err := sp.DeleteClient(c2.ID); err != nil {
		t.Fatal(err)
	}
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := srv.ExitSpace("room", c2.ID); err != nil {
		t.Fatal(err)
	}
	if err := sp.DeleteClient(9999); err != nil {
		t.Fatal(err)
	}

	// 清空后 Rename。
	if err := c1.ExitSpace("room"); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rename("room2"); err != nil {
		t.Fatal(err)
	}
	if adapter.manager.HasSpace(adapter.key("room")) || !adapter.manager.HasSpace(adapter.key("room2")) {
		t.Fatal("rename did not move Manager key")
	}
	if err := sp.SetName("room2"); err != nil {
		t.Fatalf("idempotent rename err = %v", err)
	}

	// 父子关系设置/清空/环检测。
	parent, _ := NewSpace("parent", nil)
	other, _ := NewSpace("other", nil)
	if err := srv.JoinSpace(parent); err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(other); err != nil {
		t.Fatal(err)
	}
	if err := sp.SetFatherSpaceChecked(parent); err != nil {
		t.Fatal(err)
	}
	sp.SetFatherSpace(parent)
	if p, ok := adapter.manager.Parent(adapter.key("room2")); !ok || p != adapter.key("parent") {
		t.Fatalf("manager parent = (%q,%v)", p, ok)
	}
	if err := parent.SetFatherSpaceChecked(sp); err == nil {
		t.Fatal("cycle SetFatherSpaceChecked should fail")
	}
	parent.SetFatherSpace(parent)
	if err := sp.SetFatherSpaceChecked(nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := adapter.manager.Parent(adapter.key("room2")); ok {
		t.Fatal("parent not cleared")
	}
	// 未注册空间设置父引用后 JoinSpace：注册时建立父子链接并在父空间删除后清理。
	withFather, _ := NewSpace("with-father", nil)
	if err := withFather.SetFatherSpaceChecked(parent); err != nil {
		t.Fatal(err)
	}
	withFather.SetFatherSpace(parent)
	if err := srv.JoinSpace(withFather); err != nil {
		t.Fatal(err)
	}
	if p, ok := adapter.manager.Parent(adapter.key("with-father")); !ok || p != adapter.key("parent") {
		t.Fatalf("JoinSpace parent = (%q,%v)", p, ok)
	}
	otherChild, _ := NewSpace("other-child", nil)
	if err := srv.JoinSpace(otherChild); err != nil {
		t.Fatal(err)
	}
	if err := otherChild.SetFatherSpaceChecked(parent); err != nil {
		t.Fatal(err)
	}
	// 未注册空间 + 跨命名空间父空间父引用安全处理。
	unreg, _ := NewSpace("unreg-parent-link", nil)
	unreg.SetFatherSpace(parent)
	if err := unreg.SetFatherSpaceChecked(parent); err != nil {
		t.Fatal(err)
	}
	if err := srv.DeleteSpace("parent"); err != nil {
		t.Fatal(err)
	}
	if _, ok := adapter.manager.Parent(adapter.key("other-child")); ok {
		t.Fatal("child parent not cleared on DeleteSpace(parent)")
	}

	// 带成员删除空间 -> Manager 墓碑版本 +1。
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	versionBeforeDelete := sp.MemberVersion()
	if err := srv.DeleteSpace("room2"); err != nil {
		t.Fatal(err)
	}
	if got := sp.MemberVersion(); got != versionBeforeDelete+1 {
		t.Fatalf("deleted version = %d, want %d", got, versionBeforeDelete+1)
	}
	tombVersion, ok := adapter.tombstone("room2")
	if !ok || tombVersion != sp.MemberVersion() {
		t.Fatalf("tombstone = (%d,%v), want version %d", tombVersion, ok, sp.MemberVersion())
	}
	if c1.GetSpace("room2") != nil {
		t.Fatal("client still references deleted space")
	}

	// 同名新空间显式新代：清除墓碑后 token/版本从头开始。
	reborn, err := NewSpace("room2", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(reborn); err != nil {
		t.Fatal(err)
	}
	c3 := spaceRound2Client(103)
	if err := c3.JoinSpace(reborn); err != nil {
		t.Fatal(err)
	}
	if got := adapter.memberVersion("room2"); got != 1 || reborn.MemberVersion() != 1 {
		t.Fatalf("reborn version = (%d,%d), want (1,1)", got, reborn.MemberVersion())
	}
	if members := adapter.snapshotMembers("room2"); len(members) != 1 || members[0].Token != 1 {
		t.Fatalf("reborn members = %+v", members)
	}
	if err := c3.ExitSpace("room2"); err != nil {
		t.Fatal(err)
	}
	srv.clearSpaces()

	st := srv.Stats()
	if st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("final mismatches = %d", st.SpaceManagerShadowMismatches)
	}
	if err := adapter.validateManager(); err != nil {
		t.Fatalf("manager validate: %v", err)
	}
}

func TestSpaceManagerUnregisteredAndLockExit(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	unreg := unregisteredSpaceAdapterForShadow()
	if unreg == nil {
		t.Fatal("unregistered adapter nil")
	}
	if again := unregisteredSpaceAdapterForShadow(); again != unreg {
		t.Fatal("unregistered adapter not reused")
	}

	sp, err := NewSpace("unreg", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(201)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if members := unreg.snapshotMembers("unreg"); len(members) != 1 || members[0].ClientID != 201 {
		t.Fatalf("unregistered members = %+v", members)
	}
	if c.GetSpace("unreg") != sp {
		t.Fatal("client reverse link missing")
	}
	if ptrs := unreg.clientSpacePointers(c, nil); len(ptrs) != 1 || ptrs[0] != sp {
		t.Fatalf("client space pointers = %v", ptrs)
	}

	// 持写锁调用 LockExitSpace 避免自锁。
	c.rwMutex.Lock()
	if err := c.LockExitSpace("unreg"); err != nil {
		c.rwMutex.Unlock()
		t.Fatal(err)
	}
	c.rwMutex.Unlock()
	sp.validateShadow()
	if len(unreg.snapshotMembers("unreg")) != 0 {
		t.Fatal("LockExitSpace did not remove Manager membership")
	}

	if err := sp.Rename("unreg2"); err != nil {
		t.Fatal(err)
	}
	if unreg.manager.HasSpace(unreg.key("unreg")) || !unreg.manager.HasSpace(unreg.key("unreg2")) {
		t.Fatal("unregistered rename mismatch")
	}
	sp.markDeleted()
	if version, ok := unreg.tombstone("unreg2"); !ok || version != sp.MemberVersion() {
		t.Fatalf("unregistered tombstone = (%d,%v), want %d", version, ok, sp.MemberVersion())
	}

	sp2, _ := NewSpace("unreg-delete-only", nil)
	c2 := spaceRound2Client(202)
	if err := c2.JoinSpace(sp2); err != nil {
		t.Fatal(err)
	}
	sp2.deleteClientOnly(c2.ID)
	if len(unreg.snapshotMembers("unreg-delete-only")) != 0 {
		t.Fatal("deleteClientOnly Manager removal missing")
	}
}

func TestSpaceManagerAdapterDirectOpsAndEdgeBranches(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	a := newSpaceManagerAdapter("ns")
	sp, _ := NewSpace("direct", nil)
	a.trackSpace(nil)
	a.bindClient(1, nil)
	if c, ok := a.resolveClient(1); ok || c != nil {
		t.Fatal("nil client bound")
	}
	if err := a.manager.Validate(); err != nil {
		t.Fatal(err)
	}
	a.ensureSpace(sp, "direct")
	a.ensureSpace(sp, "direct")
	if a.memberCount("direct") != 0 {
		t.Fatal("direct space should be empty")
	}
	a.join(sp, "direct", spaceRound2Client(1), 1)
	if _, ok := a.resolveClient(1); !ok {
		t.Fatal("resolveClient missing")
	}
	if !a.compareAndSwapToken("direct", 1, 1, 2) {
		t.Fatal("CAS failed")
	}
	if a.compareAndSwapToken("direct", 1, 1, 3) {
		t.Fatal("stale CAS succeeded")
	}
	if a.memberVersion("direct") == 0 || len(a.snapshotMembers("direct")) != 1 {
		t.Fatal("direct snapshot mismatch")
	}
	if !a.setMemberToken("direct", 1, 5) || a.setMemberToken("direct", 99, 5) {
		t.Fatal("setMemberToken result mismatch")
	}
	if c, _, ok := a.memberTarget(sp, "direct", 1); !ok || c == nil {
		t.Fatal("memberTarget nil")
	}
	if _, _, ok := a.memberTarget(sp, "direct", 99); ok {
		t.Fatal("memberTarget missing should false")
	}
	if pc, ok := a.memberPointer("direct", 1); !ok || pc == nil {
		t.Fatal("memberPointer missing")
	}
	if !a.isCurrentMember(sp, "direct", 1, a.clients[1], 5) {
		t.Fatal("isCurrentMember should be true")
	}
	if a.isCurrentMember(sp, "direct", 1, nil, 5) || a.isCurrentMember(sp, "direct", 1, &Client{ID: 1}, 5) {
		t.Fatal("isCurrentMember mismatch should false")
	}
	if !a.deleteClient(1, "direct", 2, false) {
		t.Fatal("deleteClient CAS (no token check) failed")
	}
	a.join(sp, "direct", spaceRound2Client(1), 3)
	if a.removeClient(1) != 1 {
		t.Fatal("removeClient count mismatch")
	}
	a.join(sp, "direct", spaceRound2Client(1), 4)
	if a.closeClient(1) != 1 {
		t.Fatal("closeClient count mismatch")
	}
	if a.removeClient(1) != 0 {
		t.Fatal("removeClient empty count mismatch")
	}
	if st := a.snapshotState(); st.Namespace != "ns" || len(st.Spaces) != 1 {
		t.Fatalf("snapshotState = %+v", st)
	}
	if keys := a.sortedSpaceKeys(); len(keys) != 1 {
		t.Fatalf("sortedSpaceKeys = %v", keys)
	}

	parent, _ := NewSpace("parent", nil)
	a.setParent(sp, "direct", parent, "parent")
	if p, ok := a.manager.Parent(a.key("direct")); !ok || p != a.key("parent") {
		t.Fatalf("setParent = (%q,%v)", p, ok)
	}
	if name, ok := a.parentName("direct"); !ok || name != "parent" {
		t.Fatalf("parentName = (%q,%v)", name, ok)
	}
	if got := a.parentSpace("direct"); got != parent {
		t.Fatalf("parentSpace = %p, want %p", got, parent)
	}
	if !a.clearParent("direct") {
		t.Fatal("clearParent false")
	}
	if a.clearParent("direct") {
		t.Fatal("second clearParent true")
	}
	a.setParent(sp, "direct", nil, "")
	a.setParent(sp, "direct", parent, "parent")
	if err := a.setParentChecked(sp, "direct", sp, "direct"); err == nil {
		t.Fatal("self parent should fail")
	}

	// 删除墓碑 + 新代重新开始 + 版本/墓碑查询。
	a.join(sp, "direct", spaceRound2Client(2), 5)
	versionBefore := a.memberVersion("direct")
	if v, err := a.deleteSpace(sp, "direct"); err != nil || v != versionBefore+1 {
		t.Fatalf("deleteSpace = (%d,%v), want %d", v, err, versionBefore+1)
	}
	if tv, ok := a.tombstone("direct"); !ok || tv != versionBefore+1 {
		t.Fatalf("direct tombstone = (%d,%v)", tv, ok)
	}
	a.ensureSpace(sp, "direct")
	if !a.manager.HasSpace(a.key("direct")) {
		t.Fatal("ensureSpace did not recreate")
	}
	if _, ok := a.tombstone("direct"); ok {
		t.Fatal("tombstone not cleared on explicit ensure")
	}
	a.setParent(sp, "direct", parent, "parent")
	if err := a.validateManager(); err != nil {
		t.Fatal(err)
	}
	if err := a.rename(sp, "direct", "direct2"); err != nil {
		t.Fatal(err)
	}
	if name, ok := a.parentName("direct2"); !ok || name != "parent" {
		t.Fatalf("parent should migrate on rename: (%q,%v)", name, ok)
	}
	if a.clientSpacePointers(nil, nil) != nil {
		t.Fatal("nil client pointers")
	}
	if len(a.clientSpacePointers(&Client{ID: 14}, nil)) != 0 {
		t.Fatal("nil space map pointers")
	}
	// nil 接收者/空键辅助分支。
	var nilSpace *Space
	if _, ok := nilSpace.GetClients().Get(1); ok {
		t.Fatal("nil space clients")
	}
	if nilSpace.GetFatherSpace() != nil || nilSpace.MemberCount() != 0 || nilSpace.HasClient(1) || nilSpace.MemberVersion() != 0 {
		t.Fatal("nil space accessors")
	}
	if a, name := nilSpace.spaceShadowAdapterLocked(); a != nil || name != "" {
		t.Fatal("nil space locked adapter")
	}
	if a, name := nilSpace.spaceShadowAdapterAndName(); a != nil || name != "" {
		t.Fatal("nil space adapter")
	}
	if nilSpace.shadowEnabled() || nilSpace.spaceAdapterFor() != nil {
		t.Fatal("nil space shadow accessors")
	}
	nilSpace.validateShadow()
	if nilSpace.spaceLock() == nil {
		t.Fatal("nil space lock fallback")
	}

	// validateShadow 统计与 nil manager 失配。
	a.validateShadow(nil)
	bad := &spaceManagerAdapter{namespace: "x", spaces: map[*Space]uint64{}, clients: map[int64]*Client{}}
	bad.validateShadow(nil)
	if bad.checks.Load() != 1 || bad.mismatches.Load() != 1 {
		t.Fatalf("nil manager stats = checks %d mismatches %d", bad.checks.Load(), bad.mismatches.Load())
	}
	if got := sortedAdapterClientIDs(map[int64]*Client{2: nil, 1: nil}); len(got) != 2 || got[0] != 1 {
		t.Fatalf("sortedAdapterClientIDs = %v", got)
	}

	// applyConfigSnapshot 正常配置应用。
	cfgSrv := covManualServer()
	cfg := covValidConfig().Clone()
	cfg.SpaceManagerMode = "shadow"
	cfgSrv.config = cfg
	cfgSrv.cfg = nil
	if err := cfgSrv.applyConfigSnapshot(); err != nil {
		t.Fatalf("apply shadow config: %v", err)
	}
	if cfgSrv.spaceMgr.Load() == nil {
		t.Fatal("applyConfigSnapshot did not create adapter")
	}
}

func TestSpaceManagerShadowOptions(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	// shadow 模式 validateShadow 累计 checks，Manager 不变量保持通过。
	srv := newSpaceManagerShadowServer(t, "shadow")
	sp, _ := NewSpace("shadow-check", nil)
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(301)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	sp.validateShadow()
	if !sp.shadowEnabled() {
		t.Fatal("shadow space should report shadowEnabled")
	}
	if st := srv.Stats(); st.SpaceManagerShadowChecks == 0 || st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("shadow stats = %+v", st)
	}
	validateSpaceShadowExited([]*Space{sp, nil})
}

func TestSpaceManagerConcurrentChurnAndBroadcast(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	srv := newSpaceManagerShadowServer(t, "shadow")
	adapter := shadowServerAdapter(t, srv)
	sp, _ := NewSpace("churn", nil)
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	clients := make([]*Client, 6)
	for i := range clients {
		clients[i] = spaceRound2Client(int64(500 + i))
		if err := clients[i].JoinSpace(sp); err != nil {
			t.Fatal(err)
		}
	}
	renSpace, _ := NewSpace("rename-target", nil)
	if err := srv.JoinSpace(renSpace); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			<-start
			for j := 0; j < 20; j++ {
				_ = c.ExitSpace("churn")
				_ = c.JoinSpace(sp)
			}
		}(clients[i])
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		alt := "rename-alt"
		for j := 0; j < 20; j++ {
			_ = renSpace.Rename(alt)
			if alt == "rename-alt" {
				alt = "rename-target"
			} else {
				alt = "rename-alt"
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for j := 0; j < 20; j++ {
			payload := []byte("shadow-broadcast")
			_ = sp.SendAllBytes(0, &payload)
			_ = sp.DeleteClient(int64(500 + j%len(clients)))
		}
	}()
	close(start)
	wg.Wait()
	if err := adapter.validateManager(); err != nil {
		t.Fatalf("manager validate after churn: %v", err)
	}
	if st := srv.Stats(); st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("mismatches after churn = %d", st.SpaceManagerShadowMismatches)
	}
}

func TestSpaceManagerAsyncBroadcastAndClose(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	srv := newSpaceManagerShadowServer(t, "manager")
	cfg := srv.cfg.Clone()
	cfg.SpaceBroadcastAsyncEnabled = true
	cfg.SpaceBroadcastWorkers = 1
	cfg.SpaceBroadcastQueueSize = 16
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv.cfg = cfg
	srv.config = cfg.Clone()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	adapter := shadowServerAdapter(t, srv)
	if st := srv.Stats(); st.SpaceManagerMode != "manager" {
		t.Fatalf("manager stats mode = %q", st.SpaceManagerMode)
	}
	sp, _ := NewSpace("async-room", nil)
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	c := NewWebSocketClient(601, "async-client", "/", PC_WEB, nil, srv)
	testSetClientAuth(c, true)
	srv.clients.Insert(c.ID, c)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	payload := []byte("async-shadow")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "async-room", &payload)
	if err != nil {
		t.Fatal(err)
	}
	if task != nil {
		_, _ = task.Wait(ctx)
	}
	if err := c.Close(); err != nil {
		t.Logf("close with nil conn err = %v", err)
	}
	if c.GetSpace("async-room") != nil || sp.MemberCount() != 0 {
		t.Fatalf("close did not exit spaces: members=%d", sp.MemberCount())
	}
	if st := srv.Stats(); st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("async/close mismatches = %d", st.SpaceManagerShadowMismatches)
	}
	// async close 路径（stop_notify_mode=async）。
	cfg = srv.cfg.Clone()
	cfg.StopNotifyMode = "async"
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv.cfg = cfg
	srv.config = cfg.Clone()
	c2 := NewWebSocketClient(602, "async-close", "/", PC_WEB, nil, srv)
	testSetClientAuth(c2, true)
	srv.clients.Insert(c2.ID, c2)
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c2.Close(); err != nil {
		t.Logf("async close with nil conn err = %v", err)
	}
	if c2.GetSpace("async-room") != nil {
		t.Fatal("async close did not exit spaces")
	}
	if st := srv.Stats(); st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("final mismatches = %d", st.SpaceManagerShadowMismatches)
	}
	// panic 清理路径。
	c3 := NewWebSocketClient(603, "panic-close", "/", PC_WEB, nil, srv)
	testSetClientAuth(c3, true)
	srv.clients.Insert(c3.ID, c3)
	if err := c3.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	conn, _, _, exited := c3.finishCloseAfterPanicLocked(c3.rwMutex)
	if conn != nil || len(exited) != 0 {
		t.Fatalf("finishCloseAfterPanicLocked manager mode conn=%v exited=%d want 0", conn, len(exited))
	}
	validateSpaceShadowExited(exited)
	if st := srv.Stats(); st.SpaceManagerShadowMismatches != 0 {
		t.Fatalf("panic close mismatches = %d", st.SpaceManagerShadowMismatches)
	}
	if err := adapter.validateManager(); err != nil {
		t.Fatal(err)
	}
}

func TestSpaceManagerQuickProperties(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	err := quick.Check(func(ids []int8) bool {
		a := newSpaceManagerAdapter("prop")
		sp, _ := NewSpace("prop-room", nil)
		seen := map[int64]struct{}{}
		for _, raw := range ids {
			id := int64(raw&0x7f) + 1
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			a.join(sp, "prop-room", &Client{ID: id, spaceRefs: NewMap[string, *Space]()}, uint64(id))
		}
		for id := range seen {
			if !a.manager.HasMember(a.key("prop-room"), id) {
				return false
			}
		}
		return a.manager.Validate() == nil && len(a.snapshotMembers("prop-room")) == len(seen)
	}, &quick.Config{MaxCount: 20})
	if err != nil {
		t.Fatalf("quick property failed: %v", err)
	}
	var _ = spacemanager.UnregisteredNamespace
}

func TestShadowRunProtocolAutoOversizedInboundBranch(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)
	srv := covManualServer()
	cfg := covValidConfig().Clone()
	cfg.ProtocolVersion = "auto"
	cfg.MalformedFramePolicy = "lenient"
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv.cfg = cfg
	srv.config = cfg.Clone()
	c := NewWebSocketClient(701, "protocol-auto", "/", PC_WEB, nil, srv)
	testSetClientAuth(c, true)
	frame := make([]byte, 4*1024*1024+8)
	frame[0] = 'W'
	frame[1] = 'S'
	frame[2] = 2
	frame[3] = 0
	frame[4] = 0
	frame[5] = 0
	frame[6] = 0
	frame[7] = 1
	if ok := c.handleMessageWithScope(2, frame, nil, nil); !ok {
		t.Fatal("oversized auto frame should be reported leniently")
	}
}

var _ = errors.Is

func TestSpaceAdapterCoverageEdges(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	z := newSpaceManagerAdapter("z")
	z.spaces = nil
	z.byName = nil
	z.byKey = nil
	z.clients = nil
	z.memberClients = nil
	spz, _ := NewSpace("zero", nil)
	z.ensureSpace(spz, "zero")
	untracked, _ := NewSpace("tracked-later", nil)
	z.trackSpace(untracked)
	z.trackSpace(untracked)
	z.trackSpace(spz)
	z.trackSpace(spz)
	c := spaceRound2Client(1)
	z.bindClient(1, c)
	if got, ok := z.resolveClient(1); !ok || got != c {
		t.Fatalf("resolveClient = (%p,%v)", got, ok)
	}
	if _, ok := z.unkey("bad-key"); ok {
		t.Fatal("unkey bad key should fail")
	}
	spz.spaceMutex.RLock()
	lockedA, lockedName := spz.spaceShadowAdapterLocked()
	spz.spaceMutex.RUnlock()
	if lockedA == nil || lockedName != "zero" {
		t.Fatalf("spaceShadowAdapterLocked = (%p,%q)", lockedA, lockedName)
	}
	z.ensureSpace(spz, "zero")
	if _, err := z.joinAllocated(spz, "zero", nil); err == nil {
		t.Fatal("joinAllocated nil client should error")
	}
	z.join(spz, "zero", nil, 1)
	z.seedMember(spz, "zero", 1, 1, c, false)
	z.seedMember(spz, "zero", 1, 2, c, false) // 重复注入命中 Manager 错误返回
	if rem, _ := z.removeMemberFor(spz, "zero", 1, &Client{ID: 1}, 1, false); rem {
		t.Fatal("wrong client pointer should not remove")
	}
	if rem, _ := z.removeMemberFor(spz, "zero", 1, nil, 1, false); rem {
		t.Fatal("nil client with non-nil pointer should not remove")
	}
	if rem, _ := z.removeMemberFor(spz, "zero", 99, c, 0, false); rem {
		t.Fatal("missing member should not remove")
	}
	if z.removeMember(99, "zero", 0, false) {
		t.Fatal("removeMember missing should false")
	}
	if z.removeMember(1, "zero", 99, true) {
		t.Fatal("removeMember stale token should false")
	}
	if !z.removeMember(1, "zero", 1, true) {
		t.Fatal("removeMember should succeed")
	}
	z.seedMember(spz, "zero", 1, 5, c, false)
	if z.deleteClientOnly("zero", 99) {
		t.Fatal("deleteClientOnly missing should false")
	}
	if !z.deleteClientOnly("zero", 1) {
		t.Fatal("deleteClientOnly should succeed")
	}
	// 直接 Manager 成员（缺少 pointer 条目）走 removeClient client 回退分支。
	c2 := spaceRound2Client(2)
	z.bindClient(2, c2)
	z.mu.Lock()
	z.ensureMapsLocked()
	_ = z.manager.Join(z.key("zero"), encodeManagerClientID(2), 3)
	z.mu.Unlock()
	if got := z.removeClient(2); got != 1 {
		t.Fatalf("removeClient direct = %d, want 1", got)
	}
	// 成员指针为 nil 的 removeMemberFor 成功分支。
	z.seedMember(spz, "zero", 7, 9, nil, false)
	if rem, _ := z.removeMemberFor(spz, "zero", 7, nil, 9, false); !rem {
		t.Fatal("nil pointer member removal should succeed")
	}
	// rename 冲突错误。
	otherSp, _ := NewSpace("other", nil)
	z.ensureSpace(otherSp, "other")
	if err := z.rename(spz, "zero", "other"); !errors.Is(err, spacemanager.ErrSpaceExists) {
		t.Fatalf("rename conflict err = %v", err)
	}
	if z.setMemberToken("missing", 1, 1) {
		t.Fatal("setMemberToken missing space should false")
	}
	// isCurrentMember 空间指针代际不匹配分支。
	spNew, _ := NewSpace("other", nil)
	z.ensureSpace(spNew, "other")
	if z.isCurrentMember(otherSp, "other", 1, c, 0) {
		t.Fatal("stale space generation should not be current")
	}
	if sortedAdapterClientIDs(nil) != nil {
		t.Fatal("sortedAdapterClientIDs nil")
	}
	cp := &Client{ID: 3, spaceRefs: NewMap[string, *Space]()}
	cp.spaceRefs.Set("nil", nil)
	cp.spaceRefs.Set("ok", spz)
	if got := z.clientSpacePointers(cp, nil); len(got) != 1 || got[0] != spz {
		t.Fatalf("clientSpacePointers = %v", got)
	}
}

func TestSpaceRootCoverageEdges(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	// mapSpaceManagerError 全部分支。
	cases := []struct {
		err  error
		want string
	}{
		{spacemanager.ErrSelfParent, "own father"},
		{spacemanager.ErrParentCycle, "cycle"},
		{spacemanager.ErrSpaceDeleted, "deleted"},
		{spacemanager.ErrSpaceNotFound, "not registered"},
		{spacemanager.ErrInvalidSpace, "deleted"},
		{errors.New("other-error"), "other-error"},
	}
	for _, tc := range cases {
		got := mapSpaceManagerError(SPACE_ERROR_JOIN, tc.err)
		if got == nil || !strings.Contains(got.Error(), tc.want) {
			t.Fatalf("mapSpaceManagerError(%v) = %v, want %q", tc.err, got, tc.want)
		}
	}
	m := NewMap[int64, int]()
	m.Set(1, 2)
	if got := snapshotMapInto(m, []int(nil), func(k int64, v int) int { return int(k) + v }); len(got) != 1 || got[0] != 3 {
		t.Fatalf("snapshotMapInto = %v", got)
	}
	// Client GetSpaces/GetSpace nil 分支。
	cMutexNilRefs := &Client{rwMutex: new(sync.RWMutex)}
	if cMutexNilRefs.GetSpaces() != nil || cMutexNilRefs.GetSpace("x") != nil {
		t.Fatal("client nil spaceRefs should return nil")
	}
	sp, _ := NewSpace("client-edge", nil)
	cNoMutex := &Client{spaceRefs: NewMap[string, *Space]()}
	cNoMutex.spaceRefs.Set("x", sp)
	if got := cNoMutex.GetSpaces(); got == nil || got.Len() != 1 {
		t.Fatalf("no-mutex GetSpaces = %v", got)
	}
	if cNoMutex.GetSpace("x") != sp {
		t.Fatal("no-mutex GetSpace mismatch")
	}
	var nilC *Client
	if _, err := nilC.exitSpaceWithLock("x"); err == nil {
		t.Fatal("nil client exitSpaceWithLock should error")
	}
	if _, err := (&Client{}).exitSpaceWithLock("x"); err == nil {
		t.Fatal("nil mutex exitSpaceWithLock should error")
	}
	// deleteMemberSpaceLocked 守卫分支。
	if (&Space{deleted: true, name: "del-guard", spaceMutex: new(sync.RWMutex)}).deleteMemberSpaceLocked(1, nil, 0, false) {
		t.Fatal("deleted space deleteMemberSpaceLocked should false")
	}
	if (&Space{spaceMutex: new(sync.RWMutex)}).deleteMemberSpaceLocked(1, nil, 0, false) {
		t.Fatal("empty name deleteMemberSpaceLocked should false")
	}
	// unicastTarget 空名分支。
	emptyName := &Space{spaceMutex: new(sync.RWMutex)}
	if err := emptyName.Send(1, ClientMessage{Message: &[]byte{1}}); err == nil {
		t.Fatal("empty-name unicast should error")
	}
	// deleteClientNoValidate nil receiver。
	var nilSp *Space
	if nilSp.deleteClientNoValidate(1) {
		t.Fatal("nil space deleteClientNoValidate should false")
	}
	// registeredSpace nil receiver。
	var nilSrv *Server
	if _, ok := nilSrv.registeredSpace("x"); ok {
		t.Fatal("nil server registeredSpace should false")
	}
	// SetFatherSpace 在 Manager 层失败：同名不同指针父空间在 Manager 触发 self-parent 错误，
	// checked 返回映射错误，未 checked 忽略。
	child, _ := NewSpace("father-err-child", nil)
	sameNameParent, _ := NewSpace("father-err-child", nil)
	if err := child.SetFatherSpaceChecked(sameNameParent); err == nil {
		t.Fatal("same-name parent should fail Manager SetParent")
	}
	child.SetFatherSpace(sameNameParent)
	// 未注册空间 Rename 到已存在键（Manager ErrSpaceExists 映射）。
	u1, _ := NewSpace("rename-conflict-a", nil)
	u2, _ := NewSpace("rename-conflict-b", nil)
	cu := spaceRound2Client(777)
	if err := cu.JoinSpace(u2); err != nil {
		t.Fatal(err)
	}
	if err := u1.Rename("rename-conflict-b"); err == nil || !strings.Contains(err.Error(), "space already exists") {
		t.Fatalf("rename conflict err = %v", err)
	}
	// Join adapter ErrMemberExists 分支：客户端反向投影缺失但 Manager 已有成员。
	spDup, _ := NewSpace("dup-adapter-error", nil)
	cd := spaceRound2Client(778)
	if err := cd.JoinSpace(spDup); err != nil {
		t.Fatal(err)
	}
	testDelClientSpaceRef(cd, "dup-adapter-error")
	if err := spDup.Join(cd); err == nil || !strings.Contains(err.Error(), "space already joined") {
		t.Fatalf("duplicate adapter join err = %v", err)
	}
	// Server.ExitSpace 客户端侧失败回退 deleteClientNoValidate 分支。
	srv := covServer()
	spEx, _ := NewSpace("exit-fallback", nil)
	if err := srv.JoinSpace(spEx); err != nil {
		t.Fatal(err)
	}
	ce := spaceRound2Client(779)
	a, _ := spEx.spaceShadowAdapterAndName()
	a.seedMember(spEx, "exit-fallback", ce.ID, 5, ce, false)
	if err := srv.ExitSpace("exit-fallback", ce.ID); err != nil {
		t.Fatal(err)
	}
	if spEx.HasClient(ce.ID) {
		t.Fatal("fallback exit did not remove member")
	}
}
