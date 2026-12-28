package ws

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

// ==================== 白盒测试 helper ====================
// 本文件只新增 helper 与自测，不迁移其他既有测试。读取优先使用 Snapshot/访问器；
// 写 helper 在对应的 Client.rwMutex / Space.spaceMutex / ServerMutex 内操作。

// testMutateClient 在 Client 锁内执行 fn（nil 安全），统一保护 RWMutex 与 HeartbeatTimeRWMutex。
func testMutateClient(c *Client, fn func(*Client)) {
	if c == nil || fn == nil {
		return
	}
	if c.rwMutex != nil {
		c.rwMutex.Lock()
		defer c.rwMutex.Unlock()
	}
	fn(c)
}

// testSpaceMembers 返回空间成员快照（优先走 SnapshotMembers 访问器）。
func testSpaceMembers(s *Space) []MemberSnapshot {
	if s == nil {
		return nil
	}
	return s.SnapshotMembers()
}

// testSpaceAdapter 返回空间当前所属适配器（nil 安全）。
func testSpaceAdapter(s *Space) *spaceManagerAdapter {
	if s == nil {
		return nil
	}
	a, _ := s.spaceShadowAdapterAndName()
	return a
}

// testSeedSpaceMemberAt 通过权威 Manager 注入成员及指针（测试白盒 helper，绕过认证）；
// token 为显式成员版本，client 可为 nil 用于构造缺失客户端指针条目。
func testSeedSpaceMemberAt(s *Space, id int64, token uint64, c *Client) {
	if s == nil {
		return
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return
	}
	a.seedMember(s, name, id, token, c, true)
}

// testSeedSpaceMember 通过权威 Manager 注入成员（显式 token=0，匹配旧 Map.Insert 无 token 语义）。
func testSeedSpaceMember(s *Space, id int64, c *Client) {
	testSeedSpaceMemberAt(s, id, 0, c)
}

// testSpaceToken 返回空间内指定成员的当前 token（不存在返回 0）。
func testSpaceToken(s *Space, id int64) uint64 {
	if s == nil {
		return 0
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return 0
	}
	token, _ := a.manager.MemberToken(a.key(name), id)
	return token
}

// testSpaceHasMember 判断空间内指定成员是否存在（经由 Manager）。
func testSpaceHasMember(s *Space, id int64) bool {
	if s == nil {
		return false
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return false
	}
	return a.manager.HasMember(a.key(name), id)
}

// testSpaceMemberTokenCount 返回空间内成员 token 数量（经由 Manager 快照）。
func testSpaceMemberTokenCount(s *Space) int {
	if s == nil {
		return 0
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return 0
	}
	return len(a.manager.SnapshotMembers(a.key(name)))
}

// testReplaceMemberTokens 通过 Manager 原子替换现有成员 token（nil 表示全部置 0，拷贝输入）。
func testReplaceMemberTokens(s *Space, tokens map[int64]uint64) {
	if s == nil {
		return
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(s, name)
	key := a.key(name)
	snap, ok := a.manager.SnapshotSpace(key)
	if !ok {
		return
	}
	desired := make([]spacemanager.Member, 0, len(snap.Members))
	for _, m := range snap.Members {
		token := uint64(0)
		if tokens != nil {
			token = tokens[m.ClientID]
		}
		desired = append(desired, spacemanager.Member{ClientID: m.ClientID, Token: token})
	}
	_, _ = a.manager.ReplaceMembers(key, desired)
}

// testSetMemberToken 通过 Manager 设置单个成员 token；成员不存在时按 nil 客户端注入。
func testSetMemberToken(s *Space, id int64, token uint64) {
	if s == nil {
		return
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(s, name)
	key := a.key(name)
	if !a.manager.HasMember(key, id) {
		if err := a.manager.Join(key, id, token); err == nil {
			if a.memberClients[key] == nil {
				a.memberClients[key] = make(map[int64]*Client)
			}
			a.memberClients[key][id] = nil
		}
		return
	}
	snap, ok := a.manager.SnapshotSpace(key)
	if !ok {
		return
	}
	desired := make([]spacemanager.Member, 0, len(snap.Members))
	for _, m := range snap.Members {
		if m.ClientID == id {
			m.Token = token
		}
		desired = append(desired, m)
	}
	_, _ = a.manager.ReplaceMembers(key, desired)
}

// testSetSpaceDeleted 在 SpaceMutex 写锁内设置本地删除标记（仅白盒观测 helper）。
func testSetSpaceDeleted(s *Space, deleted bool) {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	s.deleted = deleted
	mu.Unlock()
}

// testSetClientSpaceRefsNil 清空客户端反向指针投影（模拟关闭/无空间状态）。
func testSetClientSpaceRefsNil(c *Client) {
	if c == nil {
		return
	}
	if c.rwMutex != nil {
		c.rwMutex.Lock()
		c.spaceRefs = nil
		c.rwMutex.Unlock()
		return
	}
	c.spaceRefs = nil
}

// testSetClientSpaceRef 设置客户端反向指针投影条目（白盒）。
func testSetClientSpaceRef(c *Client, name string, sp *Space) {
	if c == nil {
		return
	}
	if c.spaceRefs == nil {
		c.spaceRefs = NewMap[string, *Space]()
	}
	c.spaceRefs.Set(name, sp)
}

// testDelClientSpaceRef 删除客户端反向指针投影条目（白盒）。
func testDelClientSpaceRef(c *Client, name string) {
	if c == nil || c.spaceRefs == nil {
		return
	}
	c.spaceRefs.Del(name)
}

// testSetSpaceMemberClientPointer 仅替换空间成员指针解析表中的客户端指针（不改 Manager 成员关系）。
func testSetSpaceMemberClientPointer(s *Space, id int64, c *Client) {
	if s == nil {
		return
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return
	}
	a.mu.Lock()
	key := a.key(name)
	if a.memberClients[key] == nil {
		a.memberClients[key] = make(map[int64]*Client)
	}
	a.memberClients[key][id] = c
	a.mu.Unlock()
}

// testAddServerSpace 在 ServerMutex 写锁内向注册表注入空间（白盒 helper，绕过 JoinSpace 校验）。
func testAddServerSpace(srv *Server, name string, sp *Space) {
	if srv == nil {
		return
	}
	srv.spacesMu.Lock()
	if srv.spaces == nil {
		srv.spaces = NewMap[string, *Space]()
	}
	srv.spaces.Set(name, sp)
	srv.spacesMu.Unlock()
}

// testSetServerSpacesMap 在 ServerMutex 写锁内替换空间注册表指针（白盒 helper）。
func testSetServerSpacesMap(srv *Server, spaces *Map[string, *Space]) {
	if srv == nil {
		return
	}
	srv.spacesMu.Lock()
	srv.spaces = spaces
	srv.spacesMu.Unlock()
}

// testDelServerSpace 在 ServerMutex 写锁内删除注册表空间条目（白盒 helper）。
func testDelServerSpace(srv *Server, name string) {
	if srv == nil {
		return
	}
	srv.spacesMu.Lock()
	if srv.spaces != nil {
		srv.spaces.Del(name)
	}
	srv.spacesMu.Unlock()
}

// testSpaceMemberTokenMap 返回空间成员 ID -> token 的只读副本（Manager 快照）。
func testSpaceMemberTokenMap(s *Space) map[int64]uint64 {
	out := map[int64]uint64{}
	if s == nil {
		return out
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return out
	}
	for _, m := range a.manager.SnapshotMembers(a.key(name)) {
		out[m.ClientID] = m.Token
	}
	return out
}

// testSpaceOwner 返回空间当前 owner（走 GetOwner 访问器，nil 安全）。
func testSpaceOwner(s *Space) *Server {
	if s == nil {
		return nil
	}
	return s.GetOwner()
}

// testSpaceMemberVersion 返回空间成员/删除版本（走 MemberVersion 访问器，nil 安全）。
func testSpaceMemberVersion(s *Space) uint64 {
	if s == nil {
		return 0
	}
	return s.MemberVersion()
}

// testServerClients 返回 Server clients 注册表快照（走 SnapshotClients 访问器，nil 安全）。
func testServerClients(srv *Server) []*Client {
	if srv == nil {
		return nil
	}
	return srv.SnapshotClients()
}

// testServerSpaces 返回 Server spaces 注册表快照（走 SnapshotSpaces 访问器，nil 安全）。
func testServerSpaces(srv *Server) []*Space {
	if srv == nil {
		return nil
	}
	return srv.SnapshotSpaces()
}

// testRiskState 是 testRiskSnapshot 返回的只读聚合状态，便于白盒测试校验服务端
// 注册表与空间成员/版本快照是否自洽。
type testRiskState struct {
	Server  ServerSnapshot
	Spaces  []SpaceSnapshot
	Clients []*Client
}

// testRiskSnapshot 在无任何写锁的前提下聚合 Server/Space 只读快照（nil 安全）。
func testRiskSnapshot(srv *Server) testRiskState {
	state := testRiskState{Server: srv.Snapshot()}
	state.Clients = state.Server.Clients
	for _, sp := range state.Server.Spaces {
		if sp != nil {
			state.Spaces = append(state.Spaces, sp.Snapshot())
		}
	}
	return state
}

// testAssertSpaceInvariants 用只读快照/访问器校验空间成员、版本、删除、owner 与反向索引一致。
func testAssertSpaceInvariants(t *testing.T, srv *Server, spaces ...*Space) {
	t.Helper()
	for _, sp := range spaces {
		if sp == nil {
			continue
		}
		snap := sp.Snapshot()
		name := snap.SpaceKey
		if name == "" {
			t.Fatal("space snapshot has empty SpaceKey")
		}
		if got := sp.MemberVersion(); got != snap.Version {
			t.Fatalf("space %q MemberVersion=%d snapshot=%d", name, got, snap.Version)
		}
		if got := sp.IsDeleted(); got != snap.Deleted {
			t.Fatalf("space %q IsDeleted=%v snapshot=%v", name, got, snap.Deleted)
		}
		if got := sp.GetOwner(); got != snap.Owner {
			t.Fatalf("space %q GetOwner=%p snapshot=%p", name, got, snap.Owner)
		}
		if got := sp.RequireAuth(); got != snap.RequireAuth {
			t.Fatalf("space %q RequireAuth=%v snapshot=%v", name, got, snap.RequireAuth)
		}
		if got := sp.RecheckAuthOnSend(); got != snap.RecheckAuthOnSend {
			t.Fatalf("space %q RecheckAuthOnSend=%v snapshot=%v", name, got, snap.RecheckAuthOnSend)
		}
		if got := sp.MemberCount(); got != len(snap.Members) {
			t.Fatalf("space %q MemberCount=%d snapshot members=%d", name, got, len(snap.Members))
		}
		seenTokens := make(map[uint64]int64, len(snap.Members))
		nonNilClients := 0
		for i, member := range snap.Members {
			if i > 0 && snap.Members[i-1].ClientID >= member.ClientID {
				t.Fatalf("space %q snapshot members not sorted by ClientID: %+v", name, snap.Members)
			}
			if member.Client == nil {
				t.Fatalf("space %q member %d has nil client", name, member.ClientID)
			}
			if member.Token == 0 {
				t.Fatalf("space %q member %d has zero token", name, member.ClientID)
			}
			if prev, dup := seenTokens[member.Token]; dup {
				t.Fatalf("space %q duplicate token %d for %d and %d", name, member.Token, prev, member.ClientID)
			}
			seenTokens[member.Token] = member.ClientID
			if !sp.HasClient(member.ClientID) {
				t.Fatalf("space %q HasClient(%d)=false", name, member.ClientID)
			}
			if got := member.Client.GetSpace(name); got != sp {
				t.Fatalf("space %q member %d client reverse link=%p want=%p", name, member.ClientID, got, sp)
			}
			nonNilClients++
		}
		if got := len(sp.SnapshotClients()); got != nonNilClients {
			t.Fatalf("space %q SnapshotClients=%d want=%d", name, got, nonNilClients)
		}
		father := sp.GetFatherSpace()
		if father == nil {
			if snap.ParentName != "" {
				t.Fatalf("space %q ParentName=%q without father", name, snap.ParentName)
			}
		} else if got := father.GetName(); got != snap.ParentName {
			t.Fatalf("space %q ParentName=%q want=%q", name, snap.ParentName, got)
		}
		if srv != nil && snap.Owner != nil && snap.Owner != srv {
			t.Fatalf("space %q owner=%p want server=%p", name, snap.Owner, srv)
		}
	}
	if srv != nil {
		for _, sp := range testServerSpaces(srv) {
			if sp == nil {
				t.Fatal("SnapshotSpaces contains nil")
			}
			snap := sp.Snapshot()
			if snap.SpaceKey == "" {
				t.Fatal("SnapshotSpaces contains empty name")
			}
			if snap.Owner != srv {
				t.Fatalf("registered space %q owner=%p want=%p", snap.SpaceKey, snap.Owner, srv)
			}
			if !srv.HasSpace(snap.SpaceKey) {
				t.Fatalf("registered space %q missing from server", snap.SpaceKey)
			}
		}
		for _, client := range testServerClients(srv) {
			if client == nil {
				t.Fatal("SnapshotClients contains nil")
			}
		}
	}
}

// ==================== 根包只读访问器/快照自测 ====================

func whiteboxTestClient(id int64) *Client {
	c := &Client{ID: id, Path: "/wb", RemoteAddr: "127.0.0.1:1000", RealRemoteAddr: "10.0.0.1:2000", Type: PC_WEB, conn: &websocket.Conn{}, ConnectTime: time.Unix(100, 0), rwMutex: new(sync.RWMutex), spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CONNECTED, true, (&websocket.Conn{} != nil), "wb", time.Unix(200, 0))}
	c.setIdentityFields(func(*clientstate.IdentityFields) {})
	return c
}

func TestWhiteboxClientPathAndRealRemoteAddrAccessors(t *testing.T) {
	var nilClient *Client
	if got := nilClient.GetPath(); got != "" {
		t.Fatalf("nil Client GetPath = %q", got)
	}
	if got := nilClient.GetRealRemoteAddr(); got != "" {
		t.Fatalf("nil Client GetRealRemoteAddr = %q", got)
	}

	// 无锁手工客户端走直接读取分支。
	unlocked := &Client{Path: "/direct", RealRemoteAddr: "192.0.2.1:443"}
	if got := unlocked.GetPath(); got != "/direct" {
		t.Fatalf("unlocked GetPath = %q", got)
	}
	if got := unlocked.GetRealRemoteAddr(); got != "192.0.2.1:443" {
		t.Fatalf("unlocked GetRealRemoteAddr = %q", got)
	}

	// 加锁客户端正常读取与快照一致。
	client := whiteboxTestClient(12)
	if got := client.GetPath(); got != "/wb" {
		t.Fatalf("locked GetPath = %q", got)
	}
	if got := client.GetRealRemoteAddr(); got != "10.0.0.1:2000" {
		t.Fatalf("locked GetRealRemoteAddr = %q", got)
	}
	snap := client.Snapshot()
	if snap.Path != "/wb" || snap.RealRemoteAddr != "10.0.0.1:2000" {
		t.Fatalf("Client Snapshot path/realRemote = %+v", snap)
	}

	// testMutateClient：空值安全、锁内修改、无锁直接修改与心跳字段保护。
	testMutateClient(nil, func(*Client) { t.Fatal("nil client fn should not run") })
	testMutateClient(client, nil)
	ran := false
	unlockedHeartbeat := &Client{connState: testClientConnState(NO_CONN, false, false, "")}
	testMutateClient(unlockedHeartbeat, func(c *Client) { ran = true; c.Path = "/hb" })
	if !ran || unlockedHeartbeat.GetPath() != "/hb" {
		t.Fatalf("unlocked testMutateClient path=%q ran=%v", unlockedHeartbeat.GetPath(), ran)
	}
	testMutateClient(client, func(c *Client) {
		c.setIdentityFields(func(f *clientstate.IdentityFields) {
			f.Path = "/changed"
			f.RealRemoteAddr = "10.9.9.9:9999"
		})
		c.connState.SetName("changed")
		c.connState.SetHeartbeatTime(time.Unix(300, 0))
	})
	if got := client.GetPath(); got != "/changed" {
		t.Fatalf("mutated GetPath = %q", got)
	}
	if got := client.GetRealRemoteAddr(); got != "10.9.9.9:9999" {
		t.Fatalf("mutated GetRealRemoteAddr = %q", got)
	}
	if got := client.GetHeartbeatTime(); got != time.Unix(300, 0) {
		t.Fatalf("mutated GetHeartbeatTime = %v", got)
	}
	updated := client.Snapshot()
	if updated.Path != "/changed" || updated.RealRemoteAddr != "10.9.9.9:9999" || updated.Name != "changed" {
		t.Fatalf("mutated Snapshot = %+v", updated)
	}

	// 并发读写（-race 验证锁域；Snapshot 内 Path/RealRemoteAddr 来自同一临界区）。
	concurrent := whiteboxTestClient(13)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 80; j++ {
				path := "/p"
				addr := "10.0.0.2:80"
				if j%2 == 0 {
					path = "/q"
					addr = "10.0.0.3:81"
				}
				testMutateClient(concurrent, func(c *Client) {
					c.setIdentityFields(func(f *clientstate.IdentityFields) {
						f.Path = path
						f.RealRemoteAddr = addr
					})
					c.connState.SetName("wb-concurrent")
					c.connState.SetHeartbeatTime(time.Unix(int64(j+worker), 0))
				})
				_ = concurrent.GetPath()
				_ = concurrent.GetRealRemoteAddr()
				_ = concurrent.GetRemoteAddr()
				_ = concurrent.GetName()
				s := concurrent.Snapshot()
				if (s.Path == "/p") != (s.RealRemoteAddr == "10.0.0.2:80") {
					t.Errorf("inconsistent snapshot path=%q real=%q", s.Path, s.RealRemoteAddr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestWhiteboxSpaceSnapshotAccessors(t *testing.T) {
	var nilSpace *Space
	if snap := nilSpace.Snapshot(); !reflect.DeepEqual(snap, SpaceSnapshot{}) {
		t.Fatalf("nil Space Snapshot = %+v", snap)
	}
	if nilSpace.IsDeleted() {
		t.Fatal("nil Space IsDeleted = true")
	}
	if nilSpace.GetOwner() != nil {
		t.Fatal("nil Space GetOwner != nil")
	}
	if got := nilSpace.MemberVersion(); got != 0 {
		t.Fatalf("nil Space MemberVersion = %d", got)
	}

	// 零值/手工空间（SpaceMutex == nil，clients == nil）。
	zero := &Space{}
	if snap := zero.Snapshot(); !reflect.DeepEqual(snap, SpaceSnapshot{}) {
		t.Fatalf("zero Space Snapshot = %+v", snap)
	}
	if zero.IsDeleted() || zero.GetOwner() != nil || zero.MemberVersion() != 0 {
		t.Fatal("zero Space accessors not zero")
	}

	// 空空间：clients 非 nil 空表，Snapshot 不返回脏 Member。
	empty, err := NewSpace("empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	if snap := empty.Snapshot(); snap.SpaceKey != "empty" || snap.Version != 0 || snap.Members != nil ||
		snap.ParentName != "" || snap.Deleted || snap.Owner != nil || snap.RequireAuth || snap.RecheckAuthOnSend {
		t.Fatalf("empty Space Snapshot = %+v", snap)
	}
	empty.SetRequireAuth(true)
	empty.SetRecheckAuthOnSend(true)
	if snap := empty.Snapshot(); !snap.RequireAuth || !snap.RecheckAuthOnSend {
		t.Fatalf("empty Space auth flags snapshot = %+v", snap)
	}
	testAssertSpaceInvariants(t, nil, empty)

	// 父空间名对齐 ParentLink 公开信息。
	parent, err := NewSpace("parent", nil)
	if err != nil {
		t.Fatal(err)
	}
	child, err := NewSpace("child", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := child.SetFatherSpaceChecked(parent); err != nil {
		t.Fatal(err)
	}
	if snap := child.Snapshot(); snap.ParentName != "parent" {
		t.Fatalf("child Space Snapshot ParentName = %q", snap.ParentName)
	}

	// 注册到 Server 并加入乱序客户端：Members 按 ClientID 升序且 token/指针一致。
	srv := covManualServer()
	room, err := NewSpace("room", func(*Client) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(room); err != nil {
		t.Fatal(err)
	}
	c20 := whiteboxTestClient(20)
	c10 := whiteboxTestClient(10)
	if err := room.Join(c20); err != nil {
		t.Fatal(err)
	}
	if err := room.Join(c10); err != nil {
		t.Fatal(err)
	}
	snap := room.Snapshot()
	if snap.SpaceKey != "room" || snap.Owner != srv || !snap.RequireAuth || snap.Version < 2 {
		t.Fatalf("room Snapshot = %+v", snap)
	}
	if len(snap.Members) != 2 || snap.Members[0].ClientID != 10 || snap.Members[1].ClientID != 20 ||
		snap.Members[0].Client != c10 || snap.Members[1].Client != c20 ||
		snap.Members[0].Token == 0 || snap.Members[1].Token == 0 {
		t.Fatalf("room Snapshot Members = %+v", snap.Members)
	}
	if room.IsDeleted() {
		t.Fatal("room should not be deleted")
	}
	if got := room.GetOwner(); got != srv {
		t.Fatalf("room GetOwner = %p, want %p", got, srv)
	}
	if got := room.MemberVersion(); got != snap.Version {
		t.Fatalf("room MemberVersion = %d, snap=%d", got, snap.Version)
	}
	testAssertSpaceInvariants(t, srv, room)

	// 快照切片为值拷贝，修改不影响后续快照。
	snap.Members[0].Token = 999999
	snap.Members = append(snap.Members, MemberSnapshot{ClientID: 99})
	if got := room.Snapshot(); len(got.Members) != 2 || got.Members[0].Token == 999999 {
		t.Fatalf("Snapshot aliased internal state: %+v", got.Members)
	}

	// 成员/token 写 helper：整体替换（拷贝输入）、nil 清空、单条写入初始化与复用分支。
	oldMembers := testSpaceMembers(room)
	if len(oldMembers) != 2 ||
		!(oldMembers[0].Client == c10 || oldMembers[1].Client == c10) ||
		!(oldMembers[0].Client == c20 || oldMembers[1].Client == c20) {
		t.Fatalf("testSpaceMembers = %+v", oldMembers)
	}
	replacement := map[int64]uint64{10: 101, 20: 202}
	testReplaceMemberTokens(room, replacement)
	replacement[10] = 777
	if got := room.Snapshot().Members; got[0].Token != 101 || got[1].Token != 202 {
		t.Fatalf("testReplaceMemberTokens = %+v", got)
	}
	testReplaceMemberTokens(room, nil)
	if got := room.Snapshot().Members; got[0].Token != 0 || got[1].Token != 0 {
		t.Fatalf("testReplaceMemberTokens(nil) = %+v", got)
	}
	testSetMemberToken(room, 10, 301)
	if got := room.Snapshot().Members; got[0].Token != 301 || got[1].Token != 0 {
		t.Fatalf("testSetMemberToken init = %+v", got)
	}
	testSetMemberToken(room, 20, 402)
	if got := room.Snapshot().Members; got[0].Token != 301 || got[1].Token != 402 {
		t.Fatalf("testSetMemberToken reuse = %+v", got)
	}
	if got := testSpaceMemberVersion(room); got != room.MemberVersion() {
		t.Fatalf("testSpaceMemberVersion = %d", got)
	}
	if got := testSpaceOwner(room); got != srv {
		t.Fatalf("testSpaceOwner = %p", got)
	}

	// 删除标记 helper 与真实 DeleteSpace 路径。
	testSetSpaceDeleted(room, true)
	if !room.IsDeleted() || !room.Snapshot().Deleted {
		t.Fatal("testSetSpaceDeleted(true) not reflected")
	}
	testSetSpaceDeleted(room, false)
	if room.IsDeleted() || room.Snapshot().Deleted {
		t.Fatal("testSetSpaceDeleted(false) not reflected")
	}

	gone, err := NewSpace("gone", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(gone); err != nil {
		t.Fatal(err)
	}
	goneClient := whiteboxTestClient(30)
	if err := gone.Join(goneClient); err != nil {
		t.Fatal(err)
	}
	versionBeforeDelete := gone.MemberVersion()
	if err := srv.DeleteSpace("gone"); err != nil {
		t.Fatal(err)
	}
	goneSnap := gone.Snapshot()
	if !gone.IsDeleted() || !goneSnap.Deleted || goneSnap.Owner != nil || len(goneSnap.Members) != 0 ||
		goneSnap.Version <= versionBeforeDelete || gone.GetOwner() != nil {
		t.Fatalf("deleted space snapshot = %+v IsDeleted=%v owner=%v", goneSnap, gone.IsDeleted(), gone.GetOwner())
	}
	testAssertSpaceInvariants(t, nil, gone)

	// 成员表包含 nil 客户端条目时 Snapshot 仍安全且不对 nil 过滤（与 SnapshotMembers 语义一致）。
	withNil := &Space{
		name:       "with-nil",
		spaceMutex: new(sync.RWMutex),
	}
	testSeedSpaceMemberAt(withNil, 99, 5, nil)
	if got := withNil.Snapshot().Members; len(got) != 1 || got[0].ClientID != 99 || got[0].Client != nil || got[0].Token != 5 {
		t.Fatalf("nil member entry Snapshot = %+v", got)
	}

	// helper nil/零值安全分支。
	if testSpaceMembers(nil) != nil || testSpaceOwner(nil) != nil || testSpaceMemberVersion(nil) != 0 {
		t.Fatal("space helper nil receivers should return zero values")
	}
	testReplaceMemberTokens(nil, map[int64]uint64{1: 1})
	testSetMemberToken(nil, 1, 1)
	testSetSpaceDeleted(nil, true)
	zeroForHelper := &Space{}
	testSetSpaceDeleted(zeroForHelper, true)
	if !zeroForHelper.IsDeleted() {
		t.Fatal("testSetSpaceDeleted on zero space failed")
	}

	// 并发读取与 helper 写（-race）。
	concurrentSpace, err := NewSpace("concurrent", nil)
	if err != nil {
		t.Fatal(err)
	}
	cc := whiteboxTestClient(40)
	if err := concurrentSpace.Join(cc); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 80; j++ {
				s := concurrentSpace.Snapshot()
				if s.SpaceKey != "concurrent" {
					t.Errorf("concurrent Snapshot key=%q", s.SpaceKey)
					return
				}
				_ = concurrentSpace.IsDeleted()
				_ = concurrentSpace.GetOwner()
				_ = concurrentSpace.MemberVersion()
				_ = concurrentSpace.MemberCount()
				_ = concurrentSpace.HasClient(40)
				_ = concurrentSpace.SnapshotMembers()
				_ = concurrentSpace.SnapshotClients()
			}
		}(w)
	}
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 80; j++ {
				if j%2 == 0 {
					testSetMemberToken(concurrentSpace, 40, uint64(1000+j+worker))
					testSetSpaceDeleted(concurrentSpace, false)
				} else {
					testReplaceMemberTokens(concurrentSpace, map[int64]uint64{40: uint64(2000 + j + worker)})
					testSetSpaceDeleted(concurrentSpace, true)
				}
				testMutateClient(cc, func(c *Client) {
					c.setIdentityFields(func(f *clientstate.IdentityFields) {
						f.Path = "/concurrent"
						f.RealRemoteAddr = "10.1.1.1:1"
					})
				})
			}
		}(w)
	}
	wg.Wait()
}

func TestWhiteboxServerSnapshotAccessors(t *testing.T) {
	var nilSrv *Server
	if snap := nilSrv.Snapshot(); !reflect.DeepEqual(snap, ServerSnapshot{}) {
		t.Fatalf("nil Server Snapshot = %+v", snap)
	}
	if got := nilSrv.SnapshotClients(); got != nil {
		t.Fatalf("nil Server SnapshotClients = %#v", got)
	}
	if got := nilSrv.GetID(); got != "" {
		t.Fatalf("nil Server GetID = %q", got)
	}

	// 零值 Server：ServerMutex 回退锁 + nil 注册表。
	zero := &Server{}
	if snap := zero.Snapshot(); !reflect.DeepEqual(snap, ServerSnapshot{}) {
		t.Fatalf("zero Server Snapshot = %+v", snap)
	}
	if zero.SnapshotClients() != nil || zero.GetID() != "" {
		t.Fatal("zero Server snapshot/client/id should be empty")
	}

	// 无 ServerMutex 的手工 Server（回退锁）且非空自建注册表。
	fallbackClient := whiteboxTestClient(1)
	fallbackSpace, err := NewSpace("fallback-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	fallback := &Server{
		ID:      "fallback-id",
		addr:    "127.0.0.1:12345",
		clients: NewMap[int64, *Client](),
		spaces:  NewMap[string, *Space](),
	}
	atomic.StoreInt32(&fallback.state, serverStateRunning)
	fallback.clients.Set(1, fallbackClient)
	fallback.clients.Set(2, nil)
	fallback.spaces.Set("fallback-space", fallbackSpace)
	fallback.spaces.Set("nil-space", nil)
	fbSnap := fallback.Snapshot()
	if fbSnap.ID != "fallback-id" || fbSnap.Addr != "127.0.0.1:12345" || fbSnap.State != serverStateRunning {
		t.Fatalf("fallback Server Snapshot = %+v", fbSnap)
	}
	if len(fbSnap.Clients) != 1 || fbSnap.Clients[0] != fallbackClient {
		t.Fatalf("fallback Server Snapshot Clients = %#v", fbSnap.Clients)
	}
	if len(fbSnap.Spaces) != 1 || fbSnap.Spaces[0] != fallbackSpace {
		t.Fatalf("fallback Server Snapshot Spaces = %#v", fbSnap.Spaces)
	}
	if got := fallback.SnapshotClients(); len(got) != 1 || got[0] != fallbackClient {
		t.Fatalf("fallback SnapshotClients = %#v", got)
	}
	if got := fallback.GetID(); got != "fallback-id" {
		t.Fatalf("fallback GetID = %q", got)
	}

	// 正常 Server：空注册表返回非 nil 空切片，填充后过滤 nil 且切片互不影响。
	srv := covManualServer()
	srv.ID = "srv-wb"
	srv.addrMu.Lock()
	srv.addr = "127.0.0.1:23456"
	srv.addrMu.Unlock()
	atomic.StoreInt32(&srv.state, serverStateStopping)
	emptySnap := srv.Snapshot()
	if emptySnap.ID != "srv-wb" || emptySnap.Addr != "127.0.0.1:23456" || emptySnap.State != serverStateStopping ||
		emptySnap.Clients == nil || len(emptySnap.Clients) != 0 || emptySnap.Spaces == nil || len(emptySnap.Spaces) != 0 {
		t.Fatalf("empty Server Snapshot = %+v", emptySnap)
	}
	if got := srv.SnapshotClients(); got == nil || len(got) != 0 {
		t.Fatalf("empty Server SnapshotClients = %#v", got)
	}

	c1 := whiteboxTestClient(1)
	c2 := whiteboxTestClient(2)
	sp1, _ := NewSpace("sp1", nil)
	sp2, _ := NewSpace("sp2", nil)
	srv.clients.Set(1, c1)
	srv.clients.Set(2, nil)
	srv.clients.Set(3, c2)
	srv.spaces.Set("sp1", sp1)
	srv.spaces.Set("sp2", nil)
	srv.spaces.Set("sp2-real", sp2)
	populated := srv.Snapshot()
	if len(populated.Clients) != 2 || len(populated.Spaces) != 2 {
		t.Fatalf("populated Server Snapshot = %+v", populated)
	}
	seenClients := map[*Client]bool{}
	for _, c := range populated.Clients {
		seenClients[c] = true
	}
	if !seenClients[c1] || !seenClients[c2] {
		t.Fatalf("populated Server Snapshot Clients = %#v", populated.Clients)
	}
	seenSpaces := map[*Space]bool{}
	for _, sp := range populated.Spaces {
		seenSpaces[sp] = true
	}
	if !seenSpaces[sp1] || !seenSpaces[sp2] {
		t.Fatalf("populated Server Snapshot Spaces = %#v", populated.Spaces)
	}
	if got := srv.GetID(); got != "srv-wb" {
		t.Fatalf("GetID = %q", got)
	}

	// 快照切片独立：修改返回切片不影响下一次快照。
	populated.Clients = append(populated.Clients[:0], nil)
	populated.Spaces = append(populated.Spaces[:0], nil)
	again := srv.Snapshot()
	if len(again.Clients) != 2 || len(again.Spaces) != 2 {
		t.Fatalf("Server Snapshot aliased maps: %+v", again)
	}

	// helper：testServerClients/testServerSpaces/testRiskSnapshot。
	if got := testServerClients(srv); len(got) != 2 {
		t.Fatalf("testServerClients = %#v", got)
	}
	if got := testServerSpaces(srv); len(got) != 2 {
		t.Fatalf("testServerSpaces = %#v", got)
	}
	if testServerClients(nil) != nil || testServerSpaces(nil) != nil {
		t.Fatal("server helper nil receivers should return nil")
	}
	risk := testRiskSnapshot(srv)
	if risk.Server.ID != "srv-wb" || len(risk.Clients) != 2 || len(risk.Spaces) != 2 {
		t.Fatalf("testRiskSnapshot = %+v", risk)
	}
	riskNames := map[string]bool{}
	for _, spSnap := range risk.Spaces {
		riskNames[spSnap.SpaceKey] = true
	}
	if !riskNames["sp1"] || !riskNames["sp2"] {
		t.Fatalf("testRiskSnapshot space names = %v", riskNames)
	}
	nilRisk := testRiskSnapshot(nil)
	if !reflect.DeepEqual(nilRisk.Server, ServerSnapshot{}) || nilRisk.Clients != nil || nilRisk.Spaces != nil {
		t.Fatalf("nil testRiskSnapshot = %+v", nilRisk)
	}

	// 并发读取与注册表写入（-race）。
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 60; j++ {
				_ = srv.Snapshot()
				_ = srv.SnapshotClients()
				_ = srv.SnapshotSpaces()
				_ = srv.GetID()
				_ = testRiskSnapshot(srv)
			}
		}(w)
	}
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 60; j++ {
				id := int64(100 + worker*100 + j)
				srv.clients.Set(id, whiteboxTestClient(id))
				srv.clients.Del(id)
				name := "dyn"
				srv.spaces.Set(name, sp1)
				srv.spaces.Del(name)
				srv.addrMu.Lock()
				srv.addr = "127.0.0.1:30000"
				srv.addrMu.Unlock()
				atomic.StoreInt32(&srv.state, serverStateRunning)
			}
		}(w)
	}
	wg.Wait()
}
