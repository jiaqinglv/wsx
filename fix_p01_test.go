package ws

import (
	"sort"
	"sync"
	"testing"

	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

func TestFixP01WalkSpaceMembersContract(t *testing.T) {
	var nilM *spacemanager.Manager
	if v, ok := nilM.WalkSpaceMembers("x", nil); ok || v != 0 {
		t.Fatalf("nil manager walk = (%d,%v), want (0,false)", v, ok)
	}
	m := spacemanager.New()
	for _, key := range []string{"", "   ", "missing"} {
		if v, ok := m.WalkSpaceMembers(key, func(int64, uint64) bool {
			t.Fatal("callback must not run for invalid/missing space")
			return true
		}); ok || v != 0 {
			t.Fatalf("walk(%q) = (%d,%v), want (0,false)", key, v, ok)
		}
	}

	if err := m.CreateSpace("empty"); err != nil {
		t.Fatal(err)
	}
	called := 0
	if v, ok := m.WalkSpaceMembers("empty", func(int64, uint64) bool {
		called++
		return true
	}); !ok || v != 0 || called != 0 {
		t.Fatalf("empty walk = (%d,%v) calls=%d, want (0,true) calls=0", v, ok, called)
	}

	// 乱序加入：无排序遍历必须恰好覆盖全部成员与 token，且版本等于 Manager 版本。
	joins := []spacemanager.Member{
		{ClientID: 30, Token: 3},
		{ClientID: 10, Token: 1},
		{ClientID: 20, Token: 2},
	}
	for _, member := range joins {
		if err := m.Join("room", member.ClientID, member.Token); err != nil {
			t.Fatal(err)
		}
	}
	wantVersion := m.MemberVersion("room")
	seen := make(map[int64]uint64, len(joins))
	version, ok := m.WalkSpaceMembers("room", func(clientID int64, token uint64) bool {
		if _, dup := seen[clientID]; dup {
			t.Fatalf("duplicate client %d in walk", clientID)
		}
		seen[clientID] = token
		return true
	})
	if !ok || version != wantVersion {
		t.Fatalf("walk version/ok = (%d,%v), want (%d,true)", version, ok, wantVersion)
	}
	if len(seen) != len(joins) {
		t.Fatalf("walk saw %d members, want %d", len(seen), len(joins))
	}
	for _, member := range joins {
		if seen[member.ClientID] != member.Token {
			t.Fatalf("walk client %d token = %d, want %d", member.ClientID, seen[member.ClientID], member.Token)
		}
	}

	// 返回 false 提前终止遍历，版本与 ok 语义不变。
	visited := 0
	if v, ok := m.WalkSpaceMembers("room", func(int64, uint64) bool {
		visited++
		return false
	}); !ok || v != wantVersion || visited != 1 {
		t.Fatalf("early-stop walk = (%d,%v) visited=%d", v, ok, visited)
	}

	// nil fn 只读取版本。
	if v, ok := m.WalkSpaceMembers("room", nil); !ok || v != wantVersion {
		t.Fatalf("nil-fn walk = (%d,%v), want (%d,true)", v, ok, wantVersion)
	}

	if err := m.Join("room", 40, 4); err != nil {
		t.Fatal(err)
	}
	newVersion, ok := m.WalkSpaceMembers("room", nil)
	if !ok || newVersion == wantVersion || newVersion != m.MemberVersion("room") {
		t.Fatalf("walk after join version = %d (old %d, manager %d)", newVersion, wantVersion, m.MemberVersion("room"))
	}

	if err := m.DeleteSpace("room"); err != nil {
		t.Fatal(err)
	}
	if v, ok := m.WalkSpaceMembers("room", nil); ok || v != 0 {
		t.Fatalf("deleted space walk = (%d,%v), want (0,false)", v, ok)
	}
}

func TestFixP01AdapterSnapshotUnsortedVersionReuseAndPublicSorted(t *testing.T) {
	sp, err := NewSpace("fix-p01-adapter", nil)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{50, 10, 40, 20, 30}
	clients := make(map[int64]*Client, len(ids))
	for _, id := range ids {
		c := &Client{
			ID:        id,
			rwMutex:   new(sync.RWMutex),
			spaceRefs: NewMap[string, *Space](),
			connState: testClientConnState(CONNECTED, false, false, ""),
		}
		testSeedSpaceMemberAt(sp, id, uint64(id), c)
		clients[id] = c
	}
	adapter := testSpaceAdapter(sp)
	name := sp.GetName()
	publicSnap := sp.Snapshot()
	if len(publicSnap.Members) != len(ids) {
		t.Fatalf("public snapshot members = %d, want %d", len(publicSnap.Members), len(ids))
	}
	for i := 1; i < len(publicSnap.Members); i++ {
		if publicSnap.Members[i-1].ClientID >= publicSnap.Members[i].ClientID {
			t.Fatalf("Space.Snapshot not sorted: %+v", publicSnap.Members)
		}
	}

	buf := make([]spaceMember, 0, 16)
	out, version := adapter.snapshotMembersFor(sp, name, buf)
	if len(out) != len(ids) || version != publicSnap.Version || version == 0 {
		t.Fatalf("snapshotMembersFor len=%d version=%d want len=%d version=%d", len(out), version, len(ids), publicSnap.Version)
	}
	seen := make(map[int64]bool, len(ids))
	for _, member := range out {
		if seen[member.id] {
			t.Fatalf("duplicate member %d", member.id)
		}
		seen[member.id] = true
		if member.client != clients[member.id] || member.client != nil && member.client.ID != member.id {
			t.Fatalf("member %d client mismatch: %p", member.id, member.client)
		}
		if member.token != uint64(member.id) {
			t.Fatalf("member %d token = %d, want %d", member.id, member.token, member.id)
		}
		if member.version != version {
			t.Fatalf("member %d version = %d, want %d", member.id, member.version, version)
		}
	}

	// 复用同一缓冲：仍使用原底层数组，并同步最新版本。
	if err := sp.Join(spaceRound2Client(60)); err != nil {
		t.Fatal(err)
	}
	reused, newVersion := adapter.snapshotMembersFor(sp, name, out)
	if len(reused) != len(ids)+1 || newVersion <= version {
		t.Fatalf("reused snapshot len=%d version=%d, want len=%d version>%d", len(reused), newVersion, len(ids)+1, version)
	}
	if cap(out) > 0 && len(reused) > 0 && &reused[0] != &out[0] {
		t.Fatal("snapshotMembersFor did not reuse destination buffer")
	}
	for _, member := range reused {
		if member.version != newVersion {
			t.Fatalf("reused member %d version = %d, want %d", member.id, member.version, newVersion)
		}
	}

	// 不存在的空间：清空 dst 历史可见容量并返回零版本。
	missing, zeroVersion := adapter.snapshotMembersFor(nil, "fix-p01-missing", reused)
	if len(missing) != 0 || zeroVersion != 0 {
		t.Fatalf("missing snapshot = (len %d, version %d), want (0,0)", len(missing), zeroVersion)
	}
	backing := reused[:cap(reused)]
	for i := 0; i < len(ids)+1; i++ {
		if backing[i] != (spaceMember{}) {
			t.Fatalf("stale dst element %d not cleared: %+v", i, backing[i])
		}
	}
}

func TestFixP01PublicManagerSnapshotsRemainSorted(t *testing.T) {
	m := spacemanager.New()
	for _, key := range []string{"z", "a", "m"} {
		if err := m.EnsureSpace(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range []struct {
		key string
		id  int64
	}{{"a", 30}, {"a", 10}, {"a", 20}, {"m", 5}, {"z", 8}, {"z", 2}} {
		if _, err := m.JoinAllocated(pair.key, pair.id); err != nil {
			t.Fatal(err)
		}
	}

	members := m.SnapshotMembers("a")
	if len(members) != 3 {
		t.Fatalf("SnapshotMembers(a) len = %d, want 3", len(members))
	}
	for i := 1; i < len(members); i++ {
		if members[i-1].ClientID >= members[i].ClientID {
			t.Fatalf("Manager.SnapshotMembers not sorted: %+v", members)
		}
	}
	snap, ok := m.SnapshotSpace("a")
	if !ok || len(snap.Members) != 3 {
		t.Fatalf("SnapshotSpace(a) = (%+v,%v)", snap, ok)
	}
	for i := 1; i < len(snap.Members); i++ {
		if snap.Members[i-1].ClientID >= snap.Members[i].ClientID {
			t.Fatalf("Manager.SnapshotSpace not sorted: %+v", snap.Members)
		}
	}
	spaces := m.SnapshotSpaces()
	if len(spaces) != 3 {
		t.Fatalf("SnapshotSpaces len = %d, want 3", len(spaces))
	}
	keys := make([]string, 0, len(spaces))
	for _, s := range spaces {
		keys = append(keys, s.SpaceKey)
		for i := 1; i < len(s.Members); i++ {
			if s.Members[i-1].ClientID >= s.Members[i].ClientID {
				t.Fatalf("SnapshotSpaces(%q) members not sorted: %+v", s.SpaceKey, s.Members)
			}
		}
	}
	sort.Strings(keys)
	for i, s := range spaces {
		if s.SpaceKey != keys[i] {
			t.Fatalf("SnapshotSpaces keys = %+v, want sorted %+v", keys, keys)
		}
	}
}

func TestFixP01ConcurrentSnapshotsWalkAndBroadcast(t *testing.T) {
	// 根包并发：广播/无排序快照与成员变更并发，公开 Space.Snapshot 始终升序且版本字段一致。
	sp, err := NewSpace("fix-p01-concurrent", nil)
	if err != nil {
		t.Fatal(err)
	}
	sp.SetRequireAuth(false)
	clients := make([]*Client, 0, 8)
	for i := 0; i < 8; i++ {
		c := spaceRound2Client(int64(100 + i))
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	adapter := testSpaceAdapter(sp)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]spaceMember, 0, 16)
			for i := 0; i < 80; i++ {
				got, version := adapter.snapshotMembersFor(sp, sp.GetName(), buf)
				seen := make(map[int64]bool, len(got))
				for _, member := range got {
					if member.id <= 0 || member.client != nil && member.client.ID != member.id {
						t.Errorf("unexpected member: %+v", member)
						return
					}
					if member.version != version {
						t.Errorf("member version = %d, want %d", member.version, version)
						return
					}
					if seen[member.id] {
						t.Errorf("duplicate member %d", member.id)
						return
					}
					seen[member.id] = true
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			c := clients[i%len(clients)]
			_ = c.ExitSpace(sp.GetName())
			_ = sp.Join(c)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			snap := sp.Snapshot()
			for j := 1; j < len(snap.Members); j++ {
				if snap.Members[j-1].ClientID >= snap.Members[j].ClientID {
					t.Errorf("Space.Snapshot not sorted: %+v", snap.Members)
					return
				}
			}
		}
	}()
	wg.Wait()

	// Manager 并发：无排序遍历与写操作、公开快照并发执行，验证无竞态且返回版本快照有效。
	m := spacemanager.New()
	for i := int64(1); i <= 16; i++ {
		if err := m.Join("room", i, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	var mwg sync.WaitGroup
	for g := 0; g < 4; g++ {
		mwg.Add(1)
		go func() {
			defer mwg.Done()
			collected := make([]spacemanager.Member, 0, 32)
			for i := 0; i < 200; i++ {
				collected = collected[:0]
				version, ok := m.WalkSpaceMembers("room", func(clientID int64, token uint64) bool {
					collected = append(collected, spacemanager.Member{ClientID: clientID, Token: token})
					return true
				})
				if !ok || version == 0 {
					t.Errorf("concurrent walk = (%d,%v)", version, ok)
					return
				}
			}
		}()
	}
	for g := 0; g < 2; g++ {
		mwg.Add(1)
		go func(base int64) {
			defer mwg.Done()
			for i := int64(0); i < 100; i++ {
				id := base + i
				if _, err := m.JoinAllocated("room", id); err != nil && err != spacemanager.ErrMemberExists {
					t.Errorf("JoinAllocated = %v", err)
					return
				}
				if _, err := m.Exit("room", id); err != nil {
					t.Errorf("Exit = %v", err)
					return
				}
			}
		}(int64(1000 + g*1000))
	}
	mwg.Add(1)
	go func() {
		defer mwg.Done()
		for i := 0; i < 200; i++ {
			snap, ok := m.SnapshotSpace("room")
			if !ok {
				t.Errorf("SnapshotSpace missing")
				return
			}
			for j := 1; j < len(snap.Members); j++ {
				if snap.Members[j-1].ClientID >= snap.Members[j].ClientID {
					t.Errorf("concurrent Manager.SnapshotSpace not sorted: %+v", snap.Members)
					return
				}
			}
			for _, s := range m.SnapshotSpaces() {
				for j := 1; j < len(s.Members); j++ {
					if s.Members[j-1].ClientID >= s.Members[j].ClientID {
						t.Errorf("concurrent SnapshotSpaces not sorted: %+v", s.Members)
						return
					}
				}
			}
		}
	}()
	mwg.Wait()
}

func TestFixP01SnapshotMembersIntoZeroAlloc(t *testing.T) {
	sp := newSpacePerfBench(100, CLOSED)
	buf := make([]spaceMember, 0, 128)
	if got := sp.snapshotMembersInto(buf); len(got) != 100 {
		t.Fatalf("warm snapshot len = %d, want 100", len(got))
	}
	bad := false
	allocs := testing.AllocsPerRun(20, func() {
		if got := sp.snapshotMembersInto(buf); len(got) != 100 {
			bad = true
		}
	})
	if bad {
		t.Fatal("snapshotMembersInto returned unexpected length")
	}
	if allocs != 0 {
		t.Fatalf("snapshotMembersInto allocs = %v, want 0", allocs)
	}
}

func BenchmarkFixP01SnapshotMembersIntoReuse100(b *testing.B) {
	sp := newSpacePerfBench(100, CONNECTED)
	buf := make([]spaceMember, 0, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := sp.snapshotMembersInto(buf); len(got) != 100 {
			b.Fatalf("snapshot len = %d, want 100", len(got))
		}
	}
}

func BenchmarkFixP01WalkSpaceMembers100(b *testing.B) {
	m := spacemanager.New()
	for i := int64(1); i <= 100; i++ {
		if err := m.Join("room", i, uint64(i)); err != nil {
			b.Fatal(err)
		}
	}
	collected := make([]spacemanager.Member, 0, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		collected = collected[:0]
		version, ok := m.WalkSpaceMembers("room", func(clientID int64, token uint64) bool {
			collected = append(collected, spacemanager.Member{ClientID: clientID, Token: token})
			return true
		})
		if !ok || version == 0 || len(collected) != 100 {
			b.Fatalf("walk = (%d,%v) len=%d", version, ok, len(collected))
		}
	}
}
