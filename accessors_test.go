package ws

import (
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSnapshotAccessors(t *testing.T) {
	var nilSpace *Space
	if nilSpace.SnapshotMembers() != nil || nilSpace.SnapshotClients() != nil {
		t.Fatal("nil Space snapshots should be nil")
	}
	var nilServer *Server
	if nilServer.SnapshotSpaces() != nil || nilServer.GetConfig() != nil {
		t.Fatal("nil Server snapshots/config should be nil")
	}
	var nilClient *Client
	if nilClient.SnapshotSpaces() != nil || nilClient.GetName() != "" {
		t.Fatal("nil Client snapshot accessors should be empty")
	}
	if snap := nilClient.Snapshot(); snap.Status != CLOSED || snap.TraceID != "" || snap.SpanID != "" || snap.TraceFlags != 0 {
		t.Fatalf("nil Client Snapshot = %+v", snap)
	}

	// Space 空/无 clients 语义。
	if (&Space{}).SnapshotMembers() != nil || (&Space{}).SnapshotClients() != nil {
		t.Fatal("Space with nil clients should return nil snapshots")
	}
	emptySpace, err := NewSpace("empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := emptySpace.SnapshotMembers(); got == nil || len(got) != 0 {
		t.Fatalf("empty Space SnapshotMembers = %#v", got)
	}
	if got := emptySpace.SnapshotClients(); got == nil || len(got) != 0 {
		t.Fatalf("empty Space SnapshotClients = %#v", got)
	}

	// Server 空/无 spaces 及 nil 值过滤。
	noSpaces := &Server{}
	if noSpaces.SnapshotSpaces() != nil {
		t.Fatal("Server with nil spaces should return nil snapshot")
	}
	srv := &Server{serverMutex: &sync.RWMutex{}, spaces: NewMap[string, *Space]()}
	if got := srv.SnapshotSpaces(); got == nil || len(got) != 0 {
		t.Fatalf("empty Server SnapshotSpaces = %#v", got)
	}

	// Client spaces：nil map、空 map、RWMutex nil/non-nil、nil 值过滤。
	if got := (&Client{}).SnapshotSpaces(); got != nil {
		t.Fatalf("Client nil spaces SnapshotSpaces = %#v", got)
	}
	clientNoLock := &Client{spaceRefs: NewMap[string, *Space]()}
	if got := clientNoLock.SnapshotSpaces(); got == nil || len(got) != 0 {
		t.Fatalf("empty Client SnapshotSpaces (no lock) = %#v", got)
	}
	if got := clientNoLock.GetName(); got != "" {
		t.Fatalf("GetName no lock = %q", got)
	}

	// 正常成员快照、nil 条目、空间注册表快照过滤和 GetName/ReName。
	space, err := NewSpace("room", nil)
	if err != nil {
		t.Fatal(err)
	}
	cli := &Client{ID: 7, rwMutex: &sync.RWMutex{}, spaceRefs: NewMap[string, *Space](), conn: &websocket.Conn{}, connState: testClientConnState(CONNECTED, true, (&websocket.Conn{} != nil), "alice", time.Unix(123, 0))}
	if err := space.Join(cli); err != nil {
		t.Fatal(err)
	}
	members := space.SnapshotMembers()
	if len(members) != 1 || members[0].ClientID != 7 || members[0].Client != cli || members[0].Token == 0 {
		t.Fatalf("SnapshotMembers = %+v", members)
	}
	if got := space.SnapshotClients(); len(got) != 1 || got[0] != cli {
		t.Fatalf("SnapshotClients = %#v", got)
	}

	// nil map 条目过滤（低层 Map 注入）。
	testSeedSpaceMember(space, 99, nil)
	if got := space.SnapshotClients(); len(got) != 1 {
		t.Fatalf("SnapshotClients should filter nil, got %d", len(got))
	}
	if got := space.SnapshotMembers(); len(got) != 2 {
		t.Fatalf("SnapshotMembers should include nil client entry, got %d", len(got))
	}
	srv.spaces.Set("nil", nil)
	srv.spaces.Set("room", space)
	if got := srv.SnapshotSpaces(); len(got) != 1 || got[0] != space {
		t.Fatalf("Server SnapshotSpaces = %#v", got)
	}
	cli.spaceRefs.Set("nil", nil)
	cli.spaceRefs.Set("room", space)
	if got := cli.SnapshotSpaces(); len(got) != 1 || got[0] != space {
		t.Fatalf("Client SnapshotSpaces = %#v", got)
	}

	if err := cli.ReName("bob"); err != nil {
		t.Fatal(err)
	}
	if got := cli.GetName(); got != "bob" {
		t.Fatalf("GetName = %q", got)
	}
	snap := cli.Snapshot()
	if snap.ID != 7 || snap.Name != "bob" || snap.Status != CONNECTED || !snap.IsAuth || !snap.HasConn ||
		snap.HeartbeatTime != time.Unix(123, 0) || snap.WSServer != nil {
		t.Fatalf("Client.Snapshot = %+v", snap)
	}

	// 无 RWMutex/HeartbeatTimeRWMutex 的直接读取分支。
	manual := &Client{ID: 8, connState: testClientConnState(CLOSED, false, false, "manual", time.Unix(456, 0))}
	manualSnap := manual.Snapshot()
	if manualSnap.Name != "manual" || manualSnap.Status != CLOSED || manualSnap.HasConn ||
		manualSnap.HeartbeatTime != time.Unix(456, 0) ||
		manualSnap.TraceID != "" || manualSnap.SpanID != "" || manualSnap.TraceFlags != 0 {
		t.Fatalf("manual Client.Snapshot = %+v", manualSnap)
	}
	traced := &Client{ID: 9, connState: testClientConnState(NO_CONN, false, false, "")}
	traced.setIdentityFields(func(f *clientstate.IdentityFields) {
		f.TraceID = "tid"
		f.SpanID = "sid"
		f.TraceFlags = 0x01
	})
	if got := traced.Snapshot(); got != (ClientSnapshot{ID: 9, Status: NO_CONN, TraceID: "tid", SpanID: "sid", TraceFlags: 0x01}) {
		t.Fatalf("traced Client.Snapshot = %+v", got)
	}

	// 并发 ReName/GetName/Snapshot。
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = cli.ReName("bob")
				_ = cli.GetName()
				_ = cli.Snapshot()
			}
		}()
	}
	wg.Wait()
}

func TestServerGetConfig(t *testing.T) {
	// 无配置。
	if got := (&Server{}).GetConfig(); got != nil {
		t.Fatalf("zero Server GetConfig = %+v", got)
	}
	// 手工 Server 回退 Config 并返回 Clone。
	cfg := &WSConfig{
		Addr:               "127.0.0.1:0",
		TrustedProxies:     []string{"10.0.0.0/8"},
		EventNameWhitelist: []string{"evt"},
	}
	srv := &Server{config: cfg}
	got := srv.GetConfig()
	if got == nil || got == cfg || got.Addr != cfg.Addr {
		t.Fatalf("GetConfig = %+v", got)
	}
	got.TrustedProxies[0] = "changed"
	got.EventNameWhitelist[0] = "changed"
	if cfg.TrustedProxies[0] != "10.0.0.0/8" || cfg.EventNameWhitelist[0] != "evt" {
		t.Fatal("GetConfig clone mutation leaked into source config")
	}
	// 内部 cfg 优先于导出 Config。
	internal := &WSConfig{Addr: "internal"}
	srv2 := &Server{config: &WSConfig{Addr: "external"}, cfg: internal}
	got2 := srv2.GetConfig()
	if got2 == nil || got2.Addr != "internal" || got2 == internal {
		t.Fatalf("GetConfig internal = %+v", got2)
	}
}
