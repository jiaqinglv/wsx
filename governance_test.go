package ws

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestGovernanceClientAccessors(t *testing.T) {
	var nilClient *Client
	if !nilClient.GetHeartbeatTime().IsZero() {
		t.Fatal("nil Client GetHeartbeatTime should be zero")
	}
	if !nilClient.GetConnectTime().IsZero() {
		t.Fatal("nil Client GetConnectTime should be zero")
	}
	if nilClient.GetType() != 0 {
		t.Fatal("nil Client GetType should be zero")
	}
	if nilClient.GetRemoteAddr() != "" {
		t.Fatal("nil Client GetRemoteAddr should be empty")
	}

	connectAt := time.Unix(100, 0)
	heartbeatAt := time.Unix(200, 0)
	// 无锁手工客户端走直接读取分支。
	unlocked := &Client{Type: PHONE, RemoteAddr: "1.2.3.4:99", ConnectTime: connectAt, connState: testClientConnState(NO_CONN, false, false, "", heartbeatAt)}
	if got := unlocked.GetHeartbeatTime(); got != heartbeatAt {
		t.Fatalf("unlocked GetHeartbeatTime = %v", got)
	}
	if got := unlocked.GetConnectTime(); got != connectAt {
		t.Fatalf("unlocked GetConnectTime = %v", got)
	}
	if got := unlocked.GetType(); got != PHONE {
		t.Fatalf("unlocked GetType = %v", got)
	}
	if got := unlocked.GetRemoteAddr(); got != "1.2.3.4:99" {
		t.Fatalf("unlocked GetRemoteAddr = %q", got)
	}

	// 带锁客户端走读锁分支。
	locked := &Client{Type: DEVICE, RemoteAddr: "5.6.7.8:100", ConnectTime: connectAt, rwMutex: &sync.RWMutex{}, connState: testClientConnState(NO_CONN, false, false, "", heartbeatAt)}
	if got := locked.GetHeartbeatTime(); got != heartbeatAt {
		t.Fatalf("locked GetHeartbeatTime = %v", got)
	}
	if got := locked.GetConnectTime(); got != connectAt {
		t.Fatalf("locked GetConnectTime = %v", got)
	}
	if got := locked.GetType(); got != DEVICE {
		t.Fatalf("locked GetType = %v", got)
	}
	if got := locked.GetRemoteAddr(); got != "5.6.7.8:100" {
		t.Fatalf("locked GetRemoteAddr = %q", got)
	}
}

func TestGovernanceSpaceAccessors(t *testing.T) {
	var nilSpace *Space
	if nilSpace.RecheckAuthOnSend() {
		t.Fatal("nil Space RecheckAuthOnSend should be false")
	}
	if nilSpace.MemberCount() != 0 {
		t.Fatal("nil Space MemberCount should be 0")
	}
	if nilSpace.HasClient(1) {
		t.Fatal("nil Space HasClient should be false")
	}

	empty := &Space{}
	if empty.RecheckAuthOnSend() {
		t.Fatal("empty Space RecheckAuthOnSend should be false")
	}
	if empty.MemberCount() != 0 {
		t.Fatal("empty Space MemberCount should be 0")
	}
	if empty.HasClient(1) {
		t.Fatal("empty Space HasClient should be false")
	}

	space, err := NewSpace("gov", nil)
	if err != nil {
		t.Fatal(err)
	}
	space.SetRecheckAuthOnSend(true)
	if !space.RecheckAuthOnSend() {
		t.Fatal("RecheckAuthOnSend = false, want true")
	}
	if space.MemberCount() != 0 {
		t.Fatal("new Space MemberCount should be 0")
	}
	if space.HasClient(1) {
		t.Fatal("new Space HasClient should be false")
	}
	client := &Client{ID: 42, rwMutex: &sync.RWMutex{}, spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CONNECTED, false, false, "")}
	if err := space.Join(client); err != nil {
		t.Fatal(err)
	}
	if space.MemberCount() != 1 {
		t.Fatalf("MemberCount = %d, want 1", space.MemberCount())
	}
	if !space.HasClient(42) {
		t.Fatal("HasClient(42) = false, want true")
	}
	if space.HasClient(7) {
		t.Fatal("HasClient(7) = true, want false")
	}
}

func TestGovernanceServerSpaceAccessors(t *testing.T) {
	var nilServer *Server
	if nilServer.SpaceNames() != nil {
		t.Fatal("nil Server SpaceNames should be nil")
	}
	if nilServer.SpaceCount() != 0 {
		t.Fatal("nil Server SpaceCount should be 0")
	}
	if nilServer.HasSpace("x") {
		t.Fatal("nil Server HasSpace should be false")
	}

	noSpaces := &Server{}
	if noSpaces.SpaceNames() != nil {
		t.Fatal("Server nil spaces SpaceNames should be nil")
	}
	if noSpaces.SpaceCount() != 0 {
		t.Fatal("Server nil spaces SpaceCount should be 0")
	}
	if noSpaces.HasSpace("x") {
		t.Fatal("Server nil spaces HasSpace should be false")
	}

	srv := &Server{serverMutex: &sync.RWMutex{}, spaces: NewMap[string, *Space]()}
	names := srv.SpaceNames()
	if names == nil || len(names) != 0 {
		t.Fatalf("empty Server SpaceNames = %#v", names)
	}
	if srv.SpaceCount() != 0 {
		t.Fatal("empty Server SpaceCount should be 0")
	}
	if srv.HasSpace("b") {
		t.Fatal("empty Server HasSpace should be false")
	}
	b, _ := NewSpace("b", nil)
	a, _ := NewSpace("a", nil)
	c, _ := NewSpace("c", nil)
	srv.spaces.Set("b", b)
	srv.spaces.Set("c", c)
	srv.spaces.Set("a", a)
	if got := srv.SpaceNames(); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("SpaceNames = %#v, want sorted", got)
	}
	if srv.SpaceCount() != 3 {
		t.Fatalf("SpaceCount = %d, want 3", srv.SpaceCount())
	}
	if !srv.HasSpace("b") {
		t.Fatal("HasSpace(b) should be true")
	}
}
