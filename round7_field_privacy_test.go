package ws

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestRound7SpaceAccessors(t *testing.T) {
	// nil 接收者分支：所有访问器都应安全且不产生副作用。
	var nilSpace *Space
	if got := nilSpace.GetName(); got != "" {
		t.Fatalf("nil space GetName = %q, want empty", got)
	}
	if err := nilSpace.SetName("x"); err == nil {
		t.Fatal("nil space SetName should error")
	}
	if got := nilSpace.GetClients(); got != nil {
		t.Fatalf("nil space GetClients = %v, want nil", got)
	}
	nilSpace.SetClients(NewMap[int64, *Client]())
	if got := nilSpace.GetSpaceAuth(); got != nil {
		t.Fatalf("nil space GetSpaceAuth = %v, want nil", got)
	}
	nilSpace.SetSpaceAuth(func(*Client) bool { return true })
	if got := nilSpace.GetFatherSpace(); got != nil {
		t.Fatalf("nil space GetFatherSpace = %v, want nil", got)
	}

	// 零值 Space（SpaceMutex == nil）访问器走兜底锁分支。
	zero := &Space{}
	if got := zero.GetName(); got != "" {
		t.Fatalf("zero space GetName = %q, want empty", got)
	}
	if got := zero.GetClients(); got != nil {
		t.Fatalf("zero space GetClients = %v, want nil", got)
	}
	if got := zero.GetSpaceAuth(); got != nil {
		t.Fatalf("zero space GetSpaceAuth = %v, want nil", got)
	}
	zeroAuth := func(*Client) bool { return true }
	zero.SetSpaceAuth(zeroAuth)
	if got := zero.GetSpaceAuth(); got == nil || !got(nil) {
		t.Fatal("zero space SetSpaceAuth/GetSpaceAuth mismatch")
	}
	zero.SetSpaceAuth(nil)
	if got := zero.GetSpaceAuth(); got != nil {
		t.Fatal("zero space SetSpaceAuth(nil) should clear callback")
	}
	if got := zero.GetFatherSpace(); got != nil {
		t.Fatalf("zero space GetFatherSpace = %v, want nil", got)
	}

	// SetName 与 Rename 语义一致：空名、同名幂等、正常改名、有成员拒绝、已删除拒绝。
	s, err := NewSpace("privacy-name", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.GetName(); got != "privacy-name" {
		t.Fatalf("space GetName = %q, want privacy-name", got)
	}
	if err := s.SetName(""); err == nil {
		t.Fatal("SetName empty should error")
	}
	if err := s.SetName("privacy-name"); err != nil {
		t.Fatalf("SetName same name should be no-op: %v", err)
	}
	if err := s.SetName("privacy-renamed"); err != nil {
		t.Fatalf("SetName renamed: %v", err)
	}
	if got := s.GetName(); got != "privacy-renamed" {
		t.Fatalf("space GetName after SetName = %q, want privacy-renamed", got)
	}

	withMember, _ := NewSpace("privacy-member", nil)
	memberClient := covNewClient(7001, nil, nil)
	if err := withMember.Join(memberClient); err != nil {
		t.Fatal(err)
	}
	if err := withMember.SetName("privacy-blocked"); err == nil {
		t.Fatal("SetName with members should error")
	}
	if got := withMember.GetName(); got != "privacy-member" {
		t.Fatalf("space name changed on rejected SetName: %q", got)
	}

	deleted, _ := NewSpace("privacy-deleted", nil)
	deleted.markDeleted()
	if err := deleted.SetName("privacy-x"); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted SetName err = %v, want ErrSpaceDeleted", err)
	}

	// GetClients 返回独立快照；SetClients 为安全 no-op（不能绕过 Manager 成员不变量）。
	first := NewMap[int64, *Client]()
	s.SetClients(first)
	if got := s.GetClients(); got == nil || got == first {
		t.Fatalf("GetClients should be independent snapshot, got %p", got)
	}
	got := s.GetClients()
	got.Set(123, covNewClient(123, nil, nil))
	if _, ok := s.GetClients().Get(123); ok {
		t.Fatal("mutating GetClients snapshot changed membership")
	}
	s.SetClients(nil)
	if got := s.GetClients(); got == nil {
		t.Fatalf("SetClients(nil) should not affect snapshot semantics")
	}
	replacement := NewMap[int64, *Client]()
	s.SetClients(replacement)
	if s.GetClients().Len() != 0 {
		t.Fatal("SetClients replacement leaked into membership")
	}

	// GetSpaceAuth/SetSpaceAuth：设置、读取、清空。
	auth := func(c *Client) bool { return c == nil }
	s.SetSpaceAuth(auth)
	gotAuth := s.GetSpaceAuth()
	if gotAuth == nil || !gotAuth(nil) || gotAuth(&Client{}) {
		t.Fatal("GetSpaceAuth returned mismatched callback")
	}
	s.SetSpaceAuth(nil)
	if got := s.GetSpaceAuth(); got != nil {
		t.Fatal("SetSpaceAuth(nil) should clear callback")
	}

	// GetFatherSpace：未设置、设置、清除。
	parent, _ := NewSpace("privacy-parent", nil)
	if got := s.GetFatherSpace(); got != nil {
		t.Fatalf("initial GetFatherSpace = %v, want nil", got)
	}
	s.SetFatherSpace(parent)
	if got := s.GetFatherSpace(); got != parent {
		t.Fatalf("GetFatherSpace = %v, want %v", got, parent)
	}
	s.SetFatherSpace(nil)
	if got := s.GetFatherSpace(); got != nil {
		t.Fatalf("GetFatherSpace after clear = %v, want nil", got)
	}
}

func TestRound7ClientAndServerAccessors(t *testing.T) {
	// Client nil 接收者与 nil RWMutex 分支。
	var nilClient *Client
	spacesMap := NewMap[string, *Space]()
	nilClient.SetSpaces(spacesMap)
	if got := nilClient.GetSpaces(); got != nil {
		t.Fatalf("nil client GetSpaces = %v, want nil", got)
	}

	noMutex := &Client{}
	noMutex.SetSpaces(spacesMap)
	if got := noMutex.GetSpaces(); got != nil {
		t.Fatalf("manual client GetSpaces = %v, want nil; SetSpaces must be no-op", got)
	}
	noMutex.SetSpaces(nil)
	if got := noMutex.GetSpaces(); got != nil {
		t.Fatalf("manual client GetSpaces after nil = %v, want nil", got)
	}

	client := covNewClient(7002, nil, nil)
	client.SetSpaces(spacesMap)
	got := client.GetSpaces()
	if got == nil || got == spacesMap {
		t.Fatalf("client GetSpaces should be independent snapshot, got %p", got)
	}
	otherSpaces := NewMap[string, *Space]()
	client.SetSpaces(otherSpaces)
	if client.GetSpaces().Len() != 0 {
		t.Fatal("client SetSpaces replacement leaked into membership")
	}
	client.SetSpaces(nil)
	if got := client.GetSpaces(); got == nil {
		t.Fatal("client GetSpaces after SetSpaces(nil) should retain snapshot semantics")
	}

	// Server nil 接收者分支。
	var nilSrv *Server
	nilSrv.SetSpaces(spacesMap)
	if got := nilSrv.GetSpaces(); got != nil {
		t.Fatalf("nil server GetSpaces = %v, want nil", got)
	}
	if err := nilSrv.SetTaskChecked(nil); err == nil {
		t.Fatal("nil server SetTaskChecked should error")
	}
	if got := nilSrv.GetTask(); got != nil {
		t.Fatalf("nil server GetTask = %v, want nil", got)
	}

	// 零值 Server（ServerMutex == nil）走兜底锁分支；SetSpaces 为 no-op。
	zeroSrv := &Server{}
	zeroSrv.SetSpaces(spacesMap)
	if got := zeroSrv.GetSpaces(); got != nil {
		t.Fatalf("zero server GetSpaces = %v, want nil; SetSpaces must be no-op", got)
	}
	zeroSrv.SetSpaces(nil)
	if got := zeroSrv.GetSpaces(); got != nil {
		t.Fatalf("zero server GetSpaces after nil = %v, want nil", got)
	}
	if got := zeroSrv.GetTask(); got != nil {
		t.Fatalf("zero server GetTask = %v, want nil", got)
	}
	if err := zeroSrv.SetTaskChecked(nil); err != nil {
		t.Fatalf("zero server SetTaskChecked(nil) err = %v", err)
	}
	if got := zeroSrv.GetTask(); got != nil {
		t.Fatalf("zero server GetTask after SetTaskChecked(nil) = %v, want nil", got)
	}

	// 正常 Server：GetSpaces 返回独立快照；SetSpaces 不能替换注册表。
	srv := &Server{serverMutex: new(sync.RWMutex), spaces: NewMap[string, *Space]()}
	srvSpaces := NewMap[string, *Space]()
	srv.SetSpaces(srvSpaces)
	gotSpaces := srv.GetSpaces()
	if gotSpaces == nil || gotSpaces == srv.spaces {
		t.Fatal("server GetSpaces should be independent snapshot")
	}
	srvSpaces2 := NewMap[string, *Space]()
	srv.SetSpaces(srvSpaces2)
	if srv.SpaceCount() != 0 {
		t.Fatal("server SetSpaces replacement leaked into registry")
	}
	srv.SetSpaces(nil)
	if got := srv.GetSpaces(); got == nil {
		t.Fatal("server GetSpaces should retain snapshot semantics")
	}

	p, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseContext(context.Background()) }()
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("server SetTaskChecked(p) err = %v", err)
	}
	if got := srv.GetTask(); got != p {
		t.Fatal("server SetTaskChecked/GetTask mismatch")
	}
	if err := srv.SetTaskChecked(nil); err != nil {
		t.Fatalf("server SetTaskChecked(nil) err = %v", err)
	}
	if got := srv.GetTask(); got != nil {
		t.Fatalf("server GetTask after nil = %v, want nil", got)
	}
	// releaseTask 通过 GetTask 读取 task，nil 时安全返回。
	if err := srv.releaseTask(nil); err != nil {
		t.Fatalf("releaseTask with nil task err = %v", err)
	}
}

func TestRound7AccessorsConcurrentSafety(t *testing.T) {
	s, err := NewSpace("privacy-concurrent", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := covNewClient(7003, nil, nil)
	srv := &Server{serverMutex: new(sync.RWMutex)}
	p, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseContext(context.Background()) }()

	clientMaps := []*Map[int64, *Client]{
		NewMap[int64, *Client](),
		nil,
	}
	clientSpaces := []*Map[string, *Space]{
		NewMap[string, *Space](),
		nil,
	}
	serverSpaces := []*Map[string, *Space]{
		NewMap[string, *Space](),
		nil,
	}
	auths := []SpaceAuth{
		func(*Client) bool { return true },
		nil,
	}
	names := []string{"privacy-concurrent-a", "privacy-concurrent-b"}
	parent, _ := NewSpace("privacy-concurrent-parent", nil)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				idx := (base + i) % 2
				if err := s.SetName(names[idx]); err != nil {
					t.Errorf("concurrent SetName err = %v", err)
				}
				s.SetClients(clientMaps[idx])
				s.SetSpaceAuth(auths[idx])
				if idx == 0 {
					s.SetFatherSpace(parent)
				} else {
					s.SetFatherSpace(nil)
				}
				client.SetSpaces(clientSpaces[idx])
				srv.SetSpaces(serverSpaces[idx])
				if idx == 0 {
					if err := srv.SetTaskChecked(p); err != nil {
						t.Errorf("concurrent SetTaskChecked(p) err = %v", err)
					}
				} else {
					if err := srv.SetTaskChecked(nil); err != nil {
						t.Errorf("concurrent SetTaskChecked(nil) err = %v", err)
					}
				}

				_ = s.GetName()
				_ = s.GetClients()
				_ = s.GetSpaceAuth()
				_ = s.GetFatherSpace()
				_ = client.GetSpaces()
				_ = srv.GetSpaces()
				_ = srv.GetTask()
			}
		}(g)
	}
	wg.Wait()
}
