package ws

import (
	"sync"
	"testing"
)

// assertSpaceMembershipInvariants 校验空间侧成员表/成员 token 与客户端反向空间索引一致。
func assertSpaceMembershipInvariants(t *testing.T, srv *Server, spaces ...*Space) {
	t.Helper()
	for _, sp := range spaces {
		if sp == nil {
			continue
		}
		name := sp.GetName()
		members := sp.SnapshotMembers()
		seenTokens := make(map[uint64]int64, len(members))
		for _, m := range members {
			if m.Client == nil {
				t.Fatalf("space %q member %d has nil client", name, m.ClientID)
			}
			if m.Token == 0 {
				t.Fatalf("space %q member %d has zero token", name, m.ClientID)
			}
			if prev, dup := seenTokens[m.Token]; dup {
				t.Fatalf("space %q duplicate token %d for %d and %d", name, m.Token, prev, m.ClientID)
			}
			seenTokens[m.Token] = m.ClientID
			if got := m.Client.GetSpace(name); got != sp {
				t.Fatalf("space %q member %d client reverse link = %p, want %p", name, m.ClientID, got, sp)
			}
			if token := testSpaceToken(sp, m.ClientID); token != m.Token {
				t.Fatalf("space %q member %d snapshot token %d != manager token %d", name, m.ClientID, m.Token, token)
			}
		}
		// clients 与 memberTokens keys 完全一致。
		if clients := sp.GetClients(); clients != nil {
			tokenKeys := len(testSpaceMemberTokenMap(sp))
			clientKeys := clients.Len()
			if clientKeys != tokenKeys {
				t.Fatalf("space %q clients keys=%d manager members=%d", name, clientKeys, tokenKeys)
			}
		}
	}
	if srv != nil {
		for _, sp := range srv.SnapshotSpaces() {
			if sp == nil {
				t.Fatal("SnapshotSpaces contains nil")
			}
			if got := sp.GetName(); got == "" {
				t.Fatal("SnapshotSpaces contains empty name")
			}
		}
	}
}

func TestSpaceMembershipInvariantsLifecycle(t *testing.T) {
	srv := covManualServer()
	sp, err := NewSpace("invariants", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	c1 := spaceRound2Client(9101)
	c2 := spaceRound2Client(9102)
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	assertSpaceMembershipInvariants(t, srv, sp)

	if err := c1.ExitSpace("invariants"); err != nil {
		t.Fatal(err)
	}
	assertSpaceMembershipInvariants(t, srv, sp)

	// 重加入后旧 token 复核失败且不破坏新关系。
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	token := testSpaceToken(sp, c1.ID)
	if err := c1.ExitSpace("invariants"); err != nil {
		t.Fatal(err)
	}
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if sp.removeMemberIfMatch(c1.ID, c1, token) {
		t.Fatal("stale token removal should fail")
	}
	assertSpaceMembershipInvariants(t, srv, sp)

	// DeleteSpace 后成员关系双侧清理完毕。
	if err := srv.DeleteSpace("invariants"); err != nil {
		t.Fatal(err)
	}
	if len(sp.SnapshotMembers()) != 0 {
		t.Fatalf("deleted space still has members: %+v", sp.SnapshotMembers())
	}
	if c1.GetSpace("invariants") != nil || c2.GetSpace("invariants") != nil {
		t.Fatal("deleted space still referenced by client")
	}
}

func TestSpaceDeleteClientOnlyCleansStaleToken(t *testing.T) {
	sp := &Space{name: "stale-only", spaceMutex: new(sync.RWMutex)}
	testSeedSpaceMemberAt(sp, 7, 1, nil)
	sp.deleteClientOnly(7)
	if testSpaceHasMember(sp, 7) {
		t.Fatal("deleteClientOnly should remove stale Manager member entry")
	}

	// 正常成员：同时清理空间侧成员与 token。
	sp2, err := NewSpace("stale-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(9103)
	if err := sp2.Join(c); err != nil {
		t.Fatal(err)
	}
	sp2.deleteClientOnly(c.ID)
	if _, ok := sp2.GetClients().Get(c.ID); ok {
		t.Fatal("deleteClientOnly did not remove client")
	}
	if testSpaceHasMember(sp2, c.ID) || testSpaceToken(sp2, c.ID) != 0 {
		t.Fatal("deleteClientOnly did not remove member token")
	}
}

func TestSpaceMembershipConcurrentJoinExit(t *testing.T) {
	sp, err := NewSpace("concurrent-invariants", nil)
	if err != nil {
		t.Fatal(err)
	}
	clients := make([]*Client, 6)
	for i := range clients {
		clients[i] = spaceRound2Client(int64(9200 + i))
	}
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				if err := c.JoinSpace(sp); err != nil && err.Error() != "space already joined" {
					t.Errorf("JoinSpace(%d): %v", c.ID, err)
					return
				}
				if err := c.ExitSpace("concurrent-invariants"); err != nil {
					t.Errorf("ExitSpace(%d): %v", c.ID, err)
					return
				}
			}
		}(c)
	}
	wg.Wait()
	if len(sp.SnapshotMembers()) != 0 {
		t.Fatalf("members remain after concurrent exit: %+v", sp.SnapshotMembers())
	}
	assertSpaceMembershipInvariants(t, nil, sp)
}
