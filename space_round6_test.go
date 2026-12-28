package ws

import (
	"runtime"
	"sync"
	"testing"
)

func TestSpaceMemberBufPoolBoundedAndCleared(t *testing.T) {
	s, err := NewSpace("member-buf", nil)
	if err != nil {
		t.Fatal(err)
	}
	// 空池 borrow 返回 nil，nil 归还忽略。
	if buf := s.borrowMemberBuf(); buf != nil {
		t.Fatalf("empty member buffer pool returned %v", buf)
	}
	s.returnMemberBuf(nil)

	// 归还时清空成员引用，避免空间长期持有客户端指针。
	client := &Client{ID: 9}
	buf := make([]spaceMember, 1)
	buf[0] = spaceMember{id: 9, client: client, token: 1}
	s.returnMemberBuf(buf)
	if buf[0].client != nil {
		t.Fatal("returnMemberBuf did not clear client reference")
	}

	// 超过槽位上限时丢弃多余缓冲，避免长期保留无界大内存。
	for i := 0; i < maxMemberBufs+3; i++ {
		s.returnMemberBuf(make([]spaceMember, i+1))
	}
	s.memberBufMu.Lock()
	if len(s.memberBufs) != maxMemberBufs {
		s.memberBufMu.Unlock()
		t.Fatalf("cached buffers = %d, want %d", len(s.memberBufs), maxMemberBufs)
	}
	s.memberBufMu.Unlock()
	got := 0
	for s.borrowMemberBuf() != nil {
		got++
	}
	if got != maxMemberBufs {
		t.Fatalf("borrowed %d buffers, want %d", got, maxMemberBufs)
	}

	// 并发广播可安全借用/归还多个缓冲，无数据竞争且关闭成员被跳过。
	const n = 8
	for i := 0; i < n; i++ {
		c := &Client{ID: int64(100 + i), rwMutex: new(sync.RWMutex), spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CLOSED, false, false, "")}
		testSeedSpaceMemberAt(s, c.ID, uint64(i+1), c)
	}
	payload := []byte("payload")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if errs := s.SendAllBytes(0, &payload); len(errs) != 0 {
					t.Errorf("SendAllBytes errs = %v", errs)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSpaceMemberBufClearsCapacityTailAndDropsOversized(t *testing.T) {
	s, err := NewSpace("member-buf-tail", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &Client{ID: 1}
	full := make([]spaceMember, 3, 8)
	full[0] = spaceMember{id: 1, client: client, token: 1}
	full[1] = spaceMember{id: 2, client: client, token: 2}
	full[2] = spaceMember{id: 3, client: client, token: 3}
	tail := full[:cap(full)]
	tail[5] = spaceMember{id: 5, client: client, token: 5}
	s.returnMemberBuf(full[:1])
	for i := range tail {
		if tail[i].client != nil || tail[i].id != 0 || tail[i].token != 0 {
			t.Fatalf("returnMemberBuf retained entry at %d: %#v", i, tail[i])
		}
	}
	borrowed := s.borrowMemberBuf()
	if borrowed == nil || len(borrowed) != 0 || cap(borrowed) != 8 {
		t.Fatalf("borrowed buffer len=%d cap=%d, want 0/8", len(borrowed), cap(borrowed))
	}

	// 超过单缓冲容量上限的缓冲必须清理后丢弃，不进入缓存。
	sBig, err := NewSpace("member-buf-big", nil)
	if err != nil {
		t.Fatal(err)
	}
	big := make([]spaceMember, 2, maxMemberBufCap+1)
	big[0] = spaceMember{id: 1, client: client, token: 1}
	big[1] = spaceMember{id: 2, client: client, token: 2}
	bigFull := big[:cap(big)]
	bigFull[maxMemberBufCap] = spaceMember{id: 3, client: client, token: 3}
	sBig.returnMemberBuf(big)
	for _, idx := range []int{0, 1, maxMemberBufCap} {
		if bigFull[idx].client != nil {
			t.Fatalf("oversized buffer retained client at %d", idx)
		}
	}
	if got := sBig.borrowMemberBuf(); got != nil {
		t.Fatalf("oversized buffer should be dropped, got len=%d cap=%d", len(got), cap(got))
	}
}

func TestSpaceSnapshotMembersIntoClearsStaleTail(t *testing.T) {
	sp := newSpacePerfBench(3, CONNECTED)
	buf := sp.snapshotMembersInto(make([]spaceMember, 0, 8))
	if len(buf) != 3 {
		t.Fatalf("snapshot len = %d, want 3", len(buf))
	}
	full := buf[:cap(buf)]
	ids := make([]int64, 0, len(buf))
	for _, member := range buf {
		ids = append(ids, member.id)
	}
	if err := sp.DeleteClient(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := sp.DeleteClient(ids[1]); err != nil {
		t.Fatal(err)
	}
	shrunk := sp.snapshotMembersInto(buf)
	if len(shrunk) != 1 {
		t.Fatalf("shrunk snapshot len = %d, want 1", len(shrunk))
	}
	if &shrunk[0] != &buf[0] {
		t.Fatal("snapshotMembersInto should reuse buffer")
	}
	for i := 1; i < len(full); i++ {
		if full[i].client != nil || full[i].id != 0 || full[i].token != 0 {
			t.Fatalf("stale member at %d after shrink: %#v", i, full[i])
		}
	}

	// nil Space 与 nil Clients 复用缓冲时同样清理旧元素。
	var nilSpace *Space
	stale := []spaceMember{{id: 1, client: &Client{ID: 1}, token: 2}}
	if got := nilSpace.snapshotMembersInto(stale); len(got) != 0 || stale[0].client != nil {
		t.Fatalf("nil space snapshot reuse = %#v / %#v", got, stale)
	}
	empty := &Space{spaceMutex: new(sync.RWMutex)}
	stale2 := []spaceMember{{id: 1, client: &Client{ID: 1}, token: 2}}
	if got := empty.snapshotMembersInto(stale2); len(got) != 0 || stale2[0].client != nil {
		t.Fatalf("nil clients snapshot reuse = %#v / %#v", got, stale2)
	}
}

func TestSpaceClientsFieldConcurrentCapture(t *testing.T) {
	sp := &Space{name: "toctou", spaceMutex: new(sync.RWMutex)}
	payload := []byte("payload")
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				id := int64(base*1000 + i + 1)
				c := covNewClient(id, nil, nil)
				if err := sp.Join(c); err != nil {
					t.Errorf("join %d: %v", id, err)
				}
				if got, err := sp.GetClient(id); err != nil || got != c {
					t.Errorf("GetClient(%d) = %v,%v want client", id, got, err)
				}
				if got, err := sp.LookupClient(id); err != nil || got != c {
					t.Errorf("LookupClient(%d) = %v,%v want client", id, got, err)
				}
				if ids := sp.GetClientsId(); ids == nil {
					t.Errorf("GetClientsId returned nil while client %d joined", id)
				}
				if arr := sp.GetClientsArray(); arr != nil && len(arr) == 0 {
					t.Errorf("GetClientsArray returned empty slice while client %d joined", id)
				}
				_ = sp.SendAllBytes(0, &payload)
				if err := sp.DeleteClient(id); err != nil {
					t.Errorf("delete %d: %v", id, err)
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 120; i++ {
			// v2：成员关系由 Manager 权威持有，不再允许替换 clients Map；
			// 保留并发读写快照/缓存的压力覆盖。
			if i%2 == 0 {
				if n := sp.MemberCount(); n < 0 {
					t.Errorf("MemberCount = %d, want >= 0", n)
				}
			} else {
				for _, m := range sp.SnapshotMembers() {
					if m.ClientID == 0 || m.Client == nil {
						t.Errorf("snapshot contains invalid member: %+v", m)
					}
				}
			}
			runtime.Gosched()
		}
	}()
	wg.Wait()
	if got := sp.MemberCount(); got != 0 {
		t.Fatalf("MemberCount after concurrent join/delete = %d, want 0", got)
	}
	if got := len(sp.SnapshotMembers()); got != 0 {
		t.Fatalf("SnapshotMembers after concurrent join/delete = %d, want 0", got)
	}
}
