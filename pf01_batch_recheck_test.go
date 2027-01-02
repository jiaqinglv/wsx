package ws

import (
	"sync"
	"testing"
)

func TestPF01BatchMemberStateHelpers(t *testing.T) {
	var nilSpace *Space
	if b := nilSpace.batchMemberStates([]spaceMember{{id: 1}}); b.adapter != nil || len(b.current) != 0 {
		t.Fatalf("nil space batch = %+v", b)
	}
	if b := (&Space{spaceMutex: new(sync.RWMutex)}).batchMemberStates([]spaceMember{{id: 1}}); b.adapter != nil || len(b.current) != 1 || b.current[0] {
		t.Fatalf("unnamed space batch = %+v", b)
	}
	if b := (&Space{spaceMutex: new(sync.RWMutex), name: "deleted", deleted: true}).batchMemberStates([]spaceMember{{id: 1}}); b.adapter != nil || len(b.current) != 1 || b.current[0] {
		t.Fatalf("deleted space batch = %+v", b)
	}

	sp, err := NewSpace("pf01-batch-state", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(8101)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	batch := sp.batchMemberStates([]spaceMember{{id: c.ID, client: c, token: 1, version: sp.MemberVersion()}})
	if batch.adapter == nil || len(batch.current) != 1 || !batch.current[0] || batch.mismatch {
		t.Fatalf("fresh batch = %+v", batch)
	}
	if batch.stale() {
		t.Fatal("fresh batch unexpectedly stale")
	}

	// 直接覆盖 closed 状态的批量消费分支。
	closed := spaceRound2Client(8102)
	closed.rwMutex.Lock()
	testSetClientStatus(closed, CLOSED)
	closed.rwMutex.Unlock()
	closing, auth, current := sp.broadcastMemberStateWithBatch(closed, 0, batch)
	if !closing || auth || current {
		t.Fatalf("closed batch state = (%v,%v,%v), want (true,false,false)", closing, auth, current)
	}
	closing, _, current = sp.broadcastMemberStateWithBatch(c, 0, batch)
	if closing || !current {
		t.Fatalf("fresh batch state = (%v,%v)", closing, current)
	}
	async := spaceRound2Client(8103)
	async.asyncCloseStarted.Store(true)
	closing, auth, current = sp.broadcastMemberStateWithBatch(async, 0, batch)
	if !closing || auth || current {
		t.Fatalf("async-closing batch state = (%v,%v,%v), want (true,false,false)", closing, auth, current)
	}
	closing, auth, current = sp.broadcastMemberStateWithBatch(&Client{ID: 9}, 0, batch)
	if !closing || auth || current {
		t.Fatalf("nil-mutex batch state = (%v,%v,%v), want (true,false,false)", closing, auth, current)
	}
}

func TestPF01AdapterMemberStatesForBranches(t *testing.T) {
	sp, err := NewSpace("pf01-adapter-batch", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(8201)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	a := testSpaceAdapter(sp)
	name := sp.GetName()
	version := sp.MemberVersion()
	token := testSpaceToken(sp, c.ID)

	if cur, mis, key, obs := a.memberStatesFor(sp, "", nil, false); len(cur) != 0 || mis || key != "" || obs != 0 {
		t.Fatalf("empty name batch = (%v,%v,%q,%d)", cur, mis, key, obs)
	}
	if cur, mis, key, obs := a.memberStatesFor(sp, name, nil, false); len(cur) != 0 || mis || key != "" || obs != 0 {
		t.Fatalf("empty members batch = (%v,%v,%q,%d)", cur, mis, key, obs)
	}
	full := []spaceMember{
		{id: c.ID, client: c, token: token, version: version},
		{id: 999, client: nil, token: 1, version: version},
	}
	cur, mis, key, obs := a.memberStatesFor(sp, name, full, false)
	if len(cur) != 2 || !cur[0] || cur[1] || mis || key == "" || obs != version {
		t.Fatalf("mixed batch = (%v,%v,%q,%d) version=%d", cur, mis, key, obs, version)
	}
	cur, mis, _, _ = a.memberStatesFor(sp, name, full, true)
	if len(cur) != 2 || cur[0] || cur[1] || mis {
		t.Fatalf("deleted batch = (%v,%v)", cur, mis)
	}
	stale := []spaceMember{{id: c.ID, client: c, token: token, version: version + 10}}
	cur, mis, _, _ = a.memberStatesFor(sp, name, stale, false)
	if len(cur) != 1 || !cur[0] || !mis {
		t.Fatalf("stale version batch = (%v,%v), want ([true],true)", cur, mis)
	}
	// nil space 走 lookupKey shadowKey 分支，仍可按名称精确复核。
	cur, mis, _, _ = a.memberStatesFor(nil, name, full, false)
	if len(cur) != 2 || !cur[0] || cur[1] || mis {
		t.Fatalf("nil space batch = (%v,%v)", cur, mis)
	}

	// foreign live pointer 分支：byKey 指向其他空间指针时批量复核全部拒绝。
	ad := newSpaceManagerAdapter("pf01-adapter-batch-foreign")
	spA := &Space{name: "same"}
	spB := &Space{name: "same"}
	ad.mu.Lock()
	ad.ensureMapsLocked()
	foreignKey := ad.spaceKeyLocked(spA, "same")
	ad.index[foreignKey] = spB
	ad.mu.Unlock()
	cur, mis, _, _ = ad.memberStatesFor(spA, "same", []spaceMember{{id: 1, client: &Client{ID: 1}, token: 1, version: 0}}, false)
	if len(cur) != 1 || cur[0] || mis {
		t.Fatalf("foreign live batch = (%v,%v), want ([false],false)", cur, mis)
	}
}
