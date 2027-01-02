package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// setHeartbeatPublishedForTest 在测试中同步原子发布快照与兼容字段镜像。
func setHeartbeatPublishedForTest(srv *Server, idx *heartbeatIndex, compat map[int64]heartbeatCompatEntry) {
	srv.heartbeatCompatMu.Lock()
	srv.heartbeatIdx = idx
	srv.heartbeatCompat = compat
	srv.storeHeartbeatPublishedLocked(idx, compat)
	srv.heartbeatCompatMu.Unlock()
}

func TestHeartbeatCompatLockDomainIndependentRemove(t *testing.T) {
	fake := clock.NewFake(time.Unix(64000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	nowInfo := srv.heartbeatNow()
	raw := func(id int64) *Client {
		return &Client{ID: id, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	}
	a := raw(64001)
	b := raw(64002)
	srv.clients.Insert(a.ID, a)
	srv.clients.Insert(b.ID, b)
	before := srv.heartbeatPublished.Load()
	if before == nil || before.idx == nil {
		t.Fatal("missing initial published state")
	}
	// compat add/remove must not acquire heartbeatIndexMu write lock.
	srv.heartbeatIndexMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.addClientToIndexLocked(a, 0, nowInfo.wall, nowInfo.rel)
		srv.addClientToIndexLocked(b, 3, nowInfo.wall, nowInfo.rel)
		// immutable snapshots: earlier map must not change after later add/remove.
		st2 := srv.heartbeatPublished.Load()
		if len(st2.compat) != 2 {
			t.Errorf("compat add snapshots len = %d", len(st2.compat))
		}
		srv.removeClientFromIndexLocked(a.ID, 0, a)
		srv.removeClientFromIndexLocked(b.ID, 99, nil) // mismatch: no publish
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		srv.heartbeatIndexMu.Unlock()
		t.Fatal("compat add/remove blocked on heartbeatIndexMu")
	}
	srv.heartbeatIndexMu.Unlock()
	st1 := srv.heartbeatPublished.Load()
	if st1.idx != before.idx || st1.epoch != before.epoch {
		t.Fatal("compat updates changed published index/epoch")
	}
	if st1.generation != before.generation+3 {
		t.Fatalf("compat generation = %d, want %d", st1.generation, before.generation+3)
	}
	if _, ok := st1.compat[a.ID]; ok {
		t.Fatal("removed compat entry still present")
	}
	if _, ok := st1.compat[b.ID]; !ok {
		t.Fatal("unrelated compat entry removed")
	}
	srv.clients.Del(a.ID)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after compat remove")
	}
	// remove last compat entry clears snapshot without global lock.
	srv.removeClientFromIndexLocked(b.ID, 3, b)
	srv.clients.Del(b.ID)
	st3 := srv.heartbeatPublished.Load()
	if st3.generation != st1.generation+1 || len(st3.compat) != 0 || st3.idx != before.idx {
		t.Fatalf("final compat remove state = %+v", st3)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after last compat remove")
	}

	// Hook publishes a non-nil compat snapshot without target -> inner removed=false branch.
	c := raw(64003)
	srv.clients.Insert(c.ID, c)
	srv.addClientToIndexLocked(c, 4, nowInfo.wall, nowInfo.rel)
	stC := srv.heartbeatPublished.Load()
	if len(stC.compat) != 1 {
		t.Fatalf("compat pre-hook len = %d", len(stC.compat))
	}
	replaceHook := func() {
		setHeartbeatPublishedForTest(srv, stC.idx, map[int64]heartbeatCompatEntry{})
	}
	heartbeatCompatPublishHook.Store(&replaceHook)
	srv.removeClientFromIndexLocked(c.ID, 4, c)
	heartbeatCompatPublishHook.Store(nil)
	if st := srv.heartbeatPublished.Load(); st.generation != stC.generation+1 {
		t.Fatalf("inner no-removal published unexpectedly: gen=%d", st.generation)
	}
	srv.clients.Del(c.ID)
}

func TestHeartbeatPublicationAtomicGeneration(t *testing.T) {
	fake := clock.NewFake(time.Unix(64100, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	registerHBClient(t, srv, 64101, true)
	st0 := srv.heartbeatPublished.Load()
	if st0 == nil || st0.idx == nil || st0.generation == 0 || st0.epoch != st0.idx.epoch || st0.epoch != srv.heartbeatEpoch.Load() {
		t.Fatalf("initial publication inconsistent: %+v epoch=%d", st0, srv.heartbeatEpoch.Load())
	}
	raw := &Client{ID: 64102, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(raw.ID, raw)
	nowInfo := srv.heartbeatNow()
	srv.addClientToIndexLocked(raw, 0, nowInfo.wall, nowInfo.rel)
	st1 := srv.heartbeatPublished.Load()
	if st1.generation != st0.generation+1 || st1.idx != st0.idx || st1.epoch != st0.epoch || len(st1.compat) != 1 {
		t.Fatalf("compat add publication mismatch: %+v", st1)
	}
	if len(st0.compat) != 0 {
		t.Fatal("previous compat snapshot mutated")
	}
	srv.removeClientFromIndexLocked(raw.ID, 0, raw)
	srv.clients.Del(raw.ID)
	st2 := srv.heartbeatPublished.Load()
	if st2.generation != st1.generation+1 || st2.idx != st0.idx || len(st2.compat) != 0 {
		t.Fatalf("compat remove publication mismatch: %+v", st2)
	}
	if len(st1.compat) != 1 {
		t.Fatal("published compat map mutated after removal")
	}
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
		t.Fatal(err)
	}
	st3 := srv.heartbeatPublished.Load()
	if st3.idx == nil || st3.idx == st0.idx || st3.generation != st2.generation+1 || st3.epoch != st3.idx.epoch || st3.epoch != srv.heartbeatEpoch.Load() {
		t.Fatalf("rebuild publication mismatch: %+v", st3)
	}
	// Failed rebuild leaves published generation/index/compat untouched.
	srv.heartbeatRebuildFailHook = func() bool { return true }
	if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err == nil {
		t.Fatal("expected rebuild failure")
	}
	srv.heartbeatRebuildFailHook = nil
	if got := srv.heartbeatPublished.Load(); got != st3 {
		t.Fatal("failed rebuild changed published state")
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after failed rebuild rollback")
	}
	srv.dropHeartbeatIndex()
	st4 := srv.heartbeatPublished.Load()
	if st4.idx != nil || st4.compat != nil || st4.epoch != 0 || st4.generation != st3.generation+1 {
		t.Fatalf("drop publication mismatch: %+v", st4)
	}
	if idx, compat := srv.heartbeatIndexSnapshot(); idx != nil || len(compat) != 0 {
		t.Fatalf("drop snapshot = %v/%d", idx, len(compat))
	}
	afterDrop := &Client{ID: 64103, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(afterDrop.ID, afterDrop)
	srv.addClientToIndexLocked(afterDrop, 0, nowInfo.wall, nowInfo.rel)
	srv.clients.Del(afterDrop.ID)
	if st := srv.heartbeatPublished.Load(); st.idx != nil || st.compat != nil {
		t.Fatal("add after drop resurrected index/compat")
	}
	var empty *Server
	if idx, compat := empty.heartbeatIndexSnapshot(); idx != nil || len(compat) != 0 {
		t.Fatal("nil server snapshot not empty")
	}
	if !empty.heartbeatHealthCheck() {
		t.Fatal("nil server health false")
	}
}

func TestHeartbeatCompatConcurrentPublicationScanAndRebuild(t *testing.T) {
	fake := clock.NewFake(time.Unix(64200, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 60, 60, fake)
	forceHBIndexQualified(srv)
	clients := make([]*Client, 4)
	for i := range clients {
		clients[i] = registerHBClient(t, srv, int64(64210+i), i%2 == 0)
	}
	raw := &Client{ID: 64250, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(raw.ID, raw)
	srv.serverLock().Lock()
	srv.addClientToIndexLocked(raw, 0, fake.Now(), 0)
	srv.serverLock().Unlock()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan string, 16)
	fail := func(msg string) {
		select {
		case errCh <- msg:
		default:
		}
	}
	// compat toggle under ServerMutex (live map + compat snapshot kept consistent).
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 25; i++ {
			srv.serverLock().Lock()
			if i%2 == 0 {
				srv.clients.Insert(raw.ID, raw)
				srv.addClientToIndexLocked(raw, 0, fake.Now(), 0)
			} else {
				if _, ok := srv.clients.Get(raw.ID); ok {
					srv.clients.Del(raw.ID)
				}
				srv.removeClientFromIndexLocked(raw.ID, 0, raw)
			}
			srv.serverLock().Unlock()
		}
	}()
	// rebuild + scan + SetAuth + register/close + readers concurrently.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 12; i++ {
			if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
				fail("rebuild failed: " + err.Error())
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 20; i++ {
			if err := srv.CheckHeartbeat(); err != nil {
				fail("scan failed: " + err.Error())
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 40; i++ {
			clients[i%len(clients)].SetAuth(i%2 == 0)
			srv.drainPendingAuthRearms()
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 25; i++ {
			id := int64(64300 + i)
			c := NewWebSocketClient(id, "split-pub", "/", PC_WEB, nil, srv)
			if !srv.tryRegisterClient(c) {
				fail("register failed")
				return
			}
			if !srv.deleteClientOwner(id, c) {
				fail("delete failed")
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		var lastGen uint64
		for i := 0; i < 80; i++ {
			st := srv.heartbeatPublished.Load()
			if st != nil {
				if st.generation < lastGen {
					fail("publication generation regressed")
					return
				}
				lastGen = st.generation
				if st.idx != nil && st.epoch != st.idx.epoch {
					fail("published idx/epoch mismatch")
					return
				}
			}
			_, _ = srv.heartbeatIndexSnapshot()
			_ = srv.Stats()
			if !srv.heartbeatHealthCheck() {
				fail("health check failed during concurrent publication")
				return
			}
		}
	}()
	close(start)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent heartbeat publication deadlocked")
	}
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
	srv.serverLock().Lock()
	if _, ok := srv.clients.Get(raw.ID); ok {
		srv.clients.Del(raw.ID)
		srv.removeClientFromIndexLocked(raw.ID, 0, raw)
	}
	srv.serverLock().Unlock()
	if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
		t.Fatal(err)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("final health check failed")
	}
}

func TestHeartbeatCompatCleanupAndTokenRebuild(t *testing.T) {
	fake := clock.NewFake(time.Unix(64400, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	indexed := registerHBClient(t, srv, 64401, false)
	// compat client marked CLOSED must be cleaned by index scan compat channel.
	closedCompat := &Client{ID: 64402, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	srv.clients.Insert(closedCompat.ID, closedCompat)
	nowInfo := srv.heartbeatNow()
	srv.addClientToIndexLocked(closedCompat, 0, nowInfo.wall, nowInfo.rel)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed with compat client")
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.clients.Get(closedCompat.ID); ok {
		t.Fatal("closed compat client not cleaned")
	}
	st := srv.heartbeatPublished.Load()
	if _, ok := st.compat[closedCompat.ID]; ok {
		t.Fatal("closed compat entry not removed from snapshot")
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after compat cleanup")
	}

	// token exhaustion rebuild preserves compat entries and journal replay.
	compatLive := &Client{ID: 64403, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(compatLive.ID, compatLive)
	srv.serverLock().Lock()
	srv.addClientToIndexLocked(compatLive, 0, srv.heartbeatNow().wall, srv.heartbeatNow().rel)
	srv.serverLock().Unlock()
	forceNextAutoTokenCollision(t, srv)
	oldSt := srv.heartbeatPublished.Load()
	buildEntered := make(chan struct{})
	buildRelease := make(chan struct{})
	srv.heartbeatRebuildFailHook = func() bool {
		close(buildEntered)
		<-buildRelease
		return false
	}
	c2 := NewWebSocketClient(64404, "compat-token", "/", PC_WEB, nil, srv)
	done := make(chan bool, 1)
	go func() { done <- srv.tryRegisterClient(c2) }()
	waitHeartbeatSignal(t, buildEntered, "token rebuild did not enter build")
	if cur := srv.heartbeatPublished.Load(); cur != oldSt {
		t.Fatal("published state changed during build before swap")
	}
	if idx, compat := srv.heartbeatIndexSnapshot(); idx != oldSt.idx || len(compat) != 1 {
		t.Fatal("snapshot pair changed during build")
	}
	indexed.SetAuth(true)
	close(buildRelease)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("register after token rebuild failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("token rebuild did not finish")
	}
	srv.heartbeatRebuildFailHook = nil
	newSt := srv.heartbeatPublished.Load()
	if newSt.idx == oldSt.idx || newSt.epoch != newSt.idx.epoch || newSt.generation <= oldSt.generation {
		t.Fatalf("token rebuild publication mismatch: old=%+v new=%+v", oldSt, newSt)
	}
	if _, ok := newSt.compat[compatLive.ID]; !ok {
		t.Fatal("compat entry lost after token rebuild")
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after token rebuild with compat")
	}
	nowInfo = srv.heartbeatNow()
	res := srv.heartbeatEvaluate(indexed, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot()))
	entry, ok := heartbeatEntrySnapshot(srv, indexed.ID)
	if !ok || entry.authEpoch != res.authEpoch || entry.token != indexed.connState.RegistrationToken() {
		t.Fatalf("journal replay/token entry mismatch: %+v res=%+v", entry, res)
	}
}
