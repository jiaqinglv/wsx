package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	internalregistry "github.com/jiaqinglv/wsx/internal/registry"
)

func forceNextAutoTokenCollision(t *testing.T, srv *Server) {
	t.Helper()
	reg := srv.registry
	if reg == nil {
		t.Fatal("server registry missing")
	}
	token := internalregistry.TokenNamespaceBit | (reg.TokenSequence() + 1)
	if _, err := reg.Register(59000, token); err != nil {
		t.Fatalf("seed token collision failed: %v", err)
	}
}

// TestHeartbeatIndexTokenExhaustionRebuildLockSplit 验证 token 耗尽回退的索引重建
// 不再持有 heartbeatIndexMu 写锁：构建阶段可并发快照/重排，swap 前 SetAuth 经由
// journal 重放；构建失败时清理 journal 并保留旧索引。
func TestHeartbeatIndexTokenExhaustionRebuildLockSplit(t *testing.T) {
	fake := clock.NewFake(time.Unix(58000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c1 := registerHBClient(t, srv, 58001, false)
	forceNextAutoTokenCollision(t, srv)

	buildEntered := make(chan struct{})
	buildRelease := make(chan struct{})
	srv.heartbeatRebuildFailHook = func() bool {
		close(buildEntered)
		<-buildRelease
		return false
	}
	swapEntered := make(chan struct{})
	swapRelease := make(chan struct{})
	swapHook := func() {
		close(swapEntered)
		<-swapRelease
	}
	heartbeatBuildSwapHook.Store(&swapHook)
	defer heartbeatBuildSwapHook.Store(nil)

	c2 := NewWebSocketClient(58002, "token-split", "/", PC_WEB, nil, srv)
	done := make(chan bool, 1)
	go func() {
		done <- srv.tryRegisterClient(c2)
	}()
	waitHeartbeatSignal(t, buildEntered, "token rebuild did not enter build")

	// 构建期间全局写锁必须空闲，快照可并发完成。
	if !srv.heartbeatIndexMu.TryLock() {
		t.Fatal("token rebuild held heartbeatIndexMu write lock during build")
	}
	srv.heartbeatIndexMu.Unlock()
	if idx, _ := srv.heartbeatIndexSnapshot(); idx == nil {
		t.Fatal("snapshot lost old index during token rebuild")
	}
	close(buildRelease)

	waitHeartbeatSignal(t, swapEntered, "token rebuild did not reach pre-swap")
	// swap 前 SetAuth 应记录 journal 并在发布阶段重放。
	c1.SetAuth(true)
	close(swapRelease)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("tryRegisterClient failed after token rebuild")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("token rebuild did not finish")
	}
	srv.heartbeatRebuildFailHook = nil
	heartbeatBuildSwapHook.Store(nil)
	if c1.connState.RegistrationToken() == 0 || c2.connState.RegistrationToken() == 0 ||
		c1.connState.RegistrationToken() == c2.connState.RegistrationToken() {
		t.Fatalf("tokens after rebuild c1=%d c2=%d", c1.connState.RegistrationToken(), c2.connState.RegistrationToken())
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after token rebuild")
	}
	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	res := srv.heartbeatEvaluate(c1, nowInfo.wall, nowInfo.rel, cfg)
	entry, ok := heartbeatEntrySnapshot(srv, c1.ID)
	if !ok || entry.authEpoch != res.authEpoch || entry.kind != heartbeatEntryKindFor(c1, res.isAuth) {
		t.Fatalf("journal replay after token rebuild lost SetAuth: entry=%+v res=%+v", entry, res)
	}

	// 构建失败分支：清理 journal，不替换旧索引。
	failFake := clock.NewFake(time.Unix(58100, 0))
	failSrv := newHBIndexServer(t, "index", 4, 1000, 5, 5, failFake)
	forceHBIndexQualified(failSrv)
	oldClient := registerHBClient(t, failSrv, 58101, false)
	forceNextAutoTokenCollision(t, failSrv)
	failSrv.heartbeatRebuildFailHook = func() bool { return true }
	c3 := NewWebSocketClient(58102, "token-fail", "/", PC_WEB, nil, failSrv)
	if !failSrv.tryRegisterClient(c3) {
		t.Fatal("retry registration after failed rebuild should succeed")
	}
	failSrv.heartbeatRebuildFailHook = nil
	if oldClient.connState.RegistrationToken() == 0 {
		t.Fatal("old client token zero after failed rebuild")
	}
	failSrv.heartbeatIndexMu.RLock()
	tracked := failSrv.heartbeatBuildJournal != nil
	failSrv.heartbeatIndexMu.RUnlock()
	if tracked {
		t.Fatal("failed token rebuild left journal tracked")
	}

	// 无索引/兼容集合时 token 重建快速返回。
	idle := covManualServer()
	reg, _ := internalregistry.New(0)
	idle.registry = reg
	if !idle.rebuildRegistryTokensLocked(idle.heartbeatNow()) {
		t.Fatal("idle token rebuild returned false")
	}
}

// TestHeartbeatIndexCompatCopyOnWriteBranches 覆盖 compat 快照复制的空/非空分支、
// 删除匹配优先级（token 0/token 相等/client 身份）及发布阶段与 drop 并发时放弃发布。
func TestHeartbeatIndexCompatCopyOnWriteBranches(t *testing.T) {
	fake := clock.NewFake(time.Unix(58200, 0))
	nowInfo := (&Server{clock: fake}).heartbeatNow()
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	raw := func(id int64) *Client {
		return &Client{ID: id, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	}

	// 已有 compat 基础表时追加新条目（复制非空表）。
	a := raw(60001)
	b := raw(60002)
	srv.addClientToIndexLocked(a, 5, nowInfo.wall, nowInfo.rel)
	srv.addClientToIndexLocked(b, 7, nowInfo.wall, nowInfo.rel)
	srv.heartbeatIndexMu.RLock()
	if len(srv.heartbeatCompat) != 2 || srv.heartbeatCompat[a.ID].token != 5 || srv.heartbeatCompat[b.ID].token != 7 {
		srv.heartbeatIndexMu.RUnlock()
		t.Fatalf("compat add copy mismatch: %+v", srv.heartbeatCompat)
	}
	srv.heartbeatIndexMu.RUnlock()

	// 存在索引条目且 compat 非空时删除索引客户端：移除 shard 条目但保留 compat。
	indexed := registerHBClient(t, srv, 60010, true)
	srv.removeClientFromIndexLocked(indexed.ID, indexed.connState.RegistrationToken(), indexed)
	if _, ok := heartbeatEntrySnapshot(srv, indexed.ID); ok {
		t.Fatal("indexed client entry not removed while compat non-empty")
	}
	srv.heartbeatIndexMu.RLock()
	_, kept := srv.heartbeatCompat[a.ID]
	srv.heartbeatIndexMu.RUnlock()
	if !kept {
		t.Fatal("unrelated compat entry removed")
	}

	// token==0 匹配。
	srv.removeClientFromIndexLocked(a.ID, 0, nil)
	// token 精确匹配。
	srv.removeClientFromIndexLocked(b.ID, 7, nil)
	srv.heartbeatIndexMu.RLock()
	if len(srv.heartbeatCompat) != 0 {
		srv.heartbeatIndexMu.RUnlock()
		t.Fatalf("compat entries not removed: %+v", srv.heartbeatCompat)
	}
	srv.heartbeatIndexMu.RUnlock()

	// compat 非空时 indexed 删除走 compatLen>0 且 removed=false 分支。
	c := raw(60003)
	d := raw(60004)
	e := raw(60005)
	srv.addClientToIndexLocked(c, 9, nowInfo.wall, nowInfo.rel)
	srv.addClientToIndexLocked(d, 9, nowInfo.wall, nowInfo.rel)
	srv.addClientToIndexLocked(e, 9, nowInfo.wall, nowInfo.rel)
	// expected 身份匹配。
	srv.removeClientFromIndexLocked(d.ID, 99, d)
	// 不匹配：token 与 expected 均不同。
	other := raw(60006)
	srv.removeClientFromIndexLocked(e.ID, 99, other)
	srv.heartbeatIndexMu.RLock()
	_, eStill := srv.heartbeatCompat[e.ID]
	srv.heartbeatIndexMu.RUnlock()
	if !eStill {
		t.Fatal("mismatched compat removal deleted entry")
	}
	srv.removeClientFromIndexLocked(e.ID, 99, e)
	srv.removeClientFromIndexLocked(c.ID, 9, nil)

	// 发布前并发 drop：add 发布放弃，不复活索引/compat。
	dropSrv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	dropAddHook := func() { dropSrv.dropHeartbeatIndex() }
	heartbeatCompatPublishHook.Store(&dropAddHook)
	dropSrv.addClientToIndexLocked(raw(60020), 0, nowInfo.wall, nowInfo.rel)
	heartbeatCompatPublishHook.Store(nil)
	if dropSrv.heartbeatIdx != nil || dropSrv.heartbeatCompat != nil {
		t.Fatal("compat add resurrected dropped index/compat")
	}

	// 发布前并发 drop：remove 发布放弃，不把旧快照写回 nil compat。
	dropSrv2 := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	setHeartbeatPublishedForTest(dropSrv2, nil, map[int64]heartbeatCompatEntry{c.ID: {client: c, token: 9}})
	dropRemoveHook := func() { dropSrv2.dropHeartbeatIndex() }
	heartbeatCompatPublishHook.Store(&dropRemoveHook)
	dropSrv2.removeClientFromIndexLocked(c.ID, 9, c)
	heartbeatCompatPublishHook.Store(nil)
	if dropSrv2.heartbeatCompat != nil {
		t.Fatal("compat remove resurrected entry after drop")
	}
}

// TestHeartbeatIndexCompatConcurrentSnapshot 验证 compat 写路径与快照/Stats 并发读写
// 在 -race 下安全且最终计数一致。
func TestHeartbeatIndexCompatConcurrentSnapshot(t *testing.T) {
	fake := clock.NewFake(time.Unix(58300, 0))
	nowInfo := (&Server{clock: fake}).heartbeatNow()
	srv := newHBIndexServer(t, "index", 8, 1000, 5, 5, fake)
	indexed := registerHBClient(t, srv, 61000, true)
	compatClient := &Client{ID: 61001, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(compatClient.ID, compatClient)

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 30; i++ {
			srv.serverLock().Lock()
			srv.addClientToIndexLocked(compatClient, 0, nowInfo.wall, nowInfo.rel)
			srv.removeClientFromIndexLocked(compatClient.ID, 0, compatClient)
			srv.removeClientFromIndexLocked(indexed.ID, 0, nil)
			srv.addClientToIndexLocked(indexed, indexed.connState.RegistrationToken(), nowInfo.wall, nowInfo.rel)
			srv.serverLock().Unlock()
		}
	}()
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 30; i++ {
				_, _ = srv.heartbeatIndexSnapshot()
				_ = srv.Stats()
			}
		}()
	}
	close(start)
	wg.Wait()
	srv.serverLock().Lock()
	srv.addClientToIndexLocked(compatClient, 0, nowInfo.wall, nowInfo.rel)
	srv.serverLock().Unlock()
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after compat concurrent writes")
	}
}

// TestHeartbeatIndexInitRaceWithRegisterAndSnapshot 验证初始化构建/swap 与注册及
// 索引快照并发时无锁反转、无半初始化可见且最终健康。
func TestHeartbeatIndexInitRaceWithRegisterAndSnapshot(t *testing.T) {
	fake := clock.NewFake(time.Unix(58400, 0))
	srv := covManualServer()
	cfg := newHBTestConfig("shadow", 4, 1000, 5, 5)
	srv.cfg = cfg
	srv.config = cfg.Clone()
	srv.clock = fake

	swapEntered := make(chan struct{})
	swapRelease := make(chan struct{})
	swapHook := func() {
		close(swapEntered)
		<-swapRelease
	}
	heartbeatBuildSwapHook.Store(&swapHook)
	defer heartbeatBuildSwapHook.Store(nil)

	scanDone := make(chan error, 1)
	go func() {
		scanDone <- srv.CheckHeartbeat()
	}()
	waitHeartbeatSignal(t, swapEntered, "init did not reach pre-swap")
	if idx, compat := srv.heartbeatIndexSnapshot(); idx != nil || len(compat) != 0 {
		t.Fatal("unpublished init index visible before swap")
	}
	c := NewWebSocketClient(62001, "init-race", "/", PC_WEB, nil, srv)
	regDone := make(chan bool, 1)
	go func() {
		regDone <- srv.tryRegisterClient(c)
	}()
	close(swapRelease)
	select {
	case err := <-scanDone:
		if err != nil {
			t.Fatalf("initial CheckHeartbeat failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("initial CheckHeartbeat did not finish")
	}
	select {
	case ok := <-regDone:
		if !ok {
			t.Fatal("register during init failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("register during init did not finish")
	}
	heartbeatBuildSwapHook.Store(nil)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after init/register race")
	}
	nowInfo := srv.heartbeatNow()
	cfgHB := deriveHeartbeatConfig(srv.configSnapshot())
	res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfgHB)
	entry, ok := heartbeatEntrySnapshot(srv, c.ID)
	if !ok || entry.token != c.connState.RegistrationToken() || entry.authEpoch != res.authEpoch {
		t.Fatalf("client missing/wrong after init race: entry=%+v ok=%v", entry, ok)
	}
}

// TestHeartbeatIndexCloseRebuildRace 覆盖关闭（owner 删除）、SetAuth 重排、rebuild 与
// 快照并发交织，验证最终索引健康且无残留条目。
func TestHeartbeatIndexCloseRebuildRace(t *testing.T) {
	fake := clock.NewFake(time.Unix(58500, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 1, 10, fake)
	forceHBIndexQualified(srv)
	clients := make([]*Client, 6)
	for i := range clients {
		clients[i] = registerHBClient(t, srv, int64(63000+i), false)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range clients[:3] {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if !srv.deleteClientOwner(c.ID, c) {
				t.Errorf("close client %d failed", c.ID)
			}
		}()
	}
	for _, c := range clients[3:] {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 15; j++ {
				c.SetAuth(j%2 == 0)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		cfg := deriveHeartbeatConfig(srv.configSnapshot())
		for j := 0; j < 15; j++ {
			if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
				t.Errorf("rebuild failed: %v", err)
				return
			}
			_, _ = srv.heartbeatIndexSnapshot()
		}
	}()
	close(start)
	wg.Wait()
	srv.drainPendingAuthRearms()
	if err := srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false); err != nil {
		t.Fatalf("final rebuild failed: %v", err)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after close/rebuild race")
	}
	for _, c := range clients[:3] {
		if _, ok := srv.clients.Get(c.ID); ok {
			t.Fatalf("closed client %d still live", c.ID)
		}
		if _, ok := heartbeatEntrySnapshot(srv, c.ID); ok {
			t.Fatalf("closed client %d left index entry", c.ID)
		}
	}
}
