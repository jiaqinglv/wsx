package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// TestHeartbeatIndexAddRemoveUnderSharedLock 验证常规索引注册/删除在仅持有
// heartbeatIndexMu 读锁时即可完成（旧实现需要全局写锁会在此死锁），
// 同时覆盖 legacy 空索引路径的共享读锁快速返回。
func TestHeartbeatIndexAddRemoveUnderSharedLock(t *testing.T) {
	fake := clock.NewFake(time.Unix(51000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	nowInfo := srv.heartbeatNow()
	c := NewWebSocketClient(51001, "shared", "/", PC_WEB, nil, srv)
	c.connState.SetRegistrationToken(77)

	srv.heartbeatIndexMu.RLock()
	added := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan struct{})
	go func() {
		srv.addClientToIndexLocked(c, 77, nowInfo.wall, nowInfo.rel)
		close(added)
		<-resume
		srv.removeClientFromIndexLocked(c.ID, 77, c)
		close(done)
	}()
	select {
	case <-added:
	case <-time.After(2 * time.Second):
		srv.heartbeatIndexMu.RUnlock()
		t.Fatal("indexed add blocked on exclusive heartbeatIndexMu")
	}
	shard := srv.heartbeatIdx.shardFor(c.ID)
	shard.mu.Lock()
	_, present := shard.entries[c.ID]
	shard.mu.Unlock()
	if !present {
		srv.heartbeatIndexMu.RUnlock()
		t.Fatal("indexed add did not insert shard entry")
	}
	close(resume)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		srv.heartbeatIndexMu.RUnlock()
		t.Fatal("indexed remove blocked on exclusive heartbeatIndexMu")
	}
	srv.heartbeatIndexMu.RUnlock()
	shard.mu.Lock()
	_, present = shard.entries[c.ID]
	shard.mu.Unlock()
	if present {
		t.Fatal("indexed remove left shard entry")
	}

	// legacy 空索引：add/remove 均只需共享读锁快速返回。
	legacy := newHBIndexServer(t, "legacy", 4, 1000, 5, 5, fake)
	lc := NewWebSocketClient(51002, "legacy-shared", "/", PC_WEB, nil, legacy)
	lc.connState.SetRegistrationToken(78)
	legacy.heartbeatIndexMu.RLock()
	doneLegacy := make(chan struct{})
	go func() {
		legacy.addClientToIndexLocked(lc, 78, nowInfo.wall, nowInfo.rel)
		legacy.removeClientFromIndexLocked(lc.ID, 78, lc)
		close(doneLegacy)
	}()
	select {
	case <-doneLegacy:
	case <-time.After(2 * time.Second):
		legacy.heartbeatIndexMu.RUnlock()
		t.Fatal("legacy add/remove blocked on exclusive heartbeatIndexMu")
	}
	legacy.heartbeatIndexMu.RUnlock()
	if legacy.heartbeatCompat != nil {
		t.Fatal("legacy empty index created compat entries")
	}
}

// TestHeartbeatIndexAddRemoveFastPathBranches 覆盖共享读锁路径的兼容/缺失分片分支。
func TestHeartbeatIndexAddRemoveFastPathBranches(t *testing.T) {
	fake := clock.NewFake(time.Unix(52000, 0))
	nowInfo := (&Server{clock: fake}).heartbeatNow()

	// compat 写路径在 idx 为 nil 时直接返回，不初始化兼容集合。
	legacy := newHBIndexServer(t, "legacy", 4, 1000, 5, 5, fake)
	raw := &Client{ID: 52001, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	legacy.addClientToIndexLocked(raw, 0, nowInfo.wall, nowInfo.rel)
	if legacy.heartbeatCompat != nil {
		t.Fatal("nil index compat add initialized map")
	}

	// 无兼容集合时 remove 走共享读锁路径：token 不匹配/缺失分片/缺失条目均安全。
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	c := registerHBClient(t, srv, 52002, true)
	token := c.connState.RegistrationToken()
	srv.removeClientFromIndexLocked(c.ID, token+999, c)
	if _, ok := srv.heartbeatIdx.shardFor(c.ID).entries[c.ID]; !ok {
		t.Fatal("token mismatch removed entry")
	}
	srv.removeClientFromIndexLocked(52003, 0, nil)
	srv.removeClientFromIndexLocked(c.ID, token, c)
	if _, ok := srv.heartbeatIdx.shardFor(c.ID).entries[c.ID]; ok {
		t.Fatal("matching token did not remove entry")
	}
	srv.removeClientFromIndexLocked(c.ID, token, c)

	// idx 非空但 shards 为空：共享读锁路径 shardFor nil 分支。
	savedShards := srv.heartbeatIdx.shards
	srv.heartbeatIdx.shards = nil
	srv.removeClientFromIndexLocked(c.ID, token, c)
	srv.heartbeatIdx.shards = savedShards

	// idx nil 但 compat 非空：回退全局写锁路径清理兼容集合。
	setHeartbeatPublishedForTest(srv, nil, map[int64]heartbeatCompatEntry{
		52004: {client: raw, token: 9},
	})
	srv.removeClientFromIndexLocked(52004, 9, raw)
	_, ok := srv.heartbeatPublished.Load().compat[52004]
	if ok {
		t.Fatal("compat fallback path did not delete entry")
	}
}

// TestHeartbeatIndexLockOptConcurrent 验证共享读锁注册/删除、健康检查与重建在 -race
// 下并发执行保持一致且不产生假健康告警。
func TestHeartbeatIndexLockOptConcurrent(t *testing.T) {
	fake := clock.NewFake(time.Unix(53000, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 5, 5, fake)
	const workers = 4
	const iterations = 25
	var wg sync.WaitGroup
	errCh := make(chan string, workers*iterations)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				id := int64(54000 + worker*1000 + j)
				c := NewWebSocketClient(id, "lock-opt", "/", PC_WEB, nil, srv)
				if !srv.tryRegisterClient(c) {
					errCh <- "tryRegisterClient failed"
					return
				}
				if !srv.deleteClientOwner(id, c) {
					errCh <- "deleteClientOwner failed"
					return
				}
			}
		}(w)
	}
	for i := 0; i < 20; i++ {
		if !srv.heartbeatHealthCheck() {
			errCh <- "health check failed during concurrent add/remove"
			break
		}
		if err := srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false); err != nil {
			errCh <- "rebuild failed: " + err.Error()
			break
		}
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("final health check failed")
	}
}

func waitHeartbeatSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func heartbeatEntrySnapshot(srv *Server, id int64) (heartbeatEntry, bool) {
	srv.heartbeatIndexMu.RLock()
	idx := srv.heartbeatIdx
	srv.heartbeatIndexMu.RUnlock()
	if idx == nil {
		return heartbeatEntry{}, false
	}
	sh := idx.shardFor(id)
	if sh == nil {
		return heartbeatEntry{}, false
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.entries[id]; ok && e != nil {
		return *e, true
	}
	return heartbeatEntry{}, false
}

// TestHeartbeatIndexRebuildReplaysSetAuthRearm 覆盖 SetAuth 在构建快照后、swap 前发生，
// 以及 swap 完成后发生的 rearm 窗口，验证 swap 重放不丢失认证超时变更。
func TestHeartbeatIndexRebuildReplaysSetAuthRearm(t *testing.T) {
	fake := clock.NewFake(time.Unix(55000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 1, 10, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 55001, false)
	fake.Advance(2 * time.Second)
	c.updateHartBeat()

	beforeSwap := make(chan struct{})
	releaseSwap := make(chan struct{})
	hook := func() {
		close(beforeSwap)
		<-releaseSwap
	}
	heartbeatBuildSwapHook.Store(&hook)
	defer heartbeatBuildSwapHook.Store(nil)

	done := make(chan error, 1)
	go func() {
		done <- srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false)
	}()
	waitHeartbeatSignal(t, beforeSwap, "rebuild did not reach pre-swap barrier")

	// 构建快照已完成，此时 SetAuth 的 rearm 只更新旧索引并记录日志。
	c.SetAuth(true)
	oldEpoch := c.connState.AuthEpoch()
	oldEntry, ok := heartbeatEntrySnapshot(srv, c.ID)
	if !ok || oldEntry.authEpoch != oldEpoch || oldEntry.kind != heartbeatEntryHeartbeat {
		t.Fatalf("pre-swap rearm not applied to old index: %+v ok=%v", oldEntry, ok)
	}
	close(releaseSwap)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rebuild failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("rebuild did not finish after swap barrier")
	}

	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
	entry, ok := heartbeatEntrySnapshot(srv, c.ID)
	if !ok || entry.authEpoch != res.authEpoch || entry.kind != heartbeatEntryHeartbeat || entry.deadlineRel != res.deadlineRel {
		t.Fatalf("swap replay lost SetAuth rearm: entry=%+v res=%+v", entry, res)
	}
	if got := srv.heartbeatIndexRearms.Load(); got != 1 {
		t.Fatalf("internal replay double-counted rearms: %d", got)
	}

	// swap 后 SetAuth 直接更新新索引。
	c.SetAuth(false)
	res = srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
	entry, ok = heartbeatEntrySnapshot(srv, c.ID)
	if !ok || entry.authEpoch != res.authEpoch || entry.kind != heartbeatEntryAuth || entry.deadlineRel != res.deadlineRel {
		t.Fatalf("post-swap SetAuth rearm mismatch: entry=%+v res=%+v", entry, res)
	}
	if got := srv.heartbeatIndexRearms.Load(); got != 2 {
		t.Fatalf("post-swap rearm count = %d", got)
	}
}

// TestHeartbeatIndexRebuildJournalDuringBuildAndAbort 覆盖构建期间的多次 SetAuth 重排合并日志，
// 以及构建失败时清理日志分支。
func TestHeartbeatIndexRebuildJournalDuringBuildAndAbort(t *testing.T) {
	fake := clock.NewFake(time.Unix(56000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 1, 10, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 56001, false)
	fake.Advance(2 * time.Second)
	c.updateHartBeat()

	entered := make(chan struct{})
	release := make(chan struct{})
	srv.heartbeatRebuildFailHook = func() bool {
		close(entered)
		<-release
		return false
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false)
	}()
	waitHeartbeatSignal(t, entered, "rebuild did not enter hook")
	c.SetAuth(true)
	c.SetAuth(false)
	c.SetAuth(true) // 合并日志保留最新 epoch
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rebuild failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("rebuild did not finish")
	}
	srv.heartbeatRebuildFailHook = nil
	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
	entry, ok := heartbeatEntrySnapshot(srv, c.ID)
	if !ok || entry.authEpoch != res.authEpoch || entry.deadlineRel != res.deadlineRel {
		t.Fatalf("journal replay mismatch after build: entry=%+v res=%+v", entry, res)
	}

	d := registerHBClient(t, srv, 56002, false)
	enteredFail := make(chan struct{})
	releaseFail := make(chan struct{})
	srv.heartbeatRebuildFailHook = func() bool {
		close(enteredFail)
		<-releaseFail
		return true
	}
	failDone := make(chan error, 1)
	go func() {
		failDone <- srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false)
	}()
	waitHeartbeatSignal(t, enteredFail, "failing rebuild did not enter hook")
	d.SetAuth(true)
	close(releaseFail)
	select {
	case err := <-failDone:
		if err == nil {
			t.Fatal("expected injected rebuild failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failing rebuild did not finish")
	}
	srv.heartbeatRebuildFailHook = nil
	srv.heartbeatIndexMu.RLock()
	tracked := srv.heartbeatBuildJournal != nil
	srv.heartbeatIndexMu.RUnlock()
	if tracked {
		t.Fatal("failed rebuild left journal tracked")
	}
}

// TestHeartbeatIndexLockOptConcurrentSetAuthRebuild 验证并发 SetAuth/rearm 与 rebuild 交织后
// 索引条目与客户端认证状态保持一致且健康检查通过。
func TestHeartbeatIndexLockOptConcurrentSetAuthRebuild(t *testing.T) {
	fake := clock.NewFake(time.Unix(57000, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 1, 10, fake)
	forceHBIndexQualified(srv)
	clients := make([]*Client, 6)
	for i := range clients {
		clients[i] = registerHBClient(t, srv, int64(57100+i), false)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range clients {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 20; j++ {
				c.SetAuth(true)
				c.SetAuth(false)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		cfg := deriveHeartbeatConfig(srv.configSnapshot())
		for j := 0; j < 20; j++ {
			_ = srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false)
		}
	}()
	close(start)
	wg.Wait()
	srv.drainPendingAuthRearms()
	if err := srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false); err != nil {
		t.Fatalf("final rebuild failed: %v", err)
	}
	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	for _, c := range clients {
		res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
		entry, ok := heartbeatEntrySnapshot(srv, c.ID)
		if !ok || entry.authEpoch != res.authEpoch || entry.kind != heartbeatEntryKindFor(c, res.isAuth) || entry.deadlineRel != res.deadlineRel {
			t.Fatalf("client %d stale after concurrent rearm: entry=%+v res=%+v", c.ID, entry, res)
		}
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after concurrent SetAuth/rebuild")
	}
}
