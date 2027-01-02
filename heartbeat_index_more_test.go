package ws

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

type hbMutableClock struct {
	mu  sync.Mutex
	now time.Time
}

func newHBMutableClock(start time.Time) *hbMutableClock {
	return &hbMutableClock{now: start}
}

func (c *hbMutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *hbMutableClock) Since(t time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.Sub(t)
}

func (c *hbMutableClock) NewTimer(d time.Duration) clock.Timer {
	return clock.Real{}.NewTimer(d)
}

func (c *hbMutableClock) NewTicker(d time.Duration) clock.Ticker {
	return clock.Real{}.NewTicker(d)
}

func (c *hbMutableClock) AfterFunc(d time.Duration, f func()) clock.StopFunc {
	return clock.Real{}.AfterFunc(d, f)
}

func (c *hbMutableClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type hbUncomparableClock struct {
	now []time.Time
}

func (c hbUncomparableClock) Now() time.Time                  { return c.now[0] }
func (c hbUncomparableClock) Since(t time.Time) time.Duration { return c.now[0].Sub(t) }
func (c hbUncomparableClock) NewTimer(d time.Duration) clock.Timer {
	return clock.Real{}.NewTimer(d)
}

func (c hbUncomparableClock) NewTicker(d time.Duration) clock.Ticker {
	return clock.Real{}.NewTicker(d)
}

func (c hbUncomparableClock) AfterFunc(d time.Duration, f func()) clock.StopFunc {
	return clock.Real{}.AfterFunc(d, f)
}

func setHBStatus(c *Client, status ClientStatus) {
	c.rwMutex.Lock()
	testSetClientStatus(c, status)
	c.rwMutex.Unlock()
}

func TestHeartbeatClockHelpersAndReplacement(t *testing.T) {
	var nilClient *Client
	var nilServer *Server
	if nilClient.monoRel(time.Now()) != 0 {
		t.Fatal("nil monoRel")
	}
	nilClient.recordActivity()
	if got := nilClient.clientHeartbeatClock(); got == nil {
		t.Fatal("nil client clock")
	}
	if got := nilServer.serverClock(); got == nil {
		t.Fatal("nil server clock")
	}
	rawClient := &Client{ID: 1}
	if got := rawClient.clientHeartbeatClock(); got == nil {
		t.Fatal("raw client clock")
	}
	srv := &Server{clock: nil}
	if got := srv.serverClock(); got == nil {
		t.Fatal("server nil clock fallback")
	}
	fake1 := clock.NewFake(time.Unix(100, 0))
	fake2 := clock.NewFake(time.Unix(200, 0))
	srv.clock = fake1
	first := srv.heartbeatNow()
	if first.wall != time.Unix(100, 0) {
		t.Fatalf("first wall = %v", first.wall)
	}
	// Replacing clock before first observation recaptures monoOrigin.
	srv.clock = fake2
	second := srv.heartbeatNow()
	if second.wall != time.Unix(200, 0) || !second.origin.Equal(time.Unix(200, 0)) {
		t.Fatalf("clock replacement origin = %+v", second)
	}
	// Replacing clock after observation keeps fixed monoOrigin.
	srv.heartbeatStateMu.Lock()
	srv.lastObservedSet = true
	srv.heartbeatStateMu.Unlock()
	srv.clock = fake1
	third := srv.heartbeatNow()
	if !third.origin.Equal(second.origin) {
		t.Fatalf("origin changed after observation: %+v vs %+v", third.origin, second.origin)
	}
	// sameClockInstance recover branch.
	uc := hbUncomparableClock{now: []time.Time{time.Unix(1, 0)}}
	if !sameClockInstance(uc, uc) {
		t.Fatal("sameClockInstance panic recovery failed")
	}
	if sameClockInstance(fake1, fake2) {
		t.Fatal("different clocks equal")
	}
	// heartbeatAttachInfo captures origin and now.
	clk, origin, now := srv.heartbeatAttachInfo()
	if clk == nil || now.IsZero() || !origin.Equal(second.origin) {
		t.Fatalf("attach info = %v %v %v", clk, origin, now)
	}
}

func TestHeartbeatSetAuthRearmAndQueue(t *testing.T) {
	fake := clock.NewFake(time.Unix(6000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 1, 10, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 60, false)
	// Auth switch makes deadline earlier (10s -> lastSeen+1s=1s): rearm immediately.
	fake.Advance(2 * time.Second)
	c.SetAuth(true)
	st := srv.Stats()
	if st.HeartbeatIndexRearms == 0 {
		t.Fatalf("auth rearm not counted: %+v", st)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return c.GetStatus() == CLOSED }, "auth rearmed deadline did not close immediately")

	// Auth deadline rejects late SetAuth(true).
	c2 := registerHBClient(t, srv, 61, false)
	c2.setAuthDeadline(fake.Now().Add(10 * time.Second))
	fake.Advance(11 * time.Second)
	c2.SetAuth(true)
	if c2.IsAuthenticated() {
		t.Fatal("expired auth deadline accepted SetAuth(true)")
	}

	// Direct rearm locked branches.
	fake3 := clock.NewFake(time.Unix(6100, 0))
	legacy := newHBIndexServer(t, "legacy", 4, 1000, 1, 10, fake3)
	lc := &Client{ID: 62, rwMutex: new(sync.RWMutex), WSServer: legacy}
	legacy.heartbeatIndexMu.Lock()
	legacy.rearmClientAfterAuthChangeLocked(lc, 0) // idx nil
	legacy.heartbeatIndexMu.Unlock()
	active := newHBIndexServer(t, "index", 4, 1000, 1, 10, fake3)
	forceHBIndexQualified(active)
	ac := registerHBClient(t, active, 63, false)
	lock := &active.heartbeatIndexMu
	lock.Lock()
	active.rearmClientAfterAuthChangeLocked(nil, 0) // nil client
	active.rearmClientAfterAuthChangeLocked(&Client{ID: 999, rwMutex: new(sync.RWMutex)}, 0)
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()+1) // epoch mismatch -> stale
	ac.connState.SetRegistrationToken(0)
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // token 0
	ac.connState.SetRegistrationToken(123)
	ac.monoProjection.Store(false)
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // no mono
	ac.monoProjection.Store(true)
	_, _ = active.clients.Get(ac.ID)
	ac.connState.SetConnectMonoRel(math.MaxInt64)
	ac.rwMutex.Lock()
	testSetClientAuth(ac, false)
	ac.rwMutex.Unlock()
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // invalid
	ac.connState.SetConnectMonoRel(0)
	ac.rwMutex.Lock()
	testSetClientAuth(ac, true)
	testSetClientStatus(ac, NO_CONN)
	ac.rwMutex.Unlock()
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // deadline MaxInt64
	ac.connState.SetConnectMonoRel(0)
	ac.rwMutex.Lock()
	testSetClientStatus(ac, CLOSEING)
	ac.rwMutex.Unlock()
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // closeing future
	ac.rwMutex.Lock()
	testSetClientStatus(ac, CONNECTED)
	ac.rwMutex.Unlock()
	// stale old entry token differs
	sh := active.heartbeatIdx.shardFor(ac.ID)
	sh.mu.Lock()
	if e, ok := sh.entries[ac.ID]; ok {
		e.token = 999
	}
	sh.mu.Unlock()
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch()) // stale token replacement
	// shard nil branch via temporarily empty shards.
	savedShards := active.heartbeatIdx.shards
	active.heartbeatIdx.shards = nil
	active.rearmClientAfterAuthChangeLocked(ac, ac.connState.AuthEpoch())
	active.heartbeatIdx.shards = savedShards
	lock.Unlock()
	if active.Stats().HeartbeatIndexStale == 0 {
		t.Fatal("expected stale increments in rearm branches")
	}

	// Non-blocking rearm queue: hold ServerMutex so SetAuth queues.
	fakeQ := clock.NewFake(time.Unix(6200, 0))
	qSrv := newHBIndexServer(t, "index", 4, 1000, 1, 10, fakeQ)
	forceHBIndexQualified(qSrv)
	qcfg := qSrv.cfg.Clone()
	qcfg.MaxConnections = 1
	qSrv.cfg = qcfg
	qc1 := NewWebSocketClient(70, "q1", "/", PC_WEB, nil, qSrv)
	qc2 := NewWebSocketClient(71, "q2", "/", PC_WEB, nil, qSrv)
	qSrv.heartbeatIndexMu.Lock()
	qc1.SetAuth(true)             // TryLock fails -> queue
	qc2.SetAuth(true)             // queue full -> dropped stale
	qSrv.drainPendingAuthRearms() // TryLock fails -> requeue
	qSrv.heartbeatIndexMu.Unlock()
	qSrv.drainPendingAuthRearms() // drains
	if qSrv.Stats().HeartbeatIndexStale == 0 {
		t.Fatal("expected bounded queue drop stale")
	}
	// empty/nil branches
	qSrv.drainPendingAuthRearms()
	var nilS *Server
	nilS.drainPendingAuthRearms()
	qSrv.queueHeartbeatRearm(nil, 0)
	qSrv.rearmClientAfterAuthChange(nil, 0)
	// pending queue nil map create + existing id update
	qSrv.heartbeatRearmMu.Lock()
	qSrv.heartbeatRearmPending = nil
	qSrv.heartbeatRearmMu.Unlock()
	qSrv.queueHeartbeatRearm(qc1, 1)
	qSrv.queueHeartbeatRearm(qc1, 2)
}

func TestHeartbeatConfigReloadParamsAndModes(t *testing.T) {
	fake := clock.NewFake(time.Unix(7000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 80, true)

	// Params change while active index: legacy correction + rebuild, then shadow prewarm, then auto index.
	reloadHBConfig(t, srv, func(cfg *WSConfig) {
		cfg.HeartbeatTimeSeconds = 2
		cfg.AuthTimeoutSeconds = 2
		cfg.HeartbeatSleepTime = 500
		cfg.HeartbeatScanShards = 8
	})
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatIndexRebuilds != 1 || st.HeartbeatIndexFallbacks != 0 || st.HeartbeatShadowQualified ||
		st.HeartbeatScanMode != "index" || st.HeartbeatScanShards != 8 {
		t.Fatalf("params change stats = %+v", st)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	advanceHBShadowWindow(t, srv, fake, c)
	st = srv.Stats()
	if st.HeartbeatScanMode != "index" || !st.HeartbeatShadowQualified {
		t.Fatalf("post params prewarm stats = %+v", st)
	}

	// Mode-only reload to legacy drops index and continues legacy scan.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "legacy" })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st = srv.Stats()
	if st.HeartbeatScanMode != "legacy" || st.HeartbeatIndexTracked != 0 || st.HeartbeatIndexCompat != 0 {
		t.Fatalf("legacy reload stats = %+v", st)
	}

	// Params change while legacy drops index path.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatTimeSeconds = 3 })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srv.Stats().HeartbeatIndexTracked != 0 {
		t.Fatalf("legacy param change kept index: %+v", srv.Stats())
	}

	// Reload to shadow builds index and resets window; then index prewarm; then auto promote.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "shadow" })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srv.Stats().HeartbeatScanMode != "shadow" || srv.Stats().HeartbeatIndexTracked != 1 {
		t.Fatalf("shadow reload stats = %+v", srv.Stats())
	}
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "index" })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srv.Stats(); st.HeartbeatScanMode != "index" || st.HeartbeatShadowQualified {
		t.Fatalf("index prewarm reload stats = %+v", st)
	}
	advanceHBShadowWindow(t, srv, fake, c)
	if st := srv.Stats(); st.HeartbeatScanMode != "index" {
		t.Fatalf("auto promote after reload stats = %+v", st)
	}

	// Blocked index sticky reload, then shadow clears, then index prewarm.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "legacy" })
	_ = srv.CheckHeartbeat()
	// Make blocked true manually through clock violation-like state.
	srv.heartbeatStateMu.Lock()
	srv.indexBlocked = true
	srv.heartbeatStateMu.Unlock()
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "index" })
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatScanMode != "index" || !st.HeartbeatIndexBlocked {
		t.Fatalf("blocked index reload stats = %+v", st)
	}
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "shadow" })
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatIndexBlocked || st.HeartbeatScanMode != "shadow" {
		t.Fatalf("shadow unblock stats = %+v", st)
	}
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "index" })
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatScanMode != "index" || st.HeartbeatShadowQualified {
		t.Fatalf("post unblock index prewarm stats = %+v", st)
	}
}

func TestHeartbeatConfigReloadRebuildFailures(t *testing.T) {
	fake := clock.NewFake(time.Unix(7100, 0))
	// Initial init failure path (manual server not initialized yet).
	initSrv := covManualServer()
	initCfg := newHBTestConfig("shadow", 4, 1000, 5, 5)
	initSrv.cfg = initCfg
	initSrv.config = initCfg.Clone()
	initSrv.clock = fake
	initSrv.heartbeatRebuildFailHook = func() bool { return true }
	if err := initSrv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := initSrv.Stats(); !st.HeartbeatIndexBlocked || st.HeartbeatIndexFallbacks != 1 {
		t.Fatalf("initial rebuild failure stats = %+v", st)
	}
	// initHeartbeatRuntimeState failure & nil guards.
	initSrv2 := covManualServer()
	initSrv2.cfg = newHBTestConfig("index", 4, 1000, 5, 5)
	initSrv2.config = initSrv2.cfg.Clone()
	initSrv2.clock = fake
	initSrv2.heartbeatRebuildFailHook = func() bool { return true }
	initSrv2.initHeartbeatRuntimeState()
	if !initSrv2.heartbeatIndexBlockedSnapshot() {
		t.Fatal("init runtime failure did not block")
	}
	var nilSrv *Server
	nilSrv.initHeartbeatRuntimeState()

	// Params change rebuild failure path.
	srv := newHBIndexServer(t, "shadow", 4, 1000, 5, 5, fake)
	c := registerHBClient(t, srv, 90, true)
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatSleepTime = 500 })
	srv.heartbeatRebuildFailHook = func() bool { return true }
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srv.Stats(); !st.HeartbeatIndexBlocked || st.HeartbeatIndexFallbacks != 1 || st.HeartbeatIndexTracked != 0 {
		t.Fatalf("params rebuild failure stats = %+v", st)
	}
	_ = c
	// Reload shadow after failure with hook still true -> reload failure branch.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "shadow" })
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatIndexFallbacks != 2 || !st.HeartbeatIndexBlocked {
		t.Fatalf("reload shadow rebuild failure stats = %+v", st)
	}
	srv.heartbeatRebuildFailHook = nil
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "shadow" })
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatIndexBlocked || st.HeartbeatScanMode != "shadow" {
		t.Fatalf("reload shadow after failure stats = %+v", st)
	}

	// Reload index ensure failure path: legacy with qualified state + hook true.
	idxFail := newHBIndexServer(t, "legacy", 4, 1000, 5, 5, fake)
	idxFail.heartbeatStateMu.Lock()
	idxFail.shadowQualified = false
	idxFail.heartbeatStateMu.Unlock()
	reloadHBConfig(t, idxFail, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "index" })
	idxFail.heartbeatRebuildFailHook = func() bool { return true }
	_ = idxFail.CheckHeartbeat()
	if st := idxFail.Stats(); st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked {
		t.Fatalf("reload index rebuild failure stats = %+v", st)
	}
}

func TestHeartbeatIndexFallbackHealthTokenRangeAndReorder(t *testing.T) {
	// Health mismatch -> index fallback sticky block.
	fake := clock.NewFake(time.Unix(8000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 100, true)
	// Add manual direct client bypassing helper.
	manual := &Client{ID: 101, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, true, false, "")}
	manual.connState.SetLastSeenUnixNano(fake.Now().UnixNano())
	srv.clients.Insert(manual.ID, manual)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked || st.HeartbeatScanMode != "index" {
		t.Fatalf("health fallback stats = %+v", st)
	}
	if st.HeartbeatIndexCompat != 1 || st.HeartbeatIndexTracked != 1 {
		t.Fatalf("fallback rebuild counts = %+v", st)
	}
	// Subsequent legacy scan doesn't duplicate fallback.
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srv.Stats().HeartbeatIndexFallbacks != 1 {
		t.Fatalf("fallback count increased: %+v", srv.Stats())
	}
	_ = c

	// Range anomaly branch.
	fakeR := clock.NewFake(time.Unix(8100, 0))
	srvR := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeR)
	forceHBIndexQualified(srvR)
	cr := registerHBClient(t, srvR, 110, true)
	nowR := srvR.heartbeatNow()
	cr.connState.SetLastSeenMonoRel(nowR.rel + int64(time.Hour))
	fakeR.Advance(2 * time.Second)
	if err := srvR.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srvR.Stats(); st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked || st.HeartbeatTimeouts != 0 {
		t.Fatalf("range anomaly stats = %+v", st)
	}

	// Invalid deadline anomaly takes range fallback too.
	fakeI := clock.NewFake(time.Unix(8200, 0))
	srvI := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeI)
	forceHBIndexQualified(srvI)
	ci := registerHBClient(t, srvI, 111, false)
	ci.connState.SetConnectMonoRel(math.MaxInt64)
	ci.connState.SetAuthDeadlineMono(0, false)
	fakeI.Advance(3 * time.Second)
	if err := srvI.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srvI.Stats(); st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked {
		t.Fatalf("invalid deadline fallback stats = %+v", st)
	}

	// Token mismatch anomaly branch (direct replacement, stable registry epoch).
	fakeT := clock.NewFake(time.Unix(8300, 0))
	srvT := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeT)
	forceHBIndexQualified(srvT)
	ct := registerHBClient(t, srvT, 112, true)
	repl := NewWebSocketClient(ct.ID, "repl", "/", PC_WEB, nil, srvT)
	repl.connState.SetRegistrationToken(999999)
	repl.SetAuth(true)
	_, _ = srvT.clients.Get(ct.ID)
	srvT.clients.Set(ct.ID, repl)
	fakeT.Advance(3 * time.Second)
	if err := srvT.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	stT := srvT.Stats()
	if stT.HeartbeatIndexFallbacks != 1 || stT.HeartbeatIndexStale == 0 || !stT.HeartbeatIndexBlocked {
		t.Fatalf("token mismatch stats = %+v", stT)
	}

	// Auth epoch mismatch branch.
	fakeA := clock.NewFake(time.Unix(8400, 0))
	srvA := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeA)
	forceHBIndexQualified(srvA)
	ca := registerHBClient(t, srvA, 113, true)
	testBumpClientAuthEpoch(ca)
	fakeA.Advance(3 * time.Second)
	if err := srvA.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srvA.Stats().HeartbeatIndexStale == 0 {
		t.Fatalf("auth epoch mismatch stale = %+v", srvA.Stats())
	}

	// Missing client and nil client branches.
	fakeM := clock.NewFake(time.Unix(8500, 0))
	srvM := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeM)
	forceHBIndexQualified(srvM)
	cm := registerHBClient(t, srvM, 114, true)
	srvM.clients.Del(cm.ID)
	fakeM.Advance(3 * time.Second)
	if err := srvM.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srvM.Stats().HeartbeatIndexStale == 0 {
		t.Fatalf("missing client stale = %+v", srvM.Stats())
	}
	fakeN := clock.NewFake(time.Unix(8600, 0))
	srvN := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeN)
	forceHBIndexQualified(srvN)
	cn := registerHBClient(t, srvN, 115, true)
	srvN.clients.Set(cn.ID, nil)
	fakeN.Advance(3 * time.Second)
	if err := srvN.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if _, ok := srvN.clients.Get(cn.ID); ok {
		t.Fatal("nil direct client not cleaned in index pulse")
	}

	// Epoch mismatch branch: stale entries discarded and health fallback.
	fakeE := clock.NewFake(time.Unix(8700, 0))
	srvE := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeE)
	forceHBIndexQualified(srvE)
	registerHBClient(t, srvE, 116, true)
	srvE.heartbeatEpoch.Add(1)
	fakeE.Advance(3 * time.Second)
	if err := srvE.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srvE.Stats(); st.HeartbeatIndexStale == 0 || st.HeartbeatIndexFallbacks == 0 {
		t.Fatalf("epoch mismatch stats = %+v", st)
	}

	// CLOSED cleanup, CLOSEING skip, and reorder anomaly branches.
	fakeS := clock.NewFake(time.Unix(8800, 0))
	srvS := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeS)
	forceHBIndexQualified(srvS)
	closedC := registerHBClient(t, srvS, 117, true)
	setHBStatus(closedC, CLOSED)
	closingC := registerHBClient(t, srvS, 118, true)
	setHBStatus(closingC, CLOSEING)
	fakeS.Advance(3 * time.Second)
	if err := srvS.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if _, ok := srvS.clients.Get(closedC.ID); ok {
		t.Fatal("CLOSED index client not cleaned")
	}
	if _, ok := srvS.clients.Get(closingC.ID); !ok {
		t.Fatal("CLOSEING index client removed")
	}
	if st := srvS.Stats(); st.HeartbeatTimeouts != 0 {
		t.Fatalf("closed/closing counted as timeout: %+v", st)
	}

	fakeO := clock.NewFake(time.Unix(8900, 0))
	srvO := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeO)
	forceHBIndexQualified(srvO)
	co := registerHBClient(t, srvO, 119, true)
	fakeO.Advance(2 * time.Second)
	co.monoProjection.Store(false)
	co.connState.SetLastSeenUnixNano(fakeO.Now().UnixNano())
	co.connState.SetHeartbeatTime(fakeO.Now())
	if err := srvO.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	stO := srvO.Stats()
	if stO.HeartbeatIndexFallbacks != 1 || !stO.HeartbeatIndexBlocked || stO.HeartbeatTimeouts != 0 {
		t.Fatalf("reorder anomaly stats = %+v", stO)
	}

	// Index missing legacy pulse branch + fallback rebuild failure branches.
	fakeZ := clock.NewFake(time.Unix(9000, 0))
	srvZ := newHBIndexServer(t, "index", 4, 1000, 1, 2, fakeZ)
	forceHBIndexQualified(srvZ)
	cz := registerHBClient(t, srvZ, 120, true)
	_ = cz
	srvZ.dropHeartbeatIndex()
	srvZ.heartbeatStateMu.Lock()
	srvZ.indexBlocked = false
	srvZ.shadowQualified = true
	srvZ.shadowQualFingerprint = deriveHeartbeatConfig(srvZ.cfg).fp
	srvZ.shadowQualFingerprintSet = true
	srvZ.heartbeatStateMu.Unlock()
	// mode index effective index but idx nil -> legacy pulse branch.
	_ = srvZ.CheckHeartbeat()
}

func TestHeartbeatShadowFallbackHealthAndMissing(t *testing.T) {
	fake := clock.NewFake(time.Unix(9100, 0))
	srv := newHBIndexServer(t, "shadow", 4, 1000, 5, 5, fake)
	c := registerHBClient(t, srv, 130, true)
	// Direct insert bypass owner helper -> shadow health fallback (no block), rebuild includes compat.
	manual := &Client{ID: 131, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, true, false, "")}
	manual.connState.SetLastSeenUnixNano(fake.Now().UnixNano())
	srv.clients.Insert(manual.ID, manual)
	srv.heartbeatRebuildFailHook = func() bool { return true }
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked {
		t.Fatalf("shadow health rebuild failure stats = %+v", st)
	}
	srv.heartbeatRebuildFailHook = nil
	// Reload shadow clears blocked and rebuilds; manual client now in compat.
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "shadow" })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if st := srv.Stats(); st.HeartbeatIndexBlocked || st.HeartbeatIndexCompat != 1 {
		t.Fatalf("shadow recovered stats = %+v", st)
	}
	// Shadow index missing branch.
	setHeartbeatPublishedForTest(srv, nil, nil)
	hbCfg := deriveHeartbeatConfig(srv.configSnapshot())
	nowInfo := srv.heartbeatNow()
	srv.heartbeatRebuildFailHook = func() bool { return true }
	srv.runShadowModeScan(hbCfg, nowInfo)
	srv.heartbeatRebuildFailHook = nil
	if srv.Stats().HeartbeatIndexFallbacks < 2 {
		t.Fatalf("shadow index missing fallback stats = %+v", srv.Stats())
	}
	_ = c
}

func TestHeartbeatClockViolationAndReorder(t *testing.T) {
	mc := newHBMutableClock(time.Unix(10000, 0))
	srv := covManualServer()
	cfg := newHBTestConfig("index", 4, 1000, 1, 2)
	srv.cfg = cfg
	srv.config = cfg.Clone()
	srv.clock = mc
	srv.initHeartbeatRuntimeState()
	forceHBIndexQualified(srv)
	mc.Advance(10 * time.Second)
	c := registerHBClient(t, srv, 140, true)
	_ = srv.CheckHeartbeat() // lastObserved = 10s, client deadline = 11s
	mc.Advance(-500 * time.Millisecond)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked || st.HeartbeatScanMode != "index" || st.HeartbeatTimeouts != 0 {
		t.Fatalf("clock violation stats = %+v", st)
	}
	// Subsequent scan under new baseline uses legacy rules normally.
	mc.Advance(3 * time.Second)
	_ = srv.CheckHeartbeat()
	waitForCondition(t, 2*time.Second, func() bool { return c.GetStatus() == CLOSED }, "legacy after clock violation did not close")

	// Clock violation in legacy mode branch.
	mc2 := newHBMutableClock(time.Unix(10100, 0))
	srv2 := covManualServer()
	cfg2 := newHBTestConfig("legacy", 4, 1000, 1, 2)
	srv2.cfg = cfg2
	srv2.config = cfg2.Clone()
	srv2.clock = mc2
	srv2.initHeartbeatRuntimeState()
	_ = srv2.CheckHeartbeat()
	mc2.Advance(-1 * time.Second)
	_ = srv2.CheckHeartbeat()
	if st := srv2.Stats(); st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked {
		t.Fatalf("legacy clock violation stats = %+v", st)
	}

	// Clock violation rebuild failure branch.
	mc3 := newHBMutableClock(time.Unix(10200, 0))
	srv3 := covManualServer()
	cfg3 := newHBTestConfig("index", 4, 1000, 1, 2)
	srv3.cfg = cfg3
	srv3.config = cfg3.Clone()
	srv3.clock = mc3
	srv3.initHeartbeatRuntimeState()
	_ = srv3.CheckHeartbeat()
	mc3.Advance(-1 * time.Second)
	srv3.heartbeatRebuildFailHook = func() bool { return true }
	_ = srv3.CheckHeartbeat()
	if st := srv3.Stats(); st.HeartbeatIndexFallbacks != 1 || st.HeartbeatIndexTracked != 0 {
		t.Fatalf("clock rebuild failure stats = %+v", st)
	}

	// Reorder rebuild failure branch.
	mc4 := newHBMutableClock(time.Unix(10300, 0))
	srv4 := covManualServer()
	cfg4 := newHBTestConfig("index", 4, 1000, 1, 2)
	srv4.cfg = cfg4
	srv4.config = cfg4.Clone()
	srv4.clock = mc4
	srv4.initHeartbeatRuntimeState()
	forceHBIndexQualified(srv4)
	c4 := registerHBClient(t, srv4, 141, true)
	mc4.Advance(2 * time.Second)
	c4.monoProjection.Store(false)
	c4.connState.SetLastSeenUnixNano(mc4.Now().UnixNano())
	c4.connState.SetHeartbeatTime(mc4.Now())
	srv4.heartbeatRebuildFailHook = func() bool { return true }
	_ = srv4.CheckHeartbeat()
	if st := srv4.Stats(); st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked {
		t.Fatalf("reorder rebuild failure stats = %+v", st)
	}
}

func TestHeartbeatIndexPerfFallback(t *testing.T) {
	// No baseline / zero baseline branches.
	fake := clock.NewFake(time.Unix(11000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	hbCfg := deriveHeartbeatConfig(srv.configSnapshot())
	nowInfo := srv.heartbeatNow()
	if srv.checkIndexPerfFallback(hbCfg, nowInfo, 1000) {
		t.Fatal("perf fallback without baseline")
	}
	srv.heartbeatLegacySamples = 1
	srv.heartbeatLegacyBaseline = 0
	if srv.checkIndexPerfFallback(hbCfg, nowInfo, 1000) {
		t.Fatal("perf fallback with zero baseline")
	}
	// Not slow resets streak.
	srv.heartbeatLegacyBaseline = 1000
	srv.heartbeatIndexSlowStreak = 2
	if srv.checkIndexPerfFallback(hbCfg, nowInfo, 100) {
		t.Fatal("fast index triggered fallback")
	}
	if srv.heartbeatIndexSlowStreak != 0 {
		t.Fatal("fast index did not reset streak")
	}

	// Deterministic timing sequence: 3 slow scans -> fallback.
	fakeP := clock.NewFake(time.Unix(11100, 0))
	srvP := newHBIndexServer(t, "index", 4, 1000, 5, 5, fakeP)
	forceHBIndexQualified(srvP)
	cp := registerHBClient(t, srvP, 150, true)
	srvP.heartbeatLegacySamples = 1
	srvP.heartbeatLegacyBaseline = 100
	var times []time.Time
	base := time.Unix(20000, 0)
	// scan1: 0->300 (dur300), calib: 10->15 (fresh5), scan2: 20->320, scan3: 40->340, fallback legacy: 50->60
	deltas := []int64{0, 300, 10, 15, 20, 320, 40, 340, 50, 60}
	for _, d := range deltas {
		times = append(times, base.Add(time.Duration(d)))
	}
	var idx atomic.Int64
	srvP.heartbeatScanTimingFn = func() time.Time {
		i := int(idx.Add(1) - 1)
		if i < len(times) {
			return times[i]
		}
		return base.Add(time.Duration(1000 + i))
	}
	for i := 0; i < 3; i++ {
		if err := srvP.CheckHeartbeat(); err != nil {
			t.Fatal(err)
		}
		if i < 2 && srvP.Stats().HeartbeatIndexBlocked {
			t.Fatalf("performance fallback too early at %d: %+v", i, srvP.Stats())
		}
	}
	st := srvP.Stats()
	if !st.HeartbeatIndexBlocked || st.HeartbeatIndexFallbacks != 1 {
		t.Fatalf("performance fallback stats = %+v", st)
	}
	_ = cp

	// Good fresh calibration clears slow streak branch.
	fakeG := clock.NewFake(time.Unix(11200, 0))
	srvG := newHBIndexServer(t, "index", 4, 1000, 5, 5, fakeG)
	forceHBIndexQualified(srvG)
	srvG.heartbeatLegacySamples = 1
	srvG.heartbeatLegacyBaseline = 100
	// scan: 0->300; calib: 1000->1300 (fresh300, index300 <=600 => clear)
	seqG := []int64{0, 300, 1000, 1300}
	var ig atomic.Int64
	srvG.heartbeatScanTimingFn = func() time.Time {
		i := int(ig.Add(1) - 1)
		if i < len(seqG) {
			return base.Add(time.Duration(seqG[i]))
		}
		return base.Add(time.Duration(5000 + i))
	}
	if err := srvG.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srvG.heartbeatIndexSlowStreak != 0 || srvG.Stats().HeartbeatIndexBlocked {
		t.Fatalf("fresh calibration clear failed: streak=%d stats=%+v", srvG.heartbeatIndexSlowStreak, srvG.Stats())
	}

	// Calibration interval expiry path (>=60s triggers fresh calib again while slow).
	fakeI := clock.NewFake(time.Unix(11300, 0))
	srvI := newHBIndexServer(t, "index", 4, 1000, 5, 5, fakeI)
	forceHBIndexQualified(srvI)
	srvI.heartbeatLegacySamples = 1
	srvI.heartbeatLegacyBaseline = 100
	srvI.heartbeatCalibSet = true
	srvI.heartbeatLastCalibRel = 0
	fakeI.Advance(61 * time.Second)
	var ii atomic.Int64
	seqI := []int64{0, 300, 1000, 1005}
	srvI.heartbeatScanTimingFn = func() time.Time {
		i := int(ii.Add(1) - 1)
		if i < len(seqI) {
			return base.Add(time.Duration(seqI[i]))
		}
		return base.Add(time.Duration(6000 + i))
	}
	if err := srvI.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srvI.heartbeatIndexSlowStreak != 1 {
		t.Fatalf("calibration expiry streak = %d", srvI.heartbeatIndexSlowStreak)
	}
}

func TestHeartbeatIndexFallbackRebuildFailureAndTokenOverflow(t *testing.T) {
	fake := clock.NewFake(time.Unix(12000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 160, true)
	// Health mismatch + rebuild failure during index fallback.
	srv.clients.Insert(161, nil)
	srv.heartbeatRebuildFailHook = func() bool { return true }
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatIndexFallbacks != 1 || !st.HeartbeatIndexBlocked || st.HeartbeatIndexTracked != 0 {
		t.Fatalf("index fallback rebuild failure stats = %+v", st)
	}
	srv.heartbeatRebuildFailHook = nil
	_ = c

	// Token overflow rebuild path.
	fakeT := clock.NewFake(time.Unix(12100, 0))
	srvT := newHBIndexServer(t, "index", 4, 1000, 5, 5, fakeT)
	forceHBIndexQualified(srvT)
	c1 := registerHBClient(t, srvT, 170, true)
	c2 := NewWebSocketClient(171, "c2", "/", PC_WEB, nil, srvT)
	c2.SetAuth(true)
	forceNextAutoTokenCollision(t, srvT)
	if !srvT.tryRegisterClient(c2) {
		t.Fatal("register with token overflow failed")
	}
	if c1.connState.RegistrationToken() == 0 || c2.connState.RegistrationToken() == 0 || c1.connState.RegistrationToken() == c2.connState.RegistrationToken() {
		t.Fatalf("tokens after overflow c1=%d c2=%d", c1.connState.RegistrationToken(), c2.connState.RegistrationToken())
	}
	if !srvT.heartbeatHealthCheck() {
		t.Fatal("health after token overflow rebuild failed")
	}
	// activeConfigSnapshot and rebuildRegistrationTokensLocked nil branches.
	snapCfg := srvT.heartbeatActiveConfigSnapshot()
	if snapCfg.mode != "index" {
		t.Fatalf("active config snapshot = %+v", snapCfg)
	}
	nowInfo := srvT.heartbeatNow()
	nilCSrv := &Server{}
	nilCSrv.rebuildRegistrationTokensLocked(nowInfo)
	emptyClientSrv := &Server{clients: NewMap[int64, *Client]()}
	emptyClientSrv.rebuildRegistrationTokensLocked(nowInfo)
	var nilSSrv *Server
	nilSSrv.rebuildRegistrationTokensLocked(nowInfo)
}

func TestHeartbeatIndexCompatAndHelperBranches(t *testing.T) {
	// scanCompatChannel branch matrix via direct snapshots.
	fake := clock.NewFake(time.Unix(13000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 1, 2, fake)
	nowInfo := srv.heartbeatNow()
	hbCfg := deriveHeartbeatConfig(srv.configSnapshot())
	if closeT, cleanT := srv.scanCompatChannel(nil, nowInfo, hbCfg); closeT != nil || cleanT != nil {
		t.Fatal("empty compat returned targets")
	}
	good := &Client{ID: 180, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, true, false, "")}
	good.connState.SetRegistrationToken(5)
	good.monoProjection.Store(true)
	good.hbOrigin = nowInfo.origin
	good.connState.SetLastSeenMonoRel(-int64(10 * time.Second))
	good.connState.SetLastSeenUnixNano(fake.Now().Add(-10 * time.Second).UnixNano())
	other := &Client{ID: 181, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	nilMutex := &Client{ID: 182, connState: testClientConnState(CONNECTED, false, false, "")}
	closed := &Client{ID: 183, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	closeing := &Client{ID: 184, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSEING, false, false, "")}
	missing := &Client{ID: 185, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.clients.Insert(good.ID, good)
	srv.clients.Insert(other.ID, other)
	srv.clients.Insert(nilMutex.ID, nilMutex)
	srv.clients.Insert(closed.ID, closed)
	srv.clients.Insert(closeing.ID, closeing)
	// cur nil branch requires map key existing with nil value.
	srv.clients.Insert(186, nil)
	compat := []compatSnapshot{
		{id: good.ID, client: good},
		{id: 181, client: good}, // pointer mismatch
		{id: 182, client: nilMutex},
		{id: closed.ID, client: closed},
		{id: closeing.ID, client: closeing},
		{id: 185, client: missing}, // missing from map
		{id: 186, client: nil},     // nil client with nil map value
		{id: 187, client: nil},     // nil client absent map
	}
	closeT, cleanT := srv.scanCompatChannel(compat, nowInfo, hbCfg)
	if len(closeT) != 1 || closeT[0].id != good.ID || len(cleanT) != 3 {
		t.Fatalf("compat scan close=%v clean=%v", closeT, cleanT)
	}
	// shadowDiffIsReal branches.
	diff := map[int64]struct{}{
		999: {}, nilMutex.ID: {}, good.ID: {}, closed.ID: {}, closeing.ID: {},
	}
	if !srv.shadowDiffIsReal(diff, map[int64]struct{}{good.ID: {}}, hbCfg, nowInfo) {
		t.Fatal("shadowDiffIsReal did not detect good due")
	}
	diffOnlyBad := map[int64]struct{}{999: {}, nilMutex.ID: {}, closed.ID: {}, closeing.ID: {}}
	good.connState.SetLastSeenUnixNano(fake.Now().UnixNano())
	good.connState.SetLastSeenMonoRel(0)
	if srv.shadowDiffIsReal(diffOnlyBad, nil, hbCfg, nowInfo) {
		t.Fatal("shadowDiffIsReal false-positive")
	}
	if srv.shadowDiffIsReal(map[int64]struct{}{good.ID: {}}, map[int64]struct{}{good.ID: {}}, hbCfg, nowInfo) {
		t.Fatal("shadowDiffIsReal non-due returned true")
	}

	// addClientToIndexLocked branch matrix.
	var nilSrv *Server
	nilSrv.addClientToIndexLocked(nil, 0, nowInfo.wall, nowInfo.rel)
	legacy := newHBIndexServer(t, "legacy", 4, 1000, 1, 2, fake)
	legacy.addClientToIndexLocked(good, 1, nowInfo.wall, nowInfo.rel) // idx nil
	srv.addClientToIndexLocked(nil, 0, nowInfo.wall, nowInfo.rel)
	// idx nil ensure compat map init path: manual add direct via addClient with idx nil? addClient returns idx nil before compat; use nil idx impossible.
	// invalid deadline / max / closeing branches.
	inv := NewWebSocketClient(190, "inv", "/", PC_WEB, nil, srv)
	inv.connState.SetRegistrationToken(1)
	inv.monoProjection.Store(true)
	inv.connState.SetConnectMonoRel(math.MaxInt64)
	inv.rwMutex.Lock()
	testSetClientAuth(inv, false)
	inv.rwMutex.Unlock()
	srv.addClientToIndexLocked(inv, 1, nowInfo.wall, nowInfo.rel)
	noConn := NewWebSocketClient(191, "nc", "/", PC_WEB, nil, srv)
	noConn.connState.SetRegistrationToken(2)
	noConn.monoProjection.Store(true)
	noConn.rwMutex.Lock()
	testSetClientAuth(noConn, true)
	testSetClientStatus(noConn, NO_CONN)
	noConn.rwMutex.Unlock()
	srv.addClientToIndexLocked(noConn, 2, nowInfo.wall, nowInfo.rel)
	closingN := NewWebSocketClient(192, "cl", "/", PC_WEB, nil, srv)
	closingN.connState.SetRegistrationToken(3)
	closingN.monoProjection.Store(true)
	setHBStatus(closingN, CLOSEING)
	srv.addClientToIndexLocked(closingN, 3, nowInfo.wall, nowInfo.rel)
	// compat map nil initialization branch.
	setHeartbeatPublishedForTest(srv, srv.heartbeatIdx, nil)
	compatC := &Client{ID: 193, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	srv.addClientToIndexLocked(compatC, 0, nowInfo.wall, nowInfo.rel)
	if srv.heartbeatCompat == nil {
		t.Fatal("compat map not initialized")
	}
	// shard nil branch via empty shards.
	normal := NewWebSocketClient(194, "n", "/", PC_WEB, nil, srv)
	normal.connState.SetRegistrationToken(4)
	normal.monoProjection.Store(true)
	saved := srv.heartbeatIdx.shards
	srv.heartbeatIdx.shards = nil
	srv.addClientToIndexLocked(normal, 4, nowInfo.wall, nowInfo.rel)
	srv.heartbeatIdx.shards = saved

	// removeClientFromIndexLocked branches.
	srv.removeClientFromIndexLocked(999, 0, nil)            // no entry/compat
	srv.removeClientFromIndexLocked(normal.ID, 999, normal) // token mismatch index + no compat
	srv.removeClientFromIndexLocked(normal.ID, 0, normal)   // token 0 removes
	savedIdx := srv.heartbeatIdx
	setHeartbeatPublishedForTest(srv, savedIdx, map[int64]heartbeatCompatEntry{193: {client: compatC, token: 0}})
	srv.removeClientFromIndexLocked(193, 55, compatC) // pointer match removes
	setHeartbeatPublishedForTest(srv, savedIdx, map[int64]heartbeatCompatEntry{193: {client: compatC, token: 7}})
	srv.removeClientFromIndexLocked(193, 55, nil) // mismatch not remove
	customIdx := &heartbeatIndex{shards: nil, shardCount: 1}
	setHeartbeatPublishedForTest(srv, customIdx, srv.heartbeatCompat)
	srv.removeClientFromIndexLocked(194, 0, normal) // shardFor nil
	setHeartbeatPublishedForTest(srv, savedIdx, srv.heartbeatCompat)
	var nilS2 *Server
	nilS2.removeClientFromIndexLocked(1, 0, nil)

	// registerClientOwnerLocked nil guards.
	nilS2.registerClientOwnerLocked(nil)
	srv.registerClientOwnerLocked(nil)
}

func TestHeartbeatIndexPutEntryBranchesAndRangeOverflow(t *testing.T) {
	fake := clock.NewFake(time.Unix(14000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 200, true)
	nowInfo := srv.heartbeatNow()
	idx := srv.heartbeatIdx
	sh := idx.shardFor(c.ID)
	// extract existing to clear for put tests.
	idx.extractDueEntries(sh, 1<<60)
	origToken := c.connState.RegistrationToken()
	baseEntry := func() *heartbeatEntry {
		return &heartbeatEntry{id: c.ID, token: c.connState.RegistrationToken(), authEpoch: c.connState.AuthEpoch(), deadlineRel: nowInfo.rel + int64(5*time.Second)}
	}
	if srv.putEntryIfOwned(nil, c, false, nowInfo, false) || srv.putEntryIfOwned(baseEntry(), nil, false, nowInfo, false) {
		t.Fatal("putEntry nil guards")
	}
	var nilSrv *Server
	if nilSrv.putEntryIfOwned(baseEntry(), c, false, nowInfo, false) {
		t.Fatal("nil server putEntry")
	}
	// idx nil branch.
	savedIdx := srv.heartbeatIdx
	setHeartbeatPublishedForTest(srv, nil, srv.heartbeatCompat)
	if srv.putEntryIfOwned(baseEntry(), c, false, nowInfo, false) {
		t.Fatal("idx nil putEntry")
	}
	setHeartbeatPublishedForTest(srv, savedIdx, srv.heartbeatCompat)
	// missing map / wrong pointer.
	if srv.putEntryIfOwned(&heartbeatEntry{id: 999, token: 1}, c, false, nowInfo, false) {
		t.Fatal("missing map putEntry")
	}
	other := &Client{ID: c.ID, rwMutex: new(sync.RWMutex)}
	if srv.putEntryIfOwned(baseEntry(), other, false, nowInfo, false) {
		t.Fatal("wrong pointer putEntry")
	}
	// token mismatch / zero.
	badTok := baseEntry()
	badTok.token = 999
	if srv.putEntryIfOwned(badTok, c, false, nowInfo, false) {
		t.Fatal("token mismatch putEntry")
	}
	c.connState.SetRegistrationToken(0)
	if srv.putEntryIfOwned(baseEntry(), c, false, nowInfo, false) {
		t.Fatal("token zero putEntry")
	}
	c.connState.SetRegistrationToken(origToken)
	// auth epoch mismatch.
	badEpoch := baseEntry()
	badEpoch.authEpoch = c.connState.AuthEpoch() + 1
	if srv.putEntryIfOwned(badEpoch, c, true, nowInfo, false) {
		t.Fatal("auth epoch mismatch putEntry")
	}
	// epoch mismatch.
	e := baseEntry()
	idx.epoch = srv.heartbeatEpoch.Load() + 1
	if srv.putEntryIfOwned(e, c, false, nowInfo, false) {
		t.Fatal("index epoch mismatch putEntry")
	}
	idx.epoch = srv.heartbeatEpoch.Load()
	// shard nil branch.
	savedShards := idx.shards
	idx.shards = nil
	if srv.putEntryIfOwned(e, c, false, nowInfo, false) {
		t.Fatal("shard nil putEntry")
	}
	idx.shards = savedShards
	// success + existing entry branch.
	if !srv.putEntryIfOwned(e, c, false, nowInfo, true) {
		t.Fatal("putEntry success failed")
	}
	if srv.heartbeatIndexRearms.Load() == 0 {
		t.Fatal("putEntry rearm not counted")
	}
	if srv.putEntryIfOwned(e, c, false, nowInfo, false) {
		t.Fatal("putEntry duplicate existing should fail")
	}
	// health nil clients branch.
	noClients := &Server{heartbeatIdx: nil, heartbeatCompat: map[int64]heartbeatCompatEntry{}}
	if !noClients.heartbeatHealthCheck() {
		t.Fatal("nil clients health false")
	}
	// heartbeatDeadlineWithinRange overflow branches.
	hugeCfg := deriveHeartbeatConfig(&WSConfig{HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 1})
	if !heartbeatDeadlineWithinRange(math.MaxInt64, math.MaxInt64, hugeCfg) {
		t.Fatal("range overflow should saturate true")
	}
}

func TestHeartbeatIndexHealthCorruptionBranches(t *testing.T) {
	fake := clock.NewFake(time.Unix(15000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 210, true)
	// corrupt buckets count/entries lengths, negative fields, sample token mismatch.
	sh := srv.heartbeatIdx.shardFor(c.ID)
	sh.mu.Lock()
	sh.bucketsN = 99
	sh.mu.Unlock()
	if srv.heartbeatHealthCheck() {
		t.Fatal("bucket mismatch undetected")
	}
	sh.mu.Lock()
	sh.bucketsN = int64(len(sh.heap))
	sh.tracked = -1
	sh.mu.Unlock()
	if srv.heartbeatHealthCheck() {
		t.Fatal("negative tracked undetected")
	}
	sh.mu.Lock()
	sh.tracked = int64(len(sh.entries))
	sh.bucketsN = 0
	sh.mu.Unlock()
	if srv.heartbeatHealthCheck() {
		t.Fatal("zero bucketN vs len buckets undetected")
	}
	sh.mu.Lock()
	sh.bucketsN = int64(len(sh.heap))
	for _, e := range sh.entries {
		e.token = 0
	}
	sh.mu.Unlock()
	if srv.heartbeatHealthCheck() {
		t.Fatal("zero token undetected")
	}
	// repair
	srv.rebuildHeartbeatIndex(deriveHeartbeatConfig(srv.configSnapshot()), srv.heartbeatNow(), false)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("repair failed")
	}
	// corrupt compat pointer mismatch branch.
	setHeartbeatPublishedForTest(srv, srv.heartbeatIdx, map[int64]heartbeatCompatEntry{999: {client: c, token: 1}})
	if srv.heartbeatHealthCheck() {
		t.Fatal("compat missing pointer mismatch undetected")
	}
	// health buckets > tracked and idx atomics mismatch.
	setHeartbeatPublishedForTest(srv, srv.heartbeatIdx, nil)
	savedBuckets := srv.heartbeatIdx.buckets.Load()
	srv.heartbeatIdx.buckets.Store(100)
	if srv.heartbeatHealthCheck() {
		t.Fatal("idx buckets atomic mismatch undetected")
	}
	srv.heartbeatIdx.buckets.Store(savedBuckets)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("repair buckets failed")
	}
	// observe window branches: fingerprint mismatch reset, paused/resume, non-positive delta.
	hbCfg := deriveHeartbeatConfig(srv.configSnapshot())
	srv.heartbeatStateMu.Lock()
	srv.resetShadowStateLocked(true)
	srv.shadowQualFingerprintSet = true
	srv.shadowQualFingerprint = heartbeatFingerprint{RawSleep: 999} // forced mismatch -> reset branch
	srv.observeShadowWindowLocked(hbCfg, 10, 1, 1)
	if srv.shadowObsWindow.checks != 1 {
		t.Fatalf("observe start checks = %d", srv.shadowObsWindow.checks)
	}
	srv.observeShadowWindowLocked(hbCfg, 10, 1, 2) // delta <= 0 branch
	srv.observeShadowWindowLocked(hbCfg, 12, 0, 3) // tracked<=0 pause branch
	if !srv.shadowObsWindow.paused {
		t.Fatal("window not paused")
	}
	srv.observeShadowWindowLocked(hbCfg, 20, 1, 4) // resume branch
	if srv.shadowObsWindow.paused {
		t.Fatal("window not resumed")
	}
	// baseShadowChecks zero branch: fake shadowChecksAfter==0 -> base=0
	srv.shadowObsWindow = shadowObsWindowState{}
	srv.observeShadowWindowLocked(hbCfg, 100, 1, 0)
	if srv.shadowObsWindow.baseShadowChecks != 0 {
		t.Fatal("base checks zero branch")
	}
	srv.heartbeatStateMu.Unlock()
}

func TestHeartbeatIndexMiscBranchesAndPulse(t *testing.T) {
	// nil guards and small helpers.
	var nilSrv *Server
	nilSrv.initHeartbeatRuntimeState()
	if _, _, err := nilSrv.buildHeartbeatIndex(deriveHeartbeatConfig(nil), heartbeatNowInfo{}, false); err == nil {
		t.Fatal("nil server build should fail")
	}
	nilSrv.dropHeartbeatIndex()
	nilSrv.logHeartbeatFallback("x")
	nilSrv.handleHeartbeatClockViolation(heartbeatRuntimeConfig{mode: "legacy"}, heartbeatNowInfo{}, 0)
	var nilIdx *heartbeatIndex
	nilIdx.removeEntryByIDToken(1, 1)
	// invalid config rebuild branch.
	srv := covManualServer()
	srv.cfg = newHBTestConfig("index", 3, 1000, 5, 5)
	srv.cfg.HeartbeatScanShards = 3
	srv.config = srv.cfg.Clone()
	fake := clock.NewFake(time.Unix(16000, 0))
	srv.clock = fake
	nowInfo := srv.heartbeatNow()
	_, _, err := srv.buildHeartbeatIndex(deriveHeartbeatConfig(srv.cfg), nowInfo, true)
	if err == nil {
		t.Fatal("invalid shards rebuild should fail")
	}
	// newHeartbeatIndex invalid shards fallback branch.
	badCfg := deriveHeartbeatConfig(srv.cfg)
	badIdx := newHeartbeatIndex(badCfg, 1)
	if badIdx.shardCount != 64 {
		t.Fatalf("invalid newHeartbeatIndex shards = %d", badIdx.shardCount)
	}
	// rebuild with clients nil.
	noClients := &Server{}
	noClients.heartbeatStateMu.Lock()
	noClients.heartbeatActiveCfg = deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5))
	noClients.heartbeatStateMu.Unlock()
	idxNC, compatNC, errNC := noClients.buildHeartbeatIndex(deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5)), nowInfo, false)
	if errNC != nil {
		t.Fatal(errNC)
	}
	setHeartbeatPublishedForTest(noClients, idxNC, compatNC)
	// scanLegacyHeartbeat nil server/clients branches.
	var nilLegacy *Server
	hc := deriveHeartbeatConfig(nil)
	_ = nilLegacy.scanLegacyHeartbeat(nowInfo, hc, false, true)
	emptyLegacy := &Server{}
	_ = emptyLegacy.scanLegacyHeartbeat(nowInfo, hc, false, false)
	// applyLegacyScanResult nil branch.
	emptyLegacy.applyLegacyScanResult(nil)
	// deliver target missing/wrong branches.
	emptyLegacy.clients = NewMap[int64, *Client]()
	emptyLegacy.deliverHeartbeatCloseTargets([]heartbeatTarget{{id: 1, client: nil}, {id: 2, client: &Client{}}})
	// recordLegacyBaseline negative/64 cap branches.
	for i := 0; i < 70; i++ {
		emptyLegacy.recordLegacyBaseline(float64(i))
	}
	if emptyLegacy.heartbeatLegacySamples != 64 {
		t.Fatalf("legacy samples = %d", emptyLegacy.heartbeatLegacySamples)
	}
	emptyLegacy.recordLegacyBaseline(-5)
	// log fallback rate-limit branch.
	emptyLegacy.heartbeatFallbackLogNano.Store(time.Now().UnixNano())
	emptyLegacy.logHeartbeatFallback("suppressed")
	// health nil server.
	if !nilSrv.heartbeatHealthCheck() {
		t.Fatal("nil health false")
	}
	// scan not nil server but nil compatIdx? compat snapshot branch.
	// ensureHeartbeatIndex already matching branch.
	if err := noClients.ensureHeartbeatIndex(deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5)), nowInfo, false); err != nil {
		t.Fatal(err)
	}
	if err := noClients.ensureHeartbeatIndex(deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5)), nowInfo, false); err != nil {
		t.Fatal(err)
	}
	// runIndexModeScan idx nil branch.
	noClients.clock = fake
	noClients.cfg = newHBTestConfig("index", 4, 1000, 5, 5)
	noClients.config = noClients.cfg.Clone()
	noClients.clients = NewMap[int64, *Client]()
	noClients.serverMutex = new(sync.RWMutex)
	noClients.initHeartbeatRuntimeState()
	setHeartbeatPublishedForTest(noClients, nil, nil)
	_ = noClients.CheckHeartbeat()
	// heartbeatScanNowReal nil/fn branches.
	nilSrv.heartbeatScanNowReal()
	withFn := &Server{heartbeatScanTimingFn: func() time.Time { return time.Unix(1, 0) }}
	if !withFn.heartbeatScanNowReal().Equal(time.Unix(1, 0)) {
		t.Fatal("timing fn not used")
	}
	// heartbeatEffectiveMode branches forced.
	idxCfg := heartbeatRuntimeConfig{mode: "index"}
	if noClients.heartbeatEffectiveMode(heartbeatRuntimeConfig{mode: "shadow"}) != "shadow" {
		t.Fatal("shadow effective mode")
	}
	if nilSrv.heartbeatEffectiveMode(heartbeatRuntimeConfig{mode: "shadow"}) != "legacy" {
		t.Fatal("nil server effective mode")
	}
	noClients.heartbeatStateMu.Lock()
	noClients.shadowQualified = true
	noClients.shadowQualFingerprintSet = true
	noClients.shadowQualFingerprint = idxCfg.fp
	noClients.heartbeatStateMu.Unlock()
	if noClients.heartbeatEffectiveMode(idxCfg) != "index" {
		t.Fatal("index effective mode")
	}
}

func TestHeartbeatIndexConcurrentOperations(t *testing.T) {
	fake := clock.NewFake(time.Unix(17000, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 1, 2, fake)
	forceHBIndexQualified(srv)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		id := int64(300 + i)
		c := registerHBClient(t, srv, id, true)
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				if j%3 == 0 {
					c.updateHartBeat()
				}
				if j%5 == 0 {
					c.SetAuth(false)
					c.SetAuth(true)
				}
				_ = srv.CheckHeartbeat()
				fake.Advance(time.Millisecond)
			}
		}(c)
	}
	for i := 0; i < 4; i++ {
		id := int64(400 + i)
		c := NewWebSocketClient(id, "late", "/", PC_WEB, nil, srv)
		if !srv.tryRegisterClient(c) {
			t.Fatalf("concurrent register %d failed", id)
		}
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			_ = c.Close()
		}(c)
	}
	wg.Wait()
	// final scan health should converge (owner helpers update index).
	_ = srv.CheckHeartbeat()
	if st := srv.Stats(); st.HeartbeatIndexFallbacks > 0 && !st.HeartbeatIndexBlocked {
		t.Fatalf("concurrent fallback without block: %+v", st)
	}
}

func TestHeartbeatIndexStopCleansIndex(t *testing.T) {
	fake := clock.NewFake(time.Unix(18000, 0))
	srv := covManualServer()
	cfg := newHBTestConfig("shadow", 4, 1000, 5, 5)
	srv.cfg = cfg
	srv.config = cfg.Clone()
	srv.clock = fake
	srv.clients = NewMap[int64, *Client]()
	srv.initHeartbeatRuntimeState()
	c := registerHBClient(t, srv, 500, true)
	if srv.Stats().HeartbeatIndexTracked != 1 {
		t.Fatalf("tracked before stop = %+v", srv.Stats())
	}
	srv.cleanupClosedClients()
	_ = c
	// Close client removes index entry.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		st := srv.Stats()
		return st.HeartbeatIndexTracked == 0 && st.HeartbeatIndexCompat == 0 && st.HeartbeatIndexBuckets == 0
	}, "stop cleanup did not clear index")
}
