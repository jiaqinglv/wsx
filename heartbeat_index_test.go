package ws

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	internalheartbeat "github.com/jiaqinglv/wsx/internal/heartbeat"
)

func newHBTestConfig(mode string, shards, tickMs, hbSec, authSec int) *WSConfig {
	cfg := &WSConfig{
		Addr:                 "x",
		HeartbeatScanMode:    mode,
		HeartbeatScanShards:  shards,
		HeartbeatSleepTime:   tickMs,
		HeartbeatTimeSeconds: hbSec,
		AuthTimeoutSeconds:   authSec,
		MaxConnections:       10000,
	}
	cfg.ApplyDefaults()
	return cfg
}

func newHBIndexServer(t *testing.T, mode string, shards, tickMs, hbSec, authSec int, fake *clock.Fake) *Server {
	t.Helper()
	srv := covManualServer()
	cfg := newHBTestConfig(mode, shards, tickMs, hbSec, authSec)
	srv.cfg = cfg
	srv.config = cfg.Clone()
	srv.clock = fake
	srv.initHeartbeatRuntimeState()
	return srv
}

func registerHBClient(t *testing.T, srv *Server, id int64, auth bool) *Client {
	t.Helper()
	c := NewWebSocketClient(id, "hb", "/", PC_WEB, nil, srv)
	if auth {
		c.SetAuth(true)
	}
	if !srv.tryRegisterClient(c) {
		t.Fatalf("tryRegisterClient(%d) failed", id)
	}
	return c
}

func forceHBIndexQualified(srv *Server) {
	cfg := srv.configSnapshot()
	hbCfg := deriveHeartbeatConfig(cfg)
	srv.heartbeatStateMu.Lock()
	srv.indexBlocked = false
	srv.shadowQualified = true
	srv.shadowQualFingerprint = hbCfg.fp
	srv.shadowQualFingerprintSet = true
	srv.shadowObsWindow = shadowObsWindowState{}
	srv.heartbeatStateMu.Unlock()
}

func advanceHBShadowWindow(t *testing.T, srv *Server, fake *clock.Fake, alive *Client) {
	t.Helper()
	hbCfg := deriveHeartbeatConfig(srv.configSnapshot())
	step := time.Duration(hbCfg.fp.EffectiveTickNs)
	if half := time.Duration(hbCfg.fp.HeartbeatTimeout / 2); half > 0 && half < step {
		step = half
	}
	if step <= 0 {
		step = time.Millisecond
	}
	for i := 0; i < 500; i++ {
		fake.Advance(step)
		if alive != nil {
			alive.updateHartBeat()
		}
		if err := srv.CheckHeartbeat(); err != nil {
			t.Fatalf("CheckHeartbeat: %v", err)
		}
		if srv.Stats().HeartbeatShadowQualified {
			return
		}
	}
	t.Fatalf("shadow window did not qualify: %+v", srv.Stats())
}

func reloadHBConfig(t *testing.T, srv *Server, mutate func(*WSConfig)) {
	t.Helper()
	cfg := srv.cfg.Clone()
	mutate(cfg)
	srv.config = cfg
	if err := srv.applyConfigSnapshot(); err != nil {
		t.Fatalf("applyConfigSnapshot: %v", err)
	}
}

func TestHeartbeatScanConfigValidateAndDefaults(t *testing.T) {
	cfg := &WSConfig{Addr: "x"}
	cfg.ApplyDefaults()
	if cfg.HeartbeatScanShards != 64 || cfg.HeartbeatScanMode != "index" {
		t.Fatalf("defaults shards=%d mode=%q", cfg.HeartbeatScanShards, cfg.HeartbeatScanMode)
	}
	cp := cfg.Clone()
	cp.HeartbeatScanMode = "shadow"
	cp.HeartbeatScanShards = 8
	if cfg.HeartbeatScanMode != "index" || cfg.HeartbeatScanShards != 64 {
		t.Fatal("Clone aliased heartbeat scan config")
	}
	for _, mode := range []string{"", "legacy", "shadow", "index"} {
		for _, shards := range []int{0, 1, 2, 4, 8, 16, 32, 64, 128, 256} {
			c := &WSConfig{Addr: "x", HeartbeatScanMode: mode, HeartbeatScanShards: shards}
			if err := c.Validate(); err != nil {
				t.Fatalf("mode=%q shards=%d valid rejected: %v", mode, shards, err)
			}
		}
	}
	for _, mode := range []string{"fast", "LEGACY", "shadow "} {
		err := (&WSConfig{Addr: "x", HeartbeatScanMode: mode}).Validate()
		var werr *Error
		if !errors.As(err, &werr) || werr.Code != ConfigErrorCodeHeartbeatScanMode {
			t.Fatalf("mode=%q err=%v", mode, err)
		}
	}
	for _, shards := range []int{-1, 3, 5, 255, 257, 512} {
		err := (&WSConfig{Addr: "x", HeartbeatScanMode: "legacy", HeartbeatScanShards: shards}).Validate()
		var werr *Error
		if !errors.As(err, &werr) || werr.Code != ConfigErrorCodeHeartbeatScanShards {
			t.Fatalf("shards=%d err=%v", shards, err)
		}
	}
}

func TestHeartbeatDerivedMathAndHelpers(t *testing.T) {
	if got := internalheartbeat.SecondsToNanos(math.MaxInt); got != math.MaxInt64 {
		t.Fatalf("seconds overflow = %d", got)
	}
	if got := internalheartbeat.SecondsToNanos(-1); got != 0 {
		t.Fatalf("seconds negative = %d", got)
	}
	if got := internalheartbeat.MillisecondsToNanos(math.MaxInt); got != math.MaxInt64 {
		t.Fatalf("milliseconds overflow = %d", got)
	}
	if got := internalheartbeat.MillisecondsToNanos(0); got != 0 {
		t.Fatalf("milliseconds zero = %d", got)
	}
	if got := internalheartbeat.CeilDivInt64(0, 256); got != 0 {
		t.Fatalf("ceilDiv zero = %d", got)
	}
	if got := internalheartbeat.CeilDivInt64(257, 256); got != 2 {
		t.Fatalf("ceilDiv = %d", got)
	}
	if floorDiv(-1, 10) != -1 || floorDiv(10, 10) != 1 || floorDiv(5, 0) != 0 {
		t.Fatal("floorDiv mismatch")
	}
	// Width formula and default fallbacks.
	empty := deriveHeartbeatConfig(nil)
	if empty.mode != "legacy" || empty.fp.EffectiveShards != 64 || empty.fp.HeartbeatTimeout != int64(5*time.Second) ||
		empty.fp.AuthTimeout != int64(10*time.Second) || empty.fp.EffectiveTickNs != int64(time.Second) {
		t.Fatalf("nil config derive = %+v", empty)
	}
	cfg := &WSConfig{HeartbeatSleepTime: 10, HeartbeatTimeSeconds: 2, AuthTimeoutSeconds: 8, HeartbeatScanShards: 4}
	d := deriveHeartbeatConfig(cfg)
	minT := int64(2 * time.Second)
	maxT := int64(8 * time.Second)
	base := int64(10 * time.Millisecond)
	if d.fp.MinTimeoutNs != minT || d.fp.MaxTimeoutNs != maxT || d.fp.BucketWidthNs < base {
		t.Fatalf("derived = %+v", d.fp)
	}
	if int64(d.maxTimeoutDuration()) != maxT || int64(d.heartbeatTimeoutDuration()) != minT || int64(d.authTimeoutDuration()) != maxT {
		t.Fatal("derived durations mismatch")
	}
	invalid := deriveHeartbeatConfig(&WSConfig{HeartbeatScanShards: 3, HeartbeatScanMode: "bogus"})
	if invalid.validShards || invalid.mode != "legacy" || invalid.fp.EffectiveShards != 64 {
		t.Fatalf("invalid derive = %+v", invalid)
	}
	if internalheartbeat.NormalizeMode("shadow") != "shadow" || internalheartbeat.NormalizeMode("index") != "index" ||
		internalheartbeat.NormalizeMode("") != "legacy" || internalheartbeat.NormalizeMode("legacy") != "legacy" ||
		internalheartbeat.NormalizeMode("x") != "legacy" {
		t.Fatal("normalizeHeartbeatMode mismatch")
	}
	if heartbeatShardsValid(0) || heartbeatShardsValid(3) || heartbeatShardsValid(512) || !heartbeatShardsValid(1) || !heartbeatShardsValid(256) {
		t.Fatal("heartbeatShardsValid mismatch")
	}
	if minInt64(1, 2) != 1 || maxInt64(1, 2) != 2 {
		t.Fatal("min/max mismatch")
	}
	if a, ok := safeAddInt64(math.MaxInt64, 1); ok || a != 0 {
		t.Fatal("safeAdd overflow")
	}
	if a, ok := safeAddInt64(math.MinInt64, -1); ok || a != 0 {
		t.Fatal("safeAdd underflow")
	}
	if a, ok := safeAddInt64(1, 2); !ok || a != 3 {
		t.Fatal("safeAdd normal")
	}
}

func TestHeartbeatMonoPredicateAndDeadlineHelper(t *testing.T) {
	fake := clock.NewFake(time.Unix(1000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 10, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 1, false)
	nowInfo := srv.heartbeatNow()
	res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot()))
	if res.mono != true || res.due || res.deadlineRel != int64(10*time.Second) {
		t.Fatalf("unauth eval = %+v", res)
	}
	if got := srv.heartbeatDeadlineRel(c, nowInfo.rel); got != int64(10*time.Second) {
		t.Fatalf("heartbeatDeadlineRel = %d", got)
	}
	c.SetAuth(true)
	nowInfo = srv.heartbeatNow()
	res = srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot()))
	if !res.isAuth || res.due || res.deadlineRel != int64(5*time.Second) {
		t.Fatalf("auth eval = %+v", res)
	}
	// strict boundary: equal deadline is not due.
	if res := srv.heartbeatEvaluate(c, nowInfo.wall, int64(5*time.Second), deriveHeartbeatConfig(srv.configSnapshot())); res.due {
		t.Fatal("equal deadline must not be due")
	}
	fake.Advance(5*time.Second + time.Nanosecond)
	nowInfo = srv.heartbeatNow()
	if res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.due {
		t.Fatal("expired mono client not due")
	}
	// overflow invalid path.
	c.connState.SetConnectMonoRel(math.MaxInt64)
	testSetClientAuth(c, false)
	nowInfo = srv.heartbeatNow()
	if res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.invalid {
		t.Fatal("overflow not invalid")
	}
	// CLOSED / CLOSEING / missing mutex branches.
	c.rwMutex.Lock()
	testSetClientStatus(c, CLOSEING)
	c.rwMutex.Unlock()
	if res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.skip {
		t.Fatal("CLOSEING not skip")
	}
	c.rwMutex.Lock()
	testSetClientStatus(c, CLOSED)
	c.rwMutex.Unlock()
	if res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.cleanup {
		t.Fatal("CLOSED not cleanup")
	}
	if res := srv.heartbeatEvaluate(nil, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.cleanup {
		t.Fatal("nil eval not cleanup")
	}
	if res := srv.heartbeatEvaluate(&Client{ID: 9}, nowInfo.wall, nowInfo.rel, deriveHeartbeatConfig(srv.configSnapshot())); !res.cleanup {
		t.Fatal("nil mutex eval not cleanup")
	}
	// compat branches.
	manualAuth := &Client{ID: 2, ConnectTime: time.Unix(1000, 0), rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, true, false, "", time.Unix(996, 0))}
	if res := srv.heartbeatEvaluate(manualAuth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); res.due {
		t.Fatal("compat recent heartbeat due")
	}
	manualAuth.connState.SetHeartbeatTime(time.Unix(900, 0))
	if res := srv.heartbeatEvaluate(manualAuth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); !res.due {
		t.Fatalf("compat heartbeat timeout mismatch: %+v", res)
	}
	manualAuth.connState.SetHeartbeatTime(time.Unix(900, 0))
	testSetClientConnectTime(manualAuth, time.Unix(900, 0))
	if res := srv.heartbeatEvaluate(manualAuth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); !res.due {
		t.Fatal("compat old connect due")
	}
	manualAuth.connState.SetLastSeenUnixNano(time.Unix(999, 0).UnixNano())
	if res := srv.heartbeatEvaluate(manualAuth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); res.due {
		t.Fatal("compat lastSeen precedence wrong")
	}
	manualUnauth := &Client{ID: 3, ConnectTime: time.Unix(900, 0), rwMutex: new(sync.RWMutex), connState: testClientConnState(NO_CONN, false, false, "")}
	if res := srv.heartbeatEvaluate(manualUnauth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); !res.due {
		t.Fatal("compat unauth old not due")
	}
	manualClosed := &Client{ID: 4, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	if res := srv.heartbeatEvaluate(manualClosed, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); !res.cleanup {
		t.Fatal("compat closed not cleanup")
	}
	testSetClientStatus(manualAuth, NO_CONN)
	manualAuth.connState.SetLastSeenUnixNano(0)
	if res := srv.heartbeatEvaluate(manualAuth, time.Unix(1000, 0), 0, deriveHeartbeatConfig(srv.configSnapshot())); res.due {
		t.Fatal("compat NO_CONN auth should not due")
	}
	// helper compat branches: status closed/closeing, auth status, mutex nil fallback.
	if got := srv.heartbeatDeadlineRel(manualClosed, 0); got != math.MaxInt64 {
		t.Fatalf("closed deadlineRel = %d", got)
	}
	testSetClientStatus(manualAuth, CONNECTED)
	testSetClientAuth(manualAuth, true)
	manualAuth.connState.SetLastSeenUnixNano(0)
	testSetClientConnectTime(manualAuth, time.Unix(1000, 0))
	_ = srv.heartbeatDeadlineRel(manualAuth, 0)
	testSetClientStatus(manualAuth, NO_CONN)
	if got := srv.heartbeatDeadlineRel(manualAuth, 0); got != math.MaxInt64 {
		t.Fatalf("non-connected deadlineRel = %d", got)
	}
	testSetClientStatus(manualAuth, CONNECTED)
	manualAuth.connState.SetHeartbeatTime(time.Unix(1000, 0))
	_ = srv.heartbeatDeadlineRel(manualAuth, 0)
	testSetClientAuth(manualAuth, false)
	testSetClientConnectTime(manualAuth, time.Unix(1000, 0))
	_ = srv.heartbeatDeadlineRel(manualAuth, 0)
	testSetClientStatus(manualAuth, CLOSEING)
	if got := srv.heartbeatDeadlineRel(manualAuth, 0); got != math.MaxInt64 {
		t.Fatalf("closeing deadlineRel = %d", got)
	}
	if got := srv.heartbeatDeadlineRel(nil, 0); got != math.MaxInt64 {
		t.Fatalf("nil deadlineRel = %d", got)
	}
}

func TestHeartbeatIndexAutoPrewarmPromoteAndClose(t *testing.T) {
	fake := clock.NewFake(time.Unix(1000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	c := registerHBClient(t, srv, 10, true)
	st := srv.Stats()
	if st.HeartbeatScanMode != "index" || st.HeartbeatShadowQualified || st.HeartbeatIndexBlocked {
		t.Fatalf("initial prewarm stats = %+v", st)
	}
	if st.HeartbeatIndexTracked != 1 || st.HeartbeatIndexBuckets != 1 || st.HeartbeatScanShards != 4 {
		t.Fatalf("tracked gauges = %+v", st)
	}
	advanceHBShadowWindow(t, srv, fake, c)
	st = srv.Stats()
	if !st.HeartbeatShadowQualified || st.HeartbeatScanMode != "index" || st.HeartbeatShadowChecks < 3 {
		t.Fatalf("qualified stats = %+v", st)
	}
	// Active index: advance beyond timeout -> due, count once and close.
	fake.Advance(6 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return c.GetStatus() == CLOSED }, "index client not closed")
	waitForCondition(t, 2*time.Second, func() bool {
		return srv.Stats().HeartbeatIndexTracked == 0 && srv.Stats().HeartbeatIndexCompat == 0
	}, "index entry not removed after close")
	st = srv.Stats()
	if st.HeartbeatTimeouts != 1 || st.HeartbeatCloseDispatch != 1 || st.HeartbeatIndexDue < 1 {
		t.Fatalf("timeout stats = %+v", st)
	}
	if st.HeartbeatIndexBuckets != 0 {
		t.Fatalf("buckets after close = %d", st.HeartbeatIndexBuckets)
	}
}

func TestHeartbeatIndexLazyRearmAndActivity(t *testing.T) {
	fake := clock.NewFake(time.Unix(2000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 20, true)
	// Activity before old deadline pushes new deadline; old bucket later triggers rearm.
	fake.Advance(3 * time.Second)
	c.updateHartBeat()
	fake.Advance(3 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if c.GetStatus() == CLOSED {
		t.Fatal("active client closed after refresh")
	}
	if srv.Stats().HeartbeatIndexRearms == 0 {
		t.Fatal("expected lazy rearm")
	}
	fake.Advance(3 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return c.GetStatus() == CLOSED }, "refreshed client not eventually closed")
}

func TestHeartbeatIndexIdleNoAllocShardsAndBucketUnit(t *testing.T) {
	idx := newHeartbeatIndex(deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5)), 1)
	if idx.shardFor(1) == nil || idx.shardIndex(1) < 0 {
		t.Fatal("shard lookup failed")
	}
	if (*heartbeatIndex)(nil).shardFor(1) != nil || (*heartbeatIndex)(nil).shardIndex(1) != 0 {
		t.Fatal("nil shard lookup")
	}
	sh := idx.shardFor(1)
	e1 := &heartbeatEntry{id: 1, token: 11, deadlineRel: 1000}
	idx.putIndexedEntryLocked(sh, e1)
	if idx.tracked.Load() != 1 || idx.buckets.Load() != 1 || sh.bucketsN != 1 {
		t.Fatalf("put counts tracked=%d buckets=%d shard=%d", idx.tracked.Load(), idx.buckets.Load(), sh.bucketsN)
	}
	// replacing same id removes old and keeps single entry.
	e1b := &heartbeatEntry{id: 1, token: 11, deadlineRel: 2000}
	idx.putIndexedEntryLocked(sh, e1b)
	if idx.tracked.Load() != 1 {
		t.Fatalf("replace tracked = %d", idx.tracked.Load())
	}
	e2 := &heartbeatEntry{id: 2, token: 12, deadlineRel: 2 * int64(time.Second)}
	idx.putIndexedEntryLocked(sh, e2)
	if idx.tracked.Load() != 2 || idx.buckets.Load() != 2 {
		t.Fatalf("two entries tracked=%d buckets=%d", idx.tracked.Load(), idx.buckets.Load())
	}
	if idx.removeIndexedEntryLocked(sh, e1) {
		t.Fatal("stale entry removal should fail")
	}
	if !idx.removeIndexedEntryLocked(sh, e1b) || idx.tracked.Load() != 1 || idx.buckets.Load() != 1 {
		t.Fatalf("remove failed tracked=%d buckets=%d", idx.tracked.Load(), idx.buckets.Load())
	}
	// nil guards.
	if idx.removeIndexedEntryLocked(nil, e1b) || (*heartbeatIndex)(nil).removeIndexedEntryLocked(sh, e1b) {
		t.Fatal("remove nil guards failed")
	}
	idx.putIndexedEntryLocked(nil, e1b)
	idx.putIndexedEntryLocked(sh, nil)
	// remove by id+token mismatch/missing.
	otherSh := idx.shardFor(2)
	idx.putIndexedEntryLocked(otherSh, &heartbeatEntry{id: 2, token: 12, deadlineRel: 2 * int64(time.Second)})
	if idx.removeEntryByIDToken(999, 1) || idx.removeEntryByIDToken(2, 999) || !idx.removeEntryByIDToken(2, 12) {
		t.Fatal("removeEntryByIDToken branches failed")
	}
	if (*heartbeatIndex)(nil).removeEntryByIDToken(1, 1) {
		t.Fatal("nil removeEntryByIDToken")
	}
	// extract nil/no due/empty.
	if idx.extractDueEntries(nil, 10) != nil || (*heartbeatIndex)(nil).extractDueEntries(sh, 10) != nil {
		t.Fatal("extract nil guards failed")
	}
	if got := idx.extractDueEntries(sh, 0); got != nil {
		t.Fatal("extract should be nil when no due bucket")
	}
	if got := idx.gatherDueEntriesReadOnly(nil, 10); got != nil || (*heartbeatIndex)(nil).gatherDueEntriesReadOnly(sh, 10) != nil {
		t.Fatal("gather nil guards failed")
	}
	// Read-only gather does not mutate.
	future := &heartbeatEntry{id: 3, token: 13, deadlineRel: int64(100 * time.Second)}
	idx.putIndexedEntryLocked(sh, future)
	if got := idx.gatherDueEntriesReadOnly(sh, 200); len(got) != 2 {
		t.Fatalf("gather = %+v", got)
	}
	if idx.tracked.Load() != 2 {
		t.Fatal("gather mutated tracked")
	}
	// Bucket heap ordering via multiple keys.
	sh2 := idx.shardFor(2)
	idx.putIndexedEntryLocked(sh2, &heartbeatEntry{id: 4, token: 14, deadlineRel: 5 * int64(time.Second)})
	idx.putIndexedEntryLocked(sh2, &heartbeatEntry{id: 5, token: 15, deadlineRel: 1 * int64(time.Second)})
	extracted := idx.extractDueEntries(sh2, 10)
	if len(extracted) != 2 || extracted[0].deadlineRel >= extracted[len(extracted)-1].deadlineRel {
		t.Fatalf("extract ordering = %+v", extracted)
	}
}

func TestHeartbeatIndexHealthCheckAndOwner(t *testing.T) {
	fake := clock.NewFake(time.Unix(3000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c := registerHBClient(t, srv, 30, true)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("healthy index failed health check")
	}
	// idx nil branch with clients absent/compat.
	empty := covManualServer()
	empty.clock = fake
	empty.initHeartbeatRuntimeState()
	if !empty.heartbeatHealthCheck() {
		t.Fatal("legacy index nil health check failed")
	}
	// Direct map insert bypass helper -> health mismatch.
	srv.clients.Insert(31, nil)
	if srv.heartbeatHealthCheck() {
		t.Fatal("health check did not detect nil direct insert")
	}
	// Delete nil direct to restore.
	srv.clients.Del(31)
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check not restored")
	}
	// Corrupt shard tracked count.
	sh := srv.heartbeatIdx.shardFor(c.ID)
	sh.mu.Lock()
	sh.tracked++
	sh.mu.Unlock()
	if srv.heartbeatHealthCheck() {
		t.Fatal("health check did not detect tracked mismatch")
	}
	sh.mu.Lock()
	sh.tracked--
	sh.mu.Unlock()
	// Corrupt sample token.
	entry := sh.entries[c.ID]
	oldToken := entry.token
	entry.token = 0
	if srv.heartbeatHealthCheck() {
		t.Fatal("health check did not detect zero sample token")
	}
	entry.token = oldToken
	// Owner deletion / token handling.
	old := c
	replacement := NewWebSocketClient(c.ID, "new", "/", PC_WEB, nil, srv)
	replacement.SetAuth(true)
	srv.clients.Set(c.ID, replacement)
	if srv.deleteClientOwnerLocked(c.ID, old) {
		t.Fatal("stale owner delete unexpectedly deleted replacement")
	}
	// restore and delete through helper.
	srv.clients.Set(c.ID, c)
	if !srv.deleteClientOwner(c.ID, c) {
		t.Fatal("owner delete failed")
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("owner delete left map entry")
	}
	if srv.Stats().HeartbeatIndexTracked != 0 {
		t.Fatalf("tracked after owner delete = %d", srv.Stats().HeartbeatIndexTracked)
	}
	// delete missing/false branches.
	if srv.deleteClientOwnerLocked(999, nil) || srv.deleteClientOwner(999, nil) {
		t.Fatal("missing owner delete should fail")
	}
	if (*Server)(nil).deleteClientOwnerLocked(1, nil) || (*Server)(nil).deleteClientOwner(1, nil) {
		t.Fatal("nil server owner delete")
	}
}

func TestHeartbeatIndexCompatChannelInIndexMode(t *testing.T) {
	fake := clock.NewFake(time.Unix(4000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 1, 2, fake)
	forceHBIndexQualified(srv)
	// Raw compat client registered through owner helper (token assigned but no mono projection).
	now := fake.Now()
	compatAuth := &Client{ID: 40, ConnectTime: now, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, true, false, "", now)}
	compatAuth.connState.SetHeartbeatTime(time.Unix(3990, 0))
	testSetClientConnectTime(compatAuth, time.Unix(3990, 0))
	compatAuth.connState.SetLastSeenUnixNano(time.Unix(3990, 0).UnixNano())
	if !srv.tryRegisterClient(compatAuth) {
		t.Fatal("register compat failed")
	}
	compatClosed := &Client{ID: 41, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, false, false, "")}
	if !srv.tryRegisterClient(compatClosed) {
		t.Fatal("register closed compat failed")
	}
	compatClosed.rwMutex.Lock()
	testSetClientStatus(compatClosed, CLOSED)
	compatClosed.rwMutex.Unlock()
	compatNilMutex := &Client{ID: 42, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, false, false, "")}
	if !srv.tryRegisterClient(compatNilMutex) {
		t.Fatal("register nil-mutex compat failed")
	}
	compatNilMutex.rwMutex = nil
	compatCloseing := &Client{ID: 43, rwMutex: new(sync.RWMutex), WSServer: srv, connState: testClientConnState(CONNECTED, true, false, "")}
	if !srv.tryRegisterClient(compatCloseing) {
		t.Fatal("register closing compat failed")
	}
	compatCloseing.rwMutex.Lock()
	testSetClientStatus(compatCloseing, CLOSEING)
	compatCloseing.rwMutex.Unlock()
	st := srv.Stats()
	if st.HeartbeatIndexCompat != 4 || st.HeartbeatIndexTracked != 0 {
		t.Fatalf("compat gauges = %+v", st)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return compatAuth.GetStatus() == CLOSED }, "compat due client not closed")
	if srv.Stats().HeartbeatTimeouts != 1 {
		t.Fatalf("compat timeout count = %+v", srv.Stats())
	}
	if _, ok := srv.clients.Get(41); ok {
		t.Fatal("closed compat not cleaned")
	}
	if _, ok := srv.clients.Get(42); ok {
		t.Fatal("nil mutex compat not cleaned")
	}
	if _, ok := srv.clients.Get(43); !ok {
		t.Fatal("closeing compat should remain")
	}
	waitForCondition(t, 2*time.Second, func() bool { return srv.Stats().HeartbeatIndexCompat == 1 }, "compat count after cleanup")
	// closed compat direct status change -> cleanup branch.
	compatCloseing.rwMutex.Lock()
	testSetClientStatus(compatCloseing, CLOSED)
	compatCloseing.rwMutex.Unlock()
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.clients.Get(43); ok {
		t.Fatal("closed compat not cleaned in second scan")
	}
}

func TestHeartbeatShadowMismatchFallbackAndReload(t *testing.T) {
	fake := clock.NewFake(time.Unix(5000, 0))
	srv := newHBIndexServer(t, "shadow", 4, 1000, 5, 5, fake)
	c := registerHBClient(t, srv, 50, true)
	// Put index entry in far future bucket while keeping structural counts consistent.
	nowInfo := srv.heartbeatNow()
	idx := srv.heartbeatIdx
	sh := idx.shardFor(c.ID)
	sh.mu.Lock()
	old := sh.entries[c.ID]
	idx.removeIndexedEntryLocked(sh, old)
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{
		id: c.ID, token: old.token, kind: old.kind, authEpoch: old.authEpoch,
		deadlineRel: nowInfo.rel + int64(100*time.Second),
	})
	sh.mu.Unlock()
	// Prevent async close from changing status during verification while still making legacy see due.
	c.asyncCloseStarted.Store(true)
	fake.Advance(6 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st := srv.Stats()
	if st.HeartbeatShadowMismatches != 1 || st.HeartbeatIndexFallbacks != 1 || st.HeartbeatIndexBlocked {
		t.Fatalf("shadow mismatch stats = %+v", st)
	}
	if c.GetStatus() == CLOSED {
		t.Fatal("shadow mode must not close client from index")
	}
	// After rebuild, legacy due and index due agree again (asyncCloseStarted prevents close).
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if srv.Stats().HeartbeatShadowMismatches != 1 {
		t.Fatalf("unexpected repeated mismatch: %+v", srv.Stats())
	}
	// Complete shadow window and reload to index directly (fingerprint matches).
	c.asyncCloseStarted.Store(false)
	advanceHBShadowWindow(t, srv, fake, c)
	if !srv.Stats().HeartbeatShadowQualified || srv.Stats().HeartbeatScanMode != "shadow" {
		t.Fatalf("shadow qualified stats = %+v", srv.Stats())
	}
	reloadHBConfig(t, srv, func(cfg *WSConfig) { cfg.HeartbeatScanMode = "index" })
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	st = srv.Stats()
	if st.HeartbeatScanMode != "index" || st.HeartbeatIndexBlocked || !st.HeartbeatShadowQualified {
		t.Fatalf("reload shadow->index stats = %+v", st)
	}
}
