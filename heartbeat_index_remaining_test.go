package ws

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestHeartbeatRemainingBranches(t *testing.T) {
	var nilC *Client
	if nilC.authDeadlineExceeded() {
		t.Fatal("nil authDeadlineExceeded")
	}
	fake := clock.NewFake(time.Unix(19000, 0))
	srvClock := &Server{clock: fake}
	if srvClock.serverClock() == nil {
		t.Fatal("serverClock nonnil branch")
	}
	// serverClock with nonnil clock covered above, ensure exact instance returned.
	if _, ok := srvClock.serverClock().(*clock.Fake); !ok {
		t.Fatal("serverClock did not return injected clock")
	}

	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())

	// authDeadlineMonoSet true branch in predicate.
	c := registerHBClient(t, srv, 600, false)
	c.setAuthDeadline(fake.Now().Add(2 * time.Second))
	res := srv.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
	if res.deadlineRel != int64(2*time.Second) {
		t.Fatalf("auth deadline mono branch deadline=%d", res.deadlineRel)
	}

	// auth lastSeen overflow invalid branch.
	c2 := registerHBClient(t, srv, 601, true)
	c2.connState.SetLastSeenMonoRel(math.MaxInt64)
	res = srv.heartbeatEvaluate(c2, nowInfo.wall, nowInfo.rel, cfg)
	if !res.invalid {
		t.Fatal("auth overflow not invalid")
	}

	// heartbeatDeadlineRel compat lastSeenNano branch.
	manual := &Client{ID: 602, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, true, false, "")}
	manual.connState.SetLastSeenUnixNano(time.Unix(19000, 0).UnixNano())
	if got := srv.heartbeatDeadlineRel(manual, 0); got == math.MaxInt64 {
		t.Fatalf("compat lastSeen deadline helper = %d", got)
	}

	// newHeartbeatIndex invalid shards fallback branch directly.
	bad := newHeartbeatIndex(heartbeatRuntimeConfig{fp: heartbeatFingerprint{EffectiveShards: 3}}, 1)
	if bad.shardCount != 64 {
		t.Fatalf("newHeartbeatIndex invalid count=%d", bad.shardCount)
	}
	// putIndexedEntryLocked width <= 0 branch.
	idx0 := &heartbeatIndex{shards: []*heartbeatShard{{entries: map[int64]*heartbeatEntry{}, buckets: map[int64]*heartbeatBucket{}}}, shardCount: 1}
	sh0 := idx0.shards[0]
	idx0.putIndexedEntryLocked(sh0, &heartbeatEntry{id: 1, token: 1, deadlineRel: 0})
	if idx0.tracked.Load() != 1 {
		t.Fatal("width0 put failed")
	}
	// removeIndexedEntryLocked with next != nil (remove head of two-entry bucket).
	idx0.putIndexedEntryLocked(sh0, &heartbeatEntry{id: 2, token: 2, deadlineRel: 0})
	head := sh0.entries[1]
	if !idx0.removeIndexedEntryLocked(sh0, head) {
		t.Fatal("remove head with next failed")
	}
	if sh0.entries[2] == nil {
		t.Fatal("tail entry removed")
	}
	// Middle entry (prev != nil && next != nil).
	idx0.putIndexedEntryLocked(sh0, &heartbeatEntry{id: 3, token: 3, deadlineRel: 0})
	middle := sh0.entries[2]
	if !idx0.removeIndexedEntryLocked(sh0, middle) {
		t.Fatal("remove middle failed")
	}
	if sh0.entries[3] == nil {
		t.Fatal("tail after middle removed")
	}
	// removeEntryByIDToken shard nil branch.
	emptyIdx := &heartbeatIndex{}
	if emptyIdx.removeEntryByIDToken(1, 1) {
		t.Fatal("removeEntryByIDToken shard nil returned true")
	}

	// rebuild with nil client, nil RWMutex client, CLOSEING mono client.
	reSrv := &Server{
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		clock:       fake,
	}
	reSrv.clients.Insert(700, nil)
	reSrv.clients.Insert(701, &Client{ID: 701})
	closing := NewWebSocketClient(702, "closing", "/", PC_WEB, nil, reSrv)
	closing.connState.SetRegistrationToken(77)
	closing.monoProjection.Store(true)
	closing.hbOrigin = nowInfo.origin
	setHBStatus(closing, CLOSEING)
	reSrv.clients.Insert(closing.ID, closing)
	reCfg := deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5))
	idxRe, compatRe, err := reSrv.buildHeartbeatIndex(reCfg, nowInfo, false)
	if err != nil {
		t.Fatal(err)
	}
	setHeartbeatPublishedForTest(reSrv, idxRe, compatRe)
	compatCount := len(reSrv.heartbeatPublished.Load().compat)
	if compatCount != 2 {
		t.Fatalf("rebuild compat count = %d", compatCount)
	}

	// initHeartbeatScanConfig success branch (manual uninitialized server).
	manualSrv := covManualServer()
	manualCfg := newHBTestConfig("shadow", 4, 1000, 5, 5)
	manualSrv.cfg = manualCfg
	manualSrv.config = manualCfg.Clone()
	manualSrv.clock = fake
	if err := manualSrv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if manualSrv.heartbeatActiveConfigSnapshot().mode != "shadow" {
		t.Fatal("manual init did not set shadow config")
	}

	// handleHeartbeatConfigReload default branch.
	if srv.handleHeartbeatConfigReload(heartbeatRuntimeConfig{mode: "bogus"}, nowInfo, 0) {
		t.Fatal("default reload returned true")
	}

	// shadowDiffIsReal cleanup/skip branch.
	closedC := &Client{ID: 610, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	closedC.connState.SetRegistrationToken(1)
	closedC.monoProjection.Store(true)
	closedC.hbOrigin = nowInfo.origin
	closedC.connState.SetLastSeenMonoRel(-int64(time.Second))
	srv.clients.Insert(closedC.ID, closedC)
	skipC := &Client{ID: 611, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSEING, false, false, "")}
	skipC.connState.SetRegistrationToken(2)
	skipC.monoProjection.Store(true)
	skipC.hbOrigin = nowInfo.origin
	srv.clients.Insert(skipC.ID, skipC)
	if srv.shadowDiffIsReal(map[int64]struct{}{closedC.ID: {}, skipC.ID: {}}, nil, cfg, nowInfo) {
		t.Fatal("shadowDiffIsReal cleanup/skip returned true")
	}
	if !srv.shadowDiffIsReal(map[int64]struct{}{closedC.ID: {}}, map[int64]struct{}{closedC.ID: {}}, cfg, nowInfo) {
		t.Fatal("shadowDiffIsReal legacy-due cleanup should be real mismatch")
	}
	if !srv.shadowDiffIsReal(map[int64]struct{}{skipC.ID: {}}, map[int64]struct{}{skipC.ID: {}}, cfg, nowInfo) {
		t.Fatal("shadowDiffIsReal legacy-due skip should be real mismatch")
	}

	// heartbeatSetDiff both directions.
	diff := heartbeatSetDiff(map[int64]struct{}{1: {}, 2: {}}, map[int64]struct{}{2: {}, 3: {}})
	if len(diff) != 2 {
		t.Fatalf("set diff = %+v", diff)
	}
	if _, ok := diff[1]; !ok {
		t.Fatal("set diff missing 1")
	}
	if _, ok := diff[3]; !ok {
		t.Fatal("set diff missing 3")
	}

	// reinsertIndexedOrStale success/failure branches.
	if srv.reinsertIndexedOrStale(&heartbeatEntry{id: 999, token: 1}, c, false, nowInfo, false) {
		t.Fatal("reinsert invalid expected success")
	}
	if srv.Stats().HeartbeatIndexStale == 0 {
		t.Fatal("reinsert failure did not record stale")
	}
	srv.heartbeatIdx.removeEntryByIDToken(c.ID, c.connState.RegistrationToken())
	okIdxEntry := &heartbeatEntry{id: c.ID, token: c.connState.RegistrationToken(), authEpoch: c.connState.AuthEpoch(), deadlineRel: nowInfo.rel + 1000}
	if !srv.reinsertIndexedOrStale(okIdxEntry, c, false, nowInfo, false) {
		t.Fatal("reinsert success expected true")
	}
	if got := srv.collectShadowIndexDue(nil, 0, cfg, nowInfo); len(got) != 0 {
		t.Fatalf("collectShadowIndexDue nil idx = %+v", got)
	}
}

func TestHeartbeatHealthLargeShardAndDuplicateRegister(t *testing.T) {
	fake := clock.NewFake(time.Unix(19500, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	// 9 entries hashing to the same shard to cover full-check limit fallback sample branch.
	for i := int64(0); i < 9; i++ {
		registerHBClient(t, srv, 900+i*4, true)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("large shard health check failed")
	}
	// Duplicate ID registration rejected by Insert return value.
	dup := NewWebSocketClient(900, "dup", "/", PC_WEB, nil, srv)
	if srv.tryRegisterClient(dup) {
		t.Fatal("duplicate ID registration accepted")
	}
}

func TestHeartbeatShadowGatherAndIndexWidthZeroBranches(t *testing.T) {
	fake := clock.NewFake(time.Unix(20000, 0))
	// Shadow gather validation branches via collectShadowIndexDue.
	srv := newHBIndexServer(t, "shadow", 4, 1000, 5, 5, fake)
	nowInfo := srv.heartbeatNow()
	cfg := deriveHeartbeatConfig(srv.configSnapshot())
	idx := srv.heartbeatIdx
	idx.cfg.fp.BucketWidthNs = 0
	sh := idx.shardFor(1)
	// entry with missing current
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: 801, token: 1, deadlineRel: nowInfo.rel})
	// entry with nil current
	srv.clients.Insert(802, nil)
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: 802, token: 2, deadlineRel: nowInfo.rel})
	// entry with nil RWMutex client
	srv.clients.Insert(803, &Client{ID: 803})
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: 803, token: 3, deadlineRel: nowInfo.rel})
	// entry token mismatch
	cur := NewWebSocketClient(804, "cur", "/", PC_WEB, nil, srv)
	cur.connState.SetRegistrationToken(5)
	cur.monoProjection.Store(true)
	cur.hbOrigin = nowInfo.origin
	srv.clients.Insert(804, cur)
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: 804, token: 4, deadlineRel: nowInfo.rel})
	// entry mono disabled
	cur2 := NewWebSocketClient(805, "cur2", "/", PC_WEB, nil, srv)
	cur2.connState.SetRegistrationToken(6)
	cur2.monoProjection.Store(false)
	srv.clients.Insert(805, cur2)
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: 805, token: 6, deadlineRel: nowInfo.rel})
	due := srv.collectShadowIndexDue(idx, int64(1<<50), cfg, heartbeatNowInfo{wall: fake.Now(), rel: nowInfo.rel + int64(time.Hour), origin: nowInfo.origin})
	if len(due) != 0 {
		t.Fatalf("collectShadowIndexDue unexpected due = %+v", due)
	}
	// Run shadow scan with width<=0 branch as well.
	srv.runShadowModeScan(cfg, heartbeatNowInfo{wall: fake.Now(), rel: nowInfo.rel + int64(time.Hour), origin: nowInfo.origin})
	if srv.Stats().HeartbeatShadowChecks == 0 {
		t.Fatal("shadow scan did not run")
	}

	// Index scan width <= 0 and future overflow branch.
	fake2 := clock.NewFake(time.Unix(21000, 0))
	srv2 := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake2)
	forceHBIndexQualified(srv2)
	now2 := srv2.heartbeatNow()
	c2 := registerHBClient(t, srv2, 810, true)
	idx2 := srv2.heartbeatIdx
	idx2.cfg.fp.BucketWidthNs = 0
	// clear generated entry and insert deadline 0 so nowRel Max extracts it.
	w2 := int64(minHeartbeatBucketWidth)
	idx2.putIndexedEntryLocked(idx2.shardFor(c2.ID), &heartbeatEntry{
		id: c2.ID, token: c2.connState.RegistrationToken(), authEpoch: c2.connState.AuthEpoch(), deadlineRel: 0,
	})
	_ = w2
	// fabricate nowRel near MaxInt64 to hit osafeAdd overflow future branch.
	futureNow := heartbeatNowInfo{wall: fake2.Now(), rel: math.MaxInt64, origin: now2.origin}
	cfg2 := idx2.cfg
	srv2.runIndexModeScan(cfg2, futureNow)
	if srv2.Stats().HeartbeatIndexDue == 0 {
		t.Fatalf("index max-rel scan did not hit due: %+v", srv2.Stats())
	}
}
