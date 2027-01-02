package ws

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// wpPF08Clock 是测试可注入的调度时钟，避免使用固定 sleep 验证老化/驱逐。
type wpPF08Clock struct {
	nanos atomic.Int64
}

func (c *wpPF08Clock) now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *wpPF08Clock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

func wpPF08Scheduler(workers int, legacy bool) (*writerPoolScheduler, *wpPF08Clock) {
	sched := newWriterPoolSchedulerMode(workers, legacy, writerPoolDefaultBatchSize, 0)
	clock := &wpPF08Clock{}
	clock.nanos.Store(time.Unix(1000, 0).UnixNano())
	sched.nowFunc = clock.now
	return sched, clock
}

// wpPF08MarkSlow 走真实 recordWrite -> active writer 归因路径把 client 标为慢。
func wpPF08MarkSlow(sched *writerPoolScheduler, c *Client) {
	gid := currentGoroutineID()
	sched.trackActiveWriter(gid, c)
	sched.recordWrite(writerPoolSoftSlice)
	sched.clearActiveWriter(gid)
}

func wpPF08Pop(t *testing.T, sched *writerPoolScheduler) (writerPoolToken, bool) {
	t.Helper()
	sh := &sched.shards[0]
	sh.mu.Lock()
	tok, ok := sched.popShardLocked(sh)
	sh.mu.Unlock()
	return tok, ok
}

func TestWriterPoolPF08SlowFastPriorityAgingQuota(t *testing.T) {
	sched, clock := wpPF08Scheduler(1, false)
	slow := &Client{ID: 1}
	wpPF08MarkSlow(sched, slow)
	if sched.slowMarked.Load() != 1 {
		t.Fatalf("slowMarked = %d, want 1", sched.slowMarked.Load())
	}
	if !sched.submit(writerPoolToken{client: slow, epoch: 1}) {
		t.Fatal("submit slow rejected")
	}
	sh := &sched.shards[0]
	if sh.slowCount != 1 || len(sh.ready) != 0 {
		t.Fatalf("slow submit routing = slowCount:%d ready:%d", sh.slowCount, len(sh.ready))
	}
	if got := sched.snapshot().slowQueued; got != 1 {
		t.Fatalf("snapshot slowQueued = %d, want 1", got)
	}

	const fastTotal = 10
	for i := 0; i < fastTotal; i++ {
		c := &Client{ID: int64(2 + i)}
		if !sched.submit(writerPoolToken{client: c, epoch: 1}) {
			t.Fatalf("submit fast %d rejected", i)
		}
	}
	if len(sh.ready) != fastTotal {
		t.Fatalf("fast queue len = %d, want %d", len(sh.ready), fastTotal)
	}

	// 优先派发快 cohort：前 writerPoolFastPriorityQuota 个必须是快客户端且保持顺序。
	for i := 0; i < writerPoolFastPriorityQuota; i++ {
		tok, ok := wpPF08Pop(t, sched)
		if !ok {
			t.Fatalf("fast pop %d failed", i)
		}
		want := int64(2 + i)
		if tok.client.ID != want {
			t.Fatalf("fast pop %d = client %d (evicted=%v), want %d", i, tok.client.ID, tok.evicted, want)
		}
	}
	// 连续快配额耗尽后强制服务一个慢 token，避免慢客户端饥饿。
	tok, ok := wpPF08Pop(t, sched)
	if !ok || tok.client != slow {
		t.Fatalf("quota-aged pop = (%+v,%v), want slow client", tok, ok)
	}
	if got := sched.slowAgingServes.Load(); got != 1 {
		t.Fatalf("slowAgingServes = %d, want 1", got)
	}
	for i := writerPoolFastPriorityQuota; i < fastTotal; i++ {
		tok, ok := wpPF08Pop(t, sched)
		if !ok || tok.client.ID != int64(2+i) {
			t.Fatalf("remaining fast pop %d = (%+v,%v)", i, tok, ok)
		}
	}
	if _, ok := wpPF08Pop(t, sched); ok {
		t.Fatal("expected empty pop after drain")
	}
	if got := sched.snapshot().slowQueued; got != 0 {
		t.Fatalf("slowQueued after drain = %d, want 0", got)
	}

	// 老化阈值：仅一个快 token 在慢队列非空时也不能越过已老化慢 token。
	sched2, clock2 := wpPF08Scheduler(1, false)
	slow2 := &Client{ID: 20}
	wpPF08MarkSlow(sched2, slow2)
	if !sched2.submit(writerPoolToken{client: slow2, epoch: 1}) {
		t.Fatal("submit slow2 rejected")
	}
	fast2 := &Client{ID: 21}
	if !sched2.submit(writerPoolToken{client: fast2, epoch: 1}) {
		t.Fatal("submit fast2 rejected")
	}
	clock2.advance(writerPoolSlowAgingLimit)
	tok, ok = wpPF08Pop(t, sched2)
	if !ok || tok.client != slow2 {
		t.Fatalf("aging pop = (%+v,%v), want slow2", tok, ok)
	}
	if got := sched2.slowAgingServes.Load(); got != 1 {
		t.Fatalf("aging slowAgingServes = %d, want 1", got)
	}
	tok, ok = wpPF08Pop(t, sched2)
	if !ok || tok.client != fast2 {
		t.Fatalf("post-aging fast pop = (%+v,%v), want fast2", tok, ok)
	}

	// 仅慢队列非空时直接服务且不计 aging 强制次数。
	slow3 := &Client{ID: 30}
	wpPF08MarkSlow(sched2, slow3)
	clock2.advance(writerPoolSlowAgingLimit)
	if !sched2.submit(writerPoolToken{client: slow3, epoch: 1}) {
		t.Fatal("submit slow3 rejected")
	}
	tok, ok = wpPF08Pop(t, sched2)
	if !ok || tok.client != slow3 {
		t.Fatalf("slow-only pop = (%+v,%v), want slow3", tok, ok)
	}
	if got := sched2.slowAgingServes.Load(); got != 1 {
		t.Fatalf("slow-only aging count = %d, want 1", got)
	}
	_ = clock
}

func TestWriterPoolPF08DemotionStaleLegacyAndGuards(t *testing.T) {
	sched, clock := wpPF08Scheduler(1, false)
	cSlow := &Client{ID: 1}
	fast := &Client{ID: 2}
	if !sched.submit(writerPoolToken{client: cSlow, epoch: 1}) {
		t.Fatal("submit cSlow fast rejected")
	}
	if !sched.submit(writerPoolToken{client: fast, epoch: 1}) {
		t.Fatal("submit fast rejected")
	}
	// 已排队快 token 在客户端被观测为慢后，pop 时降级到慢队列，不再优先派发。
	sched.markClientSlow(cSlow)
	tok, ok := wpPF08Pop(t, sched)
	if !ok || tok.client != fast {
		t.Fatalf("demote priority pop = (%+v,%v), want fast", tok, ok)
	}
	tok, ok = wpPF08Pop(t, sched)
	if !ok || tok.client != cSlow {
		t.Fatalf("demoted pop = (%+v,%v), want cSlow", tok, ok)
	}
	sh := &sched.shards[0]
	if slow, ok := sched.peekQueueHeadLocked(sh, false); ok || slow.client != nil {
		t.Fatalf("expected empty fast queue after demotion drain: %+v,%v", slow, ok)
	}

	// 慢队列陈旧 epoch 清理。
	slowStale := &Client{ID: 3}
	wpPF08MarkSlow(sched, slowStale)
	if !sched.submit(writerPoolToken{client: slowStale, epoch: 1}) {
		t.Fatal("submit slow epoch1 rejected")
	}
	clock.advance(time.Millisecond)
	if !sched.submit(writerPoolToken{client: slowStale, epoch: 2}) {
		t.Fatal("submit slow epoch2 rejected")
	}
	tok, ok = wpPF08Pop(t, sched)
	if !ok || tok.client != slowStale || tok.epoch != 2 {
		t.Fatalf("stale slow pop = (%+v,%v), want epoch2", tok, ok)
	}
	if sched.staleTokens.Load() == 0 {
		t.Fatal("stale slow token was not counted")
	}

	// legacy 回退：FIFO 顺序且不启用慢分类/慢队列。
	legacy, _ := wpPF08Scheduler(1, true)
	l1 := &Client{ID: 11}
	l2 := &Client{ID: 12}
	if !legacy.submit(writerPoolToken{client: l1, epoch: 1}) ||
		!legacy.submit(writerPoolToken{client: l2, epoch: 1}) {
		t.Fatal("legacy submit rejected")
	}
	wpPF08MarkSlow(legacy, l1)
	if legacy.slowMarked.Load() != 0 {
		t.Fatalf("legacy slowMarked = %d, want 0", legacy.slowMarked.Load())
	}
	tok, ok = wpPF08Pop(t, legacy)
	if !ok || tok.client != l1 {
		t.Fatalf("legacy first pop = (%+v,%v), want l1", tok, ok)
	}
	tok, ok = wpPF08Pop(t, legacy)
	if !ok || tok.client != l2 {
		t.Fatalf("legacy second pop = (%+v,%v), want l2", tok, ok)
	}
	// legacy 慢 token 也由旧路径弹出，不走驱逐。
	lc := &Client{ID: 13}
	legacy.shards[0].mu.Lock()
	legacy.shards[0].queued[lc] = 1
	legacy.shards[0].slow = append(legacy.shards[0].slow, writerPoolToken{client: lc, epoch: 1})
	legacy.shards[0].slowCount++
	legacy.shards[0].state.Add(writerPoolShardReadyInc | writerPoolShardPendingInc)
	legacy.shards[0].mu.Unlock()
	if tok, ok := legacy.tryPopShards(0); !ok || tok.client != lc {
		t.Fatalf("legacy slow fallback pop = (%+v,%v), want lc", tok, ok)
	}

	// 无 active 关联的慢写记录不应 panic/错误归类。
	sched.markActiveWriterSlow()
	sched.trackActiveWriter(0, cSlow)
	sched.clearActiveWriter(0)
	sched.trackActiveWriter(currentGoroutineID(), nil)
	sched.clearActiveWriter(currentGoroutineID())
	if sched.slowMarked.Load() < 1 {
		t.Fatal("expected slow mark preserved")
	}
}

func TestWriterPoolPF08SlowEvictionAgingAndGuards(t *testing.T) {
	sched, clock := wpPF08Scheduler(1, false)
	evicted := &Client{ID: 1}
	evicted.writerDone = make(chan struct{})
	evicted.writerPoolState.Store(int32(writerPoolScheduled))
	wpPF08MarkSlow(sched, evicted)
	if !sched.submit(writerPoolToken{client: evicted, epoch: 1}) {
		t.Fatal("submit slow rejected")
	}
	clock.advance(writerPoolSlowEvictAfter)
	if _, ok := sched.tryPopShards(0); ok {
		t.Fatal("expired slow token should be evicted, not served")
	}
	if writerPoolState(evicted.writerPoolState.Load()) != writerPoolTerminal {
		t.Fatalf("evicted state = %d, want terminal", evicted.writerPoolState.Load())
	}
	select {
	case <-evicted.writerDone:
	default:
		t.Fatal("evicted client writerDone not signaled")
	}
	if got := sched.slowEvictions.Load(); got != 1 {
		t.Fatalf("slowEvictions = %d, want 1", got)
	}
	if got := sched.snapshot().slowQueued; got != 0 {
		t.Fatalf("slowQueued after eviction = %d, want 0", got)
	}
	if got := sched.pendingCount(); got != 0 {
		t.Fatalf("pendingCount after eviction = %d, want 0", got)
	}

	// 驱逐后仍有剩余 token 时 tryPopShards 补唤醒并继续返回可服务 token。
	sched2, clock2 := wpPF08Scheduler(1, false)
	slow := &Client{ID: 2}
	slow.writerDone = make(chan struct{})
	slow.writerPoolState.Store(int32(writerPoolScheduled))
	wpPF08MarkSlow(sched2, slow)
	if !sched2.submit(writerPoolToken{client: slow, epoch: 1}) {
		t.Fatal("submit slow2 rejected")
	}
	fast := &Client{ID: 3}
	if !sched2.submit(writerPoolToken{client: fast, epoch: 1}) {
		t.Fatal("submit fast2 rejected")
	}
	clock2.advance(writerPoolSlowEvictAfter)
	tok, ok := sched2.tryPopShards(0)
	if !ok || tok.client != fast {
		t.Fatalf("post-eviction fast pop = (%+v,%v), want fast", tok, ok)
	}
	if writerPoolState(slow.writerPoolState.Load()) != writerPoolTerminal {
		t.Fatal("slow token not evicted when fast token remains")
	}

	// 关闭中客户端不驱逐，保持既有 drainDeadline 排空语义。
	sched3, clock3 := wpPF08Scheduler(1, false)
	closing := &Client{ID: 4}
	closing.closedCh = make(chan struct{})
	close(closing.closedCh)
	wpPF08MarkSlow(sched3, closing)
	if !sched3.submit(writerPoolToken{client: closing, epoch: 1}) {
		t.Fatal("submit closing slow rejected")
	}
	clock3.advance(writerPoolSlowEvictAfter)
	tok, ok = sched3.tryPopShards(0)
	if !ok || tok.client != closing || tok.evicted {
		t.Fatalf("closing slow pop = (%+v,%v), want served non-evicted", tok, ok)
	}
	if got := sched3.slowEvictions.Load(); got != 0 {
		t.Fatalf("closing slow evictions = %d, want 0", got)
	}

	// stopping 后不驱逐，继续排空已有慢 token。
	sched4, clock4 := wpPF08Scheduler(1, false)
	stopSlow := &Client{ID: 5}
	wpPF08MarkSlow(sched4, stopSlow)
	if !sched4.submit(writerPoolToken{client: stopSlow, epoch: 1}) {
		t.Fatal("submit stopping slow rejected")
	}
	clock4.advance(writerPoolSlowEvictAfter)
	sched4.stopping.Store(true)
	tok, ok = sched4.tryPopShards(0)
	if !ok || tok.client != stopSlow || tok.evicted {
		t.Fatalf("stopping slow pop = (%+v,%v), want drained non-evicted", tok, ok)
	}

	// asyncCloseStarted/connForceClosed 分支同样跳过驱逐。
	for _, mode := range []string{"async", "force"} {
		s5, c5 := wpPF08Scheduler(1, false)
		cc := &Client{ID: 6}
		if mode == "async" {
			cc.asyncCloseStarted.Store(true)
		} else {
			cc.connForceClosed.Store(true)
		}
		wpPF08MarkSlow(s5, cc)
		if !s5.submit(writerPoolToken{client: cc, epoch: 1}) {
			t.Fatalf("submit %s slow rejected", mode)
		}
		c5.advance(writerPoolSlowEvictAfter)
		if tok, ok := s5.tryPopShards(0); !ok || tok.client != cc || tok.evicted {
			t.Fatalf("%s slow pop = (%+v,%v), want non-evicted", mode, tok, ok)
		}
	}
}

func TestWriterPoolPF08SlowQueueFullEvictsIncoming(t *testing.T) {
	sched, clock := wpPF08Scheduler(1, false)
	clients := make([]*Client, 0, writerPoolSlowQueueCapacity+2)
	for i := 0; i < writerPoolSlowQueueCapacity; i++ {
		c := &Client{ID: int64(100 + i)}
		c.writerDone = make(chan struct{})
		c.writerPoolState.Store(int32(writerPoolScheduled))
		wpPF08MarkSlow(sched, c)
		if !sched.submit(writerPoolToken{client: c, epoch: 1}) {
			t.Fatalf("submit slow %d rejected", i)
		}
		clients = append(clients, c)
	}
	sh := &sched.shards[0]
	if sh.slowCount != writerPoolSlowQueueCapacity {
		t.Fatalf("slowCount at cap = %d, want %d", sh.slowCount, writerPoolSlowQueueCapacity)
	}
	overflow := &Client{ID: 999}
	overflow.writerDone = make(chan struct{})
	overflow.writerPoolState.Store(int32(writerPoolScheduled))
	wpPF08MarkSlow(sched, overflow)
	if !sched.submit(writerPoolToken{client: overflow, epoch: 1}) {
		t.Fatal("slow queue-full submit should return true after eviction")
	}
	if writerPoolState(overflow.writerPoolState.Load()) != writerPoolTerminal {
		t.Fatal("overflow slow client not terminal")
	}
	select {
	case <-overflow.writerDone:
	default:
		t.Fatal("overflow slow writerDone not signaled")
	}
	if got := sched.slowEvictions.Load(); got != 1 {
		t.Fatalf("queue-full slowEvictions = %d, want 1", got)
	}
	if sh.slowCount != writerPoolSlowQueueCapacity {
		t.Fatalf("slowCount after full rejection = %d, want %d", sh.slowCount, writerPoolSlowQueueCapacity)
	}
	// 快客户端仍可立即排在快队列且优先于满慢队列。
	fast := &Client{ID: 1001}
	if !sched.submit(writerPoolToken{client: fast, epoch: 1}) {
		t.Fatal("fast submit rejected while slow queue full")
	}
	tok, ok := wpPF08Pop(t, sched)
	if !ok || tok.client != fast {
		t.Fatalf("fast pop with full slow queue = (%+v,%v), want fast", tok, ok)
	}
	// CAS 失败的驱逐收敛路径不 panic/不外泄计数。
	bad := &Client{ID: 1002}
	wpPF08MarkSlow(sched, bad)
	bad.writerPoolState.Store(int32(writerPoolIdle))
	sched.finishEvictedClient(bad)
	if writerPoolState(bad.writerPoolState.Load()) != writerPoolIdle {
		t.Fatal("idle client state should not be CAS-overwritten by eviction")
	}
	_ = clock
	_ = clients
}

func TestWriterPoolPF08EdgeCoverage(t *testing.T) {
	// nowNano nil scheduler 回退 time.Now。
	if (*writerPoolScheduler)(nil).nowNano() <= 0 {
		t.Fatal("nil scheduler nowNano should fall back to time.Now")
	}

	// isSlowClientLocked nil/空集合分支。
	sched := newWriterPoolScheduler(1, writerPoolDefaultBatchSize, 0)
	if sched.isSlowClientLocked(nil, &Client{}) ||
		sched.isSlowClientLocked(&writerPoolShard{}, &Client{}) ||
		sched.isSlowClientLocked(&sched.shards[0], nil) ||
		sched.isSlowClientLocked(&writerPoolShard{slowClients: map[*Client]struct{}{}}, &Client{}) {
		t.Fatal("isSlowClientLocked nil/empty branches should be false")
	}

	// popQueueLocked 慢队列陈旧 token 清理分支。
	sh := &sched.shards[0]
	cStale := &Client{ID: 501}
	sh.slow = []writerPoolToken{{client: cStale, epoch: 1}}
	sh.slowCount = 1
	sched.slowQueued.Store(1)
	if tok, ok := sched.popQueueLocked(sh, true); ok || tok.client != nil {
		t.Fatalf("stale slow popQueue = (%+v,%v), want false", tok, ok)
	}
	if sh.slowCount != 0 || sched.slowQueued.Load() != 0 {
		t.Fatalf("slow counters after stale pop = count:%d queued:%d", sh.slowCount, sched.slowQueued.Load())
	}
	if sched.staleTokens.Load() == 0 {
		t.Fatal("stale slow token not counted")
	}

	// popQueueLocked/peekQueueHeadLocked 头部已到尾部时的 trailing reset 分支。
	sh.slow = make([]writerPoolToken, 1)
	sh.slowHead = 1
	if _, ok := sched.popQueueLocked(sh, true); ok || sh.slowHead != 0 || len(sh.slow) != 0 {
		t.Fatalf("popQueue trailing reset failed: ok=%v head=%d len=%d", ok, sh.slowHead, len(sh.slow))
	}
	sh.ready = make([]writerPoolToken, 1)
	sh.head = 1
	if _, ok := sched.peekQueueHeadLocked(sh, false); ok || sh.head != 0 || len(sh.ready) != 0 {
		t.Fatalf("peek trailing reset failed: ok=%v head=%d len=%d", ok, sh.head, len(sh.ready))
	}

	// 降级迁移时 token.enqueued<=0 补当前调度时钟。
	cDemote := &Client{ID: 502}
	sh.ready = []writerPoolToken{{client: cDemote, epoch: 1}}
	sh.queued = map[*Client]uint64{cDemote: 1}
	sh.state.Store(writerPoolShardReadyInc | writerPoolShardPendingInc)
	sched.markClientSlow(cDemote)
	if _, ok := sched.peekQueueHeadLocked(sh, false); ok {
		t.Fatal("demoted fast queue should be empty")
	}
	if len(sh.slow) != 1 || sh.slow[0].enqueued <= 0 || sh.slowCount != 1 {
		t.Fatalf("demote enqueued fill failed: %+v count=%d", sh.slow, sh.slowCount)
	}

	// legacy 空队列 pop 返回 false。
	legacy, _ := wpPF08Scheduler(1, true)
	legacy.shards[0].mu.Lock()
	if _, ok := legacy.popShardLocked(&legacy.shards[0]); ok {
		legacy.shards[0].mu.Unlock()
		t.Fatal("legacy empty pop should fail")
	}
	legacy.shards[0].mu.Unlock()

	// activeClients nil 懒初始化及清理。
	bare := &writerPoolScheduler{}
	bare.trackActiveWriter(1, &Client{ID: 503})
	bare.activeMu.Lock()
	if bare.activeClients[1] == nil {
		bare.activeMu.Unlock()
		t.Fatal("trackActiveWriter did not initialize map")
	}
	bare.activeMu.Unlock()
	bare.clearActiveWriter(1)

	// markClientSlow 早退与 slowClients nil 懒初始化。
	(*writerPoolScheduler)(nil).markClientSlow(nil)
	legacy.markClientSlow(&Client{ID: 504})
	sched.markClientSlow(nil)
	bareSlow := &writerPoolScheduler{shards: make([]writerPoolShard, 1)}
	bc := &Client{ID: 505}
	bareSlow.markClientSlow(bc)
	bareSlow.markClientSlow(bc)
	if len(bareSlow.shards[0].slowClients) != 1 || bareSlow.slowMarked.Load() != 1 {
		t.Fatalf("bare markClientSlow failed: len=%d marked=%d",
			len(bareSlow.shards[0].slowClients), bareSlow.slowMarked.Load())
	}

	// forgetSlowClient / forgetSlowClientIfTerminal / finishEvictedClient 早退分支。
	(*writerPoolScheduler)(nil).forgetSlowClient(nil)
	(*writerPoolScheduler)(nil).forgetSlowClientIfTerminal(nil)
	sched.forgetSlowClient(nil)
	sched.forgetSlowClientIfTerminal(nil)
	(&writerPoolScheduler{}).forgetSlowClient(&Client{})
	(&writerPoolScheduler{}).forgetSlowClientIfTerminal(&Client{})
	(*writerPoolScheduler)(nil).finishEvictedClient(nil)
	sched.finishEvictedClient(nil)
}

func TestWriterPoolPF08RealSlowFastPriorityAndEviction(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 1
	srv.config.WriterPoolOverflowWorkers = 0
	srv.config.MaxTotalQueuedBytes = 1 << 20
	pool := srv.ensureWriterPool(1, 1, 0)
	if pool == nil {
		t.Fatal("ensureWriterPool returned nil")
	}
	clock := &wpPF08Clock{}
	clock.nanos.Store(time.Unix(2000, 0).UnixNano())
	pool.nowFunc = clock.now

	// 阻塞唯一基础 worker，保证后续慢/快 token 在队列中可确定排序。
	gate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseGate := wpLifecycleRelease(gate.release)
	t.Cleanup(releaseGate)
	blocker, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
	if err := blocker.enqueue(websocket.BinaryMessage, []byte("blocker"), false); err != nil {
		t.Fatalf("enqueue blocker failed: %v", err)
	}
	select {
	case <-gate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocker did not occupy base worker")
	}

	log := &wpOrderLog{}
	slowConn := &wpOrderedConn{benchWriteSinkConn: newBenchWriteSinkConn(), tag: "S", log: log}
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 2, slowConn)
	pool.markClientSlow(slow)
	for i := 0; i < 3; i++ {
		if err := slow.enqueue(websocket.BinaryMessage, []byte(fmt.Sprintf("slow-%d", i)), false); err != nil {
			t.Fatalf("enqueue slow %d failed: %v", i, err)
		}
	}
	fastConn := &wpOrderedConn{benchWriteSinkConn: newBenchWriteSinkConn(), tag: "F", log: log}
	fast, _ := writerPoolNewClientWithNetConn(t, srv, 3, fastConn)
	if err := fast.enqueue(websocket.BinaryMessage, []byte("fast"), false); err != nil {
		t.Fatalf("enqueue fast failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return pool.slowQueued.Load() == 1 && pool.pendingCount() == 2
	}, "slow/fast tokens were not both queued")
	// 释放 blocker：快 token 必须先于慢队列被服务。
	releaseGate()
	waitForCondition(t, 3*time.Second, func() bool {
		return fastConn.writes.Load() == 1 && slowConn.writes.Load() == 3 &&
			pool.pendingCount() == 0
	}, "slow/fast queue did not drain")
	events := log.snapshot()
	if len(events) != 4 || events[0] != "F" || events[1] != "S" || events[2] != "S" || events[3] != "S" {
		t.Fatalf("priority order events = %v, want [F S S S]", events)
	}
	if got := pool.slowMarked.Load(); got < 1 {
		t.Fatalf("slowMarked = %d, want >=1", got)
	}

	// 关闭排空客户端预算归零；再验证真实异步驱逐会释放队列预算并收敛无泄漏。
	if err := fast.Close(); err != nil {
		t.Fatalf("fast Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, fast, 2*time.Second)
	if used := fast.localBudget.Used(); used != 0 {
		t.Fatalf("fast budget leaked: %d", used)
	}

	// 阻塞唯一 worker，入队慢客户端 token，推进时钟超过驱逐阈值后释放 worker 触发驱逐。
	gate2 := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	releaseGate2 := wpLifecycleRelease(gate2.release)
	t.Cleanup(releaseGate2)
	blocker2, _ := writerPoolNewClientWithNetConn(t, srv, 4, gate2)
	if err := blocker2.enqueue(websocket.BinaryMessage, []byte("blocker2"), false); err != nil {
		t.Fatalf("enqueue blocker2 failed: %v", err)
	}
	select {
	case <-gate2.started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocker2 did not occupy base worker")
	}
	victimConn := &wpOrderedConn{benchWriteSinkConn: newBenchWriteSinkConn(), tag: "V", log: log}
	victim, _ := writerPoolNewClientWithNetConn(t, srv, 5, victimConn)
	if !srv.clients.Insert(victim.ID, victim) {
		t.Fatal("register victim failed")
	}
	pool.markClientSlow(victim)
	pendingBytes := []byte("evict-pending-payload")
	if err := victim.enqueue(websocket.BinaryMessage, pendingBytes, false); err != nil {
		t.Fatalf("enqueue victim failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return pool.slowQueued.Load() == 1
	}, "victim slow token not queued")
	clock.advance(writerPoolSlowEvictAfter)
	releaseGate2()
	waitForCondition(t, 3*time.Second, func() bool {
		return writerPoolState(victim.writerPoolState.Load()) == writerPoolTerminal &&
			victimConn.writes.Load() == 0
	}, "victim slow token was not evicted")
	writerPoolWaitWriterDone(t, victim, 2*time.Second)
	waitForCondition(t, 3*time.Second, func() bool {
		return victim.localBudget.Used() == 0 && victim.sendCh.Len() == 0 && victim.sendCh.Closed()
	}, "victim eviction did not release queued budget")
	_ = victim.Close()
	if got := pool.slowEvictions.Load(); got < 1 {
		t.Fatalf("real slowEvictions = %d, want >=1", got)
	}

	for _, c := range []*Client{blocker, blocker2, slow} {
		if err := c.Close(); err != nil {
			t.Fatalf("Close client %d failed: %v", c.ID, err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
		if used := c.localBudget.Used(); used != 0 {
			t.Fatalf("client %d local budget leaked: %d", c.ID, used)
		}
	}
	if used := srv.GlobalQueuedBytes(); used != 0 {
		t.Fatalf("global queued bytes leaked: %d", used)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(stopCtx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	if !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("pool not stopped cleanly: stopped=%v overflow=%d",
			pool.isStopped(), pool.overflowWorkers.Load())
	}
	st := srv.Stats()
	if st.WriterPoolBusyWorkers != 0 || st.WriterPoolPendingClients != 0 ||
		st.WriterPoolActiveClients != 0 || st.WriterPoolOverflowWorkers != 0 ||
		st.GlobalQueuedBytes != 0 {
		t.Fatalf("post-stop stats not quiescent: %+v", st)
	}
}
