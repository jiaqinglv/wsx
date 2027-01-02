package ws

// 本文件实现心跳扫描与 opt-in 分桶时间轮索引：单调时间投影、配置派生、
// legacy/shadow/index 扫描、健康检查、回退校准与延迟重排。纯配置与数学辅助委托 internal/heartbeat。

import (
	"container/heap"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	internalheartbeat "github.com/jiaqinglv/wsx/internal/heartbeat"
	internalregistry "github.com/jiaqinglv/wsx/internal/registry"
)

// ---------------------------------------------------------------------------
// 时间基准与单调投影
// ---------------------------------------------------------------------------

// clientHeartbeatClock 返回客户端绑定的实例 clock；未绑定时回退到 WSServer 的 clock 或真实时钟。
func (c *Client) clientHeartbeatClock() clock.Clock {
	if c != nil {
		if c.hbClock != nil {
			return c.hbClock
		}
		if c.WSServer != nil {
			return c.WSServer.serverClock()
		}
	}
	return clock.Real{}
}

// clientHeartbeatNow 返回与服务器实例一致的当前时间。
func (c *Client) clientHeartbeatNow() time.Time {
	return c.clientHeartbeatClock().Now()
}

// monoProjectionEnabled 表示客户端具备可用于索引判定的单调相对投影。
func (c *Client) monoProjectionEnabled() bool {
	return c != nil && c.monoProjection.Load()
}

// monoRel 返回 t 相对固定 monoOrigin 的单调相对偏移。
func (c *Client) monoRel(t time.Time) int64 {
	if c == nil {
		return 0
	}
	return t.Sub(c.hbOrigin).Nanoseconds()
}

// recordActivity 使用实例 clock 记录最近活动时间（兼容字段 + 单调投影）。
func (c *Client) recordActivity() {
	if c == nil {
		return
	}
	now := c.clientHeartbeatNow()
	c.recordActivityAt(now)
}

// 写入最近活动时间（兼容纳秒字段 + 启用时的单调相对投影）。
func (c *Client) recordActivityAt(now time.Time) {
	mono := c.monoProjectionEnabled()
	rel := int64(0)
	if mono {
		rel = c.monoRel(now)
	}
	c.connState.UpdateLastSeen(now, rel, mono)
}

// serverClock 返回服务器实例 clock，nil 使用真实时钟。
func (s *Server) serverClock() clock.Clock {
	if s != nil {
		s.heartbeatStateMu.Lock()
		c := s.serverHooks.clock
		s.heartbeatStateMu.Unlock()
		if c != nil {
			return c
		}
	}
	return clock.Real{}
}

// heartbeatNowInfo 是单次扫描统一捕获的时间快照。
type heartbeatNowInfo struct {
	wall   time.Time
	rel    int64
	origin time.Time
}

// heartbeatNow 捕获当前时间与相对固定 monoOrigin 的单调偏移。
func (s *Server) resolveHeartbeatClockLocked() clock.Clock {
	clk := s.serverHooks.clock
	if clk == nil {
		clk = clock.Real{}
		s.serverHooks.clock = clk
	}
	if s.heartbeatClockBound == nil {
		s.heartbeatClockBound = clk
	} else if !sameClockInstance(s.heartbeatClockBound, clk) {
		if !s.lastObservedSet {
			s.monoOriginSet = false
		}
		s.heartbeatClockBound = clk
	}
	return clk
}

// 安全比较两个 clock 实例（实现 panic 时按相等处理，避免测试注入异常扩散）。
func sameClockInstance(a, b clock.Clock) (equal bool) {
	defer func() {
		if recover() != nil {
			equal = true
		}
	}()
	return a == b
}

// 在 heartbeatStateMu 下捕获统一 now 与相对固定 monoOrigin 的单调偏移。
func (s *Server) heartbeatNow() heartbeatNowInfo {
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	clk := s.resolveHeartbeatClockLocked()
	now := clk.Now()
	if !s.monoOriginSet {
		s.monoOrigin = now
		s.monoOriginSet = true
	}
	return heartbeatNowInfo{wall: now, rel: now.Sub(s.monoOrigin).Nanoseconds(), origin: s.monoOrigin}
}

// heartbeatAttachInfo 在创建客户端时绑定同一 clock 与固定 monoOrigin。
func (s *Server) heartbeatAttachInfo() (clock.Clock, time.Time, time.Time) {
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	clk := s.resolveHeartbeatClockLocked()
	now := clk.Now()
	if !s.monoOriginSet {
		s.monoOrigin = now
		s.monoOriginSet = true
	}
	return clk, s.monoOrigin, now
}

// ---------------------------------------------------------------------------
// 心跳运行时配置派生与指纹
// ---------------------------------------------------------------------------

const (
	defaultHeartbeatShards    = internalheartbeat.DefaultShards
	minHeartbeatBucketWidth   = internalheartbeat.MinBucketWidth
	minHeartbeatCalibInterval = internalheartbeat.MinCalibInterval
)

// heartbeatFingerprint 是心跳配置指纹的包内别名。
type heartbeatFingerprint = internalheartbeat.Fingerprint

// heartbeatRuntimeConfig 是归一化后的心跳运行配置快照。
type heartbeatRuntimeConfig struct {
	mode        string
	fp          heartbeatFingerprint
	validShards bool
}

// 校验心跳索引分片数是否为 1..256 的 2 的幂。
func heartbeatShardsValid(n int) bool { return internalheartbeat.ShardsValid(n) }

// 返回两个 int64 的较小值。
func minInt64(a, b int64) int64 { return internalheartbeat.MinInt64(a, b) }

// 返回两个 int64 的较大值。
func maxInt64(a, b int64) int64 { return internalheartbeat.MaxInt64(a, b) }

// 从 WSConfig 派生心跳运行时配置与指纹；配置指纹变化据此触发索引重建/重载。
func deriveHeartbeatConfig(cfg *WSConfig) heartbeatRuntimeConfig {
	var rawSleep, rawHB, rawAuth, rawShards int
	if cfg != nil {
		rawSleep = cfg.HeartbeatSleepTime
		rawHB = cfg.HeartbeatTimeSeconds
		rawAuth = cfg.AuthTimeoutSeconds
		rawShards = cfg.HeartbeatScanShards
	}
	fp, validShards := internalheartbeat.Derive(rawSleep, rawHB, rawAuth, rawShards)
	mode := "legacy"
	if cfg != nil {
		mode = internalheartbeat.NormalizeMode(cfg.HeartbeatScanMode)
	}
	return heartbeatRuntimeConfig{mode: mode, fp: fp, validShards: validShards}
}

// 返回心跳/认证两类超时中的较大值。
func (c heartbeatRuntimeConfig) maxTimeoutDuration() time.Duration {
	return time.Duration(c.fp.MaxTimeoutNs)
}

// 返回有效心跳超时。
func (c heartbeatRuntimeConfig) heartbeatTimeoutDuration() time.Duration {
	return time.Duration(c.fp.HeartbeatTimeout)
}

// 返回有效认证超时。
func (c heartbeatRuntimeConfig) authTimeoutDuration() time.Duration {
	return time.Duration(c.fp.AuthTimeout)
}

// ---------------------------------------------------------------------------
// 共享精确心跳谓词
// ---------------------------------------------------------------------------

// heartbeatEvalResult 是单个客户端心跳评估结果。
type heartbeatEvalResult struct {
	status      ClientStatus
	isAuth      bool
	mono        bool
	deadlineRel int64
	due         bool
	cleanup     bool
	skip        bool
	invalid     bool
	authEpoch   uint64
	token       uint64
}

// heartbeatEvaluate 是 legacy/shadow/index/SetAuth 共用的纯谓词。
// readOnly 仅用于计算; 所有状态的读取在同一 now 下完成。
func (s *Server) heartbeatEvaluate(c *Client, nowWall time.Time, nowRel int64, cfg heartbeatRuntimeConfig) heartbeatEvalResult {
	res := heartbeatEvalResult{status: CLOSED}
	if c == nil || c.rwMutex == nil {
		res.cleanup = true
		return res
	}
	c.rwMutex.RLock()
	status := clientStatusFromConn(c.connState.Status())
	isAuth := c.connState.IsAuth()
	connectTime := c.identityFields().ConnectTime
	c.rwMutex.RUnlock()
	res.status = status
	res.isAuth = isAuth
	res.authEpoch = c.connState.AuthEpoch()
	res.token = c.connState.RegistrationToken()
	if status == CLOSED {
		res.cleanup = true
		return res
	}
	if status == CLOSEING {
		res.skip = true
		return res
	}

	mono := res.token != 0 && c.monoProjectionEnabled()
	res.mono = mono
	var deadlineRel int64
	if mono {
		if !isAuth {
			if rel, ok := c.connState.AuthDeadlineMonoRel(); ok {
				deadlineRel = rel
			} else {
				connectRel := c.connState.ConnectMonoRel()
				var ok bool
				deadlineRel, ok = safeAddInt64(connectRel, cfg.fp.AuthTimeout)
				if !ok {
					res.invalid = true
					return res
				}
			}
		} else {
			if status != CONNECTED {
				res.deadlineRel = math.MaxInt64
				return res
			}
			lastSeenRel := c.connState.LastSeenMonoRel()
			var ok bool
			deadlineRel, ok = safeAddInt64(lastSeenRel, cfg.fp.HeartbeatTimeout)
			if !ok {
				res.invalid = true
				return res
			}
		}
		res.deadlineRel = deadlineRel
		res.due = nowRel > deadlineRel
		return res
	}

	// legacy 兼容通道：公开字段 + 同一扫描捕获的 clock 墙钟。
	if !isAuth {
		res.due = cfg.authTimeoutDuration() < nowWall.Sub(connectTime)
		return res
	}
	if status != CONNECTED {
		res.deadlineRel = math.MaxInt64
		return res
	}
	source := connectTime
	if nano := c.connState.LastSeenUnixNano(); nano > 0 {
		source = time.Unix(0, nano)
	} else if hb := c.connState.HeartbeatTime(); !hb.IsZero() {
		source = hb
	}
	res.due = cfg.heartbeatTimeoutDuration() < nowWall.Sub(source)
	return res
}

// heartbeatDeadlineRel 返回共享谓词下的相对截止时间（兼容通道用相对时间近似墙钟比较）。
// 供包内调用与测试使用；扫描内部使用同一 now 的 heartbeatEvaluate。
func (s *Server) heartbeatDeadlineRel(c *Client, nowRel int64) int64 {
	cfg := deriveHeartbeatConfig(s.configSnapshot())
	nowInfo := s.heartbeatNow()
	nowWall := nowInfo.origin.Add(time.Duration(nowRel))
	if c != nil && c.monoProjectionEnabled() && c.connState.RegistrationToken() != 0 {
		res := s.heartbeatEvaluate(c, nowWall, nowRel, cfg)
		return res.deadlineRel
	}
	if c == nil || c.rwMutex == nil {
		return math.MaxInt64
	}
	c.rwMutex.RLock()
	status := clientStatusFromConn(c.connState.Status())
	isAuth := c.connState.IsAuth()
	connectTime := c.identityFields().ConnectTime
	c.rwMutex.RUnlock()
	if status == CLOSED || status == CLOSEING {
		return math.MaxInt64
	}
	if !isAuth {
		return (connectTime.Sub(nowInfo.origin) + cfg.authTimeoutDuration()).Nanoseconds()
	}
	if status != CONNECTED {
		return math.MaxInt64
	}
	var source time.Time
	if nano := c.connState.LastSeenUnixNano(); nano > 0 {
		source = time.Unix(0, nano)
	} else if hb := c.connState.HeartbeatTime(); !hb.IsZero() {
		source = hb
	} else {
		source = connectTime
	}
	return (source.Sub(nowInfo.origin) + cfg.heartbeatTimeoutDuration()).Nanoseconds()
}

// 安全 int64 加法，溢出返回 (0,false)。
func safeAddInt64(a, b int64) (int64, bool) { return internalheartbeat.SafeAddInt64(a, b) }

// ---------------------------------------------------------------------------
// 分桶时间轮索引结构
// ---------------------------------------------------------------------------

// heartbeatEntryKind 标识心跳索引条目处于兼容表还是分桶索引。
type heartbeatEntryKind uint8

const (
	_ heartbeatEntryKind = iota
	heartbeatEntryHeartbeat
	heartbeatEntryAuth
)

// heartbeatEntry 是心跳索引中的单个客户端条目。
type heartbeatEntry struct {
	id          int64
	token       uint64
	kind        heartbeatEntryKind
	authEpoch   uint64
	deadlineRel int64
	bucketKey   int64
	bucket      *heartbeatBucket
	prev        *heartbeatEntry
	next        *heartbeatEntry
}

// heartbeatBucket 是时间轮索引的到期分桶链表。
type heartbeatBucket struct {
	key       int64
	head      *heartbeatEntry
	tail      *heartbeatEntry
	count     int
	heapIndex int
}

// heartbeatBucketHeap 是按到期时间排序的分桶最小堆。
type heartbeatBucketHeap []*heartbeatBucket

// 返回桶堆元素数量（实现 heap.Interface）。
func (h heartbeatBucketHeap) Len() int { return len(h) }

// 按桶 key 升序比较桶堆元素。
func (h heartbeatBucketHeap) Less(i, j int) bool { return h[i].key < h[j].key }

// 交换桶堆元素并维护 heapIndex。
func (h heartbeatBucketHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

// 向桶堆添加一个桶并记录其堆索引。
func (h *heartbeatBucketHeap) Push(x any) {
	b := x.(*heartbeatBucket)
	b.heapIndex = len(*h)
	*h = append(*h, b)
}

// 弹出桶堆末尾桶并清理索引。
func (h *heartbeatBucketHeap) Pop() any {
	old := *h
	n := len(old)
	b := old[n-1]
	old[n-1] = nil
	b.heapIndex = -1
	*h = old[:n-1]
	return b
}

// heartbeatShard 是心跳索引的单个分片。
type heartbeatShard struct {
	mu       sync.Mutex
	entries  map[int64]*heartbeatEntry
	buckets  map[int64]*heartbeatBucket
	heap     heartbeatBucketHeap
	tracked  int64
	bucketsN int64
}

// heartbeatIndex 是由分片锁保护的时间轮心跳索引。
type heartbeatIndex struct {
	shards     []*heartbeatShard
	shardCount int
	cfg        heartbeatRuntimeConfig
	epoch      uint64
	tracked    atomic.Int64
	buckets    atomic.Int64
}

// heartbeatCompatEntry 是 legacy/兼容心跳表中的条目。
type heartbeatCompatEntry struct {
	client *Client
	token  uint64
}

// heartbeatPublishedState 是索引与兼容集合成对原子发布的不可变快照。
// generation 每次发布递增，epoch 记录对应索引代次；读者同一时刻只能看到同一代快照。
type heartbeatPublishedState struct {
	idx        *heartbeatIndex
	compat     map[int64]heartbeatCompatEntry
	generation uint64
	epoch      uint64
}

// storeHeartbeatPublishedLocked 在 heartbeatCompatMu 写锁下发布新的索引/兼容集合快照。
func (s *Server) storeHeartbeatPublishedLocked(idx *heartbeatIndex, compat map[int64]heartbeatCompatEntry) *heartbeatPublishedState {
	gen := uint64(1)
	if prev := s.heartbeatPublished.Load(); prev != nil {
		gen = prev.generation + 1
	}
	var epoch uint64
	if idx != nil {
		epoch = idx.epoch
	}
	state := &heartbeatPublishedState{idx: idx, compat: compat, generation: gen, epoch: epoch}
	s.heartbeatPublished.Store(state)
	return state
}

// 向下整除（除数为非正时返回 0）。
func floorDiv(a, b int64) int64 { return internalheartbeat.FloorDiv(a, b) }

// 根据有效配置与 epoch 创建分片时间轮索引。
func newHeartbeatIndex(cfg heartbeatRuntimeConfig, epoch uint64) *heartbeatIndex {
	count := cfg.fp.EffectiveShards
	if !heartbeatShardsValid(count) {
		count = defaultHeartbeatShards
	}
	idx := &heartbeatIndex{shardCount: count, cfg: cfg, epoch: epoch}
	idx.shards = make([]*heartbeatShard, count)
	for i := range idx.shards {
		idx.shards[i] = &heartbeatShard{
			entries: make(map[int64]*heartbeatEntry),
			buckets: make(map[int64]*heartbeatBucket),
		}
	}
	return idx
}

// 按客户端 ID 低位取模返回对应分片；空索引返回 nil。
func (idx *heartbeatIndex) shardFor(id int64) *heartbeatShard {
	if idx == nil || len(idx.shards) == 0 {
		return nil
	}
	return idx.shards[uint64(id)&uint64(idx.shardCount-1)]
}

// 计算客户端 ID 所属分片下标。
func (idx *heartbeatIndex) shardIndex(id int64) int {
	if idx == nil || idx.shardCount <= 0 {
		return 0
	}
	return int(uint64(id) & uint64(idx.shardCount-1))
}

// 根据客户端认证状态返回索引条目类别（心跳/认证）。
func heartbeatEntryKindFor(_ *Client, isAuth bool) heartbeatEntryKind {
	if !isAuth {
		return heartbeatEntryAuth
	}
	return heartbeatEntryHeartbeat
}

// putIndexedEntryLocked 将条目 O(1) 插入 shard 的对应桶（必要时创建桶并压入桶级堆）。
func (idx *heartbeatIndex) putIndexedEntryLocked(shard *heartbeatShard, entry *heartbeatEntry) {
	if idx == nil || shard == nil || entry == nil {
		return
	}
	width := idx.cfg.fp.BucketWidthNs
	if width <= 0 {
		width = int64(minHeartbeatBucketWidth)
	}
	key := floorDiv(entry.deadlineRel, width)
	if old, ok := shard.entries[entry.id]; ok {
		idx.removeIndexedEntryLocked(shard, old)
	}
	b := shard.buckets[key]
	if b == nil {
		b = &heartbeatBucket{key: key}
		shard.buckets[key] = b
		heap.Push(&shard.heap, b)
		shard.bucketsN++
		idx.buckets.Add(1)
	}
	entry.bucket = b
	entry.bucketKey = key
	entry.prev = b.tail
	entry.next = nil
	if b.tail != nil {
		b.tail.next = entry
	} else {
		b.head = entry
	}
	b.tail = entry
	b.count++
	shard.entries[entry.id] = entry
	shard.tracked++
	idx.tracked.Add(1)
}

// removeIndexedEntryLocked 从桶侵入式链表 O(1) 移除条目；空桶从堆移除。
func (idx *heartbeatIndex) removeIndexedEntryLocked(shard *heartbeatShard, entry *heartbeatEntry) bool {
	if idx == nil || shard == nil || entry == nil {
		return false
	}
	current, ok := shard.entries[entry.id]
	if !ok || current != entry {
		return false
	}
	delete(shard.entries, entry.id)
	shard.tracked--
	idx.tracked.Add(-1)
	b := entry.bucket
	if b != nil {
		if entry.prev != nil {
			entry.prev.next = entry.next
		} else {
			b.head = entry.next
		}
		if entry.next != nil {
			entry.next.prev = entry.prev
		} else {
			b.tail = entry.prev
		}
		entry.prev = nil
		entry.next = nil
		entry.bucket = nil
		b.count--
		if b.count == 0 {
			delete(shard.buckets, b.key)
			if b.heapIndex >= 0 && b.heapIndex < len(shard.heap) && shard.heap[b.heapIndex] == b {
				heap.Remove(&shard.heap, b.heapIndex)
			}
			shard.bucketsN--
			idx.buckets.Add(-1)
		}
	}
	return true
}

// removeEntryByIDTokenLocked 在 shard 锁内按 id+token 删除指定索引条目。
func (idx *heartbeatIndex) removeEntryByIDToken(id int64, token uint64) bool {
	if idx == nil {
		return false
	}
	shard := idx.shardFor(id)
	if shard == nil {
		return false
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry, ok := shard.entries[id]
	if !ok {
		return false
	}
	if token != 0 && entry.token != token {
		return false
	}
	return idx.removeIndexedEntryLocked(shard, entry)
}

// addClientToIndexLocked 在 ServerMutex 下将客户端加入索引或兼容集合。
// 常规索引注册与 compat 发布均基于原子发布快照；compat 使用独立发布锁与不可变 map 快照，
// 不占用 heartbeatIndexMu 写锁，也不阻塞常规索引读写。
func (s *Server) addClientToIndexLocked(c *Client, token uint64, nowWall time.Time, nowRel int64) {
	if s == nil || c == nil {
		return
	}
	st := s.heartbeatPublished.Load()
	var idx *heartbeatIndex
	if st != nil {
		idx = st.idx
	}
	if idx == nil {
		return
	}
	if c.monoProjectionEnabled() && token != 0 && c.rwMutex != nil {
		res := s.heartbeatEvaluate(c, nowWall, nowRel, idx.cfg)
		deadline := res.deadlineRel
		if res.invalid || deadline == math.MaxInt64 {
			// 无效条目按未来重新评估以免静默遗漏，下一次扫描会触发范围异常处理。
			deadline, _ = safeAddInt64(nowRel, idx.cfg.fp.MaxTimeoutNs)
		}
		kind := heartbeatEntryKindFor(c, res.isAuth)
		if res.status == CLOSEING {
			deadline, _ = safeAddInt64(nowRel, idx.cfg.fp.MaxTimeoutNs)
		}
		entry := &heartbeatEntry{
			id:          c.ID,
			token:       token,
			kind:        kind,
			authEpoch:   res.authEpoch,
			deadlineRel: deadline,
		}
		shard := idx.shardFor(c.ID)
		if shard != nil {
			shard.mu.Lock()
			idx.putIndexedEntryLocked(shard, entry)
			shard.mu.Unlock()
		}
		return
	}
	runHeartbeatCompatPublishHook()
	s.heartbeatCompatMu.Lock()
	cur := s.heartbeatPublished.Load()
	if cur != nil && cur.idx != nil {
		next := make(map[int64]heartbeatCompatEntry, len(cur.compat)+1)
		for id, ce := range cur.compat {
			next[id] = ce
		}
		next[c.ID] = heartbeatCompatEntry{client: c, token: token}
		s.storeHeartbeatPublishedLocked(cur.idx, next)
		s.heartbeatCompat = next
	}
	s.heartbeatCompatMu.Unlock()
}

// removeClientFromIndexLocked 在 ServerMutex 下删除指定客户端对应的索引/兼容条目。
// 目标 shard 条目与 compat 不可变快照发布分别只持有各自锁域，不在全局写锁内遍历/构建。
func (s *Server) removeClientFromIndexLocked(id int64, token uint64, expected *Client) {
	if s == nil {
		return
	}
	st := s.heartbeatPublished.Load()
	var idx *heartbeatIndex
	var compat map[int64]heartbeatCompatEntry
	if st != nil {
		idx, compat = st.idx, st.compat
	}
	if idx == nil && len(compat) == 0 {
		return
	}
	if idx != nil {
		shard := idx.shardFor(id)
		if shard != nil {
			shard.mu.Lock()
			if entry, ok := shard.entries[id]; ok && (token == 0 || entry.token == token) {
				idx.removeIndexedEntryLocked(shard, entry)
			}
			shard.mu.Unlock()
		}
	}
	if len(compat) == 0 {
		return
	}
	if ce, ok := compat[id]; !ok || !(token == 0 || ce.token == token || ce.client == expected) {
		return
	}
	runHeartbeatCompatPublishHook()
	s.heartbeatCompatMu.Lock()
	cur := s.heartbeatPublished.Load()
	if cur != nil && cur.compat != nil {
		next := make(map[int64]heartbeatCompatEntry, len(cur.compat))
		removed := false
		for cid, ce := range cur.compat {
			if cid == id && (token == 0 || ce.token == token || ce.client == expected) {
				removed = true
				continue
			}
			next[cid] = ce
		}
		if removed {
			s.storeHeartbeatPublishedLocked(cur.idx, next)
			s.heartbeatCompat = next
		}
	}
	s.heartbeatCompatMu.Unlock()
}

// registerRegistryEntryLocked 在 ServerMutex 下通过 registry 原子注册客户端（可消费预留凭证）。
func (s *Server) registerRegistryEntryLocked(c *Client, res *internalregistry.Reservation, nowInfo heartbeatNowInfo) (uint64, error) {
	reg := s.ensureRegistryLocked(s.configSnapshot())
	owner := clientOwnerTag(c)
	register := func() (uint64, error) {
		if res != nil {
			return reg.RegisterReservedOwned(c.ID, 0, owner, *res)
		}
		return reg.RegisterOwned(c.ID, 0, owner)
	}
	token, err := register()
	if errors.Is(err, internalregistry.ErrTokenExhausted) {
		// token 空间耗尽：registry 原子重建（必要时重置序列）后重试。
		s.rebuildRegistryTokensLocked(nowInfo)
		token, err = register()
	}
	return token, err
}

// syncRegistryTokensLocked 将 registry 条目 token 同步回 live Map 中同 owner 客户端的原子投影。
func (s *Server) syncRegistryTokensLocked(reg *internalregistry.Registry) {
	for _, e := range reg.Snapshot() {
		c, ok := s.clients.Get(e.ID)
		if ok && c != nil && clientOwnerTag(c) == e.Owner {
			c.connState.SetRegistrationToken(e.Token)
		}
	}
}

// rebuildRegistryTokensLocked 在注册表锁下重建全部 token 并同步客户端投影/心跳索引。
// 索引构建在 heartbeatIndexMu 锁外完成，沿用构建 journal 记录期间 SetAuth 重排，
// 仅在发布阶段短暂持有写锁替换索引/兼容集合并重放日志。
func (s *Server) rebuildRegistryTokensLocked(nowInfo heartbeatNowInfo) bool {
	if s == nil || s.registry == nil {
		return false
	}
	reg := s.registry
	_, _ = reg.RebuildTokensOrReset()
	s.syncRegistryTokensLocked(reg)
	st := s.heartbeatPublished.Load()
	needed := st != nil && (st.idx != nil || st.compat != nil)
	if !needed {
		return true
	}
	cfg := s.heartbeatActiveConfigSnapshot()
	s.beginHeartbeatBuildTracking()
	idx, compat, err := s.buildHeartbeatIndex(cfg, nowInfo, false)
	if err != nil {
		s.abortHeartbeatBuildTracking()
		return true
	}
	s.swapBuiltHeartbeatIndex(idx, compat)
	return true
}

// registerClientOwnerLocked 兼容 helper：在 ServerMutex 下注册/同步 registry owner 与心跳索引。
func (s *Server) registerClientOwnerLocked(c *Client) {
	if s == nil || c == nil {
		return
	}
	nowInfo := s.heartbeatNow()
	token, err := s.registerRegistryEntryLocked(c, nil, nowInfo)
	if err != nil {
		return
	}
	c.connState.SetRegistrationToken(token)
	s.addClientToIndexLocked(c, token, nowInfo.wall, nowInfo.rel)
}

// 在注册表锁下重建所有客户端 token（备用重建/溢出恢复入口）。
func (s *Server) rebuildRegistrationTokensLocked(nowInfo heartbeatNowInfo) {
	s.rebuildRegistryTokensLocked(nowInfo)
}

// deleteClientOwnerLocked 在 ServerMutex 下按 owner 指针身份同步删除 registry 与 live Map 并清理索引。
func (s *Server) deleteClientOwnerLocked(id int64, expected *Client) bool {
	if s == nil || s.clients == nil {
		return false
	}
	reg := s.registry
	owner := clientOwnerTag(expected)
	var (
		entry      internalregistry.Entry
		inRegistry bool
	)
	if reg != nil {
		if e, ok := reg.Lookup(id); ok {
			entry = e
			inRegistry = true
			if expected != nil {
				if e.Owner != owner {
					return false
				}
				cur, exists := s.clients.Get(id)
				if !exists || cur != expected {
					return false
				}
			}
		}
	}
	if !s.clients.CompareAndDelete(id, expected) {
		return false
	}
	if inRegistry {
		delOwner := owner
		if expected == nil {
			// 清理扫描发现 Map 中的 nil 占位时按 registry 实际 owner 移除陈旧条目。
			delOwner = entry.Owner
		}
		_, _ = reg.CompareAndDelete(id, delOwner)
	} else if reg == nil {
		s.legacyRegistryEpoch.Add(1)
	}
	var token uint64
	if inRegistry {
		token = entry.Token
	} else if expected != nil {
		token = expected.connState.RegistrationToken()
	}
	s.removeClientFromIndexLocked(id, token, expected)
	return true
}

// deleteClientOwner 获取 ServerMutex 写锁后按 owner 身份删除注册表条目。
func (s *Server) deleteClientOwner(id int64, expected *Client) bool {
	if s == nil || s.clients == nil {
		return false
	}
	lock := s.serverLock()
	lock.Lock()
	deleted := s.deleteClientOwnerLocked(id, expected)
	lock.Unlock()
	return deleted
}

// heartbeatRebuildFailInjected 返回是否注入了索引重建失败故障（测试钩子集中读取）。
func (s *Server) heartbeatRebuildFailInjected() bool {
	if hook := s.serverHooks.heartbeatRebuildFailHook; hook != nil {
		return hook()
	}
	return false
}

// buildHeartbeatIndex 根据当前配置与客户端快照构建新的索引与兼容集合（不访问共享索引字段）。
// 构建过程可能遍历全部客户端并读取客户端锁，调用方应仅在 ServerMutex 写锁下构建，
// 随后在 heartbeatIndexMu 写锁内仅做指针/集合替换，避免长临界区阻塞常规注册与删除。
func (s *Server) buildHeartbeatIndex(cfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, countRebuild bool) (*heartbeatIndex, map[int64]heartbeatCompatEntry, error) {
	if s == nil {
		return nil, nil, errors.New("nil server")
	}
	if !cfg.validShards || cfg.fp.BucketWidthNs <= 0 || cfg.fp.MaxTimeoutNs <= 0 {
		if countRebuild {
			s.heartbeatIndexRebuilds.Add(1)
		}
		return nil, nil, errors.New("invalid heartbeat index config")
	}
	if s.heartbeatRebuildFailInjected() {
		if countRebuild {
			s.heartbeatIndexRebuilds.Add(1)
		}
		return nil, nil, errors.New("heartbeat index rebuild injected failure")
	}
	if countRebuild {
		s.heartbeatIndexRebuilds.Add(1)
	}
	epoch := s.heartbeatEpoch.Add(1)
	idx := newHeartbeatIndex(cfg, epoch)
	compat := make(map[int64]heartbeatCompatEntry)
	if s.clients != nil {
		s.clients.Range(func(id int64, c *Client) bool {
			if c == nil || c.rwMutex == nil {
				compat[id] = heartbeatCompatEntry{client: c, token: 0}
				return true
			}
			token := c.connState.RegistrationToken()
			if c.monoProjectionEnabled() && token != 0 {
				res := s.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
				deadline := res.deadlineRel
				if res.invalid || deadline == math.MaxInt64 {
					deadline, _ = safeAddInt64(nowInfo.rel, cfg.fp.MaxTimeoutNs)
				}
				if res.status == CLOSEING {
					deadline, _ = safeAddInt64(nowInfo.rel, cfg.fp.MaxTimeoutNs)
				}
				kind := heartbeatEntryKindFor(c, res.isAuth)
				entry := &heartbeatEntry{
					id:          c.ID,
					token:       token,
					kind:        kind,
					authEpoch:   res.authEpoch,
					deadlineRel: deadline,
				}
				shard := idx.shardFor(c.ID)
				if shard != nil {
					idx.putIndexedEntryLocked(shard, entry)
				}
				return true
			}
			compat[id] = heartbeatCompatEntry{client: c, token: token}
			return true
		})
	}
	return idx, compat, nil
}

// 在 heartbeatStateMu 下读取当前生效心跳配置快照。
func (s *Server) heartbeatActiveConfigSnapshot() heartbeatRuntimeConfig {
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	return s.heartbeatActiveCfg
}

// extractDueEntries 从 shard 中批量取出所有 bucketKey <= cutoff 的桶内条目（按 key 升序弹出）。
func (idx *heartbeatIndex) extractDueEntries(shard *heartbeatShard, cutoff int64) []*heartbeatEntry {
	if idx == nil || shard == nil {
		return nil
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if len(shard.heap) == 0 || shard.heap[0].key > cutoff {
		return nil
	}
	var out []*heartbeatEntry
	for len(shard.heap) > 0 && shard.heap[0].key <= cutoff {
		b := heap.Pop(&shard.heap).(*heartbeatBucket)
		delete(shard.buckets, b.key)
		shard.bucketsN--
		idx.buckets.Add(-1)
		for e := b.head; e != nil; {
			next := e.next
			e.prev = nil
			e.next = nil
			e.bucket = nil
			if cur, ok := shard.entries[e.id]; ok && cur == e {
				delete(shard.entries, e.id)
				shard.tracked--
				idx.tracked.Add(-1)
			}
			out = append(out, e)
			nextPrev := next
			e = nextPrev
		}
		b.head = nil
		b.tail = nil
		b.count = 0
	}
	return out
}

// gatherDueEntriesReadOnly 只读收集 bucketKey <= cutoff 的桶内条目快照（不修改索引状态）。
func (idx *heartbeatIndex) gatherDueEntriesReadOnly(shard *heartbeatShard, cutoff int64) []heartbeatEntry {
	if idx == nil || shard == nil {
		return nil
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	var out []heartbeatEntry
	for key, b := range shard.buckets {
		if key > cutoff {
			continue
		}
		for e := b.head; e != nil; e = e.next {
			out = append(out, *e)
		}
	}
	return out
}

// putEntryIfOwned 在 ServerMutex 读锁下校验 owner/token 后按原子发布快照重新插入索引条目。
func (s *Server) putEntryIfOwned(entry *heartbeatEntry, expected *Client, checkAuthEpoch bool, _ heartbeatNowInfo, countRearm bool) bool {
	if s == nil || entry == nil || expected == nil {
		return false
	}
	lock := s.serverLock()
	lock.RLock()
	st := s.heartbeatPublished.Load()
	var idx *heartbeatIndex
	if st != nil {
		idx = st.idx
	}
	if idx == nil {
		lock.RUnlock()
		return false
	}
	cur, ok := s.clients.Get(entry.id)
	if !ok || cur == nil || cur != expected {
		lock.RUnlock()
		return false
	}
	token := cur.connState.RegistrationToken()
	if token == 0 || token != entry.token {
		lock.RUnlock()
		return false
	}
	if checkAuthEpoch && cur.connState.AuthEpoch() != entry.authEpoch {
		lock.RUnlock()
		return false
	}
	if idx.epoch != s.heartbeatEpoch.Load() {
		lock.RUnlock()
		return false
	}
	shard := idx.shardFor(entry.id)
	if shard == nil {
		lock.RUnlock()
		return false
	}
	shard.mu.Lock()
	if existing, exists := shard.entries[entry.id]; exists {
		// 已有更新条目时丢弃迟到重排。
		shard.mu.Unlock()
		lock.RUnlock()
		_ = existing
		return false
	}
	// 复制条目避免在途引用共享桶内指针。
	copyEntry := &heartbeatEntry{
		id:          entry.id,
		token:       entry.token,
		kind:        entry.kind,
		authEpoch:   entry.authEpoch,
		deadlineRel: entry.deadlineRel,
	}
	idx.putIndexedEntryLocked(shard, copyEntry)
	shard.mu.Unlock()
	lock.RUnlock()
	if countRearm {
		s.heartbeatIndexRearms.Add(1)
	}
	return true
}

// shadowObsWindowState 是心跳 shadow 观测窗口的状态容器。
type shadowObsWindowState struct {
	started          bool
	paused           bool
	lastRel          int64
	accumNs          int64
	checks           int
	baseShadowChecks uint64
}

// heartbeatRearmRequest 是心跳重新挂载索引的请求参数。
type heartbeatRearmRequest struct {
	client *Client
	epoch  uint64
}

// heartbeatBuildJournal 记录索引构建期间发生的 SetAuth 重排请求，用于 swap 时重放。
type heartbeatBuildJournal struct {
	rearms map[int64]heartbeatRearmRequest
}

// heartbeatBuildSwapHook 是测试注入的 swap 前屏障（生产为 nil）。
var heartbeatBuildSwapHook atomic.Pointer[func()]

// heartbeatCompatPublishHook 是测试注入的兼容集合快照发布前屏障（生产为 nil）。
var heartbeatCompatPublishHook atomic.Pointer[func()]

// runHeartbeatCompatPublishHook 在兼容集合快照发布前调用测试屏障。
func runHeartbeatCompatPublishHook() {
	if hook := heartbeatCompatPublishHook.Load(); hook != nil {
		(*hook)()
	}
}

// beginHeartbeatBuildTracking 在构建前开启重排日志记录。
func (s *Server) beginHeartbeatBuildTracking() {
	s.heartbeatIndexMu.Lock()
	s.heartbeatBuildJournal = &heartbeatBuildJournal{rearms: make(map[int64]heartbeatRearmRequest)}
	s.heartbeatIndexMu.Unlock()
}

// abortHeartbeatBuildTracking 在构建失败时丢弃重排日志。
func (s *Server) abortHeartbeatBuildTracking() {
	s.heartbeatIndexMu.Lock()
	s.heartbeatBuildJournal = nil
	s.heartbeatIndexMu.Unlock()
}

// swapBuiltHeartbeatIndex 在 heartbeatIndexMu 写锁内重放构建期间的 SetAuth 重排请求，
// 随后在 heartbeatCompatMu 下原子发布新索引与兼容集合的同一代快照。
func (s *Server) swapBuiltHeartbeatIndex(idx *heartbeatIndex, compat map[int64]heartbeatCompatEntry) {
	if hook := heartbeatBuildSwapHook.Load(); hook != nil {
		(*hook)()
	}
	s.heartbeatIndexMu.Lock()
	journal := s.heartbeatBuildJournal
	s.heartbeatBuildJournal = nil
	if journal != nil {
		for _, req := range journal.rearms {
			s.rearmClientAfterAuthChangeForIndex(idx, req.client, req.epoch, false)
		}
	}
	s.heartbeatCompatMu.Lock()
	s.heartbeatIdx = idx
	s.heartbeatCompat = compat
	s.storeHeartbeatPublishedLocked(idx, compat)
	s.heartbeatCompatMu.Unlock()
	s.heartbeatIndexMu.Unlock()
}

// rearmClientAfterAuthChange 在 SetAuth 释放 Client 锁后立即按共享谓词重排索引候选；
// 无法立即获取 heartbeatIndexMu 时进入有界延迟队列由下一次扫描处理，避免阻塞 SetAuth。
func (s *Server) rearmClientAfterAuthChange(c *Client, epoch uint64) {
	if s == nil || c == nil {
		return
	}
	if !s.heartbeatIndexMu.TryLock() {
		s.queueHeartbeatRearm(c, epoch)
		return
	}
	s.rearmClientAfterAuthChangeLocked(c, epoch)
	s.heartbeatIndexMu.Unlock()
}

// 将 SetAuth 触发的延迟重排请求放入有界队列（满时丢弃并计 stale）。
func (s *Server) queueHeartbeatRearm(c *Client, epoch uint64) {
	if s == nil || c == nil {
		return
	}
	capLimit := defaultHeartbeatShards
	if cfg := s.configSnapshot(); cfg != nil && cfg.MaxConnections > 0 {
		capLimit = cfg.MaxConnections
	} else {
		capLimit = 10000
	}
	s.heartbeatRearmMu.Lock()
	if s.heartbeatRearmPending == nil {
		s.heartbeatRearmPending = make(map[int64]heartbeatRearmRequest)
	}
	if _, exists := s.heartbeatRearmPending[c.ID]; !exists && len(s.heartbeatRearmPending) >= capLimit {
		s.heartbeatRearmMu.Unlock()
		s.heartbeatIndexStale.Add(1)
		return
	}
	s.heartbeatRearmPending[c.ID] = heartbeatRearmRequest{client: c, epoch: epoch}
	s.heartbeatRearmMu.Unlock()
}

// 尝试将延迟重排队列中的请求推进到索引（无法拿锁时退回队列）。
func (s *Server) drainPendingAuthRearms() {
	if s == nil {
		return
	}
	s.heartbeatRearmMu.Lock()
	if len(s.heartbeatRearmPending) == 0 {
		s.heartbeatRearmMu.Unlock()
		return
	}
	pending := s.heartbeatRearmPending
	s.heartbeatRearmPending = nil
	s.heartbeatRearmMu.Unlock()
	if !s.heartbeatIndexMu.TryLock() {
		s.heartbeatRearmMu.Lock()
		if s.heartbeatRearmPending == nil {
			s.heartbeatRearmPending = make(map[int64]heartbeatRearmRequest, len(pending))
		}
		// 按 epoch 合并写回：不覆盖 drain 期间新入队且 epoch 更新的请求。
		for id, req := range pending {
			if existing, exists := s.heartbeatRearmPending[id]; !exists || req.epoch > existing.epoch {
				s.heartbeatRearmPending[id] = req
			}
		}
		s.heartbeatRearmMu.Unlock()
		return
	}
	for _, req := range pending {
		s.rearmClientAfterAuthChangeLocked(req.client, req.epoch)
	}
	s.heartbeatIndexMu.Unlock()
}

// 在 heartbeatIndexMu 写锁下记录构建期间的 SetAuth 重排请求。
func (s *Server) recordHeartbeatBuildRearmLocked(c *Client, epoch uint64) {
	if c == nil {
		return
	}
	journal := s.heartbeatBuildJournal
	if journal == nil {
		return
	}
	if existing, ok := journal.rearms[c.ID]; !ok || epoch > existing.epoch {
		journal.rearms[c.ID] = heartbeatRearmRequest{client: c, epoch: epoch}
	}
}

// 在 heartbeatIndexMu 写锁下按认证代次/owner/token 重新计算并插入客户端索引条目。
func (s *Server) rearmClientAfterAuthChangeLocked(c *Client, epoch uint64) {
	s.recordHeartbeatBuildRearmLocked(c, epoch)
	s.rearmClientAfterAuthChangeLockedCount(c, epoch, true)
}

// rearmClientAfterAuthChangeLockedCount 在 heartbeatIndexMu 写锁下按当前发布快照执行重排；
// countRearm 控制是否累计重排计数。
func (s *Server) rearmClientAfterAuthChangeLockedCount(c *Client, epoch uint64, countRearm bool) {
	st := s.heartbeatPublished.Load()
	var idx *heartbeatIndex
	if st != nil {
		idx = st.idx
	}
	s.rearmClientAfterAuthChangeForIndex(idx, c, epoch, countRearm)
}

// rearmClientAfterAuthChangeForIndex 针对指定索引实例执行重排（swap 重放尚未发布的新索引时使用）。
func (s *Server) rearmClientAfterAuthChangeForIndex(idx *heartbeatIndex, c *Client, epoch uint64, countRearm bool) {
	if c == nil {
		return
	}
	if idx == nil || s.clients == nil {
		return
	}
	cur, ok := s.clients.Get(c.ID)
	if !ok || cur != c {
		return
	}
	if c.connState.AuthEpoch() != epoch {
		s.heartbeatIndexStale.Add(1)
		return
	}
	token := c.connState.RegistrationToken()
	if token == 0 || !c.monoProjectionEnabled() {
		return
	}
	nowInfo := s.heartbeatNow()
	res := s.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, idx.cfg)
	if res.invalid || res.deadlineRel == math.MaxInt64 {
		s.heartbeatIndexStale.Add(1)
		return
	}
	deadline := res.deadlineRel
	if res.status == CLOSEING || res.cleanup {
		deadline, _ = safeAddInt64(nowInfo.rel, idx.cfg.fp.MaxTimeoutNs)
	}
	entry := &heartbeatEntry{
		id:          c.ID,
		token:       token,
		kind:        heartbeatEntryKindFor(c, res.isAuth),
		authEpoch:   res.authEpoch,
		deadlineRel: deadline,
	}
	shard := idx.shardFor(c.ID)
	if shard == nil {
		return
	}
	shard.mu.Lock()
	if old, exists := shard.entries[c.ID]; exists {
		if old.token != token {
			s.heartbeatIndexStale.Add(1)
		}
		idx.removeIndexedEntryLocked(shard, old)
	}
	idx.putIndexedEntryLocked(shard, entry)
	shard.mu.Unlock()
	if countRearm {
		s.heartbeatIndexRearms.Add(1)
	}
}

// legacyScanResult 是全量心跳扫描得到的关闭/清理目标集合。
type legacyScanResult struct {
	closeTargets   []heartbeatTarget
	cleanupTargets []heartbeatTarget
	eligibleDue    map[int64]struct{}
}

// scanLegacyHeartbeat 执行一次 legacy 全表扫描（readOnly 用于性能校准，不产生任何关闭/清理/计数）。
func (s *Server) scanLegacyHeartbeat(nowInfo heartbeatNowInfo, cfg heartbeatRuntimeConfig, readOnly bool, collectEligible bool) legacyScanResult {
	var result legacyScanResult
	if collectEligible {
		result.eligibleDue = make(map[int64]struct{})
	}
	if s == nil || s.clients == nil {
		return result
	}
	s.heartbeatBuf = s.clients.RangeInto(s.heartbeatBuf, func(i int64, c *Client) bool {
		if c == nil || c.rwMutex == nil {
			if !readOnly {
				result.cleanupTargets = append(result.cleanupTargets, heartbeatTarget{id: i, client: c})
			}
			return true
		}
		res := s.heartbeatEvaluate(c, nowInfo.wall, nowInfo.rel, cfg)
		if res.cleanup {
			if !readOnly {
				result.cleanupTargets = append(result.cleanupTargets, heartbeatTarget{id: i, client: c})
			}
			return true
		}
		if res.skip {
			return true
		}
		if res.due {
			if collectEligible && res.token != 0 && res.mono && c.monoProjectionEnabled() {
				result.eligibleDue[i] = struct{}{}
			}
			if !readOnly {
				result.closeTargets = append(result.closeTargets, heartbeatTarget{id: i, client: c})
			}
		}
		return true
	})
	return result
}

// 对扫描命中的超时目标执行 owner 复核并异步触发关闭（仅 CAS 成功计数）。
func (s *Server) deliverHeartbeatCloseTargets(targets []heartbeatTarget) {
	for _, target := range targets {
		current, ok := s.clients.Get(target.id)
		if ok && current == target.client && current != nil && current.triggerAsyncClose() {
			s.heartbeatTimeouts.Add(1)
			s.heartbeatCloseDispatch.Add(1)
		}
	}
}

// legacyCleanupBatchSize 限制单次 ServerMutex 写锁内清理的 legacy 心跳目标数量，
// 避免大批量清理解除一次性占用写锁阻塞注册/心跳事务。
const legacyCleanupBatchSize = 64

// 在注册表写锁下分批清理扫描发现的无效/已关闭客户端条目。
// 每批锁内仍通过 deleteClientOwnerLocked 复核 owner 身份，跨批释放锁不破坏不变量。
func (s *Server) applyLegacyCleanupTargets(targets []heartbeatTarget) {
	if len(targets) == 0 {
		return
	}
	lock := s.serverLock()
	for start := 0; start < len(targets); start += legacyCleanupBatchSize {
		end := start + legacyCleanupBatchSize
		if end > len(targets) {
			end = len(targets)
		}
		lock.Lock()
		for _, target := range targets[start:end] {
			s.deleteClientOwnerLocked(target.id, target.client)
		}
		lock.Unlock()
	}
}

// 应用 legacy 扫描结果：先投递关闭目标，再清理无效注册表条目。
func (s *Server) applyLegacyScanResult(res *legacyScanResult) {
	if res == nil {
		return
	}
	s.deliverHeartbeatCloseTargets(res.closeTargets)
	s.applyLegacyCleanupTargets(res.cleanupTargets)
}

// dropHeartbeatIndex 丢弃索引与兼容集合（legacy 模式/配置关闭），并发布新的空洞快照。
func (s *Server) dropHeartbeatIndex() {
	if s == nil {
		return
	}
	s.heartbeatIndexMu.Lock()
	s.heartbeatCompatMu.Lock()
	s.heartbeatIdx = nil
	s.heartbeatCompat = nil
	s.storeHeartbeatPublishedLocked(nil, nil)
	s.heartbeatCompatMu.Unlock()
	s.heartbeatIndexMu.Unlock()
	s.heartbeatEpoch.Add(1)
}

// 按配置确保心跳索引已创建/匹配当前配置代次。
func (s *Server) ensureHeartbeatIndex(cfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, countRebuild bool) error {
	lock := s.serverLock()
	lock.Lock()
	defer lock.Unlock()
	st := s.heartbeatPublished.Load()
	match := st != nil && st.idx != nil && st.idx.cfg.fp == cfg.fp && st.idx.shardCount == cfg.fp.EffectiveShards
	if match {
		return nil
	}
	s.beginHeartbeatBuildTracking()
	idx, compat, err := s.buildHeartbeatIndex(cfg, nowInfo, countRebuild)
	if err != nil {
		s.abortHeartbeatBuildTracking()
		return err
	}
	s.swapBuiltHeartbeatIndex(idx, compat)
	return nil
}

// 获取注册表写锁并重建心跳索引；客户端遍历与构建在全局索引写锁外完成，仅替换阶段持写锁。
func (s *Server) rebuildHeartbeatIndex(cfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, countRebuild bool) error {
	lock := s.serverLock()
	lock.Lock()
	defer lock.Unlock()
	s.beginHeartbeatBuildTracking()
	idx, compat, err := s.buildHeartbeatIndex(cfg, nowInfo, countRebuild)
	if err != nil {
		s.abortHeartbeatBuildTracking()
		return err
	}
	s.swapBuiltHeartbeatIndex(idx, compat)
	return nil
}

// heartbeatHealthCheck 在 ServerMutex 读锁下基于同一原子发布快照校验索引/兼容集合与注册表一致性。
// 结构检查保持 O(shards)，并抽样校验 token 身份；索引/兼容集合来自同一 generation/epoch
// 快照，对 live Map 的 identity 校验在 ServerMutex 读锁内完成。
func (s *Server) heartbeatHealthCheck() bool {
	if s == nil {
		return true
	}
	lock := s.serverLock()
	lock.RLock()
	defer lock.RUnlock()
	s.heartbeatIndexMu.RLock()
	st := s.heartbeatPublished.Load()
	var idx *heartbeatIndex
	var compatMap map[int64]heartbeatCompatEntry
	if st != nil {
		idx, compatMap = st.idx, st.compat
	}
	if idx == nil {
		compatLen := len(compatMap)
		s.heartbeatIndexMu.RUnlock()
		return s.clients == nil || s.clients.Len() == compatLen
	}
	var tracked, buckets int64
	bad := false
	type tokenSample struct {
		id    int64
		token uint64
	}
	type compatSample struct {
		id     int64
		client *Client
	}
	var samples []tokenSample
	const fullTokenCheckLimit = 8
	for _, sh := range idx.shards {
		sh.mu.Lock()
		if int64(len(sh.entries)) != sh.tracked || int64(len(sh.buckets)) != sh.bucketsN || int64(len(sh.heap)) != sh.bucketsN {
			bad = true
		}
		if sh.tracked < 0 || sh.bucketsN < 0 || sh.bucketsN > sh.tracked {
			bad = true
		}
		tracked += sh.tracked
		buckets += sh.bucketsN
		if len(sh.entries) > 0 && len(sh.entries) <= fullTokenCheckLimit {
			for _, e := range sh.entries {
				samples = append(samples, tokenSample{id: e.id, token: e.token})
			}
		} else if len(sh.entries) > 0 {
			for _, e := range sh.entries {
				samples = append(samples, tokenSample{id: e.id, token: e.token})
				break
			}
		}
		sh.mu.Unlock()
	}
	idxTracked := idx.tracked.Load()
	idxBuckets := idx.buckets.Load()
	var compat []compatSample
	if n := len(compatMap); n > 0 {
		compat = make([]compatSample, 0, n)
		for id, ce := range compatMap {
			compat = append(compat, compatSample{id: id, client: ce.client})
		}
	}
	s.heartbeatIndexMu.RUnlock()

	clientsLen := s.clients.Len()
	for _, sample := range samples {
		cur, ok := s.clients.Get(sample.id)
		if !ok || cur == nil || sample.token == 0 || cur.connState.RegistrationToken() != sample.token {
			bad = true
		}
	}
	if idxTracked != tracked || idxBuckets != buckets {
		bad = true
	}
	if buckets > tracked || int64(clientsLen) != tracked+int64(len(compat)) {
		bad = true
	}
	for _, ce := range compat {
		id := ce.id
		cur, ok := s.clients.Get(id)
		if !ok || cur != ce.client {
			bad = true
			break
		}
	}
	return !bad
}

// resetShadowStateLocked 清零 shadow 观察窗口与合格状态；clearFingerprint 为 true 时同时清空指纹（需持 heartbeatStateMu）。
func (s *Server) resetShadowStateLocked(clearFingerprint bool) {
	s.shadowQualified = false
	s.shadowObsWindow = shadowObsWindowState{}
	if clearFingerprint {
		s.shadowQualFingerprint = heartbeatFingerprint{}
		s.shadowQualFingerprintSet = false
	}
}

// observeShadowWindowLocked 在成功完成一次 shadow 比对后推进观察窗口（需持 heartbeatStateMu）。
func (s *Server) observeShadowWindowLocked(cfg heartbeatRuntimeConfig, nowRel int64, tracked int64, shadowChecksAfter uint64) {
	if !s.shadowQualFingerprintSet || s.shadowQualFingerprint != cfg.fp {
		// 指纹不一致时重新开始当前配置窗口。
		s.shadowObsWindow = shadowObsWindowState{}
		s.shadowQualified = false
		s.shadowQualFingerprintSet = false
		s.shadowQualFingerprint = cfg.fp
		s.shadowQualFingerprintSet = true
	}
	if tracked <= 0 {
		if s.shadowObsWindow.started {
			s.shadowObsWindow.paused = true
		}
		return
	}
	w := &s.shadowObsWindow
	if !w.started {
		w.started = true
		w.paused = false
		w.lastRel = nowRel
		w.accumNs = 0
		w.checks = 1
		if shadowChecksAfter > 0 {
			w.baseShadowChecks = shadowChecksAfter - 1
		} else {
			w.baseShadowChecks = 0
		}
	} else if w.paused {
		w.paused = false
		w.lastRel = nowRel
		w.checks++
	} else {
		delta := nowRel - w.lastRel
		if delta > 0 {
			w.accumNs += delta
		}
		w.lastRel = nowRel
		w.checks++
	}
	requiredSpan := maxInt64(3*cfg.fp.EffectiveTickNs, cfg.fp.MaxTimeoutNs+cfg.fp.BucketWidthNs)
	if w.checks >= 3 && w.accumNs >= requiredSpan && shadowChecksAfter >= w.baseShadowChecks+3 {
		s.shadowQualified = true
		s.shadowQualFingerprint = cfg.fp
		s.shadowQualFingerprintSet = true
	}
}

// 计算生效扫描模式（index fallback 粘滞时强制 legacy）。
func (s *Server) heartbeatEffectiveMode(cfg heartbeatRuntimeConfig) string {
	if s == nil || cfg.mode == "legacy" {
		return "legacy"
	}
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	if s.indexBlocked {
		return "legacy"
	}
	if cfg.mode == "shadow" {
		return "shadow"
	}
	if s.shadowQualified && s.shadowQualFingerprintSet && s.shadowQualFingerprint == cfg.fp {
		return "index"
	}
	return "shadow"
}

// 读取 index fallback 粘滞标记快照。
func (s *Server) heartbeatIndexBlockedSnapshot() bool {
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	return s.indexBlocked
}

// 读取 shadow 观察窗口合格标记快照。
func (s *Server) heartbeatShadowQualifiedSnapshot() bool {
	s.heartbeatStateMu.Lock()
	defer s.heartbeatStateMu.Unlock()
	return s.shadowQualified
}

// 返回扫描计时用当前时间（测试可注入计时函数）。
func (s *Server) heartbeatScanNowReal() time.Time {
	if s != nil {
		if fn := s.serverHooks.heartbeatScanTimingFn; fn != nil {
			return fn()
		}
	}
	return time.Now()
}

// recordLegacyBaseline 以 EWMA（最近样本权重上限 64）更新 legacy 扫描耗时基线。
func (s *Server) recordLegacyBaseline(nanos float64) {
	if nanos < 0 {
		nanos = 0
	}
	if s.heartbeatLegacySamples == 0 {
		s.heartbeatLegacyBaseline = nanos
	} else {
		n := s.heartbeatLegacySamples + 1
		if n > 64 {
			n = 64
		}
		alpha := 1.0 / float64(n)
		s.heartbeatLegacyBaseline += alpha * (nanos - s.heartbeatLegacyBaseline)
	}
	if s.heartbeatLegacySamples < 64 {
		s.heartbeatLegacySamples++
	}
}

// logHeartbeatRateLimited 对回退/失配事件进行限频日志输出。
// （日志器可能为 nil，使用 loggerOrDefault。）
func (s *Server) logHeartbeatFallback(reason string) {
	if s == nil {
		return
	}
	if !rateLimitAllowWindow(&s.heartbeatFallbackLogNano, s.logTimeFn(), time.Second) {
		return
	}
	safeLogError(s.loggerOrDefault(), "[Heartbeat] index fallback", "reason", reason)
}

// 判断 deadline 是否处于当前时间与最大超时范围内（含溢出保护）。
func heartbeatDeadlineWithinRange(deadlineRel, nowRel int64, cfg heartbeatRuntimeConfig) bool {
	limit, ok := safeAddInt64(nowRel, cfg.fp.MaxTimeoutNs)
	if !ok {
		limit = math.MaxInt64
	}
	limit, ok = safeAddInt64(limit, cfg.fp.BucketWidthNs)
	if !ok {
		limit = math.MaxInt64
	}
	return deadlineRel <= limit
}

// 执行 legacy 权威扫描并应用结果（可记录耗时基线）。
func (s *Server) performLegacyAuthoritativeScan(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, recordBaseline bool) {
	start := s.heartbeatScanNowReal()
	res := s.scanLegacyHeartbeat(nowInfo, hbCfg, false, false)
	s.applyLegacyScanResult(&res)
	if recordBaseline {
		elapsed := s.heartbeatScanNowReal().Sub(start).Nanoseconds()
		s.recordLegacyBaseline(float64(elapsed))
	}
}

// 首次初始化心跳扫描配置状态并建立索引/状态机。
func (s *Server) initHeartbeatScanConfig(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, gen uint64) error {
	s.heartbeatStateMu.Lock()
	s.heartbeatActiveCfg = hbCfg
	s.heartbeatActiveCfgSet = true
	s.heartbeatConfigGen = gen
	s.resetShadowStateLocked(true)
	if hbCfg.mode == "legacy" {
		s.heartbeatStateMu.Unlock()
		s.dropHeartbeatIndex()
		return nil
	}
	s.heartbeatStateMu.Unlock()
	if err := s.ensureHeartbeatIndex(hbCfg, nowInfo, false); err != nil {
		s.heartbeatIndexFallbacks.Add(1)
		s.logHeartbeatFallback("initial_rebuild_failed")
		s.heartbeatStateMu.Lock()
		s.indexBlocked = true
		s.resetShadowStateLocked(true)
		s.heartbeatStateMu.Unlock()
		return err
	}
	return nil
}

// 检测到心跳配置指纹变化时重建索引并更新运行时配置。
func (s *Server) handleHeartbeatConfigParamsChange(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, gen uint64) {
	s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
	s.heartbeatStateMu.Lock()
	s.heartbeatActiveCfg = hbCfg
	s.heartbeatActiveCfgSet = true
	s.heartbeatConfigGen = gen
	if hbCfg.mode == "shadow" {
		s.indexBlocked = false
	}
	s.resetShadowStateLocked(true)
	s.heartbeatStateMu.Unlock()
	if hbCfg.mode == "legacy" {
		s.dropHeartbeatIndex()
		return
	}
	if err := s.rebuildHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
		s.heartbeatIndexFallbacks.Add(1)
		s.logHeartbeatFallback("config_rebuild_failed")
		s.heartbeatStateMu.Lock()
		s.indexBlocked = true
		s.resetShadowStateLocked(true)
		s.heartbeatStateMu.Unlock()
		s.dropHeartbeatIndex()
	}
}

// handleHeartbeatConfigReload 处理模式/配置代次变化（参数未变）。
// 返回 true 表示本次扫描已经执行完 legacy 权威流程，不再进入后续索引扫描。
func (s *Server) handleHeartbeatConfigReload(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, gen uint64) bool {
	switch hbCfg.mode {
	case "legacy":
		s.heartbeatStateMu.Lock()
		s.heartbeatActiveCfg = hbCfg
		s.heartbeatActiveCfgSet = true
		s.heartbeatConfigGen = gen
		s.heartbeatStateMu.Unlock()
		s.dropHeartbeatIndex()
		return false
	case "shadow":
		s.heartbeatStateMu.Lock()
		s.heartbeatActiveCfg = hbCfg
		s.heartbeatActiveCfgSet = true
		s.heartbeatConfigGen = gen
		s.indexBlocked = false
		s.resetShadowStateLocked(true)
		s.heartbeatStateMu.Unlock()
		if err := s.ensureHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
			s.heartbeatIndexFallbacks.Add(1)
			s.logHeartbeatFallback("reload_rebuild_failed")
			s.heartbeatStateMu.Lock()
			s.indexBlocked = true
			s.resetShadowStateLocked(true)
			s.heartbeatStateMu.Unlock()
			s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
			return true
		}
		return false
	case "index":
		s.heartbeatStateMu.Lock()
		s.heartbeatActiveCfg = hbCfg
		s.heartbeatActiveCfgSet = true
		s.heartbeatConfigGen = gen
		blocked := s.indexBlocked
		qualified := s.shadowQualified && s.shadowQualFingerprintSet && s.shadowQualFingerprint == hbCfg.fp
		if !blocked && !qualified {
			s.resetShadowStateLocked(true)
		}
		if blocked {
			s.resetShadowStateLocked(true)
		}
		s.heartbeatStateMu.Unlock()
		if blocked {
			return false
		}
		if err := s.ensureHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
			s.heartbeatIndexFallbacks.Add(1)
			s.logHeartbeatFallback("reload_rebuild_failed")
			s.heartbeatStateMu.Lock()
			s.indexBlocked = true
			s.resetShadowStateLocked(true)
			s.heartbeatStateMu.Unlock()
			s.dropHeartbeatIndex()
			s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
			return true
		}
		return false
	default:
		return false
	}
}

// 检测到自定义 clock 单调性违反时标记 index fallback 粘滞，按当前模式丢弃或重建索引。
func (s *Server) handleHeartbeatClockViolation(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, gen uint64) {
	if s == nil {
		return
	}
	s.heartbeatStateMu.Lock()
	s.heartbeatActiveCfg = hbCfg
	s.heartbeatActiveCfgSet = true
	s.heartbeatConfigGen = gen
	s.indexBlocked = true
	s.resetShadowStateLocked(true)
	s.lastObservedRel = nowInfo.rel
	s.lastObservedSet = true
	s.heartbeatStateMu.Unlock()
	s.heartbeatIndexFallbacks.Add(1)
	s.logHeartbeatFallback("clock_monotonic_violation")
	if hbCfg.mode == "legacy" {
		s.dropHeartbeatIndex()
		return
	}
	if err := s.rebuildHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
		s.logHeartbeatFallback("clock_rebuild_failed")
		s.dropHeartbeatIndex()
	}
}

// 检测到索引重排异常时标记 fallback 并重建索引。
func (s *Server) handleHeartbeatReorderAnomaly(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo) {
	s.heartbeatIndexFallbacks.Add(1)
	s.logHeartbeatFallback("index_reorder")
	s.heartbeatStateMu.Lock()
	s.indexBlocked = true
	s.resetShadowStateLocked(true)
	s.lastObservedRel = nowInfo.rel
	s.lastObservedSet = true
	s.heartbeatStateMu.Unlock()
	if err := s.rebuildHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
		s.logHeartbeatFallback("reorder_rebuild_failed")
		s.dropHeartbeatIndex()
	}
}

// Server 构造时初始化心跳运行时配置与索引状态。
func (s *Server) initHeartbeatRuntimeState() {
	if s == nil {
		return
	}
	nowInfo := s.heartbeatNow()
	hbCfg := deriveHeartbeatConfig(s.configSnapshot())
	gen := s.configGeneration()
	s.heartbeatStateMu.Lock()
	s.heartbeatActiveCfg = hbCfg
	s.heartbeatActiveCfgSet = true
	s.heartbeatConfigGen = gen
	s.resetShadowStateLocked(true)
	s.heartbeatStateMu.Unlock()
	if hbCfg.mode == "legacy" {
		return
	}
	if err := s.ensureHeartbeatIndex(hbCfg, nowInfo, false); err != nil {
		s.heartbeatStateMu.Lock()
		s.indexBlocked = true
		s.heartbeatStateMu.Unlock()
	}
}

// CheckHeartbeat 的扫描调度入口：处理配置重载、模式选择、shadow/legacy/index 执行。
func (s *Server) runHeartbeatScan(cfg *WSConfig) {
	s.drainPendingAuthRearms()
	hbCfg := deriveHeartbeatConfig(cfg)
	nowInfo := s.heartbeatNow()
	gen := s.configGeneration()

	s.heartbeatStateMu.Lock()
	violation := s.lastObservedSet && nowInfo.rel < s.lastObservedRel
	initialized := s.heartbeatActiveCfgSet
	oldCfg := s.heartbeatActiveCfg
	oldGen := s.heartbeatConfigGen
	s.heartbeatStateMu.Unlock()

	if violation {
		s.handleHeartbeatClockViolation(hbCfg, nowInfo, gen)
		return
	}

	s.heartbeatStateMu.Lock()
	s.lastObservedRel = nowInfo.rel
	s.lastObservedSet = true
	s.heartbeatStateMu.Unlock()

	if !initialized {
		if err := s.initHeartbeatScanConfig(hbCfg, nowInfo, gen); err != nil {
			s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
			return
		}
	} else {
		paramsChanged := hbCfg.fp != oldCfg.fp
		modeChanged := hbCfg.mode != oldCfg.mode
		genChanged := gen != oldGen
		if paramsChanged {
			s.handleHeartbeatConfigParamsChange(hbCfg, nowInfo, gen)
			return
		}
		if modeChanged || genChanged {
			if done := s.handleHeartbeatConfigReload(hbCfg, nowInfo, gen); done {
				return
			}
		}
	}

	mode := s.heartbeatEffectiveMode(hbCfg)
	switch mode {
	case "shadow":
		s.runShadowModeScan(hbCfg, nowInfo)
	case "index":
		s.runIndexModeScan(hbCfg, nowInfo)
	default:
		s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
	}
}

// compatSnapshot 是兼容心跳表的只读条目快照。
type compatSnapshot struct {
	id     int64
	client *Client
	entry  heartbeatCompatEntry
}

// 从当前原子发布快照抓取同一代索引指针与兼容集合快照。
func (s *Server) heartbeatIndexSnapshot() (*heartbeatIndex, []compatSnapshot) {
	if s == nil {
		return nil, nil
	}
	st := s.heartbeatPublished.Load()
	if st == nil {
		return nil, nil
	}
	var compat []compatSnapshot
	if len(st.compat) > 0 {
		compat = make([]compatSnapshot, 0, len(st.compat))
		for id, ce := range st.compat {
			compat = append(compat, compatSnapshot{id: id, client: ce.client, entry: ce})
		}
	}
	return st.idx, compat
}

// 扫描未入索引的兼容集合客户端并生成关闭/清理目标。
func (s *Server) scanCompatChannel(compat []compatSnapshot, nowInfo heartbeatNowInfo, hbCfg heartbeatRuntimeConfig) ([]heartbeatTarget, []heartbeatTarget) {
	if len(compat) == 0 {
		return nil, nil
	}
	var closeTargets, cleanupTargets []heartbeatTarget
	for _, snap := range compat {
		cur, ok := s.clients.Get(snap.id)
		if !ok {
			continue
		}
		if snap.client == nil {
			if cur == nil {
				cleanupTargets = append(cleanupTargets, heartbeatTarget{id: snap.id, client: nil})
			}
			continue
		}
		if cur != snap.client {
			continue
		}
		if snap.client.rwMutex == nil {
			cleanupTargets = append(cleanupTargets, heartbeatTarget{id: snap.id, client: snap.client})
			continue
		}
		res := s.heartbeatEvaluate(snap.client, nowInfo.wall, nowInfo.rel, hbCfg)
		if res.cleanup {
			cleanupTargets = append(cleanupTargets, heartbeatTarget{id: snap.id, client: snap.client})
			continue
		}
		if res.skip {
			continue
		}
		if res.due {
			closeTargets = append(closeTargets, heartbeatTarget{id: snap.id, client: snap.client})
		}
	}
	return closeTargets, cleanupTargets
}

// 判断 shadow 与 legacy 到期集合差异是否对应真实可关闭目标。
func (s *Server) shadowDiffIsReal(diff, legacyDue map[int64]struct{}, hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo) bool {
	for id := range diff {
		cur, ok := s.clients.Get(id)
		if !ok || cur == nil || cur.rwMutex == nil {
			continue
		}
		if cur.connState.RegistrationToken() == 0 || !cur.monoProjectionEnabled() {
			continue
		}
		res := s.heartbeatEvaluate(cur, nowInfo.wall, nowInfo.rel, hbCfg)
		if res.cleanup || res.skip {
			if _, wasLegacyDue := legacyDue[id]; wasLegacyDue {
				return true
			}
			continue
		}
		if res.due {
			return true
		}
	}
	return false
}

// 清空 shadow 观察窗口、合格状态与指纹记录。
func (s *Server) resetShadowState() {
	s.heartbeatStateMu.Lock()
	s.resetShadowStateLocked(true)
	s.heartbeatStateMu.Unlock()
}

// 计算两个集合的对称差（两个方向均覆盖）。
func heartbeatSetDiff(a, b map[int64]struct{}) map[int64]struct{} {
	return internalheartbeat.SetDiff(a, b)
}

// 尝试将审计后的条目重新插回索引；失败计入 stale 计数。
func (s *Server) reinsertIndexedOrStale(entry *heartbeatEntry, cur *Client, checkAuthEpoch bool, nowInfo heartbeatNowInfo, countRearm bool) bool {
	if s.putEntryIfOwned(entry, cur, checkAuthEpoch, nowInfo, countRearm) {
		return true
	}
	s.heartbeatIndexStale.Add(1)
	return false
}

// shadow 失配/异常时标记回退并按 legacy 权威结果收敛。
func (s *Server) handleShadowFallback(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, reason string, mismatch bool) {
	if mismatch {
		s.heartbeatShadowMismatches.Add(1)
	}
	s.heartbeatIndexFallbacks.Add(1)
	s.logHeartbeatFallback(reason)
	s.resetShadowState()
	if err := s.rebuildHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
		s.logHeartbeatFallback("shadow_fallback_rebuild_failed")
		s.heartbeatStateMu.Lock()
		s.indexBlocked = true
		s.resetShadowStateLocked(true)
		s.heartbeatStateMu.Unlock()
		s.dropHeartbeatIndex()
	}
}

// index 异常时粘滞 legacy、执行权威扫描并重建索引。
func (s *Server) handleIndexFallback(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, reason string) {
	s.heartbeatIndexFallbacks.Add(1)
	s.logHeartbeatFallback(reason)
	s.heartbeatStateMu.Lock()
	s.indexBlocked = true
	s.resetShadowStateLocked(true)
	s.heartbeatStateMu.Unlock()
	s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
	if err := s.rebuildHeartbeatIndex(hbCfg, nowInfo, true); err != nil {
		s.logHeartbeatFallback("index_fallback_rebuild_failed")
		s.dropHeartbeatIndex()
	}
}

// 按 shadow 索引到期条目做只读校验并收集真实到期集合。
func (s *Server) collectShadowIndexDue(idx *heartbeatIndex, cutoff int64, hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo) map[int64]struct{} {
	indexDue := make(map[int64]struct{})
	if idx == nil {
		return indexDue
	}
	for _, sh := range idx.shards {
		entries := idx.gatherDueEntriesReadOnly(sh, cutoff)
		for i := range entries {
			entry := &entries[i]
			cur, ok := s.clients.Get(entry.id)
			if !ok || cur == nil || cur.rwMutex == nil {
				continue
			}
			if cur.connState.RegistrationToken() != entry.token || !cur.monoProjectionEnabled() {
				continue
			}
			res := s.heartbeatEvaluate(cur, nowInfo.wall, nowInfo.rel, hbCfg)
			if !res.cleanup && !res.skip && res.due {
				indexDue[entry.id] = struct{}{}
			}
		}
	}
	return indexDue
}

// 执行 shadow 模式扫描：先 legacy 权威，再比对索引到期集合与健康状态。
func (s *Server) runShadowModeScan(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo) {
	legacyStart := s.heartbeatScanNowReal()
	legacyRes := s.scanLegacyHeartbeat(nowInfo, hbCfg, false, true)
	s.applyLegacyScanResult(&legacyRes)
	legacyDur := s.heartbeatScanNowReal().Sub(legacyStart).Nanoseconds()
	s.recordLegacyBaseline(float64(legacyDur))

	idx, _ := s.heartbeatIndexSnapshot()
	if idx == nil {
		s.handleShadowFallback(hbCfg, nowInfo, "shadow_index_missing", false)
		return
	}
	width := idx.cfg.fp.BucketWidthNs
	if width <= 0 {
		width = int64(minHeartbeatBucketWidth)
	}
	cutoff := floorDiv(nowInfo.rel, width)
	indexDue := s.collectShadowIndexDue(idx, cutoff, hbCfg, nowInfo)
	s.heartbeatShadowChecks.Add(1)
	shadowChecksAfter := s.heartbeatShadowChecks.Load()

	diff := heartbeatSetDiff(legacyRes.eligibleDue, indexDue)
	mismatch := len(diff) > 0 && s.shadowDiffIsReal(diff, legacyRes.eligibleDue, hbCfg, nowInfo)
	healthOK := s.heartbeatHealthCheck()
	if mismatch || !healthOK {
		reason := "shadow_health"
		if mismatch {
			reason = "shadow_mismatch"
		}
		s.handleShadowFallback(hbCfg, nowInfo, reason, mismatch)
		return
	}
	s.heartbeatStateMu.Lock()
	s.observeShadowWindowLocked(hbCfg, nowInfo.rel, idx.tracked.Load(), shadowChecksAfter)
	s.heartbeatStateMu.Unlock()
}

// 检查 index 扫描耗时是否连续超过 legacy 基线阈值（含只读校准）。
func (s *Server) checkIndexPerfFallback(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo, indexDurNs float64) bool {
	if s.heartbeatLegacySamples == 0 || s.heartbeatLegacyBaseline <= 0 {
		return false
	}
	if indexDurNs <= 2*s.heartbeatLegacyBaseline {
		s.heartbeatIndexSlowStreak = 0
		return false
	}
	refBaseline := s.heartbeatLegacyBaseline
	if !s.heartbeatCalibSet || nowInfo.rel-s.heartbeatLastCalibRel >= int64(minHeartbeatCalibInterval) {
		calibStart := s.heartbeatScanNowReal()
		_ = s.scanLegacyHeartbeat(nowInfo, hbCfg, true, false)
		freshLegacy := s.heartbeatScanNowReal().Sub(calibStart).Nanoseconds()
		s.recordLegacyBaseline(float64(freshLegacy))
		s.heartbeatCalibSet = true
		s.heartbeatLastCalibRel = nowInfo.rel
		refBaseline = float64(freshLegacy)
	}
	if indexDurNs <= 2*refBaseline {
		s.heartbeatIndexSlowStreak = 0
		return false
	}
	s.heartbeatIndexSlowStreak++
	if s.heartbeatIndexSlowStreak >= 3 {
		s.heartbeatIndexSlowStreak = 0
		return true
	}
	return false
}

// 执行 index 模式扫描：逐分片提取到期条目、复核 owner/token 并投递关闭/清理。
func (s *Server) runIndexModeScan(hbCfg heartbeatRuntimeConfig, nowInfo heartbeatNowInfo) {
	scanStart := s.heartbeatScanNowReal()
	idx, compat := s.heartbeatIndexSnapshot()
	if idx == nil {
		s.performLegacyAuthoritativeScan(hbCfg, nowInfo, true)
		return
	}
	if len(compat) > 0 {
		closeTargets, cleanupTargets := s.scanCompatChannel(compat, nowInfo, hbCfg)
		s.deliverHeartbeatCloseTargets(closeTargets)
		s.applyLegacyCleanupTargets(cleanupTargets)
	}
	width := idx.cfg.fp.BucketWidthNs
	if width <= 0 {
		width = int64(minHeartbeatBucketWidth)
	}
	cutoff := floorDiv(nowInfo.rel, width)
	epochStart := s.registryEpochValue()
	var closeTargets []heartbeatTarget
	var cleanupTargets []heartbeatTarget
	healthAnomaly := false
	rangeAnomaly := false
	reorderAnomaly := false
	for _, sh := range idx.shards {
		entries := idx.extractDueEntries(sh, cutoff)
		for _, entry := range entries {
			if idx.epoch != s.heartbeatEpoch.Load() {
				s.heartbeatIndexStale.Add(1)
				continue
			}
			cur, ok := s.clients.Get(entry.id)
			if !ok {
				s.heartbeatIndexStale.Add(1)
				continue
			}
			if cur == nil {
				cleanupTargets = append(cleanupTargets, heartbeatTarget{id: entry.id, client: nil})
				continue
			}
			token := cur.connState.RegistrationToken()
			if token == 0 || token != entry.token {
				s.heartbeatIndexStale.Add(1)
				if s.registryEpochValue() == epochStart {
					healthAnomaly = true
				}
				continue
			}
			if cur.connState.AuthEpoch() != entry.authEpoch {
				s.heartbeatIndexStale.Add(1)
				continue
			}
			res := s.heartbeatEvaluate(cur, nowInfo.wall, nowInfo.rel, idx.cfg)
			if res.cleanup {
				cleanupTargets = append(cleanupTargets, heartbeatTarget{id: entry.id, client: cur})
				continue
			}
			future, okFuture := safeAddInt64(nowInfo.rel, idx.cfg.fp.MaxTimeoutNs)
			if !okFuture {
				future = nowInfo.rel
			}
			if res.invalid || (res.mono && res.deadlineRel != math.MaxInt64 && !heartbeatDeadlineWithinRange(res.deadlineRel, nowInfo.rel, idx.cfg)) {
				rangeAnomaly = true
				entryCopy := &heartbeatEntry{id: entry.id, token: token, kind: heartbeatEntryKindFor(cur, res.isAuth), authEpoch: res.authEpoch, deadlineRel: future}
				s.reinsertIndexedOrStale(entryCopy, cur, true, nowInfo, false)
				continue
			}
			if res.skip {
				entryCopy := &heartbeatEntry{id: entry.id, token: token, kind: heartbeatEntryKindFor(cur, res.isAuth), authEpoch: res.authEpoch, deadlineRel: future}
				s.reinsertIndexedOrStale(entryCopy, cur, true, nowInfo, false)
				continue
			}
			if res.due {
				s.heartbeatIndexDue.Add(1)
				entryCopy := &heartbeatEntry{id: entry.id, token: token, kind: heartbeatEntryKindFor(cur, res.isAuth), authEpoch: res.authEpoch, deadlineRel: future}
				if s.reinsertIndexedOrStale(entryCopy, cur, true, nowInfo, false) {
					closeTargets = append(closeTargets, heartbeatTarget{id: entry.id, client: cur})
				} else if latest, okLatest := s.clients.Get(entry.id); okLatest && latest == cur && latest != nil {
					// 并发新条目已插入/索引变更：按最新客户端状态复核是否仍到期。
					resLatest := s.heartbeatEvaluate(latest, nowInfo.wall, nowInfo.rel, idx.cfg)
					if resLatest.due && !resLatest.cleanup && !resLatest.skip {
						closeTargets = append(closeTargets, heartbeatTarget{id: entry.id, client: latest})
					}
				}
				continue
			}
			if !res.mono {
				reorderAnomaly = true
				entryCopy := &heartbeatEntry{id: entry.id, token: token, kind: heartbeatEntryKindFor(cur, res.isAuth), authEpoch: res.authEpoch, deadlineRel: future}
				s.reinsertIndexedOrStale(entryCopy, cur, true, nowInfo, false)
				continue
			}
			entryCopy := &heartbeatEntry{id: entry.id, token: token, kind: heartbeatEntryKindFor(cur, res.isAuth), authEpoch: res.authEpoch, deadlineRel: res.deadlineRel}
			s.reinsertIndexedOrStale(entryCopy, cur, true, nowInfo, true)
		}
	}
	s.deliverHeartbeatCloseTargets(closeTargets)
	s.applyLegacyCleanupTargets(cleanupTargets)
	indexDur := s.heartbeatScanNowReal().Sub(scanStart).Nanoseconds()

	if rangeAnomaly || healthAnomaly || !s.heartbeatHealthCheck() {
		reason := "index_health"
		if rangeAnomaly {
			reason = "index_range"
		} else if healthAnomaly {
			reason = "index_token"
		}
		s.handleIndexFallback(hbCfg, nowInfo, reason)
		return
	}
	if reorderAnomaly {
		s.handleHeartbeatReorderAnomaly(hbCfg, nowInfo)
		return
	}
	if s.checkIndexPerfFallback(hbCfg, nowInfo, float64(indexDur)) {
		s.handleIndexFallback(hbCfg, nowInfo, "index_performance")
	}
}
