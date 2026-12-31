package ws

// 本文件实现 Server 级 opt-in writer 池（P0 骨架 + P1 有界批处理/慢消费者溢出）：
//   - 默认关闭：客户端仍使用每连接 writeLoop，不创建调度器/worker goroutine；
//   - 开启后：入队成功的 client 通过 per-client 原子状态机去重为单个 ready token，
//     由固定数量 worker 取得 client 单写所有权后按批消费 OutboxQueue；
//   - 批处理限制单 client 单次最多消费 writer_pool_batch_size 条/软时间片，未清空
//     则重新入 ready 队尾，避免热点 client 独占 worker；同 client 仍严格 FIFO/单写；
//   - 慢消费者：所有基础 worker 忙且存在 pending client、且某次任务超过软时间片时，
//     由 scheduler watchdog 按 writer_pool_overflow_workers 上限补临时 worker，空闲回收；
//   - 队列/预算/租约/关闭排空路径完全复用 Client 既有方法（claimInFlight ->
//     writeMessageTarget/WithDeadlineOn -> finishInFlight），池只负责调度唤醒。

import (
	"context"
	"errors"
	"io"
	"math/bits"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

const (
	writerPoolDefaultWorkers         = 4
	writerPoolMaxWorkers             = 64
	writerPoolDefaultBatchSize       = 32
	writerPoolMaxBatchSize           = 1024
	writerPoolDefaultOverflowWorkers = 4
	writerPoolMaxOverflowWorkers     = 32
	// writerPoolSoftSlice 是单次任务的调度软时间片：仅作为批处理让出与慢写溢出信号，
	// 不改变 socket write deadline / drainDeadline / writeTimeout 语义。
	writerPoolSoftSlice         = 100 * time.Millisecond
	writerPoolWatchdogPeriod    = 50 * time.Millisecond
	writerPoolOverflowIdleGrace = 50 * time.Millisecond
	writerPoolMaxShards         = 64
)

// writerPoolState 是 per-client 写调度状态机的原子状态。
// idle --入队/关闭调度且 CAS 成功--> scheduled --worker claim--> running；
// running --队列清空且无 dirty/closed--> idle；running --批处理/超时让出--> idle(重新排队)；
// running --关闭/错误/panic--> terminal。
type writerPoolState int32

const (
	writerPoolIdle writerPoolState = iota
	writerPoolScheduled
	writerPoolRunning
	writerPoolTerminal
)

// writerPoolToken 是 ready 队列中的 client 调度 token；epoch 防止陈旧 token 生效。
type writerPoolToken struct {
	client *Client
	epoch  uint64
}

const (
	writerPoolShardReadyInc   = uint64(1)
	writerPoolShardPendingInc = uint64(1) << 32
	writerPoolShardReadyMask  = writerPoolShardPendingInc - 1
	// 模 2^64 减法常量（^x+1 等价于 -x）。
	writerPoolShardReadySub = ^writerPoolShardReadyInc + 1
	writerPoolShardBothSub  = ^(writerPoolShardReadyInc | writerPoolShardPendingInc) + 1
)

// writerPoolShard 是一个分片 ready 队列：独立锁保护本地 ready 切片与去重 map，
// 使不同分片的 submit/worker 取 token 不再共享同一把全局锁。同一 client 始终映射到
// 同一分片，因此 per-client 去重与单写所有权语义不变。
// state 将低位 ready 内 token 数（含待清理陈旧 token，用于无锁空分片提示）与
// 高位 pending client 数打包为一个原子计数，减少热路径原子操作。
type writerPoolShard struct {
	mu     sync.Mutex
	ready  []writerPoolToken
	head   int
	queued map[*Client]uint64 // client -> 当前有效 token epoch（分片内去重）
	state  atomic.Uint64
}

// writerPoolScheduler 是 Server 生命周期的 opt-in writer 调度器：
// 固定 W 个 worker + 有界临时溢出 worker、按 client 分片去重的 ready 队列、
// 每个 client 同时最多一个有效 token。热路径计数均为原子操作，Stats 不获取调度锁。
type writerPoolScheduler struct {
	workers     int
	batchSize   int
	maxOverflow int

	shards    []writerPoolShard
	shardMask uint64

	// mu 仅保护生命周期状态（start/stop/stopped 与 overflow wg 预留）；热路径不触及。
	mu       sync.Mutex
	started  bool
	stopping atomic.Bool
	stopped  bool

	wake       chan struct{}
	overflowCh chan struct{}
	stopCh     chan struct{}
	stopDone   chan struct{}
	stopWait   sync.Once
	stopSignal sync.Once
	wg         sync.WaitGroup

	// 基础 worker 当前任务开始时间（纳秒，0 表示空闲），供 watchdog 判断慢写。
	taskStart []atomic.Int64

	// 轻量观测/调度计数（仅池路径，默认路径不触及；仅原子读写/有界 max）。
	wakes            atomic.Uint64
	staleTokens      atomic.Uint64
	coalesced        atomic.Uint64
	busyWorkers      atomic.Int64
	baseBusy         atomic.Int64
	overflowWorkers  atomic.Int64
	writes           atomic.Uint64
	writeNanos       atomic.Uint64
	writeMaxNanos    atomic.Int64
	writeHist        writerPoolLatencyHistogram
	waitNanos        atomic.Uint64
	waitMaxNanos     atomic.Int64
	waitHist         writerPoolLatencyHistogram
	writeErrors      atomic.Uint64
	writeCloseErrors atomic.Uint64
	writeTimeouts    atomic.Uint64
	panics           atomic.Uint64
	drainTimeouts    atomic.Uint64
	forceClosed      atomic.Uint64
	batchRequeues    atomic.Uint64
	slowWriters      atomic.Uint64
}

// normalizeWriterPoolWorkers 归一化 writer 池 worker 数。
func normalizeWriterPoolWorkers(workers int) int {
	if workers <= 0 {
		return writerPoolDefaultWorkers
	}
	if workers > writerPoolMaxWorkers {
		return writerPoolMaxWorkers
	}
	return workers
}

// normalizeWriterPoolBatchSize 归一化 writer 池批量大小。
func normalizeWriterPoolBatchSize(size int) int {
	if size <= 0 {
		return writerPoolDefaultBatchSize
	}
	if size > writerPoolMaxBatchSize {
		return writerPoolMaxBatchSize
	}
	return size
}

// normalizeWriterPoolOverflowWorkers 归一化调度器溢出上限：0 或负数（配置用 -1 显式禁用，
// 其它负数校验拒绝）明确表示不启用溢出，正数上限受 writerPoolMaxOverflowWorkers 约束。
// WSConfig.ApplyDefaults 会把配置层的 0 归一化为默认 4；配置 -1 保留并在此归一化为 0。
func normalizeWriterPoolOverflowWorkers(workers int) int {
	if workers <= 0 {
		return 0
	}
	if workers > writerPoolMaxOverflowWorkers {
		return writerPoolMaxOverflowWorkers
	}
	return workers
}

// writerPoolShardCount 根据 worker 数计算分片数。
func writerPoolShardCount(workers int) int {
	if workers < 1 {
		return 1
	}
	count := 1
	for count*2 <= workers && count < writerPoolMaxShards {
		count <<= 1
	}
	return count
}

// writerPoolClientShard 按客户端 ID 混合哈希选择分片。
func writerPoolClientShard(client *Client, mask uint64) int {
	// Client.ID 创建后不可变；乘法混合后取低位，使顺序 ID 均匀分布到各分片。
	x := uint64(client.ID) * 0x9e3779b97f4a7c15
	x ^= x >> 32
	return int(x & mask)
}

// newWriterPoolScheduler 创建 writer 池调度器并初始化分片队列。
func newWriterPoolScheduler(workers int, opts ...int) *writerPoolScheduler {
	batchSize := writerPoolDefaultBatchSize
	overflowWorkers := writerPoolDefaultOverflowWorkers
	if len(opts) > 0 {
		batchSize = opts[0]
	}
	if len(opts) > 1 {
		overflowWorkers = opts[1]
	}
	workers = normalizeWriterPoolWorkers(workers)
	batchSize = normalizeWriterPoolBatchSize(batchSize)
	overflowWorkers = normalizeWriterPoolOverflowWorkers(overflowWorkers)
	capHint := workers + overflowWorkers
	shardCount := writerPoolShardCount(workers)
	shards := make([]writerPoolShard, shardCount)
	perShard := (capHint + shardCount - 1) / shardCount
	for i := range shards {
		shards[i].ready = make([]writerPoolToken, 0, perShard)
		shards[i].queued = make(map[*Client]uint64, perShard)
	}
	return &writerPoolScheduler{
		workers:     workers,
		batchSize:   batchSize,
		maxOverflow: overflowWorkers,
		shards:      shards,
		shardMask:   uint64(shardCount - 1),
		wake:        make(chan struct{}, capHint),
		overflowCh:  make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		taskStart:   make([]atomic.Int64, workers),
	}
}

// start 启动固定数量基础 worker（及可选 watchdog）；仅在 Server 首次需要池时调用。
func (s *writerPoolScheduler) start() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.started || s.stopping.Load() {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.wg.Add(s.workers)
	if s.maxOverflow > 0 {
		s.wg.Add(1)
	}
	s.mu.Unlock()
	for i := 0; i < s.workers; i++ {
		go s.workerLoop(i, false)
	}
	if s.maxOverflow > 0 {
		go s.watchdog()
	}
}

// submit 非阻塞提交单个 client token；同 client 映射同一分片并按 client 去重，
// 仅在对应分片锁内追加，不因队列长度阻塞。
func (s *writerPoolScheduler) submit(token writerPoolToken) bool {
	if s == nil || token.client == nil {
		return false
	}
	sh := &s.shards[writerPoolClientShard(token.client, s.shardMask)]
	sh.mu.Lock()
	if s.stopping.Load() {
		sh.mu.Unlock()
		return false
	}
	// 分片内只在 ready 从空变为非空时唤醒一个 worker；worker 每弹出一个 token 后
	// 若发现分片仍有剩余 token 会补发唤醒，保证多 worker 并行且不丢唤醒。
	needWake := sh.state.Load()&writerPoolShardReadyMask == 0
	existing, ok := sh.queued[token.client]
	if ok && token.epoch <= existing {
		s.coalesced.Add(1)
		sh.mu.Unlock()
		return true
	}
	if ok {
		// 更新为更新 epoch 的 token；旧 token 在弹出时按分片 queued map 判为陈旧跳过。
		sh.queued[token.client] = token.epoch
		s.coalesced.Add(1)
		sh.ready = append(sh.ready, token)
		sh.state.Add(writerPoolShardReadyInc)
	} else {
		sh.queued[token.client] = token.epoch
		sh.ready = append(sh.ready, token)
		sh.state.Add(writerPoolShardReadyInc | writerPoolShardPendingInc)
	}
	sh.mu.Unlock()
	if needWake {
		s.signalWake()
	}
	s.signalOverflowCheck()
	return true
}

// signalWake 非阻塞唤醒调度协程。
func (s *writerPoolScheduler) signalWake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// signalOverflowCheck 非阻塞通知 watchdog 重新评估慢写溢出条件；未启用溢出时零开销。
func (s *writerPoolScheduler) signalOverflowCheck() {
	if s == nil || s.maxOverflow <= 0 {
		return
	}
	select {
	case s.overflowCh <- struct{}{}:
	default:
	}
}

// pendingCount 统计所有分片当前待处理客户端数。
func (s *writerPoolScheduler) pendingCount() int64 {
	var total int64
	for i := range s.shards {
		total += int64(s.shards[i].state.Load() >> 32)
	}
	return total
}

// popShardLocked 在持有分片锁时弹出一个有效 token；陈旧 token 会被跳过并清理。
func (s *writerPoolScheduler) popShardLocked(sh *writerPoolShard) (writerPoolToken, bool) {
	for len(sh.ready) > sh.head {
		token := sh.ready[sh.head]
		sh.ready[sh.head] = writerPoolToken{}
		sh.head++
		if sh.head >= 64 && sh.head*2 >= len(sh.ready) {
			n := copy(sh.ready, sh.ready[sh.head:])
			clear(sh.ready[n:])
			sh.ready = sh.ready[:n]
			sh.head = 0
		}
		if current, ok := sh.queued[token.client]; !ok || current != token.epoch {
			sh.state.Add(writerPoolShardReadySub)
			s.staleTokens.Add(1)
			continue
		}
		delete(sh.queued, token.client)
		sh.state.Add(writerPoolShardBothSub)
		if sh.head == len(sh.ready) {
			sh.ready = sh.ready[:0]
			sh.head = 0
		}
		return token, true
	}
	if sh.head > 0 {
		sh.ready = sh.ready[:0]
		sh.head = 0
	}
	return writerPoolToken{}, false
}

// tryPopShards 从 start 分片开始轮转扫描所有分片；空分片通过 state 低位 ready 计数跳过加锁。
func (s *writerPoolScheduler) tryPopShards(start int) (writerPoolToken, bool) {
	shards := s.shards
	n := len(shards)
	if n == 0 {
		return writerPoolToken{}, false
	}
	idx := start % n
	if idx < 0 {
		idx += n
	}
	for i := 0; i < n; i++ {
		sh := &shards[idx]
		if sh.state.Load()&writerPoolShardReadyMask > 0 {
			sh.mu.Lock()
			token, ok := s.popShardLocked(sh)
			remaining := sh.state.Load() & writerPoolShardReadyMask
			sh.mu.Unlock()
			if ok {
				if remaining > 0 {
					s.signalWake()
				}
				return token, true
			}
		}
		idx++
		if idx == n {
			idx = 0
		}
	}
	return writerPoolToken{}, false
}

// stopChClosed 报告调度器停止 channel 是否已关闭。
func (s *writerPoolScheduler) stopChClosed() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

// nextTokenFor 阻塞等待（基础 worker）或非阻塞轮询（溢出 worker）下一个有效 client token。
// start 为 worker 起始扫描分片索引，使多个 worker 分散竞争；stopCh 在停止屏障之后关闭，
// 关闭后不再可能有被接受的 token 追加，此时再做一次全分片终扫即可确认排空。
func (s *writerPoolScheduler) nextTokenFor(start int, overflow bool) (writerPoolToken, bool) {
	for {
		if token, ok := s.tryPopShards(start); ok {
			return token, true
		}
		if s.stopChClosed() {
			if token, ok := s.tryPopShards(start); ok {
				return token, true
			}
			return writerPoolToken{}, false
		}
		if overflow {
			// 溢出 worker 空闲后短暂保留以平滑突发 pending，超时无工作即退出回收。
			timer := time.NewTimer(writerPoolOverflowIdleGrace)
			select {
			case <-s.wake:
				timer.Stop()
				continue
			case <-s.stopCh:
				timer.Stop()
				continue
			case <-timer.C:
				return writerPoolToken{}, false
			}
		}
		select {
		case <-s.wake:
		case <-s.stopCh:
		}
	}
}

// workerLoop 是基础/溢出 worker 主循环：每次取得一个 client 的独占写所有权并处理一批；
// 单 client 任务 panic 在 runPoolWriter 内隔离，worker 继续服务其他 client。
func (s *writerPoolScheduler) workerLoop(index int, overflow bool) {
	defer s.wg.Done()
	if overflow {
		defer func() {
			s.overflowWorkers.Add(-1)
			// 溢出额度释放后立即通知 watchdog 重新评估，避免慢写积压时额度长期空置。
			s.signalOverflowCheck()
		}()
	}
	scope := &callbackScope{}
	gid := scope.goroutineID()
	for {
		token, ok := s.nextTokenFor(index, overflow)
		if !ok {
			return
		}
		s.runToken(index, overflow, token, gid)
	}
}

// runToken 执行一个调度令牌对应的客户端批处理写入。
func (s *writerPoolScheduler) runToken(index int, overflow bool, token writerPoolToken, gid uint64) {
	c := token.client
	if c == nil {
		return
	}
	if c.writerPoolEpoch.Load() != token.epoch {
		s.staleTokens.Add(1)
		return
	}
	if !c.writerPoolState.CompareAndSwap(int32(writerPoolScheduled), int32(writerPoolRunning)) {
		s.staleTokens.Add(1)
		return
	}
	if queuedAt := c.writerPoolQueuedAt.Swap(0); queuedAt > 0 {
		if wait := time.Now().UnixNano() - queuedAt; wait > 0 {
			s.recordWait(wait)
		}
	}
	s.wakes.Add(1)
	c.writerPoolDirty.Store(false)
	if !overflow && index >= 0 && index < len(s.taskStart) {
		s.taskStart[index].Store(time.Now().UnixNano())
		s.baseBusy.Add(1)
		s.signalOverflowCheck()
		defer func() {
			s.baseBusy.Add(-1)
			if index < len(s.taskStart) {
				s.taskStart[index].Store(0)
			}
		}()
	}
	s.busyWorkers.Add(1)
	defer s.busyWorkers.Add(-1)
	c.runPoolWriter(gid)
}

// watchdog 事件驱动地检查慢写溢出条件，仅在启用溢出上限时随池启动：
// 仅在存在 pending、全部基础 worker 忙且最老任务接近/达到软时间片时设置一次性 timer；
// 空闲或溢出已达上限时阻塞等待 enqueue/任务开始/溢出退出通知，不再固定 50ms 轮询。
func (s *writerPoolScheduler) watchdog() {
	defer s.wg.Done()
	var timer *time.Timer
	var timerC <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		delay := s.maybeSpawnOverflow()
		if delay > 0 {
			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}
			timerC = timer.C
		} else {
			if timer != nil {
				timer.Stop()
			}
			timerC = nil
		}
		select {
		case <-s.stopCh:
			return
		case <-s.overflowCh:
		case <-timerC:
		}
	}
}

// maybeSpawnOverflow 评估慢写溢出条件并在到达软时间片后按上限补充一个溢出 worker；
// 返回下一次需要再次评估的等待时间（0 表示无需定时器，仅等待事件通知）。
func (s *writerPoolScheduler) maybeSpawnOverflow() time.Duration {
	if s == nil || s.maxOverflow <= 0 {
		return 0
	}
	delay, spawn := s.overflowCheck()
	if !spawn {
		return delay
	}
	s.spawnOverflowWorker()
	// 保持原 watchdog 周期节拍逐个补位；额度已满则等待溢出退出通知。
	if s.overflowWorkers.Load() < int64(s.maxOverflow) {
		return writerPoolWatchdogPeriod
	}
	return 0
}

// overflowCheck 评估是否应立即补充溢出 worker，或返回距离最老基础任务达到软时间片的剩余等待。
func (s *writerPoolScheduler) overflowCheck() (time.Duration, bool) {
	if s.maxOverflow <= 0 || s.stopping.Load() || s.pendingCount() <= 0 || s.baseBusy.Load() < int64(s.workers) {
		return 0, false
	}
	if s.overflowWorkers.Load() >= int64(s.maxOverflow) {
		return 0, false
	}
	now := time.Now().UnixNano()
	oldest := int64(0)
	for i := range s.taskStart {
		if start := s.taskStart[i].Load(); start > 0 && (oldest == 0 || start < oldest) {
			oldest = start
		}
	}
	if oldest == 0 {
		return 0, false
	}
	if delay := oldest + int64(writerPoolSoftSlice) - now; delay > 0 {
		return time.Duration(delay), false
	}
	return 0, true
}

// spawnOverflowWorker 在锁内预留溢出额度并登记 wg，避免与 stop 的 Wait 发生 Add/Wait 竞态。
func (s *writerPoolScheduler) spawnOverflowWorker() {
	s.mu.Lock()
	if s.stopping.Load() || s.maxOverflow <= 0 || s.overflowWorkers.Load() >= int64(s.maxOverflow) {
		s.mu.Unlock()
		return
	}
	s.overflowWorkers.Add(1)
	s.wg.Add(1)
	s.mu.Unlock()
	go s.workerLoop(s.workers+int(s.overflowWorkers.Load()), true)
}

// recordWait 记录一次调度等待耗时到直方图与统计。
func (s *writerPoolScheduler) recordWait(waitNanos int64) {
	if waitNanos <= 0 {
		return
	}
	s.waitNanos.Add(uint64(waitNanos))
	updateAtomicMax(&s.waitMaxNanos, waitNanos)
	s.waitHist.record(uint64(waitNanos))
}

// recordWrite 记录一次写入耗时到直方图与统计。
func (s *writerPoolScheduler) recordWrite(d time.Duration) {
	nanos := d.Nanoseconds()
	if nanos < 0 {
		nanos = 0
	}
	s.writes.Add(1)
	s.writeNanos.Add(uint64(nanos))
	updateAtomicMax(&s.writeMaxNanos, nanos)
	s.writeHist.record(uint64(nanos))
	if d >= writerPoolSoftSlice {
		s.slowWriters.Add(1)
	}
}

// recordWriteError 记录一次写错误统计。
func (s *writerPoolScheduler) recordWriteError(err error) {
	s.recordWriteErrorWithClose(err, false)
}

// isWriterPoolPeerCloseError 识别明确的对端关闭类写错误（broken pipe/reset/aborted/
// close sent/closed pipe）；这类错误即使本端读循环尚未标记客户端关闭，也属于连接收尾事件。
func isWriterPoolPeerCloseError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, websocket.ErrCloseSent) ||
		errors.Is(err, io.ErrClosedPipe)
}

// isWriterPoolLocalClosedError 识别本端连接已关闭/EOF 类错误；仅在客户端已进入关闭
// 窗口时归关闭类，避免把活跃客户端上的本地关闭异常静默归类。
func isWriterPoolLocalClosedError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF)
}

// recordWriteErrorWithClose 记录一次池路径写失败：writeErrors 始终累计总数（含关闭窗口）；
// 当错误非超时且客户端已处于关闭中/已关闭时，额外计入 writeCloseErrors 子集，
// 供调用方以 writeErrors-writeCloseErrors 作为活跃阶段写失败门禁。超时不计入关闭子集。
func (s *writerPoolScheduler) recordWriteErrorWithClose(err error, closing bool) {
	if err == nil {
		return
	}
	s.writeErrors.Add(1)
	if isWriterPoolTimeoutError(err) {
		s.writeTimeouts.Add(1)
		return
	}
	if closing {
		s.writeCloseErrors.Add(1)
	}
}

// isWriterPoolTimeoutError 判断错误是否为网络超时错误。
func isWriterPoolTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errWriteDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeoutErr interface{ Timeout() bool }
	return errors.As(err, &timeoutErr) && timeoutErr.Timeout()
}

// writerPoolLatencyHistogram 是 writer 池写完成与排队等待耗时的固定大小无锁近似直方图：
//   - 0..3ns 精确分桶（索引 0..3）；
//   - 4ns..2^40ns 每倍频程 4 个子桶（线性近似对数桶），桶数固定、无锁、热路径仅一次原子加；
//   - 2^40ns（约 18 分钟）及以上进入单个溢出桶；量位查询使用桶中点近似，
//     桶内最大相对误差约 1/8（12.5%），溢出桶使用观测到的最大值近似。
const (
	writerPoolHistExactBuckets = 4
	writerPoolHistMaxMSB       = 39 // 覆盖最大值 < 2^40 ns
	writerPoolHistOctaves      = writerPoolHistMaxMSB - 1
	writerPoolHistBuckets      = writerPoolHistExactBuckets + writerPoolHistOctaves*4
	writerPoolHistOverflow     = writerPoolHistBuckets
	writerPoolHistSlots        = writerPoolHistBuckets + 1
)

// writerPoolLatencyHistogram 是固定桶延迟直方图。
type writerPoolLatencyHistogram struct {
	buckets [writerPoolHistSlots]atomic.Uint64
}

// writerPoolHistogramIndex 将观测值映射到直方图桶索引。
func writerPoolHistogramIndex(v uint64) int {
	if v < writerPoolHistExactBuckets {
		return int(v)
	}
	msb := bits.Len64(v) - 1
	if msb > writerPoolHistMaxMSB {
		return writerPoolHistOverflow
	}
	sub := int((v >> uint(msb-2)) & 3)
	return writerPoolHistExactBuckets + (msb-2)*4 + sub
}

// record 向直方图对应桶累加一次观测。
func (h *writerPoolLatencyHistogram) record(v uint64) {
	h.buckets[writerPoolHistogramIndex(v)].Add(1)
}

// writerPoolHistogramBucketApprox 返回桶的代表值（纳秒）：精确桶返回自身，
// 对数子桶返回区间中点，溢出桶使用 maxObserved（不足下界时退回 2^40ns）。
func writerPoolHistogramBucketApprox(idx int, maxObserved uint64) uint64 {
	if idx < writerPoolHistExactBuckets {
		return uint64(idx)
	}
	if idx >= writerPoolHistOverflow {
		const lower = uint64(1) << (writerPoolHistMaxMSB + 1)
		if maxObserved > lower {
			return maxObserved
		}
		return lower
	}
	rel := idx - writerPoolHistExactBuckets
	octave := rel / 4
	sub := rel % 4
	msb := 2 + octave
	shift := uint(msb - 2)
	low := uint64(4+sub) << shift
	width := uint64(1) << shift
	return low + width/2
}

// writerPoolHistogramRank 计算分位点对应的目标排名。
func writerPoolHistogramRank(total uint64, q int) uint64 {
	quot := total / 100
	rem := total % 100
	rank := quot*uint64(q) + (rem*uint64(q)+99)/100
	if rank == 0 {
		return 1
	}
	return rank
}

// writerPoolHistogramQuantile 按分位点从桶计数估算延迟。
func writerPoolHistogramQuantile(counts *[writerPoolHistSlots]uint64, total uint64, q int, maxObserved uint64) int64 {
	rank := writerPoolHistogramRank(total, q)
	var cum uint64
	for i := range counts {
		cum += counts[i]
		if cum >= rank {
			return writerPoolHistogramApproxAt(i, maxObserved)
		}
	}
	for i := len(counts) - 1; i >= 0; i-- {
		if counts[i] > 0 {
			return writerPoolHistogramApproxAt(i, maxObserved)
		}
	}
	return 0
}

// writerPoolHistogramApproxAt 根据桶索引与最大观测值估算边界值。
func writerPoolHistogramApproxAt(idx int, maxObserved uint64) int64 {
	approx := writerPoolHistogramBucketApprox(idx, maxObserved)
	if maxObserved > 0 && approx > maxObserved {
		approx = maxObserved
	}
	return writerPoolHistogramApproxInt64(approx)
}

// writerPoolHistogramApproxInt64 将 uint64 估算值安全转换为 int64。
func writerPoolHistogramApproxInt64(v uint64) int64 {
	const maxInt64 = uint64(1<<63 - 1)
	if v > maxInt64 {
		return int64(maxInt64)
	}
	return int64(v)
}

// quantiles 返回近似 p50/p95/p99（纳秒）；无样本时全为零。
func (h *writerPoolLatencyHistogram) quantiles(maxObserved uint64) (p50, p95, p99 int64) {
	if h == nil {
		return 0, 0, 0
	}
	var counts [writerPoolHistSlots]uint64
	var total uint64
	for i := range counts {
		counts[i] = h.buckets[i].Load()
		total += counts[i]
	}
	if total == 0 {
		return 0, 0, 0
	}
	p50 = writerPoolHistogramQuantile(&counts, total, 50, maxObserved)
	p95 = writerPoolHistogramQuantile(&counts, total, 95, maxObserved)
	p99 = writerPoolHistogramQuantile(&counts, total, 99, maxObserved)
	return p50, p95, p99
}

// updateAtomicMax 以 CAS 更新原子最大值。
func updateAtomicMax(dst *atomic.Int64, v int64) {
	for {
		old := dst.Load()
		if v <= old {
			return
		}
		if dst.CompareAndSwap(old, v) {
			return
		}
	}
}

// stop 标记停止接收新 token 并在 ctx 约束内有界等待 worker（含溢出/watchdog）排空退出。
// 可重复调用（Stop 重试语义）；第一次调用后 ready 队列仍由 worker 收尾。
func (s *writerPoolScheduler) stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.stopSignal.Do(func() {
		// 先置 stopping 阻止新的 submit 追加；再逐个获取/释放分片锁作为停止屏障，
		// 等待所有已通过 stopping 检查的在途 submit 完成（避免已接受 token 丢失）。
		// stopCh 在屏障之后关闭：worker 观察到 stopCh 关闭后不会再出现新追加，
		// 其终扫可安全确认排空。
		s.mu.Lock()
		s.stopping.Store(true)
		s.mu.Unlock()
		for i := range s.shards {
			s.shards[i].mu.Lock()
			s.shards[i].mu.Unlock()
		}
		close(s.stopCh)
	})
	s.stopWait.Do(func() {
		go func() {
			s.wg.Wait()
			s.mu.Lock()
			s.stopped = true
			s.mu.Unlock()
			close(s.stopDone)
		}()
	})
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		select {
		case <-s.stopDone:
			return nil
		default:
			return err
		}
	}
	select {
	case <-s.stopDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// wakeCount 返回调度器累计唤醒次数。
func (s *writerPoolScheduler) wakeCount() uint64 {
	if s == nil {
		return 0
	}
	return s.wakes.Load()
}

// isStopped 报告调度器是否已停止。
func (s *writerPoolScheduler) isStopped() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	return stopped
}

// writerPoolStatsSnapshot 是调度器无锁原子快照，供 Server.Stats 导出。
type writerPoolStatsSnapshot struct {
	workers          int
	busyWorkers      int
	pendingClients   int
	activeClients    int
	overflowWorkers  int
	wakes            uint64
	coalesced        uint64
	writes           uint64
	writeNanos       uint64
	writeMaxNanos    int64
	writeP50Nanos    int64
	writeP95Nanos    int64
	writeP99Nanos    int64
	waitNanos        uint64
	waitMaxNanos     int64
	waitP50Nanos     int64
	waitP95Nanos     int64
	waitP99Nanos     int64
	writeErrors      uint64
	writeCloseErrors uint64
	writeTimeouts    uint64
	panics           uint64
	drainTimeouts    uint64
	forceClosed      uint64
	batchRequeues    uint64
	slowWriters      uint64
}

// snapshot 生成 writer 池调度器指标快照。
func (s *writerPoolScheduler) snapshot() writerPoolStatsSnapshot {
	if s == nil {
		return writerPoolStatsSnapshot{}
	}
	busy := int(s.busyWorkers.Load())
	pending := int(s.pendingCount())
	active := busy + pending
	if active < 0 {
		active = 0
	}
	writeMax := s.writeMaxNanos.Load()
	waitMax := s.waitMaxNanos.Load()
	writeP50, writeP95, writeP99 := s.writeHist.quantiles(writerPoolHistogramObservedMax(writeMax))
	waitP50, waitP95, waitP99 := s.waitHist.quantiles(writerPoolHistogramObservedMax(waitMax))
	// 先读取 close 子集再读取 total，保证快照满足 closeErrors <= writeErrors（避免减法下溢）。
	writeCloseErrors := s.writeCloseErrors.Load()
	writeErrors := s.writeErrors.Load()
	return writerPoolStatsSnapshot{
		workers:          s.workers,
		busyWorkers:      busy,
		pendingClients:   pending,
		activeClients:    active,
		overflowWorkers:  int(s.overflowWorkers.Load()),
		wakes:            s.wakes.Load(),
		coalesced:        s.coalesced.Load(),
		writes:           s.writes.Load(),
		writeNanos:       s.writeNanos.Load(),
		writeMaxNanos:    writeMax,
		writeP50Nanos:    writeP50,
		writeP95Nanos:    writeP95,
		writeP99Nanos:    writeP99,
		waitNanos:        s.waitNanos.Load(),
		waitMaxNanos:     waitMax,
		waitP50Nanos:     waitP50,
		waitP95Nanos:     waitP95,
		waitP99Nanos:     waitP99,
		writeErrors:      writeErrors,
		writeCloseErrors: writeCloseErrors,
		writeTimeouts:    s.writeTimeouts.Load(),
		panics:           s.panics.Load(),
		drainTimeouts:    s.drainTimeouts.Load(),
		forceClosed:      s.forceClosed.Load(),
		batchRequeues:    s.batchRequeues.Load(),
		slowWriters:      s.slowWriters.Load(),
	}
}

// writerPoolHistogramObservedMax 将最大观测值安全转换为 uint64。
func writerPoolHistogramObservedMax(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

// ensureWriterPool 按 Server 配置 opt-in 懒创建调度器；仅在 WriterPoolEnabled=true 时创建。
func (ws *Server) ensureWriterPool(workers int, opts ...int) *writerPoolScheduler {
	if ws == nil {
		return nil
	}
	batchSize := writerPoolDefaultBatchSize
	overflowWorkers := writerPoolDefaultOverflowWorkers
	if len(opts) > 0 {
		batchSize = opts[0]
	}
	if len(opts) > 1 {
		overflowWorkers = opts[1]
	}
	ws.writerPoolMu.Lock()
	defer ws.writerPoolMu.Unlock()
	if ws.writerPool != nil {
		return ws.writerPool
	}
	if ws.configSnapshot() == nil {
		return nil
	}
	if cfg := ws.configSnapshot(); cfg == nil || !cfg.WriterPoolEnabled {
		return nil
	}
	if ws.isStoppingOrStopped() {
		return nil
	}
	pool := newWriterPoolScheduler(workers, batchSize, overflowWorkers)
	pool.start()
	ws.writerPool = pool
	ws.writerPoolView.Store(pool)
	return pool
}

// stopWriterPool 在 Stop 阶段有界关闭/join 已创建的池；未创建时零操作。
func (ws *Server) stopWriterPool(ctx context.Context) error {
	if ws == nil {
		return nil
	}
	ws.writerPoolMu.Lock()
	pool := ws.writerPool
	ws.writerPoolMu.Unlock()
	if pool == nil {
		return nil
	}
	return pool.stop(ctx)
}

// poolWriterUnavailable 报告池模式下写调度器是否已不可用（启动失败/写错误/panic 收敛为终端态）；
// 不可用时入队必须失败，避免消息进入无人消费的队列直至 Close 才释放。
func (c *Client) poolWriterUnavailable() bool {
	if c == nil || !c.writerPoolMode {
		return false
	}
	return writerPoolState(c.writerPoolState.Load()) == writerPoolTerminal
}

// startPoolWriter 在 sendOnce 内登记 Server 级调度器；不可用时以终端态收敛 writerDone。
func (c *Client) startPoolWriter() {
	if c == nil {
		return
	}
	if c.WSServer == nil {
		c.writerPoolState.Store(int32(writerPoolTerminal))
		c.signalWriterDone()
		return
	}
	pool := c.WSServer.ensureWriterPool(c.writerPoolWorkers, c.writerPoolBatchSize, c.writerPoolOverflowWorkers)
	if pool == nil {
		c.writerPoolState.Store(int32(writerPoolTerminal))
		c.signalWriterDone()
		return
	}
	c.writerPoolSched.Store(pool)
}

// schedulePoolWrite 将 client 从 idle CAS 到 scheduled 并提交一次 ready token；
// 已在 scheduled/running/terminal 时不重复提交，避免每消息唤醒。
func (c *Client) schedulePoolWrite() {
	if c == nil {
		return
	}
	pool := c.writerPoolSched.Load()
	if pool == nil {
		return
	}
	for {
		switch writerPoolState(c.writerPoolState.Load()) {
		case writerPoolIdle:
			if !c.writerPoolState.CompareAndSwap(int32(writerPoolIdle), int32(writerPoolScheduled)) {
				continue
			}
			epoch := c.writerPoolEpoch.Add(1)
			c.writerPoolQueuedAt.Store(time.Now().UnixNano())
			if pool.submit(writerPoolToken{client: c, epoch: epoch}) {
				return
			}
			c.writerPoolQueuedAt.Store(0)
			// 调度器已停止：不再回退每连接 writeLoop，直接收敛终端态。
			if c.writerPoolState.CompareAndSwap(int32(writerPoolScheduled), int32(writerPoolTerminal)) {
				c.signalWriterDone()
			}
			return
		case writerPoolScheduled, writerPoolRunning:
			// 入队发生在已调度/执行中：合并到已有唤醒，不重复提交 token。
			if pool != nil {
				pool.coalesced.Add(1)
			}
			return
		case writerPoolTerminal:
			return
		default:
			return
		}
	}
}

// notePoolEnqueue 在入队成功后置 dirty 并调度；默认关闭时零副作用。
func (c *Client) notePoolEnqueue() {
	if c == nil || !c.writerPoolMode {
		return
	}
	c.writerPoolDirty.Store(true)
	c.schedulePoolWrite()
}

// ensurePoolDrainScheduled 在 Close 关闭 closedCh 后保证池模式已有 writer 时存在收尾任务，
// 即使队列为空也由 worker 完成 drain 并 signalWriterDone。
func (c *Client) ensurePoolDrainScheduled() {
	if c == nil || !c.writerPoolMode || !c.writerStarted.Load() {
		return
	}
	c.schedulePoolWrite()
}

// poolClosed 报告客户端所属资源池是否已关闭。
func (c *Client) poolClosed() bool {
	if c == nil || c.closedCh == nil {
		return false
	}
	select {
	case <-c.closedCh:
		return true
	default:
		return false
	}
}

// writerPoolClosingForError 判断写失败发生时客户端是否已进入关闭窗口：closedCh 已关闭、
// 异步关闭已启动、状态为 CLOSEING/CLOSED 或连接已因排空超时被强制关闭。
func (c *Client) writerPoolClosingForError() bool {
	if c == nil {
		return false
	}
	if c.poolClosed() || c.asyncCloseStarted.Load() || c.connForceClosed.Load() {
		return true
	}
	return c.isClosedStatus(c.getStatus())
}

// poolDrainDeadline 返回池关闭排空使用的总截止时间，语义与 drainSendQueue 一致。
func (c *Client) poolDrainDeadline() time.Time {
	if nano := c.drainDeadline.Load(); nano > 0 {
		return time.Unix(0, nano)
	}
	return time.Now().Add(clientDrainTimeout)
}

// runPoolWriter 在 worker 已取得 client 单写所有权（state=running）后按批消费队列。
// 单次最多消费 batchSize 条或 writerPoolSoftSlice 时间片；仍有工作时释放回 idle 并重新排队尾。
// 关闭路径同样按 batchSize/软时间片分块排空：每写一条受 drainDeadline 约束，达到上限且仍有
// 剩余时释放回 idle 重新排队，避免单个关闭中的慢 client 长时间独占基础 worker；队列清空、
// 写失败或到达排空截止后收敛终态并 signalWriterDone。panic 按 client 粒度 recover，
// 触发异步关闭并收敛 writerDone，连接不再回到池中可调度态。
func (c *Client) runPoolWriter(gid uint64) {
	if c == nil {
		return
	}
	sched := c.writerPoolSched.Load()
	batchSize := writerPoolDefaultBatchSize
	if sched != nil && sched.batchSize > 0 {
		batchSize = sched.batchSize
	}
	if gid != 0 {
		c.writerGoroutine.Store(gid)
	}
	terminal := false
	// panic 按 client 粒度收尾并置终态，确保 writerDone 必被唤醒且连接不再回到可调度池。
	defer func() {
		if r := recover(); r != nil {
			if sched != nil {
				sched.panics.Add(1)
			}
			c.recoverWriteLoop(r)
			terminal = true
		}
		if gid != 0 {
			c.writerGoroutine.Store(0)
		}
		if terminal {
			c.writerPoolState.Store(int32(writerPoolTerminal))
			c.signalWriterDone()
		}
	}()
	target := c.snapshotWriterWriteTarget()
	taskStart := time.Now()
	processed := 0
	var drainDeadline time.Time

	for {
		// 达到批量上限或软时间片后主动让出 worker：若队列仍非空/有 dirty 标记/池已关闭则重新排队。
		if processed >= batchSize || (processed > 0 && time.Since(taskStart) >= writerPoolSoftSlice) {
			if c.poolClosed() && c.sendCh.Len() == 0 {
				terminal = true
				return
			}
			if c.writerPoolState.CompareAndSwap(int32(writerPoolRunning), int32(writerPoolIdle)) {
				hasMore := c.sendCh.Len() > 0
				dirty := c.writerPoolDirty.Load()
				closed := c.poolClosed()
				if hasMore || dirty || closed {
					if sched != nil && (hasMore || dirty) {
						sched.batchRequeues.Add(1)
					}
					c.schedulePoolWrite()
				}
				return
			}
			terminal = writerPoolState(c.writerPoolState.Load()) == writerPoolTerminal
			return
		}
		msg, ok := c.sendCh.TryDequeue()
		if ok {
			// 池关闭后转入受 drainDeadline 约束的分块排空；写失败或排空截止才收敛为终态。
			faultpoint.Trigger(faultpoint.PointWorkerWake)
			processed++
			if c.poolClosed() {
				if drainDeadline.IsZero() {
					drainDeadline = c.poolDrainDeadline()
				}
				if !c.drainQueuedMessage(msg, drainDeadline) {
					terminal = true
					return
				}
				continue
			}
			if !c.writeQueuedMessageTarget(msg, &target) {
				terminal = true
				return
			}
			continue
		}
		if c.poolClosed() {
			terminal = true
			return
		}
		// 队列暂空时尝试转 idle；若状态已被其他路径改为终态则直接退出，dirty/关闭仍需重新调度。
		if !c.writerPoolState.CompareAndSwap(int32(writerPoolRunning), int32(writerPoolIdle)) {
			terminal = writerPoolState(c.writerPoolState.Load()) == writerPoolTerminal
			return
		}
		if c.writerPoolDirty.Load() || c.poolClosed() {
			c.schedulePoolWrite()
		}
		return
	}
}
