package ws

// 本文件实现 opt-in 空间异步广播（7a）：配置归一化、任务/结果状态机、
// 有界 hub/coordinator/shard worker 调度、生命周期与统计。默认关闭，旧同步广播不受影响。

import (
	"context"
	"errors"
	"github.com/jiaqinglv/wsx/internal/broadcast"
	"github.com/jiaqinglv/wsx/internal/broadcaststate"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/protocol"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== 7a 空间异步广播配置/常量 ====================

// 根包保留的空间异步广播默认值/上限别名（完整归一化规则与说明见 internal/broadcast）：
// 配置字段为 0 使用默认值；显式配置必须落在 [1, max*] 内，超上限按上限钳制；
// SpaceBroadcastAsyncEnabled 默认 false，未启用时不创建 worker/队列。
const (
	// defaultSpaceBroadcastAuthWorkers：7b 认证执行器默认槽位数（配置 0 时生效）。
	defaultSpaceBroadcastAuthWorkers = broadcast.DefaultAuthWorkers
	// defaultSpaceBroadcastAuthTimeout：7b 单次认证回调默认超时秒数（配置 0 时生效）。
	defaultSpaceBroadcastAuthTimeout = broadcast.DefaultAuthTimeout
	// maxSpaceBroadcastWorkers：广播 worker/分片数合法上限。
	maxSpaceBroadcastWorkers = broadcast.MaxWorkers
	// maxSpaceBroadcastQueueSize：最大活动广播任务数合法上限。
	maxSpaceBroadcastQueueSize = broadcast.MaxQueueSize
	// maxSpaceBroadcastQueueBytes：任务 payload 总字节合法上限（1GiB）。
	maxSpaceBroadcastQueueBytes = broadcast.MaxQueueBytes
	// maxSpaceBroadcastMaxSpaces：活动 Space coordinator 数合法上限。
	maxSpaceBroadcastMaxSpaces = broadcast.MaxMaxSpaces
	// maxSpaceBroadcastMaxErrorSamples：BroadcastResult 错误样本数合法上限。
	maxSpaceBroadcastMaxErrorSamples = broadcast.MaxMaxErrorSamples
	// maxSpaceBroadcastAuthWorkers：7b 认证执行器槽位数合法上限。
	maxSpaceBroadcastAuthWorkers = broadcast.MaxAuthWorkers
	// maxSpaceBroadcastAuthTimeoutSeconds：7b 单次认证回调超时秒数合法上限。
	maxSpaceBroadcastAuthTimeoutSeconds = broadcast.MaxAuthTimeoutSeconds
)

// spaceBroadcastConfig 为构造期快照后的有效空间异步广播配置。
type spaceBroadcastConfig struct {
	workers         int
	queueSize       int
	queueBytes      int64
	maxSpaces       int
	maxErrorSamples int
	authWorkers     int
	authTimeout     time.Duration
	batchSize       int
}

// normalizeSpaceBroadcastConfig 将手工构造/未 ApplyDefaults 配置归一为有效值。
func normalizeSpaceBroadcastConfig(cfg *WSConfig) spaceBroadcastConfig {
	var workers, queueSize, maxSpaces, maxErrorSamples, authWorkers, authTimeout int
	var queueBytes int64
	if cfg != nil {
		workers = cfg.SpaceBroadcastWorkers
		queueSize = cfg.SpaceBroadcastQueueSize
		queueBytes = cfg.SpaceBroadcastQueueBytes
		maxSpaces = cfg.SpaceBroadcastMaxSpaces
		maxErrorSamples = cfg.SpaceBroadcastMaxErrorSamples
		authWorkers = cfg.SpaceBroadcastAuthWorkers
		authTimeout = cfg.SpaceBroadcastAuthTimeoutSeconds
	}
	out := broadcast.NormalizeConfig(workers, queueSize, queueBytes, maxSpaces, maxErrorSamples, authWorkers, authTimeout)
	return spaceBroadcastConfig{
		workers:         out.Workers,
		queueSize:       out.QueueSize,
		queueBytes:      out.QueueBytes,
		maxSpaces:       out.MaxSpaces,
		maxErrorSamples: out.MaxErrorSamples,
		authWorkers:     out.AuthWorkers,
		authTimeout:     out.AuthTimeout,
		batchSize:       broadcast.DefaultBatchSize,
	}
}

// ==================== 导出结果/任务类型 ====================

// BroadcastResult 描述一次异步空间广播任务的收件人最终决策结果。
// 收件人桶互斥求和等于 Recipients；任务完成/取消前未生成快照时各计数均为 0。
type BroadcastResult struct {
	// Recipients 本次广播的收件人总数。
	Recipients int
	// Enqueued 成功入队的收件人数。
	Enqueued int
	// Skipped 跳过发送的收件人数。
	Skipped int
	// Failed 发送或决策失败的收件人数。
	Failed int
	// Deleted 因空间删除而失败的收件人数。
	Deleted int
	// Canceled 因任务取消未处理的收件人数。
	Canceled int
	// Samples 失败收件人的错误样本（最多 maxErrorSamples 条）。
	Samples []*BroadcastRecipientError
	// Omitted 因样本上限被省略的错误数。
	Omitted int
}

// broadcastTask 是 BroadcastTask 的包内别名。
type broadcastTask = BroadcastTask

// BroadcastTask 表示一次已接纳的异步空间广播任务。
// Wait 返回完成结果（入队/跳过/拒绝决策全部结束，不代表网络写出）；
// Cancel 幂等停止未处理批次但不撤回已入队消息。
type BroadcastTask struct {
	hub             *spaceBroadcastHub
	hubTask         *broadcaststate.Task[*Space]
	server          *Server
	space           *Space
	ctx             context.Context
	payloadBytes    int64
	submittedAt     time.Time
	submittedAtSet  bool
	startedAt       time.Time
	maxSamples      int
	messageType     int
	data            []byte
	typedType       ClientMessageType
	typedPayload    []byte
	v2Frame         []byte
	v2Budget        *frameBudget
	requireAuth     bool
	frame           *frameBudget
	owned           *sharedPayloadOwner
	done            chan struct{}
	abortCh         chan struct{}
	abortOnce       sync.Once
	cancelRequested atomic.Bool
	stopRequested   atomic.Bool
	deleteRequested atomic.Bool
	authUnsupported atomic.Bool

	authBound   bool
	authFunc    SpaceAuth
	authVersion uint64

	// authCallbacksMu 保护 authCallbacks（执行中回调 gid 计数）与 authReqs（未决认证请求登记）；
	// 两表仅做短临界区映射操作，不嵌套其他锁。
	authCallbacksMu sync.Mutex
	authCallbacks   map[uint64]int
	authReqs        map[*broadcastAuthRequest]struct{}

	mu                 sync.Mutex
	finished           bool
	finishing          bool
	dispatchComplete   bool
	snapshotStarted    bool
	snapshotTaken      bool
	snapshotMembers    []spaceMember
	dispatchBuf        *broadcastDispatchBuf
	pendingBatches     int
	outstandingBatches int
	pendingAuth        int
	result             BroadcastResult
	samples            []*BroadcastRecipientError
	sampleBuf          [4]*BroadcastRecipientError
	fatalErr           error
	err                error
}

// Wait 等待任务完成或 wait ctx 结束。已完成任务优先返回结果（即使 wait ctx 已取消）；
// 未完成时 wait ctx 取消/超时仅返回 (nil, ctx.Err())，不取消任务。
func (t *BroadcastTask) Wait(ctx context.Context) (*BroadcastResult, error) {
	if t == nil || t.done == nil {
		return nil, ErrInvalidMessage
	}
	if t.hasAuthCallbacks() && t.inAuthCallback(currentGoroutineID()) {
		return nil, ErrWouldBlock
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-t.done:
		return t.snapshotResult()
	default:
	}
	select {
	case <-t.done:
		return t.snapshotResult()
	case <-ctx.Done():
		select {
		case <-t.done:
			return t.snapshotResult()
		default:
			return nil, ctx.Err()
		}
	}
}

// Cancel 幂等取消任务：停止未处理批次并计入 Canceled；已入队消息不撤回，已完成任务无操作。
func (t *BroadcastTask) Cancel() {
	if t == nil || t.hub == nil {
		return
	}
	t.mu.Lock()
	if t.finished || t.cancelRequested.Load() {
		t.mu.Unlock()
		return
	}
	t.cancelRequested.Store(true)
	claim := false
	if !t.snapshotStarted && !t.finishing && !t.finished {
		t.finishing = true
		claim = true
	}
	t.mu.Unlock()
	t.requestAbort()
	if claim {
		t.hub.finishClaimed(t)
	}
}

// 生成广播任务的不可变结果快照（含收件人分类计数与错误样本）。
func (t *BroadcastTask) snapshotResult() (*BroadcastResult, error) {
	t.mu.Lock()
	res := t.result
	if len(t.samples) > 0 {
		res.Samples = append([]*BroadcastRecipientError(nil), t.samples...)
	} else {
		res.Samples = nil
	}
	err := t.err
	t.mu.Unlock()
	return &res, err
}

// hasAuthCallbacks 快速判断任务是否有活动认证回调记录，避免无认证任务的 Wait
// 每次都解析 goroutine ID（runtime.Stack）；若当前 goroutine 正执行本任务回调，
// 其 gid 在进入回调前已登记，故 map 为空时可安全跳过当前 goroutine 判定。
func (t *BroadcastTask) hasAuthCallbacks() bool {
	if t == nil {
		return false
	}
	t.authCallbacksMu.Lock()
	has := len(t.authCallbacks) > 0
	t.authCallbacksMu.Unlock()
	return has
}

// 请求中止广播任务：通过 sync.Once 关闭 abortCh，唤醒等待中的认证/派发路径；
// 同步收敛本任务所有未决认证请求（调用方均不持有 task.mu/authCallbacksMu）。
func (t *BroadcastTask) requestAbort() {
	if t == nil {
		return
	}
	t.abortOnce.Do(func() {
		if t.abortCh != nil {
			close(t.abortCh)
		}
	})
	t.abortAuthRequests()
}

// 记录单收件人发送结果并在线程安全的 task 状态中聚合。
func (t *BroadcastTask) recordOutcome(status asyncSendStatus, clientID int64, err error) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.addOutcomeLocked(status, clientID, err)
	t.mu.Unlock()
}

// 在持有 task.mu 时累计结果分类与错误样本（受样本上限约束）。
func (t *broadcastTask) addOutcomeLocked(status asyncSendStatus, clientID int64, err error) {
	switch status {
	case asyncSendEnqueued:
		t.result.Enqueued++
	case asyncSendSkipped:
		t.result.Skipped++
	case asyncSendFailed:
		t.result.Failed++
	case asyncSendDeleted:
		t.result.Deleted++
	case asyncSendCanceled:
		t.result.Canceled++
	default:
		t.result.Failed++
		status = asyncSendFailed
	}
	if status == asyncSendFailed || status == asyncSendDeleted || status == asyncSendCanceled {
		if len(t.samples) < t.maxSamples {
			if err == nil {
				switch status {
				case asyncSendDeleted:
					err = ErrSpaceDeleted
				case asyncSendCanceled:
					err = ErrBroadcastCanceled
				default:
					err = errBroadcastRecipientFailed
				}
			}
			if t.samples == nil {
				t.samples = t.sampleBuf[:0]
			}
			t.samples = append(t.samples, NewBroadcastRecipientError(clientID, err))
		}
	}
}

// 返回任务中止原因对应的状态码、是否处于已请求中止状态与示例错误。
func (t *broadcastTask) abortedOutcome() (asyncSendStatus, bool, error) {
	if t == nil {
		return 0, false, nil
	}
	if t.deleteRequested.Load() {
		return asyncSendDeleted, true, ErrSpaceDeleted
	}
	if t.stopRequested.Load() {
		return asyncSendCanceled, true, ErrServerClosed
	}
	if t.cancelRequested.Load() {
		return asyncSendCanceled, true, ErrBroadcastCanceled
	}
	if t.authUnsupported.Load() {
		return asyncSendFailed, true, ErrSpaceBroadcastAuthUnsupported
	}
	if t.ctx != nil {
		if err := broadcastContextErr(t.ctx); err != nil {
			return asyncSendCanceled, true, err
		}
	}
	return 0, false, nil
}

// broadcastContextErr 读取 ctx.Err()；Background/TODO 恒为 nil 走快速路径。
func broadcastContextErr(ctx context.Context) error {
	if ctx == nil || ctx == context.Background() || ctx == context.TODO() {
		return nil
	}
	return ctx.Err()
}

// ==================== hub / coordinator / 队列 ====================

// broadcastJob 是异步广播 worker 队列中的调度单元。
type broadcastJob struct {
	space *Space
	batch *broadcastBatch
}

// broadcastBatch 是一次广播任务处理中的成员批次。
type broadcastBatch struct {
	task    *broadcastTask
	members []spaceMember
	shard   int
}

// maxBroadcastShards 与配置上限一致，用于在池化缓冲区中内联分片计数/批次数组。
const maxBroadcastShards = maxSpaceBroadcastWorkers

// broadcastDispatchBuf 复用单次派发的成员快照/分片成员/批次外壳，避免每任务大量
// slice 与 batch 指针分配；归还在任务终态或最后一个批次完成之后（锁外执行）。
type broadcastDispatchBuf struct {
	members      []spaceMember
	shardMembers []spaceMember
	shardOf      []uint8
	batches      [maxBroadcastShards]broadcastBatch
}

var broadcastDispatchBufPool = sync.Pool{
	New: func() any { return &broadcastDispatchBuf{} },
}

// acquireBroadcastDispatchBuf 从对象池获取广播分发缓冲。
func acquireBroadcastDispatchBuf() *broadcastDispatchBuf {
	b, _ := broadcastDispatchBufPool.Get().(*broadcastDispatchBuf)
	if b == nil {
		b = &broadcastDispatchBuf{}
	}
	return b
}

// releaseBroadcastDispatchBuf 清空并归还广播分发缓冲。
func releaseBroadcastDispatchBuf(b *broadcastDispatchBuf) {
	if b == nil {
		return
	}
	if cap(b.members) > 0 {
		clear(b.members[:cap(b.members)])
		if cap(b.members) > maxMemberBufCap {
			b.members = nil
		} else {
			b.members = b.members[:0]
		}
	}
	if cap(b.shardMembers) > 0 {
		clear(b.shardMembers[:cap(b.shardMembers)])
		if cap(b.shardMembers) > maxMemberBufCap {
			b.shardMembers = nil
		} else {
			b.shardMembers = b.shardMembers[:0]
		}
	}
	if cap(b.shardOf) > maxMemberBufCap {
		b.shardOf = nil
	} else if b.shardOf != nil {
		b.shardOf = b.shardOf[:0]
	}
	for i := range b.batches {
		b.batches[i] = broadcastBatch{}
	}
	broadcastDispatchBufPool.Put(b)
}

// partitionBatches 一次计数后按分片将成员写入池化平面缓冲，并为非空分片生成批次外壳。
func (b *broadcastDispatchBuf) partitionBatches(task *broadcastTask, members []spaceMember, w int) []broadcastBatch {
	if w <= 0 {
		if w == 0 && len(members) == 0 {
			return b.batches[:0]
		}
		// 保留既有语义：非法 worker 分片表/成员分片索引由上层 runJob recover 收敛为任务失败。
		panic("space broadcast: invalid worker shard count")
	}
	if w == 1 {
		// 单 worker 全部成员天然归属分片 0，直接引用快照切片避免整表复制。
		if len(members) == 0 {
			return b.batches[:0]
		}
		b.batches[0] = broadcastBatch{task: task, members: members, shard: 0}
		return b.batches[:1]
	}
	var countsStack [maxBroadcastShards]int
	var offsetsStack [maxBroadcastShards]int
	var posStack [maxBroadcastShards]int
	var counts, offsets, pos []int
	if w <= maxBroadcastShards {
		counts = countsStack[:w]
		offsets = offsetsStack[:w]
		pos = posStack[:w]
	} else {
		counts = make([]int, w)
		offsets = make([]int, w)
		pos = make([]int, w)
	}
	useIndex := w <= 256
	var shardOf []uint8
	if useIndex {
		if cap(b.shardOf) < len(members) {
			b.shardOf = make([]uint8, len(members))
		} else {
			b.shardOf = b.shardOf[:len(members)]
		}
		shardOf = b.shardOf
	}
	for i, m := range members {
		shard := spaceBroadcastShardForClient(m.id, w)
		counts[shard]++
		if useIndex {
			shardOf[i] = uint8(shard)
		}
	}
	total := 0
	for i := 0; i < w; i++ {
		offsets[i] = total
		pos[i] = total
		total += counts[i]
	}
	flat := b.shardMembers
	if cap(flat) < len(members) {
		flat = make([]spaceMember, len(members))
	} else {
		flat = flat[:len(members)]
	}
	b.shardMembers = flat
	for i, m := range members {
		var shard int
		if useIndex {
			shard = int(shardOf[i])
		} else {
			shard = spaceBroadcastShardForClient(m.id, w)
		}
		flat[pos[shard]] = m
		pos[shard]++
	}
	n := 0
	for shard := 0; shard < w; shard++ {
		if counts[shard] == 0 {
			continue
		}
		start := offsets[shard]
		b.batches[n] = broadcastBatch{task: task, members: flat[start : start+counts[shard]], shard: shard}
		n++
	}
	return b.batches[:n]
}

// spaceBroadcastHub 为 Server 私有异步广播 hub：协调器/任务/活跃预算/停止标志/统计/auth
// 由 internal/broadcaststate.Hub 单一持有；本适配层仅持有固定 worker/分片队列等调度状态。
// 锁序：h.mu（调度）-> broadcaststate.Hub.mu（叶锁），Hub 锁内不获取根包锁/回调/发送。
type spaceBroadcastHub struct {
	server *Server
	cfg    spaceBroadcastConfig
	hub    *broadcaststate.Hub[*Space]

	mu                sync.Mutex
	stoppingFlag      atomic.Bool
	started           bool
	workers           int
	workerGen         uint64
	retirePending     bool
	shardQueues       [][]broadcastJob
	shardQueueHeads   []int
	wakes             []chan struct{}
	dispatchNextShard int
	workersRunning    int
	workersDone       chan struct{}

	// 7b 认证执行器调度/超时状态（均由 h.mu 保护，不新增独立锁节点）：
	// authQueue 为固定 worker 池的 FIFO 待执行请求，authInFlight 统计已入队或执行中
	// 回调数（回调真实返回后递减），authTimeouts 为按 deadline 排序的集中超时轮，
	// authTimer 为唯一共享定时器。
	authQueue          []*broadcastAuthRequest
	authWake           chan struct{}
	authInFlight       int
	authWorkersRunning int
	authWorkersBusy    int
	authTimeouts       []*broadcastAuthRequest
	authTimer          *time.Timer
}

// ==================== 提交 API ====================

// SendAllSpaceAsync 异步广播对象消息到空间；旧同步 API 行为不变。
func (ws *Server) SendAllSpaceAsync(ctx context.Context, spaceName string, typ ClientMessageType, data any) (*BroadcastTask, error) {
	return ws.submitSpaceBroadcast(ctx, spaceName, 0, typ, data, false, false, nil, nil)
}

// SendAllSpaceBytesAsync 异步广播原始二进制 payload 到空间。
func (ws *Server) SendAllSpaceBytesAsync(ctx context.Context, spaceName string, data *[]byte) (*BroadcastTask, error) {
	return ws.submitSpaceBroadcast(ctx, spaceName, websocket.BinaryMessage, 0, nil, true, false, nil, nil, data)
}

// SendAllSpaceTextAsync 异步广播原始文本 payload 到空间。
func (ws *Server) SendAllSpaceTextAsync(ctx context.Context, spaceName string, data *[]byte) (*BroadcastTask, error) {
	return ws.submitSpaceBroadcast(ctx, spaceName, websocket.TextMessage, 0, nil, true, false, nil, nil, data)
}

// SendAllSpaceBytesOwnedAsync 以 opt-in 所有权移交语义异步广播二进制原始 payload。
// 契约：
//   - data 所有权在提交成功后移交给任务；所有收件人 writer 在写入完成/失败/丢弃/关闭后
//     释放各自租约，任务终止（完成/取消/删除/停止）释放基准引用；onRelease 在全部 writer
//     退出且任务终态后恰好调用一次（panic 隔离、锁外执行）。
//   - 提交失败（空间/配置/参数/排队/字节上限/停止）时 onRelease 也恰好调用一次。
//   - 任务取消/停止不撤回已入队消息：已入队 writer 退出后才释放，不会提前复用 payload。
func (ws *Server) SendAllSpaceBytesOwnedAsync(ctx context.Context, spaceName string, data []byte, onRelease func()) (*BroadcastTask, error) {
	return ws.submitSpaceBroadcast(ctx, spaceName, websocket.BinaryMessage, 0, nil, true, true, data, onRelease)
}

// SendAllSpaceTextOwnedAsync 以 opt-in 所有权移交语义异步广播文本原始 payload；
// 契约与 SendAllSpaceBytesOwnedAsync 完全一致。
func (ws *Server) SendAllSpaceTextOwnedAsync(ctx context.Context, spaceName string, data []byte, onRelease func()) (*BroadcastTask, error) {
	return ws.submitSpaceBroadcast(ctx, spaceName, websocket.TextMessage, 0, nil, true, true, data, onRelease)
}

// 校验空间/配置/负载并提交异步广播任务（7a/7b 入口）。
// isOwned 为显式所有权标志：ownedRaw/ownedOnRelease 按所有权移交处理原始 payload
// （不拷贝，失败路径在首个 defer 释放基准引用，nil 回调仍然走所有权路径）；
// 非所有权路径保持原拷贝行为。
func (ws *Server) submitSpaceBroadcast(ctx context.Context, spaceName string, rawMessageType int, typ ClientMessageType, data any, isRaw bool, isOwned bool, ownedRaw []byte, ownedOnRelease func(), rawData ...*[]byte) (task *BroadcastTask, err error) {
	var owned *sharedPayloadOwner
	if isOwned {
		// 所有权移交路径：提交成功由任务持有引用；失败返回且 task 未发布时由 base 引用兜底释放。
		owned = newSharedPayloadOwner(ownedOnRelease)
		defer func() {
			if task == nil {
				owned.releaseBase()
			}
		}()
	}
	if ws == nil {
		return nil, spaceNotFoundError()
	}
	if ws.isStoppingOrStopped() {
		return nil, ErrServerClosed
	}
	// 先快照空间注册表并做存在/删除预检，避免为已删除空间构建 payload。
	ws.spacesMu.RLock()
	var space *Space
	if spaces := ws.spaces; spaces != nil {
		space, _ = spaces.Get(spaceName)
	}
	ws.spacesMu.RUnlock()
	if space != nil && space.isDeleted() {
		return nil, spaceDeletedSendError()
	}
	cfg := ws.configSnapshot()
	if cfg == nil || !cfg.SpaceBroadcastAsyncEnabled {
		return nil, ErrSpaceBroadcastDisabled
	}
	if space == nil {
		return nil, newSpaceDeletedOrNotFoundError()
	}

	var payload []byte
	var messageType int
	var requireAuth bool
	var typedType ClientMessageType
	var typedPayload []byte
	if isRaw {
		// raw 路径：所有权模式直接复用调用方转移的切片；非所有权模式必须拷贝，防止提交后数据被篡改。
		if isOwned {
			messageType = rawMessageType
			if ownedRaw == nil {
				payload = []byte{}
			} else {
				payload = ownedRaw
			}
		} else {
			var ptr *[]byte
			if len(rawData) > 0 {
				ptr = rawData[0]
			}
			if ptr == nil {
				return nil, ErrInvalidMessage
			}
			messageType = rawMessageType
			if len(*ptr) > 0 {
				payload = append([]byte(nil), (*ptr)...)
			} else {
				payload = []byte{}
			}
		}
	} else {
		// 结构化消息先序列化 JSON，再封装为协议帧二进制负载。
		if typ == 0 {
			return nil, ErrInvalidMessage
		}
		sendM, err := space.marshalJSON(data)
		if err != nil {
			return nil, err
		}
		cm, err := NewSendMessage(typ, &sendM)
		if err != nil {
			return nil, err
		}
		messageType = websocket.BinaryMessage
		payload = *cm.Message
		typedType = typ
		typedPayload = sendM
	}
	// 提交前快照空间发送策略，避免提交后策略变更影响已在途任务的认证判断。
	policy := space.sendPolicy()
	requireAuth = policy.requireAuth
	if space.isDeleted() {
		return nil, spaceDeletedSendError()
	}

	h := ws.spaceBroadcastHubForUse()
	if ctx == nil {
		ctx = context.Background()
	}
	task = &BroadcastTask{
		hub:            h,
		server:         ws,
		space:          space,
		ctx:            ctx,
		payloadBytes:   int64(len(payload)),
		submittedAt:    time.Now(),
		submittedAtSet: true,
		maxSamples:     h.cfg.maxErrorSamples,
		messageType:    messageType,
		data:           payload,
		typedType:      typedType,
		typedPayload:   typedPayload,
		requireAuth:    requireAuth,
		owned:          owned,
		done:           make(chan struct{}),
		abortCh:        make(chan struct{}),
	}

	if h == nil || h.hub == nil {
		return nil, ErrSpaceBroadcastDisabled
	}
	// 在 hub 锁内完成停止检查与任务准入，确保与 Stop 竞态时不会重复记录拒绝或误启动 worker。
	h.mu.Lock()
	if h.stoppingFlag.Load() || ws.isStoppingOrStopped() {
		h.mu.Unlock()
		h.hub.RecordRejectedSubmit()
		return nil, ErrServerClosed
	}
	hubTask, submitErr := h.hub.SubmitWithValue(space, task.payloadBytes, task)
	if submitErr != nil {
		h.mu.Unlock()
		if errors.Is(submitErr, broadcaststate.ErrHubStopped) {
			return nil, ErrServerClosed
		}
		if errors.Is(submitErr, broadcaststate.ErrSpaceLimit) {
			return nil, ErrSpaceBroadcastSpaceLimit
		}
		if errors.Is(submitErr, broadcaststate.ErrQueueFull) {
			return nil, ErrSpaceBroadcastQueueFull
		}
		return nil, ErrQueuedBytesExceeded
	}
	task.mu.Lock()
	task.hubTask = hubTask
	task.mu.Unlock()
	// 首次提交时惰性启动 worker；按分片推入 job 后在锁外非阻塞唤醒对应 worker。
	if !h.started {
		h.startWorkersLocked()
	}
	shard := h.nextDispatchShardLocked()
	var wakeCh chan struct{}
	if h.pushJobLocked(shard, broadcastJob{space: space}) && shard >= 0 && shard < len(h.wakes) {
		wakeCh = h.wakes[shard]
	}
	h.mu.Unlock()
	if wakeCh != nil {
		wakeNonBlocking(wakeCh)
	}
	return task, nil
}

// 读取当前 hub 指针快照（不触发惰性初始化）。
func (ws *Server) spaceBroadcastHubSnapshot() *spaceBroadcastHub {
	if ws == nil {
		return nil
	}
	ws.spaceBroadcastInitMu.Lock()
	h := ws.spaceBroadcast
	ws.spaceBroadcastInitMu.Unlock()
	return h
}

// 在初始化锁下获取或惰性创建空间异步广播 hub（不在此处启动 worker）。
func (ws *Server) spaceBroadcastHubForUse() *spaceBroadcastHub {
	ws.spaceBroadcastInitMu.Lock()
	defer ws.spaceBroadcastInitMu.Unlock()
	if ws.spaceBroadcast == nil {
		cfg := normalizeSpaceBroadcastConfig(ws.configSnapshot())
		ws.spaceBroadcast = &spaceBroadcastHub{
			server: ws,
			cfg:    cfg,
			hub: broadcaststate.NewHub[*Space](broadcaststate.Config{
				Workers:         cfg.workers,
				QueueSize:       cfg.queueSize,
				QueueBytes:      cfg.queueBytes,
				MaxSpaces:       cfg.maxSpaces,
				MaxErrorSamples: cfg.maxErrorSamples,
				AuthWorkers:     cfg.authWorkers,
				AuthTimeout:     cfg.authTimeout,
			}),
			dispatchNextShard: -1,
		}
	}
	return ws.spaceBroadcast
}

// SetSpaceBroadcastBatchSize 配置异步广播 worker 每次从分片队列批量取出的最大任务数
// （opt-in，默认 1 关闭批处理；非正值回退 1，超过上限钳制到 broadcast.MaxBatchSize）。
// 批处理只改变 worker 一次加锁取出的任务数量，不改变同空间 FIFO、逐任务认证策略版本、
// 错误样本、取消/停止/删除收敛或 panic 隔离语义；需启用 SpaceBroadcastAsyncEnabled。
func (ws *Server) SetSpaceBroadcastBatchSize(size int) error {
	if ws == nil || ws.isStoppingOrStopped() {
		return ErrServerClosed
	}
	cfg := ws.configSnapshot()
	if cfg == nil || !cfg.SpaceBroadcastAsyncEnabled {
		return ErrSpaceBroadcastDisabled
	}
	h := ws.spaceBroadcastHubForUse()
	if h == nil || h.hub == nil {
		return ErrSpaceBroadcastDisabled
	}
	normalized := broadcast.NormalizeBatchSize(size)
	h.mu.Lock()
	if h.stoppingFlag.Load() || ws.isStoppingOrStopped() {
		h.mu.Unlock()
		return ErrServerClosed
	}
	h.cfg.batchSize = normalized
	h.mu.Unlock()
	return nil
}

// ==================== hub 生命周期 ====================

// nextDispatchShardLocked 在锁内轮询选择分发 worker 分片。
func (h *spaceBroadcastHub) nextDispatchShardLocked() int {
	if h.workers <= 0 {
		return 0
	}
	h.dispatchNextShard++
	if h.dispatchNextShard >= h.workers {
		h.dispatchNextShard = 0
	}
	if h.dispatchNextShard < 0 {
		h.dispatchNextShard = 0
	}
	return h.dispatchNextShard
}

// 在持有 hub 锁时启动固定数量的广播 worker 循环。
func (h *spaceBroadcastHub) startWorkersLocked() {
	if h.started {
		return
	}
	if h.stoppingFlag.Load() {
		if h.workersDone == nil {
			h.workersDone = make(chan struct{})
		}
		select {
		case <-h.workersDone:
		default:
			close(h.workersDone)
		}
		return
	}
	w := h.cfg.workers
	if w <= 0 {
		w = 1
	}
	h.workerGen++
	gen := h.workerGen
	h.workers = w
	h.started = true
	h.workersRunning += w
	h.workersDone = make(chan struct{})
	h.shardQueues = make([][]broadcastJob, w)
	h.shardQueueHeads = make([]int, w)
	h.wakes = make([]chan struct{}, w)
	for i := 0; i < w; i++ {
		h.wakes[i] = make(chan struct{}, 1)
		go h.workerLoop(i, gen)
	}
}

// retireWorkersLocked 在 hub 空闲且发生过 DeleteSpace 回收时让固定 worker 退出；
// 后续新任务会按需重新启动同一数量的固定 worker。
func (h *spaceBroadcastHub) retireWorkersLocked() []chan struct{} {
	if !h.started {
		return nil
	}
	if h.hub != nil {
		st := h.hub.Stats()
		if st.ActiveTasks != 0 || st.ActiveSpaces != 0 {
			return nil
		}
	}
	h.started = false
	h.retirePending = false
	h.workerGen++
	for i := range h.shardQueues {
		clear(h.shardQueues[i])
		h.shardQueues[i] = nil
	}
	for i := range h.shardQueueHeads {
		h.shardQueueHeads[i] = 0
	}
	wakes := make([]chan struct{}, 0, len(h.wakes))
	for _, ch := range h.wakes {
		if ch != nil {
			wakes = append(wakes, ch)
		}
	}
	return wakes
}

// 向指定分片队列非阻塞投递广播任务；仅当分片队列由空变为非空时返回 true，
// 调用方可据此合并唤醒，避免队列非空时重复发送唤醒信号。
func (h *spaceBroadcastHub) pushJobLocked(shard int, job broadcastJob) bool {
	if shard < 0 || shard >= len(h.shardQueues) {
		shard = 0
	}
	wasEmpty := h.queuePendingLocked(shard) == 0
	h.shardQueues[shard] = append(h.shardQueues[shard], job)
	return wasEmpty
}

// queueHeadLocked 返回分片队列的逻辑队首偏移；兼容测试手工构造的更短/缺失 heads。
func (h *spaceBroadcastHub) queueHeadLocked(shard int) int {
	if shard < 0 || shard >= len(h.shardQueueHeads) {
		return 0
	}
	return h.shardQueueHeads[shard]
}

// queuePendingLocked 返回分片队列逻辑待处理任务数（不含已出队但未压缩的前缀）。
func (h *spaceBroadcastHub) queuePendingLocked(shard int) int {
	if shard < 0 || shard >= len(h.shardQueues) {
		return 0
	}
	pending := len(h.shardQueues[shard]) - h.queueHeadLocked(shard)
	if pending < 0 {
		return 0
	}
	return pending
}

// ensureQueueHeadLocked 确保 shardQueueHeads 至少覆盖到指定 shard（补零扩容），
// 兼容测试手工构造的缺失/短 heads 切片，保证 setQueueHeadLocked 的推进结果可读回。
func (h *spaceBroadcastHub) ensureQueueHeadLocked(shard int) {
	if shard < 0 {
		return
	}
	for len(h.shardQueueHeads) <= shard {
		h.shardQueueHeads = append(h.shardQueueHeads, 0)
	}
}

// setQueueHeadLocked 更新分片逻辑队首；队空时复位底层切片与偏移，前缀过大时摊还压缩，
// 保持 FIFO、clear-on-remove 与均摊 O(1) 出队。heads 缺失/过短时按 shard 补零扩容。
func (h *spaceBroadcastHub) setQueueHeadLocked(shard int, q []broadcastJob, head int) {
	h.ensureQueueHeadLocked(shard)
	if head >= len(q) {
		h.shardQueues[shard] = q[:0]
		if shard >= 0 && shard < len(h.shardQueueHeads) {
			h.shardQueueHeads[shard] = 0
		}
		return
	}
	if head >= 64 && head*2 >= len(q) {
		n := copy(q, q[head:])
		clear(q[n:])
		h.shardQueues[shard] = q[:n]
		if shard >= 0 && shard < len(h.shardQueueHeads) {
			h.shardQueueHeads[shard] = 0
		}
		return
	}
	if shard >= 0 && shard < len(h.shardQueueHeads) {
		h.shardQueueHeads[shard] = head
	}
}

// 非阻塞唤醒目标 channel（已有信号则跳过）。
func wakeNonBlocking(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// 广播 worker 主循环：消费分片任务并保证退出时归还 worker 计数。
// opt-in 批处理（cfg.batchSize>1）一次加锁批量取出最多 batchSize 个已排队任务，
// 仍按队列 FIFO 顺序逐个执行，不改变跨任务顺序/取消/停止语义。
func (h *spaceBroadcastHub) workerLoop(id int, gen uint64) {
	defer h.workerExited()
	var drained []broadcastJob
	for {
		h.mu.Lock()
		if h.workerGen != gen {
			h.mu.Unlock()
			return
		}
		q := h.shardQueues[id]
		head := h.queueHeadLocked(id)
		pending := len(q) - head
		if pending <= 0 {
			if h.stoppingFlag.Load() {
				h.mu.Unlock()
				return
			}
			wake := h.wakes[id]
			h.mu.Unlock()
			<-wake
			continue
		}
		limit := h.cfg.batchSize
		if limit < 1 {
			limit = 1
		}
		n := pending
		if n > limit {
			n = limit
		}
		if n == 1 {
			// 默认 batchSize=1 快路径：队首偏移前移 O(1)，提取任务并清理槽位引用。
			job := q[head]
			q[head] = broadcastJob{}
			h.setQueueHeadLocked(id, q, head+1)
			h.mu.Unlock()
			if h.hub != nil {
				h.hub.RecordBatchDrain(1)
			}
			h.runJob(job)
			continue
		}
		drained = append(drained[:0], q[head:head+n]...)
		clear(q[head : head+n])
		h.setQueueHeadLocked(id, q, head+n)
		h.mu.Unlock()
		if h.hub != nil {
			h.hub.RecordBatchDrain(n)
		}
		for i := range drained {
			h.runJob(drained[i])
			drained[i] = broadcastJob{}
		}
		drained = drained[:0]
	}
}

// authWorkersConvergedLocked 判断认证 worker 是否已收敛：除正在执行用户回调的
// worker（有界残留路径）外均已退出；调用方必须持有 h.mu。
func (h *spaceBroadcastHub) authWorkersConvergedLocked() bool {
	return h.authWorkersRunning <= h.authWorkersBusy
}

// maybeCloseWorkersDoneLocked 在停止态且全部可收敛 worker 退出后关闭通知；
// 调用方必须持有 h.mu。
func (h *spaceBroadcastHub) maybeCloseWorkersDoneLocked() {
	if !h.stoppingFlag.Load() || h.workersRunning > 0 || !h.authWorkersConvergedLocked() {
		return
	}
	if h.workersDone == nil {
		h.workersDone = make(chan struct{})
	}
	select {
	case <-h.workersDone:
	default:
		close(h.workersDone)
	}
}

// worker 退出时递减计数并在全部退出时关闭退出通知。
func (h *spaceBroadcastHub) workerExited() {
	h.mu.Lock()
	if h.workersRunning > 0 {
		h.workersRunning--
	}
	h.maybeCloseWorkersDoneLocked()
	h.mu.Unlock()
}

// 等待广播 worker 全部退出或 ctx/超时返回。
func (h *spaceBroadcastHub) waitWorkers(ctx context.Context) error {
	h.mu.Lock()
	if h.workersRunning == 0 && h.authWorkersConvergedLocked() {
		h.mu.Unlock()
		return nil
	}
	done := h.workersDone
	if done == nil {
		h.workersDone = make(chan struct{})
		done = h.workersDone
	}
	h.maybeCloseWorkersDoneLocked()
	h.mu.Unlock()
	select {
	case <-done:
		return nil
	default:
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Done() == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop 路径等待空间异步广播 worker 收敛。
func (ws *Server) waitSpaceBroadcastWorkers(ctx context.Context) error {
	h := ws.spaceBroadcastHubSnapshot()
	if h == nil {
		return nil
	}
	return h.waitWorkers(ctx)
}

// beginStop 幂等停止接纳、取消未开始/未决策任务并唤醒 worker 收敛退出。
func (h *spaceBroadcastHub) beginStop() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.stoppingFlag.Store(true)
	h.wakeAuthLocked()
	var htasks []*broadcaststate.Task[*Space]
	if h.hub != nil {
		remaining, finalized := h.hub.DrainWithResult()
		htasks = append(htasks, remaining...)
		htasks = append(htasks, finalized...)
	}
	h.mu.Unlock()
	var finishList []*broadcastTask
	var abortList []*broadcastTask
	for _, ht := range htasks {
		t, _ := ht.Value().(*broadcastTask)
		if t == nil {
			continue
		}
		t.stopRequested.Store(true)
		abortList = append(abortList, t)
		t.mu.Lock()
		if !t.finished && !t.finishing && !t.snapshotStarted {
			t.finishing = true
			finishList = append(finishList, t)
		}
		t.mu.Unlock()
	}
	h.mu.Lock()
	wakes := make([]chan struct{}, 0, len(h.wakes))
	for _, ch := range h.wakes {
		if ch != nil {
			wakes = append(wakes, ch)
		}
	}
	h.mu.Unlock()
	for _, t := range abortList {
		t.requestAbort()
	}
	for _, t := range finishList {
		h.finishClaimed(t)
	}
	for _, ch := range wakes {
		wakeNonBlocking(ch)
	}
}

// detachSpace 在 DeleteSpace 锁外调用：立即释放 MaxSpaces 名额，取消未决策任务。
func (h *spaceBroadcastHub) detachSpace(space *Space) {
	if h == nil || space == nil {
		return
	}
	h.mu.Lock()
	h.retirePending = true
	var finalized []*broadcaststate.Task[*Space]
	var active *broadcaststate.Task[*Space]
	if h.hub != nil {
		finalized, active = h.hub.DeleteSpaceWithResult(space)
	}
	h.mu.Unlock()
	var finishList []*broadcastTask
	var abortList []*broadcastTask
	handle := func(ht *broadcaststate.Task[*Space], forceFinish bool) {
		if ht == nil {
			return
		}
		t, _ := ht.Value().(*broadcastTask)
		if t == nil {
			return
		}
		t.deleteRequested.Store(true)
		abortList = append(abortList, t)
		t.mu.Lock()
		if !t.finished && !t.finishing && (forceFinish || !t.snapshotStarted) {
			t.finishing = true
			finishList = append(finishList, t)
		}
		t.mu.Unlock()
	}
	for _, ht := range finalized {
		handle(ht, true)
	}
	handle(active, false)
	for _, t := range abortList {
		t.requestAbort()
	}
	for _, t := range finishList {
		h.finishClaimed(t)
	}
	h.tryRetireWorkers()
}

// tryRetireWorkers 在空闲且发生过空间删除回收时让固定 worker 退出。
func (h *spaceBroadcastHub) tryRetireWorkers() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if !h.retirePending {
		h.mu.Unlock()
		return
	}
	wakes := h.retireWorkersLocked()
	h.mu.Unlock()
	for _, ch := range wakes {
		wakeNonBlocking(ch)
	}
}

// ==================== worker / dispatch / batch ====================

// runJob 执行单个异步广播调度单元（批次或整任务）。
func (h *spaceBroadcastHub) runJob(job broadcastJob) {
	if job.batch != nil {
		h.runBatch(job.batch)
		return
	}
	if job.space != nil {
		h.runDispatchJob(job.space)
	}
}

// 隔离广播任务执行 panic：batch 任务标记失败并收敛，coord 任务转交调度 panic 处理。
func (h *spaceBroadcastHub) handleJobPanic(job broadcastJob, perr error) {
	if job.batch != nil {
		task := job.batch.task
		if task == nil {
			return
		}
		task.mu.Lock()
		if !task.finished && !task.finishing {
			task.finishing = true
			if task.fatalErr == nil {
				task.fatalErr = perr
			}
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}
	if job.space != nil {
		h.handleJobSpacePanic(job.space, perr)
	}
}

// handleJobSpacePanic 隔离调度 job panic 并收敛当前活动任务。
func (h *spaceBroadcastHub) handleJobSpacePanic(space *Space, perr error) {
	if h == nil || h.hub == nil || space == nil {
		return
	}
	tasks := h.hub.TasksForSpace(space)
	for _, ht := range tasks {
		if !ht.Started() {
			continue
		}
		if t, _ := ht.Value().(*broadcastTask); t != nil {
			h.handleDispatchPanic(t, perr)
			return
		}
	}
}

// 隔离广播调度过程 panic 并收敛任务状态。
func (h *spaceBroadcastHub) handleDispatchPanic(task *broadcastTask, perr error) {
	if task == nil {
		return
	}
	task.mu.Lock()
	if task.finishing || task.finished {
		task.mu.Unlock()
		return
	}
	if task.dispatchComplete {
		if task.fatalErr == nil {
			task.fatalErr = perr
		}
		task.mu.Unlock()
		return
	}
	task.finishing = true
	if task.fatalErr == nil {
		task.fatalErr = perr
	}
	members := task.snapshotMembers
	if task.snapshotTaken {
		for _, m := range members {
			task.addOutcomeLocked(asyncSendFailed, m.id, perr)
		}
	} else {
		task.result = BroadcastResult{}
	}
	task.snapshotMembers = nil
	task.mu.Unlock()
	h.finishClaimed(task)
}

// 消费单个 Space 的派发任务并推进批次（任务由 Hub.Next 原子认领）。
func (h *spaceBroadcastHub) runDispatchJob(space *Space) {
	if h == nil || space == nil || h.hub == nil {
		return
	}
	hubTask, ok := h.hub.Next(space)
	if !ok || hubTask == nil {
		return
	}
	task, _ := hubTask.Value().(*broadcastTask)
	if task == nil {
		h.hub.Complete(hubTask)
		return
	}
	defer func() {
		if r := recover(); r != nil {
			h.handleDispatchPanic(task, panicToError(r))
		}
	}()
	task.mu.Lock()
	if task.finishing || task.finished {
		task.mu.Unlock()
		h.hub.Complete(hubTask)
		return
	}
	if task.deleteRequested.Load() || task.stopRequested.Load() || task.cancelRequested.Load() {
		task.finishing = true
		task.mu.Unlock()
		h.finishClaimed(task)
		return
	}
	task.snapshotStarted = true
	submittedAt := task.submittedAt
	startedAt := time.Time{}
	if task.submittedAtSet {
		startedAt = time.Now()
		task.startedAt = startedAt
	}
	task.mu.Unlock()
	if task.submittedAtSet {
		h.hub.RecordQueueWait(startedAt.Sub(submittedAt))
	}
	h.dispatchTask(task)
}

// 对广播任务执行空间快照、认证派发与分片入队流程。
func (h *spaceBroadcastHub) dispatchTask(task *broadcastTask) {
	// 快照前检查：ctx 取消/停止/删除/取消均按未快照处理（不计收件人）。
	ctxErr, panicErr := snapshotContextErr(task.ctx)
	if panicErr != nil {
		task.mu.Lock()
		if !task.finishing && !task.finished {
			task.finishing = true
			task.fatalErr = panicErr
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}
	if ctxErr != nil {
		task.mu.Lock()
		if !task.finishing && !task.finished {
			task.finishing = true
			if task.fatalErr == nil {
				task.fatalErr = ctxErr
			}
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}
	if task.deleteRequested.Load() || task.stopRequested.Load() || task.cancelRequested.Load() || h.stoppingFlag.Load() {
		task.mu.Lock()
		if !task.finishing && !task.finished {
			task.finishing = true
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}

	space := task.space
	if space == nil {
		task.deleteRequested.Store(true)
		task.mu.Lock()
		if !task.finishing && !task.finished {
			task.finishing = true
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}
	snapshotStart := time.Now()
	spaceMu := space.spaceLock()
	spaceMu.RLock()
	if space.deleted {
		spaceMu.RUnlock()
		h.hub.RecordSnapshot(time.Since(snapshotStart))
		task.deleteRequested.Store(true)
		task.mu.Lock()
		if !task.finishing && !task.finished {
			task.finishing = true
			task.mu.Unlock()
			h.finishClaimed(task)
			return
		}
		task.mu.Unlock()
		return
	}
	policy := spaceSendPolicy{
		requireAuth: space.requireAuth,
		recheck:     space.recheckAuthOnSend,
		auth:        space.spaceAuth,
		version:     space.policyVersion.Load(),
	}
	buf := acquireBroadcastDispatchBuf()
	cleanup := buf
	defer func() { releaseBroadcastDispatchBuf(cleanup) }()
	var members []spaceMember
	if space.name != "" {
		members, _ = adapterForOwner(space.owner).snapshotMembersFor(space, space.name, buf.members[:0])
		buf.members = members
	}
	task.mu.Lock()
	task.snapshotTaken = true
	task.requireAuth = policy.requireAuth
	task.authBound = policy.recheck && policy.auth != nil
	task.authFunc = policy.auth
	task.authVersion = policy.version
	task.snapshotMembers = members
	task.dispatchBuf = buf
	task.result.Recipients = len(members)
	task.mu.Unlock()
	cleanup = nil
	spaceMu.RUnlock()
	h.hub.RecordSnapshot(time.Since(snapshotStart))
	// 锁外影子比对：仅 shadow 诊断模式校验 Manager 不变量。
	space.validateShadow()

	// 快照后、注册批次前：再次检查终止条件，直接按原因完成快照收件人。
	ctxErr, panicErr = snapshotContextErr(task.ctx)
	if panicErr != nil {
		h.failSnapshotMembers(task, members, panicErr)
		return
	}
	if ctxErr != nil || task.cancelRequested.Load() || task.stopRequested.Load() || task.deleteRequested.Load() || task.authUnsupported.Load() || h.stoppingFlag.Load() {
		if ctxErr != nil {
			task.mu.Lock()
			if task.fatalErr == nil {
				task.fatalErr = ctxErr
			}
			task.mu.Unlock()
		}
		status, sampleErr := task.directAbortOutcome(ctxErr, h.stoppingFlag.Load())
		h.finalizeSnapshotDirect(task, members, status, sampleErr)
		return
	}

	var frame *frameBudget
	var v2Frame []byte
	var v2Budget *frameBudget
	if task.typedType != 0 {
		var v1Members, v2Members []spaceMember
		for _, m := range members {
			if m.client != nil && m.client.protocolState().outboundVersion() == protocol.CodecVersionV2 {
				v2Members = append(v2Members, m)
			} else {
				v1Members = append(v1Members, m)
			}
		}
		if len(v2Members) > 0 {
			encoded, err := protocol.CodecV2{}.EncodeFrame(task.typedType, task.typedPayload)
			if err != nil {
				h.failSnapshotMembers(task, members, err)
				return
			}
			v2Frame = encoded
			if len(v1Members) > 0 {
				frame = space.newSharedFrameBudget(v1Members, false, 0, len(task.data))
			}
			v2Budget = space.newSharedFrameBudget(v2Members, false, 0, len(v2Frame))
		} else {
			frame = space.newSharedFrameBudget(members, false, 0, len(task.data))
		}
	} else {
		frame = space.newSharedFrameBudget(members, false, 0, len(task.data))
	}
	task.mu.Lock()
	task.frame = frame
	task.v2Frame = v2Frame
	task.v2Budget = v2Budget
	task.mu.Unlock()

	h.mu.Lock()
	w := h.workers
	h.mu.Unlock()
	batches := buf.partitionBatches(task, members, w)
	if len(batches) == 0 {
		task.mu.Lock()
		task.finishing = true
		task.snapshotMembers = nil
		task.dispatchComplete = true
		task.mu.Unlock()
		h.finishClaimed(task)
		return
	}
	task.mu.Lock()
	task.pendingBatches = len(batches)
	task.outstandingBatches = len(batches)
	task.snapshotMembers = nil
	task.dispatchComplete = true
	task.mu.Unlock()
	h.mu.Lock()
	var wakeBuf [maxBroadcastShards]chan struct{}
	wakes := wakeBuf[:0]
	for i := range batches {
		sb := &batches[i]
		if h.pushJobLocked(sb.shard, broadcastJob{batch: sb}) && sb.shard >= 0 && sb.shard < len(h.wakes) {
			wakes = append(wakes, h.wakes[sb.shard])
		}
	}
	h.mu.Unlock()
	for _, ch := range wakes {
		wakeNonBlocking(ch)
	}
}

// broadcastOutcomeBatch 在单个批次内本地累计收件人结果，批末一次加锁合并到任务，
// 避免逐收件人获取 task.mu；样本上限与默认错误映射在合并时按既有语义执行。
type broadcastOutcomeBatch struct {
	enqueued  int
	skipped   int
	failed    int
	deleted   int
	canceled  int
	samples   []broadcastOutcomeSample
	sampleBuf [4]broadcastOutcomeSample
}

// broadcastOutcomeSample 是广播收件人结果样本。
type broadcastOutcomeSample struct {
	clientID int64
	status   asyncSendStatus
	err      error
}

// record 记录一个收件人的异步入队结果。
func (b *broadcastOutcomeBatch) record(task *broadcastTask, status asyncSendStatus, clientID int64, err error) {
	switch status {
	case asyncSendEnqueued:
		b.enqueued++
	case asyncSendSkipped:
		b.skipped++
	case asyncSendFailed:
		b.failed++
	case asyncSendDeleted:
		b.deleted++
	case asyncSendCanceled:
		b.canceled++
	default:
		b.failed++
		status = asyncSendFailed
	}
	if status == asyncSendFailed || status == asyncSendDeleted || status == asyncSendCanceled {
		if task == nil || len(b.samples) >= task.maxSamples {
			return
		}
		if b.samples == nil {
			b.samples = b.sampleBuf[:0]
		}
		b.samples = append(b.samples, broadcastOutcomeSample{clientID: clientID, status: status, err: err})
	}
}

// flush 将批次累计结果提交到任务。
func (b *broadcastOutcomeBatch) flush(task *broadcastTask) {
	if task == nil {
		return
	}
	task.mu.Lock()
	b.flushLocked(task)
	task.mu.Unlock()
}

// flushLocked 在批次锁内将累计结果提交到任务。
func (b *broadcastOutcomeBatch) flushLocked(task *broadcastTask) {
	if b == nil || task == nil {
		return
	}
	task.result.Enqueued += b.enqueued
	task.result.Skipped += b.skipped
	task.result.Failed += b.failed
	task.result.Deleted += b.deleted
	task.result.Canceled += b.canceled
	if len(b.samples) > 0 {
		if task.samples == nil {
			task.samples = task.sampleBuf[:0]
		}
		for _, s := range b.samples {
			if len(task.samples) >= task.maxSamples {
				break
			}
			err := s.err
			if err == nil {
				switch s.status {
				case asyncSendDeleted:
					err = ErrSpaceDeleted
				case asyncSendCanceled:
					err = ErrBroadcastCanceled
				default:
					err = errBroadcastRecipientFailed
				}
			}
			task.samples = append(task.samples, NewBroadcastRecipientError(s.clientID, err))
		}
	}
}

// 计算提交阶段直接失败/中止时的任务结果。
func (t *broadcastTask) directAbortOutcome(ctxErr error, hubStopping bool) (asyncSendStatus, error) {
	if t.deleteRequested.Load() {
		return asyncSendDeleted, ErrSpaceDeleted
	}
	if t.stopRequested.Load() || hubStopping {
		return asyncSendCanceled, ErrServerClosed
	}
	if t.cancelRequested.Load() {
		return asyncSendCanceled, ErrBroadcastCanceled
	}
	if t.authUnsupported.Load() {
		return asyncSendFailed, ErrSpaceBroadcastAuthUnsupported
	}
	if ctxErr != nil {
		return asyncSendCanceled, ctxErr
	}
	return asyncSendCanceled, ErrBroadcastCanceled
}

// 在未进入 worker 前直接按快照收件人结算任务结果。
func (h *spaceBroadcastHub) finalizeSnapshotDirect(task *broadcastTask, members []spaceMember, status asyncSendStatus, sampleErr error) {
	task.mu.Lock()
	if task.finishing || task.finished {
		task.mu.Unlock()
		return
	}
	task.finishing = true
	task.dispatchComplete = true
	for _, m := range members {
		task.addOutcomeLocked(status, m.id, sampleErr)
	}
	task.snapshotMembers = nil
	task.mu.Unlock()
	h.finishClaimed(task)
}

// 对一批收件人执行异步入队/认证结果处理并记录结果。
func (h *spaceBroadcastHub) runBatch(batch *broadcastBatch) {
	if batch == nil || batch.task == nil {
		return
	}
	if h.hub != nil {
		h.hub.RecordBatch()
	}
	task := batch.task
	idx := 0
	var acc broadcastOutcomeBatch
	defer func() {
		if r := recover(); r != nil {
			perr := panicToError(r)
			for ; idx < len(batch.members); idx++ {
				acc.record(task, asyncSendFailed, batch.members[idx].id, perr)
			}
			task.mu.Lock()
			if task.fatalErr == nil {
				task.fatalErr = perr
			}
			acc.flushLocked(task)
			task.mu.Unlock()
		} else {
			acc.flush(task)
		}
		h.completeBatch(task)
	}()

	if task.space != nil && task.space.isDeleted() {
		task.deleteRequested.Store(true)
	}
	task.mu.Lock()
	authBound := task.authBound
	authFunc := task.authFunc
	authVersion := task.authVersion
	requireAuth := task.requireAuth
	task.mu.Unlock()
	for idx < len(batch.members) {
		member := batch.members[idx]
		if status, aborted, sampleErr := task.abortedOutcome(); aborted {
			acc.record(task, status, member.id, sampleErr)
			idx++
			continue
		}
		if member.client == nil {
			acc.record(task, asyncSendSkipped, member.id, nil)
			idx++
			continue
		}
		if authBound {
			// 与同步重检路径等价的只读版本 shadow 观测：在 SpaceAuth 回调前比对
			// 快照成员版本，仅计数，不改变认证/精确 token 复核与 fail-closed 决策。
			task.space.checkMemberVersionShadow(member.client, member.version)
			h.submitAuthRequest(task, authFunc, authVersion, member)
			idx++
			continue
		}
		res := member.client.sendPreparedForSpaceAsync(task.space, member.token, task.messageType, task.data, requireAuth, task.frame, task)
		h.recordAsyncSendResultBatch(&acc, task, member.id, res)
		idx++
	}
}

// recordAsyncSendResultBatch 与 recordAsyncSendResult 语义一致，但把结果写入批次本地累计器。
func (h *spaceBroadcastHub) recordAsyncSendResultBatch(acc *broadcastOutcomeBatch, task *broadcastTask, clientID int64, res asyncSendResult) {
	switch res.status {
	case asyncSendEnqueued:
		acc.record(task, asyncSendEnqueued, clientID, nil)
	case asyncSendSkipped:
		acc.record(task, asyncSendSkipped, clientID, nil)
	case asyncSendDeleted:
		task.deleteRequested.Store(true)
		acc.record(task, asyncSendDeleted, clientID, ErrSpaceDeleted)
	case asyncSendCanceled:
		acc.record(task, asyncSendCanceled, clientID, res.err)
	case asyncSendAuthUnsupported:
		task.authUnsupported.Store(true)
		acc.record(task, asyncSendFailed, clientID, ErrSpaceBroadcastAuthUnsupported)
	case asyncSendAborted:
		if status, aborted, sampleErr := task.abortedOutcome(); aborted {
			acc.record(task, status, clientID, sampleErr)
		} else {
			acc.record(task, asyncSendFailed, clientID, res.err)
		}
	default:
		acc.record(task, asyncSendFailed, clientID, res.err)
	}
}

// failSnapshotMembers 将快照阶段致命错误（context panic/协议编码失败）收敛为全体收件人失败。
func (h *spaceBroadcastHub) failSnapshotMembers(task *broadcastTask, members []spaceMember, err error) {
	task.mu.Lock()
	if task.finishing || task.finished {
		task.mu.Unlock()
		return
	}
	task.finishing = true
	task.fatalErr = err
	for _, m := range members {
		task.addOutcomeLocked(asyncSendFailed, m.id, err)
	}
	task.snapshotMembers = nil
	task.mu.Unlock()
	h.finishClaimed(task)
}

// selectMemberFrame 在保持默认调用参数不变的前提下，为 typed 广播的 v2 成员切换到 v2 帧与分组预算。
func (t *broadcastTask) selectMemberFrame(client *Client, messageType int, data []byte, frame *frameBudget) (int, []byte, *frameBudget) {
	if t != nil && t.typedType != 0 && t.v2Frame != nil &&
		client.protocolState().outboundVersion() == protocol.CodecVersionV2 {
		return t.messageType, t.v2Frame, t.v2Budget
	}
	return messageType, data, frame
}

// recordAsyncSendResult 将最终入队结果记入任务结果/样本并同步删除/停止标志。
func (h *spaceBroadcastHub) recordAsyncSendResult(task *broadcastTask, clientID int64, res asyncSendResult) {
	switch res.status {
	case asyncSendEnqueued:
		task.recordOutcome(asyncSendEnqueued, clientID, nil)
	case asyncSendSkipped:
		task.recordOutcome(asyncSendSkipped, clientID, nil)
	case asyncSendDeleted:
		task.deleteRequested.Store(true)
		task.recordOutcome(asyncSendDeleted, clientID, ErrSpaceDeleted)
	case asyncSendCanceled:
		task.recordOutcome(asyncSendCanceled, clientID, res.err)
	case asyncSendAuthUnsupported:
		task.authUnsupported.Store(true)
		task.recordOutcome(asyncSendFailed, clientID, ErrSpaceBroadcastAuthUnsupported)
	case asyncSendAborted:
		if status, aborted, sampleErr := task.abortedOutcome(); aborted {
			task.recordOutcome(status, clientID, sampleErr)
		} else {
			task.recordOutcome(asyncSendFailed, clientID, res.err)
		}
	default:
		task.recordOutcome(asyncSendFailed, clientID, res.err)
	}
}

// 汇总当前批次并检查是否完成整个广播任务。
func (h *spaceBroadcastHub) completeBatch(task *broadcastTask) {
	var releaseBuf *broadcastDispatchBuf
	task.mu.Lock()
	if task.pendingBatches > 0 {
		task.pendingBatches--
	}
	if task.outstandingBatches > 0 {
		task.outstandingBatches--
		if task.outstandingBatches == 0 && task.dispatchBuf != nil {
			releaseBuf = task.dispatchBuf
			task.dispatchBuf = nil
		}
	}
	claim := task.pendingBatches == 0 && task.pendingAuth == 0 && !task.finishing && !task.finished
	if claim {
		task.finishing = true
	}
	task.mu.Unlock()
	if releaseBuf != nil {
		releaseBroadcastDispatchBuf(releaseBuf)
	}
	if claim {
		h.finishClaimed(task)
	}
}

// finishClaimed 执行唯一终态收敛：计算 Result/Omitted/错误合并、关闭 done、释放预占并推进 coordinator。
func (h *spaceBroadcastHub) finishClaimed(task *broadcastTask) {
	if h == nil || task == nil {
		return
	}
	task.mu.Lock()
	if task.finished {
		task.mu.Unlock()
		return
	}
	frame := task.frame
	v2Budget := task.v2Budget
	owned := task.owned
	hubTask := task.hubTask
	task.mu.Unlock()

	ctxErr, panicErr := snapshotContextErr(task.ctx)
	if panicErr != nil {
		ctxErr = panicErr
	}
	if frame != nil {
		frame.releaseBase()
	}
	if v2Budget != nil {
		v2Budget.releaseBase()
	}
	if owned != nil {
		owned.releaseBase()
	}

	var releaseBuf *broadcastDispatchBuf
	var (
		fanout       time.Duration
		recordFanout bool
	)
	task.mu.Lock()
	if task.finished {
		task.mu.Unlock()
		return
	}
	if panicErr != nil && task.fatalErr == nil {
		task.fatalErr = panicErr
	}
	if !task.snapshotTaken {
		task.result = BroadcastResult{}
	}
	if len(task.samples) > 1 {
		sortBroadcastRecipientErrorsByClientID(task.samples)
	}
	omitted := task.result.Failed + task.result.Deleted + task.result.Canceled - len(task.samples)
	if omitted < 0 {
		omitted = 0
	}
	task.result.Omitted = omitted
	var errBuf [6]error
	errs := errBuf[:0]
	addErr := func(err error) {
		for _, existing := range errs {
			if existing == err || (existing != nil && existing.Error() == err.Error()) {
				return
			}
		}
		errs = append(errs, err)
	}
	if task.stopRequested.Load() {
		addErr(ErrServerClosed)
	}
	if task.deleteRequested.Load() {
		addErr(ErrSpaceDeleted)
	}
	if task.authUnsupported.Load() {
		addErr(ErrSpaceBroadcastAuthUnsupported)
	}
	if task.cancelRequested.Load() {
		addErr(ErrBroadcastCanceled)
	}
	if ctxErr != nil {
		addErr(ctxErr)
	}
	if task.fatalErr != nil {
		addErr(task.fatalErr)
	}
	var finalErr error
	switch len(errs) {
	case 0:
	case 1:
		finalErr = errs[0]
	default:
		finalErr = errors.Join(errs...)
	}
	task.err = finalErr
	task.finished = true
	if !task.startedAt.IsZero() {
		fanout = time.Since(task.startedAt)
		recordFanout = true
	}
	task.snapshotMembers = nil
	if task.outstandingBatches == 0 && task.dispatchBuf != nil {
		releaseBuf = task.dispatchBuf
		task.dispatchBuf = nil
	}
	stopRequested := task.stopRequested.Load()
	deleteRequested := task.deleteRequested.Load()
	cancelRequested := task.cancelRequested.Load()
	authUnsupported := task.authUnsupported.Load()
	fatalErr := task.fatalErr
	task.mu.Unlock()
	if releaseBuf != nil {
		releaseBroadcastDispatchBuf(releaseBuf)
	}
	if recordFanout && h.hub != nil {
		h.hub.RecordFanout(fanout)
	}

	// 将根包任务终态同步到 Hub 单一状态 owner（停止/删除/取消/上下文/致命错误）。
	if h.hub != nil && hubTask != nil {
		if ctxErr != nil {
			h.hub.SetContextErr(hubTask, ctxErr)
		}
		if fatalErr != nil {
			h.hub.SetFatalErr(hubTask, fatalErr)
		}
		if deleteRequested {
			h.hub.MarkTaskAborted(hubTask, broadcaststate.OutcomeDeleted)
		}
		if stopRequested || cancelRequested {
			h.hub.MarkTaskAborted(hubTask, broadcaststate.OutcomeCanceled)
		}
		if authUnsupported {
			h.hub.MarkTaskAborted(hubTask, broadcaststate.OutcomeAuthUnsupported)
		}
		h.hub.Complete(hubTask)
	}

	var wakes []chan struct{}
	h.mu.Lock()
	if h.hub != nil && task.space != nil && !h.stoppingFlag.Load() && h.hub.HasPending(task.space) {
		shard := h.nextDispatchShardLocked()
		if h.pushJobLocked(shard, broadcastJob{space: task.space}) && shard >= 0 && shard < len(h.wakes) {
			wakes = append(wakes, h.wakes[shard])
		}
	}
	if h.retirePending {
		if idleWakes := h.retireWorkersLocked(); len(idleWakes) > 0 {
			wakes = append(wakes, idleWakes...)
		}
	}
	h.mu.Unlock()
	if task.done != nil {
		close(task.done)
	}
	task.requestAbort()
	for _, ch := range wakes {
		wakeNonBlocking(ch)
	}
}

// ==================== Server Stop/Delete/Stats 集成 helper ====================

// beginSpaceBroadcastStop 通知空间广播 hub 进入停止状态。
func (ws *Server) beginSpaceBroadcastStop() {
	if h := ws.spaceBroadcastHubSnapshot(); h != nil {
		h.beginStop()
	}
}

// 空间删除时摘除对应 coordinator 并取消未决策任务。
func (ws *Server) detachSpaceBroadcast(space *Space) {
	if h := ws.spaceBroadcastHubSnapshot(); h != nil {
		h.detachSpace(space)
	}
}

// 读取当前 worker 分片队列深度与 opt-in 批处理大小（短暂持有调度锁，无嵌套锁）。
func (h *spaceBroadcastHub) observabilitySnapshot() (queueDepth, batchSize int) {
	if h == nil {
		return 0, 0
	}
	h.mu.Lock()
	for i := range h.shardQueues {
		queueDepth += h.queuePendingLocked(i)
	}
	batchSize = h.cfg.batchSize
	if batchSize < 1 {
		batchSize = 1
	}
	h.mu.Unlock()
	return queueDepth, batchSize
}

// 将同步广播阶段观测与异步广播 hub/认证统计填充到 ServerStats。
func (ws *Server) fillSpaceBroadcastStats(stats *ServerStats) {
	if ws == nil || stats == nil {
		return
	}
	obs := &ws.broadcastObs
	stats.SpaceBroadcastSyncCalls = obs.syncCalls.Load()
	stats.SpaceBroadcastSyncNanos = obs.syncNanos.Load()
	stats.SpaceBroadcastSyncMaxNanos = obs.syncMaxNanos.Load()
	stats.SpaceBroadcastSyncSnapshotNanos = obs.syncSnapshotNanos.Load()
	stats.SpaceBroadcastSyncSnapshotMaxNanos = obs.syncSnapshotMaxNanos.Load()
	stats.SpaceBroadcastSyncFanoutNanos = obs.syncFanoutNanos.Load()
	stats.SpaceBroadcastSyncFanoutMaxNanos = obs.syncFanoutMaxNanos.Load()
	cfg := ws.configSnapshot()
	if cfg == nil || !cfg.SpaceBroadcastAsyncEnabled {
		return
	}
	h := ws.spaceBroadcastHubSnapshot()
	if h == nil || h.hub == nil {
		return
	}
	st := h.hub.Stats()
	stats.SpaceBroadcastQueueDepth = st.ActiveTasks
	stats.SpaceBroadcastQueueBytes = st.ActiveTaskBytes
	stats.SpaceBroadcastActiveSpaces = st.ActiveSpaces
	stats.SpaceBroadcastActiveTasks = st.ActiveTasks
	stats.SpaceBroadcastEnqueued = st.Enqueued
	stats.SpaceBroadcastRejected = st.Rejected
	stats.SpaceBroadcastQueueFull = st.QueueFull
	stats.SpaceBroadcastCanceled = st.Canceled
	stats.SpaceBroadcastCompleted = st.Completed
	stats.SpaceBroadcastFailed = st.Failed
	stats.SpaceBroadcastDeleted = st.Deleted
	stats.SpaceBroadcastAuthActive = int(st.AuthActive)
	stats.SpaceBroadcastAuthResidual = int(st.AuthResidual)
	stats.SpaceBroadcastAuthTimeouts = st.AuthTimeouts
	stats.SpaceBroadcastAuthCapacityExhausted = st.AuthCapacityExhausted
	stats.SpaceBroadcastAuthRejected = st.AuthRejected
	stats.SpaceBroadcastQueueWaitNanos = st.QueueWaitNanos
	stats.SpaceBroadcastQueueWaitMaxNanos = st.QueueWaitMaxNanos
	stats.SpaceBroadcastSnapshotNanos = st.SnapshotNanos
	stats.SpaceBroadcastSnapshotMaxNanos = st.SnapshotMaxNanos
	stats.SpaceBroadcastFanoutNanos = st.FanoutNanos
	stats.SpaceBroadcastFanoutMaxNanos = st.FanoutMaxNanos
	stats.SpaceBroadcastBatches = st.Batches
	stats.SpaceBroadcastWorkerDrains = st.BatchDrains
	stats.SpaceBroadcastWorkerDrainedJobs = st.BatchJobs
	stats.SpaceBroadcastWorkerQueueDepth, stats.SpaceBroadcastBatchSize = h.observabilitySnapshot()
}

// ==================== 分片 hash / context helper ====================

// spaceBroadcastShardForClient 按客户端 ID 计算所属广播分片。
func spaceBroadcastShardForClient(id int64, shards int) int {
	return broadcast.ShardForClient(id, shards)
}

// 读取 ctx.Err() 并隔离 ctx 实现 panic（委托 internal/broadcast）。
func snapshotContextErr(ctx context.Context) (err error, panicErr error) {
	if ctx == nil || ctx == context.Background() || ctx == context.TODO() {
		return nil, nil
	}
	return broadcast.SnapshotContextErr(ctx)
}

// ==================== 异步最终入队 helper（Client） ====================

var (
	errBroadcastTaskAborted     = errors.New("broadcast task aborted")
	errBroadcastRecipientFailed = errors.New("broadcast recipient send failed")
)

// spaceDeletedOrNotFoundError 兼容异步提交按名称查找已删除/不存在空间的两种 errors.Is 判定。
type spaceDeletedOrNotFoundError struct {
	base error
}

// 构造同时匹配 ErrSpaceDeleted/ErrSpaceNotFound 的兼容错误。
func newSpaceDeletedOrNotFoundError() error {
	return &spaceDeletedOrNotFoundError{base: spaceNotFoundError()}
}

// 返回空间已删除/不存在错误文本。
func (e *spaceDeletedOrNotFoundError) Error() string {
	if e == nil || e.base == nil {
		return ErrSpaceDeleted.Error()
	}
	return e.base.Error()
}

// 返回空间已删除/不存在哨兵错误（按构造时的 base）。
func (e *spaceDeletedOrNotFoundError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.base
}

// 支持按 ErrSpaceDeleted 与 ErrSpaceNotFound 两种哨兵匹配。
func (e *spaceDeletedOrNotFoundError) Is(target error) bool {
	if target == nil {
		return false
	}
	if target == ErrSpaceDeleted {
		return true
	}
	return e != nil && e.base != nil && errors.Is(e.base, target)
}

// asyncSendStatus 标识异步发送的最终状态类别。
type asyncSendStatus uint8

const (
	asyncSendEnqueued asyncSendStatus = iota
	asyncSendSkipped
	asyncSendDeleted
	asyncSendCanceled
	asyncSendAuthUnsupported
	asyncSendAborted
	asyncSendFailed
)

// asyncSendResult 汇总异步发送状态与错误。
type asyncSendResult struct {
	status asyncSendStatus
	err    error
}

// recordAsyncDropped 为异步路径非阻塞内部失败记录：只更新 drop 计数/慢消费者阈值并触发异步关闭，
// 绝不调用 reportError/log/用户 OnError。
func (c *Client) recordAsyncDropped() {
	if c == nil {
		return
	}
	c.droppedMessages.Add(1)
	consecutive := c.consecutiveDrops.Add(1)
	if limit := c.slowConsumerMaxDrops.Load(); limit > 0 && consecutive >= limit {
		if c.slowConsumerTripped.CompareAndSwap(false, true) {
			c.triggerAsyncClose()
		}
	}
}

// 异步路径在帧全局预留就绪前等待，受 ctx/abort/超时约束。
func waitFrameBudgetReadyAsync(ctx context.Context, f *frameBudget, abort <-chan struct{}, timeout time.Duration) error {
	return f.waitReadyWithAbort(ctx, abort, errBroadcastTaskAborted, timeout)
}

// sendPreparedForSpaceAsync 是 7a 专用最终入队 helper：锁域 Client.rwMutex.RLock -> SpaceMutex.RLock -> Map，
// 按 deleted -> member token -> closed/closing -> requireAuth -> Conn -> sendCh 顺序精确复核；
// sendCh==nil 视为失败且绝不写网络；失败不上报/不等待用户回调。
func (c *Client) sendPreparedForSpaceAsync(space *Space, token uint64, messageType int, data []byte, requireAuth bool, frame *frameBudget, task *broadcastTask) (res asyncSendResult) {
	if c == nil {
		return asyncSendResult{status: asyncSendSkipped}
	}
	if c.rwMutex == nil {
		return asyncSendResult{status: asyncSendSkipped}
	}
	messageType, data, frame = task.selectMemberFrame(c, messageType, data, frame)
	size := int64(len(data))
	var lease *clientstate.PayloadLease
	leaseHandedOff := false
	localReserved := false
	var heldSpaceMu *sync.RWMutex
	locksHeld := false
	var pendingMsg *outboundMessage
	releaseLocks := func() {
		if locksHeld {
			if heldSpaceMu != nil {
				heldSpaceMu.RUnlock()
			}
			c.rwMutex.RUnlock()
			heldSpaceMu = nil
			locksHeld = false
		}
	}
	releaseLocal := func() {
		if localReserved {
			c.releaseLocalQueuedBytes(size)
			localReserved = false
		}
	}
	fail := func(status asyncSendStatus, err error, drop bool) asyncSendResult {
		releaseLocks()
		releaseLocal()
		if drop {
			c.recordAsyncDropped()
		}
		return asyncSendResult{status: status, err: err}
	}
	defer func() {
		if r := recover(); r != nil {
			releaseLocks()
			if pendingMsg != nil {
				c.releaseMessageBudget(*pendingMsg)
				pendingMsg = nil
				localReserved = false
			} else {
				releaseLocal()
			}
			res = asyncSendResult{status: asyncSendFailed, err: panicToError(r)}
		}
		if lease != nil && !leaseHandedOff {
			abortMessageLease(lease)
		}
	}()
	if space == nil {
		return asyncSendResult{status: asyncSendDeleted, err: ErrSpaceDeleted}
	}
	if task != nil && task.owned != nil {
		lease = task.owned.newLease()
	}
	for {
		if status, aborted, err := task.abortedOutcome(); aborted {
			releaseLocal()
			return asyncSendResult{status: status, err: err}
		}
		if !c.rwMutex.TryRLock() {
			// 等待客户端锁期间释放后先锁外复核任务取消/ctx/停止/删除，
			// 避免已终止任务在解锁后仍被错误入队；随后重新进入完整复核。
			c.rwMutex.RLock()
			c.rwMutex.RUnlock()
			if status, aborted, err := task.abortedOutcome(); aborted {
				releaseLocal()
				return asyncSendResult{status: status, err: err}
			}
			continue
		}
		spaceMu := space.spaceLock()
		spaceMu.RLock()
		heldSpaceMu = spaceMu
		locksHeld = true
		if space.deleted {
			return fail(asyncSendDeleted, ErrSpaceDeleted, false)
		}
		if !space.isCurrentMemberSpaceLocked(c, token) {
			return fail(asyncSendSkipped, errSpaceMemberNotCurrent, false)
		}
		if task.authBound && space.policyVersion.Load() != task.authVersion {
			return fail(asyncSendFailed, errSpaceBroadcastAuthPolicyChanged, false)
		}
		if space.recheckAuthOnSend && space.spaceAuth != nil && !task.authBound {
			return fail(asyncSendFailed, errSpaceBroadcastAuthNotBound, false)
		}
		if c.connState.Status().IsClosed() || c.asyncCloseStarted.Load() {
			return fail(asyncSendSkipped, ErrClientClosed, false)
		}
		if requireAuth || space.requireAuth {
			if !c.connState.IsAuth() {
				return fail(asyncSendFailed, newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated), false)
			}
		}
		if c.conn == nil {
			return fail(asyncSendFailed, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed), false)
		}
		if !c.sendCh.Enabled() {
			return fail(asyncSendFailed, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client send queue is nil", ErrClientClosed), false)
		}
		if task.deleteRequested.Load() {
			return fail(asyncSendDeleted, ErrSpaceDeleted, false)
		}
		if task.stopRequested.Load() {
			return fail(asyncSendCanceled, ErrServerClosed, false)
		}
		if task.cancelRequested.Load() {
			return fail(asyncSendCanceled, ErrBroadcastCanceled, false)
		}
		if task.authUnsupported.Load() {
			return fail(asyncSendFailed, ErrSpaceBroadcastAuthUnsupported, false)
		}
		if frame == nil {
			if !c.reserveQueuedBytes(size) {
				return fail(asyncSendFailed, ErrQueuedBytesExceeded, true)
			}
			localReserved = true
			globalCharged := false
			var globalServer *Server
			globalBytes := int64(0)
			if size > 0 {
				if owner := c.WSServer; owner != nil {
					charged, ok := owner.reserveGlobalQueuedBytesCharged(size)
					if !ok {
						return fail(asyncSendFailed, ErrQueuedBytesExceeded, true)
					}
					if charged {
						globalCharged = true
						globalServer = owner
						globalBytes = size
					}
				}
			}
			msg := outboundMessage{
				messageType:   messageType,
				data:          data,
				localBytes:    size,
				globalBytes:   globalBytes,
				globalCharged: globalCharged,
				globalServer:  globalServer,
				budgeted:      true,
				lease:         lease,
			}
			if lease != nil {
				lease.Enqueue()
			}
			c.ensureWriterStarted()
			if c.poolWriterUnavailable() {
				localReserved = false
				releaseLocks()
				c.releaseMessageBudget(msg)
				c.recordAsyncDropped()
				return asyncSendResult{status: asyncSendFailed, err: ErrClientClosed}
			}
			if c.tryEnqueueSend(msg) {
				leaseHandedOff = true
				localReserved = false
				c.resetDropState()
				releaseLocks()
				c.notePoolEnqueue()
				return asyncSendResult{status: asyncSendEnqueued}
			}
			localReserved = false
			releaseLocks()
			c.releaseMessageBudget(msg)
			c.recordAsyncDropped()
			return asyncSendResult{status: asyncSendFailed, err: ErrSendQueueFull}
		}

		// frame 共享帧预算状态机。
		if !localReserved {
			if !c.reserveQueuedBytes(size) {
				return fail(asyncSendFailed, ErrQueuedBytesExceeded, true)
			}
			localReserved = true
		}
		state := frameBudgetState(frame.state.Load())
		for state == frameBudgetUnreserved {
			if hook := frame.beforeReserveCAS; hook != nil {
				hook()
			}
			if frame.tryStartReservation() {
				break
			}
			state = frameBudgetState(frame.state.Load())
		}
		if state == frameBudgetUnreserved {
			if err := frame.reserveGlobal(size); err != nil {
				return fail(asyncSendFailed, err, true)
			}
			state = frameBudgetReserved
		}
		switch state {
		case frameBudgetReserved:
			claim, ok := frame.acquireClaim()
			if !ok {
				return fail(asyncSendFailed, errFrameBudgetClaimExhausted, true)
			}
			msg := outboundMessage{
				messageType: messageType,
				data:        data,
				localBytes:  size,
				budgeted:    true,
				frame:       frame,
				frameClaim:  claim,
				lease:       lease,
			}
			pendingMsg = &msg
			if lease != nil {
				lease.Enqueue()
			}
			c.ensureWriterStarted()
			if c.poolWriterUnavailable() {
				pendingMsg = nil
				releaseLocks()
				localReserved = false
				c.releaseMessageBudget(msg)
				c.recordAsyncDropped()
				return asyncSendResult{status: asyncSendFailed, err: ErrClientClosed}
			}
			if c.tryEnqueueSend(msg) {
				leaseHandedOff = true
				pendingMsg = nil
				localReserved = false
				c.resetDropState()
				releaseLocks()
				c.notePoolEnqueue()
				return asyncSendResult{status: asyncSendEnqueued}
			}
			pendingMsg = nil
			releaseLocks()
			localReserved = false
			c.releaseMessageBudget(msg)
			c.recordAsyncDropped()
			return asyncSendResult{status: asyncSendFailed, err: ErrSendQueueFull}
		case frameBudgetReserving:
			releaseLocks()
			err := waitFrameBudgetReadyAsync(task.ctx, frame, task.abortCh, frameBudgetWaitTimeout)
			if err != nil {
				if errors.Is(err, errBroadcastTaskAborted) {
					releaseLocal()
					return asyncSendResult{status: asyncSendAborted, err: err}
				}
				if _, aborted, _ := task.abortedOutcome(); aborted {
					releaseLocal()
					return asyncSendResult{status: asyncSendAborted, err: err}
				}
				return fail(asyncSendFailed, err, true)
			}
			if status, aborted, err := task.abortedOutcome(); aborted {
				releaseLocal()
				return asyncSendResult{status: status, err: err}
			}
			continue
		case frameBudgetFailed:
			err := frame.waitResultError()
			return fail(asyncSendFailed, err, true)
		default:
			return fail(asyncSendFailed, errFrameBudgetClaimExhausted, true)
		}
	}
}
