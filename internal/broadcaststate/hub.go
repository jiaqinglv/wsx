// Package broadcaststate 提供空间异步广播的纯并发安全状态容器：任务队列、
// 每空间 coordinator、活跃任务/字节预算、统计、取消/停止标志与失败样本。
//
// 设计约束：
//   - 不依赖根包 ws，不持有 *Server/*Space/*Client，不执行用户回调，不启动 goroutine。
//   - 零值 Hub 可用（使用 broadcast 默认配置）；首次使用后不得复制。
//   - 锁顺序固定为 Hub.mu -> Task.mu，两把锁均为叶子锁，锁内不调用回调/阻塞 I/O。
//   - 同 Space 整任务串行 FIFO：Next 仅在 coordinator 无 active 时按序认领一个 pending 任务，
//     任务 Complete 后 active 清空，下一次 Next 继续领后继任务；跨 Space 不保证顺序。
//   - 任务终止后通过 Done 通知；任一取消/删除/停止/完成均通过 sync.Once 关闭 AbortCh。
package broadcaststate

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcast"
)

// 容器自身的错误哨兵；根包接入时按既有错误语义映射为公开错误别名。
var (
	// ErrNilHub 表示在 nil Hub 上执行需要 Hub 实例的操作。
	ErrNilHub = errors.New("broadcaststate: nil hub")
	// ErrNilTask 表示在 nil Task 上读取结果。
	ErrNilTask = errors.New("broadcaststate: nil task")
	// ErrHubStopped 表示 Hub 已停止接纳新任务。
	ErrHubStopped = errors.New("broadcaststate: hub stopped")
	// ErrSpaceLimit 表示活动 Space coordinator 数量达到 MaxSpaces 上限。
	ErrSpaceLimit = errors.New("broadcaststate: max active spaces exceeded")
	// ErrQueueFull 表示活动任务数量达到 QueueSize 上限。
	ErrQueueFull = errors.New("broadcaststate: active task queue full")
	// ErrQueuedBytesExceeded 表示任务 payload 字节超过 QueueBytes 预算。
	ErrQueuedBytesExceeded = errors.New("broadcaststate: queued bytes exceeded")
	// ErrHubActive 表示 Hub 仍有未收敛任务，不能 Reset。
	ErrHubActive = errors.New("broadcaststate: hub has active tasks")
	// ErrServerClosed 表示任务因 Hub 停止/关闭而中止。
	ErrServerClosed = errors.New("broadcaststate: server closed")
	// ErrSpaceDeleted 表示任务因 Space 删除而中止。
	ErrSpaceDeleted = errors.New("broadcaststate: space deleted")
	// ErrBroadcastCanceled 表示任务被显式取消。
	ErrBroadcastCanceled = errors.New("broadcaststate: broadcast canceled")
	// ErrRecipientFailed 表示收件人入队失败且未提供具体错误。
	ErrRecipientFailed = errors.New("broadcaststate: broadcast recipient failed")
	// ErrAuthUnsupported 表示异步认证能力不受支持。
	ErrAuthUnsupported = errors.New("broadcaststate: auth unsupported")
)

// Config 是 Hub 的归一化配置，字段含义与根包异步广播配置一致。
type Config struct {
	// Workers 异步广播固定 worker/分片数。
	Workers int
	// QueueSize 最大活动任务数。
	QueueSize int
	// QueueBytes 任务 payload 字节上限。
	QueueBytes int64
	// MaxSpaces 最大活动空间 coordinator 数。
	MaxSpaces int
	// MaxErrorSamples 错误样本上限。
	MaxErrorSamples int
	// AuthWorkers 认证执行器槽位数。
	AuthWorkers int
	// AuthTimeout 单次认证回调超时。
	AuthTimeout time.Duration
}

// DefaultConfig 返回与根包一致的默认异步广播配置。
func DefaultConfig() Config {
	return Config{
		Workers:         broadcast.DefaultWorkers,
		QueueSize:       broadcast.DefaultQueueSize,
		QueueBytes:      broadcast.DefaultQueueBytes,
		MaxSpaces:       broadcast.DefaultMaxSpaces,
		MaxErrorSamples: broadcast.DefaultMaxSamples,
		AuthWorkers:     broadcast.DefaultAuthWorkers,
		AuthTimeout:     time.Duration(broadcast.DefaultAuthTimeout) * time.Second,
	}
}

// NormalizeConfig 将手工配置归一为有效值：非正值使用默认值，超上限按上限钳制。
func NormalizeConfig(cfg Config) Config {
	out := DefaultConfig()
	if cfg.Workers > 0 {
		out.Workers = clampInt(cfg.Workers, broadcast.MaxWorkers)
	}
	if cfg.QueueSize > 0 {
		out.QueueSize = clampInt(cfg.QueueSize, broadcast.MaxQueueSize)
	}
	if cfg.QueueBytes > 0 {
		out.QueueBytes = clampInt64(cfg.QueueBytes, broadcast.MaxQueueBytes)
	}
	if cfg.MaxSpaces > 0 {
		out.MaxSpaces = clampInt(cfg.MaxSpaces, broadcast.MaxMaxSpaces)
	}
	if cfg.MaxErrorSamples > 0 {
		out.MaxErrorSamples = clampInt(cfg.MaxErrorSamples, broadcast.MaxMaxErrorSamples)
	}
	if cfg.AuthWorkers > 0 {
		out.AuthWorkers = clampInt(cfg.AuthWorkers, broadcast.MaxAuthWorkers)
	}
	if cfg.AuthTimeout > 0 {
		out.AuthTimeout = clampDuration(cfg.AuthTimeout, time.Duration(broadcast.MaxAuthTimeoutSeconds)*time.Second)
	}
	return out
}

// clampInt 将正 int 限制在 max 以内。
func clampInt(v, limit int) int {
	if v > limit {
		return limit
	}
	return v
}

// clampInt64 将正 int64 限制在 max 以内。
func clampInt64(v, limit int64) int64 {
	if v > limit {
		return limit
	}
	return v
}

// clampDuration 将正 Duration 限制在 max 以内。
func clampDuration(v, limit time.Duration) time.Duration {
	if v > limit {
		return limit
	}
	return v
}

// Outcome 是单收件人的最终决策分类。
type Outcome uint8

const (
	// OutcomeEnqueued 表示已成功入队。
	OutcomeEnqueued Outcome = iota
	// OutcomeSkipped 表示收件人已关闭/已无成员关系而跳过。
	OutcomeSkipped
	// OutcomeFailed 表示失败。
	OutcomeFailed
	// OutcomeDeleted 表示因 Space 删除中止。
	OutcomeDeleted
	// OutcomeCanceled 表示因取消/停止/ctx 结束中止。
	OutcomeCanceled
	// OutcomeAuthUnsupported 表示认证能力不支持（计入 Failed 并标记任务 authUnsupported）。
	OutcomeAuthUnsupported
)

// RecipientSample 是一条收件人失败/删除/取消错误样本。
type RecipientSample struct {
	// ClientID 收件人客户端 ID。
	ClientID int64
	// Err 收件人错误。
	Err error
}

// Result 是一次任务的最终/快照结果；收件人桶互斥求和等于 Recipients。
type Result struct {
	// Recipients 收件人总数。
	Recipients int
	// Enqueued 成功入队数。
	Enqueued int
	// Skipped 跳过数。
	Skipped int
	// Failed 失败数。
	Failed int
	// Deleted 因空间删除失败数。
	Deleted int
	// Canceled 因取消未处理数。
	Canceled int
	// Samples 错误样本。
	Samples []RecipientSample
	// Omitted 因样本上限被省略的错误数。
	Omitted int
}

// Stats 是 Hub 的运行统计快照；计数单调递增，活跃度为瞬时观测。
type Stats struct {
	// ActiveTasks 活动任务数。
	ActiveTasks int
	// ActiveTaskBytes 活动任务占用字节数。
	ActiveTaskBytes int64
	// ActiveSpaces 活动空间 coordinator 数。
	ActiveSpaces int
	// Enqueued 累计入队任务数。
	Enqueued uint64
	// Rejected 累计拒绝任务数。
	Rejected uint64
	// QueueFull 因队列满拒绝次数。
	QueueFull uint64
	// Canceled 取消任务数。
	Canceled uint64
	// Completed 完成任务数。
	Completed uint64
	// Failed 失败任务数。
	Failed uint64
	// Deleted 因空间删除结束任务数。
	Deleted uint64
	// AuthActive 当前活跃认证槽位数。
	AuthActive int64
	// AuthResidual 超时后残留认证回调数。
	AuthResidual int64
	// AuthTimeouts 认证回调超时次数。
	AuthTimeouts uint64
	// AuthCapacityExhausted 认证槽位耗尽次数。
	AuthCapacityExhausted uint64
	// AuthRejected 认证拒绝次数。
	AuthRejected uint64
	// 广播阶段耗时/扇出观测（同步/原子递增；有界常量内存，无直方图桶）。
	QueueWaitNanos uint64
	// QueueWaitMaxNanos 队列等待最大耗时（纳秒）。
	QueueWaitMaxNanos int64
	// SnapshotNanos 收件人快照总耗时（纳秒）。
	SnapshotNanos uint64
	// SnapshotMaxNanos 收件人快照最大耗时（纳秒）。
	SnapshotMaxNanos int64
	// FanoutNanos 分发总耗时（纳秒）。
	FanoutNanos uint64
	// FanoutMaxNanos 分发最大耗时（纳秒）。
	FanoutMaxNanos int64
	// Batches 累计处理批次数。
	Batches uint64
	// BatchDrains worker 排空次数。
	BatchDrains uint64
	// BatchJobs worker 排空处理任务数。
	BatchJobs uint64
}

// Hub 是空间异步广播的纯状态 owner。零值可用；首次使用后不得复制。
type Hub[K comparable] struct {
	cfg Config

	mu              sync.Mutex
	stopping        bool
	coords          map[K]*coordinator[K]
	tasks           map[*Task[K]]struct{}
	activeTasks     int
	activeTaskBytes int64
	nextSeq         uint64

	statsEnqueued  atomic.Uint64
	statsRejected  atomic.Uint64
	statsQueueFull atomic.Uint64
	statsCanceled  atomic.Uint64
	statsCompleted atomic.Uint64
	statsFailed    atomic.Uint64
	statsDeleted   atomic.Uint64

	authActive            atomic.Int64
	authResidual          atomic.Int64
	authTimeouts          atomic.Uint64
	authCapacityExhausted atomic.Uint64
	authRejected          atomic.Uint64

	queueWaitNanos    atomic.Uint64
	queueWaitMaxNanos atomic.Int64
	snapshotNanos     atomic.Uint64
	snapshotMaxNanos  atomic.Int64
	fanoutNanos       atomic.Uint64
	fanoutMaxNanos    atomic.Int64
	batches           atomic.Uint64
	batchDrains       atomic.Uint64
	batchJobs         atomic.Uint64
}

// coordinator 按空间维护活动/待处理任务顺序。
type coordinator[K comparable] struct {
	space    K
	pending  []*Task[K]
	active   *Task[K]
	detached bool
}

const (
	abortCanceled uint8 = 1 << iota
	abortDeleted
	abortStopped
	abortAuthUnsupported
)

// Task 是一次已接纳的异步广播任务状态；零值不可直接使用（须由 Hub.Submit 创建）。
type Task[K comparable] struct {
	hub          *Hub[K]
	coord        *coordinator[K]
	seq          uint64
	space        K
	payloadBytes int64
	maxSamples   int
	value        any

	mu             sync.Mutex
	started        bool
	snapshotTaken  bool
	finished       bool
	abortFlags     uint8
	contextErr     error
	fatalErr       error
	result         Result
	samples        []RecipientSample
	sampleBuf      [4]RecipientSample
	err            error
	pendingBatches int
	pendingAuth    int

	abortOnce sync.Once
	abortCh   chan struct{}
	done      chan struct{}
}

// NewHub 创建使用归一化配置的 Hub。
func NewHub[K comparable](cfg Config) *Hub[K] {
	return &Hub[K]{
		cfg:    NormalizeConfig(cfg),
		coords: make(map[K]*coordinator[K]),
		tasks:  make(map[*Task[K]]struct{}),
	}
}

// ensureInitLocked 惰性归一化零值 Hub 的内部配置与映射；调用方必须持有 h.mu。
func (h *Hub[K]) ensureInitLocked() {
	if h.coords == nil {
		h.cfg = NormalizeConfig(h.cfg)
		h.coords = make(map[K]*coordinator[K])
		h.tasks = make(map[*Task[K]]struct{})
	}
}

// Config 返回当前归一化配置；nil 接收者返回默认配置。
func (h *Hub[K]) Config() Config {
	if h == nil {
		return DefaultConfig()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	return h.cfg
}

// Submit 接纳一个异步广播任务并加入对应 Space 的 FIFO pending 队列。
// 停止态/空间上限/任务数上限/字节上限失败时递增 Rejected 并返回对应错误；
// payloadBytes 为负按 0 处理。成功仅更新状态，不启动 goroutine、不执行回调。
func (h *Hub[K]) Submit(space K, payloadBytes int64) (*Task[K], error) {
	return h.SubmitWithValue(space, payloadBytes, nil)
}

// SubmitWithValue 与 Submit 语义一致，并将调用方不透明值绑定到任务（Task.Value 读取）。
func (h *Hub[K]) SubmitWithValue(space K, payloadBytes int64, value any) (*Task[K], error) {
	if h == nil {
		return nil, ErrNilHub
	}
	if payloadBytes < 0 {
		payloadBytes = 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	if h.stopping {
		h.statsRejected.Add(1)
		return nil, ErrHubStopped
	}
	coord := h.coords[space]
	if coord == nil && len(h.coords) >= h.cfg.MaxSpaces {
		h.statsRejected.Add(1)
		return nil, ErrSpaceLimit
	}
	if h.activeTasks >= h.cfg.QueueSize {
		h.statsRejected.Add(1)
		h.statsQueueFull.Add(1)
		return nil, ErrQueueFull
	}
	if payloadBytes > h.cfg.QueueBytes || h.activeTaskBytes > h.cfg.QueueBytes-payloadBytes {
		h.statsRejected.Add(1)
		return nil, ErrQueuedBytesExceeded
	}
	if coord == nil {
		coord = &coordinator[K]{space: space}
		h.coords[space] = coord
	}
	h.nextSeq++
	task := &Task[K]{
		hub:          h,
		coord:        coord,
		seq:          h.nextSeq,
		space:        space,
		payloadBytes: payloadBytes,
		maxSamples:   h.cfg.MaxErrorSamples,
		value:        value,
		abortCh:      make(chan struct{}),
		done:         make(chan struct{}),
	}
	h.tasks[task] = struct{}{}
	h.activeTasks++
	h.activeTaskBytes += payloadBytes
	h.statsEnqueued.Add(1)
	coord.pending = append(coord.pending, task)
	return task, nil
}

// Next 在指定 Space 无 active 任务时按 FIFO 认领下一个 pending 任务并标记为 active。
// 停止态/无 coordinator/已有 active/无 pending 时返回 (nil, false)。
func (h *Hub[K]) Next(space K) (*Task[K], bool) {
	if h == nil {
		return nil, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	if h.stopping {
		return nil, false
	}
	coord := h.coords[space]
	if coord == nil || coord.detached || coord.active != nil {
		return nil, false
	}
	if len(coord.pending) == 0 {
		if h.coords[space] == coord {
			delete(h.coords, space)
		}
		coord.detached = true
		return nil, false
	}
	task := coord.pending[0]
	coord.pending[0] = nil
	coord.pending = coord.pending[1:]
	task.mu.Lock()
	task.started = true
	task.mu.Unlock()
	coord.active = task
	return task, true
}

// Cancel 幂等请求取消任务：未开始快照（pending）的任务立即收敛；已开始任务仅记录取消
// 标志与解析 AbortCh，等待调用方 Complete。任务已完成/不属于该 Hub 或已请求取消返回 false。
func (h *Hub[K]) Cancel(task *Task[K]) bool {
	if h == nil || task == nil || task.hub != h {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	task.mu.Lock()
	if task.finished || task.abortFlags&abortCanceled != 0 {
		task.mu.Unlock()
		return false
	}
	task.abortFlags |= abortCanceled
	claim := !task.started
	task.mu.Unlock()
	task.requestAbort()
	if claim {
		finalizeLocked(h, task)
	}
	return true
}

// Complete 执行唯一终态收敛：合并中止/ctx/致命错误、计算 Omitted、释放活跃预算与
// coordinator 名额、关闭 Done/AbortCh。已完成、nil 或不属于该 Hub 返回 false。
func (h *Hub[K]) Complete(task *Task[K]) bool {
	if h == nil || task == nil || task.hub != h {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return finalizeLocked(h, task)
}

// Drain 开始停止 Hub（幂等）：摘除全部 coordinator 与 pending 队列，标记所有未完成任务
// 停止原因并立即收敛未开始任务，返回按提交序排列的已开始但尚未 Complete 的任务。
// 无可返回任务时返回 nil。Close 等价于丢弃 Drain 返回值。
func (h *Hub[K]) Drain() []*Task[K] {
	remaining, _ := h.DrainWithResult()
	return remaining
}

// DrainWithResult 语义同 Drain，并额外返回本次立即收敛的未开始任务（按提交序排列）。
func (h *Hub[K]) DrainWithResult() (remaining, finalized []*Task[K]) {
	if h == nil {
		return nil, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	h.stopping = true
	for space, coord := range h.coords {
		delete(h.coords, space)
		coord.detached = true
		coord.pending = nil
	}
	tasks := make([]*Task[K], 0, len(h.tasks))
	for task := range h.tasks {
		tasks = append(tasks, task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].seq < tasks[j].seq })
	for _, task := range tasks {
		task.mu.Lock()
		task.abortFlags |= abortStopped
		started := task.started
		task.mu.Unlock()
		task.requestAbort()
		if !started {
			if finalizeLocked(h, task) {
				finalized = append(finalized, task)
			}
			continue
		}
		remaining = append(remaining, task)
	}
	return remaining, finalized
}

// Close 幂等停止 Hub：等价于开始停止并丢弃仍需调用方 Complete 的任务列表。
func (h *Hub[K]) Close() {
	_ = h.Drain()
}

// DeleteSpace 在 Space 删除时摘除其 coordinator：pending 任务标记删除并立即收敛；
// 已 active 任务标记删除并解析 AbortCh，等待调用方 Complete。未知 Space 为无操作。
func (h *Hub[K]) DeleteSpace(space K) {
	h.DeleteSpaceWithResult(space)
}

// DeleteSpaceWithResult 语义同 DeleteSpace，并返回本次立即收敛的 pending 任务与
// 仍处于 active 的任务（无则为 nil）。
func (h *Hub[K]) DeleteSpaceWithResult(space K) (finalized []*Task[K], active *Task[K]) {
	if h == nil {
		return nil, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	coord := h.coords[space]
	if coord == nil {
		return nil, nil
	}
	delete(h.coords, space)
	coord.detached = true
	pending := coord.pending
	coord.pending = nil
	for _, task := range pending {
		task.mu.Lock()
		task.abortFlags |= abortDeleted
		task.mu.Unlock()
		task.requestAbort()
		if finalizeLocked(h, task) {
			finalized = append(finalized, task)
		}
	}
	if a := coord.active; a != nil {
		a.mu.Lock()
		a.abortFlags |= abortDeleted
		a.mu.Unlock()
		a.requestAbort()
		active = a
	}
	return finalized, active
}

// finalizeLocked 在持有 h.mu 时完成唯一终态收敛；内部按 Hub.mu -> Task.mu 顺序加锁。
func finalizeLocked[K comparable](h *Hub[K], task *Task[K]) bool {
	// 幂等收敛：并发 finalize 只有首个调用者发布结果，其余直接返回 false。
	task.mu.Lock()
	if task.finished {
		task.mu.Unlock()
		return false
	}
	if !task.snapshotTaken {
		task.result = Result{}
		task.samples = nil
	}
	// 样本按 ClientID 排序，并根据各失败桶总数与已保留样本数计算被省略数量。
	if len(task.samples) > 1 {
		sortRecipientSamples(task.samples)
	}
	omitted := task.result.Failed + task.result.Deleted + task.result.Canceled - len(task.samples)
	if omitted < 0 {
		omitted = 0
	}
	task.result.Omitted = omitted
	// 按停止/删除/认证不支持/取消/上下文/致命错误顺序去重收集终止原因。
	errs := make([]error, 0, 6)
	addErr := func(err error) {
		for _, existing := range errs {
			if existing == err || existing.Error() == err.Error() {
				return
			}
		}
		errs = append(errs, err)
	}
	if task.abortFlags&abortStopped != 0 {
		addErr(ErrServerClosed)
	}
	if task.abortFlags&abortDeleted != 0 {
		addErr(ErrSpaceDeleted)
	}
	if task.abortFlags&abortAuthUnsupported != 0 {
		addErr(ErrAuthUnsupported)
	}
	if task.abortFlags&abortCanceled != 0 {
		addErr(ErrBroadcastCanceled)
	}
	if task.contextErr != nil {
		addErr(task.contextErr)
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
	stopped := task.abortFlags&abortStopped != 0
	ctxErr := task.contextErr
	task.mu.Unlock()

	// 发布结果并释放 Task 锁后再更新 hub 统计与 coordinator 链，缩短 Task 锁持有时间。
	delete(h.tasks, task)
	h.activeTasks--
	h.activeTaskBytes -= task.payloadBytes
	switch {
	case finalErr == nil:
		h.statsCompleted.Add(1)
	case errors.Is(finalErr, ErrSpaceDeleted):
		h.statsDeleted.Add(1)
	case errors.Is(finalErr, ErrBroadcastCanceled) || ctxErr != nil || stopped:
		h.statsCanceled.Add(1)
	default:
		h.statsFailed.Add(1)
	}

	// 空间无活动/待处理任务时回收 coordinator，最后唤醒任务等待者。
	coord := task.coord
	if coord != nil && !coord.detached {
		if coord.active == task {
			coord.active = nil
		}
		coord.pending = removeTask(coord.pending, task)
		if coord.active == nil && len(coord.pending) == 0 {
			if h.coords[coord.space] == coord {
				delete(h.coords, coord.space)
			}
			coord.detached = true
		}
	}
	task.requestAbort()
	close(task.done)
	return true
}

// removeTask 从 pending 切片中移除指定任务并保持顺序。
func removeTask[K comparable](list []*Task[K], target *Task[K]) []*Task[K] {
	for i, t := range list {
		if t == target {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = nil
			return list[:len(list)-1]
		}
	}
	return list
}

// sortRecipientSamples 在错误路径按 ClientID 升序稳定排序样本，保持确定性顺序。
func sortRecipientSamples(samples []RecipientSample) {
	for i := 1; i < len(samples); i++ {
		s := samples[i]
		j := i - 1
		for j >= 0 && samples[j].ClientID > s.ClientID {
			samples[j+1] = samples[j]
			j--
		}
		samples[j+1] = s
	}
}

// RecordOutcome 累计单收件人决策结果；受限错误样本保存前 maxSamples 条。
// 已完成、nil 或不属于该 Hub 的任务被忽略。
func (h *Hub[K]) RecordOutcome(task *Task[K], outcome Outcome, clientID int64, err error) {
	if h == nil || task == nil || task.hub != h {
		return
	}
	task.mu.Lock()
	if !task.finished {
		task.addOutcomeLocked(outcome, clientID, err)
	}
	task.mu.Unlock()
}

// addOutcomeLocked 在任务锁内累计收件人结果并保留错误样本。
func (t *Task[K]) addOutcomeLocked(outcome Outcome, clientID int64, err error) {
	switch outcome {
	case OutcomeEnqueued:
		t.result.Enqueued++
	case OutcomeSkipped:
		t.result.Skipped++
	case OutcomeFailed:
		t.result.Failed++
	case OutcomeDeleted:
		t.result.Deleted++
	case OutcomeCanceled:
		t.result.Canceled++
	case OutcomeAuthUnsupported:
		t.result.Failed++
		t.abortFlags |= abortAuthUnsupported
		if err == nil {
			err = ErrAuthUnsupported
		}
		outcome = OutcomeFailed
	default:
		t.result.Failed++
		outcome = OutcomeFailed
	}
	switch outcome {
	case OutcomeFailed, OutcomeDeleted, OutcomeCanceled:
		if len(t.samples) < t.maxSamples {
			if err == nil {
				switch outcome {
				case OutcomeDeleted:
					err = ErrSpaceDeleted
				case OutcomeCanceled:
					err = ErrBroadcastCanceled
				default:
					err = ErrRecipientFailed
				}
			}
			if t.samples == nil {
				t.samples = t.sampleBuf[:0]
			}
			t.samples = append(t.samples, RecipientSample{ClientID: clientID, Err: err})
		}
	}
}

// MarkTaskAborted 在任务未完成时记录中止原因标志（Deleted/Canceled/AuthUnsupported），
// 供根包适配层在未经过 Cancel/DeleteSpace/Drain 的路径同步统计分类；其他 outcome 忽略。
func (h *Hub[K]) MarkTaskAborted(task *Task[K], outcome Outcome) bool {
	if h == nil || task == nil || task.hub != h {
		return false
	}
	task.mu.Lock()
	defer task.mu.Unlock()
	if task.finished {
		return false
	}
	switch outcome {
	case OutcomeDeleted:
		task.abortFlags |= abortDeleted
	case OutcomeCanceled:
		task.abortFlags |= abortCanceled
	case OutcomeAuthUnsupported:
		task.abortFlags |= abortAuthUnsupported
	default:
		return false
	}
	return true
}

// SetRecipients 记录快照收件人总数并标记已进入快照阶段；负数按 0 处理，已完成任务忽略。
func (h *Hub[K]) SetRecipients(task *Task[K], recipients int) {
	if h == nil || task == nil || task.hub != h {
		return
	}
	if recipients < 0 {
		recipients = 0
	}
	task.mu.Lock()
	if !task.finished {
		task.snapshotTaken = true
		task.result.Recipients = recipients
	}
	task.mu.Unlock()
}

// SetContextErr 记录任务的上下文终止错误（保留首个非 nil 值）；nil/已完成任务忽略。
func (h *Hub[K]) SetContextErr(task *Task[K], err error) {
	if h == nil || task == nil || task.hub != h || err == nil {
		return
	}
	task.mu.Lock()
	if !task.finished && task.contextErr == nil {
		task.contextErr = err
	}
	task.mu.Unlock()
}

// SetFatalErr 记录任务致命错误（保留首个非 nil 值）；nil/已完成任务忽略。
func (h *Hub[K]) SetFatalErr(task *Task[K], err error) {
	if h == nil || task == nil || task.hub != h || err == nil {
		return
	}
	task.mu.Lock()
	if !task.finished && task.fatalErr == nil {
		task.fatalErr = err
	}
	task.mu.Unlock()
}

// SetPending 设置任务剩余批次与认证请求计数；负数按 0 处理，已完成任务忽略。
func (h *Hub[K]) SetPending(task *Task[K], batches, auth int) {
	if h == nil || task == nil || task.hub != h {
		return
	}
	if batches < 0 {
		batches = 0
	}
	if auth < 0 {
		auth = 0
	}
	task.mu.Lock()
	if !task.finished {
		task.pendingBatches = batches
		task.pendingAuth = auth
	}
	task.mu.Unlock()
}

// AddPendingAuth 递增任务待收敛认证请求计数；已完成任务忽略。
func (h *Hub[K]) AddPendingAuth(task *Task[K]) {
	if h == nil || task == nil || task.hub != h {
		return
	}
	task.mu.Lock()
	if !task.finished {
		task.pendingAuth++
	}
	task.mu.Unlock()
}

// BatchDone 递减一个待收敛批次计数；当 pendingBatches 与 pendingAuth 均为 0 时
// 自动 Complete。返回本次调用是否完成任务；nil/已完成/不属于该 Hub 返回 false。
func (h *Hub[K]) BatchDone(task *Task[K]) bool { return h.pendingDone(task, true) }

// AuthDone 递减一个待收敛认证请求计数；计数归零条件与返回值同 BatchDone。
func (h *Hub[K]) AuthDone(task *Task[K]) bool { return h.pendingDone(task, false) }

// pendingDone 在 hub 锁内将任务从 coordinator pending 列表移除。
func (h *Hub[K]) pendingDone(task *Task[K], batch bool) bool {
	if h == nil || task == nil || task.hub != h {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	task.mu.Lock()
	if task.finished {
		task.mu.Unlock()
		return false
	}
	if batch {
		if task.pendingBatches > 0 {
			task.pendingBatches--
		}
	} else if task.pendingAuth > 0 {
		task.pendingAuth--
	}
	claim := task.pendingBatches == 0 && task.pendingAuth == 0
	task.mu.Unlock()
	if !claim {
		return false
	}
	return finalizeLocked(h, task)
}

// TryAcquireAuthSlot 尝试占用一个异步认证固定槽位；耗尽时递增容量耗尽/拒绝计数并失败关闭。
func (h *Hub[K]) TryAcquireAuthSlot() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	limit := int64(h.cfg.AuthWorkers)
	for {
		cur := h.authActive.Load()
		if cur >= limit {
			h.authCapacityExhausted.Add(1)
			h.authRejected.Add(1)
			return false
		}
		if h.authActive.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// ReleaseAuthSlot 归还一个异步认证槽位；下溢时忽略，不产生负计数。
func (h *Hub[K]) ReleaseAuthSlot() {
	if h == nil {
		return
	}
	for {
		cur := h.authActive.Load()
		if cur <= 0 {
			return
		}
		if h.authActive.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// AddAuthResidual 递增认证超时后仍未返回的残留回调计数。
func (h *Hub[K]) AddAuthResidual() {
	if h == nil {
		return
	}
	h.authResidual.Add(1)
}

// ReleaseAuthResidual 递减残留回调计数；下溢时忽略。
func (h *Hub[K]) ReleaseAuthResidual() {
	if h == nil {
		return
	}
	for {
		cur := h.authResidual.Load()
		if cur <= 0 {
			return
		}
		if h.authResidual.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// RecordAuthTimeout 递增认证超时计数与认证拒绝计数。
func (h *Hub[K]) RecordAuthTimeout() {
	if h == nil {
		return
	}
	h.authTimeouts.Add(1)
	h.authRejected.Add(1)
}

// RecordAuthRejected 递增认证拒绝计数（拒绝/panic/策略版本失配等）。
func (h *Hub[K]) RecordAuthRejected() {
	if h == nil {
		return
	}
	h.authRejected.Add(1)
}

// RecordRejectedSubmit 递增提交拒绝计数（调用方前置校验失败且尚未进入 Submit 时使用）。
func (h *Hub[K]) RecordRejectedSubmit() {
	if h == nil {
		return
	}
	h.statsRejected.Add(1)
}

// durationNanos 将非负 Duration 拆为总纳秒与 int64 纳秒。
func durationNanos(d time.Duration) (uint64, int64) {
	if d < 0 {
		return 0, 0
	}
	return uint64(d), int64(d)
}

// updateMaxInt64 以 CAS 更新原子最大观测值。
func updateMaxInt64(dst *atomic.Int64, v int64) {
	if v <= 0 {
		return
	}
	for {
		old := dst.Load()
		if v <= old || dst.CompareAndSwap(old, v) {
			return
		}
	}
}

// RecordQueueWait 记录任务从提交被接纳到 worker 开始处理前的排队等待耗时。
func (h *Hub[K]) RecordQueueWait(d time.Duration) {
	if h == nil {
		return
	}
	ns, raw := durationNanos(d)
	h.queueWaitNanos.Add(ns)
	updateMaxInt64(&h.queueWaitMaxNanos, raw)
}

// RecordSnapshot 记录一次广播成员快照阶段耗时。
func (h *Hub[K]) RecordSnapshot(d time.Duration) {
	if h == nil {
		return
	}
	ns, raw := durationNanos(d)
	h.snapshotNanos.Add(ns)
	updateMaxInt64(&h.snapshotMaxNanos, raw)
}

// RecordFanout 记录一次广播从派发开始到任务终态的扇出耗时。
func (h *Hub[K]) RecordFanout(d time.Duration) {
	if h == nil {
		return
	}
	ns, raw := durationNanos(d)
	h.fanoutNanos.Add(ns)
	updateMaxInt64(&h.fanoutMaxNanos, raw)
}

// RecordBatch 递增已执行的广播分片批次计数。
func (h *Hub[K]) RecordBatch() {
	if h == nil {
		return
	}
	h.batches.Add(1)
}

// RecordBatchDrain 记录一次 worker 队列批量取出操作及其任务数。
func (h *Hub[K]) RecordBatchDrain(jobs int) {
	if h == nil {
		return
	}
	if jobs < 1 {
		jobs = 1
	}
	h.batchDrains.Add(1)
	h.batchJobs.Add(uint64(jobs))
}

// Tasks 返回当前未完成任务按提交序排列的快照；nil 接收者返回 nil。
func (h *Hub[K]) Tasks() []*Task[K] {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	tasks := make([]*Task[K], 0, len(h.tasks))
	for task := range h.tasks {
		tasks = append(tasks, task)
	}
	h.mu.Unlock()
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].seq < tasks[j].seq })
	return tasks
}

// TasksForSpace 返回指定 Space 当前未完成任务按提交序排列的快照；nil 接收者返回 nil。
func (h *Hub[K]) TasksForSpace(space K) []*Task[K] {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	tasks := make([]*Task[K], 0)
	for task := range h.tasks {
		if task.space == space {
			tasks = append(tasks, task)
		}
	}
	h.mu.Unlock()
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].seq < tasks[j].seq })
	return tasks
}

// HasPending 报告指定 Space 是否存在可被 Next 认领的 pending 任务
// （coordinator 存活、无 active 且 pending 非空）；nil 接收者返回 false。
func (h *Hub[K]) HasPending(space K) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	coord := h.coords[space]
	return coord != nil && !coord.detached && coord.active == nil && len(coord.pending) > 0
}

// Stats 返回 Hub 的瞬时活跃度与累计统计快照；nil 接收者返回零值。
func (h *Hub[K]) Stats() Stats {
	if h == nil {
		return Stats{}
	}
	h.mu.Lock()
	st := Stats{
		ActiveTasks:     h.activeTasks,
		ActiveTaskBytes: h.activeTaskBytes,
		ActiveSpaces:    len(h.coords),
	}
	h.mu.Unlock()
	st.Enqueued = h.statsEnqueued.Load()
	st.Rejected = h.statsRejected.Load()
	st.QueueFull = h.statsQueueFull.Load()
	st.Canceled = h.statsCanceled.Load()
	st.Completed = h.statsCompleted.Load()
	st.Failed = h.statsFailed.Load()
	st.Deleted = h.statsDeleted.Load()
	st.AuthActive = h.authActive.Load()
	st.AuthResidual = h.authResidual.Load()
	st.AuthTimeouts = h.authTimeouts.Load()
	st.AuthCapacityExhausted = h.authCapacityExhausted.Load()
	st.AuthRejected = h.authRejected.Load()
	st.QueueWaitNanos = h.queueWaitNanos.Load()
	st.QueueWaitMaxNanos = h.queueWaitMaxNanos.Load()
	st.SnapshotNanos = h.snapshotNanos.Load()
	st.SnapshotMaxNanos = h.snapshotMaxNanos.Load()
	st.FanoutNanos = h.fanoutNanos.Load()
	st.FanoutMaxNanos = h.fanoutMaxNanos.Load()
	st.Batches = h.batches.Load()
	st.BatchDrains = h.batchDrains.Load()
	st.BatchJobs = h.batchJobs.Load()
	return st
}

// Reset 清空全部状态与统计供复用；仅当没有未收敛任务/coordinator 时成功，
// 否则返回 ErrHubActive。nil 接收者返回 ErrNilHub。
func (h *Hub[K]) Reset() error {
	if h == nil {
		return ErrNilHub
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	if h.activeTasks != 0 || len(h.tasks) != 0 || len(h.coords) != 0 ||
		h.authActive.Load() != 0 || h.authResidual.Load() != 0 {
		return ErrHubActive
	}
	h.stopping = false
	h.coords = make(map[K]*coordinator[K])
	h.tasks = make(map[*Task[K]]struct{})
	h.activeTaskBytes = 0
	h.nextSeq = 0
	h.statsEnqueued.Store(0)
	h.statsRejected.Store(0)
	h.statsQueueFull.Store(0)
	h.statsCanceled.Store(0)
	h.statsCompleted.Store(0)
	h.statsFailed.Store(0)
	h.statsDeleted.Store(0)
	h.authTimeouts.Store(0)
	h.authCapacityExhausted.Store(0)
	h.authRejected.Store(0)
	h.queueWaitNanos.Store(0)
	h.queueWaitMaxNanos.Store(0)
	h.snapshotNanos.Store(0)
	h.snapshotMaxNanos.Store(0)
	h.fanoutNanos.Store(0)
	h.fanoutMaxNanos.Store(0)
	h.batches.Store(0)
	h.batchDrains.Store(0)
	h.batchJobs.Store(0)
	return nil
}

// Seq 返回任务提交序号（从 1 开始单调递增）；nil 返回 0。
func (t *Task[K]) Seq() uint64 {
	if t == nil {
		return 0
	}
	return t.seq
}

// Space 返回任务所属 Space key；nil 返回零值。
func (t *Task[K]) Space() K {
	var zero K
	if t == nil {
		return zero
	}
	return t.space
}

// PayloadBytes 返回任务预备的 payload 字节数（负值已在提交时归零）。
func (t *Task[K]) PayloadBytes() int64 {
	if t == nil {
		return 0
	}
	return t.payloadBytes
}

// Value 返回提交时绑定的调用方不透明值；nil 返回 nil。
func (t *Task[K]) Value() any {
	if t == nil {
		return nil
	}
	return t.value
}

// Started 报告任务是否已被 Next 认领（已开始快照阶段）；nil 返回 false。
func (t *Task[K]) Started() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.started
}

// Finished 报告任务是否已终态收敛；nil 返回 false。
func (t *Task[K]) Finished() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.finished
}

// Done 返回任务完成信号通道（Close 后读取 Results 安全）；nil 返回 nil。
func (t *Task[K]) Done() <-chan struct{} {
	if t == nil {
		return nil
	}
	return t.done
}

// AbortCh 返回任务中止信号通道：取消/删除/停止/最终完成时关闭；nil 返回 nil。
func (t *Task[K]) AbortCh() <-chan struct{} {
	if t == nil {
		return nil
	}
	return t.abortCh
}

// Result 返回不可变结果快照与聚合错误（Samples 为独立拷贝）；nil 返回 ErrNilTask。
func (t *Task[K]) Result() (Result, error) {
	if t == nil {
		return Result{}, ErrNilTask
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.snapshotResultLocked()
}

// snapshotResultLocked 在任务锁内复制当前结果与错误样本。
func (t *Task[K]) snapshotResultLocked() (Result, error) {
	res := t.result
	if len(t.samples) > 0 {
		res.Samples = append([]RecipientSample(nil), t.samples...)
	} else {
		res.Samples = nil
	}
	return res, t.err
}

// requestAbort 幂等触发任务取消信号。
func (t *Task[K]) requestAbort() {
	t.abortOnce.Do(func() {
		close(t.abortCh)
	})
}
