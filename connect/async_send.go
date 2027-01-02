package connect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

const (
	defaultSendQueueSize              = 256
	defaultSendQueueMaxQueuedBytes    = int64(64 * 1024 * 1024)
	defaultSendQueueCloseDrainTimeout = time.Second
	defaultSendQueueWaitTimeout       = 5 * time.Second
	minSendQueueWaitTimeout           = time.Millisecond
	maxSendQueueWaitTimeout           = 5 * time.Minute
	defaultAsyncErrorNotifyQueueSize  = 16
	maxErrorNotifyQueueSize           = 4096
	defaultSendQueueMaxWaiters        = 64
	maxSendQueueMaxWaiters            = 4096
	defaultSendQueueMaxWaiterBytes    = int64(16 * 1024 * 1024)
	maxSendQueueMaxWaiterBytes        = int64(1024 * 1024 * 1024)
	defaultAsyncErrorDropLogInterval  = 64
	defaultAsyncLogQueueSize          = 8
	defaultAsyncForceCloseGrace       = 250 * time.Millisecond
	minAsyncForceCloseGrace           = 50 * time.Millisecond
)

// SendFullPolicy 队列满时的背压策略。
type SendFullPolicy string

const (
	// SendFullPolicyReject 队列满立即返回 ErrSendQueueFull（默认）。
	SendFullPolicyReject SendFullPolicy = "reject"
	// SendFullPolicyWait 队列满时在有界预算内 FIFO 等待空位/字节预算。
	SendFullPolicyWait SendFullPolicy = "wait"
)

// asyncErrorEvent 是异步错误通知队列中的事件项。
type asyncErrorEvent struct {
	et         ws.EventError
	err        error
	hasFailure bool
	failure    SendFailure
}

// SendFailure 聚合异步发送失败摘要，经 OnAsyncSendError 派发。
type SendFailure struct {
	// Cause 触发发送失败的原始错误。
	Cause error
	// Enqueued 失败前成功入队的消息数。
	Enqueued int
	// Written 已成功写出的消息数。
	Written int
	// Dropped 被丢弃的消息数。
	Dropped int
	// CloseResult 会话关闭返回的错误（如有）。
	CloseResult error
	// SessionClosed 失败时会话是否已关闭。
	SessionClosed bool
}

// Error 返回触发错误文本；Cause 为空时返回摘要。
func (f SendFailure) Error() string {
	if f.Cause != nil {
		return f.Cause.Error()
	}
	return fmt.Sprintf("async send failed: enqueued=%d written=%d dropped=%d session_closed=%t", f.Enqueued, f.Written, f.Dropped, f.SessionClosed)
}

// Unwrap 返回 Cause，支持 errors.Is/As。
func (f SendFailure) Unwrap() error { return f.Cause }

// SendQueueStats 异步发送队列只读快照；Enabled=false 时返回零值。
type SendQueueStats struct {
	// Enabled 是否启用异步发送队列。
	Enabled bool
	// Size 队列长度上限。
	Size int
	// MaxQueuedBytes 排队字节上限。
	MaxQueuedBytes int64
	// MaxWaiters 最大等待者数。
	MaxWaiters int
	// MaxWaiterBytes 等待者字节上限。
	MaxWaiterBytes int64
	// Queued 当前排队消息数。
	Queued int
	// InFlight 正在写出的消息数。
	InFlight int
	// QueuedBytes 当前排队字节数。
	QueuedBytes int64
	// Waiters 当前等待者数。
	Waiters int
	// WaiterBytes 当前等待者字节数。
	WaiterBytes int64
	// FullPolicy 队列满背压策略。
	FullPolicy SendFullPolicy
	// Enqueued 累计入队消息数。
	Enqueued uint64
	// Written 累计写出消息数。
	Written uint64
	// Rejected 因队列满被拒绝次数。
	Rejected uint64
	// WaitTimeouts 等待入队超时次数。
	WaitTimeouts uint64
	// Closed 因队列关闭失败次数。
	Closed uint64
	// ErrorNotifyQueueDepth 异步错误通知队列当前深度。
	ErrorNotifyQueueDepth int
	// ErrorNotifyDropped 异步错误通知丢弃次数。
	ErrorNotifyDropped uint64
}

// SendQueueConfig 可选的有界异步发送队列配置（默认关闭）。
// 零值（Enabled=false）完全保持同步写行为，不启动 worker、不增加热路径锁或分配。
// Enabled=true 时 Size/MaxQueuedBytes 为 0 使用 connect 默认值（256 帧 / 64MB），
// WriteTimeout 为 0 继承 ClientConfig.WriteTimeout，CloseDrainTimeout 为 0 使用默认 1s；
// FullPolicy 空/reject 默认 Reject、wait 为 opt-in Wait 模式；WaitTimeout 默认 5s（1ms..5m）；
// ErrorNotifyQueueSize 默认 16（1..4096）；MaxWaiters 默认 64（1..4096）；
// MaxWaiterBytes 默认 16MiB（1..1GiB）；任意非法/越界值均为配置错误（即使 Enabled=false 也校验）。
type SendQueueConfig struct {
	// Enabled 是否启用异步发送队列。
	Enabled bool `json:"enabled,omitempty"`
	// Size 队列长度；0 使用默认 256。
	Size int `json:"size,omitempty"`
	// MaxQueuedBytes 排队字节上限；0 使用默认 64MiB。
	MaxQueuedBytes int64 `json:"max_queued_bytes,omitempty"`
	// WriteTimeout 单次写超时；0 继承 ClientConfig.WriteTimeout。
	WriteTimeout time.Duration `json:"write_timeout,omitempty"`
	// CloseDrainTimeout 关闭时排空队列超时；0 使用默认 1s。
	CloseDrainTimeout time.Duration `json:"close_drain_timeout,omitempty"`
	// FullPolicy 队列满策略；空/reject 默认拒绝，wait 启用有界等待。
	FullPolicy SendFullPolicy `json:"full_policy,omitempty"`
	// WaitTimeout 满队列等待超时；0 使用默认 5s。
	WaitTimeout time.Duration `json:"wait_timeout,omitempty"`
	// ErrorNotifyQueueSize 异步错误通知队列容量；0 使用默认 16。
	ErrorNotifyQueueSize int `json:"error_notify_queue_size,omitempty"`
	// MaxWaiters 最大等待者数；0 使用默认 64。
	MaxWaiters int `json:"max_waiters,omitempty"`
	// MaxWaiterBytes 等待者字节上限；0 使用默认 16MiB。
	MaxWaiterBytes int64 `json:"max_waiter_bytes,omitempty"`
	// OnAsyncSendError 异步发送失败聚合回调。
	OnAsyncSendError func(SendFailure) `json:"-"`
}

var (
	errAsyncNotStarted          = fmt.Errorf("client is not started: %w", ws.ErrClientClosed)
	errAsyncNotAuthenticated    = fmt.Errorf("client is not authenticated: %w", ws.ErrNotAuthenticated)
	errAsyncAuthInProgress      = fmt.Errorf("authentication is in progress: %w", ws.ErrAlreadyAuthenticated)
	errAsyncHeartbeatWaiterFull = fmt.Errorf("async heartbeat waiters full: %w", ws.ErrSendQueueFull)
)

// normalizeSendQueueConfig 校验并填充发送队列配置默认值；配置在构造时快照，不支持热切换。
func normalizeSendQueueConfig(cfg SendQueueConfig, inheritedWriteTimeout time.Duration) (SendQueueConfig, error) {
	if cfg.Size < 0 {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeSendQueueSize, fmt.Sprintf("send_queue.size must not be negative, got %d", cfg.Size))
	}
	if cfg.MaxQueuedBytes < 0 {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeMaxQueuedBytes, fmt.Sprintf("send_queue.max_queued_bytes must not be negative, got %d", cfg.MaxQueuedBytes))
	}
	if cfg.WriteTimeout < 0 {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeWriteTimeout, fmt.Sprintf("send_queue.write_timeout must not be negative, got %s", cfg.WriteTimeout))
	}
	if cfg.CloseDrainTimeout < 0 {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeWriteTimeout, fmt.Sprintf("send_queue.close_drain_timeout must not be negative, got %s", cfg.CloseDrainTimeout))
	}
	switch cfg.FullPolicy {
	case "", SendFullPolicyReject, SendFullPolicyWait:
	default:
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeSendFullPolicy, fmt.Sprintf("send_queue.full_policy must be \"reject\" or \"wait\", got %q", cfg.FullPolicy))
	}
	if cfg.WaitTimeout != 0 && (cfg.WaitTimeout < minSendQueueWaitTimeout || cfg.WaitTimeout > maxSendQueueWaitTimeout) {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeSendWaitTimeout, fmt.Sprintf("send_queue.wait_timeout must be in [%s,%s], got %s", minSendQueueWaitTimeout, maxSendQueueWaitTimeout, cfg.WaitTimeout))
	}
	if cfg.ErrorNotifyQueueSize != 0 && (cfg.ErrorNotifyQueueSize < 1 || cfg.ErrorNotifyQueueSize > maxErrorNotifyQueueSize) {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeErrorNotifyQueueSize, fmt.Sprintf("send_queue.error_notify_queue_size must be in [1,%d], got %d", maxErrorNotifyQueueSize, cfg.ErrorNotifyQueueSize))
	}
	if cfg.MaxWaiters != 0 && (cfg.MaxWaiters < 1 || cfg.MaxWaiters > maxSendQueueMaxWaiters) {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeSendMaxWaiters, fmt.Sprintf("send_queue.max_waiters must be in [1,%d], got %d", maxSendQueueMaxWaiters, cfg.MaxWaiters))
	}
	if cfg.MaxWaiterBytes != 0 && (cfg.MaxWaiterBytes < 1 || cfg.MaxWaiterBytes > maxSendQueueMaxWaiterBytes) {
		return SendQueueConfig{}, configError(ws.ConfigErrorCodeSendMaxWaiterBytes, fmt.Sprintf("send_queue.max_waiter_bytes must be in [1,%d], got %d", maxSendQueueMaxWaiterBytes, cfg.MaxWaiterBytes))
	}
	if !cfg.Enabled {
		return cfg, nil
	}
	if cfg.FullPolicy == "" {
		cfg.FullPolicy = SendFullPolicyReject
	}
	if cfg.WaitTimeout == 0 {
		cfg.WaitTimeout = defaultSendQueueWaitTimeout
	}
	if cfg.ErrorNotifyQueueSize == 0 {
		cfg.ErrorNotifyQueueSize = defaultAsyncErrorNotifyQueueSize
	}
	if cfg.MaxWaiters == 0 {
		cfg.MaxWaiters = defaultSendQueueMaxWaiters
	}
	if cfg.MaxWaiterBytes == 0 {
		cfg.MaxWaiterBytes = defaultSendQueueMaxWaiterBytes
	}
	if cfg.Size == 0 {
		cfg.Size = defaultSendQueueSize
	}
	if cfg.MaxQueuedBytes == 0 {
		cfg.MaxQueuedBytes = defaultSendQueueMaxQueuedBytes
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = inheritedWriteTimeout
		if cfg.WriteTimeout <= 0 {
			cfg.WriteTimeout = defaultWriteTimeout
		}
	}
	if cfg.CloseDrainTimeout <= 0 {
		cfg.CloseDrainTimeout = defaultSendQueueCloseDrainTimeout
	}
	return cfg, nil
}

// asyncFrameKind 标识异步发送队列帧类别（数据/认证）。
type asyncFrameKind uint8

const (
	asyncFrameData asyncFrameKind = iota
	asyncFrameAuth
	asyncFrameControl
)

// asyncFrame 是异步发送队列中的单个待写帧。
type asyncFrame struct {
	kind        asyncFrameKind
	messageType int
	data        []byte
	size        int64
	authDone    chan error
	lease       *clientstate.PayloadLease
	op          *syncOp
}

// sendQueue 每个 ClientConnect 会话独立持有的有界预分配环形发送队列与单写 worker 状态。
// 锁顺序：sendQueue.mu -> RWMutex（读 Client 状态）与 pre-start 同步认证的 SendMutex；
// worker 网络写仅在网络写前后短暂持有 SendMutex，不持有队列锁；用户回调绝不在队列锁内执行。
type sendQueue struct {
	mu                sync.Mutex
	cond              *sync.Cond
	size              int
	maxQueuedBytes    int64
	writeTimeout      time.Duration
	closeDrainTimeout time.Duration
	fullPolicy        SendFullPolicy
	waitTimeout       time.Duration
	maxWaiters        int
	maxWaiterBytes    int64

	ring          []asyncFrame
	head          int
	count         int
	queuedBytes   int64
	inFlightCount int
	inFlightBytes int64
	inFlightKind  asyncFrameKind
	inFlightAuth  chan error
	inFlightLease *clientstate.PayloadLease
	inFlightOp    *syncOp

	asyncEnabled  bool
	syncWait      bool
	unifiedWriter bool

	started       bool
	closing       bool
	drainDeadline time.Time
	drainCanceled bool
	drainErr      error
	fatalErr      error
	workerDone    chan struct{}

	authPending bool
	hbPending   bool
	hbWaiters   []chan error
	inFlightHB  []chan error

	waitersHead *asyncWaiter
	waitersTail *asyncWaiter
	waiterCount int
	waiterBytes int64

	enqueued        uint64
	written         uint64
	rejected        uint64
	waitTimeouts    uint64
	closedFrames    uint64
	lastDropped     int
	failureNotified bool
}

const (
	waiterStateWaiting uint8 = iota
	waiterStateGranted
	waiterStateCanceled
	waiterStateClosed
)

// asyncWaiter 一次性等待者：在队列锁下按 FIFO 挂入链表，状态仅从 waiting 单向迁移一次。
type asyncWaiter struct {
	prev  *asyncWaiter
	next  *asyncWaiter
	frame asyncFrame
	bytes int64
	state uint8
	err   error
	done  chan struct{}
}

// prepareAsyncSend 在发布会话（current）前幂等启动异步单写 worker，但不启动读循环/心跳/上下文监听：
// 使 Current()/重连通知可见时 Send 队列已就绪，同时入站事件仍缓冲到 Listen 后由读循环处理，避免初始事件丢失。
func (c *ClientConnect) prepareAsyncSend() {
	if c == nil || c.sendQueue == nil {
		return
	}
	q := c.sendQueue
	q.mu.Lock()
	if q.closing || q.started {
		q.mu.Unlock()
		return
	}
	c.rwMutex.RLock()
	closed := c.isClosedStatus(c.status)
	c.rwMutex.RUnlock()
	if closed {
		q.mu.Unlock()
		return
	}
	q.started = true
	workerDone := make(chan struct{})
	q.workerDone = workerDone
	q.cond.Broadcast()
	q.mu.Unlock()
	faultpoint.Trigger(faultpoint.PointWorkerWake)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.runAsyncWorker()
		close(workerDone)
	}()
}

// newSendQueue 按归一化配置创建异步发送队列。
func newSendQueue(cfg SendQueueConfig) *sendQueue {
	if cfg.FullPolicy == "" {
		cfg.FullPolicy = SendFullPolicyReject
	}
	if cfg.WaitTimeout == 0 {
		cfg.WaitTimeout = defaultSendQueueWaitTimeout
	}
	if cfg.MaxWaiters == 0 {
		cfg.MaxWaiters = defaultSendQueueMaxWaiters
	}
	if cfg.MaxWaiterBytes == 0 {
		cfg.MaxWaiterBytes = defaultSendQueueMaxWaiterBytes
	}
	q := &sendQueue{
		size:              cfg.Size,
		maxQueuedBytes:    cfg.MaxQueuedBytes,
		writeTimeout:      cfg.WriteTimeout,
		closeDrainTimeout: cfg.CloseDrainTimeout,
		fullPolicy:        cfg.FullPolicy,
		waitTimeout:       cfg.WaitTimeout,
		maxWaiters:        cfg.MaxWaiters,
		maxWaiterBytes:    cfg.MaxWaiterBytes,
		ring:              make([]asyncFrame, cfg.Size),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// enqueueFrameLocked 在持有 q.mu 时按字节预算与帧数上限入队；priority 为 true 时插入队首页满足 AUTH 首条。
func (q *sendQueue) enqueueFrameLocked(frame asyncFrame, priority bool) error {
	if frame.size > q.maxQueuedBytes || q.queuedBytes+q.inFlightBytes+frame.size > q.maxQueuedBytes {
		return ws.ErrQueuedBytesExceeded
	}
	if q.count+q.inFlightCount >= q.size {
		return ws.ErrSendQueueFull
	}
	if priority {
		q.head = (q.head - 1 + q.size) % q.size
		q.ring[q.head] = frame
	} else {
		tail := (q.head + q.count) % q.size
		q.ring[tail] = frame
	}
	q.count++
	q.queuedBytes += frame.size
	q.cond.Broadcast()
	return nil
}

// popFrameLocked 在持锁状态下从环形队列弹出队头帧并推进头指针。
func (q *sendQueue) popFrameLocked() asyncFrame {
	frame := q.ring[q.head]
	q.ring[q.head] = asyncFrame{}
	q.head = (q.head + 1) % q.size
	q.count--
	q.queuedBytes -= frame.size
	q.inFlightCount = 1
	q.inFlightBytes = frame.size
	q.inFlightKind = frame.kind
	q.inFlightLease = frame.lease
	q.inFlightOp = frame.op
	if frame.op != nil && frame.op.state == syncOpQueued {
		frame.op.state = syncOpWriting
	}
	if frame.kind == asyncFrameAuth {
		q.inFlightAuth = frame.authDone
	}
	return frame
}

// clearInFlightLocked 清空在途预算字段但不计入成功写出计数。
func (q *sendQueue) clearInFlightLocked() {
	q.inFlightCount = 0
	q.inFlightBytes = 0
	q.inFlightKind = asyncFrameData
	q.inFlightAuth = nil
	q.inFlightLease = nil
	q.inFlightOp = nil
}

// finishInFlightLocked 在持锁状态下结算当前 in-flight 帧并更新成功写出计数。
func (q *sendQueue) finishInFlightLocked() {
	if q.inFlightCount > 0 && q.inFlightKind == asyncFrameData {
		q.written++
	}
	q.clearInFlightLocked()
	q.grantWaitersLocked()
}

// writeDeadlineLocked 计算单帧写 deadline：正常模式为 WriteTimeout，关闭排空时为
// min(WriteTimeout, 关闭排空剩余预算)；返回 expired=true 表示剩余预算已耗尽。
func (q *sendQueue) writeDeadlineLocked(now time.Time) (time.Time, bool) {
	deadline := now.Add(q.writeTimeout)
	if !q.closing {
		return deadline, false
	}
	remain := q.drainDeadline.Sub(now)
	if remain <= 0 {
		return time.Time{}, true
	}
	if dl := now.Add(remain); dl.Before(deadline) {
		deadline = dl
	}
	return deadline, false
}

// classifyWriteErrorLocked 区分关闭排空超时/取消与真实致命写错误：
// 排空超时/取消不写入 fatalErr（不 poisoning 队列），返回排空错误与 drainFail=true。
func (q *sendQueue) classifyWriteErrorLocked(err error, now time.Time) (bool, error) {
	if q.closing && (q.drainErr != nil || (!q.drainDeadline.IsZero() && !now.Before(q.drainDeadline))) {
		if q.drainErr == nil {
			q.drainErr = ws.ErrCloseTimeout
		}
		return true, q.drainErr
	}
	return false, err
}

// appendWaiterLocked 将等待者追加到 FIFO 链表尾部；调用方需持有 q.mu。
func (q *sendQueue) appendWaiterLocked(w *asyncWaiter) {
	w.prev = q.waitersTail
	w.next = nil
	if q.waitersTail != nil {
		q.waitersTail.next = w
	} else {
		q.waitersHead = w
	}
	q.waitersTail = w
	q.waiterCount++
	q.waiterBytes += w.bytes
}

// removeWaiterLocked 在 O(1) 时间内从等待链表移除并释放 waiter 名额/字节预算。
func (q *sendQueue) removeWaiterLocked(w *asyncWaiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		q.waitersHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		q.waitersTail = w.prev
	}
	w.prev = nil
	w.next = nil
	q.waiterCount--
	q.waiterBytes -= w.bytes
}

// closeWaitersLocked 关闭所有未授权等待者并释放预算；已 granted 的帧已在 ring 中不在此列。
// 返回需要在队列锁外中止/释放的租约列表（用户回调绝不在队列锁内执行）。
func (q *sendQueue) closeWaitersLocked(err error) []*clientstate.PayloadLease {
	if err == nil {
		err = errConnectionClosed
	}
	var leases []*clientstate.PayloadLease
	for w := q.waitersHead; w != nil; {
		next := w.next
		q.removeWaiterLocked(w)
		w.state = waiterStateClosed
		w.err = err
		if w.frame.lease != nil {
			leases = append(leases, w.frame.lease)
		}
		if w.frame.op != nil {
			w.frame.op.state = syncOpDone
		}
		w.frame = asyncFrame{}
		close(w.done)
		w = next
	}
	return leases
}

// grantWaitersLocked 按 FIFO 授权等待者：在同一队列锁临界区内把 waiter 额度转为队列计费并插入 ring。
// 队首帧放不下时后续等待者不得插队；调用方需持有 q.mu。
func (q *sendQueue) grantWaitersLocked() {
	granted := false
	for q.waitersHead != nil {
		w := q.waitersHead
		if q.count+q.inFlightCount >= q.size || q.queuedBytes+q.inFlightBytes+w.bytes > q.maxQueuedBytes {
			break
		}
		q.removeWaiterLocked(w)
		tail := (q.head + q.count) % q.size
		q.ring[tail] = w.frame
		q.count++
		q.queuedBytes += w.bytes
		if w.frame.kind == asyncFrameData {
			q.enqueued++
		}
		w.frame = asyncFrame{}
		w.state = waiterStateGranted
		close(w.done)
		granted = true
	}
	if granted {
		q.cond.Broadcast()
	}
}

// failLocked 清空队列、释放在途/排队预算与所有引用，并返回需要在锁外唤醒的等待者（兼容旧签名）。
// 注意：测试/兼容辅助路径会在此处直接释放 detach 出的租约；生产路径推荐使用
// failLockedWithError 并在解锁后调用 abortConnectLease。
func (q *sendQueue) failLocked() []chan error {
	waiters, leases := q.failLockedWithError(nil)
	for _, lease := range leases {
		abortConnectLease(lease)
	}
	return waiters
}

// failLockedWithError 清空队列并关闭所有未授权 waiter；err 为唤醒错误（nil 时回退连接关闭错误）。
// 返回等待者唤醒列表与需在队列锁外释放的租约列表（排队帧/等待者/在途租约均只在此处摘除一次）。
func (q *sendQueue) failLockedWithError(err error) ([]chan error, []*clientstate.PayloadLease) {
	waiters := make([]chan error, 0, len(q.hbWaiters)+len(q.inFlightHB)+1)
	leases := make([]*clientstate.PayloadLease, 0)
	dropped := 0
	for i := 0; i < q.count; i++ {
		idx := (q.head + i) % q.size
		frame := q.ring[idx]
		if frame.kind == asyncFrameData {
			dropped++
		}
		if frame.kind == asyncFrameAuth && frame.authDone != nil {
			waiters = append(waiters, frame.authDone)
		}
		if frame.op != nil && frame.op.result != nil {
			frame.op.state = syncOpDone
			waiters = append(waiters, frame.op.result)
		}
		if frame.lease != nil {
			leases = append(leases, frame.lease)
		}
		q.ring[idx] = asyncFrame{}
	}
	q.head = 0
	q.count = 0
	q.queuedBytes = 0
	if q.inFlightCount > 0 && q.inFlightKind == asyncFrameData {
		dropped++
	}
	if q.inFlightLease != nil {
		leases = append(leases, q.inFlightLease)
		q.inFlightLease = nil
	}
	if q.inFlightOp != nil && q.inFlightOp.result != nil {
		q.inFlightOp.state = syncOpDone
		waiters = append(waiters, q.inFlightOp.result)
		q.inFlightOp = nil
	}
	if q.inFlightKind == asyncFrameAuth && q.inFlightAuth != nil {
		waiters = append(waiters, q.inFlightAuth)
	}
	q.inFlightCount = 0
	q.inFlightBytes = 0
	q.inFlightKind = asyncFrameData
	q.inFlightAuth = nil
	q.closedFrames += uint64(dropped)
	q.lastDropped = dropped
	leases = append(leases, q.closeWaitersLocked(err)...)
	if len(q.hbWaiters) > 0 {
		waiters = append(waiters, q.hbWaiters...)
		q.hbWaiters = nil
	}
	if len(q.inFlightHB) > 0 {
		waiters = append(waiters, q.inFlightHB...)
		q.inFlightHB = nil
	}
	q.hbPending = false
	q.authPending = false
	return waiters, leases
}

// signalAsyncWaiters 向全部等待者通道发送结果（非阻塞，nil 安全）。
func signalAsyncWaiters(waiters []chan error, err error) {
	for _, ch := range waiters {
		if ch == nil {
			continue
		}
		select {
		case ch <- err:
		default:
		}
	}
}

// validateDataEnqueueLocked 校验会话状态（关闭门闩/未启动/未认证），与入队处于同一 q.mu 锁域。
func (q *sendQueue) validateDataEnqueueLocked(c *ClientConnect) error {
	if q.closing || q.fatalErr != nil {
		return errConnectionClosed
	}
	c.rwMutex.RLock()
	status := c.status
	auth := c.authReady
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		return errConnectionClosed
	}
	if !q.started {
		return errAsyncNotStarted
	}
	if !auth {
		return errAsyncNotAuthenticated
	}
	return nil
}

// enqueueDataWaitLocked 在 Wait 模式下尝试直接入队，否则占用 waiter 名额/字节预算后挂入 FIFO。
func (q *sendQueue) enqueueDataWaitLocked(frame asyncFrame) (*asyncWaiter, error) {
	if frame.size > q.maxQueuedBytes {
		q.rejected++
		return nil, ws.ErrQueuedBytesExceeded
	}
	if q.waitersHead == nil {
		if err := q.enqueueFrameLocked(frame, false); err == nil {
			q.enqueued++
			return nil, nil
		}
	}
	if q.waiterCount >= q.maxWaiters {
		q.rejected++
		return nil, ws.ErrSendQueueFull
	}
	if q.waiterBytes+frame.size > q.maxWaiterBytes {
		q.rejected++
		return nil, ws.ErrQueuedBytesExceeded
	}
	w := &asyncWaiter{frame: frame, bytes: frame.size, state: waiterStateWaiting, done: make(chan struct{})}
	q.appendWaiterLocked(w)
	q.grantWaitersLocked()
	return w, nil
}

// enqueueAsyncDataContext 以独立副本语义将数据帧入异步队列。
func (c *ClientConnect) enqueueAsyncDataContext(ctx context.Context, messageType int, data []byte) error {
	return c.enqueueAsyncDataOwnedContext(ctx, messageType, data, nil)
}

// enqueueAsyncDataOwnedContext 将带 payload 租约的数据帧入异步队列。
func (c *ClientConnect) enqueueAsyncDataOwnedContext(ctx context.Context, messageType int, data []byte, lease *clientstate.PayloadLease) error {
	return c.enqueueAsyncDataOwnedContextWithTrigger(ctx, messageType, data, lease, true)
}

// enqueueAsyncDataOwnedContextWithTrigger 是带触发器的异步入队核心实现。
func (c *ClientConnect) enqueueAsyncDataOwnedContextWithTrigger(ctx context.Context, messageType int, data []byte, lease *clientstate.PayloadLease, triggerBefore bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	if triggerBefore {
		faultpoint.Trigger(faultpoint.PointEnqueueBefore)
	}
	q := c.sendQueue
	if q == nil {
		return errAsyncNotStarted
	}
	q.mu.Lock()
	if err := q.validateDataEnqueueLocked(c); err != nil {
		q.mu.Unlock()
		return err
	}
	frame := asyncFrame{
		kind:        asyncFrameData,
		messageType: messageType,
		data:        data,
		size:        int64(len(data)),
		lease:       lease,
	}
	if q.fullPolicy != SendFullPolicyWait {
		err := q.enqueueFrameLocked(frame, false)
		if err != nil {
			q.rejected++
		} else {
			q.enqueued++
		}
		q.mu.Unlock()
		if err != nil {
			if errors.Is(err, ws.ErrSendQueueFull) {
				faultpoint.Trigger(faultpoint.PointQueueFull)
			}
			return err
		}
		faultpoint.Trigger(faultpoint.PointEnqueueAfter)
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
		faultpoint.Trigger(faultpoint.PointWorkerWake)
		return nil
	}
	w, err := q.enqueueDataWaitLocked(frame)
	if err != nil {
		q.mu.Unlock()
		if errors.Is(err, ws.ErrSendQueueFull) {
			faultpoint.Trigger(faultpoint.PointQueueFull)
		}
		return err
	}
	if w == nil || w.state == waiterStateGranted {
		q.mu.Unlock()
		faultpoint.Trigger(faultpoint.PointEnqueueAfter)
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
		faultpoint.Trigger(faultpoint.PointWorkerWake)
		return nil
	}
	done := w.done
	q.mu.Unlock()
	faultpoint.Trigger(faultpoint.PointBudgetReserve)
	if err := q.waitForGrant(ctx, w, done); err != nil {
		return err
	}
	faultpoint.Trigger(faultpoint.PointEnqueueAfter)
	return nil
}

// enqueueAsyncDataCopyContext 在锁外拷贝调用方 payload 后入队。
// 先在队列锁下做只读容量预检：队列满/字节预算超限时不分配拷贝帧，避免
// Reject 重试路径每消息重复分配；预检不改变状态，锁外拷贝后仍经完整
// 入队路径重新校验状态/容量，保持队列满、关闭、认证与故障注入语义不变。
func (c *ClientConnect) enqueueAsyncDataCopyContext(ctx context.Context, messageType int, data []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	q := c.sendQueue
	if q == nil {
		frame := append([]byte(nil), data...)
		return c.enqueueAsyncDataOwnedContext(ctx, messageType, frame, nil)
	}
	faultpoint.Trigger(faultpoint.PointEnqueueBefore)
	size := int64(len(data))
	q.mu.Lock()
	if err := q.validateDataEnqueueLocked(c); err != nil {
		q.mu.Unlock()
		return err
	}
	if size > q.maxQueuedBytes {
		q.rejected++
		q.mu.Unlock()
		return ws.ErrQueuedBytesExceeded
	}
	if q.fullPolicy != SendFullPolicyWait {
		if q.queuedBytes+q.inFlightBytes+size > q.maxQueuedBytes {
			q.rejected++
			q.mu.Unlock()
			return ws.ErrQueuedBytesExceeded
		}
		if q.count+q.inFlightCount >= q.size {
			q.rejected++
			q.mu.Unlock()
			faultpoint.Trigger(faultpoint.PointQueueFull)
			return ws.ErrSendQueueFull
		}
	}
	q.mu.Unlock()
	frame := make([]byte, len(data))
	copy(frame, data)
	return c.enqueueAsyncDataOwnedContextWithTrigger(ctx, messageType, frame, nil, false)
}

// waitForGrant 锁外等待 waiter 被授权/超时/ctx 取消/关闭；不迁移已授权帧。
func (q *sendQueue) waitForGrant(ctx context.Context, w *asyncWaiter, done <-chan struct{}) error {
	timeout := q.waitTimeout
	if timeout <= 0 {
		timeout = defaultSendQueueWaitTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ctxDone := safeContextDone(ctx)
	var ctxCh <-chan struct{}
	if ctxDone != nil {
		ctxCh = ctxDone
	}
	select {
	case <-done:
		q.mu.Lock()
		state, err := w.state, w.err
		q.mu.Unlock()
		if state == waiterStateGranted {
			return nil
		}
		if err == nil {
			err = errConnectionClosed
		}
		return err
	case <-ctxCh:
		return q.cancelWaiter(w, resolveCanceledContextErr(ctx, nil), false)
	case <-timer.C:
		if ctxErr := safeContextErr(ctx); ctxErr != nil {
			return q.cancelWaiter(w, ctxErr, false)
		}
		return q.cancelWaiter(w, ws.ErrSendWaitTimeout, true)
	}
}

// cancelWaiter 在队列锁下处理超时/ctx 取消：仅 waiting 状态可取消并释放预算，granted/closed 结果不变。
func (q *sendQueue) cancelWaiter(w *asyncWaiter, retErr error, timeout bool) error {
	q.mu.Lock()
	switch w.state {
	case waiterStateGranted:
		q.mu.Unlock()
		return nil
	case waiterStateClosed:
		err := w.err
		q.mu.Unlock()
		if err == nil {
			return errConnectionClosed
		}
		return err
	default:
		q.removeWaiterLocked(w)
		w.state = waiterStateCanceled
		lease := w.frame.lease
		w.frame = asyncFrame{}
		if timeout {
			q.waitTimeouts++
		}
		close(w.done)
		q.mu.Unlock()
		abortConnectLease(lease)
		faultpoint.Trigger(faultpoint.PointBudgetRelease)
		return retErr
	}
}

// enqueueAsyncData 以 Background 上下文将数据帧入异步队列。
func (c *ClientConnect) enqueueAsyncData(messageType int, data []byte) error {
	return c.enqueueAsyncDataOwnedContext(context.Background(), messageType, data, nil)
}

// canceledContextError 锁外检查 ctx 是否已取消；Done 已关闭但 Err 为空时回退 context.Canceled。
func canceledContextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := safeContextErr(ctx); err != nil {
		return err
	}
	if contextDoneClosed(safeContextDone(ctx)) {
		return context.Canceled
	}
	return nil
}

// sendAuthAsync 异步模式认证：Start 前同步单写；Start 后作为队首屏障并等待真实写结果。
func (c *ClientConnect) sendAuthAsync(data *[]byte) error {
	frameData, err := c.protocolState().encodeFrame(ws.AUTH, *data)
	if err != nil {
		return err
	}
	q := c.sendQueue
	q.mu.Lock()
	if q.closing || q.fatalErr != nil {
		q.mu.Unlock()
		return errConnectionClosed
	}
	c.rwMutex.RLock()
	status := c.status
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		q.mu.Unlock()
		return errConnectionClosed
	}
	if !q.started {
		// Start 前同步写仍满足单写约束；释放 q.mu 执行网络写（无持锁 I/O），
		// 与 Start 后 worker/控制帧经 lockWritePath 串行化。
		q.mu.Unlock()
		werr := c.writeMessage(websocket.BinaryMessage, frameData)
		if werr != nil {
			q.mu.Lock()
			closing := q.closing
			if !closing {
				q.fatalErr = werr
				q.cond.Broadcast()
			}
			q.mu.Unlock()
			if closing {
				_ = c.Close()
				return errConnectionClosed
			}
			c.asyncWorkerFail(q, werr, ws.WRITE_MESSAGE_ERROR, true, true)
			_ = c.Close()
			return werr
		}
		c.markAuthReady()
		return nil
	}
	if q.authPending {
		q.mu.Unlock()
		return errAsyncAuthInProgress
	}
	done := make(chan error, 1)
	frame := asyncFrame{
		kind:        asyncFrameAuth,
		messageType: websocket.BinaryMessage,
		data:        frameData,
		size:        int64(len(frameData)),
		authDone:    done,
	}
	if err := q.enqueueFrameLocked(frame, true); err != nil {
		q.mu.Unlock()
		return err
	}
	q.authPending = true
	q.mu.Unlock()
	return <-done
}

// requestAsyncHeartbeat 通过单个待发标志请求 worker 在业务帧之间插入心跳二进制帧；
// 不占用业务队列容量与字节预算，队列满时不会被拒绝，返回真实写结果。
func (c *ClientConnect) requestAsyncHeartbeat() error {
	q := c.sendQueue
	q.mu.Lock()
	if q.closing || q.fatalErr != nil {
		q.mu.Unlock()
		return errConnectionClosed
	}
	c.rwMutex.RLock()
	status := c.status
	auth := c.authReady
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		q.mu.Unlock()
		return errConnectionClosed
	}
	if !q.started {
		q.mu.Unlock()
		return errAsyncNotStarted
	}
	if !auth {
		q.mu.Unlock()
		return errAsyncNotAuthenticated
	}
	maxHBWaiters := q.maxWaiters
	if maxHBWaiters <= 0 {
		maxHBWaiters = defaultSendQueueMaxWaiters
	}
	if len(q.hbWaiters) >= maxHBWaiters {
		q.mu.Unlock()
		return errAsyncHeartbeatWaiterFull
	}
	done := make(chan error, 1)
	q.hbWaiters = append(q.hbWaiters, done)
	woke := false
	if !q.hbPending {
		q.hbPending = true
		q.cond.Broadcast()
		woke = true
	}
	q.mu.Unlock()
	if woke {
		faultpoint.Trigger(faultpoint.PointWorkerWake)
	}
	return <-done
}

// asyncWriteMessage 仅由单写 worker（或 Start 前同步认证）调用；SendMutex 只包裹网络写。
func (c *ClientConnect) asyncWriteMessage(messageType int, data []byte, deadline time.Time) error {
	if c == nil || c.sendMutex == nil {
		return errors.New("client is nil")
	}
	unlock := c.lockWritePath()
	defer unlock()
	conn, status := c.getConn()
	if conn == nil || status == ws.CLOSED {
		return errConnectionClosed
	}
	// 每次写前刷新绝对截止时间（普通写/关闭排空均显式传入），无需写后清空。
	_ = conn.SetWriteDeadline(deadline)
	return conn.WriteMessage(messageType, data)
}

// writeAsyncFrame 写出一帧并驱动可选所有权租约生命周期：
// StartWrite -> asyncWriteMessage -> WriteDone(err) -> Release。
// 释放回调在写调用返回/panic 展开后执行，writer 未退出前不释放；心跳/AUTH 帧 lease 为 nil。
func (c *ClientConnect) writeAsyncFrame(frame asyncFrame, messageType int, data []byte, deadline time.Time) (err error) {
	lease := frame.lease
	if lease == nil {
		return c.asyncWriteMessage(messageType, data, deadline)
	}
	lease.StartWrite()
	return runAsyncLeaseWrite(lease, func() error {
		return c.asyncWriteMessage(messageType, data, deadline)
	})
}

// runAsyncLeaseWrite 执行帧写入并保证租约在返回/panic 展开时先以正确结果 WriteDone 再 Release；
// panic 时以错误状态提交 WriteDone，避免 Written 后提前归还 payload，并继续向上传播 panic。
func runAsyncLeaseWrite(lease *clientstate.PayloadLease, write func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if err == nil {
				err = panicToError(r)
			}
			lease.WriteDone(err)
			lease.Release()
			panic(r)
		}
		lease.WriteDone(err)
		lease.Release()
	}()
	return write()
}

// runAsyncWorker 单写 worker 入口：隔离 panic 并确保退出时唤醒所有等待者。
func (c *ClientConnect) runAsyncWorker() {
	gid := currentGoroutineID()
	c.workerGID.Store(gid)
	q := c.sendQueue
	defer func() {
		if r := recover(); r != nil {
			perr := panicToError(r)
			c.enqueueAsyncLog(slog.LevelError, "user callback panic recovered", "where", "ClientConnect.asyncWorker", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			c.asyncWorkerFail(q, perr, ws.RECOVER_ERROR, true, true)
		}
		c.workerGID.Store(0)
	}()
	c.asyncWorkerLoop(q)
}

// asyncWorkerLoop 是单写 worker 主循环：按优先级取帧、写出、结算预算并唤醒等待者。
func (c *ClientConnect) asyncWorkerLoop(q *sendQueue) {
loop:
	for {
		var (
			frame     asyncFrame
			heartbeat bool
			deadline  time.Time
		)
		// 锁内决定下一动作：关闭且队列空则退出；已过写截止期则统一失败；Auth 帧优先于心跳和普通帧。
		q.mu.Lock()
		for {
			if q.closing && q.count == 0 {
				q.mu.Unlock()
				return
			}
			if q.count == 0 && !q.hbPending {
				q.cond.Wait()
				continue
			}
			if q.count > 0 {
				head := q.ring[q.head]
				if head.op != nil && head.op.state == syncOpCanceled {
					skipped := q.popFrameLocked()
					q.clearInFlightLocked()
					lease := skipped.lease
					q.grantWaitersLocked()
					q.mu.Unlock()
					abortConnectLease(lease)
					faultpoint.Trigger(faultpoint.PointBudgetRelease)
					continue loop
				}
			}
			now := time.Now()
			var expired bool
			deadline, expired = q.writeDeadlineLocked(now)
			if expired {
				err := q.drainErr
				if err == nil {
					err = ws.ErrCloseTimeout
					q.drainErr = err
				}
				q.mu.Unlock()
				c.asyncWorkerFail(q, err, ws.NULL, false, false)
				return
			}
			if q.count > 0 && q.ring[q.head].kind == asyncFrameAuth {
				frame = q.popFrameLocked()
			} else if q.hbPending {
				heartbeat = true
				q.hbPending = false
				q.inFlightHB = q.hbWaiters
				q.hbWaiters = nil
			} else {
				frame = q.popFrameLocked()
			}
			break
		}
		q.mu.Unlock()

		var (
			messageType int
			data        []byte
		)
		if heartbeat {
			messageType = websocket.BinaryMessage
			data = c.heartbeatFrame()
		} else {
			messageType = frame.messageType
			data = frame.data
		}
		// 锁外执行网络写，避免慢连接阻塞入队与取消。
		writeOp := func() error {
			if !heartbeat && frame.kind == asyncFrameControl {
				return c.asyncWriteControl(messageType, data, deadline)
			}
			return c.writeAsyncFrame(frame, messageType, data, deadline)
		}
		var err error
		if c.writePool != nil {
			err = c.writePool.Do(writeOp)
		} else {
			err = writeOp()
		}
		if err != nil {
			// 写失败按是否处于关闭排空阶段分类：排空失败静默收敛，普通写失败上报 WRITE_MESSAGE_ERROR。
			frame.data = nil
			q.mu.Lock()
			drainFail, failErr := q.classifyWriteErrorLocked(err, time.Now())
			q.mu.Unlock()
			if drainFail {
				c.asyncWorkerFail(q, failErr, ws.NULL, false, false)
			} else {
				c.asyncWorkerFail(q, failErr, ws.WRITE_MESSAGE_ERROR, true, true)
			}
			return
		}

		var (
			authDone  chan error
			isAuth    = !heartbeat && frame.kind == asyncFrameAuth
			hbWaiters []chan error
		)
		// 写成功归还 in-flight 预算并唤醒等待者；Auth 成功先标记就绪再通知等待方。
		q.mu.Lock()
		if heartbeat {
			hbWaiters = q.inFlightHB
			q.inFlightHB = nil
		} else {
			q.finishInFlightLocked()
			if frame.op != nil {
				frame.op.state = syncOpDone
				if frame.op.result != nil {
					frame.op.result <- nil
				}
			}
		}
		q.mu.Unlock()
		if isAuth {
			authDone = frame.authDone
			c.markAuthReady()
			q.mu.Lock()
			q.authPending = false
			q.mu.Unlock()
		}
		frame.data = nil
		if heartbeat {
			signalAsyncWaiters(hbWaiters, nil)
		}
		if isAuth {
			signalAsyncWaiters([]chan error{authDone}, nil)
		}
	}
}

// asyncWorkerFail 将 worker 置为致命/排空失败状态：清队列释预算、唤醒等待者、强制关闭连接并上报错误。
// 用户错误回调经每会话唯一的有界通知队列异步派发，绝不在发送 worker 内同步阻塞执行。
func (c *ClientConnect) asyncWorkerFail(q *sendQueue, err error, event ws.EventError, report bool, fatal bool) {
	q.mu.Lock()
	hadBudget := q.queuedBytes > 0 || q.inFlightBytes > 0 || q.waiterCount > 0
	if fatal {
		if q.fatalErr == nil {
			q.fatalErr = err
		}
	} else if q.drainErr == nil {
		q.drainErr = err
	}
	waiters, leases := q.failLockedWithError(err)
	dropped := q.lastDropped
	enqueued := q.enqueued
	written := q.written
	var (
		hasFailure bool
		failure    SendFailure
	)
	if err != nil && c.onAsyncSendError != nil && !q.failureNotified {
		q.failureNotified = true
		hasFailure = true
		failure = SendFailure{
			Cause:         err,
			Enqueued:      int(enqueued),
			Written:       int(written),
			Dropped:       dropped,
			CloseResult:   err,
			SessionClosed: true,
		}
	}
	q.cond.Broadcast()
	q.mu.Unlock()
	for _, lease := range leases {
		abortConnectLease(lease)
	}
	if hadBudget {
		faultpoint.Trigger(faultpoint.PointBudgetRelease)
	}
	signalAsyncWaiters(waiters, err)
	if report {
		c.setCloseReason(err)
	}
	conn, _ := c.getConn()
	_ = c.closeAsyncConn(conn)
	if report {
		c.enqueueAsyncEvent(asyncErrorEvent{et: event, err: err, hasFailure: hasFailure, failure: failure})
	} else if err != nil {
		c.enqueueAsyncLog(slog.LevelError, "async send drain failed", "error", redactLogError(err, c.rawURL))
		if hasFailure {
			c.enqueueAsyncEvent(asyncErrorEvent{hasFailure: true, failure: failure})
		}
	}
}

// asyncErrorCapacity 返回生效的异步错误通知队列容量。
func (c *ClientConnect) asyncErrorCapacity() int {
	if c != nil && c.errorNotifyQueueSize > 0 {
		return c.errorNotifyQueueSize
	}
	return defaultAsyncErrorNotifyQueueSize
}

// enqueueAsyncError 将有界错误事件放入每会话通知队列；队列满时淘汰最旧项并记录日志/计数，
// 确保最新错误（含致命错误）仍可经 OnError 可见，且不阻塞调用方、不按错误启动 goroutine。
func (c *ClientConnect) enqueueAsyncError(et ws.EventError, err error) {
	if c == nil || err == nil {
		return
	}
	c.enqueueAsyncEvent(asyncErrorEvent{et: et, err: err})
}

// enqueueAsyncEvent 统一入队 OnError/OnAsyncSendError 事件（同一 notifier ring，按序串行派发）。
func (c *ClientConnect) enqueueAsyncEvent(ev asyncErrorEvent) {
	if c == nil || (ev.err == nil && !ev.hasFailure) {
		return
	}
	var (
		dropped        asyncErrorEvent
		hasDropped     bool
		droppedOrdinal uint64
		start          bool
	)
	c.asyncErrMu.Lock()
	if c.asyncErrRing == nil {
		c.asyncErrRing = make([]asyncErrorEvent, c.asyncErrorCapacity())
	}
	if c.asyncErrCount == len(c.asyncErrRing) {
		dropped = c.asyncErrRing[c.asyncErrHead]
		c.asyncErrRing[c.asyncErrHead] = asyncErrorEvent{}
		c.asyncErrHead = (c.asyncErrHead + 1) % len(c.asyncErrRing)
		c.asyncErrCount--
		hasDropped = true
		droppedOrdinal = c.asyncErrDropped.Add(1)
	}
	idx := (c.asyncErrHead + c.asyncErrCount) % len(c.asyncErrRing)
	c.asyncErrRing[idx] = ev
	c.asyncErrCount++
	if !c.asyncErrRunning {
		c.asyncErrRunning = true
		start = true
	}
	c.asyncErrMu.Unlock()
	if hasDropped && logRateCountHit(droppedOrdinal, defaultAsyncErrorDropLogInterval) {
		c.enqueueAsyncLog(slog.LevelError, "async error notify queue full; dropped oldest error",
			"event", dropped.et, "error", redactLogError(dropped.err, c.rawURL), "dropped_total", droppedOrdinal)
	}
	if start {
		c.beginAsyncWorker()
		go c.runAsyncErrorNotifier()
	}
}

// runAsyncErrorNotifier 每会话至多一个错误通知 worker：串行派发有界队列中的 OnError 与
// OnAsyncSendError 回调，队列排空后退出；回调执行期间标记 asyncNotifyGID 以保持重入 Close 返回 ErrCloseInProgress。
func (c *ClientConnect) runAsyncErrorNotifier() {
	defer c.endAsyncWorker()
	gid := currentGoroutineID()
	for {
		c.asyncErrMu.Lock()
		if c.asyncErrCount == 0 {
			c.asyncErrRunning = false
			c.asyncErrMu.Unlock()
			return
		}
		ev := c.asyncErrRing[c.asyncErrHead]
		c.asyncErrRing[c.asyncErrHead] = asyncErrorEvent{}
		c.asyncErrHead = (c.asyncErrHead + 1) % len(c.asyncErrRing)
		c.asyncErrCount--
		c.asyncErrMu.Unlock()
		c.asyncNotifyGID.Store(gid)
		if ev.err != nil {
			c.reportErrorAsync(ev.et, ev.err)
		}
		if ev.hasFailure {
			if cb := c.onAsyncSendError; cb != nil {
				if panicErr := safeInvoke(c.logger(), "ClientConnect.OnAsyncSendError", func() {
					cb(ev.failure)
				}); panicErr != nil {
					safeLogError(c.logger(), "ClientConnect.OnAsyncSendError panic isolated", "error", redactLogError(panicErr, c.rawURL))
				}
			}
		}
		c.asyncNotifyGID.Store(0)
	}
}

// closeAsyncConn 幂等关闭异步模式底层连接并记录关闭错误。
func (c *ClientConnect) closeAsyncConn(conn *websocket.Conn) error {
	if conn == nil {
		return nil
	}
	c.asyncConnCloseOnce.Do(func() { c.asyncConnCloseErr = conn.Close() })
	return c.asyncConnCloseErr
}

// forceAsyncDrain 在失败路径清空队列、释放预算并收敛等待者与终态。
func (c *ClientConnect) forceAsyncDrain(err error, canceled bool) {
	q := c.sendQueue
	q.mu.Lock()
	if q.drainErr == nil {
		q.drainErr = err
	}
	if canceled {
		q.drainCanceled = true
	}
	q.cond.Broadcast()
	q.mu.Unlock()
	faultpoint.Trigger(faultpoint.PointWorkerWake)
	_ = c.closeAsyncConn(func() *websocket.Conn {
		conn, _ := c.getConn()
		return conn
	}())
}

// asyncForceCloseGrace 计算强制关闭连接后等待 worker 退出的有界宽限：
// 受 CloseDrainTimeout 与尚未到期的 ctx deadline 约束，并设上下限避免过短抖动与过长阻塞。
func (c *ClientConnect) asyncForceCloseGrace(ctx context.Context, q *sendQueue) time.Duration {
	grace := q.closeDrainTimeout
	if grace <= 0 {
		grace = defaultSendQueueCloseDrainTimeout
	}
	if grace > defaultAsyncForceCloseGrace {
		grace = defaultAsyncForceCloseGrace
	}
	if grace < minAsyncForceCloseGrace {
		grace = minAsyncForceCloseGrace
	}
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			if remain := time.Until(dl); remain > 0 && remain < grace {
				grace = remain
			}
		}
	}
	return grace
}

// waitAsyncWorkerDoneBounded 在 grace 预算内等待 workerDone；返回 false 表示预算耗尽仍未退出。
func waitAsyncWorkerDoneBounded(done <-chan struct{}, grace time.Duration) bool {
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	default:
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// asyncCloseSession 在关门闩后等待 worker 排空（受 CloseDrainTimeout/ctx 约束），超时/取消强制关闭连接打断写；
// 强制关闭后仍仅在有限宽限内等待 worker 退出，未退出则返回 workerExited=false 由收尾协程等待后完成 finishClose。
func (c *ClientConnect) asyncCloseSession(ctx context.Context, st closeState, errs []error) ([]error, bool) {
	q := c.sendQueue
	q.mu.Lock()
	started := q.started
	done := q.workerDone
	q.mu.Unlock()
	workerExited := true
	if started && done != nil {
		alreadyDone := false
		select {
		case <-done:
			alreadyDone = true
		default:
		}
		if !alreadyDone {
			q.mu.Lock()
			deadline := q.drainDeadline
			q.mu.Unlock()
			timer := time.NewTimer(time.Until(deadline))
			var ctxDone <-chan struct{}
			if ctx != nil {
				ctxDone = ctx.Done()
			}
			select {
			case <-done:
				timer.Stop()
			case <-ctxDone:
				timer.Stop()
				c.forceAsyncDrain(ctx.Err(), true)
				workerExited = waitAsyncWorkerDoneBounded(done, c.asyncForceCloseGrace(ctx, q))
			case <-timer.C:
				if ctx != nil && ctx.Err() != nil {
					c.forceAsyncDrain(ctx.Err(), true)
				} else {
					c.forceAsyncDrain(ws.ErrCloseTimeout, false)
				}
				workerExited = waitAsyncWorkerDoneBounded(done, c.asyncForceCloseGrace(ctx, q))
			}
		}
	}
	if err := c.closeAsyncConn(st.conn); err != nil {
		errs = append(errs, err)
		c.reportErrorAsync(ws.CLOSE_ERROR, err)
	}
	q.mu.Lock()
	drainErr := q.drainErr
	fatalErr := q.fatalErr
	q.mu.Unlock()
	if drainErr != nil {
		errs = append(errs, drainErr)
	}
	if fatalErr != nil && !errors.Is(fatalErr, drainErr) {
		errs = append(errs, fatalErr)
	}
	return errs, workerExited
}
