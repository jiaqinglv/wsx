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

type asyncErrorEvent struct {
	et         ws.EventError
	err        error
	hasFailure bool
	failure    SendFailure
}

// SendFailure 聚合异步发送失败摘要，经 OnAsyncSendError 派发。
type SendFailure struct {
	Cause         error
	Enqueued      int
	Written       int
	Dropped       int
	CloseResult   error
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
	Enabled               bool
	Size                  int
	MaxQueuedBytes        int64
	MaxWaiters            int
	MaxWaiterBytes        int64
	Queued                int
	InFlight              int
	QueuedBytes           int64
	Waiters               int
	WaiterBytes           int64
	FullPolicy            SendFullPolicy
	Enqueued              uint64
	Written               uint64
	Rejected              uint64
	WaitTimeouts          uint64
	Closed                uint64
	ErrorNotifyQueueDepth int
	ErrorNotifyDropped    uint64
}

// SendQueueConfig 可选的有界异步发送队列配置（默认关闭）。
// 零值（Enabled=false）完全保持同步写行为，不启动 worker、不增加热路径锁或分配。
// Enabled=true 时 Size/MaxQueuedBytes 为 0 使用 connect 默认值（256 帧 / 64MB），
// WriteTimeout 为 0 继承 ClientConfig.WriteTimeout，CloseDrainTimeout 为 0 使用默认 1s；
// FullPolicy 空/reject 默认 Reject、wait 为 opt-in Wait 模式；WaitTimeout 默认 5s（1ms..5m）；
// ErrorNotifyQueueSize 默认 16（1..4096）；MaxWaiters 默认 64（1..4096）；
// MaxWaiterBytes 默认 16MiB（1..1GiB）；任意非法/越界值均为配置错误（即使 Enabled=false 也校验）。
type SendQueueConfig struct {
	Enabled              bool              `json:"enabled,omitempty"`
	Size                 int               `json:"size,omitempty"`
	MaxQueuedBytes       int64             `json:"max_queued_bytes,omitempty"`
	WriteTimeout         time.Duration     `json:"write_timeout,omitempty"`
	CloseDrainTimeout    time.Duration     `json:"close_drain_timeout,omitempty"`
	FullPolicy           SendFullPolicy    `json:"full_policy,omitempty"`
	WaitTimeout          time.Duration     `json:"wait_timeout,omitempty"`
	ErrorNotifyQueueSize int               `json:"error_notify_queue_size,omitempty"`
	MaxWaiters           int               `json:"max_waiters,omitempty"`
	MaxWaiterBytes       int64             `json:"max_waiter_bytes,omitempty"`
	OnAsyncSendError     func(SendFailure) `json:"-"`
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

type asyncFrameKind uint8

const (
	asyncFrameData asyncFrameKind = iota
	asyncFrameAuth
)

type asyncFrame struct {
	kind        asyncFrameKind
	messageType int
	data        []byte
	size        int64
	authDone    chan error
	lease       *clientstate.PayloadLease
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
	if frame.kind == asyncFrameAuth {
		q.inFlightAuth = frame.authDone
	}
	return frame
}

func (q *sendQueue) finishInFlightLocked() {
	if q.inFlightCount > 0 && q.inFlightKind == asyncFrameData {
		q.written++
	}
	q.inFlightCount = 0
	q.inFlightBytes = 0
	q.inFlightKind = asyncFrameData
	q.inFlightAuth = nil
	q.inFlightLease = nil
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
func (q *sendQueue) classifyWriteErrorLocked(err error, now time.Time) (error, bool) {
	if q.closing && (q.drainErr != nil || (!q.drainDeadline.IsZero() && !now.Before(q.drainDeadline))) {
		if q.drainErr == nil {
			q.drainErr = ws.ErrCloseTimeout
		}
		return q.drainErr, true
	}
	return err, false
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

func (c *ClientConnect) enqueueAsyncDataContext(ctx context.Context, messageType int, data []byte) error {
	return c.enqueueAsyncDataOwnedContext(ctx, messageType, data, nil)
}

func (c *ClientConnect) enqueueAsyncDataOwnedContext(ctx context.Context, messageType int, data []byte, lease *clientstate.PayloadLease) error {
	return c.enqueueAsyncDataOwnedContextWithTrigger(ctx, messageType, data, lease, true)
}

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
	if err := q.waitForGrant(w, done, ctx); err != nil {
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
func (q *sendQueue) waitForGrant(w *asyncWaiter, done <-chan struct{}, ctx context.Context) error {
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
		// Start 前 worker 未启动，同步写仍满足单写约束；持 q.mu 与 Start/Close 门闩线性化。
		werr := c.writeMessage(websocket.BinaryMessage, frameData)
		if werr != nil {
			q.fatalErr = werr
			q.cond.Broadcast()
			q.mu.Unlock()
			c.asyncWorkerFail(q, werr, ws.WRITE_MESSAGE_ERROR, true, true)
			_ = c.Close()
			return werr
		}
		c.markAuthReady()
		q.mu.Unlock()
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
	c.sendMutex.Lock()
	defer c.sendMutex.Unlock()
	conn, status := c.getConn()
	if conn == nil || status == ws.CLOSED {
		return errConnectionClosed
	}
	_ = conn.SetWriteDeadline(deadline)
	if err := conn.WriteMessage(messageType, data); err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Time{})
	return nil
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

func (c *ClientConnect) asyncWorkerLoop(q *sendQueue) {
	for {
		var (
			frame     asyncFrame
			heartbeat bool
			deadline  time.Time
		)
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
		err := c.writeAsyncFrame(frame, messageType, data, deadline)
		if err != nil {
			frame.data = nil
			q.mu.Lock()
			failErr, drainFail := q.classifyWriteErrorLocked(err, time.Now())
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
		q.mu.Lock()
		if heartbeat {
			hbWaiters = q.inFlightHB
			q.inFlightHB = nil
		} else {
			q.finishInFlightLocked()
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

func (c *ClientConnect) closeAsyncConn(conn *websocket.Conn) error {
	if conn == nil {
		return nil
	}
	c.asyncConnCloseOnce.Do(func() { c.asyncConnCloseErr = conn.Close() })
	return c.asyncConnCloseErr
}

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
func (c *ClientConnect) asyncForceCloseGrace(q *sendQueue, ctx context.Context) time.Duration {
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
				workerExited = waitAsyncWorkerDoneBounded(done, c.asyncForceCloseGrace(q, ctx))
			case <-timer.C:
				if ctx != nil && ctx.Err() != nil {
					c.forceAsyncDrain(ctx.Err(), true)
				} else {
					c.forceAsyncDrain(ws.ErrCloseTimeout, false)
				}
				workerExited = waitAsyncWorkerDoneBounded(done, c.asyncForceCloseGrace(q, ctx))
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
