package connect

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

const (
	// WriteEngineLegacy 保持既有默认写路径（同步直写 / 可选 SendQueue 异步队列）。
	WriteEngineLegacy = "legacy"
	// WriteEngineSingleWriter 启用每连接统一单写引擎：所有网络写由唯一 writer owner 串行化。
	WriteEngineSingleWriter = "single_writer"
)

// AUTH 门闸兼容模式：默认 legacy_compat 保持既有同步/异步差异；unified_gate 为 opt-in，
// 将同一规则应用于 legacy 同步写（single_writer 始终使用统一门闸）。
const (
	// AuthGateLegacyCompat 保持既有兼容矩阵：
	//   - legacy 同步写：认证前允许发送数据帧（既有行为，不隐式改变）；
	//   - legacy 异步队列 / single_writer：未认证数据帧返回 ErrNotAuthenticated；
	//   - NoAuth=true 或 SendAuthData(nil/空) 本地直接就绪，不发送 AUTH 帧；
	//   - WebSocket 控制帧（Ping/Pong）允许在认证前发送；心跳为协议数据帧仍受门闸约束。
	AuthGateLegacyCompat = "legacy_compat"
	// AuthGateUnified 在 legacy 同步写路径也强制 AUTH 前置门闸（数据帧先于认证返回
	// ErrNotAuthenticated）；控制帧例外与 NoAuth/空 AuthData 例外保持不变。
	AuthGateUnified = "unified_gate"
)

// 写批处理模式：当前仅支持单帧串行写（默认且唯一安全实现）；framed_batch 依提案 D2
// 尚未定稿，显式拒绝以避免半成品批量写破坏帧边界。
const (
	// WriteBatchSingleFrame 每帧独立串行写并保留逐帧结果/错误语义。
	WriteBatchSingleFrame = "single_frame"
)

// ErrSendMayHaveBeenWritten 表示取消/等待失败发生在帧已出队或开始写之后，
// 该帧可能已经写出（或部分写出），调用方不应假定未发送而盲目重试。
var ErrSendMayHaveBeenWritten = errors.New("send may have been written")

// syncOpState 描述统一单写引擎同步提交的操作状态（受 sendQueue.mu 保护）。
type syncOpState uint8

const (
	syncOpQueued syncOpState = iota
	syncOpWriting
	syncOpDone
	syncOpCanceled
)

// syncOp 关联一次同步提交与唯一 writer 的完成结果；result 为容量 1 的缓冲通道，
// 信号均在队列锁内以非阻塞方式投递，不会在锁内执行用户回调。
type syncOp struct {
	state  syncOpState
	result chan error
}

// validateWriteEngineMode 校验写引擎模式；空值与 legacy 等价，保持默认零值兼容。
func validateWriteEngineMode(mode string) error {
	switch mode {
	case "", WriteEngineLegacy, WriteEngineSingleWriter:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("write_engine_mode must be \"\", \"legacy\" or \"single_writer\", got %q", mode))
	}
}

// validateAuthGateMode 校验 AUTH 门闸模式；空值与 legacy_compat 等价。
func validateAuthGateMode(mode string) error {
	switch mode {
	case "", AuthGateLegacyCompat, AuthGateUnified:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("auth_gate_mode must be \"\", %q or %q, got %q", AuthGateLegacyCompat, AuthGateUnified, mode))
	}
}

// validateWriteBatchMode 校验写批处理模式；仅 single_frame 可用，framed_batch 未启用。
func validateWriteBatchMode(mode string) error {
	switch mode {
	case "", WriteBatchSingleFrame:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("write_batch_mode must be \"\" or %q (framed_batch is not enabled), got %q", WriteBatchSingleFrame, mode))
	}
}

// unifiedWriterEnabled 返回当前连接是否启用了统一单写引擎。
func (c *ClientConnect) unifiedWriterEnabled() bool {
	return c != nil && c.sendQueue != nil && c.sendQueue.unifiedWriter
}

// unifiedAuthGateEnabled 返回当前连接数据帧是否受统一 AUTH 门闸约束。
func (c *ClientConnect) unifiedAuthGateEnabled() bool {
	return c != nil && (c.unifiedWriterEnabled() || c.authGateMode == AuthGateUnified)
}

// lockWritePath 获取网络写归属：统一单写引擎使用不持锁的 engineWrite 状态标记
// （等待/切换只持状态锁，网络 I/O 期间零锁）；legacy 路径保持 sendMutex 串行化。
func (c *ClientConnect) lockWritePath() func() {
	if c.unifiedWriterEnabled() {
		return c.beginEngineWrite()
	}
	c.sendMutex.Lock()
	return c.sendMutex.Unlock
}

// beginEngineWrite 等待写归属空闲并占位；返回释放函数。状态锁仅在检查/唤醒时持有，
// 网络 I/O 期间不持有任何队列锁或状态锁，慢写不会阻塞入队/取消/关闭。
func (c *ClientConnect) beginEngineWrite() func() {
	c.engineWriteMu.Lock()
	if c.engineWriteCond == nil {
		c.engineWriteCond = sync.NewCond(&c.engineWriteMu)
	}
	for c.engineWriteBusy {
		c.engineWriteWaiters++
		c.engineWriteCond.Wait()
		c.engineWriteWaiters--
	}
	c.engineWriteBusy = true
	c.engineWriteMu.Unlock()
	return func() {
		c.engineWriteMu.Lock()
		c.engineWriteBusy = false
		c.engineWriteCond.Broadcast()
		c.engineWriteMu.Unlock()
	}
}

// checkDataAuthGate 在 legacy 同步写路径应用显式 opt-in 的统一 AUTH 门闸；
// 默认 legacy_compat 直接放行以保持既有同步预认证发送契约。
func (c *ClientConnect) checkDataAuthGate() error {
	if c == nil || !c.unifiedAuthGateEnabled() {
		return nil
	}
	if c.isAuth() {
		return nil
	}
	return errAsyncNotAuthenticated
}

// errSendFromWriterCallback 表示当前调用发生在单写 worker 的用户回调内，继续同步提交
// 会等待同一个 worker 完成而自等待。按“回调必须非阻塞/快速返回”契约立即返回，调用方
// 可改用异步发送或从其他 goroutine 发送。
var errSendFromWriterCallback = fmt.Errorf("%w: send from writer callback", ws.ErrWouldBlock)

// inWriterCallback 判断当前 goroutine 是否为该会话的单写 worker（owned onRelease /
// worker 内用户回调）。异步错误通知 worker 不是写 owner，不受此限制。
func (c *ClientConnect) inWriterCallback() bool {
	if c == nil {
		return false
	}
	gid := currentGoroutineID()
	workerGID := c.workerGID.Load()
	return gid != 0 && workerGID != 0 && gid == workerGID
}

// submitSingleWriterSync 通过统一单写引擎提交一帧并等待真实写结果。
// ctx 仅在帧未出队前可撤销；一旦出队/开始写，返回 ErrSendMayHaveBeenWritten 包装错误。
// 在单写 worker 的回调内调用会立即返回 errSendFromWriterCallback，避免等待自身。
func (c *ClientConnect) submitSingleWriterSync(ctx context.Context, messageType int, data []byte, lease *clientstate.PayloadLease) error {
	if c.inWriterCallback() {
		return errSendFromWriterCallback
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	if lease == nil {
		copied := make([]byte, len(data))
		copy(copied, data)
		data = copied
	}
	q := c.sendQueue
	if q == nil {
		return errAsyncNotStarted
	}
	op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	frame := asyncFrame{
		kind:        asyncFrameData,
		messageType: messageType,
		data:        data,
		size:        int64(len(data)),
		lease:       lease,
		op:          op,
	}
	q.mu.Lock()
	if err := q.validateDataEnqueueLocked(c); err != nil {
		q.mu.Unlock()
		return err
	}
	if frame.size > q.maxQueuedBytes {
		q.rejected++
		q.mu.Unlock()
		return ws.ErrQueuedBytesExceeded
	}
	if err := q.enqueueFrameLocked(frame, false); err == nil {
		q.enqueued++
		q.mu.Unlock()
		faultpoint.Trigger(faultpoint.PointEnqueueAfter)
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
		faultpoint.Trigger(faultpoint.PointWorkerWake)
		return c.waitSyncResult(ctx, q, op)
	}
	w := &asyncWaiter{frame: frame, bytes: frame.size, state: waiterStateWaiting, done: make(chan struct{})}
	q.appendWaiterLocked(w)
	q.grantWaitersLocked()
	q.mu.Unlock()
	faultpoint.Trigger(faultpoint.PointBudgetReserve)
	if err := c.waitSyncGrant(ctx, q, op, w); err != nil {
		return err
	}
	faultpoint.Trigger(faultpoint.PointEnqueueAfter)
	return c.waitSyncResult(ctx, q, op)
}

// waitSyncGrant 等待同步帧获得队列额度（无 async 等待者上限/超时语义，仅受 ctx/关闭约束）。
func (c *ClientConnect) waitSyncGrant(ctx context.Context, q *sendQueue, op *syncOp, w *asyncWaiter) error {
	ctxDone := safeContextDone(ctx)
	var ctxCh <-chan struct{}
	if ctxDone != nil {
		ctxCh = ctxDone
	}
	select {
	case <-w.done:
		q.mu.Lock()
		state, werr := w.state, w.err
		q.mu.Unlock()
		if state == waiterStateGranted {
			return nil
		}
		if werr == nil {
			werr = errConnectionClosed
		}
		return werr
	case <-ctxCh:
		ctxErr := resolveCanceledContextErr(ctx, nil)
		q.mu.Lock()
		if w.state == waiterStateWaiting {
			q.removeWaiterLocked(w)
			w.state = waiterStateCanceled
			w.err = ctxErr
			lease := w.frame.lease
			w.frame = asyncFrame{}
			close(w.done)
			q.mu.Unlock()
			abortConnectLease(lease)
			faultpoint.Trigger(faultpoint.PointBudgetRelease)
			return ctxErr
		}
		q.mu.Unlock()
		if w.state == waiterStateGranted {
			return cancelSyncOp(q, op, ctxErr)
		}
		return ctxErr
	}
}

// waitSyncResult 等待唯一 writer 结算；ctx 取消时区分未出队可撤销与已出队可能已写出。
func (c *ClientConnect) waitSyncResult(ctx context.Context, q *sendQueue, op *syncOp) error {
	if done := safeContextDone(ctx); done != nil {
		select {
		case err := <-op.result:
			return err
		case <-done:
			return cancelSyncOp(q, op, resolveCanceledContextErr(ctx, nil))
		}
	}
	return <-op.result
}

// cancelSyncOp 在队列锁内撤销仍在排队的同步帧；已出队则返回可能已写出错误。
func cancelSyncOp(q *sendQueue, op *syncOp, ctxErr error) error {
	q.mu.Lock()
	if op.state == syncOpQueued {
		op.state = syncOpCanceled
		q.cond.Broadcast()
		q.mu.Unlock()
		return ctxErr
	}
	select {
	case err := <-op.result:
		q.mu.Unlock()
		return err
	default:
	}
	writing := op.state == syncOpWriting
	q.mu.Unlock()
	if writing {
		return fmt.Errorf("%w: %w", ErrSendMayHaveBeenWritten, ctxErr)
	}
	return ctxErr
}

// submitEngineControl 通过统一 writer 在帧边界插入 WebSocket 控制帧并等待结果。
func (c *ClientConnect) submitEngineControl(controlType int, data []byte) error {
	if c == nil || c.rwMutex == nil {
		return errConnectionClosed
	}
	if c.inWriterCallback() {
		return errSendFromWriterCallback
	}
	c.rwMutex.RLock()
	status := c.status
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		return errConnectionClosed
	}
	q := c.sendQueue
	if q == nil || !q.unifiedWriter {
		return errConnectionClosed
	}
	op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	frame := asyncFrame{
		kind:        asyncFrameControl,
		messageType: controlType,
		data:        append([]byte(nil), data...),
		size:        int64(len(data)),
		op:          op,
	}
	q.mu.Lock()
	if q.closing || q.fatalErr != nil {
		q.mu.Unlock()
		return errConnectionClosed
	}
	if !q.started {
		q.mu.Unlock()
		return c.asyncWriteControl(controlType, data, time.Now().Add(c.controlTimeout()))
	}
	if err := q.enqueueFrameLocked(frame, false); err != nil {
		q.mu.Unlock()
		return err
	}
	q.mu.Unlock()
	faultpoint.Trigger(faultpoint.PointWorkerWake)
	return <-op.result
}

// asyncWriteControl 仅由统一 writer 或 Start 前直写路径调用；与数据写共享 sendMutex 所有权。
func (c *ClientConnect) asyncWriteControl(controlType int, data []byte, deadline time.Time) error {
	if c == nil || c.sendMutex == nil {
		return errors.New("client is nil")
	}
	unlock := c.lockWritePath()
	defer unlock()
	conn, status := c.getConn()
	if conn == nil || status == ws.CLOSED {
		return errConnectionClosed
	}
	return conn.WriteControl(controlType, data, deadline)
}
