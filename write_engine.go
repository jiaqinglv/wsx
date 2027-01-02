package ws

// 根包写路径能力矩阵与 P2 收敛边界（2027-01-01）
//
// 本文件只描述/实现根包默认 per-connection writeLoop 与 opt-in writer_pool 共享的
// 排空、关闭预算结算、lease 释放与写失败上报核心；不改变任何公开 API、默认开关、
// 错误/关闭/预算/lease/回调语义，也不修改 connect/ 与 lockgraph 基线。
//
// 能力矩阵（root 默认 per-conn writeLoop | root opt-in writer_pool | connect SendQueue /
// single_writer）：
//   - 广播批处理：root 同步广播逐收件人最终锁域入队，可选 space_broadcast_async_enabled
//     （默认 false）分批分发；writeLoop 逐条写，无跨帧合并。writer_pool 单 client 一次
//     最多 writer_pool_batch_size 条或软时间片后让出 worker（仍逐条写，不合并帧）。connect
//     single_writer/async 队列同样逐帧串行写，framed_batch 未启用（D2）。
//   - 公平性：root 默认每连接独立 writer 协程；writer_pool 按 client 分片去重、固定 worker
//     + 有界溢出 worker，启用快慢队列/优先级配额/老化/慢队列驱逐（PF-08）。connect 每
//     连接单写归属，SharedWritePool 仅共享执行 worker，不提供跨连接优先级/驱逐。
//   - 预算：root 每 client MaxQueuedBytes 本地字节预算 + Server MaxTotalQueuedBytes 全局
//     逻辑预算/共享广播帧单次计费（shared_payload_single_charge 默认 true），队列满/超预算
//     拒绝（ErrSendQueueFull/ErrQueuedBytesExceeded）；同步关/排空/异常路径按条目预留归属
//     释放一次。connect SendQueue 使用帧数 Size + MaxQueuedBytes 字节双预算，opt-in Wait
//     策略含 waiter 上限/超时（root 无排队等待入队语义）。
//   - lease / payload：root Send*Owned 经 clientstate.PayloadLease 在同步写完成后释放，或
//     入队移交 writer 写完成后 WriteDone+Release，关闭丢弃/强关仅 ForceAbort，writer 退出
//     屏障前不释放（共享广播帧由 sharedPayloadOwner 引用计数聚合恰好一次 onRelease，panic
//     隔离）。connect 同样使用 PayloadLease 串行帧归属，关闭/失败路径释放；AUTH/控制帧不
//     携带 lease。
//   - 关闭/排空：root 默认 writeLoop 与 writer_pool 共用 clientDrainTimeout/drainDeadline、
//     有界强关（clientWriterStopGrace）与 settleInFlightBudget，writer_pool 关闭排空按
//     batch/软时间片分块让出 worker；关闭后剩余队列由 releaseRemainingQueuedMessages 统一
//     丢弃并释放预算/lease。connect SendQueue 有 CloseDrainTimeout/ctx 约束、force drain
//     与两阶段关闭；默认同步写不排空。
//   - 错误上报：root 写失败先报 WRITE_MESSAGE_ERROR（deadline/已关闭抑制）再触发异步关闭，
//     队列满/丢弃经限频/慢消费者阈值上报；默认/池路径共用同一上报点。connect 异步/单写
//     通过 OnAsyncSendError 聚合失败摘要，并经每会话有界通知 worker 派发 OnError，避免
//     在 writer/队列锁内执行回调。
//   - 指标/回调：root 默认仅 ClientStats/ServerStats 基础计数，writer_pool 额外维护 worker/
//     溢出/批让出/等待/写延迟直方图/SlowFast cohort/强关排空计数；用户回调永不在发送锁/
//     队列锁内执行，owned onRelease panic 隔离。connect 指标为 SendQueueStats（入队/写出/
//     拒绝/等待超时/关闭丢弃等）与 OnAsyncSendError。
//
// P2 默认/回退约定：
//   - WriterPoolEnabled 默认仍为 false，SpaceBroadcastAsyncEnabled 默认仍为 false，写引擎
//     默认仍走既有 per-conn writeLoop + OutboxQueue（无新增每帧分配/goroutine/锁）。
//   - writer_pool 保留为独立 opt-in 行为（可整体关闭回退 legacy），仅作为共享排空/结算/
//     关闭核心之上的薄调度包装；不将 connect 语义反向套用到 root。
//   - root 与 pool 的队列排空、claim/finish 预算结算、lease/失败关闭、写错误上报与丢弃
//     释放统一经 writeDrainRequest / drainWriteQueue / writeQueuedItem / discardQueuedMessage
//     与 reportWriteFailure 单一实现；调度批处理/状态机/指标仍由 writer_pool.go 薄层包装。

import (
	"errors"
	"time"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// writeDrainOutcome 是共享写队列排空核心的终止原因。
type writeDrainOutcome uint8

const (
	// writeDrainEmpty 表示队列暂空（队列已关闭同样表现为无法出队）。
	writeDrainEmpty writeDrainOutcome = iota
	// writeDrainYielded 表示达到批上限或软时间片，仍有剩余工作需由调度器让出/重排。
	writeDrainYielded
	// writeDrainFailed 表示占用槽位被拒绝（finalized/busy）或网络写失败。
	writeDrainFailed
)

// writeDrainRequest 统一 legacy per-conn 排空与 writer_pool 分块/关闭排空的参数。
type writeDrainRequest struct {
	target          *writerWriteTarget
	closing         bool       // 整个请求处于关闭排空期（使用 drainDeadline）
	followPoolClose bool       // 活跃路径每出队一条后检查 poolClosed 并切换关闭排空
	maxItems        int        // >0 时单次最多处理条数，达到后返回 yielded
	sliceDeadline   time.Time  // 非零时为软时间片截止（处理>0 条且到达后 yielded）
	drainDeadline   *time.Time // 可选缓存：首次解析后写回，供同一次排空复用
}

// resolveWriteDrainDeadline 解析排空总截止时间：已缓存则复用；否则以关闭时快照的
// drainDeadline 为准（>0），未设置回退 now+clientDrainTimeout；cache 可为 nil。
func (c *Client) resolveWriteDrainDeadline(cache *time.Time) time.Time {
	if cache != nil && !cache.IsZero() {
		return *cache
	}
	deadline := time.Now().Add(clientDrainTimeout)
	if nano := c.drainDeadline.Load(); nano > 0 {
		deadline = time.Unix(0, nano)
	}
	if cache != nil {
		*cache = deadline
	}
	return deadline
}

// writeQueuedItem 是队列条目统一写出实现：claimInFlight 取得单槽在途预算所有权，
// 写完成后（成功/失败/panic 展开）finishInFlight 恰好结算一次；lease 生命周期与写
// 错误上报由 writeMessageWithDeadlineOn 统一处理。deadline 为零时沿用既有写超时/
// drainDeadline 逻辑；target 为可选 writeLoop 快照。
func (c *Client) writeQueuedItem(msg outboundMessage, target *writerWriteTarget, deadline time.Time) bool {
	if !c.claimInFlight(msg) {
		return false
	}
	defer c.finishInFlight()
	return c.writeMessageWithDeadlineOn(msg, deadline, target)
}

// drainWriteQueue 是 legacy drainSendQueue 与 writer_pool 关闭/活跃排空共用的单一核心：
// 按 FIFO 出队并逐条写出，统一 claim/finish 预算结算、lease 释放、写失败上报与关闭
// 排空 deadline 解析；批上限/软时间片由调度器以请求参数表达，核心自身不创建 goroutine/
// 锁/帧级分配。
func (c *Client) drainWriteQueue(req writeDrainRequest) (processed int, outcome writeDrainOutcome) {
	if c == nil || !c.sendCh.Enabled() {
		return 0, writeDrainEmpty
	}
	var deadline time.Time
	if req.closing {
		deadline = c.resolveWriteDrainDeadline(req.drainDeadline)
	}
	for {
		if req.maxItems > 0 && processed >= req.maxItems {
			return processed, writeDrainYielded
		}
		if processed > 0 && !req.sliceDeadline.IsZero() && !time.Now().Before(req.sliceDeadline) {
			return processed, writeDrainYielded
		}
		msg, ok := c.sendCh.TryDequeue()
		if !ok {
			return processed, writeDrainEmpty
		}
		faultpoint.Trigger(faultpoint.PointWorkerWake)
		processed++
		if req.followPoolClose && !req.closing && c.poolClosed() {
			req.closing = true
			deadline = c.resolveWriteDrainDeadline(req.drainDeadline)
		}
		if !c.writeQueuedItem(msg, req.target, deadline) {
			return processed, writeDrainFailed
		}
	}
}

// reportWriteFailure 统一队列/同步写路径的写失败上报与异步关闭收敛：先上报
// WRITE_MESSAGE_ERROR（写超时与已关闭状态抑制上报），再触发异步关闭，避免关闭流程
// 的 CLOSE_ERROR 抢先乱序。
func (c *Client) reportWriteFailure(err error) {
	shouldReport := !errors.Is(err, errWriteDeadlineExceeded) && !c.isClosedStatus(c.getStatus())
	if shouldReport {
		c.reportError(WRITE_MESSAGE_ERROR, err)
	}
	c.triggerAsyncClose()
}

// discardQueuedMessage 统一未写出/丢弃队列条目的资源归还：先按预留归属释放预算一次，
// 再中止并释放可选所有权租约（回调在锁外恰好一次）。
func (c *Client) discardQueuedMessage(msg outboundMessage) {
	c.releaseMessageBudget(msg)
	abortMessageLease(msg.lease)
}

// convergeWriterExit 统一 writer 协程终止收敛：池模式下记入 terminal 状态后唤醒
// writerDone，legacy 模式仅推进 done（terminal=false 时不写池状态）。
func (c *Client) convergeWriterExit(terminal bool) {
	if terminal {
		c.writerPoolState.Store(int32(writerPoolTerminal))
	}
	c.signalWriterDone()
}

// ensureWriterStarted 统一写协程/池调度的一次性启动选择：opt-in writer_pool 使用
// Server 级调度器（startPoolWriter），默认路径启动每连接 writeLoop，保持默认零额外
// goroutine 边界。
func (c *Client) ensureWriterStarted() {
	c.sendOnce.Do(func() {
		if c.writerPoolMode {
			c.startPoolWriter()
			c.writerStarted.Store(true)
			return
		}
		c.writerStarted.Store(true)
		go c.writeLoop()
	})
}
