package ws

// 本文件实现 Client 生命周期与状态协调：认证/心跳投影、发送队列与排队预算、
// 关闭两阶段（资源清理与回调完成）以及错误上报。公开字段用于兼容旧 API；
// 私有状态遵循 client.go 注释中的锁约定（RWMutex/SendMutex/reportMu/outcomeMu 等）。

import (
	"context"
	"errors"
	"fmt"
	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/budget"
	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/jiaqinglv/wsx/internal/logsample"
	"github.com/jiaqinglv/wsx/internal/protocol"
	"github.com/jiaqinglv/wsx/internal/serverstate"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultClientSendQueueSize   = 256
	defaultClientWriteTimeout    = 10 * time.Second
	defaultMaxQueuedBytes        = 64 * 1024 * 1024
	defaultAuthTimeout           = 10 * time.Second
	clientDrainTimeout           = time.Second
	frameBudgetWaitTimeout       = time.Second
	clientCloseWaitTimeout       = time.Second
	clientWriterStopGrace        = 200 * time.Millisecond
	clientErrorReportWaitTimeout = 500 * time.Millisecond
	dropReportInterval           = time.Second
	defaultMaxMalformedFrames    = 16
	defaultErrorReportQueueLimit = clientstate.DefaultReportQueueLimit
)

// outboundMessage 是待发送的已编码出站消息（类型与负载）。
type outboundMessage struct {
	messageType   int
	data          []byte
	localBytes    int64                     // 入队时本地预留字节数
	globalBytes   int64                     // 入队时实际扣费的全局预留字节数
	frameClaim    uint64                    // 该条目在 frame 中的唯一 claim 索引（防重复释放）
	globalServer  *Server                   // 入队时实际扣费全局预算的 Server owner
	frame         *frameBudget              // 共享广播帧全局单次计费预算（opt-in；nil 走逻辑计费）
	lease         *clientstate.PayloadLease // opt-in 所有权租约（nil 表示默认安全拷贝路径）
	globalCharged bool                      // 入队时是否实际扣费全局预算
	budgeted      bool                      // 是否携带预留记录（兼容直接构造/注入的未计费条目）
}

// frameBudgetState 是共享帧全局预留状态机的原子状态。
type frameBudgetState uint32

const (
	frameBudgetUnreserved frameBudgetState = iota
	frameBudgetReserving
	frameBudgetReserved
	frameBudgetFailed
)

var (
	errOwnedMessageWriteFailed       = errors.New("owned message write failed")
	errFrameBudgetWaitTimeout        = errors.New("shared frame budget reservation wait timeout")
	errFrameBudgetClaimExhausted     = errors.New("shared frame budget claim exhausted")
	errFrameBudgetReservationAborted = errors.New("shared frame budget reservation aborted")
)

// frameBudget 表示一次空间共享广播帧的全局物理单次计费预算状态机。
// 全局预留状态：unreserved -> reserving -> reserved | failed(err)；refs 基准引用为 1
// （由广播协调者持有至所有入队决策结束），每个成功入队条目在 sendCh<- 可见前增加引用。
// 仅 reserved 且 refs 从 1 归 0 时释放一次全局字节；failed/unreserved 无全局计费。
type frameBudget struct {
	state    atomic.Uint32
	refs     atomic.Int64
	baseDone atomic.Bool
	released atomic.Bool
	claims   *budget.Claims // 紧凑 claim 位图：0=未释放，1=已释放（仅 opt-in 分配）

	mu          sync.Mutex
	readyOnce   sync.Once
	ready       chan struct{} // 惰性创建的唤醒 channel
	readyClosed bool
	bytes       int64
	owner       *Server // 构造时固定，reserved/failed 归属与统计目标
	configGen   uint64
	err         error
	// beforeReserveCAS 仅用于测试故障注入（CAS reserving 前的交错点），生产为 nil。
	beforeReserveCAS func()
}

// newFrameBudget 创建共享广播帧的全局物理单次计费状态机（基准引用数为 1）。
func newFrameBudget(owner *Server, configGen uint64, maxEntries int) *frameBudget {
	if maxEntries < 0 {
		maxEntries = 0
	}
	f := &frameBudget{
		owner:     owner,
		configGen: configGen,
		claims:    budget.NewClaims(maxEntries),
	}
	f.refs.Store(1)
	return f
}

// tryStartReservation 通过 CAS 将状态从 unreserved 推进到 reserving，仅首个成功条目成为 owner。
func (f *frameBudget) tryStartReservation() bool {
	if f == nil {
		return false
	}
	return f.state.CompareAndSwap(uint32(frameBudgetUnreserved), uint32(frameBudgetReserving))
}

// reserveGlobal 由 owner 执行全局字节预留（仅原子 CAS，不调用用户回调、不阻塞）。
// 任何 panic/提前返回都通过 defer/recover 收敛为 failed(err) 并唤醒等待者。
func (f *frameBudget) reserveGlobal(size int64) (err error) {
	if f == nil || f.owner == nil {
		if f != nil {
			f.finishFailed(ErrQueuedBytesExceeded)
		}
		return ErrQueuedBytesExceeded
	}
	finished := false
	defer func() {
		if r := recover(); r != nil {
			panicErr := panicToError(r)
			if !finished {
				f.finishFailed(panicErr)
			}
			err = panicErr
		} else if !finished {
			f.finishFailed(errFrameBudgetReservationAborted)
			err = errFrameBudgetReservationAborted
		}
	}()
	var charged, ok bool
	charged, ok = f.owner.reserveSharedFrameBudget(size)
	if !ok {
		f.finishFailed(ErrQueuedBytesExceeded)
		finished = true
		return ErrQueuedBytesExceeded
	}
	var reservedBytes int64
	if charged {
		reservedBytes = size
	}
	f.finishReserved(reservedBytes)
	finished = true
	return nil
}

// finishReserved 将 reserving 收敛为 reserved 并唤醒等待者；仅允许 owner 调用一次。
func (f *frameBudget) finishReserved(bytes int64) {
	f.mu.Lock()
	if frameBudgetState(f.state.Load()) != frameBudgetReserving {
		f.mu.Unlock()
		return
	}
	f.bytes = bytes
	if f.owner != nil && bytes > 0 {
		f.owner.metrics.ReserveSharedFrame(bytes)
	}
	f.state.Store(uint32(frameBudgetReserved))
	f.signalReadyLocked()
	f.mu.Unlock()
}

// finishFailed 将 reserving 收敛为 failed(err) 并唤醒等待者，保证等待方不会永久阻塞。
func (f *frameBudget) finishFailed(err error) {
	if err == nil {
		err = ErrQueuedBytesExceeded
	}
	f.mu.Lock()
	if frameBudgetState(f.state.Load()) != frameBudgetReserving {
		f.mu.Unlock()
		return
	}
	f.err = err
	f.state.Store(uint32(frameBudgetFailed))
	f.signalReadyLocked()
	f.mu.Unlock()
}

// signalReadyLocked 在持有 f.mu 时通过 sync.Once 关闭已创建的惰性 ready channel（幂等）。
func (f *frameBudget) signalReadyLocked() {
	if f.ready != nil && !f.readyClosed {
		f.readyOnce.Do(func() { close(f.ready) })
		f.readyClosed = true
	}
}

// waitReady 在帧状态仍为 reserving 时于锁外等待 owner 完成；已 settled 立即返回。
// ctx 取消返回 ctx.Err()，timeout>0 超时返回内部超时错误。
func (f *frameBudget) waitReady(ctx context.Context, timeout time.Duration) error {
	return f.waitReadyWithAbort(ctx, nil, nil, timeout)
}

// waitReadyWithAbort 是 waitReady 的通用等待实现；abort 非 nil 且先关闭时返回 abortErr。
// 仅读取 frameBudget 状态并在锁外等待，不改变状态机与锁域。
func (f *frameBudget) waitReadyWithAbort(ctx context.Context, abort <-chan struct{}, abortErr error, timeout time.Duration) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	if f.readyClosed {
		f.mu.Unlock()
		return nil
	}
	st := frameBudgetState(f.state.Load())
	if st != frameBudgetUnreserved && st != frameBudgetReserving {
		f.mu.Unlock()
		return nil
	}
	if f.ready == nil {
		f.ready = make(chan struct{})
	}
	ch := f.ready
	f.mu.Unlock()
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	var timer *time.Timer
	var timeoutC <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timeoutC = timer.C
		defer timer.Stop()
	}
	select {
	case <-ch:
		return nil
	case <-abort:
		return abortErr
	case <-ctxDone:
		return ctx.Err()
	case <-timeoutC:
		return errFrameBudgetWaitTimeout
	}
}

// waitResultError 返回 failed 状态的终端错误。
func (f *frameBudget) waitResultError() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		return ErrQueuedBytesExceeded
	}
	return f.err
}

// acquireClaim 为即将入队的条目分配唯一 claim 索引并在 sendCh<- 可见前增加 refs。
func (f *frameBudget) acquireClaim() (uint64, bool) {
	if f == nil {
		return 0, false
	}
	idx, ok := f.claims.Acquire()
	if !ok {
		if f.owner != nil {
			f.owner.metrics.RecordBudgetAnomaly()
		}
		return 0, false
	}
	f.refs.Add(1)
	return idx, true
}

// releaseEntry 以唯一 claim 位释放一个条目引用；重复释放计异常且不再减少 refs。
func (f *frameBudget) releaseEntry(claim uint64) {
	if f == nil {
		return
	}
	if !f.claims.Release(claim) {
		if f.owner != nil {
			f.owner.metrics.RecordBudgetAnomaly()
		}
		return
	}
	f.releaseRef()
}

// releaseBase 释放广播协调者/任务持有的基准引用；仅允许一次。
func (f *frameBudget) releaseBase() {
	if f == nil {
		return
	}
	if !f.baseDone.CompareAndSwap(false, true) {
		if f.owner != nil {
			f.owner.metrics.RecordBudgetAnomaly()
		}
		return
	}
	f.releaseRef()
}

// releaseRef 递减帧引用计数，归零且已预留成功时执行一次全局预算释放。
func (f *frameBudget) releaseRef() {
	if f == nil {
		return
	}
	for {
		cur := f.refs.Load()
		if cur <= 0 {
			if f.owner != nil {
				f.owner.metrics.RecordBudgetAnomaly()
			}
			return
		}
		if f.refs.CompareAndSwap(cur, cur-1) {
			if cur == 1 {
				f.releaseGlobal()
			}
			return
		}
	}
}

// releaseGlobal 在 refs 1->0 且状态为 reserved 时释放一次全局字节并更新统计。
func (f *frameBudget) releaseGlobal() {
	if f == nil {
		return
	}
	if !f.released.CompareAndSwap(false, true) {
		if f.owner != nil {
			f.owner.metrics.RecordBudgetAnomaly()
		}
		return
	}
	f.mu.Lock()
	st := frameBudgetState(f.state.Load())
	bytes := f.bytes
	owner := f.owner
	f.mu.Unlock()
	if st != frameBudgetReserved || bytes <= 0 || owner == nil {
		return
	}
	owner.metrics.ReleaseSharedFrame(bytes)
	owner.releaseGlobalChargedBytes(bytes)
}

// ClientType 是客户端类型（定义位于 internal/protocol，根包保留公开类型/常量别名）。
type ClientType = protocol.ClientType

// ClientStatus 是客户端连接状态。
type ClientStatus int32

// 客户端类型常量（与 internal/protocol 保持一致）。
const (
	CLIENT_TYPE_UNKONE ClientType = protocol.CLIENT_TYPE_UNKONE //nolint:revive // 未知；保持公开 API 兼容
	PC_WEB             ClientType = protocol.PC_WEB             //nolint:revive // 电脑网页；保持公开 API 兼容
	PHONE              ClientType = protocol.PHONE              // 手机
	DEVICE             ClientType = protocol.DEVICE             // 设备
)

// 客户端状态常量（与 conn_state 状态值保持数值一致）。
const (
	_                      = iota
	NO_CONN   ClientStatus = iota //nolint:revive // 未连接,1；保持公开 API 兼容
	CONNECTED ClientStatus = iota // 已连接,2
	CLOSEING  ClientStatus = iota // 关闭中,3
	CLOSED    ClientStatus = iota // 连接关闭,4
)

// clientStatusFromConn 将内部 ConnStatus 映射为公开 ClientStatus。
func clientStatusFromConn(s clientstate.ConnStatus) ClientStatus {
	switch s {
	case clientstate.ConnNoConn:
		return NO_CONN
	case clientstate.ConnConnected:
		return CONNECTED
	case clientstate.ConnClosing:
		return CLOSEING
	case clientstate.ConnClosed:
		return CLOSED
	default:
		if s > clientstate.ConnClosed {
			return ClientStatus(int32(s) + 1)
		}
		return NO_CONN
	}
}

// connStatusFromClient 将公开 ClientStatus 映射为内部 ConnStatus。
func connStatusFromClient(s ClientStatus) clientstate.ConnStatus {
	switch s {
	case NO_CONN, 0:
		return clientstate.ConnNoConn
	case CONNECTED:
		return clientstate.ConnConnected
	case CLOSEING:
		return clientstate.ConnClosing
	case CLOSED:
		return clientstate.ConnClosed
	default:
		if s > CLOSED {
			return clientstate.ConnStatus(int32(s) - 1)
		}
		return clientstate.ConnNoConn
	}
}

// setIdentityFields 以当前 identity（或兼容投影字段）为基底生成新的不可变身份快照。
func (c *Client) setIdentityFields(update func(*clientstate.IdentityFields)) {
	if c == nil || update == nil {
		return
	}
	var fields clientstate.IdentityFields
	if cur := c.identity.Load(); cur != nil {
		fields = cur.Snapshot()
	} else {
		fields = clientstate.IdentityFields{
			ID:             c.ID,
			Type:           c.Type,
			Path:           c.Path,
			RemoteAddr:     c.RemoteAddr,
			RealRemoteAddr: c.RealRemoteAddr,
			ConnectTime:    c.ConnectTime,
		}
	}
	update(&fields)
	c.identity.Store(clientstate.NewIdentity(fields))
}

// getOrInitConnState 返回 ConnState owner；零值/手工构造 Client 首次写入时惰性初始化。
func (c *Client) getOrInitConnState() *clientstate.ConnState {
	if c == nil {
		return nil
	}
	if c.connState != nil {
		return c.connState
	}
	c.connStateInitOnce.Do(func() {
		if c.connState == nil {
			c.connState = &clientstate.ConnState{}
		}
	})
	return c.connState
}

// identityFields 返回身份快照；identity 尚未建立时回退到兼容投影字段。
func (c *Client) identityFields() clientstate.IdentityFields {
	if c == nil {
		return clientstate.IdentityFields{}
	}
	if id := c.identity.Load(); id != nil {
		return id.Snapshot()
	}
	return clientstate.IdentityFields{
		ID:             c.ID,
		Type:           c.Type,
		Path:           c.Path,
		RemoteAddr:     c.RemoteAddr,
		RealRemoteAddr: c.RealRemoteAddr,
		ConnectTime:    c.ConnectTime,
	}
}

// clientHooks 汇总 Client 的测试可注入钩子；生产代码通过访问器读取，
// 零值表示使用正常发送队列/真实时钟。字段名保持兼容既有白盒测试赋值。
type clientHooks struct {
	sendEnqueueHook func(outboundMessage) bool // 仅测试故障注入；nil 使用发送队列正常入队
	logNow          func() time.Time           // 限频日志时间注入（nil 回退真实时间）
}

// Client 表示单个 WebSocket 连接。
// 公开字段用于兼容旧调用（Name/Status/IsAuth/Conn 等需遵循既有 RWMutex 约定）；
// 私有状态按职责分为发送队列/预算、关闭 outcome、错误上报队列与连接/认证/心跳投影，
// 锁与原子字段说明见各字段注释。并发与生命周期规则参见 state_ownership_refactor_plan。
type Client struct {
	// 公开身份字段为只读兼容投影（权威在 identity）；同步点仅限构造期
	// （NewWebSocketClient）与升级期 setIdentityLocation/setInboundTraceparent，
	// 运行期不得直接写入，避免与 Identity owner 漂移。
	ID                        int64                  // 客户端连接ID 不可变（只读投影；权威在 identity）
	RemoteAddr                string                 // 客户端ip（只读投影；权威在 identity）
	RealRemoteAddr            string                 // 真实对端地址（只读投影；权威在 identity）
	Type                      ClientType             // 客户端类型（只读投影；权威在 identity）
	Path                      string                 // 路由路径（只读投影；权威在 identity）
	ConnectTime               time.Time              // 连接时间（只读投影；权威在 identity）
	WSServer                  *Server                // WS服务器
	conn                      *websocket.Conn        // 连接句柄（rwMutex 保护；存在标志同步到 connState）
	connState                 *clientstate.ConnState // 连接/认证/心跳/名称/投影单一 owner（原公开字段私有化；惰性兼容零值）
	connStateInitOnce         sync.Once
	identity                  atomic.Pointer[clientstate.Identity]      // 不可变身份快照 owner（ID/Type/Path/Remote/ConnectTime/Trace）
	monoProjection            atomic.Bool                               // 是否具备内部单调投影
	hbClock                   clock.Clock                               // 创建时绑定的实例级 clock
	hbOrigin                  time.Time                                 // 创建时绑定的固定 monoOrigin
	readScope                 atomic.Pointer[callbackScope]             // 读协程回调 scope 缓存
	readDeadlineCache         atomic.Pointer[clientReadDeadlineState]   // 最近一次已下发 socket 读截止缓存（读热路径复用）
	callbackControlMu         sync.Mutex                                // 保护入站回调 Sequencer 惰性创建/关闭标记
	callbackSeq               *callbackcontrol.Sequencer                // 入站消息回调顺序控制（仅 opt-in 启用时创建；兼容投影）
	callbackSeqPtr            atomic.Pointer[callbackcontrol.Sequencer] // 入站回调 Sequencer 原子读快路径
	callbackSeqClosed         bool                                      // 入站回调 Sequencer 是否已关闭
	TimeOut                   time.Duration                             // 超时时间
	spaceRefs                 *Map[string, *Space]                      // 空间反向指针投影（非权威；成员关系权威在 spacemanager.Manager；由 rwMutex 保护）
	OnHeartbeat               func(heartBeatData *[]byte) error         // 心跳事件
	OnError                   func(err EventError, em error)            // 错误触发
	OnPing                    func(message *[]byte) error               // Ping 事件
	OnPong                    func(message *[]byte) error               // Pong 事件
	OnReConnect               func(message *[]byte) error               // RES_CONNECT 消息回调（框架不执行会话恢复）
	OnClose                   func(message *[]byte) error               // Close 关闭事件
	rwMutex                   *sync.RWMutex                             // 客户端读写锁（私有化：保护连接句柄/空间索引/配置等）
	sendMutex                 *sync.Mutex                               // 客户端写串行锁（私有化）
	sendCh                    *clientstate.OutboxQueue[outboundMessage] // 发送队列单一 owner（nil = 同步直写）
	clientHooks                                                         // 测试可注入钩子（匿名嵌入分组；生产经访问器读取）
	closedCh                  chan struct{}                             // 关闭信号
	closeDone                 chan struct{}                             // 关闭完成通知（含 OnClosed 回调完成）
	sendOnce                  sync.Once                                 // 启动写协程
	closedChOnce              sync.Once                                 // 关闭信号只触发一次
	closeDoneOnce             sync.Once                                 // 关闭完成只通知一次
	writerDoneOnce            sync.Once                                 // 写协程退出只通知一次
	listenOnce                sync.Once                                 // 读协程只启动一次
	writerStarted             atomic.Bool                               // 写协程是否已启动
	writerDone                chan struct{}                             // 写协程退出通知
	writerPoolMode            bool                                      // 创建时快照：是否启用 Server 级 writer 池
	writerPoolWorkers         int                                       // 创建时快照：池固定 worker 数
	writerPoolBatchSize       int                                       // 创建时快照：每 client 单次批处理消息上限
	writerPoolOverflowWorkers int                                       // 创建时快照：溢出 worker 上限（0 表示不启用）
	writerPoolSched           atomic.Pointer[writerPoolScheduler]       // 池模式调度器（sendOnce 登记后只读）
	writerPoolState           atomic.Int32                              // per-client 写调度状态机（idle/scheduled/running/terminal）
	writerPoolEpoch           atomic.Uint64                             // per-client 调度 epoch（防止陈旧 token 生效）
	writerPoolDirty           atomic.Bool                               // enqueue/worker 释放交接 dirty 标记（防丢唤醒）
	writerPoolQueuedAt        atomic.Int64                              // scheduled 入队时间（纳秒，用于 WaitNanos 观测）
	writeTimeout              time.Duration                             // 写超时
	localBudget               clientstate.LocalBudget                   // 本地发送队列字节预算（上限/占用/异常）
	metrics                   serverstate.Metrics                       // 客户端级强关结算/预算统计容器
	inFlightMu                sync.Mutex                                // 保护单槽在途帧预算所有权
	inFlight                  outboundMessage                           // 当前 writer 正在写出的已计费条目
	inFlightBusy              bool                                      // 当前是否有在途预算条目待释放/结算
	inFlightFinalized         bool                                      // 关闭结算后禁止新的写入 claim
	drainDeadline             atomic.Int64                              // 关闭排空总截止时间（UnixNano）
	asyncCloseStarted         atomic.Bool                               // 是否已触发异步关闭
	pingOwnerGID              atomic.Uint64                             // 当前处理控制 Ping 的 goroutine（单次 Ping 局部 Pong 跟踪）
	pingReplied               atomic.Bool                               // 当前 Ping 是否已通过 Pong 回复
	connForceClosed           atomic.Bool                               // 是否已因排空/写超时强制关闭连接
	onClosedGID               atomic.Uint64                             // 正在执行 OnClosed 的 goroutine ID
	closeNotified             atomic.Bool                               // OnClosed 是否已触发（含 panic 清理路径）
	closeFinalizeOnce         sync.Once                                 // 惰性初始化关闭终态串行闸门
	closeFinalizeGate         chan struct{}                             // 同步/异步路径共享的 OnClosed+finalize 串行闸门
	closeRes                  clientstate.CloseResult                   // 首个关闭流程的聚合错误（供并发/后续 Close 共享）
	droppedMessages           atomic.Uint64                             // 因队列满/字节超限丢弃的消息数
	consecutiveDrops          atomic.Uint64                             // 连续丢弃次数（成功入队后清零）
	slowConsumerMaxDrops      atomic.Uint64                             // 连续丢弃阈值，0 表示不启用自动隔离
	slowConsumerTripped       atomic.Bool                               // 本轮连续丢弃是否已触发隔离（CAS 防重复触发）
	droppedErrors             atomic.Uint64                             // 重入丢弃的错误上报计数
	dropReportLast            atomic.Int64                              // 上次丢弃错误上报时间（UnixNano）
	dropReportSuppressed      atomic.Uint64                             // 限频窗口内被合并抑制的丢弃上报数
	dropReportCount           atomic.Uint64                             // 实际执行的丢弃错误上报次数
	malformedFrames           atomic.Uint64                             // 畸形帧累计计数（达到阈值断开连接）
	writerGoroutine           atomic.Uint64                             // 写协程 goroutine ID（用于自等待检测）
	reportQOnce               sync.Once                                 // 惰性初始化 reportQ
	reportQ                   *clientstate.ReportQueue[EventError]      // 有界错误上报队列与单 worker
	reportCallbackGIDs        goroutineSet                              // 正在执行 OnError 的 goroutine 集合（支持多 worker 并发）
	reportTimeouts            atomic.Uint64                             // 错误上报/并发关闭等待超时计数
	reportQueueDropped        atomic.Uint64                             // 有界错误上报队列满时丢弃的新错误数
	reportQueueDropLogAt      atomic.Int64                              // 错误上报队列满日志上次输出时间（UnixNano）
	reportErrorWaitTimeout    time.Duration                             // 同步错误上报等待上限（创建时快照，<=0 回退默认 500ms）
	config                    *WSConfig                                 // 客户端创建时的配置快照
	proto                     atomic.Pointer[connProtocol]              // 连接级协议版本锁定状态
	outcomeMu                 sync.Mutex                                // 保护 closeOutcome 惰性初始化
	outcome                   *closeOutcome                             // 拆分资源完成与回调完成边界
}

// closeOutcome 将根包关闭流程适配到内部 clientstate.CloseOutcome（两阶段通道与
// 稳定错误聚合由内部状态机持有）；通道/错误镜像字段仅用于兼容未迁移的根包调用方
// 直接读取，所有状态推进均委托给嵌入的 *clientstate.CloseOutcome。
type closeOutcome struct {
	*clientstate.CloseOutcome
	mu           sync.Mutex    // 保护镜像字段与零值适配状态初始化
	resourceDone chan struct{} // 资源清理完成信号（与内部 ResourceDone 同一通道）
	closeDone    chan struct{} // 含回调的完整关闭完成信号（与内部 CloseDone 同一通道）
	baseErr      error         // 资源清理阶段错误镜像
	callbackErr  error         // OnClosed 等回调错误镜像
	panicErr     error         // 回调/清理 panic 转换后的错误镜像
}

// cloneClientConfig 为客户端生成轻量独立配置快照：复制公开切片字段避免与 Server 配置共享可变切片，
// 不深拷贝 TLS 证书缓存（客户端不读取 TLSCert，服务端监听仍在 fileTLSConfig 中独立克隆），
// 避免每连接重复证书字节复制与 x509 解析。
func cloneClientConfig(cfg *WSConfig) *WSConfig {
	if cfg == nil {
		return nil
	}
	cp := *cfg
	if cfg.TrustedProxies != nil {
		cp.TrustedProxies = append([]string(nil), cfg.TrustedProxies...)
	}
	if cfg.EventNameWhitelist != nil {
		cp.EventNameWhitelist = append([]string(nil), cfg.EventNameWhitelist...)
	}
	return &cp
}

// NewWebSocketClient 新建 WebSocket 客户端连接。
func NewWebSocketClient(
	ID int64,
	Name string,
	Path string,
	Type ClientType,
	Conn *websocket.Conn,
	Server *Server,
) *Client {
	var cfg *WSConfig
	if Server != nil {
		cfg = Server.configSnapshot()
		if cfg != nil {
			// 保存不可变快照，避免调用方运行期修改 Server.Config 引发竞态/不一致。
			cfg = cloneClientConfig(cfg)
			if cfg.ConfigGeneration() == 0 {
				cfg.SetConfigGeneration(Server.configGeneration())
			}
		}
	}
	queueSize := defaultClientSendQueueSize
	writeTimeout := defaultClientWriteTimeout
	maxQueuedBytes := int64(defaultMaxQueuedBytes)
	writerPoolMode := false
	writerPoolWorkers := writerPoolDefaultWorkers
	writerPoolBatchSize := writerPoolDefaultBatchSize
	writerPoolOverflowWorkers := writerPoolDefaultOverflowWorkers
	reportErrorWaitTimeout := clientErrorReportWaitTimeout
	if cfg != nil {
		if cfg.SendQueueSize > 0 {
			queueSize = cfg.SendQueueSize
		}
		if cfg.WriteTimeoutSeconds > 0 {
			writeTimeout = time.Duration(cfg.WriteTimeoutSeconds) * time.Second
		}
		if cfg.MaxQueuedBytes > 0 {
			maxQueuedBytes = cfg.MaxQueuedBytes
		}
		if cfg.ClientErrorReportWaitTimeoutMs > 0 {
			reportErrorWaitTimeout = time.Duration(cfg.ClientErrorReportWaitTimeoutMs) * time.Millisecond
		}
		writerPoolMode = cfg.WriterPoolEnabled
		writerPoolWorkers = normalizeWriterPoolWorkers(cfg.WriterPoolWorkers)
		writerPoolBatchSize = normalizeWriterPoolBatchSize(cfg.WriterPoolBatchSize)
		writerPoolOverflowWorkers = normalizeWriterPoolOverflowWorkers(cfg.WriterPoolOverflowWorkers)
	}
	var now time.Time
	var boundClock clock.Clock
	var origin time.Time
	if Server != nil {
		boundClock, origin, now = Server.heartbeatAttachInfo()
	} else {
		now = clock.Real{}.Now()
	}
	client := Client{
		ID:                        ID,
		Type:                      Type,
		Path:                      Path,
		ConnectTime:               now,
		WSServer:                  Server,
		conn:                      Conn,
		rwMutex:                   new(sync.RWMutex),
		sendMutex:                 new(sync.Mutex),
		spaceRefs:                 NewMap[string, *Space](),
		sendCh:                    clientstate.NewOutboxQueue[outboundMessage](queueSize),
		closedCh:                  make(chan struct{}),
		closeDone:                 make(chan struct{}),
		writerDone:                make(chan struct{}),
		writeTimeout:              writeTimeout,
		writerPoolMode:            writerPoolMode,
		writerPoolWorkers:         writerPoolWorkers,
		writerPoolBatchSize:       writerPoolBatchSize,
		writerPoolOverflowWorkers: writerPoolOverflowWorkers,
		reportErrorWaitTimeout:    reportErrorWaitTimeout,
		config:                    cfg,
	}
	client.connState = clientstate.NewConnState(clientstate.ConnNoConn, Name, false)
	client.connState.SetStatus(clientstate.ConnConnected)
	client.connState.SetConn(Conn != nil)
	client.connState.SetHeartbeatTime(now)
	client.setIdentityFields(func(f *clientstate.IdentityFields) {
		f.ID = ID
		f.Type = Type
		f.Path = Path
		f.ConnectTime = now
	})
	client.localBudget.SetLimit(maxQueuedBytes)
	if Server != nil {
		client.hbClock = boundClock
		client.hbOrigin = origin
		client.monoProjection.Store(true)
		rel := now.Sub(origin).Nanoseconds()
		client.connState.SetConnectMonoRel(rel)
		client.connState.SetLastSeenMonoRel(rel)
	}
	if Server != nil {
		client.TimeOut = Server.TimeOut
	}
	if cfg != nil {
		client.SetSlowConsumerMaxDrops(cfg.SlowConsumerMaxDrops)
	}

	// 错误处理
	client.OnError = func(et EventError, err error) {
		args := []any{"event", et, "error", err}
		args = appendClientTraceLogArgs(args, &client)
		client.logger().Error("event error", args...)
	}

	// ping
	client.OnPing = func(message *[]byte) error {
		if message == nil {
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "message is nil", ErrInvalidMessage)
		}
		return client.Pong(string(*message))
	}

	// pong
	client.OnPong = func(_ *[]byte) error {
		return nil
	}

	// RES_CONNECT 消息回调（框架不执行会话恢复，使用方可自定义 payload/业务处理）
	client.OnReConnect = func(_ *[]byte) error {
		return nil
	}

	// 关闭事件（错误由调用方统一上报，避免与 notifyPeerClose 重复上报）
	client.OnClose = func(_ *[]byte) error {
		return client.Close()
	}

	// WebSocket 控制帧保活：真实 Ping/Pong 控制帧由 gorilla 内部消费，不会进入 handleMessage
	if Conn != nil {
		Conn.SetPingHandler(func(appData string) error {
			client.updateHartBeat()
			client.refreshReadDeadlineAfterControl(Conn)
			msg := []byte(appData)
			gid := client.currentReadGID()
			client.pingOwnerGID.Store(gid)
			client.pingReplied.Store(false)
			defer client.pingOwnerGID.Store(0)
			if client.OnPing != nil {
				cbErr, panicErr := client.runCallbackErrWithGID("Client.OnPing", gid, func() error {
					return client.OnPing(&msg)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					client.reportError(PING_ERROR, cbErr)
				}
			}
			if !client.pingReplied.Load() {
				if err := client.Pong(appData); err != nil {
					if !client.isClosedStatus(client.getStatus()) {
						client.reportError(PING_ERROR, err)
						return err
					}
				}
			}
			return nil
		})
		Conn.SetPongHandler(func(appData string) error {
			client.updateHartBeat()
			client.refreshReadDeadlineAfterControl(Conn)
			msg := []byte(appData)
			gid := client.currentReadGID()
			if client.OnPong != nil {
				cbErr, panicErr := client.runCallbackErrWithGID("Client.OnPong", gid, func() error {
					return client.OnPong(&msg)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					client.reportError(WS_READ_MESSAGE_ERROR, cbErr)
				}
			}
			return nil
		})
	}

	client.proto.Store(connProtocolForConfig(cfg))
	return &client
}

// logger 获取客户端日志器；统一走 Server.loggerOrDefault 以并发安全读取已配置日志器。
func (c *Client) logger() *slog.Logger {
	if c != nil && c.WSServer != nil {
		return c.WSServer.loggerOrDefault()
	}
	return slog.Default()
}

// runCallbackWithGID 使用已缓存的 goroutine ID 执行客户端无返回值用户回调。
func (c *Client) runCallbackWithGID(where string, gid uint64, fn func()) error {
	if c != nil && c.WSServer != nil {
		return c.WSServer.runServerCallbackWithGID(where, gid, fn)
	}
	return runUserCallback(c.logger(), where, fn)
}

// runCallbackErr 执行客户端返回 error 的用户回调并隔离 panic。
func (c *Client) runCallbackErr(where string, fn func() error) (error, error) {
	return c.runCallbackErrWithGID(where, currentGoroutineID(), fn)
}

// runCallbackErrWithGID 使用已缓存的 goroutine ID 执行客户端返回 error 的用户回调。
func (c *Client) runCallbackErrWithGID(where string, gid uint64, fn func() error) (error, error) {
	if c != nil && c.WSServer != nil {
		return c.WSServer.runServerCallbackErrWithGID(where, gid, fn)
	}
	return runUserCallbackErr(c.logger(), where, fn)
}

// currentReadGID 返回读协程缓存的 goroutine ID；控制帧处理在无读协程 scope 时回退实时解析。
func (c *Client) currentReadGID() uint64 {
	if scope := c.readScope.Load(); scope != nil {
		return scope.goroutineID()
	}
	return currentGoroutineID()
}

// effectiveConfig 返回客户端使用的配置快照（回退到 Server 配置以兼容手工构造客户端）。
func (c *Client) effectiveConfig() *WSConfig {
	if c == nil {
		return nil
	}
	if c.config != nil {
		return c.config
	}
	if c.WSServer != nil {
		return c.WSServer.configSnapshot()
	}
	return nil
}

// DroppedMessageCount 返回因队列满/字节预算超限而被丢弃的消息数量。
func (c *Client) DroppedMessageCount() uint64 {
	if c == nil {
		return 0
	}
	return c.droppedMessages.Load()
}

// ConsecutiveDroppedCount 返回连续丢弃消息的当前计数（成功入队后清零）。
func (c *Client) ConsecutiveDroppedCount() uint64 {
	if c == nil {
		return 0
	}
	return c.consecutiveDrops.Load()
}

// DroppedErrorCount 返回因回调重入而被抑制的错误上报数量。
func (c *Client) DroppedErrorCount() uint64 {
	if c == nil {
		return 0
	}
	return c.droppedErrors.Load()
}

// SetSlowConsumerMaxDrops 设置慢消费者连续丢弃消息阈值；达到阈值后触发异步关闭并上报
// QUEUE_FULL_ERROR。小于等于 0 表示禁用自动隔离。
func (c *Client) SetSlowConsumerMaxDrops(maxDrops int) {
	if c == nil {
		return
	}
	if maxDrops < 0 {
		maxDrops = 0
	}
	c.slowConsumerMaxDrops.Store(uint64(maxDrops))
}

// ClientStats 暴露客户端队列、丢弃、畸形帧与关闭进度等轻量运行指标。
type ClientStats struct {
	// Status 当前客户端状态。
	Status ClientStatus
	// Authenticated 客户端是否已认证。
	Authenticated bool
	// QueuedBytes 当前本地排队字节数。
	QueuedBytes int64
	// DroppedMessages 因慢消费或队列满丢弃的消息数。
	DroppedMessages uint64
	// ConsecutiveDrops 当前连续丢弃消息计数。
	ConsecutiveDrops uint64
	// DroppedErrors 被丢弃的错误事件数。
	DroppedErrors uint64
	// DropErrorReports 上报的丢弃错误事件数。
	DropErrorReports uint64
	// SuppressedDropReports 因限流被抑制的丢弃错误上报数。
	SuppressedDropReports uint64
	// ReportTimeouts 错误上报等待超时次数。
	ReportTimeouts uint64
	// ReportQueueDropped 错误上报队列满导致丢弃次数。
	ReportQueueDropped uint64
	// BudgetAnomalies 排队预算计数异常次数。
	BudgetAnomalies uint64
	// ForceSettledEntries 强制结算的队列条目数。
	ForceSettledEntries uint64
	// MalformedFrames 收到的畸形帧计数。
	MalformedFrames uint64
	// OnClosedRunning 是否正在执行 OnClosed 回调。
	OnClosedRunning bool
	// CloseDone 关闭流程是否已完成。
	CloseDone bool
}

// Stats 返回客户端运行指标快照；nil 安全。
func (c *Client) Stats() ClientStats {
	if c == nil {
		return ClientStats{Status: CLOSED}
	}
	stats := ClientStats{
		Status:                c.getStatus(),
		Authenticated:         c.isAuth(),
		QueuedBytes:           c.localBudget.Used(),
		DroppedMessages:       c.droppedMessages.Load(),
		ConsecutiveDrops:      c.consecutiveDrops.Load(),
		DroppedErrors:         c.droppedErrors.Load(),
		DropErrorReports:      c.dropReportCount.Load(),
		SuppressedDropReports: c.dropReportSuppressed.Load(),
		ReportTimeouts:        c.reportTimeouts.Load(),
		ReportQueueDropped:    c.reportQueueDropped.Load(),
		BudgetAnomalies:       c.localBudget.Anomalies(),
		ForceSettledEntries:   c.metrics.Snapshot().ForceSettledEntries,
		MalformedFrames:       c.malformedFrames.Load(),
		OnClosedRunning:       c.onClosedGID.Load() != 0,
	}
	if c.closeDone != nil {
		select {
		case <-c.closeDone:
			stats.CloseDone = true
		default:
		}
	}
	return stats
}

// isCriticalReportEvent 判断错误事件是否属于必须保留入队机会的关键关闭路径错误。
func isCriticalReportEvent(t EventError) bool {
	return t == CLOSE_ERROR
}

// getReportQueue 惰性初始化并返回错误上报队列（兼容零值/手工构造 Client）。
func (c *Client) getReportQueue() *clientstate.ReportQueue[EventError] {
	c.reportQOnce.Do(func() {
		c.reportQ = clientstate.NewReportQueue[EventError](defaultErrorReportQueueLimit, c.executeReportTask)
	})
	return c.reportQ
}

// executeReportTask 在队列锁外执行一次 OnError 回调，接入 GID 重入检测与 panic 隔离。
func (c *Client) executeReportTask(handler func(EventError, error), event EventError, err error) {
	gid := currentGoroutineID()
	c.enterReportCallback(gid)
	defer c.leaveReportCallback(gid)
	_ = c.runCallbackWithGID("Client.OnError", gid, func() {
		handler(event, err)
	})
}

// enterReportCallback 登记当前正在执行 OnError 的 goroutine（支持多 worker 并发集合）。
func (c *Client) enterReportCallback(gid uint64) {
	if c == nil || gid == 0 {
		return
	}
	c.reportCallbackGIDs.add(gid)
}

// leaveReportCallback 移除 OnError goroutine 登记；与 enter 成对调用。
func (c *Client) leaveReportCallback(gid uint64) {
	if c == nil || gid == 0 {
		return
	}
	c.reportCallbackGIDs.leave(gid)
}

// inReportCallback 判断指定 goroutine 是否正在执行 OnError。
func (c *Client) inReportCallback(gid uint64) bool {
	if c == nil || gid == 0 {
		return false
	}
	return c.reportCallbackGIDs.contains(gid)
}

// enqueueErrorTask 将错误上报任务加入有界队列；队列满时非关键错误直接丢弃，
// 关键错误可挤出一条非关键任务腾位，全部关键仍满则丢弃新任务。
// 被挤出的任务通过返回值返回，由调用方在锁外关闭 Done 并记录丢弃计数。
func (c *Client) enqueueErrorTask(handler func(EventError, error), t EventError, err error) (*clientstate.ReportTask[EventError], bool, *clientstate.ReportTask[EventError]) {
	return c.getReportQueue().Enqueue(handler, t, err, isCriticalReportEvent(t))
}

// reportError 安全地触发客户端错误事件；同 goroutine 重入会抑制并计数，
// 不同 goroutine 的并发错误通过单 worker 串行通知而不丢失（关键关闭错误优先保留）。
// 默认 sync 模式最多等待配置的错误上报等待超时（默认 500ms）；
// client_error_report_mode=async 时复用服务端有界异步错误队列（与
// stop_notify_mode=async 同一错误队列/关闭排空协调），server 不可用时回退客户端
// 有界队列不等待，上层路径不阻塞 OnError。
func (c *Client) reportError(t EventError, err error) {
	if c == nil || err == nil {
		return
	}
	handler := c.OnError
	if handler == nil {
		args := []any{"event", t, "error", err}
		safeLogError(c.logger(), "event error", appendClientTraceLogArgs(args, c)...)
		return
	}
	if gid := currentGoroutineID(); c.inReportCallback(gid) {
		c.droppedErrors.Add(1)
		args := []any{"event", t, "error", err}
		safeLogError(c.logger(), "event error suppressed (reentrant)", appendClientTraceLogArgs(args, c)...)
		return
	}
	asyncMode := c.errorReportAsyncEnabled()
	if server := c.WSServer; server != nil {
		cfg, asyncStop := c.asyncCloseConfig()
		if asyncStop || asyncMode {
			if !asyncStop {
				cfg = normalizeStopNotifyConfig(c.effectiveConfig())
			}
			if server.enqueueStopNotifyError(c, handler, t, err, cfg) {
				return
			}
			// 通知器已停止/不可用时不得阻塞：回退客户端有界队列不等待。
			c.reportErrorClientQueueNoWait(handler, t, err)
			return
		}
	}
	if asyncMode {
		c.reportErrorClientQueueNoWait(handler, t, err)
		return
	}
	c.reportErrorClientQueue(handler, t, err)
}

// reportErrorClientQueue 走客户端内原有有界错误上报队列（sync 默认行为不变）。
func (c *Client) reportErrorClientQueue(handler func(EventError, error), t EventError, err error) {
	c.reportErrorClientQueueWait(handler, t, err, true)
}

// reportErrorClientQueueNoWait 将错误投递到客户端有界上报队列，不等待回调完成。
func (c *Client) reportErrorClientQueueNoWait(handler func(EventError, error), t EventError, err error) {
	c.reportErrorClientQueueWait(handler, t, err, false)
}

// errorReportAsyncEnabled 返回客户端错误上报是否为 async 模式（默认 sync）。
func (c *Client) errorReportAsyncEnabled() bool {
	cfg := c.effectiveConfig()
	return cfg != nil && cfg.ClientErrorReportMode == "async"
}

// errorReportWaitTimeout 返回同步错误上报等待上限；未配置或手工构造客户端回退默认 500ms。
func (c *Client) errorReportWaitTimeout() time.Duration {
	if c != nil && c.reportErrorWaitTimeout > 0 {
		return c.reportErrorWaitTimeout
	}
	return clientErrorReportWaitTimeout
}

// reportErrorClientQueueWait 将错误投递到有界上报队列，并最多等待指定时间确认回调执行。
func (c *Client) reportErrorClientQueueWait(handler func(EventError, error), t EventError, err error, wait bool) {
	task, enqueued, evicted := c.enqueueErrorTask(handler, t, err)
	if evicted != nil {
		c.reportQueueDropped.Add(1)
		close(evicted.Done)
		c.logReportQueueDrop(evicted.Event)
	}
	if !enqueued {
		c.reportQueueDropped.Add(1)
		c.logReportQueueDrop(t)
		return
	}
	// 写协程触发的错误不等待回调完成，避免 OnError 内调用 Close 时与写排空互相等待。
	if !wait || c.isCurrentWriterGoroutine() {
		return
	}
	timer := time.NewTimer(c.errorReportWaitTimeout())
	defer timer.Stop()
	select {
	case <-task.Done:
	case <-timer.C:
		c.reportTimeouts.Add(1)
	}
}

// logReportQueueDrop 限频记录错误上报队列满丢弃日志，避免热路径日志风暴。
func (c *Client) logReportQueueDrop(t EventError) {
	if !rateLimitAllowWindow(&c.reportQueueDropLogAt, c.logTimeFn(), dropReportInterval) {
		return
	}
	args := []any{"event", t}
	safeLogError(c.logger(), "error report queue full, dropping error report", appendClientTraceLogArgs(args, c)...)
}

// stopErrorReporter 在关闭完成后停止错误上报 worker（先排空队列再退出；late 任务会重启一次性 worker）。
func (c *Client) stopErrorReporter() {
	if c == nil {
		return
	}
	c.getReportQueue().Stop()
}

// GetStatus 返回客户端当前状态。
func (c *Client) GetStatus() ClientStatus {
	return c.getStatus()
}

// IsAuthenticated 返回客户端是否已认证。
func (c *Client) IsAuthenticated() bool {
	return c.isAuth()
}

// authDeadlineExceeded 判断当前实例 clock 是否已到达/超过认证绝对截止时间。
func (c *Client) authDeadlineExceeded() bool {
	if c == nil {
		return false
	}
	now := c.clientHeartbeatNow()
	mono := c.monoProjectionEnabled()
	rel := int64(0)
	if mono {
		rel = c.monoRel(now)
	}
	return c.connState.AuthDeadlineExceeded(now, rel, mono)
}

// SetAuth 设置客户端认证状态。
// 认证为 true 时拒绝已关闭连接或已超过认证截止时间的状态提交，避免超时回调延迟写入。
// 状态迁移由 clientstate.ConnState owner 完成并递增 authEpoch；释放后由服务器 owner helper 重排索引候选。
func (c *Client) SetAuth(auth bool) {
	if c == nil || c.rwMutex == nil {
		return
	}
	now := c.clientHeartbeatNow()
	mono := c.monoProjectionEnabled()
	rel := int64(0)
	if mono {
		rel = c.monoRel(now)
	}
	if !c.getOrInitConnState().SetAuthAt(auth, now, rel, mono) {
		return
	}
	epoch := c.connState.AuthEpoch()
	if c.WSServer != nil {
		c.WSServer.rearmClientAfterAuthChange(c, epoch)
	}
}

// getStatus 获取客户端状态。
func (c *Client) getStatus() ClientStatus {
	if c == nil || c.rwMutex == nil {
		return CLOSED
	}
	c.rwMutex.RLock()
	status := clientStatusFromConn(c.connState.Status())
	c.rwMutex.RUnlock()
	return status
}

// isAuth 获取客户端是否已认证；认证状态由 ConnState 自身锁保护，无需再持 Client.rwMutex。
func (c *Client) isAuth() bool {
	if c == nil || c.rwMutex == nil {
		return false
	}
	return c.connState.IsAuth()
}

// getConn 获取连接与状态。
func (c *Client) getConn() (*websocket.Conn, ClientStatus) {
	if c == nil || c.rwMutex == nil {
		return nil, CLOSED
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()
	return c.conn, clientStatusFromConn(c.connState.Status())
}

// getConnStatusAuth 在单次 rwMutex 读锁内快照连接、状态与认证标志，供读热路径复用。
func (c *Client) getConnStatusAuth() (*websocket.Conn, ClientStatus, bool) {
	if c == nil || c.rwMutex == nil {
		return nil, CLOSED, false
	}
	c.rwMutex.RLock()
	conn := c.conn
	status := clientStatusFromConn(c.connState.Status())
	auth := c.connState.IsAuth()
	c.rwMutex.RUnlock()
	return conn, status, auth
}

// isClosedStatus 是否为关闭中或已关闭。
func (c *Client) isClosedStatus(status ClientStatus) bool {
	return status == CLOSEING || status == CLOSED
}

// isClosingOrClosed 是否处于关闭中/已关闭或已触发异步关闭（广播静默跳过统一判定）。
func (c *Client) isClosingOrClosed() bool {
	if c == nil {
		return false
	}
	if c.asyncCloseStarted.Load() {
		return true
	}
	return c.isClosedStatus(c.getStatus())
}

// SetTimeOut 设置超时时间。
func (c *Client) SetTimeOut(t time.Duration) {
	if c == nil || c.rwMutex == nil {
		return
	}
	c.rwMutex.Lock()
	c.TimeOut = t
	c.rwMutex.Unlock()
}

// controlWriteDeadline 计算控制帧写截止时间，关闭排空期间受 drainDeadline 约束。
func (c *Client) controlWriteDeadline() time.Time {
	deadline := time.Now().Add(c.getWriteTimeout())
	if nano := c.drainDeadline.Load(); nano > 0 {
		drain := time.Unix(0, nano)
		if drain.Before(deadline) {
			deadline = drain
		}
	}
	return deadline
}

// Ping Ping客户端-查看是否在线。
func (c *Client) Ping(appData string) error {
	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return ErrClientClosed
	}
	return conn.WriteControl(websocket.PingMessage, []byte(appData), c.controlWriteDeadline())
}

// Pong 对客户端的ping命令进行返回。
func (c *Client) Pong(appData string) error {
	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return ErrClientClosed
	}
	err := conn.WriteControl(websocket.PongMessage, []byte(appData), c.controlWriteDeadline())
	if err == nil {
		if owner := c.pingOwnerGID.Load(); owner != 0 && owner == currentGoroutineID() {
			c.pingReplied.Store(true)
		}
	}
	return err
}

// getWriteTimeout 获取写操作超时。
func (c *Client) getWriteTimeout() time.Duration {
	if c == nil || c.rwMutex == nil {
		return time.Second
	}
	c.rwMutex.RLock()
	writeTimeout := c.writeTimeout
	timeout := c.TimeOut
	c.rwMutex.RUnlock()
	return effectiveWriteTimeout(writeTimeout, timeout)
}

// effectiveWriteTimeout 按既有优先级解析生效写超时：writeTimeout > TimeOut > 1s。
func effectiveWriteTimeout(writeTimeout, timeout time.Duration) time.Duration {
	if writeTimeout > 0 {
		return writeTimeout
	}
	if timeout > 0 {
		return timeout
	}
	return time.Second
}

// getConnForWriteAndTimeout 在单次 rwMutex 读锁内同时快照连接、关闭判定与生效写超时，
// 供未缓存目标的写路径使用；与 getConn/getWriteTimeout 语义一致。
func (c *Client) getConnForWriteAndTimeout() (*websocket.Conn, bool, time.Duration) {
	if c == nil || c.rwMutex == nil {
		return nil, true, time.Second
	}
	c.rwMutex.RLock()
	conn := c.conn
	closed := c.connState.Status() == clientstate.ConnClosed
	writeTimeout := c.writeTimeout
	timeout := c.TimeOut
	c.rwMutex.RUnlock()
	return conn, closed, effectiveWriteTimeout(writeTimeout, timeout)
}

// writerWriteTarget 是 writeLoop 启动时快照的连接与生效写超时（writeTimeout 固定时不可变）；
// 关闭状态仍逐消息通过 ConnState 实时检查，缓存不改变关闭/强关/排空语义。
type writerWriteTarget struct {
	conn    *websocket.Conn
	timeout time.Duration
	cached  bool
}

// snapshotWriterWriteTarget 在 writeLoop 启动时获取一次写目标；连接为空或依赖可变的
// TimeOut 时退回逐消息快照，保持既有动态超时语义。
func (c *Client) snapshotWriterWriteTarget() writerWriteTarget {
	if c == nil || c.rwMutex == nil {
		return writerWriteTarget{}
	}
	c.rwMutex.RLock()
	conn := c.conn
	writeTimeout := c.writeTimeout
	c.rwMutex.RUnlock()
	if conn == nil || writeTimeout <= 0 {
		return writerWriteTarget{}
	}
	return writerWriteTarget{conn: conn, timeout: writeTimeout, cached: true}
}

// GetSpaces 返回客户端当前所属空间表的独立只读快照 Map（与内部反向投影无别名）；nil 安全。
// v2 起不再返回 live 指针：修改返回 Map 不会影响成员关系；成员关系请通过
// JoinSpace/ExitSpace/DeleteClient 维护。
func (c *Client) GetSpaces() *Map[string, *Space] {
	if c == nil {
		return nil
	}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		refs := c.spaceRefs
		if refs == nil {
			c.rwMutex.RUnlock()
			return nil
		}
		out := NewMap[string, *Space]()
		refs.Range(func(name string, sp *Space) bool {
			out.Set(name, sp)
			return true
		})
		c.rwMutex.RUnlock()
		return out
	}
	if c.spaceRefs == nil {
		return nil
	}
	out := NewMap[string, *Space]()
	c.spaceRefs.Range(func(name string, sp *Space) bool {
		out.Set(name, sp)
		return true
	})
	return out
}

// SetSpaces 已收紧为空操作兼容 shim：客户端空间关系由 spacemanager.Manager 单一数据源持有，
// 不再允许通过替换 Map 指针绕过成员不变量。
//
// Deprecated: 请使用 JoinSpace/ExitSpace 维护客户端空间关系。
func (c *Client) SetSpaces(spaces *Map[string, *Space]) {
	_ = spaces
}

// GetSpace 获取客户端加入的空间。
func (c *Client) GetSpace(spaceName string) *Space {
	if c == nil {
		return nil
	}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		var space *Space
		if c.spaceRefs != nil {
			space, _ = c.spaceRefs.Get(spaceName)
		}
		c.rwMutex.RUnlock()
		return space
	}
	if c.spaceRefs == nil {
		return nil
	}
	space, _ := c.spaceRefs.Get(spaceName)
	return space
}

// JoinSpace 加入空间。
// 成员关系由 Space.Join 在 Client.rwMutex -> Space.spaceMutex -> adapter.mu -> Manager 锁域内
// 原子写入权威 spacemanager.Manager 并同步反向指针投影，失败时不产生单边状态。
func (c *Client) JoinSpace(space *Space) error {
	if c == nil || c.rwMutex == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	if space == nil || space.currentName() == "" {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "invalid space", ErrSpaceNotFound)
	}
	c.rwMutex.RLock()
	closed := c.isClosedStatus(clientStatusFromConn(c.connState.Status())) || c.spaceRefs == nil
	c.rwMutex.RUnlock()
	if closed {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is closed", ErrClientClosed)
	}

	return space.Join(c)
}

// LockExitSpace 在调用方已持有 Client.rwMutex 时退出空间（内部不重复加锁，避免自死锁）。
// 未持锁调用请使用 ExitSpace。
func (c *Client) LockExitSpace(spaceName string) error {
	if c == nil || c.rwMutex == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	return c.exitSpaceLocked(spaceName)
}

// ExitSpace 退出空间（内部获取 Client.rwMutex 后调用 exitSpaceLocked）。
func (c *Client) ExitSpace(spaceName string) error {
	if c == nil || c.rwMutex == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	space, err := c.exitSpaceWithLock(spaceName)
	if err == nil && space != nil {
		space.validateShadow()
	}
	return err
}

// exitSpaceWithLock 持锁退出空间并返回被退出空间指针，供锁外影子比对；保留 panic 时解锁语义。
func (c *Client) exitSpaceWithLock(spaceName string) (*Space, error) {
	if c == nil || c.rwMutex == nil {
		return nil, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	c.rwMutex.Lock()
	defer c.rwMutex.Unlock()
	var space *Space
	if c.spaceRefs != nil {
		space, _ = c.spaceRefs.Get(spaceName)
	}
	return space, c.exitSpaceLocked(spaceName)
}

// exitSpaceLocked 持有客户端锁时退出空间。
// 只移除当前空间成员关系；不会改动父空间或其他独立空间的成员资格。
// 锁顺序：调用方已持有 Client.rwMutex，内部获取 Space.spaceMutex。
func (c *Client) exitSpaceLocked(spaceName string) error {
	if c.spaceRefs == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_EXIT, "space name is nil", ErrSpaceNotFound)
	}
	space, isHave := c.spaceRefs.Get(spaceName)
	if !isHave || space == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_EXIT, "space name is nil", ErrSpaceNotFound)
	}
	c.logger().Info("客户端退出空间", "client_id", c.ID)
	space.removeClientLocked(c, spaceName)
	return nil
}

// reserveQueuedBytes 预留本地发送队列字节配额。
func (c *Client) reserveQueuedBytes(size int64) bool {
	if c == nil {
		return true
	}
	return c.localBudget.Reserve(size)
}

// releaseLocalQueuedBytes 归还本地发送队列字节配额；下界不足时记录异常且不修改计数。
func (c *Client) releaseLocalQueuedBytes(size int64) {
	if c == nil {
		return
	}
	c.localBudget.Release(size)
}

// releaseQueuedBytes 归还本地与全局发送队列字节配额（兼容旧调用；生产条目走 releaseMessageBudget）。
func (c *Client) releaseQueuedBytes(size int64) {
	if c == nil || size <= 0 {
		return
	}
	c.releaseLocalQueuedBytes(size)
	if c.WSServer != nil {
		c.WSServer.releaseGlobalQueuedBytes(size)
	}
}

// abortMessageLease 立即中止并释放未被 writer 接管的 opt-in 所有权租约（nil 安全）。
// 若租约处于 in-flight（writer 仍持有 payload），ForceAbort 仅记录中止请求且 Release 被拒绝，
// 由 writer 退出时 WriteDone + Release 延迟归还，确保不会在 writer 已完成前复用 payload。
func abortMessageLease(lease *clientstate.PayloadLease) {
	if lease == nil {
		return
	}
	lease.ForceAbort()
	lease.Release()
}

// releaseMessageBudget 按入队时记录的预留归属释放单条消息预算，不读取释放时当前配置或 c.WSServer。
// 共享帧条目先释放本地预留、后释放帧引用（禁止再按 globalCharged 二次释放全局预算）。
func (c *Client) releaseMessageBudget(msg outboundMessage) {
	if c == nil || !msg.budgeted {
		return
	}
	if msg.localBytes > 0 {
		c.releaseLocalQueuedBytes(msg.localBytes)
	}
	if msg.frame != nil {
		msg.frame.releaseEntry(msg.frameClaim)
	} else if msg.globalCharged && msg.globalBytes > 0 && msg.globalServer != nil {
		msg.globalServer.releaseGlobalChargedBytes(msg.globalBytes)
	}
	faultpoint.Trigger(faultpoint.PointBudgetRelease)
}

// claimInFlight 登记当前 writer 正在写出的单槽在途帧预算所有权。
// 已 finalized 或槽位 busy（异常）时不覆盖槽位，直接按条目释放本次消息预算一次并返回 false，
// 调用方必须停止写出；成功返回 true 后由 finishInFlight 与 Close settle 二选一释放。
func (c *Client) claimInFlight(msg outboundMessage) bool {
	if c == nil {
		return false
	}
	c.inFlightMu.Lock()
	if c.inFlightFinalized || c.inFlightBusy {
		busy := c.inFlightBusy
		c.inFlightMu.Unlock()
		if busy {
			c.localBudget.RecordAnomaly()
		}
		c.discardQueuedMessage(msg)
		return false
	}
	if !msg.budgeted {
		c.inFlightMu.Unlock()
		return true
	}
	c.inFlight = msg
	c.inFlightBusy = true
	c.inFlightMu.Unlock()
	return true
}

// finishAndClaimInFlight 在单次 inFlightMu 临界区内完成上一在途条目的释放与新条目的认领，
// 供默认写循环在连续批量出队时减少每消息加锁次数；预算释放/租约中止均在锁外执行，
// 语义与先 finishInFlight 再 claimInFlight 一致（已 finalized 时拒绝新条目并释放其记录）。
func (c *Client) finishAndClaimInFlight(next outboundMessage) bool {
	if c == nil {
		return false
	}
	var (
		releaseMsg outboundMessage
		release    bool
	)
	c.inFlightMu.Lock()
	if c.inFlightFinalized {
		c.inFlightMu.Unlock()
		c.discardQueuedMessage(next)
		return false
	}
	if c.inFlightBusy {
		releaseMsg = c.inFlight
		release = true
		c.inFlight = outboundMessage{}
		c.inFlightBusy = false
	}
	if !next.budgeted {
		c.inFlightMu.Unlock()
		if release {
			c.releaseMessageBudget(releaseMsg)
		}
		return true
	}
	c.inFlight = next
	c.inFlightBusy = true
	c.inFlightMu.Unlock()
	if release {
		c.releaseMessageBudget(releaseMsg)
	}
	return true
}

// finishInFlight writer 路径释放当前在途帧预算一次；若已被强关/panic 结算则为幂等 no-op。
func (c *Client) finishInFlight() {
	if c == nil {
		return
	}
	c.inFlightMu.Lock()
	if !c.inFlightBusy {
		c.inFlightMu.Unlock()
		return
	}
	msg := c.inFlight
	c.inFlight = outboundMessage{}
	c.inFlightBusy = false
	c.inFlightMu.Unlock()
	c.releaseMessageBudget(msg)
}

// settleInFlightBudget 在强关/panic/Close 清理路径结算在途帧预算一次并置 finalized；
// 不清零/池化仍被 writer 使用的 payload。
func (c *Client) settleInFlightBudget() bool {
	if c == nil {
		return false
	}
	c.inFlightMu.Lock()
	c.inFlightFinalized = true
	if !c.inFlightBusy {
		c.inFlightMu.Unlock()
		return false
	}
	msg := c.inFlight
	c.inFlight = outboundMessage{}
	c.inFlightBusy = false
	c.inFlightMu.Unlock()
	c.releaseMessageBudget(msg)
	c.metrics.RecordForceSettledEntry()
	if msg.frame != nil {
		if msg.frame.owner != nil {
			msg.frame.owner.metrics.RecordForceSettledEntry()
		}
	} else if msg.globalCharged && msg.globalBytes > 0 && msg.globalServer != nil {
		msg.globalServer.metrics.RecordForceSettledEntry()
	}
	return true
}

// recordDroppedWithError 记录慢消费者丢弃消息计数并按限频/合并上报 QUEUE_FULL_ERROR；
// 连续丢弃达到或超过阈值时通过 CAS 只触发一次异步关闭隔离慢消费者。
func (c *Client) recordDroppedWithError(err error) {
	if c == nil {
		return
	}
	c.droppedMessages.Add(1)
	consecutive := c.consecutiveDrops.Add(1)
	if limit := c.slowConsumerMaxDrops.Load(); limit > 0 && consecutive >= limit {
		if c.slowConsumerTripped.CompareAndSwap(false, true) {
			c.triggerAsyncClose()
			if err == nil {
				err = ErrSendQueueFull
			}
			c.reportDropError(fmt.Errorf("slow consumer dropped %d consecutive messages: %w", consecutive, err), true)
			return
		}
	}
	if err != nil {
		if errors.Is(err, ErrSendQueueFull) || errors.Is(err, ErrQueuedBytesExceeded) {
			faultpoint.Trigger(faultpoint.PointQueueFull)
		}
		c.reportQueueDropError(err)
	}
}

// resetDropState 在成功入队后清零连续丢弃计数并允许下一轮慢消费者阈值检测。
// 先读后写：稳态下两字段均为零/未触发，避免每次入队都执行两条锁定原子写。
func (c *Client) resetDropState() {
	if c.consecutiveDrops.Load() != 0 {
		c.consecutiveDrops.Store(0)
	}
	if c.slowConsumerTripped.Load() {
		c.slowConsumerTripped.Store(false)
	}
}

// reportQueueDropError 上报队列满/超预算错误；按连接限频合并，不逐条启动 goroutine 或打印日志。
func (c *Client) reportQueueDropError(err error) {
	c.reportDropError(err, false)
}

// reportDropError 实现丢弃错误上报的限频与聚合：首次/阈值立即上报，时间窗内的后续丢弃
// 只累加抑制计数，下一个窗口合并为一条包含抑制数量的错误上报。
func (c *Client) reportDropError(err error, force bool) {
	if c == nil || err == nil {
		return
	}
	if force {
		// 强制上报（阈值/终态）不受窗口抑制，但仍刷新时间戳避免后续窗口误判。
		rateLimitAllowWindow(&c.dropReportLast, c.logTimeFn(), 0)
	} else if !rateLimitAllowWindow(&c.dropReportLast, c.logTimeFn(), dropReportInterval) {
		c.dropReportSuppressed.Add(1)
		return
	}
	suppressed := c.dropReportSuppressed.Swap(0)
	c.dropReportCount.Add(1)
	if suppressed > 0 {
		err = fmt.Errorf("%w (suppressed %d drop reports)", err, suppressed)
	}
	c.reportError(QUEUE_FULL_ERROR, err)
}

// enqueue 将待发送数据放入连接发送队列。
func (c *Client) enqueue(messageType int, data []byte, copyData bool) error {
	return c.enqueueWithGuard(messageType, data, copyData, nil, 0)
}

// writeRawSync 在锁外执行同步原始写入与错误上报；调用方不得持有 Client/Space 锁。
func (c *Client) writeRawSync(conn *websocket.Conn, messageType int, data []byte) error {
	err := c.writeRaw(conn, messageType, data, time.Time{})
	if err != nil {
		c.reportWriteFailure(err)
		return err
	}
	c.resetDropState()
	return nil
}

// enqueueQueuedLocked 在已持有 Client.rwMutex.RLock 的锁域内预留队列预算并非阻塞入队；
// 不执行任何会再次获取客户端锁、网络写入或用户回调的操作。
// 返回错误时调用方必须先释放锁；release 为 true 时必须先按 releaseMsg 归还预算，
// 再调用 recordDroppedWithError。返回结构值避免取址导致 outboundMessage 逃逸到堆。
func (c *Client) enqueueQueuedLocked(messageType int, data []byte, lease *clientstate.PayloadLease) (releaseMsg outboundMessage, release bool, err error) {
	size := int64(len(data))
	if !c.reserveQueuedBytes(size) {
		return outboundMessage{}, false, ErrQueuedBytesExceeded
	}
	globalCharged := false
	var globalServer *Server
	if size > 0 {
		if owner := c.WSServer; owner != nil {
			charged, ok := owner.reserveGlobalQueuedBytesCharged(size)
			if !ok {
				c.releaseLocalQueuedBytes(size)
				return outboundMessage{}, false, ErrQueuedBytesExceeded
			}
			if charged {
				globalCharged = true
				globalServer = owner
			}
		}
	}
	globalBytes := int64(0)
	if globalCharged {
		globalBytes = size
	}
	c.ensureWriterStarted()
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
	if c.poolWriterUnavailable() {
		return msg, true, ErrClientClosed
	}
	if c.tryEnqueueSend(msg) {
		c.resetDropState()
		c.notePoolEnqueue()
		return outboundMessage{}, false, nil
	}
	return msg, true, ErrSendQueueFull
}

// logTimeFn 返回限频日志时间注入函数（nil 表示由限频 helper 回退真实时间）。
func (c *Client) logTimeFn() func() time.Time {
	return c.clientHooks.logNow
}

// tryEnqueueSend 通过发送队列单一 owner 非阻塞入队；仅测试故障注入 hook 非 nil 时替代队列调用。
func (c *Client) tryEnqueueSend(msg outboundMessage) bool {
	if hook := c.clientHooks.sendEnqueueHook; hook != nil {
		return hook(msg)
	}
	return c.sendCh.TryEnqueue(msg)
}

// enqueueWithGuard 在客户端状态锁内先复核空间成员关系（guardSpace 非 nil 时）再入队；
// 锁序保持 Client.rwMutex -> SpaceMutex -> Map，成员已退出/重加入/空间删除返回 errSpaceMemberNotCurrent。
// 持有空间读锁期间只做非阻塞入队；同步写分支在释放全部锁后执行网络写入。
func (c *Client) enqueueWithGuard(messageType int, data []byte, copyData bool, guardSpace *Space, guardToken uint64) error {
	if c == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	if c.rwMutex == nil {
		return ErrClientClosed
	}

	// 在锁外完成 payload 拷贝，避免长 payload 阻塞客户端状态锁。
	if copyData && len(data) > 0 {
		data = append([]byte(nil), data...)
	}
	faultpoint.Trigger(faultpoint.PointEnqueueBefore)
	c.rwMutex.RLock()
	var spaceMu *sync.RWMutex
	if guardSpace != nil {
		spaceMu = guardSpace.spaceLock()
		spaceMu.RLock()
		if !guardSpace.isCurrentMemberSpaceLocked(c, guardToken) {
			spaceMu.RUnlock()
			c.rwMutex.RUnlock()
			return errSpaceMemberNotCurrent
		}
	}
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) || c.conn == nil || c.asyncCloseStarted.Load() {
		if spaceMu != nil {
			spaceMu.RUnlock()
		}
		c.rwMutex.RUnlock()
		return ErrClientClosed
	}
	conn := c.conn
	if !c.sendCh.Enabled() {
		if spaceMu != nil {
			spaceMu.RUnlock()
		}
		c.rwMutex.RUnlock()
		return c.writeRawSync(conn, messageType, data)
	}
	releaseMsg, release, err := c.enqueueQueuedLocked(messageType, data, nil)
	if spaceMu != nil {
		spaceMu.RUnlock()
	}
	c.rwMutex.RUnlock()
	if err == nil || release {
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
	}
	if err != nil {
		if release {
			c.releaseMessageBudget(releaseMsg)
		}
		c.recordDroppedWithError(err)
		return err
	}
	faultpoint.Trigger(faultpoint.PointEnqueueAfter)
	return nil
}

// sendPreparedForSpaceFinal 在单次最终锁域（Client.rwMutex -> SpaceMutex -> Map）内完成
// 成员关系精确复核（deleted/指针/token）、关闭状态检查、requireAuth 当前 IsAuth 校验与入队。
// unicast=false 为广播路径：关闭/异步关闭/成员失效返回 errSpaceMemberNotCurrent 供静默跳过。
// unicast=true 为单播路径：按既有错误契约返回 deleted/not-found/close/not-connected/auth 等错误。
// space 非 nil 时入队期间持有 SpaceMutex 读锁，确保空间删除/成员关系变化不穿插；
// 同步写分支先释放全部锁再写网络；慢消费者上报与错误回调均在锁外执行。
func (c *Client) sendPreparedForSpaceFinal(space *Space, token uint64, messageType int, data []byte, copyData, requireAuth, unicast bool) error {
	return c.sendPreparedForSpaceFinalWithLease(space, token, messageType, data, copyData, requireAuth, unicast, nil)
}

// sendPreparedForSpaceFinalWithLease 在持有 payload 租约时执行空间发送最终入队与预算/租约释放。
func (c *Client) sendPreparedForSpaceFinalWithLease(space *Space, token uint64, messageType int, data []byte, copyData, requireAuth, unicast bool, lease *clientstate.PayloadLease) error {
	leaseHandedOff := false
	if lease != nil {
		copyData = false
		defer func() {
			if !leaseHandedOff {
				abortMessageLease(lease)
			}
		}()
	}
	if copyData && len(data) > 0 {
		data = append([]byte(nil), data...)
	}
	if c == nil {
		if unicast {
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil ", ErrClientNotFound)
		}
		return errSpaceMemberNotCurrent
	}
	if c.rwMutex == nil {
		if !unicast {
			return errSpaceMemberNotCurrent
		}
		if space != nil {
			mu := space.spaceLock()
			mu.RLock()
			deleted := space.deleted
			current := space.isCurrentMemberSpaceLocked(c, token)
			mu.RUnlock()
			if deleted {
				return spaceDeletedSendError()
			}
			if !current {
				return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
			}
		}
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
	}
	if !unicast && c.asyncCloseStarted.Load() {
		return errSpaceMemberNotCurrent
	}
	faultpoint.Trigger(faultpoint.PointEnqueueBefore)
	c.rwMutex.RLock()
	status := clientStatusFromConn(c.connState.Status())
	if !unicast && (c.isClosedStatus(status) || c.asyncCloseStarted.Load()) {
		c.rwMutex.RUnlock()
		return errSpaceMemberNotCurrent
	}
	auth := false
	if requireAuth {
		auth = c.connState.IsAuth()
	}
	var spaceMu *sync.RWMutex
	deleted := false
	current := true
	if space != nil {
		spaceMu = space.spaceLock()
		spaceMu.RLock()
		deleted = space.deleted
		current = space.isCurrentMemberSpaceLocked(c, token)
	}
	unlock := func() {
		if spaceMu != nil {
			spaceMu.RUnlock()
		}
		c.rwMutex.RUnlock()
	}
	if unicast {
		if deleted {
			unlock()
			return spaceDeletedSendError()
		}
		if space != nil && !current {
			unlock()
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
		}
		switch status {
		case CONNECTED:
		case CLOSED, CLOSEING:
			unlock()
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
		default:
			unlock()
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not connected", ErrClientNotConnected)
		}
		if requireAuth && !auth {
			unlock()
			return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated)
		}
		if c.conn == nil || c.asyncCloseStarted.Load() {
			unlock()
			return ErrClientClosed
		}
	} else {
		if deleted || !current {
			unlock()
			return errSpaceMemberNotCurrent
		}
		if requireAuth && !auth {
			unlock()
			return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated)
		}
		if c.conn == nil || c.asyncCloseStarted.Load() {
			unlock()
			return ErrClientClosed
		}
	}
	conn := c.conn
	if !c.sendCh.Enabled() {
		unlock()
		leaseHandedOff = true
		return c.writeRawSyncOwned(conn, messageType, data, lease)
	}
	if lease != nil {
		lease.Enqueue()
	}
	releaseMsg, release, err := c.enqueueQueuedLocked(messageType, data, lease)
	if err == nil && lease != nil {
		// 入队成功即刻移交所有权，后续故障注入/触发 panic 不得再中止已入队租约。
		leaseHandedOff = true
	}
	unlock()
	if err == nil || release {
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
	}
	if err != nil {
		if release {
			c.releaseMessageBudget(releaseMsg)
		}
		c.recordDroppedWithError(err)
		return err
	}
	faultpoint.Trigger(faultpoint.PointEnqueueAfter)
	return nil
}

// sendPreparedForSpaceCombined 为广播组合校验路径保留兼容包装；checkRequireAuth 参数已废弃，
// 最终锁域始终按当前 IsAuth 复核 requireAuth。
func (c *Client) sendPreparedForSpaceCombined(space *Space, token uint64, messageType int, data []byte, requireAuth, _ bool) error {
	return c.sendPreparedForSpaceFinal(space, token, messageType, data, false, requireAuth, false)
}

// sendPreparedForSpaceUnicast 为单播路径在最终锁域内执行精确复核与入队。
func (c *Client) sendPreparedForSpaceUnicast(space *Space, token uint64, messageType int, data []byte, copyData, requireAuth bool) error {
	return c.sendPreparedForSpaceFinal(space, token, messageType, data, copyData, requireAuth, true)
}

// sendPreparedForSpaceUnicastOwned 为单播所有权移交路径在最终锁域内执行复核并入队/同步写出；
// copyData 固定为 false（调用方已移交 payload 所有权，禁止额外拷贝）。
func (c *Client) sendPreparedForSpaceUnicastOwned(space *Space, token uint64, messageType int, data []byte, requireAuth bool, lease *clientstate.PayloadLease) error {
	return c.sendPreparedForSpaceFinalWithLease(space, token, messageType, data, false, requireAuth, true, lease)
}

// sendPreparedForSpaceFrame 是 opt-in 共享帧物理单次计费广播的最终锁域入队路径。
// 本地预算仍按条目 len(data) 预留；全局预算由共享 frameBudget 状态机惰性预留一次。
// 看到 reserving 的条目释放最终锁域后在 ready channel 上锁外等待（保留本地预留，取消/超时回滚），
// 唤醒后重新进入最终锁域复核成员/token/deleted/权限/本地预算，再按 reserved/failed 处理。
func (c *Client) sendPreparedForSpaceFrame(space *Space, token uint64, messageType int, data []byte, requireAuth bool, frame *frameBudget) error {
	return c.sendPreparedForSpaceFrameWithLease(space, token, messageType, data, requireAuth, frame, nil)
}

// sendPreparedForSpaceFrameWithLease 在持有共享帧预算与 payload 租约时执行空间帧分发入队。
func (c *Client) sendPreparedForSpaceFrameWithLease(space *Space, token uint64, messageType int, data []byte, requireAuth bool, frame *frameBudget, lease *clientstate.PayloadLease) error {
	leaseHandedOff := false
	if lease != nil {
		defer func() {
			if !leaseHandedOff {
				abortMessageLease(lease)
			}
		}()
	}
	if c == nil || c.rwMutex == nil {
		return errSpaceMemberNotCurrent
	}
	faultpoint.Trigger(faultpoint.PointEnqueueBefore)
	size := int64(len(data))
	localReserved := false
	for {
		if c.asyncCloseStarted.Load() {
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			return errSpaceMemberNotCurrent
		}
		c.rwMutex.RLock()
		if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) || c.asyncCloseStarted.Load() {
			c.rwMutex.RUnlock()
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			return errSpaceMemberNotCurrent
		}
		auth := false
		if requireAuth {
			auth = c.connState.IsAuth()
		}
		var spaceMu *sync.RWMutex
		deleted := false
		current := true
		if space != nil {
			spaceMu = space.spaceLock()
			spaceMu.RLock()
			deleted = space.deleted
			current = space.isCurrentMemberSpaceLocked(c, token)
		}
		unlock := func() {
			if spaceMu != nil {
				spaceMu.RUnlock()
			}
			c.rwMutex.RUnlock()
		}
		if deleted || !current {
			unlock()
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			return errSpaceMemberNotCurrent
		}
		if requireAuth && !auth {
			unlock()
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated)
		}
		if c.conn == nil || c.asyncCloseStarted.Load() {
			unlock()
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			return ErrClientClosed
		}
		conn := c.conn
		if !c.sendCh.Enabled() {
			unlock()
			if localReserved {
				c.releaseLocalQueuedBytes(size)
			}
			leaseHandedOff = true
			return c.writeRawSyncOwned(conn, messageType, data, lease)
		}
		if !localReserved {
			if !c.reserveQueuedBytes(size) {
				unlock()
				c.recordDroppedWithError(ErrQueuedBytesExceeded)
				return ErrQueuedBytesExceeded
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
				unlock()
				localReserved = false
				c.releaseLocalQueuedBytes(size)
				c.recordDroppedWithError(err)
				return err
			}
			state = frameBudgetReserved
		}
		switch state {
		case frameBudgetReserved:
			claim, ok := frame.acquireClaim()
			if !ok {
				unlock()
				localReserved = false
				c.releaseLocalQueuedBytes(size)
				c.recordDroppedWithError(errFrameBudgetClaimExhausted)
				return errFrameBudgetClaimExhausted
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
			if lease != nil {
				lease.Enqueue()
			}
			c.sendOnce.Do(func() {
				if c.writerPoolMode {
					c.startPoolWriter()
					c.writerStarted.Store(true)
					return
				}
				c.writerStarted.Store(true)
				go c.writeLoop()
			})
			if c.poolWriterUnavailable() {
				unlock()
				localReserved = false
				faultpoint.Trigger(faultpoint.PointBudgetReserve)
				c.releaseMessageBudget(msg)
				c.recordDroppedWithError(ErrClientClosed)
				return ErrClientClosed
			}
			if c.tryEnqueueSend(msg) {
				leaseHandedOff = true
				unlock()
				localReserved = false
				c.resetDropState()
				c.notePoolEnqueue()
				faultpoint.Trigger(faultpoint.PointBudgetReserve)
				faultpoint.Trigger(faultpoint.PointEnqueueAfter)
				return nil
			}
			unlock()
			localReserved = false
			faultpoint.Trigger(faultpoint.PointBudgetReserve)
			c.releaseMessageBudget(msg)
			c.recordDroppedWithError(ErrSendQueueFull)
			return ErrSendQueueFull
		case frameBudgetReserving:
			unlock()
			if err := frame.waitReady(nil, frameBudgetWaitTimeout); err != nil {
				localReserved = false
				c.releaseLocalQueuedBytes(size)
				c.recordDroppedWithError(err)
				return err
			}
			// 唤醒后重新进入最终锁域复核成员/token/deleted/权限与本地预算（本地预留仍持有）。
			continue
		case frameBudgetFailed:
			err := frame.waitResultError()
			unlock()
			localReserved = false
			c.releaseLocalQueuedBytes(size)
			c.recordDroppedWithError(err)
			return err
		default:
			unlock()
			localReserved = false
			c.releaseLocalQueuedBytes(size)
			c.recordDroppedWithError(errFrameBudgetClaimExhausted)
			return errFrameBudgetClaimExhausted
		}
	}
}

// sendPreparedBinaryForSpaceCombined 组合校验路径发送共享二进制帧。
func (c *Client) sendPreparedBinaryForSpaceCombined(space *Space, token uint64, data []byte, requireAuth, checkRequireAuth bool) error {
	return c.sendPreparedForSpaceCombined(space, token, websocket.BinaryMessage, data, requireAuth, checkRequireAuth)
}

// sendPreparedTextForSpaceCombined 组合校验路径发送共享文本帧。
func (c *Client) sendPreparedTextForSpaceCombined(space *Space, token uint64, data []byte, requireAuth, checkRequireAuth bool) error {
	return c.sendPreparedForSpaceCombined(space, token, websocket.TextMessage, data, requireAuth, checkRequireAuth)
}

// triggerAsyncClose 触发幂等异步关闭，返回是否由本次调用成功启动关闭流程。
func (c *Client) triggerAsyncClose() bool {
	if c == nil || c.rwMutex == nil {
		return false
	}
	if c.isClosedStatus(c.getStatus()) {
		return false
	}
	if !c.asyncCloseStarted.CompareAndSwap(false, true) {
		return false
	}
	go func() {
		_ = c.Close()
	}()
	return true
}

// writeLoop 独立写协程，按顺序消费发送队列。
func (c *Client) writeLoop() {
	scope := &callbackScope{}
	c.writerGoroutine.Store(scope.goroutineID())
	defer func() {
		// 退出/panic 路径统一归还当前在途预算（幂等；无在途条目时为 no-op）。
		c.finishInFlight()
		c.recoverWriteLoop(recover())
		c.writerGoroutine.Store(0)
		c.convergeWriterExit(false)
	}()

	target := c.snapshotWriterWriteTarget()
	for {
		select {
		case <-c.closedCh:
			c.finishInFlight()
			c.drainSendQueue()
			return
		default:
		}
		// 非阻塞快路径：连续出队时在单次 inFlightMu 临界区内完成上一条释放与当前条认领。
		if msg, ok := c.sendCh.TryDequeue(); ok {
			faultpoint.Trigger(faultpoint.PointWorkerWake)
			if !c.finishAndClaimInFlight(msg) {
				return
			}
			if !c.writeMessageTarget(msg, &target) {
				return
			}
			continue
		}
		c.finishInFlight()
		if c.sendCh.Closed() {
			return
		}
		wait := c.sendCh.Wait()
		select {
		case <-c.closedCh:
			c.drainSendQueue()
			return
		case <-wait:
		}
	}
}

// writeQueuedMessage 写入队列消息并在正常/失败/panic 路径都归还该条目的预留预算。
func (c *Client) writeQueuedMessage(msg outboundMessage) bool {
	return c.writeQueuedItem(msg, nil, time.Time{})
}

// writeQueuedMessageTarget 与 writeQueuedMessage 相同，但复用 writeLoop 的连接/超时快照。
func (c *Client) writeQueuedMessageTarget(msg outboundMessage, target *writerWriteTarget) bool {
	return c.writeQueuedItem(msg, target, time.Time{})
}

// recoverWriteLoop 处理写协程 panic，隔离错误上报并触发异步关闭。
func (c *Client) recoverWriteLoop(r any) {
	if r == nil {
		return
	}
	panicErr := panicToError(r)
	c.logPanic("Client.writeLoop", r, debug.Stack())
	c.safeReportError(WRITE_MESSAGE_ERROR, panicErr)
	c.triggerAsyncClose()
}

// drainSendQueue 通过与 writer_pool 共用的排空核心尽量发送队列中剩余消息。
func (c *Client) drainSendQueue() {
	_, _ = c.drainWriteQueue(writeDrainRequest{closing: true})
}

// drainQueuedMessage 在排空阶段写入消息并在正常/失败/panic 路径都归还该条目的预留预算。
func (c *Client) drainQueuedMessage(msg outboundMessage, deadline time.Time) bool {
	return c.writeQueuedItem(msg, nil, deadline)
}

// writeMessage 实际写入一条消息；若已开始关闭则自动应用 drainDeadline。
func (c *Client) writeMessage(msg outboundMessage) bool {
	return c.writeMessageTarget(msg, nil)
}

// writeMessageTarget 在可选 writeLoop 缓存目标下写入一条消息；target 为 nil 时逐消息快照。
// 零截止时间交由 writeRawWithTimeout 在计算写超时时统一合并 drainDeadline，避免重复读取原子值。
func (c *Client) writeMessageTarget(msg outboundMessage, target *writerWriteTarget) bool {
	return c.writeMessageWithDeadlineOn(msg, time.Time{}, target)
}

// writeRaw 在 SendMutex 下写入一条原始消息；不调用任何用户回调。
func (c *Client) writeRaw(conn *websocket.Conn, messageType int, data []byte, deadline time.Time) error {
	return c.writeRawWithTimeout(conn, messageType, data, deadline, 0)
}

// writeRawWithTimeout 是 writeRaw 的实现；timeout>0 时复用调用方已解析的生效写超时，
// timeout<=0 时按既有路径读取 getWriteTimeout（仅在需要计算零截止时间时）。
func (c *Client) writeRawWithTimeout(conn *websocket.Conn, messageType int, data []byte, deadline time.Time, timeout time.Duration) error {
	now := time.Now()
	if deadline.IsZero() {
		if timeout <= 0 {
			timeout = c.getWriteTimeout()
		}
		deadline = now.Add(timeout)
		if nano := c.drainDeadline.Load(); nano > 0 {
			drain := time.Unix(0, nano)
			if drain.Before(deadline) {
				deadline = drain
			}
		}
	}
	if !now.Before(deadline) {
		c.connForceClosed.Store(true)
		_ = conn.Close()
		return errWriteDeadlineExceeded
	}
	if c.sendMutex != nil {
		c.sendMutex.Lock()
		defer c.sendMutex.Unlock()
	}
	_ = conn.SetWriteDeadline(deadline)
	return conn.WriteMessage(messageType, data)
}

// writeMessageWithDeadline 实际写入一条消息，并受可选总截止时间约束。
// 写错误上报与异步关闭均在释放 SendMutex 之后执行。
func (c *Client) writeMessageWithDeadline(msg outboundMessage, deadline time.Time) (ok bool) {
	return c.writeMessageWithDeadlineOn(msg, deadline, nil)
}

// writeMessageWithDeadlineOn 是 writeMessageWithDeadline 的实现；target 非空且已缓存时
// 复用 writeLoop 启动快照的连接与写超时，关闭状态仍逐消息实时检查。
func (c *Client) writeMessageWithDeadlineOn(msg outboundMessage, deadline time.Time, target *writerWriteTarget) (ok bool) {
	if msg.lease != nil {
		if !msg.lease.StartWrite() {
			// 租约已被中止/释放：跳过网络写，避免写入已归还复用的 payload。
			msg.lease.Release()
			return false
		}
		defer func() {
			var writeErr error
			if !ok {
				writeErr = errOwnedMessageWriteFailed
			}
			msg.lease.WriteDone(writeErr)
			msg.lease.Release()
		}()
	}
	var conn *websocket.Conn
	var closed bool
	var timeout time.Duration
	if target != nil && target.cached {
		conn = target.conn
		timeout = target.timeout
		closed = c.connState.Status() == clientstate.ConnClosed
	} else {
		conn, closed, timeout = c.getConnForWriteAndTimeout()
	}
	if conn == nil || closed {
		return false
	}
	var poolSched *writerPoolScheduler
	var writeStart time.Time
	closingBeforeWrite := false
	if c.writerPoolMode {
		if poolSched = c.writerPoolSched.Load(); poolSched != nil {
			writeStart = time.Now()
			closingBeforeWrite = c.writerPoolClosingForError()
		}
	}
	err := c.writeRawWithTimeout(conn, msg.messageType, msg.data, deadline, timeout)
	if poolSched != nil {
		poolSched.recordWrite(time.Since(writeStart))
		if err != nil {
			// 写前已进入关闭窗口、明确的 peer-close 网络错误，或写期间并发 Close 叠加本地关闭类
			// 错误均归关闭类；普通活跃期错误（含未处于关闭窗口的 net.ErrClosed）保持活跃计数。
			peerClose := isWriterPoolPeerCloseError(err)
			closing := closingBeforeWrite || peerClose ||
				(c.writerPoolClosingForError() && isWriterPoolLocalClosedError(err))
			poolSched.recordWriteErrorWithClose(err, closing)
		}
	}
	if err != nil {
		c.reportWriteFailure(err)
		return false
	}
	return true
}

// Send 发送数据。
func (c *Client) Send(m ClientMessage) error {
	if c == nil || m.Message == nil {
		return ErrInvalidMessage
	}
	if err := c.protocolState().validateOutboundFrame(*(m.Message)); err != nil {
		return err
	}
	return c.enqueue(websocket.BinaryMessage, *(m.Message), true)
}

// SendBytes 发送[]byte。
func (c *Client) SendBytes(m *[]byte) error {
	if c == nil || m == nil {
		return ErrInvalidMessage
	}
	if err := c.protocolState().validateOutboundFrame(*m); err != nil {
		return err
	}
	return c.enqueue(websocket.BinaryMessage, *m, true)
}

// writeRawSyncOwned 在同步直写路径上驱动可选租约的完整生命周期：
// Enqueue -> StartWrite -> writeRawSync -> WriteDone(err) -> Release（回调在写返回后锁外执行）。
// lease 为 nil 时保持原 writeRawSync 行为不变。
func (c *Client) writeRawSyncOwned(conn *websocket.Conn, messageType int, data []byte, lease *clientstate.PayloadLease) (err error) {
	if lease == nil {
		return c.writeRawSync(conn, messageType, data)
	}
	lease.Enqueue()
	if !lease.StartWrite() {
		lease.Release()
		return errOwnedMessageWriteFailed
	}
	finished := false
	defer func() {
		writeErr := err
		if !finished {
			// panic 展开路径同样按写失败结束 writer 所有权并释放（caller recover 后不泄漏）。
			writeErr = errOwnedMessageWriteFailed
		}
		lease.WriteDone(writeErr)
		lease.Release()
	}()
	err = c.writeRawSync(conn, messageType, data)
	finished = true
	return err
}

// sendOwned 是 opt-in 所有权移交发送路径：通过 PayloadLease 保证 onRelease 恰好一次。
// 同步直写路径在当前 goroutine 完成写后释放；队列路径由 writer 在写入完成/失败后释放；
// 队列满/预算超限/关闭等未入队或未写出路径由中止路径立即释放。释放回调均在客户端锁外执行。
func (c *Client) sendOwned(messageType int, data []byte, onRelease func()) error {
	lease := clientstate.NewPayloadLease(onRelease)
	if c == nil {
		abortMessageLease(lease)
		return ErrInvalidMessage
	}
	if c.rwMutex == nil {
		abortMessageLease(lease)
		return ErrClientClosed
	}
	c.rwMutex.RLock()
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) || c.conn == nil || c.asyncCloseStarted.Load() {
		c.rwMutex.RUnlock()
		abortMessageLease(lease)
		return ErrClientClosed
	}
	conn := c.conn
	if messageType == websocket.BinaryMessage {
		if err := c.protocolState().validateOutboundFrame(data); err != nil {
			c.rwMutex.RUnlock()
			abortMessageLease(lease)
			return err
		}
	}
	if !c.sendCh.Enabled() {
		c.rwMutex.RUnlock()
		return c.writeRawSyncOwned(conn, messageType, data, lease)
	}
	lease.Enqueue()
	releaseMsg, release, err := c.enqueueQueuedLocked(messageType, data, lease)
	c.rwMutex.RUnlock()
	if err == nil || release {
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
	}
	if err != nil {
		if release {
			c.releaseMessageBudget(releaseMsg)
		}
		abortMessageLease(lease)
		c.recordDroppedWithError(err)
		return err
	}
	faultpoint.Trigger(faultpoint.PointEnqueueAfter)
	return nil
}

// SendBytesOwned 以 opt-in 所有权移交语义发送二进制消息。
//
// 契约：
//   - 调用成功即表示 data 所有权已移交给客户端：在 onRelease 被调用前，调用方不得修改、
//     复用或释放 data 底层内存；onRelease 可为 nil。
//   - onRelease 恰好调用一次（成功写入完成、写失败、队列满/预算超限丢弃、关闭中止均会触发），
//     且总在客户端锁外执行；回调 panic 被隔离且不影响恰好一次语义。
//   - 队列路径下若 Close/强关发生在 writer 仍持有 payload 期间，归还延迟到 writer 退出后，
//     不会在 writer 未退出时触发释放（禁止 use-after-put/UAF）。
//   - 同步直写模式下在本调用返回前完成写入与 onRelease。
//   - nil Client 返回 ErrInvalidMessage；未初始化/已关闭客户端返回 ErrClientClosed。
func (c *Client) SendBytesOwned(data []byte, onRelease func()) error {
	return c.sendOwned(websocket.BinaryMessage, data, onRelease)
}

// SendTextOwned 以 opt-in 所有权移交语义发送文本消息，契约与 SendBytesOwned 完全一致。
func (c *Client) SendTextOwned(data []byte, onRelease func()) error {
	return c.sendOwned(websocket.TextMessage, data, onRelease)
}

// SendText 发送[]byte。
func (c *Client) SendText(m *[]byte) error {
	if c == nil || m == nil {
		return ErrInvalidMessage
	}
	return c.enqueue(websocket.TextMessage, *m, true)
}

// SendData 发送对象；Type 为 0 时返回 ErrInvalidMessage。
func (c *Client) SendData(Type ClientMessageType, data any) error {
	if Type == 0 {
		return ErrInvalidMessage
	}
	// 直接编码 JSON 并封帧到独立切片，避免临时 payload 与二次拷贝；
	// frame 为本次调用独占的新切片，无需二次拷贝。
	frame, err := c.protocolState().encodeJSONFrame(Type, data)
	if err != nil {
		return err
	}
	return c.enqueue(websocket.BinaryMessage, frame, false)
}

// SendAllSpace 发送给空间内的所有其他客户端（排除自己）。
// 契约与 Space.SendAll 一致：关闭成员静默跳过，参数错误返回单项错误，逐收件人错误聚合。
func (c *Client) SendAllSpace(spaceName string, Type ClientMessageType, data any) []error {
	if c == nil {
		return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendAll(c.ID, Type, data)
	}
	return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
}

// SendAllSpaceBytes 发送给空间内的所有其他客户端的原始二进制帧（排除自己）。
func (c *Client) SendAllSpaceBytes(spaceName string, data *[]byte) []error {
	if c == nil {
		return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendAllBytes(c.ID, data)
	}
	return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
}

// SendAllSpaceText 发送给空间内的所有其他客户端的原始文本帧（排除自己）。
func (c *Client) SendAllSpaceText(spaceName string, data *[]byte) []error {
	if c == nil {
		return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendAllText(c.ID, data)
	}
	return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
}

// SendAllSpaceBytesOwned 以 opt-in 所有权移交语义向客户端所在空间的其余成员广播二进制消息。
// 契约与 Space.SendAllBytesOwned 一致；客户端/空间查找失败时释放回调一次。
func (c *Client) SendAllSpaceBytesOwned(spaceName string, data []byte, onRelease func()) []error {
	if c == nil {
		abortOwnedCallback(onRelease)
		return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendAllBytesOwned(c.ID, data, onRelease)
	}
	abortOwnedCallback(onRelease)
	return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
}

// SendAllSpaceTextOwned 以 opt-in 所有权移交语义向客户端所在空间的其余成员广播文本消息。
// 契约与 Space.SendAllTextOwned 一致；客户端/空间查找失败时释放回调一次。
func (c *Client) SendAllSpaceTextOwned(spaceName string, data []byte, onRelease func()) []error {
	if c == nil {
		abortOwnedCallback(onRelease)
		return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendAllTextOwned(c.ID, data, onRelease)
	}
	abortOwnedCallback(onRelease)
	return []error{newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)}
}

// SendClient 通过客户端所在空间向指定 ID 客户端发送消息（单播）。
func (c *Client) SendClient(spaceName string, id int64, Type ClientMessageType, data any) error {
	if c == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)
	}
	if space := c.GetSpace(spaceName); space != nil {
		return space.SendData(id, Type, data)
	}
	return newSpaceErrorWithCause(SPACE_ERROR_SEND, "space name is nil", ErrSpaceNotFound)
}

// safeReportError 上报错误并隔离回调 panic。
func (c *Client) safeReportError(t EventError, err error) {
	if c == nil {
		return
	}
	c.reportError(t, err)
}

// signalClosedCh 关闭 closedCh，确保只关闭一次。
func (c *Client) signalClosedCh() {
	if c == nil || c.closedCh == nil {
		return
	}
	c.closedChOnce.Do(func() {
		select {
		case <-c.closedCh:
			return
		default:
		}
		close(c.closedCh)
	})
}

// signalCloseDone 通知等待关闭完成的调用者。
func (c *Client) signalCloseDone() {
	if c == nil || c.closeDone == nil {
		return
	}
	c.closeDoneOnce.Do(func() {
		select {
		case <-c.closeDone:
			return
		default:
			close(c.closeDone)
		}
	})
}

// signalWriterDone 通知写协程已退出。
func (c *Client) signalWriterDone() {
	if c == nil || c.writerDone == nil {
		return
	}
	c.writerDoneOnce.Do(func() {
		close(c.writerDone)
	})
}

// waitCloseDone 等待首个关闭流程（含 OnClosed 回调）完成并返回共享的关闭聚合错误。
// 超时返回 ErrCloseTimeout，不再静默返回 nil。
func (c *Client) waitCloseDone() error {
	if c == nil || c.closeDone == nil {
		return nil
	}
	select {
	case <-c.closeDone:
		return c.closeResult()
	default:
	}
	timer := time.NewTimer(clientCloseWaitTimeout)
	defer timer.Stop()
	select {
	case <-c.closeDone:
		return c.closeResult()
	case <-timer.C:
		return ErrCloseTimeout
	}
}

// setCloseResult 记录首个关闭流程的聚合错误，供并发/后续 Close 共享。
func (c *Client) setCloseResult(err error) {
	if c == nil {
		return
	}
	c.closeRes.SetFirst(err)
}

// closeResult 返回首个关闭流程的聚合错误。
func (c *Client) closeResult() error {
	if c == nil {
		return nil
	}
	return c.closeRes.Get()
}

// releaseRemainingQueuedMessages 幂等关闭发送队列并在队列锁外释放首次关闭时被丢弃的
// 剩余消息预算/租约；nil/未启用队列保持 no-op。
func (c *Client) releaseRemainingQueuedMessages() {
	if c == nil || !c.sendCh.Enabled() {
		return
	}
	for _, msg := range c.sendCh.CloseAndDrain() {
		c.discardQueuedMessage(msg)
	}
}

// logPanic 记录客户端关键 panic 错误日志（Error 级保留）并附加非敏感 trace 属性。
func (c *Client) logPanic(where string, r any, stack []byte) {
	args := []any{"where", where, "panic", fmt.Sprint(r), "stack", string(stack)}
	safeLogError(c.logger(), "user callback panic recovered", appendClientTraceLogArgs(args, c)...)
}

// runCloseStage 隔离单个关闭清理阶段的 panic，确保后续注册表删除/预算释放/OnClosed 仍执行。
func (c *Client) runCloseStage(where string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			args := []any{"error", r, "stack", string(debug.Stack())}
			safeLogError(c.logger(), where, appendClientTraceLogArgs(args, c)...)
		}
	}()
	fn()
}

// ensureCloseOutcome 惰性初始化 closeOutcome 并保持 closeDone 通道身份兼容。
func (c *Client) ensureCloseOutcome() *closeOutcome {
	if c == nil {
		return nil
	}
	c.outcomeMu.Lock()
	defer c.outcomeMu.Unlock()
	if c.outcome != nil {
		if c.closeDone == nil && c.outcome.closeDone != nil {
			c.closeDone = c.outcome.closeDone
		}
		return c.outcome
	}
	done := c.closeDone
	if done == nil {
		done = make(chan struct{})
		c.closeDone = done
	}
	resourceDone := make(chan struct{})
	state := clientstate.NewCloseOutcomeWithChannels(resourceDone, done)
	o := &closeOutcome{
		CloseOutcome: state,
		resourceDone: resourceDone,
		closeDone:    done,
	}
	c.outcome = o
	return o
}

// stateLocked 返回包装器的内部状态；调用方必须持有 o.mu。为零值/直接构造的兼容
// outcome 按现有通道与错误镜像惰性建立内部状态（保持通道身份）。
func (o *closeOutcome) stateLocked() *clientstate.CloseOutcome {
	if o.CloseOutcome != nil {
		return o.CloseOutcome
	}
	resourceDone := o.resourceDone
	if resourceDone == nil {
		resourceDone = make(chan struct{})
	}
	closeDone := o.closeDone
	if closeDone == nil {
		closeDone = make(chan struct{})
	}
	state := clientstate.NewCloseOutcomeWithChannels(resourceDone, closeDone)
	if o.baseErr != nil {
		state.SetBaseError(o.baseErr)
	}
	if o.callbackErr != nil {
		state.SetCallbackError(o.callbackErr)
	}
	if o.panicErr != nil {
		state.SetPanicError(o.panicErr)
	}
	o.CloseOutcome = state
	o.resourceDone = resourceDone
	o.closeDone = closeDone
	return state
}

// outcomeState 返回 outcome 的内部状态；nil 安全。
func outcomeState(o *closeOutcome) *clientstate.CloseOutcome {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stateLocked()
}

// outcomeResourceDone 返回资源清理完成通道；nil/未初始化安全。
func outcomeResourceDone(o *closeOutcome) <-chan struct{} {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.CloseOutcome != nil {
		return o.CloseOutcome.ResourceDone()
	}
	return o.resourceDone
}

// outcomeCloseDone 返回完整关闭完成通道；nil/未初始化安全。
func outcomeCloseDone(o *closeOutcome) <-chan struct{} {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.CloseOutcome != nil {
		return o.CloseOutcome.CloseDone()
	}
	return o.closeDone
}

// outcomeBaseError 返回资源清理阶段错误；nil/未初始化安全。
func outcomeBaseError(o *closeOutcome) error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.CloseOutcome != nil {
		return o.CloseOutcome.BaseError()
	}
	return o.baseErr
}

// joinNonNilErrors 合并所有非 nil 错误；全部为空时返回 nil，单个错误保持原值。
func joinNonNilErrors(errs ...error) error {
	var list []error
	for _, err := range errs {
		if err != nil {
			list = append(list, err)
		}
	}
	switch len(list) {
	case 0:
		return nil
	case 1:
		return list[0]
	default:
		return errors.Join(list...)
	}
}

// finishCloseResource 记录资源清理阶段错误并关闭 resourceDone，不阻塞等待回调。
func (c *Client) finishCloseResource(o *closeOutcome, baseErr error) {
	if c == nil || o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.stateLocked()
	if state.ResourceClosed() {
		o.baseErr = state.BaseError()
		return
	}
	o.baseErr = baseErr
	state.MarkResourceDone(baseErr)
}

// outcomeBaseIfResourceDone 在资源清理已完成时返回基础错误，否则返回 nil。
func outcomeBaseIfResourceDone(o *closeOutcome) error {
	if o == nil {
		return nil
	}
	ch := outcomeResourceDone(o)
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return outcomeBaseError(o)
	default:
		return nil
	}
}

// finalizeCloseOutcome 唯一 finalize：按 baseErr→callbackErr→panicErr 聚合、上报一次并关闭 closeDone/释放槽位。
func (c *Client) finalizeCloseOutcome(o *closeOutcome, server *Server, cbErr, panicErr error, async bool, entry *closingEntry) error {
	if c == nil || o == nil {
		return nil
	}
	state := outcomeState(o)
	first, result := state.BeginFinalize(cbErr, panicErr)
	if first {
		defer state.CommitFinalize()
		o.mu.Lock()
		o.baseErr = state.BaseError()
		o.callbackErr = cbErr
		o.panicErr = panicErr
		o.mu.Unlock()
		if cbErr != nil || panicErr != nil {
			reportErr := joinNonNilErrors(cbErr, panicErr)
			if async && server != nil {
				c.reportAsyncNotifyError(CLOSE_ERROR, reportErr)
			} else {
				c.reportError(CLOSE_ERROR, reportErr)
			}
		}
		c.setCloseResult(result)
		c.stopErrorReporter()
		if entry != nil && server != nil {
			if result != nil && (entry.hasStopWorker || atomic.LoadInt32(&server.state) == serverStateStopping) {
				server.recordClientCloseError(c.ID, result)
			}
		}
		// 先记录结果并释放终端槽位/关闭 entry.done，再发布 CloseDone：
		// Close 返回时 StopCallbacksPending 已收敛，且 entry.done 等待方可通过
		// 已写入的 closeResult 读取同一结果。
		if entry != nil && server != nil {
			server.releaseStopCallback(entry, result)
		}
		state.CommitFinalize()
	}
	return c.closeResult()
}

// lockCloseFinalize 获取同步/异步路径共享的 OnClosed+finalize 串行闸门。
// 使用一次性初始化的 channel 信号量，零值 Client 与并发调用安全。
func (c *Client) lockCloseFinalize() func() {
	c.closeFinalizeOnce.Do(func() {
		c.closeFinalizeGate = make(chan struct{}, 1)
	})
	c.closeFinalizeGate <- struct{}{}
	return func() { <-c.closeFinalizeGate }
}

// finalizeCallbackPhase 在共享串行执行器内执行 OnClosed（至多一次）并提交 finalize；
// 同步/异步 Close 共用该入口，确保 OnClosed 返回后才 CommitFinalize/关闭 closeDone。
func (c *Client) finalizeCallbackPhase(o *closeOutcome, server *Server, notify, async bool, entry *closingEntry) error {
	if c == nil || o == nil {
		return nil
	}
	unlock := c.lockCloseFinalize()
	defer unlock()
	state := outcomeState(o)
	if state != nil && state.IsFinalized() {
		// 另一路径已完成 finalize：等待结果提交并补齐 entry 槽位释放。
		_, result := state.BeginFinalize()
		if entry != nil && server != nil {
			server.releaseStopCallback(entry, result)
		}
		return c.closeResult()
	}
	var cbErr, panicErr error
	if notify && server != nil && server.OnClosed != nil {
		c.runCloseStage("[Close] OnClosed panic recovered", func() {
			cbErr, panicErr = c.runOnClosed(server)
		})
	}
	return c.finalizeCloseOutcome(o, server, cbErr, panicErr, async, entry)
}

// reportAsyncNotifyError 优先向服务端异步通知器投递关闭错误；异步路径通知器不可用时无等待回退客户端队列，
// 非异步路径回退普通客户端有界错误队列。
func (c *Client) reportAsyncNotifyError(t EventError, err error) {
	if c == nil || err == nil {
		return
	}
	handler := c.OnError
	if handler == nil {
		args := []any{"event", t, "error", err}
		safeLogError(c.logger(), "event error", appendClientTraceLogArgs(args, c)...)
		return
	}
	if server := c.WSServer; server != nil {
		if cfg, ok := c.asyncCloseConfig(); ok {
			if server.enqueueStopNotifyError(c, handler, t, err, cfg) {
				return
			}
			// notifier 已停止/不可用时不得阻塞 notifier worker，使用非阻塞客户端队列。
			c.reportErrorClientQueueNoWait(handler, t, err)
			return
		}
	}
	c.reportErrorClientQueue(handler, t, err)
}

// finishClosePanic 在关闭流程 panic 后完成资源清理与终态提交/finalize（不重复已完成的清理）。
func (c *Client) finishClosePanic(notify bool, o *closeOutcome, entry *closingEntry, extraBase error) {
	if c == nil {
		return
	}
	if c.closeDone != nil {
		select {
		case <-c.closeDone:
			return
		default:
		}
	}
	if o == nil {
		o = c.ensureCloseOutcome()
	}
	server := c.WSServer
	baseErr := extraBase
	mutex := c.rwMutex
	if mutex == nil {
		c.runCloseStage("[Close] settle in-flight panic recovered", func() {
			c.settleInFlightBudget()
		})
		c.runCloseStage("[Close] release queue panic recovered", func() {
			c.releaseRemainingQueuedMessages()
		})
		c.finishCloseResource(o, baseErr)
		c.completeCloseAfterResource(notify, server, o, entry)
		return
	}
	id := c.ID
	var conn *websocket.Conn
	c.runCloseStage("[Close] recover cleanup error", func() {
		var exited []*Space
		conn, _, _, exited = c.finishCloseAfterPanicLocked(mutex)
		validateSpaceShadowExited(exited)
	})
	if conn != nil {
		c.runCloseStage("[Close] close connection panic recovered", func() {
			_ = conn.Close()
		})
	}
	if server != nil && server.clients != nil {
		c.runCloseStage("[Close] remove client panic recovered", func() {
			server.deleteClientOwner(id, c)
		})
	}
	if c.writerStarted.Load() && c.writerDone != nil && !c.isCurrentWriterGoroutine() {
		c.runCloseStage("[Close] wait writer panic recovered", func() {
			deadline := time.Now().Add(clientDrainTimeout)
			if nano := c.drainDeadline.Load(); nano > 0 {
				deadline = time.Unix(0, nano)
			}
			c.waitWriterDrain(deadline)
		})
	}
	c.runCloseStage("[Close] settle in-flight panic recovered", func() {
		c.settleInFlightBudget()
	})
	c.runCloseStage("[Close] release queue panic recovered", func() {
		c.releaseRemainingQueuedMessages()
	})
	c.finishCloseResource(o, baseErr)
	c.completeCloseAfterResource(notify, server, o, entry)
}

// completeCloseAfterResource 在资源清理完成后提交终态通知并等待/返回回调阶段结果。
func (c *Client) completeCloseAfterResource(notify bool, server *Server, o *closeOutcome, entry *closingEntry) {
	if entry != nil && entry.slotState == closingSlotAdmitted && entry.committed {
		if err := c.submitAsyncTerminal(server, entry); err == nil {
			return
		}
		// 通知器已停止/不可用：回退同步执行 OnClosed 并 finalize，释放终端槽位。
		notify = true
	}
	c.finalizeCallbackPhase(o, server, notify, false, entry)
}

// submitAsyncTerminal 将客户端终端关闭事件提交给异步通知器（终端槽已预准入）。
func (c *Client) submitAsyncTerminal(server *Server, entry *closingEntry) error {
	if c == nil || server == nil || entry == nil {
		return nil
	}
	return server.submitStopTerminal(entry)
}

// runOnClosed 执行一次 Server.OnClosed 并记录执行 goroutine，供同 goroutine 重入 Close 识别。
func (c *Client) runOnClosed(server *Server) (error, error) {
	if server == nil || server.OnClosed == nil || !c.closeNotified.CompareAndSwap(false, true) {
		return nil, nil
	}
	gid := currentGoroutineID()
	if gid != 0 {
		c.onClosedGID.Store(gid)
	}
	defer func() {
		if gid != 0 {
			c.onClosedGID.Store(0)
		}
	}()
	cbErr, panicErr := server.runServerCallbackErrWithGID("Server.OnClosed", gid, func() error {
		return server.OnClosed(c)
	})
	if panicErr != nil {
		server.stopNotifyPanics.Add(1)
	}
	return cbErr, panicErr
}

// clientSpaceCloseExit 是 panic 关闭路径下待退出空间的锁内快照项；
// run 在释放 Client.rwMutex 后执行，避免持客户端锁做空间成员退出。
type clientSpaceCloseExit struct {
	space  *Space
	token  uint64
	exists bool
	shadow bool
	run    func()
}

// finishCloseAfterPanicLocked 推进关闭状态并快照待退出空间，释放 Client.rwMutex 后再退出空间，
// 返回需要在锁外清理的连接与所属服务器信息。退出前按快照成员 token 复核，避免误删同 ID 新成员关系。
// 两个临界区通过 locked 标志 + defer 保证任何 panic 路径都会释放 Client.rwMutex。
func (c *Client) finishCloseAfterPanicLocked(mutex *sync.RWMutex) (*websocket.Conn, int64, *Server, []*Space) {
	locked := false
	defer func() {
		if locked {
			mutex.Unlock()
		}
	}()
	mutex.Lock()
	locked = true
	if c.drainDeadline.Load() == 0 {
		c.drainDeadline.Store(time.Now().Add(clientDrainTimeout).UnixNano())
	}
	c.signalClosedCh()
	c.ensurePoolDrainScheduled()
	if c.connState.Status() != clientstate.ConnClosed {
		c.connState.MarkClosing()
	}
	var exits []clientSpaceCloseExit
	spaces := c.spaceRefs
	if spaces != nil {
		spaceNames := make([]string, 0, spaces.Len())
		spaces.Range(func(spaceName string, _ *Space) bool {
			spaceNames = append(spaceNames, spaceName)
			return true
		})
		for _, spaceName := range spaceNames {
			space, _ := spaces.Get(spaceName)
			if space == nil {
				spaces.Del(spaceName)
				continue
			}
			_, token, exists := space.getMember(c.ID)
			// 闭包在锁内快照、锁外执行；defer 内仅做成员版本校验退出与反向指针清理。
			exitRun := func() {
				defer func() {
					if exists {
						// 复用成员版本校验，避免退出/panic 清理误删同 ID 的新成员关系。
						space.removeMemberIfMatch(c.ID, c, token)
					}
					space.removeClientSpaceKeys(c)
				}()
			}
			exits = append(exits, clientSpaceCloseExit{
				space:  space,
				token:  token,
				exists: exists,
				shadow: space.shadowEnabled(),
				run:    exitRun,
			})
		}
	}
	mutex.Unlock()
	locked = false

	var shadowSpaces []*Space
	for _, exit := range exits {
		exit := exit
		func() {
			defer func() {
				if r := recover(); r != nil {
					args := []any{"error", r, "stack", string(debug.Stack())}
					safeLogError(c.logger(), "[Close] exit space panic recovered", appendClientTraceLogArgs(args, c)...)
					if exit.exists {
						// 复用成员版本校验，避免 panic 清理误删同 ID 的新成员关系。
						exit.space.removeMemberIfMatch(c.ID, c, exit.token)
					}
					exit.space.removeClientSpaceKeys(c)
				}
			}()
			c.logger().Info("客户端退出空间", "client_id", c.ID)
			exit.run()
		}()
		if exit.shadow {
			shadowSpaces = append(shadowSpaces, exit.space)
		}
	}

	mutex.Lock()
	locked = true
	conn := c.conn
	c.conn = nil
	c.readDeadlineCache.Store(nil)
	c.connState.MarkClosed()
	id := c.ID
	server := c.WSServer
	mutex.Unlock()
	locked = false
	return conn, id, server, shadowSpaces
}

// isCurrentWriterGoroutine 判断当前 goroutine 是否为该客户端的写协程。
func (c *Client) isCurrentWriterGoroutine() bool {
	if c == nil {
		return false
	}
	id := c.writerGoroutine.Load()
	return id != 0 && id == currentGoroutineID()
}

// waitWriterDrain 在总截止时间内等待写协程排空，超时后强制关闭连接并在有界宽限期内
// 等待写协程退出（不会重复计算完整 drain 超时）；写协程内调用时跳过自等待。
func (c *Client) waitWriterDrain(deadline time.Time) {
	if c == nil || c.writerDone == nil {
		return
	}
	if c.isCurrentWriterGoroutine() {
		return
	}
	remaining := time.Until(deadline)
	timedOut := false
	if remaining > 0 {
		timer := time.NewTimer(remaining)
		select {
		case <-c.writerDone:
			timer.Stop()
			return
		case <-timer.C:
			timedOut = true
		}
	} else {
		timedOut = true
	}
	if timedOut {
		if c.writerPoolMode {
			if pool := c.writerPoolSched.Load(); pool != nil {
				pool.drainTimeouts.Add(1)
			}
		}
		if conn, _ := c.getConn(); conn != nil {
			c.connForceClosed.Store(true)
			if c.writerPoolMode {
				if pool := c.writerPoolSched.Load(); pool != nil {
					pool.forceClosed.Add(1)
				}
			}
			_ = conn.Close()
		}
		if c.writerStarted.Load() {
			// 强关后仅在固定宽限期内等待 writer 收尾，总耗时不超过 deadline+grace；
			// 宽限期后仍未返回则结算在途帧预算一次（writer 后续释放为幂等 no-op）。
			timer := time.NewTimer(clientWriterStopGrace)
			defer timer.Stop()
			select {
			case <-c.writerDone:
			case <-timer.C:
				c.settleInFlightBudget()
			}
		} else {
			c.settleInFlightBudget()
		}
	}
}

// Close 关闭连接。并发/后续调用会等待首个关闭流程（含 OnClosed 回调）完成并共享其聚合错误；
// 等待超时返回 ErrCloseTimeout，在 OnClosed 同 goroutine 或写协程重入调用返回 ErrCloseInProgress。
// OnClosed 返回的业务 error/panic 错误会合并到首个 Close 的返回值并通过 OnError 上报；
// Server.Stop 聚合单客户端关闭错误并在所有阶段完成后返回（仍进入 stopped 状态）。
func (c *Client) Close() error {
	return c.closeInternal(true)
}

// closeInternal 关闭连接，notify 控制是否触发 Server.OnClosed。
// 默认 sync 模式保持原同步完成边界；async 模式启用终端槽预准入与两阶段等待。
func (c *Client) closeInternal(notify bool) (retErr error) {
	if c == nil {
		return nil
	}
	mutex := c.rwMutex
	if mutex == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client mutex is nil", ErrClientClosed)
	}
	if notify {
		if cfg, ok := c.asyncCloseConfig(); ok {
			return c.closeInternalAsync(cfg)
		}
	}
	return c.closeInternalSync(notify)
}

// asyncCloseConfig 返回当前客户端生效的 Stop 通知配置及是否启用 async 模式。
func (c *Client) asyncCloseConfig() (stopNotifyConfig, bool) {
	if c == nil || c.WSServer == nil {
		return stopNotifyConfig{}, false
	}
	cfg := c.effectiveStopNotifyConfig()
	if cfg.mode != "async" {
		return stopNotifyConfig{}, false
	}
	// 当前 Server 配置为 sync 时不得懒创建新 notifier；已有 notifier 仅用于完成已准入的旧条目。
	serverCfg := normalizeStopNotifyConfig(c.WSServer.configSnapshot())
	if serverCfg.mode != "async" && c.WSServer.currentStopNotifier() == nil {
		return stopNotifyConfig{}, false
	}
	return cfg, true
}

// currentCloseOutcome 返回已初始化（或 nil）的关闭 outcome 指针；nil 接收者安全。
func (c *Client) currentCloseOutcome() *closeOutcome {
	if c == nil {
		return nil
	}
	c.outcomeMu.Lock()
	o := c.outcome
	c.outcomeMu.Unlock()
	return o
}

// exitAllSpacesLocked 在持有 Client.rwMutex 时让客户端退出全部空间。
func (c *Client) exitAllSpacesLocked() []*Space {
	spaces := c.spaceRefs
	if spaces == nil {
		return nil
	}
	spaceNames := make([]string, 0, spaces.Len())
	spaces.Range(func(spaceName string, _ *Space) bool {
		spaceNames = append(spaceNames, spaceName)
		return true
	})
	var shadowSpaces []*Space
	for _, spaceName := range spaceNames {
		space, _ := spaces.Get(spaceName)
		if space == nil {
			spaces.Del(spaceName)
			continue
		}
		_ = c.exitSpaceLocked(spaceName)
		if space.shadowEnabled() {
			shadowSpaces = append(shadowSpaces, space)
		}
	}
	return shadowSpaces
}

// closeResourceStage 执行锁外资源清理阶段（writer 排空/预算结算/关连接/注册表删除）。
func (c *Client) closeResourceStage() (baseErr error) {
	faultpoint.Trigger(faultpoint.PointClose)
	c.closeCallbackSequencer()
	c.drainDeadline.Store(time.Now().Add(clientDrainTimeout).UnixNano())
	c.signalClosedCh()
	c.ensurePoolDrainScheduled()
	if c.writerStarted.Load() && c.writerDone != nil {
		c.waitWriterDrain(time.Unix(0, c.drainDeadline.Load()))
	}
	c.settleInFlightBudget()
	c.releaseRemainingQueuedMessages()
	c.rwMutex.Lock()
	conn := c.conn
	c.conn = nil
	c.readDeadlineCache.Store(nil)
	c.connState.MarkClosed()
	c.rwMutex.Unlock()
	if conn != nil {
		if err := conn.Close(); err != nil && !c.connForceClosed.Load() {
			baseErr = err
			c.reportError(CLOSE_ERROR, err)
		}
	}
	if server := c.WSServer; server != nil && server.clients != nil {
		server.deleteClientOwner(c.ID, c)
	}
	return baseErr
}

// closeInternalSync 同步执行关闭：资源清理后在当前调用路径完成回调与结果聚合。
func (c *Client) closeInternalSync(notify bool) (retErr error) {
	if c == nil {
		return nil
	}
	mutex := c.rwMutex
	var (
		o       *closeOutcome
		baseErr error
		locked  bool
	)
	defer func() {
		if r := recover(); r != nil {
			if locked {
				mutex.Unlock()
				locked = false
			}
			panicErr := panicToError(r)
			c.logPanic("Client.Close", r, debug.Stack())
			c.safeReportError(CLOSE_ERROR, panicErr)
			baseErr = joinNonNilErrors(baseErr, panicErr)
			c.finishClosePanic(notify, o, nil, baseErr)
			if res := c.closeResult(); res != nil {
				retErr = res
			} else {
				retErr = baseErr
			}
		}
	}()

	// 持 rwMutex 串行化关闭初始化：已关闭分支只等待既有资源/回调结果，避免重复清理。
	mutex.Lock()
	locked = true
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		mutex.Unlock()
		locked = false
		if oc := c.onClosedGID.Load(); oc != 0 && oc == currentGoroutineID() {
			return ErrCloseInProgress
		}
		if c.isCurrentWriterGoroutine() {
			return ErrCloseInProgress
		}
		return c.waitCloseDone()
	}

	o = c.ensureCloseOutcome()
	c.connState.MarkClosing()
	id := c.ID
	name := c.connState.Name()
	server := c.WSServer
	exitedSpaces := c.exitAllSpacesLocked()
	mutex.Unlock()
	locked = false
	validateSpaceShadowExited(exitedSpaces)
	baseErr = c.closeResourceStage()
	c.finishCloseResource(o, baseErr)
	// 调用关闭事件（完成边界包含 OnClosed；其 panic 被隔离并返回错误），
	// 与异步路径共用串行执行器保证 OnClosed 返回后才提交结果。
	c.completeCloseAfterResource(notify, server, o, nil)
	args := []any{"name", name, "id", id}
	args = appendClientTraceLogArgs(args, c)
	args = append(args, logsample.KeepAttr())
	c.logger().Info("[Close] connection closed", args...)
	return c.closeResult()
}

// waitCloseDoneChannel 在 deadline 内等待关闭完成 channel；超时返回 pending 错误，用于并发 Close 共享结果。
func (c *Client) waitCloseDoneChannel(deadline time.Time, server *Server, ch <-chan struct{}, o *closeOutcome) error {
	if ch == nil {
		return c.closeResult()
	}
	select {
	case <-ch:
		return c.closeResult()
	default:
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		if server != nil {
			server.stopCallbackWaitTimeout.Add(1)
		}
		return joinPendingErrors(outcomeBaseIfResourceDone(o))
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ch:
		return c.closeResult()
	case <-timer.C:
		if server != nil {
			server.stopCallbackWaitTimeout.Add(1)
		}
		return joinPendingErrors(outcomeBaseIfResourceDone(o))
	}
}

// waitCloseResultBounded 在 deadline 约束内等待关闭完成并返回首个流程聚合错误。
func (c *Client) waitCloseResultBounded(deadline time.Time, server *Server, o *closeOutcome) error {
	var ch <-chan struct{}
	if c.closeDone != nil {
		ch = c.closeDone
	} else if o != nil {
		ch = outcomeCloseDone(o)
	}
	return c.waitCloseDoneChannel(deadline, server, ch, o)
}

// waitOutcomeCloseDone 等待指定 outcome 的完整关闭完成信号（含回调）。
func (c *Client) waitOutcomeCloseDone(deadline time.Time, server *Server, o *closeOutcome) error {
	if o == nil {
		return c.waitCloseResultBounded(deadline, server, c.currentCloseOutcome())
	}
	return c.waitCloseDoneChannel(deadline, server, outcomeCloseDone(o), o)
}

// waitOutcomeResourceDone 等待指定 outcome 的资源清理完成信号，不等待用户回调。
func waitOutcomeResourceDone(ctx context.Context, o *closeOutcome, deadline time.Time, server *Server) error {
	resourceDone := outcomeResourceDone(o)
	if resourceDone == nil {
		return nil
	}
	select {
	case <-resourceDone:
		return nil
	default:
	}
	var timer *time.Timer
	var timerC <-chan time.Time
	if !deadline.IsZero() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return resourceWaitTimeoutError(ctx, server)
		}
		timer = time.NewTimer(remaining)
		defer timer.Stop()
		timerC = timer.C
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-resourceDone:
		return nil
	case <-ctxDone:
		return resourceWaitTimeoutError(ctx, server)
	case <-timerC:
		return resourceWaitTimeoutError(ctx, server)
	}
}

// resourceWaitTimeoutError 根据 ctx/超时原因构造资源等待错误（必要时聚合 pending 错误）。
func resourceWaitTimeoutError(ctx context.Context, server *Server) error {
	if server != nil {
		server.stopCallbackWaitTimeout.Add(1)
	}
	var ctxErr error
	if ctx != nil {
		ctxErr = ctx.Err()
	}
	return joinPendingErrors(ctxErr)
}

// closeInternalAsync 在 Stop 异步通知模式下执行客户端关闭提交与结果等待。
func (c *Client) closeInternalAsync(cfg stopNotifyConfig) error {
	start := time.Now()
	c.rwMutex.Lock()
	closed := c.isClosedStatus(clientStatusFromConn(c.connState.Status()))
	c.rwMutex.Unlock()
	if closed {
		if oc := c.onClosedGID.Load(); oc != 0 && oc == currentGoroutineID() {
			return ErrCloseInProgress
		}
		if c.isCurrentWriterGoroutine() {
			return ErrCloseInProgress
		}
		return c.waitCloseResultBounded(start.Add(cfg.timeout), c.WSServer, c.currentCloseOutcome())
	}
	server := c.WSServer
	outcome := c.ensureCloseOutcome()
	deadline := start.Add(cfg.timeout)
	notify, ok := server.prepareStopNotifier(cfg)
	if !ok || notify == nil {
		return c.closeInternalSync(true)
	}
	entry, owner, err := server.admitStopCallback(nil, c, outcome, notify, deadline, 0)
	if err != nil {
		if errors.Is(err, errStopNotifierStopped) {
			return c.closeInternalSync(true)
		}
		return err
	}
	if !owner {
		return c.waitOutcomeCloseDone(deadline, server, entry.outcome)
	}
	return c.runAsyncCloseOwner(cfg, entry, outcome, deadline, true)
}

// closeForStopAsync 执行 async Stop 分支的单客户端准入/资源关闭/终态提交，不等待用户 OnClosed。
func (c *Client) closeForStopAsync(ctx context.Context, cfg stopNotifyConfig) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mutex := c.rwMutex
	if mutex == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client mutex is nil", ErrClientClosed)
	}
	deadline := stopPerClientDeadline(ctx, cfg.timeout)
	mutex.Lock()
	closed := c.isClosedStatus(clientStatusFromConn(c.connState.Status()))
	mutex.Unlock()
	server := c.WSServer
	if server == nil {
		_ = c.closeInternalSync(true)
		return nil
	}
	if closed {
		if err := server.waitClientResourceReady(ctx, c, deadline); err != nil {
			return err
		}
		return nil
	}
	outcome := c.ensureCloseOutcome()
	notify, ok := server.prepareStopNotifier(cfg)
	if !ok || notify == nil {
		_ = c.closeInternalSync(true)
		return nil
	}
	entry, owner, err := server.admitStopCallback(ctx, c, outcome, notify, deadline, 0)
	if err != nil {
		if errors.Is(err, errStopNotifierStopped) {
			_ = c.closeInternalSync(true)
			return nil
		}
		return err
	}
	if !owner {
		return waitOutcomeResourceDone(ctx, entry.outcome, deadline, server)
	}
	return c.runAsyncCloseOwner(cfg, entry, outcome, deadline, false)
}

// stopPerClientDeadline 计算单个客户端关闭等待截止时间，取 Stop 总 deadline 与单客户端预算较小值。
func stopPerClientDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if ctx != nil {
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
	}
	return deadline
}

// runAsyncCloseOwner 在异步关闭模式下执行资源清理/回调 owner 流程并提交最终 outcome。
func (c *Client) runAsyncCloseOwner(cfg stopNotifyConfig, entry *closingEntry, outcome *closeOutcome, deadline time.Time, waitCallback bool) (retErr error) {
	mutex := c.rwMutex
	server := c.WSServer
	var (
		baseErr error
		locked  bool
	)
	defer func() {
		if r := recover(); r != nil {
			if locked {
				mutex.Unlock()
				locked = false
			}
			panicErr := panicToError(r)
			c.logPanic("Client.Close", r, debug.Stack())
			c.safeReportError(CLOSE_ERROR, panicErr)
			baseErr = joinNonNilErrors(baseErr, panicErr)
			c.finishClosePanic(false, outcome, entry, baseErr)
			if waitCallback {
				if err := c.waitOutcomeCloseDone(deadline, server, outcome); err != nil {
					retErr = joinNonNilErrors(err, panicErr)
				} else {
					retErr = c.closeResult()
				}
			}
		}
	}()
	mutex.Lock()
	locked = true
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		mutex.Unlock()
		locked = false
		if c.closeDone != nil {
			select {
			case <-c.closeDone:
				server.abortStopCallbackAdmission(entry, outcome)
				if waitCallback {
					return c.waitCloseResultBounded(deadline, server, outcome)
				}
				return nil
			default:
			}
		}
		_ = waitOutcomeResourceDone(context.Background(), outcome, deadline, server)
		if err := c.submitAsyncTerminal(server, entry); err != nil {
			c.finalizeCallbackPhase(outcome, server, true, false, entry)
		}
		if waitCallback {
			return c.waitOutcomeCloseDone(deadline, server, outcome)
		}
		return nil
	}
	// 先标记 closing 并摘除空间反向引用，再在锁外执行可能阻塞的资源关闭阶段。
	c.connState.MarkClosing()
	exitedSpaces := c.exitAllSpacesLocked()
	mutex.Unlock()
	locked = false
	validateSpaceShadowExited(exitedSpaces)
	baseErr = c.closeResourceStage()
	c.finishCloseResource(outcome, baseErr)
	if err := c.submitAsyncTerminal(server, entry); err != nil {
		c.finalizeCallbackPhase(outcome, server, true, false, entry)
	}
	if waitCallback {
		if err := c.waitOutcomeCloseDone(deadline, server, outcome); err != nil {
			return err
		}
		return c.closeResult()
	}
	_ = cfg
	return nil
}

// ReName 重命名。
func (c *Client) ReName(newName string) error {
	if c == nil {
		return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
	}
	c.getOrInitConnState().SetName(newName)
	return nil
}

// Listen 事件监听。
func (c *Client) Listen() {
	if c == nil || c.WSServer == nil {
		return
	}
	s := c.WSServer
	c.listenOnce.Do(func() {
		conn, status := c.getConn()
		if conn == nil || c.isClosedStatus(status) {
			return
		}
		state := atomic.LoadInt32(&s.state)
		if state == serverStateStopping || state == serverStateStopped {
			return
		}
		// 长连接读取使用独立 goroutine，不占用任务池
		if s.wg != nil {
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				c.reciveData()
			}()
			return
		}
		go c.reciveData()
	})
}

// updateHartBeat 更新心跳时间（同一 clock 写入 ConnState 心跳时间与单调投影）。
func (c *Client) updateHartBeat() {
	if c == nil {
		return
	}
	now := c.clientHeartbeatNow()
	mono := c.monoProjectionEnabled()
	rel := int64(0)
	if mono {
		rel = c.monoRel(now)
	}
	c.getOrInitConnState().UpdateHeartbeat(now, rel, mono)
}

// idleTimeout 获取读空闲超时。
func (c *Client) idleTimeout() time.Duration {
	cfg := c.effectiveConfig()
	if cfg == nil || cfg.IdleTimeout <= 0 {
		return 0
	}
	return time.Duration(cfg.IdleTimeout) * time.Second
}

// authTimeout 获取未认证连接绝对认证超时时长（仅使用 AuthTimeoutSeconds）。
func (c *Client) authTimeout() time.Duration {
	cfg := c.effectiveConfig()
	if cfg != nil && cfg.AuthTimeoutSeconds > 0 {
		return time.Duration(cfg.AuthTimeoutSeconds) * time.Second
	}
	return defaultAuthTimeout
}

// setAuthDeadline 设置未认证绝对认证截止时间（同时写入相对固定 monoOrigin 的单调投影）。
func (c *Client) setAuthDeadline(deadline time.Time) {
	if c == nil || deadline.IsZero() {
		return
	}
	mono := c.monoProjectionEnabled()
	rel := int64(0)
	if mono {
		rel = c.monoRel(deadline)
	}
	c.getOrInitConnState().SetAuthDeadline(deadline, rel, mono)
}

// ensureAuthDeadline 返回连接级绝对认证截止时间，首次调用时固定，之后不可续期。
// 使用 atomic.Pointer 区分“未设置”与合法时间（避免 UnixNano 0/负值哨兵缺陷）。
func (c *Client) ensureAuthDeadline() time.Time {
	state := c.getOrInitConnState()
	for {
		if d, ok := state.AuthDeadline(); ok {
			return d
		}
		now := c.clientHeartbeatNow()
		deadline := now.Add(c.authTimeout())
		mono := c.monoProjectionEnabled()
		rel := int64(0)
		if mono {
			rel = c.monoRel(deadline)
		}
		if got := state.EnsureAuthDeadline(deadline, rel, mono); !got.IsZero() {
			return got
		}
	}
}

// authReadDeadline 将逻辑认证截止时间映射为真实 socket 可用的读截止时间。
// 真实 clock 下直接返回逻辑截止；注入的非真实 clock（如 Fake）按剩余逻辑时长
// 投影到真实墙钟，避免把 1970/远未来假时间传给 net.Conn 导致立即超时或永不超时。
func (c *Client) authReadDeadline() time.Time {
	deadline := c.ensureAuthDeadline()
	clk := c.clientHeartbeatClock()
	if _, ok := clk.(clock.Real); ok {
		return deadline
	}
	remaining := deadline.Sub(clk.Now())
	if remaining <= 0 {
		return time.Now().Add(-time.Second)
	}
	return time.Now().Add(remaining)
}

// clientReadDeadlineState 缓存最近一次已下发的 socket 读截止，避免每消息重复系统调用；
// idle>0 表示该截止由空闲超时管理，idle<=0 表示认证绝对截止或显式清除。
type clientReadDeadlineState struct {
	conn     *websocket.Conn
	deadline time.Time
	idle     time.Duration
}

// storeReadDeadline 记录已下发给 conn 的读截止（nil 客户端忽略）。
func (c *Client) storeReadDeadline(conn *websocket.Conn, deadline time.Time, idle time.Duration) {
	if c == nil {
		return
	}
	c.readDeadlineCache.Store(&clientReadDeadlineState{conn: conn, deadline: deadline, idle: idle})
}

// refreshReadDeadline 应用读空闲超时；空闲超时禁用时清除读截止时间。
// 已认证路径每次读前都按 now+idle 重新下发读截止，保证有效空闲窗口始终是
// 最后读活动后的完整 idle，不再按缓存剩余阈值复用旧截止而缩短空闲窗口。
// 仅 idle<=0 的清除路径复用零截止缓存，避免重复下发清除调用。
func (c *Client) refreshReadDeadline(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	idle := c.idleTimeout()
	if idle > 0 {
		deadline := time.Now().Add(idle)
		_ = conn.SetReadDeadline(deadline)
		c.storeReadDeadline(conn, deadline, idle)
		return
	}
	cached := c.readDeadlineCache.Load()
	if cached != nil && cached.conn == conn && cached.idle <= 0 && cached.deadline.IsZero() {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	c.storeReadDeadline(conn, time.Time{}, 0)
}

// applyAuthReadDeadline 应用未认证阶段的绝对认证读截止；同一连接/截止去重。
func (c *Client) applyAuthReadDeadline(conn *websocket.Conn) {
	deadline := c.authReadDeadline()
	cached := c.readDeadlineCache.Load()
	if cached != nil && cached.conn == conn && cached.idle <= 0 && !cached.deadline.IsZero() && cached.deadline.Equal(deadline) {
		return
	}
	_ = conn.SetReadDeadline(deadline)
	c.storeReadDeadline(conn, deadline, 0)
}

// refreshReadDeadlineAfterControl 在收到 Ping/Pong 控制帧后刷新读截止：
// 已认证连接刷新空闲读截止；未认证阶段保持绝对认证截止，不被控制帧续期。
func (c *Client) refreshReadDeadlineAfterControl(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	if c.isAuth() {
		c.refreshReadDeadline(conn)
		return
	}
	c.applyAuthReadDeadline(conn)
}

// applyReadDeadlineBeforeRead 在每次读取前应用认证/空闲读截止时间。
func (c *Client) applyReadDeadlineBeforeRead(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	c.applyReadDeadlineBeforeReadAuth(conn, c.isAuth())
}

// applyReadDeadlineBeforeReadAuth 使用调用方已快照的认证状态应用读截止（避免重复读取认证状态）。
func (c *Client) applyReadDeadlineBeforeReadAuth(conn *websocket.Conn, auth bool) {
	if conn == nil {
		return
	}
	if auth {
		c.refreshReadDeadline(conn)
		return
	}
	// 未认证阶段使用独立绝对截止时间，成功读取/畸形帧/AUTH 未成功均不续期。
	c.applyAuthReadDeadline(conn)
}

// reciveData 接受。
func (c *Client) reciveData() {
	if c == nil {
		return
	}
	scope := &callbackScope{}
	c.readScope.Store(scope)
	defer func() {
		c.readScope.Store(nil)
		if r := recover(); r != nil {
			panicErr := panicToError(r)
			c.logPanic("Client.reciveData", r, debug.Stack())
			c.safeReportError(WS_READ_MESSAGE_ERROR, panicErr)
			_ = c.Close()
		}
	}()

	for {
		conn, status, auth := c.getConnStatusAuth()
		if c.isClosedStatus(status) || conn == nil {
			return
		}
		c.applyReadDeadlineBeforeReadAuth(conn, auth)

		// 循环读取数据
		messageType, data, err := conn.ReadMessage()
		if err != nil {
			c.handleReadErrorWithScope(err, scope)
			return
		}
		c.recordActivity()

		if !c.handleMessageWithScope(messageType, data, conn, scope) {
			return
		}
	}
}

// handleReadError 处理读取错误：合法 Close 帧触发 OnClose；1006 异常断开不伪造 Close 负载，
// 统一按读错误上报并清理连接。
func (c *Client) handleReadError(err error) {
	c.handleReadErrorWithScope(err, nil)
}

// handleReadErrorWithScope 在读协程复用 scope 下处理读错误：合法 Close 帧走对端关闭通知，其余错误上报并触发 Close。
func (c *Client) handleReadErrorWithScope(err error, scope *callbackScope) {
	var closeErr *websocket.CloseError
	isCloseErr := errors.As(err, &closeErr)
	if isCloseErr && closeErr.Code != websocket.CloseAbnormalClosure {
		if !c.isClosedStatus(c.getStatus()) {
			payload := websocket.FormatCloseMessage(closeErr.Code, closeErr.Text)
			c.notifyPeerCloseWithScope(payload, scope)
		}
		return
	}
	if !c.isClosedStatus(c.getStatus()) {
		if errors.Is(err, websocket.ErrReadLimit) {
			c.reportError(MESSAGE_TOO_LARGE, err)
		} else {
			c.reportError(WS_READ_MESSAGE_ERROR, err)
		}
	}
	_ = c.Close()
}

// maxMessageSize 获取单帧（完整帧含 4 字节头）上限。
func (c *Client) maxMessageSize() int64 {
	cfg := c.effectiveConfig()
	if cfg == nil {
		return 0
	}
	return cfg.MaxMessageSize
}

// notifyPeerClose 处理关闭帧：触发用户 OnClose 回调，并确保连接最终进入关闭状态，
// 即使自定义 OnClose 未调用 Close 也不遗留 CONNECTED。
func (c *Client) notifyPeerClose(data []byte) {
	c.notifyPeerCloseWithScope(data, nil)
}

// notifyPeerCloseWithScope 在复用 scope 下处理对端 Close 帧通知并确保连接收敛关闭。
func (c *Client) notifyPeerCloseWithScope(data []byte, scope *callbackScope) {
	if c.OnClose != nil {
		cbErr, panicErr := c.runCallbackErrWithGID("Client.OnClose", scope.goroutineID(), func() error {
			return c.OnClose(&data)
		})
		if panicErr != nil {
			cbErr = panicErr
		}
		if cbErr != nil {
			c.reportError(CLOSE_ERROR, cbErr)
		}
	}
	if !c.isClosedStatus(c.getStatus()) {
		_ = c.Close()
	}
}

// authCallbackResult 汇总 OnAuth 回调的错误与 panic 结果。
type authCallbackResult struct {
	cbErr    error
	panicErr error
}

// invokeAuth 在认证截止时间与有界并发约束下执行 OnAuth；超时后提前释放槽位并记录残留计数，
// 回调协程最终退出时再回收残留，避免不可控回调耗尽槽位。
func (c *Client) invokeAuth(s *Server, data *[]byte) (error, error) {
	sem, ok := s.acquireAuthSlot()
	if !ok {
		return fmt.Errorf("auth callback concurrency limit reached"), nil
	}
	combined := s.onConnectCombinedQuotaEnabled()
	deadline := c.ensureAuthDeadline()
	timer := c.clientHeartbeatClock().NewTimer(deadline.Sub(c.clientHeartbeatNow()))
	defer timer.Stop()
	done := make(chan authCallbackResult, 1)
	var slotReleased atomic.Bool
	var mu sync.Mutex
	finished := false
	abandoned := false
	go func() {
		scope := &callbackScope{}
		cbErr, panicErr := s.runServerCallbackErrWithGID("Server.OnAuth", scope.goroutineID(), func() error {
			return s.OnAuth(c, data)
		})
		res := authCallbackResult{cbErr: cbErr, panicErr: panicErr}
		mu.Lock()
		finished = true
		wasAbandoned := abandoned
		if wasAbandoned {
			// 超时分支已裁决并记入残留；回调退出时回收残留与合并配额。
			s.authResidual.Add(-1)
			if combined {
				s.authCombined.Add(-1)
			}
		}
		mu.Unlock()
		if wasAbandoned {
			return
		}
		// 先释放槽位再投递完成结果，保证调用方返回时容量已归还。
		releaseAuthSlot(sem, &slotReleased)
		if combined {
			s.authCombined.Add(-1)
		}
		done <- res
	}()
	select {
	case res := <-done:
		return res.cbErr, res.panicErr
	case <-timer.C():
		mu.Lock()
		if finished {
			// 完成已先行提交：读取已提交结果而非误报超时。
			mu.Unlock()
			res := <-done
			return res.cbErr, res.panicErr
		}
		abandoned = true
		s.authTimeouts.Add(1)
		s.authResidual.Add(1)
		mu.Unlock()
		releaseAuthSlot(sem, &slotReleased)
		return fmt.Errorf("auth deadline exceeded: %w", context.DeadlineExceeded), nil
	}
}

// releaseAuthSlot 幂等归还 OnAuth 并发槽位（回调完成与超时分支二选一归还）。
func releaseAuthSlot(sem chan struct{}, released *atomic.Bool) {
	if released.CompareAndSwap(false, true) {
		<-sem
	}
}

// reportMalformed 记录畸形帧并上报错误；策略由配置 MalformedFramePolicy 决定：
// v2 默认严格（""/"strict" 首帧畸形即关闭连接）；显式 "default" 达到连接级阈值 16 后
// 关闭连接；"lenient" 仅上报不因阈值关闭。
func (c *Client) reportMalformed(t EventError, err error) bool {
	c.malformedFrames.Add(1)
	c.reportError(t, err)
	policy := ""
	if cfg := c.effectiveConfig(); cfg != nil {
		policy = cfg.MalformedFramePolicy
	}
	switch policy {
	case "default":
		if c.malformedFrames.Load() >= defaultMaxMalformedFrames {
			_ = c.Close()
			return false
		}
		return true
	case "lenient":
		return true
	default:
		// "" 与 "strict" 均为 v2 默认严格策略：首个畸形帧即断开。
		_ = c.Close()
		return false
	}
}

// allowUnauthenticatedControlFrame 报告未认证阶段是否允许该应用层控制帧通过。
// 仅 opt-in unauth_control_frame_policy=allow_ping_pong 时放行 PING/PONG；
// 默认（""/"reject"）严格拒绝，HEARTBEAT 等其它类型始终拒绝。
func (c *Client) allowUnauthenticatedControlFrame(msgType ClientMessageType) bool {
	if msgType != PING && msgType != PONG {
		return false
	}
	cfg := c.effectiveConfig()
	return cfg != nil && cfg.UnauthControlFramePolicy == "allow_ping_pong"
}

// handleMessageWithScope 在读协程复用 scope 下分发文本/二进制/控制消息。
func (c *Client) handleMessageWithScope(messageType int, data []byte, conn *websocket.Conn, scope *callbackScope) bool {
	s := c.WSServer
	switch messageType {
	case websocket.BinaryMessage:
		msgType, payload, protocolErr, err := c.protocolState().decodeInbound(data, c.maxMessageSize())
		if err != nil {
			if protocolErr {
				et := DATA_SCHEMA_ERROR
				if errors.Is(err, ErrMessageTooLarge) {
					et = MESSAGE_TOO_LARGE
				}
				return c.reportMalformed(et, err)
			}
			if errors.Is(err, ErrMessageTooLarge) {
				c.reportError(MESSAGE_TOO_LARGE, err)
			} else {
				c.reportError(DATA_SCHEMA_ERROR, err)
			}
			// 畸形帧计入错误并断开连接，且不会刷新认证截止时间。
			_ = c.Close()
			return false
		}
		messageData := &ClientMessage{Type: msgType, Data: &payload, Message: &data}

		// 是否经过认证
		if !c.isAuth() {
			// 不经过认证不能发送非认证消息；opt-in allow_ping_pong 仅额外放行
			// 未认证 PING/PONG 应用层控制帧，HEARTBEAT 等其它帧仍关闭连接。
			if messageData.Type != AUTH && !c.allowUnauthenticatedControlFrame(messageData.Type) {
				args := []any{"client_id", c.ID}
				args = appendClientTraceLogArgs(args, c)
				args = append(args, logsample.KeepAttr())
				c.logger().Info("客户端未经过认证不能发送非认证消息", args...)
				// 关闭连接
				_ = c.Close()
				return false
			}
		}

		switch messageData.Type {
		case HEARTBEAT:
			// 心跳时间更新
			c.updateHartBeat()

			if c.OnHeartbeat != nil {
				cbErr, panicErr := c.runCallbackErrWithGID("Client.OnHeartbeat", scope.goroutineID(), func() error {
					return c.OnHeartbeat(messageData.Data)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					c.reportError(HEARTBEAT_ERROR, cbErr)
				}
			}

			return true
		case AUTH:
			if c.isAuth() {
				c.reportError(DATA_SCHEMA_ERROR, ErrAlreadyAuthenticated)
				_ = c.Close()
				return false
			}
			if s == nil || s.OnAuth == nil {
				c.reportError(AUTH_ERROR, newEventErrorWithCause(AUTH_ERROR, "auth handler is nil", ErrNotAuthenticated))
				_ = c.Close()
				return false
			}
			cbErr, panicErr := c.invokeAuth(s, messageData.Data)
			if panicErr != nil {
				cbErr = panicErr
			}
			// 回调返回后校验连接状态与认证截止时间，避免关闭后/超时后提交认证状态。
			if c.isClosedStatus(c.getStatus()) {
				c.SetAuth(false)
				return false
			}
			if c.authDeadlineExceeded() {
				c.SetAuth(false)
				c.reportError(AUTH_ERROR, fmt.Errorf("auth deadline exceeded: %w", context.DeadlineExceeded))
				_ = c.Close()
				return false
			}
			if cbErr != nil {
				c.reportError(AUTH_ERROR, cbErr)
				_ = c.Close()
				return false
			}
			// OnAuth 成功返回 nil 后框架保证认证状态一致（未显式 SetAuth 时自动置为 true），
			// 并重置心跳/认证完成时间。
			if !c.isAuth() {
				c.SetAuth(true)
			}
			c.updateHartBeat()
			if conn != nil {
				c.refreshReadDeadline(conn)
			}
			return true
		case PING:
			c.updateHartBeat()
			if c.OnPing != nil {
				cbErr, panicErr := c.runCallbackErrWithGID("Client.OnPing", scope.goroutineID(), func() error {
					return c.OnPing(messageData.Data)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					c.reportError(PING_ERROR, cbErr)
				}
			}
			c.refreshReadDeadlineAfterControl(conn)
			return true
		case PONG:
			c.updateHartBeat()
			c.refreshReadDeadlineAfterControl(conn)
			if c.OnPong != nil {
				cbErr, panicErr := c.runCallbackErrWithGID("Client.OnPong", scope.goroutineID(), func() error {
					return c.OnPong(messageData.Data)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					c.reportError(WS_READ_MESSAGE_ERROR, cbErr)
				}
			}
			return true
		case RES_CONNECT:
			if c.OnReConnect != nil {
				cbErr, panicErr := c.runCallbackErrWithGID("Client.OnReConnect", scope.goroutineID(), func() error {
					return c.OnReConnect(messageData.Data)
				})
				if panicErr != nil {
					cbErr = panicErr
				}
				if cbErr != nil {
					c.reportError(RECOVER_ERROR, cbErr)
				}
			}
			return true
		case SYS_MESSAGE:
			var payload []byte
			if messageData.Data != nil {
				payload = *messageData.Data
			}
			eventData, err := ParseEventMessage(payload)
			if err != nil {
				return c.reportMalformed(DATA_SCHEMA_ERROR, err)
			}
			if !eventNameAllowed(c.effectiveConfig(), eventData.EventName) {
				return c.reportMalformed(DATA_SCHEMA_ERROR, fmt.Errorf("%w: event name not allowed", ErrInvalidMessage))
			}

			if s != nil && s.OnEventMessage != nil {
				c.runInboundCallback("Server.OnEventMessage", scope.goroutineID(), func() error {
					return s.OnEventMessage(c, eventData)
				})
			} else if s != nil && s.OnSystemMessage != nil {
				c.runInboundCallback("Server.OnSystemMessage", scope.goroutineID(), func() error {
					return s.OnSystemMessage(c, eventData.EventName, &eventData.Data)
				})
			} else {
				c.reportError(UNSUPPORTED_MESSAGE_TYPE, fmt.Errorf("system message handler is nil: %s", eventData.EventName))
			}
			return true
		default:
			handler := s.currentBinaryHandler()
			if handler != nil {
				c.runInboundCallback("Server.OnBinaryMessage", scope.goroutineID(), func() error {
					return handler(uint32(messageData.Type), c, messageData.Data)
				})
			} else {
				c.reportError(UNKNOWN_MESSAGE_TYPE, fmt.Errorf("%w: binary message type %d has no handler", ErrEventNotFound, messageData.Type))
			}

			return true
		}
	case websocket.TextMessage:
		// 是否经过认证
		if !c.isAuth() {
			// 不经过认证不能发送非认证消息
			// 关闭连接
			_ = c.Close()
			return false
		}
		if maxSize := c.maxMessageSize(); maxSize > 0 && int64(len(data)) > maxSize {
			return c.reportMalformed(MESSAGE_TOO_LARGE, fmt.Errorf("%w: text frame size %d exceeds limit %d", ErrMessageTooLarge, len(data), maxSize))
		}

		eventData, err := ParseEventMessage(data)
		if err != nil {
			return c.reportMalformed(DATA_SCHEMA_ERROR, err)
		}
		if !eventNameAllowed(c.effectiveConfig(), eventData.EventName) {
			return c.reportMalformed(DATA_SCHEMA_ERROR, fmt.Errorf("%w: event name not allowed", ErrInvalidMessage))
		}

		if s != nil && s.OnEventMessage != nil {
			c.runInboundCallback("Server.OnEventMessage", scope.goroutineID(), func() error {
				return s.OnEventMessage(c, eventData)
			})
		} else if s != nil && s.OnTextMessage != nil {
			c.runInboundCallback("Server.OnTextMessage", scope.goroutineID(), func() error {
				return s.OnTextMessage(c, eventData.EventName, &eventData.Data)
			})
		} else {
			c.reportError(UNSUPPORTED_MESSAGE_TYPE, fmt.Errorf("text message handler is nil: %s", eventData.EventName))
		}

		return true
	case websocket.CloseMessage:
		c.notifyPeerCloseWithScope(data, scope)
		return false
	case websocket.PingMessage:
		// ping:客户端ping服务器
		if c.OnPing != nil {
			cbErr, panicErr := c.runCallbackErrWithGID("Client.OnPing", scope.goroutineID(), func() error {
				return c.OnPing(&data)
			})
			if panicErr != nil {
				cbErr = panicErr
			}
			if cbErr != nil {
				c.reportError(PING_ERROR, cbErr)
			}
		}
		// 心跳时间更新
		c.updateHartBeat()
		c.refreshReadDeadlineAfterControl(conn)
		return true
	case websocket.PongMessage:
		// pong: 服务器ping客户端,客户端pong信息给服务器
		if c.OnPong != nil {
			cbErr, panicErr := c.runCallbackErrWithGID("Client.OnPong", scope.goroutineID(), func() error {
				return c.OnPong(&data)
			})
			if panicErr != nil {
				cbErr = panicErr
			}
			if cbErr != nil {
				c.reportError(WS_READ_MESSAGE_ERROR, cbErr)
			}
		}
		// 心跳时间更新
		c.updateHartBeat()
		c.refreshReadDeadlineAfterControl(conn)
		return true
	default:
		return true
	}
}
