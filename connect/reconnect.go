package connect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clock"
)

var (
	// ErrReconnectClientClosed 表示自动重连客户端已停止。
	ErrReconnectClientClosed = errors.New("reconnect client is closed")
	// ErrReconnectNotConnected 表示当前没有可用连接。
	ErrReconnectNotConnected = errors.New("reconnect client is not connected")
	// ErrReconnectAuthFailed 表示认证准备失败，属于不可重试错误。
	// 注意：当前协议没有服务端 AUTH ack，服务端拒绝认证通常表现为连接被关闭，
	// 只能按短命连接消耗重试预算处理。认证帧网络写失败按可重试处理。
	ErrReconnectAuthFailed = errors.New("reconnect authentication failed")
	// ErrReconnectNotifyFull 表示终态通知槽位已满，无法在不丢弃终态事件的前提下继续创建会话或派发终态通知。
	ErrReconnectNotifyFull = errors.New("reconnect terminal notify slots are full")
)

// reconnectAuthError 标记不可重试的认证错误，并在 Unwrap 中保留原始错误。
type reconnectAuthError struct {
	detail string
	cause  error
}

// newReconnectAuthError 构造带详情与 cause 的重连认证错误。
func newReconnectAuthError(detail string, cause error) error {
	return &reconnectAuthError{detail: detail, cause: cause}
}

// Error 返回重连认证失败详情（nil 接收者回退默认哨兵文案）。
func (e *reconnectAuthError) Error() string {
	if e == nil {
		return ErrReconnectAuthFailed.Error()
	}
	if e.detail != "" && e.cause != nil {
		return "reconnect authentication failed: " + e.detail + ": " + e.cause.Error()
	}
	if e.cause != nil {
		return "reconnect authentication failed: " + e.cause.Error()
	}
	return ErrReconnectAuthFailed.Error()
}

// Unwrap 返回认证失败底层原因，保持 errors.Is/As 链。
func (e *reconnectAuthError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 支持按 ErrReconnectAuthFailed 哨兵匹配。
func (e *reconnectAuthError) Is(target error) bool {
	return target == ErrReconnectAuthFailed
}

const (
	// ReconnectSupervisorLegacy 保持既有重连/会话语义（默认）。
	ReconnectSupervisorLegacy = "legacy"
	// ReconnectSupervisorSupervisor 启用会话 generation/epoch fencing（opt-in）。
	ReconnectSupervisorSupervisor = "supervisor"
)

// validateReconnectSupervisorMode 校验重连 supervisor 模式；空值与 legacy 等价。
func validateReconnectSupervisorMode(mode string) error {
	switch mode {
	case "", ReconnectSupervisorLegacy, ReconnectSupervisorSupervisor:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("reconnect supervisor_mode must be \"\", %q or %q, got %q", ReconnectSupervisorLegacy, ReconnectSupervisorSupervisor, mode))
	}
}

const (
	defaultReconnectMinBackoff     = 500 * time.Millisecond
	defaultReconnectMaxBackoff     = 30 * time.Second
	defaultReconnectMultiplier     = 2.0
	defaultReconnectJitter         = 0.3
	defaultReconnectStableDuration = 30 * time.Second
	defaultReconnectCloseWait      = 5 * time.Second
	maxNotifyQueue                 = 256
	defaultTerminalNotifyQueueSize = 64
	maxTerminalNotifyQueueSize     = 4096
	startIdle                      = 0
	startStarting                  = 1
	startStarted                   = 2
)

// reconnectStartAttempt 表示一次重连启动尝试的结果同步对象。
type reconnectStartAttempt struct {
	done chan struct{}
	err  error
}

// notifyItem 是重连回调通知队列中的单个回调项。
type notifyItem struct {
	fn       func()
	terminal bool
	seq      uint64
}

// ReconnectConfig 自动重连客户端配置。
type ReconnectConfig struct {
	// Client 底层连接配置。
	Client ClientConfig
	// AuthData 每次连接成功后发送的认证数据；为空表示不发送（无认证模式）。
	AuthData []byte
	// AuthProvider 每次连接成功后动态生成认证数据；优先于 AuthData。
	// AuthProvider 返回错误属于不可重试错误：立即停止重连并触发 OnReconnectFailed。
	AuthProvider func() ([]byte, error)
	// MinBackoff 首次重试等待时间，<=0 使用默认 500ms。
	MinBackoff time.Duration
	// MaxBackoff 最大重试等待时间，<=0 使用默认 30s。
	MaxBackoff time.Duration
	// Multiplier 退避倍数，<=1 使用默认 2。
	Multiplier float64
	// Jitter 抖动比例，语义如下：
	//   0     使用默认 0.3（默认启用抖动，避免重连风暴）
	//   < 0   显式关闭抖动
	//   (0,1] 使用配置值
	//   > 1   按 1 处理
	Jitter float64
	// StableDuration 建连后至少稳定存活该时长，后续断线才重置重试次数与退避；
	// <=0 使用默认 30s。未达到稳定期即断开的短命连接仍消耗 MaxRetries 重试预算。
	StableDuration time.Duration
	// MaxRetries 最大重试次数，<=0 表示不限制。
	// 失败回调中的 attempt 为实际失败/消耗的尝试次数，不会出现 MaxRetries+1。
	MaxRetries int
	// OnReconnect 建连成功并已发送认证帧后异步回调，attempt 从 1 开始（稳定期后重置）。
	// 当前协议没有服务端 AUTH ack，该回调不代表服务端已经接受认证。
	// 回调在独立通知协程中执行，可在回调内安全调用 Close。
	OnReconnect func(attempt int)
	// OnReconnectFailed 重试耗尽或遇到不可重试失败（如 AuthProvider 返回错误）时异步回调；
	// attempt 为实际失败尝试次数，err 保留脱敏后的原始错误。
	// 主动 Close 或 ctx 取消不会触发该回调。回调内可安全调用 Close。
	OnReconnectFailed func(attempt int, err error)
	// TerminalNotifyQueueSize 终态通知（OnClose/OnReconnectFailed）独立有界槽位容量，
	// 0 使用默认 64，允许范围 1..4096；普通通知固定容量 256。
	TerminalNotifyQueueSize int
	// CloseTimeout Close/CloseContext 等待重连循环与通知协程退出上限，<=0 使用默认 5s。
	CloseTimeout time.Duration
	// Outbox 可选的断线期有界内存 outbox 配置（默认关闭，显式 opt-in；至少一次语义）。
	Outbox OutboxConfig
	// SupervisorMode 重连会话代际管理模式：""/"legacy" 保持既有语义；
	// "supervisor" opt-in 为每次会话分配递增 generation 并屏蔽旧会话迟到回调/错误。
	SupervisorMode string
	// Logger 可选日志器；为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// clock 可选时间源，用于重连退避等待与稳定期计时；nil 时使用真实时间。
	// 仅影响重连逻辑时间，拨号/I/O deadline 等真实网络超时仍使用系统时钟。
	clock clock.Clock
}

// ReconnectClient 维护稳定逻辑客户端，底层连接断开后按指数退避自动重连。
//
// 生命周期：NewReconnectClient 只完成配置校验与对象构造，不拨号、不发送认证、不监听；
// 调用方在通过 On/SetOn... 注册事件与回调后调用 Start() 建立初始连接并启动重连循环。
//
// 行为说明：
//   - 事件订阅使用动态代理查表，On/Off 在断线期间修改也会对下一次连接立即生效；
//   - 显式 Close 或 ctx 取消会触发用户 SetOnClose（若当前存在已连接会话）一次，与远端关闭一致；
//   - 断线/重连期间 Current 返回 nil，Send 返回 ErrReconnectNotConnected，断线期间的业务消息
//     不会缓存或补发，需要业务层自行重发；
//   - OnReconnect/OnReconnectFailed/OnClose 用户回调异步派发，回调内调用 Close 不会死锁；
//   - 当前实现不发送也不依赖 RES_CONNECT 协议，不会恢复服务端分配的客户端 ID、空间关系、
//     订阅状态或未发送消息；ClientConfig.ID 仅是本地标识，重连后服务端连接 ID 可能变化，
//     相关状态需要业务通过认证/业务协议自行恢复。
type ReconnectClient struct {
	ctx       context.Context
	parentCtx context.Context
	cancel    context.CancelFunc
	conf      ReconnectConfig

	// 会话配置不可变快照：Dialer/TLS/握手头已在 NewReconnectClient 构造时深拷贝，快照在首次
	// 建连时生成并在后续重连会话间复用；边界：首次建连后修改 URL/Dialer/证书均不会生效，
	// 配置/证书热更新需重建 ReconnectClient。
	sessionConfigOnce sync.Once
	sessionConfig     *preparedClientConfig
	sessionConfigErr  error

	mu                     sync.Mutex
	current                *ClientConnect
	events                 map[string]ws.ClientEvent
	onBinary               func(messageType uint32, client *ClientConnect, message *[]byte) error
	onError                func(err ws.EventError, em error)
	onClose                func(id int64, name string) error
	stopped                bool
	stoppedAtomic          atomic.Bool
	ctxCanceled            atomic.Bool
	userClosed             atomic.Bool
	startState             int
	startAttempt           *reconnectStartAttempt
	closeNotified          bool
	closed                 chan struct{}
	closeOnce              sync.Once
	reconnectWg            sync.WaitGroup
	reconnectWaitOnce      sync.Once
	reconnectWaitDone      chan struct{}
	stopCloseDone          chan struct{}
	reconnectGID           atomic.Uint64
	sendAuthData           func(client *ClientConnect, data *[]byte) error
	randFloat              func() float64
	reportMu               sync.Mutex
	reportGID              atomic.Uint64
	droppedErrors          atomic.Uint64
	notifyMu               sync.Mutex
	notifyQueue            []notifyItem // 普通通知固定容量环形队列（len=maxNotifyQueue）
	notifyHead             int
	notifyNormalCount      int
	notifyTerminalQueue    []notifyItem // 终态通知独立有界环形队列
	notifyTerminalHead     int
	notifyTerminalCount    int
	notifyTerminalInflight int // 已预留/已入队/执行中的终态槽位总数
	notifySessionReserved  map[*ClientConnect]struct{}
	notifySeq              uint64
	notifySlotWait         chan struct{}
	notifyWake             chan struct{}
	notifyStop             chan struct{}
	notifyStarted          bool
	notifyClosed           bool
	notifyDone             chan struct{}
	notifyDoneOnce         sync.Once
	notifyDropped          uint64
	notifyBackpressure     uint64
	notifyGID              atomic.Uint64
	stopNotifyErr          error
	outbox                 *disconnectOutbox
	generation             atomic.Uint64
	activeGeneration       atomic.Uint64
}

// normalizeReconnectConfig 填充重连配置默认值并限制取值范围。
func normalizeReconnectConfig(conf *ReconnectConfig) {
	if conf.MinBackoff <= 0 {
		conf.MinBackoff = defaultReconnectMinBackoff
	}
	if conf.MaxBackoff <= 0 {
		conf.MaxBackoff = defaultReconnectMaxBackoff
	}
	if conf.MaxBackoff < conf.MinBackoff {
		conf.MaxBackoff = conf.MinBackoff
	}
	if conf.Multiplier <= 1 {
		conf.Multiplier = defaultReconnectMultiplier
	}
	switch {
	case conf.Jitter < 0:
		conf.Jitter = 0
	case conf.Jitter == 0:
		conf.Jitter = defaultReconnectJitter
	case conf.Jitter > 1:
		conf.Jitter = 1
	}
	if conf.StableDuration <= 0 {
		conf.StableDuration = defaultReconnectStableDuration
	}
	if conf.CloseTimeout <= 0 {
		conf.CloseTimeout = defaultReconnectCloseWait
	}
	if conf.TerminalNotifyQueueSize <= 0 {
		conf.TerminalNotifyQueueSize = defaultTerminalNotifyQueueSize
	}
	if conf.AuthData != nil {
		conf.AuthData = append([]byte(nil), conf.AuthData...)
	}
	if conf.Client.EventNameWhitelist != nil {
		conf.Client.EventNameWhitelist = append([]string(nil), conf.Client.EventNameWhitelist...)
	}
	if conf.Client.HandshakeHeader != nil {
		conf.Client.HandshakeHeader = conf.Client.HandshakeHeader.Clone()
	}
	conf.Client.TLSClientConfig = cloneTLSConfig(conf.Client.TLSClientConfig)
	if conf.Client.Dialer != nil {
		dialer := *conf.Client.Dialer
		if dialer.Subprotocols != nil {
			dialer.Subprotocols = append([]string(nil), dialer.Subprotocols...)
		}
		dialer.TLSClientConfig = cloneTLSConfig(dialer.TLSClientConfig)
		conf.Client.Dialer = &dialer
	}
	applyClientLogSampleDefaults(&conf.Client)
	wrapReconnectLoggers(conf)
}

// NewReconnectClient 构造自动重连客户端；不拨号也不启动监听，需在注册事件后调用 Start()。
func NewReconnectClient(ctx context.Context, conf ReconnectConfig) (*ReconnectClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if conf.Client.ConnectUrl == "" {
		return nil, configError(ws.ErrorCodeInvalidArgument, "reconnect client connect url is empty")
	}
	parsedURL, err := url.Parse(conf.Client.ConnectUrl)
	if err != nil {
		return nil, configError(ws.ErrorCodeInvalidArgument, "reconnect client connect url is invalid")
	}
	if (parsedURL.Scheme != "ws" && parsedURL.Scheme != "wss") || parsedURL.Host == "" {
		return nil, configError(ws.ErrorCodeInvalidArgument, "reconnect client connect url must use ws/wss scheme with host")
	}
	if err := validateRequireTLS(&conf.Client); err != nil {
		return nil, err
	}
	if err := validateTraceparent(&conf.Client); err != nil {
		return nil, err
	}
	if err := validateMalformedFramePolicy(&conf.Client); err != nil {
		return nil, err
	}
	if err := validateClientLogSampleConfig(&conf.Client); err != nil {
		return nil, err
	}
	if err := validateProtocolConfig(&conf.Client); err != nil {
		return nil, err
	}
	writeTimeout := conf.Client.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	if err := validateWriteEngineMode(conf.Client.WriteEngineMode); err != nil {
		return nil, err
	}
	if err := validateAuthGateMode(conf.Client.AuthGateMode); err != nil {
		return nil, err
	}
	if err := validateWriteBatchMode(conf.Client.WriteBatchMode); err != nil {
		return nil, err
	}
	sendQueueCfg, err := normalizeSendQueueConfig(conf.Client.SendQueue, writeTimeout)
	if err != nil {
		return nil, err
	}
	conf.Client.SendQueue = sendQueueCfg
	if math.IsNaN(conf.Multiplier) || math.IsInf(conf.Multiplier, 0) {
		return nil, configError(ws.ErrorCodeInvalidArgument, "reconnect multiplier must be a finite number")
	}
	if math.IsNaN(conf.Jitter) || math.IsInf(conf.Jitter, 0) {
		return nil, configError(ws.ErrorCodeInvalidArgument, "reconnect jitter must be a finite number")
	}
	if conf.TerminalNotifyQueueSize < 0 || conf.TerminalNotifyQueueSize > maxTerminalNotifyQueueSize {
		return nil, configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("terminal notify queue size must be between 1 and %d, got %d", maxTerminalNotifyQueueSize, conf.TerminalNotifyQueueSize))
	}
	whitelist, err := normalizeEventNameWhitelist(conf.Client.EventNameWhitelist)
	if err != nil {
		return nil, err
	}
	conf.Client.EventNameWhitelist = whitelist
	if err := normalizeOutboxConfig(&conf.Outbox); err != nil {
		return nil, err
	}
	if err := validateReconnectSupervisorMode(conf.SupervisorMode); err != nil {
		return nil, err
	}
	normalizeReconnectConfig(&conf)

	parent := ctx
	ctx, cancel := context.WithCancel(parent)
	var outbox *disconnectOutbox
	if conf.Outbox.Enabled {
		outbox = newDisconnectOutbox(conf.Outbox)
	}
	rc := &ReconnectClient{
		ctx:       ctx,
		parentCtx: parent,
		cancel:    cancel,
		conf:      conf,
		events:    make(map[string]ws.ClientEvent),
		closed:    make(chan struct{}),
		outbox:    outbox,
	}
	context.AfterFunc(parent, func() {
		rc.ctxCanceled.Store(true)
		rc.stop()
	})
	return rc, nil
}

// logger 返回重连客户端日志器；nil 回退默认日志器。
func (c *ReconnectClient) logger() *slog.Logger {
	if c == nil {
		return slog.Default()
	}
	if c.conf.Logger != nil {
		return c.conf.Logger
	}
	if c.conf.Client.Logger != nil {
		return c.conf.Client.Logger
	}
	return slog.Default()
}

// Start 建立初始连接并在完成内部回调绑定后启动监听与重连循环；幂等。
// 并发调用会等待首个 Start 的建连结果并返回同一错误；认证错误会永久停止实例，
// 瞬时网络/建连失败保留可重试状态，调用方可再次 Start。
func (c *ReconnectClient) Start() error {
	if c == nil {
		return ErrReconnectClientClosed
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return ErrReconnectClientClosed
	}
	switch c.startState {
	case startStarting:
		attempt := c.startAttempt
		c.mu.Unlock()
		if attempt != nil {
			<-attempt.done
			return attempt.err
		}
		return ErrReconnectClientClosed
	case startStarted:
		c.mu.Unlock()
		return nil
	}
	attempt := &reconnectStartAttempt{done: make(chan struct{})}
	c.startAttempt = attempt
	c.startState = startStarting
	c.mu.Unlock()

	err := c.doStart()

	c.mu.Lock()
	if err == nil {
		c.startState = startStarted
	} else {
		c.startState = startIdle
	}
	attempt.err = err
	c.mu.Unlock()
	close(attempt.done)
	return err
}

// doStart 执行首个会话建连并启动重连循环。
func (c *ReconnectClient) doStart() error {
	client, closedCh, err := c.connectSession()
	if err != nil {
		if c.canceledByParent() {
			if ctxErr := safeContextErr(c.ctx); ctxErr != nil {
				return ctxErr
			}
		}
		if errors.Is(err, ErrReconnectAuthFailed) {
			c.stop()
			return err
		}
		if c.isStopped() || c.stoppedOrDone() {
			return ErrReconnectClientClosed
		}
		// 瞬时网络/建连失败不永久停止，允许调用方再次 Start。
		return err
	}
	if !c.adoptSession(client) {
		if c.canceledByParent() {
			if ctxErr := safeContextErr(c.ctx); ctxErr != nil {
				return ctxErr
			}
		}
		return ErrReconnectClientClosed
	}
	client.Listen()
	go c.reconnectLoop(closedCh)
	return nil
}

// preparedSessionConfig 返回跨重连续航的不可变会话配置快照；Dialer/TLS/握手头在
// ReconnectClient 构造时已深拷贝，首次建连生成快照后跨会话复用；首次建连后修改
// URL/Dialer/证书需构造新的 ReconnectClient 才会生效。
func (c *ReconnectClient) preparedSessionConfig() (*preparedClientConfig, error) {
	c.sessionConfigOnce.Do(func() {
		base := c.conf.Client
		if base.Logger == nil && c.conf.Logger != nil {
			base.Logger = c.conf.Logger
		}
		c.sessionConfig, c.sessionConfigErr = prepareClientSessionConfig(&base)
	})
	return c.sessionConfig, c.sessionConfigErr
}

// connectSession 创建一个底层连接、绑定回调并发送认证，但不启动读取循环；
// 异步发送队列会在返回前预留启动单写 worker（就绪），调用方安装当前会话并通过 Listen
// 启动读取循环，避免事件在安装前到达丢失且保证 current 可见后可立即 Send。
func (c *ReconnectClient) connectSession() (*ClientConnect, <-chan error, error) {
	var auth []byte
	var err error
	// NoAuth=true 优先于 AuthData/AuthProvider：不生成也不发送 AUTH 帧。
	if !c.conf.Client.NoAuth {
		// 先获取认证数据，避免认证提供者失败时仍反复建立底层连接。
		auth, err = c.authPayload()
		if err != nil {
			return nil, nil, newReconnectAuthError("auth provider", redactError(err, c.conf.Client.ConnectUrl))
		}
	}
	// 创建新会话前预留一个终态槽位，保证该会话后续的 OnClose 终态通知始终有界且不丢失；
	// 槽位不足时在锁外返回明确错误，由调用方背压等待或停止重连。
	if err := c.reserveSessionTerminalSlot(); err != nil {
		return nil, nil, err
	}
	sessionClosed := make(chan error, 1)
	prep, err := c.preparedSessionConfig()
	if err != nil {
		c.releaseUnboundTerminalSlot()
		return nil, nil, err
	}
	client, err := newWebSocketClientWithPrepared(c.ctx, prep, c.conf.Client.NoAuth || len(auth) == 0, nil)
	if err != nil {
		c.releaseUnboundTerminalSlot()
		return nil, nil, err
	}
	c.bindSessionTerminalSlot(client)
	client.sessionGeneration.Store(c.nextSessionGeneration())

	// 事件表通过动态代理解析，安装新会话与 On/Off 无需事件快照，避免竞态。
	client.eventResolver = c.resolveEvent

	client.SetOnClose(func(id int64, name string) error {
		c.mu.Lock()
		if c.supervisorEnabled() {
			gen := client.sessionGeneration.Load()
			if gen == 0 || gen != c.activeGeneration.Load() || (c.current != nil && c.current != client) {
				c.releaseSessionTerminalSlot(client)
				c.mu.Unlock()
				return nil
			}
		}
		wasCurrent := c.current == client
		if wasCurrent {
			c.current = nil
		}
		handler := c.onClose
		dispatch := false
		if wasCurrent && !c.closeNotified {
			c.closeNotified = true
			dispatch = true
		}
		var notifyErr error
		var notifyLog notifyLogEvent
		if dispatch && handler != nil {
			// 与 stop 的状态切换在同一同步域（c.mu -> notifyMu）内完成入队，
			// 避免远端关闭与显式 stop 竞态导致 OnClose 丢失或重复；会话预留槽位保证终态不丢。
			notifyLog, notifyErr = c.enqueueTerminalForSessionLocked(client, func() {
				c.runCloseHandler(handler, id, name)
			})
		} else {
			c.releaseSessionTerminalSlot(client)
		}
		c.mu.Unlock()
		// 先更新内部状态并通知重连循环，再异步派发用户回调。
		reason := client.closeReasonValue()
		select {
		case sessionClosed <- reason:
		default:
		}
		notifyLog.emit(c.logger())
		return notifyErr
	})

	client.SetOnBinaryMessage(func(messageType uint32, session *ClientConnect, message *[]byte) error {
		if !c.isCurrentSessionGeneration(session) {
			return nil
		}
		c.mu.Lock()
		handler := c.onBinary
		c.mu.Unlock()
		if handler == nil {
			return nil
		}
		// 不在此处 recover，让 panic 交给会话侧 safeInvokeErr 统一分类为 RECOVER_ERROR。
		return handler(messageType, session, message)
	})
	client.SetOnError(func(err ws.EventError, em error) {
		if !c.isCurrentSessionGeneration(client) {
			return
		}
		// 会话异步错误通知 worker 内直接同步派发会让用户 OnError 重入 Close 命中
		// asyncNotifyGID 而返回 ErrCloseInProgress，导致底层连接未关闭；改由 reconnect
		// 自己的 notifier 派发，保证回调内 Close 可正常完成会话关闭。
		if gid := currentGoroutineID(); gid != 0 && client.asyncNotifyGID.Load() == gid {
			c.enqueueNotify(func() {
				c.reportError(err, em)
			}, false, false)
			return
		}
		c.reportError(err, em)
	})

	if len(auth) > 0 {
		stopWatch := context.AfterFunc(c.ctx, func() {
			_ = client.Close()
		})
		err := c.sendAuthSession(client, &auth)
		stopWatch()
		if err != nil {
			c.closeSessionAndReleaseSlot(client)
			// 认证帧写失败通常是瞬时网络错误，按可重试错误返回。
			return nil, nil, redactError(err, c.conf.Client.ConnectUrl)
		}
	}
	// 在调用方发布 current / 触发重连通知前使异步发送队列就绪；仅启动单写 worker，
	// 不启动读取循环，保持事件代理绑定完整且不丢失初始事件（同步模式为 no-op）。
	client.prepareAsyncSend()
	return client, sessionClosed, nil
}

// runCloseHandler 安全执行 OnClose 回调并隔离 panic。
func (c *ReconnectClient) runCloseHandler(handler func(int64, string) error, id int64, name string) {
	_, cbErr := safeInvokeErr(c.logger(), "ReconnectClient.OnClose", func() error {
		return handler(id, name)
	})
	if cbErr != nil {
		c.reportError(ws.CLOSE_ERROR, cbErr)
	}
}

// resolveEvent 动态解析事件回调，供每个会话代理查询最新事件表。
func (c *ReconnectClient) resolveEvent(eventName string) *ws.ClientEvent {
	if c == nil || eventName == "" {
		return nil
	}
	c.mu.Lock()
	event := c.events[eventName]
	c.mu.Unlock()
	if event == nil {
		return nil
	}
	return &event
}

// sendAuthSession 发送认证数据，便于测试注入发送失败场景。
func (c *ReconnectClient) sendAuthSession(client *ClientConnect, data *[]byte) error {
	if c.sendAuthData != nil {
		return c.sendAuthData(client, data)
	}
	return client.SendAuthData(data)
}

// authPayload 获取本次连接使用的认证数据；AuthProvider panic 被隔离为错误。
func (c *ReconnectClient) authPayload() ([]byte, error) {
	if c.conf.AuthProvider != nil {
		var data []byte
		_, cbErr := safeInvokeErr(c.logger(), "ReconnectConfig.AuthProvider", func() error {
			d, err := c.conf.AuthProvider()
			if err == nil {
				data = d
			}
			return err
		})
		if cbErr != nil {
			return nil, cbErr
		}
		return append([]byte(nil), data...), nil
	}
	if len(c.conf.AuthData) == 0 {
		return nil, nil
	}
	// AuthData 在构造时已深拷贝且只读，发送路径只读不保留，可直接复用避免每次重连重复分配。
	return c.conf.AuthData, nil
}

// isCtxDone 报告重连上下文是否已结束。
func (c *ReconnectClient) isCtxDone() bool {
	if c == nil || c.ctx == nil {
		return false
	}
	select {
	case <-c.ctx.Done():
		return true
	default:
		return false
	}
}

// canceledByParent 返回调用方传入的父上下文是否已取消（区别于内部 stop 主动取消的子 ctx）。
func (c *ReconnectClient) canceledByParent() bool {
	if c == nil {
		return false
	}
	if c.ctxCanceled.Load() {
		return true
	}
	if c.parentCtx != nil {
		select {
		case <-c.parentCtx.Done():
			return true
		default:
		}
	}
	return false
}

// stoppedOrDone 报告客户端是否已停止、上下文结束或用户关闭。
func (c *ReconnectClient) stoppedOrDone() bool {
	return c.isStopped() || c.isCtxDone() || c.userClosed.Load()
}

// stopIfCtxDone 在上下文已结束时触发停止。
func (c *ReconnectClient) stopIfCtxDone() {
	if c.isCtxDone() {
		c.stop()
	}
}

// reconnectLoop 等待连接关闭后按退避策略重连。
func (c *ReconnectClient) reconnectLoop(initialClosed <-chan error) {
	gid := currentGoroutineID()
	clk := c.clock()
	c.reconnectGID.Store(gid)
	defer func() {
		c.reconnectGID.Store(0)
		c.reconnectWg.Done()
	}()
	closedCh := initialClosed
	attempt := 0
	var lastErr error
	var connectedAt time.Time
	for {
		select {
		case <-c.ctx.Done():
			c.stop()
			return
		case reason := <-closedCh:
			if reason != nil {
				lastErr = reason
			}
		}
		if c.stoppedOrDone() {
			c.stopIfCtxDone()
			return
		}
		// 只有连接稳定存活达到最小稳定期后才重置重试预算和退避。
		if !connectedAt.IsZero() && clk.Since(connectedAt) >= c.conf.StableDuration {
			attempt = 0
			lastErr = nil
		}
		connectedAt = time.Time{}

		for {
			if c.conf.MaxRetries > 0 && attempt >= c.conf.MaxRetries {
				c.failReconnect(attempt, lastErr)
				return
			}
			attempt++
			delay := c.reconnectDelay(attempt)
			if sched := c.conf.Client.TimerScheduler; sched != nil {
				wait := sched.Schedule(delay, nil)
				select {
				case <-c.ctx.Done():
					wait.Stop()
					c.stop()
					return
				case <-wait.Done():
				}
			} else {
				timer := clk.NewTimer(delay)
				select {
				case <-c.ctx.Done():
					timer.Stop()
					c.stop()
					return
				case <-timer.C():
				}
			}
			if c.stoppedOrDone() {
				c.stopIfCtxDone()
				return
			}

			client, nextClosed, err := c.connectSession()
			if err != nil {
				if c.stoppedOrDone() {
					c.stopIfCtxDone()
					return
				}
				if errors.Is(err, ErrReconnectNotifyFull) {
					// 终态槽位背压：锁外等待槽位释放或 ctx/stop 取消，不丢弃终态也不无限重试。
					if !c.waitForTerminalSlot() {
						c.stopIfCtxDone()
						return
					}
					attempt--
					continue
				}
				lastErr = err
				args := []any{"attempt", attempt, "error", redactLogError(err, c.conf.Client.ConnectUrl)}
				args = append(args, clientConfigTraceArgs(&c.conf.Client)...)
				safeLogError(c.logger(), "reconnect attempt failed", args...)
				if errors.Is(err, ErrReconnectAuthFailed) {
					cause := err
					var authErr *reconnectAuthError
					if errors.As(err, &authErr) && authErr.cause != nil {
						cause = authErr.cause
					}
					c.failReconnect(attempt, cause)
					return
				}
				continue
			}
			if !c.setCurrent(client) {
				c.closeSessionAndReleaseSlot(client)
				c.stopIfCtxDone()
				return
			}
			client.Listen()
			if c.outbox != nil {
				if err := c.outbox.flush(client); err != nil {
					safeLogError(c.logger(), "reconnect outbox flush failed", "error", redactLogError(err, c.conf.Client.ConnectUrl))
				}
			}
			connectedAt = clk.Now()
			// 成功建连后清空旧的拨号错误，避免耗尽时误报历史原因。
			lastErr = nil
			c.fireOnReconnect(attempt)
			closedCh = nextClosed
			break
		}
	}
}

// fireOnReconnect 异步派发重连成功回调，隔离 panic；与停止/取消检查在 c.mu 同步域完成入队。
func (c *ReconnectClient) fireOnReconnect(attempt int) {
	handler := c.conf.OnReconnect
	if handler == nil {
		return
	}
	c.mu.Lock()
	if c.stopped || c.isCtxDone() {
		c.mu.Unlock()
		return
	}
	logEv, _ := c.enqueueNotifyLocked(func() {
		if c.stoppedOrDone() {
			return
		}
		handler(attempt)
	}, false, false)
	c.mu.Unlock()
	logEv.emit(c.logger())
}

// enqueueCallback 将用户回调放入独立通知队列，避免阻塞重连循环或导致 Close 自等待。
func (c *ReconnectClient) enqueueCallback(fn func()) {
	c.enqueueCallbackWith(fn, false)
}

// enqueueCallbackWith 将回调压入通知队列并按需唤醒通知 worker。
func (c *ReconnectClient) enqueueCallbackWith(fn func(), allowStopped bool) {
	if c == nil || fn == nil {
		return
	}
	c.mu.Lock()
	logEv, _ := c.enqueueNotifyLocked(fn, allowStopped, false)
	c.mu.Unlock()
	logEv.emit(c.logger())
}

// enqueueNotify 将回调放入通知队列；终态回调（terminal=true）进入独立有界槽位队列，
// 槽位满时返回 ErrReconnectNotifyFull 并累加背压计数，不会静默合并或无限 append。
// 可传入 c.mu 持有时调用，锁顺序固定为 c.mu -> notifyMu。
func (c *ReconnectClient) enqueueNotify(fn func(), allowStopped bool, terminal bool) {
	if c == nil || fn == nil {
		return
	}
	c.mu.Lock()
	logEv, _ := c.enqueueNotifyLocked(fn, allowStopped, terminal)
	c.mu.Unlock()
	logEv.emit(c.logger())
}

// enqueueNotifyLocked 在持有 c.mu 时入队通知，保证 stopped/notifyClosed 判定与入队处于同一锁域。
// 日志决策信息通过返回值交给调用方在解锁后输出，避免持锁写日志。
func (c *ReconnectClient) enqueueNotifyLocked(fn func(), allowStopped bool, terminal bool) (notifyLogEvent, error) {
	if c == nil || fn == nil {
		return notifyLogEvent{}, nil
	}
	c.notifyMu.Lock()
	if !allowStopped && c.stopped {
		c.notifyMu.Unlock()
		return notifyLogEvent{}, nil
	}
	if c.notifyClosed {
		c.notifyMu.Unlock()
		return notifyLogEvent{}, nil
	}
	if terminal {
		ok, logEv := c.tryAcquireTerminalSlotLocked()
		if !ok {
			c.notifyMu.Unlock()
			return logEv, ErrReconnectNotifyFull
		}
		c.pushTerminalLocked(notifyItem{fn: fn})
	} else {
		logEv := c.pushNormalLocked(notifyItem{fn: fn})
		wake := c.startNotifierLocked()
		c.notifyMu.Unlock()
		select {
		case wake <- struct{}{}:
		default:
		}
		return logEv, nil
	}
	wake := c.startNotifierLocked()
	c.notifyMu.Unlock()
	// 非阻塞唤醒在锁外发送，避免持锁等待。
	select {
	case wake <- struct{}{}:
	default:
	}
	return notifyLogEvent{}, nil
}

// enqueueTerminalForSessionLocked 将某会话的终态 OnClose 入队；调用方必须持有 c.mu。
// 优先消费该会话在建连前预留的槽位，因此正常路径不会因普通通知或终态拥塞而失败。
func (c *ReconnectClient) enqueueTerminalForSessionLocked(client *ClientConnect, fn func()) (notifyLogEvent, error) {
	if c == nil || fn == nil {
		return notifyLogEvent{}, nil
	}
	c.notifyMu.Lock()
	reserved := false
	if c.notifySessionReserved != nil {
		if _, ok := c.notifySessionReserved[client]; ok {
			delete(c.notifySessionReserved, client)
			reserved = true
		}
	}
	if c.notifyClosed {
		if reserved {
			c.releaseTerminalSlotLocked()
		}
		c.notifyMu.Unlock()
		return notifyLogEvent{}, nil
	}
	if !reserved {
		ok, logEv := c.tryAcquireTerminalSlotLocked()
		if !ok {
			c.notifyMu.Unlock()
			return logEv, ErrReconnectNotifyFull
		}
	}
	c.pushTerminalLocked(notifyItem{fn: fn})
	wake := c.startNotifierLocked()
	c.notifyMu.Unlock()
	select {
	case wake <- struct{}{}:
	default:
	}
	return notifyLogEvent{}, nil
}

// 普通通知固定容量环形队列：入队/出队/满时淘汰最旧项均为 O(1)，不扫描搬移。
func (c *ReconnectClient) ensureNormalRingLocked() {
	if len(c.notifyQueue) != maxNotifyQueue {
		c.notifyQueue = make([]notifyItem, maxNotifyQueue)
		c.notifyHead = 0
		c.notifyNormalCount = 0
	}
}

// pushNormalLocked 在锁内压入普通通知队列并返回日志事件。
func (c *ReconnectClient) pushNormalLocked(item notifyItem) notifyLogEvent {
	item.terminal = false
	item.seq = c.nextNotifySeqLocked()
	c.ensureNormalRingLocked()
	if c.notifyNormalCount == maxNotifyQueue {
		idx := c.notifyHead
		c.notifyQueue[idx] = item
		c.notifyHead = (idx + 1) % maxNotifyQueue
		return notifyLogEvent{dropped: c.recordNotifyDropLocked()}
	}
	tail := (c.notifyHead + c.notifyNormalCount) % maxNotifyQueue
	c.notifyQueue[tail] = item
	c.notifyNormalCount++
	return notifyLogEvent{}
}

// popNormalLocked 在锁内弹出普通通知队列项。
func (c *ReconnectClient) popNormalLocked() (notifyItem, bool) {
	if c.notifyNormalCount == 0 {
		return notifyItem{}, false
	}
	idx := c.notifyHead
	item := c.notifyQueue[idx]
	c.notifyQueue[idx] = notifyItem{}
	c.notifyHead = (idx + 1) % maxNotifyQueue
	c.notifyNormalCount--
	return item, true
}

// terminalNotifyCapacityLocked 返回生效的终端通知容量。
func (c *ReconnectClient) terminalNotifyCapacityLocked() int {
	capacity := c.conf.TerminalNotifyQueueSize
	if capacity <= 0 {
		capacity = defaultTerminalNotifyQueueSize
	}
	return capacity
}

// 终态通知独立有界环形队列，容量由 TerminalNotifyQueueSize 控制并校验。
func (c *ReconnectClient) ensureTerminalRingLocked() {
	capacity := c.terminalNotifyCapacityLocked()
	if len(c.notifyTerminalQueue) != capacity {
		c.notifyTerminalQueue = make([]notifyItem, capacity)
		c.notifyTerminalHead = 0
		c.notifyTerminalCount = 0
	}
}

// pushTerminalLocked 在锁内压入终端通知队列。
func (c *ReconnectClient) pushTerminalLocked(item notifyItem) {
	item.terminal = true
	item.seq = c.nextNotifySeqLocked()
	capacity := c.terminalNotifyCapacityLocked()
	c.ensureTerminalRingLocked()
	tail := (c.notifyTerminalHead + c.notifyTerminalCount) % capacity
	c.notifyTerminalQueue[tail] = item
	c.notifyTerminalCount++
}

// popTerminalLocked 在锁内弹出终端通知队列项。
func (c *ReconnectClient) popTerminalLocked() (notifyItem, bool) {
	if c.notifyTerminalCount == 0 {
		return notifyItem{}, false
	}
	capacity := c.terminalNotifyCapacityLocked()
	idx := c.notifyTerminalHead
	item := c.notifyTerminalQueue[idx]
	c.notifyTerminalQueue[idx] = notifyItem{}
	c.notifyTerminalHead = (idx + 1) % capacity
	c.notifyTerminalCount--
	return item, true
}

// nextNotifySeqLocked 在锁内分配递增通知序号。
func (c *ReconnectClient) nextNotifySeqLocked() uint64 {
	c.notifySeq++
	return c.notifySeq
}

// tryAcquireTerminalSlotLocked 在锁内尝试占用终端槽位并记录队列满日志事件。
func (c *ReconnectClient) tryAcquireTerminalSlotLocked() (bool, notifyLogEvent) {
	if c.notifyTerminalInflight >= c.terminalNotifyCapacityLocked() {
		return false, notifyLogEvent{backpressure: c.recordTerminalBackpressureLocked()}
	}
	c.notifyTerminalInflight++
	return true, notifyLogEvent{}
}

// releaseTerminalSlotLocked 在锁内释放终端槽位。
func (c *ReconnectClient) releaseTerminalSlotLocked() {
	if c.notifyTerminalInflight > 0 {
		c.notifyTerminalInflight--
	}
	if c.notifySlotWait != nil {
		close(c.notifySlotWait)
		c.notifySlotWait = nil
	}
}

// reserveSessionTerminalSlot 为会话预留终端槽位，避免关闭时无槽可用。
func (c *ReconnectClient) reserveSessionTerminalSlot() error {
	if c == nil {
		return ErrReconnectClientClosed
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return ErrReconnectClientClosed
	}
	c.notifyMu.Lock()
	if c.notifyClosed {
		c.notifyMu.Unlock()
		c.mu.Unlock()
		return ErrReconnectClientClosed
	}
	ok, logEv := c.tryAcquireTerminalSlotLocked()
	c.notifyMu.Unlock()
	c.mu.Unlock()
	logEv.emit(c.logger())
	if !ok {
		return ErrReconnectNotifyFull
	}
	return nil
}

// releaseUnboundTerminalSlot 释放尚未绑定客户端的会话终端槽位。
func (c *ReconnectClient) releaseUnboundTerminalSlot() {
	if c == nil {
		return
	}
	c.notifyMu.Lock()
	c.releaseTerminalSlotLocked()
	c.notifyMu.Unlock()
}

// bindSessionTerminalSlot 将会话预留槽位绑定到具体客户端连接。
func (c *ReconnectClient) bindSessionTerminalSlot(client *ClientConnect) {
	if c == nil || client == nil {
		return
	}
	c.notifyMu.Lock()
	if c.notifySessionReserved == nil {
		c.notifySessionReserved = make(map[*ClientConnect]struct{})
	}
	c.notifySessionReserved[client] = struct{}{}
	c.notifyMu.Unlock()
}

// releaseSessionTerminalSlot 释放客户端绑定的会话终端槽位。
func (c *ReconnectClient) releaseSessionTerminalSlot(client *ClientConnect) {
	if c == nil || client == nil {
		return
	}
	c.notifyMu.Lock()
	if _, ok := c.notifySessionReserved[client]; ok {
		delete(c.notifySessionReserved, client)
		c.releaseTerminalSlotLocked()
	}
	c.notifyMu.Unlock()
}

// closeSessionAndReleaseSlot 先关闭会话，让其真实 OnClose 有机会消费建连前预留的终态槽位，
// 再幂等回收仍未消费的预留，避免在 Close 前提前释放导致槽位满时 OnClose 丢失。
func (c *ReconnectClient) closeSessionAndReleaseSlot(client *ClientConnect) {
	_ = client.Close()
	c.releaseSessionTerminalSlot(client)
}

// adoptSession 在发布 current 前完成 reconnectWg.Add(1) 并在锁内校验未停止/取消，
// 避免 Wait 并发观察到 0 计数后 Add 触发 WaitGroup misuse 或 Close 提前返回残留重连循环；
// 失败时安全关闭会话并回收预留槽位。
func (c *ReconnectClient) adoptSession(client *ClientConnect) bool {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		c.closeSessionAndReleaseSlot(client)
		return false
	}
	c.reconnectWg.Add(1)
	old := c.current
	c.current = client
	if c.supervisorEnabled() {
		c.activeGeneration.Store(client.sessionGeneration.Load())
	}
	c.closeNotified = false
	if old != nil && old != client {
		c.releaseSessionTerminalSlot(old)
	}
	// ctx 已取消时保持既有语义：先发布 current 再关闭会话，确保 OnClose 命中当前会话并可消费预留槽位；
	// 不启动重连循环，因此撤销刚登记的 WaitGroup 计数，避免 Wait 永久阻塞。
	canceled := c.isCtxDone()
	if canceled {
		c.reconnectWg.Done()
	}
	c.mu.Unlock()
	if canceled {
		c.closeSessionAndReleaseSlot(client)
		return false
	}
	return true
}

// startNotifierLocked 在锁内惰性启动通知 worker 并返回唤醒 channel。
func (c *ReconnectClient) startNotifierLocked() chan struct{} {
	if c.notifyWake == nil {
		c.notifyWake = make(chan struct{}, 1)
	}
	if c.notifyStop == nil {
		c.notifyStop = make(chan struct{})
	}
	if !c.notifyStarted {
		c.notifyStarted = true
		c.notifyDone = make(chan struct{})
		go c.notifyLoop(c.notifyWake, c.notifyStop)
	}
	return c.notifyWake
}

// waitForTerminalSlot 在锁外背压等待终态槽位释放，响应 ctx/stop；返回 true 表示可重试入队。
func (c *ReconnectClient) waitForTerminalSlot() bool {
	if c == nil {
		return false
	}
	for {
		if c.stoppedOrDone() {
			return false
		}
		c.notifyMu.Lock()
		if c.notifyClosed {
			c.notifyMu.Unlock()
			return false
		}
		if c.notifyTerminalInflight < c.terminalNotifyCapacityLocked() {
			c.notifyMu.Unlock()
			return true
		}
		wait := c.notifySlotWait
		if wait == nil {
			wait = make(chan struct{})
			c.notifySlotWait = wait
		}
		c.notifyMu.Unlock()
		var done <-chan struct{}
		if c.ctx != nil {
			done = c.ctx.Done()
		}
		select {
		case <-wait:
		case <-done:
			return false
		}
	}
}

// notifyLogEvent 保存锁内做出的限频日志决策（非 0 表示需要日志的次数），
// 由调用方在释放 c.mu/notifyMu 后通过 emit 输出，避免持锁写日志或触发日志器回调重入。
type notifyLogEvent struct {
	dropped      uint64
	backpressure uint64
}

// emit 将通知日志事件按级别写入 logger。
func (e notifyLogEvent) emit(logger *slog.Logger) {
	if e.dropped != 0 {
		safeLogError(logger, "reconnect notify queue dropped callback", "dropped", e.dropped)
	}
	if e.backpressure != 0 {
		safeLogError(logger, "reconnect terminal notify backpressure", "backpressure", e.backpressure)
	}
}

// recordNotifyDropLocked 记录普通通知淘汰计数并返回需要限频日志的次数（0 表示无需日志）；调用方需持有 notifyMu。
func (c *ReconnectClient) recordNotifyDropLocked() uint64 {
	c.notifyDropped++
	if logRateCountHit(c.notifyDropped, 100) {
		return c.notifyDropped
	}
	return 0
}

// recordTerminalBackpressureLocked 记录终态槽位背压计数并返回需要限频日志的次数（0 表示无需日志）；调用方需持有 notifyMu。
func (c *ReconnectClient) recordTerminalBackpressureLocked() uint64 {
	c.notifyBackpressure++
	if logRateCountHit(c.notifyBackpressure, 100) {
		return c.notifyBackpressure
	}
	return 0
}

// notifyLoop 串行执行回调队列，并在停止信号后执行完遗留回调再退出。
func (c *ReconnectClient) notifyLoop(wake <-chan struct{}, stopCh <-chan struct{}) {
	defer c.finishNotifyLoop()
	for {
		if c.runNextNotify() {
			continue
		}
		select {
		case <-wake:
		case <-stopCh:
			c.drainNotify()
			return
		}
	}
}

// runNextNotify 取出并执行下一个通知回调。
func (c *ReconnectClient) runNextNotify() bool {
	item, ok := c.popNotify()
	if !ok {
		return false
	}
	c.runNotify(item.fn)
	if item.terminal {
		c.notifyMu.Lock()
		c.releaseTerminalSlotLocked()
		c.notifyMu.Unlock()
	}
	return true
}

// finishNotifyLoop 收敛通知循环并唤醒等待 worker 退出的调用方。
func (c *ReconnectClient) finishNotifyLoop() {
	c.notifyDoneOnce.Do(func() {
		c.notifyMu.Lock()
		done := c.notifyDone
		c.notifyMu.Unlock()
		if done != nil {
			close(done)
		}
	})
}

// drainNotify 依次执行通知队列中剩余回调。
func (c *ReconnectClient) drainNotify() {
	for c.runNextNotify() {
	}
}

// popNotify 按单调序号从普通/终态队列取出更早的回调，保持两类通知相对 FIFO。
func (c *ReconnectClient) popNotify() (notifyItem, bool) {
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	hasNormal := c.notifyNormalCount > 0
	hasTerminal := c.notifyTerminalCount > 0
	if !hasNormal && !hasTerminal {
		return notifyItem{}, false
	}
	if hasNormal && hasTerminal {
		nIdx := c.notifyHead
		tIdx := c.notifyTerminalHead
		if c.notifyQueue[nIdx].seq <= c.notifyTerminalQueue[tIdx].seq {
			return c.popNormalLocked()
		}
		return c.popTerminalLocked()
	}
	if hasNormal {
		return c.popNormalLocked()
	}
	return c.popTerminalLocked()
}

// runNotify 执行单个回调并隔离 panic。
func (c *ReconnectClient) runNotify(fn func()) {
	if fn == nil {
		return
	}
	gid := currentGoroutineID()
	prev := c.notifyGID.Swap(gid)
	defer c.notifyGID.Store(prev)
	if panicErr := safeInvoke(c.logger(), "ReconnectClient.callback", fn); panicErr != nil {
		c.reportError(ws.RECOVER_ERROR, panicErr)
	}
}

// stopNotifier 通知通知协程退出；关闭入口并让通知协程排空已入队回调后退出。
func (c *ReconnectClient) stopNotifier() {
	if c == nil {
		return
	}
	c.notifyMu.Lock()
	if c.notifyStop == nil {
		c.notifyStop = make(chan struct{})
	}
	stopCh := c.notifyStop
	if !c.notifyClosed {
		c.notifyClosed = true
		close(stopCh)
	}
	if c.notifySlotWait != nil {
		close(c.notifySlotWait)
		c.notifySlotWait = nil
	}
	c.notifyMu.Unlock()
}

// notifierDone 返回通知协程退出通道；未启动时返回 nil。
func (c *ReconnectClient) notifierDone() <-chan struct{} {
	if c == nil {
		return nil
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	return c.notifyDone
}

// DroppedNotifyCount 返回普通通知队列因满被淘汰的回调数量（终态回调不会被丢弃）。
func (c *ReconnectClient) DroppedNotifyCount() uint64 {
	if c == nil {
		return 0
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	return c.notifyDropped
}

// TerminalNotifyBackpressureCount 返回终态通知槽位满导致的背压/拒绝次数。
func (c *ReconnectClient) TerminalNotifyBackpressureCount() uint64 {
	if c == nil {
		return 0
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	return c.notifyBackpressure
}

// clock 返回配置注入的时间源；未注入时使用真实时钟。
func (c *ReconnectClient) clock() clock.Clock {
	if c != nil && c.conf.clock != nil {
		return c.conf.clock
	}
	return clock.Real{}
}

// reconnectDelay 计算第 attempt 次重试的等待时间。
// 抖动区间按 [base*(1-j), base*(1+j)] 与 [MinBackoff, MaxBackoff] 求交后均匀采样，
// 避免简单偏移后钳制造成边界堆积；Min<Max 时分布非退化。
func (c *ReconnectClient) reconnectDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	minBackoff := c.conf.MinBackoff
	if minBackoff <= 0 {
		minBackoff = defaultReconnectMinBackoff
	}
	maxBackoff := c.conf.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultReconnectMaxBackoff
	}
	if maxBackoff < minBackoff {
		maxBackoff = minBackoff
	}
	multiplier := c.conf.Multiplier
	if math.IsNaN(multiplier) || math.IsInf(multiplier, 0) || multiplier <= 1 {
		multiplier = defaultReconnectMultiplier
	}
	base := float64(minBackoff)
	for i := 1; i < attempt; i++ {
		base *= multiplier
		if base >= float64(maxBackoff) {
			base = float64(maxBackoff)
			break
		}
	}
	jitter := c.conf.Jitter
	if math.IsNaN(jitter) {
		jitter = 0
	}
	if jitter > 1 {
		jitter = 1
	}
	if jitter < 0 {
		jitter = 0
	}
	if jitter > 0 {
		span := base * jitter
		lower := base - span
		upper := base + span
		if lower < float64(minBackoff) {
			lower = float64(minBackoff)
		}
		if upper > float64(maxBackoff) {
			upper = float64(maxBackoff)
		}
		r := c.randomFloat()
		if r < 0 {
			r = 0
		} else if r > 1 {
			r = 1
		}
		base = lower + r*(upper-lower)
	}
	// 浮点转 Duration 前钳制上界，避免接近 math.MaxInt64 时舍入/溢出为负导致立即重试风暴。
	if math.IsNaN(base) || base <= 0 {
		return minBackoff
	}
	if base >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(base)
}

// randomFloat 返回 [0,1) 均匀随机数，可通过 randFloat 注入确定性源。
func (c *ReconnectClient) randomFloat() float64 {
	if c != nil && c.randFloat != nil {
		return c.randFloat()
	}
	return rand.Float64()
}

// supervisorEnabled 返回是否启用会话 generation/epoch fencing。
func (c *ReconnectClient) supervisorEnabled() bool {
	return c != nil && c.conf.SupervisorMode == ReconnectSupervisorSupervisor
}

// nextSessionGeneration 在 supervisor 模式下为每次会话分配递增代际；legacy 恒为 0。
func (c *ReconnectClient) nextSessionGeneration() uint64 {
	if !c.supervisorEnabled() {
		return 0
	}
	return c.generation.Add(1)
}

// isCurrentSessionGeneration 返回会话代际是否仍为当前活动代际；legacy 模式始终放行。
func (c *ReconnectClient) isCurrentSessionGeneration(client *ClientConnect) bool {
	if !c.supervisorEnabled() {
		return true
	}
	if client == nil {
		return false
	}
	gen := client.sessionGeneration.Load()
	c.mu.Lock()
	defer c.mu.Unlock()
	return gen != 0 && gen == c.activeGeneration.Load() && c.current == client
}

// setCurrent 替换当前连接并重置关闭通知去重状态；客户端已停止时拒绝并关闭新连接。
func (c *ReconnectClient) setCurrent(client *ClientConnect) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.userClosed.Load() {
		return false
	}
	old := c.current
	c.current = client
	if c.supervisorEnabled() {
		c.activeGeneration.Store(client.sessionGeneration.Load())
	}
	c.closeNotified = false
	if old != nil && old != client {
		c.releaseSessionTerminalSlot(old)
	}
	return true
}

// isStopped 返回客户端是否已停止。
func (c *ReconnectClient) isStopped() bool {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopped
}

// failReconnect 处理重试耗尽或不可重试失败。
func (c *ReconnectClient) failReconnect(attempt int, err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.stopped || c.isCtxDone() {
		c.mu.Unlock()
		c.stopIfCtxDone()
		return
	}
	if err == nil {
		err = fmt.Errorf("reconnect failed after %d attempts", attempt)
	}
	err = redactError(err, c.conf.Client.ConnectUrl)
	handler := c.conf.OnReconnectFailed
	c.mu.Unlock()
	safeLogError(c.logger(), "reconnect failed", append([]any{"attempt", attempt, "error", redactLogError(err, c.conf.Client.ConnectUrl)}, clientConfigTraceArgs(&c.conf.Client)...)...)
	if handler != nil {
		callback := func() {
			if c.userClosed.Load() || c.canceledByParent() {
				return
			}
			handler(attempt, err)
		}
		for {
			c.mu.Lock()
			if c.stopped || c.isCtxDone() {
				c.mu.Unlock()
				c.stopIfCtxDone()
				return
			}
			logEv, enqErr := c.enqueueNotifyLocked(callback, false, true)
			c.mu.Unlock()
			logEv.emit(c.logger())
			if enqErr == nil {
				break
			}
			// 终态槽位满时在锁外显式背压等待，响应 ctx/stop，不能无限 append 或静默丢弃。
			if !c.waitForTerminalSlot() {
				c.stopIfCtxDone()
				c.stop()
				return
			}
		}
	}
	c.stop()
}

// stop 停止重连并关闭当前连接。
// 先置 stopped 并在同一锁域内决定/入队关闭通知，再关闭底层连接，防止关闭/取消竞态丢失或重复派发；
// 显式关闭当前会话时按与远端关闭一致的语义派发一次用户 OnClose。
func (c *ReconnectClient) stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.stopped = true
	c.stoppedAtomic.Store(true)
	current := c.current
	c.current = nil
	handler := c.onClose
	dispatchClose := false
	var id int64
	var name string
	var notifyLog notifyLogEvent
	if current != nil && !c.closeNotified {
		c.closeNotified = true
		dispatchClose = true
		id = current.GetID()
		name = current.GetName()
	}
	if current != nil {
		if dispatchClose && handler != nil {
			logEv, err := c.enqueueTerminalForSessionLocked(current, func() {
				c.runCloseHandler(handler, id, name)
			})
			notifyLog = logEv
			if err != nil {
				c.stopNotifyErr = errors.Join(c.stopNotifyErr, err)
			}
		} else {
			c.releaseSessionTerminalSlot(current)
		}
	}
	var closeDone chan struct{}
	if current != nil {
		closeDone = make(chan struct{})
		c.stopCloseDone = closeDone
	}
	c.mu.Unlock()

	if c.cancel != nil {
		c.cancel()
	}
	if current != nil {
		err := current.Close()
		if errors.Is(err, ws.ErrCloseInProgress) {
			// 回调内重入 Close（如 onRelease/异步通知回调）时当前 goroutine 不能同步关闭，
			// 移交独立协程重试/等待关闭完成，保证底层连接、单写 worker 与读循环收敛。
			go c.finishDeferredClose(current, closeDone)
		} else {
			close(closeDone)
		}
	}
	if c.outbox != nil {
		c.outbox.clear()
	}
	c.stopNotifier()
	c.closeOnce.Do(func() {
		if c.closed != nil {
			close(c.closed)
		}
	})
	notifyLog.emit(c.logger())
}

// finishDeferredClose 在独立协程中重试被回调重入阻挡的会话关闭，直至不再返回
// ErrCloseInProgress；完成后关闭 done 供 CloseContext 有界等待。
func (c *ReconnectClient) finishDeferredClose(client *ClientConnect, done chan struct{}) {
	defer close(done)
	backoff := time.Millisecond
	const maxBackoff = 50 * time.Millisecond
	for {
		err := client.Close()
		if !errors.Is(err, ws.ErrCloseInProgress) {
			return
		}
		timer := time.NewTimer(backoff)
		<-timer.C
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// closeWaitTimeout 返回 Close/CloseContext 的等待上限。
func (c *ReconnectClient) closeWaitTimeout() time.Duration {
	if c != nil && c.conf.CloseTimeout > 0 {
		return c.conf.CloseTimeout
	}
	return defaultReconnectCloseWait
}

// Close 停止自动重连并关闭当前连接；等待重连循环与通知协程有界收敛。
func (c *ReconnectClient) Close() error {
	return c.CloseContext(context.Background())
}

// CloseContext 停止自动重连并在 ctx 与 CloseTimeout 约束内等待重连循环与通知协程退出；
// 在重连循环/通知回调自身内重入调用时跳过对应自等待。
func (c *ReconnectClient) CloseContext(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.userClosed.Store(true)
	gid := currentGoroutineID()
	c.mu.Lock()
	active := c.current
	c.mu.Unlock()
	reentrantClient := active != nil && gid != 0 &&
		(active.workerGID.Load() == gid || active.asyncNotifyGID.Load() == gid)
	c.stop()
	c.mu.Lock()
	stopNotifyErr := c.stopNotifyErr
	stopCloseDone := c.stopCloseDone
	c.mu.Unlock()
	var errs []error
	if stopNotifyErr != nil {
		errs = append(errs, stopNotifyErr)
	}
	timeout := c.closeWaitTimeout()
	if !reentrantClient && stopCloseDone != nil {
		if err := waitCloseDone(ctx, stopCloseDone, timeout); err != nil {
			errs = append(errs, err)
		}
	}
	if gid == 0 || c.reconnectGID.Load() != gid {
		if err := waitCloseDone(ctx, c.reconnectWaitDoneChan(), timeout); err != nil {
			errs = append(errs, err)
		}
	}
	if gid == 0 || c.notifyGID.Load() != gid {
		if done := c.notifierDone(); done != nil {
			if err := waitCloseDone(ctx, done, timeout); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// reconnectWaitDoneChan 返回复用的重连循环退出通道：wg.Wait 仅包装一次，
// 避免 CloseContext 短超时反复调用时每次新起等待 goroutine 造成泄漏。
func (c *ReconnectClient) reconnectWaitDoneChan() <-chan struct{} {
	c.reconnectWaitOnce.Do(func() {
		done := make(chan struct{})
		c.reconnectWaitDone = done
		go func() {
			c.reconnectWg.Wait()
			close(done)
		}()
	})
	return c.reconnectWaitDone
}

// Done 返回客户端关闭通知。
func (c *ReconnectClient) Done() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.closed
}

// Wait 等待客户端关闭或 ctx 取消。
func (c *ReconnectClient) Wait(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		<-c.closed
		return nil
	}
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Current 返回当前底层连接；会话已关闭或客户端已停止时返回 nil。
func (c *ReconnectClient) Current() *ClientConnect {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return nil
	}
	current := c.current
	if current == nil {
		return nil
	}
	_, status := current.getConn()
	if current.isClosedStatus(status) {
		return nil
	}
	return current
}

// IsConnected 返回当前是否已连接。
func (c *ReconnectClient) IsConnected() bool {
	return c.Current() != nil
}

// On 注册事件处理器，并在当前/后续连接上生效。
func (c *ReconnectClient) On(eventName string, event ws.ClientEvent) {
	if c == nil || eventName == "" || event == nil {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.events[eventName] = event
	c.mu.Unlock()
}

// Off 移除事件处理器，对当前/后续连接立即生效。
func (c *ReconnectClient) Off(eventName string) {
	if c == nil || eventName == "" {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	delete(c.events, eventName)
	c.mu.Unlock()
}

// SetOnBinaryMessage 设置二进制消息回调，并在当前/后续连接上生效。
func (c *ReconnectClient) SetOnBinaryMessage(handler func(messageType uint32, client *ClientConnect, message *[]byte) error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.onBinary = handler
	c.mu.Unlock()
}

// SetOnError 设置错误回调。
func (c *ReconnectClient) SetOnError(handler func(err ws.EventError, em error)) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.onError = handler
	c.mu.Unlock()
}

// SetOnClose 设置连接关闭回调。
func (c *ReconnectClient) SetOnClose(handler func(id int64, name string) error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.onClose = handler
	c.mu.Unlock()
}

// Send 发送完整客户端消息。
func (c *ReconnectClient) Send(m ws.ClientMessage) error {
	if c.outboxEnabled() {
		return c.outboxSendMessage(context.Background(), m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.Send(m))
}

// SendData 发送对象。
func (c *ReconnectClient) SendData(Type ws.ClientMessageType, data any) error {
	if c.outboxEnabled() {
		return c.sendDataOutbox(context.Background(), Type, data)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendData(Type, data))
}

// SendBytes 发送二进制帧。
func (c *ReconnectClient) SendBytes(m *[]byte) error {
	if c.outboxEnabled() {
		return c.outboxSendBytes(context.Background(), websocket.BinaryMessage, m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendBytes(m))
}

// SendText 发送文本帧。
func (c *ReconnectClient) SendText(m *[]byte) error {
	if c.outboxEnabled() {
		return c.outboxSendBytes(context.Background(), websocket.TextMessage, m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendText(m))
}

// SendContext 发送完整客户端消息并支持 context 取消（每会话独立队列/waiter，不跨重连迁移）。
func (c *ReconnectClient) SendContext(ctx context.Context, m ws.ClientMessage) error {
	if c.outboxEnabled() {
		return c.outboxSendMessage(ctx, m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendContext(ctx, m))
}

// SendBytesContext 发送二进制帧并支持 context 取消。
func (c *ReconnectClient) SendBytesContext(ctx context.Context, m *[]byte) error {
	if c.outboxEnabled() {
		return c.outboxSendBytes(ctx, websocket.BinaryMessage, m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendBytesContext(ctx, m))
}

// SendTextContext 发送文本帧并支持 context 取消。
func (c *ReconnectClient) SendTextContext(ctx context.Context, m *[]byte) error {
	if c.outboxEnabled() {
		return c.outboxSendBytes(ctx, websocket.TextMessage, m)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendTextContext(ctx, m))
}

// SendDataContext 发送对象并支持 context 取消。
func (c *ReconnectClient) SendDataContext(ctx context.Context, Type ws.ClientMessageType, data any) error {
	if c.outboxEnabled() {
		return c.sendDataOutbox(ctx, Type, data)
	}
	current, err := c.conn()
	if err != nil {
		return err
	}
	return mapReconnectSendError(current.SendDataContext(ctx, Type, data))
}

// mapReconnectSendError 将底层连接已关闭错误映射为统一的重连断线错误。
func mapReconnectSendError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errConnectionClosed) || errors.Is(err, ws.ErrClientClosed) {
		return ErrReconnectNotConnected
	}
	return err
}

// conn 获取可用当前连接或返回明确错误。
func (c *ReconnectClient) conn() (*ClientConnect, error) {
	if c == nil {
		return nil, ErrReconnectClientClosed
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil, ErrReconnectClientClosed
	}
	current := c.current
	if current != nil {
		_, status := current.getConn()
		if current.isClosedStatus(status) {
			current = nil
		}
	}
	c.mu.Unlock()
	if current == nil {
		return nil, ErrReconnectNotConnected
	}
	return current, nil
}

// reportError 上报重连客户端错误：按 goroutine 防重入、跨 goroutine 串行派发不丢失，
// 日志与用户 OnError 统一脱敏（保留错误链）。
func (c *ReconnectClient) reportError(et ws.EventError, err error) {
	if c == nil || err == nil {
		return
	}
	rawURL := c.conf.Client.ConnectUrl
	err = redactError(err, rawURL)
	gid := currentGoroutineID()
	if gid != 0 && c.reportGID.Load() == gid {
		c.droppedErrors.Add(1)
		safeLogError(c.logger(), "reconnect error callback reentered", "event", et, "error", redactLogError(err, rawURL))
		return
	}
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	c.reportGID.Store(gid)
	defer c.reportGID.Store(0)
	c.mu.Lock()
	handler := c.onError
	c.mu.Unlock()
	if handler == nil {
		safeLogError(c.logger(), "reconnect event error", "event", et, "error", redactLogError(err, rawURL))
		return
	}
	if panicErr := safeInvoke(c.logger(), "ReconnectClient.OnError", func() {
		handler(et, err)
	}); panicErr != nil {
		safeLogError(c.logger(), "ReconnectClient.OnError panic isolated", "event", et, "error", redactLogError(panicErr, rawURL))
	}
}

// DroppedErrorCount 返回因同 goroutine 重入被抑制的错误回调数量。
func (c *ReconnectClient) DroppedErrorCount() uint64 {
	if c == nil {
		return 0
	}
	return c.droppedErrors.Load()
}
