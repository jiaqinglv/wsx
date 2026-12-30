// Package connect 提供独立 WebSocket 客户端连接、重连代理与异步发送队列管理。
package connect

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/jiaqinglv/wsx/internal/logsample"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// ClientConnect 客户端连接。
// 注意：可变运行状态/锁/连接已私有化，请通过 Snapshot/Get* 访问器读取；
// 导出回调字段保留用于启动前配置兼容，也可通过并发安全的 SetOn* 方法设置；
// 为避免数据竞争，直接写导出回调字段应在调用 Start/Listen 之前完成，启动后请使用 SetOn*。
type ClientConnect struct {
	Task   *pool.Pool   // 已废弃兼容字段：当前监听协程独立运行不使用任务池，调用方负责 Release
	Logger *slog.Logger // 可选日志器；nil 使用 slog.Default()
	// 导出回调字段：启动前可直接赋值；启动后并发更新请使用 SetOn* 方法。
	OnAuth          func(authData *[]byte) error                                           // 认证事件
	OnHeartbeat     func(heartBeatData *[]byte) error                                      // 心跳事件
	OnError         func(err ws.EventError, em error)                                      // 错误触发
	OnPing          func(message *[]byte) error                                            // Ping 事件
	OnPong          func(message *[]byte) error                                            // Pong 事件
	OnReConnect     func(message *[]byte) error                                            // RES_CONNECT 消息回调（框架不执行会话恢复）
	OnClose         func(id int64, name string) error                                      // Close 关闭事件
	OnBinaryMessage func(messageType uint32, client *ClientConnect, message *[]byte) error // 二进制消息处理
	// OnEventMessage 完整事件消息回调（含 MessageID/EventName/Data）。
	// 非 nil 时在解析与白名单校验通过后接管 SYS_MESSAGE/TextMessage 分发并跳过 On 注册的事件表；
	// nil 时保持原有事件表分发行为。
	OnEventMessage func(message *ws.EventMessage) error // 完整事件消息回调（SYS_MESSAGE/TextMessage）

	id                 int64            // 客户端连接ID 不可变
	clientType         ws.ClientType    // 客户端类型
	status             ws.ClientStatus  // 客户端状态
	authReady          bool             // 客户端是否已认证或已就绪（无认证模式）
	connectTime        time.Time        // 连接时间
	heartbeatTime      time.Time        // 上次心跳时间
	heartbeatTimeStamp time.Duration    // 发送心跳时间间隔
	name               string           // 客户端名称 可变
	baseContext        context.Context  // 上下文
	event              *ws.ClientEvents // 事件监听
	conn               *websocket.Conn  // 连接（异步发送队列模式下外部不得直接写 Conn）
	rwMutex            *sync.RWMutex    // 客户端读写锁-指针以便零值/手工构造兼容
	sendMutex          *sync.Mutex      // 客户端发送锁（仅串行化网络写；异步模式下仅单写 worker 短暂持有）
	callbackMu         sync.RWMutex     // 保护导出回调字段的并发读写（SetOn* 与内部 getter）

	eventMu              sync.RWMutex                    // 事件表读写锁
	closed               chan struct{}                   // 关闭通知通道
	closeOnce            sync.Once                       // 确保关闭通知通道只关闭一次
	closeDone            chan struct{}                   // 首个 Close 清理完成通知（含 OnClose 与内部 hook）
	closeErr             error                           // 首个 Close 的错误聚合结果
	closeReason          error                           // 最近一次会话关闭原因（读/心跳错误等）
	finishOnce           sync.Once                       // 确保关闭清理只执行一次
	asyncFinishOnce      sync.Once                       // 确保超时/取消后的异步收尾协程只启动一次
	rawURL               string                          // 连接 URL，用于错误脱敏
	traceID              string                          // 当前会话握手出站 traceparent 的 trace-id（解析成功后不可变）
	spanID               string                          // 当前会话握手出站 traceparent 的 parent-id（解析成功后不可变）
	traceFlags           byte                            // 当前会话握手出站 traceparent 的 flags（解析成功后不可变）
	logSampleEnabled     bool                            // 当前会话是否启用日志采样（仅启用时关闭日志附加 KeepAttr）
	listenState          int                             // 监听生命周期：未启动/启动中/已启动
	wg                   sync.WaitGroup                  // 监听协程等待
	listenDone           chan struct{}                   // 监听协程全部退出通知
	ctxWatchStop         func() bool                     // 可取消上下文 AfterFunc 注销函数（rwMutex 保护）
	ctxWatchRelease      func()                          // 上下文监听计数释放函数（rwMutex 保护，幂等）
	onCloseHook          func()                          // 内部关闭钩子（如从服务器列表移除），不覆盖导出 OnClose
	writeTimeout         time.Duration                   // 写超时
	readLimit            int64                           // 单帧最大字节数（含 4 字节类型头）
	authCh               chan struct{}                   // 认证/就绪后通知心跳协程
	authOnce             sync.Once                       // 确保 authCh 只关闭一次
	eventResolver        func(string) *ws.ClientEvent    // 动态事件解析（重连代理使用，优先于本地事件表）
	eventNameWhitelist   []string                        // 可选事件名白名单
	malformedFramePolicy string                          // 畸形帧策略（v2 默认 ""/"strict" 立即关闭；"default"/"lenient" 兼容继续）
	proto                atomic.Pointer[connectProtocol] // 连接级协议版本锁定/心跳帧缓存
	reportMu             sync.Mutex                      // 串行化跨 goroutine 的 OnError 回调
	reportGID            atomic.Uint64                   // 正在执行 OnError 的 goroutine ID（按 goroutine 防重入）
	droppedErrors        atomic.Uint64                   // 因同 goroutine 重入被抑制的错误回调数量
	pingOwnerGID         atomic.Uint64                   // 正在执行控制帧 Ping 回调的 goroutine ID
	pingReplied          atomic.Bool                     // OnPing 回调内是否已主动回复 Pong
	closingGID           atomic.Uint64                   // 正在执行关闭清理的 goroutine ID（防回调内自等待）
	workerGID            atomic.Uint64                   // 异步单写 worker goroutine ID（防 worker/回调内重入 Close 自等待）
	sendQueue            *sendQueue                      // 异步有界发送队列；nil 表示默认同步模式
	onAsyncSendError     func(SendFailure)               // 异步发送失败聚合回调（仅异步队列启用）
	errorNotifyQueueSize int                             // 异步错误通知有界队列容量（0 默认 16）
	asyncConnCloseOnce   sync.Once                       // 异步模式连接只关闭一次（排空/强制关闭/收尾共享）
	asyncConnCloseErr    error                           // 异步模式连接关闭错误（由 asyncConnCloseOnce 同步）
	asyncErrMu           sync.Mutex                      // 保护异步失败错误通知的有界队列
	asyncErrRing         []asyncErrorEvent               // 有界错误通知环形队列（懒分配）
	asyncErrHead         int                             // 环形队列头下标
	asyncErrCount        int                             // 环形队列当前条数
	asyncErrRunning      bool                            // 是否已有唯一错误通知 worker 在运行
	asyncErrDropped      atomic.Uint64                   // 有界错误通知队列满时被淘汰的错误数
	asyncNotifyGID       atomic.Uint64                   // 正在执行异步错误通知回调的 goroutine ID
	asyncLogMu           sync.Mutex                      // 保护异步日志有界队列
	asyncLogRing         []asyncLogRecord                // 有界异步日志环形队列（懒分配）
	asyncLogHead         int                             // 异步日志环形队列头下标
	asyncLogCount        int                             // 异步日志环形队列当前条数
	asyncLogRunning      bool                            // 是否已有唯一异步日志 worker 在运行
	asyncLifecycleMu     sync.Mutex                      // 保护异步日志/错误通知 worker 生命周期计数
	asyncLifecycleActive int                             // 正在运行的异步日志/错误通知 worker 数
	asyncLifecycleIdle   chan struct{}                   // 活跃 worker 归零时关闭的通知通道
}

const (
	defaultWriteTimeout       = 10 * time.Second
	defaultConnectTimeout     = 10 * time.Second
	defaultCloseWaitTimeout   = time.Second
	defaultAsyncLifecycleWait = 100 * time.Millisecond
	defaultMaxMessageSize     = 4 * 1024 * 1024
	minMessageFrameSize       = 4
	errConnectionClosedString = "connection is closed"
	listenNotStarted          = 0
	listenStarting            = 1
	listenStarted             = 2
)

var errConnectionClosed = fmt.Errorf("%s: %w", errConnectionClosedString, ws.ErrClientClosed)

// ClientConfig 配置单个 WebSocket 客户端的连接、认证、事件白名单与可选异步发送队列。
type ClientConfig struct {
	// ID 客户端连接 ID。
	ID int64 `json:"id"`
	// Name 客户端名称。
	Name string `json:"name"`
	// ConnectUrl WebSocket 连接 URL。
	ConnectUrl string `json:"connect_url"` //nolint:revive // 保持公开配置字段名 ConnectUrl 兼容
	// HeartbeatTime 心跳发送间隔。
	HeartbeatTime time.Duration `json:"heartbeat_time"`
	// WriteTimeout 写超时；<=0 使用默认 10s。
	WriteTimeout time.Duration `json:"write_timeout,omitempty"`
	// ConnectTimeout 拨号/握手总超时，<=0 使用默认 10s；上下文取消也会立即中止等待。
	ConnectTimeout time.Duration `json:"connect_timeout,omitempty"`
	// MaxMessageSize 单帧最大字节数（含 4 字节类型头），<=0 使用默认 4MB，1..3 为非法配置。
	MaxMessageSize int64 `json:"max_message_size,omitempty"`
	// Dialer 可选自定义 websocket.Dialer；nil 使用内部默认配置。
	Dialer *websocket.Dialer `json:"-"`
	// HandshakeHeader 可选额外握手请求头；每次拨号前深拷贝，调用方后续修改不影响已配置连接。
	HandshakeHeader http.Header `json:"-"`
	// TLSClientConfig 可选 wss TLS 配置；每次拨号前克隆，优先于 Dialer.TLSClientConfig，
	// 且不会修改调用方提供的 Dialer 或 websocket.DefaultDialer。
	TLSClientConfig *tls.Config `json:"-"`
	// RequireTLS 为 true 时强制连接 URL 使用 wss 方案（拒绝 ws 等非 wss 方案）；
	// 默认 false 保持既有 ws/wss 行为不变。
	RequireTLS bool `json:"require_tls,omitempty"`
	// MalformedFramePolicy 畸形帧策略：v2 默认严格（"" 归一化为 "strict"，首帧畸形上报后
	// 关闭连接并结束读循环）；显式 "default"/"lenient" 兼容旧行为（上报后继续读循环）。
	MalformedFramePolicy string `json:"malformed_frame_policy,omitempty"`
	// ProtocolVersion 协议版本：v2 默认协商优先 v2（"" 归一化为 "auto"，新客户端默认发送
	// v2 帧，出站先发先锁 v2）/"v1" 显式回退/"v2" 固定模式/auto；非法取值校验失败。
	ProtocolVersion string `json:"protocol_version,omitempty"`
	// MapLegacyType7ToSYS 为 true 时仅在 v1 解码将旧类型 7 映射为 SYS_MESSAGE；默认 false。
	MapLegacyType7ToSYS bool `json:"map_legacy_type7_to_sys,omitempty"`
	// Traceparent 可选出站 W3C traceparent v00 握手头（形如 00-<32hex>-<16hex>-<2hex>）；
	// 非空时必须为合法 v00 traceparent，否则构造返回配置错误；为空时保持 HandshakeHeader
	// 既有行为（用户提供的 Traceparent 头原样发送）。
	// 优先级：显式 Traceparent 非空时覆盖并替换 HandshakeHeader 中的 Traceparent 头。
	Traceparent string `json:"traceparent,omitempty"`
	// Logger 可选日志器；为 nil 时使用 slog.Default()。
	Logger *slog.Logger `json:"-"`
	// NoAuth 为 true 时表示连接不需要本地发送 AUTH 帧：构造后即视为认证就绪，心跳可直接启动。
	// 显式调用 SendAuthData(nil/空) 也按无认证就绪处理。
	// 优先级：NoAuth=true 时 ReconnectClient 与 WebSocketClientServer.NewClientConnect 会忽略
	// AuthData/AuthProvider，不生成也不发送 AUTH 帧。
	// 互通说明：根包 Server 默认拒绝未认证连接（发送 HEARTBEAT 等非 AUTH 帧会被关闭），
	// 需由根包服务端配合在 OnConnect 中显式认证（如 SetAuth(true)/设置 OnAuth）+ 允许无 AUTH 路径，
	// 或启用 default_accept_auth 并配置 OnAuth；connect 暂不强制修改根包行为。
	NoAuth bool `json:"no_auth,omitempty"`
	// EventNameWhitelist 可选入站事件名白名单；为空表示不限制。
	EventNameWhitelist []string `json:"event_name_whitelist,omitempty"`
	// SendQueue 可选有界异步发送队列配置；零值保持同步写行为。
	SendQueue SendQueueConfig `json:"send_queue,omitempty"`
	// LogSampleEnabled 是否为该客户端日志启用采样包装；默认 false（关闭时原样使用 Logger，零额外包装）。
	LogSampleEnabled bool `json:"log_sample_enabled"`
	// LogSampleFirst 为每个采样窗口内每个键首次放行条数；0 默认 1，负数校验失败。
	LogSampleFirst int `json:"log_sample_first"`
	// LogSampleThereafter 为首次配额用尽后同一采样窗口内额外放行条数；0 默认 0，负数校验失败。
	LogSampleThereafter int `json:"log_sample_thereafter"`
	// LogSamplePeriodSeconds 为采样窗口秒数；0 默认 1，负数校验失败。
	LogSamplePeriodSeconds int `json:"log_sample_period_seconds"`
	// LogSampleMaxKeys 为采样状态最大键数；0 默认 1024，负数校验失败。
	LogSampleMaxKeys int `json:"log_sample_max_keys"`

	// logSampleApplied 标记内部构造链已包装日志器，避免嵌套构造二次包装（不序列化）。
	logSampleApplied bool

	// dialContext 仅用于测试注入异常握手响应场景，避免使用全局可变钩子。
	dialContext func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error)
}

// redactURL 对连接 URL 脱敏，避免日志泄露 userinfo、path token 或查询参数中的 token。
func redactURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "<redacted-url>"
	}
	if u.User != nil {
		u.User = url.User("REDACTED")
	}
	if u.Path != "" && u.Path != "/" {
		segs := strings.Split(u.Path, "/")
		redactNext := false
		for i, seg := range segs {
			if seg == "" {
				continue
			}
			lower := strings.ToLower(seg)
			if redactNext || isSensitivePathSegment(seg, lower) {
				segs[i] = "REDACTED"
				redactNext = segmentMarksFollowingSecret(lower)
				continue
			}
			redactNext = false
		}
		u.Path = strings.Join(segs, "/")
		u.RawPath = ""
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			q.Set(k, "REDACTED")
		}
		u.RawQuery = q.Encode()
	}
	u.Fragment = ""
	return u.String()
}

// redactLogError 对错误文本中可能包含的 URL/token 做脱敏。
func redactLogError(err error, rawURL string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if rawURL != "" {
		if redacted := redactURL(rawURL); redacted != rawURL {
			msg = strings.ReplaceAll(msg, rawURL, redacted)
		}
	}
	return sensitiveAssignmentRE.ReplaceAllString(msg, "${1}REDACTED")
}

// loggerOr 返回 logger；nil 时回退 slog.Default()。
func loggerOr(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.Default()
}

// logger 返回客户端日志器。
func (c *ClientConnect) logger() *slog.Logger {
	if c != nil && c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

// asyncLogRecord 是异步日志队列中的一条日志记录。
type asyncLogRecord struct {
	level slog.Level
	msg   string
	args  []any
}

// enqueueAsyncLog 将日志放入每会话有界异步日志队列（单 worker，满则丢弃新日志），
// 避免发送 worker/错误/关闭路径同步调用慢 logger 阻塞；日志器 panic 由 safeLog* 隔离。
func (c *ClientConnect) enqueueAsyncLog(level slog.Level, msg string, args ...any) {
	if c == nil {
		return
	}
	rec := asyncLogRecord{level: level, msg: msg, args: append([]any(nil), args...)}
	c.asyncLogMu.Lock()
	if c.asyncLogRing == nil {
		c.asyncLogRing = make([]asyncLogRecord, defaultAsyncLogQueueSize)
	}
	if c.asyncLogCount == len(c.asyncLogRing) {
		c.asyncLogMu.Unlock()
		return
	}
	idx := (c.asyncLogHead + c.asyncLogCount) % len(c.asyncLogRing)
	c.asyncLogRing[idx] = rec
	c.asyncLogCount++
	start := false
	if !c.asyncLogRunning {
		c.asyncLogRunning = true
		start = true
	}
	c.asyncLogMu.Unlock()
	if start {
		c.beginAsyncWorker()
		go c.runAsyncLogging()
	}
}

// beginAsyncWorker/endAsyncWorker 跟踪异步日志/错误通知 worker 生命周期，供 Close 有界等待。
func (c *ClientConnect) beginAsyncWorker() {
	if c == nil {
		return
	}
	c.asyncLifecycleMu.Lock()
	if c.asyncLifecycleActive == 0 {
		c.asyncLifecycleIdle = make(chan struct{})
	}
	c.asyncLifecycleActive++
	c.asyncLifecycleMu.Unlock()
}

// endAsyncWorker 递减活跃异步 worker 计数并在归零时唤醒等待者。
func (c *ClientConnect) endAsyncWorker() {
	if c == nil {
		return
	}
	c.asyncLifecycleMu.Lock()
	if c.asyncLifecycleActive > 0 {
		c.asyncLifecycleActive--
	}
	if c.asyncLifecycleActive == 0 && c.asyncLifecycleIdle != nil {
		close(c.asyncLifecycleIdle)
		c.asyncLifecycleIdle = nil
	}
	c.asyncLifecycleMu.Unlock()
}

// asyncWorkersDoneChan 返回所有异步 worker 退出通知 channel。
func (c *ClientConnect) asyncWorkersDoneChan() <-chan struct{} {
	if c == nil {
		return nil
	}
	c.asyncLifecycleMu.Lock()
	defer c.asyncLifecycleMu.Unlock()
	if c.asyncLifecycleActive == 0 {
		return nil
	}
	return c.asyncLifecycleIdle
}

// waitAsyncWorkersBounded 在有界预算内等待异步日志/错误通知 worker 排空退出；
// 超时不返回错误，避免慢日志/慢 OnError 阻塞或破坏既有 Close 语义。
func (c *ClientConnect) waitAsyncWorkersBounded(timeout time.Duration) {
	done := c.asyncWorkersDoneChan()
	if done == nil || timeout <= 0 {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

// runAsyncLogging 串行写出有界异步日志队列；队列排空后退出。
func (c *ClientConnect) runAsyncLogging() {
	defer c.endAsyncWorker()
	for {
		c.asyncLogMu.Lock()
		if c.asyncLogCount == 0 {
			c.asyncLogRunning = false
			c.asyncLogMu.Unlock()
			return
		}
		rec := c.asyncLogRing[c.asyncLogHead]
		c.asyncLogRing[c.asyncLogHead] = asyncLogRecord{}
		c.asyncLogHead = (c.asyncLogHead + 1) % len(c.asyncLogRing)
		c.asyncLogCount--
		c.asyncLogMu.Unlock()
		if rec.level == slog.LevelInfo {
			safeLogInfo(c.logger(), rec.msg, rec.args...)
		} else {
			safeLogError(c.logger(), rec.msg, rec.args...)
		}
	}
}

// messageLimit 返回当前有效单帧读取上限（含 4 字节类型头）。
func (c *ClientConnect) messageLimit() int64 {
	if c != nil && c.readLimit > 0 {
		return c.readLimit
	}
	return defaultMaxMessageSize
}

// dialWebSocket 使用配置的拨号器与上下文建立连接；拨号/握手受 ConnectTimeout 与 ctx 取消约束。
func dialWebSocket(ctx context.Context, conf *ClientConfig) (*websocket.Conn, *http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := conf.ConnectTimeout
	if timeout <= 0 {
		timeout = defaultConnectTimeout
		if conf.Dialer != nil && conf.Dialer.HandshakeTimeout > 0 && conf.Dialer.HandshakeTimeout < timeout {
			timeout = conf.Dialer.HandshakeTimeout
		}
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rawURL := conf.ConnectUrl
	dialContext := conf.dialContext
	var dialer *websocket.Dialer
	var header http.Header
	if dialContext == nil {
		dialer = cloneDialerForConfig(conf)
		header = applyTraceparentHeader(cloneHandshakeHeader(conf.HandshakeHeader), conf.Traceparent)
	}
	type dialResult struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	resultCh := make(chan dialResult, 1)
	go func() {
		var res dialResult
		if dialContext != nil {
			res.conn, res.resp, res.err = dialContext(dialCtx, rawURL)
		} else {
			res.conn, res.resp, res.err = dialer.DialContext(dialCtx, rawURL, header)
		}
		resultCh <- res
	}()
	select {
	case res := <-resultCh:
		return res.conn, res.resp, res.err
	case <-dialCtx.Done():
		// 取消/超时后回收迟到的连接与响应，避免资源泄漏。
		go func() {
			res := <-resultCh
			if res.conn != nil {
				_ = res.conn.Close()
			}
			if res.resp != nil && res.resp.Body != nil {
				_ = res.resp.Body.Close()
			}
		}()
		return nil, nil, dialCtx.Err()
	}
}

// NewWebSocketClient 新建ws连接。
// 构造只完成拨号与默认回调初始化，不启动读循环/心跳/上下文监听；
// 调用方应在设置完回调与事件后再调用 Start/Listen。
func NewWebSocketClient(
	conf *ClientConfig,
	task *pool.Pool,
) (*ClientConnect, error) {
	return NewWebSocketClientWithContext(context.Background(), conf, task)
}

// NewWebSocketClientWithContext 使用指定上下文新建ws连接。
// 构造只完成拨号与默认回调初始化；调用方应在设置完回调与事件后再调用 Start/Listen。
func NewWebSocketClientWithContext(
	ctx context.Context,
	conf *ClientConfig,
	task *pool.Pool,
) (*ClientConnect, error) {
	if conf == nil {
		return nil, configError(ws.ConfigErrorCodeNil, "config is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	readLimit := conf.MaxMessageSize
	if readLimit <= 0 {
		readLimit = defaultMaxMessageSize
	}
	if readLimit < minMessageFrameSize {
		return nil, configError(ws.ConfigErrorCodeMaxMessageSize, fmt.Sprintf("max message size must be at least %d bytes, got %d", minMessageFrameSize, readLimit))
	}
	eventNameWhitelist, err := normalizeEventNameWhitelist(conf.EventNameWhitelist)
	if err != nil {
		return nil, err
	}
	writeTimeout := conf.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	sendQueueCfg, err := normalizeSendQueueConfig(conf.SendQueue, writeTimeout)
	if err != nil {
		return nil, err
	}
	if err := validateRequireTLS(conf); err != nil {
		return nil, err
	}
	if err := validateTraceparent(conf); err != nil {
		return nil, err
	}
	if err := validateMalformedFramePolicy(conf); err != nil {
		return nil, err
	}
	if err := validateProtocolConfig(conf); err != nil {
		return nil, err
	}
	if err := validateClientLogSampleConfig(conf); err != nil {
		return nil, err
	}

	configuredLogger := conf.Logger
	if conf.LogSampleEnabled && !conf.logSampleApplied {
		configuredLogger = wrapClientLogger(configuredLogger, clientLogSampleConfig(conf))
	}
	logger := loggerOr(configuredLogger)

	// 连接到 WebSocket 服务
	conn, res, err := dialWebSocket(ctx, conf)
	if err != nil {
		args := []any{"url", redactURL(conf.ConnectUrl), "error", redactLogError(err, conf.ConnectUrl)}
		args = append(args, clientConfigTraceArgs(conf)...)
		logger.Error("connect WebSocket service failed", args...)
		if res != nil && res.Body != nil {
			res.Body.Close()
		}
		return nil, redactError(err, conf.ConnectUrl)
	}

	if res == nil || res.StatusCode != 101 {
		if res != nil && res.Body != nil {
			res.Body.Close()
		}
		if conn != nil {
			conn.Close()
		}
		return nil, ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeState, "connect WebSocket service failed", ws.ErrClientNotConnected)
	}

	wsReadLimit := readLimit
	if conf.MalformedFramePolicy == "default" || conf.MalformedFramePolicy == "lenient" {
		// 放宽 gorilla 读上限，让略超限帧进入 handleMessage 的 malformed 策略处理；
		// 逻辑 messageLimit 仍按 readLimit 判定（strict 保持原上限）。
		wsReadLimit += protocol.ReadLimitOverhead
	}
	conn.SetReadLimit(wsReadLimit)

	events := ws.ClientEvents{}
	var sendQueue *sendQueue
	var onAsyncSendError func(SendFailure)
	errorNotifyQueueSize := 0
	if sendQueueCfg.Enabled {
		sendQueue = newSendQueue(sendQueueCfg)
		onAsyncSendError = sendQueueCfg.OnAsyncSendError
		errorNotifyQueueSize = sendQueueCfg.ErrorNotifyQueueSize
	}
	traceID, spanID, traceFlags := "", "", byte(0)
	if tc, ok := effectiveTraceparent(conf); ok {
		traceID = tc.TraceIDString()
		spanID = tc.ParentIDString()
		traceFlags = tc.Flags
	}
	client := &ClientConnect{
		id:                   conf.ID,
		name:                 conf.Name,
		status:               ws.CONNECTED,
		conn:                 conn,
		heartbeatTimeStamp:   conf.HeartbeatTime,
		connectTime:          time.Now(),
		heartbeatTime:        time.Now(),
		rwMutex:              new(sync.RWMutex),
		sendMutex:            new(sync.Mutex),
		baseContext:          ctx,
		Task:                 task,
		Logger:               configuredLogger,
		authReady:            false,
		event:                &events,
		closed:               make(chan struct{}),
		writeTimeout:         writeTimeout,
		readLimit:            readLimit,
		authCh:               make(chan struct{}),
		eventNameWhitelist:   eventNameWhitelist,
		malformedFramePolicy: conf.MalformedFramePolicy,
		rawURL:               conf.ConnectUrl,
		traceID:              traceID,
		spanID:               spanID,
		traceFlags:           traceFlags,
		logSampleEnabled:     conf.LogSampleEnabled,
		sendQueue:            sendQueue,
		onAsyncSendError:     onAsyncSendError,
		errorNotifyQueueSize: errorNotifyQueueSize,
	}

	// 认证
	client.OnAuth = func(_ *[]byte) error {
		return nil
	}

	// 心跳
	client.OnHeartbeat = func(_ *[]byte) error {
		return nil
	}

	// 错误处理
	client.OnError = func(et ws.EventError, err error) {
		safeLogError(client.logger(), "client event error", "event", et, "error", err)
	}

	// ping
	client.OnPing = func(message *[]byte) error {
		if message == nil {
			return errors.New("message is nil")
		}
		return client.Pong(string(*message))
	}

	// pong
	client.OnPong = func(_ *[]byte) error {
		return nil
	}

	// 重连机制
	client.OnReConnect = func(_ *[]byte) error {
		return nil
	}

	// 关闭
	client.OnClose = func(_ int64, _ string) error {
		return nil
	}

	if conf.NoAuth {
		client.markAuthReady()
	}
	client.proto.Store(connectProtocolForConfig(conf.ProtocolVersion, conf.MapLegacyType7ToSYS))
	client.installControlHandlers(conn)

	return client, nil
}

// contextDoneForStart 锁外捕获 ctx.Done() 并报告是否发生 panic；
// nil Done 且未 panic 时无需注册取消回调，panic 时仍保留原 watchContext 的恢复上报路径。
func contextDoneForStart(ctx context.Context) (done <-chan struct{}, panicked bool) {
	if ctx == nil {
		return nil, false
	}
	defer func() {
		if recover() != nil {
			done = nil
			panicked = true
		}
	}()
	return ctx.Done(), false
}

// contextAfterFunc 锁外注册 ctx 取消回调并隔离异常 context 实现的 panic。
func contextAfterFunc(ctx context.Context, f func()) (stop func() bool, panicked any) {
	if ctx == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			stop = nil
			panicked = r
		}
	}()
	return context.AfterFunc(ctx, f), nil
}

// Start 按需启动上下文监听、读循环与心跳协程；Listen 保持幂等。
// 调用方必须在设置完回调/事件后再调用；客户端已关闭或上下文已取消时返回明确错误。
func (c *ClientConnect) Start() error {
	if c == nil {
		return ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeInvalidArgument, "client is nil", ws.ErrClientClosed)
	}
	if c.rwMutex == nil {
		return ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeState, "client is not initialized", ws.ErrClientClosed)
	}
	// 锁外捕获上下文、Done 通道与取消状态，避免在持有 sendQueue.mu/RWMutex 时调用 ctx 方法。
	c.rwMutex.RLock()
	baseCtx := c.baseContext
	c.rwMutex.RUnlock()
	ctxDone, ctxDonePanicked := contextDoneForStart(baseCtx)
	ctxErr := safeContextErr(baseCtx)
	q := c.sendQueue
	if q != nil {
		// 异步模式锁顺序：sendQueue.mu -> RWMutex，与 Send/Close 门闩保持同一锁域。
		q.mu.Lock()
	}
	c.rwMutex.Lock()
	unlock := func() {
		c.rwMutex.Unlock()
		if q != nil {
			q.mu.Unlock()
		}
	}
	if c.isClosedStatus(c.status) {
		unlock()
		return errConnectionClosed
	}
	if closedCh := c.closed; closedCh != nil {
		select {
		case <-closedCh:
			unlock()
			return errConnectionClosed
		default:
		}
	}
	if c.listenState != listenNotStarted {
		unlock()
		return nil
	}
	ctx := baseCtx
	// 锁内只对锁外捕获的 done 做非阻塞检查；若 ctx 在等锁期间取消，解锁后再读取 ctx.Err。
	if ctxErr != nil || contextDoneClosed(ctxDone) {
		unlock()
		cancelErr := resolveCanceledContextErr(baseCtx, ctxErr)
		_ = c.Close()
		return cancelErr
	}
	done := make(chan struct{})
	c.listenDone = done
	c.listenState = listenStarting
	// 重连等路径可能在 Listen 前已通过 prepareAsyncSend 启动异步 worker（就绪门闩）；
	// 此处在同一 q.mu 锁域内确认仅启动一次，避免重复 worker。
	launchAsyncWorker := q != nil && !q.started
	// ctx.Done() == nil 时不会发生上下文取消，不注册取消回调也不保留监听槽位；
	// 正常可取消上下文通过 context.AfterFunc 注册回调，无常驻 goroutine，但保留监听计数槽位，
	// 使 ctx 取消路径在 Close 完成后才释放 listenDone；异常 panic context 仍走原 watchContext 恢复路径。
	watchCtx := ctxDone != nil || ctxDonePanicked
	watchAfterFunc := watchCtx && !ctxDonePanicked
	remaining := int32(2)
	if watchCtx {
		remaining++
	}
	if launchAsyncWorker {
		remaining++
	}
	finish := func() {
		c.wg.Done()
		if atomic.AddInt32(&remaining, -1) == 0 {
			close(done)
		}
	}
	c.wg.Add(int(remaining))

	// 接受消息任务使用独立 goroutine，不占用任务池
	if watchCtx && ctxDonePanicked {
		go func() {
			defer finish()
			c.watchContext(ctx)
		}()
	}

	go func() {
		defer finish()
		c.reciveData()
	}()

	// 心跳任务使用独立 goroutine；认证未就绪/关闭前不发送，避免协议上被服务端拒绝。
	go func() {
		defer finish()
		defer func() {
			if err := recover(); err != nil {
				perr := panicToError(err)
				safeLogPanic(c.logger(), "ClientConnect.Heartbeat", err, debug.Stack())
				c.reportErrorAsync(ws.RECOVER_ERROR, perr)
				_ = c.Close()
			}
		}()

		if !c.waitAuthOrClosed() {
			return
		}
		c.runHeartbeat()
	}()
	if launchAsyncWorker {
		// 单次启动唯一单写 worker；与 Start 状态切换处于同一 q.mu 锁域。
		q.started = true
		workerDone := make(chan struct{})
		q.workerDone = workerDone
		go func() {
			c.runAsyncWorker()
			finish()
			close(workerDone)
		}()
	}
	c.listenState = listenStarted
	unlock()
	if watchAfterFunc {
		var watchReleaseOnce sync.Once
		releaseWatch := func() {
			watchReleaseOnce.Do(finish)
		}
		c.startContextWatch(ctx, releaseWatch)
	}
	return nil
}

// Listen 启动监听；幂等，等价于忽略错误的 Start。
func (c *ClientConnect) Listen() {
	if c == nil {
		return
	}
	_ = c.Start()
}

// handleContextWatchPanic 统一处理上下文监听路径的 panic：日志、RECOVER_ERROR 上报并关闭连接。
func (c *ClientConnect) handleContextWatchPanic(err any) {
	perr := panicToError(err)
	safeLogPanic(c.logger(), "ClientConnect.watchContext", err, debug.Stack())
	c.reportErrorAsync(ws.RECOVER_ERROR, perr)
	_ = c.Close()
}

// startContextWatch 在锁外注册 ctx 取消回调并安装注销函数；回调与 Close 完成后再释放监听计数。
// 若连接已进入关闭/已关闭，则立即注销并释放计数，避免回调长期持有 client。
func (c *ClientConnect) startContextWatch(ctx context.Context, release func()) {
	watch := func() {
		defer release()
		defer func() {
			if err := recover(); err != nil {
				c.handleContextWatchPanic(err)
			}
		}()
		_ = c.Close()
	}
	stop, panicked := contextAfterFunc(ctx, watch)
	if panicked != nil {
		c.handleContextWatchPanic(panicked)
		release()
		return
	}
	if stop == nil {
		release()
		return
	}
	c.rwMutex.Lock()
	if c.isClosedStatus(c.status) {
		c.rwMutex.Unlock()
		if stop() {
			release()
		}
		return
	}
	c.ctxWatchStop = stop
	c.ctxWatchRelease = release
	c.rwMutex.Unlock()
}

// watchContext 监听上下文取消或连接关闭，保证协程退出不泄漏。
// Start 对正常可取消上下文已改用 context.AfterFunc（无常驻 goroutine），此方法保留给
// 异常 panic context 恢复路径及直接调用兼容。
func (c *ClientConnect) watchContext(ctx context.Context) {
	if c == nil || ctx == nil {
		return
	}
	defer func() {
		if err := recover(); err != nil {
			c.handleContextWatchPanic(err)
		}
	}()
	var closedCh <-chan struct{}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		closedCh = c.closed
		c.rwMutex.RUnlock()
	} else {
		closedCh = c.closed
	}
	if closedCh == nil {
		return
	}
	select {
	case <-ctx.Done():
		_ = c.Close()
	case <-closedCh:
	}
}

// reportError 安全地触发客户端错误事件：按 goroutine 防重入、跨 goroutine 串行派发不丢失，
// 并统一对日志与用户回调前的错误文本脱敏；重入被抑制的数量可通过 DroppedErrorCount 观测。
func (c *ClientConnect) reportError(et ws.EventError, err error) {
	if c == nil || err == nil {
		return
	}
	err = redactError(err, c.rawURL)
	gid := currentGoroutineID()
	if gid != 0 && c.reportGID.Load() == gid {
		c.droppedErrors.Add(1)
		safeLogError(c.logger(), "event error callback reentered", "event", et, "error", redactLogError(err, c.rawURL))
		return
	}
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	c.reportGID.Store(gid)
	defer c.reportGID.Store(0)
	handler := c.onErrorHandler()
	if handler != nil {
		if panicErr := safeInvoke(c.logger(), "ClientConnect.OnError", func() {
			handler(et, err)
		}); panicErr != nil {
			safeLogError(c.logger(), "ClientConnect.OnError panic isolated", "event", et, "error", redactLogError(panicErr, c.rawURL))
		}
		return
	}
	safeLogError(c.logger(), "event error", "event", et, "error", redactLogError(err, c.rawURL))
}

// reportErrorAsync 在异步发送队列模式下将错误交给每会话有界通知 worker 派发，避免调用方
// （发送 worker、关闭流程、读循环等）被慢 OnError 阻塞；同步模式保持原有同步上报行为。
func (c *ClientConnect) reportErrorAsync(et ws.EventError, err error) {
	if c == nil {
		return
	}
	if c.sendQueue != nil {
		gid := currentGoroutineID()
		if g := c.asyncNotifyGID.Load(); g == 0 || g != gid {
			c.enqueueAsyncError(et, err)
			return
		}
	}
	c.reportError(et, err)
}

// DroppedErrorCount 返回因同 goroutine 重入被抑制的错误回调数量。
func (c *ClientConnect) DroppedErrorCount() uint64 {
	if c == nil {
		return 0
	}
	return c.droppedErrors.Load()
}

// AsyncErrorDroppedCount 返回异步发送错误通知有界队列满时淘汰最旧错误的累计数量（nil 安全）。
func (c *ClientConnect) AsyncErrorDroppedCount() uint64 {
	if c == nil {
		return 0
	}
	return c.asyncErrDropped.Load()
}

// invokeCallback 统一隔离回调 panic；普通回调错误按指定事件类型上报，panic 按 RECOVER_ERROR 上报。
func (c *ClientConnect) invokeCallback(where string, errType ws.EventError, handler func() error) {
	panicked, cbErr := safeInvokeErr(c.logger(), where, handler)
	if panicked {
		c.reportErrorAsync(ws.RECOVER_ERROR, cbErr)
		return
	}
	if cbErr != nil {
		c.reportErrorAsync(errType, cbErr)
	}
}

// getConn 获取连接与状态。
func (c *ClientConnect) getConn() (*websocket.Conn, ws.ClientStatus) {
	if c == nil || c.rwMutex == nil {
		return nil, ws.CLOSED
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()

	return c.conn, c.status
}

// isAuth 获取是否已认证/就绪。
func (c *ClientConnect) isAuth() bool {
	if c == nil || c.rwMutex == nil {
		return false
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()

	return c.authReady
}

// isClosedStatus 是否为关闭中或已关闭。
func (c *ClientConnect) isClosedStatus(status ws.ClientStatus) bool {
	return status == ws.CLOSEING || status == ws.CLOSED
}

// updateHeartbeat 更新心跳时间。
func (c *ClientConnect) updateHeartbeat() {
	if c == nil || c.rwMutex == nil {
		return
	}
	c.rwMutex.Lock()
	c.heartbeatTime = time.Now()
	c.rwMutex.Unlock()
}

// writeTimeoutOrDefault 返回写超时时间。
func (c *ClientConnect) writeTimeoutOrDefault() time.Duration {
	if c != nil && c.writeTimeout > 0 {
		return c.writeTimeout
	}
	return defaultWriteTimeout
}

// controlTimeout 返回控制帧写超时时间，缺省 1 秒兜底。
func (c *ClientConnect) controlTimeout() time.Duration {
	if c != nil && c.writeTimeout > 0 {
		return c.writeTimeout
	}
	return time.Second
}

// writeMessage 发送消息（SendMutex 仅保护网络写）。
func (c *ClientConnect) writeMessage(messageType int, data []byte) error {
	if c == nil || c.sendMutex == nil {
		return errors.New("client is nil")
	}
	c.sendMutex.Lock()
	defer c.sendMutex.Unlock()

	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return errConnectionClosed
	}
	_ = conn.SetWriteDeadline(time.Now().Add(c.writeTimeoutOrDefault()))
	if err := conn.WriteMessage(messageType, data); err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Time{})
	return nil
}

// Ping Ping客户端-查看是否在线（控制帧不取 SendMutex）。
func (c *ClientConnect) Ping(appData string) error {
	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return errConnectionClosed
	}
	return conn.WriteControl(websocket.PingMessage, []byte(appData), time.Now().Add(c.controlTimeout()))
}

// Pong 对客户端的ping命令进行返回（控制帧不取 SendMutex）。
func (c *ClientConnect) Pong(appData string) error {
	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return errConnectionClosed
	}
	err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(c.controlTimeout()))
	if err == nil {
		if gid := c.pingOwnerGID.Load(); gid != 0 && gid == currentGoroutineID() {
			c.pingReplied.Store(true)
		}
	}
	return err
}

// On 注册事件监听。
func (c *ClientConnect) On(eventName string, event ws.ClientEvent) {
	if c == nil || eventName == "" || event == nil {
		return
	}
	c.eventMu.Lock()
	defer c.eventMu.Unlock()
	if c.event == nil {
		events := ws.ClientEvents{}
		c.event = &events
	}
	if *c.event == nil {
		*c.event = ws.ClientEvents{}
	}
	(*c.event)[eventName] = &event
}

// Off 移除事件监听。
func (c *ClientConnect) Off(eventName string) {
	if c == nil || eventName == "" {
		return
	}
	c.eventMu.Lock()
	defer c.eventMu.Unlock()
	if c.event == nil || *c.event == nil {
		return
	}
	delete(*c.event, eventName)
}

// getEvent 读取事件回调；动态解析（重连代理）优先，未命中回退会话本地事件表。
func (c *ClientConnect) getEvent(eventName string) *ws.ClientEvent {
	if c == nil || eventName == "" {
		return nil
	}
	if c.eventResolver != nil {
		if event := c.eventResolver(eventName); event != nil {
			return event
		}
	}
	c.eventMu.RLock()
	defer c.eventMu.RUnlock()
	if c.event == nil || *c.event == nil {
		return nil
	}
	return (*c.event)[eventName]
}

// Emit 触发。
func (c *ClientConnect) Emit(eventName string, data *[]byte) error {
	if c == nil {
		return errors.New("client is nil")
	}
	event := c.getEvent(eventName)
	if event == nil || *event == nil {
		return fmt.Errorf("%w: %s", ws.ErrEventNotFound, eventName)
	}
	_, err := safeInvokeErr(c.logger(), "ClientConnect.Emit", func() error {
		return (*event)(data)
	})
	return err
}

// invokeEvent 分发事件并返回错误与是否发生 panic（用于区分 CALLBACK_ERROR 与 RECOVER_ERROR）。
func (c *ClientConnect) invokeEvent(eventName string, data *[]byte) (bool, error) {
	if c == nil {
		return false, nil
	}
	event := c.getEvent(eventName)
	if event == nil || *event == nil {
		return false, nil
	}
	return safeInvokeErr(c.logger(), "ClientConnect.EventHandler", func() error {
		return (*event)(data)
	})
}

// dispatchEvent 分发事件。
func (c *ClientConnect) dispatchEvent(eventName string, data *[]byte) error {
	_, err := c.invokeEvent(eventName, data)
	return err
}

// dispatchEventMessage 分发已解析且通过白名单校验的完整事件消息：
// OnEventMessage 非 nil 时优先调用并跳过事件表分发，否则回退既有事件表回调；
// 回调 panic 按 RECOVER_ERROR 上报，普通错误按 CALLBACK_ERROR 上报。
func (c *ClientConnect) dispatchEventMessage(eventData *ws.EventMessage) {
	if c == nil || eventData == nil {
		return
	}
	if handler := c.onEventMessageHandler(); handler != nil {
		panicked, cbErr := safeInvokeErr(c.logger(), "ClientConnect.OnEventMessage", func() error {
			return handler(eventData)
		})
		if panicked {
			c.reportErrorAsync(ws.RECOVER_ERROR, cbErr)
		} else if cbErr != nil {
			c.reportErrorAsync(ws.CALLBACK_ERROR, cbErr)
		}
		return
	}
	if panicked, eventErr := c.invokeEvent(eventData.EventName, &eventData.Data); panicked {
		c.reportErrorAsync(ws.RECOVER_ERROR, eventErr)
	} else if eventErr != nil {
		c.reportErrorAsync(ws.CALLBACK_ERROR, eventErr)
	}
}

// markAuthReady 幂等标记认证就绪并唤醒心跳协程。
func (c *ClientConnect) markAuthReady() {
	if c == nil {
		return
	}
	var authCh chan struct{}
	if c.rwMutex != nil {
		c.rwMutex.Lock()
		c.authReady = true
		authCh = c.authCh
		c.rwMutex.Unlock()
	} else {
		c.authReady = true
		authCh = c.authCh
	}
	if authCh != nil {
		c.authOnce.Do(func() { close(authCh) })
	}
}

// SendAuthData 发送认证消息。
// nil/空 data 表示无认证模式：不发送 AUTH 帧，仅标记本地认证就绪。
// 注意：当前协议没有服务端 AUTH ack，发送成功后仅本地置 IsAuth=true，
// 不代表服务端已接受认证；服务端拒绝通常表现为随后关闭连接。
// 异步发送队列模式：Start 前仍同步单写；Start 后经队首屏障由单写 worker 发送并等待真实写结果，
// 仅成功时置 IsAuth/放行业务，写失败按会话致命错误关闭。
func (c *ClientConnect) SendAuthData(data *[]byte) error {
	if c == nil || c.rwMutex == nil {
		return ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeInvalidArgument, "client is nil", ws.ErrClientClosed)
	}
	if c.isClosed() {
		return errConnectionClosed
	}
	if data == nil || len(*data) == 0 {
		c.markAuthReady()
		return nil
	}
	if c.sendQueue != nil {
		return c.sendAuthAsync(data)
	}
	frame, err := c.protocolState().encodeFrame(ws.AUTH, *data)
	if err != nil {
		return err
	}
	// 直接发送完整认证帧，避免中间 ClientMessage 的额外分配。
	if err := c.writeMessage(websocket.BinaryMessage, frame); err != nil {
		return err
	}
	c.markAuthReady()
	return nil
}

// isClosed 返回客户端是否处于关闭中/已关闭状态。
func (c *ClientConnect) isClosed() bool {
	if c == nil || c.rwMutex == nil {
		return true
	}
	c.rwMutex.RLock()
	status := c.status
	closedCh := c.closed
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		return true
	}
	if closedCh != nil {
		select {
		case <-closedCh:
			return true
		default:
		}
	}
	return false
}

// Send 发送数据。
// 默认同步模式下直接写入并返回写结果；启用异步发送队列后返回 nil 表示“已接受入队”，
// 不代表已写出或服务端已接收。异步模式错误语义复用根包哨兵：队列满返回 ws.ErrSendQueueFull，
// 超过字节预算返回 ws.ErrQueuedBytesExceeded，关闭/关闭中返回包装 ws.ErrClientClosed 的错误，
// 未认证返回包装 ws.ErrNotAuthenticated 的错误，未 Start 返回包装 ws.ErrClientClosed 的状态错误。
func (c *ClientConnect) Send(m ws.ClientMessage) error {
	if m.Message == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	if err := c.protocolState().validateOutboundFrame(*m.Message); err != nil {
		return err
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncDataCopyContext(context.Background(), websocket.BinaryMessage, *m.Message)
	}
	return c.writeMessage(websocket.BinaryMessage, *(m.Message))
}

// SendBytes 发送[]byte。
// 启用异步发送队列后返回 nil 表示已接受入队，帧在锁外拷贝并拥有独立所有权；
// 其余错误语义与 Send 相同。
func (c *ClientConnect) SendBytes(m *[]byte) error {
	if m == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	if err := c.protocolState().validateOutboundFrame(*m); err != nil {
		return err
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncDataCopyContext(context.Background(), websocket.BinaryMessage, *m)
	}
	return c.writeMessage(websocket.BinaryMessage, *m)
}

// SendText 发送文本[]byte。
// 启用异步发送队列后返回 nil 表示已接受入队；其余错误语义与 Send 相同。
func (c *ClientConnect) SendText(m *[]byte) error {
	if m == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncDataCopyContext(context.Background(), websocket.TextMessage, *m)
	}
	return c.writeMessage(websocket.TextMessage, *m)
}

// SendData 发送对象。
// 启用异步发送队列后返回 nil 表示已接受入队（JSON 编码与帧构造在锁外完成）；
// 其余错误语义与 Send 相同。
func (c *ClientConnect) SendData(Type ws.ClientMessageType, data any) error {
	if Type == 0 {
		return fmt.Errorf("%w: message type is empty", ws.ErrInvalidMessage)
	}
	frame, err := c.protocolState().encodeJSONFrame(Type, data)
	if err != nil {
		return err
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncData(websocket.BinaryMessage, frame)
	}
	return c.writeMessage(websocket.BinaryMessage, frame)
}

// writeOrEnqueueContext 先锁外检查 ctx 已取消；同步模式保持既有同步写（ctx 不中断网络写），
// 异步模式（Reject/Wait）在进入队列前检查 ctx 后按队列策略入队/等待。
func (c *ClientConnect) writeOrEnqueueContext(ctx context.Context, messageType int, data []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncDataCopyContext(ctx, messageType, data)
	}
	return c.writeMessage(messageType, data)
}

// SendContext 发送完整客户端消息并支持 context 取消（同步模式仅在进入前检查 ctx，不中断网络写）。
func (c *ClientConnect) SendContext(ctx context.Context, m ws.ClientMessage) error {
	if m.Message == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	if err := c.protocolState().validateOutboundFrame(*m.Message); err != nil {
		return err
	}
	return c.writeOrEnqueueContext(ctx, websocket.BinaryMessage, *m.Message)
}

// SendBytesContext 发送二进制帧并支持 context 取消。
func (c *ClientConnect) SendBytesContext(ctx context.Context, m *[]byte) error {
	if m == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	if err := c.protocolState().validateOutboundFrame(*m); err != nil {
		return err
	}
	return c.writeOrEnqueueContext(ctx, websocket.BinaryMessage, *m)
}

// SendTextContext 发送文本帧并支持 context 取消。
func (c *ClientConnect) SendTextContext(ctx context.Context, m *[]byte) error {
	if m == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	return c.writeOrEnqueueContext(ctx, websocket.TextMessage, *m)
}

// SendDataContext 发送对象并支持 context 取消（JSON 编码/帧构造在锁外完成）。
func (c *ClientConnect) SendDataContext(ctx context.Context, Type ws.ClientMessageType, data any) error {
	if Type == 0 {
		return fmt.Errorf("%w: message type is empty", ws.ErrInvalidMessage)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	frame, err := c.protocolState().encodeJSONFrame(Type, data)
	if err != nil {
		return err
	}
	if c != nil && c.sendQueue != nil {
		return c.enqueueAsyncDataContext(ctx, websocket.BinaryMessage, frame)
	}
	return c.writeMessage(websocket.BinaryMessage, frame)
}

// SendQueueStats 返回异步发送队列只读快照；未启用 SendQueue 时返回零值。
func (c *ClientConnect) SendQueueStats() SendQueueStats {
	if c == nil || c.sendQueue == nil {
		return SendQueueStats{}
	}
	q := c.sendQueue
	q.mu.Lock()
	stats := SendQueueStats{
		Enabled:        true,
		Size:           q.size,
		MaxQueuedBytes: q.maxQueuedBytes,
		MaxWaiters:     q.maxWaiters,
		MaxWaiterBytes: q.maxWaiterBytes,
		Queued:         q.count,
		InFlight:       q.inFlightCount,
		QueuedBytes:    q.queuedBytes,
		Waiters:        q.waiterCount,
		WaiterBytes:    q.waiterBytes,
		FullPolicy:     q.fullPolicy,
		Enqueued:       q.enqueued,
		Written:        q.written,
		Rejected:       q.rejected,
		WaitTimeouts:   q.waitTimeouts,
		Closed:         q.closedFrames,
	}
	q.mu.Unlock()
	c.asyncErrMu.Lock()
	stats.ErrorNotifyQueueDepth = c.asyncErrCount
	c.asyncErrMu.Unlock()
	stats.ErrorNotifyDropped = c.asyncErrDropped.Load()
	return stats
}

// safeCloseChan 安全关闭 channel 并捕获重复关闭 panic。
func safeCloseChan(ch chan struct{}) (err error) {
	if ch == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = panicToError(r)
		}
	}()
	close(ch)
	return nil
}

// signalClosed 确保关闭通知通道只关闭一次。
func (c *ClientConnect) signalClosed(closedCh chan struct{}) {
	if c == nil || closedCh == nil {
		return
	}
	c.closeOnce.Do(func() {
		defer func() {
			_ = recover()
		}()
		select {
		case <-closedCh:
		default:
			close(closedCh)
		}
	})
}

// closeState 是关闭流程初始化阶段交接给清理流程的状态快照。
type closeState struct {
	conn   *websocket.Conn
	doneCh chan struct{}
	hook   func()
}

// beginClose 原子地将连接切入 CLOSEING 并返回关闭上下文；只有首个调用方返回 owner=true。
// 异步模式下在 sendQueue.mu 门闩内与 Send 入队线性化，并在同一锁域内保留 Conn 供 worker 排空；
// 默认同步模式保持原有行为（直接清空 Conn）。
func (c *ClientConnect) beginClose() (bool, closeState) {
	return c.beginCloseContext(context.Background())
}

// beginCloseContext 在锁内完成关闭初始化并判断是否为首次关闭 owner。
func (c *ClientConnect) beginCloseContext(ctx context.Context) (bool, closeState) {
	if c == nil || c.rwMutex == nil {
		return false, closeState{}
	}
	// 锁外捕获 ctx 信息：禁止在持有 sendQueue.mu/RWMutex 时调用 ctx 方法。
	// 同步模式关闭不使用 ctx，保持原有行为不额外调用 ctx 方法。
	q := c.sendQueue
	var (
		ctxDeadline    time.Time
		hasCtxDeadline bool
		ctxErr         error
	)
	if ctx != nil && q != nil {
		ctxDeadline, hasCtxDeadline = ctx.Deadline()
		ctxErr = ctx.Err()
	}
	if q != nil {
		q.mu.Lock()
	}
	c.rwMutex.Lock()
	if c.isClosedStatus(c.status) {
		done := c.closeDone
		c.rwMutex.Unlock()
		if q != nil {
			q.mu.Unlock()
		}
		return false, closeState{doneCh: done}
	}
	c.status = ws.CLOSEING
	gid := currentGoroutineID()
	// 先登记 closingGID：锁外 onRelease 等回调内重入 Close 时返回 ErrCloseInProgress，
	// 而不是等待自身 closeDone 直至 1s 超时。
	c.closingGID.Store(gid)
	conn := c.conn
	if q == nil {
		c.conn = nil
	}
	if c.closed == nil {
		c.closed = make(chan struct{})
	}
	closedCh := c.closed
	if c.closeDone == nil {
		c.closeDone = make(chan struct{})
	}
	doneCh := c.closeDone
	hook := c.onCloseHook
	ctxWatchStop := c.ctxWatchStop
	ctxWatchRelease := c.ctxWatchRelease
	c.ctxWatchStop = nil
	c.ctxWatchRelease = nil
	var hbWaiters []chan error
	var closedWaitLeases []*clientstate.PayloadLease
	hadWaiters := false
	if q != nil {
		now := time.Now()
		hadWaiters = q.waitersHead != nil
		q.closing = true
		q.drainDeadline = now.Add(q.closeDrainTimeout)
		q.drainCanceled = false
		q.drainErr = nil
		if ctx != nil {
			if hasCtxDeadline && ctxDeadline.Before(q.drainDeadline) {
				q.drainDeadline = ctxDeadline
			}
			if ctxErr != nil {
				q.drainCanceled = true
				q.drainErr = ctxErr
				q.drainDeadline = now
			}
		}
		// 未授权 waiter 与未开始写的待发心跳均不是已接受帧，关门闩时直接拒绝唤醒等待者。
		closedWaitLeases = q.closeWaitersLocked(errConnectionClosed)
		hbWaiters = q.hbWaiters
		q.hbWaiters = nil
		q.hbPending = false
		q.cond.Broadcast()
	}
	c.rwMutex.Unlock()
	if q != nil {
		q.mu.Unlock()
	}
	// 先关闭 closed 通道并保持 closingGID 生效，再在锁外执行 onRelease 等用户回调，
	// 避免回调内 Close 阻塞 owner。返回前清除临时标记，由 runCloseContext 重新登记执行者 gid。
	defer c.closingGID.CompareAndSwap(gid, 0)
	c.signalClosed(closedCh)
	if ctxWatchStop != nil {
		// 锁外注销 AfterFunc；若回调已启动则由回调在 Close 完成后释放监听计数。
		if ctxWatchStop() && ctxWatchRelease != nil {
			ctxWatchRelease()
		}
	}
	for _, lease := range closedWaitLeases {
		abortConnectLease(lease)
	}
	if q != nil {
		signalAsyncWaiters(hbWaiters, errConnectionClosed)
		if hadWaiters {
			faultpoint.Trigger(faultpoint.PointBudgetRelease)
		}
		faultpoint.Trigger(faultpoint.PointWorkerWake)
	}
	faultpoint.Trigger(faultpoint.PointStateTransition)
	return true, closeState{conn: conn, doneCh: doneCh, hook: hook}
}

// runClose 执行首轮关闭流程并聚合错误；finishClose 使用 finishOnce 保证只执行一次。
func (c *ClientConnect) runClose(st closeState) (retErr error) {
	return c.runCloseContext(context.Background(), st)
}

// runCloseContext 执行关闭清理流程并记录/收敛关闭结果。
func (c *ClientConnect) runCloseContext(ctx context.Context, st closeState) (retErr error) {
	gid := currentGoroutineID()
	c.closingGID.Store(gid)
	errs := make([]error, 0, 4)
	finishNow := true
	defer func() {
		if r := recover(); r != nil {
			perr := panicToError(r)
			safeLogPanic(c.logger(), "ClientConnect.Close", r, debug.Stack())
			c.reportErrorAsync(ws.CLOSE_ERROR, perr)
			errs = append(errs, perr)
		}
		if finishNow {
			retErr = c.finishClose(st, errs)
		}
		c.closingGID.CompareAndSwap(gid, 0)
	}()
	if c.sendQueue != nil {
		var workerExited bool
		errs, workerExited = c.asyncCloseSession(ctx, st, errs)
		if !workerExited {
			// 强制关闭后有界等待仍未见 worker 退出：延迟到 worker 真正退出后再完成
			// finishClose/closeDone（保证 closeDone 晚于 worker 退出），本次先返回错误。
			c.scheduleAsyncFinish(st, errs)
			finishNow = false
			retErr = errors.Join(errs...)
		}
		return
	}
	if st.conn != nil {
		if err := st.conn.Close(); err != nil {
			errs = append(errs, err)
			c.reportErrorAsync(ws.CLOSE_ERROR, err)
		}
	}
	return nil
}

// scheduleAsyncFinish 在 worker 未于关闭预算内退出时，保留唯一收尾协程等待 worker 真正退出后
// 完成 finishClose（closeDone 仍晚于 worker 退出，后续 Close 重试可观察到收敛结果）。
func (c *ClientConnect) scheduleAsyncFinish(st closeState, errs []error) {
	snapshot := append([]error(nil), errs...)
	q := c.sendQueue
	c.asyncFinishOnce.Do(func() {
		go func() {
			if q != nil {
				q.mu.Lock()
				done := q.workerDone
				q.mu.Unlock()
				if done != nil {
					<-done
				}
			}
			gid := currentGoroutineID()
			c.closingGID.Store(gid)
			_ = c.finishClose(st, snapshot)
			c.closingGID.CompareAndSwap(gid, 0)
		}()
	})
}

// finishClose 完成状态迁移、事件清理、用户 OnClose 与内部 hook，并关闭 closeDone。
func (c *ClientConnect) finishClose(st closeState, pending []error) error {
	c.finishOnce.Do(func() {
		var finalErr error
		addErr := func(err error) {
			if err != nil {
				finalErr = errors.Join(finalErr, err)
			}
		}
		defer func() {
			if c.rwMutex != nil {
				c.rwMutex.Lock()
				c.closeErr = finalErr
				c.rwMutex.Unlock()
			} else {
				c.closeErr = finalErr
			}
			_ = safeCloseChan(st.doneCh)
		}()

		for _, err := range pending {
			addErr(err)
		}
		// 清理事件表，释放闭包引用
		c.eventMu.Lock()
		c.event = nil
		c.eventMu.Unlock()

		if c.rwMutex != nil {
			c.rwMutex.Lock()
			c.status = ws.CLOSED
			if c.sendQueue != nil {
				// 异步模式在 worker 退出并完成排空/强制关闭后再清理 Conn。
				c.conn = nil
			}
			c.rwMutex.Unlock()
		} else {
			c.status = ws.CLOSED
		}
		faultpoint.Trigger(faultpoint.PointStateTransition)

		clientID := c.GetID()
		clientName := c.GetName()
		closeArgs := make([]any, 0, 8)
		closeArgs = append(closeArgs, "name", clientName, "id", clientID)
		closeArgs = appendTraceLogArgs(closeArgs, c.traceID, c.spanID)
		if c.logSampleEnabled {
			closeArgs = append(closeArgs, logsample.KeepAttr())
		}
		c.enqueueAsyncLog(slog.LevelInfo, "connection closed", closeArgs...)

		if onClose := c.onCloseHandler(); onClose != nil {
			_, cbErr := safeInvokeErr(c.logger(), "ClientConnect.OnClose", func() error {
				return onClose(clientID, clientName)
			})
			if cbErr != nil {
				addErr(cbErr)
				c.reportErrorAsync(ws.CLOSE_ERROR, cbErr)
			}
		}
		// 内部跟踪移除在用户关闭回调之后，避免关闭尚未完成时丢失客户端。
		if st.hook != nil {
			if hookErr := safeInvoke(c.logger(), "ClientConnect.onCloseHook", st.hook); hookErr != nil {
				addErr(hookErr)
				c.reportErrorAsync(ws.CLOSE_ERROR, hookErr)
			}
		}
		faultpoint.Trigger(faultpoint.PointClose)
	})
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		err := c.closeErr
		c.rwMutex.RUnlock()
		return err
	}
	return c.closeErr
}

// closeResult 返回首轮关闭流程聚合错误。
func (c *ClientConnect) closeResult() error {
	if c == nil || c.rwMutex == nil {
		return nil
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()
	return c.closeErr
}

// waitCloseDone 等待关闭完成；done 为 nil 时立即返回，timeout>0 时超时返回 ErrCloseTimeout。
func waitCloseDone(ctx context.Context, done <-chan struct{}, timeout time.Duration) error {
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	default:
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timeoutCh:
		return ws.ErrCloseTimeout
	}
}

// CloseContext 关闭连接；CLOSEING/CLOSED 时等待首个关闭流程（含 OnClose/hook）完成，
// 等待受 ctx 与默认超时约束，完成回调内的重入调用返回 ErrCloseInProgress。
// 异步发送队列模式下关闭入口与 Send 在线性化门闩内判定，owner 等待 worker 排空（受
// CloseDrainTimeout 与 ctx 约束），超时/取消/写错时强制关闭连接打断写，worker 退出后才完成清理。
func (c *ClientConnect) CloseContext(ctx context.Context) error {
	if c == nil || c.rwMutex == nil {
		return nil
	}
	if c.sendQueue != nil {
		gid := currentGoroutineID()
		if g := c.workerGID.Load(); g != 0 && g == gid {
			return ws.ErrCloseInProgress
		}
		if g := c.asyncNotifyGID.Load(); g != 0 && g == gid {
			return ws.ErrCloseInProgress
		}
	}
	owner, st := c.beginCloseContext(ctx)
	if !owner {
		if st.doneCh != nil {
			if gid := c.closingGID.Load(); gid != 0 && gid == currentGoroutineID() {
				return ws.ErrCloseInProgress
			}
			if err := waitCloseDone(ctx, st.doneCh, defaultCloseWaitTimeout); err != nil {
				c.waitAsyncWorkersBounded(defaultAsyncLifecycleWait)
				return err
			}
		}
		err := c.closeResult()
		c.waitAsyncWorkersBounded(defaultAsyncLifecycleWait)
		return err
	}
	err := c.runCloseContext(ctx, st)
	c.waitAsyncWorkersBounded(defaultAsyncLifecycleWait)
	return err
}

// Close 关闭连接；普通回调错误、panic 与底层关闭错误按统一策略聚合返回。
func (c *ClientConnect) Close() error {
	return c.CloseContext(context.Background())
}

// closeDoneChan 返回关闭完成通知通道（内部使用）。
func (c *ClientConnect) closeDoneChan() <-chan struct{} {
	if c == nil || c.rwMutex == nil {
		return nil
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()
	return c.closeDone
}

// waitAuthOrClosed 等待本地认证就绪/连接关闭/上下文取消。
// 手动构造的客户端没有 authCh 时保持旧行为直接开始心跳。
func (c *ClientConnect) waitAuthOrClosed() bool {
	if c == nil {
		return false
	}
	var authCh, closed chan struct{}
	var ctx context.Context
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		authCh = c.authCh
		closed = c.closed
		ctx = c.baseContext
		c.rwMutex.RUnlock()
	} else {
		authCh = c.authCh
		closed = c.closed
		ctx = c.baseContext
	}
	if authCh == nil {
		return true
	}
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	select {
	case <-authCh:
		return true
	case <-closed:
		return false
	case <-done:
		return false
	}
}

// runHeartbeat 执行心跳并上报错误。
func (c *ClientConnect) runHeartbeat() {
	if err := c.Heartbeat(); err != nil {
		c.reportErrorAsync(ws.HEARTBEAT_ERROR, err)
	}
}

// wait 等待监听协程退出。
func (c *ClientConnect) wait() {
	if c != nil {
		c.wg.Wait()
	}
}

// waitContext 带上下文等待监听协程退出，超时返回上下文错误。
// 未启动监听时立即返回 nil；启动中/已启动时等待 listenDone（由同一锁域状态机维护）。
func (c *ClientConnect) waitContext(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var state int
	var done <-chan struct{}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		state = c.listenState
		done = c.listenDone
		c.rwMutex.RUnlock()
	} else {
		state = c.listenState
		done = c.listenDone
	}
	if state == listenNotStarted || done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// installControlHandlers 为真实 WebSocket 连接安装 Ping/Pong 控制帧处理器，
// 更新心跳、调用 OnPing/OnPong、回复 Pong 并隔离回调 panic。
func (c *ClientConnect) installControlHandlers(conn *websocket.Conn) {
	if c == nil || conn == nil {
		return
	}
	conn.SetPingHandler(func(appData string) error {
		data := []byte(appData)
		c.updateHeartbeat()
		c.pingOwnerGID.Store(currentGoroutineID())
		c.pingReplied.Store(false)
		defer c.pingOwnerGID.Store(0)
		handler := c.onPingHandler()
		c.invokeCallback("ClientConnect.OnPing", ws.PING_ERROR, func() error {
			if handler == nil {
				return nil
			}
			return handler(&data)
		})
		var pongErr error
		if !c.pingReplied.Load() {
			pongErr = c.writeControlPong(data)
		}
		return pongErr
	})
	conn.SetPongHandler(func(appData string) error {
		data := []byte(appData)
		c.updateHeartbeat()
		handler := c.onPongHandler()
		c.invokeCallback("ClientConnect.OnPong", ws.WS_READ_MESSAGE_ERROR, func() error {
			if handler == nil {
				return nil
			}
			return handler(&data)
		})
		return nil
	})
}

// writeControlPong 在连接可用时回复控制帧 Pong。
func (c *ClientConnect) writeControlPong(data []byte) error {
	conn, status := c.getConn()
	if conn == nil || c.isClosedStatus(status) {
		return nil
	}
	return conn.WriteControl(websocket.PongMessage, data, time.Now().Add(c.controlTimeout()))
}

// setCloseReason 记录会话关闭原因（仅保留首个非 nil 原因）。
func (c *ClientConnect) setCloseReason(err error) {
	if c == nil || c.rwMutex == nil || err == nil {
		return
	}
	c.rwMutex.Lock()
	if c.closeReason == nil {
		c.closeReason = err
	}
	c.rwMutex.Unlock()
}

// closeReason 返回会话关闭原因。
func (c *ClientConnect) closeReasonValue() error {
	if c == nil || c.rwMutex == nil {
		return nil
	}
	c.rwMutex.RLock()
	defer c.rwMutex.RUnlock()
	return c.closeReason
}

// reportMalformed 上报畸形帧并按 MalformedFramePolicy 决定是否继续读循环：
// v2 默认严格（""/"strict" 关闭连接并结束读循环），"default"/"lenient" 兼容继续。
func (c *ClientConnect) reportMalformed(et ws.EventError, err error) bool {
	c.reportErrorAsync(et, err)
	switch c.malformedFramePolicy {
	case "default", "lenient":
		return true
	default:
		_ = c.Close()
		return false
	}
}

// handleMessage 处理单条已读取的消息，返回 false 表示应结束读循环。
func (c *ClientConnect) handleMessage(messageType int, data []byte) bool {
	if c == nil || c.rwMutex == nil {
		return false
	}
	c.rwMutex.RLock()
	status := c.status
	c.rwMutex.RUnlock()
	if c.isClosedStatus(status) {
		return false
	}
	switch messageType {
	case websocket.BinaryMessage:
		limit := c.messageLimit()
		if int64(len(data)) > limit {
			err := fmt.Errorf("%w: frame size %d exceeds limit %d", ws.ErrMessageTooLarge, len(data), limit)
			return c.reportMalformed(ws.MESSAGE_TOO_LARGE, err)
		}
		msgType, payload, _, err := c.protocolState().decodeInbound(data, limit)
		if err != nil {
			safeLogError(c.logger(), "parse message failed", "error", err)
			return c.reportMalformed(ws.DATA_SCHEMA_ERROR, err)
		}
		messageData := &ws.ClientMessage{Type: msgType, Data: &payload, Message: &data}

		switch messageData.Type {
		case ws.HEARTBEAT:
			// 心跳时间更新
			c.updateHeartbeat()
			handler := c.onHeartbeatHandler()
			c.invokeCallback("ClientConnect.OnHeartbeat", ws.HEARTBEAT_ERROR, func() error {
				if handler == nil {
					return nil
				}
				return handler(messageData.Data)
			})
		case ws.AUTH:
			handler := c.onAuthHandler()
			c.invokeCallback("ClientConnect.OnAuth", ws.AUTH_ERROR, func() error {
				if handler == nil {
					return nil
				}
				return handler(messageData.Data)
			})
		case ws.PING:
			handler := c.onPingHandler()
			c.invokeCallback("ClientConnect.OnPing", ws.PING_ERROR, func() error {
				if handler == nil {
					return nil
				}
				return handler(messageData.Data)
			})
		case ws.PONG:
			handler := c.onPongHandler()
			c.invokeCallback("ClientConnect.OnPong", ws.WS_READ_MESSAGE_ERROR, func() error {
				if handler == nil {
					return nil
				}
				return handler(messageData.Data)
			})
		case ws.RES_CONNECT:
			// RES_CONNECT 仅为消息/回调入口；会话恢复由使用方业务处理，框架不改连接状态。
			handler := c.onReConnectHandler()
			c.invokeCallback("ClientConnect.OnReConnect", ws.RECOVER_ERROR, func() error {
				if handler == nil {
					return nil
				}
				return handler(messageData.Data)
			})
		case ws.SYS_MESSAGE:
			var payload []byte
			if messageData.Data != nil {
				payload = *messageData.Data
			}
			eventData, err := ws.ParseEventMessage(payload)
			if err != nil {
				return c.reportMalformed(ws.DATA_SCHEMA_ERROR, err)
			}
			if !ws.EventNameAllowed(c.eventNameWhitelist, eventData.EventName) {
				return c.reportMalformed(ws.DATA_SCHEMA_ERROR, fmt.Errorf("%w: event name not allowed", ws.ErrInvalidMessage))
			}
			c.dispatchEventMessage(eventData)
		default:
			handler := c.onBinaryMessageHandler()
			if handler != nil {
				panicked, cbErr := safeInvokeErr(c.logger(), "ClientConnect.OnBinaryMessage", func() error {
					return handler(uint32(messageData.Type), c, messageData.Data)
				})
				if panicked {
					c.reportErrorAsync(ws.RECOVER_ERROR, cbErr)
				} else if cbErr != nil {
					c.reportErrorAsync(ws.CALLBACK_ERROR, cbErr)
				}
			} else {
				c.reportErrorAsync(ws.UNKNOWN_MESSAGE_TYPE, fmt.Errorf("%w: binary message type %d has no handler", ws.ErrEventNotFound, messageData.Type))
			}
		}
	case websocket.TextMessage:
		if limit := c.messageLimit(); int64(len(data)) > limit {
			return c.reportMalformed(ws.MESSAGE_TOO_LARGE, fmt.Errorf("%w: frame size %d exceeds limit %d", ws.ErrMessageTooLarge, len(data), limit))
		}
		eventData, err := ws.ParseEventMessage(data)
		if err != nil {
			return c.reportMalformed(ws.DATA_SCHEMA_ERROR, err)
		}
		if !ws.EventNameAllowed(c.eventNameWhitelist, eventData.EventName) {
			return c.reportMalformed(ws.DATA_SCHEMA_ERROR, fmt.Errorf("%w: event name not allowed", ws.ErrInvalidMessage))
		}
		c.dispatchEventMessage(eventData)
	case websocket.CloseMessage:
		return true
	case websocket.PingMessage:
		// ping:客户端ping服务器
		handler := c.onPingHandler()
		c.invokeCallback("ClientConnect.OnPing", ws.PING_ERROR, func() error {
			if handler == nil {
				return nil
			}
			return handler(&data)
		})
		// 心跳时间更新
		c.updateHeartbeat()
	case websocket.PongMessage:
		// pong: 服务器ping客户端,客户端pong信息给服务器
		handler := c.onPongHandler()
		c.invokeCallback("ClientConnect.OnPong", ws.WS_READ_MESSAGE_ERROR, func() error {
			if handler == nil {
				return nil
			}
			return handler(&data)
		})
		// 心跳时间更新
		c.updateHeartbeat()
	default:
		_ = c.Close()
	}
	return true
}

// 接受。
func (c *ClientConnect) reciveData() {
	defer func() {
		if err := recover(); err != nil {
			perr := panicToError(err)
			safeLogPanic(c.logger(), "ClientConnect.reciveData", err, debug.Stack())
			c.reportErrorAsync(ws.RECOVER_ERROR, perr)
			_ = c.Close()
		}
	}()

	for {
		// 客户端不应为空,或已关闭
		if c == nil {
			return
		}

		conn, status := c.getConn()
		if conn == nil || c.isClosedStatus(status) {
			return
		}

		// 循环读取数据
		messageType, data, err := conn.ReadMessage()
		if err != nil {
			c.rwMutex.RLock()
			currentStatus := c.status
			c.rwMutex.RUnlock()
			if !c.isClosedStatus(currentStatus) {
				c.setCloseReason(err)
				c.reportErrorAsync(ws.WS_READ_MESSAGE_ERROR, err)
			}
			_ = c.Close()
			return
		}

		// 根据消息类型进行触发相应的事件
		if !c.handleMessage(messageType, data) {
			return
		}
	}
}

// Heartbeat 发送一次心跳消息。
func (c *ClientConnect) Heartbeat() error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			stopTimer(timer)
		}
	}()
	for {
		// 判断连接是否已经关闭
		if c == nil || c.rwMutex == nil {
			return nil
		}

		c.rwMutex.RLock()
		conn := c.conn
		status := c.status
		baseCtx := c.baseContext
		closed := c.closed
		c.rwMutex.RUnlock()
		if conn == nil || c.isClosedStatus(status) {
			return nil
		}

		var done <-chan struct{}
		if baseCtx != nil {
			done = baseCtx.Done()
		}
		select {
		case <-closed:
			return nil
		case <-done:
			return nil
		default:
		}

		// 发送按连接 codec 缓存的心跳帧（v1 默认字节保持不变）。
		// 异步发送队列模式仅向单写 worker 请求在业务帧间插入心跳，不占业务队列容量/预算。
		if c.sendQueue != nil {
			if err := c.requestAsyncHeartbeat(); err != nil {
				if errors.Is(err, errAsyncNotStarted) || errors.Is(err, ws.ErrNotAuthenticated) {
					return err
				}
				if errors.Is(err, ws.ErrClientClosed) || errors.Is(err, ws.ErrCloseTimeout) ||
					errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return nil
				}
				hbErr := fmt.Errorf("send heartbeat failed: %w", err)
				c.setCloseReason(hbErr)
				_ = c.Close()
				return hbErr
			}
		} else if err := c.writeMessage(websocket.BinaryMessage, c.heartbeatFrame()); err != nil {
			hbErr := fmt.Errorf("send heartbeat failed: %w", err)
			c.setCloseReason(hbErr)
			_ = c.Close()
			return hbErr
		}

		interval := c.heartbeatTimeStamp
		if interval <= 0 {
			interval = time.Second
		}
		if timer == nil {
			timer = time.NewTimer(interval)
		} else {
			timer.Reset(interval)
		}
		select {
		case <-timer.C:
		case <-done:
			return nil
		case <-closed:
			return nil
		}
	}
}

// stopTimer 停止定时器。
func stopTimer(timer *time.Timer) {
	if timer != nil {
		timer.Stop()
	}
}
