package connect

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// dialPlan 保存一次拨号所需的不可变计划；重连场景可在多次会话间安全复用。
type dialPlan struct {
	timeout     time.Duration
	rawURL      string
	dialContext func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error)
	dialer      *websocket.Dialer
	header      http.Header
}

// preparedClientConfig 是客户端配置的不可变会话快照：校验、归一化、TLS/Dialer/握手头
// 克隆与 traceparent 解析只执行一次，重连每次仍创建独立 ClientConnect 与协议/发送队列状态。
// 边界：Dialer/TLS/握手头在 ReconnectClient 构造时已深拷贝，快照在首次建连时生成并跨重连
// 会话复用；首次建连后修改 URL/Dialer/证书或配置热更新均需重建 ReconnectClient（新构造代次）。
type preparedClientConfig struct {
	id                   int64
	name                 string
	heartbeatTime        time.Duration
	rawURL               string
	readLimit            int64
	eventNameWhitelist   []string
	writeTimeout         time.Duration
	sendQueueCfg         SendQueueConfig
	writeEngineMode      string
	authGateMode         string
	writeBatchMode       string
	timerScheduler       *TimerScheduler
	writePool            *SharedWritePool
	malformedFramePolicy string
	protocolVersion      string
	mapLegacyType7       bool
	logSampleEnabled     bool
	configuredLogger     *slog.Logger
	logger               *slog.Logger
	traceID              string
	spanID               string
	traceFlags           byte
	traceArgs            []any
	plan                 dialPlan
}

// effectiveConnectTimeout 计算拨号/握手总超时（配置值优先，未配置时使用默认值并受
// 自定义 Dialer.HandshakeTimeout 上限约束）。
func effectiveConnectTimeout(conf *ClientConfig) time.Duration {
	timeout := conf.ConnectTimeout
	if timeout <= 0 {
		timeout = defaultConnectTimeout
		if conf.Dialer != nil && conf.Dialer.HandshakeTimeout > 0 && conf.Dialer.HandshakeTimeout < timeout {
			timeout = conf.Dialer.HandshakeTimeout
		}
	}
	return timeout
}

// buildDialPlan 从配置构建拨号计划；自定义 dialContext（测试注入）绕过 Dialer/握手头克隆。
func buildDialPlan(conf *ClientConfig) dialPlan {
	plan := dialPlan{
		timeout:     effectiveConnectTimeout(conf),
		rawURL:      conf.ConnectUrl,
		dialContext: conf.dialContext,
	}
	if conf.dialContext == nil {
		plan.dialer = cloneDialerForConfig(conf)
		plan.header = applyTraceparentHeader(cloneHandshakeHeader(conf.HandshakeHeader), conf.Traceparent)
	}
	return plan
}

// prepareClientSessionConfig 校验并生成不可变客户端会话配置快照。
func prepareClientSessionConfig(conf *ClientConfig) (*preparedClientConfig, error) {
	if conf == nil {
		return nil, configError(ws.ConfigErrorCodeNil, "config is nil")
	}
	readLimit := conf.MaxMessageSize
	if readLimit <= 0 {
		readLimit = defaultMaxMessageSize
	}
	eventNameWhitelist, err := normalizeEventNameWhitelist(conf.EventNameWhitelist)
	if err != nil {
		return nil, err
	}
	writeTimeout := conf.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	if err := validateWriteEngineMode(conf.WriteEngineMode); err != nil {
		return nil, err
	}
	writeEngineMode := conf.WriteEngineMode
	if writeEngineMode == "" {
		writeEngineMode = WriteEngineLegacy
	}
	if err := validateAuthGateMode(conf.AuthGateMode); err != nil {
		return nil, err
	}
	authGateMode := conf.AuthGateMode
	if authGateMode == "" {
		authGateMode = AuthGateLegacyCompat
	}
	if err := validateWriteBatchMode(conf.WriteBatchMode); err != nil {
		return nil, err
	}
	queueConfig := conf.SendQueue
	if writeEngineMode == WriteEngineSingleWriter && !queueConfig.Enabled {
		// 单写引擎同步模式复用同一有界队列/worker，但保持 SendQueue.Enabled=false 语义：
		// 先按启用配置补齐默认值，再恢复异步标志。
		queueConfig.Enabled = true
	}
	sendQueueCfg, err := normalizeSendQueueConfig(queueConfig, writeTimeout)
	if err != nil {
		return nil, err
	}
	if writeEngineMode == WriteEngineSingleWriter && !conf.SendQueue.Enabled {
		sendQueueCfg.Enabled = false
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
	prep := &preparedClientConfig{
		id:                   conf.ID,
		name:                 conf.Name,
		heartbeatTime:        conf.HeartbeatTime,
		rawURL:               conf.ConnectUrl,
		readLimit:            readLimit,
		eventNameWhitelist:   eventNameWhitelist,
		writeTimeout:         writeTimeout,
		sendQueueCfg:         sendQueueCfg,
		writeEngineMode:      writeEngineMode,
		authGateMode:         authGateMode,
		writeBatchMode:       conf.WriteBatchMode,
		timerScheduler:       conf.TimerScheduler,
		writePool:            conf.WritePool,
		malformedFramePolicy: conf.MalformedFramePolicy,
		protocolVersion:      conf.ProtocolVersion,
		mapLegacyType7:       conf.MapLegacyType7ToSYS,
		logSampleEnabled:     conf.LogSampleEnabled,
		configuredLogger:     configuredLogger,
		logger:               loggerOr(configuredLogger),
		plan:                 buildDialPlan(conf),
	}
	if tc, ok := effectiveTraceparent(conf); ok {
		prep.traceID = tc.TraceIDString()
		prep.spanID = tc.ParentIDString()
		prep.traceFlags = tc.Flags
		prep.traceArgs = []any{"trace_id", prep.traceID, "span_id", prep.spanID}
	}
	return prep, nil
}

// dialWebSocket 使用配置的拨号器与上下文建立连接；拨号/握手受 ConnectTimeout 与 ctx 取消约束。
func dialWebSocket(ctx context.Context, conf *ClientConfig) (*websocket.Conn, *http.Response, error) {
	return dialWebSocketWithPlan(ctx, buildDialPlan(conf))
}

// dialWebSocketWithPlan 使用不可变拨号计划建立连接。
func dialWebSocketWithPlan(ctx context.Context, plan dialPlan) (*websocket.Conn, *http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dialCtx, cancel := context.WithTimeout(ctx, plan.timeout)
	defer cancel()
	rawURL := plan.rawURL
	dialContext := plan.dialContext
	var dialer *websocket.Dialer
	var header http.Header
	if dialContext == nil {
		dialer = plan.dialer
		header = plan.header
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

// 默认无状态回调在连接间共享，避免每次建连/重连为每个回调构造捕获闭包。
var (
	defaultConnectByteCallback  = func(*[]byte) error { return nil }
	defaultConnectCloseCallback = func(int64, string) error { return nil }
)

// newWebSocketClientWithPrepared 使用不可变会话快照创建独立客户端连接。
// 每个会话仍独立创建协议状态、发送队列与连接生命周期状态；noAuth 为本次会话实际认证模式。
func newWebSocketClientWithPrepared(
	ctx context.Context,
	prep *preparedClientConfig,
	noAuth bool,
	task *pool.Pool,
) (*ClientConnect, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, res, err := dialWebSocketWithPlan(ctx, prep.plan)
	if err != nil {
		args := []any{"url", redactURL(prep.rawURL), "error", redactLogError(err, prep.rawURL)}
		args = append(args, prep.traceArgs...)
		prep.logger.Error("connect WebSocket service failed", args...)
		if res != nil && res.Body != nil {
			res.Body.Close()
		}
		return nil, redactError(err, prep.rawURL)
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

	wsReadLimit := prep.readLimit
	if prep.malformedFramePolicy == "default" || prep.malformedFramePolicy == "lenient" {
		// 放宽 gorilla 读上限，让略超限帧进入 handleMessage 的 malformed 策略处理；
		// 逻辑 messageLimit 仍按 readLimit 判定（strict 保持原上限）。
		wsReadLimit += protocol.ReadLimitOverhead
	}
	conn.SetReadLimit(wsReadLimit)

	events := ws.ClientEvents{}
	var sendQueue *sendQueue
	var onAsyncSendError func(SendFailure)
	errorNotifyQueueSize := 0
	if prep.sendQueueCfg.Enabled || prep.writeEngineMode == WriteEngineSingleWriter {
		sendQueue = newSendQueue(prep.sendQueueCfg)
		sendQueue.asyncEnabled = prep.sendQueueCfg.Enabled
		sendQueue.syncWait = prep.writeEngineMode == WriteEngineSingleWriter && !prep.sendQueueCfg.Enabled
		sendQueue.unifiedWriter = prep.writeEngineMode == WriteEngineSingleWriter
		onAsyncSendError = prep.sendQueueCfg.OnAsyncSendError
		errorNotifyQueueSize = prep.sendQueueCfg.ErrorNotifyQueueSize
	}
	client := &ClientConnect{
		id:                   prep.id,
		name:                 prep.name,
		status:               ws.CONNECTED,
		conn:                 conn,
		heartbeatTimeStamp:   prep.heartbeatTime,
		connectTime:          time.Now(),
		heartbeatTime:        time.Now(),
		rwMutex:              new(sync.RWMutex),
		sendMutex:            new(sync.Mutex),
		baseContext:          ctx,
		Task:                 task,
		Logger:               prep.configuredLogger,
		authReady:            false,
		event:                &events,
		closed:               make(chan struct{}),
		writeTimeout:         prep.writeTimeout,
		readLimit:            prep.readLimit,
		authCh:               make(chan struct{}),
		eventNameWhitelist:   prep.eventNameWhitelist,
		malformedFramePolicy: prep.malformedFramePolicy,
		rawURL:               prep.rawURL,
		traceID:              prep.traceID,
		spanID:               prep.spanID,
		traceFlags:           prep.traceFlags,
		logSampleEnabled:     prep.logSampleEnabled,
		sendQueue:            sendQueue,
		authGateMode:         prep.authGateMode,
		timerScheduler:       prep.timerScheduler,
		writePool:            prep.writePool,
		onAsyncSendError:     onAsyncSendError,
		errorNotifyQueueSize: errorNotifyQueueSize,
	}

	// 认证/心跳/pong/重连/关闭默认无状态回调共享同一函数，避免每会话闭包分配。
	client.OnAuth = defaultConnectByteCallback
	client.OnHeartbeat = defaultConnectByteCallback
	client.OnPong = defaultConnectByteCallback
	client.OnReConnect = defaultConnectByteCallback
	client.OnClose = defaultConnectCloseCallback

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

	if noAuth {
		client.markAuthReady()
	}
	client.proto.Store(connectProtocolForConfig(prep.protocolVersion, prep.mapLegacyType7))
	client.installControlHandlers(conn)

	return client, nil
}
