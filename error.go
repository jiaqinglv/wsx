// Package ws 提供 WebSocket 服务端/客户端、空间管理、异步广播与传输层公开 API。
//
// error.go 是错误模型公开 API 适配层：类型、错误码、哨兵变量与构造函数委托给 internal/apierror。
// 保留包内未导出错误构造函数与广播包装辅助，供根包实现与白盒测试使用。
package ws

import "github.com/jiaqinglv/wsx/internal/apierror"

// BroadcastErrorCategory 广播/单播收件人错误类别（公开别名）。
type BroadcastErrorCategory = apierror.BroadcastErrorCategory

// BroadcastRecipientError 广播/单播收件人结构化错误（公开别名）。
type BroadcastRecipientError = apierror.BroadcastRecipientError

// ClientError 客户端错误（公开别名）。
type ClientError = apierror.ClientError

// ClientErrorType 客户端操作错误类型（公开别名）。
type ClientErrorType = apierror.ClientErrorType

// Error 统一错误模型（公开别名）。
type Error = apierror.Error

// ErrorCategory 错误类别（公开别名）。
type ErrorCategory = apierror.ErrorCategory

// EventError 事件回调错误类型（公开别名）。
type EventError = apierror.EventError

// SpaceError 空间操作错误（公开别名）。
type SpaceError = apierror.SpaceError

// SpaceErrorType 空间错误类型（公开别名）。
type SpaceErrorType = apierror.SpaceErrorType

// WSEventError 事件错误详情（公开别名）。
type WSEventError = apierror.WSEventError //nolint:revive // 保持公开类型名 WSEventError 兼容

// WebsocketError 旧版错误接口（公开别名）。
type WebsocketError = apierror.WebsocketError

const (
	// AUTH_ERROR 认证回调失败事件错误。
	AUTH_ERROR = apierror.AUTH_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// BroadcastErrorCategoryAuth 认证/未授权类收件人错误。
	BroadcastErrorCategoryAuth = apierror.BroadcastErrorCategoryAuth
	// BroadcastErrorCategoryCanceled 广播任务被取消或超时。
	BroadcastErrorCategoryCanceled = apierror.BroadcastErrorCategoryCanceled
	// BroadcastErrorCategoryClientClosed 收件人客户端已关闭。
	BroadcastErrorCategoryClientClosed = apierror.BroadcastErrorCategoryClientClosed
	// BroadcastErrorCategoryClientNotConnected 收件人客户端未连接。
	BroadcastErrorCategoryClientNotConnected = apierror.BroadcastErrorCategoryClientNotConnected
	// BroadcastErrorCategoryClosed 是 BroadcastErrorCategoryClientClosed 的同值兼容别名（"client_closed"）。
	//
	// Deprecated: 当前无生产引用；v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryClientClosed。
	BroadcastErrorCategoryClosed = apierror.BroadcastErrorCategoryClosed
	// BroadcastErrorCategoryDeleted 目标空间已删除。
	BroadcastErrorCategoryDeleted = apierror.BroadcastErrorCategoryDeleted
	// BroadcastErrorCategoryInternal 内部错误。
	BroadcastErrorCategoryInternal = apierror.BroadcastErrorCategoryInternal
	// BroadcastErrorCategoryNotAuthenticated 收件人未认证。
	BroadcastErrorCategoryNotAuthenticated = apierror.BroadcastErrorCategoryNotAuthenticated
	// BroadcastErrorCategoryNotConnected 是 BroadcastErrorCategoryClientNotConnected 的同值兼容别名（"client_not_connected"）。
	//
	// Deprecated: 当前无生产引用；v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryClientNotConnected。
	BroadcastErrorCategoryNotConnected = apierror.BroadcastErrorCategoryNotConnected
	// BroadcastErrorCategoryOther 未归类的收件人错误。
	BroadcastErrorCategoryOther = apierror.BroadcastErrorCategoryOther
	// BroadcastErrorCategoryPanic 回调发生 panic。
	BroadcastErrorCategoryPanic = apierror.BroadcastErrorCategoryPanic
	// BroadcastErrorCategoryQueueFull 发送队列已满。
	BroadcastErrorCategoryQueueFull = apierror.BroadcastErrorCategoryQueueFull
	// BroadcastErrorCategoryQueuedBytesExceeded 排队字节超限。
	BroadcastErrorCategoryQueuedBytesExceeded = apierror.BroadcastErrorCategoryQueuedBytesExceeded
	// BroadcastErrorCategorySpaceDeleted 是 BroadcastErrorCategoryDeleted 的同值兼容别名（"deleted"）。
	//
	// Deprecated: 当前无生产引用；v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryDeleted。
	BroadcastErrorCategorySpaceDeleted = apierror.BroadcastErrorCategorySpaceDeleted
	// BroadcastErrorCategoryUnauthorized 是 BroadcastErrorCategoryAuth 的同值兼容别名（"auth"）。
	//
	// Deprecated: 当前无生产引用；v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryAuth。
	BroadcastErrorCategoryUnauthorized = apierror.BroadcastErrorCategoryUnauthorized
	// BroadcastErrorCategoryWrite 写入连接失败。
	BroadcastErrorCategoryWrite = apierror.BroadcastErrorCategoryWrite
	// BroadcastErrorCategoryWriteError 是 BroadcastErrorCategoryWrite 的同值兼容别名（"write"）。
	//
	// Deprecated: 当前无生产引用；v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryWrite。
	BroadcastErrorCategoryWriteError = apierror.BroadcastErrorCategoryWriteError
	// CALLBACK_ERROR 业务回调失败事件错误。
	CALLBACK_ERROR = apierror.CALLBACK_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// CLIENT_ERROR_RED_MESSAGE 是仅用于 v1 兼容的客户端读消息错误码（数值固定 100）。
	//
	// Deprecated: 仅测试/兼容引用，新代码请使用统一 *Error（ErrorCategoryClient）或 EventError；
	// v2 将随旧错误模型清理删除，迁移时改用 CLIENT_ERROR_SEND_MESSAGE 或统一 *Error 分类。
	CLIENT_ERROR_RED_MESSAGE = apierror.CLIENT_ERROR_RED_MESSAGE //nolint:revive // 保持公开 API 常量名称兼容
	// CLIENT_ERROR_SEND_MESSAGE 客户端发送消息错误码（101）。
	CLIENT_ERROR_SEND_MESSAGE = apierror.CLIENT_ERROR_SEND_MESSAGE //nolint:revive // 保持公开 API 常量名称兼容
	// CLOSE_ERROR 关闭连接错误事件错误。
	CLOSE_ERROR = apierror.CLOSE_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// CONNECT_INFO_ERROR 为 v1 兼容占位事件错误，固定数值 5，禁止重排 iota；
	// 当前无生产使用，新代码请使用统一 *Error；v2 再评估移除。
	CONNECT_INFO_ERROR = apierror.CONNECT_INFO_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// ConfigErrorCodeAddr 表示配置校验失败：监听地址为空。
	ConfigErrorCodeAddr = apierror.ConfigErrorCodeAddr
	// ConfigErrorCodeAuthTimeout 表示配置校验失败：auth_timeout_seconds 非法。
	ConfigErrorCodeAuthTimeout = apierror.ConfigErrorCodeAuthTimeout
	// ConfigErrorCodeConnectTimeout 表示配置校验失败：connect_timeout_seconds 或 callback_timeout_seconds 非法。
	ConfigErrorCodeConnectTimeout = apierror.ConfigErrorCodeConnectTimeout
	// ConfigErrorCodeClientErrorReportWait 表示配置校验失败：client_error_report_wait_timeout_ms 非法。
	ConfigErrorCodeClientErrorReportWait = apierror.ConfigErrorCodeClientErrorReportWait
	// ConfigErrorCodeErrorNotifyQueueSize 表示配置校验失败：异步错误通知队列大小非法。
	ConfigErrorCodeErrorNotifyQueueSize = apierror.ConfigErrorCodeErrorNotifyQueueSize
	// ConfigErrorCodeEventNameWhitelist 表示配置校验失败：事件名白名单包含空白项。
	ConfigErrorCodeEventNameWhitelist = apierror.ConfigErrorCodeEventNameWhitelist
	// ConfigErrorCodeGoRoutineBlock 表示配置校验失败：任务池阻塞队列大小非法。
	ConfigErrorCodeGoRoutineBlock = apierror.ConfigErrorCodeGoRoutineBlock
	// ConfigErrorCodeGoRoutineSize 表示配置校验失败：任务池大小非法。
	ConfigErrorCodeGoRoutineSize = apierror.ConfigErrorCodeGoRoutineSize
	// ConfigErrorCodeHeartbeatScanMode 表示配置校验失败：心跳扫描模式非法。
	ConfigErrorCodeHeartbeatScanMode = apierror.ConfigErrorCodeHeartbeatScanMode
	// ConfigErrorCodeHeartbeatScanShards 表示配置校验失败：心跳索引分片数非法。
	ConfigErrorCodeHeartbeatScanShards = apierror.ConfigErrorCodeHeartbeatScanShards
	// ConfigErrorCodeHeartbeatSleep 表示配置校验失败：心跳检测间隔非法。
	ConfigErrorCodeHeartbeatSleep = apierror.ConfigErrorCodeHeartbeatSleep
	// ConfigErrorCodeHeartbeatTime 表示配置校验失败：心跳超时非法。
	ConfigErrorCodeHeartbeatTime = apierror.ConfigErrorCodeHeartbeatTime
	// ConfigErrorCodeIdleTimeout 表示配置校验失败：空闲连接超时非法。
	ConfigErrorCodeIdleTimeout = apierror.ConfigErrorCodeIdleTimeout
	// ConfigErrorCodeLogSampleFirst 表示配置校验失败：日志采样首条配额非法。
	ConfigErrorCodeLogSampleFirst = apierror.ConfigErrorCodeLogSampleFirst
	// ConfigErrorCodeLogSampleMaxKeys 表示配置校验失败：日志采样最大键数非法。
	ConfigErrorCodeLogSampleMaxKeys = apierror.ConfigErrorCodeLogSampleMaxKeys
	// ConfigErrorCodeLogSamplePeriod 表示配置校验失败：日志采样窗口非法。
	ConfigErrorCodeLogSamplePeriod = apierror.ConfigErrorCodeLogSamplePeriod
	// ConfigErrorCodeLogSampleThereafter 表示配置校验失败：日志采样追加配额非法。
	ConfigErrorCodeLogSampleThereafter = apierror.ConfigErrorCodeLogSampleThereafter
	// ConfigErrorCodeMalformedFramePolicy 表示配置校验失败：畸形帧处理策略非法。
	ConfigErrorCodeMalformedFramePolicy = apierror.ConfigErrorCodeMalformedFramePolicy
	// ConfigErrorCodeProtocolVersion 表示配置校验失败：协议版本非法。
	ConfigErrorCodeProtocolVersion = apierror.ConfigErrorCodeProtocolVersion
	// ConfigErrorCodeSpaceManagerMode 表示配置校验失败：空间管理模式非法。
	ConfigErrorCodeSpaceManagerMode = apierror.ConfigErrorCodeSpaceManagerMode
	// ConfigErrorCodeUnauthControlFramePolicy 表示配置校验失败：未认证控制帧处理策略非法。
	ConfigErrorCodeUnauthControlFramePolicy = apierror.ConfigErrorCodeUnauthControlFramePolicy
	// ConfigErrorCodeServerClientsShards 表示配置校验失败：客户端分片数非法。
	ConfigErrorCodeServerClientsShards = apierror.ConfigErrorCodeServerClientsShards
	// ConfigErrorCodeJSON 表示配置校验失败：配置 JSON 解析失败。
	ConfigErrorCodeJSON = apierror.ConfigErrorCodeJSON
	// ConfigErrorCodeMaxConnections 表示配置校验失败：最大连接数非法。
	ConfigErrorCodeMaxConnections = apierror.ConfigErrorCodeMaxConnections
	// ConfigErrorCodeMaxMessageSize 表示配置校验失败：单帧最大字节数非法。
	ConfigErrorCodeMaxMessageSize = apierror.ConfigErrorCodeMaxMessageSize
	// ConfigErrorCodeMaxQueuedBytes 表示配置校验失败：每连接排队字节上限非法。
	ConfigErrorCodeMaxQueuedBytes = apierror.ConfigErrorCodeMaxQueuedBytes
	// ConfigErrorCodeMaxTotalQueued 表示配置校验失败：全局排队字节预算非法。
	ConfigErrorCodeMaxTotalQueued = apierror.ConfigErrorCodeMaxTotalQueued
	// ConfigErrorCodeNil 表示配置校验失败：配置对象为 nil。
	ConfigErrorCodeNil = apierror.ConfigErrorCodeNil
	// ConfigErrorCodeOnConnectLimit 表示配置校验失败：并发准入（OnConnect/升级/回调）上限非法。
	ConfigErrorCodeOnConnectLimit = apierror.ConfigErrorCodeOnConnectLimit
	// ConfigErrorCodeSendFullPolicy 表示配置校验失败：发送队列满策略非法。
	ConfigErrorCodeSendFullPolicy = apierror.ConfigErrorCodeSendFullPolicy
	// ConfigErrorCodeSendMaxWaiterBytes 表示配置校验失败：发送等待者字节上限非法。
	ConfigErrorCodeSendMaxWaiterBytes = apierror.ConfigErrorCodeSendMaxWaiterBytes
	// ConfigErrorCodeSendMaxWaiters 表示配置校验失败：发送等待者数量上限非法。
	ConfigErrorCodeSendMaxWaiters = apierror.ConfigErrorCodeSendMaxWaiters
	// ConfigErrorCodeSendQueueSize 表示配置校验失败：发送队列长度非法。
	ConfigErrorCodeSendQueueSize = apierror.ConfigErrorCodeSendQueueSize
	// ConfigErrorCodeSendWaitTimeout 表示配置校验失败：发送等待超时非法。
	ConfigErrorCodeSendWaitTimeout = apierror.ConfigErrorCodeSendWaitTimeout
	// ConfigErrorCodeServerID 表示配置校验失败：服务端 ID 非法。
	ConfigErrorCodeServerID = apierror.ConfigErrorCodeServerID
	// ConfigErrorCodeSlowConsumerDrops 表示配置校验失败：慢消费者丢弃阈值非法。
	ConfigErrorCodeSlowConsumerDrops = apierror.ConfigErrorCodeSlowConsumerDrops
	// ConfigErrorCodeSpaceBroadcastAuthTimeout 表示配置校验失败：空间异步广播认证超时非法。
	ConfigErrorCodeSpaceBroadcastAuthTimeout = apierror.ConfigErrorCodeSpaceBroadcastAuthTimeout
	// ConfigErrorCodeSpaceBroadcastAuthWorkers 表示配置校验失败：空间异步广播认证槽位数非法。
	ConfigErrorCodeSpaceBroadcastAuthWorkers = apierror.ConfigErrorCodeSpaceBroadcastAuthWorkers
	// ConfigErrorCodeSpaceBroadcastMaxErrorSamples 表示配置校验失败：空间异步广播错误样本上限非法。
	ConfigErrorCodeSpaceBroadcastMaxErrorSamples = apierror.ConfigErrorCodeSpaceBroadcastMaxErrorSamples
	// ConfigErrorCodeSpaceBroadcastMaxSpaces 表示配置校验失败：空间异步广播活动空间上限非法。
	ConfigErrorCodeSpaceBroadcastMaxSpaces = apierror.ConfigErrorCodeSpaceBroadcastMaxSpaces
	// ConfigErrorCodeSpaceBroadcastQueueBytes 表示配置校验失败：空间异步广播任务字节上限非法。
	ConfigErrorCodeSpaceBroadcastQueueBytes = apierror.ConfigErrorCodeSpaceBroadcastQueueBytes
	// ConfigErrorCodeSpaceBroadcastQueueSize 表示配置校验失败：空间异步广播队列长度非法。
	ConfigErrorCodeSpaceBroadcastQueueSize = apierror.ConfigErrorCodeSpaceBroadcastQueueSize
	// ConfigErrorCodeSpaceBroadcastWorkers 表示配置校验失败：空间异步广播 worker 数非法。
	ConfigErrorCodeSpaceBroadcastWorkers = apierror.ConfigErrorCodeSpaceBroadcastWorkers
	// ConfigErrorCodeStopNotifyErrorQueueSize 表示配置校验失败：停止通知错误队列大小非法。
	ConfigErrorCodeStopNotifyErrorQueueSize = apierror.ConfigErrorCodeStopNotifyErrorQueueSize
	// ConfigErrorCodeStopNotifyMode 表示配置校验失败：停止通知模式非法。
	ConfigErrorCodeStopNotifyMode = apierror.ConfigErrorCodeStopNotifyMode
	// ConfigErrorCodeStopNotifyQueueSize 表示配置校验失败：停止通知队列大小非法。
	ConfigErrorCodeStopNotifyQueueSize = apierror.ConfigErrorCodeStopNotifyQueueSize
	// ConfigErrorCodeStopNotifyTimeout 表示配置校验失败：停止通知超时非法。
	ConfigErrorCodeStopNotifyTimeout = apierror.ConfigErrorCodeStopNotifyTimeout
	// ConfigErrorCodeStopNotifyWorkers 表示配置校验失败：停止通知 worker 数非法。
	ConfigErrorCodeStopNotifyWorkers = apierror.ConfigErrorCodeStopNotifyWorkers
	// ConfigErrorCodeTLS 表示配置校验失败：TLS 配置或证书非法。
	ConfigErrorCodeTLS = apierror.ConfigErrorCodeTLS
	// ConfigErrorCodeTrustedProxies 表示配置校验失败：可信代理列表非法。
	ConfigErrorCodeTrustedProxies = apierror.ConfigErrorCodeTrustedProxies
	// ConfigErrorCodeWriteTimeout 表示配置校验失败：写超时非法。
	ConfigErrorCodeWriteTimeout = apierror.ConfigErrorCodeWriteTimeout
	// ConfigErrorCodeWriterPoolWorkers 表示配置校验失败：writer 池 worker 数非法。
	ConfigErrorCodeWriterPoolWorkers = apierror.ConfigErrorCodeWriterPoolWorkers
	// ConfigErrorCodeWriterPoolBatchSize 表示配置校验失败：writer 池批量大小非法。
	ConfigErrorCodeWriterPoolBatchSize = apierror.ConfigErrorCodeWriterPoolBatchSize
	// ConfigErrorCodeWriterPoolOverflowWorkers 表示配置校验失败：writer 池溢出 worker 数非法。
	ConfigErrorCodeWriterPoolOverflowWorkers = apierror.ConfigErrorCodeWriterPoolOverflowWorkers
	// DATA_SCHEMA_ERROR 数据结构错误事件错误。
	DATA_SCHEMA_ERROR = apierror.DATA_SCHEMA_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// ErrorCategoryClient 客户端错误类别。
	ErrorCategoryClient = apierror.ErrorCategoryClient
	// ErrorCategoryConfig 配置错误类别。
	ErrorCategoryConfig = apierror.ErrorCategoryConfig
	// ErrorCategoryEvent 事件错误类别。
	ErrorCategoryEvent = apierror.ErrorCategoryEvent
	// ErrorCategoryMessage 消息参数/编码错误类别。
	ErrorCategoryMessage = apierror.ErrorCategoryMessage
	// ErrorCategoryServer 服务端错误类别。
	ErrorCategoryServer = apierror.ErrorCategoryServer
	// ErrorCategorySpace 空间错误类别。
	ErrorCategorySpace = apierror.ErrorCategorySpace
	// ErrorCodeClosed 表示目标已关闭，公开契约值 3。
	ErrorCodeClosed = apierror.ErrorCodeClosed
	// ErrorCodeConflict 表示资源状态冲突，公开契约值 4。
	ErrorCodeConflict = apierror.ErrorCodeConflict
	// ErrorCodeInvalidArgument 参数非法，公开契约值 1。
	ErrorCodeInvalidArgument = apierror.ErrorCodeInvalidArgument
	// ErrorCodeLimit 表示容量/配额超限，公开契约值 5。
	ErrorCodeLimit = apierror.ErrorCodeLimit
	// ErrorCodeNotFound 资源不存在，公开契约值 2。
	ErrorCodeNotFound = apierror.ErrorCodeNotFound
	// ErrorCodeState 状态非法，公开契约值 6。
	ErrorCodeState = apierror.ErrorCodeState
	// HEARTBEAT_ERROR 心跳回调失败事件错误。
	HEARTBEAT_ERROR = apierror.HEARTBEAT_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// LegacyClientErrorCodeBase 旧客户端错误转换为 *Error 时的高位错误码基址（4000）。
	LegacyClientErrorCodeBase = apierror.LegacyClientErrorCodeBase
	// LegacyEventErrorCodeBase 旧事件错误转换为 *Error 时的高位错误码基址（3000）。
	LegacyEventErrorCodeBase = apierror.LegacyEventErrorCodeBase
	// LegacySpaceErrorCodeBase 旧空间错误转换为 *Error 时的高位错误码基址（5000）。
	LegacySpaceErrorCodeBase = apierror.LegacySpaceErrorCodeBase
	// MESSAGE_TOO_LARGE 消息超过大小限制事件错误。
	MESSAGE_TOO_LARGE = apierror.MESSAGE_TOO_LARGE //nolint:revive // 保持公开 API 常量名称兼容
	// NULL 事件错误零值（0）。
	NULL = apierror.NULL
	// PING_ERROR ping 类型错误事件错误。
	PING_ERROR = apierror.PING_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// QUEUE_FULL_ERROR 发送队列满/慢消费者事件错误。
	QUEUE_FULL_ERROR = apierror.QUEUE_FULL_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// RECOVER_ERROR 恢复错误事件错误。
	RECOVER_ERROR = apierror.RECOVER_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// SPACE_ERROR_EXIT 空间踢出连接错误码（203）。
	SPACE_ERROR_EXIT = apierror.SPACE_ERROR_EXIT //nolint:revive // 保持公开 API 常量名称兼容
	// SPACE_ERROR_JOIN 加入空间错误码（201）。
	SPACE_ERROR_JOIN = apierror.SPACE_ERROR_JOIN //nolint:revive // 保持公开 API 常量名称兼容
	// SPACE_ERROR_SEND 空间发送错误码（202）。
	SPACE_ERROR_SEND = apierror.SPACE_ERROR_SEND //nolint:revive // 保持公开 API 常量名称兼容
	// SPACE_ERROR_UNKNOWN 未知空间错误码（200）。
	SPACE_ERROR_UNKNOWN = apierror.SPACE_ERROR_UNKNOWN //nolint:revive // 保持公开 API 常量名称兼容
	// UNKNOWN_MESSAGE_TYPE 未知消息类型事件错误。
	UNKNOWN_MESSAGE_TYPE = apierror.UNKNOWN_MESSAGE_TYPE //nolint:revive // 保持公开 API 常量名称兼容
	// UNSUPPORTED_MESSAGE_TYPE 不支持的消息类型事件错误。
	UNSUPPORTED_MESSAGE_TYPE = apierror.UNSUPPORTED_MESSAGE_TYPE //nolint:revive // 保持公开 API 常量名称兼容
	// WRITE_MESSAGE_ERROR websocket 写入失败事件错误。
	WRITE_MESSAGE_ERROR = apierror.WRITE_MESSAGE_ERROR //nolint:revive // 保持公开 API 常量名称兼容
	// WS_READ_MESSAGE_ERROR websocket 读取失败事件错误。
	WS_READ_MESSAGE_ERROR = apierror.WS_READ_MESSAGE_ERROR //nolint:revive // 保持公开 API 常量名称兼容
)

var (
	// ErrAlreadyAuthenticated 客户端重复认证。
	ErrAlreadyAuthenticated = apierror.ErrAlreadyAuthenticated
	// ErrBroadcastCanceled 广播任务被取消。
	ErrBroadcastCanceled = apierror.ErrBroadcastCanceled
	// ErrClientClosed 客户端已关闭。
	ErrClientClosed = apierror.ErrClientClosed
	// ErrClientNotConnected 客户端未连接。
	ErrClientNotConnected = apierror.ErrClientNotConnected
	// ErrClientNotFound 未找到客户端。
	ErrClientNotFound = apierror.ErrClientNotFound
	// ErrCloseInProgress 客户端关闭回调进行中。
	ErrCloseInProgress = apierror.ErrCloseInProgress
	// ErrCloseTimeout 等待客户端关闭超时。
	ErrCloseTimeout = apierror.ErrCloseTimeout
	// ErrConfigInvalid 配置校验失败。
	ErrConfigInvalid = apierror.ErrConfigInvalid
	// ErrConnectionLimit 达到最大连接数。
	ErrConnectionLimit = apierror.ErrConnectionLimit
	// ErrEventNotFound 未找到事件。
	ErrEventNotFound = apierror.ErrEventNotFound
	// ErrNotAuthenticated 客户端未认证。
	ErrNotAuthenticated = apierror.ErrNotAuthenticated
	// ErrQueuedBytesExceeded 排队字节超限。
	ErrQueuedBytesExceeded = apierror.ErrQueuedBytesExceeded
	// ErrSendQueueFull 发送队列已满。
	ErrSendQueueFull = apierror.ErrSendQueueFull
	// ErrSendWaitTimeout 等待发送队列超时。
	ErrSendWaitTimeout = apierror.ErrSendWaitTimeout
	// ErrServerAlreadyStarted 服务已启动。
	ErrServerAlreadyStarted = apierror.ErrServerAlreadyStarted
	// ErrServerClosed 服务已关闭。
	ErrServerClosed = apierror.ErrServerClosed
	// ErrSpaceBroadcastAuthCapacity 异步广播认证槽位耗尽。
	ErrSpaceBroadcastAuthCapacity = apierror.ErrSpaceBroadcastAuthCapacity
	// ErrSpaceBroadcastAuthUnsupported 异步广播不支持认证回调。
	ErrSpaceBroadcastAuthUnsupported = apierror.ErrSpaceBroadcastAuthUnsupported
	// ErrSpaceBroadcastDisabled 空间异步广播未启用。
	ErrSpaceBroadcastDisabled = apierror.ErrSpaceBroadcastDisabled
	// ErrSpaceBroadcastQueueFull 异步广播任务队列已满。
	ErrSpaceBroadcastQueueFull = apierror.ErrSpaceBroadcastQueueFull
	// ErrSpaceBroadcastSpaceLimit 活动空间数达到上限。
	ErrSpaceBroadcastSpaceLimit = apierror.ErrSpaceBroadcastSpaceLimit
	// ErrSpaceConflict 空间状态冲突。
	ErrSpaceConflict = apierror.ErrSpaceConflict
	// ErrSpaceDeleted 空间已删除。
	ErrSpaceDeleted = apierror.ErrSpaceDeleted
	// ErrSpaceNotFound 未找到空间。
	ErrSpaceNotFound = apierror.ErrSpaceNotFound
	// ErrStopCallbacksPending 停止阶段回调尚未完成。
	ErrStopCallbacksPending = apierror.ErrStopCallbacksPending
	// ErrWouldBlock 等待会阻塞当前认证回调。
	ErrWouldBlock            = apierror.ErrWouldBlock
	errWriteDeadlineExceeded = apierror.ErrWriteDeadlineExceeded
)

// NewError 创建统一 *Error（category/code/message/cause）。
func NewError(category ErrorCategory, code int32, message string, cause error) *Error {
	return apierror.NewError(category, code, message, cause)
}

// NewEventError 创建事件错误。
func NewEventError(t EventError, info string) *WSEventError {
	return apierror.NewEventError(t, info)
}

// NewClientError 创建客户端错误。
func NewClientError(t ClientErrorType, info string) *ClientError {
	return apierror.NewClientError(t, info)
}

// NewSpaceError 创建空间错误。
func NewSpaceError(t SpaceErrorType, info string) *SpaceError {
	return apierror.NewSpaceError(t, info)
}

// NewBroadcastRecipientError 创建带收件人 ID 与自动分类的广播错误包装。
func NewBroadcastRecipientError(clientID int64, err error) *BroadcastRecipientError {
	return apierror.NewBroadcastRecipientError(clientID, err)
}

// newEventErrorWithCause 创建带底层 cause 的事件错误。
func newEventErrorWithCause(t EventError, info string, cause error) *WSEventError {
	return apierror.NewEventErrorWithCause(t, info, cause)
}

// newClientErrorWithCause 创建带底层 cause 的客户端错误。
func newClientErrorWithCause(t ClientErrorType, info string, cause error) *ClientError {
	return apierror.NewClientErrorWithCause(t, info, cause)
}

// newSpaceErrorWithCause 创建带底层 cause 的空间错误。
func newSpaceErrorWithCause(t SpaceErrorType, info string, cause error) *SpaceError {
	return apierror.NewSpaceErrorWithCause(t, info, cause)
}

// wrapRecipientError 委托 apierror 包装收件人错误。
func wrapRecipientError(clientID int64, err error) error {
	return apierror.WrapRecipientError(clientID, err)
}

// wrapBroadcastSendError 为广播发送错误附加收件人客户端 ID。
func wrapBroadcastSendError(client *Client, err error) error {
	if client == nil {
		return err
	}
	return wrapRecipientError(client.ID, err)
}
