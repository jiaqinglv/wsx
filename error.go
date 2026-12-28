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
type ClientErrorType = apierror.ClientErrorType
type Error = apierror.Error
type ErrorCategory = apierror.ErrorCategory
type EventError = apierror.EventError
type SpaceError = apierror.SpaceError
type SpaceErrorType = apierror.SpaceErrorType
type WSEventError = apierror.WSEventError
type WebsocketError = apierror.WebsocketError

const (
	AUTH_ERROR                               = apierror.AUTH_ERROR
	BroadcastErrorCategoryAuth               = apierror.BroadcastErrorCategoryAuth
	BroadcastErrorCategoryCanceled           = apierror.BroadcastErrorCategoryCanceled
	BroadcastErrorCategoryClientClosed       = apierror.BroadcastErrorCategoryClientClosed
	BroadcastErrorCategoryClientNotConnected = apierror.BroadcastErrorCategoryClientNotConnected
	// Deprecated: 与 BroadcastErrorCategoryClientClosed 同值（"client_closed"），当前无生产引用；
	// v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryClientClosed。
	BroadcastErrorCategoryClosed           = apierror.BroadcastErrorCategoryClosed
	BroadcastErrorCategoryDeleted          = apierror.BroadcastErrorCategoryDeleted
	BroadcastErrorCategoryInternal         = apierror.BroadcastErrorCategoryInternal
	BroadcastErrorCategoryNotAuthenticated = apierror.BroadcastErrorCategoryNotAuthenticated
	// Deprecated: 与 BroadcastErrorCategoryClientNotConnected 同值（"client_not_connected"），当前无生产引用；
	// v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryClientNotConnected。
	BroadcastErrorCategoryNotConnected        = apierror.BroadcastErrorCategoryNotConnected
	BroadcastErrorCategoryOther               = apierror.BroadcastErrorCategoryOther
	BroadcastErrorCategoryPanic               = apierror.BroadcastErrorCategoryPanic
	BroadcastErrorCategoryQueueFull           = apierror.BroadcastErrorCategoryQueueFull
	BroadcastErrorCategoryQueuedBytesExceeded = apierror.BroadcastErrorCategoryQueuedBytesExceeded
	// Deprecated: 与 BroadcastErrorCategoryDeleted 同值（"deleted"），当前无生产引用；
	// v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryDeleted。
	BroadcastErrorCategorySpaceDeleted = apierror.BroadcastErrorCategorySpaceDeleted
	// Deprecated: 与 BroadcastErrorCategoryAuth 同值（"auth"），当前无生产引用；
	// v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryAuth。
	BroadcastErrorCategoryUnauthorized = apierror.BroadcastErrorCategoryUnauthorized
	BroadcastErrorCategoryWrite        = apierror.BroadcastErrorCategoryWrite
	// Deprecated: 与 BroadcastErrorCategoryWrite 同值（"write"），当前无生产引用；
	// v1 保留兼容，v2 移除，新代码请使用 BroadcastErrorCategoryWrite。
	BroadcastErrorCategoryWriteError = apierror.BroadcastErrorCategoryWriteError
	CALLBACK_ERROR                   = apierror.CALLBACK_ERROR
	// Deprecated: 仅 v1 兼容保留，数值固定 100（与 EventError 0..14 隔离，禁止重排/复用）；
	// 仅测试/兼容引用，新代码请使用统一 *Error（ErrorCategoryClient）或 EventError。
	// v2 将随旧错误模型清理删除，迁移时改用 CLIENT_ERROR_SEND_MESSAGE 或统一 *Error 分类。
	CLIENT_ERROR_RED_MESSAGE  = apierror.CLIENT_ERROR_RED_MESSAGE
	CLIENT_ERROR_SEND_MESSAGE = apierror.CLIENT_ERROR_SEND_MESSAGE
	CLOSE_ERROR               = apierror.CLOSE_ERROR
	// CONNECT_INFO_ERROR 为 v1 兼容占位事件错误，固定数值 5，禁止重排 iota；
	// 当前无生产使用，新代码请使用统一 *Error；v2 再评估移除。
	CONNECT_INFO_ERROR                           = apierror.CONNECT_INFO_ERROR
	ConfigErrorCodeAddr                          = apierror.ConfigErrorCodeAddr
	ConfigErrorCodeAuthTimeout                   = apierror.ConfigErrorCodeAuthTimeout
	ConfigErrorCodeConnectTimeout                = apierror.ConfigErrorCodeConnectTimeout
	ConfigErrorCodeErrorNotifyQueueSize          = apierror.ConfigErrorCodeErrorNotifyQueueSize
	ConfigErrorCodeEventNameWhitelist            = apierror.ConfigErrorCodeEventNameWhitelist
	ConfigErrorCodeGoRoutineBlock                = apierror.ConfigErrorCodeGoRoutineBlock
	ConfigErrorCodeGoRoutineSize                 = apierror.ConfigErrorCodeGoRoutineSize
	ConfigErrorCodeHeartbeatScanMode             = apierror.ConfigErrorCodeHeartbeatScanMode
	ConfigErrorCodeHeartbeatScanShards           = apierror.ConfigErrorCodeHeartbeatScanShards
	ConfigErrorCodeHeartbeatSleep                = apierror.ConfigErrorCodeHeartbeatSleep
	ConfigErrorCodeHeartbeatTime                 = apierror.ConfigErrorCodeHeartbeatTime
	ConfigErrorCodeIdleTimeout                   = apierror.ConfigErrorCodeIdleTimeout
	ConfigErrorCodeLogSampleFirst                = apierror.ConfigErrorCodeLogSampleFirst
	ConfigErrorCodeLogSampleMaxKeys              = apierror.ConfigErrorCodeLogSampleMaxKeys
	ConfigErrorCodeLogSamplePeriod               = apierror.ConfigErrorCodeLogSamplePeriod
	ConfigErrorCodeLogSampleThereafter           = apierror.ConfigErrorCodeLogSampleThereafter
	ConfigErrorCodeMalformedFramePolicy          = apierror.ConfigErrorCodeMalformedFramePolicy
	ConfigErrorCodeProtocolVersion               = apierror.ConfigErrorCodeProtocolVersion
	ConfigErrorCodeSpaceManagerMode              = apierror.ConfigErrorCodeSpaceManagerMode
	ConfigErrorCodeUnauthControlFramePolicy      = apierror.ConfigErrorCodeUnauthControlFramePolicy
	ConfigErrorCodeServerClientsShards           = apierror.ConfigErrorCodeServerClientsShards
	ConfigErrorCodeJSON                          = apierror.ConfigErrorCodeJSON
	ConfigErrorCodeMaxConnections                = apierror.ConfigErrorCodeMaxConnections
	ConfigErrorCodeMaxMessageSize                = apierror.ConfigErrorCodeMaxMessageSize
	ConfigErrorCodeMaxQueuedBytes                = apierror.ConfigErrorCodeMaxQueuedBytes
	ConfigErrorCodeMaxTotalQueued                = apierror.ConfigErrorCodeMaxTotalQueued
	ConfigErrorCodeNil                           = apierror.ConfigErrorCodeNil
	ConfigErrorCodeOnConnectLimit                = apierror.ConfigErrorCodeOnConnectLimit
	ConfigErrorCodeSendFullPolicy                = apierror.ConfigErrorCodeSendFullPolicy
	ConfigErrorCodeSendMaxWaiterBytes            = apierror.ConfigErrorCodeSendMaxWaiterBytes
	ConfigErrorCodeSendMaxWaiters                = apierror.ConfigErrorCodeSendMaxWaiters
	ConfigErrorCodeSendQueueSize                 = apierror.ConfigErrorCodeSendQueueSize
	ConfigErrorCodeSendWaitTimeout               = apierror.ConfigErrorCodeSendWaitTimeout
	ConfigErrorCodeServerID                      = apierror.ConfigErrorCodeServerID
	ConfigErrorCodeSlowConsumerDrops             = apierror.ConfigErrorCodeSlowConsumerDrops
	ConfigErrorCodeSpaceBroadcastAuthTimeout     = apierror.ConfigErrorCodeSpaceBroadcastAuthTimeout
	ConfigErrorCodeSpaceBroadcastAuthWorkers     = apierror.ConfigErrorCodeSpaceBroadcastAuthWorkers
	ConfigErrorCodeSpaceBroadcastMaxErrorSamples = apierror.ConfigErrorCodeSpaceBroadcastMaxErrorSamples
	ConfigErrorCodeSpaceBroadcastMaxSpaces       = apierror.ConfigErrorCodeSpaceBroadcastMaxSpaces
	ConfigErrorCodeSpaceBroadcastQueueBytes      = apierror.ConfigErrorCodeSpaceBroadcastQueueBytes
	ConfigErrorCodeSpaceBroadcastQueueSize       = apierror.ConfigErrorCodeSpaceBroadcastQueueSize
	ConfigErrorCodeSpaceBroadcastWorkers         = apierror.ConfigErrorCodeSpaceBroadcastWorkers
	ConfigErrorCodeStopNotifyErrorQueueSize      = apierror.ConfigErrorCodeStopNotifyErrorQueueSize
	ConfigErrorCodeStopNotifyMode                = apierror.ConfigErrorCodeStopNotifyMode
	ConfigErrorCodeStopNotifyQueueSize           = apierror.ConfigErrorCodeStopNotifyQueueSize
	ConfigErrorCodeStopNotifyTimeout             = apierror.ConfigErrorCodeStopNotifyTimeout
	ConfigErrorCodeStopNotifyWorkers             = apierror.ConfigErrorCodeStopNotifyWorkers
	ConfigErrorCodeTLS                           = apierror.ConfigErrorCodeTLS
	ConfigErrorCodeTrustedProxies                = apierror.ConfigErrorCodeTrustedProxies
	ConfigErrorCodeWriteTimeout                  = apierror.ConfigErrorCodeWriteTimeout
	ConfigErrorCodeWriterPoolWorkers             = apierror.ConfigErrorCodeWriterPoolWorkers
	ConfigErrorCodeWriterPoolBatchSize           = apierror.ConfigErrorCodeWriterPoolBatchSize
	ConfigErrorCodeWriterPoolOverflowWorkers     = apierror.ConfigErrorCodeWriterPoolOverflowWorkers
	DATA_SCHEMA_ERROR                            = apierror.DATA_SCHEMA_ERROR
	ErrorCategoryClient                          = apierror.ErrorCategoryClient
	ErrorCategoryConfig                          = apierror.ErrorCategoryConfig
	ErrorCategoryEvent                           = apierror.ErrorCategoryEvent
	ErrorCategoryMessage                         = apierror.ErrorCategoryMessage
	ErrorCategoryServer                          = apierror.ErrorCategoryServer
	ErrorCategorySpace                           = apierror.ErrorCategorySpace
	// ErrorCodeClosed 表示目标已关闭，公开契约值 3。
	ErrorCodeClosed = apierror.ErrorCodeClosed
	// ErrorCodeConflict 表示资源状态冲突，公开契约值 4。
	ErrorCodeConflict        = apierror.ErrorCodeConflict
	ErrorCodeInvalidArgument = apierror.ErrorCodeInvalidArgument
	// ErrorCodeLimit 表示容量/配额超限，公开契约值 5。
	ErrorCodeLimit            = apierror.ErrorCodeLimit
	ErrorCodeNotFound         = apierror.ErrorCodeNotFound
	ErrorCodeState            = apierror.ErrorCodeState
	HEARTBEAT_ERROR           = apierror.HEARTBEAT_ERROR
	LegacyClientErrorCodeBase = apierror.LegacyClientErrorCodeBase
	LegacyEventErrorCodeBase  = apierror.LegacyEventErrorCodeBase
	LegacySpaceErrorCodeBase  = apierror.LegacySpaceErrorCodeBase
	MESSAGE_TOO_LARGE         = apierror.MESSAGE_TOO_LARGE
	NULL                      = apierror.NULL
	PING_ERROR                = apierror.PING_ERROR
	QUEUE_FULL_ERROR          = apierror.QUEUE_FULL_ERROR
	RECOVER_ERROR             = apierror.RECOVER_ERROR
	SPACE_ERROR_EXIT          = apierror.SPACE_ERROR_EXIT
	SPACE_ERROR_JOIN          = apierror.SPACE_ERROR_JOIN
	SPACE_ERROR_SEND          = apierror.SPACE_ERROR_SEND
	SPACE_ERROR_UNKNOWN       = apierror.SPACE_ERROR_UNKNOWN
	UNKNOWN_MESSAGE_TYPE      = apierror.UNKNOWN_MESSAGE_TYPE
	UNSUPPORTED_MESSAGE_TYPE  = apierror.UNSUPPORTED_MESSAGE_TYPE
	WRITE_MESSAGE_ERROR       = apierror.WRITE_MESSAGE_ERROR
	WS_READ_MESSAGE_ERROR     = apierror.WS_READ_MESSAGE_ERROR
)

var (
	ErrAlreadyAuthenticated          = apierror.ErrAlreadyAuthenticated
	ErrBroadcastCanceled             = apierror.ErrBroadcastCanceled
	ErrClientClosed                  = apierror.ErrClientClosed
	ErrClientNotConnected            = apierror.ErrClientNotConnected
	ErrClientNotFound                = apierror.ErrClientNotFound
	ErrCloseInProgress               = apierror.ErrCloseInProgress
	ErrCloseTimeout                  = apierror.ErrCloseTimeout
	ErrConfigInvalid                 = apierror.ErrConfigInvalid
	ErrConnectionLimit               = apierror.ErrConnectionLimit
	ErrEventNotFound                 = apierror.ErrEventNotFound
	ErrNotAuthenticated              = apierror.ErrNotAuthenticated
	ErrQueuedBytesExceeded           = apierror.ErrQueuedBytesExceeded
	ErrSendQueueFull                 = apierror.ErrSendQueueFull
	ErrSendWaitTimeout               = apierror.ErrSendWaitTimeout
	ErrServerAlreadyStarted          = apierror.ErrServerAlreadyStarted
	ErrServerClosed                  = apierror.ErrServerClosed
	ErrSpaceBroadcastAuthCapacity    = apierror.ErrSpaceBroadcastAuthCapacity
	ErrSpaceBroadcastAuthUnsupported = apierror.ErrSpaceBroadcastAuthUnsupported
	ErrSpaceBroadcastDisabled        = apierror.ErrSpaceBroadcastDisabled
	ErrSpaceBroadcastQueueFull       = apierror.ErrSpaceBroadcastQueueFull
	ErrSpaceBroadcastSpaceLimit      = apierror.ErrSpaceBroadcastSpaceLimit
	ErrSpaceConflict                 = apierror.ErrSpaceConflict
	ErrSpaceDeleted                  = apierror.ErrSpaceDeleted
	ErrSpaceNotFound                 = apierror.ErrSpaceNotFound
	ErrStopCallbacksPending          = apierror.ErrStopCallbacksPending
	ErrWouldBlock                    = apierror.ErrWouldBlock
	errWriteDeadlineExceeded         = apierror.ErrWriteDeadlineExceeded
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

func newEventErrorWithCause(t EventError, info string, cause error) *WSEventError {
	return apierror.NewEventErrorWithCause(t, info, cause)
}

func newClientErrorWithCause(t ClientErrorType, info string, cause error) *ClientError {
	return apierror.NewClientErrorWithCause(t, info, cause)
}

func newSpaceErrorWithCause(t SpaceErrorType, info string, cause error) *SpaceError {
	return apierror.NewSpaceErrorWithCause(t, info, cause)
}

func wrapRecipientError(clientID int64, err error) error {
	return apierror.WrapRecipientError(clientID, err)
}

func wrapBroadcastSendError(client *Client, err error) error {
	if client == nil {
		return err
	}
	return wrapRecipientError(client.ID, err)
}
