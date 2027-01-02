// Package apierror 定义统一错误模型、错误码/分类、哨兵错误与广播收件人错误包装。
// 根包通过类型/变量/函数别名保持公开错误 API 兼容。
package apierror

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrWriteDeadlineExceeded 写超时哨兵；根包内部保留 errWriteDeadlineExceeded 别名。
var ErrWriteDeadlineExceeded = errors.New("write deadline exceeded")

// EventError 事件回调错误类型。
type EventError int32 // 事件错误类型

// SpaceErrorType 空间操作错误类型。
type SpaceErrorType int32 // 空间错误类型

// ClientErrorType 客户端操作错误类型。
type ClientErrorType int32 // 客户端错误类型

// WebsocketError 是旧版 WebSocket 错误接口。
type WebsocketError interface {
	Error() string   // 错误
	GetType() int32  // 类型
	GetInfo() string // 信息
}

// 事件错误常量（保持原有 0..9 顺序，新常量追加在末尾）。
const (
	NULL                     EventError = iota // 错误类型从0开始,初始为NULL
	WS_READ_MESSAGE_ERROR    EventError = iota //nolint:revive // websocket 读取错误；保持公开 API 兼容
	UNKNOWN_MESSAGE_TYPE     EventError = iota //nolint:revive // 未知的消息类型；保持公开 API 兼容
	DATA_SCHEMA_ERROR        EventError = iota //nolint:revive // 数据结构错误；保持公开 API 兼容
	UNSUPPORTED_MESSAGE_TYPE EventError = iota //nolint:revive // 不支持的消息类型；保持公开 API 兼容
	// CONNECT_INFO_ERROR 是 v1 兼容保留的占位事件错误（数值固定为 5）。
	//
	// Deprecated: 当前生产路径未使用；为保持既有 0..9 数值兼容，严禁重排 iota 或在其前插入/删除常量；
	// 新代码请使用统一 *Error 模型与稳定的 *_ERROR 分类，v2 再评估是否移除。
	CONNECT_INFO_ERROR  EventError = iota //nolint:revive // 连接信息错误；保持公开 API 兼容
	CLOSE_ERROR         EventError = iota //nolint:revive // 关闭连接错误；保持公开 API 兼容
	RECOVER_ERROR       EventError = iota //nolint:revive // 恢复错误；保持公开 API 兼容
	PING_ERROR          EventError = iota //nolint:revive // ping 类型错误；保持公开 API 兼容
	WRITE_MESSAGE_ERROR EventError = iota //nolint:revive // websocket 写入错误；保持公开 API 兼容
	// 以下为新增事件错误，追加在既有常量之后以保持 0..9 兼容。
	AUTH_ERROR        EventError = iota //nolint:revive // 认证回调失败；保持公开 API 兼容
	HEARTBEAT_ERROR   EventError = iota //nolint:revive // 心跳回调失败；保持公开 API 兼容
	CALLBACK_ERROR    EventError = iota //nolint:revive // 业务回调失败；保持公开 API 兼容
	QUEUE_FULL_ERROR  EventError = iota //nolint:revive // 发送队列满/慢消费者；保持公开 API 兼容
	MESSAGE_TOO_LARGE EventError = iota //nolint:revive // 消息超过大小限制；保持公开 API 兼容
)

// 客户端错误常量：使用独立类别数值空间（100+），避免与 EventError(9) 等碰撞。
const (
	// CLIENT_ERROR_RED_MESSAGE 是仅用于 v1 兼容的客户端读消息错误码（数值固定 100）。
	//
	// Deprecated: 与 EventError（0..14）及 SpaceErrorType（200+）使用独立数值空间，禁止重排或复用；
	// v1 保留该常量及既有分类/errors.Is/As 语义，生产路径已使用 CLIENT_ERROR_SEND_MESSAGE 与 EventError；
	// 新代码请使用统一 *Error 模型（ErrorCategoryClient），v2 将随旧错误模型清理删除该常量。
	CLIENT_ERROR_RED_MESSAGE  ClientErrorType = 100 //nolint:revive // 读取消息错误；保持公开 API 兼容
	CLIENT_ERROR_SEND_MESSAGE ClientErrorType = 101 //nolint:revive // 发送消息错误；保持公开 API 兼容
)

// 空间错误常量：使用独立类别数值空间（200+），避免与事件/客户端错误碰撞。
const (
	SPACE_ERROR_UNKNOWN SpaceErrorType = 200 //nolint:revive // 未知空间错误；保持公开 API 兼容
	SPACE_ERROR_JOIN    SpaceErrorType = 201 //nolint:revive // 加入空间错误；保持公开 API 兼容
	SPACE_ERROR_SEND    SpaceErrorType = 202 //nolint:revive // 空间错误；保持公开 API 兼容
	SPACE_ERROR_EXIT    SpaceErrorType = 203 //nolint:revive // 空间踢出连接错误；保持公开 API 兼容
)

// =========== 统一错误模型 ===========。

// ErrorCategory 错误类别。
type ErrorCategory string

const (
	// ErrorCategoryEvent 事件回调错误类别。
	ErrorCategoryEvent ErrorCategory = "event"
	// ErrorCategoryClient 客户端错误类别。
	ErrorCategoryClient ErrorCategory = "client"
	// ErrorCategorySpace 空间操作错误类别。
	ErrorCategorySpace ErrorCategory = "space"
	// ErrorCategoryServer 服务端错误类别。
	ErrorCategoryServer ErrorCategory = "server"
	// ErrorCategoryConfig 配置校验错误类别。
	ErrorCategoryConfig ErrorCategory = "config"
	// ErrorCategoryMessage 用于消息参数/编码错误分类（生产路径使用，例如 connect 发送 nil 消息）。
	ErrorCategoryMessage ErrorCategory = "message"
)

// 通用稳定错误码（*Error.Code）；1..6 为公开数值契约，禁止重排、复用或变更语义。
const (
	ErrorCodeInvalidArgument int32 = 1
	ErrorCodeNotFound        int32 = 2
	// ErrorCodeClosed 表示目标已关闭，固定契约值 3。
	ErrorCodeClosed int32 = 3
	// ErrorCodeConflict 表示资源状态冲突，固定契约值 4。
	ErrorCodeConflict int32 = 4
	// ErrorCodeLimit 表示容量/配额超限，固定契约值 5。
	ErrorCodeLimit int32 = 5
	ErrorCodeState int32 = 6
)

// 配置校验稳定错误码（*Error.Code），调用方可按错误码区分失败原因。
const (
	ConfigErrorCodeNil                           int32 = 1001
	ConfigErrorCodeAddr                          int32 = 1002
	ConfigErrorCodeServerID                      int32 = 1003
	ConfigErrorCodeGoRoutineSize                 int32 = 1004
	ConfigErrorCodeGoRoutineBlock                int32 = 1005
	ConfigErrorCodeMaxMessageSize                int32 = 1006
	ConfigErrorCodeSendQueueSize                 int32 = 1007
	ConfigErrorCodeWriteTimeout                  int32 = 1008
	ConfigErrorCodeIdleTimeout                   int32 = 1009
	ConfigErrorCodeHeartbeatSleep                int32 = 1010
	ConfigErrorCodeHeartbeatTime                 int32 = 1011
	ConfigErrorCodeAuthTimeout                   int32 = 1012
	ConfigErrorCodeConnectTimeout                int32 = 1013
	ConfigErrorCodeMaxConnections                int32 = 1014
	ConfigErrorCodeMaxQueuedBytes                int32 = 1015
	ConfigErrorCodeMaxTotalQueued                int32 = 1016
	ConfigErrorCodeTLS                           int32 = 1017
	ConfigErrorCodeTrustedProxies                int32 = 1018
	ConfigErrorCodeEventNameWhitelist            int32 = 1019
	ConfigErrorCodeOnConnectLimit                int32 = 1020
	ConfigErrorCodeSlowConsumerDrops             int32 = 1021
	ConfigErrorCodeJSON                          int32 = 1022
	ConfigErrorCodeStopNotifyMode                int32 = 1023
	ConfigErrorCodeStopNotifyWorkers             int32 = 1024
	ConfigErrorCodeStopNotifyQueueSize           int32 = 1025
	ConfigErrorCodeStopNotifyErrorQueueSize      int32 = 1026
	ConfigErrorCodeStopNotifyTimeout             int32 = 1027
	ConfigErrorCodeSendFullPolicy                int32 = 1028
	ConfigErrorCodeSendWaitTimeout               int32 = 1029
	ConfigErrorCodeErrorNotifyQueueSize          int32 = 1030
	ConfigErrorCodeSendMaxWaiters                int32 = 1040
	ConfigErrorCodeSendMaxWaiterBytes            int32 = 1041
	ConfigErrorCodeSpaceBroadcastWorkers         int32 = 1031
	ConfigErrorCodeSpaceBroadcastQueueSize       int32 = 1032
	ConfigErrorCodeSpaceBroadcastQueueBytes      int32 = 1033
	ConfigErrorCodeSpaceBroadcastMaxSpaces       int32 = 1034
	ConfigErrorCodeSpaceBroadcastMaxErrorSamples int32 = 1035
	ConfigErrorCodeSpaceBroadcastAuthWorkers     int32 = 1036
	ConfigErrorCodeSpaceBroadcastAuthTimeout     int32 = 1037
	ConfigErrorCodeHeartbeatScanMode             int32 = 1038
	ConfigErrorCodeHeartbeatScanShards           int32 = 1039
	ConfigErrorCodeMalformedFramePolicy          int32 = 1042
	ConfigErrorCodeServerClientsShards           int32 = 1043
	ConfigErrorCodeProtocolVersion               int32 = 1044
	ConfigErrorCodeUnauthControlFramePolicy      int32 = 1045
	ConfigErrorCodeSpaceManagerMode              int32 = 1046
	ConfigErrorCodeLogSampleFirst                int32 = 1047
	ConfigErrorCodeLogSampleThereafter           int32 = 1048
	ConfigErrorCodeLogSamplePeriod               int32 = 1049
	ConfigErrorCodeLogSampleMaxKeys              int32 = 1050
	ConfigErrorCodeWriterPoolWorkers             int32 = 1051
	ConfigErrorCodeWriterPoolBatchSize           int32 = 1052
	ConfigErrorCodeWriterPoolOverflowWorkers     int32 = 1053
	ConfigErrorCodeClientErrorReportWait         int32 = 1054
)

// 旧错误类型通过 As(*Error) 转换为统一 *Error 时使用的高位错误码基址，
// 与通用 ErrorCode*(1..6) 及 ConfigErrorCode*(1000+) 数值空间隔离，避免碰撞误分类。
const (
	LegacyEventErrorCodeBase  int32 = 3000
	LegacyClientErrorCodeBase int32 = 4000
	LegacySpaceErrorCodeBase  int32 = 5000
)

// Error 统一错误类型。
type Error struct {
	// Category 错误类别，用于区分事件/客户端/空间/服务端/配置/消息。
	Category ErrorCategory
	// Code 稳定错误码；通用错误码 1..6，配置错误码 1000+，旧错误转换使用 3000+ 基址。
	Code int32
	// Message 面向调用方的错误描述。
	Message string
	// Cause 可选底层错误，供 errors.Is/As/Unwrap 沿错误链匹配。
	Cause error
}

// Error 返回错误信息，优先包含 Cause 文本。
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" && e.Cause != nil {
		return e.Message + ": " + e.Cause.Error()
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return fmt.Sprintf("ws error (category=%s, code=%d)", e.Category, e.Code)
}

// Unwrap 返回底层 Cause。
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// GetType 返回稳定错误码，使 *Error 兼容旧 WebsocketError 接口。
func (e *Error) GetType() int32 {
	if e == nil {
		return 0
	}
	return e.Code
}

// GetInfo 返回错误消息，使 *Error 兼容旧 WebsocketError 接口。
func (e *Error) GetInfo() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// GetCategory 返回错误类别；nil 接收者返回空类别。
func (e *Error) GetCategory() ErrorCategory {
	if e == nil {
		return ""
	}
	return e.Category
}

// NewError 创建统一错误。
func NewError(category ErrorCategory, code int32, message string, cause error) *Error {
	return &Error{
		Category: category,
		Code:     code,
		Message:  message,
		Cause:    cause,
	}
}

// 哨兵错误。
var (
	ErrServerClosed         = errors.New("server is closed")
	ErrServerAlreadyStarted = errors.New("server already started")
	ErrClientClosed         = errors.New("client is closed")
	ErrClientNotFound       = errors.New("client not found")
	ErrClientNotConnected   = errors.New("client is not connected")
	ErrSpaceNotFound        = errors.New("space not found")
	ErrSpaceDeleted         = errors.New("space is deleted")
	ErrSpaceConflict        = errors.New("space conflict")
	ErrConfigInvalid        = errors.New("invalid config")
	ErrNotAuthenticated     = errors.New("client is not authenticated")
	ErrSendQueueFull        = errors.New("send queue is full")
	ErrEventNotFound        = errors.New("event not found")
	ErrAlreadyAuthenticated = errors.New("already authenticated")
	ErrQueuedBytesExceeded  = errors.New("queued bytes exceeded")
	ErrConnectionLimit      = errors.New("connection limit reached")
	ErrCloseTimeout         = errors.New("client close wait timeout")
	ErrCloseInProgress      = errors.New("client close callback in progress")
	ErrSendWaitTimeout      = errors.New("send queue wait timeout")
	// ErrStopCallbacksPending 表示异步回调阶段终端槽准入/回调完成等待超时或背压。
	ErrStopCallbacksPending = errors.New("stop callbacks pending")
	// ErrSpaceBroadcastDisabled 表示空间异步广播未启用。
	ErrSpaceBroadcastDisabled = errors.New("space broadcast async is disabled")
	// ErrSpaceBroadcastQueueFull 表示空间异步广播任务队列条目已满。
	ErrSpaceBroadcastQueueFull = errors.New("space broadcast queue is full")
	// ErrSpaceBroadcastSpaceLimit 表示活动空间 coordinator 数达到上限。
	ErrSpaceBroadcastSpaceLimit = errors.New("space broadcast space limit reached")
	// ErrBroadcastCanceled 表示广播任务被 Cancel 取消。
	ErrBroadcastCanceled = errors.New("broadcast canceled")
	// ErrSpaceBroadcastAuthUnsupported 表示无认证能力路径不支持带 SpaceAuth 回调的异步广播（7b 兼容保留）。
	ErrSpaceBroadcastAuthUnsupported = errors.New("space broadcast async auth unsupported")
	// ErrSpaceBroadcastAuthCapacity 表示 7b 认证执行器固定槽位已耗尽，新请求失败关闭。
	ErrSpaceBroadcastAuthCapacity = errors.New("space broadcast auth capacity exhausted")
	// ErrWouldBlock 表示当前 goroutine 正在执行本任务的认证回调，调用 Wait 会阻塞自身。
	ErrWouldBlock = errors.New("would block")
)

// =========== Websocket Event Error ==========

// WSEventError 表示旧版 WebSocket 事件错误。
type WSEventError struct {
	Type  EventError // 事件错误类型
	Info  string     // 事件错误信息
	Cause error      // 可选的底层 cause；Error() 优先返回 Info
}

// NewEventError 创建事件错误。
func NewEventError(t EventError, info string) *WSEventError {
	return &WSEventError{
		Type: t,
		Info: info,
	}
}

// NewEventErrorWithCause 创建带底层 Cause 的事件错误。
func NewEventErrorWithCause(t EventError, info string, cause error) *WSEventError {
	return &WSEventError{
		Type:  t,
		Info:  info,
		Cause: cause,
	}
}

// Error 事件错误信息。
func (we *WSEventError) Error() string {
	if we == nil {
		return "<nil>"
	}
	if we.Info != "" {
		return we.Info
	}
	if we.Cause != nil {
		return we.Cause.Error()
	}
	return fmt.Sprintf("event error: %d", we.Type)
}

// GetType 返回事件错误类型码。
func (we *WSEventError) GetType() int32 {
	if we == nil {
		return 0
	}
	return int32(we.Type)
}

// GetInfo 返回事件错误信息。
func (we *WSEventError) GetInfo() string {
	if we == nil {
		return ""
	}
	return we.Info
}

// GetCategory 返回错误类别。
func (we *WSEventError) GetCategory() ErrorCategory { return ErrorCategoryEvent }

// Unwrap 返回可选底层 Cause；NewEventError 创建的错误 Cause 为 nil。
func (we *WSEventError) Unwrap() error {
	if we == nil {
		return nil
	}
	return we.Cause
}

// Is 支持 errors.Is 按事件错误类型匹配；若存在底层 Cause 也会转发匹配。
func (we *WSEventError) Is(target error) bool {
	if we == nil || target == nil {
		return false
	}
	if t, ok := target.(*WSEventError); ok {
		if t == we {
			return true
		}
		if t.Info != "" {
			return we.Type == t.Type && we.Info == t.Info
		}
		return we.Type == t.Type
	}
	return we.Cause != nil && errors.Is(we.Cause, target)
}

// As 支持将旧事件错误转换为统一 *Error（Category 为 event，Code 使用高位基址避免碰撞，保留 Cause）。
func (we *WSEventError) As(target any) bool {
	if we == nil {
		return false
	}
	if t, ok := target.(**Error); ok {
		*t = NewError(ErrorCategoryEvent, LegacyEventErrorCodeBase+int32(we.Type), we.Info, we.Cause)
		return true
	}
	return false
}

//	=============== client ===============。

// ClientError 客户端错误。
type ClientError struct {
	Type  ClientErrorType // 客户端错误类型
	Info  string          // 空间错误信息
	Cause error           // 可选的底层 cause；Error() 优先返回 Info
}

// NewClientError 创建客户端错误。
func NewClientError(t ClientErrorType, info string) *ClientError {
	return &ClientError{
		Type: t,
		Info: info,
	}
}

// NewClientErrorWithCause 创建带底层 Cause 的客户端错误。
func NewClientErrorWithCause(t ClientErrorType, info string, cause error) *ClientError {
	return &ClientError{
		Type:  t,
		Info:  info,
		Cause: cause,
	}
}

// Error 客户端错误信息。
func (ce *ClientError) Error() string {
	if ce == nil {
		return "<nil>"
	}
	if ce.Info != "" {
		return ce.Info
	}
	if ce.Cause != nil {
		return ce.Cause.Error()
	}
	return fmt.Sprintf("client error: %d", ce.Type)
}

// GetType 客户端错误类型。
func (ce *ClientError) GetType() int32 {
	if ce == nil {
		return 0
	}
	return int32(ce.Type)
}

// GetInfo 客户端错误信息。
func (ce *ClientError) GetInfo() string {
	if ce == nil {
		return ""
	}
	return ce.Info
}

// GetCategory 返回错误类别。
func (ce *ClientError) GetCategory() ErrorCategory { return ErrorCategoryClient }

// Unwrap 返回可选底层 Cause；NewClientError 创建的错误 Cause 为 nil。
func (ce *ClientError) Unwrap() error {
	if ce == nil {
		return nil
	}
	return ce.Cause
}

// Is 支持 errors.Is 按客户端错误类型匹配；若存在底层 Cause 也会转发匹配。
func (ce *ClientError) Is(target error) bool {
	if ce == nil || target == nil {
		return false
	}
	if t, ok := target.(*ClientError); ok {
		if t == ce {
			return true
		}
		if t.Info != "" {
			return ce.Type == t.Type && ce.Info == t.Info
		}
		return ce.Type == t.Type
	}
	return ce.Cause != nil && errors.Is(ce.Cause, target)
}

// As 支持将旧客户端错误转换为统一 *Error（Category 为 client，Code 使用高位基址避免碰撞，保留 Cause）。
func (ce *ClientError) As(target any) bool {
	if ce == nil {
		return false
	}
	if t, ok := target.(**Error); ok {
		*t = NewError(ErrorCategoryClient, LegacyClientErrorCodeBase+int32(ce.Type), ce.Info, ce.Cause)
		return true
	}
	return false
}

// ================== space =================。

// SpaceError 空间错误。
type SpaceError struct {
	Type  SpaceErrorType // 空间错误类型
	Info  string         // 空间错误信息
	Cause error          // 可选的底层 cause；Error() 优先返回 Info
}

// NewSpaceError 创建空间错误。
func NewSpaceError(t SpaceErrorType, info string) *SpaceError {
	return &SpaceError{
		Type: t,
		Info: info,
	}
}

// NewSpaceErrorWithCause 创建带底层 Cause 的空间错误。
func NewSpaceErrorWithCause(t SpaceErrorType, info string, cause error) *SpaceError {
	return &SpaceError{
		Type:  t,
		Info:  info,
		Cause: cause,
	}
}

// Error 错误信息。
func (se *SpaceError) Error() string {
	if se == nil {
		return "<nil>"
	}
	if se.Info != "" {
		return se.Info
	}
	if se.Cause != nil {
		return se.Cause.Error()
	}
	return fmt.Sprintf("space error: %d", se.Type)
}

// GetType 客户端错误类型。
func (se *SpaceError) GetType() int32 {
	if se == nil {
		return 0
	}
	return int32(se.Type)
}

// GetInfo 客户端错误信息。
func (se *SpaceError) GetInfo() string {
	if se == nil {
		return ""
	}
	return se.Info
}

// GetCategory 返回错误类别。
func (se *SpaceError) GetCategory() ErrorCategory { return ErrorCategorySpace }

// Unwrap 返回可选底层 Cause；NewSpaceError 创建的错误 Cause 为 nil。
func (se *SpaceError) Unwrap() error {
	if se == nil {
		return nil
	}
	return se.Cause
}

// Is 支持 errors.Is 按空间错误类型匹配；若存在底层 Cause 也会转发匹配。
func (se *SpaceError) Is(target error) bool {
	if se == nil || target == nil {
		return false
	}
	if t, ok := target.(*SpaceError); ok {
		if t == se {
			return true
		}
		if t.Info != "" {
			return se.Type == t.Type && se.Info == t.Info
		}
		return se.Type == t.Type
	}
	return se.Cause != nil && errors.Is(se.Cause, target)
}

// As 支持将旧空间错误转换为统一 *Error（Category 为 space，Code 使用高位基址避免碰撞，保留 Cause）。
func (se *SpaceError) As(target any) bool {
	if se == nil {
		return false
	}
	if t, ok := target.(**Error); ok {
		*t = NewError(ErrorCategorySpace, LegacySpaceErrorCodeBase+int32(se.Type), se.Info, se.Cause)
		return true
	}
	return false
}

// =========== 广播/单播收件人结构化错误 ===========

// BroadcastErrorCategory 广播/单播收件人错误类别。
type BroadcastErrorCategory string

const (
	// BroadcastErrorCategoryOther 未归类的收件人错误。
	BroadcastErrorCategoryOther BroadcastErrorCategory = "other"
	// BroadcastErrorCategoryAuth 认证/未授权类收件人错误。
	BroadcastErrorCategoryAuth BroadcastErrorCategory = "auth"
	// BroadcastErrorCategoryUnauthorized 是 BroadcastErrorCategoryAuth 的同值兼容别名（"auth"）。
	//
	// Deprecated: 当前无生产引用；v1 保留以兼容旧调用方，v2 移除后请迁移到 BroadcastErrorCategoryAuth。
	BroadcastErrorCategoryUnauthorized BroadcastErrorCategory = "auth"
	// BroadcastErrorCategoryNotAuthenticated 收件人未认证。
	BroadcastErrorCategoryNotAuthenticated BroadcastErrorCategory = "not_authenticated"
	// BroadcastErrorCategoryClientClosed 收件人客户端已关闭。
	BroadcastErrorCategoryClientClosed BroadcastErrorCategory = "client_closed"
	// BroadcastErrorCategoryClosed 是 BroadcastErrorCategoryClientClosed 的同值兼容别名（"client_closed"）。
	//
	// Deprecated: 当前无生产引用；v1 保留以兼容旧调用方，v2 移除后请迁移到 BroadcastErrorCategoryClientClosed。
	BroadcastErrorCategoryClosed BroadcastErrorCategory = "client_closed"
	// BroadcastErrorCategoryClientNotConnected 收件人客户端未连接。
	BroadcastErrorCategoryClientNotConnected BroadcastErrorCategory = "client_not_connected"
	// BroadcastErrorCategoryNotConnected 是 BroadcastErrorCategoryClientNotConnected 的同值兼容别名（"client_not_connected"）。
	//
	// Deprecated: 当前无生产引用；v1 保留以兼容旧调用方，v2 移除后请迁移到 BroadcastErrorCategoryClientNotConnected。
	BroadcastErrorCategoryNotConnected BroadcastErrorCategory = "client_not_connected"
	// BroadcastErrorCategoryQueueFull 发送队列已满。
	BroadcastErrorCategoryQueueFull BroadcastErrorCategory = "queue_full"
	// BroadcastErrorCategoryQueuedBytesExceeded 排队字节超限。
	BroadcastErrorCategoryQueuedBytesExceeded BroadcastErrorCategory = "queued_bytes_exceeded"
	// BroadcastErrorCategoryWrite 写入连接失败。
	BroadcastErrorCategoryWrite BroadcastErrorCategory = "write"
	// BroadcastErrorCategoryWriteError 是 BroadcastErrorCategoryWrite 的同值兼容别名（"write"）。
	//
	// Deprecated: 当前无生产引用；v1 保留以兼容旧调用方，v2 移除后请迁移到 BroadcastErrorCategoryWrite。
	BroadcastErrorCategoryWriteError BroadcastErrorCategory = "write"
	// BroadcastErrorCategoryPanic 回调发生 panic。
	BroadcastErrorCategoryPanic BroadcastErrorCategory = "panic"
	// BroadcastErrorCategoryInternal 内部错误。
	BroadcastErrorCategoryInternal BroadcastErrorCategory = "internal"
	// BroadcastErrorCategoryDeleted 目标空间已删除。
	BroadcastErrorCategoryDeleted BroadcastErrorCategory = "deleted"
	// BroadcastErrorCategorySpaceDeleted 是 BroadcastErrorCategoryDeleted 的同值兼容别名（"deleted"）。
	//
	// Deprecated: 当前无生产引用；v1 保留以兼容旧调用方，v2 移除后请迁移到 BroadcastErrorCategoryDeleted。
	BroadcastErrorCategorySpaceDeleted BroadcastErrorCategory = "deleted"
	// BroadcastErrorCategoryCanceled 广播任务被取消或超时。
	BroadcastErrorCategoryCanceled BroadcastErrorCategory = "canceled"
)

// BroadcastRecipientError 包装广播/单播收件人错误，保留底层错误链并附带收件人 ID 与类别。
// Error() 返回底层错误原文本；errors.Is/errors.As 通过 Unwrap 保持对底层错误链的兼容。
type BroadcastRecipientError struct {
	clientID int64
	category BroadcastErrorCategory
	err      error
}

// NewBroadcastRecipientError 为指定收件人创建结构化包装错误并自动分类。
func NewBroadcastRecipientError(clientID int64, err error) *BroadcastRecipientError {
	return &BroadcastRecipientError{
		clientID: clientID,
		category: ClassifyBroadcastError(err),
		err:      err,
	}
}

// Error 返回底层错误原文本；nil 接收者或 nil 底层错误安全返回。
func (e *BroadcastRecipientError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.err == nil {
		return ""
	}
	return e.err.Error()
}

// Unwrap 返回底层错误，保持 errors.Is/errors.As 错误链。
func (e *BroadcastRecipientError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

// ClientID 返回收件人客户端 ID；nil 接收者返回 0。
func (e *BroadcastRecipientError) ClientID() int64 {
	if e == nil {
		return 0
	}
	return e.clientID
}

// Category 返回收件人错误类别；nil 接收者返回 other。
func (e *BroadcastRecipientError) Category() BroadcastErrorCategory {
	if e == nil {
		return BroadcastErrorCategoryOther
	}
	return e.category
}

// GetType 兼容旧 WebsocketError 接口：内层实现 WebsocketError 时委托其 GetType，否则返回 0。
func (e *BroadcastRecipientError) GetType() int32 {
	if e == nil || e.err == nil {
		return 0
	}
	if webErr, ok := e.err.(WebsocketError); ok {
		return webErr.GetType()
	}
	return 0
}

// GetInfo 兼容旧 WebsocketError 接口：内层实现 WebsocketError 时委托其 GetInfo，
// 否则回退到底层错误原文本（nil 安全返回空串）。
func (e *BroadcastRecipientError) GetInfo() string {
	if e == nil || e.err == nil {
		return ""
	}
	if webErr, ok := e.err.(WebsocketError); ok {
		return webErr.GetInfo()
	}
	return e.err.Error()
}

// GetCategory 兼容旧错误类别读取：优先 errors.As 到统一 *Error，再委托内层
// 分类接口，否则返回空类别。
func (e *BroadcastRecipientError) GetCategory() ErrorCategory {
	if e == nil || e.err == nil {
		return ""
	}
	var unified *Error
	if errors.As(e.err, &unified) && unified != nil {
		return unified.Category
	}
	var categorized interface{ GetCategory() ErrorCategory }
	if errors.As(e.err, &categorized) {
		return categorized.GetCategory()
	}
	return ""
}

var _ WebsocketError = (*BroadcastRecipientError)(nil)

// ClassifyBroadcastError 将可识别的底层错误文本/哨兵归一为稳定广播错误类别。
// 优先按 errors.Is 哨兵精确分类，再以文本兜底。
func ClassifyBroadcastError(err error) BroadcastErrorCategory {
	if err == nil {
		return BroadcastErrorCategoryOther
	}
	msg := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, ErrSpaceDeleted):
		return BroadcastErrorCategoryDeleted
	case errors.Is(err, ErrBroadcastCanceled), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return BroadcastErrorCategoryCanceled
	case errors.Is(err, ErrNotAuthenticated):
		if strings.Contains(msg, "not authenticated") {
			return BroadcastErrorCategoryNotAuthenticated
		}
		if strings.Contains(msg, "auth") || strings.Contains(msg, "unauthorized") {
			return BroadcastErrorCategoryAuth
		}
		return BroadcastErrorCategoryNotAuthenticated
	case errors.Is(err, ErrClientNotConnected):
		return BroadcastErrorCategoryClientNotConnected
	case errors.Is(err, ErrClientClosed):
		return BroadcastErrorCategoryClientClosed
	case errors.Is(err, ErrSendQueueFull):
		return BroadcastErrorCategoryQueueFull
	case errors.Is(err, ErrQueuedBytesExceeded):
		return BroadcastErrorCategoryQueuedBytesExceeded
	case errors.Is(err, ErrWriteDeadlineExceeded):
		return BroadcastErrorCategoryWrite
	}
	switch {
	case strings.Contains(msg, "deleted"):
		return BroadcastErrorCategoryDeleted
	case strings.Contains(msg, "not authenticated"):
		return BroadcastErrorCategoryNotAuthenticated
	case strings.Contains(msg, "unauthorized") || strings.Contains(msg, "auth"):
		return BroadcastErrorCategoryAuth
	case strings.Contains(msg, "not connected"):
		return BroadcastErrorCategoryClientNotConnected
	case strings.Contains(msg, "client is close") || strings.Contains(msg, "client is closed") || strings.Contains(msg, "client closed"):
		return BroadcastErrorCategoryClientClosed
	case strings.Contains(msg, "queue is full") || strings.Contains(msg, "queue full"):
		return BroadcastErrorCategoryQueueFull
	case strings.Contains(msg, "queued bytes exceeded"):
		return BroadcastErrorCategoryQueuedBytesExceeded
	case strings.Contains(msg, "write"):
		return BroadcastErrorCategoryWrite
	case strings.Contains(msg, "panic") || strings.Contains(msg, "runtime error"):
		return BroadcastErrorCategoryPanic
	case strings.Contains(msg, "internal"):
		return BroadcastErrorCategoryInternal
	default:
		return BroadcastErrorCategoryOther
	}
}

// WrapRecipientError 为收件人错误创建结构化包装；nil 错误保持 nil，避免额外对象与 panic。
func WrapRecipientError(clientID int64, err error) error {
	if err == nil {
		return nil
	}
	return NewBroadcastRecipientError(clientID, err)
}
