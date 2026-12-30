// message.go 是消息协议公开 API 适配层：消息类型/帧编解码/认证消息委托给 internal/protocol。

package ws

import "github.com/jiaqinglv/wsx/internal/protocol"

// ErrInvalidMessage / ErrMessageTooLarge 由 internal/protocol 定义，并在根包导出同一错误值别名。
var (
	ErrInvalidMessage  = protocol.ErrInvalidMessage
	ErrMessageTooLarge = protocol.ErrMessageTooLarge
)

// ClientMessageType 消息类型。
type ClientMessageType = protocol.ClientMessageType

// 客户端消息类型常量（与 internal/protocol 保持一致）。
const (
	_           ClientMessageType = iota // 首位置空
	AUTH        ClientMessageType = iota // 认证
	HEARTBEAT   ClientMessageType = iota // 心跳
	PING        ClientMessageType = iota // pingMessage
	PONG        ClientMessageType = iota // pongMessage
	RES_CONNECT ClientMessageType = iota //nolint:revive // 重连；保持公开 API 兼容
	SYS_MESSAGE ClientMessageType = iota //nolint:revive // 系统消息；保持公开 API 兼容
)

// 旧版消息枚举兼容别名（已弃用，仅用于源码迁移，不再保证 wire 兼容）。
const (
	// Deprecated: 旧业务消息类型（值 6 现与 SYS_MESSAGE 冲突），请改用自定义类型与 OnBinaryMessage。
	BL_MESSAGE ClientMessageType = protocol.BL_MESSAGE //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧系统消息类型值 7；当前 SYS_MESSAGE=6。
	LegacySYSMessage ClientMessageType = protocol.LegacySYSMessage
	// Deprecated: 旧业务常量值 8，请改用自定义 ClientMessageType。
	UNKNOWN ClientMessageType = protocol.UNKNOWN
	// Deprecated: 旧业务常量值 9，请改用自定义 ClientMessageType。
	ALARM ClientMessageType = protocol.ALARM
	// Deprecated: 旧业务常量值 10，请改用自定义 ClientMessageType。
	EVENT ClientMessageType = protocol.EVENT
	// Deprecated: 旧业务常量值 11，请改用自定义 ClientMessageType。
	UPFILE ClientMessageType = protocol.UPFILE
	// Deprecated: 旧业务常量值 12，请改用自定义 ClientMessageType。
	DOWNFILE ClientMessageType = protocol.DOWNFILE
	// Deprecated: 旧业务常量值 13，请改用自定义 ClientMessageType。
	CLIENT_INFO ClientMessageType = protocol.CLIENT_INFO //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 14，请改用自定义 ClientMessageType。
	PIC_UPLOAD ClientMessageType = protocol.PIC_UPLOAD //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 15，请改用自定义 ClientMessageType。
	VIDEO_UPLOAD ClientMessageType = protocol.VIDEO_UPLOAD //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 16，请改用自定义 ClientMessageType。
	CONCEAL_PICUPLOAD ClientMessageType = protocol.CONCEAL_PICUPLOAD //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 17，请改用自定义 ClientMessageType。
	JOIN_SPACE ClientMessageType = protocol.JOIN_SPACE //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 18，请改用自定义 ClientMessageType。
	EXIT_SPACE ClientMessageType = protocol.EXIT_SPACE //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 19，请改用自定义 ClientMessageType。
	LOG_UPLOAD ClientMessageType = protocol.LOG_UPLOAD //nolint:revive // 保持公开 API 常量名称兼容
)

// ClientMessage 消息-客户端统一发送二进制消息。
type ClientMessage = protocol.ClientMessage

// ClientAuthMessage 客户端认证消息。
type ClientAuthMessage = protocol.ClientAuthMessage

// NewClientMessage 创建客户端消息-进行解析（不限制负载大小）。
func NewClientMessage(cmd *[]byte) (*ClientMessage, error) {
	return protocol.NewClientMessage(cmd)
}

// NewClientMessageWithLimit 创建客户端消息-进行解析，max>0 时限制完整帧大小（含 4 字节头）。
func NewClientMessageWithLimit(cmd *[]byte, maxSize int64) (*ClientMessage, error) {
	return protocol.NewClientMessageWithLimit(cmd, maxSize)
}

// NewSendMessage 创建发送消息帧（4 字节大端类型 + payload）。
func NewSendMessage(t ClientMessageType, data *[]byte) (*ClientMessage, error) {
	return protocol.NewSendMessage(t, data)
}

// NewSendMessageWithObject 发送数据根据对象。
func NewSendMessageWithObject(t ClientMessageType, obj any) (*ClientMessage, error) {
	return protocol.NewSendMessageWithObject(t, obj)
}

// ParseClientAuthMessage 解析认证消息 JSON。
func ParseClientAuthMessage(data []byte) (*ClientAuthMessage, error) {
	return protocol.ParseClientAuthMessage(data)
}

// NewClientAuthMessage 接受认证消息并解析，返回携带 AUTH 类型的消息帧。
func NewClientAuthMessage(data []byte) (*ClientMessage, error) {
	return protocol.NewClientAuthMessage(data)
}

// IsKnownMessageType 判断是否为已知消息类型。
func IsKnownMessageType(t ClientMessageType) bool {
	return protocol.IsKnownMessageType(t)
}
