package protocol

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// ClientMessageType 二进制消息帧类型（4 字节大端头）。
type ClientMessageType uint32

// 客户端消息类型常量。
const (
	_ = iota // 首位置空
	// AUTH 认证消息类型。
	AUTH        ClientMessageType = iota // 认证
	HEARTBEAT   ClientMessageType = iota // 心跳
	PING        ClientMessageType = iota // pingMessage
	PONG        ClientMessageType = iota // pongMessage
	RES_CONNECT ClientMessageType = iota //nolint:revive // 重连；保持公开 API 兼容
	SYS_MESSAGE ClientMessageType = iota //nolint:revive // 系统消息；保持公开 API 兼容
)

// 旧版消息枚举兼容别名（已弃用，仅用于源码迁移，不再保证 wire 兼容）。
// 迁移说明：BL_MESSAGE(6) 已移除，类型 6 现为 SYS_MESSAGE；旧 SYS_MESSAGE(7) 及
// 8..19 业务常量请改用自定义 ClientMessageType（非零值）并通过 OnBinaryMessage 处理。
const (
	// Deprecated: 旧业务消息类型（值 6 现与 SYS_MESSAGE 冲突），请改用自定义类型与 OnBinaryMessage。
	BL_MESSAGE ClientMessageType = 6 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧系统消息类型值 7；当前 SYS_MESSAGE=6。
	LegacySYSMessage ClientMessageType = 7
	// Deprecated: 旧业务常量值 8，请改用自定义 ClientMessageType。
	UNKNOWN ClientMessageType = 8
	// Deprecated: 旧业务常量值 9，请改用自定义 ClientMessageType。
	ALARM ClientMessageType = 9
	// Deprecated: 旧业务常量值 10，请改用自定义 ClientMessageType。
	EVENT ClientMessageType = 10
	// Deprecated: 旧业务常量值 11，请改用自定义 ClientMessageType。
	UPFILE ClientMessageType = 11
	// Deprecated: 旧业务常量值 12，请改用自定义 ClientMessageType。
	DOWNFILE ClientMessageType = 12
	// Deprecated: 旧业务常量值 13，请改用自定义 ClientMessageType。
	CLIENT_INFO ClientMessageType = 13 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 14，请改用自定义 ClientMessageType。
	PIC_UPLOAD ClientMessageType = 14 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 15，请改用自定义 ClientMessageType。
	VIDEO_UPLOAD ClientMessageType = 15 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 16，请改用自定义 ClientMessageType。
	CONCEAL_PICUPLOAD ClientMessageType = 16 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 17，请改用自定义 ClientMessageType。
	JOIN_SPACE ClientMessageType = 17 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 18，请改用自定义 ClientMessageType。
	EXIT_SPACE ClientMessageType = 18 //nolint:revive // 保持公开 API 常量名称兼容
	// Deprecated: 旧业务常量值 19，请改用自定义 ClientMessageType。
	LOG_UPLOAD ClientMessageType = 19 //nolint:revive // 保持公开 API 常量名称兼容
)

// ClientMessage 是客户端统一发送的二进制消息结构。
type ClientMessage struct {
	Type    ClientMessageType `json:"type"`    // 类型
	Data    *[]byte           `json:"data"`    // 消息数据-消息中 json 数据部分
	Message *[]byte           `json:"message"` // 消息信息-接受/发送数据
}

// FrameHeaderSize 是 v1 二进制帧的 4 字节大端类型头长度。
const FrameHeaderSize = 4

// EncodeFrame 按 v1 wire 格式构造 4 字节大端类型头 + payload。
// 不做 Type==0 / 空 payload 校验；始终返回独立新分配的切片，不修改也不保留 payload。
func EncodeFrame(t ClientMessageType, payload []byte) []byte {
	frame := make([]byte, FrameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[:FrameHeaderSize], uint32(t))
	copy(frame[FrameHeaderSize:], payload)
	return frame
}

// NewClientMessage 创建客户端消息-进行解析（不限制负载大小）。
// 帧格式为 4 字节大端消息类型 + 裸 payload；类型 0、nil 或短于 4 字节的帧返回 ErrInvalidMessage。
func NewClientMessage(cmd *[]byte) (*ClientMessage, error) {
	return NewClientMessageWithLimit(cmd, 0)
}

// isControlMessageType 判断是否允许空 payload 的控制消息类型。
func isControlMessageType(t ClientMessageType) bool {
	return t == HEARTBEAT || t == PING || t == PONG || t == RES_CONNECT
}

// NewClientMessageWithLimit 创建客户端消息-进行解析，max>0 时限制完整帧大小（含 4 字节头）。
// 帧格式为 4 字节大端消息类型 + 裸 payload。
// 错误校验优先级：nil/短于 4 字节帧头 -> max 参数非法（max<0 或 0<max<4）-> 类型 0 ->
// 整帧超过 max(m>0)。nil 或短帧返回 ErrInvalidMessage；max<0 表示参数非法返回 ErrInvalidMessage；
// 0<max<4 小于合法最小帧头，同时包装 ErrInvalidMessage 与 ErrMessageTooLarge；类型 0 返回
// ErrInvalidMessage；超限返回 ErrMessageTooLarge；max==0 表示不限制。
// 空 payload（仅 4 字节帧头）是合法输入，此时 Data 为空切片。
func NewClientMessageWithLimit(cmd *[]byte, maxSize int64) (*ClientMessage, error) {
	if cmd == nil {
		return nil, fmt.Errorf("%w: message is nil", ErrInvalidMessage)
	}
	if len(*cmd) < 4 {
		return nil, fmt.Errorf("%w: message shorter than 4-byte header", ErrInvalidMessage)
	}
	if maxSize < 0 {
		return nil, fmt.Errorf("%w: max frame limit must not be negative", ErrInvalidMessage)
	}
	if maxSize > 0 && maxSize < 4 {
		return nil, fmt.Errorf("%w: %w: max frame limit %d is smaller than 4-byte header", ErrInvalidMessage, ErrMessageTooLarge, maxSize)
	}

	mType := binary.BigEndian.Uint32((*cmd)[:4])
	if mType == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if maxSize > 0 && int64(len(*cmd)) > maxSize {
		return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(*cmd), maxSize)
	}
	msgData := (*cmd)[4:]
	msg := &ClientMessage{
		Type:    ClientMessageType(mType),
		Data:    &msgData,
		Message: cmd,
	}

	return msg, nil
}

// NewSendMessage 创建发送消息帧（4 字节大端类型 + payload）。
// 类型 0 始终返回 ErrInvalidMessage；普通消息 data 为 nil 或空时返回 ErrInvalidMessage；
// HEARTBEAT/PING/PONG/RES_CONNECT 等控制类型允许空 payload（生成仅含 4 字节帧头的合法帧）。
func NewSendMessage(t ClientMessageType, data *[]byte) (*ClientMessage, error) {
	if t == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if data == nil {
		if !isControlMessageType(t) {
			return nil, fmt.Errorf("%w: message is nil", ErrInvalidMessage)
		}
		empty := []byte{}
		data = &empty
	}
	if len(*data) == 0 && !isControlMessageType(t) {
		return nil, fmt.Errorf("%w: message is empty", ErrInvalidMessage)
	}

	m := EncodeFrame(t, *data)

	cm := &ClientMessage{
		Type:    t,
		Data:    data,
		Message: &m,
	}
	return cm, nil
}

// NewSendMessageWithObject 发送数据根据对象。
// 先校验类型非 0（返回 ErrInvalidMessage），再进行 JSON 编码，保证类型错误优先于编码错误，
// 与 connect/根包其他发送入口的错误优先级一致。
func NewSendMessageWithObject(t ClientMessageType, obj any) (*ClientMessage, error) {
	if t == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}

	return NewSendMessage(t, &data)
}

// ClientAuthMessage 是客户端认证消息结构。
type ClientAuthMessage struct {
	ClientType ClientType `json:"type"`      // 客户端类型
	ID         int64      `json:"id"`        // 客户端ID
	Timestamp  int64      `json:"timestamp"` // 请求时间戳
	Token      string     `json:"token"`     // token认证信息
}

// ParseClientAuthMessage 解析认证消息 JSON。
func ParseClientAuthMessage(data []byte) (*ClientAuthMessage, error) {
	auth := new(ClientAuthMessage)
	if err := json.Unmarshal(data, auth); err != nil {
		return nil, fmt.Errorf("%w: parse auth message: %v", ErrInvalidMessage, err)
	}
	return auth, nil
}

// NewClientAuthMessage 接受认证消息并解析，返回携带 AUTH 类型的消息帧。
func NewClientAuthMessage(data []byte) (*ClientMessage, error) {
	if _, err := ParseClientAuthMessage(data); err != nil {
		return nil, err
	}
	payload := append([]byte(nil), data...)
	return NewSendMessage(AUTH, &payload)
}

// IsKnownMessageType 判断是否为已知消息类型。
func IsKnownMessageType(t ClientMessageType) bool {
	return t >= AUTH && t <= SYS_MESSAGE
}
