package protocol

import (
	"encoding/binary"
	"fmt"
)

// CodecVersion 标识二进制帧线格式版本。
type CodecVersion uint8

const (
	// CodecVersionV1 是 4 字节大端类型头 + 裸 payload 的 v1 线格式。
	CodecVersionV1 CodecVersion = 1
	// CodecVersionV2 是带 "WS" 魔数 + 版本/标志 + 4 字节类型头的 v2 线格式（opt-in）。
	CodecVersionV2 CodecVersion = 2
	// CurrentCodecVersion 是当前默认线格式版本（保持 v1 黄金帧兼容）。
	CurrentCodecVersion = CodecVersionV1
)

// String 返回版本的可读名称；未知版本返回 "unknown(N)"。
func (v CodecVersion) String() string {
	switch v {
	case CodecVersionV1:
		return "v1"
	case CodecVersionV2:
		return "v2"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(v))
	}
}

// MaxFrameSize 是 CodecV1 允许的完整帧最大字节数（含 4 字节类型头）。
// 与默认的 MaxMessageSize 口径一致，用于在编解码边界拒绝过大输入；
// 既有 EncodeFrame/NewClientMessage 的线格式与无上限行为保持不变。
const MaxFrameSize = 4 * 1024 * 1024

// Codec 是可选加入的二进制帧编解码抽象。
// 实现必须无状态，可被多个 goroutine 并发调用。
type Codec interface {
	// EncodeFrame 将 msgType 与 payload 编码为完整帧，返回独立新切片。
	EncodeFrame(msgType ClientMessageType, payload []byte) ([]byte, error)
	// DecodeFrame 解析完整帧并返回类型与独立拷贝的 payload。
	DecodeFrame(frame []byte) (ClientMessageType, []byte, error)
	// FrameHeaderSize 返回线格式帧头字节数。
	FrameHeaderSize() int
	// Version 返回该编解码器对应的线格式版本。
	Version() CodecVersion
}

// CodecV1 实现与既有 EncodeFrame/NewClientMessage 字节级兼容的 v1 编解码器。
// 零值可直接使用；空结构体无状态，并发安全。
type CodecV1 struct{}

// NewCodecV1 创建 v1 Codec。
func NewCodecV1() Codec {
	return CodecV1{}
}

// String 返回编解码器名称。
func (CodecV1) String() string {
	return "codec-v1"
}

// Version 返回 v1。
func (CodecV1) Version() CodecVersion {
	return CodecVersionV1
}

// FrameHeaderSize 返回 v1 帧头长度（4 字节）。
func (CodecV1) FrameHeaderSize() int {
	return FrameHeaderSize
}

// EncodeFrame 按 v1 wire 格式编码帧，成功时与 EncodeFrame 输出逐字节一致。
// 边界校验：msgType 为 0 返回 ErrInvalidMessage；完整帧超过 MaxFrameSize 返回
// ErrMessageTooLarge。空 payload 对任意非零类型均合法。返回的切片独立于 payload，
// 不修改也不保留 payload。ClientMessageType 为 uint32，不存在负类型。
func (CodecV1) EncodeFrame(msgType ClientMessageType, payload []byte) ([]byte, error) {
	if msgType == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if len(payload) > MaxFrameSize-FrameHeaderSize {
		return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderSize+len(payload), MaxFrameSize)
	}
	return EncodeFrame(msgType, payload), nil
}

// validateV1Frame 校验 v1 帧头/类型/长度并返回消息类型。
func validateV1Frame(frame []byte) (ClientMessageType, error) {
	if len(frame) < FrameHeaderSize {
		return 0, fmt.Errorf("%w: message shorter than %d-byte header", ErrInvalidMessage, FrameHeaderSize)
	}
	msgType := ClientMessageType(binary.BigEndian.Uint32(frame[:FrameHeaderSize]))
	if msgType == 0 {
		return 0, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if len(frame) > MaxFrameSize {
		return 0, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(frame), MaxFrameSize)
	}
	return msgType, nil
}

// DecodeFrameView 解析 v1 帧并返回与输入 frame 共享底层数组的只读 payload 视图。
//
// 生命周期契约（内部 API，不改变 DecodeFrame 的独立拷贝语义）：
//   - 返回的 payload 仅在 frame 未被修改、未被复用且调用方不保留它时有效；
//     视图 cap 被夹取为 len，append 不会写回 frame 的尾部容量。
//   - 视图只允许在同步处理路径内立即消费；任何回调持久保存、入队、异步任务、
//     缓存或跨 goroutine 交付前必须通过 DecodeFrame 或显式复制获得独立 payload。
//   - 错误校验顺序、错误值与非 nil 空 payload 语义与 DecodeFrame 完全一致。
func (CodecV1) DecodeFrameView(frame []byte) (ClientMessageType, []byte, error) {
	msgType, err := validateV1Frame(frame)
	if err != nil {
		return 0, nil, err
	}
	end := len(frame)
	return msgType, frame[FrameHeaderSize:end:end], nil
}

// DecodeFrame 解析 v1 完整帧：4 字节大端类型头 + payload。
// 校验顺序：短于 4 字节帧头 -> 类型 0 -> 整帧超过 MaxFrameSize。
// 短帧/类型 0 返回 ErrInvalidMessage，超限返回 ErrMessageTooLarge。
// 返回的 payload 始终是独立新分配切片（空 payload 返回非 nil 空切片），
// 与输入 frame 不共享底层数组；输入 frame 不会被修改。
func (CodecV1) DecodeFrame(frame []byte) (ClientMessageType, []byte, error) {
	msgType, view, err := (CodecV1{}).DecodeFrameView(frame)
	if err != nil {
		return 0, nil, err
	}
	payload := make([]byte, len(view))
	copy(payload, view)
	return msgType, payload, nil
}
