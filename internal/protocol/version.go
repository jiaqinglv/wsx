package protocol

import (
	"encoding/binary"
	"fmt"
)

// v2 帧布局（opt-in，v1 黄金帧保持不变）：
//
//	byte 0..1: 魔数 "WS" (0x57, 0x53)
//	byte 2:    版本字节 2
//	byte 3:    标志位（当前保留，必须为 0）
//	byte 4..7: 4 字节大端消息类型（非 0）
//	byte 8..:  payload
const (
	// FrameHeaderV2Size 是 v2 帧头字节数。
	FrameHeaderV2Size = 8
	// ReadLimitOverhead 是 lenient/default 策略下 gorilla 读上限额外允许的余量：
	// 让略超 MaxMessageSize 的帧进入应用层 codec/malformed 处理，同时保持内存上界有界。
	ReadLimitOverhead = 64
)

const (
	v2Magic0   byte = 0x57 // 'W'
	v2Magic1   byte = 0x53 // 'S'
	v2Version  byte = 2
	v2FlagMask byte = 0
)

// LegacyDecodeOptions 控制旧帧解码的兼容映射。
type LegacyDecodeOptions struct {
	// MapLegacyType7ToSYS 为 true 时把旧 SYS_MESSAGE 类型值 7 映射为当前 SYS_MESSAGE(6)。
	// 默认 false（不映射），此时类型 7 按自定义类型原样返回。
	MapLegacyType7ToSYS bool
}

// CodecV2 实现 opt-in v2 线格式。零值可直接使用；无状态、并发安全。
type CodecV2 struct{}

// NewCodecV2 创建 v2 Codec。
func NewCodecV2() Codec {
	return CodecV2{}
}

// String 返回编解码器名称。
func (CodecV2) String() string {
	return "codec-v2"
}

// Version 返回 v2。
func (CodecV2) Version() CodecVersion {
	return CodecVersionV2
}

// FrameHeaderSize 返回 v2 帧头长度（8 字节）。
func (CodecV2) FrameHeaderSize() int {
	return FrameHeaderV2Size
}

// EncodeFrame 按 v2 线格式编码帧，返回独立新切片。
// msgType 为 0 返回 ErrInvalidMessage；完整帧超过 MaxFrameSize 返回 ErrMessageTooLarge。
func (CodecV2) EncodeFrame(msgType ClientMessageType, payload []byte) ([]byte, error) {
	if msgType == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if len(payload) > MaxFrameSize-FrameHeaderV2Size {
		return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderV2Size+len(payload), MaxFrameSize)
	}
	frame := make([]byte, FrameHeaderV2Size+len(payload))
	frame[0] = v2Magic0
	frame[1] = v2Magic1
	frame[2] = v2Version
	frame[3] = v2FlagMask
	binary.BigEndian.PutUint32(frame[4:FrameHeaderV2Size], uint32(msgType))
	copy(frame[FrameHeaderV2Size:], payload)
	return frame, nil
}

// validateV2Frame 校验 v2 帧头/版本/标志/类型/长度并返回消息类型。
func validateV2Frame(frame []byte) (ClientMessageType, error) {
	if len(frame) < FrameHeaderV2Size {
		return 0, fmt.Errorf("%w: message shorter than %d-byte v2 header", ErrInvalidMessage, FrameHeaderV2Size)
	}
	if frame[0] != v2Magic0 || frame[1] != v2Magic1 {
		return 0, fmt.Errorf("%w: invalid v2 magic", ErrInvalidMessage)
	}
	if frame[2] != v2Version {
		return 0, fmt.Errorf("%w: version byte %d", ErrUnsupportedVersion, frame[2])
	}
	if frame[3] != v2FlagMask {
		return 0, fmt.Errorf("%w: unsupported v2 flags 0x%02x", ErrInvalidMessage, frame[3])
	}
	msgType := ClientMessageType(binary.BigEndian.Uint32(frame[4:FrameHeaderV2Size]))
	if msgType == 0 {
		return 0, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if len(frame) > MaxFrameSize {
		return 0, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(frame), MaxFrameSize)
	}
	return msgType, nil
}

// DecodeFrameView 解析 v2 帧并返回与输入 frame 共享底层数组的只读 payload 视图。
// 生命周期契约与 CodecV1.DecodeFrameView 相同：仅在 frame 生命周期内同步使用，
// 不得保存、入队、异步传递或跨 goroutine 共享；跨边界必须复制。
// 校验错误语义与非 nil 空 payload 语义与 DecodeFrame 完全一致。
func (CodecV2) DecodeFrameView(frame []byte) (ClientMessageType, []byte, error) {
	msgType, err := validateV2Frame(frame)
	if err != nil {
		return 0, nil, err
	}
	end := len(frame)
	return msgType, frame[FrameHeaderV2Size:end:end], nil
}

// DecodeFrame 解析 v2 完整帧：魔数/版本/标志/类型/长度校验后返回类型与独立拷贝 payload。
// 短帧、魔数不符、保留标志非 0 或类型为 0 返回 ErrInvalidMessage；
// 魔数匹配但版本字节不为 2 返回 ErrUnsupportedVersion；
// 整帧超过 MaxFrameSize 返回 ErrMessageTooLarge；空 payload 返回非 nil 空切片。
func (CodecV2) DecodeFrame(frame []byte) (ClientMessageType, []byte, error) {
	msgType, view, err := (CodecV2{}).DecodeFrameView(frame)
	if err != nil {
		return 0, nil, err
	}
	payload := make([]byte, len(view))
	copy(payload, view)
	return msgType, payload, nil
}

// SupportedVersions 返回当前实现支持的线格式版本（升序）的独立副本。
func SupportedVersions() []CodecVersion {
	return []CodecVersion{CodecVersionV1, CodecVersionV2}
}

// CodecForVersion 返回版本对应的编解码器；未知版本返回 ErrUnsupportedVersion。
func CodecForVersion(v CodecVersion) (Codec, error) {
	switch v {
	case CodecVersionV1:
		return CodecV1{}, nil
	case CodecVersionV2:
		return CodecV2{}, nil
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedVersion, uint8(v))
	}
}

// NegotiateVersion 在客户端候选版本与服务端支持版本中选择最高共同版本。
// supported 为空时使用 SupportedVersions()；offered 为空或无交集返回 ErrUnsupportedVersion。
// 重复版本与零值版本被忽略，结果确定。
func NegotiateVersion(offered, supported []CodecVersion) (CodecVersion, error) {
	if len(supported) == 0 {
		supported = SupportedVersions()
	}
	if len(offered) == 0 {
		return 0, fmt.Errorf("%w: no offered versions", ErrUnsupportedVersion)
	}
	var best CodecVersion
	for _, off := range offered {
		if off == 0 {
			continue
		}
		for _, sup := range supported {
			if off == sup && off > best {
				best = off
			}
		}
	}
	if best == 0 {
		return 0, fmt.Errorf("%w: no common version", ErrUnsupportedVersion)
	}
	return best, nil
}

// DecodeLegacyFrame 解析 v1 帧并按 opts 应用旧类型兼容映射。
// 与 CodecV1.DecodeFrame 相同的帧头/类型/长度校验与独立 payload 语义；
// opts.MapLegacyType7ToSYS 为 true 且类型为 7（LegacySYSMessage）时映射为 SYS_MESSAGE(6)。
func DecodeLegacyFrame(frame []byte, opts LegacyDecodeOptions) (ClientMessageType, []byte, error) {
	msgType, payload, err := CodecV1{}.DecodeFrame(frame)
	if err != nil {
		return 0, nil, err
	}
	if opts.MapLegacyType7ToSYS && msgType == LegacySYSMessage {
		msgType = SYS_MESSAGE
	}
	return msgType, payload, nil
}

// DecodeLegacyFrameView 与 DecodeLegacyFrame 校验/映射语义一致，但返回 frame 的
// 只读 payload 视图；生命周期契约与 CodecV1.DecodeFrameView 相同。
func DecodeLegacyFrameView(frame []byte, opts LegacyDecodeOptions) (ClientMessageType, []byte, error) {
	msgType, view, err := CodecV1{}.DecodeFrameView(frame)
	if err != nil {
		return 0, nil, err
	}
	if opts.MapLegacyType7ToSYS && msgType == LegacySYSMessage {
		msgType = SYS_MESSAGE
	}
	return msgType, view, nil
}
