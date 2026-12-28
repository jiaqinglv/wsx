package protocol

import (
	"encoding/binary"
	"fmt"
)

// DetectCodec 根据帧首部自动识别编解码器，供根包/connect 在每连接首帧
// 锁定 codec 并拒绝混用时识别版本（codec.Version()）。
//
// 规则：
//   - 空帧、短于 v1 帧头（4 字节）、类型为 0、整帧超过 MaxFrameSize 或无法判定的帧
//     返回错误而非默认 v1，避免非法首帧污染连接版本锁定。
//   - 以 "WS" 魔数开头的帧按 v2 候选解析，帧头必须完整且合法：
//     截断/非法、保留标志非 0、类型 0 返回 ErrInvalidMessage；
//     完整 v2 帧头中版本字节不为 2 返回 ErrUnsupportedVersion；
//     整帧超过 MaxFrameSize 返回 ErrMessageTooLarge。
//   - 其余完整合法帧按 v1 返回 CodecV1，保持 v1 黄金帧与自定义类型兼容。
//
// 无状态、并发安全，成功路径不额外分配内存。
func DetectCodec(frame []byte) (Codec, error) {
	if len(frame) < FrameHeaderSize {
		return nil, fmt.Errorf("%w: message shorter than %d-byte header", ErrInvalidMessage, FrameHeaderSize)
	}
	if frame[0] == v2Magic0 && frame[1] == v2Magic1 {
		if len(frame) < FrameHeaderV2Size {
			return nil, fmt.Errorf("%w: message shorter than %d-byte v2 header", ErrInvalidMessage, FrameHeaderV2Size)
		}
		if frame[2] != v2Version {
			return nil, fmt.Errorf("%w: magic \"WS\" with version byte %d", ErrUnsupportedVersion, frame[2])
		}
		if frame[3] != v2FlagMask {
			return nil, fmt.Errorf("%w: unsupported v2 flags 0x%02x", ErrInvalidMessage, frame[3])
		}
		if binary.BigEndian.Uint32(frame[4:FrameHeaderV2Size]) == 0 {
			return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
		}
		if len(frame) > MaxFrameSize {
			return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(frame), MaxFrameSize)
		}
		return CodecV2{}, nil
	}
	if binary.BigEndian.Uint32(frame[:FrameHeaderSize]) == 0 {
		return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
	}
	if len(frame) > MaxFrameSize {
		return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(frame), MaxFrameSize)
	}
	return CodecV1{}, nil
}
