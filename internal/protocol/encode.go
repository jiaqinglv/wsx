package protocol

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"unicode/utf8"
)

// AppendJSON 将 v 按 encoding/json.Marshal 语义追加到 dst 并返回扩展后的切片。
// 对常见标量/字符串/[]byte/map[string]string/map[string]any/[]string/[]any 使用
// 低分配快路径；空 map/切片、nil、含需转义字符的字符串与未覆盖类型回退到
// json.Marshal，保证输出与错误语义与标准库一致。
func AppendJSON(dst []byte, v any) ([]byte, error) {
	return appendJSONValue(dst, v, 0)
}

const maxAppendJSONDepth = 64

// appendJSONValue 将值编码并追加到 dst，常用类型走快速路径。
func appendJSONValue(dst []byte, v any, depth int) ([]byte, error) {
	// 深度超限时回退标准库编码，避免恶意嵌套导致栈溢出。
	if depth > maxAppendJSONDepth {
		b, err := json.Marshal(v)
		if err != nil {
			return dst, err
		}
		return append(dst, b...), nil
	}
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		if x {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case string:
		return appendJSONString(dst, x), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(dst, x, 10), nil
	case uintptr:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case []byte:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, x)
		return append(dst, '"'), nil
	case []string:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, s := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, s)
		}
		return append(dst, ']'), nil
	case []any:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, elem := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			dst, err = appendJSONValue(dst, elem, depth+1)
			if err != nil {
				return dst, err
			}
		}
		return append(dst, ']'), nil
	// map 输出前对键排序，保证同一 map 多次编码字节稳定（契约/测试可复现）。
	case map[string]string:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '{')
		if len(x) > 0 {
			var stack [8]string
			var keys []string
			if len(x) <= len(stack) {
				keys = stack[:0]
			} else {
				keys = make([]string, 0, len(x))
			}
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for i, k := range keys {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = appendJSONString(dst, k)
				dst = append(dst, ':')
				dst = appendJSONString(dst, x[k])
			}
		}
		return append(dst, '}'), nil
	case map[string]any:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '{')
		if len(x) > 0 {
			var stack [8]string
			var keys []string
			if len(x) <= len(stack) {
				keys = stack[:0]
			} else {
				keys = make([]string, 0, len(x))
			}
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for i, k := range keys {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = appendJSONString(dst, k)
				dst = append(dst, ':')
				var err error
				dst, err = appendJSONValue(dst, x[k], depth+1)
				if err != nil {
					return dst, err
				}
			}
		}
		return append(dst, '}'), nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return dst, err
		}
		return append(dst, b...), nil
	}
}

const jsonHex = "0123456789abcdef"

// appendJSONString 按 encoding/json.Marshal 语义（开启 HTML 安全转义）单遍写入
// JSON 字符串，避免常见转义/非 ASCII 字符串回退 json.Marshal 的临时分配。
// 仅遇到非法 UTF-8 时回退标准库，完整保留当前工具链的替换输出语义。
func appendJSONString(dst []byte, s string) []byte {
	start := len(dst)
	dst = slices.Grow(dst, len(s)+2)
	dst = append(dst, '"')
	mark := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			dst = append(dst, s[mark:i]...)
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			case '<':
				dst = append(dst, `\u003c`...)
			case '>':
				dst = append(dst, `\u003e`...)
			case '&':
				dst = append(dst, `\u0026`...)
			default:
				dst = append(dst, '\\', 'u', '0', '0', jsonHex[b>>4], jsonHex[b&0xF])
			}
			i++
			mark = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			raw, _ := json.Marshal(s)
			return append(dst[:start], raw...)
		}
		if c == '\u2028' || c == '\u2029' {
			dst = append(dst, s[mark:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', jsonHex[c&0xF])
			i += size
			mark = i
			continue
		}
		i += size
	}
	dst = append(dst, s[mark:]...)
	return append(dst, '"')
}

// SealFrame 在 buf 的 payloadStart 之前写入 codec 对应的帧头并返回最终帧切片。
// v1/v2 复用调用方缓冲（必要时把 payload 左移到帧头之后），默认编码路径不引入
// 额外分配；未知 codec 回退 EncodeFrame。返回切片归调用方独占所有权。
// payloadStart 不能为负，且 v1/v2 下不能小于对应帧头长度（含 payloadStart 超过
// len(buf) 被夹取后的有效位置），否则返回 ErrInvalidMessage；不 panic、不截断。
func SealFrame(buf []byte, payloadStart int, codec Codec, msgType ClientMessageType) ([]byte, error) {
	if payloadStart < 0 {
		return nil, fmt.Errorf("%w: payload start %d must not be negative", ErrInvalidMessage, payloadStart)
	}
	if payloadStart > len(buf) {
		payloadStart = len(buf)
	}
	switch codec.(type) {
	case CodecV1:
		if payloadStart < FrameHeaderSize {
			return nil, fmt.Errorf("%w: payload start %d is smaller than %d-byte v1 header", ErrInvalidMessage, payloadStart, FrameHeaderSize)
		}
		if msgType == 0 {
			return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
		}
		payload := buf[payloadStart:]
		if len(payload) > MaxFrameSize-FrameHeaderSize {
			return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderSize+len(payload), MaxFrameSize)
		}
		if payloadStart != FrameHeaderSize {
			copy(buf[FrameHeaderSize:], payload)
			buf = buf[:FrameHeaderSize+len(payload)]
		}
		binary.BigEndian.PutUint32(buf[:FrameHeaderSize], uint32(msgType))
		return buf, nil
	case CodecV2:
		if payloadStart < FrameHeaderV2Size {
			return nil, fmt.Errorf("%w: payload start %d is smaller than %d-byte v2 header", ErrInvalidMessage, payloadStart, FrameHeaderV2Size)
		}
		if msgType == 0 {
			return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
		}
		payload := buf[payloadStart:]
		if len(payload) > MaxFrameSize-FrameHeaderV2Size {
			return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderV2Size+len(payload), MaxFrameSize)
		}
		if payloadStart != FrameHeaderV2Size {
			copy(buf[FrameHeaderV2Size:], payload)
			buf = buf[:FrameHeaderV2Size+len(payload)]
		}
		buf[0] = v2Magic0
		buf[1] = v2Magic1
		buf[2] = v2Version
		buf[3] = v2FlagMask
		binary.BigEndian.PutUint32(buf[4:FrameHeaderV2Size], uint32(msgType))
		return buf, nil
	default:
		payload := buf[payloadStart:]
		return codec.EncodeFrame(msgType, payload)
	}
}

// MaxFrameHeaderSize 是所有内置 codec 帧头的最大字节数（v2 为 8）。
const MaxFrameHeaderSize = FrameHeaderV2Size
