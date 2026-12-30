// Package traceparent 实现 W3C Trace Context traceparent v00 头的最小解析、校验与格式化。
// 仅支持固定版本 00；未来版本按严格策略拒绝，避免静默接受未知语义。
package traceparent

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

const (
	// version00 是唯一支持的 W3C traceparent 版本字段值。
	version00 = "00"
	// traceparentLen 是 v00 traceparent 头的固定字符长度：00-<32>-<16>-<2>。
	traceparentLen = 55
)

var (
	// ErrInvalidTraceparent 是所有 traceparent 校验错误的基类哨兵。
	ErrInvalidTraceparent = errors.New("traceparent: invalid traceparent")
	// ErrInvalidFormat 表示整体格式错误（长度、分隔符或非小写十六进制字符）。
	ErrInvalidFormat = errors.New("traceparent: invalid format")
	// ErrUnsupportedVersion 表示版本字段不是受支持的 00。
	ErrUnsupportedVersion = errors.New("traceparent: unsupported version")
	// ErrInvalidTraceID 表示 trace-id 非法（非小写十六进制或全零）。
	ErrInvalidTraceID = errors.New("traceparent: invalid trace-id")
	// ErrInvalidParentID 表示 parent-id 非法（非小写十六进制或全零）。
	ErrInvalidParentID = errors.New("traceparent: invalid parent-id")
	// ErrInvalidFlags 表示 flags 字段不是两个小写十六进制字符。
	ErrInvalidFlags = errors.New("traceparent: invalid flags")
	// ErrInvalidTraceContext 表示作为父上下文传入的 TraceContext 不可用于派生。
	ErrInvalidTraceContext = errors.New("traceparent: invalid trace context")
	// ErrEntropy 表示从随机源读取 ID 字节失败。
	ErrEntropy = errors.New("traceparent: failed to read entropy")
)

// TraceContext 是解析后的 W3C traceparent v00 上下文。
// Flags 按规范视为不透明字节，保留任意值供调用方解释。
type TraceContext struct {
	// TraceID 16 字节 trace-id。
	TraceID [16]byte
	// ParentID 8 字节 parent-id。
	ParentID [8]byte
	// Flags 追踪标志字节（按规范不透明保留）。
	Flags byte
}

// Parse 严格解析并校验 W3C traceparent v00 头。
// 仅接受规范小写格式 `00-<32hex>-<16hex>-<2hex>`：4 个小写十六进制字段由 '-' 分隔，
// trace-id 与 parent-id 不得全零；拒绝前后空白、大写十六进制、其他版本及多余字段。
func Parse(header string) (TraceContext, error) {
	if len(header) != traceparentLen {
		return TraceContext{}, fmt.Errorf("%w: %w: got length %d, want %d", ErrInvalidTraceparent, ErrInvalidFormat, len(header), traceparentLen)
	}
	if header[2] != '-' || header[35] != '-' || header[52] != '-' {
		return TraceContext{}, fmt.Errorf("%w: %w: expected 4 hyphen-separated fields", ErrInvalidTraceparent, ErrInvalidFormat)
	}

	var ver [1]byte
	if !parseHexField(ver[:], header[:2]) {
		return TraceContext{}, fmt.Errorf("%w: %w: version is not lowercase hex", ErrInvalidTraceparent, ErrInvalidFormat)
	}
	if ver[0] != 0 {
		return TraceContext{}, fmt.Errorf("%w: %w: version %q", ErrInvalidTraceparent, ErrUnsupportedVersion, header[:2])
	}

	var ctx TraceContext
	if !parseHexField(ctx.TraceID[:], header[3:35]) {
		return TraceContext{}, fmt.Errorf("%w: %w: trace-id must be 32 lowercase hex chars", ErrInvalidTraceparent, ErrInvalidTraceID)
	}
	if isZero(ctx.TraceID[:]) {
		return TraceContext{}, fmt.Errorf("%w: %w: trace-id must not be all zero", ErrInvalidTraceparent, ErrInvalidTraceID)
	}
	if !parseHexField(ctx.ParentID[:], header[36:52]) {
		return TraceContext{}, fmt.Errorf("%w: %w: parent-id must be 16 lowercase hex chars", ErrInvalidTraceparent, ErrInvalidParentID)
	}
	if isZero(ctx.ParentID[:]) {
		return TraceContext{}, fmt.Errorf("%w: %w: parent-id must not be all zero", ErrInvalidTraceparent, ErrInvalidParentID)
	}

	var flags [1]byte
	if !parseHexField(flags[:], header[53:55]) {
		return TraceContext{}, fmt.Errorf("%w: %w: flags must be 2 lowercase hex chars", ErrInvalidTraceparent, ErrInvalidFlags)
	}
	ctx.Flags = flags[0]
	return ctx, nil
}

// String 返回规范小写格式 `00-<trace>-<span>-<flags>`。
// 不校验字段是否为零值，仅按存储字节格式化。
func (c TraceContext) String() string {
	var buf [traceparentLen]byte
	buf[0] = version00[0]
	buf[1] = version00[1]
	buf[2] = '-'
	hex.Encode(buf[3:35], c.TraceID[:])
	buf[35] = '-'
	hex.Encode(buf[36:52], c.ParentID[:])
	buf[52] = '-'
	flags := [1]byte{c.Flags}
	hex.Encode(buf[53:55], flags[:])
	return string(buf[:])
}

// IsValid 报告 TraceID 与 ParentID 是否均非全零。
func (c TraceContext) IsValid() bool {
	return !isZero(c.TraceID[:]) && !isZero(c.ParentID[:])
}

// TraceIDString 返回 32 字符小写十六进制 trace-id。
func (c TraceContext) TraceIDString() string {
	var buf [32]byte
	hex.Encode(buf[:], c.TraceID[:])
	return string(buf[:])
}

// ParentIDString 返回 16 字符小写十六进制 parent-id。
func (c TraceContext) ParentIDString() string {
	var buf [16]byte
	hex.Encode(buf[:], c.ParentID[:])
	return string(buf[:])
}

// NewRandom 使用 crypto/rand 生成全新的 TraceContext：
// 非全零 16 字节 TraceID 与非全零 8 字节 ParentID，flags 原样透传。
// 仅在随机源读取失败时返回错误。
func NewRandom(flags byte) (TraceContext, error) {
	return newFromReader(rand.Reader, flags)
}

// Child 保留当前 TraceID，生成新的非全零 ParentID，并透传 flags。
// 当当前 TraceID 全零时返回错误。
func (c TraceContext) Child(flags byte) (TraceContext, error) {
	return c.childFromReader(rand.Reader, flags)
}

// newFromReader 从 r 读取两个非全零 ID 构造 TraceContext；r 耗尽或出错时返回 ErrEntropy。
// 除测试注入确定性/故障源外，仅由 NewRandom 以 crypto/rand.Reader 调用。
func newFromReader(r io.Reader, flags byte) (TraceContext, error) {
	var c TraceContext
	if err := readNonZero(r, c.TraceID[:]); err != nil {
		return TraceContext{}, err
	}
	if err := readNonZero(r, c.ParentID[:]); err != nil {
		return TraceContext{}, err
	}
	c.Flags = flags
	return c, nil
}

// childFromReader 是 Child 的可注入随机源实现；保留 c.TraceID 并重新读取 ParentID。
func (c TraceContext) childFromReader(r io.Reader, flags byte) (TraceContext, error) {
	if isZero(c.TraceID[:]) {
		return TraceContext{}, fmt.Errorf("%w: %w: trace-id must not be all zero", ErrInvalidTraceContext, ErrInvalidTraceID)
	}
	child := TraceContext{TraceID: c.TraceID, Flags: flags}
	if err := readNonZero(r, child.ParentID[:]); err != nil {
		return TraceContext{}, err
	}
	return child, nil
}

// readNonZero 从 r 读满 dst 且要求结果非全零；读到全零时继续重读。
// 读取不足或出错时返回包装 ErrEntropy 的错误（有限读者耗尽时会自然终止重试）。
func readNonZero(r io.Reader, dst []byte) error {
	for {
		if _, err := io.ReadFull(r, dst); err != nil {
			return fmt.Errorf("%w: %w", ErrEntropy, err)
		}
		if !isZero(dst) {
			return nil
		}
	}
}

// lowerHexNibble 将小写十六进制字符转为 0..15；非法字符（含大写）返回 0xff。
func lowerHexNibble(ch byte) byte {
	switch {
	case ch >= '0' && ch <= '9':
		return ch - '0'
	case ch >= 'a' && ch <= 'f':
		return ch - 'a' + 10
	default:
		return 0xff
	}
}

// parseHexField 严格解码等长小写十六进制字段到 dst；任一字符非法返回 false。
func parseHexField(dst []byte, src string) bool {
	for i := range dst {
		hi := lowerHexNibble(src[2*i])
		lo := lowerHexNibble(src[2*i+1])
		if hi|lo == 0xff {
			return false
		}
		dst[i] = hi<<4 | lo
	}
	return true
}

// isZero 报告字节切片是否全部为零。
func isZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
