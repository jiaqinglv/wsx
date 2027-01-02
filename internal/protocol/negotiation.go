package protocol

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Mode 是连接协议版本的内部归一化模式。
type Mode uint8

const (
	// ModeV1 固定 v1 线格式。
	ModeV1 Mode = iota
	// ModeV2 固定 v2 线格式。
	ModeV2
	// ModeAuto 协商优先 v2：首帧入站嗅探锁定，出站先发先锁 v2。
	ModeAuto
)

// DefaultMaxMalformedFrames 是 default 畸形帧策略的连接级关闭阈值。
const DefaultMaxMalformedFrames = 16

// StateView 是根包/connect 连接协议状态的最小只读视图。
// 调用方本地状态类型实现该接口，以保留各自字段布局与共享状态指针身份。
type StateView interface {
	ProtocolCodec() Codec
	ProtocolVersion() CodecVersion
	ProtocolLocked() bool
}

// StateHooks 注入调用方本地状态的构造与固定版本共享状态。
type StateHooks[S StateView] struct {
	NewLocked func(codec Codec, version CodecVersion, heartbeat []byte) *S
	Auto      *S
	V1        *S
	V2        *S
}

// Options 注入协议状态机的可配置行为。
type Options struct {
	// MapLegacyType7ToSYS 为 true 时仅在 v1 解码把旧类型 7 映射为 SYS_MESSAGE。
	MapLegacyType7ToSYS bool
	// HeartbeatFrame 为 nil 时使用默认心跳帧编码（HEARTBEAT + payload {20}）；
	// 非 nil 时按 codec 生成心跳帧缓存。
	HeartbeatFrame func(Codec) []byte
	// ClassifyError 为 nil 时使用 ClassifyDecodeError。
	ClassifyError func(error) ErrorClass
}

// ErrorClass 是解码错误的事件分类（由调用方映射到公开 EventError）。
type ErrorClass uint8

const (
	// ErrorClassMalformed 表示数据/协议格式错误（对应 DATA_SCHEMA_ERROR）。
	ErrorClassMalformed ErrorClass = iota
	// ErrorClassTooLarge 表示超过帧大小上限（对应 MESSAGE_TOO_LARGE）。
	ErrorClassTooLarge
)

// ClassifyDecodeError 返回解码错误的统一分类：包装 ErrMessageTooLarge 归为超限，
// 其余（畸形帧/版本混用/不支持版本）归为格式错误。
func ClassifyDecodeError(err error) ErrorClass {
	if errors.Is(err, ErrMessageTooLarge) {
		return ErrorClassTooLarge
	}
	return ErrorClassMalformed
}

// DecodeErrorClass 按 opts 注入的分类器（默认 ClassifyDecodeError）分类解码错误。
func DecodeErrorClass(err error, opts Options) ErrorClass {
	if opts.ClassifyError != nil {
		return opts.ClassifyError(err)
	}
	return ClassifyDecodeError(err)
}

// DecideMalformedFrame 按畸形帧策略与累计计数（含当前帧）决定是否继续读取：
//   - "default"：累计达到 DefaultMaxMalformedFrames 后关闭；
//   - "lenient"：始终继续；
//   - ""/"strict" 及其他：立即关闭。
func DecideMalformedFrame(policy string, malformedCount int64) bool {
	switch policy {
	case "default":
		return malformedCount < DefaultMaxMalformedFrames
	case "lenient":
		return true
	default:
		return false
	}
}

// DefaultHeartbeatFrame 编码默认心跳帧（HEARTBEAT + payload {20}）。
func DefaultHeartbeatFrame(codec Codec) []byte {
	frame, _ := codec.EncodeFrame(HEARTBEAT, []byte{20})
	return frame
}

func (o Options) heartbeat(codec Codec) []byte {
	if o.HeartbeatFrame != nil {
		return o.HeartbeatFrame(codec)
	}
	return DefaultHeartbeatFrame(codec)
}

// NormalizeMode 将协议版本配置归一为内部模式常量（""/"auto" 均协商优先 v2）。
func NormalizeMode(version string) uint8 {
	switch version {
	case "v1":
		return uint8(ModeV1)
	case "v2":
		return uint8(ModeV2)
	default:
		return uint8(ModeAuto)
	}
}

// InitialState 返回模式对应的初始锁定状态（auto 为共享未锁定状态）。
func InitialState[S StateView](mode uint8, hooks StateHooks[S]) *S {
	switch Mode(mode) {
	case ModeV2:
		return hooks.V2
	case ModeAuto:
		return hooks.Auto
	default:
		return hooks.V1
	}
}

// LockedStateForCodec 返回与 codec 版本对应的锁定状态：内置 v1/v2 复用共享状态；
// 未知版本按该 codec 构造连接本地状态，避免未来新增版本误共享 v1/v2 状态。
func LockedStateForCodec[S StateView](codec Codec, opts Options, hooks StateHooks[S]) *S {
	switch codec.Version() {
	case CodecVersionV1:
		return hooks.V1
	case CodecVersionV2:
		return hooks.V2
	default:
		return hooks.NewLocked(codec, codec.Version(), opts.heartbeat(codec))
	}
}

// ConnLockedState 返回已锁定状态；auto 尚未锁定时按出站先发先锁策略锁定为 v2。
func ConnLockedState[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, hooks StateHooks[S]) *S {
	st := state.Load()
	if Mode(mode) != ModeAuto || (*st).ProtocolLocked() {
		return st
	}
	mu.Lock()
	cur := state.Load()
	if !(*cur).ProtocolLocked() {
		cur = hooks.V2
		state.Store(cur)
	}
	mu.Unlock()
	return cur
}

// ConnOutboundVersion 返回当前出站协议版本。
func ConnOutboundVersion[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, hooks StateHooks[S]) CodecVersion {
	return (*ConnLockedState(state, mu, mode, hooks)).ProtocolVersion()
}

// ConnEncodeFrame 使用当前锁定协议编码出站帧。
func ConnEncodeFrame[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, hooks StateHooks[S], t ClientMessageType, payload []byte) ([]byte, error) {
	return (*ConnLockedState(state, mu, mode, hooks)).ProtocolCodec().EncodeFrame(t, payload)
}

// ConnEncodeJSONFrame 将 data 直接 JSON 编码进预留帧头的切片并封帧，避免
// json.Marshal 临时 payload 与 EncodeFrame 的二次分配/拷贝；仅在 JSON 编码
// 成功后锁定协议版本，保持 SendData 的版本锁定与错误优先级语义。
func ConnEncodeJSONFrame[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, hooks StateHooks[S], t ClientMessageType, data any) ([]byte, error) {
	headerSize := MaxFrameHeaderSize
	if Mode(mode) == ModeV1 {
		headerSize = FrameHeaderSize
	} else if Mode(mode) == ModeAuto {
		if st := state.Load(); (*st).ProtocolLocked() {
			headerSize = (*st).ProtocolCodec().FrameHeaderSize()
		}
	}
	buf := make([]byte, headerSize, headerSize+32)
	buf, err := AppendJSON(buf, data)
	if err != nil {
		return nil, err
	}
	st := ConnLockedState(state, mu, mode, hooks)
	return SealFrame(buf, headerSize, (*st).ProtocolCodec(), t)
}

// VersionMismatch 构造版本混用错误。
func VersionMismatch(locked, got CodecVersion) error {
	return fmt.Errorf("%w: connection locked to protocol %s, frame is %s", ErrInvalidMessage, locked, got)
}

// ConnValidateOutboundFrame 校验调用方提供的完整二进制帧与连接已锁定版本匹配。
// 显式 v1 保持原始字节直通兼容（含高字节 0x5753 的 v1 自定义类型）；v2/auto 要求匹配。
// auto 模式先校验帧合法性，仅对校验通过的出站帧锁定默认 v2，失败不污染版本状态。
func ConnValidateOutboundFrame[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, hooks StateHooks[S], frame []byte) error {
	if Mode(mode) == ModeV1 {
		return nil
	}
	st := state.Load()
	detected, err := DetectCodec(frame)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidMessage, err)
	}
	if Mode(mode) == ModeAuto && !(*st).ProtocolLocked() {
		if detected.Version() != CodecVersionV2 {
			return VersionMismatch(CodecVersionV2, detected.Version())
		}
		st = ConnLockedState(state, mu, mode, hooks)
	}
	if detected.Version() != (*st).ProtocolVersion() {
		return VersionMismatch((*st).ProtocolVersion(), detected.Version())
	}
	return nil
}

// DecodeWithCodec 按指定编解码器解码一帧并校验大小。
func DecodeWithCodec(codec Codec, frame []byte, maxSize int64, mapLegacy bool) (ClientMessageType, []byte, error) {
	headerSize := int64(codec.FrameHeaderSize())
	if int64(len(frame)) < headerSize {
		return 0, nil, fmt.Errorf("%w: message shorter than %d-byte header", ErrInvalidMessage, headerSize)
	}
	if maxSize < 0 {
		return 0, nil, fmt.Errorf("%w: max frame limit must not be negative", ErrInvalidMessage)
	}
	if maxSize > 0 && maxSize < headerSize {
		return 0, nil, fmt.Errorf("%w: %w: max frame limit %d is smaller than %d-byte header", ErrInvalidMessage, ErrMessageTooLarge, maxSize, headerSize)
	}
	msgType, payload, err := codec.DecodeFrame(frame)
	if err != nil {
		return 0, nil, err
	}
	if maxSize > 0 && int64(len(frame)) > maxSize {
		return 0, nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, len(frame), maxSize)
	}
	if mapLegacy && msgType == LegacySYSMessage {
		msgType = SYS_MESSAGE
	}
	return msgType, payload, nil
}

// ConnLockAutoInbound 在 auto 模式首帧嗅探后锁定版本；若并发出站已锁定则保持既有锁定不变。
func ConnLockAutoInbound[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, detected Codec, opts Options, hooks StateHooks[S]) {
	lockAutoInbound(state, mu, detected, opts, hooks)
}

// lockAutoInbound 在连接锁内完成 auto 入站版本锁定（独立函数保留既有阻塞栈帧语义）。
func lockAutoInbound[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, detected Codec, opts Options, hooks StateHooks[S]) {
	mu.Lock()
	defer mu.Unlock()
	if (*state.Load()).ProtocolLocked() {
		return
	}
	state.Store(LockedStateForCodec(detected, opts, hooks))
}

// ConnDecodeUnlockedAuto 在 auto 模式下嗅探首帧版本并锁定入站协议。
func ConnDecodeUnlockedAuto[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, detected Codec, frame []byte, maxSize int64, opts Options, hooks StateHooks[S]) (ClientMessageType, []byte, bool, error) {
	typ, payload, err := DecodeWithCodec(detected, frame, maxSize, opts.MapLegacyType7ToSYS && detected.Version() == CodecVersionV1)
	if err != nil {
		return 0, nil, true, err
	}
	ConnLockAutoInbound(state, mu, detected, opts, hooks)
	st := state.Load()
	if detected.Version() != (*st).ProtocolVersion() {
		return 0, nil, true, VersionMismatch((*st).ProtocolVersion(), detected.Version())
	}
	return typ, payload, false, nil
}

// ConnDecodeInbound 按连接协议状态解析入站二进制帧。
// protocolErr 表示协议级错误（显式 v1 之外的所有嗅探/版本混用/解码失败），
// 调用方按畸形帧策略处理；显式 v1 解码错误保持立即关闭语义。
// auto 模式仅在首帧解码成功后锁定版本，非法首帧不污染连接版本状态。
func ConnDecodeInbound[S StateView](state *atomic.Pointer[S], mu *sync.Mutex, mode uint8, opts Options, frame []byte, maxSize int64, hooks StateHooks[S]) (ClientMessageType, []byte, bool, error) {
	if Mode(mode) == ModeV1 {
		typ, payload, err := DecodeWithCodec((*state.Load()).ProtocolCodec(), frame, maxSize, opts.MapLegacyType7ToSYS)
		return typ, payload, false, err
	}
	if Mode(mode) == ModeAuto {
		st := state.Load()
		// 锁定 v2 后直接解码，避免每帧重复 DetectCodec；仅在解码失败时回退检测，
		// 保持短帧/版本混用/非法帧的错误优先级与既有语义一致。
		if (*st).ProtocolLocked() && (*st).ProtocolVersion() == CodecVersionV2 {
			typ, payload, err := DecodeWithCodec((*st).ProtocolCodec(), frame, maxSize, false)
			if err == nil {
				return typ, payload, false, nil
			}
			detected, derr := DetectCodec(frame)
			if derr != nil {
				return 0, nil, true, derr
			}
			if detected.Version() != (*st).ProtocolVersion() {
				return 0, nil, true, VersionMismatch((*st).ProtocolVersion(), detected.Version())
			}
			return 0, nil, true, err
		}
		detected, err := DetectCodec(frame)
		if err != nil {
			return 0, nil, true, err
		}
		if !(*st).ProtocolLocked() {
			return ConnDecodeUnlockedAuto(state, mu, detected, frame, maxSize, opts, hooks)
		}
		if detected.Version() != (*st).ProtocolVersion() {
			return 0, nil, true, VersionMismatch((*st).ProtocolVersion(), detected.Version())
		}
		typ, payload, err := DecodeWithCodec((*st).ProtocolCodec(), frame, maxSize, opts.MapLegacyType7ToSYS && (*st).ProtocolVersion() == CodecVersionV1)
		if err != nil {
			return 0, nil, true, err
		}
		return typ, payload, false, nil
	}
	st := state.Load()
	typ, payload, err := DecodeWithCodec((*st).ProtocolCodec(), frame, maxSize, false)
	if err != nil {
		if detected, derr := DetectCodec(frame); derr == nil && detected.Version() != (*st).ProtocolVersion() {
			return 0, nil, true, VersionMismatch((*st).ProtocolVersion(), detected.Version())
		}
		return 0, nil, true, err
	}
	return typ, payload, false, nil
}
