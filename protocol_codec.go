package ws

// 本文件实现根包每连接协议版本锁定与 v1/v2 帧编解码接入：
//   - ""/"auto" 默认协商优先 v2：首帧入站用 DetectCodec 嗅探并锁定，出站先发先锁 v2；
//   - "v1" 显式回退固定 CodecV1（保持 v1 黄金帧与 0x5753 自定义类型兼容）；
//   - "v2" 固定 CodecV2（8 字节头）；
//   - 锁定后拒绝版本混用，协议错误按畸形帧策略上报；v1 Legacy 类型 7 映射可 opt-in。

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

const (
	protocolModeV1 uint8 = iota
	protocolModeV2
	protocolModeAuto
)

// connProtocolState 是连接协议锁定后的编解码器与心跳帧缓存。
type connProtocolState struct {
	codec   protocol.Codec
	version protocol.CodecVersion
	locked  bool
}

// connProtocol 管理服务端连接级协议协商、锁定与帧编解码。
type connProtocol struct {
	mode      uint8
	mapLegacy bool
	mu        sync.Mutex
	state     atomic.Pointer[connProtocolState]
}

var autoUnlockedProtocolState = &connProtocolState{}

// normalizeProtocolMode 将协议版本配置归一为内部模式常量。
func normalizeProtocolMode(version string) uint8 {
	switch version {
	case "v1":
		return protocolModeV1
	case "v2":
		return protocolModeV2
	default:
		// "" 与 "auto" 均为默认协商优先 v2（出站先发先锁 v2）。
		return protocolModeAuto
	}
}

// newConnProtocol 按版本配置创建服务端协议状态机。
func newConnProtocol(version string, mapLegacy bool) *connProtocol {
	p := &connProtocol{mode: normalizeProtocolMode(version), mapLegacy: mapLegacy}
	switch p.mode {
	case protocolModeV2:
		p.state.Store(&connProtocolState{codec: protocol.CodecV2{}, version: protocol.CodecVersionV2, locked: true})
	case protocolModeAuto:
		p.state.Store(autoUnlockedProtocolState)
	default:
		p.state.Store(&connProtocolState{codec: protocol.CodecV1{}, version: protocol.CodecVersionV1, locked: true})
	}
	return p
}

// defaultV1ConnProtocol 为显式 v1 且未开启 Legacy 映射的共享不可变协议状态。
var defaultV1ConnProtocol = newConnProtocol("v1", false)

// defaultConnProtocol 为 nil 客户端使用的共享默认协议状态（默认版本 v2）。
var defaultConnProtocol = newConnProtocol("v2", false)

// connProtocolForConfig 从服务端配置创建协议状态机。
func connProtocolForConfig(cfg *WSConfig) *connProtocol {
	version := ""
	mapLegacy := false
	if cfg != nil {
		version = cfg.ProtocolVersion
		mapLegacy = cfg.MapLegacyType7ToSYS
	}
	if version == "v1" && !mapLegacy {
		return defaultV1ConnProtocol
	}
	return newConnProtocol(version, mapLegacy)
}

// protocolState 返回客户端连接级协议状态；构造路径已预置，手工构造的零值 Client
// 按有效配置惰性初始化（默认 auto 协商优先 v2，每连接独立状态）。
func (c *Client) protocolState() *connProtocol {
	if c == nil {
		return defaultConnProtocol
	}
	if p := c.proto.Load(); p != nil {
		return p
	}
	p := connProtocolForConfig(c.effectiveConfig())
	c.proto.CompareAndSwap(nil, p)
	return c.proto.Load()
}

// lockedState 返回已锁定状态；auto 尚未锁定时按出站先发先锁策略锁定为 v2。
func (p *connProtocol) lockedState() *connProtocolState {
	st := p.state.Load()
	if p.mode != protocolModeAuto || st.locked {
		return st
	}
	p.mu.Lock()
	cur := p.state.Load()
	if !cur.locked {
		// auto 出站先发先锁默认 v2，与 v2 默认客户端/服务端口径一致。
		cur = &connProtocolState{codec: protocol.CodecV2{}, version: protocol.CodecVersionV2, locked: true}
		p.state.Store(cur)
	}
	st = cur
	p.mu.Unlock()
	return st
}

// outboundVersion 返回当前出站协议版本。
func (p *connProtocol) outboundVersion() protocol.CodecVersion {
	return p.lockedState().version
}

// encodeFrame 使用当前锁定协议编码出站帧。
func (p *connProtocol) encodeFrame(t ClientMessageType, payload []byte) ([]byte, error) {
	return p.lockedState().codec.EncodeFrame(t, payload)
}

// encodeJSONFrame 将 data 直接 JSON 编码进预留帧头的切片并封帧，避免
// json.Marshal 临时 payload 与 EncodeFrame 的二次分配/拷贝；仅在 JSON 编码
// 成功后锁定协议版本，保持原 SendData 的版本锁定与错误优先级语义。
func (p *connProtocol) encodeJSONFrame(t ClientMessageType, data any) ([]byte, error) {
	// 预留与目标协议匹配的帧头长度，避免 v1 封帧时把 payload 左移拷贝；
	// auto 未锁定时仅按出站先发先锁默认 v2 预留，不提前修改锁定状态。
	headerSize := protocol.MaxFrameHeaderSize
	if p.mode == protocolModeV1 {
		headerSize = protocol.FrameHeaderSize
	} else if p.mode == protocolModeAuto {
		if st := p.state.Load(); st.locked {
			headerSize = st.codec.FrameHeaderSize()
		}
	}
	buf := make([]byte, headerSize, headerSize+32)
	buf, err := protocol.AppendJSON(buf, data)
	if err != nil {
		return nil, err
	}
	st := p.lockedState()
	return protocol.SealFrame(buf, headerSize, st.codec, t)
}

// protocolVersionMismatch 构造版本不匹配错误。
func protocolVersionMismatch(locked, got protocol.CodecVersion) error {
	return fmt.Errorf("%w: connection locked to protocol %s, frame is %s", ErrInvalidMessage, locked, got)
}

// validateOutboundFrame 校验调用方提供的完整二进制帧与连接已锁定版本匹配。
// 显式 v1 保持原始字节直通兼容（含高字节 0x5753 的 v1 自定义类型）；v2/auto 要求匹配。
// auto 模式先校验帧合法性，仅对校验通过的出站帧锁定默认 v2，失败不污染版本状态。
func (p *connProtocol) validateOutboundFrame(frame []byte) error {
	if p.mode == protocolModeV1 {
		return nil
	}
	st := p.state.Load()
	detected, err := protocol.DetectCodec(frame)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidMessage, err)
	}
	if p.mode == protocolModeAuto && !st.locked {
		if detected.Version() != protocol.CodecVersionV2 {
			return protocolVersionMismatch(protocol.CodecVersionV2, detected.Version())
		}
		st = p.lockedState()
	}
	if detected.Version() != st.version {
		return protocolVersionMismatch(st.version, detected.Version())
	}
	return nil
}

// decodeWithCodec 按指定编解码器解码一帧并校验大小。
func decodeWithCodec(codec protocol.Codec, frame []byte, maxSize int64, mapLegacy bool) (ClientMessageType, []byte, error) {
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

// lockAutoInbound 在 auto 模式首帧嗅探后锁定版本；若并发出站已锁定则保持既有锁定不变。
func (p *connProtocol) lockAutoInbound(detected protocol.Codec) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.Load().locked {
		return
	}
	p.state.Store(&connProtocolState{codec: detected, version: detected.Version(), locked: true})
}

// decodeInbound 按连接协议状态解析入站二进制帧。
// protocolErr 表示协议级错误（显式 v1 之外的所有嗅探/版本混用/解码失败），
// 调用方按畸形帧策略处理；显式 v1 解码错误保持既有立即关闭语义。
// auto 模式仅在首帧解码成功后锁定版本，非法首帧不污染连接版本状态。
func (p *connProtocol) decodeInbound(frame []byte, maxSize int64) (ClientMessageType, []byte, bool, error) {
	if p.mode == protocolModeV1 {
		typ, payload, err := decodeWithCodec(p.state.Load().codec, frame, maxSize, p.mapLegacy)
		return typ, payload, false, err
	}
	if p.mode == protocolModeAuto {
		st := p.state.Load()
		// 锁定 v2 后直接解码，避免每帧重复 DetectCodec；仅在解码失败时回退检测，
		// 保持短帧/版本混用/非法帧的错误优先级与既有语义一致。
		if st.locked && st.version == protocol.CodecVersionV2 {
			typ, payload, err := decodeWithCodec(st.codec, frame, maxSize, false)
			if err == nil {
				return typ, payload, false, nil
			}
			detected, derr := protocol.DetectCodec(frame)
			if derr != nil {
				return 0, nil, true, derr
			}
			if detected.Version() != st.version {
				return 0, nil, true, protocolVersionMismatch(st.version, detected.Version())
			}
			return 0, nil, true, err
		}
		detected, err := protocol.DetectCodec(frame)
		if err != nil {
			return 0, nil, true, err
		}
		if !st.locked {
			typ, payload, derr := decodeWithCodec(detected, frame, maxSize, p.mapLegacy && detected.Version() == protocol.CodecVersionV1)
			if derr != nil {
				return 0, nil, true, derr
			}
			p.lockAutoInbound(detected)
			st = p.state.Load()
			if detected.Version() != st.version {
				return 0, nil, true, protocolVersionMismatch(st.version, detected.Version())
			}
			return typ, payload, false, nil
		}
		if detected.Version() != st.version {
			return 0, nil, true, protocolVersionMismatch(st.version, detected.Version())
		}
		typ, payload, err := decodeWithCodec(st.codec, frame, maxSize, p.mapLegacy && st.version == protocol.CodecVersionV1)
		if err != nil {
			return 0, nil, true, err
		}
		return typ, payload, false, nil
	}
	st := p.state.Load()
	typ, payload, err := decodeWithCodec(st.codec, frame, maxSize, false)
	if err != nil {
		if detected, derr := protocol.DetectCodec(frame); derr == nil && detected.Version() != st.version {
			return 0, nil, true, protocolVersionMismatch(st.version, detected.Version())
		}
		return 0, nil, true, err
	}
	return typ, payload, false, nil
}
