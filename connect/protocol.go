package connect

// 本文件实现 connect.ClientConnect 每连接协议版本锁定、v1/v2 帧编解码与
// 按连接 codec 缓存的心跳帧（重连重建 ClientConnect 时重新锁定并重建缓存）。

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx"
	appconfig "github.com/jiaqinglv/wsx/internal/config"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

const (
	connectProtocolModeV1 uint8 = iota
	connectProtocolModeV2
	connectProtocolModeAuto
	minV2MessageFrameSize = 8
)

// connectProtocolState 是连接协议锁定后的编解码器与心跳帧缓存。
type connectProtocolState struct {
	codec     protocol.Codec
	version   protocol.CodecVersion
	locked    bool
	heartbeat []byte
}

// connectProtocol 管理客户端连接级协议协商、锁定与帧编解码。
type connectProtocol struct {
	mode      uint8
	mapLegacy bool
	mu        sync.Mutex
	state     atomic.Pointer[connectProtocolState]
}

var connectAutoUnlockedState = &connectProtocolState{}

// normalizeConnectProtocolMode 将协议版本配置归一为内部模式常量。
func normalizeConnectProtocolMode(version string) uint8 {
	switch version {
	case "v1":
		return connectProtocolModeV1
	case "v2":
		return connectProtocolModeV2
	default:
		// "" 与 "auto" 均为默认协商优先 v2（出站先发先锁 v2）。
		return connectProtocolModeAuto
	}
}

// encodeHeartbeatFrame 编码固定内容的心跳帧。
func encodeHeartbeatFrame(codec protocol.Codec) []byte {
	frame, _ := codec.EncodeFrame(ws.HEARTBEAT, []byte{20})
	return frame
}

// newLockedProtocolState 构造锁定版本的不可变协议状态（codec/心跳帧只读，可在连接间共享）。
func newLockedProtocolState(codec protocol.Codec, version protocol.CodecVersion) *connectProtocolState {
	return &connectProtocolState{
		codec:     codec,
		version:   version,
		locked:    true,
		heartbeat: encodeHeartbeatFrame(codec),
	}
}

// 固定版本锁定状态不含连接可变状态，重连/多连接共享以避免每会话重复编码心跳帧。
var (
	connectV1ProtocolState = newLockedProtocolState(protocol.Codec(protocol.CodecV1{}), protocol.CodecVersionV1)
	connectV2ProtocolState = newLockedProtocolState(protocol.Codec(protocol.CodecV2{}), protocol.CodecVersionV2)
)

// lockedProtocolStateForCodec 返回与检测到的 codec 版本对应的锁定状态：v1/v2 复用共享状态；
// 未知版本不静默兜底 v2，而是按该 codec 构造连接本地状态，避免未来新增版本误共享 v2 编解码/心跳帧。
func lockedProtocolStateForCodec(codec protocol.Codec) *connectProtocolState {
	version := codec.Version()
	switch version {
	case protocol.CodecVersionV1:
		return connectV1ProtocolState
	case protocol.CodecVersionV2:
		return connectV2ProtocolState
	default:
		return newLockedProtocolState(codec, version)
	}
}

// newConnectProtocol 按版本配置创建协议状态机并初始化常用版本状态。
func newConnectProtocol(version string, mapLegacy bool) *connectProtocol {
	p := &connectProtocol{mode: normalizeConnectProtocolMode(version), mapLegacy: mapLegacy}
	switch p.mode {
	case connectProtocolModeV2:
		p.state.Store(connectV2ProtocolState)
	case connectProtocolModeAuto:
		p.state.Store(connectAutoUnlockedState)
	default:
		p.state.Store(connectV1ProtocolState)
	}
	return p
}

var defaultConnectProtocol = newConnectProtocol("v2", false)

// connectProtocolForConfig 根据配置创建协议状态机。
func connectProtocolForConfig(version string, mapLegacy bool) *connectProtocol {
	return newConnectProtocol(version, mapLegacy)
}

// protocolState 返回客户端连接的协议状态机；nil/零值回退默认状态。
func (c *ClientConnect) protocolState() *connectProtocol {
	if c == nil {
		return defaultConnectProtocol
	}
	if p := c.proto.Load(); p != nil {
		return p
	}
	p := connectProtocolForConfig("", false)
	c.proto.CompareAndSwap(nil, p)
	return c.proto.Load()
}

// lockedState 获取当前协议状态；auto 模式首次出站时锁定版本。
func (p *connectProtocol) lockedState() *connectProtocolState {
	st := p.state.Load()
	if p.mode != connectProtocolModeAuto || st.locked {
		return st
	}
	p.mu.Lock()
	cur := p.state.Load()
	if !cur.locked {
		// auto 出站先发先锁默认 v2，与 v2 默认客户端/服务端口径一致。
		cur = connectV2ProtocolState
		p.state.Store(cur)
	}
	st = cur
	p.mu.Unlock()
	return st
}

// outboundVersion 返回当前出站协议版本。
func (p *connectProtocol) outboundVersion() protocol.CodecVersion {
	return p.lockedState().version
}

// encodeFrame 使用当前锁定协议编码出站帧。
func (p *connectProtocol) encodeFrame(t ws.ClientMessageType, payload []byte) ([]byte, error) {
	return p.lockedState().codec.EncodeFrame(t, payload)
}

// encodeJSONFrame 将 data 直接 JSON 编码进预留帧头的切片并封帧，避免
// json.Marshal 临时 payload 与 EncodeFrame 的二次分配/拷贝；仅在 JSON 编码
// 成功后锁定协议版本，保持原 SendData 的版本锁定与错误优先级语义。
func (p *connectProtocol) encodeJSONFrame(t ws.ClientMessageType, data any) ([]byte, error) {
	buf := make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+32)
	buf, err := protocol.AppendJSON(buf, data)
	if err != nil {
		return nil, err
	}
	st := p.lockedState()
	return protocol.SealFrame(buf, protocol.MaxFrameHeaderSize, st.codec, t)
}

// heartbeatFrame 返回当前协议预编码的心跳帧。
func (p *connectProtocol) heartbeatFrame() []byte {
	return p.lockedState().heartbeat
}

// heartbeatFrame 返回当前连接按锁定 codec 缓存的心跳帧（auto 未锁定时先发先锁 v2）。
func (c *ClientConnect) heartbeatFrame() []byte {
	return c.protocolState().heartbeatFrame()
}

// connectProtocolVersionMismatch 构造版本不匹配错误。
func connectProtocolVersionMismatch(locked, got protocol.CodecVersion) error {
	return fmt.Errorf("%w: connection locked to protocol %s, frame is %s", ws.ErrInvalidMessage, locked, got)
}

// validateOutboundFrame 校验出站帧与当前锁定协议版本一致。
func (p *connectProtocol) validateOutboundFrame(frame []byte) error {
	if p.mode == connectProtocolModeV1 {
		return nil
	}
	st := p.state.Load()
	detected, err := protocol.DetectCodec(frame)
	if err != nil {
		return fmt.Errorf("%w: %w", ws.ErrInvalidMessage, err)
	}
	if p.mode == connectProtocolModeAuto && !st.locked {
		if detected.Version() != protocol.CodecVersionV2 {
			return connectProtocolVersionMismatch(protocol.CodecVersionV2, detected.Version())
		}
		st = p.lockedState()
	}
	if detected.Version() != st.version {
		return connectProtocolVersionMismatch(st.version, detected.Version())
	}
	return nil
}

// decodeUnlockedAuto 在 auto 模式下嗅探首帧版本并锁定入站协议。
func (p *connectProtocol) decodeUnlockedAuto(detected protocol.Codec, frame []byte, maxSize int64) (ws.ClientMessageType, []byte, bool, error) {
	typ, payload, derr := decodeConnectFrameWithCodec(detected, frame, maxSize, p.mapLegacy && detected.Version() == protocol.CodecVersionV1)
	if derr != nil {
		return 0, nil, true, derr
	}
	p.lockAutoInbound(detected)
	st := p.state.Load()
	if detected.Version() != st.version {
		return 0, nil, true, connectProtocolVersionMismatch(st.version, detected.Version())
	}
	return typ, payload, false, nil
}

// decodeConnectFrameWithCodec 按指定编解码器解码一帧并校验大小。
func decodeConnectFrameWithCodec(codec protocol.Codec, frame []byte, maxSize int64, mapLegacy bool) (ws.ClientMessageType, []byte, error) {
	headerSize := int64(codec.FrameHeaderSize())
	if int64(len(frame)) < headerSize {
		return 0, nil, fmt.Errorf("%w: message shorter than %d-byte header", ws.ErrInvalidMessage, headerSize)
	}
	if maxSize < 0 {
		return 0, nil, fmt.Errorf("%w: max frame limit must not be negative", ws.ErrInvalidMessage)
	}
	if maxSize > 0 && maxSize < headerSize {
		return 0, nil, fmt.Errorf("%w: %w: max frame limit %d is smaller than %d-byte header", ws.ErrInvalidMessage, ws.ErrMessageTooLarge, maxSize, headerSize)
	}
	msgType, payload, err := codec.DecodeFrame(frame)
	if err != nil {
		return 0, nil, err
	}
	if maxSize > 0 && int64(len(frame)) > maxSize {
		return 0, nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ws.ErrMessageTooLarge, len(frame), maxSize)
	}
	if mapLegacy && msgType == ws.LegacySYSMessage {
		msgType = ws.SYS_MESSAGE
	}
	return msgType, payload, nil
}

// lockAutoInbound 在锁内将 auto 模式锁定为检测到的入站协议版本。
func (p *connectProtocol) lockAutoInbound(detected protocol.Codec) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.Load().locked {
		return
	}
	p.state.Store(lockedProtocolStateForCodec(detected))
}

// decodeInbound 按连接协议状态解析入站二进制帧；protocolErr 标记协议级错误
// （显式 v1 之外的所有嗅探/版本混用/解码错误），由调用方按畸形帧策略处理。
// auto 模式仅在首帧解码成功后锁定版本，非法首帧不污染连接版本状态。
func (p *connectProtocol) decodeInbound(frame []byte, maxSize int64) (ws.ClientMessageType, []byte, bool, error) {
	if p.mode == connectProtocolModeV1 {
		typ, payload, err := decodeConnectFrameWithCodec(p.state.Load().codec, frame, maxSize, p.mapLegacy)
		return typ, payload, false, err
	}
	if p.mode == connectProtocolModeAuto {
		st := p.state.Load()
		// 锁定 v2 后直接解码，避免每帧重复 DetectCodec；仅在解码失败时回退检测，
		// 保持短帧/版本混用/非法帧的错误优先级与既有语义一致。
		if st.locked && st.version == protocol.CodecVersionV2 {
			typ, payload, err := decodeConnectFrameWithCodec(st.codec, frame, maxSize, false)
			if err == nil {
				return typ, payload, false, nil
			}
			detected, derr := protocol.DetectCodec(frame)
			if derr != nil {
				return 0, nil, true, derr
			}
			if detected.Version() != st.version {
				return 0, nil, true, connectProtocolVersionMismatch(st.version, detected.Version())
			}
			return 0, nil, true, err
		}
		detected, err := protocol.DetectCodec(frame)
		if err != nil {
			return 0, nil, true, err
		}
		if !st.locked {
			return p.decodeUnlockedAuto(detected, frame, maxSize)
		}
		if detected.Version() != st.version {
			return 0, nil, true, connectProtocolVersionMismatch(st.version, detected.Version())
		}
		typ, payload, err := decodeConnectFrameWithCodec(st.codec, frame, maxSize, p.mapLegacy && st.version == protocol.CodecVersionV1)
		if err != nil {
			return 0, nil, true, err
		}
		return typ, payload, false, nil
	}
	st := p.state.Load()
	typ, payload, err := decodeConnectFrameWithCodec(st.codec, frame, maxSize, false)
	if err != nil {
		if detected, derr := protocol.DetectCodec(frame); derr == nil && detected.Version() != st.version {
			return 0, nil, true, connectProtocolVersionMismatch(st.version, detected.Version())
		}
		return 0, nil, true, err
	}
	return typ, payload, false, nil
}

// validateProtocolConfig 校验客户端协议版本配置合法性。
func validateProtocolConfig(conf *ClientConfig) error {
	if conf == nil {
		return nil
	}
	switch conf.ProtocolVersion {
	case "", "v1", "v2", "auto":
	default:
		return configError(appconfig.ConfigErrorCodeProtocolVersion, `protocol_version must be one of "", "v1", "v2", "auto"`)
	}
	if conf.MaxMessageSize > int64(protocol.MaxFrameSize) {
		return configError(ws.ConfigErrorCodeMaxMessageSize, fmt.Sprintf("max message size must not exceed %d bytes (codec frame limit)", protocol.MaxFrameSize))
	}
	if conf.ProtocolVersion != "v1" && conf.MaxMessageSize > 0 && conf.MaxMessageSize < minV2MessageFrameSize {
		return configError(ws.ConfigErrorCodeMaxMessageSize, "max message size must be at least 8 bytes for protocol_version auto/v2 (frame header)")
	}
	return nil
}
