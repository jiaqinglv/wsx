package connect

// 本文件是 connect 客户端连接级协议协商状态机的薄包装：核心实现位于
// internal/protocol 共享协商函数，本层保留 connect 状态字段、心跳帧缓存与配置校验包装。

import (
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx"
	appconfig "github.com/jiaqinglv/wsx/internal/config"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

const (
	connectProtocolModeV1   uint8 = uint8(protocol.ModeV1)
	connectProtocolModeV2   uint8 = uint8(protocol.ModeV2)
	connectProtocolModeAuto uint8 = uint8(protocol.ModeAuto)
	minV2MessageFrameSize         = appconfig.MinV2MessageFrameSize
)

// connectProtocolState 是连接协议锁定后的编解码器与心跳帧缓存。
type connectProtocolState struct {
	codec     protocol.Codec
	version   protocol.CodecVersion
	locked    bool
	heartbeat []byte
}

func (s connectProtocolState) ProtocolCodec() protocol.Codec          { return s.codec }
func (s connectProtocolState) ProtocolVersion() protocol.CodecVersion { return s.version }
func (s connectProtocolState) ProtocolLocked() bool                   { return s.locked }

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
	return protocol.NormalizeMode(version)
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
	connectV1ProtocolState = newLockedProtocolState(protocol.CodecV1{}, protocol.CodecVersionV1)
	connectV2ProtocolState = newLockedProtocolState(protocol.CodecV2{}, protocol.CodecVersionV2)
)

var connectProtocolOptions = protocol.Options{
	HeartbeatFrame: encodeHeartbeatFrame,
}

var connectProtocolStateHooks = protocol.StateHooks[connectProtocolState]{
	NewLocked: func(codec protocol.Codec, version protocol.CodecVersion, heartbeat []byte) *connectProtocolState {
		return &connectProtocolState{codec: codec, version: version, locked: true, heartbeat: heartbeat}
	},
	Auto: connectAutoUnlockedState,
	V1:   connectV1ProtocolState,
	V2:   connectV2ProtocolState,
}

// lockedProtocolStateForCodec 返回与检测到的 codec 版本对应的锁定状态：v1/v2 复用共享状态；
// 未知版本不静默兜底 v2，而是按该 codec 构造连接本地状态，避免未来新增版本误共享 v2 编解码/心跳帧。
func lockedProtocolStateForCodec(codec protocol.Codec) *connectProtocolState {
	return protocol.LockedStateForCodec(codec, connectProtocolOptions, connectProtocolStateHooks)
}

// newConnectProtocol 按版本配置创建协议状态机并初始化常用版本状态。
func newConnectProtocol(version string, mapLegacy bool) *connectProtocol {
	p := &connectProtocol{mode: normalizeConnectProtocolMode(version), mapLegacy: mapLegacy}
	p.state.Store(protocol.InitialState(p.mode, connectProtocolStateHooks))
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

func (p *connectProtocol) options() protocol.Options {
	opts := connectProtocolOptions
	opts.MapLegacyType7ToSYS = p.mapLegacy
	return opts
}

// lockedState 获取当前协议状态；auto 模式首次出站时锁定版本。
func (p *connectProtocol) lockedState() *connectProtocolState {
	return protocol.ConnLockedState(&p.state, &p.mu, p.mode, connectProtocolStateHooks)
}

// outboundVersion 返回当前出站协议版本。
func (p *connectProtocol) outboundVersion() protocol.CodecVersion {
	return protocol.ConnOutboundVersion(&p.state, &p.mu, p.mode, connectProtocolStateHooks)
}

// encodeFrame 使用当前锁定协议编码出站帧。
func (p *connectProtocol) encodeFrame(t ws.ClientMessageType, payload []byte) ([]byte, error) {
	return protocol.ConnEncodeFrame(&p.state, &p.mu, p.mode, connectProtocolStateHooks, t, payload)
}

// encodeJSONFrame 将 data 直接 JSON 编码进预留帧头的切片并封帧，避免
// json.Marshal 临时 payload 与 EncodeFrame 的二次分配/拷贝；仅在 JSON 编码
// 成功后锁定协议版本，保持原 SendData 的版本锁定与错误优先级语义。
func (p *connectProtocol) encodeJSONFrame(t ws.ClientMessageType, data any) ([]byte, error) {
	return protocol.ConnEncodeJSONFrame(&p.state, &p.mu, p.mode, connectProtocolStateHooks, t, data)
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
	return protocol.VersionMismatch(locked, got)
}

// validateOutboundFrame 校验出站帧与当前锁定协议版本一致。
func (p *connectProtocol) validateOutboundFrame(frame []byte) error {
	return protocol.ConnValidateOutboundFrame(&p.state, &p.mu, p.mode, connectProtocolStateHooks, frame)
}

// decodeUnlockedAuto 在 auto 模式下嗅探首帧版本并锁定入站协议。
func (p *connectProtocol) decodeUnlockedAuto(detected protocol.Codec, frame []byte, maxSize int64) (ws.ClientMessageType, []byte, bool, error) {
	return protocol.ConnDecodeUnlockedAuto(&p.state, &p.mu, detected, frame, maxSize, p.options(), connectProtocolStateHooks)
}

// decodeConnectFrameWithCodec 按指定编解码器解码一帧并校验大小。
func decodeConnectFrameWithCodec(codec protocol.Codec, frame []byte, maxSize int64, mapLegacy bool) (ws.ClientMessageType, []byte, error) {
	return protocol.DecodeWithCodec(codec, frame, maxSize, mapLegacy)
}

// lockAutoInbound 在锁内将 auto 模式锁定为检测到的入站协议版本。
func (p *connectProtocol) lockAutoInbound(detected protocol.Codec) {
	protocol.ConnLockAutoInbound(&p.state, &p.mu, detected, p.options(), connectProtocolStateHooks)
}

// decodeInbound 按连接协议状态解析入站二进制帧；protocolErr 标记协议级错误
// （显式 v1 之外的所有嗅探/版本混用/解码错误），由调用方按畸形帧策略处理。
// auto 模式仅在首帧解码成功后锁定版本，非法首帧不污染连接版本状态。
func (p *connectProtocol) decodeInbound(frame []byte, maxSize int64) (ws.ClientMessageType, []byte, bool, error) {
	return protocol.ConnDecodeInbound(&p.state, &p.mu, p.mode, p.options(), frame, maxSize, connectProtocolStateHooks)
}

// validateProtocolConfig 校验客户端协议版本与帧大小配置合法性（复用 internal/config 共享校验）。
func validateProtocolConfig(conf *ClientConfig) error {
	if conf == nil {
		return nil
	}
	return appconfig.ValidateProtocolConfig(conf.ProtocolVersion, conf.MaxMessageSize, appconfig.ProtocolConfigOptions{
		AllowNonPositiveMaxMessageSize: true,
	})
}
