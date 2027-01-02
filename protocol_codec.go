package ws

// 本文件是根包连接级协议协商状态机的薄包装：核心实现位于
// internal/protocol 共享协商函数，本层仅保留根包状态字段与共享默认实例：
//   - ""/"auto" 默认协商优先 v2：首帧入站用 DetectCodec 嗅探并锁定，出站先发先锁 v2；
//   - "v1" 显式回退固定 CodecV1（保持 v1 黄金帧与 0x5753 自定义类型兼容）；
//   - "v2" 固定 CodecV2（8 字节头）；
//   - 锁定后拒绝版本混用，协议错误按畸形帧策略上报；v1 Legacy 类型 7 映射可 opt-in。

import (
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

const (
	protocolModeV1   uint8 = uint8(protocol.ModeV1)
	protocolModeV2   uint8 = uint8(protocol.ModeV2)
	protocolModeAuto uint8 = uint8(protocol.ModeAuto)
)

// connProtocolState 是连接协议锁定后的编解码器与心跳帧缓存。
type connProtocolState struct {
	codec   protocol.Codec
	version protocol.CodecVersion
	locked  bool
}

func (s connProtocolState) ProtocolCodec() protocol.Codec          { return s.codec }
func (s connProtocolState) ProtocolVersion() protocol.CodecVersion { return s.version }
func (s connProtocolState) ProtocolLocked() bool                   { return s.locked }

var (
	autoUnlockedProtocolState = &connProtocolState{}
	connProtocolV1State       = &connProtocolState{codec: protocol.CodecV1{}, version: protocol.CodecVersionV1, locked: true}
	connProtocolV2State       = &connProtocolState{codec: protocol.CodecV2{}, version: protocol.CodecVersionV2, locked: true}
	connProtocolStateHooks    = protocol.StateHooks[connProtocolState]{
		NewLocked: func(codec protocol.Codec, version protocol.CodecVersion, _ []byte) *connProtocolState {
			return &connProtocolState{codec: codec, version: version, locked: true}
		},
		Auto: autoUnlockedProtocolState,
		V1:   connProtocolV1State,
		V2:   connProtocolV2State,
	}
)

// connProtocol 管理服务端连接级协议协商、锁定与帧编解码。
type connProtocol struct {
	mode      uint8
	mapLegacy bool
	mu        sync.Mutex
	state     atomic.Pointer[connProtocolState]
}

// normalizeProtocolMode 将协议版本配置归一为内部模式常量。
func normalizeProtocolMode(version string) uint8 {
	return protocol.NormalizeMode(version)
}

// newConnProtocol 按版本配置创建服务端协议状态机。
func newConnProtocol(version string, mapLegacy bool) *connProtocol {
	p := &connProtocol{mode: normalizeProtocolMode(version), mapLegacy: mapLegacy}
	p.state.Store(protocol.InitialState(p.mode, connProtocolStateHooks))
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

func (p *connProtocol) options() protocol.Options {
	return protocol.Options{MapLegacyType7ToSYS: p.mapLegacy}
}

// lockedState 返回已锁定状态；auto 尚未锁定时按出站先发先锁策略锁定为 v2。
func (p *connProtocol) lockedState() *connProtocolState {
	return protocol.ConnLockedState(&p.state, &p.mu, p.mode, connProtocolStateHooks)
}

// outboundVersion 返回当前出站协议版本。
func (p *connProtocol) outboundVersion() protocol.CodecVersion {
	return protocol.ConnOutboundVersion(&p.state, &p.mu, p.mode, connProtocolStateHooks)
}

// encodeFrame 使用当前锁定协议编码出站帧。
func (p *connProtocol) encodeFrame(t ClientMessageType, payload []byte) ([]byte, error) {
	return protocol.ConnEncodeFrame(&p.state, &p.mu, p.mode, connProtocolStateHooks, t, payload)
}

// encodeJSONFrame 将 data 直接 JSON 编码进预留帧头的切片并封帧，避免
// json.Marshal 临时 payload 与 EncodeFrame 的二次分配/拷贝；仅在 JSON 编码
// 成功后锁定协议版本，保持原 SendData 的版本锁定与错误优先级语义。
func (p *connProtocol) encodeJSONFrame(t ClientMessageType, data any) ([]byte, error) {
	return protocol.ConnEncodeJSONFrame(&p.state, &p.mu, p.mode, connProtocolStateHooks, t, data)
}

// protocolVersionMismatch 构造版本不匹配错误。
func protocolVersionMismatch(locked, got protocol.CodecVersion) error {
	return protocol.VersionMismatch(locked, got)
}

// validateOutboundFrame 校验调用方提供的完整二进制帧与连接已锁定版本匹配。
func (p *connProtocol) validateOutboundFrame(frame []byte) error {
	return protocol.ConnValidateOutboundFrame(&p.state, &p.mu, p.mode, connProtocolStateHooks, frame)
}

// decodeWithCodec 按指定编解码器解码一帧并校验大小。
func decodeWithCodec(codec protocol.Codec, frame []byte, maxSize int64, mapLegacy bool) (ClientMessageType, []byte, error) {
	return protocol.DecodeWithCodec(codec, frame, maxSize, mapLegacy)
}

// lockAutoInbound 在 auto 模式首帧嗅探后锁定版本；若并发出站已锁定则保持既有锁定不变。
func (p *connProtocol) lockAutoInbound(detected protocol.Codec) {
	protocol.ConnLockAutoInbound(&p.state, &p.mu, detected, p.options(), connProtocolStateHooks)
}

// decodeInbound 按连接协议状态解析入站二进制帧。
// protocolErr 表示协议级错误（显式 v1 之外的所有嗅探/版本混用/解码失败），
// 调用方按畸形帧策略处理；显式 v1 解码错误保持既有立即关闭语义。
func (p *connProtocol) decodeInbound(frame []byte, maxSize int64) (ClientMessageType, []byte, bool, error) {
	return protocol.ConnDecodeInbound(&p.state, &p.mu, p.mode, p.options(), frame, maxSize, connProtocolStateHooks)
}
