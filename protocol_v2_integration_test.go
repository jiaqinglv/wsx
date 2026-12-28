package ws

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func rootV2Frame(t *testing.T, typ ClientMessageType, payload []byte) []byte {
	t.Helper()
	frame, err := protocol.CodecV2{}.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("encode v2 frame: %v", err)
	}
	return frame
}

func setRootClientProtocol(c *Client, version string, mapLegacy bool) {
	base := c.config
	if base == nil {
		base = &WSConfig{MaxMessageSize: 1024}
	}
	cfg := base.Clone()
	cfg.ProtocolVersion = version
	cfg.MapLegacyType7ToSYS = mapLegacy
	if cfg.MaxMessageSize == 0 {
		cfg.MaxMessageSize = 1024
	}
	c.config = cfg
	c.proto.Store(connProtocolForConfig(cfg))
}

func TestProtocolConfigRootDefaultsAndValidation(t *testing.T) {
	var nilCfg *WSConfig
	nilCfg.ApplyDefaults()
	zero := &WSConfig{Addr: "127.0.0.1:0"}
	zero.ApplyDefaults()
	if zero.ProtocolVersion != "auto" || zero.MapLegacyType7ToSYS || zero.MalformedFramePolicy != "strict" {
		t.Fatalf("protocol defaults changed: %q/%v/%q", zero.ProtocolVersion, zero.MapLegacyType7ToSYS, zero.MalformedFramePolicy)
	}
	for _, version := range []string{"", "v1", "v2", "auto"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: version, MaxMessageSize: 8}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("protocol version %q should validate: %v", version, err)
		}
	}
	bad := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "v3"}
	err := bad.Validate()
	var werr *Error
	if err == nil || !errors.Is(err, ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != 1044 {
		t.Fatalf("invalid protocol err = %v", err)
	}
	smallV2 := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "v2", MaxMessageSize: 7}
	if err := smallV2.Validate(); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("v2 small max message err = %v", err)
	}
	for _, version := range []string{"", "auto", "v2"} {
		autoSmall := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: version, MaxMessageSize: 4}
		if err := autoSmall.Validate(); err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("protocol %q max_message_size 4 err=%v, want ErrConfigInvalid", version, err)
		}
	}

	// 空配置/nil 配置默认 auto 协商优先 v2（未锁定、每连接独立状态）。
	if p := connProtocolForConfig(nil); p.mode != protocolModeAuto || p.state.Load().locked || p == defaultV1ConnProtocol {
		t.Fatalf("nil config should default auto: %+v", p)
	}
	if p := connProtocolForConfig(&WSConfig{}); p.mode != protocolModeAuto || p.state.Load().locked || p == defaultV1ConnProtocol {
		t.Fatalf("empty config should default auto: %+v", p)
	}
	if p := connProtocolForConfig(&WSConfig{ProtocolVersion: "v1"}); p != defaultV1ConnProtocol {
		t.Fatal("explicit v1 without mapLegacy should use shared default v1 protocol")
	}
	if p := connProtocolForConfig(&WSConfig{ProtocolVersion: "v1", MapLegacyType7ToSYS: true}); p == defaultV1ConnProtocol || !p.mapLegacy {
		t.Fatal("legacy type7 config should allocate dedicated v1 protocol")
	}
	if p := connProtocolForConfig(&WSConfig{ProtocolVersion: "v2"}); p.mode != protocolModeV2 || p.outboundVersion() != protocol.CodecVersionV2 {
		t.Fatalf("v2 protocol mode=%d version=%v", p.mode, p.outboundVersion())
	}
	if p := connProtocolForConfig(&WSConfig{ProtocolVersion: "auto"}); p.mode != protocolModeAuto || p.state.Load().locked {
		t.Fatal("auto protocol should start unlocked")
	}

	var nilClient *Client
	if nilClient.protocolState() != defaultConnProtocol || nilClient.protocolState().outboundVersion() != protocol.CodecVersionV2 {
		t.Fatal("nil client should use default v2 protocol")
	}
	manual := &Client{}
	cfg := &WSConfig{ProtocolVersion: "v2", MapLegacyType7ToSYS: true}
	manual.config = cfg
	if got := manual.protocolState(); got.mode != protocolModeV2 || got.mapLegacy != true {
		t.Fatalf("manual client lazy protocol mismatch: %+v", got)
	}
	if got := manual.protocolState(); got != manual.proto.Load() {
		t.Fatal("manual client lazy protocol should be cached")
	}
}

func TestRootV1GoldenAndLegacyType7(t *testing.T) {
	srv := covServer()
	srv.config = &WSConfig{ProtocolVersion: "v1", MaxMessageSize: 1024}
	c := covNewClient(801, nil, srv)
	c.SetAuth(true)
	var binType ClientMessageType
	var binPayload []byte
	srv.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
		binType = ClientMessageType(messageType)
		binPayload = append([]byte(nil), (*message)...)
		return nil
	}
	frame := protocol.EncodeFrame(ClientMessageType(100), []byte("v1-payload"))
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("v1 custom frame should be handled")
	}
	if binType != 100 || string(binPayload) != "v1-payload" {
		t.Fatalf("v1 decode = (%d, %q)", binType, binPayload)
	}

	// v1 旧类型 7 默认不映射。
	legacyPayload := mustJSON(t, EventMessage{EventName: "legacy.evt"})
	if !c.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(LegacySYSMessage, legacyPayload), nil, nil) {
		t.Fatal("legacy type7 default should be handled")
	}
	if binType != LegacySYSMessage || string(binPayload) != string(legacyPayload) {
		t.Fatalf("legacy default = (%d, %q)", binType, binPayload)
	}

	// v1 MapLegacyType7ToSYS=true 映射为 SYS_MESSAGE。
	srvLegacy := covServer()
	srvLegacy.config = &WSConfig{ProtocolVersion: "v1", MapLegacyType7ToSYS: true, MaxMessageSize: 1024}
	lc := covNewClient(802, nil, srvLegacy)
	lc.SetAuth(true)
	var sysName string
	binType = 0
	srvLegacy.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
		binType = ClientMessageType(messageType)
		return nil
	}
	srvLegacy.OnSystemMessage = func(client *Client, eventName string, data *[]byte) error {
		sysName = eventName
		return nil
	}
	if !lc.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(LegacySYSMessage, legacyPayload), nil, nil) {
		t.Fatal("legacy mapped type7 should be handled")
	}
	if sysName != "legacy.evt" || binType == LegacySYSMessage {
		t.Fatalf("legacy mapped sysName=%q binType=%d", sysName, binType)
	}

	// v2 下 MapLegacyType7ToSYS 不生效。
	srvV2 := covServer()
	srvV2.config = &WSConfig{ProtocolVersion: "v2", MapLegacyType7ToSYS: true, MaxMessageSize: 1024}
	vc := covNewClient(803, nil, srvV2)
	vc.SetAuth(true)
	sysName = ""
	binType = 0
	srvV2.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
		binType = ClientMessageType(messageType)
		return nil
	}
	srvV2.OnSystemMessage = func(client *Client, eventName string, data *[]byte) error {
		sysName = eventName
		return nil
	}
	if !vc.handleMessageWithScope(websocket.BinaryMessage, rootV2Frame(t, LegacySYSMessage, legacyPayload), nil, nil) {
		t.Fatal("v2 type7 should be handled")
	}
	if binType != LegacySYSMessage || sysName != "" {
		t.Fatalf("v2 legacy mapping should not apply: type=%d sys=%q", binType, sysName)
	}

	// 显式 v1：高字节 0x5753 的自定义类型保持 v1 语义（即使字节形似 v2 头）。
	v1Custom := protocol.EncodeFrame(ClientMessageType(0x57530200), []byte{0, 0, 0, 9, 'x'})
	if !c.handleMessageWithScope(websocket.BinaryMessage, v1Custom, nil, nil) {
		t.Fatal("v1 0x5753 custom frame should be handled")
	}
	if binType != ClientMessageType(0x57530200) || len(binPayload) != 5 {
		t.Fatalf("v1 0x5753 decode = (%#x, %v)", binType, binPayload)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRootV2RoundTripInboundOutbound(t *testing.T) {
	srv := covServer()
	srv.config = &WSConfig{ProtocolVersion: "v2", MaxMessageSize: 1024}
	var authed atomic.Bool
	srv.OnAuth = func(c *Client, data *[]byte) error {
		if string(*data) != "auth" {
			return errors.New("bad auth")
		}
		authed.Store(true)
		return nil
	}
	var sysName string
	var sysData []byte
	srv.OnSystemMessage = func(c *Client, eventName string, data *[]byte) error {
		sysName = eventName
		sysData = append([]byte(nil), (*data)...)
		return nil
	}
	c := covNewClient(810, nil, srv)
	var gotEvent EventError
	c.OnError = func(et EventError, err error) { gotEvent = et }
	if !c.handleMessageWithScope(websocket.BinaryMessage, rootV2Frame(t, AUTH, []byte("auth")), nil, nil) {
		t.Fatal("v2 AUTH should succeed")
	}
	if !authed.Load() || !c.connState.IsAuth() {
		t.Fatal("v2 auth state not applied")
	}
	eventPayload := mustJSON(t, EventMessage{EventName: "v2.event", Data: []byte("payload")})
	if !c.handleMessageWithScope(websocket.BinaryMessage, rootV2Frame(t, SYS_MESSAGE, eventPayload), nil, nil) {
		t.Fatal("v2 SYS_MESSAGE should be handled")
	}
	if sysName != "v2.event" || string(sysData) != "payload" {
		t.Fatalf("v2 event = %q/%q", sysName, sysData)
	}

	// 出站 SendData 使用 v2 线格式。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	oc := covNewClient(811, cc, srv)
	defer oc.Close()
	oc.SetAuth(true)
	if err := oc.SendData(100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("v2 SendData: %v", err)
	}
	mt, data, err := sc.ReadMessage()
	if err != nil || mt != websocket.BinaryMessage {
		t.Fatalf("read v2 send: mt=%d err=%v", mt, err)
	}
	typ, payload, err := protocol.CodecV2{}.DecodeFrame(data)
	if err != nil || typ != 100 || !strings.Contains(string(payload), `"k":"v"`) {
		t.Fatalf("v2 send decode = (%d, %q, %v)", typ, payload, err)
	}

	// v2 超限编码错误返回。
	big := strings.Repeat("a", protocol.MaxFrameSize)
	if err := oc.SendData(100, big); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 oversized SendData err = %v", err)
	}
	_ = gotEvent
}

func TestRootAutoSniffingAndMismatch(t *testing.T) {
	t.Run("first-v1-then-mismatch", func(t *testing.T) {
		srv := covServer()
		srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024, MalformedFramePolicy: "lenient"}
		c := covNewClient(820, nil, srv)
		c.SetAuth(true)
		var gotType ClientMessageType
		srv.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
			gotType = ClientMessageType(messageType)
			return nil
		}
		var gotErr EventError
		c.OnError = func(et EventError, err error) { gotErr = et }
		if !c.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(100, []byte("v1")), nil, nil) {
			t.Fatal("auto v1 first frame should be handled")
		}
		if gotType != 100 || c.protocolState().state.Load().version != protocol.CodecVersionV1 {
			t.Fatalf("auto v1 lock type=%d version=%v", gotType, c.protocolState().state.Load().version)
		}
		gotErr = 0
		if !c.handleMessageWithScope(websocket.BinaryMessage, rootV2Frame(t, 100, []byte("v2")), nil, nil) {
			t.Fatal("lenient mismatch should continue")
		}
		if gotErr != DATA_SCHEMA_ERROR {
			t.Fatalf("mismatch event = %v", gotErr)
		}
		// 已锁 v1 后收到非法 WS 前缀帧也按畸形帧处理。
		gotErr = 0
		if !c.handleMessageWithScope(websocket.BinaryMessage, []byte{'W', 'S', 2}, nil, nil) {
			t.Fatal("lenient malformed detect should continue")
		}
		if gotErr != DATA_SCHEMA_ERROR {
			t.Fatalf("detect malformed event = %v", gotErr)
		}
	})

	t.Run("first-v2-then-mismatch-strict", func(t *testing.T) {
		srv := covServer()
		srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024, MalformedFramePolicy: "strict"}
		c := covNewClient(821, nil, srv)
		c.SetAuth(true)
		var gotType ClientMessageType
		srv.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
			gotType = ClientMessageType(messageType)
			return nil
		}
		if !c.handleMessageWithScope(websocket.BinaryMessage, rootV2Frame(t, 101, []byte("v2")), nil, nil) {
			t.Fatal("auto v2 first frame should be handled")
		}
		if gotType != 101 || c.protocolState().state.Load().version != protocol.CodecVersionV2 {
			t.Fatalf("auto v2 lock type=%d version=%v", gotType, c.protocolState().state.Load().version)
		}
		if c.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(101, []byte("v1")), nil, nil) {
			t.Fatal("strict mismatch should stop")
		}
		if c.GetStatus() != CLOSED {
			t.Fatalf("strict mismatch status=%v", c.GetStatus())
		}
	})

	t.Run("unknown-version-and-truncated", func(t *testing.T) {
		for _, frame := range [][]byte{
			{'W', 'S', 3, 0, 0, 0, 0, 1, 'x'},
			{'W', 'S', 2},
			protocol.EncodeFrame(ClientMessageType(0x57530100), []byte("xxxx")),
		} {
			srv := covServer()
			srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024, MalformedFramePolicy: "strict"}
			c := covNewClient(822, nil, srv)
			c.SetAuth(true)
			var gotErr EventError
			c.OnError = func(et EventError, err error) { gotErr = et }
			if c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
				t.Fatalf("invalid auto frame %v should stop", frame)
			}
			if gotErr != DATA_SCHEMA_ERROR {
				t.Fatalf("invalid auto frame %v event=%v", frame, gotErr)
			}
		}
	})

	t.Run("auto-oversize-protocol-error", func(t *testing.T) {
		srv := covServer()
		srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 9, MalformedFramePolicy: "strict"}
		c := covNewClient(823, nil, srv)
		c.SetAuth(true)
		var gotErr EventError
		c.OnError = func(et EventError, err error) { gotErr = et }
		frame := rootV2Frame(t, 100, []byte("payload"))
		if c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
			t.Fatal("auto oversized valid v2 frame should stop")
		}
		if gotErr != MESSAGE_TOO_LARGE {
			t.Fatalf("auto oversized event=%v", gotErr)
		}
	})

	t.Run("auto-outbound-locks-v2-first", func(t *testing.T) {
		cc, sc, cleanup := covWSPair(t)
		defer cleanup()
		srv := covServer()
		srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024, MalformedFramePolicy: "lenient"}
		c := covNewClient(824, cc, srv)
		defer c.Close()
		c.SetAuth(true)
		if err := c.SendData(102, map[string]int{"a": 1}); err != nil {
			t.Fatalf("auto SendData: %v", err)
		}
		_, data, err := sc.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if gotType, _, derr := (protocol.CodecV2{}).DecodeFrame(data); derr != nil || gotType != 102 {
			t.Fatalf("auto outbound frame should be v2: type=%d err=%v", gotType, derr)
		}
		if c.protocolState().state.Load().version != protocol.CodecVersionV2 {
			t.Fatal("auto outbound should lock v2")
		}
		var gotErr EventError
		c.OnError = func(et EventError, err error) { gotErr = et }
		// 显式 lenient 兼容策略：版本混用上报后继续。
		if !c.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(102, []byte("v1")), nil, nil) {
			t.Fatal("lenient mismatch should continue")
		}
		if gotErr != DATA_SCHEMA_ERROR {
			t.Fatalf("outbound-locked mismatch event=%v", gotErr)
		}
	})

	t.Run("auto-lock-helper-race-paths", func(t *testing.T) {
		p := newConnProtocol("auto", false)
		p.lockAutoInbound(protocol.CodecV1{})
		if p.state.Load().version != protocol.CodecVersionV1 {
			t.Fatal("first auto lock should lock v1")
		}
		p.lockAutoInbound(protocol.CodecV2{})
		if p.state.Load().version != protocol.CodecVersionV1 {
			t.Fatal("second auto lock must not overwrite locked version")
		}
		// 非显式 v1 的解码失败统一按协议错误处理（protocolErr=true）。
		if _, _, protoErr, err := p.decodeInbound([]byte{1, 2}, 0); !protoErr || !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("auto short frame protoErr=%v err=%v", protoErr, err)
		}
		// 默认（空值）模式与 auto 一致：出站先发先锁 v2。
		empty := newConnProtocol("", false)
		if empty.mode != protocolModeAuto || empty.outboundVersion() != protocol.CodecVersionV2 {
			t.Fatalf("empty protocol default mode=%d version=%v", empty.mode, empty.outboundVersion())
		}
	})
}

func TestRootDecodeWithCodecBranches(t *testing.T) {
	v1 := protocol.Codec(protocol.CodecV1{})
	if _, _, err := decodeWithCodec(v1, []byte{0, 0, 1}, 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short frame err=%v", err)
	}
	frame := protocol.EncodeFrame(100, []byte("x"))
	if _, _, err := decodeWithCodec(v1, frame, -1, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("negative max err=%v", err)
	}
	if _, _, err := decodeWithCodec(v1, frame, 3, false); !errors.Is(err, ErrInvalidMessage) || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("small max err=%v", err)
	}
	typeZero := []byte{0, 0, 0, 0}
	if _, _, err := decodeWithCodec(v1, typeZero, 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type zero err=%v", err)
	}
	if _, _, err := decodeWithCodec(v1, frame, 4, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("over max err=%v", err)
	}
	legacyFrame := protocol.EncodeFrame(LegacySYSMessage, []byte("p"))
	typ, payload, err := decodeWithCodec(v1, legacyFrame, 0, true)
	if err != nil || typ != SYS_MESSAGE || string(payload) != "p" {
		t.Fatalf("legacy decode = (%d, %q, %v)", typ, payload, err)
	}
	typ, payload, err = decodeWithCodec(v1, legacyFrame, 0, false)
	if err != nil || typ != LegacySYSMessage || string(payload) != "p" {
		t.Fatalf("non legacy decode = (%d, %q, %v)", typ, payload, err)
	}
	v2 := protocol.Codec(protocol.CodecV2{})
	v2Frame := rootV2Frame(t, 100, []byte("x"))
	if _, _, err := decodeWithCodec(v2, v2Frame[:7], 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 short err=%v", err)
	}
	if _, _, err := decodeWithCodec(v2, v2Frame, 7, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 small max err=%v", err)
	}
	if _, _, err := decodeWithCodec(v2, v2Frame, 8, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 over max err=%v", err)
	}
	// v2 解码错误统一为协议错误（protocolErr=true，按 malformed policy 处理）。
	pV2 := newConnProtocol("v2", false)
	if _, _, protoErr, err := pV2.decodeInbound([]byte{'W', 'S', 9, 0, 0, 0, 0, 1}, 0); !protoErr || err == nil {
		t.Fatalf("v2 malformed decode protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := pV2.decodeInbound(frame, 0); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 v1 frame mismatch protoErr=%v err=%v", protoErr, err)
	}
	if typ, payload, protoErr, err := pV2.decodeInbound(v2Frame, 0); protoErr || err != nil || typ != 100 || string(payload) != "x" {
		t.Fatalf("v2 decode = (%d, %q, %v, %v)", typ, payload, protoErr, err)
	}
	// 显式 v1 decode 错误 protocolErr=false。
	pV1 := newConnProtocol("v1", false)
	if _, _, protoErr, err := pV1.decodeInbound(typeZero, 0); protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v1 decode error protoErr=%v err=%v", protoErr, err)
	}
	// v2 类型 0 同样按协议错误处理。
	if _, _, protoErr, err := pV2.decodeInbound([]byte{'W', 'S', 2, 0, 0, 0, 0, 0}, 0); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 type zero protoErr=%v err=%v", protoErr, err)
	}
}

func TestRootOutboundValidationBranches(t *testing.T) {
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{ProtocolVersion: "v2", MaxMessageSize: 1024}
	c := covNewClient(830, cc, srv)
	defer c.Close()
	c.SetAuth(true)
	v1Frame := protocol.EncodeFrame(100, []byte("v1"))
	v2Frame := rootV2Frame(t, 100, []byte("v2"))

	msgV1 := ClientMessage{Message: &v1Frame}
	if err := c.Send(msgV1); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 Send v1 frame err=%v", err)
	}
	if err := c.SendBytes(&v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 SendBytes v1 frame err=%v", err)
	}
	if err := c.SendBytes(&[]byte{'W', 'S', 2}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 SendBytes malformed err=%v", err)
	}
	var releaseCalls atomic.Int32
	if err := c.SendBytesOwned(v1Frame, func() { releaseCalls.Add(1) }); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 SendBytesOwned v1 frame err=%v", err)
	}
	if releaseCalls.Load() != 1 {
		t.Fatalf("v2 SendBytesOwned release=%d", releaseCalls.Load())
	}
	msgV2 := ClientMessage{Message: &v2Frame}
	if err := c.Send(msgV2); err != nil {
		t.Fatalf("v2 Send v2 frame: %v", err)
	}
	if err := c.SendBytes(&v2Frame); err != nil {
		t.Fatalf("v2 SendBytes v2 frame: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := sc.ReadMessage(); err != nil {
			t.Fatalf("read v2 outbound %d: %v", i, err)
		}
	}

	// auto 未锁定时出站先发先锁 v2：v2 原始帧通过并锁定，随后 v1 帧被拒绝。
	acc, asc, acleanup := covWSPair(t)
	defer acleanup()
	asrv := covServer()
	asrv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024}
	ac := covNewClient(831, acc, asrv)
	defer ac.Close()
	ac.SetAuth(true)
	if err := ac.SendBytes(&v2Frame); err != nil {
		t.Fatalf("auto outbound v2 before lock err=%v", err)
	}
	if ac.protocolState().state.Load().version != protocol.CodecVersionV2 {
		t.Fatal("auto outbound should lock v2")
	}
	if err := ac.SendBytes(&v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto outbound v1 after v2 lock err=%v", err)
	}
	if _, _, err := asc.ReadMessage(); err != nil {
		t.Fatalf("read auto outbound: %v", err)
	}

	// auto 已锁 v2 后校验分支。
	bcc, _, bcleanup := covWSPair(t)
	defer bcleanup()
	bsrv := covServer()
	bsrv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024}
	bc := covNewClient(832, bcc, bsrv)
	defer bc.Close()
	bc.SetAuth(true)
	if _, _, _, err := bc.protocolState().decodeInbound(v2Frame, 0); err != nil {
		t.Fatalf("auto lock v2: %v", err)
	}
	if err := bc.SendBytes(&v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked v2 SendBytes v1 err=%v", err)
	}
	if err := bc.SendBytes(&[]byte{'W', 'S', 9}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked v2 malformed err=%v", err)
	}
	if err := bc.SendBytes(&v2Frame); err != nil {
		t.Fatalf("auto locked v2 SendBytes v2: %v", err)
	}
}

func TestRootSpaceBroadcastCodecGrouping(t *testing.T) {
	sp, err := NewSpace("proto-mixed", nil)
	if err != nil {
		t.Fatal(err)
	}
	mkV1 := func(id int64) *Client {
		c := newTestAsyncClient(id, &websocket.Conn{}, nil)
		setRootClientProtocol(c, "v1", false)
		c.SetAuth(true)
		if err := sp.Join(c); err != nil {
			t.Fatalf("join v1 %d: %v", id, err)
		}
		return c
	}
	mkV2 := func(id int64) *Client {
		c := newTestAsyncClient(id, &websocket.Conn{}, nil)
		setRootClientProtocol(c, "v2", false)
		c.SetAuth(true)
		if err := sp.Join(c); err != nil {
			t.Fatalf("join v2 %d: %v", id, err)
		}
		return c
	}
	c1 := mkV1(841)
	c2 := mkV2(842)

	errs := sp.SendAll(0, 100, map[string]string{"k": "v"})
	if len(errs) != 0 {
		t.Fatalf("mixed SendAll errs=%v", errs)
	}
	v1Msgs := testSendDrain(c1, true)
	if len(v1Msgs) != 1 {
		t.Fatalf("v1 msgs=%d", len(v1Msgs))
	}
	typ1, payload1, err := protocol.CodecV1{}.DecodeFrame(v1Msgs[0].data)
	if err != nil || typ1 != 100 || !strings.Contains(string(payload1), `"k":"v"`) {
		t.Fatalf("v1 broadcast decode=(%d,%q,%v)", typ1, payload1, err)
	}
	v2Msgs := testSendDrain(c2, true)
	if len(v2Msgs) != 1 {
		t.Fatalf("v2 msgs=%d", len(v2Msgs))
	}
	typ2, payload2, err := protocol.CodecV2{}.DecodeFrame(v2Msgs[0].data)
	if err != nil || typ2 != 100 || !strings.Contains(string(payload2), `"k":"v"`) {
		t.Fatalf("v2 broadcast decode=(%d,%q,%v)", typ2, payload2, err)
	}

	// 单播 SendData 按目标成员 codec 编码。
	if err := sp.SendData(c1.ID, 101, map[string]int{"n": 1}); err != nil {
		t.Fatalf("unicast v1 SendData: %v", err)
	}
	if msgs := testSendDrain(c1, true); len(msgs) != 1 || msgs[0].data[0] == 'W' {
		t.Fatalf("v1 unicast frame unexpected: %+v", msgs)
	}
	if err := sp.SendData(c2.ID, 101, map[string]int{"n": 2}); err != nil {
		t.Fatalf("unicast v2 SendData: %v", err)
	}
	if msgs := testSendDrain(c2, true); len(msgs) != 1 {
		t.Fatalf("v2 unicast msgs=%d", len(msgs))
	} else if typ, _, err := (protocol.CodecV2{}).DecodeFrame(msgs[0].data); err != nil || typ != 101 {
		t.Fatalf("v2 unicast decode=(%d,%v)", typ, err)
	}

	// 单播原始帧校验与所有权释放。
	v1Frame := protocol.EncodeFrame(102, []byte("raw"))
	if err := sp.SendBytes(c2.ID, &v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Space.SendBytes v2 mismatch err=%v", err)
	}
	var releaseCalls atomic.Int32
	if err := sp.SendBytesOwned(c2.ID, v1Frame, func() { releaseCalls.Add(1) }); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Space.SendBytesOwned v2 mismatch err=%v", err)
	}
	if releaseCalls.Load() != 1 {
		t.Fatalf("Space.SendBytesOwned release=%d", releaseCalls.Load())
	}
	if err := sp.SendBytes(c1.ID, &v1Frame); err != nil {
		t.Fatalf("Space.SendBytes v1 raw: %v", err)
	}
	testSendDrain(c1, true)

	// v2 编码超限错误分支。
	srvBig := asyncTestServer(t, nil)
	spBig, err := NewSpace("proto-mixed-big", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srvBig.JoinSpace(spBig); err != nil {
		t.Fatal(err)
	}
	bc1 := asyncJoinClient(t, srvBig, spBig, 843)
	setRootClientProtocol(bc1, "v1", false)
	bc2 := asyncJoinClient(t, srvBig, spBig, 844)
	setRootClientProtocol(bc2, "v2", false)
	bigPayload := strings.Repeat("a", protocol.MaxFrameSize)
	if errs := spBig.SendAll(0, 100, bigPayload); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("mixed oversized SendAll errs=%v", errs)
	}
	// 单播 v2 编码超限错误分支。
	soloV2 := mkV2(845)
	if err := sp.SendData(soloV2.ID, 103, bigPayload); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 unicast oversized err=%v", err)
	}
}

func TestRootSpaceAsyncBroadcastCodecGrouping(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv := asyncTestServer(t, func(cfg *WSConfig) {
		cfg.SpaceBroadcastWorkers = 2
		cfg.SharedPayloadSingleCharge = true
		cfg.MaxTotalQueuedBytes = 1 << 20
	})
	sp := asyncRegisterSpace(t, srv, "async-proto-mixed")
	cV1 := asyncJoinClient(t, srv, sp, 1)
	setRootClientProtocol(cV1, "v1", false)
	cV2a := asyncJoinClient(t, srv, sp, 2)
	setRootClientProtocol(cV2a, "v2", false)
	cV2b := asyncJoinClient(t, srv, sp, 3)
	setRootClientProtocol(cV2b, "v2", false)
	// 启用认证复核路径，覆盖 auth worker 内按成员选择 v2 帧。
	sp.SetSpaceAuth(func(*Client) bool { return true })
	sp.SetRecheckAuthOnSend(true)

	task, err := srv.SendAllSpaceAsync(ctx, "async-proto-mixed", 100, map[string]string{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil || res.Enqueued != 3 {
		t.Fatalf("async mixed res=%+v err=%v", res, err)
	}
	check := func(c *Client, codec protocol.Codec) {
		t.Helper()
		msgs := asyncDrainClient(c)
		if len(msgs) != 1 {
			t.Fatalf("client %d msgs=%d", c.ID, len(msgs))
		}
		typ, payload, derr := codec.DecodeFrame(msgs[0].data)
		if derr != nil || typ != 100 || !strings.Contains(string(payload), `"k":"v"`) {
			t.Fatalf("client %d decode=(%d,%q,%v)", c.ID, typ, payload, derr)
		}
	}
	check(cV1, protocol.CodecV1{})
	check(cV2a, protocol.CodecV2{})
	check(cV2b, protocol.CodecV2{})
	// v1 分组只有 1 人无共享帧预算；v2 分组 2 人覆盖 v2Budget 释放路径。
	if cV2a.Stats().QueuedBytes != 0 || cV2b.Stats().QueuedBytes != 0 {
		t.Fatal("async v2 queue budget not released")
	}

	// v2 编码失败路径：快照阶段失败收敛。
	bigPayload := strings.Repeat("a", protocol.MaxFrameSize)
	taskBig, err := srv.SendAllSpaceAsync(ctx, "async-proto-mixed", 100, bigPayload)
	if err != nil {
		t.Fatalf("submit oversized async: %v", err)
	}
	resBig, errBig := taskBig.Wait(ctx)
	if errBig == nil || !errors.Is(errBig, ErrMessageTooLarge) || resBig.Failed != 3 {
		t.Fatalf("async oversized res=%+v err=%v", resBig, errBig)
	}

	// failSnapshotMembers 已收敛分支。
	h := &spaceBroadcastHub{}
	doneTask := &BroadcastTask{finished: true, maxSamples: 1}
	h.failSnapshotMembers(doneTask, nil, errors.New("ignored"))

	// selectMemberFrame nil task 回退分支。
	var nilTask *broadcastTask
	mt, data, frame := nilTask.selectMemberFrame(cV2a, websocket.BinaryMessage, []byte("d"), nil)
	if mt != websocket.BinaryMessage || string(data) != "d" || frame != nil {
		t.Fatal("nil task frame fallback mismatch")
	}
	if mt, data, frame := task.selectMemberFrame(cV1, websocket.BinaryMessage, []byte("fallback"), nil); mt != websocket.BinaryMessage || string(data) != "fallback" || frame != nil {
		t.Fatal("v1 member should keep fallback frame args")
	}
}

func FuzzRootProtocolV2DecodeInbound(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 2, 0, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 3, 0, 0, 0, 0, 1})
	f.Fuzz(func(t *testing.T, frame []byte) {
		for _, version := range []string{"v1", "v2", "auto"} {
			p := newConnProtocol(version, version == "v1")
			_, _, _, _ = p.decodeInbound(frame, 1024)
		}
	})
}

func TestRootAutoConcurrentLockState(t *testing.T) {
	p := newConnProtocol("auto", false)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = p.outboundVersion()
		}()
	}
	wg.Wait()
	if p.state.Load().version != protocol.CodecVersionV2 {
		t.Fatal("concurrent auto outbound should lock v2")
	}
}
