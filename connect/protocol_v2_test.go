package connect

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func connectV2Frame(t *testing.T, typ ws.ClientMessageType, payload []byte) []byte {
	t.Helper()
	frame, err := protocol.CodecV2{}.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("encode v2 frame: %v", err)
	}
	return frame
}

func setConnectClientProtocol(c *ClientConnect, version string, mapLegacy bool) {
	c.proto.Store(connectProtocolForConfig(version, mapLegacy))
}

func TestConnectProtocolConfigAndValidation(t *testing.T) {
	if err := validateProtocolConfig(nil); err != nil {
		t.Fatalf("nil protocol config: %v", err)
	}
	for _, version := range []string{"", "v1", "v2", "auto"} {
		cfg := &ClientConfig{ProtocolVersion: version, MaxMessageSize: 8}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("protocol version %q should validate: %v", version, err)
		}
	}
	bad := &ClientConfig{ProtocolVersion: "v3"}
	err := bad.Validate()
	var werr *ws.Error
	if err == nil || !errors.Is(err, ws.ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != 1044 {
		t.Fatalf("bad protocol err = %v", err)
	}
	for _, version := range []string{"", "auto", "v2"} {
		for _, size := range []int64{4, 5, 6, 7} {
			cfg := &ClientConfig{ProtocolVersion: version, MaxMessageSize: size}
			if err := cfg.Validate(); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
				t.Fatalf("protocol %q max size %d err=%v", version, size, err)
			}
		}
	}
	if cfg := (&ClientConfig{ProtocolVersion: "v1", MaxMessageSize: 4}); cfg.Validate() != nil {
		t.Fatalf("v1 max size 4 should validate: %v", cfg.Validate())
	}
	for _, version := range []string{"", "v1", "v2", "auto"} {
		cfg := &ClientConfig{ProtocolVersion: version, MaxMessageSize: int64(protocol.MaxFrameSize) + 1}
		err := cfg.Validate()
		var werr *ws.Error
		if err == nil || !errors.Is(err, ws.ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != ws.ConfigErrorCodeMaxMessageSize {
			t.Fatalf("protocol %q oversize max err=%v", version, err)
		}
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: "ws://127.0.0.1:1", ProtocolVersion: "v3",
	}, nil); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("constructor bad protocol err=%v", err)
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: "ws://127.0.0.1:1", ProtocolVersion: "v2", MaxMessageSize: 7,
	}, nil); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("constructor v2 small err=%v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://example.invalid", ProtocolVersion: "v3"},
	}); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("reconnect bad protocol err=%v", err)
	}

	orig := &ClientConfig{ProtocolVersion: "v2", MapLegacyType7ToSYS: true, MalformedFramePolicy: "lenient"}
	clone := orig.Clone()
	if clone.ProtocolVersion != "v2" || !clone.MapLegacyType7ToSYS || clone.MalformedFramePolicy != "lenient" {
		t.Fatalf("clone protocol/malformed fields mismatch: %+v", clone)
	}
	clone.ProtocolVersion = "auto"
	clone.MapLegacyType7ToSYS = false
	clone.MalformedFramePolicy = "default"
	if orig.ProtocolVersion != "v2" || !orig.MapLegacyType7ToSYS || orig.MalformedFramePolicy != "lenient" {
		t.Fatal("clone protocol/malformed mutation leaked")
	}
	defaulted := &ClientConfig{}
	defaulted.ApplyDefaults()
	if defaulted.ProtocolVersion != "auto" || defaulted.MapLegacyType7ToSYS || defaulted.MalformedFramePolicy != "strict" {
		t.Fatalf("ApplyDefaults protocol/malformed defaults = %q/%v/%q", defaulted.ProtocolVersion, defaulted.MapLegacyType7ToSYS, defaulted.MalformedFramePolicy)
	}
	raw, err := json.Marshal(ClientConfig{ProtocolVersion: "v2", MapLegacyType7ToSYS: true, MalformedFramePolicy: "default"})
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["protocol_version"] != "v2" || decoded["map_legacy_type7_to_sys"] != true || decoded["malformed_frame_policy"] != "default" {
		t.Fatalf("protocol/malformed json keys = %v", decoded)
	}
}

func TestConnectProtocolStateBranches(t *testing.T) {
	if defaultConnectProtocol.heartbeatFrame() == nil || string(defaultConnectProtocol.heartbeatFrame()) != string(connectV2Frame(t, ws.HEARTBEAT, []byte{20})) {
		t.Fatal("default v2 heartbeat frame mismatch")
	}
	var nilClient *ClientConnect
	if nilClient.protocolState() != defaultConnectProtocol {
		t.Fatal("nil client protocol state should default v2")
	}
	manual := connectCovManualClient()
	if manual.protocolState() != manual.proto.Load() {
		t.Fatal("manual client lazy protocol state not cached")
	}
	if manual.protocolState().mode != connectProtocolModeAuto {
		t.Fatal("manual client should default auto (prefer v2)")
	}
	for _, tc := range []struct {
		version string
		mode    uint8
		locked  bool
		hint    bool
	}{
		{"", connectProtocolModeAuto, false, true},
		{"v1", connectProtocolModeV1, true, false},
		{"v2", connectProtocolModeV2, true, true},
		{"auto", connectProtocolModeAuto, false, true},
	} {
		p := connectProtocolForConfig(tc.version, false)
		if p.mode != tc.mode || p.state.Load().locked != tc.locked {
			t.Fatalf("protocol %q mode=%d locked=%v", tc.version, p.mode, p.state.Load().locked)
		}
		if tc.hint && len(p.heartbeatFrame()) == 0 {
			t.Fatalf("protocol %q heartbeat empty", tc.version)
		}
	}
	v1Heartbeat := connectProtocolForConfig("v1", false).heartbeatFrame()
	if string(v1Heartbeat) != string(protocol.EncodeFrame(ws.HEARTBEAT, []byte{20})) {
		t.Fatal("v1 heartbeat golden mismatch")
	}
	v2Heartbeat := connectProtocolForConfig("v2", false).heartbeatFrame()
	if string(v2Heartbeat) != string(connectV2Frame(t, ws.HEARTBEAT, []byte{20})) {
		t.Fatal("v2 heartbeat golden mismatch")
	}
	// 默认空值协议与 auto 一致：未锁定、出站先发先锁 v2 心跳。
	emptyDefault := connectProtocolForConfig("", false)
	if emptyDefault.mode != connectProtocolModeAuto || emptyDefault.state.Load().locked {
		t.Fatalf("empty protocol default mode=%d locked=%v", emptyDefault.mode, emptyDefault.state.Load().locked)
	}
	if string(emptyDefault.heartbeatFrame()) != string(v2Heartbeat) {
		t.Fatal("empty protocol default heartbeat should be v2")
	}

	// auto 出站先发先锁默认 v2，心跳随之为 v2。
	auto := connectProtocolForConfig("auto", false)
	if auto.outboundVersion() != protocol.CodecVersionV2 || string(auto.heartbeatFrame()) != string(v2Heartbeat) {
		t.Fatal("auto outbound should lock v2 heartbeat")
	}
	// auto 首帧 v2 后锁 v2，心跳切换为 v2。
	auto2 := connectProtocolForConfig("auto", false)
	auto2.lockAutoInbound(protocol.CodecV2{})
	auto2.lockAutoInbound(protocol.CodecV1{})
	if auto2.state.Load().version != protocol.CodecVersionV2 {
		t.Fatal("auto locked v2 should not be overwritten")
	}
	if string(auto2.heartbeatFrame()) != string(v2Heartbeat) {
		t.Fatal("auto locked v2 heartbeat mismatch")
	}

	// 显式 v1 校验直通（含任意原始字节）。
	v1p := connectProtocolForConfig("v1", false)
	if err := v1p.validateOutboundFrame([]byte("raw")); err != nil {
		t.Fatalf("v1 raw frame should pass: %v", err)
	}
	// v2 校验分支：合法、版本混用、畸形。
	v2p := connectProtocolForConfig("v2", false)
	v1Frame := protocol.EncodeFrame(100, []byte("v1"))
	v2Frame := connectV2Frame(t, 100, []byte("v2"))
	if err := v2p.validateOutboundFrame(v2Frame); err != nil {
		t.Fatalf("v2 frame should pass: %v", err)
	}
	if err := v2p.validateOutboundFrame(v1Frame); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 mismatch err=%v", err)
	}
	if err := v2p.validateOutboundFrame([]byte{'W', 'S', 2}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 malformed err=%v", err)
	}
	// auto 出站校验先校验后锁 v2：失败帧不锁定版本，合法 v2 帧通过并锁定。
	auto3 := connectProtocolForConfig("auto", false)
	if err := auto3.validateOutboundFrame(v1Frame); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("auto first v1 raw err=%v", err)
	}
	if auto3.state.Load().locked {
		t.Fatal("auto failed validation must not lock version")
	}
	if err := auto3.validateOutboundFrame([]byte{'W', 'S', 2}); !errors.Is(err, ws.ErrInvalidMessage) || auto3.state.Load().locked {
		t.Fatalf("auto malformed should fail without lock: err=%v locked=%v", err, auto3.state.Load().locked)
	}
	if err := auto3.validateOutboundFrame(v2Frame); err != nil || !auto3.state.Load().locked || auto3.state.Load().version != protocol.CodecVersionV2 {
		t.Fatalf("auto valid v2 should lock v2: err=%v state=%+v", err, auto3.state.Load())
	}
	auto3b := connectProtocolForConfig("auto", false)
	if err := auto3b.validateOutboundFrame(v2Frame); err != nil {
		t.Fatalf("auto first v2 raw should pass: %v", err)
	}
	// auto 非法首帧入站不锁定版本，后续合法 v1 首帧仍可锁定 v1。
	autoBad := connectProtocolForConfig("auto", false)
	if _, _, protoErr, err := autoBad.decodeInbound([]byte{'W', 'S', 2}, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) || autoBad.state.Load().locked {
		t.Fatalf("auto malformed first frame protoErr=%v err=%v locked=%v", protoErr, err, autoBad.state.Load().locked)
	}
	if _, _, protoErr, err := autoBad.decodeInbound(v1Frame, 0); protoErr || err != nil || autoBad.state.Load().version != protocol.CodecVersionV1 {
		t.Fatalf("auto recover to v1 protoErr=%v err=%v state=%+v", protoErr, err, autoBad.state.Load())
	}

	// decodeConnectFrameWithCodec 全分支。
	v1Codec := protocol.Codec(protocol.CodecV1{})
	if _, _, err := decodeConnectFrameWithCodec(v1Codec, []byte{0, 0, 1}, 0, false); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("short err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v1Codec, v1Frame, -1, false); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("negative max err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v1Codec, v1Frame, 3, false); !errors.Is(err, ws.ErrMessageTooLarge) || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("small max err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v1Codec, []byte{0, 0, 0, 0}, 0, false); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("type zero err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v1Codec, v1Frame, 4, false); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("over max err=%v", err)
	}
	legacyFrame := protocol.EncodeFrame(ws.LegacySYSMessage, []byte("p"))
	typ, payload, err := decodeConnectFrameWithCodec(v1Codec, legacyFrame, 0, true)
	if err != nil || typ != ws.SYS_MESSAGE || string(payload) != "p" {
		t.Fatalf("legacy decode=(%d,%q,%v)", typ, payload, err)
	}
	typ, _, err = decodeConnectFrameWithCodec(v1Codec, legacyFrame, 0, false)
	if err != nil || typ != ws.LegacySYSMessage {
		t.Fatalf("non legacy decode=(%d,%v)", typ, err)
	}
	v2Codec := protocol.Codec(protocol.CodecV2{})
	if _, _, err := decodeConnectFrameWithCodec(v2Codec, v2Frame[:7], 0, false); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 short err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v2Codec, v2Frame, 7, false); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 small max err=%v", err)
	}
	if _, _, err := decodeConnectFrameWithCodec(v2Codec, v2Frame, 8, false); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 over max err=%v", err)
	}
	// decodeInbound 分支。
	if _, _, protoErr, err := v1p.decodeInbound([]byte{0, 0, 0, 0}, 0); protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v1 decode error protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := v2p.decodeInbound(v1Frame, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 v1 mismatch protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := v2p.decodeInbound([]byte{'W', 'S', 9, 0, 0, 0, 0, 1}, 0); !protoErr || err == nil {
		t.Fatalf("v2 malformed protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := v2p.decodeInbound([]byte{'W', 'S', 2, 0, 0, 0, 0, 0}, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 typezero protoErr=%v err=%v", protoErr, err)
	}
	if typ, payload, protoErr, err := v2p.decodeInbound(v2Frame, 0); protoErr || err != nil || typ != 100 || string(payload) != "v2" {
		t.Fatalf("v2 decode=(%d,%q,%v,%v)", typ, payload, protoErr, err)
	}
	auto4 := connectProtocolForConfig("auto", false)
	if _, _, protoErr, err := auto4.decodeInbound([]byte{'W', 'S', 2}, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("auto detect malformed protoErr=%v err=%v", protoErr, err)
	}
	auto5 := connectProtocolForConfig("auto", false)
	if _, _, protoErr, err := auto5.decodeInbound(v2Frame, 0); protoErr || err != nil {
		t.Fatalf("auto first v2 protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := auto5.decodeInbound(v1Frame, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("auto locked v2 mismatch protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := auto5.decodeInbound(v2Frame, 1); !protoErr || !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("auto decode error protoErr=%v err=%v", protoErr, err)
	}
	auto6 := connectProtocolForConfig("auto", false)
	auto6.lockAutoInbound(protocol.CodecV1{})
	auto6.lockAutoInbound(protocol.CodecV2{})
	if auto6.state.Load().version != protocol.CodecVersionV1 {
		t.Fatal("auto lock v1 should not be overwritten")
	}
}

func TestConnectV1GoldenFramesAndHeartbeat(t *testing.T) {
	if string(connectProtocolForConfig("v1", false).heartbeatFrame()) != string(protocol.EncodeFrame(ws.HEARTBEAT, []byte{20})) {
		t.Fatal("v1 heartbeat golden mismatch")
	}
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{ProtocolVersion: "v1", HeartbeatTime: time.Hour})
	defer c.Close()

	auth := []byte(`{"token":"t"}`)
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData: %v", err)
	}
	f := asyncRecvFrameWithin(t, recv, 2*time.Second, "v1 auth not received")
	wantAuth := protocol.EncodeFrame(ws.AUTH, auth)
	if f.typ != websocket.BinaryMessage || string(f.data) != string(wantAuth) {
		t.Fatalf("v1 auth frame=%v want=%v", f.data, wantAuth)
	}
	if err := c.SendData(connectBinaryType, "x"); err != nil {
		t.Fatalf("SendData: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v1 data not received")
	wantData := protocol.EncodeFrame(connectBinaryType, []byte(`"x"`))
	if string(f.data) != string(wantData) {
		t.Fatalf("v1 data frame=%v want=%v", f.data, wantData)
	}
	raw := []byte("raw-v1")
	if err := c.SendBytes(&raw); err != nil {
		t.Fatalf("SendBytes raw: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v1 raw not received")
	if string(f.data) != "raw-v1" {
		t.Fatalf("v1 raw frame=%q", f.data)
	}

	// 同步心跳帧路径。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.baseContext = ctx
	c.heartbeatTimeStamp = time.Hour
	hbDone := make(chan error, 1)
	go func() {
		c2, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, ProtocolVersion: "v1", HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			hbDone <- err
			return
		}
		defer c2.Close()
		hbDone <- c2.Heartbeat()
	}()
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v1 heartbeat not received")
	if f.typ != websocket.BinaryMessage || string(f.data) != string(protocol.EncodeFrame(ws.HEARTBEAT, []byte{20})) {
		t.Fatalf("v1 heartbeat frame=%v", f.data)
	}
	// 关闭新连接使 Heartbeat 返回。
	cancel()
	select {
	case <-hbDone:
	case <-time.After(2 * time.Second):
		t.Fatal("v1 heartbeat goroutine did not exit")
	}
}

func TestConnectV2SyncAndAsyncFramesAndHeartbeat(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{ProtocolVersion: "v2", HeartbeatTime: time.Hour})
	defer c.Close()
	auth := []byte(`{"token":"v2"}`)
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("v2 SendAuthData: %v", err)
	}
	f := asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 auth not received")
	typ, payload, err := (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != ws.AUTH || string(payload) != string(auth) {
		t.Fatalf("v2 auth decode=(%d,%q,%v)", typ, payload, err)
	}
	if err := c.SendData(connectBinaryType, "x"); err != nil {
		t.Fatalf("v2 SendData: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 data not received")
	typ, payload, err = (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != connectBinaryType || string(payload) != `"x"` {
		t.Fatalf("v2 data decode=(%d,%q,%v)", typ, payload, err)
	}
	if err := c.SendDataContext(context.Background(), connectBinaryType, "y"); err != nil {
		t.Fatalf("v2 SendDataContext: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 data ctx not received")
	typ, payload, err = (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != connectBinaryType || string(payload) != `"y"` {
		t.Fatalf("v2 data ctx decode=(%d,%q,%v)", typ, payload, err)
	}
	v1Frame := protocol.EncodeFrame(connectBinaryType, []byte("v1"))
	v2Frame := connectV2Frame(t, connectBinaryType, []byte("v2"))
	if err := c.SendBytes(&v1Frame); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 SendBytes v1 err=%v", err)
	}
	if err := c.SendBytes(&v2Frame); err != nil {
		t.Fatalf("v2 SendBytes valid frame: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 raw frame not received")
	if string(f.data) != string(v2Frame) {
		t.Fatalf("v2 raw frame mismatch")
	}
	if err := c.SendContext(context.Background(), ws.ClientMessage{Message: &v1Frame}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 SendContext v1 err=%v", err)
	}
	if err := c.SendContext(context.Background(), ws.ClientMessage{Message: &v2Frame}); err != nil {
		t.Fatalf("v2 SendContext: %v", err)
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 SendContext not received")
	if string(f.data) != string(v2Frame) {
		t.Fatalf("v2 SendContext frame mismatch")
	}
	if err := c.SendBytesContext(context.Background(), &v1Frame); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 SendBytesContext v1 err=%v", err)
	}
	if err := c.Send(ws.ClientMessage{Message: &v1Frame}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("v2 Send v1 err=%v", err)
	}
	var releaseCalls atomic.Int32
	if err := c.SendBytesOwned(v1Frame, func() { releaseCalls.Add(1) }); !errors.Is(err, ws.ErrInvalidMessage) || releaseCalls.Load() != 1 {
		t.Fatalf("v2 SendBytesOwned v1 err=%v calls=%d", err, releaseCalls.Load())
	}
	if err := c.SendBytesOwned(v2Frame, func() { releaseCalls.Add(1) }); err != nil || releaseCalls.Load() != 2 {
		t.Fatalf("v2 SendBytesOwned v2 err=%v calls=%d", err, releaseCalls.Load())
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "v2 owned frame not received")
	if string(f.data) != string(v2Frame) {
		t.Fatalf("v2 owned frame mismatch")
	}
	if c.heartbeatFrame() == nil || string(c.heartbeatFrame()) != string(connectV2Frame(t, ws.HEARTBEAT, []byte{20})) {
		t.Fatal("v2 client heartbeat frame mismatch")
	}
	_ = payload

	// v2 编码错误路径（SendData/SendDataContext/同步与异步 AUTH）。
	big := strings.Repeat("a", protocol.MaxFrameSize)
	if err := c.SendData(connectBinaryType, big); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 oversized SendData err=%v", err)
	}
	if err := c.SendDataContext(context.Background(), connectBinaryType, big); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 oversized SendDataContext err=%v", err)
	}
	bigAuth := []byte(strings.Repeat("a", protocol.MaxFrameSize))
	if err := c.SendAuthData(&bigAuth); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 oversized sync auth err=%v", err)
	}

	// 异步队列模式：AUTH/心跳/SendData 均使用 v2 帧。
	tsAsync, recvAsync := newAsyncRecvServer(t)
	ac := newAsyncClient(t, tsAsync, &ClientConfig{
		ProtocolVersion: "v2",
		HeartbeatTime:   time.Hour,
		SendQueue:       SendQueueConfig{Enabled: true, Size: 16, WriteTimeout: time.Second},
	})
	defer ac.Close()
	if err := ac.SendAuthData(&bigAuth); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("v2 oversized async auth err=%v", err)
	}
	if err := ac.Start(); err != nil {
		t.Fatalf("async start: %v", err)
	}
	if err := ac.SendAuthData(&auth); err != nil {
		t.Fatalf("async v2 SendAuthData: %v", err)
	}
	f = asyncRecvFrameWithin(t, recvAsync, 2*time.Second, "async v2 auth not received")
	typ, payload, err = (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != ws.AUTH || string(payload) != string(auth) {
		t.Fatalf("async v2 auth decode=(%d,%q,%v)", typ, payload, err)
	}
	f = asyncRecvFrameWithin(t, recvAsync, 2*time.Second, "async v2 heartbeat not received")
	typ, _, err = (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != ws.HEARTBEAT {
		t.Fatalf("async v2 heartbeat decode=(%d,%v) data=%v", typ, err, f.data)
	}
	if err := ac.SendData(connectBinaryType, "async"); err != nil {
		t.Fatalf("async v2 SendData: %v", err)
	}
	f = asyncRecvFrameWithin(t, recvAsync, 2*time.Second, "async v2 data not received")
	typ, payload, err = (protocol.CodecV2{}).DecodeFrame(f.data)
	if err != nil || typ != connectBinaryType || string(payload) != `"async"` {
		t.Fatalf("async v2 data decode=(%d,%q,%v)", typ, payload, err)
	}
}

func TestConnectInboundDecodeLegacyAndMalformed(t *testing.T) {
	// v2 入站 AUTH 与 SYS_MESSAGE 事件解析。
	v2 := connectCovManualClient()
	setConnectClientProtocol(v2, "v2", false)
	var authCalled, eventCalled bool
	v2.OnAuth = func(data *[]byte) error {
		authCalled = string(*data) == "auth"
		return nil
	}
	v2.OnEventMessage = func(msg *ws.EventMessage) error {
		eventCalled = true
		return nil
	}
	v2.OnHeartbeat = func(data *[]byte) error {
		if len(*data) != 1 || (*data)[0] != 20 {
			t.Fatalf("v2 heartbeat payload=%v", *data)
		}
		return nil
	}
	if !v2.handleMessage(websocket.BinaryMessage, connectV2Frame(t, ws.AUTH, []byte("auth"))) || !authCalled {
		t.Fatal("v2 inbound AUTH failed")
	}
	eventJSON, _ := json.Marshal(ws.EventMessage{EventName: "v2.event", Data: []byte("d")})
	if !v2.handleMessage(websocket.BinaryMessage, connectV2Frame(t, ws.SYS_MESSAGE, eventJSON)) || !eventCalled {
		t.Fatal("v2 inbound SYS_MESSAGE failed")
	}
	if !v2.handleMessage(websocket.BinaryMessage, connectV2Frame(t, ws.HEARTBEAT, []byte{20})) {
		t.Fatal("v2 inbound HEARTBEAT failed")
	}

	// v1 Legacy 类型 7 开关与显式 v1 0x5753 自定义类型。
	for _, tc := range []struct {
		mapLegacy bool
		sys       bool
	}{
		{false, false},
		{true, true},
	} {
		c := connectCovManualClient()
		setConnectClientProtocol(c, "v1", tc.mapLegacy)
		var gotSys, gotBin bool
		c.OnEventMessage = func(msg *ws.EventMessage) error {
			if msg.EventName == "legacy.evt" {
				gotSys = true
			}
			return nil
		}
		c.OnBinaryMessage = func(messageType uint32, client *ClientConnect, message *[]byte) error {
			if ws.ClientMessageType(messageType) == ws.LegacySYSMessage {
				gotBin = true
			}
			return nil
		}
		legacyPayload, _ := json.Marshal(ws.EventMessage{EventName: "legacy.evt"})
		if !c.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(ws.LegacySYSMessage, legacyPayload)) {
			t.Fatal("legacy type7 handle failed")
		}
		if gotSys != tc.sys || gotBin == tc.sys {
			t.Fatalf("legacy mapLegacy=%v sys=%v bin=%v", tc.mapLegacy, gotSys, gotBin)
		}
	}
	// v2 下 MapLegacy 不生效。
	v2Legacy := connectCovManualClient()
	setConnectClientProtocol(v2Legacy, "v2", true)
	var gotBinType ws.ClientMessageType
	v2Legacy.OnBinaryMessage = func(messageType uint32, client *ClientConnect, message *[]byte) error {
		gotBinType = ws.ClientMessageType(messageType)
		return nil
	}
	v2Legacy.OnEventMessage = func(msg *ws.EventMessage) error {
		t.Fatal("v2 type7 should not map to SYS event")
		return nil
	}
	legacyPayload, _ := json.Marshal(ws.EventMessage{EventName: "legacy.evt"})
	if !v2Legacy.handleMessage(websocket.BinaryMessage, connectV2Frame(t, ws.LegacySYSMessage, legacyPayload)) || gotBinType != ws.LegacySYSMessage {
		t.Fatalf("v2 type7 bin type=%d", gotBinType)
	}
	// 显式 v1 0x5753 自定义类型保持 v1 语义。
	v1Custom := connectCovManualClient()
	setConnectClientProtocol(v1Custom, "v1", false)
	var customType ws.ClientMessageType
	v1Custom.OnBinaryMessage = func(messageType uint32, client *ClientConnect, message *[]byte) error {
		customType = ws.ClientMessageType(messageType)
		return nil
	}
	customFrame := protocol.EncodeFrame(ws.ClientMessageType(0x57530200), []byte{0, 0, 0, 9, 'x'})
	if !v1Custom.handleMessage(websocket.BinaryMessage, customFrame) || customType != ws.ClientMessageType(0x57530200) {
		t.Fatalf("v1 0x5753 custom type=%#x", customType)
	}

	// auto 首帧嗅探、锁定后混用拒绝与畸形策略。
	autoV1 := connectCovManualClient()
	setConnectClientProtocol(autoV1, "auto", false)
	autoV1.malformedFramePolicy = "default" // 显式兼容旧宽松策略（继续）
	rec := &connectCovErrRecorder{}
	autoV1.OnError = rec.record
	autoV1.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
	if !autoV1.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) {
		t.Fatal("auto v1 first frame failed")
	}
	if autoV1.protocolState().state.Load().version != protocol.CodecVersionV1 {
		t.Fatal("auto should lock v1")
	}
	if !autoV1.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("v2"))) {
		t.Fatal("explicit default malformed policy should continue")
	}
	if !rec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("mismatch should report DATA_SCHEMA_ERROR")
	}
	// 默认（空）策略为严格：混用关闭。
	autoDefault := connectCovManualClient()
	setConnectClientProtocol(autoDefault, "auto", false)
	defaultRec := &connectCovErrRecorder{}
	autoDefault.OnError = defaultRec.record
	autoDefault.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
	if !autoDefault.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("v2"))) {
		t.Fatal("auto first v2 failed")
	}
	if autoDefault.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) {
		t.Fatal("default strict mismatch should stop")
	}
	if autoDefault.GetStatus() != ws.CLOSED || !defaultRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatalf("default strict mismatch status=%v", autoDefault.GetStatus())
	}
	// strict 策略下混用关闭。
	autoStrict := connectCovManualClient()
	setConnectClientProtocol(autoStrict, "auto", false)
	autoStrict.malformedFramePolicy = "strict"
	strictRec := &connectCovErrRecorder{}
	autoStrict.OnError = strictRec.record
	autoStrict.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
	if !autoStrict.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("v2"))) {
		t.Fatal("auto first v2 failed")
	}
	if autoStrict.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) {
		t.Fatal("strict mismatch should stop")
	}
	if autoStrict.GetStatus() != ws.CLOSED || !strictRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatalf("strict mismatch status=%v", autoStrict.GetStatus())
	}
	// auto WS 非法/未知版本与 0x5753 冲突边界不回退。
	for _, frame := range [][]byte{
		{'W', 'S', 3, 0, 0, 0, 0, 1, 'x'},
		{'W', 'S', 2},
		protocol.EncodeFrame(ws.ClientMessageType(0x57530100), []byte("xxxx")),
	} {
		c := connectCovManualClient()
		setConnectClientProtocol(c, "auto", false)
		c.malformedFramePolicy = "strict"
		r := &connectCovErrRecorder{}
		c.OnError = r.record
		if c.handleMessage(websocket.BinaryMessage, frame) || !r.has(ws.DATA_SCHEMA_ERROR) {
			t.Fatalf("auto invalid frame %v should stop and report", frame)
		}
	}
	// 显式 v2 收 v1 帧拒绝。
	strictV2 := connectCovManualClient()
	setConnectClientProtocol(strictV2, "v2", false)
	strictV2.malformedFramePolicy = "strict"
	r2 := &connectCovErrRecorder{}
	strictV2.OnError = r2.record
	if strictV2.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) || !r2.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("explicit v2 should reject v1 frame")
	}
}

func TestConnectAutoPrefersV2AndReconnectRebuilds(t *testing.T) {
	// 默认 auto 在无入站嗅探时按 v2 出站先发先锁（新客户端默认发送 v2 帧）。
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{ProtocolVersion: "auto", HeartbeatTime: time.Hour})
	defer c.Close()
	auth := []byte("auto-auth")
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("auto SendAuthData: %v", err)
	}
	f := asyncRecvFrameWithin(t, recv, 2*time.Second, "auto v2 auth not received")
	if string(f.data) != string(connectV2Frame(t, ws.AUTH, auth)) {
		t.Fatalf("auto auth frame=%v", f.data)
	}
	if c.protocolState().state.Load().version != protocol.CodecVersionV2 {
		t.Fatal("auto auth should lock v2")
	}

	// 两个独立 auto 连接状态互不影响（重连新会话重新锁定）。
	m1 := connectCovManualClient()
	setConnectClientProtocol(m1, "auto", false)
	m1.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
	if !m1.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("v2"))) {
		t.Fatal("m1 v2 frame failed")
	}
	if m1.protocolState().state.Load().version != protocol.CodecVersionV2 {
		t.Fatal("m1 should lock v2")
	}
	m2 := connectCovManualClient()
	setConnectClientProtocol(m2, "auto", false)
	m2.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
	if !m2.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) {
		t.Fatal("m2 v1 frame failed")
	}
	if m2.protocolState().state.Load().version != protocol.CodecVersionV1 {
		t.Fatal("m2 should lock v1")
	}
	if string(m1.heartbeatFrame()) != string(connectV2Frame(t, ws.HEARTBEAT, []byte{20})) {
		t.Fatal("m1 heartbeat should be v2")
	}
	if string(m2.heartbeatFrame()) != string(protocol.EncodeFrame(ws.HEARTBEAT, []byte{20})) {
		t.Fatal("m2 heartbeat should be v1")
	}

	// ReconnectClient 重连会话重新建立 codec/心跳缓存（v2 心跳字节保持 v2）。
	tsr, recvr := newAsyncRecvServer(t)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      tsr.wsURL,
			ProtocolVersion: "v2",
			NoAuth:          true,
			HeartbeatTime:   10 * time.Millisecond,
			Logger:          newBenchLogging(),
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("reconnect Start: %v", err)
	}
	defer rc.Close()
	select {
	case sc1 := <-tsr.newConn:
		_ = sc1
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect first connection missing")
	}
	firstHB := asyncRecvFrameWithin(t, recvr, 2*time.Second, "reconnect first heartbeat missing")
	if typ, _, err := (protocol.CodecV2{}).DecodeFrame(firstHB.data); err != nil || typ != ws.HEARTBEAT {
		t.Fatalf("reconnect first heartbeat=(%d,%v)", typ, err)
	}
	// 关闭当前会话触发重连。
	tsr.mu.Lock()
	conns := append([]*websocket.Conn(nil), tsr.conns...)
	tsr.mu.Unlock()
	for _, sc := range conns {
		_ = sc.Close()
	}
	select {
	case sc2 := <-tsr.newConn:
		_ = sc2
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect second connection missing")
	}
	secondHB := asyncRecvFrameWithin(t, recvr, 2*time.Second, "reconnect second heartbeat missing")
	if typ, _, err := (protocol.CodecV2{}).DecodeFrame(secondHB.data); err != nil || typ != ws.HEARTBEAT {
		t.Fatalf("reconnect second heartbeat=(%d,%v)", typ, err)
	}
}

func FuzzConnectProtocolV2DecodeInbound(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 2, 0, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 3, 0, 0, 0, 0, 1})
	f.Fuzz(func(t *testing.T, frame []byte) {
		for _, version := range []string{"v1", "v2", "auto"} {
			p := connectProtocolForConfig(version, version == "v1")
			_, _, _, _ = p.decodeInbound(frame, 1024)
		}
	})
}
