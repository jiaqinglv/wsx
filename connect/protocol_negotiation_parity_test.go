package connect

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestProtocolConnectNegotiationParityAndMalformedPolicy(t *testing.T) {
	v1Frame := protocol.EncodeFrame(100, []byte("v1"))
	v2Frame, err := protocol.CodecV2{}.EncodeFrame(100, []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}
	legacyFrame := protocol.EncodeFrame(ws.LegacySYSMessage, []byte("old"))

	type decodeCase struct {
		name      string
		version   string
		mapLegacy bool
		frame     []byte
		max       int64
		wantType  ws.ClientMessageType
		wantErr   error
		protoErr  bool
	}
	cases := []decodeCase{
		{"v1-ok", "v1", false, v1Frame, 0, 100, nil, false},
		{"v1-legacy", "v1", true, legacyFrame, 0, ws.SYS_MESSAGE, nil, false},
		{"v1-decode-error", "v1", false, []byte{0, 0, 0, 0}, 0, 0, ws.ErrInvalidMessage, false},
		{"v1-too-large", "v1", false, v1Frame, 4, 0, ws.ErrMessageTooLarge, false},
		{"v2-ok", "v2", false, v2Frame, 0, 100, nil, false},
		{"v2-mismatch", "v2", false, v1Frame, 0, 0, ws.ErrInvalidMessage, true},
		{"v2-decode-error", "v2", false, []byte{'W', 'S', 2, 0, 0, 0, 0, 0}, 0, 0, ws.ErrInvalidMessage, true},
		{"auto-malformed-first", "auto", false, []byte{'W', 'S', 2}, 0, 0, ws.ErrInvalidMessage, true},
		{"auto-ok-v2", "auto", false, v2Frame, 0, 100, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newConnectProtocol(tc.version, tc.mapLegacy)
			typ, payload, protoErr, derr := p.decodeInbound(tc.frame, tc.max)
			if protoErr != tc.protoErr {
				t.Fatalf("protoErr=%v want %v err=%v", protoErr, tc.protoErr, derr)
			}
			if tc.wantErr != nil {
				if !errors.Is(derr, tc.wantErr) {
					t.Fatalf("err=%v want %v", derr, tc.wantErr)
				}
				return
			}
			if derr != nil || typ != tc.wantType || len(payload) == 0 {
				t.Fatalf("decode=(%d,%q,%v) want type=%d", typ, payload, derr, tc.wantType)
			}
		})
	}

	// 共享锁定状态指针身份与独立状态机输出一致。
	shared := connectProtocolForConfig("v1", false)
	if shared.state.Load() != connectV1ProtocolState {
		t.Fatal("v1 should reuse shared locked state")
	}
	fresh := newConnectProtocol("v1", false)
	for _, f := range [][]byte{v1Frame, legacyFrame, []byte{'W', 'S', 2}} {
		st1, p1, pe1, e1 := shared.decodeInbound(f, 0)
		st2, p2, pe2, e2 := fresh.decodeInbound(f, 0)
		if st1 != st2 || !bytes.Equal(p1, p2) || pe1 != pe2 || (e1 == nil) != (e2 == nil) {
			t.Fatalf("shared/fresh mismatch input=%x", f)
		}
	}
	if connectProtocolVersionMismatch(protocol.CodecVersionV1, protocol.CodecVersionV2) == nil {
		t.Fatal("connectProtocolVersionMismatch should return error")
	}

	// 畸形帧策略/阈值/分类与共享实现一致。
	for _, tc := range []struct {
		policy string
		count  int64
		want   bool
	}{
		{"strict", 1, false},
		{"", 1, false},
		{"other", 1, false},
		{"lenient", 1 << 20, true},
		{"default", 15, true},
		{"default", 16, false},
		{"default", 17, false},
	} {
		if got := protocol.DecideMalformedFrame(tc.policy, tc.count); got != tc.want {
			t.Fatalf("policy=%q count=%d got=%v want %v", tc.policy, tc.count, got, tc.want)
		}
		if got := protocol.DecodeErrorClass(ws.ErrMessageTooLarge, protocol.Options{}); got != protocol.ErrorClassTooLarge {
			t.Fatalf("classification=%v", got)
		}
	}

	// auto 并发收发（encode/decode/JSON/heartbeat）稳定且首次出站锁 v2。
	p := newConnectProtocol("auto", false)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 64; j++ {
				if _, err := p.encodeFrame(ws.ClientMessageType(100), []byte("payload")); err != nil {
					errCh <- err
					return
				}
				if _, err := p.encodeJSONFrame(ws.ClientMessageType(100), map[string]string{"k": "v"}); err != nil {
					errCh <- err
					return
				}
				if hb := p.heartbeatFrame(); len(hb) == 0 {
					errCh <- errors.New("empty heartbeat")
					return
				}
				if typ, _, _, err := p.decodeInbound(v2Frame, 0); err != nil || typ != 100 {
					if err == nil {
						err = errors.New("unexpected type")
					}
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if p.state.Load().version != protocol.CodecVersionV2 || !p.state.Load().locked {
		t.Fatal("auto concurrent send/recv should lock v2")
	}
}

func TestProtocolConnectConfigValidationParity(t *testing.T) {
	maxAllowed := int64(protocol.MaxFrameSize)
	if err := validateProtocolConfig(nil); err != nil {
		t.Fatalf("nil protocol config: %v", err)
	}
	// connect 契约：非正 max_message_size 视为默认 4MB；1..3 非法。
	for _, size := range []int64{-1, 0, maxAllowed} {
		if err := validateProtocolConfig(&ClientConfig{ProtocolVersion: "auto", MaxMessageSize: size}); err != nil {
			t.Fatalf("size %d should validate: %v", size, err)
		}
	}
	for _, size := range []int64{1, 2, 3} {
		err := validateProtocolConfig(&ClientConfig{ProtocolVersion: "v1", MaxMessageSize: size})
		if err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("size %d err=%v", size, err)
		}
		var werr *ws.Error
		if !errors.As(err, &werr) || werr.Code != ws.ConfigErrorCodeMaxMessageSize {
			t.Fatalf("size %d err=%+v", size, werr)
		}
	}
	valid := []*ClientConfig{
		{ProtocolVersion: "v1", MaxMessageSize: 4},
		{ProtocolVersion: "auto", MaxMessageSize: 8},
		{ProtocolVersion: "v2", MaxMessageSize: maxAllowed},
	}
	for _, cfg := range valid {
		if err := validateProtocolConfig(cfg); err != nil {
			t.Fatalf("cfg %+v should validate: %v", cfg, err)
		}
	}
	invalid := []*ClientConfig{
		{ProtocolVersion: "auto", MaxMessageSize: 4},
		{ProtocolVersion: "v2", MaxMessageSize: 7},
		{ProtocolVersion: "v3", MaxMessageSize: 8},
		{ProtocolVersion: "auto", MaxMessageSize: maxAllowed + 1},
	}
	for _, cfg := range invalid {
		err := validateProtocolConfig(cfg)
		if err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("cfg %+v err=%v", cfg, err)
		}
		var werr *ws.Error
		if !errors.As(err, &werr) {
			t.Fatalf("cfg %+v err not *ws.Error: %v", cfg, err)
		}
		wantCode := int32(ws.ConfigErrorCodeMaxMessageSize)
		if cfg.ProtocolVersion == "v3" {
			wantCode = ws.ConfigErrorCodeProtocolVersion
		}
		if werr.Code != wantCode {
			t.Fatalf("cfg %+v code=%d want %d", cfg, werr.Code, wantCode)
		}
	}
}

func TestConnectInboundErrorClassificationAndMalformedThreshold(t *testing.T) {
	newBinaryClient := func(t *testing.T, version, policy string, limit int64) (*ClientConnect, *connectCovErrRecorder) {
		t.Helper()
		c := connectCovManualClient()
		setConnectClientProtocol(c, version, false)
		c.malformedFramePolicy = policy
		c.readLimit = limit
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		return c, rec
	}
	// 显式 v1 解码错误：protocolErr=false，立即关闭且按共享分类上报 MESSAGE_TOO_LARGE
	// （即使 lenient 也不继续，且不计入畸形帧阈值）。
	t.Run("explicit-v1-decode-error-closes", func(t *testing.T) {
		c, rec := newBinaryClient(t, "v1", "lenient", 8)
		frame := connectCovRawFrame(connectBinaryType, []byte("12345")) // 9 > 8
		if c.handleMessage(websocket.BinaryMessage, frame) {
			t.Fatal("explicit v1 oversized frame must close immediately")
		}
		if rec.lastType() != ws.MESSAGE_TOO_LARGE || !errors.Is(lastError(rec), ws.ErrMessageTooLarge) {
			t.Fatalf("explicit v1 too large event=%v err=%v", rec.lastType(), lastError(rec))
		}
		if c.GetStatus() != ws.CLOSED {
			t.Fatalf("explicit v1 too large status=%v", c.GetStatus())
		}
		if c.malformedFrames.Load() != 0 {
			t.Fatalf("explicit v1 decode error counted as malformed: %d", c.malformedFrames.Load())
		}

		c2, rec2 := newBinaryClient(t, "v1", "default", 0)
		if c2.handleMessage(websocket.BinaryMessage, []byte{0, 0, 0, 0}) {
			t.Fatal("explicit v1 malformed decode must close immediately")
		}
		if rec2.lastType() != ws.DATA_SCHEMA_ERROR || !errors.Is(lastError(rec2), ws.ErrInvalidMessage) {
			t.Fatalf("explicit v1 decode event=%v err=%v", rec2.lastType(), lastError(rec2))
		}
		if c2.GetStatus() != ws.CLOSED {
			t.Fatalf("explicit v1 decode status=%v", c2.GetStatus())
		}
	})

	// auto/v2 协议级畸形帧：分类映射 MESSAGE_TOO_LARGE / DATA_SCHEMA_ERROR，
	// default 策略前 15 次继续、第 16 次达到共享阈值关闭；lenient 永不因阈值关闭。
	t.Run("protocol-error-default-threshold-16", func(t *testing.T) {
		c, rec := newBinaryClient(t, "v2", "default", 8)
		oversize := connectV2Frame(t, connectBinaryType, []byte("12345")) // 13 > 8
		for i := 1; i <= protocol.DefaultMaxMalformedFrames-1; i++ {
			if !c.handleMessage(websocket.BinaryMessage, oversize) {
				t.Fatalf("default policy closed early at frame %d", i)
			}
			if rec.lastType() != ws.MESSAGE_TOO_LARGE {
				t.Fatalf("frame %d event=%v want MESSAGE_TOO_LARGE", i, rec.lastType())
			}
		}
		if c.GetStatus() != ws.CONNECTED || c.malformedFrames.Load() != protocol.DefaultMaxMalformedFrames-1 {
			t.Fatalf("before threshold status=%v count=%d", c.GetStatus(), c.malformedFrames.Load())
		}
		if c.handleMessage(websocket.BinaryMessage, oversize) {
			t.Fatal("default policy must close at shared threshold 16")
		}
		if c.GetStatus() != ws.CLOSED || c.malformedFrames.Load() != protocol.DefaultMaxMalformedFrames {
			t.Fatalf("at threshold status=%v count=%d", c.GetStatus(), c.malformedFrames.Load())
		}
	})
	t.Run("protocol-error-lenient-continues", func(t *testing.T) {
		c, rec := newBinaryClient(t, "v2", "lenient", 8)
		oversize := connectV2Frame(t, connectBinaryType, []byte("12345"))
		bad := []byte{'W', 'S', 2, 0, 0, 0, 0, 0}
		for i := 0; i < protocol.DefaultMaxMalformedFrames+4; i++ {
			if !c.handleMessage(websocket.BinaryMessage, oversize) {
				t.Fatalf("lenient closed at oversize frame %d", i)
			}
			if !c.handleMessage(websocket.BinaryMessage, bad) {
				t.Fatalf("lenient closed at malformed frame %d", i)
			}
		}
		if rec.lastType() != ws.DATA_SCHEMA_ERROR {
			t.Fatalf("lenient last event=%v want DATA_SCHEMA_ERROR", rec.lastType())
		}
		if c.GetStatus() != ws.CONNECTED {
			t.Fatalf("lenient status=%v", c.GetStatus())
		}
	})
	t.Run("protocol-error-strict-and-empty-close", func(t *testing.T) {
		for _, policy := range []string{"", "strict", "unknown"} {
			c, rec := newBinaryClient(t, "auto", policy, 12)
			if !c.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("v2"))) {
				t.Fatal("auto locked v2 first frame failed")
			}
			if c.handleMessage(websocket.BinaryMessage, connectV2Frame(t, connectBinaryType, []byte("12345"))) {
				t.Fatalf("policy %q must close on protocol error", policy)
			}
			if rec.lastType() != ws.MESSAGE_TOO_LARGE || c.GetStatus() != ws.CLOSED {
				t.Fatalf("policy %q event=%v status=%v", policy, rec.lastType(), c.GetStatus())
			}
		}
	})

	// auto 首帧非法不锁定；后续合法 v1/v2 首帧才锁定且并发稳定。
	t.Run("auto-invalid-first-then-lock", func(t *testing.T) {
		c, rec := newBinaryClient(t, "auto", "lenient", 0)
		c.OnBinaryMessage = func(uint32, *ClientConnect, *[]byte) error { return nil }
		if !c.handleMessage(websocket.BinaryMessage, []byte{'W', 'S', 2}) {
			t.Fatal("lenient auto malformed first frame should continue")
		}
		if c.protocolState().state.Load().locked {
			t.Fatal("invalid first frame must not lock protocol")
		}
		if rec.lastType() != ws.DATA_SCHEMA_ERROR {
			t.Fatalf("malformed first event=%v", rec.lastType())
		}
		if !c.handleMessage(websocket.BinaryMessage, protocol.EncodeFrame(connectBinaryType, []byte("v1"))) {
			t.Fatal("auto v1 frame failed")
		}
		if st := c.protocolState().state.Load(); !st.locked || st.version != protocol.CodecVersionV1 {
			t.Fatalf("auto state=%+v want locked v1", st)
		}
	})
}

func (r *connectCovErrRecorder) lastType() ws.EventError {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.errs) == 0 {
		return ws.NULL
	}
	return r.errs[len(r.errs)-1]
}

func TestProtocolConnectConfigEntryPointsConsistent(t *testing.T) {
	maxAllowed := int64(protocol.MaxFrameSize)
	valid := []struct {
		cfg         ClientConfig
		wantReadLim int64
	}{
		{ClientConfig{ProtocolVersion: "v1", MaxMessageSize: 4}, 4},
		{ClientConfig{ProtocolVersion: "auto", MaxMessageSize: 0}, defaultMaxMessageSize},
		{ClientConfig{ProtocolVersion: "auto", MaxMessageSize: -1}, defaultMaxMessageSize},
		{ClientConfig{ProtocolVersion: "v2", MaxMessageSize: maxAllowed}, maxAllowed},
	}
	for _, tc := range valid {
		cfg := tc.cfg
		if err := validateProtocolConfig(&cfg); err != nil {
			t.Fatalf("validateProtocolConfig %+v: %v", cfg, err)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate %+v: %v", cfg, err)
		}
		prep, err := prepareClientSessionConfig(&cfg)
		if err != nil || prep.readLimit != tc.wantReadLim {
			t.Fatalf("prepare session %+v readLimit=%d err=%v", cfg, prep.readLimit, err)
		}
		rcCfg := ReconnectConfig{Client: cfg}
		rcCfg.Client.ConnectUrl = "ws://127.0.0.1:1"
		rc, err := NewReconnectClient(context.Background(), rcCfg)
		if err != nil {
			t.Fatalf("NewReconnectClient %+v: %v", cfg, err)
		}
		_ = rc.Close()
	}

	invalid := []struct {
		cfg      ClientConfig
		wantCode int32
	}{
		{ClientConfig{ProtocolVersion: "v1", MaxMessageSize: 3}, ws.ConfigErrorCodeMaxMessageSize},
		{ClientConfig{ProtocolVersion: "auto", MaxMessageSize: 4}, ws.ConfigErrorCodeMaxMessageSize},
		{ClientConfig{ProtocolVersion: "v2", MaxMessageSize: 7}, ws.ConfigErrorCodeMaxMessageSize},
		{ClientConfig{ProtocolVersion: "auto", MaxMessageSize: maxAllowed + 1}, ws.ConfigErrorCodeMaxMessageSize},
		{ClientConfig{ProtocolVersion: "v3", MaxMessageSize: 8}, ws.ConfigErrorCodeProtocolVersion},
	}
	for _, tc := range invalid {
		cfg := tc.cfg
		check := func(name string, err error) {
			t.Helper()
			if err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
				t.Fatalf("%s %+v err=%v", name, cfg, err)
			}
			var werr *ws.Error
			if !errors.As(err, &werr) || werr.Code != tc.wantCode {
				t.Fatalf("%s %+v err=%+v want code=%d", name, cfg, werr, tc.wantCode)
			}
		}
		check("validateProtocolConfig", validateProtocolConfig(&cfg))
		check("Validate", cfg.Validate())
		_, err := prepareClientSessionConfig(&cfg)
		check("prepareClientSessionConfig", err)
		rcCfg := ReconnectConfig{Client: cfg}
		rcCfg.Client.ConnectUrl = "ws://127.0.0.1:1"
		_, err = NewReconnectClient(context.Background(), rcCfg)
		check("NewReconnectClient", err)
		_, err = NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:      "ws://127.0.0.1:1",
			ProtocolVersion: cfg.ProtocolVersion,
			MaxMessageSize:  cfg.MaxMessageSize,
		}, nil)
		check("NewWebSocketClientWithContext", err)
	}
}
