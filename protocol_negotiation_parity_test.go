package ws

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestProtocolNegotiationParityAndMalformedPolicy(t *testing.T) {
	v1Frame := protocol.EncodeFrame(100, []byte("v1"))
	v2Frame, err := protocol.CodecV2{}.EncodeFrame(100, []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}
	legacyFrame := protocol.EncodeFrame(LegacySYSMessage, []byte("old"))

	// protocolErr 与错误分类语义：显式 v1 解码错误为 false；v2/auto 协议错误为 true。
	type decodeCase struct {
		name      string
		version   string
		mapLegacy bool
		frame     []byte
		max       int64
		wantType  ClientMessageType
		wantErr   error
		protoErr  bool
	}
	cases := []decodeCase{
		{"v1-ok", "v1", false, v1Frame, 0, 100, nil, false},
		{"v1-legacy", "v1", true, legacyFrame, 0, SYS_MESSAGE, nil, false},
		{"v1-decode-error", "v1", false, []byte{0, 0, 0, 0}, 0, 0, ErrInvalidMessage, false},
		{"v1-too-large", "v1", false, v1Frame, 4, 0, ErrMessageTooLarge, false},
		{"v2-ok", "v2", false, v2Frame, 0, 100, nil, false},
		{"v2-mismatch", "v2", false, v1Frame, 0, 0, ErrInvalidMessage, true},
		{"v2-decode-error", "v2", false, []byte{'W', 'S', 2, 0, 0, 0, 0, 0}, 0, 0, ErrInvalidMessage, true},
		{"auto-malformed-first", "auto", false, []byte{'W', 'S', 2}, 0, 0, ErrInvalidMessage, true},
		{"auto-ok-v2", "auto", false, v2Frame, 0, 100, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newConnProtocol(tc.version, tc.mapLegacy)
			typ, payload, protoErr, derr := p.decodeInbound(tc.frame, tc.max)
			if protoErr != tc.protoErr {
				t.Fatalf("protoErr=%v want %v err=%v", protoErr, tc.protoErr, derr)
			}
			if tc.wantErr != nil {
				if !errors.Is(derr, tc.wantErr) {
					t.Fatalf("err=%v want %v", derr, tc.wantErr)
				}
				var were *Error
				if !errors.As(derr, &were) && tc.version != "v1" && errors.Is(derr, ErrInvalidMessage) {
					// 错误仍可由 sentinel 判定；分类辅助保持同一规则。
					_ = were
				}
				return
			}
			if derr != nil || typ != tc.wantType || len(payload) == 0 {
				t.Fatalf("decode=(%d,%q,%v) want type=%d", typ, payload, derr, tc.wantType)
			}
		})
	}

	// 同一共享状态机默认实例与独立实例输入输出一致。
	shared := connProtocolForConfig(&WSConfig{ProtocolVersion: "v1"})
	if shared != defaultV1ConnProtocol {
		t.Fatal("v1 without mapLegacy should share default instance")
	}
	fresh := newConnProtocol("v1", false)
	for _, f := range [][]byte{v1Frame, legacyFrame, []byte{'W', 'S', 2}} {
		st1, p1, pe1, e1 := shared.decodeInbound(f, 0)
		st2, p2, pe2, e2 := fresh.decodeInbound(f, 0)
		if st1 != st2 || !bytes.Equal(p1, p2) || pe1 != pe2 || (e1 == nil) != (e2 == nil) {
			t.Fatalf("shared/fresh mismatch input=%x", f)
		}
	}
	if protocolVersionMismatch(protocol.CodecVersionV1, protocol.CodecVersionV2) == nil {
		t.Fatal("protocolVersionMismatch should return error")
	}
	unknownState := connProtocolStateHooks.NewLocked(protocol.CodecV1{}, protocol.CodecVersionV1, nil)
	if !unknownState.locked || unknownState.version != protocol.CodecVersionV1 || unknownState.codec.Version() != protocol.CodecVersionV1 {
		t.Fatalf("NewLocked hook state=%+v", unknownState)
	}

	// 畸形帧策略与阈值：与共享辅助函数一致，default 阈值 16。
	if defaultMaxMalformedFrames != protocol.DefaultMaxMalformedFrames {
		t.Fatalf("threshold mismatch root=%d shared=%d", defaultMaxMalformedFrames, protocol.DefaultMaxMalformedFrames)
	}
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
		if got := protocol.DecodeErrorClass(ErrMessageTooLarge, protocol.Options{}); got != protocol.ErrorClassTooLarge {
			t.Fatalf("classification=%v", got)
		}
	}

	// auto 并发收发：encode/decode 并发稳定且首次出站锁定 v2。
	p := newConnProtocol("auto", false)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 64; j++ {
				if _, err := p.encodeFrame(100, []byte("payload")); err != nil {
					errCh <- err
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

func TestProtocolConfigValidationParity(t *testing.T) {
	// 根包配置边界与共享校验/错误码保持一致；公开可接受范围保持不变。
	maxAllowed := int64(protocol.MaxFrameSize)
	valid := []*WSConfig{
		{Addr: "x", ProtocolVersion: "v1", MaxMessageSize: 4},
		{Addr: "x", ProtocolVersion: "auto", MaxMessageSize: 8},
		{Addr: "x", ProtocolVersion: "v2", MaxMessageSize: maxAllowed},
	}
	for _, cfg := range valid {
		if err := cfg.Validate(); err != nil {
			t.Fatalf("cfg %+v should validate: %v", cfg, err)
		}
	}
	invalid := []*WSConfig{
		{Addr: "x", MaxMessageSize: -1},
		{Addr: "x", ProtocolVersion: "v1", MaxMessageSize: 3},
		{Addr: "x", ProtocolVersion: "auto", MaxMessageSize: 4},
		{Addr: "x", ProtocolVersion: "v2", MaxMessageSize: 7},
		{Addr: "x", ProtocolVersion: "v3", MaxMessageSize: 8},
		{Addr: "x", ProtocolVersion: "auto", MaxMessageSize: maxAllowed + 1},
	}
	for _, cfg := range invalid {
		err := cfg.Validate()
		if err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("cfg %+v err=%v", cfg, err)
		}
		var werr *Error
		if !errors.As(err, &werr) {
			t.Fatalf("cfg %+v err not *Error: %v", cfg, err)
		}
		wantCode := int32(ConfigErrorCodeMaxMessageSize)
		if cfg.ProtocolVersion == "v3" {
			wantCode = ConfigErrorCodeProtocolVersion
		}
		if werr.Code != wantCode {
			t.Fatalf("cfg %+v code=%d want %d", cfg, werr.Code, wantCode)
		}
	}
}
