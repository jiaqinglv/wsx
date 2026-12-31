package ws

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestPF09EncodeJSONFrameHeaderReserve(t *testing.T) {
	data := map[string]any{"event_name": "evt", "message_id": "m-1", "data": "payload"}
	encoded, err := protocol.AppendJSON(nil, data)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		setup func() *connProtocol
		codec protocol.Codec
		typ   ClientMessageType
	}{
		{
			name:  "explicit-v1",
			setup: func() *connProtocol { return newConnProtocol("v1", false) },
			codec: protocol.CodecV1{},
			typ:   SYS_MESSAGE,
		},
		{
			name:  "explicit-v2",
			setup: func() *connProtocol { return newConnProtocol("v2", false) },
			codec: protocol.CodecV2{},
			typ:   SYS_MESSAGE,
		},
		{
			name:  "auto-unlocked-defaults-v2",
			setup: func() *connProtocol { return newConnProtocol("auto", false) },
			codec: protocol.CodecV2{},
			typ:   SYS_MESSAGE,
		},
		{
			name: "auto-locked-v1",
			setup: func() *connProtocol {
				p := newConnProtocol("auto", false)
				p.state.Store(&connProtocolState{codec: protocol.CodecV1{}, version: protocol.CodecVersionV1, locked: true})
				return p
			},
			codec: protocol.CodecV1{},
			typ:   SYS_MESSAGE,
		},
		{
			name: "auto-locked-v2",
			setup: func() *connProtocol {
				p := newConnProtocol("auto", false)
				p.state.Store(&connProtocolState{codec: protocol.CodecV2{}, version: protocol.CodecVersionV2, locked: true})
				return p
			},
			codec: protocol.CodecV2{},
			typ:   SYS_MESSAGE,
		},
		{
			name:  "legacy-type7-mapped-v1",
			setup: func() *connProtocol { return newConnProtocol("v1", true) },
			codec: protocol.CodecV1{},
			typ:   LegacySYSMessage,
		},
	}
	for _, tc := range cases {
		p := tc.setup()
		got, err := p.encodeJSONFrame(tc.typ, data)
		if err != nil {
			t.Fatalf("%s: encodeJSONFrame err=%v", tc.name, err)
		}
		want, err := tc.codec.EncodeFrame(tc.typ, encoded)
		if err != nil {
			t.Fatalf("%s: EncodeFrame err=%v", tc.name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: frame mismatch got=%x want=%x", tc.name, got, want)
		}
		if st := p.state.Load(); !st.locked || st.version != tc.codec.Version() {
			t.Fatalf("%s: state=%+v", tc.name, st)
		}
	}

	// JSON 编码失败不得提前锁定 auto 状态。
	p := newConnProtocol("auto", false)
	if _, err := p.encodeJSONFrame(SYS_MESSAGE, make(chan int)); err == nil {
		t.Fatal("expected JSON encode error")
	}
	if st := p.state.Load(); st.locked {
		t.Fatalf("failed encode must not lock auto state: %+v", st)
	}
}

func TestPF09ConnProtocolEncodeFrameAndDecodeEdges(t *testing.T) {
	payload := []byte("hello")
	for _, version := range []string{"v1", "v2"} {
		p := newConnProtocol(version, false)
		got, err := p.encodeFrame(SYS_MESSAGE, payload)
		if err != nil {
			t.Fatalf("%s encodeFrame err=%v", version, err)
		}
		want, err := p.state.Load().codec.EncodeFrame(SYS_MESSAGE, payload)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s encodeFrame mismatch got=%x want=%x", version, got, want)
		}
	}

	// auto 已锁 v2 后，最大帧限制触发解码错误但帧头仍被 DetectCodec 识别为 v2：
	// 应返回原始解码错误而不是版本不匹配。
	p := newConnProtocol("auto", false)
	v2Frame, err := (protocol.CodecV2{}).EncodeFrame(SYS_MESSAGE, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, protoErr, derr := p.decodeInbound(v2Frame, 0); protoErr || derr != nil {
		t.Fatalf("auto initial v2 decode protoErr=%v err=%v", protoErr, derr)
	}
	if _, _, protoErr, derr := p.decodeInbound(v2Frame, 1); !protoErr || !errors.Is(derr, ErrMessageTooLarge) {
		t.Fatalf("auto locked v2 limit err protoErr=%v err=%v", protoErr, derr)
	}

	// auto 已锁 v2 后的畸形短帧：解码失败后回退 DetectCodec 应返回 Detect 错误。
	if _, _, protoErr, derr := p.decodeInbound([]byte{'W', 'S', 2}, 0); !protoErr || !errors.Is(derr, ErrInvalidMessage) {
		t.Fatalf("auto locked v2 short frame protoErr=%v err=%v", protoErr, derr)
	}

	// auto 已锁 v2 后收到 v1 帧：应返回版本混用错误。
	v1Frame := protocol.EncodeFrame(SYS_MESSAGE, payload)
	if _, _, protoErr, derr := p.decodeInbound(v1Frame, 0); !protoErr || !errors.Is(derr, ErrInvalidMessage) {
		t.Fatalf("auto locked v2 v1 frame protoErr=%v err=%v", protoErr, derr)
	}
}
