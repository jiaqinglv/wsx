package ws

import (
	"errors"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestF2RootAutoLockDeferredUntilSuccess(t *testing.T) {
	srv := covServer()
	srv.config = &WSConfig{ProtocolVersion: "auto", MaxMessageSize: 1024, MalformedFramePolicy: "lenient"}
	c := covNewClient(860, nil, srv)
	c.SetAuth(true)
	var gotErr EventError
	c.OnError = func(et EventError, _ error) { gotErr = et }
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { return nil })
	if !c.handleMessageWithScope(websocket.BinaryMessage, []byte{'W', 'S', 2}, nil, nil) {
		t.Fatal("lenient malformed first frame should continue")
	}
	if gotErr != DATA_SCHEMA_ERROR {
		t.Fatalf("malformed first frame event=%v", gotErr)
	}
	if st := c.protocolState().state.Load(); st.locked {
		t.Fatalf("malformed first frame must not lock version: %+v", st)
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, protocol.EncodeFrame(100, []byte("v1")), nil, nil) {
		t.Fatal("valid v1 frame should be handled")
	}
	if st := c.protocolState().state.Load(); !st.locked || st.version != protocol.CodecVersionV1 {
		t.Fatalf("auto should lock v1 after valid first frame: %+v", st)
	}
}

func TestF2RootAutoDecodeAndOutboundValidationNoPollution(t *testing.T) {
	p := newConnProtocol("auto", false)
	if _, _, protoErr, err := p.decodeInbound([]byte{'W', 'S', 2}, 0); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("malformed decode protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := p.decodeInbound([]byte{1, 2}, 0); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short decode protoErr=%v err=%v", protoErr, err)
	}
	if p.state.Load().locked {
		t.Fatal("failed auto decode must not lock")
	}
	if _, _, _, err := p.decodeInbound(protocol.EncodeFrame(100, []byte("v1")), 0); err != nil {
		t.Fatalf("v1 decode after failures: %v", err)
	}
	if p.state.Load().version != protocol.CodecVersionV1 {
		t.Fatal("auto should lock v1 after successful decode")
	}

	v1Frame := protocol.EncodeFrame(100, []byte("v1"))
	q := newConnProtocol("auto", false)
	if err := q.validateOutboundFrame([]byte{'W', 'S', 2}); !errors.Is(err, ErrInvalidMessage) || q.state.Load().locked {
		t.Fatalf("malformed outbound err=%v locked=%v", err, q.state.Load().locked)
	}
	if err := q.validateOutboundFrame(v1Frame); !errors.Is(err, ErrInvalidMessage) || q.state.Load().locked {
		t.Fatalf("v1 outbound under auto err=%v locked=%v", err, q.state.Load().locked)
	}
	v2Frame, err := (protocol.CodecV2{}).EncodeFrame(100, []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.validateOutboundFrame(v2Frame); err != nil || !q.state.Load().locked || q.state.Load().version != protocol.CodecVersionV2 {
		t.Fatalf("v2 outbound err=%v state=%+v", err, q.state.Load())
	}
}
