package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestMessageFunctions(t *testing.T) {
	// NewClientMessage errors and success.
	if _, err := NewClientMessage(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("nil message err=%v", err)
	}
	short := []byte{1, 2, 3}
	if _, err := NewClientMessage(&short); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short message err=%v", err)
	}
	zero := make([]byte, 4)
	if _, err := NewClientMessage(&zero); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("zero type err=%v", err)
	}
	frame := make([]byte, 7)
	binary.BigEndian.PutUint32(frame[:4], uint32(AUTH))
	copy(frame[4:], "abc")
	msg, err := NewClientMessage(&frame)
	if err != nil || msg.Type != AUTH || !bytes.Equal(*msg.Data, []byte("abc")) || !bytes.Equal(*msg.Message, frame) {
		t.Fatalf("NewClientMessage=%+v err=%v", msg, err)
	}
	// WithLimit boundaries.
	if _, err := NewClientMessageWithLimit(&frame, -1); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("negative max err=%v", err)
	}
	if _, err := NewClientMessageWithLimit(&frame, 3); !errors.Is(err, ErrInvalidMessage) || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("max<4 err=%v", err)
	}
	if _, err := NewClientMessageWithLimit(&frame, 6); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("too large err=%v", err)
	}
	if _, err := NewClientMessageWithLimit(&frame, int64(len(frame))); err != nil {
		t.Fatalf("exact max err=%v", err)
	}
	emptyFrame := make([]byte, 4)
	binary.BigEndian.PutUint32(emptyFrame[:4], uint32(HEARTBEAT))
	emptyMsg, err := NewClientMessage(&emptyFrame)
	if err != nil || emptyMsg.Data == nil || len(*emptyMsg.Data) != 0 {
		t.Fatalf("empty payload msg=%+v err=%v", emptyMsg, err)
	}

	// NewSendMessage branches.
	if _, err := NewSendMessage(0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 err=%v", err)
	}
	if _, err := NewSendMessage(SYS_MESSAGE, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("normal nil payload err=%v", err)
	}
	if _, err := NewSendMessage(SYS_MESSAGE, &[]byte{}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("normal empty payload err=%v", err)
	}
	if cm, err := NewSendMessage(HEARTBEAT, nil); err != nil || cm.Data == nil || len(*cm.Data) != 0 || cm.Message == nil {
		t.Fatalf("control nil payload cm=%+v err=%v", cm, err)
	}
	payload := []byte("hello")
	cm, err := NewSendMessage(SYS_MESSAGE, &payload)
	if err != nil || cm.Type != SYS_MESSAGE || !bytes.Equal(*cm.Data, payload) {
		t.Fatalf("send message cm=%+v err=%v", cm, err)
	}
	if _, err := NewSendMessageWithObject(0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("object type 0 err=%v", err)
	}
	if _, err := NewSendMessageWithObject(SYS_MESSAGE, func() {}); err == nil {
		t.Fatal("object marshal error expected")
	}
	if objMsg, err := NewSendMessageWithObject(SYS_MESSAGE, map[string]int{"a": 1}); err != nil || len(*objMsg.Data) == 0 {
		t.Fatalf("object message err=%v", err)
	}

	// Auth message branches.
	if _, err := ParseClientAuthMessage([]byte("{")); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("parse auth err=%v", err)
	}
	auth := ClientAuthMessage{ClientType: PHONE, ID: 42, Timestamp: 1700000000, Token: "t"}
	data, err := json.Marshal(auth)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseClientAuthMessage(data)
	if err != nil || *parsed != auth {
		t.Fatalf("parsed=%+v err=%v", parsed, err)
	}
	if _, err := NewClientAuthMessage([]byte("{")); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("new auth err=%v", err)
	}
	authFrame, err := NewClientAuthMessage(data)
	if err != nil || authFrame.Type != AUTH || !bytes.Equal(*authFrame.Data, data) {
		t.Fatalf("auth frame=%+v err=%v", authFrame, err)
	}

	// Known message types.
	for _, typ := range []ClientMessageType{AUTH, HEARTBEAT, PING, PONG, RES_CONNECT, SYS_MESSAGE} {
		if !IsKnownMessageType(typ) {
			t.Fatalf("IsKnownMessageType(%d)=false", typ)
		}
	}
	for _, typ := range []ClientMessageType{0, SYS_MESSAGE + 1} {
		if IsKnownMessageType(typ) {
			t.Fatalf("IsKnownMessageType(%d)=true", typ)
		}
	}
}

func TestEventParsingAndValidation(t *testing.T) {
	if _, err := ParseEventMessage(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("empty event err=%v", err)
	}
	if _, err := ParseEventMessage([]byte("{")); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("bad json err=%v", err)
	}
	if _, err := ParseEventMessage([]byte(`{"event_name":"x"} trailing`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("trailing err=%v", err)
	}
	if _, err := ParseEventMessage([]byte(`{"event_name":"x"} {}`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("trailing json err=%v", err)
	}
	if _, err := ParseEventMessage([]byte(`{"event_name":"x","unknown":1}`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("unknown field err=%v", err)
	}
	if _, err := ParseEventMessage([]byte(`{"event_name":""}`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("empty name err=%v", err)
	}
	valid, err := ParseEventMessage([]byte(`{"event_name":"news","message_id":"m1","data":"aGVsbG8="}`))
	if err != nil || valid.EventName != "news" || string(valid.Data) != "hello" {
		t.Fatalf("valid event=%+v err=%v", valid, err)
	}

	if err := ValidateEventName(""); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("empty name err=%v", err)
	}
	if err := ValidateEventName("   "); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("blank name err=%v", err)
	}
	if err := ValidateEventName(strings.Repeat("a", MaxEventNameLength+1)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("long name err=%v", err)
	}
	if err := ValidateEventName(string([]byte{0xff, 0xfe})); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("bad utf8 err=%v", err)
	}
	if err := ValidateEventName("a\x1fb"); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("control char err=%v", err)
	}
	if err := ValidateEventName("ok"); err != nil {
		t.Fatalf("valid name err=%v", err)
	}

	if !EventNameAllowed(nil, "x") || !EventNameAllowed([]string{" x "}, "x") || EventNameAllowed([]string{"y"}, "x") {
		t.Fatal("EventNameAllowed whitelist mismatch")
	}
}

func TestEncodeFrameV1Golden(t *testing.T) {
	cases := []struct {
		name string
		typ  ClientMessageType
		data []byte
		want []byte
	}{
		{"auth", AUTH, []byte("abc"), []byte{0, 0, 0, 1, 'a', 'b', 'c'}},
		{"heartbeat_nil", HEARTBEAT, nil, []byte{0, 0, 0, 2}},
		{"sys", SYS_MESSAGE, []byte("hi"), []byte{0, 0, 0, 6, 'h', 'i'}},
		{"custom_big_endian", ClientMessageType(0x01020304), nil, []byte{1, 2, 3, 4}},
	}
	for _, tc := range cases {
		got := EncodeFrame(tc.typ, tc.data)
		if len(got) != len(tc.want) {
			t.Fatalf("%s len = %d, want %d", tc.name, len(got), len(tc.want))
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Fatalf("%s byte[%d] = %d, want %d", tc.name, i, got[i], tc.want[i])
			}
		}
	}
	// 输入与输出互不共享底层数组。
	payload := []byte("abc")
	frame := EncodeFrame(AUTH, payload)
	payload[0] = 'z'
	if string(frame[4:]) != "abc" {
		t.Fatal("mutating payload affected frame")
	}
	frame[4] = 'q'
	if string(payload) != "zbc" {
		t.Fatal("mutating frame affected payload")
	}
	// 与 NewSendMessage 生成字节一致，并能被解析回原 payload 且 Data 指向帧内切片。
	orig := []byte("hello")
	msg, err := NewSendMessage(SYS_MESSAGE, &orig)
	if err != nil {
		t.Fatal(err)
	}
	encoded := EncodeFrame(SYS_MESSAGE, orig)
	if string(*msg.Message) != string(encoded) {
		t.Fatal("EncodeFrame and NewSendMessage mismatch")
	}
	decoded, err := NewClientMessageWithLimit(&encoded, 0)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Type != SYS_MESSAGE || string(*decoded.Data) != "hello" ||
		&(*decoded.Data)[0] != &encoded[FrameHeaderSize] {
		t.Fatal("decoded frame mismatch or Data not aliased")
	}
}
