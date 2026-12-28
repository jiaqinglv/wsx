package test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"

	ws "github.com/jiaqinglv/wsx"
)

func TestNewSendMessageFrame(t *testing.T) {
	payload := []byte("hello")
	msg, err := ws.NewSendMessage(ws.SYS_MESSAGE, &payload)
	if err != nil {
		t.Fatalf("NewSendMessage() error = %v", err)
	}
	if msg.Type != ws.SYS_MESSAGE {
		t.Fatalf("Type = %v, want %v", msg.Type, ws.SYS_MESSAGE)
	}
	if msg.Data == nil || !bytes.Equal(*msg.Data, payload) {
		t.Fatalf("Data = %v, want %v", msg.Data, payload)
	}
	if msg.Message == nil || len(*msg.Message) != len(payload)+4 {
		t.Fatalf("Message length = %d, want %d", len(*msg.Message), len(payload)+4)
	}
	if got := binary.BigEndian.Uint32((*msg.Message)[:4]); got != uint32(ws.SYS_MESSAGE) {
		t.Fatalf("header type = %d, want %d", got, ws.SYS_MESSAGE)
	}
	if got := (*msg.Message)[4:]; !bytes.Equal(got, payload) {
		t.Fatalf("frame payload = %v, want %v", got, payload)
	}

	if _, err := ws.NewSendMessage(ws.SYS_MESSAGE, nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewSendMessage(nil) error = %v, want ErrInvalidMessage", err)
	}
	empty := []byte{}
	if _, err := ws.NewSendMessage(ws.SYS_MESSAGE, &empty); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewSendMessage(empty) error = %v, want ErrInvalidMessage", err)
	}
}

func TestNewSendMessageWithObject(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
		Age  int    `json:"age"`
	}
	obj := payload{Name: "test", Age: 7}
	msg, err := ws.NewSendMessageWithObject(ws.SYS_MESSAGE, obj)
	if err != nil {
		t.Fatalf("NewSendMessageWithObject() error = %v", err)
	}
	if msg.Type != ws.SYS_MESSAGE {
		t.Fatalf("Type = %v, want %v", msg.Type, ws.SYS_MESSAGE)
	}
	if msg.Data == nil {
		t.Fatal("Data = nil, want JSON payload")
	}
	var decoded payload
	if err := json.Unmarshal(*msg.Data, &decoded); err != nil {
		t.Fatalf("Data is not valid JSON: %v", err)
	}
	if decoded != obj {
		t.Fatalf("decoded = %+v, want %+v", decoded, obj)
	}
	if _, err := ws.NewSendMessageWithObject(ws.SYS_MESSAGE, func() {}); err == nil {
		t.Fatal("NewSendMessageWithObject(unmarshalable) error = nil")
	}
}

func TestNewClientMessageDecode(t *testing.T) {
	payload := []byte(`{"id":42}`)
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(ws.AUTH))
	copy(frame[4:], payload)

	msg, err := ws.NewClientMessage(&frame)
	if err != nil {
		t.Fatalf("NewClientMessage() error = %v", err)
	}
	if msg.Type != ws.AUTH {
		t.Fatalf("Type = %v, want %v", msg.Type, ws.AUTH)
	}
	if msg.Data == nil || !bytes.Equal(*msg.Data, payload) {
		t.Fatalf("Data = %v, want %v", msg.Data, payload)
	}
	if msg.Message == nil || !bytes.Equal(*msg.Message, frame) {
		t.Fatalf("Message = %v, want %v", msg.Message, frame)
	}

	emptyFrame := make([]byte, 4)
	binary.BigEndian.PutUint32(emptyFrame, uint32(ws.HEARTBEAT))
	emptyMsg, err := ws.NewClientMessage(&emptyFrame)
	if err != nil {
		t.Fatalf("NewClientMessage(empty payload) error = %v", err)
	}
	if emptyMsg.Type != ws.HEARTBEAT || emptyMsg.Data == nil || len(*emptyMsg.Data) != 0 {
		t.Fatalf("empty payload message = %+v", emptyMsg)
	}

	if _, err := ws.NewClientMessage(nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewClientMessage(nil) error = %v, want ErrInvalidMessage", err)
	}
	short := []byte{1, 2, 3}
	if _, err := ws.NewClientMessage(&short); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewClientMessage(short) error = %v, want ErrInvalidMessage", err)
	}
	zeroType := make([]byte, 4)
	if _, err := ws.NewClientMessage(&zeroType); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewClientMessage(type 0) error = %v, want ErrInvalidMessage", err)
	}
}

func TestNewClientMessageWithLimit(t *testing.T) {
	payload := []byte("0123456789")
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(ws.PING))
	copy(frame[4:], payload)

	if _, err := ws.NewClientMessageWithLimit(&frame, int64(len(frame)-1)); !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("NewClientMessageWithLimit(too large) error = %v, want ErrMessageTooLarge", err)
	}
	msg, err := ws.NewClientMessageWithLimit(&frame, int64(len(frame)))
	if err != nil {
		t.Fatalf("NewClientMessageWithLimit(exact) error = %v", err)
	}
	if !bytes.Equal(*msg.Data, payload) {
		t.Fatalf("Data = %v, want %v", *msg.Data, payload)
	}
}

func TestSendMessageRoundTrip(t *testing.T) {
	payload := []byte("round-trip")
	sent, err := ws.NewSendMessage(ws.SYS_MESSAGE, &payload)
	if err != nil {
		t.Fatalf("NewSendMessage() error = %v", err)
	}
	parsed, err := ws.NewClientMessage(sent.Message)
	if err != nil {
		t.Fatalf("NewClientMessage() error = %v", err)
	}
	if parsed.Type != sent.Type {
		t.Fatalf("Type = %v, want %v", parsed.Type, sent.Type)
	}
	if !bytes.Equal(*parsed.Data, *sent.Data) {
		t.Fatalf("Data = %v, want %v", *parsed.Data, *sent.Data)
	}
}

func TestClientAuthMessage(t *testing.T) {
	auth := ws.ClientAuthMessage{
		ClientType: ws.PHONE,
		ID:         42,
		Timestamp:  1700000000,
		Token:      "token",
	}
	data, err := json.Marshal(auth)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	parsed, err := ws.ParseClientAuthMessage(data)
	if err != nil {
		t.Fatalf("ParseClientAuthMessage() error = %v", err)
	}
	if *parsed != auth {
		t.Fatalf("parsed = %+v, want %+v", *parsed, auth)
	}
	if _, err := ws.ParseClientAuthMessage([]byte("{")); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("ParseClientAuthMessage(invalid) error = %v, want ErrInvalidMessage", err)
	}

	frame, err := ws.NewClientAuthMessage(data)
	if err != nil {
		t.Fatalf("NewClientAuthMessage() error = %v", err)
	}
	if frame.Type != ws.AUTH {
		t.Fatalf("Type = %v, want %v", frame.Type, ws.AUTH)
	}
	decoded, err := ws.NewClientMessage(frame.Message)
	if err != nil {
		t.Fatalf("NewClientMessage() error = %v", err)
	}
	if !bytes.Equal(*decoded.Data, data) {
		t.Fatalf("payload = %s, want %s", *decoded.Data, data)
	}
	if _, err := ws.NewClientAuthMessage([]byte("{")); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("NewClientAuthMessage(invalid) error = %v, want ErrInvalidMessage", err)
	}
}

func TestIsKnownMessageType(t *testing.T) {
	for _, typ := range []ws.ClientMessageType{
		ws.AUTH,
		ws.HEARTBEAT,
		ws.PING,
		ws.PONG,
		ws.RES_CONNECT,
		ws.SYS_MESSAGE,
	} {
		if !ws.IsKnownMessageType(typ) {
			t.Fatalf("IsKnownMessageType(%d) = false, want true", typ)
		}
	}
	for _, typ := range []ws.ClientMessageType{0, ws.SYS_MESSAGE + 1} {
		if ws.IsKnownMessageType(typ) {
			t.Fatalf("IsKnownMessageType(%d) = true, want false", typ)
		}
	}
}
