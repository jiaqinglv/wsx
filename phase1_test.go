package ws

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestPhase1MessageRoundTrip(t *testing.T) {
	payload := []byte(`{"hello":"world"}`)
	msg, err := NewSendMessage(covBinaryType, &payload)
	if err != nil {
		t.Fatalf("NewSendMessage: %v", err)
	}
	if msg.Type != covBinaryType || msg.Message == nil || len(*msg.Message) != len(payload)+4 {
		t.Fatalf("unexpected encoded message: %+v", msg)
	}
	if got := ClientMessageType(binary.BigEndian.Uint32((*msg.Message)[:4])); got != covBinaryType {
		t.Fatalf("header type = %d, want %d", got, covBinaryType)
	}

	parsed, err := NewClientMessage(msg.Message)
	if err != nil {
		t.Fatalf("NewClientMessage: %v", err)
	}
	if parsed.Type != covBinaryType {
		t.Fatalf("parsed type = %d, want %d", parsed.Type, covBinaryType)
	}
	if parsed.Data == nil || string(*parsed.Data) != string(payload) {
		t.Fatalf("parsed data = %v, want %q", parsed.Data, payload)
	}
}

func TestPhase1MessageBoundaries(t *testing.T) {
	if _, err := NewClientMessage(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("nil cmd err = %v, want ErrInvalidMessage", err)
	}
	short := []byte{0, 0, 1}
	if _, err := NewClientMessage(&short); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short cmd err = %v, want ErrInvalidMessage", err)
	}
	zeroType := []byte{0, 0, 0, 0, 1, 2}
	if _, err := NewClientMessage(&zeroType); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("zero type err = %v, want ErrInvalidMessage", err)
	}
	empty := []byte{}
	if _, err := NewSendMessage(covBinaryType, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("nil data err = %v, want ErrInvalidMessage", err)
	}
	if _, err := NewSendMessage(covBinaryType, &empty); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("empty data err = %v, want ErrInvalidMessage", err)
	}

	backing := []byte("abcdef")
	msg, err := NewSendMessage(covBinaryType, &backing)
	if err != nil {
		t.Fatalf("NewSendMessage: %v", err)
	}
	if msg.Data == nil || &(*msg.Data)[0] != &backing[0] {
		t.Fatalf("data slice should alias payload")
	}
	parsed, err := NewClientMessageWithLimit(msg.Message, 10)
	if err != nil {
		t.Fatalf("exact limit should pass: %v", err)
	}
	if &(*parsed.Data)[0] != &(*msg.Message)[4] {
		t.Fatalf("payload slice should point into original frame")
	}
	if _, err := NewClientMessageWithLimit(msg.Message, 9); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("over limit err = %v, want ErrMessageTooLarge", err)
	}

	objMsg, err := NewSendMessageWithObject(covBinaryType, map[string]int{"a": 1})
	if err != nil {
		t.Fatalf("NewSendMessageWithObject: %v", err)
	}
	var decoded map[string]int
	if err := json.Unmarshal(*objMsg.Data, &decoded); err != nil {
		t.Fatalf("unmarshal object data: %v", err)
	}
	if decoded["a"] != 1 {
		t.Fatalf("decoded = %v", decoded)
	}
}

func TestPhase1AuthAndKnownTypes(t *testing.T) {
	auth := ClientAuthMessage{ClientType: ClientType(1), ID: 42, Timestamp: 123456, Token: "tok"}
	data, err := json.Marshal(auth)
	if err != nil {
		t.Fatalf("marshal auth: %v", err)
	}

	parsed, err := ParseClientAuthMessage(data)
	if err != nil {
		t.Fatalf("ParseClientAuthMessage: %v", err)
	}
	if parsed != nil && (parsed.ID != 42 || parsed.Token != "tok" || parsed.Timestamp != 123456 || parsed.ClientType != ClientType(1)) {
		t.Fatalf("unexpected parsed auth: %+v", parsed)
	}

	msg, err := NewClientAuthMessage(data)
	if err != nil {
		t.Fatalf("NewClientAuthMessage: %v", err)
	}
	if msg.Type != AUTH {
		t.Fatalf("auth message type = %d, want AUTH", msg.Type)
	}
	if msg.Data == nil || string(*msg.Data) != string(data) {
		t.Fatalf("auth message data mismatch")
	}
	if len(data) > 0 && &(*msg.Data)[0] == &data[0] {
		t.Fatalf("auth data should be a copy")
	}

	if _, err := NewClientAuthMessage([]byte("{bad json")); err == nil {
		t.Fatalf("expected error for malformed auth data")
	}
	if _, err := ParseClientAuthMessage(nil); err == nil {
		t.Fatalf("expected error for nil auth data")
	}

	for _, mt := range []ClientMessageType{AUTH, HEARTBEAT, PING, PONG, SYS_MESSAGE} {
		if !IsKnownMessageType(mt) {
			t.Fatalf("type %d should be known", mt)
		}
	}
	if IsKnownMessageType(0) || IsKnownMessageType(SYS_MESSAGE+1) {
		t.Fatalf("out of range types should not be known")
	}
}

func TestPhase1ConfigDefaultsAndValidation(t *testing.T) {
	var nilCfg *WSConfig
	nilCfg.ApplyDefaults() // must not panic
	if err := nilCfg.Validate(); err == nil {
		t.Fatalf("nil config Validate should fail")
	}

	cfg := &WSConfig{Addr: "127.0.0.1:0", GoRoutineSize: -1}
	cfg.ApplyDefaults()
	if cfg.MaxMessageSize != 4*1024*1024 || cfg.SendQueueSize != 256 ||
		cfg.WriteTimeoutSeconds != 10 || cfg.HeartbeatSleepTime != 1000 ||
		cfg.HeartbeatTimeSeconds != 5 || cfg.AuthTimeoutSeconds != 10 ||
		cfg.IdleTimeout != 60 || cfg.ConnectTimeoutSeconds != 10 ||
		cfg.MaxConnections != 10000 || cfg.MaxQueuedBytes != 64*1024*1024 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.DefaultAcceptAuth {
		t.Fatalf("DefaultAcceptAuth should default to false")
	}
	if cfg.GoRoutineSize != -1 {
		t.Fatalf("GoRoutineSize should be preserved: %d", cfg.GoRoutineSize)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	if err := (&WSConfig{}).Validate(); err == nil {
		t.Fatalf("empty addr should fail validation")
	}
	if err := (&WSConfig{Addr: "x", GoRoutineSize: 0}).Validate(); err != nil {
		t.Fatalf("GoRoutineSize 0 should be allowed: %v", err)
	}
	if err := (&WSConfig{Addr: "x", ServerID: 0}).Validate(); err != nil {
		t.Fatalf("ServerID 0 should be allowed: %v", err)
	}
	if err := (&WSConfig{Addr: "x", ServerID: 1023}).Validate(); err != nil {
		t.Fatalf("ServerID 1023 should be allowed: %v", err)
	}

	negatives := []struct {
		name string
		cfg  WSConfig
	}{
		{"max_message_size", WSConfig{Addr: "x", MaxMessageSize: -1}},
		{"send_queue_size", WSConfig{Addr: "x", SendQueueSize: -1}},
		{"write_timeout_seconds", WSConfig{Addr: "x", WriteTimeoutSeconds: -1}},
		{"idle_timeout", WSConfig{Addr: "x", IdleTimeout: -2}},
		{"heartbeat_sleep_time", WSConfig{Addr: "x", HeartbeatSleepTime: -1}},
		{"heartbeat_time_seconds", WSConfig{Addr: "x", HeartbeatTimeSeconds: -1}},
		{"id_negative", WSConfig{Addr: "x", ServerID: -1}},
		{"id_too_large", WSConfig{Addr: "x", ServerID: 1024}},
		{"go_routine_size_too_small", WSConfig{Addr: "x", GoRoutineSize: -2}},
		{"go_routine_block_size", WSConfig{Addr: "x", GoRoutineBlockSize: -1}},
		{"auth_timeout_seconds", WSConfig{Addr: "x", AuthTimeoutSeconds: -1}},
		{"max_connections", WSConfig{Addr: "x", MaxConnections: -1}},
		{"max_queued_bytes", WSConfig{Addr: "x", MaxQueuedBytes: -1}},
	}
	for _, tc := range negatives {
		if err := tc.cfg.Validate(); err == nil {
			t.Fatalf("%s negative should fail validation", tc.name)
		}
	}

	dir := t.TempDir()
	validPath := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(validPath, []byte(`{"addr":"0.0.0.0:8000","go_routine_size":-1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(validPath)
	if err != nil {
		t.Fatalf("LoadConfig valid: %v", err)
	}
	if loaded.MaxMessageSize != 4*1024*1024 || loaded.SendQueueSize != 256 || loaded.WriteTimeoutSeconds != 10 ||
		loaded.AuthTimeoutSeconds != 10 || loaded.MaxConnections != 10000 || loaded.MaxQueuedBytes != 64*1024*1024 {
		t.Fatalf("LoadConfig did not apply defaults: %+v", loaded)
	}

	if _, err := LoadConfig(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatalf("LoadConfig missing file should error")
	}
	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte(`{not json`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(badJSON); err == nil {
		t.Fatalf("LoadConfig invalid json should error")
	}
	noAddr := filepath.Join(dir, "noaddr.json")
	if err := os.WriteFile(noAddr, []byte(`{"id":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(noAddr); err == nil {
		t.Fatalf("LoadConfig empty addr should error")
	}
}

func TestPhase1ErrorModelAndConstants(t *testing.T) {
	if NULL != 0 || WS_READ_MESSAGE_ERROR != 1 || PING_ERROR != 8 || WRITE_MESSAGE_ERROR != 9 {
		t.Fatalf("EventError constants changed: NULL=%d READ=%d PING=%d WRITE=%d", NULL, WS_READ_MESSAGE_ERROR, PING_ERROR, WRITE_MESSAGE_ERROR)
	}
	if CLIENT_ERROR_RED_MESSAGE != 100 || CLIENT_ERROR_SEND_MESSAGE != 101 {
		t.Fatalf("ClientErrorType constants: %d,%d", CLIENT_ERROR_RED_MESSAGE, CLIENT_ERROR_SEND_MESSAGE)
	}
	if SPACE_ERROR_UNKNOWN != 200 || SPACE_ERROR_JOIN != 201 || SPACE_ERROR_SEND != 202 || SPACE_ERROR_EXIT != 203 {
		t.Fatalf("SpaceErrorType constants: %d,%d,%d,%d", SPACE_ERROR_UNKNOWN, SPACE_ERROR_JOIN, SPACE_ERROR_SEND, SPACE_ERROR_EXIT)
	}
	if int32(WRITE_MESSAGE_ERROR) == int32(CLIENT_ERROR_RED_MESSAGE) {
		t.Fatal("EventError and ClientErrorType numeric spaces should not collide")
	}

	cause := ErrInvalidMessage
	err := NewError(ErrorCategoryMessage, 7, "bad frame", cause)
	if err.Category != ErrorCategoryMessage || err.Code != 7 || err.Message != "bad frame" {
		t.Fatalf("unexpected error fields: %+v", err)
	}
	if !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("wrapped error should match sentinel via errors.Is")
	}
	if !strings.Contains(err.Error(), "bad frame") || !strings.Contains(err.Error(), "invalid message") {
		t.Fatalf("Error() should include message and cause: %q", err.Error())
	}
	if err.Unwrap() != cause {
		t.Fatalf("Unwrap mismatch")
	}

	causeOnly := NewError(ErrorCategoryServer, 0, "", ErrServerClosed)
	if causeOnly.Error() != ErrServerClosed.Error() {
		t.Fatalf("cause-only Error() = %q", causeOnly.Error())
	}
	var nilErr *Error
	if nilErr.Unwrap() != nil || nilErr.Error() == "" {
		t.Fatalf("nil *Error methods should be safe")
	}

	if NewEventError(DATA_SCHEMA_ERROR, "schema").GetType() != int32(DATA_SCHEMA_ERROR) {
		t.Fatalf("NewEventError GetType mismatch")
	}
	if NewClientError(CLIENT_ERROR_SEND_MESSAGE, "send").GetType() != int32(CLIENT_ERROR_SEND_MESSAGE) {
		t.Fatalf("NewClientError GetType mismatch")
	}
	if NewSpaceError(SPACE_ERROR_JOIN, "join").GetType() != int32(SPACE_ERROR_JOIN) {
		t.Fatalf("NewSpaceError GetType mismatch")
	}
}

func TestPhase1Router(t *testing.T) {
	var nilRouter *BinaryRouter
	nilRouter.Use(1, nil) // no-op
	if err := nilRouter.Emit(1, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("nil router Emit err = %v, want ErrEventNotFound", err)
	}

	r := &BinaryRouter{}
	if err := r.Emit(99, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("missing event err = %v, want ErrEventNotFound", err)
	}

	var got *Client
	var gotMsg []byte
	r.Use(7, func(c *Client, message *[]byte) error {
		got = c
		if message != nil {
			gotMsg = *message
		}
		return nil
	})
	c := &Client{}
	payload := []byte("hi")
	if err := r.Emit(7, c, &payload); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if got != c || string(gotMsg) != "hi" {
		t.Fatalf("handler not invoked correctly: client=%v msg=%q", got, gotMsg)
	}

	// 并发 Use/Emit 竞态测试
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := uint32((worker*100 + j) % 16)
				r.Use(key, func(c *Client, message *[]byte) error { return nil })
				_ = r.Emit(key, nil, nil)
			}
		}(i)
	}
	wg.Wait()
}
