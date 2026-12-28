package connect

import (
	"context"
	"errors"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestValidateMalformedFramePolicy(t *testing.T) {
	for _, policy := range []string{"", "default", "strict", "lenient"} {
		if err := validateMalformedFramePolicy(&ClientConfig{MalformedFramePolicy: policy}); err != nil {
			t.Fatalf("policy %q should be valid: %v", policy, err)
		}
	}
	err := validateMalformedFramePolicy(&ClientConfig{MalformedFramePolicy: "bad"})
	if err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid policy err = %v", err)
	}

	// 构造函数在拨号前拒绝非法策略。
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:           "ws://127.0.0.1:1/",
		MalformedFramePolicy: "bad",
	}, nil); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewWebSocketClient invalid policy err = %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1/", MalformedFramePolicy: "bad"},
	}); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewReconnectClient invalid policy err = %v", err)
	}
}

func TestClientConnectMalformedFramePolicyStrict(t *testing.T) {
	c := connectCovManualClient()
	c.malformedFramePolicy = "strict"
	rec := &connectCovErrRecorder{}
	c.OnError = rec.record
	if c.handleMessage(websocket.TextMessage, []byte("{bad")) {
		t.Fatal("strict malformed policy should stop reading")
	}
	if !rec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("strict malformed policy should report DATA_SCHEMA_ERROR")
	}
	if got := c.GetStatus(); got != ws.CLOSED {
		t.Fatalf("strict malformed policy status = %v, want CLOSED", got)
	}

	// 显式 default/lenient 策略保持兼容：上报后继续。
	def := connectCovManualClient()
	defRec := &connectCovErrRecorder{}
	def.OnError = defRec.record
	def.malformedFramePolicy = "default"
	if !def.handleMessage(websocket.TextMessage, []byte("{bad")) {
		t.Fatal("explicit default malformed policy should continue")
	}
	if !defRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("explicit default malformed policy should report DATA_SCHEMA_ERROR")
	}
	if got := def.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("explicit default malformed policy status = %v, want CONNECTED", got)
	}
	lenient := connectCovManualClient()
	lenRec := &connectCovErrRecorder{}
	lenient.OnError = lenRec.record
	lenient.malformedFramePolicy = "lenient"
	if !lenient.handleMessage(websocket.TextMessage, []byte("{bad")) || !lenRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("explicit lenient malformed policy should report and continue")
	}
	if got := lenient.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("explicit lenient malformed policy status = %v, want CONNECTED", got)
	}
	// 默认（空值/未归一化）为 v2 严格策略：首帧畸形断开。
	strictDefault := connectCovManualClient()
	strictRec := &connectCovErrRecorder{}
	strictDefault.OnError = strictRec.record
	if strictDefault.handleMessage(websocket.TextMessage, []byte("{bad")) {
		t.Fatal("default malformed policy should stop reading")
	}
	if !strictRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("default malformed policy should report DATA_SCHEMA_ERROR")
	}
	if got := strictDefault.GetStatus(); got != ws.CLOSED {
		t.Fatalf("default malformed policy status = %v, want CLOSED", got)
	}
}

func TestF2ConnectV2MalformedFramePolicyConsistency(t *testing.T) {
	lenient := connectCovManualClient()
	setConnectClientProtocol(lenient, "v2", false)
	lenient.malformedFramePolicy = "lenient"
	lenRec := &connectCovErrRecorder{}
	lenient.OnError = lenRec.record
	if !lenient.handleMessage(websocket.BinaryMessage, []byte{'W', 'S', 2}) || !lenRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("explicit v2 lenient malformed frame should report and continue")
	}
	if got := lenient.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("explicit v2 lenient status=%v", got)
	}

	strict := connectCovManualClient()
	setConnectClientProtocol(strict, "v2", false)
	strict.malformedFramePolicy = "strict"
	strictRec := &connectCovErrRecorder{}
	strict.OnError = strictRec.record
	if strict.handleMessage(websocket.BinaryMessage, []byte{'W', 'S', 2}) || !strictRec.has(ws.DATA_SCHEMA_ERROR) {
		t.Fatal("explicit v2 strict malformed frame should stop and report")
	}
	if got := strict.GetStatus(); got != ws.CLOSED {
		t.Fatalf("explicit v2 strict status=%v", got)
	}
}
