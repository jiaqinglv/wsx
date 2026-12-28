package ws

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
)

func emitEventFrame(t *testing.T, msg EventMessage) []byte {
	t.Helper()
	payload, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestOnEventMessageFullEventForSysAndText(t *testing.T) {
	srv := covServer()
	oldCalls := 0
	srv.OnSystemMessage = func(*Client, string, *[]byte) error { oldCalls++; return nil }
	srv.OnTextMessage = func(*Client, string, *[]byte) error { oldCalls++; return nil }

	c := covNewClient(1, nil, srv)
	c.SetAuth(true)

	var got []EventMessage
	var gotClients []*Client
	srv.OnEventMessage = func(client *Client, message *EventMessage) error {
		if message == nil {
			t.Fatal("nil event message")
		}
		// 回调执行时不得持有服务器锁。
		lock := srv.serverLock()
		lock.Lock()
		lock.Unlock()
		got = append(got, EventMessage{
			EventName: message.EventName,
			MessageID: message.MessageID,
			Data:      append([]byte(nil), message.Data...),
		})
		gotClients = append(gotClients, client)
		return nil
	}

	events := []EventMessage{
		{EventName: "sys.evt", MessageID: "sys-mid-1", Data: []byte("sys-payload")},
		{EventName: "text.evt", MessageID: "text-mid-2", Data: []byte("text-payload")},
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, events[0])), nil, nil) {
		t.Fatal("sys message should return true")
	}
	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, events[1]), nil, nil) {
		t.Fatal("text message should return true")
	}

	if len(got) != 2 {
		t.Fatalf("got %d callbacks, want 2", len(got))
	}
	for i := range events {
		if got[i].MessageID != events[i].MessageID || got[i].EventName != events[i].EventName || string(got[i].Data) != string(events[i].Data) {
			t.Fatalf("callback %d got %+v, want %+v", i, got[i], events[i])
		}
		if gotClients[i] != c {
			t.Fatalf("callback %d client mismatch", i)
		}
	}
	if oldCalls != 0 {
		t.Fatalf("old callbacks invoked %d times, want 0", oldCalls)
	}
}

func TestOnEventMessageNilPreservesOldCallbacksAndUnsupportedErrors(t *testing.T) {
	srv := covServer()
	sysEvents := make(chan EventError, 4)
	textEvents := make(chan EventError, 4)
	makeClient := func(ch chan EventError) *Client {
		c := covNewClient(2, nil, srv)
		c.SetAuth(true)
		c.OnError = func(et EventError, err error) {
			select {
			case ch <- et:
			default:
			}
		}
		return c
	}

	// 新回调为 nil 且旧回调未配置：保持 UNSUPPORTED_MESSAGE_TYPE。
	c := makeClient(sysEvents)
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "sys.none"})), nil, nil) {
		t.Fatal("sys unsupported should return true")
	}
	if et := <-sysEvents; et != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("sys unsupported error = %v", et)
	}
	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "text.none"}), nil, nil) {
		t.Fatal("text unsupported should return true")
	}
	if et := <-sysEvents; et != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("text unsupported error = %v", et)
	}

	// 新回调为 nil：旧回调按原签名与原事件接收，且不会互相串用。
	var sysName, textName string
	var sysData, textData []byte
	calls := 0
	srv.OnSystemMessage = func(client *Client, eventName string, message *[]byte) error {
		calls++
		sysName = eventName
		sysData = append([]byte(nil), (*message)...)
		return nil
	}
	srv.OnTextMessage = func(client *Client, eventName string, message *[]byte) error {
		calls++
		textName = eventName
		textData = append([]byte(nil), (*message)...)
		return nil
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "sys.old", Data: []byte("sys-old")})), nil, nil) {
		t.Fatal("sys old should return true")
	}
	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "text.old", Data: []byte("text-old")}), nil, nil) {
		t.Fatal("text old should return true")
	}
	if calls != 2 || sysName != "sys.old" || string(sysData) != "sys-old" || textName != "text.old" || string(textData) != "text-old" {
		t.Fatalf("old callbacks unexpected: calls=%d sys=%q/%q text=%q/%q", calls, sysName, sysData, textName, textData)
	}

	// SYS 旧回调配置而 Text 旧回调为 nil：Text 仍需报 unsupported，不能误走 OnSystemMessage。
	textClient := makeClient(textEvents)
	srv.OnTextMessage = nil
	if !textClient.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "text.only-sys"}), nil, nil) {
		t.Fatal("text with nil text handler should return true")
	}
	if et := <-textEvents; et != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("text-only-sys unsupported error = %v", et)
	}
}

func TestOnEventMessageErrorAndPanicIsolation(t *testing.T) {
	srv := covServer()
	errEvents := make(chan EventError, 4)
	errorsSeen := make(chan error, 4)
	c := covNewClient(3, nil, srv)
	c.SetAuth(true)
	c.OnError = func(et EventError, err error) {
		select {
		case errEvents <- et:
			errorsSeen <- err
		default:
		}
	}

	sentinel := errors.New("event callback failed")
	srv.OnEventMessage = func(*Client, *EventMessage) error { return sentinel }
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "sys.err"})), nil, nil) {
		t.Fatal("sys error should return true")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("sys callback error event = %v", et)
	}
	if err := <-errorsSeen; !errors.Is(err, sentinel) {
		t.Fatalf("sys callback error = %v, want sentinel", err)
	}

	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "text.err"}), nil, nil) {
		t.Fatal("text error should return true")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("text callback error event = %v", et)
	}
	if err := <-errorsSeen; !errors.Is(err, sentinel) {
		t.Fatalf("text callback error = %v, want sentinel", err)
	}

	// panic 隔离：报告 CALLBACK_ERROR，调用不穿透也不关闭处理分支。
	srv.OnEventMessage = func(*Client, *EventMessage) error { panic("event panic boom") }
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "sys.panic"})), nil, nil) {
		t.Fatal("sys panic should return true")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("sys panic event = %v", et)
	}
	if err := <-errorsSeen; err == nil || !strings.Contains(err.Error(), "event panic boom") {
		t.Fatalf("sys panic error = %v", err)
	}

	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "text.panic"}), nil, nil) {
		t.Fatal("text panic should return true")
	}
	if et := <-errEvents; et != CALLBACK_ERROR {
		t.Fatalf("text panic event = %v", et)
	}
	if err := <-errorsSeen; err == nil || !strings.Contains(err.Error(), "event panic boom") {
		t.Fatalf("text panic error = %v", err)
	}
}

func TestOnEventMessageValidationBeforeCallback(t *testing.T) {
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: -1, MaxMessageSize: 1024, EventNameWhitelist: []string{"allowed"}, MalformedFramePolicy: "lenient"}
	var calls atomic.Int32
	srv.OnEventMessage = func(*Client, *EventMessage) error {
		calls.Add(1)
		return nil
	}

	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(4, cc, srv)
	c.SetAuth(true)
	errEvents := make(chan EventError, 16)
	c.OnError = func(et EventError, err error) {
		select {
		case errEvents <- et:
		default:
		}
	}

	cases := []struct {
		name        string
		messageType int
		payload     []byte
	}{
		{"sys malformed", websocket.BinaryMessage, covFrame(SYS_MESSAGE, []byte("{bad"))},
		{"sys empty", websocket.BinaryMessage, covFrame(SYS_MESSAGE, nil)},
		{"sys whitelist", websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "forbidden", nil)},
		{"text malformed", websocket.TextMessage, []byte("bad")},
		{"text empty", websocket.TextMessage, []byte("")},
		{"text whitelist", websocket.TextMessage, covEventFrame(t, SYS_MESSAGE, "forbidden", nil)[4:]},
	}
	for _, tc := range cases {
		if tc.name == "sys whitelist" || tc.name == "text whitelist" {
			payload := emitEventFrame(t, EventMessage{EventName: "forbidden"})
			if tc.messageType == websocket.BinaryMessage {
				tc.payload = covFrame(SYS_MESSAGE, payload)
			} else {
				tc.payload = payload
			}
		}
		if !c.handleMessageWithScope(tc.messageType, tc.payload, cc, nil) {
			t.Fatalf("%s should return true", tc.name)
		}
		if et := <-errEvents; et != DATA_SCHEMA_ERROR {
			t.Fatalf("%s error event = %v", tc.name, et)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("callback invoked %d times before validation rejection", calls.Load())
	}

	// 白名单允许后正常触发。
	allowed := emitEventFrame(t, EventMessage{EventName: "allowed", MessageID: "ok-mid", Data: []byte("ok")})
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, allowed), cc, nil) {
		t.Fatal("allowed sys should return true")
	}
	if !c.handleMessageWithScope(websocket.TextMessage, allowed, cc, nil) {
		t.Fatal("allowed text should return true")
	}
	if calls.Load() != 2 {
		t.Fatalf("allowed callback calls = %d, want 2", calls.Load())
	}
}

func TestOnEventMessageNilServerAndConcurrentCallbacks(t *testing.T) {
	// nil Server：无 handler 路径保持 UNSUPPORTED_MESSAGE_TYPE 且不 panic。
	c := covNewClient(5, nil, nil)
	c.SetAuth(true)
	errEvents := make(chan EventError, 2)
	c.OnError = func(et EventError, err error) {
		select {
		case errEvents <- et:
		default:
		}
	}
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "nil.sys"})), nil, nil) {
		t.Fatal("nil server sys should return true")
	}
	if et := <-errEvents; et != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("nil server sys error = %v", et)
	}
	if !c.handleMessageWithScope(websocket.TextMessage, emitEventFrame(t, EventMessage{EventName: "nil.text"}), nil, nil) {
		t.Fatal("nil server text should return true")
	}
	if et := <-errEvents; et != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("nil server text error = %v", et)
	}

	// 并发调用：回调锁外执行，计数与内容正确（配合 -race）。
	srv := covServer()
	var count atomic.Int32
	var mu sync.Mutex
	ids := make(map[string]int)
	srv.OnEventMessage = func(client *Client, message *EventMessage) error {
		lock := srv.serverLock()
		lock.RLock()
		lock.RUnlock()
		count.Add(1)
		mu.Lock()
		ids[message.MessageID]++
		mu.Unlock()
		return nil
	}
	const workers = 8
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			client := covNewClient(int64(100+idx), nil, srv)
			client.SetAuth(true)
			for j := 0; j < 4; j++ {
				mid := "mid"
				if j%2 == 0 {
					mid = "mid-sys"
				} else {
					mid = "mid-text"
				}
				payload := emitEventFrame(t, EventMessage{EventName: "evt", MessageID: mid, Data: []byte("d")})
				if j%2 == 0 {
					client.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, payload), nil, nil)
				} else {
					client.handleMessageWithScope(websocket.TextMessage, payload, nil, nil)
				}
			}
		}(i)
	}
	wg.Wait()
	if got, want := count.Load(), int32(workers*4); got != want {
		t.Fatalf("concurrent callback count = %d, want %d", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if ids["mid-sys"] != workers*2 || ids["mid-text"] != workers*2 {
		t.Fatalf("concurrent message ids = %+v", ids)
	}
}
