package connect

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func eventMessageRaw(t *testing.T, name, messageID string, data []byte) []byte {
	t.Helper()
	raw, err := json.Marshal(ws.EventMessage{EventName: name, MessageID: messageID, Data: data})
	if err != nil {
		t.Fatalf("marshal event message failed: %v", err)
	}
	return raw
}

func TestOnEventMessageReceivesFullMessageAndSkipsEventTable(t *testing.T) {
	cases := []struct {
		name   string
		binary bool
	}{
		{name: "SYS_MESSAGE", binary: true},
		{name: "TextMessage", binary: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := connectCovManualClient()
			rec := &connectCovErrRecorder{}
			c.OnError = rec.record
			tableCalls := 0
			c.On("evt", func(*[]byte) error {
				tableCalls++
				return nil
			})
			var got *ws.EventMessage
			c.OnEventMessage = func(message *ws.EventMessage) error {
				got = message
				return nil
			}
			raw := eventMessageRaw(t, "evt", "mid-1", []byte("payload"))
			var ok bool
			if tc.binary {
				ok = c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, raw))
			} else {
				ok = c.handleMessage(websocket.TextMessage, raw)
			}
			if !ok {
				t.Fatal("valid event message should continue")
			}
			if tableCalls != 0 {
				t.Fatalf("event table called %d times, want 0 when OnEventMessage set", tableCalls)
			}
			if got == nil {
				t.Fatal("OnEventMessage was not invoked")
			}
			if got.MessageID != "mid-1" || got.EventName != "evt" || string(got.Data) != "payload" {
				t.Fatalf("OnEventMessage got %#v", *got)
			}
			if rec.has(ws.DATA_SCHEMA_ERROR) || rec.has(ws.CALLBACK_ERROR) || rec.has(ws.RECOVER_ERROR) {
				t.Fatalf("unexpected error reports: %v", rec.errs)
			}
		})
	}
}

func TestOnEventMessageServerDispatch(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c := connectCovDial(t, context.Background(), &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	})
	defer c.Close()

	var serverConn *websocket.Conn
	select {
	case serverConn = <-ts.newConn:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for server connection")
	}

	var tableCalls atomic.Int32
	c.On("evt", func(*[]byte) error {
		tableCalls.Add(1)
		return nil
	})
	got := make(chan *ws.EventMessage, 2)
	c.OnEventMessage = func(message *ws.EventMessage) error {
		got <- message
		return nil
	}
	c.Listen()

	binaryRaw := eventMessageRaw(t, "evt", "bin-1", []byte("binary"))
	frame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &binaryRaw)
	if err != nil {
		t.Fatalf("NewSendMessage failed: %v", err)
	}
	if err := serverConn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("write binary event failed: %v", err)
	}
	textRaw := eventMessageRaw(t, "evt", "txt-2", []byte("text"))
	if err := serverConn.WriteMessage(websocket.TextMessage, textRaw); err != nil {
		t.Fatalf("write text event failed: %v", err)
	}

	want := []struct {
		id   string
		data string
	}{
		{id: "bin-1", data: "binary"},
		{id: "txt-2", data: "text"},
	}
	for _, w := range want {
		select {
		case msg := <-got:
			if msg.MessageID != w.id || msg.EventName != "evt" || string(msg.Data) != w.data {
				t.Fatalf("OnEventMessage got %#v, want id=%q data=%q", *msg, w.id, w.data)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for event %q", w.id)
		}
	}
	if tableCalls.Load() != 0 {
		t.Fatalf("event table called %d times, want 0", tableCalls.Load())
	}
}

func TestOnEventMessageCallbackErrorReporting(t *testing.T) {
	cases := []struct {
		name       string
		binary     bool
		panics     bool
		want       ws.EventError
		unexpected ws.EventError
	}{
		{name: "binary error", binary: true, want: ws.CALLBACK_ERROR, unexpected: ws.RECOVER_ERROR},
		{name: "text error", binary: false, want: ws.CALLBACK_ERROR, unexpected: ws.RECOVER_ERROR},
		{name: "binary panic", binary: true, panics: true, want: ws.RECOVER_ERROR, unexpected: ws.CALLBACK_ERROR},
		{name: "text panic", binary: false, panics: true, want: ws.RECOVER_ERROR, unexpected: ws.CALLBACK_ERROR},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := connectCovManualClient()
			rec := &connectCovErrRecorder{}
			c.OnError = rec.record
			tableCalls := 0
			c.On("evt", func(*[]byte) error {
				tableCalls++
				return nil
			})
			if tc.panics {
				c.OnEventMessage = func(*ws.EventMessage) error {
					panic("OnEventMessage panic")
				}
			} else {
				c.OnEventMessage = func(*ws.EventMessage) error {
					return errors.New("OnEventMessage error")
				}
			}
			raw := eventMessageRaw(t, "evt", "mid-err", []byte("v"))
			if tc.binary {
				c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, raw))
			} else {
				c.handleMessage(websocket.TextMessage, raw)
			}
			if !rec.has(tc.want) {
				t.Fatalf("expected %v report, got %v", tc.want, rec.errs)
			}
			if rec.has(tc.unexpected) {
				t.Fatalf("unexpected %v report, got %v", tc.unexpected, rec.errs)
			}
			if tableCalls != 0 {
				t.Fatalf("event table called %d times, want 0", tableCalls)
			}
		})
	}
}

func TestOnEventMessageRejectsMalformedAndWhitelistBeforeCallback(t *testing.T) {
	rejected := []struct {
		name string
		raw  []byte
	}{
		{name: "invalid json", raw: []byte(`{`)},
		{name: "empty object", raw: []byte(`{}`)},
		{name: "empty payload", raw: nil},
		{name: "unknown field", raw: []byte(`{"event_name":"allowed","unknown":1}`)},
		{name: "trailing json", raw: []byte(`{"event_name":"allowed"} {}`)},
		{name: "invalid base64", raw: []byte(`{"event_name":"allowed","data":"!!!"}`)},
		{name: "blank event name", raw: []byte(`{"event_name":"   "}`)},
		{name: "control char event name", raw: []byte(`{"event_name":"bad\u0001"}`)},
		{name: "whitelist denied", raw: []byte(`{"event_name":"denied","message_id":"m"}`)},
	}
	for _, tc := range rejected {
		for _, binary := range []bool{true, false} {
			mode := "TextMessage"
			if binary {
				mode = "SYS_MESSAGE"
			}
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				c := connectCovManualClient()
				c.malformedFramePolicy = "lenient"
				c.eventNameWhitelist = []string{"allowed"}
				rec := &connectCovErrRecorder{}
				c.OnError = rec.record
				calls := 0
				c.OnEventMessage = func(*ws.EventMessage) error {
					calls++
					return nil
				}
				var ok bool
				if binary {
					ok = c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, tc.raw))
				} else {
					ok = c.handleMessage(websocket.TextMessage, tc.raw)
				}
				if !ok {
					t.Fatal("rejected event message should continue")
				}
				if calls != 0 {
					t.Fatalf("OnEventMessage called %d times, want 0", calls)
				}
				if !rec.has(ws.DATA_SCHEMA_ERROR) {
					t.Fatalf("expected DATA_SCHEMA_ERROR, got %v", rec.errs)
				}
				if rec.has(ws.CALLBACK_ERROR) || rec.has(ws.RECOVER_ERROR) {
					t.Fatalf("unexpected callback error reports: %v", rec.errs)
				}
			})
		}
	}

	t.Run("whitelist allowed reaches callback", func(t *testing.T) {
		c := connectCovManualClient()
		c.eventNameWhitelist = []string{" allowed "}
		var got *ws.EventMessage
		c.OnEventMessage = func(message *ws.EventMessage) error {
			got = message
			return nil
		}
		c.handleMessage(websocket.TextMessage, eventMessageRaw(t, "allowed", "mid-ok", []byte("ok")))
		if got == nil || got.MessageID != "mid-ok" || got.EventName != "allowed" || string(got.Data) != "ok" {
			t.Fatalf("allowed event got %#v", got)
		}
	})
}

func TestOnEventMessageNilKeepsEventTableDispatch(t *testing.T) {
	c := connectCovManualClient()
	rec := &connectCovErrRecorder{}
	c.OnError = rec.record
	var got []string
	c.On("evt", func(data *[]byte) error {
		if data != nil {
			got = append(got, string(*data))
		}
		return nil
	})
	c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, eventMessageRaw(t, "evt", "bin-1", []byte("binary"))))
	c.handleMessage(websocket.TextMessage, eventMessageRaw(t, "evt", "txt-2", []byte("text")))
	if len(got) != 2 || got[0] != "binary" || got[1] != "text" {
		t.Fatalf("event table got %v, want [binary text]", got)
	}

	c.On("err", func(*[]byte) error { return errors.New("table error") })
	c.handleMessage(websocket.TextMessage, eventMessageRaw(t, "err", "err-1", nil))
	if !rec.has(ws.CALLBACK_ERROR) {
		t.Fatalf("expected CALLBACK_ERROR from event table, got %v", rec.errs)
	}

	recPanic := &connectCovErrRecorder{}
	c.OnError = recPanic.record
	c.On("panicEvt", func(*[]byte) error { panic("table panic") })
	c.handleMessage(websocket.BinaryMessage, connectCovRawFrame(ws.SYS_MESSAGE, eventMessageRaw(t, "panicEvt", "panic-1", nil)))
	if !recPanic.has(ws.RECOVER_ERROR) {
		t.Fatalf("expected RECOVER_ERROR from event table panic, got %v", recPanic.errs)
	}
}

func TestOnEventMessageNilReceiverAndSnapshotSafety(t *testing.T) {
	var nilClient *ClientConnect
	if nilClient.handleMessage(websocket.TextMessage, eventMessageRaw(t, "evt", "mid", nil)) {
		t.Fatal("nil client handleMessage should return false")
	}
	nilClient.dispatchEventMessage(&ws.EventMessage{EventName: "evt", MessageID: "mid"})
	nilClient.dispatchEventMessage(nil)

	zero := &ClientConnect{}
	if zero.handleMessage(websocket.TextMessage, eventMessageRaw(t, "evt", "mid", nil)) {
		t.Fatal("zero client handleMessage should return false")
	}
	zero.dispatchEventMessage(nil)

	c := connectCovManualClient()
	calls := 0
	c.OnEventMessage = func(*ws.EventMessage) error {
		calls++
		c.OnEventMessage = nil
		return nil
	}
	c.handleMessage(websocket.TextMessage, eventMessageRaw(t, "evt", "mid-1", nil))
	if calls != 1 {
		t.Fatalf("OnEventMessage calls = %d, want 1", calls)
	}

	// Clearing OnEventMessage restores event table dispatch.
	tableCalls := 0
	c.On("evt", func(*[]byte) error {
		tableCalls++
		return nil
	})
	c.handleMessage(websocket.TextMessage, eventMessageRaw(t, "evt", "mid-2", nil))
	if tableCalls != 1 {
		t.Fatalf("event table calls = %d, want 1 after OnEventMessage cleared", tableCalls)
	}
}
