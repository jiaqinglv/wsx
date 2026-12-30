package ws

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"unicode/utf8"
)

func FuzzNewClientMessageWithLimit(f *testing.F) {
	f.Add([]byte(nil), int64(0))
	f.Add([]byte{}, int64(0))
	f.Add([]byte{0, 0, 0, 1}, int64(0))
	f.Add([]byte{0, 0, 0, 0, 1}, int64(0))
	f.Add([]byte{0, 0, 0, 1, 1, 2, 3}, int64(0))
	f.Add([]byte{0, 0, 0, 1, 1, 2, 3}, int64(2))
	f.Add([]byte{0, 0, 0, 1, 1, 2, 3}, int64(3))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 1, 2, 3}, int64(-1))
	f.Add([]byte{0, 0, 0, 2, 1}, int64(9223372036854775807))

	f.Fuzz(func(t *testing.T, data []byte, maxSize int64) {
		if _, err := NewClientMessageWithLimit(nil, maxSize); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("nil input error = %v, want ErrInvalidMessage", err)
		}
		empty := []byte{}
		if _, err := NewClientMessageWithLimit(&empty, maxSize); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("empty input error = %v, want ErrInvalidMessage", err)
		}

		frame := append([]byte(nil), data...)
		msg, err := NewClientMessageWithLimit(&frame, maxSize)
		if len(frame) < 4 {
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("short input error = %v, want ErrInvalidMessage", err)
			}
			return
		}
		if maxSize < 0 || (maxSize > 0 && maxSize < 4) {
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("invalid max=%d error = %v, want ErrInvalidMessage", maxSize, err)
			}
			return
		}
		mType := binary.BigEndian.Uint32(frame[:4])
		payload := frame[4:]
		if mType == 0 {
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("zero type error = %v, want ErrInvalidMessage", err)
			}
			return
		}
		if maxSize > 0 && int64(len(frame)) > maxSize {
			if !errors.Is(err, ErrMessageTooLarge) {
				t.Fatalf("over-limit error = %v, want ErrMessageTooLarge", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if msg == nil || msg.Data == nil || msg.Message == nil {
			t.Fatal("success returned nil field")
		}
		if msg.Type != ClientMessageType(mType) {
			t.Fatalf("type = %d, want %d", msg.Type, mType)
		}
		if !bytes.Equal(*msg.Data, payload) {
			t.Fatalf("data mismatch: got %x want %x", *msg.Data, payload)
		}
		if len(*msg.Message) != len(frame) || !bytes.Equal(*msg.Message, frame) {
			t.Fatal("message bytes mismatch")
		}
	})
}

func FuzzParseClientAuthMessage(f *testing.F) {
	f.Add([]byte(`{"type":1,"id":42,"timestamp":123,"token":"tok"}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(``))
	f.Add([]byte(`{`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`{"type":1.5,"id":"bad","timestamp":[]}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		auth, err := ParseClientAuthMessage(data)
		if err == nil && auth == nil {
			t.Fatal("nil auth without error")
		}
		if err != nil && !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("error = %v, want ErrInvalidMessage", err)
		}
	})
}

func FuzzParseEventMessage(f *testing.F) {
	f.Add([]byte(`{"event_name":"evt","message_id":"m","data":"aGVsbG8="}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(``))
	f.Add([]byte(`{"event_name":" "}`))
	f.Add([]byte(`{"event_name":"evt","unknown":1}`))
	f.Add([]byte(`{"event_name":"evt"} trailing`))
	f.Add([]byte(`{"event_name":"bad\nname"}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		ev, err := ParseEventMessage(data)
		if err != nil {
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("ParseEventMessage error = %v, want ErrInvalidMessage", err)
			}
			return
		}
		if ev == nil {
			t.Fatal("nil event without error")
		}
		if err := ValidateEventName(ev.EventName); err != nil {
			t.Fatalf("valid parsed event rejected by ValidateEventName: %v", err)
		}
	})
}

func FuzzValidateEventName(f *testing.F) {
	f.Add("evt")
	f.Add("")
	f.Add(" ")
	f.Add("bad\nname")
	f.Add(strings.Repeat("a", 256+1))
	f.Add(string([]byte{0xff, 0xfe}))

	f.Fuzz(func(t *testing.T, name string) {
		err := ValidateEventName(name)
		if err == nil {
			if name == "" || strings.TrimSpace(name) == "" {
				t.Fatalf("ValidateEventName accepted empty/blank name %q", name)
			}
			if len(name) > 256 || !utf8.ValidString(name) {
				t.Fatalf("ValidateEventName accepted invalid length/utf8 name %q", name)
			}
			if strings.IndexFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
				t.Fatalf("ValidateEventName accepted control character name %q", name)
			}
			return
		}
		if !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("ValidateEventName error = %v, want ErrInvalidMessage", err)
		}
	})
}

func FuzzResolveRemoteAddr(f *testing.F) {
	f.Add("127.0.0.1:1234", "1.2.3.4, 5.6.7.8")
	f.Add("8.8.8.8:80", "127.0.0.1")
	f.Add("", "")
	f.Add("bad", "not-an-ip")
	f.Add("[::1]:443", "127.0.0.2, 127.0.0.3")

	f.Fuzz(func(t *testing.T, remoteAddr, xff string) {
		req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
		req.RemoteAddr = remoteAddr
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		cfg := &WSConfig{TrustProxy: true, TrustedProxies: []string{"127.0.0.0/8", "10.0.0.0/8"}}
		eff, realAddr := resolveRemoteAddr(req, cfg)
		if wantReal := canonicalRemoteAddr(remoteAddr); realAddr != wantReal {
			t.Fatalf("real addr = %q, want canonical %q (input %q)", realAddr, wantReal, remoteAddr)
		}
		// 真实对端地址允许包含任意字符；effective 要么等于真实地址，
		// 要么是经 XFF 解析出的合法 IP 字符串。
		if eff != realAddr {
			addr, err := netip.ParseAddr(eff)
			if err != nil || !addr.IsValid() {
				t.Fatalf("resolved effective addr %q is not a valid IP", eff)
			}
		}
	})
}
