package protocol

import (
	"errors"
	"testing"
)

func TestF2ParseEventMessageRejectsInvalidUTF8(t *testing.T) {
	cases := [][]byte{
		[]byte("{\"event_name\":\"\xff\"}"),
		[]byte("{\"event_name\":\"ok\",\"data\":\"\xff\"}"),
		[]byte("{\"event_name\":\"\xff\",\"data\":\"aGVsbG8=\"}"),
	}
	for _, raw := range cases {
		if _, err := ParseEventMessage(raw); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("ParseEventMessage(%q) err=%v, want ErrInvalidMessage", raw, err)
		}
	}
	// 合法 base64 承载任意二进制数据仍应接受。
	ev, err := ParseEventMessage([]byte(`{"event_name":"ok","data":"/w=="}`))
	if err != nil || ev.EventName != "ok" || len(ev.Data) != 1 || ev.Data[0] != 0xff {
		t.Fatalf("valid base64 event=%+v err=%v", ev, err)
	}
}
