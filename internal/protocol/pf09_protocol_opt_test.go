package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func TestPF09AppendJSONStringEscapingMatchesStandardLibrary(t *testing.T) {
	strs := []string{
		"",
		"plain ascii",
		string([]byte{0x7f}),
		"\b\f\n\r\t\"\\<>&\x00\x01\x1f",
		"中文é\u2028\u2029",
		string([]byte{0xff}),
		string([]byte{0xc3, 0x28}),
		string([]byte{0xed, 0xa0, 0x80}),
		"prefix<tag>&\"quote\"\\\xffsuffix",
	}
	// Exhaustively cover every single byte value as a one-byte string.
	for i := 0; i < 256; i++ {
		strs = append(strs, string([]byte{byte(i)}))
	}
	for _, s := range strs {
		want, wantErr := json.Marshal(s)
		got, gotErr := AppendJSON([]byte("H:"), s)
		if (wantErr != nil) != (gotErr != nil) {
			t.Fatalf("string %q: err mismatch want=%v got=%v", s, wantErr, gotErr)
		}
		if wantErr != nil {
			continue
		}
		want = append([]byte("H:"), want...)
		if !bytes.Equal(got, want) {
			t.Fatalf("string %q: got=%s want=%s", s, got, want)
		}
	}
}

func TestPF09ParseEventMessageTrailingWhitespace(t *testing.T) {
	valid := []string{
		`{"event_name":"evt"}`,
		"{\"event_name\":\"evt\"} ",
		"{\"event_name\":\"evt\"}\t",
		"{\"event_name\":\"evt\"}\r",
		"{\"event_name\":\"evt\"}\n",
		"{\"event_name\":\"evt\"} \t\r\n  \n",
	}
	for _, raw := range valid {
		ev, err := ParseEventMessage([]byte(raw))
		if err != nil || ev == nil || ev.EventName != "evt" {
			t.Fatalf("ParseEventMessage(%q) = (%+v, %v)", raw, ev, err)
		}
	}

	invalid := []string{
		`{"event_name":"evt"} {}`,
		`{"event_name":"evt"} trailing`,
		`{"event_name":"evt"}   trailing`,
		`{"event_name":"evt"}   {}`,
		`{"event_name":"evt"}   "x"`,
	}
	for _, raw := range invalid {
		if _, err := ParseEventMessage([]byte(raw)); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("ParseEventMessage(%q) err=%v, want ErrInvalidMessage", raw, err)
		}
	}
}
