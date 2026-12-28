package wstransport

import (
	"net/http"
	"testing"
)

func TestF1SanitizeResponseHeaderFiltersReservedAndInvalid(t *testing.T) {
	src := http.Header{
		"X-Ok":                     {"ok"},
		"Sec-WebSocket-Accept":     {"evil"},
		"Upgrade":                  {"h2c"},
		"Connection":               {"close"},
		"Sec-WebSocket-Protocol":   {"evil"},
		"Sec-WebSocket-Extensions": {"permessage-deflate"},
		"Bad Header":               {"bad"},
		"X-Ctl":                    {"a\r\nb"},
		"":                         {"empty"},
	}
	out := SanitizeResponseHeader(src)
	if got := out.Get("X-Ok"); got != "ok" {
		t.Fatalf("X-Ok = %q, want ok", got)
	}
	for _, k := range []string{"Sec-WebSocket-Accept", "Upgrade", "Connection", "Sec-WebSocket-Protocol", "Sec-WebSocket-Extensions", "Bad Header", ""} {
		if _, ok := out[k]; ok {
			t.Fatalf("reserved/invalid header %q not filtered: %v", k, out)
		}
	}
	if got := out.Get("X-Ctl"); got != "a  b" {
		t.Fatalf("control chars not sanitized: %q", got)
	}
	// Must be a copy, not alias src.
	out.Set("X-Ok", "mutated")
	if src.Get("X-Ok") != "ok" {
		t.Fatalf("sanitized header aliases source: %q", src.Get("X-Ok"))
	}
}

func TestF1ReplyHeaderHTTPReturnsSanitizedCopy(t *testing.T) {
	tr := New("", "", nil, nil, nil, "")
	tr.ReplyHeader().Set("X-Rep", "p")
	tr.ReplyHeader().Set("Sec-WebSocket-Accept", "evil")
	got := tr.ReplyHeaderHTTP()
	if got.Get("X-Rep") != "p" || got.Get("Sec-WebSocket-Accept") != "" {
		t.Fatalf("ReplyHeaderHTTP = %v", got)
	}
	got.Set("X-Rep", "changed")
	if tr.ReplyHeader().Get("X-Rep") != "p" {
		t.Fatalf("ReplyHeaderHTTP mutation leaked to transport: %q", tr.ReplyHeader().Get("X-Rep"))
	}
	tr.ReplaceReplyHeader(http.Header{"X-New": {"v"}, "Upgrade": {"bad"}})
	if tr.ReplyHeaderHTTP().Get("X-New") != "v" || tr.ReplyHeaderHTTP().Get("Upgrade") != "" {
		t.Fatalf("ReplaceReplyHeader mismatch = %v", tr.ReplyHeaderHTTP())
	}
	tr.SetOperation("op")
	if tr.Operation() != "op" {
		t.Fatalf("SetOperation = %q", tr.Operation())
	}
}
