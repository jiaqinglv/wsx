package wstransport

import (
	"net/http"
	"testing"
)

func TestCoverageSanitizeResponseHeaderEmptyAndEmptyValues(t *testing.T) {
	if got := SanitizeResponseHeader(nil); len(got) != 0 {
		t.Fatalf("nil header = %v", got)
	}
	in := http.Header{
		"X-Empty": {},
		"X-Ok":    {"a\x01b"},
	}
	got := SanitizeResponseHeader(in)
	if _, ok := got["X-Empty"]; ok {
		t.Fatal("empty-value header should be dropped")
	}
	if got.Get("X-Ok") != "a b" {
		t.Fatalf("X-Ok = %q", got.Get("X-Ok"))
	}
}
