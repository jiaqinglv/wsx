package connect

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestF6RedactionExtendedPatterns(t *testing.T) {
	secrets := []string{
		"Bearer secret-token-123",
		"Basic dXNlcjpwYXNz",
		"colonsecret",
		"standalone-secret",
		"encodedsecret",
		"encodedbearer",
		"jsonsecret",
		"jsonescaped",
		"cookievalue",
		"sessionvalue",
	}
	cases := []string{
		"Authorization: Bearer secret-token-123",
		"authorization=Basic dXNlcjpwYXNz",
		"token: colonsecret",
		"Bearer standalone-secret",
		"access_token%3Dencodedsecret",
		"Authorization%3A%20Bearer%20encodedbearer",
		`{"authorization":"Bearer jsonsecret"}`,
		`\"authorization\":\"Bearer jsonescaped\"`,
		"Cookie: session=cookievalue",
		"session=sessionvalue",
	}
	for _, input := range cases {
		got := redactLogError(errors.New(input), "")
		if !strings.Contains(got, "REDACTED") {
			t.Fatalf("input %q not redacted: %q", input, got)
		}
		for _, secret := range secrets {
			if strings.Contains(got, secret) {
				t.Fatalf("input %q redacted %q still contains %q", input, got, secret)
			}
		}
		// 逐项确认每个输入对应的敏感值未泄露。
		for _, token := range []string{
			"secret-token-123", "dXNlcjpwYXNz", "colonsecret", "standalone-secret",
			"encodedsecret", "encodedbearer", "jsonsecret", "jsonescaped",
			"cookievalue", "sessionvalue",
		} {
			if strings.Contains(got, token) {
				t.Fatalf("input %q output %q leaked %q", input, got, token)
			}
		}
	}
}

func TestF6RedactedErrorFormatAndCompatibility(t *testing.T) {
	cause := errors.New("dial failed Authorization: Bearer topsecret token=abc")
	red := redactError(cause, "")
	if red == nil || red == cause {
		t.Fatalf("expected redactedError, got %v", red)
	}
	if !errors.Is(red, cause) {
		t.Fatalf("redactedError must preserve errors.Is compatibility: %v", red)
	}
	for _, verb := range []string{"%s", "%v", "%+v", "%#v", "%q"} {
		got := fmt.Sprintf(verb, red)
		if strings.Contains(got, "topsecret") || strings.Contains(got, "abc") {
			t.Fatalf("format %s leaked secret: %q", verb, got)
		}
	}
	text := red.Error()
	if strings.Contains(text, "topsecret") || strings.Contains(text, "abc") || !strings.Contains(text, "REDACTED") {
		t.Fatalf("redacted error text incomplete: %q", text)
	}
}
