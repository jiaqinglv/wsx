package connect

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

type redactTypedCause struct {
	text string
}

func (e *redactTypedCause) Error() string { return e.text }

func TestRedactedErrorSafeUnwrapPreservesClassification(t *testing.T) {
	const secret = "super-secret-token"
	cause := errors.New("dial failed Authorization: Bearer " + secret)
	red := redactError(cause, "")
	if red == nil || red == cause {
		t.Fatalf("redactError returned %v, want redacted wrapper", red)
	}
	if !errors.Is(red, cause) {
		t.Fatalf("errors.Is(red, cause) = false, want true")
	}
	for _, verb := range []string{"%s", "%v", "%+v", "%#v", "%q"} {
		if got := fmt.Sprintf(verb, red); strings.Contains(got, secret) {
			t.Fatalf("format %s leaked secret: %q", verb, got)
		}
	}

	unwrapped := errors.Unwrap(red)
	if unwrapped == nil {
		t.Fatal("errors.Unwrap(red) = nil, want redacted proxy")
	}
	if unwrapped == cause {
		t.Fatal("errors.Unwrap(red) exposed raw cause")
	}
	if !errors.Is(unwrapped, cause) {
		t.Fatalf("errors.Is(unwrapped, cause) = false, want true")
	}
	if errors.Unwrap(unwrapped) != nil {
		t.Fatal("safe unwrap proxy must not allow further unwrap")
	}
	for _, verb := range []string{"%s", "%v", "%+v", "%#v", "%q"} {
		if got := fmt.Sprintf(verb, unwrapped); strings.Contains(got, secret) {
			t.Fatalf("unwrapped format %s leaked secret: %q", verb, got)
		}
	}

	var re *redactedError
	if !errors.As(red, &re) || re == nil {
		t.Fatalf("errors.As(red, **redactedError) failed: %v", red)
	}
	if re.Unwrap() == cause {
		t.Fatal("redactedError.Unwrap exposed raw cause")
	}
}

func TestRedactedErrorSafeUnwrapPreservesAs(t *testing.T) {
	cause := &redactTypedCause{text: "dial failed token=topsecret"}
	red := redactError(cause, "")
	var got *redactTypedCause
	if !errors.As(red, &got) || got != cause {
		t.Fatalf("errors.As classification through redaction failed: %v", red)
	}
	unwrapped := errors.Unwrap(red)
	if unwrapped == nil || unwrapped == cause {
		t.Fatalf("unexpected safe unwrap proxy: %v", unwrapped)
	}
	got = nil
	if !errors.As(unwrapped, &got) || got != cause {
		t.Fatalf("errors.As through safe unwrap proxy failed: %v", unwrapped)
	}
	if strings.Contains(unwrapped.Error(), "topsecret") {
		t.Fatalf("safe unwrap proxy leaked secret: %q", unwrapped.Error())
	}
}

func TestRedactedErrorSafeUnwrapNilBranches(t *testing.T) {
	var nilRed *redactedError
	if got := nilRed.Unwrap(); got != nil {
		t.Fatalf("nil redactedError Unwrap = %v, want nil", got)
	}
	if got := (&redactedError{msg: "redacted"}).Unwrap(); got != nil {
		t.Fatalf("redactedError without cause Unwrap = %v, want nil", got)
	}
}
