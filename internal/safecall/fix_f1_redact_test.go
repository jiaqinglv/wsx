package safecall

import (
	"errors"
	"strings"
	"testing"
)

func TestF1RedactStringAndBounds(t *testing.T) {
	raw := "dial wss://user:pass@example.com/ws/verylongtokenvalue?token=abc123 Authorization: Bearer secretBearer token=kvsecret"
	got := RedactString(raw)
	for _, secret := range []string{"pass", "verylongtokenvalue", "abc123", "secretBearer", "kvsecret"} {
		if strings.Contains(got, secret) {
			t.Fatalf("RedactString leaked %q: %q", secret, got)
		}
	}
	if !strings.Contains(got, "REDACTED") {
		t.Fatalf("RedactString missing REDACTED: %q", got)
	}

	long := strings.Repeat("a", 5000) + " token=tailsecret"
	got = RedactString(long)
	if strings.Contains(got, "tailsecret") {
		t.Fatalf("truncation leaked secret: %q", got)
	}
	if len(got) > maxLogTextBytes {
		t.Fatalf("truncated len = %d, want <= %d", len(got), maxLogTextBytes)
	}

	stack := []byte("goroutine 1 [running]:\n" + strings.Repeat("frame line token=stacksecret\n", 200))
	bounded := BoundStack(stack)
	if strings.Contains(bounded, "stacksecret") {
		t.Fatalf("BoundStack leaked secret: %q", bounded)
	}
	if lines := strings.Count(bounded, "\n"); lines > maxLogStackLines+2 {
		t.Fatalf("BoundStack lines = %d, want bounded near %d", lines, maxLogStackLines)
	}
	if len(bounded) > maxLogStackBytes+64 {
		t.Fatalf("BoundStack len = %d, want <= %d", len(bounded), maxLogStackBytes)
	}

	err := PanicToError(errors.New("Authorization: Bearer panic-secret"))
	if err == nil || strings.Contains(err.Error(), "panic-secret") {
		t.Fatalf("PanicToError leaked secret: %v", err)
	}
	if !strings.Contains(PanicToError("token=psecret").Error(), "REDACTED") {
		t.Fatalf("PanicToError string not redacted")
	}
}
