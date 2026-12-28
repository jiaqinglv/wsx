package safecall

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type coverageStringer struct{ s string }

func (s coverageStringer) String() string { return s.s }

func TestCoverageRedactEdges(t *testing.T) {
	if got := RedactString(""); got != "" {
		t.Fatalf("empty RedactString = %q", got)
	}
	// Unparseable URL triggers redactURL parse fallback.
	if got := redactRaw("http://[::1"); got == "" {
		t.Fatal("redactRaw invalid url returned empty")
	}
	// Long path segment and segment after marker for isSensitivePathSegment/segmentMarksFollowingSecret.
	url := "wss://example.com/" + strings.Repeat("a", 20) + "/token/abc/customsegment"
	got := RedactString(url)
	if strings.Contains(got, strings.Repeat("a", 20)) {
		t.Fatalf("url path not redacted: %q", got)
	}
	// truncateString short max branches.
	if got := truncateString("abcdef", 0); got != "abcdef" {
		t.Fatalf("truncate max 0 = %q", got)
	}
	if got := truncateString("abcdef", 2); got != "ab" {
		t.Fatalf("truncate max short = %q", got)
	}
	if got := truncateString("abcdef", 5); got != "ab..." {
		t.Fatalf("truncate max suffix = %q", got)
	}
	if got := truncateString(string([]byte{'a', 'b', 'c', 0x80, 'x', 'y', 'z'}), 6); got != "ab..." {
		t.Fatalf("truncate utf8 continuation = %q", got)
	}
	// redactError unchanged path and nil path.
	if redactError(nil) != nil {
		t.Fatal("redactError(nil) != nil")
	}
	if err := errors.New("plain"); redactError(err) != err {
		t.Fatal("redactError should return unchanged error")
	}
}

func TestCoverageSanitizeHelpers(t *testing.T) {
	raw := []any{
		"token=secret",
		[]byte("password=pw"),
		errors.New("Authorization: Bearer topsecret"),
		slog.String("k", "token=abc"),
		slog.StringValue("bearer xyz1234"),
		coverageStringer{s: "token=stringersecret"},
		coverageStringer{s: "plain"},
	}
	out := sanitizeLogArgs(raw)
	if len(out) != len(raw) {
		t.Fatalf("sanitizeLogArgs len = %d", len(out))
	}
	joined := fmt.Sprint(out)
	if strings.Contains(joined, "secret") || strings.Contains(joined, "topsecret") || strings.Contains(joined, "xyz1234") {
		t.Fatalf("sanitizeLogArgs leaked: %v", out)
	}
	if got := sanitizeLogArgs(nil); got != nil {
		t.Fatalf("sanitizeLogArgs(nil) = %v", got)
	}
	rs := &redactedStringer{msg: "redacted"}
	if rs.String() != "redacted" {
		t.Fatalf("redactedStringer.String = %q", rs.String())
	}

	rec := slog.NewRecord(time.Time{}, slog.LevelInfo, "token=recsecret", 0)
	rec.AddAttrs(
		slog.String("a", "token=attrsecret"),
		slog.Any("err", errors.New("password=errsecret")),
		slog.Any("any", "bearer anysecret"),
		slog.Any("raw", map[string]string{"x": "token=mapsecret"}),
		slog.Group("g", slog.String("k", "token=groupsecret")),
	)
	sanitized := sanitizeRecord(rec)
	if strings.Contains(sanitized.Message, "recsecret") {
		t.Fatalf("sanitizeRecord leaked message: %q", sanitized.Message)
	}
	var attrs []string
	sanitized.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, fmt.Sprint(a))
		return true
	})
	if strings.Contains(strings.Join(attrs, " "), "secret") {
		t.Fatalf("sanitizeRecord leaked attrs: %v", attrs)
	}

	// sanitizeValue generic default kind (int) and nil/error/string Any.
	if v := sanitizeValue(slog.IntValue(3)); v.Int64() != 3 {
		t.Fatalf("sanitizeValue int = %v", v)
	}
	if v := sanitizeValue(slog.AnyValue(nil)); v.Kind() != slog.KindString {
		t.Fatalf("sanitizeValue nil kind = %v", v.Kind())
	}
	if v := sanitizeValue(slog.AnyValue(map[string]string{"x": "token=valsecret"})); strings.Contains(v.String(), "valsecret") {
		t.Fatalf("sanitizeValue any leaked: %v", v)
	}
	if v := sanitizeValue(slog.AnyValue(errors.New("token=errsecret"))); strings.Contains(v.String(), "errsecret") {
		t.Fatalf("sanitizeValue error leaked: %v", v)
	}
	// KindGroup branch.
	grp := sanitizeValue(slog.GroupValue(slog.String("k", "token=grpsecret")))
	if strings.Contains(fmt.Sprint(grp), "grpsecret") {
		t.Fatalf("sanitizeValue group leaked: %v", grp)
	}
}
