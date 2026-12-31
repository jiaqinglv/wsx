package logsample

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestPF10ASCIIHelpersAndSecurityMatching(t *testing.T) {
	if !isASCIIString("AUTH failed") {
		t.Fatal("ASCII string reported non-ASCII")
	}
	if isASCIIString("认证 failed") {
		t.Fatal("non-ASCII string reported ASCII")
	}

	if !asciiContainsFold("x", "") {
		t.Fatal("empty needle should match")
	}
	if !asciiContainsFold("AUTH Failed", "auth") {
		t.Fatal("case-insensitive ASCII match failed")
	}
	if asciiContainsFold("short", "longer") {
		t.Fatal("needle longer than haystack should not match")
	}
	if asciiContainsFold("plain", "auth") {
		t.Fatal("unrelated string should not match")
	}
	if asciiContainsFold("auxx", "auth") {
		t.Fatal("partial prefix mismatch should not match")
	}

	if !containsSecurityMarker("AUTH failed 认证") {
		t.Fatal("non-ASCII message with CJK marker should match")
	}
	if !containsSecurityMarker("日志 Security event") {
		t.Fatal("non-ASCII message with ASCII marker should match")
	}
	if containsSecurityMarker("日志 normal message") {
		t.Fatal("non-ASCII message without marker should not match")
	}
	if !containsSecurityMarker("TLS Required") {
		t.Fatal("ASCII message with TLS marker should match")
	}
	if containsSecurityMarker("plain message") {
		t.Fatal("ASCII message without marker should not match")
	}

	if !isSecurityAttrKey("SECURITY") {
		t.Fatal("uppercase ASCII security key should match")
	}
	if isSecurityAttrKey("securityx") {
		t.Fatal("longer ASCII key should not match")
	}
	if isSecurityAttrKey("securty") {
		t.Fatal("same-length ASCII mismatch should not match")
	}
	// U+0130 lowercases to ASCII "i", so the original ToLower-based matching
	// must still accept this key.
	if !isSecurityAttrKey("securİty") {
		t.Fatal("non-ASCII key lowercasing to security should match")
	}
	if isSecurityAttrKey("sécurité") {
		t.Fatal("unrelated non-ASCII key should not match")
	}

	r := slog.NewRecord(time.Time{}, slog.LevelInfo, "plain", 0)
	r.AddAttrs(slog.String("other", "v"), slog.Bool("SeCuRiTy", true))
	if !isSecurityRecord(r) {
		t.Fatal("mixed-case security attr should mark record")
	}
}

func TestPF10SecurityMatchingMatchesLegacySemantics(t *testing.T) {
	legacy := func(msg string, keys ...string) bool {
		lower := strings.ToLower(msg)
		for _, marker := range securityMarkers {
			if strings.Contains(lower, marker) {
				return true
			}
		}
		for _, key := range keys {
			if strings.ToLower(key) == "security" {
				return true
			}
		}
		return false
	}
	messages := []string{
		"plain", "AUTH", "tls Required", "Security", "认证", "未经过认证",
		"鉴权失败", "拒绝访问", "日志 Security", "日志 normal", "xAuthx",
		"K", "İ", "ſecurity", "sécurité",
	}
	for _, msg := range messages {
		r := slog.NewRecord(time.Time{}, slog.LevelInfo, msg, 0)
		if got, want := isSecurityRecord(r), legacy(msg); got != want {
			t.Fatalf("isSecurityRecord(%q) = %v, want %v", msg, got, want)
		}
	}
	keys := []string{"security", "SECURITY", "Security", "securityx", "securİty", "sécurité", "ſecurity"}
	for _, key := range keys {
		r := slog.NewRecord(time.Time{}, slog.LevelInfo, "plain", 0)
		r.AddAttrs(slog.Bool(key, true))
		if got, want := isSecurityRecord(r), legacy("plain", key); got != want {
			t.Fatalf("isSecurityRecord(key=%q) = %v, want %v", key, got, want)
		}
	}
}
