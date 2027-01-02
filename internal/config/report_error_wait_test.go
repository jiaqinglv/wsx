package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx/internal/apierror"
)

func TestClientErrorReportWaitTimeoutConfig(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.ClientErrorReportWaitTimeoutMs != 500 {
		t.Fatalf("default client_error_report_wait_timeout_ms = %d, want 500", cfg.ClientErrorReportWaitTimeoutMs)
	}

	preserved := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: 125}
	preserved.ApplyDefaults()
	if preserved.ClientErrorReportWaitTimeoutMs != 125 {
		t.Fatalf("custom client_error_report_wait_timeout_ms rewritten to %d", preserved.ClientErrorReportWaitTimeoutMs)
	}

	for _, ms := range []int{0, 1, 500, 60000} {
		valid := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: ms}
		valid.ApplyDefaults()
		if err := valid.Validate(); err != nil {
			t.Fatalf("client_error_report_wait_timeout_ms=%d should validate: %v", ms, err)
		}
	}
	for _, ms := range []int{-1, 60001} {
		invalid := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: ms}
		err := invalid.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
			werr.Code != ConfigErrorCodeClientErrorReportWait || werr.Category != apierror.ErrorCategoryConfig {
			t.Fatalf("client_error_report_wait_timeout_ms=%d err=%+v want code %d", ms, werr, ConfigErrorCodeClientErrorReportWait)
		}
	}
	if ConfigErrorCodeClientErrorReportWait != apierror.ConfigErrorCodeClientErrorReportWait ||
		apierror.ConfigErrorCodeClientErrorReportWait != 1054 {
		t.Fatalf("ConfigErrorCodeClientErrorReportWait = %d / apierror=%d, want 1054",
			ConfigErrorCodeClientErrorReportWait, apierror.ConfigErrorCodeClientErrorReportWait)
	}

	orig := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: 321}
	clone := orig.Clone()
	if clone.ClientErrorReportWaitTimeoutMs != 321 {
		t.Fatalf("Clone lost client_error_report_wait_timeout_ms: %+v", clone)
	}
	clone.ClientErrorReportWaitTimeoutMs = 42
	if orig.ClientErrorReportWaitTimeoutMs != 321 {
		t.Fatalf("Clone mutation leaked into source: %+v", orig)
	}

	data, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if !strings.Contains(string(data), `"client_error_report_wait_timeout_ms":321`) {
		t.Fatalf("marshaled config missing field: %s", data)
	}
	var decoded WSConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if decoded.ClientErrorReportWaitTimeoutMs != 321 {
		t.Fatalf("unmarshal client_error_report_wait_timeout_ms = %d, want 321", decoded.ClientErrorReportWaitTimeoutMs)
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	loaded, err := LoadConfig(write("wait.json", `{"addr":"127.0.0.1:0","client_error_report_wait_timeout_ms":250}`))
	if err != nil || loaded.ClientErrorReportWaitTimeoutMs != 250 {
		t.Fatalf("LoadConfig custom wait timeout loaded=%+v err=%v", loaded, err)
	}
	defaulted, err := LoadConfig(write("wait-default.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || defaulted.ClientErrorReportWaitTimeoutMs != 500 {
		t.Fatalf("LoadConfig default wait timeout loaded=%+v err=%v", defaulted, err)
	}
	if _, err := LoadConfig(write("wait-bad.json", `{"addr":"127.0.0.1:0","client_error_report_wait_timeout_ms":-1}`)); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("LoadConfig negative wait timeout err=%v, want ErrConfigInvalid", err)
	}
	if _, err := LoadConfig(write("wait-large.json", `{"addr":"127.0.0.1:0","client_error_report_wait_timeout_ms":60001}`)); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("LoadConfig oversized wait timeout err=%v, want ErrConfigInvalid", err)
	}
}
