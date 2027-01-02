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

func TestClientErrorReportModeConfig(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.ClientErrorReportMode != "sync" {
		t.Fatalf("default client_error_report_mode = %q, want sync", cfg.ClientErrorReportMode)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default Validate: %v", err)
	}

	async := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportMode: "async"}
	async.ApplyDefaults()
	if async.ClientErrorReportMode != "async" {
		t.Fatalf("ApplyDefaults changed mode to %q", async.ClientErrorReportMode)
	}
	if err := async.Validate(); err != nil {
		t.Fatalf("async Validate: %v", err)
	}
	clone := async.Clone()
	if clone.ClientErrorReportMode != "async" {
		t.Fatalf("Clone lost client_error_report_mode: %q", clone.ClientErrorReportMode)
	}
	clone.ClientErrorReportMode = "sync"
	if async.ClientErrorReportMode != "async" {
		t.Fatal("Clone mutation leaked into source config")
	}

	raw := []byte(`{"addr":"127.0.0.1:0","client_error_report_mode":"async"}`)
	loaded := &WSConfig{}
	if err := json.Unmarshal(raw, loaded); err != nil {
		t.Fatalf("UnmarshalJSON: %v", err)
	}
	loaded.ApplyDefaults()
	data, err := json.Marshal(loaded)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if loaded.ClientErrorReportMode != "async" || !strings.Contains(string(data), `"client_error_report_mode":"async"`) {
		t.Fatalf("decoded mode = %q json=%s", loaded.ClientErrorReportMode, data)
	}

	bad := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportMode: "later"}
	err = bad.Validate()
	var werr *apierror.Error
	if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != ConfigErrorCodeClientErrorReportMode {
		t.Fatalf("invalid mode err = %+v", err)
	}
	path := filepath.Join(t.TempDir(), "bad-mode.json")
	if err := os.WriteFile(path, []byte(`{"addr":"127.0.0.1:0","client_error_report_mode":"later"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("LoadConfig accepted invalid client_error_report_mode")
	}
}
