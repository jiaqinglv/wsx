package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOnConnectCombinedQuotaConfig(t *testing.T) {
	if (*WSConfig)(nil).OnConnectCombinedQuotaEnabled() {
		t.Fatal("nil config combined quota should be disabled")
	}
	defaulted := &WSConfig{Addr: "127.0.0.1:0"}
	if !defaulted.OnConnectCombinedQuotaEnabled() {
		t.Fatal("zero config combined quota should default enabled")
	}
	defaulted.ApplyDefaults()
	if !defaulted.OnConnectCombinedQuota || defaulted.OnConnectCombinedQuotaLegacy || !defaulted.OnConnectCombinedQuotaEnabled() {
		t.Fatalf("default on_connect_combined_quota = %v legacy=%v, want true/false", defaulted.OnConnectCombinedQuota, defaulted.OnConnectCombinedQuotaLegacy)
	}
	if err := defaulted.Validate(); err != nil {
		t.Fatalf("default config Validate: %v", err)
	}

	enabled := &WSConfig{Addr: "127.0.0.1:0", OnConnectCombinedQuota: true}
	enabled.ApplyDefaults()
	if !enabled.OnConnectCombinedQuota || !enabled.OnConnectCombinedQuotaEnabled() {
		t.Fatal("ApplyDefaults must preserve on_connect_combined_quota=true")
	}
	if err := enabled.Validate(); err != nil {
		t.Fatalf("enabled config Validate: %v", err)
	}

	legacy := &WSConfig{Addr: "127.0.0.1:0", OnConnectCombinedQuotaLegacy: true}
	legacy.ApplyDefaults()
	if legacy.OnConnectCombinedQuota || legacy.OnConnectCombinedQuotaEnabled() {
		t.Fatal("legacy billing must explicitly disable combined quota")
	}

	clone := enabled.Clone()
	if !clone.OnConnectCombinedQuota || !clone.OnConnectCombinedQuotaEnabled() {
		t.Fatal("Clone lost on_connect_combined_quota")
	}
	clone.OnConnectCombinedQuota = false
	if !enabled.OnConnectCombinedQuota {
		t.Fatal("Clone mutation leaked into source config")
	}

	data, err := json.Marshal(enabled)
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if !strings.Contains(string(data), `"on_connect_combined_quota":true`) {
		t.Fatalf("marshaled config missing on_connect_combined_quota: %s", data)
	}
	var decoded WSConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if !decoded.OnConnectCombinedQuota || !decoded.OnConnectCombinedQuotaEnabled() {
		t.Fatal("unmarshal lost on_connect_combined_quota")
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	loaded, err := LoadConfig(write("combined.json", `{"addr":"127.0.0.1:0","on_connect_combined_quota":true}`))
	if err != nil || !loaded.OnConnectCombinedQuota || !loaded.OnConnectCombinedQuotaEnabled() {
		t.Fatalf("LoadConfig combined loaded=%+v err=%v", loaded, err)
	}
	disabled, err := LoadConfig(write("combined-off.json", `{"addr":"127.0.0.1:0","on_connect_combined_quota":false}`))
	if err != nil || disabled.OnConnectCombinedQuota || disabled.OnConnectCombinedQuotaEnabled() {
		t.Fatalf("LoadConfig explicit false loaded=%+v err=%v", disabled, err)
	}
	defaultLoaded, err := LoadConfig(write("combined-default.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || !defaultLoaded.OnConnectCombinedQuota || !defaultLoaded.OnConnectCombinedQuotaEnabled() {
		t.Fatalf("LoadConfig default loaded=%+v err=%v", defaultLoaded, err)
	}
}
