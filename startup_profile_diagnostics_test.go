package ws

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

type startupProfileRecord struct {
	msg   string
	attrs map[string]any
	raw   slog.Record
}

type startupProfileHandler struct {
	mu      sync.Mutex
	records []startupProfileRecord
}

func (h *startupProfileHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *startupProfileHandler) Handle(_ context.Context, r slog.Record) error {
	rec := startupProfileRecord{
		msg:   r.Message,
		attrs: make(map[string]any),
		raw:   r.Clone(),
	}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *startupProfileHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *startupProfileHandler) WithGroup(string) slog.Handler      { return h }

func (h *startupProfileHandler) find(t *testing.T, msg string) startupProfileRecord {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rec := range h.records {
		if rec.msg == msg {
			return rec
		}
	}
	t.Fatalf("log record %q not found", msg)
	return startupProfileRecord{}
}

func startStartupProfileServer(t *testing.T, cfg *WSConfig, logger *slog.Logger) *Server {
	t.Helper()
	srv, err := NewServer(context.Background(), cfg, logger, nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return srv
}

func assertStartupProfileAttrs(t *testing.T, rec startupProfileRecord, want map[string]string) {
	t.Helper()
	for key, expected := range want {
		value, ok := rec.attrs[key]
		if !ok {
			t.Fatalf("missing log attr %q", key)
		}
		if got := fmt.Sprint(value); got != expected {
			t.Fatalf("log attr %q = %q, want %q", key, got, expected)
		}
	}
}

func TestStartupProfileDefaultConfigDiagnostics(t *testing.T) {
	handler := &startupProfileHandler{}
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	startStartupProfileServer(t, cfg, slog.New(handler))

	rec := handler.find(t, "server performance profile")
	assertStartupProfileAttrs(t, rec, map[string]string{
		"heartbeat_scan_mode":             "index",
		"server_clients_shards":           "16",
		"server_clients_shards_effective": "16",
		"space_broadcast_async_enabled":   "false",
		"shared_payload_single_charge":    "true",
		"writer_pool_enabled":             "false",
		"writer_pool_workers":             "4",
		"callback_control_enabled":        "false",
		"log_sample_enabled":              "false",
		"stop_notify_mode":                "sync",
		"profile":                         "default",
		"profile_diff":                    "none",
	})
}

func TestStartupProfileExplicitConfigDiagnostics(t *testing.T) {
	handler := &startupProfileHandler{}
	cfg := &WSConfig{
		Addr:                       "127.0.0.1:0",
		HeartbeatScanMode:          "index",
		ServerClientsShards:        16,
		SpaceBroadcastAsyncEnabled: true,
		SharedPayloadSingleCharge:  true,
		WriterPoolEnabled:          true,
		WriterPoolWorkers:          8,
		CallbackControlEnabled:     true,
		LogSampleEnabled:           true,
		StopNotifyMode:             "async",
	}
	startStartupProfileServer(t, cfg, slog.New(handler))

	rec := handler.find(t, "server performance profile")
	assertStartupProfileAttrs(t, rec, map[string]string{
		"heartbeat_scan_mode":             "index",
		"server_clients_shards":           "16",
		"server_clients_shards_effective": "16",
		"space_broadcast_async_enabled":   "true",
		"shared_payload_single_charge":    "true",
		"writer_pool_enabled":             "true",
		"writer_pool_workers":             "8",
		"callback_control_enabled":        "true",
		"log_sample_enabled":              "true",
		"stop_notify_mode":                "async",
		"profile":                         "custom",
		"profile_diff": "callback_control_enabled=true,log_sample_enabled=true," +
			"space_broadcast_async_enabled=true,stop_notify_mode=async,writer_pool_enabled=true," +
			"writer_pool_workers=8",
	})
}

func TestStartupProfileLogFormatStableAndNoSensitiveData(t *testing.T) {
	const sentinel = "sentinel-secret-never-log"
	handler := &startupProfileHandler{}
	cfg := &WSConfig{
		Addr:                       "127.0.0.1:0",
		EventNameWhitelist:         []string{sentinel},
		HeartbeatScanMode:          "",
		StopNotifyMode:             "",
		SpaceBroadcastAsyncEnabled: true,
	}
	startStartupProfileServer(t, cfg, slog.New(handler))

	rec := handler.find(t, "server performance profile")
	var buf bytes.Buffer
	textHandler := slog.NewTextHandler(&buf, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.String(slog.TimeKey, "T")
			}
			return a
		},
	})
	if err := textHandler.Handle(context.Background(), rec.raw); err != nil {
		t.Fatalf("render text log: %v", err)
	}
	line := buf.String()
	for _, token := range []string{
		`msg="server performance profile"`,
		"heartbeat_scan_mode=index",
		"server_clients_shards=16",
		"server_clients_shards_effective=16",
		"space_broadcast_async_enabled=true",
		"shared_payload_single_charge=true",
		"writer_pool_enabled=false",
		"writer_pool_workers=4",
		"callback_control_enabled=false",
		"log_sample_enabled=false",
		"stop_notify_mode=sync",
		"profile=custom",
		`profile_diff="space_broadcast_async_enabled=true"`,
	} {
		if !strings.Contains(line, token) {
			t.Fatalf("log line %q missing token %q", line, token)
		}
	}
	if strings.Contains(line, sentinel) {
		t.Fatalf("log line leaked non-profile config value: %q", line)
	}
	if len(rec.attrs) != 13 {
		t.Fatalf("startup profile attr count = %d, want 13 (fixed field set + log_keep): %v", len(rec.attrs), rec.attrs)
	}
}
