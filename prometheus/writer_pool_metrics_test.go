package prometheus

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx"
)

func TestWriterPoolMetricsOptIn(t *testing.T) {
	stats := ws.ServerStats{
		WriterPoolMode:               "pool",
		WriterPoolEnabled:            true,
		WriterPoolWorkers:            2,
		WriterPoolBusyWorkers:        3,
		WriterPoolPendingClients:     4,
		WriterPoolActiveClients:      5,
		WriterPoolOverflowWorkers:    6,
		WriterPoolWakes:              7,
		WriterPoolCoalescedWakes:     8,
		WriterPoolWrites:             9,
		WriterPoolWriteNanos:         10,
		WriterPoolWriteMaxNanos:      11,
		WriterPoolWriteP50Nanos:      12,
		WriterPoolWriteP95Nanos:      13,
		WriterPoolWriteP99Nanos:      14,
		WriterPoolWaitNanos:          15,
		WriterPoolWaitMaxNanos:       16,
		WriterPoolWaitP50Nanos:       17,
		WriterPoolWaitP95Nanos:       18,
		WriterPoolWaitP99Nanos:       19,
		WriterPoolWriteErrors:        20,
		WriterPoolWriteCloseErrors:   21,
		WriterPoolWriteTimeouts:      22,
		WriterPoolPanics:             23,
		WriterPoolDrainTimeouts:      24,
		WriterPoolForceClosed:        25,
		WriterPoolBatchRequeues:      26,
		WriterPoolSlowWriters:        27,
		SpaceManagerShadowMismatches: 28,
	}

	defaultText := MetricsText(stats)
	rec := httptest.NewRecorder()
	Handler(fakeSource{stats: stats}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Body.String() != defaultText {
		t.Fatal("Handler output differs from MetricsText")
	}
	for _, forbidden := range []string{"writer_pool", "space_manager_shadow"} {
		if strings.Contains(defaultText, forbidden) {
			t.Fatalf("default output must not contain %q:\n%s", forbidden, defaultText)
		}
	}

	text := WriterPoolMetricsText(stats)
	values, types := parseMetrics(t, text)
	want := map[string]string{
		"ws_server_writer_pool_enabled":                   "1",
		"ws_server_writer_pool_workers":                   "2",
		"ws_server_writer_pool_busy_workers":              "3",
		"ws_server_writer_pool_pending_clients":           "4",
		"ws_server_writer_pool_active_clients":            "5",
		"ws_server_writer_pool_overflow_workers":          "6",
		"ws_server_writer_pool_wakes_total":               "7",
		"ws_server_writer_pool_coalesced_wakes_total":     "8",
		"ws_server_writer_pool_writes_total":              "9",
		"ws_server_writer_pool_write_nanoseconds_total":   "10",
		"ws_server_writer_pool_write_max_nanoseconds":     "11",
		"ws_server_writer_pool_write_p50_nanoseconds":     "12",
		"ws_server_writer_pool_write_p95_nanoseconds":     "13",
		"ws_server_writer_pool_write_p99_nanoseconds":     "14",
		"ws_server_writer_pool_wait_nanoseconds_total":    "15",
		"ws_server_writer_pool_wait_max_nanoseconds":      "16",
		"ws_server_writer_pool_wait_p50_nanoseconds":      "17",
		"ws_server_writer_pool_wait_p95_nanoseconds":      "18",
		"ws_server_writer_pool_wait_p99_nanoseconds":      "19",
		"ws_server_writer_pool_write_errors_total":        "20",
		"ws_server_writer_pool_write_close_errors_total":  "21",
		"ws_server_writer_pool_write_timeouts_total":      "22",
		"ws_server_writer_pool_panics_total":              "23",
		"ws_server_writer_pool_drain_timeouts_total":      "24",
		"ws_server_writer_pool_force_closed_total":        "25",
		"ws_server_writer_pool_batch_requeues_total":      "26",
		"ws_server_writer_pool_slow_writers_total":        "27",
		"ws_server_space_manager_shadow_mismatches_total": "28",
	}
	if len(values) != len(want) {
		t.Fatalf("got %d metrics, want %d:\n%s", len(values), len(want), text)
	}
	for name, w := range want {
		if got := values[name]; got != w {
			t.Errorf("%s = %q, want %q", name, got, w)
		}
	}
	for name, got := range types {
		wantType := "counter"
		if !strings.HasSuffix(name, "_total") {
			wantType = "gauge"
		}
		if got != wantType {
			t.Errorf("%s type = %q, want %q", name, got, wantType)
		}
	}
	if types["ws_server_writer_pool_enabled"] != "gauge" {
		t.Errorf("writer pool enabled type = %q, want gauge", types["ws_server_writer_pool_enabled"])
	}

	if a, b := WriterPoolMetricsText(stats), WriterPoolMetricsText(stats); a != b {
		t.Fatal("WriterPoolMetricsText output is not deterministic")
	}
	var buf bytes.Buffer
	if err := WriteWriterPoolMetrics(&buf, stats); err != nil {
		t.Fatalf("WriteWriterPoolMetrics error: %v", err)
	}
	if buf.String() != text {
		t.Fatal("WriteWriterPoolMetrics differs from WriterPoolMetricsText")
	}
}

func TestWriterPoolMetricsZeroStats(t *testing.T) {
	stats := ws.ServerStats{WriterPoolMode: "pool"}
	text := WriterPoolMetricsText(stats)
	values, _ := parseMetrics(t, text)
	if len(values) != len(writerPoolMetrics) {
		t.Fatalf("got %d metrics, want %d", len(values), len(writerPoolMetrics))
	}
	for name, v := range values {
		if v != "0" {
			t.Errorf("%s = %q, want 0", name, v)
		}
	}
	if a, b := WriterPoolMetricsText(ws.ServerStats{}), text; a != b {
		t.Fatal("WriterPoolMode string must not affect exported values")
	}
}

func TestWriteWriterPoolMetricsWriterErrors(t *testing.T) {
	sentinel := errors.New("writer pool write failed")
	if err := WriteWriterPoolMetrics(errWriter{err: sentinel}, ws.ServerStats{}); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	if err := WriteWriterPoolMetrics(shortWriter{}, ws.ServerStats{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write err = %v, want io.ErrShortWrite", err)
	}
}
