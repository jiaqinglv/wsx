package prometheus

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx"
)

type fakeSource struct {
	stats ws.ServerStats
}

func (f fakeSource) Stats() ws.ServerStats { return f.stats }

type errWriter struct {
	err error
}

func (e errWriter) Write([]byte) (int, error) { return 0, e.err }

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

func fullStats() ws.ServerStats {
	return ws.ServerStats{
		State:                               7,
		Clients:                             1,
		PendingConnections:                  2,
		Spaces:                              3,
		GlobalQueuedBytes:                   4,
		OnConnectActive:                     5,
		OnConnectResidual:                   6,
		OnConnectTimeouts:                   7,
		AuthResidual:                        8,
		AuthTimeouts:                        9,
		ClosingClients:                      10,
		Stopping:                            true,
		HeartbeatScans:                      11,
		HeartbeatTimeouts:                   12,
		HeartbeatScanNanos:                  13,
		HeartbeatCloseDispatch:              14,
		StopCloseDurationNanos:              15,
		StopDurationNanos:                   16,
		StopRemainingClients:                17,
		BudgetAnomalies:                     18,
		ForceSettledEntries:                 19,
		StopAttempts:                        20,
		StopLastErrorStage:                  "stage",
		StopHeartbeatNanos:                  21,
		StopInFlightNanos:                   22,
		StopHTTPShutdownNanos:               23,
		StopWaitGroupNanos:                  24,
		StopReleaseTaskNanos:                25,
		StopClearSpacesNanos:                26,
		ClosingClientsRunning:               27,
		ClosingClientsQueued:                28,
		BudgetMode:                          "logical",
		SharedFramesActive:                  29,
		SharedFrameBytes:                    30,
		FrameBudgetReserves:                 31,
		FrameBudgetReleases:                 32,
		HeartbeatScanMode:                   "index",
		HeartbeatScanShards:                 33,
		HeartbeatIndexTracked:               34,
		HeartbeatIndexCompat:                35,
		HeartbeatIndexBuckets:               36,
		HeartbeatIndexDue:                   37,
		HeartbeatIndexRearms:                38,
		HeartbeatIndexRebuilds:              39,
		HeartbeatIndexFallbacks:             40,
		HeartbeatIndexStale:                 41,
		HeartbeatShadowChecks:               42,
		HeartbeatShadowMismatches:           43,
		HeartbeatIndexBlocked:               true,
		HeartbeatShadowQualified:            true,
		StopNotifyMode:                      "async",
		StopNotifyWorkers:                   44,
		StopNotifyQueueDepth:                45,
		StopNotifyQueueFull:                 46,
		StopNotifyDropped:                   47,
		StopNotifyPanics:                    48,
		StopCallbacksPending:                49,
		StopCallbackWaitTimeout:             50,
		SpaceBroadcastQueueDepth:            51,
		SpaceBroadcastQueueBytes:            52,
		SpaceBroadcastActiveSpaces:          53,
		SpaceBroadcastActiveTasks:           54,
		SpaceBroadcastEnqueued:              55,
		SpaceBroadcastRejected:              56,
		SpaceBroadcastQueueFull:             57,
		SpaceBroadcastCanceled:              58,
		SpaceBroadcastCompleted:             59,
		SpaceBroadcastFailed:                60,
		SpaceBroadcastDeleted:               61,
		SpaceBroadcastAuthActive:            62,
		SpaceBroadcastAuthResidual:          63,
		SpaceBroadcastAuthTimeouts:          64,
		SpaceBroadcastAuthCapacityExhausted: 65,
		SpaceBroadcastAuthRejected:          66,
	}
}

func parseMetrics(t *testing.T, text string) (map[string]string, map[string]string) {
	t.Helper()
	return parseMetricsWithPrefix(t, text, "ws_server_")
}

func parseMetricsWithPrefix(t *testing.T, text, prefix string) (map[string]string, map[string]string) {
	t.Helper()
	values := make(map[string]string)
	types := make(map[string]string)
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if !strings.HasSuffix(text, "\n") {
		t.Fatalf("output missing trailing newline")
	}
	if strings.HasSuffix(strings.TrimSuffix(text, "\n"), "\n") {
		t.Fatalf("output has more than one trailing newline")
	}
	if strings.Contains(text, "{") || strings.Contains(text, "}") {
		t.Fatalf("output contains labels: %q", text)
	}
	for i := 0; i < len(lines); i += 3 {
		if i+2 >= len(lines) {
			t.Fatalf("incomplete metric block at line %d", i)
		}
		help := lines[i]
		typ := lines[i+1]
		sample := lines[i+2]
		if !strings.HasPrefix(help, "# HELP ") {
			t.Fatalf("expected HELP line, got %q", help)
		}
		if !strings.HasPrefix(typ, "# TYPE ") {
			t.Fatalf("expected TYPE line, got %q", typ)
		}
		helpParts := strings.SplitN(strings.TrimPrefix(help, "# HELP "), " ", 2)
		if len(helpParts) != 2 || helpParts[0] == "" || helpParts[1] == "" {
			t.Fatalf("bad HELP line %q", help)
		}
		name := helpParts[0]
		if !strings.HasPrefix(name, prefix) {
			t.Fatalf("metric %q lacks prefix %q", name, prefix)
		}
		typeParts := strings.SplitN(strings.TrimPrefix(typ, "# TYPE "), " ", 2)
		if len(typeParts) != 2 || typeParts[0] != name {
			t.Fatalf("TYPE line %q does not match metric %q", typ, name)
		}
		if typeParts[1] != "gauge" && typeParts[1] != "counter" {
			t.Fatalf("unexpected type %q", typeParts[1])
		}
		types[name] = typeParts[1]
		sampleParts := strings.SplitN(sample, " ", 2)
		if len(sampleParts) != 2 || sampleParts[0] != name {
			t.Fatalf("bad sample line %q for %s", sample, name)
		}
		values[name] = sampleParts[1]
	}
	return values, types
}

func TestZeroStats(t *testing.T) {
	text := MetricsText(ws.ServerStats{})
	values, types := parseMetrics(t, text)
	if len(values) != len(metrics) {
		t.Fatalf("got %d metrics, want %d", len(values), len(metrics))
	}
	for name, v := range values {
		if v != "0" {
			t.Errorf("%s = %q, want 0", name, v)
		}
	}
	if types["ws_server_stopping"] != "gauge" {
		t.Errorf("ws_server_stopping type = %q", types["ws_server_stopping"])
	}
	if types["ws_server_heartbeat_scans_total"] != "counter" {
		t.Errorf("heartbeat scans type = %q", types["ws_server_heartbeat_scans_total"])
	}
}

func TestValueMapping(t *testing.T) {
	stats := fullStats()
	text := MetricsText(stats)
	values, _ := parseMetrics(t, text)
	want := map[string]string{
		"ws_server_clients":                                       "1",
		"ws_server_pending_connections":                           "2",
		"ws_server_spaces":                                        "3",
		"ws_server_global_queued_bytes":                           "4",
		"ws_server_on_connect_active":                             "5",
		"ws_server_on_connect_residual":                           "6",
		"ws_server_on_connect_timeouts_total":                     "7",
		"ws_server_auth_residual":                                 "8",
		"ws_server_auth_timeouts_total":                           "9",
		"ws_server_closing_clients":                               "10",
		"ws_server_stopping":                                      "1",
		"ws_server_heartbeat_scans_total":                         "11",
		"ws_server_heartbeat_timeouts_total":                      "12",
		"ws_server_heartbeat_scan_nanoseconds":                    "13",
		"ws_server_heartbeat_close_dispatch_total":                "14",
		"ws_server_stop_close_duration_nanoseconds":               "15",
		"ws_server_stop_duration_nanoseconds":                     "16",
		"ws_server_stop_remaining_clients":                        "17",
		"ws_server_budget_anomalies_total":                        "18",
		"ws_server_force_settled_entries_total":                   "19",
		"ws_server_stop_attempts_total":                           "20",
		"ws_server_stop_heartbeat_nanoseconds":                    "21",
		"ws_server_stop_inflight_nanoseconds":                     "22",
		"ws_server_stop_http_shutdown_nanoseconds":                "23",
		"ws_server_stop_wait_group_nanoseconds":                   "24",
		"ws_server_stop_release_task_nanoseconds":                 "25",
		"ws_server_stop_clear_spaces_nanoseconds":                 "26",
		"ws_server_closing_clients_running":                       "27",
		"ws_server_closing_clients_queued":                        "28",
		"ws_server_shared_frames_active":                          "29",
		"ws_server_shared_frame_bytes":                            "30",
		"ws_server_frame_budget_reserves_total":                   "31",
		"ws_server_frame_budget_releases_total":                   "32",
		"ws_server_heartbeat_scan_shards":                         "33",
		"ws_server_heartbeat_index_tracked":                       "34",
		"ws_server_heartbeat_index_compat":                        "35",
		"ws_server_heartbeat_index_buckets":                       "36",
		"ws_server_heartbeat_index_due_total":                     "37",
		"ws_server_heartbeat_index_rearms_total":                  "38",
		"ws_server_heartbeat_index_rebuilds_total":                "39",
		"ws_server_heartbeat_index_fallbacks_total":               "40",
		"ws_server_heartbeat_index_stale_total":                   "41",
		"ws_server_heartbeat_shadow_checks_total":                 "42",
		"ws_server_heartbeat_shadow_mismatches_total":             "43",
		"ws_server_heartbeat_index_blocked":                       "1",
		"ws_server_heartbeat_shadow_qualified":                    "1",
		"ws_server_stop_notify_workers":                           "44",
		"ws_server_stop_notify_queue_depth":                       "45",
		"ws_server_stop_notify_queue_full_total":                  "46",
		"ws_server_stop_notify_dropped_total":                     "47",
		"ws_server_stop_notify_panics_total":                      "48",
		"ws_server_stop_callbacks_pending":                        "49",
		"ws_server_stop_callback_wait_timeout_total":              "50",
		"ws_server_space_broadcast_queue_depth":                   "51",
		"ws_server_space_broadcast_queue_bytes":                   "52",
		"ws_server_space_broadcast_active_spaces":                 "53",
		"ws_server_space_broadcast_active_tasks":                  "54",
		"ws_server_space_broadcast_enqueued_total":                "55",
		"ws_server_space_broadcast_rejected_total":                "56",
		"ws_server_space_broadcast_queue_full_total":              "57",
		"ws_server_space_broadcast_canceled_total":                "58",
		"ws_server_space_broadcast_completed_total":               "59",
		"ws_server_space_broadcast_failed_total":                  "60",
		"ws_server_space_broadcast_deleted_total":                 "61",
		"ws_server_space_broadcast_auth_active":                   "62",
		"ws_server_space_broadcast_auth_residual":                 "63",
		"ws_server_space_broadcast_auth_timeouts_total":           "64",
		"ws_server_space_broadcast_auth_capacity_exhausted_total": "65",
		"ws_server_space_broadcast_auth_rejected_total":           "66",
	}
	if len(want) != len(metrics) {
		t.Fatalf("want map has %d entries, metrics has %d", len(want), len(metrics))
	}
	for name, w := range want {
		if got := values[name]; got != w {
			t.Errorf("%s = %q, want %q", name, got, w)
		}
	}
	if strings.Contains(text, "stage") || strings.Contains(text, "logical") || strings.Contains(text, "async") {
		t.Errorf("string/enum fields should not be exported: %q", text)
	}
}

func TestDeterministicOutput(t *testing.T) {
	stats := fullStats()
	a := MetricsText(stats)
	b := MetricsText(stats)
	if a != b {
		t.Fatal("MetricsText output is not deterministic")
	}
	var buf bytes.Buffer
	if err := WriteMetrics(&buf, stats); err != nil {
		t.Fatalf("WriteMetrics error: %v", err)
	}
	if buf.String() != a {
		t.Fatal("WriteMetrics differs from MetricsText")
	}
}

func TestWriteMetricsWriterErrors(t *testing.T) {
	sentinel := errors.New("boom")
	if err := WriteMetrics(errWriter{err: sentinel}, fullStats()); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	if err := WriteMetrics(shortWriter{}, fullStats()); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write err = %v, want io.ErrShortWrite", err)
	}
}

func TestHandlerGet(t *testing.T) {
	src := fakeSource{stats: ws.ServerStats{Clients: 3, Spaces: 2, Stopping: true}}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	Handler(src).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	body := rec.Body.String()
	if body != MetricsText(src.stats) {
		t.Fatalf("body mismatch")
	}
	if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("Content-Length = %q, want %d", rec.Header().Get("Content-Length"), len(body))
	}
}

func TestHandlerHead(t *testing.T) {
	src := fakeSource{stats: ws.ServerStats{Clients: 3}}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodHead, "/", nil)
	Handler(src).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD returned body of length %d", rec.Body.Len())
	}
	body := MetricsText(src.stats)
	if rec.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("Content-Length = %q, want %d", rec.Header().Get("Content-Length"), len(body))
	}
}

func TestHandlerMethodNotAllowed(t *testing.T) {
	src := fakeSource{stats: ws.ServerStats{Clients: 3}}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/", nil)
		Handler(src).ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
			t.Errorf("%s Allow = %q", method, got)
		}
	}
}

func TestHandlerNilSource(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/anything", nil)
		Handler(nil).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", method, rec.Code)
		}
		body := MetricsText(ws.ServerStats{})
		if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
			t.Fatalf("%s Content-Length mismatch", method)
		}
		if method == http.MethodGet && rec.Body.String() != body {
			t.Fatalf("GET nil source body mismatch")
		}
		if method == http.MethodHead && rec.Body.Len() != 0 {
			t.Fatalf("HEAD nil source body non-empty")
		}
	}
}

func TestHandlerRealServerSource(t *testing.T) {
	// Ensure *ws.Server satisfies StatsSource at compile time.
	var _ StatsSource = (*ws.Server)(nil)
	var srv *ws.Server
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	Handler(srv).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Body.String() != MetricsText(ws.ServerStats{}) {
		t.Fatalf("nil *ws.Server body mismatch")
	}
}

type fakeClientSource struct {
	stats ws.ClientStats
}

func (f fakeClientSource) Stats() ws.ClientStats { return f.stats }

func fullClientStats() ws.ClientStats {
	return ws.ClientStats{
		Status:                ws.CONNECTED,
		Authenticated:         true,
		QueuedBytes:           1,
		DroppedMessages:       2,
		ConsecutiveDrops:      3,
		DroppedErrors:         4,
		DropErrorReports:      5,
		SuppressedDropReports: 6,
		ReportTimeouts:        7,
		ReportQueueDropped:    8,
		BudgetAnomalies:       9,
		ForceSettledEntries:   10,
		MalformedFrames:       11,
		OnClosedRunning:       true,
		CloseDone:             true,
	}
}

func TestClientZeroStats(t *testing.T) {
	text := ClientMetricsText(ws.ClientStats{})
	values, types := parseMetricsWithPrefix(t, text, "ws_client_")
	if len(values) != len(clientMetrics) {
		t.Fatalf("got %d metrics, want %d", len(values), len(clientMetrics))
	}
	for name, v := range values {
		if v != "0" {
			t.Errorf("%s = %q, want 0", name, v)
		}
	}
	if types["ws_client_authenticated"] != "gauge" {
		t.Errorf("ws_client_authenticated type = %q", types["ws_client_authenticated"])
	}
	if types["ws_client_dropped_messages_total"] != "counter" {
		t.Errorf("ws_client_dropped_messages_total type = %q", types["ws_client_dropped_messages_total"])
	}
	if strings.Contains(text, "status") {
		t.Errorf("Status enum field should not be exported: %q", text)
	}
}

func TestClientValueMapping(t *testing.T) {
	stats := fullClientStats()
	text := ClientMetricsText(stats)
	values, types := parseMetricsWithPrefix(t, text, "ws_client_")
	want := map[string]string{
		"ws_client_authenticated":                 "1",
		"ws_client_queued_bytes":                  "1",
		"ws_client_dropped_messages_total":        "2",
		"ws_client_consecutive_drops":             "3",
		"ws_client_dropped_errors_total":          "4",
		"ws_client_drop_error_reports_total":      "5",
		"ws_client_suppressed_drop_reports_total": "6",
		"ws_client_report_timeouts_total":         "7",
		"ws_client_report_queue_dropped_total":    "8",
		"ws_client_budget_anomalies_total":        "9",
		"ws_client_force_settled_entries_total":   "10",
		"ws_client_malformed_frames_total":        "11",
		"ws_client_on_closed_running":             "1",
		"ws_client_close_done":                    "1",
	}
	if len(want) != len(clientMetrics) {
		t.Fatalf("want map has %d entries, clientMetrics has %d", len(want), len(clientMetrics))
	}
	for name, w := range want {
		if got := values[name]; got != w {
			t.Errorf("%s = %q, want %q", name, got, w)
		}
	}
	wantTypes := map[string]string{
		"ws_client_authenticated":                 "gauge",
		"ws_client_queued_bytes":                  "gauge",
		"ws_client_dropped_messages_total":        "counter",
		"ws_client_consecutive_drops":             "gauge",
		"ws_client_dropped_errors_total":          "counter",
		"ws_client_drop_error_reports_total":      "counter",
		"ws_client_suppressed_drop_reports_total": "counter",
		"ws_client_report_timeouts_total":         "counter",
		"ws_client_report_queue_dropped_total":    "counter",
		"ws_client_budget_anomalies_total":        "counter",
		"ws_client_force_settled_entries_total":   "counter",
		"ws_client_malformed_frames_total":        "counter",
		"ws_client_on_closed_running":             "gauge",
		"ws_client_close_done":                    "gauge",
	}
	for name, wantType := range wantTypes {
		if got := types[name]; got != wantType {
			t.Errorf("%s type = %q, want %q", name, got, wantType)
		}
	}
	if strings.Contains(text, "CONNECTED") {
		t.Errorf("Status enum field should not be exported: %q", text)
	}
}

func TestClientDeterministicOutputAndOrder(t *testing.T) {
	stats := fullClientStats()
	a := ClientMetricsText(stats)
	b := ClientMetricsText(stats)
	if a != b {
		t.Fatal("ClientMetricsText output is not deterministic")
	}
	var buf bytes.Buffer
	if err := WriteClientMetrics(&buf, stats); err != nil {
		t.Fatalf("WriteClientMetrics error: %v", err)
	}
	if buf.String() != a {
		t.Fatal("WriteClientMetrics differs from ClientMetricsText")
	}
	lines := strings.Split(strings.TrimSuffix(a, "\n"), "\n")
	if len(lines) != len(clientMetrics)*3 {
		t.Fatalf("got %d lines, want %d", len(lines), len(clientMetrics)*3)
	}
	for i, m := range clientMetrics {
		sample := lines[i*3+2]
		if !strings.HasPrefix(sample, m.name+" ") {
			t.Fatalf("metric %d = %q, want %q", i, sample, m.name)
		}
	}
}

func TestClientWriteMetricsWriterErrors(t *testing.T) {
	sentinel := errors.New("boom")
	if err := WriteClientMetrics(errWriter{err: sentinel}, fullClientStats()); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	if err := WriteClientMetrics(shortWriter{}, fullClientStats()); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write err = %v, want io.ErrShortWrite", err)
	}
}

func TestClientHandlerGet(t *testing.T) {
	src := fakeClientSource{stats: ws.ClientStats{
		Authenticated:    true,
		QueuedBytes:      3,
		DroppedMessages:  2,
		ConsecutiveDrops: 1,
		CloseDone:        true,
	}}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/client-metrics/any/path", nil)
	ClientHandler(src).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	body := rec.Body.String()
	if body != ClientMetricsText(src.stats) {
		t.Fatalf("body mismatch")
	}
	if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("Content-Length = %q, want %d", rec.Header().Get("Content-Length"), len(body))
	}
}

func TestClientHandlerHead(t *testing.T) {
	src := fakeClientSource{stats: ws.ClientStats{QueuedBytes: 3}}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodHead, "/", nil)
	ClientHandler(src).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD returned body of length %d", rec.Body.Len())
	}
	body := ClientMetricsText(src.stats)
	if rec.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("Content-Length = %q, want %d", rec.Header().Get("Content-Length"), len(body))
	}
}

func TestClientHandlerMethodNotAllowed(t *testing.T) {
	src := fakeClientSource{stats: ws.ClientStats{QueuedBytes: 3}}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/", nil)
		ClientHandler(src).ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
			t.Errorf("%s Allow = %q", method, got)
		}
	}
}

func TestClientHandlerNilSource(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/anything", nil)
		ClientHandler(nil).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", method, rec.Code)
		}
		body := ClientMetricsText(ws.ClientStats{})
		if rec.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
			t.Fatalf("%s Content-Length mismatch", method)
		}
		if method == http.MethodGet && rec.Body.String() != body {
			t.Fatalf("GET nil source body mismatch")
		}
		if method == http.MethodHead && rec.Body.Len() != 0 {
			t.Fatalf("HEAD nil source body non-empty")
		}
	}
}

func TestClientHandlerRealClientAndTypedNilSource(t *testing.T) {
	// Ensure *ws.Client satisfies ClientStatsSource at compile time.
	var _ ClientStatsSource = (*ws.Client)(nil)
	var c *ws.Client
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/", nil)
		ClientHandler(c).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", method, rec.Code)
		}
		if method == http.MethodGet && rec.Body.String() != ClientMetricsText(ws.ClientStats{}) {
			t.Fatalf("nil *ws.Client body mismatch")
		}
		if method == http.MethodHead && rec.Body.Len() != 0 {
			t.Fatalf("HEAD typed-nil source body non-empty")
		}
	}
}
