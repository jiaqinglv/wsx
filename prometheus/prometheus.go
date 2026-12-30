// Package prometheus provides an opt-in, dependency-free Prometheus text
// exposition exporter for ws.ServerStats and ws.ClientStats.
//
// The package does not register any routes or metrics with a global registry.
// Callers mount Handler / ClientHandler wherever they expose metrics, or call
// WriteMetrics / MetricsText / WriteClientMetrics / ClientMetricsText directly.
//
// # API
//
// type StatsSource interface { Stats() ws.ServerStats }
// type ClientStatsSource interface { Stats() ws.ClientStats }
//
// *ws.Server satisfies StatsSource, and *ws.Client satisfies
// ClientStatsSource. Tests and custom wrappers can supply any implementation.
//
// Handler(source StatsSource) http.Handler serves the Prometheus text
// exposition format (version 0.0.4) at any path (the handler is intended to
// be mounted, so it does not inspect the request path). GET returns 200 with
// the metric body; HEAD returns 200 with the same headers and Content-Length
// but no body; any other method returns 405 Method Not Allowed with an Allow
// header containing "GET, HEAD". A nil source is treated as an all-zero
// snapshot rather than panicking or failing. ClientHandler has the same
// GET/HEAD/405, nil-source and path-agnostic semantics for ClientStatsSource.
//
// WriteMetrics(w io.Writer, stats ws.ServerStats) error writes deterministic
// metric text with one # HELP line and one # TYPE line per metric, in a fixed
// order, and exactly one trailing newline. Writer errors are returned. No
// labels are emitted, avoiding high-cardinality user/space/URL labels.
//
// MetricsText(stats ws.ServerStats) string is a convenience wrapper around
// WriteMetrics into a buffer.
//
// CallbackMetricsText(stats ws.ServerStats) string and
// WriteCallbackMetrics(w io.Writer, stats ws.ServerStats) error are opt-in
// expositions for the ServerStats.Callback* fields. Like
// BroadcastMetricsText/WriteBroadcastMetrics they are not auto-registered and
// do not change the default MetricsText/Handler output.
//
// WriteClientMetrics(w io.Writer, stats ws.ClientStats) error and
// ClientMetricsText(stats ws.ClientStats) string provide the same
// deterministic, label-free exposition for client stats with writer errors
// and short writes propagated.
//
// # Metric subset
//
// The server mapping below is a deliberately frozen minimal subset of the
// numeric and boolean fields of ws.ServerStats. String and enum fields (State,
// StopLastErrorStage, BudgetMode, HeartbeatScanMode, StopNotifyMode) are
// intentionally omitted from this baseline. Boolean fields are mapped to 1
// (true) or 0 (false). All metric names use the ws_server_ prefix and
// snake_case. Counters (monotonically increasing event/total counts) are
// typed "counter"; current values, residuals, durations and modes are typed
// "gauge". New fields added to ws.ServerStats must be mapped explicitly and
// are not exported automatically.
//
// The client mapping is likewise a frozen minimal baseline covering every
// numeric and boolean field of ws.ClientStats with the ws_client_ prefix.
// The Status enum field is intentionally omitted. Authenticated,
// OnClosedRunning and CloseDone are boolean gauges (1 true / 0 false);
// QueuedBytes and ConsecutiveDrops are current-value gauges; all remaining
// counts (DroppedMessages, DroppedErrors, DropErrorReports,
// SuppressedDropReports, ReportTimeouts, ReportQueueDropped, BudgetAnomalies,
// ForceSettledEntries, MalformedFrames) are monotonic counters. New fields
// added to ws.ClientStats must be mapped explicitly and are not exported
// automatically.
package prometheus

import (
	"bytes"
	"io"
	"net/http"
	"strconv"

	"github.com/jiaqinglv/wsx"
)

// StatsSource is any value that can provide a ServerStats snapshot.
// *ws.Server implements this interface.
type StatsSource interface {
	// Stats 返回服务端指标快照。
	Stats() ws.ServerStats
}

// ClientStatsSource is any value that can provide a ClientStats snapshot.
// *ws.Client implements this interface.
type ClientStatsSource interface {
	// Stats 返回客户端指标快照。
	Stats() ws.ClientStats
}

const contentType = "text/plain; version=0.0.4; charset=utf-8"

// metricKind 标识指标类型（gauge/counter）。
type metricKind int

const (
	gauge metricKind = iota
	counter
)

// String 返回指标类型名称（counter/gauge）。
func (k metricKind) String() string {
	if k == counter {
		return "counter"
	}
	return "gauge"
}

// metric 是服务端指标描述与取值函数。
type metric struct {
	name  string
	help  string
	kind  metricKind
	value func(ws.ServerStats) string
}

// clientMetric 是客户端指标描述与取值函数。
type clientMetric struct {
	name  string
	help  string
	kind  metricKind
	value func(ws.ClientStats) string
}

// intValue 将 int 指标字段格式化为字符串的函数适配。
func intValue(v func(ws.ServerStats) int) func(ws.ServerStats) string {
	return func(s ws.ServerStats) string { return strconv.Itoa(v(s)) }
}

// int64Value 将 int64 指标字段格式化为字符串的函数适配。
func int64Value(v func(ws.ServerStats) int64) func(ws.ServerStats) string {
	return func(s ws.ServerStats) string { return strconv.FormatInt(v(s), 10) }
}

// uint64Value 将 uint64 指标字段格式化为字符串的函数适配。
func uint64Value(v func(ws.ServerStats) uint64) func(ws.ServerStats) string {
	return func(s ws.ServerStats) string { return strconv.FormatUint(v(s), 10) }
}

// boolValue 将 bool 指标字段格式化为 "1"/"0" 的函数适配。
func boolValue(v func(ws.ServerStats) bool) func(ws.ServerStats) string {
	return func(s ws.ServerStats) string {
		if v(s) {
			return "1"
		}
		return "0"
	}
}

var metrics = []metric{
	{name: "ws_server_clients", help: "Current number of connected clients.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.Clients })},
	{name: "ws_server_pending_connections", help: "Current number of pending connections.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.PendingConnections })},
	{name: "ws_server_spaces", help: "Current number of spaces.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.Spaces })},
	{name: "ws_server_global_queued_bytes", help: "Current globally queued bytes.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.GlobalQueuedBytes })},
	{name: "ws_server_on_connect_active", help: "Current active on-connect callbacks.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.OnConnectActive })},
	{name: "ws_server_on_connect_residual", help: "Current on-connect residual work.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.OnConnectResidual })},
	{name: "ws_server_on_connect_timeouts_total", help: "Total on-connect timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.OnConnectTimeouts })},
	{name: "ws_server_auth_residual", help: "Current auth residual work.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.AuthResidual })},
	{name: "ws_server_auth_timeouts_total", help: "Total auth timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.AuthTimeouts })},
	{name: "ws_server_closing_clients", help: "Current number of closing clients.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.ClosingClients })},
	{name: "ws_server_stopping", help: "Whether the server is stopping (1 if true, 0 otherwise).", kind: gauge, value: boolValue(func(s ws.ServerStats) bool { return s.Stopping })},
	{name: "ws_server_heartbeat_scans_total", help: "Total heartbeat scans.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatScans })},
	{name: "ws_server_heartbeat_timeouts_total", help: "Total heartbeat timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatTimeouts })},
	{name: "ws_server_heartbeat_scan_nanoseconds", help: "Last heartbeat scan duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.HeartbeatScanNanos })},
	{name: "ws_server_heartbeat_close_dispatch_total", help: "Total heartbeat close dispatches.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatCloseDispatch })},
	{name: "ws_server_stop_close_duration_nanoseconds", help: "Stop close duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopCloseDurationNanos })},
	{name: "ws_server_stop_duration_nanoseconds", help: "Last stop duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopDurationNanos })},
	{name: "ws_server_stop_remaining_clients", help: "Current remaining clients during stop.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.StopRemainingClients })},
	{name: "ws_server_budget_anomalies_total", help: "Total budget anomalies.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.BudgetAnomalies })},
	{name: "ws_server_force_settled_entries_total", help: "Total force-settled entries.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.ForceSettledEntries })},
	{name: "ws_server_stop_attempts_total", help: "Total stop attempts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.StopAttempts })},
	{name: "ws_server_stop_heartbeat_nanoseconds", help: "Stop heartbeat phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopHeartbeatNanos })},
	{name: "ws_server_stop_inflight_nanoseconds", help: "Stop in-flight phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopInFlightNanos })},
	{name: "ws_server_stop_http_shutdown_nanoseconds", help: "Stop HTTP shutdown phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopHTTPShutdownNanos })},
	{name: "ws_server_stop_wait_group_nanoseconds", help: "Stop wait-group phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopWaitGroupNanos })},
	{name: "ws_server_stop_release_task_nanoseconds", help: "Stop release-task phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopReleaseTaskNanos })},
	{name: "ws_server_stop_clear_spaces_nanoseconds", help: "Stop clear-spaces phase duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.StopClearSpacesNanos })},
	{name: "ws_server_closing_clients_running", help: "Current running closing-client tasks.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.ClosingClientsRunning })},
	{name: "ws_server_closing_clients_queued", help: "Current queued closing-client tasks.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.ClosingClientsQueued })},
	{name: "ws_server_shared_frames_active", help: "Current active shared frames.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SharedFramesActive })},
	{name: "ws_server_shared_frame_bytes", help: "Current shared frame bytes.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SharedFrameBytes })},
	{name: "ws_server_frame_budget_reserves_total", help: "Total frame budget reserves.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.FrameBudgetReserves })},
	{name: "ws_server_frame_budget_releases_total", help: "Total frame budget releases.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.FrameBudgetReleases })},
	{name: "ws_server_heartbeat_scan_shards", help: "Effective heartbeat scan shards.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.HeartbeatScanShards })},
	{name: "ws_server_heartbeat_index_tracked", help: "Current tracked heartbeat index entries.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.HeartbeatIndexTracked })},
	{name: "ws_server_heartbeat_index_compat", help: "Current compatibility heartbeat index entries.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.HeartbeatIndexCompat })},
	{name: "ws_server_heartbeat_index_buckets", help: "Current heartbeat index buckets.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.HeartbeatIndexBuckets })},
	{name: "ws_server_heartbeat_index_due_total", help: "Total heartbeat index due entries.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatIndexDue })},
	{name: "ws_server_heartbeat_index_rearms_total", help: "Total heartbeat index rearms.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatIndexRearms })},
	{name: "ws_server_heartbeat_index_rebuilds_total", help: "Total heartbeat index rebuilds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatIndexRebuilds })},
	{name: "ws_server_heartbeat_index_fallbacks_total", help: "Total heartbeat index fallbacks.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatIndexFallbacks })},
	{name: "ws_server_heartbeat_index_stale_total", help: "Total stale heartbeat index entries.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatIndexStale })},
	{name: "ws_server_heartbeat_shadow_checks_total", help: "Total heartbeat shadow checks.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatShadowChecks })},
	{name: "ws_server_heartbeat_shadow_mismatches_total", help: "Total heartbeat shadow mismatches.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.HeartbeatShadowMismatches })},
	{name: "ws_server_heartbeat_index_blocked", help: "Whether the heartbeat index is blocked (1 if true, 0 otherwise).", kind: gauge, value: boolValue(func(s ws.ServerStats) bool { return s.HeartbeatIndexBlocked })},
	{name: "ws_server_heartbeat_shadow_qualified", help: "Whether heartbeat shadow mode is qualified (1 if true, 0 otherwise).", kind: gauge, value: boolValue(func(s ws.ServerStats) bool { return s.HeartbeatShadowQualified })},
	{name: "ws_server_stop_notify_workers", help: "Current stop-notify workers.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.StopNotifyWorkers })},
	{name: "ws_server_stop_notify_queue_depth", help: "Current stop-notify queue depth.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.StopNotifyQueueDepth })},
	{name: "ws_server_stop_notify_queue_full_total", help: "Total stop-notify queue-full events.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.StopNotifyQueueFull })},
	{name: "ws_server_stop_notify_dropped_total", help: "Total dropped stop notifications.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.StopNotifyDropped })},
	{name: "ws_server_stop_notify_panics_total", help: "Total stop-notify panics.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.StopNotifyPanics })},
	{name: "ws_server_stop_callbacks_pending", help: "Current pending stop callbacks.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.StopCallbacksPending })},
	{name: "ws_server_stop_callback_wait_timeout_total", help: "Total stop callback wait timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.StopCallbackWaitTimeout })},
	{name: "ws_server_space_broadcast_queue_depth", help: "Current space broadcast queue depth.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastQueueDepth })},
	{name: "ws_server_space_broadcast_queue_bytes", help: "Current space broadcast queue bytes.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastQueueBytes })},
	{name: "ws_server_space_broadcast_active_spaces", help: "Current active space broadcast spaces.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastActiveSpaces })},
	{name: "ws_server_space_broadcast_active_tasks", help: "Current active space broadcast tasks.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastActiveTasks })},
	{name: "ws_server_space_broadcast_enqueued_total", help: "Total enqueued space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastEnqueued })},
	{name: "ws_server_space_broadcast_rejected_total", help: "Total rejected space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastRejected })},
	{name: "ws_server_space_broadcast_queue_full_total", help: "Total space broadcast queue-full events.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastQueueFull })},
	{name: "ws_server_space_broadcast_canceled_total", help: "Total canceled space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastCanceled })},
	{name: "ws_server_space_broadcast_completed_total", help: "Total completed space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastCompleted })},
	{name: "ws_server_space_broadcast_failed_total", help: "Total failed space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastFailed })},
	{name: "ws_server_space_broadcast_deleted_total", help: "Total deleted space broadcasts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastDeleted })},
	{name: "ws_server_space_broadcast_auth_active", help: "Current active space broadcast auth operations.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastAuthActive })},
	{name: "ws_server_space_broadcast_auth_residual", help: "Current residual space broadcast auth operations.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastAuthResidual })},
	{name: "ws_server_space_broadcast_auth_timeouts_total", help: "Total space broadcast auth timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastAuthTimeouts })},
	{name: "ws_server_space_broadcast_auth_capacity_exhausted_total", help: "Total space broadcast auth capacity-exhausted events.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastAuthCapacityExhausted })},
	{name: "ws_server_space_broadcast_auth_rejected_total", help: "Total rejected space broadcast auth operations.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastAuthRejected })},
}

// clientInt64Value 将客户端 int64 指标字段格式化为字符串的函数适配。
func clientInt64Value(v func(ws.ClientStats) int64) func(ws.ClientStats) string {
	return func(s ws.ClientStats) string { return strconv.FormatInt(v(s), 10) }
}

// clientUint64Value 将客户端 uint64 指标字段格式化为字符串的函数适配。
func clientUint64Value(v func(ws.ClientStats) uint64) func(ws.ClientStats) string {
	return func(s ws.ClientStats) string { return strconv.FormatUint(v(s), 10) }
}

// clientBoolValue 将客户端 bool 指标字段格式化为 "1"/"0" 的函数适配。
func clientBoolValue(v func(ws.ClientStats) bool) func(ws.ClientStats) string {
	return func(s ws.ClientStats) string {
		if v(s) {
			return "1"
		}
		return "0"
	}
}

var clientMetrics = []clientMetric{
	{name: "ws_client_authenticated", help: "Whether the client is authenticated (1 if true, 0 otherwise).", kind: gauge, value: clientBoolValue(func(s ws.ClientStats) bool { return s.Authenticated })},
	{name: "ws_client_queued_bytes", help: "Current queued bytes for the client.", kind: gauge, value: clientInt64Value(func(s ws.ClientStats) int64 { return s.QueuedBytes })},
	{name: "ws_client_dropped_messages_total", help: "Total messages dropped for the client.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.DroppedMessages })},
	{name: "ws_client_consecutive_drops", help: "Current consecutive message drops for the client.", kind: gauge, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.ConsecutiveDrops })},
	{name: "ws_client_dropped_errors_total", help: "Total suppressed error reports for the client.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.DroppedErrors })},
	{name: "ws_client_drop_error_reports_total", help: "Total client error reports emitted.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.DropErrorReports })},
	{name: "ws_client_suppressed_drop_reports_total", help: "Total suppressed duplicate error reports for the client.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.SuppressedDropReports })},
	{name: "ws_client_report_timeouts_total", help: "Total client error report timeouts.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.ReportTimeouts })},
	{name: "ws_client_report_queue_dropped_total", help: "Total error reports dropped because the client report queue was full.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.ReportQueueDropped })},
	{name: "ws_client_budget_anomalies_total", help: "Total client frame budget anomalies.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.BudgetAnomalies })},
	{name: "ws_client_force_settled_entries_total", help: "Total force-settled client frame budget entries.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.ForceSettledEntries })},
	{name: "ws_client_malformed_frames_total", help: "Total malformed frames received from the client.", kind: counter, value: clientUint64Value(func(s ws.ClientStats) uint64 { return s.MalformedFrames })},
	{name: "ws_client_on_closed_running", help: "Whether an on-closed callback is running (1 if true, 0 otherwise).", kind: gauge, value: clientBoolValue(func(s ws.ClientStats) bool { return s.OnClosedRunning })},
	{name: "ws_client_close_done", help: "Whether client close has completed (1 if true, 0 otherwise).", kind: gauge, value: clientBoolValue(func(s ws.ClientStats) bool { return s.CloseDone })},
}

// appendMetrics 将服务端默认指标以 Prometheus 文本格式追加到 buf。
func appendMetrics(buf *bytes.Buffer, stats ws.ServerStats) {
	for _, m := range metrics {
		buf.WriteString("# HELP ")
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.help)
		buf.WriteByte('\n')
		buf.WriteString("# TYPE ")
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.kind.String())
		buf.WriteByte('\n')
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.value(stats))
		buf.WriteByte('\n')
	}
}

// MetricsText returns the deterministic Prometheus text exposition for stats.
func MetricsText(stats ws.ServerStats) string {
	var buf bytes.Buffer
	appendMetrics(&buf, stats)
	return buf.String()
}

// WriteMetrics writes the deterministic Prometheus text exposition for stats
// to w. It returns any writer error, including short writes.
func WriteMetrics(w io.Writer, stats ws.ServerStats) error {
	var buf bytes.Buffer
	appendMetrics(&buf, stats)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}

// appendClientMetrics 将客户端指标以 Prometheus 文本格式追加到 buf。
func appendClientMetrics(buf *bytes.Buffer, stats ws.ClientStats) {
	for _, m := range clientMetrics {
		buf.WriteString("# HELP ")
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.help)
		buf.WriteByte('\n')
		buf.WriteString("# TYPE ")
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.kind.String())
		buf.WriteByte('\n')
		buf.WriteString(m.name)
		buf.WriteByte(' ')
		buf.WriteString(m.value(stats))
		buf.WriteByte('\n')
	}
}

// ClientMetricsText returns the deterministic Prometheus text exposition for
// client stats.
func ClientMetricsText(stats ws.ClientStats) string {
	var buf bytes.Buffer
	appendClientMetrics(&buf, stats)
	return buf.String()
}

// WriteClientMetrics writes the deterministic Prometheus text exposition for
// client stats to w. It returns any writer error, including short writes.
func WriteClientMetrics(w io.Writer, stats ws.ClientStats) error {
	var buf bytes.Buffer
	appendClientMetrics(&buf, stats)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}

// serveMetrics 处理 /metrics 请求并处理方法限制、缓存头与写入。
func serveMetrics(w http.ResponseWriter, r *http.Request, text func() string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body := text()
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = io.WriteString(w, body)
	}
}

// Handler returns an http.Handler that serves Prometheus metrics for source.
// A nil source is treated as an all-zero snapshot.
func Handler(source StatsSource) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveMetrics(w, r, func() string {
			var stats ws.ServerStats
			if source != nil {
				stats = source.Stats()
			}
			return MetricsText(stats)
		})
	})
}

// ClientHandler returns an http.Handler that serves Prometheus client metrics
// for source. A nil source is treated as an all-zero snapshot.
func ClientHandler(source ClientStatsSource) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveMetrics(w, r, func() string {
			var stats ws.ClientStats
			if source != nil {
				stats = source.Stats()
			}
			return ClientMetricsText(stats)
		})
	})
}
