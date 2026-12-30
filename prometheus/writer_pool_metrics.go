package prometheus

import (
	"bytes"
	"io"

	"github.com/jiaqinglv/wsx"
)

// writerPoolMetrics is an opt-in exposition of the writer-pool and
// space-manager shadow fields added to ws.ServerStats. Like MetricsText it is
// not auto-registered and does not alter the default MetricsText/Handler
// output; callers mount or write it explicitly when they want these metrics.
//
// String fields (ServerStats.WriterPoolMode and ServerStats.SpaceManagerMode)
// are intentionally omitted, matching the label-free baseline convention;
// WriterPoolEnabled is exported as a boolean gauge (1 true / 0 false).
var writerPoolMetrics = []metric{
	{name: "ws_server_writer_pool_enabled", help: "Whether the server writer pool is enabled (1 if true, 0 otherwise).", kind: gauge, value: boolValue(func(s ws.ServerStats) bool { return s.WriterPoolEnabled })},
	{name: "ws_server_writer_pool_workers", help: "Current effective writer pool workers.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.WriterPoolWorkers })},
	{name: "ws_server_writer_pool_busy_workers", help: "Current busy writer pool workers.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.WriterPoolBusyWorkers })},
	{name: "ws_server_writer_pool_pending_clients", help: "Current clients waiting in the writer pool queue.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.WriterPoolPendingClients })},
	{name: "ws_server_writer_pool_active_clients", help: "Current active clients in the writer pool.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.WriterPoolActiveClients })},
	{name: "ws_server_writer_pool_overflow_workers", help: "Current overflow workers in the writer pool.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.WriterPoolOverflowWorkers })},
	{name: "ws_server_writer_pool_wakes_total", help: "Total writer pool worker wakes.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWakes })},
	{name: "ws_server_writer_pool_coalesced_wakes_total", help: "Total coalesced writer pool wakes.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolCoalescedWakes })},
	{name: "ws_server_writer_pool_writes_total", help: "Total writer pool writes completed.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWrites })},
	{name: "ws_server_writer_pool_write_nanoseconds_total", help: "Total writer pool write duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWriteNanos })},
	{name: "ws_server_writer_pool_write_max_nanoseconds", help: "Maximum writer pool write duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWriteMaxNanos })},
	{name: "ws_server_writer_pool_write_p50_nanoseconds", help: "Approximate writer pool write p50 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWriteP50Nanos })},
	{name: "ws_server_writer_pool_write_p95_nanoseconds", help: "Approximate writer pool write p95 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWriteP95Nanos })},
	{name: "ws_server_writer_pool_write_p99_nanoseconds", help: "Approximate writer pool write p99 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWriteP99Nanos })},
	{name: "ws_server_writer_pool_wait_nanoseconds_total", help: "Total writer pool queue wait duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWaitNanos })},
	{name: "ws_server_writer_pool_wait_max_nanoseconds", help: "Maximum writer pool queue wait duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWaitMaxNanos })},
	{name: "ws_server_writer_pool_wait_p50_nanoseconds", help: "Approximate writer pool queue wait p50 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWaitP50Nanos })},
	{name: "ws_server_writer_pool_wait_p95_nanoseconds", help: "Approximate writer pool queue wait p95 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWaitP95Nanos })},
	{name: "ws_server_writer_pool_wait_p99_nanoseconds", help: "Approximate writer pool queue wait p99 duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.WriterPoolWaitP99Nanos })},
	{name: "ws_server_writer_pool_write_errors_total", help: "Total writer pool write errors.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWriteErrors })},
	{name: "ws_server_writer_pool_write_close_errors_total", help: "Total writer pool write errors during connection close.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWriteCloseErrors })},
	{name: "ws_server_writer_pool_write_timeouts_total", help: "Total writer pool write timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolWriteTimeouts })},
	{name: "ws_server_writer_pool_panics_total", help: "Total recovered writer pool panics.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolPanics })},
	{name: "ws_server_writer_pool_drain_timeouts_total", help: "Total writer pool close drain timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolDrainTimeouts })},
	{name: "ws_server_writer_pool_force_closed_total", help: "Total clients force-closed by the writer pool.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolForceClosed })},
	{name: "ws_server_writer_pool_batch_requeues_total", help: "Total writer pool batch requeues.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolBatchRequeues })},
	{name: "ws_server_writer_pool_slow_writers_total", help: "Total writer pool slow-writer observations.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.WriterPoolSlowWriters })},
	{name: "ws_server_space_manager_shadow_mismatches_total", help: "Total space manager shadow mismatches.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceManagerShadowMismatches })},
}

// appendWriterPoolMetrics 将 WriterPool 指标以 Prometheus 文本格式追加到 buf。
func appendWriterPoolMetrics(buf *bytes.Buffer, stats ws.ServerStats) {
	for _, m := range writerPoolMetrics {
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

// WriterPoolMetricsText returns an opt-in Prometheus exposition for the writer
// pool and space manager shadow fields in stats. It is independent of
// MetricsText and is not registered anywhere.
func WriterPoolMetricsText(stats ws.ServerStats) string {
	var buf bytes.Buffer
	appendWriterPoolMetrics(&buf, stats)
	return buf.String()
}

// WriteWriterPoolMetrics writes WriterPoolMetricsText to w and propagates
// writer errors, including short writes.
func WriteWriterPoolMetrics(w io.Writer, stats ws.ServerStats) error {
	var buf bytes.Buffer
	appendWriterPoolMetrics(&buf, stats)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}
