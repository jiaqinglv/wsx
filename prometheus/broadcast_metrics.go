package prometheus

import (
	"bytes"
	"io"

	"github.com/jiaqinglv/wsx"
)

// broadcastMetrics is an opt-in exposition of the space broadcast observation
// fields added to ws.ServerStats. Like MetricsText it is not auto-registered
// and does not alter the default MetricsText/Handler output; callers mount or
// write it explicitly when they want the detailed broadcast phase metrics.
var broadcastMetrics = []metric{
	{name: "ws_server_space_broadcast_queue_wait_nanoseconds_total", help: "Total async space broadcast queue wait in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastQueueWaitNanos })},
	{name: "ws_server_space_broadcast_queue_wait_max_nanoseconds", help: "Maximum async space broadcast queue wait in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastQueueWaitMaxNanos })},
	{name: "ws_server_space_broadcast_snapshot_nanoseconds_total", help: "Total async space broadcast member snapshot duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastSnapshotNanos })},
	{name: "ws_server_space_broadcast_snapshot_max_nanoseconds", help: "Maximum async space broadcast member snapshot duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastSnapshotMaxNanos })},
	{name: "ws_server_space_broadcast_fanout_nanoseconds_total", help: "Total async space broadcast fanout duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastFanoutNanos })},
	{name: "ws_server_space_broadcast_fanout_max_nanoseconds", help: "Maximum async space broadcast fanout duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastFanoutMaxNanos })},
	{name: "ws_server_space_broadcast_worker_queue_depth", help: "Current queued jobs across space broadcast worker shards.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastWorkerQueueDepth })},
	{name: "ws_server_space_broadcast_batches_total", help: "Total space broadcast shard batches executed.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastBatches })},
	{name: "ws_server_space_broadcast_worker_drains_total", help: "Total space broadcast worker queue drain operations.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastWorkerDrains })},
	{name: "ws_server_space_broadcast_worker_drained_jobs_total", help: "Total jobs drained by space broadcast workers.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastWorkerDrainedJobs })},
	{name: "ws_server_space_broadcast_batch_size", help: "Configured space broadcast worker batch size (1 disables batching).", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.SpaceBroadcastBatchSize })},
	{name: "ws_server_space_broadcast_sync_calls_total", help: "Total synchronous space broadcast calls.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastSyncCalls })},
	{name: "ws_server_space_broadcast_sync_nanoseconds_total", help: "Total synchronous space broadcast duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastSyncNanos })},
	{name: "ws_server_space_broadcast_sync_max_nanoseconds", help: "Maximum synchronous space broadcast duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastSyncMaxNanos })},
	{name: "ws_server_space_broadcast_sync_snapshot_nanoseconds_total", help: "Total synchronous space broadcast member snapshot duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastSyncSnapshotNanos })},
	{name: "ws_server_space_broadcast_sync_snapshot_max_nanoseconds", help: "Maximum synchronous space broadcast member snapshot duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastSyncSnapshotMaxNanos })},
	{name: "ws_server_space_broadcast_sync_fanout_nanoseconds_total", help: "Total synchronous space broadcast fanout duration in nanoseconds.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.SpaceBroadcastSyncFanoutNanos })},
	{name: "ws_server_space_broadcast_sync_fanout_max_nanoseconds", help: "Maximum synchronous space broadcast fanout duration in nanoseconds.", kind: gauge, value: int64Value(func(s ws.ServerStats) int64 { return s.SpaceBroadcastSyncFanoutMaxNanos })},
}

// appendBroadcastMetrics 将广播指标以 Prometheus 文本格式追加到 buf。
func appendBroadcastMetrics(buf *bytes.Buffer, stats ws.ServerStats) {
	for _, m := range broadcastMetrics {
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

// BroadcastMetricsText returns an opt-in Prometheus exposition for the
// detailed space broadcast observation fields in stats. It is independent of
// MetricsText and is not registered anywhere.
func BroadcastMetricsText(stats ws.ServerStats) string {
	var buf bytes.Buffer
	appendBroadcastMetrics(&buf, stats)
	return buf.String()
}

// WriteBroadcastMetrics writes BroadcastMetricsText to w and propagates writer
// errors, including short writes.
func WriteBroadcastMetrics(w io.Writer, stats ws.ServerStats) error {
	var buf bytes.Buffer
	appendBroadcastMetrics(&buf, stats)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}
