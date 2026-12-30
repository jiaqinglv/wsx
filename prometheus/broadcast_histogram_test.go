package prometheus

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

type broadcastFailingWriter struct{ err error }

func (w broadcastFailingWriter) Write(_ []byte) (int, error) { return 0, w.err }

type broadcastShortWriter struct{}

func (broadcastShortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestBroadcastLatencyHistogramsOptionalAndNotAutoRegistered(t *testing.T) {
	if text := MetricsText(ws.ServerStats{}); strings.Contains(text, "ws_space_broadcast_queue_wait_seconds") ||
		strings.Contains(text, "ws_space_broadcast_snapshot_seconds") ||
		strings.Contains(text, "ws_space_broadcast_fanout_seconds") {
		t.Fatal("optional broadcast histograms must not appear in default MetricsText")
	}

	hs, err := NewBroadcastLatencyHistograms(nil)
	if err != nil {
		t.Fatalf("NewBroadcastLatencyHistograms: %v", err)
	}
	hs.ObserveQueueWait(2 * time.Millisecond)
	hs.ObserveQueueWait(-time.Millisecond)
	hs.ObserveSnapshot(500 * time.Microsecond)
	hs.ObserveFanout(20 * time.Millisecond)
	text := hs.Text()
	for _, want := range []string{
		"ws_space_broadcast_queue_wait_seconds_count 1",
		"ws_space_broadcast_snapshot_seconds_count 1",
		"ws_space_broadcast_fanout_seconds_count 1",
		"# TYPE ws_space_broadcast_queue_wait_seconds histogram",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("histogram text missing %q:\n%s", want, text)
		}
	}
	if got := hs.QueueWait.Text(); !strings.Contains(got, `_bucket{le="+Inf"} 1`) {
		t.Fatalf("queue wait text = %q", got)
	}

	var nilHist *BroadcastLatencyHistograms
	nilHist.ObserveQueueWait(time.Second)
	nilHist.ObserveSnapshot(time.Second)
	nilHist.ObserveFanout(time.Second)
	if nilHist.Text() != "" {
		t.Fatalf("nil hist text = %q", nilHist.Text())
	}
	(&BroadcastLatencyHistograms{}).ObserveFanout(time.Second)

	// 新增广播观测字段通过独立 opt-in 文本导出，不进入默认 MetricsText。
	stats := ws.ServerStats{
		SpaceBroadcastQueueWaitNanos:    11,
		SpaceBroadcastQueueWaitMaxNanos: 12,
		SpaceBroadcastWorkerQueueDepth:  13,
		SpaceBroadcastBatchSize:         4,
		SpaceBroadcastSyncCalls:         14,
	}
	if defaultText := MetricsText(stats); strings.Contains(defaultText, "ws_server_space_broadcast_queue_wait_nanoseconds_total") ||
		strings.Contains(defaultText, "ws_server_space_broadcast_sync_calls_total") {
		t.Fatal("optional broadcast observation metrics must not enter default MetricsText")
	}
	optText := BroadcastMetricsText(stats)
	for _, want := range []string{
		"ws_server_space_broadcast_queue_wait_nanoseconds_total 11",
		"ws_server_space_broadcast_queue_wait_max_nanoseconds 12",
		"ws_server_space_broadcast_worker_queue_depth 13",
		"ws_server_space_broadcast_batch_size 4",
		"ws_server_space_broadcast_sync_calls_total 14",
	} {
		if !strings.Contains(optText, want) {
			t.Fatalf("optional broadcast metrics missing %q:\n%s", want, optText)
		}
	}
	wantBroadcastErr := errors.New("broadcast write failed")
	if err := WriteBroadcastMetrics(broadcastFailingWriter{err: wantBroadcastErr}, ws.ServerStats{}); !errors.Is(err, wantBroadcastErr) {
		t.Fatalf("WriteBroadcastMetrics err = %v", err)
	}
	if err := WriteBroadcastMetrics(broadcastShortWriter{}, ws.ServerStats{}); err == nil {
		t.Fatal("WriteBroadcastMetrics short write must fail")
	}
	var broadcastBuf bytes.Buffer
	if err := WriteBroadcastMetrics(&broadcastBuf, stats); err != nil || broadcastBuf.String() != optText {
		t.Fatalf("WriteBroadcastMetrics success err=%v text=%q", err, broadcastBuf.String())
	}

	custom, err := NewBroadcastLatencyHistograms([]float64{0.001, 0.01})
	if err != nil {
		t.Fatalf("custom bounds: %v", err)
	}
	custom.ObserveFanout(time.Millisecond)
	if !strings.Contains(custom.Text(), `le="0.001"} 1`) {
		t.Fatalf("custom buckets text = %q", custom.Text())
	}

	if _, err := NewBroadcastLatencyHistograms([]float64{1, 1}); err == nil {
		t.Fatal("duplicate bucket bounds must fail")
	}

	wantErr := errors.New("write failed")
	if err := hs.WriteText(broadcastFailingWriter{err: wantErr}); !errors.Is(err, wantErr) {
		t.Fatalf("WriteText err = %v", err)
	}
	if err := hs.WriteText(broadcastShortWriter{}); err == nil {
		t.Fatal("short write must fail")
	}
	var histBuf bytes.Buffer
	if err := hs.WriteText(&histBuf); err != nil || histBuf.String() != text {
		t.Fatalf("WriteText success err=%v text=%q", err, histBuf.String())
	}
}
