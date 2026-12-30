package prometheus

import (
	"bytes"
	"io"
	"time"
)

// BroadcastLatencyHistograms is an opt-in bundle of fixed-bucket histograms
// for space broadcast phase latency. It is not registered in any global
// registry and is not part of MetricsText/Handler output; callers record
// observations themselves and expose Text/WriteText wherever they already
// serve metrics.
type BroadcastLatencyHistograms struct {
	// QueueWait 异步广播队列等待延迟直方图（秒）。
	QueueWait *Histogram
	// Snapshot 广播成员快照延迟直方图（秒）。
	Snapshot *Histogram
	// Fanout 广播分发延迟直方图（秒）。
	Fanout *Histogram
}

// defaultBroadcastLatencyBounds 返回广播阶段延迟直方图的默认秒级桶边界。
func defaultBroadcastLatencyBounds() []float64 {
	return []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
}

// NewBroadcastLatencyHistograms builds the three optional broadcast latency
// histograms (seconds). When upperBounds is empty a default ascending bucket
// set is used. No metric is registered or exported automatically.
func NewBroadcastLatencyHistograms(upperBounds []float64) (*BroadcastLatencyHistograms, error) {
	bounds := upperBounds
	if len(bounds) == 0 {
		bounds = defaultBroadcastLatencyBounds()
	}
	var h BroadcastLatencyHistograms
	specs := []struct {
		name, help string
		dst        **Histogram
	}{
		{"ws_space_broadcast_queue_wait_seconds", "Async space broadcast queue wait duration in seconds.", &h.QueueWait},
		{"ws_space_broadcast_snapshot_seconds", "Space broadcast member snapshot duration in seconds.", &h.Snapshot},
		{"ws_space_broadcast_fanout_seconds", "Space broadcast fanout duration in seconds.", &h.Fanout},
	}
	for _, spec := range specs {
		hist, err := NewHistogram(spec.name, spec.help, bounds)
		if err != nil {
			return nil, err
		}
		*spec.dst = hist
	}
	return &h, nil
}

// ObserveQueueWait records one queue wait duration; negative values are ignored.
func (h *BroadcastLatencyHistograms) ObserveQueueWait(d time.Duration) {
	if h == nil || h.QueueWait == nil || d < 0 {
		return
	}
	h.QueueWait.Observe(d.Seconds())
}

// ObserveSnapshot records one snapshot duration; negative values are ignored.
func (h *BroadcastLatencyHistograms) ObserveSnapshot(d time.Duration) {
	if h == nil || h.Snapshot == nil || d < 0 {
		return
	}
	h.Snapshot.Observe(d.Seconds())
}

// ObserveFanout records one fanout duration; negative values are ignored.
func (h *BroadcastLatencyHistograms) ObserveFanout(d time.Duration) {
	if h == nil || h.Fanout == nil || d < 0 {
		return
	}
	h.Fanout.Observe(d.Seconds())
}

// appendText 将各阶段直方图以 Prometheus 文本格式追加到 buf。
func (h *BroadcastLatencyHistograms) appendText(buf *bytes.Buffer) {
	if h == nil {
		return
	}
	if h.QueueWait != nil {
		h.QueueWait.appendText(buf)
	}
	if h.Snapshot != nil {
		h.Snapshot.appendText(buf)
	}
	if h.Fanout != nil {
		h.Fanout.appendText(buf)
	}
}

// Text returns the deterministic Prometheus text exposition for the enabled
// broadcast histograms; nil receivers return an empty string.
func (h *BroadcastLatencyHistograms) Text() string {
	var buf bytes.Buffer
	h.appendText(&buf)
	return buf.String()
}

// WriteText writes Text to w and propagates writer errors and short writes.
func (h *BroadcastLatencyHistograms) WriteText(w io.Writer) error {
	var buf bytes.Buffer
	h.appendText(&buf)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}
