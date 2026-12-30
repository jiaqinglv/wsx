package prometheus

import (
	"bytes"
	"io"

	"github.com/jiaqinglv/wsx"
)

// callbackMetrics is an opt-in exposition of the callback observation fields
// added to ws.ServerStats. Like MetricsText it is not auto-registered and does
// not alter the default MetricsText/Handler output; callers mount or write it
// explicitly when they want the detailed callback metrics.
var callbackMetrics = []metric{
	{name: "ws_server_callback_active", help: "Current active callback operations.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.CallbackActive })},
	{name: "ws_server_callback_residual", help: "Current residual callback operations.", kind: gauge, value: intValue(func(s ws.ServerStats) int { return s.CallbackResidual })},
	{name: "ws_server_callback_timeouts_total", help: "Total callback timeouts.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.CallbackTimeouts })},
	{name: "ws_server_callback_acquired_total", help: "Total callback slots acquired.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.CallbackAcquired })},
	{name: "ws_server_callback_rejected_total", help: "Total callback requests rejected.", kind: counter, value: uint64Value(func(s ws.ServerStats) uint64 { return s.CallbackRejected })},
}

// appendCallbackMetrics 将回调指标以 Prometheus 文本格式追加到 buf。
func appendCallbackMetrics(buf *bytes.Buffer, stats ws.ServerStats) {
	for _, m := range callbackMetrics {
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

// CallbackMetricsText returns an opt-in Prometheus exposition for the
// callback observation fields in stats. It is independent of MetricsText and
// is not registered anywhere.
func CallbackMetricsText(stats ws.ServerStats) string {
	var buf bytes.Buffer
	appendCallbackMetrics(&buf, stats)
	return buf.String()
}

// WriteCallbackMetrics writes CallbackMetricsText to w and propagates writer
// errors, including short writes.
func WriteCallbackMetrics(w io.Writer, stats ws.ServerStats) error {
	var buf bytes.Buffer
	appendCallbackMetrics(&buf, stats)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}
