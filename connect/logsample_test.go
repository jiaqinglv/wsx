package connect

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/logsample"
)

type logSampleTestRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type logSampleTestHandler struct {
	mu      sync.Mutex
	records []logSampleTestRecord
}

func (h *logSampleTestHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *logSampleTestHandler) Handle(_ context.Context, r slog.Record) error {
	rec := logSampleTestRecord{
		level: r.Level,
		msg:   r.Message,
		attrs: make(map[string]any),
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

func (h *logSampleTestHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logSampleTestHandler) WithGroup(string) slog.Handler      { return h }

func (h *logSampleTestHandler) snapshot() []logSampleTestRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]logSampleTestRecord, len(h.records))
	copy(out, h.records)
	return out
}

func (h *logSampleTestHandler) messageRecords(msg string) []logSampleTestRecord {
	var out []logSampleTestRecord
	for _, rec := range h.snapshot() {
		if rec.msg == msg {
			out = append(out, rec)
		}
	}
	return out
}

func (h *logSampleTestHandler) containsRaw(raw string) bool {
	for _, rec := range h.snapshot() {
		if strings.Contains(rec.msg, raw) {
			return true
		}
		for k, v := range rec.attrs {
			if strings.Contains(k, raw) || strings.Contains(toString(v), raw) {
				return true
			}
		}
	}
	return false
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func TestClientLogSampleConfigJSONDefaultsAndValidate(t *testing.T) {
	var zero ClientConfig
	if zero.LogSampleEnabled || zero.LogSampleFirst != 0 || zero.LogSampleThereafter != 0 ||
		zero.LogSamplePeriodSeconds != 0 || zero.LogSampleMaxKeys != 0 {
		t.Fatal("log sample config zero value must be disabled")
	}

	raw, err := json.Marshal(ClientConfig{
		LogSampleEnabled:       true,
		LogSampleFirst:         2,
		LogSampleThereafter:    3,
		LogSamplePeriodSeconds: 5,
		LogSampleMaxKeys:       7,
		logSampleApplied:       true,
	})
	if err != nil {
		t.Fatalf("marshal ClientConfig: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal ClientConfig json: %v", err)
	}
	want := map[string]any{
		"log_sample_enabled":        true,
		"log_sample_first":          float64(2),
		"log_sample_thereafter":     float64(3),
		"log_sample_period_seconds": float64(5),
		"log_sample_max_keys":       float64(7),
	}
	for key, expected := range want {
		got, ok := decoded[key]
		if !ok || got != expected {
			t.Fatalf("json key %q = %v (present=%v), want %v", key, got, ok, expected)
		}
	}
	if _, leaked := decoded["logSampleApplied"]; leaked {
		t.Fatalf("private marker leaked into JSON: %s", raw)
	}

	var nilConf *ClientConfig
	nilConf.ApplyDefaults()
	applyClientLogSampleDefaults(nil)
	c := &ClientConfig{}
	c.ApplyDefaults()
	if c.WriteTimeout != defaultWriteTimeout || c.ConnectTimeout != defaultConnectTimeout ||
		c.MaxMessageSize != defaultMaxMessageSize {
		t.Fatalf("ApplyDefaults timeouts/message size = %v/%v/%v", c.WriteTimeout, c.ConnectTimeout, c.MaxMessageSize)
	}
	if c.LogSampleFirst != 1 || c.LogSampleThereafter != 0 || c.LogSamplePeriodSeconds != 1 || c.LogSampleMaxKeys != 1024 {
		t.Fatalf("log sample defaults = %d/%d/%d/%d", c.LogSampleFirst, c.LogSampleThereafter, c.LogSamplePeriodSeconds, c.LogSampleMaxKeys)
	}
	custom := &ClientConfig{
		WriteTimeout: time.Second, ConnectTimeout: time.Second, MaxMessageSize: 64,
		LogSampleFirst: 4, LogSampleThereafter: 2, LogSamplePeriodSeconds: 9, LogSampleMaxKeys: 12,
	}
	custom.ApplyDefaults()
	if custom.WriteTimeout != time.Second || custom.MaxMessageSize != 64 ||
		custom.LogSampleFirst != 4 || custom.LogSampleThereafter != 2 ||
		custom.LogSamplePeriodSeconds != 9 || custom.LogSampleMaxKeys != 12 {
		t.Fatal("ApplyDefaults overwrote explicit values")
	}

	if err := validateClientLogSampleConfig(nil); err != nil {
		t.Fatalf("nil log sample config = %v", err)
	}
	if cfg := clientLogSampleConfig(nil); cfg.Enabled {
		t.Fatal("nil client log sample config should be disabled")
	}

	if err := nilConf.Validate(); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("nil config Validate err = %v", err)
	}
	if err := (&ClientConfig{}).Validate(); err != nil {
		t.Fatalf("zero config should be valid: %v", err)
	}
	invalid := []struct {
		name string
		cfg  *ClientConfig
	}{
		{"max-message-size", &ClientConfig{MaxMessageSize: 2}},
		{"event-whitelist", &ClientConfig{EventNameWhitelist: []string{" "}}},
		{"send-queue", &ClientConfig{SendQueue: SendQueueConfig{Size: -1}}},
		{"require-tls", &ClientConfig{ConnectUrl: "ws://example.invalid", RequireTLS: true}},
		{"traceparent", &ClientConfig{Traceparent: "bad"}},
		{"malformed-policy", &ClientConfig{MalformedFramePolicy: "bad"}},
		{"log-sample-first", &ClientConfig{LogSampleFirst: -1}},
		{"log-sample-thereafter", &ClientConfig{LogSampleThereafter: -1}},
		{"log-sample-period", &ClientConfig{LogSamplePeriodSeconds: -1}},
		{"log-sample-max-keys", &ClientConfig{LogSampleMaxKeys: -1}},
	}
	for _, tc := range invalid {
		if err := tc.cfg.Validate(); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("%s Validate err = %v", tc.name, err)
		}
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{ConnectUrl: "ws://127.0.0.1:1", LogSampleFirst: -1}, nil); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("constructor negative log sample err = %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://example.invalid", LogSampleThereafter: -1},
	}); err == nil || !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("reconnect constructor negative log sample err = %v", err)
	}
}

func TestClientConfigCloneDeepCopiesMutableFields(t *testing.T) {
	var nilConf *ClientConfig
	if nilConf.Clone() != nil {
		t.Fatal("nil Clone should be nil")
	}
	minimal := (&ClientConfig{ConnectUrl: "ws://example.invalid"}).Clone()
	if minimal == nil || minimal.Dialer != nil || minimal.HandshakeHeader != nil || minimal.TLSClientConfig != nil {
		t.Fatalf("minimal clone = %+v", minimal)
	}
	base := slog.New(&logSampleTestHandler{})
	orig := &ClientConfig{
		ConnectUrl:         "ws://example.invalid",
		EventNameWhitelist: []string{"evt"},
		HandshakeHeader:    http.Header{"X-Test": {"v"}},
		TLSClientConfig:    &tls.Config{ServerName: "orig"},
		Dialer: &websocket.Dialer{
			Subprotocols:    []string{"p"},
			TLSClientConfig: &tls.Config{ServerName: "dialer-orig"},
		},
		Logger:                 base,
		LogSampleEnabled:       true,
		LogSampleFirst:         2,
		LogSampleThereafter:    3,
		LogSamplePeriodSeconds: 4,
		LogSampleMaxKeys:       5,
	}
	cp := orig.Clone()
	if cp == orig || cp.Logger != base || !cp.LogSampleEnabled || cp.LogSampleFirst != 2 ||
		cp.LogSampleThereafter != 3 || cp.LogSamplePeriodSeconds != 4 || cp.LogSampleMaxKeys != 5 {
		t.Fatalf("clone mismatch: %+v", cp)
	}
	cp.EventNameWhitelist[0] = "changed"
	cp.HandshakeHeader.Set("X-Test", "changed")
	cp.TLSClientConfig.ServerName = "changed"
	cp.Dialer.Subprotocols[0] = "changed"
	cp.Dialer.TLSClientConfig.ServerName = "changed"
	if orig.EventNameWhitelist[0] != "evt" || orig.HandshakeHeader.Get("X-Test") != "v" ||
		orig.TLSClientConfig.ServerName != "orig" || orig.Dialer.Subprotocols[0] != "p" ||
		orig.Dialer.TLSClientConfig.ServerName != "dialer-orig" {
		t.Fatal("Clone did not deep copy mutable fields")
	}
}

func TestWrapClientLoggerDisabledAndIdempotent(t *testing.T) {
	h := &logSampleTestHandler{}
	base := slog.New(h)
	if got := wrapClientLogger(base, logsample.Config{Enabled: false}); got != base {
		t.Fatal("disabled wrapper must return same logger pointer")
	}
	if got := wrapClientLogger(nil, logsample.Config{Enabled: false}); got != nil {
		t.Fatal("disabled wrapper must preserve nil logger")
	}
	allocs := testing.AllocsPerRun(100, func() {
		if wrapClientLogger(base, logsample.Config{Enabled: false}) != base {
			panic("logger pointer changed")
		}
	})
	if allocs != 0 {
		t.Fatalf("disabled wrap allocs = %v, want 0", allocs)
	}

	cfg := logsample.Config{Enabled: true}
	wrapped := wrapClientLogger(base, cfg)
	if wrapped == base || !isSampledLogger(wrapped) {
		t.Fatal("enabled wrapper did not wrap logger")
	}
	if again := wrapClientLogger(wrapped, cfg); again != wrapped {
		t.Fatal("already wrapped logger must be returned unchanged")
	}
	withAttrs := wrapped.With("k", "v")
	if !isSampledLogger(withAttrs) {
		t.Fatal("WithAttrs must preserve sampled marker")
	}
	if again := wrapClientLogger(withAttrs, cfg); again != withAttrs {
		t.Fatal("WithAttrs logger should not be re-wrapped")
	}
	withGroup := wrapped.WithGroup("g")
	if !isSampledLogger(withGroup) {
		t.Fatal("WithGroup must preserve sampled marker")
	}
	if !wrapped.Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("wrapped logger should be enabled")
	}
	wrapped.Info("marker coverage", "k", "v")
	withGroup.Info("marker group coverage", "k", "v")
	if len(h.messageRecords("marker coverage")) != 1 || len(h.messageRecords("marker group coverage")) != 1 {
		t.Fatal("sampled handler did not forward records")
	}
	if wrapClientLogger(nil, cfg) == nil {
		t.Fatal("enabled wrapper with nil logger should wrap default logger")
	}
	external := logsample.NewLogger(base, logsample.Config{Enabled: true})
	if got := wrapClientLogger(external, cfg); got != external {
		t.Fatal("externally logsample-wrapped logger must not be re-wrapped")
	}
	if isLogsampleHandler(nil) {
		t.Fatal("nil handler must not be detected as sampled")
	}
}

func TestWebSocketClientLogSampleKeepsErrorsAndClose(t *testing.T) {
	ts := newTestWSServer(t, nil)
	h := &logSampleTestHandler{}
	base := slog.New(h)
	conf := &ClientConfig{
		ConnectUrl:             ts.wsURL,
		NoAuth:                 true,
		HeartbeatTime:          time.Hour,
		Logger:                 base,
		LogSampleEnabled:       true,
		LogSampleFirst:         1,
		LogSampleThereafter:    0,
		LogSamplePeriodSeconds: 3600,
		LogSampleMaxKeys:       32,
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	if conf.Logger != base {
		t.Fatal("constructor must not mutate caller Logger")
	}
	if c.Logger == base || c.Logger == nil || !isSampledLogger(c.Logger) {
		t.Fatal("client logger should be wrapped exactly once")
	}
	_ = <-ts.newConn

	for i := 0; i < 5; i++ {
		safeLogInfo(c.logger(), "sampled noise", "i", i)
	}
	for i := 0; i < 5; i++ {
		safeLogError(c.logger(), "sampled error", "i", i)
	}
	for i := 0; i < 5; i++ {
		safeLogInfo(c.logger(), "sampled keep", logsample.KeepAttr(), "i", i)
	}
	// 预先耗尽同名 "connection closed" 普通配额，验证关闭日志仍凭 KeepAttr 保留。
	safeLogInfo(c.logger(), "connection closed", "pre", true)
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return len(h.messageRecords("connection closed")) == 2 && asyncLogDrained(c)
	}, "connection closed log not emitted")

	if got := len(h.messageRecords("sampled noise")); got != 1 {
		t.Fatalf("sampled noise count = %d, want 1", got)
	}
	if got := len(h.messageRecords("sampled error")); got != 5 {
		t.Fatalf("sampled error count = %d, want 5", got)
	}
	if got := len(h.messageRecords("sampled keep")); got != 5 {
		t.Fatalf("sampled keep count = %d, want 5", got)
	}
	closedRecords := h.messageRecords("connection closed")
	foundKeep := false
	for _, rec := range closedRecords {
		if keep, ok := rec.attrs[logsample.KeepAttrKey].(bool); ok && keep {
			foundKeep = true
		}
	}
	if !foundKeep {
		t.Fatalf("connection closed record missing %s attr: %+v", logsample.KeepAttrKey, closedRecords)
	}
}

func TestClientServerLogSampleWrapOnceAndOwnership(t *testing.T) {
	ts := newTestWSServer(t, nil)
	h := &logSampleTestHandler{}
	base := slog.New(h)
	server := &WebSocketClientServer{Logger: base}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = server.Stop(context.Background()) }()
	conf := &ClientConfig{
		ConnectUrl:             ts.wsURL,
		NoAuth:                 true,
		HeartbeatTime:          time.Hour,
		LogSampleEnabled:       true,
		LogSampleFirst:         1,
		LogSamplePeriodSeconds: 3600,
	}
	c, err := server.NewClientConnect(conf, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect failed: %v", err)
	}
	if server.Logger != base {
		t.Fatal("server logger ownership should not be mutated")
	}
	if c.Logger == base || !isSampledLogger(c.Logger) {
		t.Fatal("client logger should be wrapped exactly once")
	}
	for i := 0; i < 3; i++ {
		safeLogInfo(c.Logger, "server sampled noise", "i", i)
	}
	if got := len(h.messageRecords("server sampled noise")); got != 1 {
		t.Fatalf("server client sampled noise count = %d, want 1", got)
	}
}

func TestReconnectLogSampleDefaultsWrapOnceAndReuse(t *testing.T) {
	ts := newTestWSServer(t, nil)
	h := &logSampleTestHandler{}
	base := slog.New(h)
	rcDefault, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:       ts.wsURL,
			NoAuth:           true,
			HeartbeatTime:    time.Hour,
			LogSampleEnabled: true,
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient defaults: %v", err)
	}
	if rcDefault.conf.Client.LogSampleFirst != 1 || rcDefault.conf.Client.LogSampleThereafter != 0 ||
		rcDefault.conf.Client.LogSamplePeriodSeconds != 1 || rcDefault.conf.Client.LogSampleMaxKeys != 1024 {
		t.Fatalf("reconnect log sample defaults = %d/%d/%d/%d",
			rcDefault.conf.Client.LogSampleFirst, rcDefault.conf.Client.LogSampleThereafter,
			rcDefault.conf.Client.LogSamplePeriodSeconds, rcDefault.conf.Client.LogSampleMaxKeys)
	}
	if !isSampledLogger(rcDefault.logger()) || !rcDefault.conf.Client.logSampleApplied {
		t.Fatal("reconnect default logger should be wrapped and marked")
	}
	_ = rcDefault.Close()

	reconnected := make(chan int, 2)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:             ts.wsURL,
			NoAuth:                 true,
			HeartbeatTime:          time.Hour,
			LogSampleEnabled:       true,
			LogSampleFirst:         2,
			LogSampleThereafter:    1,
			LogSamplePeriodSeconds: 3600,
			LogSampleMaxKeys:       16,
		},
		Logger:     base,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
		MaxRetries: 3,
		OnReconnect: func(attempt int) {
			select {
			case reconnected <- attempt:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	defer rc.Close()
	if !isSampledLogger(rc.logger()) || rc.logger() == base {
		t.Fatal("reconnect logger should be wrapped")
	}
	if rc.conf.Client.logSampleApplied != true || rc.conf.Client.Logger != nil {
		t.Fatalf("reconnect wrapping marker/ownership unexpected: %+v", rc.conf.Client)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	conn1 := <-ts.newConn
	wrapped := rc.logger()
	if rc.Current() == nil || rc.Current().Logger != wrapped {
		t.Fatal("session should reuse wrapped reconnect logger")
	}
	_ = conn1.Close()
	select {
	case <-reconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect completed callback timeout")
	}
	conn2 := <-ts.newConn
	defer conn2.Close()
	if rc.Current() == nil || rc.Current().Logger != wrapped {
		t.Fatal("reconnected session should reuse same wrapped logger pointer")
	}
	if rc.conf.Client.Logger != nil || rc.conf.Logger != wrapped {
		t.Fatal("reconnect logger ownership should stay on ReconnectConfig.Logger")
	}
}

func TestWrapReconnectLoggersBranches(t *testing.T) {
	wrapReconnectLoggers(nil)
	base1 := slog.New(&logSampleTestHandler{})
	base2 := slog.New(&logSampleTestHandler{})

	disabled := ReconnectConfig{Logger: base1, Client: ClientConfig{Logger: base2}}
	wrapReconnectLoggers(&disabled)
	if disabled.Logger != base1 || disabled.Client.Logger != base2 {
		t.Fatal("disabled sampling must not change loggers")
	}

	noLogger := ReconnectConfig{Client: ClientConfig{LogSampleEnabled: true}}
	wrapReconnectLoggers(&noLogger)
	if !isSampledLogger(noLogger.Logger) || !noLogger.Client.logSampleApplied {
		t.Fatal("no-logger reconnect config should wrap default logger")
	}
	first := noLogger.Logger
	wrapReconnectLoggers(&noLogger)
	if noLogger.Logger != first {
		t.Fatal("second wrapReconnectLoggers must be idempotent")
	}

	loggerOnly := ReconnectConfig{
		Logger: base1,
		Client: ClientConfig{LogSampleEnabled: true},
	}
	wrapReconnectLoggers(&loggerOnly)
	if !isSampledLogger(loggerOnly.Logger) || loggerOnly.Client.Logger != nil {
		t.Fatal("Logger-only reconnect config wrapping mismatch")
	}

	clientOnly := ReconnectConfig{
		Client: ClientConfig{LogSampleEnabled: true, Logger: base2},
	}
	wrapReconnectLoggers(&clientOnly)
	if clientOnly.Logger != nil || !isSampledLogger(clientOnly.Client.Logger) {
		t.Fatal("Client.Logger-only reconnect config wrapping mismatch")
	}
	if (&ReconnectClient{conf: clientOnly}).logger() != clientOnly.Client.Logger {
		t.Fatal("reconnect logger() should use wrapped Client.Logger")
	}

	bothSame := ReconnectConfig{
		Logger: base1,
		Client: ClientConfig{LogSampleEnabled: true, Logger: base1},
	}
	wrapReconnectLoggers(&bothSame)
	if bothSame.Logger == base1 || bothSame.Logger != bothSame.Client.Logger || !isSampledLogger(bothSame.Logger) {
		t.Fatal("same logger should be wrapped once and shared")
	}

	bothDiff := ReconnectConfig{
		Logger: base1,
		Client: ClientConfig{LogSampleEnabled: true, Logger: base2},
	}
	wrapReconnectLoggers(&bothDiff)
	if bothDiff.Logger == base1 || bothDiff.Client.Logger == base2 ||
		bothDiff.Logger == bothDiff.Client.Logger ||
		!isSampledLogger(bothDiff.Logger) || !isSampledLogger(bothDiff.Client.Logger) {
		t.Fatal("distinct loggers should each be wrapped once")
	}

	applied := ReconnectConfig{
		Logger: base1,
		Client: ClientConfig{LogSampleEnabled: true, Logger: base2, logSampleApplied: true},
	}
	wrapReconnectLoggers(&applied)
	if applied.Logger != base1 || applied.Client.Logger != base2 {
		t.Fatal("already applied reconnect config must be left unchanged")
	}
}

func TestLogSampleTraceAttrsPresentMissingInvalid(t *testing.T) {
	const (
		validTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		wantTraceID      = "4bf92f3577b34da6a3ce929d0e0e4736"
		wantSpanID       = "00f067aa0ba902b7"
	)
	if args := appendTraceLogArgs(nil, "", ""); len(args) != 0 {
		t.Fatalf("empty trace args = %v", args)
	}
	if args := clientConfigTraceArgs(nil); len(args) != 0 {
		t.Fatalf("nil config trace args = %v", args)
	}
	if args := clientConfigTraceArgs(&ClientConfig{HandshakeHeader: http.Header{"Traceparent": {"not-valid-raw-secret"}}}); len(args) != 0 {
		t.Fatalf("invalid trace args = %v", args)
	}

	// 建连失败关键日志包含非敏感 trace_id/span_id，且不泄露原始 traceparent。
	h := &logSampleTestHandler{}
	base := slog.New(h)
	_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:  "ws://example.invalid/ws?token=leakme",
		Logger:      base,
		Traceparent: validTraceparent,
		dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
			return nil, nil, errors.New("dial boom")
		},
	}, nil)
	if err == nil {
		t.Fatal("expected dial error")
	}
	failRecords := h.messageRecords("connect WebSocket service failed")
	if len(failRecords) != 1 {
		t.Fatalf("connect failure log count = %d", len(failRecords))
	}
	checkTraceAttrs(t, failRecords[0], wantTraceID, wantSpanID)
	if h.containsRaw(validTraceparent) || h.containsRaw("leakme") {
		t.Fatal("raw traceparent or secret leaked into logs")
	}

	// 关闭关键日志携带会话 trace 属性。
	ts := newTestWSServer(t, nil)
	hc := &logSampleTestHandler{}
	cc, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        slog.New(hc),
		Traceparent:   validTraceparent,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	_ = <-ts.newConn
	if err := cc.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return len(hc.messageRecords("connection closed")) == 1 && asyncLogDrained(cc)
	}, "close trace log not emitted")
	checkTraceAttrs(t, hc.messageRecords("connection closed")[0], wantTraceID, wantSpanID)
	if hc.containsRaw(validTraceparent) {
		t.Fatal("raw traceparent leaked into close log")
	}

	// 缺失 trace 时关闭日志不附加 trace 字段。
	hm := &logSampleTestHandler{}
	cm, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        slog.New(hm),
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	_ = <-ts.newConn
	if err := cm.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return len(hm.messageRecords("connection closed")) == 1 && asyncLogDrained(cm)
	}, "close missing-trace log not emitted")
	rec := hm.messageRecords("connection closed")[0]
	if _, ok := rec.attrs["trace_id"]; ok {
		t.Fatalf("missing trace should not attach trace_id: %+v", rec.attrs)
	}
	if _, ok := rec.attrs["span_id"]; ok {
		t.Fatalf("missing trace should not attach span_id: %+v", rec.attrs)
	}

	// 非法/缺失 trace 的建连失败日志不泄露原始头。
	hi := &logSampleTestHandler{}
	_, err = NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      "ws://example.invalid",
		Logger:          slog.New(hi),
		HandshakeHeader: http.Header{"Traceparent": {"invalid-raw-trace-secret"}},
		dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
			return nil, nil, errors.New("dial boom")
		},
	}, nil)
	if err == nil {
		t.Fatal("expected dial error")
	}
	rec = hi.messageRecords("connect WebSocket service failed")[0]
	if _, ok := rec.attrs["trace_id"]; ok {
		t.Fatal("invalid trace should not attach trace_id")
	}
	if hi.containsRaw("invalid-raw-trace-secret") {
		t.Fatal("raw invalid traceparent leaked into logs")
	}
}

func checkTraceAttrs(t *testing.T, rec logSampleTestRecord, traceID, spanID string) {
	t.Helper()
	if got, _ := rec.attrs["trace_id"].(string); got != traceID {
		t.Fatalf("trace_id = %v, want %s", rec.attrs["trace_id"], traceID)
	}
	if got, _ := rec.attrs["span_id"].(string); got != spanID {
		t.Fatalf("span_id = %v, want %s", rec.attrs["span_id"], spanID)
	}
}

func TestReconnectAttemptAndFailedLogsAttachTraceAttrs(t *testing.T) {
	const (
		validTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		wantTraceID      = "4bf92f3577b34da6a3ce929d0e0e4736"
		wantSpanID       = "00f067aa0ba902b7"
	)
	h := &logSampleTestHandler{}
	ctx, cancel := context.WithCancel(context.Background())
	rc := &ReconnectClient{
		ctx:    ctx,
		cancel: cancel,
		conf: ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:  "ws://example.invalid",
				NoAuth:      true,
				Traceparent: validTraceparent,
				dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
					return nil, nil, errors.New("dial boom")
				},
			},
			Logger:     slog.New(h),
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			MaxRetries: 1,
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	closedCh := make(chan error, 1)
	closedCh <- errors.New("closed")
	rc.reconnectWg.Add(1)
	go rc.reconnectLoop(closedCh)
	waitFor(t, 2*time.Second, func() bool {
		return len(h.messageRecords("reconnect attempt failed")) == 1 &&
			len(h.messageRecords("reconnect failed")) == 1
	}, "reconnect trace logs not emitted")
	checkTraceAttrs(t, h.messageRecords("reconnect attempt failed")[0], wantTraceID, wantSpanID)
	checkTraceAttrs(t, h.messageRecords("reconnect failed")[0], wantTraceID, wantSpanID)
	if h.containsRaw(validTraceparent) {
		t.Fatal("raw traceparent leaked into reconnect logs")
	}
}

func TestClientLogSampleConcurrentLogsAndClose(t *testing.T) {
	ts := newTestWSServer(t, nil)
	h := &logSampleTestHandler{}
	base := slog.New(h)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:             ts.wsURL,
		NoAuth:                 true,
		HeartbeatTime:          time.Hour,
		Logger:                 base,
		LogSampleEnabled:       true,
		LogSampleFirst:         2,
		LogSampleThereafter:    1,
		LogSamplePeriodSeconds: 3600,
		LogSampleMaxKeys:       32,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	_ = <-ts.newConn
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				safeLogInfo(c.logger(), "concurrent noise", "g", gid, "i", i)
				safeLogError(c.logger(), "concurrent error", "g", gid, "i", i)
				safeLogInfo(c.logger(), "concurrent keep", logsample.KeepAttr(), "g", gid, "i", i)
			}
		}(g)
	}
	closeErr := make(chan error, 1)
	go func() { closeErr <- c.Close() }()
	wg.Wait()
	if err := <-closeErr; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return len(h.messageRecords("connection closed")) == 1 && asyncLogDrained(c)
	}, "concurrent close log not emitted")
	if got := len(h.messageRecords("concurrent error")); got != 160 {
		t.Fatalf("concurrent errors = %d, want 160", got)
	}
	if got := len(h.messageRecords("concurrent keep")); got != 160 {
		t.Fatalf("concurrent keeps = %d, want 160", got)
	}
	if got := len(h.messageRecords("concurrent noise")); got != 3 {
		t.Fatalf("concurrent sampled noise = %d, want 3", got)
	}
}
