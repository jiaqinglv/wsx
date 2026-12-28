package ws

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/logsample"
)

const (
	rootLogSampleTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	rootLogSampleTraceID     = "4bf92f3577b34da6a3ce929d0e0e4736"
	rootLogSampleSpanID      = "00f067aa0ba902b7"
)

type rootLogSampleRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type rootLogSampleHandler struct {
	mu      sync.Mutex
	records []rootLogSampleRecord
}

func (h *rootLogSampleHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *rootLogSampleHandler) Handle(_ context.Context, r slog.Record) error {
	rec := rootLogSampleRecord{level: r.Level, msg: r.Message, attrs: make(map[string]any)}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *rootLogSampleHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *rootLogSampleHandler) WithGroup(string) slog.Handler      { return h }

func (h *rootLogSampleHandler) messageRecords(msg string) []rootLogSampleRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []rootLogSampleRecord
	for _, rec := range h.records {
		if rec.msg == msg {
			out = append(out, rec)
		}
	}
	return out
}

func (h *rootLogSampleHandler) containsRaw(raw string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rec := range h.records {
		if rec.msg == raw {
			return true
		}
		for k, v := range rec.attrs {
			if k == raw {
				return true
			}
			if s, ok := v.(string); ok && s == raw {
				return true
			}
		}
	}
	return false
}

type rootLogSampleValueHandler struct{}

func (rootLogSampleValueHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (rootLogSampleValueHandler) Handle(context.Context, slog.Record) error { return nil }
func (h rootLogSampleValueHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h rootLogSampleValueHandler) WithGroup(string) slog.Handler           { return h }

func rootLogSampleValidConfig() *WSConfig {
	return &WSConfig{
		ServerID:             1,
		Addr:                 "127.0.0.1:0",
		GoRoutineSize:        4,
		GoRoutineBlockSize:   0,
		IdleTimeout:          1,
		HeartbeatSleepTime:   10,
		HeartbeatTimeSeconds: 1,
	}
}

func rootLogSampleEnabledConfig() *WSConfig {
	cfg := rootLogSampleValidConfig()
	cfg.LogSampleEnabled = true
	cfg.LogSampleFirst = 1
	cfg.LogSampleThereafter = 0
	cfg.LogSamplePeriodSeconds = 3600
	cfg.LogSampleMaxKeys = 64
	return cfg
}

func rootLogSampleWait(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(time.Millisecond)
	}
}

func rootLogSampleClientFrame(msgType ClientMessageType, payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(msgType))
	copy(frame[4:], payload)
	return frame
}

func TestRootLogSampleConfigWrapAndDetection(t *testing.T) {
	if cfg := serverLogSampleConfig(nil); cfg.Enabled || cfg.First != 0 || cfg.Thereafter != 0 || cfg.Period != 0 || cfg.MaxKeys != 0 {
		t.Fatalf("nil log sample config = %+v", cfg)
	}
	converted := serverLogSampleConfig(&WSConfig{
		LogSampleEnabled:       true,
		LogSampleFirst:         2,
		LogSampleThereafter:    3,
		LogSamplePeriodSeconds: 5,
		LogSampleMaxKeys:       7,
	})
	if !converted.Enabled || converted.First != 2 || converted.Thereafter != 3 ||
		converted.Period != 5*time.Second || converted.MaxKeys != 7 {
		t.Fatalf("converted log sample config = %+v", converted)
	}

	h := &rootLogSampleHandler{}
	base := slog.New(h)
	if wrapServerLogger(base, logsample.Config{Enabled: false}) != base {
		t.Fatal("disabled wrap must return same logger pointer")
	}
	if wrapServerLogger(nil, logsample.Config{Enabled: false}) != nil {
		t.Fatal("disabled wrap must preserve nil logger")
	}
	allocs := testing.AllocsPerRun(100, func() {
		if wrapServerLogger(base, logsample.Config{Enabled: false}) != base {
			panic("logger pointer changed")
		}
	})
	if allocs != 0 {
		t.Fatalf("disabled wrap allocs = %v, want 0", allocs)
	}

	enabledCfg := logsample.Config{Enabled: true}
	wrapped := wrapServerLogger(base, enabledCfg)
	if wrapped == base || !isSampledLogger(wrapped) {
		t.Fatal("enabled wrap must wrap logger")
	}
	if wrapServerLogger(wrapped, enabledCfg) != wrapped {
		t.Fatal("wrapped logger must not be re-wrapped")
	}
	if !isSampledLogger(wrapped.With("k", "v")) || !isSampledLogger(wrapped.WithGroup("g")) {
		t.Fatal("WithAttrs/WithGroup must preserve sampled detection")
	}
	if wrapServerLogger(nil, enabledCfg) == nil {
		t.Fatal("enabled wrap with nil logger must wrap default")
	}
	external := logsample.NewLogger(base, logsample.Config{Enabled: true})
	if wrapServerLogger(external, enabledCfg) != external {
		t.Fatal("external logsample logger must be reused without re-wrap")
	}

	if isSampledLogger(nil) || isSampledHandler(nil) {
		t.Fatal("nil logger/handler must not be sampled")
	}
	if isSampledHandler(rootLogSampleValueHandler{}) {
		t.Fatal("non-pointer custom handler must not be sampled")
	}
	if !isSampledHandlerType("github.com/jiaqinglv/wsx/internal/logsample", "handler") ||
		!isSampledHandlerType("github.com/jiaqinglv/wsx/connect", "sampledLoggerHandler") {
		t.Fatal("logsample/connect sampled handler types should be detected")
	}
	if isSampledHandlerType("github.com/jiaqinglv/wsx/internal/logsample", "other") ||
		isSampledHandlerType("github.com/jiaqinglv/wsx/connect", "other") ||
		isSampledHandlerType("example.com/other", "handler") {
		t.Fatal("unrelated handler types must not be detected")
	}
}

func TestRootLogSampleServerApplyChain(t *testing.T) {
	var nilSrv *Server
	nilSrv.applyLogSampleConfig(rootLogSampleEnabledConfig())

	// Default disabled: same pointer, zero extra wrapper.
	h := &rootLogSampleHandler{}
	base := slog.New(h)
	disabledSrv, err := NewServer(context.Background(), rootLogSampleValidConfig(), base, nil, nil)
	if err != nil {
		t.Fatalf("NewServer disabled: %v", err)
	}
	if disabledSrv.logger != base || disabledSrv.loggerOrDefault() != base || isSampledLogger(disabledSrv.logger) {
		t.Fatal("disabled config must keep original logger pointer")
	}
	if !disabledSrv.logSampleApplied {
		t.Fatal("disabled config should mark log sample application")
	}
	client := NewWebSocketClient(1, "disabled-client", "/", PC_WEB, nil, disabledSrv)
	if client.logger() != base {
		t.Fatal("client should share disabled server logger pointer")
	}

	// Enabled via ServerOption config mutation: final snapshot drives wrapping.
	optionHandler := &rootLogSampleHandler{}
	optionBase := slog.New(optionHandler)
	optionSrv, err := NewServer(context.Background(), rootLogSampleValidConfig(), optionBase, func(s *Server) {
		s.config.LogSampleEnabled = true
		s.config.LogSampleFirst = 1
		s.config.LogSampleThereafter = 0
		s.config.LogSamplePeriodSeconds = 3600
		s.config.LogSampleMaxKeys = 32
	}, nil)
	if err != nil {
		t.Fatalf("NewServer option mutation: %v", err)
	}
	if optionSrv.logger == optionBase || !isSampledLogger(optionSrv.logger) {
		t.Fatal("ServerOption final config must wrap logger")
	}
	if optionSrv.loggerOrDefault() != optionSrv.logger {
		t.Fatal("loggerOrDefault must return wrapped logger")
	}

	// Idempotent across repeated apply/applyConfigSnapshot and nested client construction.
	wrapped := optionSrv.logger
	if err := optionSrv.applyConfigSnapshot(); err != nil {
		t.Fatalf("applyConfigSnapshot: %v", err)
	}
	optionSrv.applyLogSampleConfig(optionSrv.config)
	if optionSrv.logger != wrapped || optionSrv.loggerOrDefault() != wrapped {
		t.Fatal("logger must be wrapped exactly once")
	}
	nestedClient := NewWebSocketClient(2, "nested", "/", PC_WEB, nil, optionSrv)
	if nestedClient.logger() != wrapped || nestedClient.config == nil || !nestedClient.config.LogSampleEnabled {
		t.Fatal("client cloned config must reuse server wrapped logger without re-wrap")
	}
	if again := wrapServerLogger(wrapped, serverLogSampleConfig(optionSrv.config)); again != wrapped {
		t.Fatal("nested wrap must be idempotent")
	}

	// Sampling behavior: ordinary info sampled, errors and KeepAttr retained.
	logger := optionSrv.loggerOrDefault()
	for i := 0; i < 5; i++ {
		logger.Info("root sampled noise", "i", i)
		logger.Error("root sampled error", "i", i)
		logger.Info("root sampled keep", logsample.KeepAttr(), "i", i)
	}
	if got := len(optionHandler.messageRecords("root sampled noise")); got != 1 {
		t.Fatalf("sampled noise count = %d, want 1", got)
	}
	if got := len(optionHandler.messageRecords("root sampled error")); got != 5 {
		t.Fatalf("error count = %d, want 5", got)
	}
	if got := len(optionHandler.messageRecords("root sampled keep")); got != 5 {
		t.Fatalf("keep count = %d, want 5", got)
	}

	// Manual apply branches: nil base with/without pointer, already applied, disabled nil.
	emptySrv := &Server{}
	emptySrv.applyLogSampleConfig(&WSConfig{})
	if emptySrv.logger != nil || emptySrv.loggerOrDefault() == nil {
		t.Fatal("disabled nil logger must keep fallback behavior")
	}
	defaultLogger := emptySrv.loggerOrDefault()
	emptySrv.applyLogSampleConfig(rootLogSampleEnabledConfig())
	if emptySrv.loggerOrDefault() != defaultLogger {
		t.Fatal("already applied server must not wrap again")
	}

	ptrSrv := &Server{}
	ptrSrv.loggerPtr.Store(base)
	ptrSrv.applyLogSampleConfig(&WSConfig{})
	if ptrSrv.logger != base || ptrSrv.loggerOrDefault() != base {
		t.Fatal("apply must pick up atomically published base logger")
	}

	nilBaseSrv := &Server{}
	nilBaseSrv.applyLogSampleConfig(rootLogSampleEnabledConfig())
	if !isSampledLogger(nilBaseSrv.logger) || nilBaseSrv.loggerOrDefault() != nilBaseSrv.logger {
		t.Fatal("enabled apply with nil base must wrap default logger")
	}

	manualSrv := &Server{logger: base}
	manualSrv.applyLogSampleConfig(rootLogSampleEnabledConfig())
	manualWrapped := manualSrv.logger
	if manualWrapped == base || !isSampledLogger(manualWrapped) {
		t.Fatal("manual server apply must wrap logger")
	}
	manualSrv.applyLogSampleConfig(rootLogSampleEnabledConfig())
	if manualSrv.logger != manualWrapped {
		t.Fatal("manual apply must be idempotent")
	}

	// Manual Start with Config applies sampling before failing listen.
	startHandler := &rootLogSampleHandler{}
	startBase := slog.New(startHandler)
	startSrv := &Server{
		config:      rootLogSampleEnabledConfig(),
		logger:      startBase,
		HttpServer:  &http.Server{},
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		wg:          new(sync.WaitGroup),
		listenFn: func(string, string) (net.Listener, error) {
			return nil, errors.New("listen stop")
		},
	}
	if err := startSrv.Start(context.Background()); err == nil {
		t.Fatal("manual Start with failing listener should error")
	}
	if startSrv.logger == startBase || !isSampledLogger(startSrv.logger) {
		t.Fatal("manual Start must apply log sampling from Config")
	}
}

func TestRootLogSampleTraceAttrHelpers(t *testing.T) {
	baseArgs := []any{"k", "v"}
	if got := appendTraceLogArgs(baseArgs, "", ""); len(got) != len(baseArgs) {
		t.Fatalf("empty trace args = %v", got)
	}
	if got := appendTraceLogArgs(baseArgs, "bad", "bad"); len(got) != len(baseArgs) {
		t.Fatalf("invalid trace args = %v", got)
	}
	got := appendTraceLogArgs(baseArgs, rootLogSampleTraceID, rootLogSampleSpanID)
	if len(got) != 6 || got[2] != "trace_id" || got[3] != rootLogSampleTraceID ||
		got[4] != "span_id" || got[5] != rootLogSampleSpanID {
		t.Fatalf("valid trace args = %v", got)
	}
	if got := appendTraceLogArgs(nil, rootLogSampleTraceID, ""); len(got) != 2 || got[0] != "trace_id" {
		t.Fatalf("trace-only args = %v", got)
	}
	if got := appendTraceLogArgs(nil, "", rootLogSampleSpanID); len(got) != 2 || got[0] != "span_id" {
		t.Fatalf("span-only args = %v", got)
	}

	invalidTraceIDs := []string{
		"short",
		"4BF92F3577B34DA6A3CE929D0E0E4736", // uppercase
		"4bf92f3577b34da6a3ce929d0e0e473g", // non-hex
		"00000000000000000000000000000000", // all zero
	}
	for _, id := range invalidTraceIDs {
		if got := appendTraceLogArgs(nil, id, ""); len(got) != 0 {
			t.Fatalf("invalid trace id %q produced args %v", id, got)
		}
	}
	invalidSpanIDs := []string{
		"short",
		"00F067AA0BA902B7",
		"00f067aa0ba902bg",
		"0000000000000000",
	}
	for _, id := range invalidSpanIDs {
		if got := appendTraceLogArgs(nil, "", id); len(got) != 0 {
			t.Fatalf("invalid span id %q produced args %v", id, got)
		}
	}

	if got := appendClientTraceLogArgs([]any{"k", "v"}, nil); len(got) != 2 {
		t.Fatalf("nil client trace args = %v", got)
	}
	missing := &Client{}
	if got := appendClientTraceLogArgs(nil, missing); len(got) != 0 {
		t.Fatalf("missing client trace args = %v", got)
	}
	traced := &Client{}
	traced.setInboundTraceparent(rootLogSampleTraceparent)
	got = appendClientTraceLogArgs([]any{"id", 1}, traced)
	if len(got) != 6 || got[2] != "trace_id" || got[3] != rootLogSampleTraceID ||
		got[4] != "span_id" || got[5] != rootLogSampleSpanID {
		t.Fatalf("traced client args = %v", got)
	}
	malformed := &Client{connState: testClientConnState(NO_CONN, false, false, "")}
	if got := appendClientTraceLogArgs(nil, malformed); len(got) != 0 {
		t.Fatalf("malformed client trace args = %v", got)
	}
}

func TestRootLogSampleUpgradeTraceAndCloseLogs(t *testing.T) {
	// Present trace with OnConnect failure + close: trace attrs present, no raw leak.
	h := &rootLogSampleHandler{}
	cfg := rootLogSampleEnabledConfig()
	cfg.AllowAllOrigins = true
	connectCh := make(chan *Client, 1)
	srv, err := NewServer(context.Background(), cfg, slog.New(h), nil, func(_ *http.Request, c *Client) error {
		connectCh <- c
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	conn, resp, err := dialer.Dial("ws"+ts.URL[len("http"):], http.Header{"Traceparent": {rootLogSampleTraceparent}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial valid trace: %v", err)
	}
	defer conn.Close()
	var client *Client
	select {
	case client = <-connectCh:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect not called")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("client Close: %v", err)
	}
	records := h.messageRecords("[Close] connection closed")
	if len(records) != 1 {
		t.Fatalf("close records = %d, want 1", len(records))
	}
	rec := records[0]
	if rec.attrs["trace_id"] != rootLogSampleTraceID || rec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("close trace attrs = %v", rec.attrs)
	}
	if keep, _ := rec.attrs[logsample.KeepAttrKey].(bool); !keep {
		t.Fatalf("close log missing keep attr: %v", rec.attrs)
	}
	if h.containsRaw(rootLogSampleTraceparent) || h.containsRaw("4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7") {
		t.Fatal("raw traceparent leaked into logs")
	}

	// OnConnect failure key error log also carries non-sensitive trace attrs.
	hFail := &rootLogSampleHandler{}
	failCfg := rootLogSampleEnabledConfig()
	failCfg.AllowAllOrigins = true
	failSrv, err := NewServer(context.Background(), failCfg, slog.New(hFail), nil, func(*http.Request, *Client) error {
		return errors.New("root connect boom")
	})
	if err != nil {
		t.Fatalf("NewServer fail: %v", err)
	}
	tsFail := httptest.NewServer(http.HandlerFunc(failSrv.UpgradeHTTP))
	defer tsFail.Close()
	connFail, respFail, _ := dialer.Dial("ws"+tsFail.URL[len("http"):], http.Header{"Traceparent": {rootLogSampleTraceparent}})
	if respFail != nil && respFail.Body != nil {
		_ = respFail.Body.Close()
	}
	if connFail != nil {
		_ = connFail.Close()
	}
	rootLogSampleWait(t, 2*time.Second, func() bool {
		return len(hFail.messageRecords("on connect failed")) == 1
	}, "on connect failed log not emitted")
	failRec := hFail.messageRecords("on connect failed")[0]
	if failRec.level < slog.LevelError {
		t.Fatalf("on connect failed level = %v", failRec.level)
	}
	if failRec.attrs["trace_id"] != rootLogSampleTraceID || failRec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("on connect failed trace attrs = %v", failRec.attrs)
	}
	if hFail.containsRaw(rootLogSampleTraceparent) {
		t.Fatal("raw traceparent leaked into on connect failed log")
	}

	// Missing trace: no trace attrs.
	hMissing := &rootLogSampleHandler{}
	cfgMissing := rootLogSampleEnabledConfig()
	cfgMissing.AllowAllOrigins = true
	connectMissing := make(chan *Client, 1)
	srvMissing, err := NewServer(context.Background(), cfgMissing, slog.New(hMissing), nil, func(_ *http.Request, c *Client) error {
		connectMissing <- c
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer missing: %v", err)
	}
	tsMissing := httptest.NewServer(http.HandlerFunc(srvMissing.UpgradeHTTP))
	defer tsMissing.Close()
	connMissing, respMissing, err := dialer.Dial("ws"+tsMissing.URL[len("http"):], nil)
	if respMissing != nil && respMissing.Body != nil {
		_ = respMissing.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial missing trace: %v", err)
	}
	defer connMissing.Close()
	var clientMissing *Client
	select {
	case clientMissing = <-connectMissing:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect missing not called")
	}
	if err := clientMissing.Close(); err != nil {
		t.Fatalf("client Close missing: %v", err)
	}
	missingRecords := hMissing.messageRecords("[Close] connection closed")
	if len(missingRecords) != 1 {
		t.Fatalf("missing close records = %d", len(missingRecords))
	}
	if _, ok := missingRecords[0].attrs["trace_id"]; ok {
		t.Fatalf("missing trace should not attach trace_id: %v", missingRecords[0].attrs)
	}
	if _, ok := missingRecords[0].attrs["span_id"]; ok {
		t.Fatalf("missing trace should not attach span_id: %v", missingRecords[0].attrs)
	}

	// Invalid trace: ignored, no attrs and raw header not leaked.
	const invalidRaw = "invalid-raw-trace-secret-root"
	hInvalid := &rootLogSampleHandler{}
	cfgInvalid := rootLogSampleEnabledConfig()
	cfgInvalid.AllowAllOrigins = true
	connectInvalid := make(chan *Client, 1)
	srvInvalid, err := NewServer(context.Background(), cfgInvalid, slog.New(hInvalid), nil, func(_ *http.Request, c *Client) error {
		connectInvalid <- c
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer invalid: %v", err)
	}
	tsInvalid := httptest.NewServer(http.HandlerFunc(srvInvalid.UpgradeHTTP))
	defer tsInvalid.Close()
	connInvalid, respInvalid, err := dialer.Dial("ws"+tsInvalid.URL[len("http"):], http.Header{"Traceparent": {invalidRaw}})
	if respInvalid != nil && respInvalid.Body != nil {
		_ = respInvalid.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial invalid trace: %v", err)
	}
	defer connInvalid.Close()
	var clientInvalid *Client
	select {
	case clientInvalid = <-connectInvalid:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect invalid not called")
	}
	if err := clientInvalid.Close(); err != nil {
		t.Fatalf("client Close invalid: %v", err)
	}
	invalidRecords := hInvalid.messageRecords("[Close] connection closed")
	if len(invalidRecords) != 1 {
		t.Fatalf("invalid close records = %d", len(invalidRecords))
	}
	if _, ok := invalidRecords[0].attrs["trace_id"]; ok {
		t.Fatalf("invalid trace should not attach trace_id: %v", invalidRecords[0].attrs)
	}
	if hInvalid.containsRaw(invalidRaw) {
		t.Fatal("raw invalid traceparent leaked into logs")
	}
}

func TestRootLogSampleKeyLogsKeepAndQueueAuthTrace(t *testing.T) {
	h := &rootLogSampleHandler{}
	base := slog.New(h)
	srv, err := NewServer(context.Background(), rootLogSampleEnabledConfig(), base, nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Pre-exhaust close/auth Info message quota; KeepAttr records must still be retained.
	logger := srv.loggerOrDefault()
	logger.Info("[Close] connection closed", "pre", true)
	logger.Info("客户端未经过认证不能发送非认证消息", "pre", true)

	client := NewWebSocketClient(501, "auth-fail", "/", PC_WEB, nil, srv)
	client.setInboundTraceparent(rootLogSampleTraceparent)
	if client.handleMessageWithScope(websocket.BinaryMessage, rootLogSampleClientFrame(HEARTBEAT, []byte("x")), nil, nil) {
		t.Fatal("unauthenticated non-auth message should stop handling")
	}
	closeRecords := h.messageRecords("[Close] connection closed")
	if len(closeRecords) != 2 {
		t.Fatalf("close records after pre-exhaust = %d, want 2", len(closeRecords))
	}
	closeRec := closeRecords[1]
	if keep, _ := closeRec.attrs[logsample.KeepAttrKey].(bool); !keep {
		t.Fatalf("close record missing keep attr: %v", closeRec.attrs)
	}
	if closeRec.attrs["trace_id"] != rootLogSampleTraceID || closeRec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("close record trace attrs = %v", closeRec.attrs)
	}
	authRecords := h.messageRecords("客户端未经过认证不能发送非认证消息")
	if len(authRecords) != 2 {
		t.Fatalf("auth failure records = %d, want 2", len(authRecords))
	}
	authRec := authRecords[1]
	if keep, _ := authRec.attrs[logsample.KeepAttrKey].(bool); !keep {
		t.Fatalf("auth failure record missing keep attr: %v", authRec.attrs)
	}
	if authRec.attrs["trace_id"] != rootLogSampleTraceID || authRec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("auth failure trace attrs = %v", authRec.attrs)
	}

	// Queue full Error log is retained (Error+) and carries trace attrs.
	queueClient := NewWebSocketClient(502, "queue-full", "/", PC_WEB, nil, srv)
	queueClient.setInboundTraceparent(rootLogSampleTraceparent)
	queueClient.logNow = func() time.Time { return time.Unix(1700000000, 0) }
	logger.Error("error report queue full, dropping error report", "pre", true)
	queueClient.logReportQueueDrop(DATA_SCHEMA_ERROR)
	queueRecords := h.messageRecords("error report queue full, dropping error report")
	if len(queueRecords) != 2 {
		t.Fatalf("queue full records = %d, want 2", len(queueRecords))
	}
	queueRec := queueRecords[1]
	if queueRec.level < slog.LevelError {
		t.Fatalf("queue full log level = %v, want >= Error", queueRec.level)
	}
	if queueRec.attrs["trace_id"] != rootLogSampleTraceID || queueRec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("queue full trace attrs = %v", queueRec.attrs)
	}

	// Fallback event error log carries trace attrs too.
	queueClient.OnError = nil
	queueClient.reportError(DATA_SCHEMA_ERROR, errors.New("fallback boom"))
	eventRecords := h.messageRecords("event error")
	if len(eventRecords) == 0 {
		t.Fatal("fallback event error log missing")
	}
	lastEvent := eventRecords[len(eventRecords)-1]
	if lastEvent.attrs["trace_id"] != rootLogSampleTraceID || lastEvent.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("event error trace attrs = %v", lastEvent.attrs)
	}

	// Close-stage panic error log carries trace attrs.
	queueClient.runCloseStage("root close stage panic", func() { panic("stage boom") })
	stageRecords := h.messageRecords("root close stage panic")
	if len(stageRecords) != 1 || stageRecords[0].attrs["trace_id"] != rootLogSampleTraceID {
		t.Fatalf("close stage records = %+v", stageRecords)
	}

	// Client panic log is Error-level retained and carries trace attrs.
	queueClient.logPanic("Client.Close", "panic boom", []byte("stack"))
	panicRecords := h.messageRecords("user callback panic recovered")
	if len(panicRecords) == 0 {
		t.Fatal("client panic log missing")
	}
	panicRec := panicRecords[len(panicRecords)-1]
	if panicRec.level < slog.LevelError || panicRec.attrs["trace_id"] != rootLogSampleTraceID ||
		panicRec.attrs["span_id"] != rootLogSampleSpanID {
		t.Fatalf("client panic log = %+v", panicRec)
	}
}

func TestRootLogSampleConcurrentLogsAndApply(t *testing.T) {
	h := &rootLogSampleHandler{}
	base := slog.New(h)
	cfg := rootLogSampleEnabledConfig()
	cfg.LogSampleFirst = 2
	cfg.LogSampleThereafter = 1

	srv := &Server{logger: base}
	srv.applyLogSampleConfig(cfg)
	client := NewWebSocketClient(601, "concurrent", "/", PC_WEB, nil, srv)
	client.setInboundTraceparent(rootLogSampleTraceparent)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				client.logger().Info("root concurrent noise", "g", gid, "i", i)
				client.logger().Error("root concurrent error", "g", gid, "i", i)
				client.logger().Info("root concurrent keep", logsample.KeepAttr(), "g", gid, "i", i)
			}
		}(g)
	}
	closeErr := make(chan error, 1)
	go func() { closeErr <- client.Close() }()
	wg.Wait()
	if err := <-closeErr; err != nil {
		t.Fatalf("concurrent Close: %v", err)
	}
	rootLogSampleWait(t, 2*time.Second, func() bool {
		return len(h.messageRecords("[Close] connection closed")) == 1
	}, "concurrent close log not emitted")
	if got := len(h.messageRecords("root concurrent noise")); got != 3 {
		t.Fatalf("concurrent noise = %d, want 3", got)
	}
	if got := len(h.messageRecords("root concurrent error")); got != 160 {
		t.Fatalf("concurrent errors = %d, want 160", got)
	}
	if got := len(h.messageRecords("root concurrent keep")); got != 160 {
		t.Fatalf("concurrent keeps = %d, want 160", got)
	}

	// Concurrent apply must wrap exactly once and publish same pointer.
	applyBase := slog.New(&rootLogSampleHandler{})
	applySrv := &Server{logger: applyBase}
	results := make(chan *slog.Logger, 8)
	var applyWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		applyWG.Add(1)
		go func() {
			defer applyWG.Done()
			applySrv.applyLogSampleConfig(cfg)
			results <- applySrv.loggerOrDefault()
		}()
	}
	applyWG.Wait()
	close(results)
	first := <-results
	if first == applyBase || !isSampledLogger(first) {
		t.Fatal("concurrent apply must wrap logger")
	}
	for got := range results {
		if got != first {
			t.Fatal("concurrent apply returned different wrapped logger")
		}
	}
}
