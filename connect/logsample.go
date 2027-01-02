package connect

import (
	"context"
	"log/slog"
	"reflect"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/logsample"
)

const (
	defaultLogSampleFirst         = 1
	defaultLogSamplePeriodSeconds = 1
	defaultLogSampleMaxKeys       = 1024
)

// Clone 返回配置深拷贝（nil 安全）；切片、握手头与 TLS 配置均独立复制，
// Logger 指针按值共享，调用方修改副本不会影响原配置。
func (c *ClientConfig) Clone() *ClientConfig {
	if c == nil {
		return nil
	}
	cp := *c
	if c.EventNameWhitelist != nil {
		cp.EventNameWhitelist = append([]string(nil), c.EventNameWhitelist...)
	}
	if c.HandshakeHeader != nil {
		cp.HandshakeHeader = c.HandshakeHeader.Clone()
	}
	if c.TLSClientConfig != nil {
		cp.TLSClientConfig = cloneTLSConfig(c.TLSClientConfig)
	}
	if c.Dialer != nil {
		dialer := *c.Dialer
		if dialer.Subprotocols != nil {
			dialer.Subprotocols = append([]string(nil), dialer.Subprotocols...)
		}
		dialer.TLSClientConfig = cloneTLSConfig(dialer.TLSClientConfig)
		cp.Dialer = &dialer
	}
	return &cp
}

// ApplyDefaults 为未配置字段填充默认值（nil 安全，原地生效）。
func (c *ClientConfig) ApplyDefaults() {
	if c == nil {
		return
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = defaultConnectTimeout
	}
	if c.MaxMessageSize <= 0 {
		c.MaxMessageSize = defaultMaxMessageSize
	}
	if c.ProtocolVersion == "" {
		c.ProtocolVersion = "auto"
	}
	if c.MalformedFramePolicy == "" {
		c.MalformedFramePolicy = "strict"
	}
	applyClientLogSampleDefaults(c)
}

// applyClientLogSampleDefaults 为客户端日志采样配置填充默认值。
func applyClientLogSampleDefaults(c *ClientConfig) {
	if c == nil {
		return
	}
	if c.LogSampleFirst == 0 {
		c.LogSampleFirst = defaultLogSampleFirst
	}
	if c.LogSamplePeriodSeconds == 0 {
		c.LogSamplePeriodSeconds = defaultLogSamplePeriodSeconds
	}
	if c.LogSampleMaxKeys == 0 {
		c.LogSampleMaxKeys = defaultLogSampleMaxKeys
	}
}

// Validate 校验配置（nil 安全）；规则与构造路径保持一致，配置错误包装 ws.ErrConfigInvalid。
func (c *ClientConfig) Validate() error {
	if c == nil {
		return configError(ws.ConfigErrorCodeNil, "config is nil")
	}
	if _, err := normalizeEventNameWhitelist(c.EventNameWhitelist); err != nil {
		return err
	}
	writeTimeout := c.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	if _, err := normalizeSendQueueConfig(c.SendQueue, writeTimeout); err != nil {
		return err
	}
	if err := validateWriteEngineMode(c.WriteEngineMode); err != nil {
		return err
	}
	if err := validateAuthGateMode(c.AuthGateMode); err != nil {
		return err
	}
	if err := validateWriteBatchMode(c.WriteBatchMode); err != nil {
		return err
	}
	if err := validateRequireTLS(c); err != nil {
		return err
	}
	if err := validateTraceparent(c); err != nil {
		return err
	}
	if err := validateMalformedFramePolicy(c); err != nil {
		return err
	}
	if err := validateProtocolConfig(c); err != nil {
		return err
	}
	return validateClientLogSampleConfig(c)
}

// validateClientLogSampleConfig 校验日志采样字段：负数一律非法（与 root 配置一致），
// 0 表示使用默认值；未启用采样时同样执行校验。
func validateClientLogSampleConfig(conf *ClientConfig) error {
	if conf == nil {
		return nil
	}
	if conf.LogSampleFirst < 0 {
		return configError(ws.ConfigErrorCodeLogSampleFirst, "log_sample_first must not be negative")
	}
	if conf.LogSampleThereafter < 0 {
		return configError(ws.ConfigErrorCodeLogSampleThereafter, "log_sample_thereafter must not be negative")
	}
	if conf.LogSamplePeriodSeconds < 0 {
		return configError(ws.ConfigErrorCodeLogSamplePeriod, "log_sample_period_seconds must not be negative")
	}
	if conf.LogSampleMaxKeys < 0 {
		return configError(ws.ConfigErrorCodeLogSampleMaxKeys, "log_sample_max_keys must not be negative")
	}
	return nil
}

// clientLogSampleConfig 将 ClientConfig 采样字段转换为 logsample.Config。
func clientLogSampleConfig(conf *ClientConfig) logsample.Config {
	if conf == nil {
		return logsample.Config{}
	}
	return logsample.Config{
		Enabled:    conf.LogSampleEnabled,
		First:      conf.LogSampleFirst,
		Thereafter: conf.LogSampleThereafter,
		Period:     time.Duration(conf.LogSamplePeriodSeconds) * time.Second,
		MaxKeys:    conf.LogSampleMaxKeys,
	}
}

// sampledLoggerHandler 是 connect 侧对 logsample 包装器的轻量标记层，
// 用于在嵌套构造/公有无相互传递时识别已包装 logger，避免二次采样包装。
type sampledLoggerHandler struct {
	inner slog.Handler
}

var _ slog.Handler = (*sampledLoggerHandler)(nil)

// Enabled 透传底层 handler 的日志级别判定。
func (h *sampledLoggerHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

// Handle 透传底层 handler 的日志处理。
func (h *sampledLoggerHandler) Handle(ctx context.Context, r slog.Record) error {
	return h.inner.Handle(ctx, r)
}

// WithAttrs 透传属性复制并保持包装标记。
func (h *sampledLoggerHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &sampledLoggerHandler{inner: h.inner.WithAttrs(attrs)}
}

// WithGroup 透传分组复制并保持包装标记。
func (h *sampledLoggerHandler) WithGroup(name string) slog.Handler {
	return &sampledLoggerHandler{inner: h.inner.WithGroup(name)}
}

// isSampledLogger 判断 logger 是否已带采样包装，避免重复包装。
func isSampledLogger(logger *slog.Logger) bool {
	if logger == nil {
		return false
	}
	handler := logger.Handler()
	if _, ok := handler.(*sampledLoggerHandler); ok {
		return true
	}
	return isLogsampleHandler(handler)
}

// isLogsampleHandler 识别外部直接通过 internal/logsample.NewLogger 包装的处理器
// （类型未导出，按包路径+类型名判断），避免嵌套构造重复采样。
func isLogsampleHandler(handler slog.Handler) bool {
	if handler == nil {
		return false
	}
	t := reflect.TypeOf(handler)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == "github.com/jiaqinglv/wsx/internal/logsample" && t.Name() == "handler"
}

// wrapClientLogger 按配置包装日志器：未启用时原样返回同一指针（零开销）；
// 已由本侧包装的日志器幂等返回原指针，避免嵌套构造二次包装。
func wrapClientLogger(logger *slog.Logger, cfg logsample.Config) *slog.Logger {
	if !cfg.Enabled {
		return logger
	}
	if isSampledLogger(logger) {
		return logger
	}
	wrapped := logsample.NewLogger(logger, cfg)
	return slog.New(&sampledLoggerHandler{inner: wrapped.Handler()})
}

// wrapReconnectLoggers 在重连实例构造时一次性包装其生效日志器（自身与底层会话），
// 保证重连重建 session 复用同一包装实例且不二次包装；未启用时完全不修改配置。
func wrapReconnectLoggers(conf *ReconnectConfig) {
	if conf == nil || !conf.Client.LogSampleEnabled || conf.Client.logSampleApplied {
		return
	}
	cfg := clientLogSampleConfig(&conf.Client)
	switch {
	case conf.Logger != nil && conf.Client.Logger != nil:
		if conf.Logger == conf.Client.Logger {
			wrapped := wrapClientLogger(conf.Logger, cfg)
			conf.Logger = wrapped
			conf.Client.Logger = wrapped
		} else {
			conf.Logger = wrapClientLogger(conf.Logger, cfg)
			conf.Client.Logger = wrapClientLogger(conf.Client.Logger, cfg)
		}
	case conf.Logger != nil:
		conf.Logger = wrapClientLogger(conf.Logger, cfg)
	case conf.Client.Logger != nil:
		conf.Client.Logger = wrapClientLogger(conf.Client.Logger, cfg)
	default:
		conf.Logger = wrapClientLogger(nil, cfg)
	}
	conf.Client.logSampleApplied = true
}

// appendTraceLogArgs 仅在已有 trace 字段时追加非敏感 trace_id/span_id 属性。
func appendTraceLogArgs(args []any, traceID, spanID string) []any {
	if traceID != "" {
		args = append(args, "trace_id", traceID)
	}
	if spanID != "" {
		args = append(args, "span_id", spanID)
	}
	return args
}

// clientConfigTraceArgs 返回配置中有效 traceparent 的 trace_id/span_id；
// 缺失或非法时不返回任何属性，绝不输出原始 traceparent。
func clientConfigTraceArgs(conf *ClientConfig) []any {
	tc, ok := effectiveTraceparent(conf)
	if !ok {
		return nil
	}
	return []any{"trace_id", tc.TraceIDString(), "span_id", tc.ParentIDString()}
}
