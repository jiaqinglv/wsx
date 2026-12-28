package ws

// 本文件实现根包日志采样包装与日志 trace 上下文透传辅助：
// 默认关闭时原样返回同一 logger 指针（零包装/零分配）；启用时只包装一次，
// 并识别 internal/logsample 与 connect 侧已包装的处理器避免嵌套二次采样。

import (
	"log/slog"
	"reflect"
	"time"

	"github.com/jiaqinglv/wsx/internal/logsample"
)

// serverLogSampleConfig 将 WSConfig 的日志采样字段转换为 logsample.Config。
// nil 配置返回默认关闭配置（Enabled=false），确保默认零包装。
func serverLogSampleConfig(cfg *WSConfig) logsample.Config {
	if cfg == nil {
		return logsample.Config{}
	}
	return logsample.Config{
		Enabled:    cfg.LogSampleEnabled,
		First:      cfg.LogSampleFirst,
		Thereafter: cfg.LogSampleThereafter,
		Period:     time.Duration(cfg.LogSamplePeriodSeconds) * time.Second,
		MaxKeys:    cfg.LogSampleMaxKeys,
	}
}

// wrapServerLogger 按配置包装服务器日志器：未启用时原样返回同一指针（零分配）；
// 已包装的日志器（internal/logsample 或 connect 侧包装）幂等返回原指针，
// 避免嵌套构造/配置克隆场景二次包装。
func wrapServerLogger(logger *slog.Logger, cfg logsample.Config) *slog.Logger {
	if !cfg.Enabled {
		return logger
	}
	if isSampledLogger(logger) {
		return logger
	}
	return logsample.NewLogger(logger, cfg)
}

// isSampledLogger 报告 logger 是否已由 logsample 或 connect 侧包装。
func isSampledLogger(logger *slog.Logger) bool {
	if logger == nil {
		return false
	}
	return isSampledHandler(logger.Handler())
}

// isSampledHandler 通过处理器类型识别已包装日志，避免引入 connect 包循环依赖。
func isSampledHandler(handler slog.Handler) bool {
	if handler == nil {
		return false
	}
	t := reflect.TypeOf(handler)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return isSampledHandlerType(t.PkgPath(), t.Name())
}

// isSampledHandlerType 判断包路径+类型名是否为已识别的采样包装处理器。
func isSampledHandlerType(pkgPath, name string) bool {
	switch pkgPath {
	case "github.com/jiaqinglv/wsx/internal/logsample":
		return name == "handler"
	case "github.com/jiaqinglv/wsx/connect":
		return name == "sampledLoggerHandler"
	default:
		return false
	}
}

const (
	traceIDHexLen = 32
	spanIDHexLen  = 16
)

// isValidLowerHexNonZero 校验固定长度的小写十六进制且非全零 ID（W3C traceparent 约束）。
// 不分配内存，用于日志属性透传前过滤缺失/非法值。
func isValidLowerHexNonZero(s string, length int) bool {
	if len(s) != length {
		return false
	}
	nonZero := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return false
		}
		if c != '0' {
			nonZero = true
		}
	}
	return nonZero
}

// appendTraceLogArgs 在 trace-id/span-id 合法时追加非敏感 trace_id/span_id 属性；
// 缺失或非法时不输出任何 trace 属性，绝不输出原始 traceparent。
func appendTraceLogArgs(args []any, traceID, spanID string) []any {
	if isValidLowerHexNonZero(traceID, traceIDHexLen) {
		args = append(args, "trace_id", traceID)
	}
	if isValidLowerHexNonZero(spanID, spanIDHexLen) {
		args = append(args, "span_id", spanID)
	}
	return args
}

// appendClientTraceLogArgs 从 Client 已有 trace 访问器读取合法 trace 属性并追加；
// nil Client 或缺失/非法 trace 时原样返回 args，避免泄露原始 traceparent/payload/认证数据。
func appendClientTraceLogArgs(args []any, c *Client) []any {
	if c == nil {
		return args
	}
	return appendTraceLogArgs(args, c.TraceID(), c.SpanID())
}
