package connect

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/traceparent"
)

// validateTraceparent 校验显式配置的 ClientConfig.Traceparent 是否为合法 W3C traceparent v00。
// 空值表示未配置（保持 HandshakeHeader 既有行为）；非空但格式非法返回配置错误。
func validateTraceparent(conf *ClientConfig) error {
	if conf == nil || conf.Traceparent == "" {
		return nil
	}
	if _, err := traceparent.Parse(conf.Traceparent); err != nil {
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("traceparent is invalid: %v", err))
	}
	return nil
}

// applyTraceparentHeader 在克隆后的握手请求头上应用显式 Traceparent 配置。
// 显式 Traceparent 非空时覆盖 HandshakeHeader 中的 Traceparent（大小写不敏感替换）；
// 为空时原样返回传入头，保持用户自定义 HandshakeHeader 行为不变。
func applyTraceparentHeader(header http.Header, raw string) http.Header {
	if raw == "" {
		return header
	}
	if header == nil {
		header = make(http.Header)
	}
	for key := range header {
		if strings.EqualFold(key, "Traceparent") {
			delete(header, key)
		}
	}
	header.Set("Traceparent", raw)
	return header
}

// effectiveTraceparent 返回实际生效的出站 trace 上下文：
// 显式 ClientConfig.Traceparent 优先；否则取 HandshakeHeader 中合法的 Traceparent；
// 缺失或非法（包括用户自行提供的非法头）返回 false。
func effectiveTraceparent(conf *ClientConfig) (traceparent.TraceContext, bool) {
	if conf == nil {
		return traceparent.TraceContext{}, false
	}
	raw := conf.Traceparent
	if raw == "" {
		raw = conf.HandshakeHeader.Get("Traceparent")
	}
	if raw == "" {
		return traceparent.TraceContext{}, false
	}
	tc, err := traceparent.Parse(raw)
	if err != nil {
		return traceparent.TraceContext{}, false
	}
	return tc, true
}

// TraceID 返回当前会话最近一次握手发送的有效 traceparent 的 32 字符小写 trace-id；
// 无有效上下文或 nil 接收者返回 ""。返回值为会话内不可变快照，可并发读取。
func (c *ClientConnect) TraceID() string {
	if c == nil {
		return ""
	}
	return c.traceID
}

// SpanID 返回当前会话最近一次握手发送的有效 traceparent 的 16 字符小写 parent-id；
// 无有效上下文或 nil 接收者返回 ""。返回值为会话内不可变快照，可并发读取。
func (c *ClientConnect) SpanID() string {
	if c == nil {
		return ""
	}
	return c.spanID
}

// TraceFlags 返回当前会话最近一次握手发送的有效 traceparent 的不透明 flags 字节；
// 无有效上下文或 nil 接收者返回 0。返回值为会话内不可变快照，可并发读取。
func (c *ClientConnect) TraceFlags() byte {
	if c == nil {
		return 0
	}
	return c.traceFlags
}
