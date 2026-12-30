package safecall

import (
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	// maxLogTextBytes 限制单条日志文本（错误/panic 值）长度，避免巨型错误撑爆日志。
	maxLogTextBytes = 1024
	// maxLogStackBytes / maxLogStackLines 限制 panic 栈大小与深度。
	maxLogStackBytes = 4096
	maxLogStackLines = 32
)

var (
	urlPattern        = regexp.MustCompile(`(?i)\b(?:https?|wss?|ftp)://[^\s"'<>]+`)
	authHeaderPattern = regexp.MustCompile(`(?i)\b(authorization\s*[:=]\s*)(?:bearer\s+|basic\s+)?([^\s,;"']+)`)
	bearerPattern     = regexp.MustCompile(`(?i)\b(bearer|basic)\s+([A-Za-z0-9._~+/=-]{4,})`)
	sensitiveKVRE     = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|token|secret|password|passwd|api_key|apikey|key|auth|signature|sig|cookie|set-cookie)\b(\s*[:=]\s*)([^\s,;"'&]+)`)
	jwtPattern        = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`)
)

// RedactString 对日志文本做敏感信息脱敏并截断长度。
// 覆盖 URL userinfo/敏感路径/查询参数、Authorization/Bearer、token=... 赋值与 JWT。
func RedactString(s string) string {
	if s == "" {
		return s
	}
	return truncateString(redactRaw(s), maxLogTextBytes)
}

// redactRaw 对文本执行 URL 与赋值/查询敏感信息脱敏。
func redactRaw(s string) string {
	// URL 先单独解析脱敏，避免后续赋值规则只替换查询值而保留 userinfo/路径敏感段。
	s = urlPattern.ReplaceAllStringFunc(s, redactURL)
	s = authHeaderPattern.ReplaceAllString(s, "${1}REDACTED")
	s = bearerPattern.ReplaceAllString(s, "${1} REDACTED")
	s = sensitiveKVRE.ReplaceAllString(s, "${1}${2}REDACTED")
	s = jwtPattern.ReplaceAllString(s, "REDACTED")
	return s
}

// redactURL 解析并脱敏 URL 中的 userinfo、路径与查询参数。
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "[redacted-url]"
	}
	if u.User != nil {
		u.User = url.User("REDACTED")
	}
	if u.Path != "" && u.Path != "/" {
		segs := strings.Split(u.Path, "/")
		redactNext := false
		for i, seg := range segs {
			if seg == "" {
				continue
			}
			lower := strings.ToLower(seg)
			if redactNext || isSensitivePathSegment(seg, lower) {
				segs[i] = "REDACTED"
				redactNext = segmentMarksFollowingSecret(lower)
				continue
			}
			redactNext = false
		}
		u.Path = strings.Join(segs, "/")
		u.RawPath = ""
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			q.Set(k, "REDACTED")
		}
		u.RawQuery = q.Encode()
	}
	u.Fragment = ""
	return u.String()
}

// isSensitivePathSegment 判断路径段是否可能是敏感值。
func isSensitivePathSegment(seg, lower string) bool {
	if len(seg) >= 16 {
		return true
	}
	for _, marker := range []string{"token", "secret", "password", "passwd", "apikey", "api_key", "jwt", "bearer"} {
		if lower == marker || strings.Contains(lower, marker) {
			return true
		}
	}
	return strings.ContainsAny(seg, "=~")
}

// segmentMarksFollowingSecret 判断路径段是否标示其后段为敏感值。
func segmentMarksFollowingSecret(lower string) bool {
	switch lower {
	case "token", "secret", "password", "passwd", "key", "auth", "jwt", "bearer":
		return true
	default:
		return false
	}
}

// truncateString 按字节上界截断并保持 UTF-8 有效，总长度不超过 max。
func truncateString(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	const suffix = "..."
	if maxBytes <= len(suffix) {
		return s[:maxBytes]
	}
	cut := maxBytes - len(suffix)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + suffix
}

// BoundStack 限制 panic 栈深度与长度，并做敏感信息脱敏。
func BoundStack(stack []byte) string {
	if len(stack) == 0 {
		return ""
	}
	lines := strings.Split(string(stack), "\n")
	if len(lines) > maxLogStackLines {
		lines = append(lines[:maxLogStackLines], "...(stack truncated)")
	}
	bounded := strings.Join(lines, "\n")
	return truncateString(redactRaw(bounded), maxLogStackBytes)
}

// redactedLogError 是已脱敏错误的内部包装类型。
type redactedLogError struct {
	msg string
}

// Error 返回已脱敏的错误文本。
func (e *redactedLogError) Error() string { return e.msg }

// redactError 对错误文本脱敏，未变化时保留原错误。
func redactError(err error) error {
	if err == nil {
		return nil
	}
	msg := RedactString(err.Error())
	if msg == err.Error() {
		return err
	}
	return &redactedLogError{msg: msg}
}

// sanitizeLogArgs 对日志参数中的字符串/错误/Attr/Stringer 递归脱敏。
func sanitizeLogArgs(args []any) []any {
	if len(args) == 0 {
		return args
	}
	out := make([]any, len(args))
	copy(out, args)
	for i, arg := range out {
		switch v := arg.(type) {
		case string:
			out[i] = RedactString(v)
		case []byte:
			out[i] = RedactString(string(v))
		case error:
			out[i] = redactError(v)
		case slog.Attr:
			out[i] = sanitizeAttr(v)
		case slog.Value:
			out[i] = sanitizeValue(v)
		case fmt.Stringer:
			// 仅在文本变化时包装，避免改变调用方可见的类型。
			if v != nil {
				raw := v.String()
				if redacted := RedactString(raw); redacted != raw {
					out[i] = &redactedStringer{msg: redacted, v: v}
				}
			}
		}
	}
	return out
}

// redactedStringer 包装文本已变化的 Stringer。
type redactedStringer struct {
	msg string
	v   fmt.Stringer
}

// String 返回已脱敏的 Stringer 文本。
func (s *redactedStringer) String() string { return s.msg }

// sanitizePanicValue 将 panic 值转字符串并脱敏。
func sanitizePanicValue(r any) string {
	return RedactString(fmt.Sprint(r))
}

// sanitizeRecord 对 slog.Record 做最终兜底脱敏（消息与文本属性），避免其他入口直接携带敏感值。
func sanitizeRecord(r slog.Record) slog.Record {
	clone := slog.NewRecord(r.Time, r.Level, RedactString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clone.AddAttrs(sanitizeAttr(a))
		return true
	})
	return clone
}

// sanitizeAttr 对 slog.Attr 的值递归脱敏。
func sanitizeAttr(a slog.Attr) slog.Attr {
	a.Value = sanitizeValue(a.Value)
	return a
}

// sanitizeValue 按 slog.Value 类型递归脱敏。
func sanitizeValue(v slog.Value) slog.Value {
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(RedactString(v.String()))
	case slog.KindAny:
		val := v.Any()
		if err, ok := val.(error); ok && err != nil {
			return slog.AnyValue(redactError(err))
		}
		return slog.StringValue(RedactString(fmt.Sprint(val)))
	case slog.KindGroup:
		attrs := v.Group()
		out := make([]slog.Attr, len(attrs))
		for i, a := range attrs {
			out[i] = sanitizeAttr(a)
		}
		return slog.GroupValue(out...)
	default:
		return v
	}
}
