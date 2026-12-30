package connect

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/jiaqinglv/wsx"
)

// panicToError 将 panic 值转换为 error。
func panicToError(r any) error {
	if err, ok := r.(error); ok {
		return err
	}
	return fmt.Errorf("panic: %v", r)
}

// safeLogPanic 记录回调 panic 栈；日志器自身 panic 时静默忽略，避免二次击穿。
func safeLogPanic(logger *slog.Logger, where string, r any, stack []byte) {
	defer func() {
		_ = recover()
	}()
	loggerOr(logger).Error("user callback panic recovered", "where", where, "panic", fmt.Sprint(r), "stack", string(stack))
}

// safeLogError 记录错误日志；日志器自身 panic 时静默忽略。
func safeLogError(logger *slog.Logger, msg string, args ...any) {
	defer func() {
		_ = recover()
	}()
	loggerOr(logger).Error(msg, args...)
}

// safeLogInfo 记录信息日志；日志器自身 panic 时静默忽略。
func safeLogInfo(logger *slog.Logger, msg string, args ...any) {
	defer func() {
		_ = recover()
	}()
	loggerOr(logger).Info(msg, args...)
}

// safeInvoke 执行无返回值回调并隔离 panic（记录栈日志）。
func safeInvoke(logger *slog.Logger, where string, fn func()) (panicErr error) {
	defer func() {
		if r := recover(); r != nil {
			panicErr = panicToError(r)
			safeLogPanic(logger, where, r, debug.Stack())
		}
	}()
	fn()
	return nil
}

// safeInvokeErr 执行返回 error 的回调并隔离 panic。
// panic 时返回转换后的 error 与 panicked=true。
func safeInvokeErr(logger *slog.Logger, where string, fn func() error) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicToError(r)
			panicked = true
			safeLogPanic(logger, where, r, debug.Stack())
		}
	}()
	return false, fn()
}

// parseGoroutineID 从 runtime.Stack 首行解析 goroutine ID，无法解析时返回 0。
func parseGoroutineID(line string) uint64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	id, _ := strconv.ParseUint(fields[1], 10, 64)
	return id
}

// currentGoroutineID 返回当前 goroutine ID。
func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	return parseGoroutineID(string(buf[:n]))
}

// sensitiveAssignmentRE 匹配键值形式的凭据（=、:、JSON 引号、URL 百分号编码分隔符），
// 以及 Authorization 后的 Bearer/Basic 方案与独立 Bearer/Basic token。
// 保留敏感键前缀到分隔符/方案，仅将实际凭据值替换为 REDACTED。
var sensitiveAssignmentRE = regexp.MustCompile(`(?i)(\b(?:access[_-]?token|refresh[_-]?token|id[_-]?token|token|secret|password|passwd|api[_-]?key|apikey|private[_-]?key|client[_-]?secret|key|authorization|auth|signature|sig|cookie|session|credential)(?:\s*\\?["']?\s*(?:=|:|%3D|%3A)\s*(?:\\?["'])?\s*)(?:(?:bearer|basic|token)(?:\s+|%20+))?|\b(?:bearer|basic)(?:\s+|%20+))([^&\s"'\\]+)`)

// isSensitivePathSegment 判断路径片段是否可能携带 token/凭据。
func isSensitivePathSegment(seg, lower string) bool {
	if len(seg) >= 16 {
		return true
	}
	for _, marker := range []string{"token", "secret", "password", "passwd", "apikey", "api_key", "jwt", "bearer", "authorization", "session", "cookie", "credential"} {
		if lower == marker || strings.Contains(lower, marker) {
			return true
		}
	}
	return strings.ContainsAny(seg, "=~")
}

// segmentMarksFollowingSecret 判断当前路径片段是否为敏感键，需要继续脱敏下一段。
func segmentMarksFollowingSecret(lower string) bool {
	switch lower {
	case "token", "secret", "password", "passwd", "key", "auth", "authorization", "jwt", "bearer", "session", "cookie", "credential":
		return true
	default:
		return false
	}
}

// redactedError 包装已脱敏的错误文本并保留底层错误。
type redactedError struct {
	msg string
	err error
}

// Error 返回脱敏后的错误文本。
func (e *redactedError) Error() string { return e.msg }

// Is 保持 errors.Is 对底层错误链的哨兵/目标匹配语义，不暴露原始错误文本。
func (e *redactedError) Is(target error) bool {
	return e != nil && e.err != nil && errors.Is(e.err, target)
}

// Unwrap 返回脱敏代理而非原始底层错误，避免调用方日志化 errors.Unwrap(err)
// 时绕过脱敏。代理通过 Is/As 转发保留 errors.Is/errors.As 兼容，但自身不实现
// Unwrap，因此原始错误链不可继续通过标准库解包；查看文本请使用 Error()。
func (e *redactedError) Unwrap() error {
	if e == nil || e.err == nil {
		return nil
	}
	return redactedCause{msg: e.msg, err: e.err}
}

// Format 实现 fmt.Formatter，确保 %v/%+v/%#v/%s/%q 等格式均只输出脱敏文本，
// 不因反射/展开字段暴露底层原始错误链。
func (e *redactedError) Format(s fmt.State, verb rune) {
	switch verb {
	case 'q':
		_, _ = fmt.Fprintf(s, "%q", e.msg)
	default:
		_, _ = s.Write([]byte(e.msg))
	}
}

// redactedCause 是 redactedError.Unwrap 返回的脱敏代理：Error/Format 仅输出脱敏
// 文本，Is/As 转发到底层错误用于分类匹配，不提供 Unwrap 阻止原始链继续外泄。
type redactedCause struct {
	msg string
	err error
}

// Error 返回脱敏后的错误文本。
func (e redactedCause) Error() string { return e.msg }

// Is 转发底层错误链的 errors.Is 匹配。
func (e redactedCause) Is(target error) bool {
	return e.err != nil && errors.Is(e.err, target)
}

// As 转发底层错误链的 errors.As 分类匹配。
func (e redactedCause) As(target any) bool {
	return e.err != nil && errors.As(e.err, target)
}

// Format 确保代理经 fmt 任意动词格式化时只输出脱敏文本。
func (e redactedCause) Format(s fmt.State, verb rune) {
	switch verb {
	case 'q':
		_, _ = fmt.Fprintf(s, "%q", e.msg)
	default:
		_, _ = s.Write([]byte(e.msg))
	}
}

// redactError 返回脱敏后的错误；若文本未变化返回原错误以保留类型与 errors.Is。
func redactError(err error, rawURL string) error {
	if err == nil {
		return nil
	}
	msg := redactLogError(err, rawURL)
	if msg == err.Error() {
		return err
	}
	return &redactedError{msg: msg, err: err}
}

// configError 构造 connect 配置错误，统一复用根包配置错误模型与 ErrConfigInvalid 哨兵。
func configError(code int32, message string) error {
	return ws.NewError(ws.ErrorCategoryConfig, code, message, ws.ErrConfigInvalid)
}

// validateRequireTLS 校验 RequireTLS=true 时的 URL 与 TLS 安全边界：
//   - 连接 URL 必须可解析且使用 wss 方案；URL 非法返回 ErrConfigInvalid 配置错误；
//   - 实际生效的 TLS 配置（显式 TLSClientConfig 覆盖 Dialer.TLSClientConfig）禁止
//     InsecureSkipVerify，禁止显式低于 TLS 1.2 的 MinVersion；
//   - 禁止自定义 VerifyPeerCertificate/VerifyConnection：RequireTLS 以标准链校验
//     （RootCAs/ServerName）为唯一信任边界，自定义校验函数可能弱化或绕过该语义，
//     如确需自定义校验应关闭 RequireTLS 并自行承担安全责任。
//
// RequireTLS=false（默认）不做额外校验，保持既有 ws/wss 与 TLS 配置行为不变。
func validateRequireTLS(conf *ClientConfig) error {
	if conf == nil || !conf.RequireTLS {
		return nil
	}
	parsedURL, err := url.Parse(conf.ConnectUrl)
	if err != nil {
		return configError(ws.ErrorCodeInvalidArgument, "connect url is invalid when require_tls is enabled")
	}
	if parsedURL.Scheme != "wss" {
		return configError(ws.ErrorCodeInvalidArgument, "connect url must use wss scheme when require_tls is enabled")
	}
	if tlsCfg := effectiveTLSClientConfig(conf); tlsCfg != nil {
		if tlsCfg.InsecureSkipVerify {
			return configError(ws.ErrorCodeInvalidArgument, "require_tls does not allow InsecureSkipVerify")
		}
		if tlsCfg.VerifyPeerCertificate != nil || tlsCfg.VerifyConnection != nil {
			return configError(ws.ErrorCodeInvalidArgument, "require_tls does not allow custom certificate verification callbacks (VerifyPeerCertificate/VerifyConnection)")
		}
		if tlsCfg.MinVersion != 0 && tlsCfg.MinVersion < tls.VersionTLS12 {
			return configError(ws.ErrorCodeInvalidArgument, "require_tls requires TLS 1.2 or newer")
		}
	}
	return nil
}

// validateMalformedFramePolicy 校验 MalformedFramePolicy 取值：
// ""/ApplyDefaults 归一化 "strict"/"default"/"strict"/"lenient" 合法，其余返回配置错误。
func validateMalformedFramePolicy(conf *ClientConfig) error {
	switch conf.MalformedFramePolicy {
	case "", "default", "strict", "lenient":
		return nil
	}
	return configError(ws.ConfigErrorCodeMalformedFramePolicy, `malformed_frame_policy must be one of "", "default", "strict", "lenient"`)
}

// normalizeEventNameWhitelist 校验并去除白名单项首尾空白，拒绝空白事件名项。
func normalizeEventNameWhitelist(entries []string) ([]string, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]string, len(entries))
	for i, name := range entries {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			return nil, configError(ws.ConfigErrorCodeEventNameWhitelist, "event_name_whitelist contains empty event name")
		}
		out[i] = trimmed
	}
	return out, nil
}

// safeContextErr 获取 ctx.Err 并隔离异常 context 实现的 panic。
func safeContextErr(ctx context.Context) (err error) {
	if ctx == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = nil
		}
	}()
	return ctx.Err()
}

// safeContextDone 锁外捕获 ctx.Done() 并隔离异常 context 实现的 panic。
func safeContextDone(ctx context.Context) (done <-chan struct{}) {
	if ctx == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			done = nil
		}
	}()
	return ctx.Done()
}

// contextDoneClosed 判断已捕获的 done 通道是否已关闭；不调用任何 ctx 方法，可在锁内安全使用。
func contextDoneClosed(done <-chan struct{}) bool {
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// resolveCanceledContextErr 在解锁后读取 ctx.Err；异常/自定义 context 无错误时回退到预捕获错误或 Canceled。
func resolveCanceledContextErr(ctx context.Context, preErr error) error {
	if err := safeContextErr(ctx); err != nil {
		return err
	}
	if preErr != nil {
		return preErr
	}
	return context.Canceled
}
