// Package logsample provides a small, concurrency-safe slog.Handler wrapper
// that samples noisy log records while guaranteeing that errors and other
// critical records are never dropped by the sampler.
//
// Sampling responsibility boundary:
//   - Sampling is strictly opt-in: only records routed through a handler built
//     by New or a logger built by NewLogger with Config.Enabled=true are
//     subject to sampling. Other handlers and loggers are untouched.
//   - Records with level >= slog.LevelError are always forwarded unchanged.
//   - Callers that log critical non-error events (for example connection
//     terminal failures or graceful close milestones) must preserve them via
//     Config.AlwaysKeep or by attaching the reserved attribute returned by
//     KeepAttr (slog.Bool(KeepAttrKey, true)). This package cannot infer which
//     lower-level records are operationally essential.
//   - Dropped records are silently discarded: Handle returns nil and never
//     invokes the wrapped handler.
//
// Sampling is keyed by record level and message within fixed clock periods.
// Security events are always forwarded so a flood of identical Info/Warn
// messages cannot exhaust per-key quota and suppress security audit logs.
// For each key and period, the first Config.First records are forwarded and up
// to Config.Thereafter additional records are forwarded; any further records
// in that period are dropped. Optional AlwaysKeep matches bypass sampling and
// do not consume per-key quota.
//
// Per-key state is bounded by Config.MaxKeys. When the table is full, expired
// windows are swept first and, if still full, the entry with the oldest window
// start is evicted.
package logsample

import (
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// Defaults applied when Config fields are non-positive.
const (
	defaultFirst   = 1
	defaultPeriod  = time.Second
	defaultMaxKeys = 1024
)

// KeepAttrKey is the reserved record attribute key that marks a record as
// critical. A record carrying a boolean true value for this key bypasses
// sampling without consuming per-key quota, regardless of Config.AlwaysKeep.
const KeepAttrKey = "log_keep"

// KeepAttr returns the reserved attribute that marks a log record as critical
// so it bypasses sampling. It is equivalent to slog.Bool(KeepAttrKey, true).
func KeepAttr() slog.Attr {
	return slog.Bool(KeepAttrKey, true)
}

// Config configures a sampling handler.
//
// Enabled only affects NewLogger: New always wraps the supplied handler.
// Normalization rules:
//   - First <= 0 defaults to 1.
//   - Thereafter < 0 defaults to 0; zero means only the first First records
//     per period pass.
//   - Period <= 0 defaults to one second.
//   - Clock == nil defaults to clock.Real (the system clock).
//   - MaxKeys <= 0 defaults to 1024.
//   - AlwaysKeep == nil disables the hook.
type Config struct {
	// Enabled opts a logger built by NewLogger into sampling. When false,
	// NewLogger returns the original logger pointer without wrapping.
	Enabled bool
	// First is the number of records per key forwarded in a fresh period.
	First int
	// Thereafter is the number of additional records per key forwarded in the
	// same period after First is exhausted.
	Thereafter int
	// Period is the length of each fixed sampling window.
	Period time.Duration
	// Clock supplies the current time for window boundaries. Nil means Real.
	Clock clock.Clock
	// AlwaysKeep optionally forces a record to be forwarded without sampling.
	// It is called before sampling state is consulted. A panic inside the hook
	// is recovered and treated as true so critical logs fail open rather than
	// crashing the logging path.
	AlwaysKeep func(slog.Record) bool
	// MaxKeys bounds the number of distinct level+message keys tracked.
	// Non-positive values use the default of 1024.
	MaxKeys int
}

// normalizedConfig 是归一化后的日志采样配置。
type normalizedConfig struct {
	first      int
	thereafter int
	period     time.Duration
	clk        clock.Clock
	alwaysKeep func(slog.Record) bool
	maxKeys    int
}

// normalize 为日志采样配置填充默认值并归一无效值。
func normalize(cfg Config) normalizedConfig {
	c := normalizedConfig{
		first:      cfg.First,
		thereafter: cfg.Thereafter,
		period:     cfg.Period,
		clk:        clock.Or(cfg.Clock),
		alwaysKeep: cfg.AlwaysKeep,
		maxKeys:    cfg.MaxKeys,
	}
	if c.first <= 0 {
		c.first = defaultFirst
	}
	if c.thereafter < 0 {
		c.thereafter = 0
	}
	if c.thereafter > math.MaxInt-c.first {
		c.thereafter = math.MaxInt - c.first
	}
	if c.period <= 0 {
		c.period = defaultPeriod
	}
	if c.maxKeys <= 0 {
		c.maxKeys = defaultMaxKeys
	}
	return c
}

// recordKey 是采样统计的日志键（级别+消息）。
type recordKey struct {
	level   slog.Level
	message string
}

// keyState 是单个采样键的窗口状态。
type keyState struct {
	windowStart time.Time
	count       int
}

// sampleShardCount 是采样状态分片数，必须为 2 的幂。
// 热路径（已存在键）只获取对应分片锁，降低多键高并发日志下的锁争用；
// 新增键/驱逐/过期清理的慢路径按固定顺序获取全局锁与全部分片锁。
const sampleShardCount = 16

// sampleShard 是单个采样分片；entries 与 sampleState.entries 共享同一
// *keyState 指针，后者仅作为全表兼容索引并在慢路径持锁维护。
type sampleShard struct {
	mu      sync.Mutex
	entries map[recordKey]*keyState
}

// sampleState 是采样键状态表的并发安全容器。
type sampleState struct {
	// mu 串行化新增键、驱逐与兼容索引 entries 的修改；热路径不获取该锁。
	mu      sync.Mutex
	entries map[recordKey]*keyState
	shards  [sampleShardCount]sampleShard
}

// sampleShardIndex 返回 key 所属分片下标（FNV-1a 混合 level 与 message 字节）。
func sampleShardIndex(key recordKey) uint32 {
	h := uint64(14695981039346656037) ^ uint64(uint32(key.level))
	for i := 0; i < len(key.message); i++ {
		h ^= uint64(key.message[i])
		h *= 1099511628211
	}
	return uint32(h & (sampleShardCount - 1))
}

// handler 是带采样能力的 slog.Handler 包装器。
type handler struct {
	next  slog.Handler
	cfg   normalizedConfig
	state *sampleState
}

var _ slog.Handler = (*handler)(nil)

// New returns a sampling slog.Handler wrapping next. If next is nil,
// slog.Default().Handler() is used. Each returned handler creates its own
// sampling state; handlers derived via WithAttrs and WithGroup share that state
// with their parent.
func New(next slog.Handler, cfg Config) slog.Handler {
	if next == nil {
		next = slog.Default().Handler()
	}
	return &handler{
		next:  next,
		cfg:   normalize(cfg),
		state: &sampleState{entries: make(map[recordKey]*keyState)},
	}
}

// NewLogger returns a logger wrapped with sampling when cfg.Enabled is true.
// When cfg.Enabled is false it returns next unchanged (the original pointer)
// without allocating or wrapping anything, so disabled sampling has zero
// overhead. If cfg.Enabled is true and next is nil, slog.Default() is wrapped.
func NewLogger(next *slog.Logger, cfg Config) *slog.Logger {
	if !cfg.Enabled {
		return next
	}
	if next == nil {
		next = slog.Default()
	}
	return slog.New(New(next.Handler(), cfg))
}

// Enabled reports whether the wrapped handler is enabled for level.
func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

// WithAttrs returns a handler that forwards attrs to the wrapped handler while
// sharing this handler's sampling state and configuration.
func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &handler{
		next:  h.next.WithAttrs(attrs),
		cfg:   h.cfg,
		state: h.state,
	}
}

// WithGroup returns a handler that forwards the group name to the wrapped
// handler while sharing this handler's sampling state and configuration.
func (h *handler) WithGroup(name string) slog.Handler {
	return &handler{
		next:  h.next.WithGroup(name),
		cfg:   h.cfg,
		state: h.state,
	}
}

// Handle forwards or drops r according to the sampling policy. Dropped records
// produce a nil error and do not invoke the wrapped handler.
func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	if !h.next.Enabled(ctx, r.Level) {
		return nil
	}
	if r.Level >= slog.LevelError || h.keep(r) {
		return h.next.Handle(ctx, r)
	}
	// Read the clock while holding the sampling-state lock so concurrent
	// records cannot observe timestamps out of lock-acquisition order.
	if !h.state.allowNow(recordKey{level: r.Level, message: r.Message}, h.cfg) {
		return nil
	}
	return h.next.Handle(ctx, r)
}

// hasKeepAttr reports whether r carries the reserved critical-log attribute.
func hasKeepAttr(r slog.Record) bool {
	keep := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == KeepAttrKey && a.Value.Kind() == slog.KindBool && a.Value.Bool() {
			keep = true
			return false
		}
		return true
	})
	return keep
}

// securityMarkers 是安全审计日志标记，均以小写形式保存；ASCII 标记通过
// 不分配内存的大小写折叠匹配，非 ASCII 标记直接做字节子串匹配。
var securityMarkers = [...]string{
	"security", "auth", "unauthorized", "forbidden", "denied", "reject",
	"tls required", "origin", "未经过认证", "认证", "鉴权", "拒绝",
}

// securityMarkerCountASCII 是 securityMarkers 中纯 ASCII 标记的数量。
const securityMarkerCountASCII = 8

// isASCIIString reports whether s contains only ASCII bytes.
func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// asciiContainsFold reports whether lowerNeedle (ASCII lowercase) occurs in s
// ignoring ASCII letter case. Both inputs must be ASCII for equivalence with
// strings.Contains(strings.ToLower(s), lowerNeedle).
func asciiContainsFold(s, lowerNeedle string) bool {
	n := len(lowerNeedle)
	if n == 0 {
		return true
	}
	last := len(s) - n
	for i := 0; i <= last; i++ {
		matched := true
		for j := 0; j < n; j++ {
			c := s[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lowerNeedle[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// containsSecurityMarker reports whether msg contains any security marker while
// preserving the lowercase Contains semantics of the original implementation.
func containsSecurityMarker(msg string) bool {
	if isASCIIString(msg) {
		for _, marker := range securityMarkers[:securityMarkerCountASCII] {
			if asciiContainsFold(msg, marker) {
				return true
			}
		}
		return false
	}
	// Non-ASCII messages are rare; keep exact Unicode-aware semantics via
	// strings.ToLower, and check CJK markers directly first.
	for _, marker := range securityMarkers[securityMarkerCountASCII:] {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	lower := strings.ToLower(msg)
	for _, marker := range securityMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// isSecurityAttrKey reports whether key lowercases to "security".
func isSecurityAttrKey(key string) bool {
	if isASCIIString(key) {
		return len(key) == len("security") && asciiContainsFold(key, "security")
	}
	return strings.ToLower(key) == "security"
}

// isSecurityRecord 识别安全审计类日志（认证/鉴权/拒绝/TLS/Origin/安全事件），
// 这些记录不参与采样配额，避免被同名洪泛日志挤出。
func isSecurityRecord(r slog.Record) bool {
	if containsSecurityMarker(r.Message) {
		return true
	}
	keep := false
	r.Attrs(func(a slog.Attr) bool {
		if isSecurityAttrKey(a.Key) && a.Value.Kind() == slog.KindBool && a.Value.Bool() {
			keep = true
			return false
		}
		return true
	})
	return keep
}

// keep evaluates the reserved keep attribute and optional AlwaysKeep hook. A
// panic in the hook is recovered and treated as "keep" so critical logs fail
// open rather than crashing the logging path.
func (h *handler) keep(r slog.Record) (keep bool) {
	if hasKeepAttr(r) || isSecurityRecord(r) {
		return true
	}
	if h.cfg.alwaysKeep == nil {
		return false
	}
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			keep = true
		}
	}()
	keep = h.cfg.alwaysKeep(r)
	returned = true
	return keep
}

// allowNow samples the current clock under the shard lock for key. The clock is
// still read while holding that key's shard lock, so concurrent records for the
// same level+message cannot publish timestamps out of lock-acquisition order.
func (s *sampleState) allowNow(key recordKey, cfg normalizedConfig) bool {
	sh := &s.shards[sampleShardIndex(key)]
	sh.mu.Lock()
	if st := sh.entries[key]; st != nil {
		allowed := advanceKeyState(st, cfg.clk.Now(), cfg)
		sh.mu.Unlock()
		return allowed
	}
	sh.mu.Unlock()
	return s.allowSlow(key, cfg, time.Time{}, true)
}

// allow updates the sampling state for key at now and reports whether the
// record should be forwarded.
func (s *sampleState) allow(now time.Time, key recordKey, cfg normalizedConfig) bool {
	sh := &s.shards[sampleShardIndex(key)]
	sh.mu.Lock()
	if st := sh.entries[key]; st != nil {
		allowed := advanceKeyState(st, now, cfg)
		sh.mu.Unlock()
		return allowed
	}
	sh.mu.Unlock()
	return s.allowSlow(key, cfg, now, false)
}

// advanceKeyState 在持分片锁状态下推进单键窗口并返回是否放行。
func advanceKeyState(st *keyState, now time.Time, cfg normalizedConfig) bool {
	if windowExpired(st.windowStart, now, cfg.period) {
		st.windowStart = now
		st.count = 0
	}
	if st.count < cfg.first {
		st.count++
		return true
	}
	if st.count-cfg.first < cfg.thereafter {
		st.count++
		return true
	}
	return false
}

// allowSlow 处理未命中分片热路径的新键或未初始化的键。它按固定顺序持有全局
// 锁与全部分片锁以原子维护 MaxKeys、过期清理与最老窗口驱逐；若重检时发现键
// 已被其他 goroutine 插入则直接按已有键推进。
func (s *sampleState) allowSlow(key recordKey, cfg normalizedConfig, now time.Time, readClock bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.shards {
		s.shards[i].mu.Lock()
	}
	defer func() {
		for i := range s.shards {
			s.shards[i].mu.Unlock()
		}
	}()

	sh := &s.shards[sampleShardIndex(key)]
	if st := sh.entries[key]; st != nil {
		if readClock {
			now = cfg.clk.Now()
		}
		return advanceKeyState(st, now, cfg)
	}
	if readClock {
		now = cfg.clk.Now()
	}
	if s.entries == nil {
		s.entries = make(map[recordKey]*keyState)
	}
	if len(s.entries) >= cfg.maxKeys {
		s.evictLocked(now, cfg)
	}
	st := &keyState{windowStart: now}
	if sh.entries == nil {
		sh.entries = make(map[recordKey]*keyState)
	}
	sh.entries[key] = st
	s.entries[key] = st
	return advanceKeyState(st, now, cfg)
}

// evictLocked sweeps expired windows across all shards and, if the table is
// still at capacity, evicts the entry with the oldest window start. Callers
// must hold the global lock and every shard lock.
func (s *sampleState) evictLocked(now time.Time, cfg normalizedConfig) {
	for i := range s.shards {
		sh := &s.shards[i]
		for k, st := range sh.entries {
			if windowExpired(st.windowStart, now, cfg.period) {
				delete(sh.entries, k)
				delete(s.entries, k)
			}
		}
	}
	if len(s.entries) < cfg.maxKeys {
		return
	}
	var oldestKey recordKey
	var oldest time.Time
	first := true
	for i := range s.shards {
		for k, st := range s.shards[i].entries {
			if first || st.windowStart.Before(oldest) {
				oldestKey = k
				oldest = st.windowStart
				first = false
			}
		}
	}
	delete(s.shards[sampleShardIndex(oldestKey)].entries, oldestKey)
	delete(s.entries, oldestKey)
}

// maxRollbackTolerance caps the backwards delta treated as timestamp jitter
// rather than a genuine clock rollback.
const maxRollbackTolerance = 100 * time.Millisecond

// rollbackTolerance returns the backwards delta below which a timestamp is
// considered jitter (for example a slightly stale concurrent clock reading)
// instead of a genuine clock rollback.
func rollbackTolerance(period time.Duration) time.Duration {
	if period <= 0 {
		return 0
	}
	tol := period / 10
	if tol > maxRollbackTolerance {
		tol = maxRollbackTolerance
	}
	return tol
}

// windowExpired reports whether start is outside the current period at now.
// Moving backwards in time (clock rollback) is treated as an expired window so
// sampling resets instead of suppressing records until the clock catches up.
// Small backwards deltas within rollbackTolerance are treated as timestamp
// jitter and do not reopen the window.
func windowExpired(start, now time.Time, period time.Duration) bool {
	if now.Before(start) {
		return start.Sub(now) > rollbackTolerance(period)
	}
	return now.Sub(start) >= period
}
