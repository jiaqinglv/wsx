package logsample

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

type captureHandler struct {
	mu      sync.Mutex
	records []slog.Record
	attrs   []slog.Attr
	groups  []string
	enabled func(slog.Level) bool
	err     error
}

func (c *captureHandler) Enabled(_ context.Context, level slog.Level) bool {
	if c.enabled != nil {
		return c.enabled(level)
	}
	return true
}

func (c *captureHandler) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	c.records = append(c.records, r.Clone())
	c.mu.Unlock()
	return c.err
}

func (c *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c.mu.Lock()
	c.attrs = append(c.attrs, attrs...)
	c.mu.Unlock()
	return c
}

func (c *captureHandler) WithGroup(name string) slog.Handler {
	c.mu.Lock()
	c.groups = append(c.groups, name)
	c.mu.Unlock()
	return c
}

func (c *captureHandler) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.records)
}

func (c *captureHandler) reset() {
	c.mu.Lock()
	c.records = nil
	c.mu.Unlock()
}

func rec(level slog.Level, msg string, attrs ...slog.Attr) slog.Record {
	r := slog.NewRecord(time.Time{}, level, msg, 0)
	r.AddAttrs(attrs...)
	return r
}

type steppedClock struct {
	clock.Real
	mu  sync.Mutex
	now time.Time
}

func (c *steppedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *steppedClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

func TestDefaultsAndNormalization(t *testing.T) {
	capture := &captureHandler{}
	h := New(capture, Config{}).(*handler)
	if h.cfg.first != defaultFirst {
		t.Fatalf("first = %d, want %d", h.cfg.first, defaultFirst)
	}
	if h.cfg.thereafter != 0 {
		t.Fatalf("thereafter = %d, want 0", h.cfg.thereafter)
	}
	if h.cfg.period != defaultPeriod {
		t.Fatalf("period = %v, want %v", h.cfg.period, defaultPeriod)
	}
	if h.cfg.maxKeys != defaultMaxKeys {
		t.Fatalf("maxKeys = %d, want %d", h.cfg.maxKeys, defaultMaxKeys)
	}
	if h.cfg.alwaysKeep != nil {
		t.Fatal("alwaysKeep should default to nil")
	}
	if _, ok := h.cfg.clk.(clock.Real); !ok {
		t.Fatalf("clock = %T, want clock.Real", h.cfg.clk)
	}

	fake := clock.NewFake(time.Unix(10, 0))
	h2 := New(capture, Config{
		First:      -3,
		Thereafter: -2,
		Period:     -5 * time.Second,
		Clock:      fake,
		MaxKeys:    -1,
	}).(*handler)
	if h2.cfg.first != defaultFirst || h2.cfg.thereafter != 0 ||
		h2.cfg.period != defaultPeriod || h2.cfg.maxKeys != defaultMaxKeys {
		t.Fatalf("negative normalization = %+v", h2.cfg)
	}
	if h2.cfg.clk != fake {
		t.Fatal("explicit clock was not preserved")
	}

	hook := func(slog.Record) bool { return true }
	h3 := New(capture, Config{
		First:      2,
		Thereafter: 3,
		Period:     5 * time.Second,
		Clock:      fake,
		AlwaysKeep: hook,
		MaxKeys:    7,
	}).(*handler)
	if h3.cfg.first != 2 || h3.cfg.thereafter != 3 ||
		h3.cfg.period != 5*time.Second || h3.cfg.maxKeys != 7 {
		t.Fatalf("positive config not preserved: %+v", h3.cfg)
	}
	if h3.cfg.alwaysKeep == nil || !h3.cfg.alwaysKeep(rec(slog.LevelInfo, "x")) {
		t.Fatal("alwaysKeep hook not preserved")
	}

	h4 := New(capture, Config{First: 2, Thereafter: math.MaxInt}).(*handler)
	if h4.cfg.thereafter != math.MaxInt-2 {
		t.Fatalf("overflow clamp thereafter = %d, want %d", h4.cfg.thereafter, math.MaxInt-2)
	}
	h5 := New(capture, Config{First: math.MaxInt, Thereafter: 5}).(*handler)
	if h5.cfg.thereafter != 0 {
		t.Fatalf("saturated first thereafter = %d, want 0", h5.cfg.thereafter)
	}
}

func TestLevelFilteringAndErrorsAlwaysKept(t *testing.T) {
	capture := &captureHandler{enabled: func(level slog.Level) bool {
		return level >= slog.LevelInfo
	}}
	fake := clock.NewFake(time.Unix(100, 0))
	h := New(capture, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
	ctx := context.Background()

	if h.Enabled(ctx, slog.LevelDebug) {
		t.Fatal("Enabled(Debug) = true, want false")
	}
	if !h.Enabled(ctx, slog.LevelInfo) {
		t.Fatal("Enabled(Info) = false, want true")
	}
	if err := h.Handle(ctx, rec(slog.LevelDebug, "debug")); err != nil {
		t.Fatalf("Handle(debug) error = %v", err)
	}
	if capture.count() != 0 {
		t.Fatalf("disabled record forwarded, count = %d", capture.count())
	}
	if got := len(h.(*handler).state.entries); got != 0 {
		t.Fatalf("disabled record created sampling state, entries = %d", got)
	}

	for i := 0; i < 5; i++ {
		if err := h.Handle(ctx, rec(slog.LevelError, "always-error")); err != nil {
			t.Fatalf("Handle(error) error = %v", err)
		}
	}
	if capture.count() != 5 {
		t.Fatalf("errors forwarded = %d, want 5", capture.count())
	}
	if got := len(h.(*handler).state.entries); got != 0 {
		t.Fatalf("errors created sampling state, entries = %d", got)
	}
	if err := h.Handle(ctx, rec(slog.LevelError+1, "crit")); err != nil {
		t.Fatalf("Handle(crit) error = %v", err)
	}
	if capture.count() != 6 {
		t.Fatalf("crit forwarded count = %d, want 6", capture.count())
	}

	for i := 0; i < 3; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
			t.Fatalf("Handle(info) error = %v", err)
		}
	}
	if capture.count() != 7 {
		t.Fatalf("sampled count = %d, want 7", capture.count())
	}
}

func TestFirstThereafterAndWindowReset(t *testing.T) {
	capture := &captureHandler{}
	start := time.Unix(1000, 0)
	fake := clock.NewFake(start)
	h := New(capture, Config{First: 2, Thereafter: 3, Period: 10 * time.Second, Clock: fake})
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
			t.Fatalf("Handle error = %v", err)
		}
	}
	if capture.count() != 5 {
		t.Fatalf("first window forwarded = %d, want 5", capture.count())
	}

	if err := h.Handle(ctx, rec(slog.LevelInfo, "other")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 7; i++ {
		if err := h.Handle(ctx, rec(slog.LevelWarn, "noisy")); err != nil {
			t.Fatal(err)
		}
	}
	if capture.count() != 11 {
		t.Fatalf("distinct keys forwarded = %d, want 11", capture.count())
	}

	fake.Advance(9 * time.Second)
	if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 11 {
		t.Fatalf("record before window boundary forwarded, count = %d", capture.count())
	}

	fake.Advance(time.Second)
	capture.reset()
	for i := 0; i < 10; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
			t.Fatal(err)
		}
	}
	if capture.count() != 5 {
		t.Fatalf("reset window forwarded = %d, want 5", capture.count())
	}
	st := h.(*handler).state.entries[recordKey{level: slog.LevelInfo, message: "noisy"}]
	if !st.windowStart.Equal(fake.Now()) || st.count != 5 {
		t.Fatalf("state after reset = %+v, want windowStart %v count 5", st, fake.Now())
	}
}

func TestAlwaysKeepHook(t *testing.T) {
	capture := &captureHandler{}
	fake := clock.NewFake(time.Unix(200, 0))
	hook := func(r slog.Record) bool {
		if r.Message == "close" {
			return true
		}
		keep := false
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "terminal" && a.Value.Bool() {
				keep = true
				return false
			}
			return true
		})
		return keep
	}
	h := New(capture, Config{
		First:      1,
		Thereafter: 0,
		Period:     10 * time.Second,
		Clock:      fake,
		AlwaysKeep: hook,
	})
	ctx := context.Background()

	if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(ctx, rec(slog.LevelInfo, "noisy")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "close")); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Handle(ctx, rec(slog.LevelInfo, "terminal event", slog.Bool("terminal", true))); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 5 {
		t.Fatalf("forwarded = %d, want 5", capture.count())
	}
	entries := h.(*handler).state.entries
	if len(entries) != 1 {
		t.Fatalf("always-kept records created state, entries = %d", len(entries))
	}
	if _, ok := entries[recordKey{level: slog.LevelInfo, message: "noisy"}]; !ok {
		t.Fatal("expected noisy key in state")
	}

	panicCap := &captureHandler{}
	ph := New(panicCap, Config{
		First:      1,
		Thereafter: 0,
		Period:     10 * time.Second,
		Clock:      fake,
		AlwaysKeep: func(r slog.Record) bool {
			switch r.Message {
			case "boom":
				panic("hook failure")
			case "nilboom":
				panic(nil)
			default:
				return false
			}
		},
	})
	for _, msg := range []string{"boom", "boom", "nilboom"} {
		if err := ph.Handle(ctx, rec(slog.LevelInfo, msg)); err != nil {
			t.Fatalf("Handle(%s) error = %v", msg, err)
		}
	}
	if err := ph.Handle(ctx, rec(slog.LevelInfo, "plain")); err != nil {
		t.Fatal(err)
	}
	if err := ph.Handle(ctx, rec(slog.LevelInfo, "plain")); err != nil {
		t.Fatal(err)
	}
	if panicCap.count() != 4 {
		t.Fatalf("panic-safe forwarded = %d, want 4", panicCap.count())
	}

	nilCap := &captureHandler{}
	nh := New(nilCap, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
	for i := 0; i < 2; i++ {
		if err := nh.Handle(ctx, rec(slog.LevelInfo, "same")); err != nil {
			t.Fatal(err)
		}
	}
	if nilCap.count() != 1 {
		t.Fatalf("nil hook sampled count = %d, want 1", nilCap.count())
	}
}

func TestNilNextFallsBackToDefault(t *testing.T) {
	old := slog.Default()
	defer slog.SetDefault(old)

	capture := &captureHandler{}
	slog.SetDefault(slog.New(capture))
	fake := clock.NewFake(time.Unix(300, 0))
	h := New(nil, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
	ctx := context.Background()

	if !h.Enabled(ctx, slog.LevelInfo) {
		t.Fatal("fallback handler should be enabled")
	}
	if err := h.Handle(ctx, rec(slog.LevelError, "err")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "info")); err != nil {
			t.Fatal(err)
		}
	}
	if capture.count() != 2 {
		t.Fatalf("fallback forwarded = %d, want 2", capture.count())
	}
	derived := h.WithAttrs([]slog.Attr{slog.String("a", "b")}).WithGroup("g")
	if err := derived.Handle(ctx, rec(slog.LevelError, "derived")); err != nil {
		t.Fatal(err)
	}
	if len(capture.attrs) != 1 || len(capture.groups) != 1 {
		t.Fatalf("fallback WithAttrs/WithGroup not delegated: attrs=%d groups=%d", len(capture.attrs), len(capture.groups))
	}
}

func TestWithAttrsAndWithGroup(t *testing.T) {
	ctx := context.Background()

	t.Run("state sharing", func(t *testing.T) {
		capture := &captureHandler{}
		fake := clock.NewFake(time.Unix(400, 0))
		h := New(capture, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
		derived := h.WithAttrs([]slog.Attr{slog.String("k", "v")})
		grouped := h.WithGroup("grp")

		if derived.(*handler).state != h.(*handler).state {
			t.Fatal("WithAttrs did not preserve sampling state")
		}
		if grouped.(*handler).state != h.(*handler).state {
			t.Fatal("WithGroup did not preserve sampling state")
		}
		for _, hh := range []slog.Handler{h, derived, grouped} {
			if err := hh.Handle(ctx, rec(slog.LevelInfo, "shared")); err != nil {
				t.Fatal(err)
			}
		}
		if capture.count() != 1 {
			t.Fatalf("shared quota forwarded = %d, want 1", capture.count())
		}
		if len(capture.attrs) != 1 || capture.attrs[0].Key != "k" {
			t.Fatalf("attrs not delegated: %+v", capture.attrs)
		}
		if len(capture.groups) != 1 || capture.groups[0] != "grp" {
			t.Fatalf("groups not delegated: %+v", capture.groups)
		}
	})

	t.Run("json integration", func(t *testing.T) {
		var buf bytes.Buffer
		base := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
		fake := clock.NewFake(time.Unix(500, 0))
		h := New(base, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})

		lg := slog.New(h).With("service", "ws").WithGroup("conn")
		lg.Info("hello", "id", 7)

		line := strings.TrimSpace(buf.String())
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("invalid json %q: %v", line, err)
		}
		if obj["msg"] != "hello" || obj["service"] != "ws" {
			t.Fatalf("json root = %+v", obj)
		}
		conn, ok := obj["conn"].(map[string]any)
		if !ok || conn["id"] != float64(7) {
			t.Fatalf("json group conn = %+v", obj["conn"])
		}

		direct := h.WithAttrs([]slog.Attr{slog.String("direct", "yes")}).WithGroup("child")
		r := rec(slog.LevelInfo, "direct-message", slog.Int("n", 3))
		if err := direct.Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("json lines = %d, want 2", len(lines))
		}
		var directObj map[string]any
		if err := json.Unmarshal([]byte(lines[1]), &directObj); err != nil {
			t.Fatalf("invalid direct json %q: %v", lines[1], err)
		}
		if directObj["direct"] != "yes" || directObj["msg"] != "direct-message" {
			t.Fatalf("direct json = %+v", directObj)
		}
		child, ok := directObj["child"].(map[string]any)
		if !ok || child["n"] != float64(3) {
			t.Fatalf("direct json child = %+v", directObj["child"])
		}
	})

	t.Run("text integration", func(t *testing.T) {
		var buf bytes.Buffer
		base := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
		fake := clock.NewFake(time.Unix(600, 0))
		h := New(base, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
		lg := slog.New(h).With("component", "test")

		for i := 0; i < 3; i++ {
			lg.Info("noisy")
		}
		lg.Error("boom")
		lg.Error("boom")

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("text lines = %d, want 3: %q", len(lines), buf.String())
		}
		if !strings.Contains(lines[0], "msg=noisy") || !strings.Contains(lines[0], "component=test") {
			t.Fatalf("first text line = %q", lines[0])
		}
		if !strings.Contains(lines[1], "level=ERROR") || !strings.Contains(lines[2], "level=ERROR") {
			t.Fatalf("error text lines = %q", lines[1:])
		}
	})
}

func TestClockRollbackZeroAndNegative(t *testing.T) {
	ctx := context.Background()
	capture := &captureHandler{}
	sc := &steppedClock{}
	h := New(capture, Config{First: 1, Thereafter: 0, Period: 10 * time.Second, Clock: sc})

	if err := h.Handle(ctx, rec(slog.LevelInfo, "k")); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(ctx, rec(slog.LevelInfo, "k")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 1 {
		t.Fatalf("zero-time count = %d, want 1", capture.count())
	}

	sc.Set(time.Time{}.Add(-time.Second))
	if err := h.Handle(ctx, rec(slog.LevelInfo, "k")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 2 {
		t.Fatalf("rollback count = %d, want 2", capture.count())
	}
	st := h.(*handler).state.entries[recordKey{level: slog.LevelInfo, message: "k"}]
	if !st.windowStart.Equal(sc.Now()) {
		t.Fatal("window start was not reset on rollback")
	}

	sc.Set(time.Unix(-100, 0))
	if err := h.Handle(ctx, rec(slog.LevelInfo, "neg")); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(ctx, rec(slog.LevelInfo, "neg")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 3 {
		t.Fatalf("negative time count = %d, want 3", capture.count())
	}
	sc.Set(time.Unix(-90, 0))
	if err := h.Handle(ctx, rec(slog.LevelInfo, "neg")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 4 {
		t.Fatalf("negative time reset count = %d, want 4", capture.count())
	}
}

func TestOutOfOrderTimestampJitterDoesNotResetQuota(t *testing.T) {
	ctx := context.Background()
	capture := &captureHandler{}
	sc := &steppedClock{}
	base := time.Unix(1000, 0)
	sc.Set(base)
	h := New(capture, Config{First: 2, Thereafter: 1, Period: time.Hour, Clock: sc})
	key := recordKey{level: slog.LevelInfo, message: "noise"}

	for i := 0; i < 3; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "noise")); err != nil {
			t.Fatal(err)
		}
	}
	if capture.count() != 3 {
		t.Fatalf("initial count = %d, want 3", capture.count())
	}

	// A concurrent caller can observe a timestamp sampled just before a newer
	// window start was published. Such a tiny backwards delta is jitter and
	// must not reopen the same window's quota.
	sc.Set(base.Add(-time.Millisecond))
	for i := 0; i < 3; i++ {
		if err := h.Handle(ctx, rec(slog.LevelInfo, "noise")); err != nil {
			t.Fatal(err)
		}
	}
	if capture.count() != 3 {
		t.Fatalf("jitter reopened quota: count = %d, want 3", capture.count())
	}
	st := h.(*handler).state.entries[key]
	if !st.windowStart.Equal(base) {
		t.Fatalf("window start = %v, want %v", st.windowStart, base)
	}
	if st.count != 3 {
		t.Fatalf("count = %d, want 3", st.count)
	}

	// A genuine rollback beyond the tolerance still resets the window.
	sc.Set(base.Add(-time.Hour))
	if err := h.Handle(ctx, rec(slog.LevelInfo, "noise")); err != nil {
		t.Fatal(err)
	}
	if capture.count() != 4 {
		t.Fatalf("genuine rollback count = %d, want 4", capture.count())
	}
}

func TestMapCleanupAndBounds(t *testing.T) {
	ctx := context.Background()

	t.Run("oldest eviction", func(t *testing.T) {
		capture := &captureHandler{}
		start := time.Unix(700, 0)
		fake := clock.NewFake(start)
		h := New(capture, Config{
			First:   1,
			Period:  10 * time.Second,
			Clock:   fake,
			MaxKeys: 2,
			AlwaysKeep: func(r slog.Record) bool {
				return r.Message == "keep"
			},
		}).(*handler)

		if err := h.Handle(ctx, rec(slog.LevelInfo, "A")); err != nil {
			t.Fatal(err)
		}
		fake.Advance(time.Second)
		if err := h.Handle(ctx, rec(slog.LevelInfo, "B")); err != nil {
			t.Fatal(err)
		}
		if err := h.Handle(ctx, rec(slog.LevelInfo, "C")); err != nil {
			t.Fatal(err)
		}
		if len(h.state.entries) != 2 {
			t.Fatalf("entries = %d, want 2", len(h.state.entries))
		}
		if _, ok := h.state.entries[recordKey{level: slog.LevelInfo, message: "A"}]; ok {
			t.Fatal("oldest key A should have been evicted")
		}
		for _, msg := range []string{"B", "C"} {
			if _, ok := h.state.entries[recordKey{level: slog.LevelInfo, message: msg}]; !ok {
				t.Fatalf("key %s missing after eviction", msg)
			}
		}

		for i := 0; i < 5; i++ {
			if err := h.Handle(ctx, rec(slog.LevelError, "err")); err != nil {
				t.Fatal(err)
			}
			if err := h.Handle(ctx, rec(slog.LevelInfo, "keep")); err != nil {
				t.Fatal(err)
			}
			if err := h.Handle(ctx, rec(slog.LevelInfo, "unique-keep", slog.Bool("x", true))); err != nil {
				t.Fatal(err)
			}
		}
		if len(h.state.entries) != 2 {
			t.Fatalf("non-sampled records grew state to %d", len(h.state.entries))
		}
	})

	t.Run("expired sweep before eviction", func(t *testing.T) {
		capture := &captureHandler{}
		fake := clock.NewFake(time.Unix(800, 0))
		h := New(capture, Config{First: 1, Period: 10 * time.Second, Clock: fake, MaxKeys: 2}).(*handler)

		if err := h.Handle(ctx, rec(slog.LevelInfo, "A")); err != nil {
			t.Fatal(err)
		}
		fake.Advance(5 * time.Second)
		if err := h.Handle(ctx, rec(slog.LevelInfo, "B")); err != nil {
			t.Fatal(err)
		}
		fake.Advance(5 * time.Second)
		if err := h.Handle(ctx, rec(slog.LevelInfo, "C")); err != nil {
			t.Fatal(err)
		}
		if len(h.state.entries) != 2 {
			t.Fatalf("entries = %d, want 2", len(h.state.entries))
		}
		if _, ok := h.state.entries[recordKey{level: slog.LevelInfo, message: "A"}]; ok {
			t.Fatal("expired key A should have been swept")
		}
		if _, ok := h.state.entries[recordKey{level: slog.LevelInfo, message: "B"}]; !ok {
			t.Fatal("live key B should remain")
		}
	})

	t.Run("all expired", func(t *testing.T) {
		capture := &captureHandler{}
		fake := clock.NewFake(time.Unix(900, 0))
		h := New(capture, Config{First: 1, Period: 10 * time.Second, Clock: fake, MaxKeys: 1}).(*handler)

		if err := h.Handle(ctx, rec(slog.LevelInfo, "A")); err != nil {
			t.Fatal(err)
		}
		fake.Advance(10 * time.Second)
		if err := h.Handle(ctx, rec(slog.LevelInfo, "B")); err != nil {
			t.Fatal(err)
		}
		if len(h.state.entries) != 1 {
			t.Fatalf("entries = %d, want 1", len(h.state.entries))
		}
		if _, ok := h.state.entries[recordKey{level: slog.LevelInfo, message: "B"}]; !ok {
			t.Fatal("key B should be present")
		}
	})

	t.Run("zero value state", func(t *testing.T) {
		s := &sampleState{}
		cfg := normalize(Config{First: 1, Period: time.Second, Clock: clock.NewFake(time.Unix(1, 0))})
		if !s.allow(time.Unix(1, 0), recordKey{level: slog.LevelInfo, message: "k"}, cfg) {
			t.Fatal("zero-value state should allow first record")
		}
		if s.allow(time.Unix(1, 0), recordKey{level: slog.LevelInfo, message: "k"}, cfg) {
			t.Fatal("zero-value state should drop second record")
		}
	})
}

func TestHandleErrorAndDropSemantics(t *testing.T) {
	sentinel := errors.New("next failed")
	capture := &captureHandler{err: sentinel}
	fake := clock.NewFake(time.Unix(1100, 0))
	h := New(capture, Config{First: 1, Thereafter: 0, Period: time.Second, Clock: fake})
	ctx := context.Background()

	if err := h.Handle(ctx, rec(slog.LevelInfo, "ok")); !errors.Is(err, sentinel) {
		t.Fatalf("allowed error = %v, want sentinel", err)
	}
	if err := h.Handle(ctx, rec(slog.LevelInfo, "ok")); err != nil {
		t.Fatalf("dropped error = %v, want nil", err)
	}
	if err := h.Handle(ctx, rec(slog.LevelError, "err")); !errors.Is(err, sentinel) {
		t.Fatalf("error-level error = %v, want sentinel", err)
	}
	if capture.count() != 2 {
		t.Fatalf("next calls = %d, want 2", capture.count())
	}
}

func TestConcurrentHandleAndDerivation(t *testing.T) {
	capture := &captureHandler{}
	fake := clock.NewFake(time.Unix(1200, 0))
	base := New(capture, Config{
		First:      2,
		Thereafter: 1,
		Period:     5 * time.Millisecond,
		Clock:      fake,
		MaxKeys:    16,
		AlwaysKeep: func(r slog.Record) bool {
			return r.Message == "keep"
		},
	})
	ctx := context.Background()

	var wg sync.WaitGroup
	const workers = 12
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h := base.WithAttrs([]slog.Attr{slog.Int("worker", id)})
			for i := 0; i < 100; i++ {
				_ = h.Handle(ctx, rec(slog.LevelInfo, "noisy"))
				_ = h.Handle(ctx, rec(slog.LevelError, "err"))
				_ = h.Handle(ctx, rec(slog.LevelInfo, "keep"))
				_ = h.Handle(ctx, rec(slog.LevelInfo, "key-"+string(rune('a'+(i+id)%20))))
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			derived := base.WithGroup("g").WithAttrs([]slog.Attr{slog.String("k", "v")})
			_ = derived.Handle(ctx, rec(slog.LevelWarn, "warn"))
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			fake.Advance(time.Millisecond)
		}
	}()
	wg.Wait()

	if base.(*handler).next != capture {
		t.Fatal("unexpected wrapped handler")
	}
	if got := len(base.(*handler).state.entries); got > 16 {
		t.Fatalf("entries = %d, exceeds MaxKeys 16", got)
	}
}

func TestNewLoggerDisabledReturnsOriginal(t *testing.T) {
	capture := &captureHandler{}
	next := slog.New(capture)
	if got := NewLogger(next, Config{Enabled: false, First: 1, Period: time.Second}); got != next {
		t.Fatal("disabled NewLogger must return the original logger pointer")
	}
	if got := NewLogger(nil, Config{}); got != nil {
		t.Fatalf("disabled NewLogger(nil) = %v, want nil", got)
	}
}

func TestNewLoggerEnabledSamplingAndKeep(t *testing.T) {
	capture := &captureHandler{}
	fake := clock.NewFake(time.Unix(1300, 0))
	next := slog.New(capture)
	lg := NewLogger(next, Config{
		Enabled:    true,
		First:      1,
		Thereafter: 0,
		Period:     time.Second,
		Clock:      fake,
		AlwaysKeep: func(r slog.Record) bool {
			return r.Message == "critical"
		},
	})
	if lg == next {
		t.Fatal("enabled NewLogger must wrap the original logger")
	}

	for i := 0; i < 3; i++ {
		lg.Info("noisy")
		lg.Error("boom")
		lg.Info("keep", KeepAttr())
		lg.Info("keep-after-other", slog.String("x", "y"), KeepAttr())
		lg.Info("critical")
		lg.Info("false-keep", slog.Bool(KeepAttrKey, false))
		lg.Info("string-keep", slog.String(KeepAttrKey, "true"))
		lg.Info("other-attr", slog.Bool("other", true))
	}
	lg.With("component", "root").Info("noisy")
	lg.With("component", "root").Info("keep-derived", KeepAttr())

	// 1 noisy sampled + 3 errors + 3 keep + 3 keep-after-other + 3 critical +
	// 1 false-keep + 1 string-keep + 1 other-attr + 1 keep-derived = 17.
	// Derived "noisy" shares the same level+message key and is dropped.
	if capture.count() != 17 {
		t.Fatalf("forwarded = %d, want 17", capture.count())
	}
	entries := lg.Handler().(*handler).state.entries
	if len(entries) == 0 {
		t.Fatal("expected sampled noisy keys in state")
	}
	if _, ok := entries[recordKey{level: slog.LevelInfo, message: "keep"}]; ok {
		t.Fatal("keep attr records must not create sampling state")
	}
}

func TestNewLoggerEnabledNilNextUsesDefault(t *testing.T) {
	old := slog.Default()
	defer slog.SetDefault(old)

	capture := &captureHandler{}
	slog.SetDefault(slog.New(capture))
	fake := clock.NewFake(time.Unix(1400, 0))
	lg := NewLogger(nil, Config{Enabled: true, First: 1, Period: time.Second, Clock: fake})
	if lg == nil {
		t.Fatal("enabled NewLogger(nil) must return a logger")
	}
	for i := 0; i < 3; i++ {
		lg.Info("noisy")
	}
	lg.Error("err")
	lg.Info("keep", KeepAttr())
	if capture.count() != 3 {
		t.Fatalf("default fallback forwarded = %d, want 3", capture.count())
	}
}

func TestNewLoggerConcurrentAndKeep(t *testing.T) {
	capture := &captureHandler{}
	fake := clock.NewFake(time.Unix(1500, 0))
	lg := NewLogger(slog.New(capture), Config{
		Enabled:    true,
		First:      2,
		Thereafter: 1,
		Period:     5 * time.Millisecond,
		Clock:      fake,
		MaxKeys:    16,
		AlwaysKeep: func(r slog.Record) bool {
			return r.Message == "always"
		},
	})

	var wg sync.WaitGroup
	const workers = 12
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			derived := lg.With("worker", id)
			for i := 0; i < 100; i++ {
				derived.Info("noisy")
				derived.Error("err")
				derived.Info("kept", KeepAttr())
				derived.Info("always")
				derived.Info("key-" + string(rune('a'+(i+id)%20)))
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			fake.Advance(time.Millisecond)
		}
	}()
	wg.Wait()

	// Every worker emits 100 errors, 100 reserved-keep records and 100
	// AlwaysKeep records, all of which must be forwarded.
	if capture.count() < workers*300 {
		t.Fatalf("critical records dropped: forwarded = %d, want >= %d", capture.count(), workers*300)
	}
	h, ok := lg.Handler().(*handler)
	if !ok {
		t.Fatalf("logger handler type = %T, want *handler", lg.Handler())
	}
	if len(h.state.entries) > 16 {
		t.Fatalf("entries = %d, exceeds MaxKeys 16", len(h.state.entries))
	}
}

func TestRollbackToleranceBounds(t *testing.T) {
	if got := rollbackTolerance(0); got != 0 {
		t.Fatalf("rollbackTolerance(0) = %v, want 0", got)
	}
	if got := rollbackTolerance(-time.Second); got != 0 {
		t.Fatalf("rollbackTolerance(negative) = %v, want 0", got)
	}
	if got := rollbackTolerance(time.Second); got != 100*time.Millisecond {
		t.Fatalf("rollbackTolerance(1s) = %v, want 100ms", got)
	}
	if got := rollbackTolerance(10 * time.Second); got != maxRollbackTolerance {
		t.Fatalf("rollbackTolerance(10s) = %v, want capped %v", got, maxRollbackTolerance)
	}
	if got := rollbackTolerance(time.Nanosecond); got != 0 {
		t.Fatalf("rollbackTolerance(1ns) = %v, want 0", got)
	}
}
