package ws

import (
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestRateLimitNowNano(t *testing.T) {
	if v := rateLimitNowNano(nil); v <= 0 {
		t.Fatalf("rateLimitNowNano(nil) = %d", v)
	}
	fixed := time.Unix(100, 0)
	if v := rateLimitNowNano(func() time.Time { return fixed }); v != fixed.UnixNano() {
		t.Fatalf("rateLimitNowNano(injected) = %d, want %d", v, fixed.UnixNano())
	}
	// Unix epoch 0 规范化为 1，避免与“未记录”哨兵 0 冲突。
	if v := rateLimitNowNano(func() time.Time { return time.Unix(0, 0) }); v != 1 {
		t.Fatalf("rateLimitNowNano(epoch) = %d, want 1", v)
	}
}

func TestRateLimitWindowOpenBoundaries(t *testing.T) {
	if !rateLimitWindowOpen(100, 0, time.Second) {
		t.Fatal("uninitialized last should open window")
	}
	if rateLimitWindowOpen(1_000_000_000, 1_000_000_100, time.Second) {
		t.Fatal("small backwards delta within rollback tolerance should suppress")
	}
	if !rateLimitWindowOpen(100, 200_000_000, time.Second) {
		t.Fatal("clock rollback beyond tolerance should reopen window")
	}
	if rateLimitWindowOpen(1_000_000_001, 1_000_000_000, time.Second) {
		t.Fatal("within-window timestamps should suppress")
	}
	if !rateLimitWindowOpen(2_000_000_001, 1_000_000_001, time.Second) {
		t.Fatal("past-window timestamps should open")
	}
	// int64 差值溢出场景不得误判为窗口内。
	maxVal := int64(^uint64(0) >> 1)
	minVal := -maxVal - 1
	if !rateLimitWindowOpen(maxVal, minVal, time.Second) {
		t.Fatal("int64 range diff should open window without overflow")
	}
}

func TestRateLimitEpochAndRollbackBehavior(t *testing.T) {
	now := time.Unix(0, 0)
	c := &Client{logNow: func() time.Time { return now }}
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := c.reportQueueDropLogAt.Load(); got != 1 {
		t.Fatalf("epoch log timestamp = %d, want 1", got)
	}

	// reportDropError 在 epoch 时间首次上报、窗口内正常抑制。
	var reported []error
	c2 := covNewClient(9401, nil, nil)
	c2.logNow = func() time.Time { return now }
	c2.OnError = func(_ EventError, err error) { reported = append(reported, err) }
	c2.reportDropError(errors.New("epoch-1"), false)
	c2.reportDropError(errors.New("epoch-2"), false)
	if c2.dropReportCount.Load() != 1 || c2.dropReportSuppressed.Load() != 1 || len(reported) != 1 {
		t.Fatalf("epoch rate limit count=%d suppressed=%d reported=%d", c2.dropReportCount.Load(), c2.dropReportSuppressed.Load(), len(reported))
	}

	// 时钟回拨后视为窗口重新开放并刷新时间戳。
	now = time.Unix(1000, 0)
	c2.reportDropError(errors.New("forward"), false)
	if c2.dropReportCount.Load() != 2 || c2.dropReportLast.Load() != now.UnixNano() {
		t.Fatalf("forward rate limit count=%d last=%d", c2.dropReportCount.Load(), c2.dropReportLast.Load())
	}
	now = time.Unix(999, 0)
	c2.reportDropError(errors.New("rollback"), false)
	if c2.dropReportCount.Load() != 3 || c2.dropReportLast.Load() != now.UnixNano() {
		t.Fatalf("rollback rate limit count=%d last=%d", c2.dropReportCount.Load(), c2.dropReportLast.Load())
	}
}

func TestLogRateLimitInjectedClock(t *testing.T) {
	now := time.Unix(1000, 0)
	clockFn := func() time.Time { return now }
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Client.logReportQueueDrop：首次输出，窗口内抑制，窗口外再次输出。
	c := &Client{logNow: clockFn}
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	first := c.reportQueueDropLogAt.Load()
	if first != now.UnixNano() {
		t.Fatalf("logReportQueueDrop timestamp = %d, want %d", first, now.UnixNano())
	}
	now = now.Add(500 * time.Millisecond)
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := c.reportQueueDropLogAt.Load(); got != first {
		t.Fatalf("logReportQueueDrop updated inside window: %d", got)
	}
	now = now.Add(2 * time.Second)
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := c.reportQueueDropLogAt.Load(); got != now.UnixNano() {
		t.Fatalf("logReportQueueDrop timestamp after window = %d, want %d", got, now.UnixNano())
	}

	// Client.reportDropError：窗口内累计抑制、窗口外合并上报、force 立即上报。
	var reported []error
	c2 := covNewClient(1, nil, nil)
	c2.logNow = clockFn
	c2.OnError = func(_ EventError, err error) {
		reported = append(reported, err)
	}
	now = time.Unix(2000, 0)
	c2.reportDropError(errors.New("drop1"), false)
	if c2.dropReportCount.Load() != 1 || len(reported) != 1 {
		t.Fatalf("first reportDropError count=%d reported=%d", c2.dropReportCount.Load(), len(reported))
	}
	now = now.Add(200 * time.Millisecond)
	c2.reportDropError(errors.New("drop2"), false)
	if c2.dropReportSuppressed.Load() != 1 || c2.dropReportCount.Load() != 1 {
		t.Fatalf("suppressed reportDropError suppressed=%d count=%d", c2.dropReportSuppressed.Load(), c2.dropReportCount.Load())
	}
	now = now.Add(2 * time.Second)
	c2.reportDropError(errors.New("drop3"), false)
	if c2.dropReportCount.Load() != 2 || len(reported) != 2 {
		t.Fatalf("windowed reportDropError count=%d reported=%d", c2.dropReportCount.Load(), len(reported))
	}
	now = now.Add(100 * time.Millisecond)
	c2.reportDropError(errors.New("drop4"), true)
	if c2.dropReportCount.Load() != 3 || len(reported) != 3 {
		t.Fatalf("force reportDropError count=%d reported=%d", c2.dropReportCount.Load(), len(reported))
	}

	// Server.logHeartbeatFallback：nil 安全、窗口内抑制、窗口外输出。
	var nilSrv *Server
	nilSrv.logHeartbeatFallback("nil")
	s := &Server{logger: logger, logNow: clockFn}
	now = time.Unix(3000, 0)
	s.logHeartbeatFallback("first")
	if got := s.heartbeatFallbackLogNano.Load(); got != now.UnixNano() {
		t.Fatalf("logHeartbeatFallback timestamp = %d, want %d", got, now.UnixNano())
	}
	now = now.Add(500 * time.Millisecond)
	s.logHeartbeatFallback("suppressed")
	if got := s.heartbeatFallbackLogNano.Load(); got != time.Unix(3000, 0).UnixNano() {
		t.Fatalf("logHeartbeatFallback updated inside window: %d", got)
	}
	now = now.Add(2 * time.Second)
	s.logHeartbeatFallback("second")
	if got := s.heartbeatFallbackLogNano.Load(); got != now.UnixNano() {
		t.Fatalf("logHeartbeatFallback timestamp after window = %d, want %d", got, now.UnixNano())
	}
}
