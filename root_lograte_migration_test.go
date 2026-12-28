package ws

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type rootLogRateCountHandler struct {
	count atomic.Int64
}

func (h *rootLogRateCountHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *rootLogRateCountHandler) Handle(_ context.Context, _ slog.Record) error {
	h.count.Add(1)
	return nil
}

func (h *rootLogRateCountHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *rootLogRateCountHandler) WithGroup(string) slog.Handler      { return h }

func TestRootLogRateMigrationAllowWindowSemantics(t *testing.T) {
	// nil last fails open; nil clock injection falls back to real time.
	if !rateLimitAllowWindow(nil, nil, time.Second) {
		t.Fatal("nil last should fail open")
	}
	var realLast atomic.Int64
	if !rateLimitAllowWindow(&realLast, nil, time.Second) {
		t.Fatal("nil clock injection should use real clock and open window")
	}
	if got := realLast.Load(); got <= 0 {
		t.Fatalf("real clock timestamp = %d, want > 0", got)
	}
	if got := rateLimitNowNano(nil); got <= 0 {
		t.Fatalf("rateLimitNowNano(nil) = %d, want > 0", got)
	}

	now := time.Unix(1700000000, 0)
	clockFn := func() time.Time { return now }
	var last atomic.Int64

	if !rateLimitAllowWindow(&last, clockFn, time.Second) {
		t.Fatal("first event should open window")
	}
	if got := last.Load(); got != now.UnixNano() {
		t.Fatalf("first last = %d, want %d", got, now.UnixNano())
	}
	now = now.Add(999 * time.Millisecond)
	if rateLimitAllowWindow(&last, clockFn, time.Second) {
		t.Fatal("event inside window should be suppressed")
	}
	now = now.Add(time.Millisecond)
	if !rateLimitAllowWindow(&last, clockFn, time.Second) {
		t.Fatal("event at exact window boundary should be allowed")
	}
	if got := last.Load(); got != now.UnixNano() {
		t.Fatalf("boundary last = %d, want %d", got, now.UnixNano())
	}

	// Rollback reopens and refreshes the recorded timestamp.
	rollback := now.Add(-500 * time.Millisecond)
	now = rollback
	if !rateLimitAllowWindow(&last, clockFn, time.Second) {
		t.Fatal("clock rollback should reopen window")
	}
	if got := last.Load(); got != rollback.UnixNano() {
		t.Fatalf("rollback last = %d, want %d", got, rollback.UnixNano())
	}
	now = rollback.Add(500 * time.Millisecond)
	if rateLimitAllowWindow(&last, clockFn, time.Second) {
		t.Fatal("event inside window after rollback should be suppressed")
	}

	// Unix epoch 0 normalizes to sentinel-safe 1.
	var epochLast atomic.Int64
	now = time.Unix(0, 0)
	if !rateLimitAllowWindow(&epochLast, clockFn, time.Second) {
		t.Fatal("epoch event should open window")
	}
	if got := epochLast.Load(); got != 1 {
		t.Fatalf("epoch last = %d, want 1", got)
	}
	if rateLimitAllowWindow(&epochLast, clockFn, time.Second) {
		t.Fatal("same epoch instant should be suppressed")
	}
	if got := rateLimitNowNano(clockFn); got != 1 {
		t.Fatalf("rateLimitNowNano(epoch) = %d, want 1", got)
	}
}

func TestRootLogRateMigrationLogSitesBoundaryAndRollback(t *testing.T) {
	now := time.Unix(1800000000, 0)
	clockFn := func() time.Time { return now }

	hbHandler := &rootLogRateCountHandler{}
	srv := &Server{logger: slog.New(hbHandler), logNow: clockFn}
	srv.logHeartbeatFallback("first")
	if got := hbHandler.count.Load(); got != 1 || srv.heartbeatFallbackLogNano.Load() != now.UnixNano() {
		t.Fatalf("heartbeat first count=%d last=%d now=%d", got, srv.heartbeatFallbackLogNano.Load(), now.UnixNano())
	}
	now = now.Add(999 * time.Millisecond)
	srv.logHeartbeatFallback("suppressed")
	if got := hbHandler.count.Load(); got != 1 {
		t.Fatalf("heartbeat inside window count=%d, want 1", got)
	}
	now = now.Add(time.Millisecond)
	srv.logHeartbeatFallback("boundary")
	if got := hbHandler.count.Load(); got != 2 || srv.heartbeatFallbackLogNano.Load() != now.UnixNano() {
		t.Fatalf("heartbeat boundary count=%d last=%d", got, srv.heartbeatFallbackLogNano.Load())
	}
	now = now.Add(-time.Second)
	srv.logHeartbeatFallback("rollback")
	if got := hbHandler.count.Load(); got != 3 || srv.heartbeatFallbackLogNano.Load() != now.UnixNano() {
		t.Fatalf("heartbeat rollback count=%d last=%d", got, srv.heartbeatFallbackLogNano.Load())
	}

	now = time.Unix(1900000000, 0)
	dropHandler := &rootLogRateCountHandler{}
	dropSrv := &Server{logger: slog.New(dropHandler)}
	c := &Client{WSServer: dropSrv, logNow: clockFn}
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := dropHandler.count.Load(); got != 1 || c.reportQueueDropLogAt.Load() != now.UnixNano() {
		t.Fatalf("queue drop first count=%d last=%d now=%d", got, c.reportQueueDropLogAt.Load(), now.UnixNano())
	}
	now = now.Add(999 * time.Millisecond)
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := dropHandler.count.Load(); got != 1 {
		t.Fatalf("queue drop inside window count=%d, want 1", got)
	}
	now = now.Add(time.Millisecond)
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := dropHandler.count.Load(); got != 2 || c.reportQueueDropLogAt.Load() != now.UnixNano() {
		t.Fatalf("queue drop boundary count=%d last=%d", got, c.reportQueueDropLogAt.Load())
	}
	now = now.Add(-time.Second)
	c.logReportQueueDrop(DATA_SCHEMA_ERROR)
	if got := dropHandler.count.Load(); got != 3 || c.reportQueueDropLogAt.Load() != now.UnixNano() {
		t.Fatalf("queue drop rollback count=%d last=%d", got, c.reportQueueDropLogAt.Load())
	}

	// reportDropError: force refreshes timestamp; rollback reopens window.
	errHandler := &rootLogRateCountHandler{}
	errSrv := &Server{logger: slog.New(errHandler)}
	c2 := &Client{WSServer: errSrv, logNow: clockFn}
	now = time.Unix(2000000000, 0)
	c2.reportDropError(errors.New("first"), false)
	if got := errHandler.count.Load(); got != 1 || c2.dropReportCount.Load() != 1 {
		t.Fatalf("drop error first log=%d count=%d", got, c2.dropReportCount.Load())
	}
	now = now.Add(400 * time.Millisecond)
	c2.reportDropError(errors.New("suppressed"), false)
	if got := errHandler.count.Load(); got != 1 || c2.dropReportSuppressed.Load() != 1 || c2.dropReportCount.Load() != 1 {
		t.Fatalf("drop error suppressed log=%d suppressed=%d count=%d", got, c2.dropReportSuppressed.Load(), c2.dropReportCount.Load())
	}
	c2.reportDropError(errors.New("forced"), true)
	if got := errHandler.count.Load(); got != 2 || c2.dropReportCount.Load() != 2 || c2.dropReportLast.Load() != now.UnixNano() {
		t.Fatalf("drop error force log=%d count=%d last=%d", got, c2.dropReportCount.Load(), c2.dropReportLast.Load())
	}
	now = now.Add(-time.Second)
	c2.reportDropError(errors.New("rollback"), false)
	if got := errHandler.count.Load(); got != 3 || c2.dropReportCount.Load() != 3 || c2.dropReportLast.Load() != now.UnixNano() {
		t.Fatalf("drop error rollback log=%d count=%d last=%d", got, c2.dropReportCount.Load(), c2.dropReportLast.Load())
	}
}

func TestRootLogRateMigrationConcurrentCASAndNoAlloc(t *testing.T) {
	const (
		workers = 32
		rounds  = 20
	)
	now := time.Unix(2100000000, 0)
	clockFn := func() time.Time { return now }

	dropHandler := &rootLogRateCountHandler{}
	c := &Client{WSServer: &Server{logger: slog.New(dropHandler)}, logNow: clockFn}
	hbHandler := &rootLogRateCountHandler{}
	srv := &Server{logger: slog.New(hbHandler), logNow: clockFn}

	for round := 0; round < rounds; round++ {
		now = now.Add(2 * time.Second)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				c.logReportQueueDrop(DATA_SCHEMA_ERROR)
				srv.logHeartbeatFallback("concurrent")
			}()
		}
		close(start)
		wg.Wait()
		if got := dropHandler.count.Load(); got != int64(round+1) {
			t.Fatalf("round %d queue drop logs = %d, want %d", round, got, round+1)
		}
		if got := hbHandler.count.Load(); got != int64(round+1) {
			t.Fatalf("round %d heartbeat fallback logs = %d, want %d", round, got, round+1)
		}
	}

	var last atomic.Int64
	fixed := time.Unix(2200000000, 0)
	fixedClock := func() time.Time { return fixed }
	if !rateLimitAllowWindow(&last, fixedClock, time.Hour) {
		t.Fatal("prime rateLimitAllowWindow failed")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if rateLimitAllowWindow(&last, fixedClock, time.Hour) {
			t.Fatal("suppressed window unexpectedly opened")
		}
	}); allocs != 0 {
		t.Fatalf("rateLimitAllowWindow suppressed path allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if got := rateLimitNowNano(fixedClock); got != fixed.UnixNano() {
			t.Fatalf("rateLimitNowNano = %d, want %d", got, fixed.UnixNano())
		}
	}); allocs != 0 {
		t.Fatalf("rateLimitNowNano allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if !rateLimitWindowOpen(fixed.UnixNano(), 0, time.Second) {
			t.Fatal("rateLimitWindowOpen with zero last should open")
		}
	}); allocs != 0 {
		t.Fatalf("rateLimitWindowOpen allocs = %v, want 0", allocs)
	}
}
