package logsample

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func fixF1Rec(level slog.Level, msg string) slog.Record {
	return slog.NewRecord(time.Time{}, level, msg, 0)
}

func TestF1SecurityEventsAlwaysKeptUnderFlood(t *testing.T) {
	capture := &captureHandler{}
	h := New(capture, Config{
		First:      1,
		Thereafter: 0,
		Period:     time.Hour,
		Clock:      clock.NewFake(time.Unix(5000, 0)),
		MaxKeys:    4,
	})
	ctx := context.Background()
	// Exhaust the quota for flood message.
	for i := 0; i < 20; i++ {
		_ = h.Handle(ctx, fixF1Rec(slog.LevelInfo, "noisy"))
	}
	if got := capture.count(); got != 1 {
		t.Fatalf("noisy forwarded = %d, want 1", got)
	}
	// Security audit records bypass sampling even after flood.
	for i := 0; i < 5; i++ {
		_ = h.Handle(ctx, fixF1Rec(slog.LevelInfo, "auth failed"))
	}
	if got := capture.count(); got != 6 {
		t.Fatalf("security forwarded count = %d, want 6", got)
	}
	// State table remains bounded by MaxKeys.
	for i := 0; i < 50; i++ {
		_ = h.Handle(ctx, fixF1Rec(slog.LevelInfo, "msg-"+strconv.Itoa(i)))
	}
	if got := len(h.(*handler).state.entries); got > 4 {
		t.Fatalf("sampling entries = %d, exceeds MaxKeys 4", got)
	}
}
