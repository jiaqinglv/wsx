package idgen

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestF5SnowflakeStalledClockBoundedRollbackWait(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake: %v", err)
	}
	var now atomic.Int64
	now.Store(epoch + 100)
	sf.nowMillis = now.Load
	if _, err := sf.NextIDWithError(); err != nil {
		t.Fatalf("initial NextIDWithError: %v", err)
	}

	// 时钟回拨 1000ms（低于 5000ms 阈值）但完全停滞：sleep 不推进时间。
	now.Store(epoch + 100 - 1000)
	var sleeps atomic.Int64
	sf.sleepFunc = func(time.Duration) { sleeps.Add(1) }
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrClockRollback) {
		t.Fatalf("stalled clock NextIDWithError = %d, %v; want 0, ErrClockRollback", id, err)
	}
	if got := sleeps.Load(); got == 0 || got > 10 {
		t.Fatalf("stalled clock sleeps = %d, want bounded and non-zero", got)
	}

	// 时钟恢复前进后仍可正常生成 ID。
	now.Store(epoch + 101)
	if id, err := sf.NextIDWithError(); err != nil || id <= 0 {
		t.Fatalf("recovered NextIDWithError = %d, %v", id, err)
	}
}

func TestF5SnowflakeSlowClockExhaustsBudget(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatal(err)
	}
	var now atomic.Int64
	now.Store(epoch + 100)
	sf.nowMillis = now.Load
	if _, err := sf.NextIDWithError(); err != nil {
		t.Fatal(err)
	}
	now.Store(epoch + 100 - 1000)
	var sleeps atomic.Int64
	sf.sleepFunc = func(_ time.Duration) {
		sleeps.Add(1)
		// 远慢于请求的等待量，累计预算耗尽后必须返回错误。
		now.Add(1)
	}
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrClockRollback) {
		t.Fatalf("slow clock NextIDWithError = %d, %v; want 0, ErrClockRollback", id, err)
	}
	if got := sleeps.Load(); got == 0 || got > 10 {
		t.Fatalf("slow clock sleeps = %d, want bounded and non-zero", got)
	}
}
