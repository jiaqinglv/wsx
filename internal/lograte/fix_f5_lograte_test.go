package lograte

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestF5AllowWindowConcurrentOutOfOrderSingleWinner(t *testing.T) {
	const (
		workers = 32
		rounds  = 100
	)
	window := time.Second
	for round := 0; round < rounds; round++ {
		base := time.Unix(6000+int64(round)*10, 0)
		var last atomic.Int64
		var allowed atomic.Int64
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				// 同一窗口内的时间戳故意乱序（最大差 31ms，低于回拨容忍阈值）。
				at := base.Add(time.Duration(i) * time.Millisecond)
				if AllowWindow(&last, at, window) {
					allowed.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		if got := allowed.Load(); got != 1 {
			t.Fatalf("round %d allowed = %d, want 1", round, got)
		}
	}
}

func TestF5AllowWindowRollbackTolerance(t *testing.T) {
	base := time.Unix(7000, 0)
	window := time.Second

	var last atomic.Int64
	if !AllowWindow(&last, base, window) {
		t.Fatal("initial AllowWindow failed")
	}
	// 小回拨视为并发抖动，不覆盖 cur 且抑制。
	if AllowWindow(&last, base.Add(-50*time.Millisecond), window) {
		t.Fatal("small backwards delta should be suppressed")
	}
	if got := last.Load(); got != base.UnixNano() {
		t.Fatalf("last changed by suppressed small rollback: %d", got)
	}
	// 真实回拨（超过容忍阈值）重新开放并刷新时间戳。
	rollback := base.Add(-500 * time.Millisecond)
	if !AllowWindow(&last, rollback, window) {
		t.Fatal("genuine rollback should reopen window")
	}
	if got := last.Load(); got != rollback.UnixNano() {
		t.Fatalf("last = %d, want %d", got, rollback.UnixNano())
	}

	// 显式阈值可配置。
	var custom atomic.Int64
	custom.Store(base.UnixNano())
	if !AllowWindowWithTolerance(&custom, base.Add(-50*time.Millisecond), window, 10*time.Millisecond) {
		t.Fatal("backwards delta above custom tolerance should reopen")
	}
}
