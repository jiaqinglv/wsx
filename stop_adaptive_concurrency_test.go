package ws

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestStopAdaptiveConcurrencyPriorityAndClamp(t *testing.T) {
	if got := (*Server)(nil).stopClientConcurrency(); got != defaultStopClientCloseConcurrency {
		t.Fatalf("nil server concurrency = %d, want %d", got, defaultStopClientCloseConcurrency)
	}

	srv := &Server{}
	if got := srv.stopClientConcurrency(); got != 16 {
		t.Fatalf("default concurrency = %d, want 16", got)
	}
	srv.StopClientConcurrency = -5
	if got := srv.stopClientConcurrency(); got != 16 {
		t.Fatalf("negative explicit concurrency = %d, want 16", got)
	}

	// 显式 >0 始终优先，无论 adaptive 是否开启。
	srv.StopClientConcurrency = 7
	srv.StopAdaptiveConcurrency = false
	if got := srv.stopClientConcurrency(); got != 7 {
		t.Fatalf("explicit concurrency (adaptive=false) = %d, want 7", got)
	}
	srv.StopAdaptiveConcurrency = true
	if got := srv.stopClientConcurrency(); got != 7 {
		t.Fatalf("explicit concurrency (adaptive=true) = %d, want 7", got)
	}

	prev := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(prev)

	// adaptive=false 时即使 GOMAXPROCS 很大也保持默认 16。
	runtime.GOMAXPROCS(20)
	srv.StopAdaptiveConcurrency = false
	srv.StopClientConcurrency = 0
	if got := srv.stopClientConcurrency(); got != 16 {
		t.Fatalf("adaptive=false concurrency = %d, want 16", got)
	}

	// 负数/0 显式值不覆盖 adaptive 计算。
	srv.StopClientConcurrency = -1
	if got := srv.stopClientConcurrency(); got != 16 {
		t.Fatalf("negative explicit with adaptive = %d, want 16", got)
	}
	srv.StopClientConcurrency = 0

	adaptiveCases := []struct {
		procs int
		want  int
	}{
		{1, 16},
		{2, 16},
		{3, 16},
		{4, 16},
		{12, 48},
		{16, 64},
		{20, 64},
	}
	srv.StopAdaptiveConcurrency = true
	for _, tc := range adaptiveCases {
		runtime.GOMAXPROCS(tc.procs)
		if got := srv.stopClientConcurrency(); got != tc.want {
			t.Fatalf("GOMAXPROCS=%d adaptive concurrency = %d, want %d", tc.procs, got, tc.want)
		}
	}
}

func TestStopAdaptiveConcurrencyBoundsActualWorkers(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	const clientsN = 20
	srv := covManualServer()
	srv.StopAdaptiveConcurrency = true
	var active, maxActive atomic.Int32
	started := make(chan struct{}, clientsN)
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		started <- struct{}{}
		<-release
		active.Add(-1)
		return nil
	}
	for i := 0; i < clientsN; i++ {
		c := covNewClient(int64(5400+i), nil, srv)
		srv.clients.Insert(c.ID, c)
	}
	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop(context.Background()) }()
	for i := 0; i < defaultStopClientCloseConcurrency; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d adaptive OnClosed workers started, want %d", i, defaultStopClientCloseConcurrency)
		}
	}
	select {
	case <-started:
		t.Fatal("adaptive Stop started more workers than GOMAXPROCS=1 clamp")
	case <-time.After(30 * time.Millisecond):
	}
	if got := maxActive.Load(); got != defaultStopClientCloseConcurrency {
		t.Fatalf("adaptive max concurrent OnClosed = %d, want %d", got, defaultStopClientCloseConcurrency)
	}
	close(release)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("adaptive Stop error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("adaptive Stop did not finish")
	}
}
