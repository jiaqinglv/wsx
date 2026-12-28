package connect

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clock"
)

// reconnectRecordingClock 包装 clock.Fake，在创建 timer 时记录请求的等待时长，
// 用于在无 sleep 轮询的前提下等待重连循环进入退避等待并断言退避序列。
type reconnectRecordingClock struct {
	*clock.Fake
	mu     sync.Mutex
	timers chan time.Duration
}

func newReconnectRecordingClock(start time.Time) *reconnectRecordingClock {
	return &reconnectRecordingClock{
		Fake:   clock.NewFake(start),
		timers: make(chan time.Duration, 64),
	}
}

func (c *reconnectRecordingClock) NewTimer(d time.Duration) clock.Timer {
	timer := c.Fake.NewTimer(d)
	c.mu.Lock()
	c.timers <- d
	c.mu.Unlock()
	return timer
}

func (c *reconnectRecordingClock) waitTimer(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.timers:
		return d
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect loop did not create backoff timer")
		return 0
	}
}

func waitReconnectConn(t *testing.T, ts *testWSServer) *websocket.Conn {
	t.Helper()
	select {
	case conn := <-ts.newConn:
		return conn
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect connection timeout")
		return nil
	}
}

func waitReconnectAttempt(t *testing.T, ch <-chan int) int {
	t.Helper()
	select {
	case attempt := <-ch:
		return attempt
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect callback timeout")
		return 0
	}
}

func assertNoReconnectConn(t *testing.T, ts *testWSServer, msg string) {
	t.Helper()
	select {
	case conn := <-ts.newConn:
		_ = conn.Close()
		t.Fatal(msg)
	default:
	}
}

func TestReconnectClockDefaultAndInjection(t *testing.T) {
	rc := &ReconnectClient{}
	if _, ok := rc.clock().(clock.Real); !ok {
		t.Fatalf("default clock = %T, want clock.Real", rc.clock())
	}

	fake := clock.NewFake(time.Unix(10, 0))
	rc = &ReconnectClient{conf: ReconnectConfig{clock: fake}}
	if rc.clock() != fake {
		t.Fatalf("injected clock = %T, want fake", rc.clock())
	}
}

func TestReconnectClockBackoffWaitingAndCap(t *testing.T) {
	ts := newTestWSServer(t, nil)
	fake := newReconnectRecordingClock(time.Unix(1000, 0))
	reconnected := make(chan int, 8)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:     ClientConfig{ConnectUrl: ts.wsURL},
		MinBackoff: 100 * time.Millisecond,
		MaxBackoff: 250 * time.Millisecond,
		Multiplier: 2,
		Jitter:     -1,
		clock:      fake,
		OnReconnect: func(attempt int) {
			reconnected <- attempt
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	first := waitReconnectConn(t, ts)
	_ = first.Close()

	if d := fake.waitTimer(t); d != 100*time.Millisecond {
		t.Fatalf("attempt 1 delay = %v, want 100ms", d)
	}
	fake.Advance(99 * time.Millisecond)
	assertNoReconnectConn(t, ts, "reconnected before backoff timer expired")
	if rc.IsConnected() {
		t.Fatal("client should remain disconnected before fake advance completes backoff")
	}
	fake.Advance(time.Millisecond)
	second := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 1 {
		t.Fatalf("attempt 1 callback = %d, want 1", attempt)
	}

	_ = second.Close()
	if d := fake.waitTimer(t); d != 200*time.Millisecond {
		t.Fatalf("attempt 2 delay = %v, want 200ms", d)
	}
	fake.Advance(200 * time.Millisecond)
	third := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 2 {
		t.Fatalf("attempt 2 callback = %d, want 2", attempt)
	}

	_ = third.Close()
	if d := fake.waitTimer(t); d != 250*time.Millisecond {
		t.Fatalf("attempt 3 delay = %v, want capped 250ms", d)
	}
	fake.Advance(249 * time.Millisecond)
	assertNoReconnectConn(t, ts, "reconnected before capped backoff timer expired")
	fake.Advance(time.Millisecond)
	fourth := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 3 {
		t.Fatalf("attempt 3 callback = %d, want 3", attempt)
	}
	_ = fourth.Close()
}

func TestReconnectClockStableDurationResetBoundary(t *testing.T) {
	ts := newTestWSServer(t, nil)
	fake := newReconnectRecordingClock(time.Unix(2000, 0))
	reconnected := make(chan int, 8)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:         ClientConfig{ConnectUrl: ts.wsURL},
		MinBackoff:     100 * time.Millisecond,
		MaxBackoff:     time.Second,
		Multiplier:     2,
		Jitter:         -1,
		StableDuration: time.Second,
		clock:          fake,
		OnReconnect: func(attempt int) {
			reconnected <- attempt
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	first := waitReconnectConn(t, ts)
	_ = first.Close()
	if d := fake.waitTimer(t); d != 100*time.Millisecond {
		t.Fatalf("initial backoff = %v, want 100ms", d)
	}
	fake.Advance(100 * time.Millisecond)
	second := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 1 {
		t.Fatalf("attempt = %d, want 1", attempt)
	}

	// 稳定期差 1ns 未满：不重置退避，下一次退避为 200ms。
	fake.Advance(time.Second - time.Nanosecond)
	_ = second.Close()
	if d := fake.waitTimer(t); d != 200*time.Millisecond {
		t.Fatalf("delay before stable boundary = %v, want 200ms", d)
	}
	fake.Advance(200 * time.Millisecond)
	third := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 2 {
		t.Fatalf("attempt = %d, want 2", attempt)
	}

	// 稳定期恰好达到边界：重置 attempt 与退避，下一次退避回到 100ms。
	fake.Advance(time.Second)
	_ = third.Close()
	if d := fake.waitTimer(t); d != 100*time.Millisecond {
		t.Fatalf("delay at stable boundary = %v, want reset 100ms", d)
	}
	fake.Advance(100 * time.Millisecond)
	fourth := waitReconnectConn(t, ts)
	if attempt := waitReconnectAttempt(t, reconnected); attempt != 1 {
		t.Fatalf("attempt after stable reset = %d, want 1", attempt)
	}
	_ = fourth.Close()
}

func TestReconnectClockBackoffCancel(t *testing.T) {
	t.Run("Close", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		fake := newReconnectRecordingClock(time.Unix(3000, 0))
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Multiplier: 2,
			Jitter:     -1,
			clock:      fake,
			OnReconnect: func(attempt int) {
				t.Errorf("unexpected reconnect attempt %d", attempt)
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		first := waitReconnectConn(t, ts)
		_ = first.Close()
		if d := fake.waitTimer(t); d != time.Hour {
			t.Fatalf("backoff delay = %v, want 1h", d)
		}

		done := make(chan error, 1)
		go func() { done <- rc.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close blocked on pending fake backoff timer")
		}
		fake.Advance(time.Hour)
		assertNoReconnectConn(t, ts, "reconnected after Close canceled backoff")
	})

	t.Run("ContextCancel", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		fake := newReconnectRecordingClock(time.Unix(4000, 0))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rc, err := NewReconnectClient(ctx, ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Multiplier: 2,
			Jitter:     -1,
			clock:      fake,
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		first := waitReconnectConn(t, ts)
		_ = first.Close()
		if d := fake.waitTimer(t); d != time.Hour {
			t.Fatalf("backoff delay = %v, want 1h", d)
		}

		cancel()
		reconnectWaitDone(t, rc.Done(), "Done not closed after cancel during fake backoff")
		fake.Advance(time.Hour)
		assertNoReconnectConn(t, ts, "reconnected after context cancel")
		_ = rc.Close()
	})
}

func TestReconnectClockMaxRetriesBoundary(t *testing.T) {
	wsURL, accepted, acceptCount := newImmediateCloseWSServer(t)
	fake := newReconnectRecordingClock(time.Unix(5000, 0))
	type failure struct {
		attempt int
		err     error
	}
	failed := make(chan failure, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:         ClientConfig{ConnectUrl: wsURL},
		MinBackoff:     10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		Multiplier:     2,
		Jitter:         -1,
		MaxRetries:     2,
		StableDuration: time.Hour,
		clock:          fake,
		OnReconnectFailed: func(attempt int, err error) {
			failed <- failure{attempt: attempt, err: err}
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	select {
	case <-accepted:
	case <-time.After(3 * time.Second):
		t.Fatal("initial accept timeout")
	}

	waitAccept := func() {
		t.Helper()
		select {
		case <-accepted:
		case <-time.After(3 * time.Second):
			t.Fatal("retry accept timeout")
		}
	}

	if d := fake.waitTimer(t); d != 10*time.Millisecond {
		t.Fatalf("retry 1 delay = %v, want 10ms", d)
	}
	fake.Advance(10 * time.Millisecond)
	waitAccept()
	if d := fake.waitTimer(t); d != 20*time.Millisecond {
		t.Fatalf("retry 2 delay = %v, want 20ms", d)
	}
	fake.Advance(20 * time.Millisecond)
	waitAccept()

	select {
	case got := <-failed:
		if got.attempt != 2 {
			t.Fatalf("failed attempt = %d, want 2", got.attempt)
		}
		if got.err == nil {
			t.Fatal("expected failure error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("fake clock retries did not exhaust MaxRetries")
	}
	reconnectWaitDone(t, rc.Done(), "Done not closed after retries exhausted")
	if got := acceptCount.Load(); got != 3 {
		t.Fatalf("accept count = %d, want 3 (initial + 2 retries)", got)
	}
}
