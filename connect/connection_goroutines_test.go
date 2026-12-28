package connect

import (
	"context"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

// countClientGoroutines 通过 goroutine 栈按连接方法名统计当前常驻协程数量，
// 避免测试服务器/运行时协程干扰每连接数量断言。
func countClientGoroutines() map[string]int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}
	counts := map[string]int{
		"watchContext": 0,
		"reciveData":   0,
		"Heartbeat":    0,
	}
	for _, stack := range strings.Split(string(buf), "\n\n") {
		switch {
		case strings.Contains(stack, "connect.(*ClientConnect).watchContext"):
			counts["watchContext"]++
		case strings.Contains(stack, "connect.(*ClientConnect).reciveData"):
			counts["reciveData"]++
		case strings.Contains(stack, "connect.(*ClientConnect).Heartbeat"):
			counts["Heartbeat"]++
		}
	}
	return counts
}

func TestConnectClientPerConnectionGoroutines(t *testing.T) {
	const clientCount = 4
	waitGoroutines := func(t *testing.T, base map[string]int, want map[string]int) {
		t.Helper()
		waitFor(t, 2*time.Second, func() bool {
			got := countClientGoroutines()
			for name, delta := range want {
				if got[name]-base[name] != delta {
					return false
				}
			}
			return true
		}, "per-connection goroutine counts did not converge")
	}
	waitNoClientGoroutines := func(t *testing.T, base map[string]int, msg string) {
		t.Helper()
		waitFor(t, 2*time.Second, func() bool {
			after := countClientGoroutines()
			return after["watchContext"] == base["watchContext"] &&
				after["reciveData"] == base["reciveData"] &&
				after["Heartbeat"] == base["Heartbeat"]
		}, msg)
	}
	assertGoroutinesPerConn := func(t *testing.T, base map[string]int, wantClients int, msg string) {
		t.Helper()
		got := countClientGoroutines()
		total := (got["watchContext"] - base["watchContext"]) +
			(got["reciveData"] - base["reciveData"]) +
			(got["Heartbeat"] - base["Heartbeat"])
		if total != 2*wantClients {
			t.Fatalf("%s: goroutines/conn = %d/%d, want 2", msg, total, wantClients)
		}
	}

	waitZeroBaseline := func(t *testing.T) map[string]int {
		t.Helper()
		waitFor(t, 5*time.Second, func() bool {
			got := countClientGoroutines()
			return got["watchContext"] == 0 && got["reciveData"] == 0 && got["Heartbeat"] == 0
		}, "baseline connect goroutines did not clear")
		return map[string]int{"watchContext": 0, "reciveData": 0, "Heartbeat": 0}
	}
	t.Run("background context skips watchContext", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		base := waitZeroBaseline(t)
		clients := make([]*ClientConnect, 0, clientCount)
		for i := 0; i < clientCount; i++ {
			c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
				ConnectUrl:    ts.wsURL,
				NoAuth:        true,
				HeartbeatTime: time.Hour,
			}, nil)
			if err != nil {
				t.Fatalf("dial failed: %v", err)
			}
			if err := c.Start(); err != nil {
				_ = c.Close()
				t.Fatalf("Start failed: %v", err)
			}
			clients = append(clients, c)
		}
		waitGoroutines(t, base, map[string]int{
			"watchContext": 0,
			"reciveData":   clientCount,
			"Heartbeat":    clientCount,
		})
		assertGoroutinesPerConn(t, base, clientCount, "background clients")
		for _, c := range clients {
			if err := c.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := c.waitContext(waitCtx)
			cancel()
			if err != nil {
				t.Fatalf("listeners did not exit after Close: %v", err)
			}
		}
		waitNoClientGoroutines(t, base, "client goroutines did not exit after Close")
	})

	runCancelableContextCase := func(t *testing.T, newCtx func() (context.Context, func())) {
		t.Helper()
		ts := newTestWSServer(t, nil)
		base := waitZeroBaseline(t)
		ctx, cancel := newCtx()
		defer cancel()
		clients := make([]*ClientConnect, 0, clientCount)
		var onCloseCalls atomic.Int32
		for i := 0; i < clientCount; i++ {
			c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
				ConnectUrl:    ts.wsURL,
				NoAuth:        true,
				HeartbeatTime: time.Hour,
			}, nil)
			if err != nil {
				t.Fatalf("dial failed: %v", err)
			}
			c.OnClose = func(int64, string) error {
				onCloseCalls.Add(1)
				return nil
			}
			if err := c.Start(); err != nil {
				_ = c.Close()
				t.Fatalf("Start failed: %v", err)
			}
			clients = append(clients, c)
		}
		waitGoroutines(t, base, map[string]int{
			"watchContext": 0,
			"reciveData":   clientCount,
			"Heartbeat":    clientCount,
		})
		assertGoroutinesPerConn(t, base, clientCount, "cancelable clients")
		cancel()
		for _, c := range clients {
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := c.waitContext(waitCtx)
			waitCancel()
			if err != nil {
				t.Fatalf("listeners did not exit after context cancel: %v", err)
			}
			if _, status := c.getConn(); status != ws.CLOSED {
				t.Fatalf("client status should be closed after context cancel, got %v", status)
			}
		}
		if got := onCloseCalls.Load(); got != clientCount {
			t.Fatalf("OnClose calls = %d, want %d", got, clientCount)
		}
		waitNoClientGoroutines(t, base, "client goroutines did not exit after context cancel")
	}

	t.Run("cancelable context WithCancel uses no watchContext goroutine", func(t *testing.T) {
		runCancelableContextCase(t, func() (context.Context, func()) {
			return context.WithCancel(context.Background())
		})
	})

	t.Run("timeout context uses no watchContext goroutine", func(t *testing.T) {
		runCancelableContextCase(t, func() (context.Context, func()) {
			return context.WithTimeout(context.Background(), time.Hour)
		})
	})

	t.Run("signal.NotifyContext uses no watchContext goroutine", func(t *testing.T) {
		runCancelableContextCase(t, func() (context.Context, func()) {
			return signal.NotifyContext(context.Background(), os.Interrupt)
		})
	})
}
