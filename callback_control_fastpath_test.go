package ws

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestCallbackControlFastPathInboundCallbackContext 验证启用控制后入站回调在复用 worker
// 上执行时，回调归属与 CallbackContext 令牌仍使用该 worker 的真实 gid。
func TestCallbackControlFastPathInboundCallbackContext(t *testing.T) {
	srv := callbackEnabledServer(1, 2)
	c := covNewClient(7109, nil, srv)
	c.SetAuth(true)
	result := make(chan error, 1)
	srv.OnEventMessage = func(_ *Client, _ *EventMessage) error {
		if !srv.inUserCallback() {
			result <- errors.New("callback goroutine not tracked")
			return nil
		}
		ctx := srv.CallbackContext(context.Background())
		if ctx == nil || !srv.hasActiveCallbackContext(ctx) {
			result <- errors.New("callback context token not active")
			return nil
		}
		result <- stopFromChild(ctx, srv)
		return nil
	}
	frame := covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "fastpath"}))
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("message should be handled")
	}
	if err := <-result; !errors.Is(err, ErrStopFromCallback) {
		t.Fatalf("Stop(ctx) = %v, want ErrStopFromCallback", err)
	}
	if !goroutineSetEmpty(&srv.callbackGoroutines) {
		t.Fatal("callback goroutine marker leaked after inbound callback")
	}
	c.closeCallbackSequencer()
	srv.closeCallbackController()
}

// TestCallbackControlFastPathNoPerMessageGoroutineGrowth 验证连续入站回调复用有界 worker，
// 不按消息增长 goroutine，且关闭后 worker 收敛退出。
func TestCallbackControlFastPathNoPerMessageGoroutineGrowth(t *testing.T) {
	srv := callbackEnabledServer(10, 4)
	c := covNewClient(7110, nil, srv)
	c.SetAuth(true)
	srv.OnEventMessage = func(*Client, *EventMessage) error { return nil }
	frame := covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{EventName: "reuse"}))
	scope := &callbackScope{}
	// 预热：解析 scope gid 并创建首个 worker。
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, scope) {
		t.Fatal("warmup message should be handled")
	}
	afterWarm := runtime.NumGoroutine()
	for i := 0; i < 500; i++ {
		if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, scope) {
			t.Fatalf("message %d should be handled", i)
		}
	}
	if st := srv.Stats(); st.CallbackAcquired != 501 || st.CallbackActive != 0 || st.CallbackResidual != 0 {
		t.Fatalf("callback stats = %+v", st)
	}
	if got := runtime.NumGoroutine(); got > afterWarm+4 {
		t.Fatalf("goroutines grew across 500 callbacks: afterWarm=%d after=%d", afterWarm, got)
	}
	c.closeCallbackSequencer()
	srv.closeCallbackController()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= afterWarm {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("worker goroutine did not exit after close: afterWarm=%d now=%d", afterWarm, runtime.NumGoroutine())
}

// BenchmarkCallbackControlInboundCachedScope 模拟高频单连接入站事件回调（使用已缓存
// callbackScope，贴近真实读协程路径），对比默认关闭与启用 callback control。
func BenchmarkCallbackControlInboundCachedScope(b *testing.B) {
	payload, err := json.Marshal(EventMessage{EventName: "evt", Data: []byte("d")})
	if err != nil {
		b.Fatal(err)
	}
	frame := covFrame(SYS_MESSAGE, payload)
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			srv := covManualServer()
			srv.cfg = &WSConfig{
				CallbackControlEnabled: enabled,
				CallbackTimeoutSeconds: 10,
				CallbackMaxConcurrency: 64,
			}
			srv.OnEventMessage = func(*Client, *EventMessage) error { return nil }
			c := covNewClient(1, nil, srv)
			c.SetAuth(true)
			scope := &callbackScope{}
			b.Cleanup(func() {
				c.closeCallbackSequencer()
				srv.closeCallbackController()
			})
			if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, scope) {
				b.Fatal("warmup message handling stopped unexpectedly")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, scope) {
					b.Fatal("message handling stopped unexpectedly")
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(runtime.NumGoroutine()), "goroutines")
		})
	}
}
