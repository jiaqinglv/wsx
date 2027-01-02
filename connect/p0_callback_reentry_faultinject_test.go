//go:build ws_faultinject

package connect

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// p0cb 前缀用于本文件的回调 panic/重入故障注入辅助，避免与其他 P0 测试冲突。

const (
	p0cbWait         = 2 * time.Second
	p0cbDeadlockWait = 500 * time.Millisecond
)

func p0cbFrame(payload string) []byte {
	return connectCovRawFrame(connectBinaryType, []byte(payload))
}

// p0cbBlockGate 是一次性回调阻塞闸门：首次 blockOnce 关闭 entered 并等待 release。
type p0cbBlockGate struct {
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func newP0cbBlockGate() *p0cbBlockGate {
	return &p0cbBlockGate{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *p0cbBlockGate) blockOnce() {
	g.enteredOnce.Do(func() {
		close(g.entered)
		<-g.release
	})
}

func (g *p0cbBlockGate) releaseNow() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func (g *p0cbBlockGate) waitEntered(t *testing.T, desc string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(p0cbWait):
		t.Fatalf("%s: callback did not enter gate", desc)
	}
}

func p0cbRequireSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(p0cbWait):
		t.Fatalf("%s: timed out waiting for signal", desc)
	}
}

func p0cbDrainSignal(ch <-chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

type p0cbCallOutcome struct {
	err      error
	panicVal any
}

func p0cbCallBounded(t *testing.T, desc string, timeout time.Duration, fn func() error) p0cbCallOutcome {
	t.Helper()
	done := make(chan p0cbCallOutcome, 1)
	go func() {
		var out p0cbCallOutcome
		func() {
			defer func() {
				if r := recover(); r != nil {
					out.panicVal = r
				}
			}()
			out.err = fn()
		}()
		done <- out
	}()
	select {
	case out := <-done:
		return out
	case <-time.After(timeout):
		t.Fatalf("%s did not return within %s", desc, timeout)
		return p0cbCallOutcome{}
	}
}

func p0cbRequireNoPanic(t *testing.T, out p0cbCallOutcome, desc string) {
	t.Helper()
	if out.panicVal != nil {
		t.Fatalf("%s: panic escaped: %v", desc, out.panicVal)
	}
}

func p0cbModeConfig(mode string, closeDrain time.Duration) *ClientConfig {
	if closeDrain <= 0 {
		closeDrain = time.Second
	}
	queue := asyncSendQueueConfig(16, 64*1024)
	queue.CloseDrainTimeout = closeDrain
	conf := &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		ProtocolVersion: "v1",
		WriteTimeout:    time.Second,
	}
	switch mode {
	case "legacy_sync":
		conf.WriteEngineMode = WriteEngineLegacy
	case "legacy_async":
		conf.WriteEngineMode = WriteEngineLegacy
		conf.SendQueue = queue
	case "single_writer_sync":
		conf.WriteEngineMode = WriteEngineSingleWriter
		conf.SendQueue = SendQueueConfig{
			Size:                 queue.Size,
			MaxQueuedBytes:       queue.MaxQueuedBytes,
			WriteTimeout:         queue.WriteTimeout,
			CloseDrainTimeout:    queue.CloseDrainTimeout,
			ErrorNotifyQueueSize: 0,
		}
	case "single_writer_async":
		conf.WriteEngineMode = WriteEngineSingleWriter
		conf.SendQueue = queue
	default:
		panic("unknown p0cb mode: " + mode)
	}
	return conf
}

func p0cbStartClient(t *testing.T, conf *ClientConfig) (*ClientConnect, <-chan asyncRecvFrame) {
	t.Helper()
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, conf)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	return c, recv
}

func p0cbNewGateClient(t *testing.T, conf *ClientConfig) (*ClientConnect, *asyncWriteGateConn, <-chan asyncRecvFrame) {
	t.Helper()
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, conf)
	return c, gate, recv
}

func p0cbGateDialer() (*websocket.Dialer, func() *asyncWriteGateConn) {
	var mu sync.Mutex
	var gate *asyncWriteGateConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			g := newAsyncWriteGateConn(raw)
			mu.Lock()
			gate = g
			mu.Unlock()
			return g, nil
		},
	}
	get := func() *asyncWriteGateConn {
		mu.Lock()
		defer mu.Unlock()
		return gate
	}
	return dialer, get
}

func p0cbWaitNotifierDrained(t *testing.T, c *ClientConnect) {
	t.Helper()
	waitFor(t, p0cbWait, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "async error notifier did not drain")
}

func p0cbStopCleanup(t *testing.T, s *WebSocketClientServer) {
	done := make(chan error, 1)
	go func() { done <- s.Stop(context.Background()) }()
	select {
	case <-done:
	case <-time.After(p0cbWait):
		t.Errorf("cleanup WebSocketClientServer.Stop did not return within bound")
	}
}

func p0cbReadEvents(eventsMu *sync.Mutex, events *[]ws.EventError) []ws.EventError {
	eventsMu.Lock()
	defer eventsMu.Unlock()
	out := make([]ws.EventError, len(*events))
	copy(out, *events)
	return out
}

func p0cbHasEvent(events []ws.EventError, want ws.EventError) bool {
	for _, et := range events {
		if et == want {
			return true
		}
	}
	return false
}

// TestP0CallbackReentryOwnedReleasePanicExactlyOnce 验证 owned send 的 onRelease panic
// 被隔离、回调恰好一次，覆盖 legacy/single_writer × sync/async。
func TestP0CallbackReentryOwnedReleasePanicExactlyOnce(t *testing.T) {
	for _, mode := range []string{"legacy_sync", "legacy_async", "single_writer_sync", "single_writer_async"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			c, recv := p0cbStartClient(t, p0cbModeConfig(mode, time.Second))
			outerFrame := p0cbFrame("p0cb-panic-" + mode)
			var calls atomic.Int32
			done := make(chan struct{})
			out := p0cbCallBounded(t, "SendBytesOwned", p0cbWait, func() error {
				return c.SendBytesOwned(append([]byte(nil), outerFrame...), func() {
					calls.Add(1)
					close(done)
					panic("p0cb release panic")
				})
			})
			p0cbRequireNoPanic(t, out, "onRelease panic escaped")
			if out.err != nil {
				t.Fatalf("SendBytesOwned err = %v, want nil", out.err)
			}
			p0cbRequireSignal(t, done, "onRelease callback not called")
			if got := calls.Load(); got != 1 {
				t.Fatalf("onRelease calls = %d, want 1", got)
			}
			frames, err := asyncBusinessFrames(recv, 1, p0cbWait)
			if err != nil || string(frames[0]) != string(outerFrame) {
				t.Fatalf("frames=%q err=%v, want %q", frames, err, outerFrame)
			}
			if err := p0CloseBounded(t, c); err != nil {
				t.Fatalf("Close err = %v", err)
			}
			p0WaitSettled(t, c)
			if got := calls.Load(); got != 1 {
				t.Fatalf("onRelease calls after close settle = %d, want 1", got)
			}
		})
	}
}

func p0cbRunOwnedReleaseReentry(t *testing.T, mode, action string) {
	t.Helper()
	c, recv := p0cbStartClient(t, p0cbModeConfig(mode, time.Second))
	outerFrame := p0cbFrame("p0cb-outer-" + mode + "-" + action)
	innerFrame := p0cbFrame("p0cb-inner-" + mode + "-" + action)
	var releaseCalls atomic.Int32
	var nestedCalls atomic.Int32
	nestedDone := make(chan struct{})
	var nestedOnce sync.Once
	cbDone := make(chan struct{})
	actionResult := make(chan error, 1)

	cb := func() {
		releaseCalls.Add(1)
		defer close(cbDone)
		var err error
		switch action {
		case "send":
			msg := ws.ClientMessage{Message: &innerFrame}
			err = c.Send(msg)
		case "send_bytes":
			in := append([]byte(nil), innerFrame...)
			err = c.SendBytes(&in)
		case "send_bytes_owned":
			err = c.SendBytesOwned(append([]byte(nil), innerFrame...), func() {
				nestedCalls.Add(1)
				nestedOnce.Do(func() { close(nestedDone) })
			})
		case "close":
			err = c.Close()
		case "ping":
			err = c.Ping("p0cb-ping-" + mode + "-" + action)
		default:
			panic("unknown p0cb action: " + action)
		}
		actionResult <- err
		panic("p0cb release reentry panic")
	}

	out := p0cbCallBounded(t, "SendBytesOwned", p0cbWait, func() error {
		return c.SendBytesOwned(append([]byte(nil), outerFrame...), cb)
	})
	p0cbRequireNoPanic(t, out, "onRelease reentry panic escaped")
	if out.err != nil {
		t.Fatalf("outer SendBytesOwned err = %v, want nil", out.err)
	}
	p0cbRequireSignal(t, cbDone, "onRelease callback not called")
	actionErr := <-actionResult
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("onRelease calls = %d, want 1", got)
	}

	switch action {
	case "close":
		if mode == "legacy_sync" {
			if actionErr != nil {
				t.Fatalf("reentrant Close err = %v, want nil", actionErr)
			}
		} else if !errors.Is(actionErr, ws.ErrCloseInProgress) {
			t.Fatalf("reentrant Close err = %v, want ErrCloseInProgress", actionErr)
		}
	default:
		if actionErr != nil {
			t.Fatalf("reentrant %s err = %v, want nil", action, actionErr)
		}
	}

	if action == "send_bytes_owned" {
		p0cbRequireSignal(t, nestedDone, "nested owned callback not called")
		if got := nestedCalls.Load(); got != 1 {
			t.Fatalf("nested onRelease calls = %d, want 1", got)
		}
	}

	wantFrames := [][]byte{outerFrame}
	switch action {
	case "send", "send_bytes", "send_bytes_owned":
		wantFrames = append(wantFrames, innerFrame)
	}
	frames, err := asyncBusinessFrames(recv, len(wantFrames), p0cbWait)
	if err != nil {
		t.Fatalf("wait frames err = %v", err)
	}
	for i, want := range wantFrames {
		if string(frames[i]) != string(want) {
			t.Fatalf("frame %d = %q, want %q", i, frames[i], want)
		}
	}

	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	p0WaitSettled(t, c)
	if got := c.GetStatus(); got != ws.CLOSED {
		t.Fatalf("status = %v, want CLOSED", got)
	}
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("onRelease calls after close settle = %d, want 1", got)
	}
	if action == "send_bytes_owned" {
		if got := nestedCalls.Load(); got != 1 {
			t.Fatalf("nested onRelease calls after settle = %d, want 1", got)
		}
	}
}

// TestP0CallbackReentryOwnedReleaseReenters 验证 onRelease 内重入 Send/SendBytes/
// SendBytesOwned/Close/Ping 在可安全重入的模式下均有界返回、不逃逸 panic 且回调恰好一次。
func TestP0CallbackReentryOwnedReleaseReenters(t *testing.T) {
	cases := []struct {
		mode   string
		action string
	}{
		{"legacy_sync", "send"},
		{"legacy_sync", "send_bytes"},
		{"legacy_sync", "send_bytes_owned"},
		{"legacy_sync", "close"},
		{"legacy_sync", "ping"},
		{"legacy_async", "send"},
		{"legacy_async", "send_bytes"},
		{"legacy_async", "send_bytes_owned"},
		{"legacy_async", "close"},
		{"legacy_async", "ping"},
		{"single_writer_async", "send"},
		{"single_writer_async", "send_bytes"},
		{"single_writer_async", "send_bytes_owned"},
		{"single_writer_async", "close"},
		{"single_writer_sync", "close"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.mode+"/"+tc.action, func(t *testing.T) {
			p0cbRunOwnedReleaseReentry(t, tc.mode, tc.action)
		})
	}
}

// TestP0CallbackReentryOwnedReleaseWriterSelfWaitGuard 验证 single_writer 模式下
// onRelease（运行在唯一 writer worker 上）重入需要该 worker 推进的同步 Send/Ping 时，
// 立即返回 ErrWouldBlock 而非自等待；有界返回且后续 Close 可收敛。
func TestP0CallbackReentryOwnedReleaseWriterSelfWaitGuard(t *testing.T) {
	cases := []struct {
		mode   string
		action string
	}{
		{"single_writer_sync", "send"},
		{"single_writer_sync", "send_bytes"},
		{"single_writer_sync", "send_bytes_owned"},
		{"single_writer_sync", "ping"},
		{"single_writer_async", "ping"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.mode+"/"+tc.action, func(t *testing.T) {
			c, _ := p0cbStartClient(t, p0cbModeConfig(tc.mode, 100*time.Millisecond))
			entered := make(chan struct{})
			actionDone := make(chan struct{})
			actionResult := make(chan error, 1)
			outerDone := make(chan error, 1)
			outerFrame := p0cbFrame("p0cb-bug-outer-" + tc.mode + "-" + tc.action)
			innerFrame := p0cbFrame("p0cb-bug-inner-" + tc.mode + "-" + tc.action)

			go func() {
				defer func() {
					if r := recover(); r != nil {
						outerDone <- errors.New("panic escaped onRelease")
					}
				}()
				outerDone <- c.SendBytesOwned(append([]byte(nil), outerFrame...), func() {
					close(entered)
					var err error
					switch tc.action {
					case "send":
						msg := ws.ClientMessage{Message: &innerFrame}
						err = c.Send(msg)
					case "send_bytes":
						in := append([]byte(nil), innerFrame...)
						err = c.SendBytes(&in)
					case "send_bytes_owned":
						err = c.SendBytesOwned(append([]byte(nil), innerFrame...), nil)
					case "ping":
						err = c.Ping("p0cb-bug-ping")
					}
					actionResult <- err
					close(actionDone)
				})
			}()

			p0cbRequireSignal(t, entered, "onRelease callback not entered")
			timer := time.NewTimer(p0cbDeadlockWait)
			defer timer.Stop()
			select {
			case <-actionDone:
				actionErr := <-actionResult
				if !errors.Is(actionErr, ws.ErrWouldBlock) {
					t.Fatalf("onRelease reentry %s err = %v, want ErrWouldBlock", tc.action, actionErr)
				}
				select {
				case err := <-outerDone:
					if err != nil {
						t.Fatalf("outer SendBytesOwned err = %v", err)
					}
				case <-time.After(p0cbWait):
					t.Fatal("outer SendBytesOwned did not return")
				}
				if err := p0CloseBounded(t, c); err != nil {
					t.Fatalf("Close err = %v", err)
				}
				p0WaitSettled(t, c)
			case <-timer.C:
				t.Errorf("BUG: %s onRelease reentry into %s self-waits on writer worker (no bounded return within %s)",
					tc.mode, tc.action, p0cbDeadlockWait)
			}
		})
	}
}

// TestP0CallbackReentryOnError 覆盖 OnError 回调 panic 隔离、重入 Send/Close/Stop 有界、
// 有界错误通知器可复用，以及回调阻塞期间入队/关闭可继续（回调不在队列/写锁内执行）。
func TestP0CallbackReentryOnError(t *testing.T) {
	t.Run("sync_legacy_panic_send_close", func(t *testing.T) {
		c, recv := p0cbStartClient(t, p0cbModeConfig("legacy_sync", time.Second))
		innerFrame := p0cbFrame("p0cb-sync-onerror-inner")
		var calls atomic.Int32
		var innerErr, closeErr error
		c.OnError = func(ws.EventError, error) {
			if calls.Add(1) != 1 {
				return
			}
			in := append([]byte(nil), innerFrame...)
			innerErr = c.SendBytes(&in)
			closeErr = c.Close()
			panic("p0cb sync onerror panic")
		}
		out := p0cbCallBounded(t, "sync reportErrorAsync", p0cbWait, func() error {
			c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb sync trigger"))
			return nil
		})
		p0cbRequireNoPanic(t, out, "sync OnError panic escaped")
		if got := calls.Load(); got != 1 {
			t.Fatalf("OnError calls = %d, want 1", got)
		}
		if innerErr != nil {
			t.Fatalf("reentrant SendBytes err = %v, want nil", innerErr)
		}
		if closeErr != nil {
			t.Fatalf("reentrant Close err = %v, want nil", closeErr)
		}
		frames, err := asyncBusinessFrames(recv, 1, p0cbWait)
		if err != nil || string(frames[0]) != string(innerFrame) {
			t.Fatalf("frames=%q err=%v, want %q", frames, err, innerFrame)
		}
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("Close err = %v", err)
		}
		p0WaitSettled(t, c)
	})

	for _, mode := range []string{"legacy_async", "single_writer_async"} {
		mode := mode
		t.Run("async_reentry_send_close/"+mode, func(t *testing.T) {
			c, recv := p0cbStartClient(t, p0cbModeConfig(mode, time.Second))
			innerFrame := p0cbFrame("p0cb-onerror-inner-" + mode)
			var calls atomic.Int32
			var innerErr, closeErr error
			cbDone := make(chan struct{})
			c.OnError = func(ws.EventError, error) {
				if calls.Add(1) != 1 {
					return
				}
				func() {
					defer close(cbDone)
					in := append([]byte(nil), innerFrame...)
					innerErr = c.SendBytes(&in)
					closeErr = c.Close()
					panic("p0cb onerror reentry panic")
				}()
			}
			c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb async trigger"))
			p0cbRequireSignal(t, cbDone, "OnError not invoked")
			if innerErr != nil {
				t.Fatalf("reentrant SendBytes err = %v, want nil", innerErr)
			}
			if !errors.Is(closeErr, ws.ErrCloseInProgress) {
				t.Fatalf("reentrant Close err = %v, want ErrCloseInProgress", closeErr)
			}
			frames, err := asyncBusinessFrames(recv, 1, p0cbWait)
			if err != nil || string(frames[0]) != string(innerFrame) {
				t.Fatalf("frames=%q err=%v, want %q", frames, err, innerFrame)
			}
			if err := p0CloseBounded(t, c); err != nil {
				t.Fatalf("Close err = %v", err)
			}
			p0WaitSettled(t, c)
			if got := calls.Load(); got != 1 {
				t.Fatalf("OnError calls after settle = %d, want 1", got)
			}
		})
	}

	t.Run("async_panic_isolated_notifier_usable", func(t *testing.T) {
		c, recv := p0cbStartClient(t, p0cbModeConfig("legacy_async", time.Second))
		var calls atomic.Int32
		done := make(chan struct{}, 4)
		c.OnError = func(ws.EventError, error) {
			calls.Add(1)
			done <- struct{}{}
			panic("p0cb persistent onerror panic")
		}
		c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb first"))
		p0cbRequireSignal(t, done, "first OnError callback")
		c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb second"))
		p0cbRequireSignal(t, done, "second OnError callback")
		if got := calls.Load(); got != 2 {
			t.Fatalf("OnError calls = %d, want 2", got)
		}
		p0cbWaitNotifierDrained(t, c)
		frame := p0cbFrame("p0cb-onerror-after-panic")
		in := append([]byte(nil), frame...)
		if err := c.SendBytes(&in); err != nil {
			t.Fatalf("SendBytes after callback panics err = %v", err)
		}
		frames, err := asyncBusinessFrames(recv, 1, p0cbWait)
		if err != nil || string(frames[0]) != string(frame) {
			t.Fatalf("frames=%q err=%v, want %q", frames, err, frame)
		}
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("Close err = %v", err)
		}
		p0WaitSettled(t, c)
		if got := calls.Load(); got != 2 {
			t.Fatalf("OnError calls after settle = %d, want 2", got)
		}
	})

	t.Run("async_blocked_callback_enqueue_close_proceed", func(t *testing.T) {
		c, gate, recv := p0cbNewGateClient(t, p0cbModeConfig("legacy_async", time.Second))
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		cbGate := newP0cbBlockGate()
		t.Cleanup(cbGate.releaseNow)
		var calls atomic.Int32
		cbDone := make(chan struct{}, 4)
		c.OnError = func(ws.EventError, error) {
			calls.Add(1)
			cbGate.blockOnce()
			cbDone <- struct{}{}
			panic("p0cb blocked onerror panic")
		}
		c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb blocked"))
		cbGate.waitEntered(t, "OnError")

		gate.armed.Store(true)
		frame := p0cbFrame("p0cb-onerror-while-blocked")
		in := append([]byte(nil), frame...)
		out := p0cbCallBounded(t, "SendBytes while OnError blocked", p0cbWait, func() error {
			return c.SendBytes(&in)
		})
		p0cbRequireNoPanic(t, out, "SendBytes while callback blocked")
		if out.err != nil {
			t.Fatalf("SendBytes while OnError blocked err = %v", out.err)
		}
		gate.waitEntered(t)
		gate.allow(1)
		gate.armed.Store(false)
		frames, err := asyncBusinessFrames(recv, 1, p0cbWait)
		if err != nil || string(frames[0]) != string(frame) {
			t.Fatalf("frames=%q err=%v, want %q", frames, err, frame)
		}

		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("Close while OnError blocked err = %v", err)
		}
		p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED while OnError still blocked")

		cbGate.releaseNow()
		p0cbRequireSignal(t, cbDone, "blocked OnError did not finish")
		c.reportErrorAsync(ws.CLOSE_ERROR, errors.New("p0cb after blocked close"))
		p0cbRequireSignal(t, cbDone, "OnError notifier unusable after panic/close")
		if got := calls.Load(); got != 2 {
			t.Fatalf("OnError calls = %d, want 2", got)
		}
		p0cbWaitNotifierDrained(t, c)
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("second Close err = %v", err)
		}
		p0WaitSettled(t, c)
		if got := calls.Load(); got != 2 {
			t.Fatalf("OnError calls after settle = %d, want 2", got)
		}
	})

	for _, mode := range []string{"legacy_async", "single_writer_async"} {
		mode := mode
		t.Run("async_stop_reentry/"+mode, func(t *testing.T) {
			ts, recv := newAsyncRecvServer(t)
			s := &WebSocketClientServer{Logger: newBenchLogging()}
			if err := s.Start(context.Background()); err != nil {
				t.Fatalf("server Start: %v", err)
			}
			t.Cleanup(func() { p0cbStopCleanup(t, s) })
			conf := p0cbModeConfig(mode, time.Second)
			conf.ConnectUrl = ts.wsURL
			conf.Logger = newBenchLogging()
			c, err := s.NewClientConnect(conf, nil, nil)
			if err != nil {
				t.Fatalf("NewClientConnect: %v", err)
			}
			if err := c.Start(); err != nil {
				t.Fatalf("client Start: %v", err)
			}
			asyncWaitInitialHeartbeat(t, recv)

			var calls atomic.Int32
			var stopErr error
			stopDone := make(chan struct{})
			var once sync.Once
			c.OnError = func(ws.EventError, error) {
				if calls.Add(1) != 1 {
					return
				}
				once.Do(func() {
					stopErr = s.Stop(context.Background())
					close(stopDone)
					panic("p0cb onerror stop panic")
				})
			}
			c.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("p0cb stop trigger"))
			p0cbRequireSignal(t, stopDone, "Stop from OnError did not return")
			if stopErr != nil {
				t.Fatalf("Stop from OnError err = %v, want nil", stopErr)
			}
			p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after Stop from OnError")
			p0cbWaitNotifierDrained(t, c)
			p0WaitSettled(t, c)
			if got := calls.Load(); got != 1 {
				t.Fatalf("OnError calls = %d, want 1", got)
			}
			s.RWMutex.RLock()
			n := len(s.Clients)
			s.RWMutex.RUnlock()
			if n != 0 {
				t.Fatalf("server still tracks %d client(s) after Stop", n)
			}
		})
	}
}

func p0cbTriggerAsyncWriteFailure(t *testing.T, c *ClientConnect, gate *asyncWriteGateConn, payload string) {
	t.Helper()
	gate.armed.Store(true)
	frame := p0cbFrame(payload)
	if err := c.SendBytes(&frame); err != nil {
		t.Fatalf("SendBytes failure trigger: %v", err)
	}
	gate.waitEntered(t)
	if err := gate.Close(); err != nil {
		t.Fatalf("gate.Close: %v", err)
	}
}

// TestP0CallbackReentryOnAsyncSendError 覆盖 OnAsyncSendError 回调 panic 隔离、重入
// Send/Close/Stop 有界、有界通知器复用、回调阻塞时关闭不阻塞，以及聚合失败回调恰好一次。
func TestP0CallbackReentryOnAsyncSendError(t *testing.T) {
	for _, mode := range []string{"legacy_async", "single_writer_async"} {
		mode := mode
		t.Run("reentry_send_close_panic_reusable/"+mode, func(t *testing.T) {
			var c *ClientConnect
			var failCalls atomic.Int32
			var innerSendErr, innerCloseErr error
			cbDone := make(chan struct{})
			conf := p0cbModeConfig(mode, time.Second)
			conf.SendQueue.OnAsyncSendError = func(SendFailure) {
				if failCalls.Add(1) != 1 {
					return
				}
				func() {
					defer close(cbDone)
					in := append([]byte(nil), p0cbFrame("p0cb-onasync-inner-"+mode)...)
					innerSendErr = c.SendBytes(&in)
					innerCloseErr = c.Close()
					panic("p0cb onasync reentry panic")
				}()
			}
			var eventsMu sync.Mutex
			var events []ws.EventError
			c, gate, recv := p0cbNewGateClient(t, conf)
			c.OnError = func(et ws.EventError, _ error) {
				eventsMu.Lock()
				events = append(events, et)
				eventsMu.Unlock()
			}
			if err := c.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			asyncWaitInitialHeartbeat(t, recv)
			p0cbTriggerAsyncWriteFailure(t, c, gate, "p0cb-onasync-fail-"+mode)

			p0cbRequireSignal(t, cbDone, "OnAsyncSendError not invoked")
			if innerSendErr == nil || !errors.Is(innerSendErr, ws.ErrClientClosed) {
				t.Fatalf("reentrant SendBytes err = %v, want ErrClientClosed", innerSendErr)
			}
			if !errors.Is(innerCloseErr, ws.ErrCloseInProgress) {
				t.Fatalf("reentrant Close err = %v, want ErrCloseInProgress", innerCloseErr)
			}
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls = %d, want 1", got)
			}
			if !p0cbHasEvent(p0cbReadEvents(&eventsMu, &events), ws.WRITE_MESSAGE_ERROR) {
				t.Fatal("OnError did not observe WRITE_MESSAGE_ERROR before OnAsyncSendError")
			}

			// panic 隔离后通知器仍可复用。
			c.reportErrorAsync(ws.CLOSE_ERROR, errors.New("p0cb onasync after panic"))
			waitFor(t, p0cbWait, func() bool {
				return p0cbHasEvent(p0cbReadEvents(&eventsMu, &events), ws.CLOSE_ERROR)
			}, "notifier did not dispatch event after OnAsyncSendError panic")
			p0cbWaitNotifierDrained(t, c)
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls after notifier reuse = %d, want 1", got)
			}
			closeErr := p0CloseBounded(t, c)
			if closeErr == nil {
				t.Fatal("Close should expose async write failure")
			}
			p0WaitSettled(t, c)
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls after close settle = %d, want 1", got)
			}
		})
	}

	for _, mode := range []string{"legacy_async", "single_writer_async"} {
		mode := mode
		t.Run("blocked_callback_close_proceeds/"+mode, func(t *testing.T) {
			cbGate := newP0cbBlockGate()
			t.Cleanup(cbGate.releaseNow)
			var failCalls atomic.Int32
			cbDone := make(chan struct{}, 4)
			conf := p0cbModeConfig(mode, time.Second)
			conf.SendQueue.OnAsyncSendError = func(SendFailure) {
				failCalls.Add(1)
				cbGate.blockOnce()
				cbDone <- struct{}{}
				panic("p0cb onasync blocked panic")
			}
			var eventsMu sync.Mutex
			var events []ws.EventError
			c, gate, recv := p0cbNewGateClient(t, conf)
			c.OnError = func(et ws.EventError, _ error) {
				eventsMu.Lock()
				events = append(events, et)
				eventsMu.Unlock()
			}
			if err := c.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			asyncWaitInitialHeartbeat(t, recv)
			p0cbTriggerAsyncWriteFailure(t, c, gate, "p0cb-onasync-blocked-"+mode)
			cbGate.waitEntered(t, "OnAsyncSendError")

			// 回调阻塞期间 Close 必须仍然有界返回（回调不在队列/写锁内执行）。
			closeErr := p0CloseBounded(t, c)
			_ = closeErr
			p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED while OnAsyncSendError blocked")

			cbGate.releaseNow()
			p0cbRequireSignal(t, cbDone, "blocked OnAsyncSendError did not finish")
			p0cbWaitNotifierDrained(t, c)
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls = %d, want 1", got)
			}
			c.reportErrorAsync(ws.CLOSE_ERROR, errors.New("p0cb onasync after blocked"))
			waitFor(t, p0cbWait, func() bool {
				return p0cbHasEvent(p0cbReadEvents(&eventsMu, &events), ws.CLOSE_ERROR)
			}, "notifier not reusable after blocked OnAsyncSendError")
			p0cbWaitNotifierDrained(t, c)
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls after reuse = %d, want 1", got)
			}
			if err := p0CloseBounded(t, c); err != nil && !errors.Is(err, ws.ErrClientClosed) {
				// 失败关闭错误允许保留；这里仅要求有界返回。
			}
			p0WaitSettled(t, c)
		})
	}

	for _, mode := range []string{"legacy_async", "single_writer_async"} {
		mode := mode
		t.Run("stop_reentry_server_managed/"+mode, func(t *testing.T) {
			ts, recv := newAsyncRecvServer(t)
			s := &WebSocketClientServer{Logger: newBenchLogging()}
			if err := s.Start(context.Background()); err != nil {
				t.Fatalf("server Start: %v", err)
			}
			t.Cleanup(func() { p0cbStopCleanup(t, s) })
			dialer, getGate := p0cbGateDialer()
			var failCalls atomic.Int32
			stopDone := make(chan struct{})
			var stopErr error
			var stopOnce sync.Once
			conf := p0cbModeConfig(mode, time.Second)
			conf.ConnectUrl = ts.wsURL
			conf.Logger = newBenchLogging()
			conf.Dialer = dialer
			conf.SendQueue.OnAsyncSendError = func(SendFailure) {
				failCalls.Add(1)
				stopOnce.Do(func() {
					stopErr = s.Stop(context.Background())
					close(stopDone)
					panic("p0cb onasync stop panic")
				})
			}
			c, err := s.NewClientConnect(conf, nil, nil)
			if err != nil {
				t.Fatalf("NewClientConnect: %v", err)
			}
			c.OnError = func(ws.EventError, error) {}
			if err := c.Start(); err != nil {
				t.Fatalf("client Start: %v", err)
			}
			asyncWaitInitialHeartbeat(t, recv)
			gate := getGate()
			if gate == nil {
				t.Fatal("gate dialer wrapper not installed")
			}
			p0cbTriggerAsyncWriteFailure(t, c, gate, "p0cb-onasync-stop")
			p0cbRequireSignal(t, stopDone, "Stop from OnAsyncSendError did not return")
			_ = stopErr // 失败会话关闭允许聚合返回写错误，核心断言是有界返回不阻塞。
			if got := failCalls.Load(); got != 1 {
				t.Fatalf("OnAsyncSendError calls = %d, want 1", got)
			}
			p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after Stop from OnAsyncSendError")
			p0WaitSettled(t, c)
			s.RWMutex.RLock()
			n := len(s.Clients)
			s.RWMutex.RUnlock()
			if n != 0 {
				t.Fatalf("server still tracks %d client(s) after OnAsyncSendError Stop", n)
			}
		})
	}
}

// TestP0CallbackReentryFaultpointCoordination 使用注册 faultpoint 钩子协调重入与关闭，
// 不向钩子注入 panic（钩子 panic 行为不属于已定义契约）；验证四个关键点被触发，
// 关闭释放等待者租约时 owned 回调恰好一次且重入 Close/Send 有界，钩子内重入 Close 也安全。
func TestP0CallbackReentryFaultpointCoordination(t *testing.T) {
	var (
		enqueueAfter   atomic.Int32
		budgetRelease  atomic.Int32
		stateTrans     atomic.Int32
		closePoint     atomic.Int32
		budgetAfterRel atomic.Bool
	)
	enqueueCh := make(chan struct{}, 8)
	budgetCh := make(chan struct{}, 8)
	stateCh := make(chan struct{}, 8)
	closeCh := make(chan struct{}, 8)
	var c *ClientConnect
	var waiterCalls atomic.Int32
	var hookReentryErr error
	var hookReentryOnce sync.Once
	var hookReentryCalls atomic.Int32

	unregisters := []func(){
		faultpoint.Register(faultpoint.PointEnqueueAfter, func() {
			enqueueAfter.Add(1)
			select {
			case enqueueCh <- struct{}{}:
			default:
			}
		}),
		faultpoint.Register(faultpoint.PointBudgetReserve, func() {
			select {
			case budgetCh <- struct{}{}:
			default:
			}
		}),
		faultpoint.Register(faultpoint.PointBudgetRelease, func() {
			budgetRelease.Add(1)
			if waiterCalls.Load() == 1 {
				budgetAfterRel.Store(true)
			}
			select {
			case budgetCh <- struct{}{}:
			default:
			}
		}),
		faultpoint.Register(faultpoint.PointStateTransition, func() {
			stateTrans.Add(1)
			select {
			case stateCh <- struct{}{}:
			default:
			}
			if c != nil {
				hookReentryOnce.Do(func() {
					hookReentryCalls.Add(1)
					hookReentryErr = c.Close()
				})
			}
		}),
		faultpoint.Register(faultpoint.PointClose, func() {
			closePoint.Add(1)
			select {
			case closeCh <- struct{}{}:
			default:
			}
		}),
	}
	defer func() {
		for _, unregister := range unregisters {
			unregister()
		}
	}()

	conf := p0cbModeConfig("legacy_async", 100*time.Millisecond)
	conf.SendQueue = SendQueueConfig{
		Enabled:           true,
		Size:              1,
		MaxQueuedBytes:    4096,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: 100 * time.Millisecond,
		FullPolicy:        SendFullPolicyWait,
		WaitTimeout:       p0cbWait,
		MaxWaiters:        4,
		MaxWaiterBytes:    4096,
	}
	var err error
	var gate *asyncWriteGateConn
	var recv <-chan asyncRecvFrame
	c, gate, recv = p0cbNewGateClient(t, conf)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)

	gate.armed.Store(true)
	first := p0cbFrame("p0cb-fp-first")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first SendBytes: %v", err)
	}
	p0cbRequireSignal(t, enqueueCh, "PointEnqueueAfter not triggered by first send")
	gate.waitEntered(t)
	p0cbDrainSignal(budgetCh)

	// waiterCalls 由等待者租约回调更新，用于钩子观察回调先于 PointBudgetRelease 完成。
	var waiterSendErr, waiterCloseErr error
	waiterDone := make(chan struct{})
	waiterOuter := make(chan error, 1)
	go func() {
		waiterOuter <- c.SendBytesOwned(p0cbFrame("p0cb-fp-waiter"), func() {
			waiterCalls.Add(1)
			inner := p0cbFrame("p0cb-fp-reenter")
			waiterSendErr = c.SendBytes(&inner)
			waiterCloseErr = c.Close()
			close(waiterDone)
			panic("p0cb waiter release panic")
		})
	}()
	p0cbRequireSignal(t, budgetCh, "PointBudgetReserve not triggered after waiter attach")

	// 等待者已挂入且尚未释放；Close 应在释放等待者租约时触发回调（锁外）与预算释放点。
	if got := waiterCalls.Load(); got != 0 {
		t.Fatalf("waiter release fired before Close: %d", got)
	}
	_ = p0CloseBounded(t, c)
	p0cbRequireSignal(t, waiterDone, "waiter onRelease callback not called during Close")
	select {
	case err = <-waiterOuter:
	case <-time.After(p0cbWait):
		t.Fatal("SendBytesOwned waiter did not return after Close")
	}
	if !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("waiter SendBytesOwned err = %v, want ErrClientClosed", err)
	}
	if got := waiterCalls.Load(); got != 1 {
		t.Fatalf("waiter onRelease calls = %d, want 1", got)
	}
	if waiterSendErr == nil || !errors.Is(waiterSendErr, ws.ErrClientClosed) {
		t.Fatalf("waiter reentrant SendBytes err = %v, want ErrClientClosed", waiterSendErr)
	}
	// waiter 租约可能在 Close 锁定期间被关闭，也可能在 Close owner 完成后才由
	// 等待方 abort 释放；后者重入 Close 可看到已关闭/等待 closeDone 的有界结果。
	// 这里接受 nil/ErrCloseInProgress/ErrCloseTimeout，但仍验证有界完成、恰好一次
	// 回调与预算释放；writer 回调内的自等待由 writer callback guard 测试单独覆盖。
	if waiterCloseErr != nil && !errors.Is(waiterCloseErr, ws.ErrCloseInProgress) && !errors.Is(waiterCloseErr, ws.ErrCloseTimeout) {
		t.Fatalf("waiter reentrant Close err = %v, want nil/ErrCloseInProgress/ErrCloseTimeout", waiterCloseErr)
	}
	if !budgetAfterRel.Load() {
		t.Fatal("PointBudgetRelease fired before waiter onRelease callback completed")
	}
	if hookReentryCalls.Load() != 1 {
		t.Fatalf("hook reentrant Close calls = %d, want 1", hookReentryCalls.Load())
	}
	if !errors.Is(hookReentryErr, ws.ErrCloseInProgress) {
		t.Fatalf("faultpoint hook reentrant Close err = %v, want ErrCloseInProgress", hookReentryErr)
	}
	p0WaitSettled(t, c)
	if got := waiterCalls.Load(); got != 1 {
		t.Fatalf("waiter onRelease calls after settle = %d, want 1", got)
	}
	if enqueueAfter.Load() == 0 || budgetRelease.Load() == 0 || stateTrans.Load() == 0 || closePoint.Load() == 0 {
		t.Fatalf("faultpoints not all triggered: enqueue_after=%d budget_release=%d state_transition=%d close=%d",
			enqueueAfter.Load(), budgetRelease.Load(), stateTrans.Load(), closePoint.Load())
	}
	select {
	case <-stateCh:
	default:
		t.Fatal("PointStateTransition hook did not signal")
	}
	select {
	case <-closeCh:
	default:
		t.Fatal("PointClose hook did not signal")
	}
}
