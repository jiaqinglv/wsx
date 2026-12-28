package connect

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

type designPanicStringContext struct{}

func (designPanicStringContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (designPanicStringContext) Done() <-chan struct{}       { panic("done panic") }
func (designPanicStringContext) Err() error                  { return nil }
func (designPanicStringContext) Value(any) any               { return nil }

type designDeadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *designDeadlineConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *designDeadlineConn) lastDeadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.deadlines) == 0 {
		return time.Time{}
	}
	return c.deadlines[len(c.deadlines)-1]
}

type designPanicCloseConn struct{ net.Conn }

func (c *designPanicCloseConn) Close() error {
	_ = c.Conn.Close()
	panic("panic close")
}

func TestDesignDialContextAndDialerInjection(t *testing.T) {
	t.Run("dial context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		start := time.Now()
		_, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
			ConnectUrl: "ws://example.invalid/socket",
			Dialer:     dialer,
		}, nil)
		if err == nil {
			t.Fatal("expected dial context error")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context deadline error, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("dial cancellation took too long: %v", elapsed)
		}
	})

	t.Run("injected dialer success and write timeout", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		dialer := &websocket.Dialer{}
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:      ts.wsURL,
			WriteTimeout:    50 * time.Millisecond,
			Dialer:          dialer,
			ProtocolVersion: "v1",
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		if c.writeTimeout != 50*time.Millisecond {
			t.Fatalf("write timeout not applied: %v", c.writeTimeout)
		}
		if c.writeTimeoutOrDefault() != 50*time.Millisecond {
			t.Fatalf("writeTimeoutOrDefault mismatch: %v", c.writeTimeoutOrDefault())
		}
		if c.controlTimeout() != 50*time.Millisecond {
			t.Fatalf("controlTimeout mismatch: %v", c.controlTimeout())
		}
		payload := []byte("x")
		if err := c.SendBytes(&payload); err != nil {
			t.Fatalf("send failed: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}
	})
}

func TestDesignContextCancelClosesConnection(t *testing.T) {
	ts := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: 20 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	closedCb := make(chan struct{}, 1)
	c.OnClose = func(int64, string) error {
		select {
		case closedCb <- struct{}{}:
		default:
		}
		return nil
	}
	c.Listen()
	cancel()
	waitFor(t, time.Second, func() bool {
		conn, status := c.getConn()
		return conn == nil && status == ws.CLOSED
	}, "context cancel should close connection")
	select {
	case <-closedCb:
	case <-time.After(time.Second):
		t.Fatal("OnClose was not called on context cancel")
	}
	select {
	case <-c.closed:
	default:
		t.Fatal("closed channel should be closed")
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := c.waitContext(waitCtx); err != nil {
		t.Fatalf("listeners did not exit after context cancel: %v", err)
	}
}

func TestDesignWatchContextEdgeCases(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.watchContext(context.Background())
	(&ClientConnect{}).watchContext(nil)
	(&ClientConnect{}).watchContext(context.Background())

	t.Run("error panic recovered", func(t *testing.T) {
		c := connectCovManualClient()
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		c.watchContext(connectCovPanicContext{})
		if !rec.has(ws.RECOVER_ERROR) {
			t.Fatal("expected RECOVER_ERROR from watchContext panic")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("client should be closed, got %v", status)
		}
	})

	t.Run("non error panic converted", func(t *testing.T) {
		c := connectCovManualClient()
		c.watchContext(designPanicStringContext{})
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("client should be closed, got %v", status)
		}
	})
}

func TestDesignWriteTimeoutHelpersAndDeadline(t *testing.T) {
	var nilClient *ClientConnect
	if got := nilClient.writeTimeoutOrDefault(); got != defaultWriteTimeout {
		t.Fatalf("nil writeTimeoutOrDefault = %v", got)
	}
	if got := (&ClientConnect{}).writeTimeoutOrDefault(); got != defaultWriteTimeout {
		t.Fatalf("zero writeTimeoutOrDefault = %v", got)
	}
	if got := nilClient.controlTimeout(); got != time.Second {
		t.Fatalf("nil controlTimeout = %v", got)
	}
	if got := (&ClientConnect{}).controlTimeout(); got != time.Second {
		t.Fatalf("zero controlTimeout = %v", got)
	}

	ts := newTestWSServer(t, nil)
	var recordsMu sync.Mutex
	var records []*designDeadlineConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wrapped := &designDeadlineConn{Conn: conn}
			recordsMu.Lock()
			records = append(records, wrapped)
			recordsMu.Unlock()
			return wrapped, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		WriteTimeout:    200 * time.Millisecond,
		Dialer:          dialer,
		ProtocolVersion: "v1",
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	before := time.Now()
	payload := []byte("payload")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	recordsMu.Lock()
	if len(records) != 1 {
		recordsMu.Unlock()
		t.Fatal("expected one wrapped connection")
	}
	rec := records[0]
	recordsMu.Unlock()
	deadline := rec.lastDeadline()
	if deadline.IsZero() {
		t.Fatal("write deadline was not set")
	}
	if deadline.Before(before) || deadline.After(before.Add(2*time.Second)) {
		t.Fatalf("unexpected write deadline: %v", deadline)
	}
}

func TestDesignCloseIdempotenceHooksAndEvents(t *testing.T) {
	t.Run("hook panic still runs user callback", func(t *testing.T) {
		c := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		hookErr := errors.New("hook panic")
		c.onCloseHook = func() { panic(hookErr) }
		userCalled := false
		c.OnClose = func(int64, string) error {
			userCalled = true
			return nil
		}
		if err := c.Close(); !errors.Is(err, hookErr) {
			t.Fatalf("expected hook panic error, got %v", err)
		}
		if !userCalled {
			t.Fatal("user OnClose should still run after hook panic")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("status should be CLOSED, got %v", status)
		}
		if !rec.has(ws.CLOSE_ERROR) {
			t.Fatal("expected CLOSE_ERROR report")
		}
	})

	t.Run("preclosed channel and nil closed channel", func(t *testing.T) {
		preclosed := make(chan struct{})
		close(preclosed)
		c := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: preclosed}
		if err := c.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("status should be CLOSED, got %v", status)
		}
		select {
		case <-preclosed:
		default:
			t.Fatal("preclosed channel should remain closed")
		}

		noClosed := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex)}
		if err := noClosed.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}
		if noClosed.closed == nil {
			t.Fatal("Close should initialize closed channel")
		}
		select {
		case <-noClosed.closed:
		default:
			t.Fatal("initialized closed channel should be closed")
		}
	})

	t.Run("event table cleared on close", func(t *testing.T) {
		c := connectCovManualClient()
		c.On("evt", func(*[]byte) error { return nil })
		if err := c.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}
		if ev := c.getEvent("evt"); ev != nil {
			t.Fatal("event should be cleared after Close")
		}
		if err := c.Emit("evt", nil); err == nil {
			t.Fatal("Emit after Close should fail")
		}
	})

	t.Run("error callback panic contained", func(t *testing.T) {
		c := connectCovManualClient()
		closeErr := errors.New("close callback error")
		c.OnClose = func(int64, string) error { return closeErr }
		c.OnError = func(ws.EventError, error) { panic("onError panic") }
		if err := c.Close(); !errors.Is(err, closeErr) {
			t.Fatalf("callback error should be returned, got %v", err)
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("status should be CLOSED, got %v", status)
		}
	})

	t.Run("concurrent close waits for first cleanup", func(t *testing.T) {
		c := connectCovManualClient()
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls int32
		c.OnClose = func(int64, string) error {
			atomic.AddInt32(&calls, 1)
			close(entered)
			<-release
			return nil
		}
		first := make(chan error, 1)
		go func() { first <- c.Close() }()
		<-entered
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer waitCancel()
		if err := c.CloseContext(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("concurrent Close should wait for first cleanup, got %v", err)
		}
		close(release)
		if err := <-first; err != nil {
			t.Fatalf("first Close failed: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("second Close failed: %v", err)
		}
		if atomic.LoadInt32(&calls) != 1 {
			t.Fatalf("OnClose called %d times", calls)
		}
	})

	t.Run("closeing with nil done channel", func(t *testing.T) {
		c := &ClientConnect{status: ws.CLOSEING, rwMutex: new(sync.RWMutex)}
		if err := c.Close(); err != nil {
			t.Fatalf("Close on CLOSEING without done channel failed: %v", err)
		}
	})

	t.Run("closeing waits for done channel", func(t *testing.T) {
		done := make(chan struct{})
		c := &ClientConnect{status: ws.CLOSEING, rwMutex: new(sync.RWMutex), closeDone: done}
		waitReturned := make(chan error, 1)
		go func() { waitReturned <- c.Close() }()
		select {
		case <-waitReturned:
			t.Fatal("Close should wait for closeDone when CLOSEING")
		case <-time.After(20 * time.Millisecond):
		}
		close(done)
		select {
		case err := <-waitReturned:
			if err != nil {
				t.Fatalf("Close failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close did not return after closeDone closed")
		}
	})
}

func TestDesignClosePanicFinalizesState(t *testing.T) {
	ts := newTestWSServer(t, nil)
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &designPanicCloseConn{Conn: conn}, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: ts.wsURL,
		Dialer:     dialer,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	userCalled := false
	c.OnClose = func(int64, string) error {
		userCalled = true
		return nil
	}
	if err := c.Close(); err == nil {
		t.Fatal("Close should return non-nil error after recovered panic")
	}
	if _, status := c.getConn(); status != ws.CLOSED {
		t.Fatalf("status should be CLOSED, got %v", status)
	}
	select {
	case <-c.closed:
	default:
		t.Fatal("closed channel should be closed")
	}
	if !userCalled {
		t.Fatal("user OnClose should run after recovered panic")
	}
}

func TestDesignSafeHelpers(t *testing.T) {
	if err := panicToError("boom"); err == nil {
		t.Fatal("panicToError should return error for string")
	}
	if err := safeCloseChan(nil); err != nil {
		t.Fatalf("safeCloseChan(nil) = %v", err)
	}
	ch := make(chan struct{})
	close(ch)
	if err := safeCloseChan(ch); err == nil {
		t.Fatal("safeCloseChan on closed channel should return error")
	}
	var nilClient *ClientConnect
	nilClient.signalClosed(make(chan struct{}))
	(&ClientConnect{}).signalClosed(nil)
}

func TestDesignWaitContext(t *testing.T) {
	var nilClient *ClientConnect
	if err := nilClient.waitContext(context.Background()); err != nil {
		t.Fatalf("nil waitContext = %v", err)
	}
	manual := &ClientConnect{rwMutex: new(sync.RWMutex)}
	if err := manual.waitContext(nil); err != nil {
		t.Fatalf("waitContext without listener = %v", err)
	}

	listenDone := make(chan struct{})
	blocked := &ClientConnect{rwMutex: new(sync.RWMutex), listenState: listenStarted, listenDone: listenDone}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := blocked.waitContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
	close(listenDone)
	if err := blocked.waitContext(context.Background()); err != nil {
		t.Fatalf("waitContext after listener done = %v", err)
	}
}

func TestDesignClientServerStartStopStateMachine(t *testing.T) {
	t.Run("helpers and nil arguments", func(t *testing.T) {
		var nilServer *WebSocketClientServer
		nilServer.bindCloseCallback(&ClientConnect{})
		(&WebSocketClientServer{}).bindCloseCallback(nil)

		if err := closeClientWithContext(context.Background(), nil); err != nil {
			t.Fatalf("closeClientWithContext nil client = %v", err)
		}
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := closeClientWithContext(canceled, &ClientConnect{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context canceled, got %v", err)
		}

		fresh := &WebSocketClientServer{}
		if err := fresh.Stop(nil); err != nil {
			t.Fatalf("Stop(nil) failed: %v", err)
		}

		stoppingNilDone := &WebSocketClientServer{stopping: true}
		if err := stoppingNilDone.Stop(context.Background()); err != nil {
			t.Fatalf("Stop with stopping flag and nil stopDone = %v", err)
		}
	})

	t.Run("start rejected during stop and timeout", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		c := &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				close(entered)
				<-release
				return nil
			},
		}
		s := &WebSocketClientServer{
			Clients: []*ClientConnect{c},
			RWMutex: new(sync.RWMutex),
		}
		stopCtx, stopCancel := context.WithCancel(context.Background())
		stopErrCh := make(chan error, 1)
		go func() { stopErrCh <- s.Stop(stopCtx) }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("Stop did not start closing client")
		}

		if err := s.Start(context.Background()); err == nil {
			t.Fatal("Start during Stop should return error")
		}
		s.mu.Lock()
		stopped := s.stopped
		stopping := s.stopping
		s.mu.Unlock()
		// Stop 尚未完成时不能提前标记 stopped，且必须仍在停止中并拒绝新连接。
		if stopped {
			t.Fatal("Stop must not mark stopped before clients are closed")
		}
		if !stopping {
			t.Fatal("Stop should remain stopping until timeout returns")
		}
		if _, err := s.NewClientConnect(&ClientConfig{}, nil, nil); err == nil {
			t.Fatal("NewClientConnect during Stop should return error")
		}

		secondCtx, secondCancel := context.WithCancel(context.Background())
		secondCancel()
		if err := s.Stop(secondCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("concurrent Stop with canceled ctx = %v", err)
		}

		stopCancel()
		select {
		case err := <-stopErrCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected Stop context error, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Stop did not return context error")
		}
		// 超时后未关闭的客户端仍应保留跟踪，后续 Stop 可继续完成剩余关闭。
		s.RWMutex.RLock()
		tracked := len(s.Clients)
		s.RWMutex.RUnlock()
		if tracked != 1 {
			t.Fatalf("Stop timeout should keep unfinished client tracked, got %d", tracked)
		}
		retryDone := make(chan error, 1)
		go func() { retryDone <- s.Stop(context.Background()) }()
		close(release)
		select {
		case err := <-retryDone:
			if err != nil {
				t.Fatalf("Stop after timeout should retry remaining clients: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("retry Stop did not finish after client released")
		}
		waitFor(t, time.Second, func() bool {
			select {
			case <-c.closeDone:
				return true
			default:
				return false
			}
		}, "client close goroutine did not finish")
	})

	t.Run("concurrent stop waits for in-progress stop", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		c := &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				close(entered)
				<-release
				return nil
			},
		}
		s := &WebSocketClientServer{
			Clients: []*ClientConnect{c},
			RWMutex: new(sync.RWMutex),
		}
		first := make(chan error, 1)
		go func() { first <- s.Stop(context.Background()) }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("first Stop did not enter client close")
		}
		second := make(chan error, 1)
		go func() { second <- s.Stop(context.Background()) }()
		select {
		case err := <-second:
			t.Fatalf("second Stop returned before first finished: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		close(release)
		select {
		case err := <-first:
			if err != nil {
				t.Fatalf("first Stop failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("first Stop did not finish")
		}
		select {
		case err := <-second:
			if err != nil {
				t.Fatalf("second Stop failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("second Stop did not finish")
		}
	})

	t.Run("stop times out waiting listener exit", func(t *testing.T) {
		listenDone := make(chan struct{})
		c := &ClientConnect{
			status:      ws.CONNECTED,
			rwMutex:     new(sync.RWMutex),
			sendMutex:   new(sync.Mutex),
			closed:      make(chan struct{}),
			listenState: listenStarted,
			listenDone:  listenDone,
		}
		s := &WebSocketClientServer{
			Clients: []*ClientConnect{c},
			RWMutex: new(sync.RWMutex),
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := s.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline exceeded, got %v", err)
		}
		close(listenDone)
	})
}

func TestDesignServerCloseHookNotOverwritten(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var server WebSocketClientServer
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	auth := []byte("auth")

	c, err := server.NewClientConnect(&ClientConfig{ID: 1, ConnectUrl: ts.wsURL}, &auth, nil)
	if err != nil {
		t.Fatalf("NewClientConnect failed: %v", err)
	}
	userCloseCalled := false
	c.OnClose = func(int64, string) error {
		userCloseCalled = true
		return nil
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if !userCloseCalled {
		t.Fatal("user OnClose should be called")
	}
	waitFor(t, time.Second, func() bool {
		server.RWMutex.RLock()
		defer server.RWMutex.RUnlock()
		return len(server.Clients) == 0
	}, "client should be removed via internal hook even when OnClose is reassigned")

	c2, err := server.NewClientConnect(&ClientConfig{ID: 2, ConnectUrl: ts.wsURL}, &auth, nil)
	if err != nil {
		t.Fatalf("second NewClientConnect failed: %v", err)
	}
	c2.OnClose = func(int64, string) error { panic("user close panic") }
	if err := c2.Close(); err == nil {
		t.Fatal("Close should return error on OnClose panic")
	}
	waitFor(t, time.Second, func() bool {
		server.RWMutex.RLock()
		defer server.RWMutex.RUnlock()
		return len(server.Clients) == 0
	}, "client should be removed even when user OnClose panics")
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}

func TestDesignServerCloseHelpersAndLogger(t *testing.T) {
	if err := closeClientWithContextLogger(context.Background(), &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex)}, nil); err != nil {
		t.Fatalf("closed client close = %v", err)
	}
	done := make(chan struct{})
	close(done)
	if err := closeClientWithContextLogger(context.Background(), &ClientConnect{
		status:    ws.CLOSEING,
		rwMutex:   new(sync.RWMutex),
		closeDone: done,
	}, nil); err != nil {
		t.Fatalf("already closing client close = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := &WebSocketClientServer{}
	if waitErr, _ := s.closeTrackedClients(ctx); !errors.Is(waitErr, context.Canceled) {
		t.Fatalf("closeTrackedClients canceled = %v", waitErr)
	}

	ts := newTestWSServer(t, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := &WebSocketClientServer{Logger: logger}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	auth := []byte("auth")
	c, err := server.NewClientConnect(&ClientConfig{ID: 9001, ConnectUrl: ts.wsURL}, &auth, nil)
	if err != nil {
		t.Fatalf("NewClientConnect failed: %v", err)
	}
	if c.Logger != logger {
		t.Fatal("server logger should propagate to client")
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}
