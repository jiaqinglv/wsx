package connect

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestRound4ExternalCloseOnCloseAndOnErrorStop(t *testing.T) {
	t.Run("OnClose calls Stop", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var s WebSocketClientServer
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		auth := []byte("auth")
		c, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL}, &auth, nil)
		if err != nil {
			t.Fatal(err)
		}
		innerErr := make(chan error, 1)
		var closeCalls atomic.Int32
		c.OnClose = func(int64, string) error {
			closeCalls.Add(1)
			innerErr <- s.Stop(context.Background())
			return nil
		}
		closeDone := make(chan error, 1)
		go func() { closeDone <- c.Close() }()
		select {
		case err := <-innerErr:
			if !errors.Is(err, ErrStopFromClientCloseCallback) {
				t.Fatalf("reentrant Stop err = %v, want ErrStopFromClientCloseCallback", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop called from external Close OnClose deadlocked")
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("outer Close err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("outer Close did not finish")
		}
		if closeCalls.Load() != 1 {
			t.Fatalf("OnClose calls = %d", closeCalls.Load())
		}
		s.RWMutex.RLock()
		n := len(s.Clients)
		s.RWMutex.RUnlock()
		if n != 0 {
			t.Fatalf("client not removed, len=%d", n)
		}
		if err := s.Stop(context.Background()); err != nil {
			t.Fatalf("subsequent Stop err = %v", err)
		}
	})

	t.Run("OnError calls Stop", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var s WebSocketClientServer
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		c, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		innerErr := make(chan error, 1)
		closeErr := errors.New("user close failed")
		c.OnClose = func(int64, string) error { return closeErr }
		c.OnError = func(et ws.EventError, err error) {
			if et == ws.CLOSE_ERROR {
				innerErr <- s.Stop(context.Background())
			}
		}
		if err := c.Close(); !errors.Is(err, closeErr) {
			t.Fatalf("Close err = %v", err)
		}
		select {
		case err := <-innerErr:
			if !errors.Is(err, ErrStopFromClientCloseCallback) {
				t.Fatalf("reentrant Stop from OnError err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop from OnError deadlocked")
		}
		_ = s.Stop(context.Background())
	})
}

func TestRound4StopCloseTimeoutRetryAndCtxSuccess(t *testing.T) {
	if got := (&WebSocketClientServer{}).closeTimeoutOrDefault(); got != defaultClientCloseTimeout {
		t.Fatalf("default close timeout = %v", got)
	}
	var nilServer *WebSocketClientServer
	if got := nilServer.closeTimeoutOrDefault(); got != defaultClientCloseTimeout {
		t.Fatalf("nil close timeout = %v", got)
	}
	custom := &WebSocketClientServer{CloseTimeout: 7 * time.Millisecond}
	if got := custom.closeTimeoutOrDefault(); got != 7*time.Millisecond {
		t.Fatalf("custom close timeout = %v", got)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	closeErr := errors.New("blocked close failed")
	var closeCalls atomic.Int32
	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		OnClose: func(int64, string) error {
			closeCalls.Add(1)
			close(entered)
			<-release
			return closeErr
		},
	}
	s := &WebSocketClientServer{
		Clients:      []*ClientConnect{c},
		RWMutex:      new(sync.RWMutex),
		CloseTimeout: 20 * time.Millisecond,
	}
	firstErr := make(chan error, 1)
	go func() { firstErr <- s.Stop(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("close callback not entered")
	}
	select {
	case err := <-firstErr:
		if !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("first Stop err = %v, want ErrCloseTimeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first Stop did not time out")
	}
	close(release)
	select {
	case <-c.closeDoneChan():
	case <-time.After(2 * time.Second):
		t.Fatal("client close did not finish after release")
	}
	if err := s.Stop(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("retry Stop err = %v, want close callback error", err)
	}
	if err := s.Stop(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("repeated Stop err = %v, want stored close error", err)
	}
	if closeCalls.Load() != 1 {
		t.Fatalf("OnClose calls = %d, want 1", closeCalls.Load())
	}

	// 无剩余客户端时 ctx 已取消不应覆盖成功状态。
	empty := &WebSocketClientServer{}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := empty.Stop(canceled); err != nil {
		t.Fatalf("empty Stop with canceled ctx err = %v", err)
	}
	empty.mu.Lock()
	stopped := empty.stopped
	empty.mu.Unlock()
	if !stopped {
		t.Fatal("empty Stop should mark stopped")
	}
	if err := empty.Stop(context.Background()); err != nil {
		t.Fatalf("repeat stopped Stop err = %v", err)
	}
}

func TestRound4ReconnectOnCloseExactlyOnce(t *testing.T) {
	ts := newTestWSServer(t, nil)
	newRC := func(t *testing.T) (*ReconnectClient, *websocket.Conn) {
		t.Helper()
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: time.Hour,
			MaxBackoff: time.Hour,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		var serverConn *websocket.Conn
		select {
		case serverConn = <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("connection not accepted")
		}
		return rc, serverConn
	}

	t.Run("remote close then stop", func(t *testing.T) {
		rc, serverConn := newRC(t)
		var calls atomic.Int32
		done := make(chan struct{}, 1)
		rc.SetOnClose(func(int64, string) error {
			calls.Add(1)
			done <- struct{}{}
			return nil
		})
		session := rc.Current()
		if session == nil {
			t.Fatal("current session nil")
		}
		if err := session.Close(); err != nil {
			t.Fatalf("session close: %v", err)
		}
		_ = serverConn.Close()
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("OnClose not invoked")
		}
		if calls.Load() != 1 {
			t.Fatalf("OnClose calls = %d, want 1", calls.Load())
		}
	})

	t.Run("stop then remote close", func(t *testing.T) {
		rc, serverConn := newRC(t)
		var calls atomic.Int32
		rc.SetOnClose(func(int64, string) error {
			calls.Add(1)
			return nil
		})
		session := rc.Current()
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		_ = session.OnClose(session.id, session.name)
		_ = serverConn.Close()
		if calls.Load() != 1 {
			t.Fatalf("OnClose calls = %d, want 1", calls.Load())
		}
	})

	t.Run("concurrent remote close and stop", func(t *testing.T) {
		for i := 0; i < 20; i++ {
			rc, serverConn := newRC(t)
			var calls atomic.Int32
			rc.SetOnClose(func(int64, string) error {
				calls.Add(1)
				return nil
			})
			session := rc.Current()
			remoteDone := make(chan error, 1)
			closeDone := make(chan error, 1)
			go func() { remoteDone <- session.Close() }()
			go func() { closeDone <- rc.Close() }()
			select {
			case <-remoteDone:
			case <-time.After(2 * time.Second):
				t.Fatal("remote close timeout")
			}
			select {
			case <-closeDone:
			case <-time.After(2 * time.Second):
				t.Fatal("rc.Close timeout")
			}
			_ = serverConn.Close()
			if calls.Load() != 1 {
				t.Fatalf("iteration %d OnClose calls = %d, want 1", i, calls.Load())
			}
		}
	})
}

func TestRound4ReconnectStartConcurrentAndRetrySemantics(t *testing.T) {
	t.Run("concurrent start success waits first result", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		entered := make(chan struct{})
		release := make(chan struct{})
		var dialCalls atomic.Int32
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid",
				dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
					dialCalls.Add(1)
					close(entered)
					<-release
					return websocket.DefaultDialer.DialContext(ctx, ts.wsURL, nil)
				},
			},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		firstRes := make(chan error, 1)
		go func() { firstRes <- rc.Start() }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first Start did not dial")
		}
		secondRes := make(chan error, 1)
		go func() { secondRes <- rc.Start() }()
		select {
		case err := <-secondRes:
			t.Fatalf("second Start returned early: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		close(release)
		if err := <-firstRes; err != nil {
			t.Fatalf("first Start err = %v", err)
		}
		if err := <-secondRes; err != nil {
			t.Fatalf("second Start err = %v", err)
		}
		if dialCalls.Load() != 1 {
			t.Fatalf("dial calls = %d, want 1", dialCalls.Load())
		}
		select {
		case <-ts.newConn:
		case <-time.After(2 * time.Second):
			t.Fatal("no server connection")
		}
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("transient failure retryable and concurrent error shared", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		entered := make(chan struct{})
		release := make(chan struct{})
		errDial := errors.New("transient dial failure")
		var dialCalls atomic.Int32
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid",
				dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
					if dialCalls.Add(1) == 1 {
						close(entered)
						<-release
						return nil, nil, errDial
					}
					return websocket.DefaultDialer.DialContext(ctx, ts.wsURL, nil)
				},
			},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		firstRes := make(chan error, 1)
		go func() { firstRes <- rc.Start() }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first Start did not dial")
		}
		secondRes := make(chan error, 1)
		go func() { secondRes <- rc.Start() }()
		select {
		case err := <-secondRes:
			t.Fatalf("second Start returned early: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		close(release)
		err1 := <-firstRes
		err2 := <-secondRes
		if !errors.Is(err1, errDial) || !errors.Is(err2, errDial) {
			t.Fatalf("concurrent Start errors = %v / %v", err1, err2)
		}
		if dialCalls.Load() != 1 {
			t.Fatalf("dial calls = %d, want 1", dialCalls.Load())
		}
		select {
		case <-rc.Done():
			t.Fatal("transient Start failure must not permanently stop")
		default:
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("retry Start err = %v", err)
		}
		if dialCalls.Load() != 2 {
			t.Fatalf("dial calls after retry = %d, want 2", dialCalls.Load())
		}
		select {
		case conn := <-ts.newConn:
			defer conn.Close()
		case <-time.After(2 * time.Second):
			t.Fatal("retry connection not accepted")
		}
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("auth failure permanent and start attempt nil", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:       ClientConfig{ConnectUrl: ts.wsURL},
			AuthProvider: func() ([]byte, error) { return nil, errors.New("bad token") },
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Start(); !errors.Is(err, ErrReconnectAuthFailed) {
			t.Fatalf("Start err = %v, want ErrReconnectAuthFailed", err)
		}
		if err := rc.Start(); !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("Start after auth failure err = %v", err)
		}
		manual := &ReconnectClient{
			ctx:        context.Background(),
			conf:       ReconnectConfig{Client: ClientConfig{ConnectUrl: "ws://example.invalid"}},
			events:     make(map[string]ws.ClientEvent),
			closed:     make(chan struct{}),
			startState: startStarting,
		}
		if err := manual.Start(); !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("Start with nil attempt err = %v", err)
		}
	})

	t.Run("start aborted by explicit close during dial and by ctx", func(t *testing.T) {
		entered := make(chan struct{})
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid",
				dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
					close(entered)
					<-ctx.Done()
					return nil, nil, ctx.Err()
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		res := make(chan error, 1)
		go func() { res <- rc.Start() }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("dial not entered")
		}
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case err := <-res:
			if !errors.Is(err, ErrReconnectClientClosed) {
				t.Fatalf("Start aborted by Close err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not return")
		}

		entered2 := make(chan struct{})
		parent, cancel := context.WithCancel(context.Background())
		rc2, err := NewReconnectClient(parent, ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid",
				dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
					close(entered2)
					<-ctx.Done()
					return nil, nil, ctx.Err()
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		res2 := make(chan error, 1)
		go func() { res2 <- rc2.Start() }()
		select {
		case <-entered2:
		case <-time.After(2 * time.Second):
			t.Fatal("second dial not entered")
		}
		cancel()
		select {
		case err := <-res2:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Start aborted by ctx err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not return after ctx cancel")
		}
	})
}

func TestRound4ReconnectCtxCancelCallbackTOCTOU(t *testing.T) {
	t.Run("fireOnReconnect skipped after ctx cancel", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		reconnected := make(chan int, 1)
		rc, err := NewReconnectClient(parent, ReconnectConfig{
			Client:      ClientConfig{ConnectUrl: "ws://example.invalid"},
			OnReconnect: func(attempt int) { reconnected <- attempt },
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.mu.Lock()
		fireDone := make(chan struct{})
		go func() {
			rc.fireOnReconnect(1)
			close(fireDone)
		}()
		cancel()
		rc.mu.Unlock()
		select {
		case <-fireDone:
		case <-time.After(time.Second):
			t.Fatal("fireOnReconnect did not return")
		}
		select {
		case attempt := <-reconnected:
			t.Fatalf("OnReconnect should not fire after ctx cancel, got %d", attempt)
		default:
		}
	})

	t.Run("failReconnect skipped after ctx cancel", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		failed := make(chan error, 1)
		rc, err := NewReconnectClient(parent, ReconnectConfig{
			Client:            ClientConfig{ConnectUrl: "ws://example.invalid"},
			OnReconnectFailed: func(int, error) { failed <- errors.New("unexpected") },
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.mu.Lock()
		done := make(chan struct{})
		go func() {
			rc.failReconnect(1, errors.New("ignored"))
			close(done)
		}()
		cancel()
		rc.mu.Unlock()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("failReconnect did not return")
		}
		select {
		case <-failed:
			t.Fatal("OnReconnectFailed should not fire after ctx cancel")
		default:
		}
	})

	t.Run("queued OnReconnect skipped when stopped before execution", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:      ClientConfig{ConnectUrl: "ws://example.invalid"},
			OnReconnect: func(int) { calls.Add(1) },
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("notifier did not start")
		}
		rc.fireOnReconnect(1)
		rc.stop()
		close(release)
		if err := rc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if calls.Load() != 0 {
			t.Fatalf("OnReconnect calls = %d, want 0", calls.Load())
		}
	})
}

func TestRound4ReconnectCloseBoundedAndSelfClose(t *testing.T) {
	t.Run("AuthProvider calls Close without self-wait", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var holder atomic.Pointer[ReconnectClient]
		var calls atomic.Int32
		closeRes := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			AuthProvider: func() ([]byte, error) {
				if calls.Add(1) == 2 {
					closeRes <- holder.Load().Close()
					return nil, errors.New("closed during provider")
				}
				return []byte("auth"), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		holder.Store(rc)
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		first := <-ts.newConn
		_ = first.Close()
		select {
		case err := <-closeRes:
			if err != nil {
				t.Fatalf("Close inside AuthProvider err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close inside AuthProvider deadlocked")
		}
		select {
		case <-rc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("Done not closed")
		}
	})

	t.Run("close bounded by notifier timeout", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:       ClientConfig{ConnectUrl: "ws://example.invalid"},
			CloseTimeout: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("notifier callback not entered")
		}
		if err := rc.Close(); !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("Close timeout err = %v, want ErrCloseTimeout", err)
		}
		close(release)
		if err := rc.CloseContext(nil); err != nil {
			t.Fatalf("second CloseContext err = %v", err)
		}
	})

	t.Run("reconnect waitgroup timeout and default wait helpers", func(t *testing.T) {
		if got := (&ReconnectClient{}).closeWaitTimeout(); got != defaultReconnectCloseWait {
			t.Fatalf("default close wait = %v", got)
		}
		rc := &ReconnectClient{closed: make(chan struct{}), conf: ReconnectConfig{CloseTimeout: 20 * time.Millisecond}}
		rc.reconnectWg.Add(1)
		err := rc.CloseContext(context.Background())
		rc.reconnectWg.Done()
		if !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("reconnect wait timeout err = %v", err)
		}
		var nilRC *ReconnectClient
		if nilRC.notifierDone() != nil {
			t.Fatal("nil notifierDone should be nil")
		}
	})
}

func TestRound4NoAuthPriority(t *testing.T) {
	t.Run("server NewClientConnect skips auth frame", func(t *testing.T) {
		authFrames := atomic.Int32{}
		hb := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType != websocket.BinaryMessage || len(data) < 4 {
				return
			}
			switch ws.ClientMessageType(uint32(data[0])<<24 | uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3])) {
			case ws.AUTH:
				authFrames.Add(1)
			case ws.HEARTBEAT:
				select {
				case hb <- struct{}{}:
				default:
				}
			}
		})
		var s WebSocketClientServer
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		authData := []byte("should-not-send")
		c, err := s.NewClientConnect(&ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   10 * time.Millisecond,
			ProtocolVersion: "v1",
		}, &authData, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !c.isAuth() {
			t.Fatal("NoAuth client should be ready")
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-hb:
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat not received")
		}
		if authFrames.Load() != 0 {
			t.Fatalf("NoAuth should skip auth frame, got %d", authFrames.Load())
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("reconnect NoAuth skips provider and auth frame", func(t *testing.T) {
		authFrames := atomic.Int32{}
		hb := make(chan struct{}, 4)
		ts := newTestWSServer(t, func(messageType int, data []byte) {
			if messageType != websocket.BinaryMessage || len(data) < 4 {
				return
			}
			switch ws.ClientMessageType(uint32(data[0])<<24 | uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3])) {
			case ws.AUTH:
				authFrames.Add(1)
			case ws.HEARTBEAT:
				select {
				case hb <- struct{}{}:
				default:
				}
			}
		})
		var providerCalls atomic.Int32
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				NoAuth:          true,
				HeartbeatTime:   10 * time.Millisecond,
				ProtocolVersion: "v1",
			},
			AuthData: []byte("ignored"),
			AuthProvider: func() ([]byte, error) {
				providerCalls.Add(1)
				return nil, errors.New("must not be called")
			},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		select {
		case <-hb:
		case <-time.After(2 * time.Second):
			t.Fatal("NoAuth reconnect heartbeat not received")
		}
		if providerCalls.Load() != 0 {
			t.Fatalf("AuthProvider calls = %d, want 0", providerCalls.Load())
		}
		if authFrames.Load() != 0 {
			t.Fatalf("NoAuth reconnect sent auth frame count=%d", authFrames.Load())
		}
		if err := rc.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRound4PingPongControlFrames(t *testing.T) {
	conns := make(chan *websocket.Conn, 4)
	serverPongs := make(chan string, 16)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conn.SetPongHandler(func(appData string) error {
			serverPongs <- appData
			return nil
		})
		conns <- conn
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	dialClient := func(t *testing.T, configure func(*ClientConnect)) (*ClientConnect, *websocket.Conn) {
		t.Helper()
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		configure(c)
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		var serverConn *websocket.Conn
		select {
		case serverConn = <-conns:
		case <-time.After(2 * time.Second):
			t.Fatal("server connection not established")
		}
		t.Cleanup(func() {
			_ = c.Close()
			_ = serverConn.Close()
		})
		return c, serverConn
	}

	t.Run("callbacks heartbeat and pong reply", func(t *testing.T) {
		pingCh := make(chan string, 4)
		pongCh := make(chan string, 4)
		c, serverConn := dialClient(t, func(c *ClientConnect) {
			c.OnPing = func(message *[]byte) error {
				if message != nil {
					pingCh <- string(*message)
				}
				return nil
			}
			c.OnPong = func(message *[]byte) error {
				if message != nil {
					pongCh <- string(*message)
				}
				return nil
			}
		})
		before := time.Now()
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-1"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-pingCh:
			if got != "ping-1" {
				t.Fatalf("OnPing data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("OnPing not called for control frame")
		}
		select {
		case got := <-serverPongs:
			if got != "ping-1" {
				t.Fatalf("pong data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pong reply not received")
		}
		c.rwMutex.RLock()
		hb := c.heartbeatTime
		c.rwMutex.RUnlock()
		if hb.Before(before) {
			t.Fatalf("heartbeat time not updated: %v < %v", hb, before)
		}

		if err := serverConn.WriteControl(websocket.PongMessage, []byte("pong-1"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-pongCh:
			if got != "pong-1" {
				t.Fatalf("OnPong data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("OnPong not called for control frame")
		}
	})

	t.Run("nil callbacks still reply pong", func(t *testing.T) {
		_, serverConn := dialClient(t, func(c *ClientConnect) {
			c.OnPing = nil
			c.OnPong = nil
		})
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-2"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-serverPongs:
			if got != "ping-2" {
				t.Fatalf("pong-2 data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pong reply for nil callback missing")
		}
		if err := serverConn.WriteControl(websocket.PongMessage, []byte("pong-2"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-3"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-serverPongs:
			if got != "ping-3" {
				t.Fatalf("pong-3 data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pong-3 missing")
		}
	})

	t.Run("callback panic isolated", func(t *testing.T) {
		errCh := make(chan ws.EventError, 16)
		_, serverConn := dialClient(t, func(c *ClientConnect) {
			c.OnError = func(et ws.EventError, _ error) { errCh <- et }
			c.OnPing = func(*[]byte) error { panic("ping panic") }
			c.OnPong = func(*[]byte) error { panic("pong panic") }
		})
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-4"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-serverPongs:
			if got != "ping-4" {
				t.Fatalf("pong-4 data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pong reply missing after ping callback panic")
		}
		if err := serverConn.WriteControl(websocket.PongMessage, []byte("pong-4"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-5"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-serverPongs:
			if got != "ping-5" {
				t.Fatalf("pong-5 data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pong-5 missing")
		}
		gotRecover := 0
		deadline := time.After(2 * time.Second)
		for gotRecover < 2 {
			select {
			case et := <-errCh:
				if et == ws.RECOVER_ERROR {
					gotRecover++
				}
			case <-deadline:
				t.Fatalf("expected RECOVER_ERROR for control callbacks, got %d", gotRecover)
			}
		}
	})

	t.Run("default OnPing replies single pong", func(t *testing.T) {
		_, serverConn := dialClient(t, func(c *ClientConnect) {})
		if err := serverConn.WriteControl(websocket.PingMessage, []byte("ping-default"), time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-serverPongs:
			if got != "ping-default" {
				t.Fatalf("default pong data = %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("default pong reply missing")
		}
	})

	// 直接覆盖关闭连接/nil 分支。
	var nilClient *ClientConnect
	nilClient.installControlHandlers(nil)
	(&ClientConnect{}).installControlHandlers(nil)
	if err := nilClient.writeControlPong([]byte("x")); err != nil {
		t.Fatalf("nil writeControlPong err = %v", err)
	}
	manual := connectCovManualClient()
	manual.conn = &websocket.Conn{}
	manual.status = ws.CLOSED
	if err := manual.writeControlPong([]byte("x")); err != nil {
		t.Fatalf("closed writeControlPong err = %v", err)
	}
}

func TestRound4AuthAndLifecycleHelpers(t *testing.T) {
	t.Run("SendAuthData closed keeps state", func(t *testing.T) {
		manual := connectCovManualClient()
		manual.status = ws.CLOSED
		if err := manual.SendAuthData(nil); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("closed SendAuthData(nil) err = %v", err)
		}
		if manual.authReady {
			t.Fatal("closed SendAuthData(nil) must not mark auth")
		}
		closedCh := make(chan struct{})
		close(closedCh)
		manual2 := connectCovManualClient()
		manual2.closed = closedCh
		if err := manual2.SendAuthData(nil); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("closed-channel SendAuthData(nil) err = %v", err)
		}
		if manual2.authReady {
			t.Fatal("closed-channel SendAuthData must not mark auth")
		}
		var nilClient *ClientConnect
		if err := nilClient.SendAuthData(nil); err == nil {
			t.Fatal("nil client SendAuthData should fail")
		}
		if err := (&ClientConnect{}).SendAuthData(nil); err == nil {
			t.Fatal("zero client SendAuthData should fail")
		}
		if !nilClient.isClosed() || !(&ClientConnect{}).isClosed() {
			t.Fatal("nil/zero client should be closed")
		}
		if manual2.isClosed() != true {
			t.Fatal("closed channel client should be closed")
		}
		if connectCovManualClient().isClosed() {
			t.Fatal("open manual client should not be closed")
		}
		ts := newTestWSServer(t, nil)
		realClient := connectCovDial(t, context.Background(), &ClientConfig{ConnectUrl: ts.wsURL})
		if err := realClient.Close(); err != nil {
			t.Fatal(err)
		}
		if err := realClient.SendAuthData(nil); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("SendAuthData(nil) after Close err = %v", err)
		}
	})

	t.Run("close reason and waitContext zero", func(t *testing.T) {
		var nilClient *ClientConnect
		nilClient.setCloseReason(errors.New("x"))
		(&ClientConnect{}).setCloseReason(errors.New("x"))
		manual := connectCovManualClient()
		manual.setCloseReason(nil)
		if err := nilClient.closeReasonValue(); err != nil {
			t.Fatalf("nil closeReason = %v", err)
		}
		if err := (&ClientConnect{}).closeReasonValue(); err != nil {
			t.Fatalf("zero closeReason = %v", err)
		}
		reasonErr := errors.New("read failed")
		manual.setCloseReason(reasonErr)
		manual.setCloseReason(errors.New("second"))
		if !errors.Is(manual.closeReasonValue(), reasonErr) {
			t.Fatalf("closeReason = %v", manual.closeReasonValue())
		}
		if err := (&ClientConnect{}).waitContext(context.Background()); err != nil {
			t.Fatalf("zero waitContext err = %v", err)
		}
	})

	t.Run("reportError dropped and cross-goroutine", func(t *testing.T) {
		var nilClient *ClientConnect
		if nilClient.DroppedErrorCount() != 0 {
			t.Fatal("nil dropped count should be 0")
		}
		c := connectCovManualClient()
		c.OnError = func(et ws.EventError, err error) {
			if et == ws.CLOSE_ERROR {
				c.reportError(ws.RECOVER_ERROR, errors.New("nested"))
			}
		}
		c.reportError(ws.CLOSE_ERROR, errors.New("outer"))
		if got := c.DroppedErrorCount(); got != 1 {
			t.Fatalf("ClientConnect DroppedErrorCount = %d, want 1", got)
		}

		c2 := connectCovManualClient()
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		var active atomic.Int32
		var maxActive atomic.Int32
		c2.OnError = func(ws.EventError, error) {
			cur := active.Add(1)
			for {
				old := maxActive.Load()
				if cur <= old || maxActive.CompareAndSwap(old, cur) {
					break
				}
			}
			n := calls.Add(1)
			if n == 1 {
				close(entered)
				<-release
			}
			active.Add(-1)
		}
		done := make(chan struct{}, 2)
		go func() { c2.reportError(ws.CLOSE_ERROR, errors.New("a")); done <- struct{}{} }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("OnError not entered")
		}
		go func() { c2.reportError(ws.CLOSE_ERROR, errors.New("b")); done <- struct{}{} }()
		close(release)
		<-done
		<-done
		if calls.Load() != 2 {
			t.Fatalf("cross-goroutine calls = %d, want 2", calls.Load())
		}
		if maxActive.Load() != 1 {
			t.Fatalf("OnError concurrent active max = %d, want 1", maxActive.Load())
		}
		if c2.DroppedErrorCount() != 0 {
			t.Fatalf("non-reentrant dropped = %d", c2.DroppedErrorCount())
		}

		var nilRC *ReconnectClient
		if nilRC.DroppedErrorCount() != 0 || nilRC.DroppedNotifyCount() != 0 {
			t.Fatal("nil reconnect counters should be 0")
		}
		rc := &ReconnectClient{events: make(map[string]ws.ClientEvent), closed: make(chan struct{})}
		rc.conf.Client.ConnectUrl = "ws://user:secret@example.invalid/path?token=leak"
		var gotErr error
		rc.onError = func(_ ws.EventError, err error) {
			gotErr = err
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "leak") {
				t.Errorf("OnError leaked secret: %v", err)
			}
			rc.reportError(ws.RECOVER_ERROR, errors.New("nested"))
		}
		rc.reportError(ws.CLOSE_ERROR, errors.New("dial ws://user:secret@example.invalid/path?token=leak failed"))
		if gotErr == nil {
			t.Fatal("reconnect OnError not called")
		}
		if rc.DroppedErrorCount() != 1 {
			t.Fatalf("reconnect DroppedErrorCount = %d, want 1", rc.DroppedErrorCount())
		}
	})

	t.Run("notify queue dropped and terminal protection", func(t *testing.T) {
		rc := &ReconnectClient{
			notifyWake:    make(chan struct{}, 1),
			notifyStop:    make(chan struct{}),
			notifyStarted: true,
		}
		rc.notifyWake <- struct{}{}
		// 终态独立有界槽位：未预留时队列满后不再追加，并返回明确错误/累加背压。
		for i := 0; i < defaultTerminalNotifyQueueSize; i++ {
			rc.mu.Lock()
			if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
				rc.mu.Unlock()
				t.Fatalf("terminal enqueue %d err=%v", i, err)
			}
			rc.mu.Unlock()
		}
		rc.mu.Lock()
		_, err := rc.enqueueNotifyLocked(func() {}, true, true)
		rc.mu.Unlock()
		if !errors.Is(err, ErrReconnectNotifyFull) {
			t.Fatalf("terminal full err=%v, want ErrReconnectNotifyFull", err)
		}
		if rc.TerminalNotifyBackpressureCount() != 1 {
			t.Fatalf("backpressure=%d, want 1", rc.TerminalNotifyBackpressureCount())
		}
		// 普通通知有独立固定 ring，满时淘汰最旧普通通知，不影响终态槽位。
		for i := 0; i < maxNotifyQueue+2; i++ {
			rc.enqueueCallback(func() {})
		}
		if rc.DroppedNotifyCount() != 2 {
			t.Fatalf("DroppedNotifyCount = %d, want 2", rc.DroppedNotifyCount())
		}
		rc.notifyMu.Lock()
		normalLen := rc.notifyNormalCount
		terminalLen := rc.notifyTerminalCount
		rc.notifyMu.Unlock()
		if normalLen != maxNotifyQueue || terminalLen != defaultTerminalNotifyQueueSize {
			t.Fatalf("queue lens normal=%d terminal=%d", normalLen, terminalLen)
		}
	})
}

func TestRound4WhitelistConfigAndErrors(t *testing.T) {
	ts := newTestWSServer(t, nil)
	_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:         ts.wsURL,
		EventNameWhitelist: []string{"  "},
	}, nil)
	if !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("blank whitelist err = %v", err)
	}
	var wsErr *ws.Error
	if !errors.As(err, &wsErr) || wsErr.Code != ws.ConfigErrorCodeEventNameWhitelist {
		t.Fatalf("blank whitelist error model = %#v", wsErr)
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), nil, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("nil config err = %v", err)
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:     ts.wsURL,
		MaxMessageSize: 3,
	}, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("max message config err = %v", err)
	}

	whitelist := []string{" evt "}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:         ts.wsURL,
		NoAuth:             true,
		EventNameWhitelist: whitelist,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	whitelist[0] = "mutated"
	if len(c.eventNameWhitelist) != 1 || c.eventNameWhitelist[0] != "evt" {
		t.Fatalf("whitelist not trimmed/copied: %#v", c.eventNameWhitelist)
	}
	_ = c.Close()

	reconnectWhitelist := []string{" evt "}
	authData := []byte("auth")
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:         ts.wsURL,
			EventNameWhitelist: reconnectWhitelist,
		},
		AuthData: authData,
	})
	if err != nil {
		t.Fatal(err)
	}
	reconnectWhitelist[0] = "changed"
	authData[0] = 'x'
	if rc.conf.Client.EventNameWhitelist[0] != "evt" || string(rc.conf.AuthData) != "auth" {
		t.Fatalf("reconnect config not deep-copied: %#v %q", rc.conf.Client.EventNameWhitelist, rc.conf.AuthData)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: ts.wsURL, EventNameWhitelist: []string{""}},
	}); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("reconnect blank whitelist err = %v", err)
	}
	for _, conf := range []ReconnectConfig{
		{Client: ClientConfig{ConnectUrl: ts.wsURL}, Multiplier: math.NaN()},
		{Client: ClientConfig{ConnectUrl: ts.wsURL}, Multiplier: math.Inf(1)},
		{Client: ClientConfig{ConnectUrl: ts.wsURL}, Jitter: math.NaN()},
		{Client: ClientConfig{ConnectUrl: ts.wsURL}, Jitter: math.Inf(-1)},
	} {
		if _, err := NewReconnectClient(context.Background(), conf); !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("non-finite backoff config err = %v", err)
		}
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{}); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("empty reconnect url err = %v", err)
	}
	normalizeConf := ReconnectConfig{Client: ClientConfig{EventNameWhitelist: []string{"x"}}, CloseTimeout: time.Second}
	normalizeReconnectConfig(&normalizeConf)
	if normalizeConf.CloseTimeout != time.Second || len(normalizeConf.Client.EventNameWhitelist) != 1 {
		t.Fatalf("normalize close timeout/whitelist mismatch: %+v", normalizeConf)
	}
	defensive := &ReconnectClient{
		conf:      ReconnectConfig{MinBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond, Multiplier: math.NaN(), Jitter: math.NaN()},
		randFloat: func() float64 { return 0.5 },
	}
	if d := defensive.reconnectDelay(2); d <= 0 {
		t.Fatalf("defensive NaN delay = %v", d)
	}
}

func TestRound4DialCancellationTimeoutAndLateCleanup(t *testing.T) {
	if _, _, err := dialWebSocket(nil, &ClientConfig{
		ConnectUrl: "ws://example.invalid",
		dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
			if ctx == nil {
				t.Error("dial ctx should not be nil")
			}
			return nil, nil, errors.New("dial stop")
		},
	}); err == nil {
		t.Fatal("expected dial error")
	}

	dialer := &websocket.Dialer{
		HandshakeTimeout: 20 * time.Millisecond,
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	start := time.Now()
	_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: "ws://example.invalid/socket",
		Dialer:     dialer,
	}, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("handshake timeout err = %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("handshake timeout took too long: %v", elapsed)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	serverClosed := make(chan struct{})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				close(serverClosed)
				return
			}
		}
	}))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conf := &ClientConfig{
		ConnectUrl:     wsURL,
		ConnectTimeout: time.Hour,
		dialContext: func(dialCtx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
			close(entered)
			<-release
			conn, _, err := websocket.DefaultDialer.DialContext(context.Background(), rawURL, nil)
			if err != nil {
				return nil, nil, err
			}
			return conn, &http.Response{StatusCode: 101, Body: io.NopCloser(strings.NewReader("x"))}, nil
		},
	}
	resultCh := make(chan error, 1)
	go func() {
		_, err := NewWebSocketClientWithContext(ctx, conf, nil)
		resultCh <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("dial hook not entered")
	}
	cancel()
	select {
	case err := <-resultCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled dial err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial did not return promptly on ctx cancel")
	}
	close(release)
	select {
	case <-serverClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("late dial connection was not closed")
	}
}

func TestRound4ReconnectCloseReasonAndProxyPanic(t *testing.T) {
	t.Run("proxy panic classification", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, ProtocolVersion: "v1"},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		serverConn := <-ts.newConn
		serverConn.SetPongHandler(func(string) error { return nil })
		errCh := make(chan ws.EventError, 8)
		rc.SetOnError(func(et ws.EventError, _ error) { errCh <- et })
		rc.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error { panic("binary panic") })
		rc.On("evt", func(*[]byte) error { panic("event panic") })
		payload := []byte("x")
		binaryFrame, err := ws.NewSendMessage(ws.ClientMessageType(100), &payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *binaryFrame.Message); err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(ws.EventMessage{EventName: "evt", Data: []byte("d")})
		eventFrame, _ := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
		if err := serverConn.WriteMessage(websocket.BinaryMessage, *eventFrame.Message); err != nil {
			t.Fatal(err)
		}
		if err := serverConn.WriteMessage(websocket.TextMessage, raw); err != nil {
			t.Fatal(err)
		}
		got := 0
		deadline := time.After(2 * time.Second)
		for got < 3 {
			select {
			case et := <-errCh:
				if et == ws.RECOVER_ERROR {
					got++
				}
			case <-deadline:
				t.Fatalf("expected 3 RECOVER_ERROR, got %d", got)
			}
		}
	})

	t.Run("successful connect clears lastErr and uses close reason", func(t *testing.T) {
		var connCount atomic.Int32
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			connCount.Add(1)
			_ = conn.Close()
		}))
		defer srv.Close()
		wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
		errDial := errors.New("stale dial failure")
		dialCalls := atomic.Int32{}
		failed := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid",
				dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
					n := dialCalls.Add(1)
					if n == 1 {
						return websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
					}
					if n == 2 {
						return nil, nil, errDial
					}
					return websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
				},
			},
			MinBackoff:     time.Millisecond,
			MaxBackoff:     time.Millisecond,
			Jitter:         -1,
			MaxRetries:     2,
			StableDuration: time.Hour,
			OnReconnectFailed: func(attempt int, err error) {
				failed <- err
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Start(); err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		select {
		case gotErr := <-failed:
			if gotErr == nil {
				t.Fatal("expected reconnect failure error")
			}
			if strings.Contains(gotErr.Error(), "stale dial failure") {
				t.Fatalf("lastErr should be cleared by successful connect, got %v", gotErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("reconnect did not exhaust")
		}
		if connCount.Load() < 2 {
			t.Fatalf("expected successful connects, count=%d", connCount.Load())
		}
	})
}

func TestRound4ReconnectFailureCallbackSuppressedAfterStop(t *testing.T) {
	t.Run("explicit close suppresses queued failure callback", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:       ClientConfig{ConnectUrl: "ws://example.invalid"},
			CloseTimeout: 20 * time.Millisecond,
			OnReconnectFailed: func(int, error) {
				calls.Add(1)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("notifier callback not entered")
		}
		rc.failReconnect(1, errors.New("exhausted"))
		_ = rc.CloseContext(context.Background())
		close(release)
		if err := rc.CloseContext(context.Background()); err != nil {
			t.Fatalf("final CloseContext err = %v", err)
		}
		if calls.Load() != 0 {
			t.Fatalf("OnReconnectFailed calls = %d, want 0", calls.Load())
		}
	})

	t.Run("parent ctx cancel suppresses queued failure callback", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		rc, err := NewReconnectClient(parent, ReconnectConfig{
			Client: ClientConfig{ConnectUrl: "ws://example.invalid"},
			OnReconnectFailed: func(int, error) {
				calls.Add(1)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("notifier callback not entered")
		}
		rc.failReconnect(1, errors.New("exhausted"))
		cancel()
		close(release)
		if err := rc.CloseContext(context.Background()); err != nil {
			t.Fatalf("CloseContext err = %v", err)
		}
		if calls.Load() != 0 {
			t.Fatalf("OnReconnectFailed calls = %d, want 0", calls.Load())
		}
	})
}

type round4ToggleErrContext struct {
	mu  sync.RWMutex
	err error
}

func (c *round4ToggleErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *round4ToggleErrContext) Done() <-chan struct{}       { return nil }
func (c *round4ToggleErrContext) Value(any) any               { return nil }

func (c *round4ToggleErrContext) Err() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.err
}

func (c *round4ToggleErrContext) setErr(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
}

func TestRound4ClientServerHelperBranches(t *testing.T) {
	if (&WebSocketClientServer{}).hasClientClosingByGIDLocked(0) {
		t.Fatal("gid 0 should return false")
	}
	var nilServer *WebSocketClientServer
	if nilServer.hasClientClosingByGIDLocked(1) {
		t.Fatal("nil server should return false")
	}

	open := connectCovManualClient()
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), Clients: []*ClientConnect{open}}
	s.pendingClients = []*ClientConnect{open}
	s.recordPendingLocked()
	if len(s.pendingClients) != 1 {
		t.Fatalf("pending duplicate append len=%d", len(s.pendingClients))
	}
	s.pendingClients = append(s.pendingClients, nil)
	if err := s.collectPendingLocked(); err != nil {
		t.Fatalf("collect nil pending err = %v", err)
	}
	if len(s.pendingClients) != 1 || s.pendingClients[0] != open {
		t.Fatalf("pending after collect = %#v", s.pendingClients)
	}

	// 构造阶段成功、登记前上下文取消 -> validateNewClientState 失败分支。
	ts := newTestWSServer(t, nil)
	toggle := &round4ToggleErrContext{}
	var srv WebSocketClientServer
	if err := srv.Start(toggle); err != nil {
		t.Fatal(err)
	}
	conf := &ClientConfig{
		ConnectUrl: ts.wsURL,
		dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
			conn, resp, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			if err != nil {
				return nil, nil, err
			}
			toggle.setErr(context.Canceled)
			return conn, resp, nil
		},
	}
	if c, err := srv.NewClientConnect(conf, nil, nil); !errors.Is(err, context.Canceled) || c != nil {
		t.Fatalf("pre-registration ctx cancel got c=%v err=%v", c, err)
	}

	var nilRC *ReconnectClient
	if nilRC.canceledByParent() {
		t.Fatal("nil canceledByParent should be false")
	}
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()
	if !(&ReconnectClient{parentCtx: parent}).canceledByParent() {
		t.Fatal("canceled parent ctx should be detected")
	}
}

func TestRound4ClientConnectStartCloseStopConcurrent(t *testing.T) {
	for i := 0; i < 20; i++ {
		ts := newTestWSServer(t, nil)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		startRes := make(chan error, 1)
		closeRes := make(chan error, 1)
		go func() {
			<-gate
			startRes <- c.Start()
		}()
		go func() {
			<-gate
			closeRes <- c.Close()
		}()
		close(gate)
		startErr := <-startRes
		closeErr := <-closeRes
		if startErr != nil && !errors.Is(startErr, errConnectionClosed) && !errors.Is(startErr, ws.ErrClientClosed) {
			t.Fatalf("iteration %d Start err = %v", i, startErr)
		}
		if closeErr != nil {
			t.Fatalf("iteration %d Close err = %v", i, closeErr)
		}
		waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := c.waitContext(waitCtx); err != nil {
			cancel()
			t.Fatalf("iteration %d waitContext err = %v", i, err)
		}
		cancel()
	}

	for i := 0; i < 10; i++ {
		ts := newTestWSServer(t, nil)
		var s WebSocketClientServer
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		c, err := s.NewClientConnect(&ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		startRes := make(chan error, 1)
		stopRes := make(chan error, 1)
		go func() {
			<-gate
			startRes <- c.Start()
		}()
		go func() {
			<-gate
			stopRes <- s.Stop(context.Background())
		}()
		close(gate)
		startErr := <-startRes
		stopErr := <-stopRes
		if startErr != nil && !errors.Is(startErr, errConnectionClosed) && !errors.Is(startErr, ws.ErrClientClosed) {
			t.Fatalf("iteration %d Start err = %v", i, startErr)
		}
		if stopErr != nil {
			t.Fatalf("iteration %d Stop err = %v", i, stopErr)
		}
		if _, status := c.getConn(); !c.isClosedStatus(status) {
			t.Fatalf("iteration %d client status = %v", i, status)
		}
	}

	listenDone := make(chan struct{})
	starting := &ClientConnect{rwMutex: new(sync.RWMutex), listenState: listenStarting, listenDone: listenDone}
	waitCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := starting.waitContext(waitCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("starting waitContext err = %v", err)
	}
	close(listenDone)
	if err := starting.waitContext(context.Background()); err != nil {
		t.Fatalf("started waitContext err = %v", err)
	}
}

func TestRound4ReconnectCloseBoundedWhileAuthWriteBlocked(t *testing.T) {
	ts := newTestWSServer(t, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	var authCalls atomic.Int32
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:       ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour},
		AuthData:     []byte("auth"),
		MinBackoff:   time.Millisecond,
		MaxBackoff:   time.Millisecond,
		Jitter:       -1,
		CloseTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
		if authCalls.Add(1) == 1 {
			return client.SendAuthData(data)
		}
		close(entered)
		<-release
		return nil
	}
	if err := rc.Start(); err != nil {
		t.Fatal(err)
	}
	first := <-ts.newConn
	_ = first.Close()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect auth write did not block")
	}
	start := time.Now()
	if err := rc.Close(); !errors.Is(err, ws.ErrCloseTimeout) {
		t.Fatalf("bounded Close err = %v, want ErrCloseTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Close took too long: %v", elapsed)
	}
	close(release)
	if err := rc.CloseContext(context.Background()); err != nil {
		t.Fatalf("second CloseContext err = %v", err)
	}
}
