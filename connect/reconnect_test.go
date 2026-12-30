package connect

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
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

func reconnectWait(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	waitFor(t, timeout, cond, msg)
}

func reconnectWaitDone(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal(msg)
	}
}

func TestReconnectClientInitialSendAndClose(t *testing.T) {
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{}); err == nil {
		t.Fatal("empty connect url should error")
	}

	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(nil, ReconnectConfig{
		Client: ClientConfig{
			ID:              1,
			Name:            "reconnect",
			ConnectUrl:      ts.wsURL,
			HeartbeatTime:   50 * time.Millisecond,
			ProtocolVersion: "v1",
		},
		AuthData:   []byte("auth"),
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
		Multiplier: 2,
		Jitter:     0,
		MaxRetries: 3,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	serverConn := <-ts.newConn
	defer serverConn.Close()

	if !rc.IsConnected() {
		t.Fatal("client should be connected")
	}
	if rc.Current() == nil {
		t.Fatal("current session is nil")
	}
	rc.Current().OnError(ws.DATA_SCHEMA_ERROR, errors.New("default error wrapper"))
	_ = rc.Current().OnBinaryMessage(100, nil, nil)
	rc.On("evt", func(_ *[]byte) error { return nil })
	rc.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error { return nil })
	rc.SetOnError(func(ws.EventError, error) {})
	rc.SetOnClose(func(int64, string) error { return nil })
	rc.Off("evt")

	if err := rc.SendData(ws.ClientMessageType(100), map[string]string{"hello": "world"}); err != nil {
		t.Fatalf("SendData: %v", err)
	}
	bytesPayload := []byte("bytes")
	if err := rc.SendBytes(&bytesPayload); err != nil {
		t.Fatalf("SendBytes: %v", err)
	}
	textPayload := []byte("text")
	if err := rc.SendText(&textPayload); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if err := rc.Send(ws.ClientMessage{}); err == nil {
		t.Fatal("Send with nil message should error")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-rc.Done():
	default:
		t.Fatal("Done should be closed after Close")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if rc.Current() != nil || rc.IsConnected() {
		t.Fatal("stopped client should have no current session")
	}
	if err := rc.SendData(ws.ClientMessageType(100), map[string]string{}); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("Send after close err=%v", err)
	}
	if err := rc.SendBytes(nil); err != ErrReconnectClientClosed {
		t.Fatalf("SendBytes after close err=%v", err)
	}
	if err := rc.SendText(nil); err != ErrReconnectClientClosed {
		t.Fatalf("SendText after close err=%v", err)
	}
	rc.On("x", func(*[]byte) error { return nil })
	rc.Off("x")
	rc.SetOnBinaryMessage(nil)
	rc.SetOnError(nil)
	rc.SetOnClose(nil)
}

func TestReconnectClientAutoReconnect(t *testing.T) {
	authReceived := make(chan struct{}, 4)
	ts := newTestWSServer(t, func(messageType int, data []byte) {
		if messageType == websocket.BinaryMessage && len(data) >= 4 {
			if ws.ClientMessageType(binary.BigEndian.Uint32(data[:4])) == ws.AUTH {
				select {
				case authReceived <- struct{}{}:
				default:
				}
			}
		}
	})

	reconnected := make(chan int, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	authProviderErrSeen := make(chan error, 1)
	rc, err := NewReconnectClient(ctx, ReconnectConfig{
		Client: ClientConfig{
			ID:              2,
			Name:            "reconnect",
			ConnectUrl:      ts.wsURL,
			HeartbeatTime:   50 * time.Millisecond,
			ProtocolVersion: "v1",
		},
		AuthProvider: func() ([]byte, error) { return []byte("auth"), nil },
		OnReconnectFailed: func(_ int, err error) {
			authProviderErrSeen <- err
		},
		MinBackoff:  5 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
		Multiplier:  2,
		Jitter:      0,
		MaxRetries:  5,
		OnReconnect: func(attempt int) { reconnected <- attempt },
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	first := <-ts.newConn
	binaryCh := make(chan string, 1)
	rc.SetOnError(func(ws.EventError, error) {})
	rc.SetOnClose(func(int64, string) error { return errors.New("user close handler") })
	rc.SetOnBinaryMessage(func(_ uint32, _ *ClientConnect, message *[]byte) error {
		if message != nil {
			binaryCh <- string(*message)
		}
		return nil
	})
	rc.On("retained", func(_ *[]byte) error { return nil })
	select {
	case <-authReceived:
	case <-time.After(2 * time.Second):
		t.Fatal("initial auth not received")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("reconnect attempt = %d, want 1", attempt)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect callback timeout")
	}
	second := <-ts.newConn
	defer second.Close()
	select {
	case <-authReceived:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect auth not received")
	}

	eventCh := make(chan string, 1)
	rc.On("evt", func(data *[]byte) error {
		if data != nil {
			eventCh <- string(*data)
		}
		return nil
	})
	raw, err := json.Marshal(ws.EventMessage{EventName: "evt", Data: []byte("after-reconnect")})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-eventCh:
		if got != "after-reconnect" {
			t.Fatalf("event data = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event after reconnect timeout")
	}

	binaryPayload := []byte("binary-after-reconnect")
	binaryFrame, err := ws.NewSendMessage(ws.ClientMessageType(100), &binaryPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.WriteMessage(websocket.BinaryMessage, *binaryFrame.Message); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-binaryCh:
		if got != "binary-after-reconnect" {
			t.Fatalf("binary data = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("binary callback after reconnect timeout")
	}
}

func TestReconnectClientMaxRetries(t *testing.T) {
	ts := newTestWSServer(t, nil)
	failed := make(chan error, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:            ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 50 * time.Millisecond},
		MinBackoff:        5 * time.Millisecond,
		MaxBackoff:        10 * time.Millisecond,
		Multiplier:        2,
		Jitter:            0,
		MaxRetries:        2,
		OnReconnectFailed: func(_ int, err error) { failed <- err },
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := <-ts.newConn
	ts.srv.Close()
	_ = first.Close()

	rc.SetOnClose(func(int64, string) error { return nil })
	waitDone := make(chan struct{})
	go func() {
		select {
		case <-rc.Done():
			close(waitDone)
		case <-time.After(3 * time.Second):
		}
	}()
	reconnectWaitDone(t, waitDone, "reconnect failures did not stop client")
	select {
	case err := <-failed:
		if err == nil {
			t.Fatal("expected reconnect failure error")
		}
	default:
		// OnReconnectFailed may have already been invoked before Done was observed.
	}
	_ = rc.Close()
}

func TestReconnectClientContextCancel(t *testing.T) {
	ts := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	rc, err := NewReconnectClient(ctx, ReconnectConfig{
		Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 50 * time.Millisecond},
		MinBackoff: 100 * time.Millisecond,
		MaxBackoff: 200 * time.Millisecond,
		Multiplier: 2,
		Jitter:     0,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	disconnected := make(chan struct{}, 1)
	rc.SetOnClose(func(int64, string) error {
		select {
		case disconnected <- struct{}{}:
		default:
		}
		return nil
	})
	first := <-ts.newConn
	_ = first.Close()
	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not observe disconnect before cancel")
	}

	cancel()
	reconnectWaitDone(t, rc.Done(), "Done not closed after context cancel")
	if rc.Current() != nil {
		t.Fatal("current session should be nil after cancel")
	}
	if err := rc.Wait(nil); err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()
}

func TestReconnectClientHelpers(t *testing.T) {
	var nilClient *ReconnectClient
	if nilClient.Done() != nil {
		t.Fatal("nil Done should be nil")
	}
	if nilClient.Current() != nil || nilClient.IsConnected() {
		t.Fatal("nil client state should be disconnected")
	}
	if err := nilClient.Wait(nil); err != nil {
		t.Fatal(err)
	}
	if err := nilClient.Send(ws.ClientMessage{}); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil Send err=%v", err)
	}
	if err := nilClient.SendBytes(nil); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil SendBytes err=%v", err)
	}
	if err := nilClient.SendText(nil); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil SendText err=%v", err)
	}
	if err := nilClient.SendData(ws.ClientMessageType(100), nil); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil SendData err=%v", err)
	}
	nilClient.On("x", func(*[]byte) error { return nil })
	nilClient.Off("x")
	nilClient.SetOnBinaryMessage(nil)
	nilClient.SetOnError(nil)
	nilClient.SetOnClose(nil)

	empty := &ReconnectClient{closed: make(chan struct{}), events: make(map[string]ws.ClientEvent)}
	close(empty.closed)
	if err := empty.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if empty.IsConnected() {
		t.Fatal("empty client should be disconnected")
	}
	empty.On("", func(*[]byte) error { return nil })
	empty.On("x", nil)
	empty.Off("")
	if empty.reconnectDelay(1) < 0 {
		t.Fatal("invalid reconnect delay")
	}
}

func TestReconnectConfigNormalizeAndDelay(t *testing.T) {
	conf := ReconnectConfig{MinBackoff: 0, MaxBackoff: 0, Multiplier: 0, Jitter: -1}
	normalizeReconnectConfig(&conf)
	if conf.MinBackoff != defaultReconnectMinBackoff || conf.MaxBackoff != defaultReconnectMaxBackoff ||
		conf.Multiplier != defaultReconnectMultiplier || conf.Jitter != 0 ||
		conf.StableDuration != defaultReconnectStableDuration {
		t.Fatalf("unexpected defaults: %+v", conf)
	}

	defaultJitter := ReconnectConfig{}
	normalizeReconnectConfig(&defaultJitter)
	if defaultJitter.Jitter != defaultReconnectJitter {
		t.Fatalf("zero jitter should default to %v, got %v", defaultReconnectJitter, defaultJitter.Jitter)
	}
	if defaultJitter.StableDuration != defaultReconnectStableDuration {
		t.Fatalf("stable duration default = %v", defaultJitter.StableDuration)
	}

	clamp := ReconnectConfig{MinBackoff: 20 * time.Millisecond, MaxBackoff: 10 * time.Millisecond, Multiplier: 2, Jitter: 2}
	normalizeReconnectConfig(&clamp)
	if clamp.MaxBackoff != clamp.MinBackoff || clamp.Jitter != 1 {
		t.Fatalf("clamp failed: %+v", clamp)
	}

	rc := &ReconnectClient{conf: ReconnectConfig{MinBackoff: 10 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, Multiplier: 2, Jitter: 0}}
	if d := rc.reconnectDelay(1); d != 10*time.Millisecond {
		t.Fatalf("delay attempt1 = %v", d)
	}
	if d := rc.reconnectDelay(10); d != 100*time.Millisecond {
		t.Fatalf("delay attempt10 = %v", d)
	}

	jitter := &ReconnectClient{conf: ReconnectConfig{MinBackoff: 100 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, Multiplier: 2, Jitter: 1}}
	for i := 0; i < 100; i++ {
		d := jitter.reconnectDelay(1)
		if d < 100*time.Millisecond || d > 100*time.Millisecond {
			// 抖动被限制在 [min,max] 范围内。
			t.Fatalf("jitter delay out of range: %v", d)
		}
	}

	// Min < Max 时抖动区间非退化、结果位于 [Min,Max] 且分布有差异。
	samples := []float64{0, 0.25, 0.5, 0.75, 0.999}
	idx := 0
	spread := &ReconnectClient{
		conf: ReconnectConfig{MinBackoff: 100 * time.Millisecond, MaxBackoff: 200 * time.Millisecond, Multiplier: 2, Jitter: 0.5},
		randFloat: func() float64 {
			v := samples[idx%len(samples)]
			idx++
			return v
		},
	}
	seen := make(map[time.Duration]struct{})
	for i := 0; i < len(samples); i++ {
		d := spread.reconnectDelay(1)
		if d < 100*time.Millisecond || d > 200*time.Millisecond {
			t.Fatalf("jitter delay out of range: %v", d)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("jitter distribution should vary when Min<Max, got %v", seen)
	}
	highBase := spread.reconnectDelay(10)
	if highBase < 100*time.Millisecond || highBase > 200*time.Millisecond {
		t.Fatalf("capped jitter delay out of range: %v", highBase)
	}
	spread.randFloat = func() float64 { return 2 }
	if d := spread.reconnectDelay(1); d != 150*time.Millisecond {
		t.Fatalf("upper clamp delay = %v", d)
	}
	spread.randFloat = func() float64 { return -1 }
	if d := spread.reconnectDelay(1); d != 100*time.Millisecond {
		t.Fatalf("lower clamp delay = %v", d)
	}
	spread.randFloat = func() float64 { return 2 }
	if d := spread.reconnectDelay(10); d != 200*time.Millisecond {
		t.Fatalf("capped upper clamp delay = %v", d)
	}
	// 未注入随机源时使用默认随机源，结果仍在范围内。
	fallback := &ReconnectClient{conf: ReconnectConfig{MinBackoff: 50 * time.Millisecond, MaxBackoff: 80 * time.Millisecond, Multiplier: 2, Jitter: 0.5}}
	for i := 0; i < 20; i++ {
		d := fallback.reconnectDelay(1)
		if d < 50*time.Millisecond || d > 80*time.Millisecond {
			t.Fatalf("fallback jitter out of range: %v", d)
		}
	}
	zeroConf := &ReconnectClient{}
	if d := zeroConf.reconnectDelay(0); d != defaultReconnectMinBackoff {
		t.Fatalf("zero config delay = %v", d)
	}
}

func TestReconnectAuthProviderError(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:       ClientConfig{ConnectUrl: ts.wsURL},
		AuthProvider: func() ([]byte, error) { return nil, errors.New("auth provider failed") },
	})
	if err != nil {
		t.Fatalf("constructor should not dial: %v", err)
	}
	if err := rc.Start(); err == nil {
		t.Fatal("auth provider error should fail initial connection")
	}
}

func TestReconnectHelpersAndStoppedMethods(t *testing.T) {
	empty := &ReconnectClient{closed: make(chan struct{}), events: make(map[string]ws.ClientEvent)}
	close(empty.closed)
	if err := empty.Wait(nil); err != nil {
		t.Fatal(err)
	}
	if err := empty.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	empty2 := &ReconnectClient{closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := empty2.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait canceled err = %v", err)
	}

	notConnected := &ReconnectClient{events: make(map[string]ws.ClientEvent)}
	if err := notConnected.Send(ws.ClientMessage{}); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("Send err = %v", err)
	}
	if err := notConnected.SendBytes(nil); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendBytes err = %v", err)
	}
	if err := notConnected.SendText(nil); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendText err = %v", err)
	}
	if err := notConnected.SendData(ws.ClientMessageType(100), nil); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendData err = %v", err)
	}
	var nilRecv *ReconnectClient
	nilRecv.reportError(ws.CLOSE_ERROR, errors.New("x"))
	nilRecv.reportError(ws.CLOSE_ERROR, nil)
	notConnected.onError = func(ws.EventError, error) {}
	notConnected.reportError(ws.CLOSE_ERROR, errors.New("x"))
	notConnected.reportError(ws.CLOSE_ERROR, nil)

	notConnected.stopped = true
	if notConnected.setCurrent(&ClientConnect{}) {
		t.Fatal("setCurrent on stopped client should return false")
	}
	notConnected.On("x", func(*[]byte) error { return nil })
	notConnected.Off("x")
	notConnected.SetOnBinaryMessage(nil)
	notConnected.SetOnError(nil)
	notConnected.SetOnClose(nil)
}

func TestReconnectAuthSendFailure(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc := &ReconnectClient{
		ctx:    context.Background(),
		conf:   ReconnectConfig{Client: ClientConfig{ConnectUrl: ts.wsURL}, AuthData: []byte("auth")},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	sendErr := errors.New("auth send failed")
	rc.sendAuthData = func(*ClientConnect, *[]byte) error { return sendErr }
	if _, _, err := rc.connectSession(); !errors.Is(err, sendErr) || errors.Is(err, ErrReconnectAuthFailed) {
		t.Fatalf("auth send write failure should be retryable, got %v", err)
	}
	close(rc.closed)
}

func TestReconnectFailNilAndNilClose(t *testing.T) {
	ts := newTestWSServer(t, nil)
	failed := make(chan error, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:            ClientConfig{ConnectUrl: ts.wsURL},
		OnReconnectFailed: func(_ int, err error) { failed <- err },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = <-ts.newConn
	rc.failReconnect(1, nil)
	select {
	case err := <-failed:
		if err == nil {
			t.Fatal("expected non-nil reconnect failure")
		}
	case <-time.After(time.Second):
		t.Fatal("reconnect failure callback timeout")
	}
	reconnectWaitDone(t, rc.Done(), "Done not closed after failReconnect")

	var nilClient *ReconnectClient
	if err := nilClient.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReconnectLoopStopped(t *testing.T) {
	rc := &ReconnectClient{
		ctx:     context.Background(),
		closed:  make(chan struct{}),
		stopped: true,
		events:  make(map[string]ws.ClientEvent),
	}
	closedCh := make(chan error)
	close(closedCh)
	rc.reconnectWg.Add(1)
	done := make(chan struct{})
	go func() {
		rc.reconnectLoop(closedCh)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnectLoop did not return promptly for stopped client")
	}
	if got := rc.reconnectGID.Load(); got != 0 {
		t.Fatalf("reconnectGID = %d after stopped loop, want 0", got)
	}
	wgDone := make(chan struct{})
	go func() {
		rc.reconnectWg.Wait()
		close(wgDone)
	}()
	select {
	case <-wgDone:
	case <-time.After(time.Second):
		t.Fatal("reconnectWg not released by stopped loop")
	}
	rc.mu.Lock()
	cur := rc.current
	rc.mu.Unlock()
	if cur != nil {
		t.Fatalf("stopped reconnectLoop created session %v", cur)
	}
}

func TestReconnectSetCurrentAfterStop(t *testing.T) {
	ts := newTestWSServer(t, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	rc := &ReconnectClient{
		ctx:    context.Background(),
		conf:   ReconnectConfig{Client: ClientConfig{ConnectUrl: ts.wsURL}, AuthData: []byte("auth")},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	rc.sendAuthData = func(*ClientConnect, *[]byte) error {
		close(entered)
		<-release
		return nil
	}

	closedCh := make(chan error)
	close(closedCh)
	done := make(chan struct{})
	rc.reconnectWg.Add(1)
	go func() {
		rc.reconnectLoop(closedCh)
		close(done)
	}()
	<-entered
	rc.mu.Lock()
	rc.stopped = true
	rc.mu.Unlock()
	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect loop did not stop after stopped state")
	}
	close(rc.closed)
}

func newImmediateCloseWSServer(t *testing.T) (string, <-chan struct{}, *atomic.Int32) {
	t.Helper()
	accepted := make(chan struct{}, 16)
	var count atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		count.Add(1)
		select {
		case accepted <- struct{}{}:
		default:
		}
		_ = conn.Close()
	}))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	t.Cleanup(srv.Close)
	return wsURL, accepted, &count
}

func TestReconnectClientDisconnectState(t *testing.T) {
	ts := newTestWSServer(t, nil)
	closedCb := make(chan struct{}, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:     ClientConfig{ConnectUrl: ts.wsURL},
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
		Multiplier: 2,
		Jitter:     -1,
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
	defer rc.Close()
	rc.SetOnClose(func(int64, string) error {
		select {
		case closedCb <- struct{}{}:
		default:
		}
		return nil
	})
	first := <-ts.newConn
	_ = first.Close()
	select {
	case <-closedCb:
	case <-time.After(2 * time.Second):
		t.Fatal("OnClose callback not observed")
	}
	if rc.Current() != nil || rc.IsConnected() {
		t.Fatal("closed session must not be returned as current")
	}
	payload := []byte("x")
	if err := rc.Send(ws.ClientMessage{}); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("Send during reconnect err=%v", err)
	}
	if err := rc.SendData(ws.ClientMessageType(100), map[string]string{"k": "v"}); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendData during reconnect err=%v", err)
	}
	if err := rc.SendBytes(&payload); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendBytes during reconnect err=%v", err)
	}
	if err := rc.SendText(&payload); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendText during reconnect err=%v", err)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := rc.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait should time out while reconnecting, got %v", err)
	}
}

func TestReconnectAuthProviderFailureStopsImmediately(t *testing.T) {
	ts := newTestWSServer(t, nil)
	providerErr := errors.New("token expired")
	var calls atomic.Int32
	type failure struct {
		attempt int
		err     error
	}
	failed := make(chan failure, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: ts.wsURL},
		AuthProvider: func() ([]byte, error) {
			if calls.Add(1) == 1 {
				return []byte("auth"), nil
			}
			return nil, providerErr
		},
		MinBackoff: time.Millisecond,
		MaxBackoff: 2 * time.Millisecond,
		Jitter:     -1,
		// 不限制重试次数，但认证错误必须立即终止而不是无限重放。
		OnReconnect: func(int) { t.Error("unexpected OnReconnect on auth provider failure") },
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
	first := <-ts.newConn
	_ = first.Close()
	select {
	case got := <-failed:
		if got.attempt != 1 {
			t.Fatalf("failed attempt = %d, want 1", got.attempt)
		}
		if !errors.Is(got.err, providerErr) {
			t.Fatalf("failure callback should carry original auth error, got %v", got.err)
		}
		if errors.Is(got.err, ErrReconnectAuthFailed) {
			t.Fatalf("failure callback should carry original error, got wrapper %v", got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnReconnectFailed not called")
	}
	if calls.Load() != 2 {
		t.Fatalf("auth provider called %d times, want 2 (initial + 1 attempt)", calls.Load())
	}
	reconnectWaitDone(t, rc.Done(), "Done not closed after auth failure")
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReconnectShortLivedConnectionConsumesRetries(t *testing.T) {
	wsURL, accepted, acceptCount := newImmediateCloseWSServer(t)
	type failure struct {
		attempt int
		err     error
	}
	failed := make(chan failure, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:         ClientConfig{ConnectUrl: wsURL},
		MinBackoff:     time.Millisecond,
		MaxBackoff:     time.Millisecond,
		Multiplier:     2,
		Jitter:         -1,
		MaxRetries:     2,
		StableDuration: time.Hour,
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
	select {
	case got := <-failed:
		if got.attempt != 2 {
			t.Fatalf("failed attempt = %d, want 2", got.attempt)
		}
		if got.err == nil {
			t.Fatal("expected non-nil failure error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("short-lived reconnect attempts did not exhaust MaxRetries")
	}
	reconnectWaitDone(t, rc.Done(), "Done not closed after retries exhausted")
	if got := acceptCount.Load(); got != 3 {
		t.Fatalf("accept count = %d, want 3 (initial + 2 retries)", got)
	}
	select {
	case <-accepted:
	default:
		t.Fatal("expected initial accept signal")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReconnectCallbacksCanCloseWithoutDeadlock(t *testing.T) {
	t.Run("OnReconnect", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var holder atomic.Pointer[ReconnectClient]
		closed := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			MaxRetries: 1,
			OnReconnect: func(int) {
				closed <- holder.Load().Close()
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		holder.Store(rc)
		first := <-ts.newConn
		_ = first.Close()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Close from OnReconnect: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close inside OnReconnect deadlocked")
		}
		reconnectWaitDone(t, rc.Done(), "Done not closed")
	})

	t.Run("OnReconnectFailed", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var holder atomic.Pointer[ReconnectClient]
		closed := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			MaxRetries: 1,
			OnReconnectFailed: func(int, error) {
				closed <- holder.Load().Close()
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		holder.Store(rc)
		first := <-ts.newConn
		ts.srv.Close()
		_ = first.Close()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Close from OnReconnectFailed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close inside OnReconnectFailed deadlocked")
		}
		reconnectWaitDone(t, rc.Done(), "Done not closed")
	})

	t.Run("OnClose", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		var holder atomic.Pointer[ReconnectClient]
		closed := make(chan error, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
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
		holder.Store(rc)
		rc.SetOnClose(func(int64, string) error {
			closed <- holder.Load().Close()
			return nil
		})
		first := <-ts.newConn
		_ = first.Close()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Close from OnClose: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close inside OnClose deadlocked")
		}
		reconnectWaitDone(t, rc.Done(), "Done not closed")
	})

	t.Run("callback panic isolated", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		reconnected := make(chan struct{}, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: ts.wsURL},
			MinBackoff: time.Millisecond,
			MaxBackoff: time.Millisecond,
			Jitter:     -1,
			OnReconnect: func(int) {
				reconnected <- struct{}{}
				panic("callback panic")
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer rc.Close()
		first := <-ts.newConn
		_ = first.Close()
		select {
		case <-reconnected:
		case <-time.After(2 * time.Second):
			t.Fatal("OnReconnect not called")
		}
		// 回调 panic 被隔离后连接仍保持可用。
		if rc.Current() == nil || !rc.IsConnected() {
			t.Fatal("reconnect client should stay connected after callback panic")
		}
	})
}

func TestReconnectEventsDuringReconnectWindow(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var dialCalls atomic.Int32
	dialStarted := make(chan struct{})
	allowDial := make(chan struct{})
	var dialOnce sync.Once
	reconnected := make(chan struct{}, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			ProtocolVersion: "v1",
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				if dialCalls.Add(1) == 1 {
					return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				}
				dialOnce.Do(func() { close(dialStarted) })
				select {
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				case <-allowDial:
					return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				}
			},
		},
		AuthData:   []byte("auth"),
		MinBackoff: time.Millisecond,
		MaxBackoff: time.Millisecond,
		Jitter:     -1,
		OnReconnect: func(int) {
			select {
			case reconnected <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()
	removedCalls := make(chan struct{}, 1)
	addedCalls := make(chan string, 1)
	rc.On("removed", func(*[]byte) error {
		select {
		case removedCalls <- struct{}{}:
		default:
		}
		return nil
	})
	first := <-ts.newConn
	_ = first.Close()
	select {
	case <-dialStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect dial did not start")
	}
	if rc.Current() != nil || rc.IsConnected() {
		t.Fatal("current must be nil while reconnect dial is in progress")
	}
	rc.Off("removed")
	rc.On("added", func(data *[]byte) error {
		if data != nil {
			addedCalls <- string(*data)
		}
		return nil
	})
	close(allowDial)
	select {
	case <-reconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect callback not observed")
	}
	second := <-ts.newConn
	defer second.Close()

	writeEvent := func(name, value string) {
		t.Helper()
		raw, err := json.Marshal(ws.EventMessage{EventName: name, Data: []byte(value)})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := second.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
			t.Fatal(err)
		}
	}
	writeEvent("removed", "should-not-deliver")
	writeEvent("added", "delivered")
	select {
	case got := <-addedCalls:
		if got != "delivered" {
			t.Fatalf("added event data = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event added during reconnect was not delivered")
	}
	select {
	case <-removedCalls:
		t.Fatal("event removed during reconnect should not be bound to new connection")
	default:
	}
}

func TestReconnectClosedSessionHelpers(t *testing.T) {
	closedSession := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex)}
	rc := &ReconnectClient{events: make(map[string]ws.ClientEvent), current: closedSession}
	if rc.Current() != nil {
		t.Fatal("Current should hide closed session")
	}
	rc.current = closedSession
	payload := []byte("x")
	if err := rc.SendBytes(&payload); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendBytes with closed session err=%v", err)
	}

	manual := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex)}
	manual.proto.Store(connectProtocolForConfig("v1", false))
	rc.current = manual
	if err := rc.SendBytes(&payload); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("SendBytes with nil conn err=%v", err)
	}
	if err := mapReconnectSendError(nil); err != nil {
		t.Fatalf("nil send error = %v", err)
	}
	otherErr := errors.New("other")
	if err := mapReconnectSendError(otherErr); !errors.Is(err, otherErr) {
		t.Fatalf("other error not preserved: %v", err)
	}
	if ev := rc.resolveEvent(""); ev != nil {
		t.Fatal("empty event should resolve nil")
	}
	if ev := rc.resolveEvent("missing"); ev != nil {
		t.Fatal("missing event should resolve nil")
	}
	if ev := rc.resolveEvent("present"); ev != nil {
		t.Fatal("nil event should resolve nil")
	}
	rc.On("present", func(*[]byte) error { return nil })
	if ev := rc.resolveEvent("present"); ev == nil || *ev == nil {
		t.Fatal("registered event should resolve")
	}
	rc.enqueueCallback(nil)
	rc.stopNotifier()
	rc.enqueueCallback(func() {})
	var nilRC *ReconnectClient
	nilRC.stopNotifier()
}

func TestReconnectStableDurationResetsAttempt(t *testing.T) {
	ts := newTestWSServer(t, nil)
	reconnected := make(chan int, 8)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:         ClientConfig{ConnectUrl: ts.wsURL},
		MinBackoff:     time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
		Multiplier:     2,
		Jitter:         -1,
		MaxRetries:     4,
		StableDuration: 5 * time.Millisecond,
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
	first := <-ts.newConn
	_ = first.Close()
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("first reconnect attempt = %d, want 1", attempt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first reconnect timeout")
	}
	second := <-ts.newConn
	// 连接存活超过 StableDuration 后再断开，attempt 应重置为 1。
	select {
	case <-time.After(20 * time.Millisecond):
	case <-rc.Done():
		t.Fatal("client closed unexpectedly")
	}
	_ = second.Close()
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("attempt after stable session = %d, want reset to 1", attempt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second reconnect timeout")
	}
}

func TestReconnectAuthErrorHelpers(t *testing.T) {
	var nilErr *reconnectAuthError
	if nilErr.Error() != ErrReconnectAuthFailed.Error() {
		t.Fatalf("nil auth error = %q", nilErr.Error())
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("nil auth error unwrap should be nil")
	}
	if !nilErr.Is(ErrReconnectAuthFailed) || nilErr.Is(errors.New("other")) {
		t.Fatal("unexpected auth error Is results")
	}
	cause := errors.New("cause")
	withDetail := newReconnectAuthError("provider", cause)
	if !strings.Contains(withDetail.Error(), "provider") || !strings.Contains(withDetail.Error(), "cause") {
		t.Fatalf("auth error text = %q", withDetail.Error())
	}
	if !errors.Is(withDetail, ErrReconnectAuthFailed) || !errors.Is(withDetail, cause) {
		t.Fatalf("auth error wrapping broken: %v", withDetail)
	}
	noDetail := &reconnectAuthError{cause: cause}
	if !strings.Contains(noDetail.Error(), "cause") {
		t.Fatalf("auth error without detail = %q", noDetail.Error())
	}
	empty := &reconnectAuthError{}
	if empty.Error() != ErrReconnectAuthFailed.Error() {
		t.Fatalf("empty auth error = %q", empty.Error())
	}
	if got := redactURL(""); got != "" {
		t.Fatalf("redactURL empty = %q", got)
	}
}

func TestReconnectManualDelayClampsAndNilHelpers(t *testing.T) {
	minGreater := &ReconnectClient{
		conf:      ReconnectConfig{MinBackoff: 100 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, Multiplier: 0, Jitter: 2},
		randFloat: func() float64 { return 0.5 },
	}
	if d := minGreater.reconnectDelay(1); d != 100*time.Millisecond {
		t.Fatalf("min>max delay = %v", d)
	}
	negativeJitter := &ReconnectClient{
		conf: ReconnectConfig{MinBackoff: 100 * time.Millisecond, MaxBackoff: 200 * time.Millisecond, Multiplier: 2, Jitter: -1},
	}
	if d := negativeJitter.reconnectDelay(1); d != 100*time.Millisecond {
		t.Fatalf("negative jitter delay = %v", d)
	}
	var nilRC *ReconnectClient
	nilRC.stop()
}

func TestReconnectStartStoppedBeforeAdopt(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: 50 * time.Millisecond,
		},
		AuthData:   []byte("token"),
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.sendAuthData = func(*ClientConnect, *[]byte) error {
		// 在会话建连完成、adoptSession 之前停止实例，覆盖 doStart 的 ErrReconnectClientClosed 分支。
		rc.stop()
		return nil
	}
	if err := rc.Start(); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("Start error = %v, want ErrReconnectClientClosed", err)
	}
	if rc.Current() != nil {
		t.Fatal("stopped start should not leave current session")
	}
	_ = rc.Close()
}
