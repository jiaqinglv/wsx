//go:build ws_faultinject

package connect

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

var p0ErrCustomShortWrite = errors.New("p0 injected custom short write")

type p0WriteCounters struct {
	calls int64
	bytes int64
}

// p0ShortWriteConn 是可编程故障注入 net.Conn：
//   - 在指定的 1-based Write 调用（或下一次调用）返回短写 n<len(p) 且 err!=nil；
//   - 可选择先阻塞直到测试释放，再返回短写失败；
//   - 使用原子计数器记录真实 Write 调用次数与报告写出的字节数。
type p0ShortWriteConn struct {
	net.Conn

	writeCalls atomic.Int64
	writeBytes atomic.Int64

	mu       sync.Mutex
	armed    bool
	failCall int64
	shortBy  int
	failErr  error
	block    bool

	blockEntered chan struct{}
	blockRelease chan struct{}
	releaseOnce  sync.Once
	closed       chan struct{}
	closeOnce    sync.Once
}

func newP0ShortWriteConn(conn net.Conn) *p0ShortWriteConn {
	return &p0ShortWriteConn{
		Conn:         conn,
		blockEntered: make(chan struct{}, 4),
		blockRelease: make(chan struct{}),
		closed:       make(chan struct{}),
	}
}

func (c *p0ShortWriteConn) Write(p []byte) (int, error) {
	call := c.writeCalls.Add(1)
	c.mu.Lock()
	fail := c.armed && call == c.failCall
	shortBy := c.shortBy
	failErr := c.failErr
	block := c.block
	c.mu.Unlock()
	if !fail {
		n, err := c.Conn.Write(p)
		c.writeBytes.Add(int64(n))
		return n, err
	}
	if failErr == nil {
		failErr = io.ErrShortWrite
	}
	if block {
		select {
		case c.blockEntered <- struct{}{}:
		default:
		}
		select {
		case <-c.blockRelease:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	if len(p) == 0 {
		return 0, failErr
	}
	n := shortBy
	if n < 0 {
		n = 0
	}
	if n >= len(p) {
		n = len(p) - 1
	}
	if n > 0 {
		// 真实模拟短写：先让底层接收 n 字节，再向调用方报告短写错误。
		written, err := c.Conn.Write(p[:n])
		c.writeBytes.Add(int64(written))
		if err != nil {
			return written, err
		}
		if written < n {
			return written, failErr
		}
	}
	return n, failErr
}

func (c *p0ShortWriteConn) stats() p0WriteCounters {
	return p0WriteCounters{calls: c.writeCalls.Load(), bytes: c.writeBytes.Load()}
}

// armShortWriteAtCall 在指定的 1-based Write 调用注入短写。
func (c *p0ShortWriteConn) armShortWriteAtCall(call int64, shortBy int, err error) int64 {
	c.mu.Lock()
	c.armed = true
	c.failCall = call
	c.shortBy = shortBy
	c.failErr = err
	c.block = false
	c.mu.Unlock()
	return call
}

// armNextShortWrite 在下一次 Write 调用注入短写，返回目标调用序号（1-based）。
func (c *p0ShortWriteConn) armNextShortWrite(shortBy int, err error) int64 {
	return c.armShortWriteAtCall(c.writeCalls.Load()+1, shortBy, err)
}

// armNextBlockThenFail 在下一次 Write 调用先阻塞并通知 entered，释放后返回短写失败。
func (c *p0ShortWriteConn) armNextBlockThenFail(shortBy int, err error) (<-chan struct{}, func()) {
	call := c.writeCalls.Load() + 1
	c.mu.Lock()
	c.armed = true
	c.failCall = call
	c.shortBy = shortBy
	c.failErr = err
	c.block = true
	c.mu.Unlock()
	return c.blockEntered, func() {
		c.releaseOnce.Do(func() { close(c.blockRelease) })
	}
}

func (c *p0ShortWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func p0DialWrapperClient(t *testing.T, rawURL string, conf *ClientConfig, useTLS bool) (*ClientConnect, *p0ShortWriteConn) {
	t.Helper()
	var wrapper *p0ShortWriteConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			w := newP0ShortWriteConn(raw)
			wrapper = w
			return w, nil
		},
	}
	if useTLS {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 本地 httptest TLS 证书
	}
	confCopy := *conf
	confCopy.ConnectUrl = rawURL
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = newBenchLogging()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0 dial (%s tls=%v): %v", rawURL, useTLS, err)
	}
	if wrapper == nil {
		t.Fatal("p0 wrapper not installed by dialer")
	}
	t.Cleanup(func() { _ = wrapper.Close() })
	return c, wrapper
}

func p0WaitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func p0WaitStatus(t *testing.T, c *ClientConnect, want ws.ClientStatus, msg string) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool { return c.GetStatus() == want }, msg)
}

func p0CloseBounded(t *testing.T, c *ClientConnect) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return within bound")
		return nil
	}
}

func p0WaitSettled(t *testing.T, c *ClientConnect) {
	t.Helper()
	if done := c.closeDoneChan(); done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("closeDone not closed within bound")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.waitContext(ctx); err != nil {
		t.Fatalf("listen goroutines did not exit within bound: %v", err)
	}
	if c.sendQueue != nil {
		c.sendQueue.mu.Lock()
		workerDone := c.sendQueue.workerDone
		c.sendQueue.mu.Unlock()
		if workerDone != nil {
			select {
			case <-workerDone:
			case <-time.After(2 * time.Second):
				t.Fatal("async writer worker did not exit within bound")
			}
		}
	}
	waitFor(t, 2*time.Second, func() bool {
		return c.asyncWorkersDoneChan() == nil
	}, "async lifecycle workers did not exit within bound")
}

func TestP0ShortWriteDataPaths(t *testing.T) {
	cases := []struct {
		name    string
		mode    string
		shortBy int
		err     error
	}{
		{"legacy_io_short_write", WriteEngineLegacy, 0, io.ErrShortWrite},
		{"legacy_custom_partial", WriteEngineLegacy, 1, p0ErrCustomShortWrite},
		{"single_writer_io_short_write", WriteEngineSingleWriter, 0, io.ErrShortWrite},
		{"single_writer_custom_partial", WriteEngineSingleWriter, 1, p0ErrCustomShortWrite},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var stateHits, closeHits, releaseHits, wakeHits atomic.Int64
			if tc.mode == WriteEngineSingleWriter {
				t.Cleanup(faultpoint.Register(faultpoint.PointStateTransition, func() { stateHits.Add(1) }))
				t.Cleanup(faultpoint.Register(faultpoint.PointClose, func() { closeHits.Add(1) }))
				t.Cleanup(faultpoint.Register(faultpoint.PointBudgetRelease, func() { releaseHits.Add(1) }))
				t.Cleanup(faultpoint.Register(faultpoint.PointWorkerWake, func() { wakeHits.Add(1) }))
			}

			ts, recv := newAsyncRecvServer(t)
			c, wrapper := p0DialWrapperClient(t, ts.wsURL, &ClientConfig{
				HeartbeatTime:   time.Hour,
				NoAuth:          true,
				WriteEngineMode: tc.mode,
				WriteTimeout:    500 * time.Millisecond,
			}, false)
			if err := c.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			asyncWaitInitialHeartbeat(t, recv)

			base := wrapper.stats()
			stateBefore, closeBefore := stateHits.Load(), closeHits.Load()
			releaseBefore, wakeBefore := releaseHits.Load(), wakeHits.Load()

			wrapper.armNextShortWrite(tc.shortBy, tc.err)
			frame := connectCovRawFrame(connectBinaryType, []byte("p0-data-short-write"))
			var releaseCalls atomic.Int32
			var releaseOnce sync.Once
			released := make(chan struct{})
			err := c.SendBytesOwned(append([]byte(nil), frame...), func() {
				releaseCalls.Add(1)
				releaseOnce.Do(func() { close(released) })
			})
			if err == nil {
				t.Fatal("SendBytesOwned succeeded after injected short write")
			}
			if !errors.Is(err, tc.err) {
				t.Fatalf("SendBytesOwned err = %v, want errors.Is(%v)", err, tc.err)
			}
			p0WaitSignal(t, released, "owned release callback not called after short write")
			if got := releaseCalls.Load(); got != 1 {
				t.Fatalf("owned release calls = %d, want 1", got)
			}
			after := wrapper.stats()
			if after.calls != base.calls+1 {
				t.Fatalf("write calls after short write = %d, want %d", after.calls, base.calls+1)
			}
			wantBytes := base.bytes + int64(tc.shortBy)
			if after.bytes != wantBytes {
				t.Fatalf("write bytes after short write = %d, want %d", after.bytes, wantBytes)
			}

			if tc.mode == WriteEngineSingleWriter {
				p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after short write")
				subBase := wrapper.stats()
				if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("subsequent SendBytes err = %v, want ErrClientClosed", err)
				}
				if got := wrapper.stats(); got != subBase {
					t.Fatalf("subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
				}
				closeErr := p0CloseBounded(t, c)
				if closeErr == nil || !errors.Is(closeErr, tc.err) {
					t.Fatalf("Close err = %v, want injected short write error", closeErr)
				}
				p0WaitSettled(t, c)
				if stateHits.Load() <= stateBefore {
					t.Fatal("faultpoint state_transition not triggered on single_writer write failure")
				}
				if closeHits.Load() <= closeBefore {
					t.Fatal("faultpoint close not triggered on single_writer write failure")
				}
				if releaseHits.Load() <= releaseBefore {
					t.Fatal("faultpoint budget_release not triggered on single_writer write failure")
				}
				if wakeHits.Load() <= wakeBefore {
					t.Fatal("faultpoint worker_wake not triggered on single_writer write failure")
				}
			} else {
				// legacy 同步写失败按设计仅返回错误、不主动关闭连接。
				if got := c.GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy status = %v, want CONNECTED after sync write failure", got)
				}
				subBase := wrapper.stats()
				if err := c.SendBytes(&frame); err == nil || !errors.Is(err, tc.err) {
					t.Fatalf("legacy subsequent SendBytes err = %v, want sticky injected error", err)
				}
				if got := wrapper.stats(); got != subBase {
					t.Fatalf("legacy subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
				}
				if err := p0CloseBounded(t, c); err != nil {
					t.Fatalf("legacy Close err = %v", err)
				}
				p0WaitSettled(t, c)
				p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
				if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
				}
			}
			if got := releaseCalls.Load(); got != 1 {
				t.Fatalf("owned release calls after settle = %d, want 1", got)
			}
		})
	}
}

func TestP0ShortWriteSingleWriterBlockedThenFail(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, wrapper := p0DialWrapperClient(t, ts.wsURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    2 * time.Second,
	}, false)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)

	base := wrapper.stats()
	entered, release := wrapper.armNextBlockThenFail(1, p0ErrCustomShortWrite)
	t.Cleanup(release)

	frame := connectCovRawFrame(connectBinaryType, []byte("p0-blocked-short-write"))
	var releaseCalls atomic.Int32
	var releaseOnce sync.Once
	released := make(chan struct{})
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- c.SendBytesOwned(append([]byte(nil), frame...), func() {
			releaseCalls.Add(1)
			releaseOnce.Do(func() { close(released) })
		})
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("injected write did not enter block")
	}
	select {
	case err := <-sendDone:
		t.Fatalf("SendBytesOwned returned while write was blocked: %v", err)
	default:
	}
	if got := wrapper.stats(); got.calls != base.calls+1 || got.bytes != base.bytes {
		t.Fatalf("blocked write stats = %+v, want calls=%d bytes=%d", got, base.calls+1, base.bytes)
	}
	release()

	select {
	case err := <-sendDone:
		if err == nil || !errors.Is(err, p0ErrCustomShortWrite) {
			t.Fatalf("blocked SendBytesOwned err = %v, want injected short write error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendBytesOwned did not return after blocked write failure")
	}
	p0WaitSignal(t, released, "owned release callback not called after blocked failure")
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls = %d, want 1", got)
	}
	p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after blocked write failure")
	closeErr := p0CloseBounded(t, c)
	if closeErr == nil || !errors.Is(closeErr, p0ErrCustomShortWrite) {
		t.Fatalf("Close err = %v, want injected short write error", closeErr)
	}
	p0WaitSettled(t, c)
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls after settle = %d, want 1", got)
	}
}

func TestP0ShortWriteChosenCallAndMidFrameOffset(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, wrapper := p0DialWrapperClient(t, ts.wsURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: WriteEngineLegacy,
		WriteTimeout:    500 * time.Millisecond,
	}, false)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)

	base := wrapper.stats()
	wrapper.armShortWriteAtCall(base.calls+2, 5, io.ErrShortWrite)

	firstFrame := connectCovRawFrame(connectBinaryType, []byte("p0-first-ok"))
	var firstCalls atomic.Int32
	var firstOnce sync.Once
	firstReleased := make(chan struct{})
	if err := c.SendBytesOwned(append([]byte(nil), firstFrame...), func() {
		firstCalls.Add(1)
		firstOnce.Do(func() { close(firstReleased) })
	}); err != nil {
		t.Fatalf("first SendBytesOwned: %v", err)
	}
	p0WaitSignal(t, firstReleased, "first owned callback not called")
	frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
	if err != nil || string(frames[0]) != string(firstFrame) {
		t.Fatalf("first frame = %q err=%v, want %q", frames, err, firstFrame)
	}
	afterFirst := wrapper.stats()
	if afterFirst.calls != base.calls+1 || afterFirst.bytes <= base.bytes {
		t.Fatalf("first write stats = %+v, base=%+v", afterFirst, base)
	}

	secondFrame := connectCovRawFrame(connectBinaryType, []byte("p0-second-fails"))
	var secondCalls atomic.Int32
	var secondOnce sync.Once
	secondReleased := make(chan struct{})
	err = c.SendBytesOwned(append([]byte(nil), secondFrame...), func() {
		secondCalls.Add(1)
		secondOnce.Do(func() { close(secondReleased) })
	})
	if err == nil || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("second SendBytesOwned err = %v, want io.ErrShortWrite", err)
	}
	p0WaitSignal(t, secondReleased, "second owned callback not called")
	afterSecond := wrapper.stats()
	if afterSecond.calls != base.calls+2 {
		t.Fatalf("write calls after chosen call failure = %d, want %d", afterSecond.calls, base.calls+2)
	}
	if want := afterFirst.bytes + 5; afterSecond.bytes != want {
		t.Fatalf("write bytes after mid-frame short write = %d, want %d", afterSecond.bytes, want)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("owned callback calls first=%d second=%d, want 1/1", firstCalls.Load(), secondCalls.Load())
	}
	if got := c.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("legacy status = %v, want CONNECTED after sync write failure", got)
	}
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	p0WaitSettled(t, c)
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("owned callback calls after settle first=%d second=%d, want 1/1", firstCalls.Load(), secondCalls.Load())
	}
}

func TestP0ShortWriteAuthFailure(t *testing.T) {
	cases := []struct {
		name    string
		useTLS  bool
		mode    string
		shortBy int
		err     error
	}{
		{"custom_dialer_legacy", false, WriteEngineLegacy, 0, io.ErrShortWrite},
		{"custom_dialer_single_writer", false, WriteEngineSingleWriter, 1, p0ErrCustomShortWrite},
		{"tls_dialer_legacy", true, WriteEngineLegacy, 1, io.ErrShortWrite},
		{"tls_dialer_single_writer", true, WriteEngineSingleWriter, 1, p0ErrCustomShortWrite},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var rawURL string
			if tc.useTLS {
				rawURL = newCaptureWSServer(t, true, false).url
			} else {
				rawURL = newTestWSServer(t, nil).wsURL
			}
			c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
				HeartbeatTime:   time.Hour,
				WriteEngineMode: tc.mode,
				WriteTimeout:    time.Second,
			}, tc.useTLS)
			if err := c.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			base := wrapper.stats()

			wrapper.armNextShortWrite(tc.shortBy, tc.err)
			auth := []byte("p0-auth-token")
			authErr := c.SendAuthData(&auth)
			if authErr == nil {
				t.Fatal("SendAuthData succeeded after injected short write")
			}
			if !errors.Is(authErr, tc.err) {
				t.Fatalf("SendAuthData err = %v, want errors.Is(%v)", authErr, tc.err)
			}
			if c.isAuth() || c.IsAuthenticated() {
				t.Fatal("failed AUTH marked auth ready")
			}
			if tc.mode == WriteEngineSingleWriter {
				p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH short write")
			} else {
				if got := c.GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy status = %v, want CONNECTED after AUTH write failure", got)
				}
			}
			afterAuth := wrapper.stats()
			if afterAuth.calls < base.calls+1 {
				t.Fatalf("AUTH frame did not reach injected conn: base=%+v after=%+v", base, afterAuth)
			}
			if !tc.useTLS && afterAuth.calls != base.calls+1 {
				t.Fatalf("custom dialer AUTH write calls = %d, want %d", afterAuth.calls, base.calls+1)
			}

			data := connectCovRawFrame(connectBinaryType, []byte("p0-data-after-auth-failure"))
			dataErr := c.SendBytes(&data)
			if dataErr == nil {
				t.Fatal("SendBytes succeeded after AUTH failure")
			}
			if tc.mode == WriteEngineSingleWriter {
				if !errors.Is(dataErr, ws.ErrClientClosed) {
					t.Fatalf("post-auth-failure SendBytes err = %v, want ErrClientClosed", dataErr)
				}
			} else if !errors.Is(dataErr, tc.err) {
				t.Fatalf("legacy post-auth-failure SendBytes err = %v, want sticky injected error", dataErr)
			}
			afterData := wrapper.stats()
			if afterData != afterAuth {
				t.Fatalf("data reached conn after AUTH failure: %+v -> %+v", afterAuth, afterData)
			}

			closeErr := p0CloseBounded(t, c)
			p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after explicit Close")
			p0WaitSettled(t, c)
			if tc.mode == WriteEngineSingleWriter {
				if closeErr == nil || !errors.Is(closeErr, tc.err) {
					t.Fatalf("single_writer Close err = %v, want injected AUTH error", closeErr)
				}
			}

			settledStats := wrapper.stats()
			if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
				t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
			}
			if got := wrapper.stats(); got != settledStats {
				t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", settledStats, got)
			}
		})
	}
}
