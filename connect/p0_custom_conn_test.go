package connect

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// p0cc 前缀用于本文件的特殊自定义 Dialer/net.Conn 测试辅助，避免与其他 P0 测试冲突。

// p0ccTimeoutError 模拟 net.Error 超时错误，Timeout/Temporary 均为 true。
type p0ccTimeoutError struct{}

func (p0ccTimeoutError) Error() string   { return "p0cc simulated i/o timeout" }
func (p0ccTimeoutError) Timeout() bool   { return true }
func (p0ccTimeoutError) Temporary() bool { return true }

var _ net.Error = p0ccTimeoutError{}

type p0ccWriteTracker struct {
	upperCalls    atomic.Int64
	innerCalls    atomic.Int64
	bytes         atomic.Int64
	maxInnerChunk atomic.Int64
	inFlight      atomic.Int32
	maxInFlight   atomic.Int32
	concurrent    atomic.Bool
}

func (tr *p0ccWriteTracker) beginWrite() func() {
	n := tr.inFlight.Add(1)
	for {
		m := tr.maxInFlight.Load()
		if n <= m || tr.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	if n > 1 {
		tr.concurrent.Store(true)
	}
	return func() { tr.inFlight.Add(-1) }
}

func (tr *p0ccWriteTracker) observeInner(n int) {
	if n <= 0 {
		return
	}
	tr.bytes.Add(int64(n))
	for {
		m := tr.maxInnerChunk.Load()
		if int64(n) <= m || tr.maxInnerChunk.CompareAndSwap(m, int64(n)) {
			break
		}
	}
}

func p0ccFragmentWrite(conn net.Conn, tr *p0ccWriteTracker, maxChunk int, p []byte) (int, error) {
	end := tr.beginWrite()
	defer end()
	call := tr.upperCalls.Add(1)
	if len(p) == 0 {
		return 0, nil
	}
	chunkSize := int((call-1)%int64(maxChunk)) + 1
	total := 0
	for total < len(p) {
		endPos := total + chunkSize
		if endPos > len(p) {
			endPos = len(p)
		}
		chunk := p[total:endPos]
		consumed := 0
		for consumed < len(chunk) {
			n, err := conn.Write(chunk[consumed:])
			tr.innerCalls.Add(1)
			if n > 0 {
				consumed += n
				total += n
				tr.observeInner(n)
			}
			if err != nil {
				return total, err
			}
			if n == 0 {
				return total, io.ErrShortWrite
			}
		}
		chunkSize++
		if chunkSize > maxChunk {
			chunkSize = 1
		}
	}
	return total, nil
}

func p0ccChunkedRead(conn net.Conn, maxChunk int, calls, bytesRead, maxSeen *atomic.Int64, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	call := calls.Add(1)
	want := int((call-1)%int64(maxChunk)) + 1
	if want > len(p) {
		want = len(p)
	}
	n, err := conn.Read(p[:want])
	if n > 0 {
		bytesRead.Add(int64(n))
		for {
			m := maxSeen.Load()
			if int64(n) <= m || maxSeen.CompareAndSwap(m, int64(n)) {
				break
			}
		}
	}
	return n, err
}

type p0ccReadStats struct {
	calls    int64
	bytes    int64
	maxChunk int64
}

// p0ccChunkedReadConn 每次 Read 最多返回 1..maxChunk 字节且 err=nil，验证 gorilla
// 在 net.Conn 逐字节/小分片返回下对 WebSocket 帧的完整重组。
type p0ccChunkedReadConn struct {
	net.Conn
	maxChunk   int
	closeCalls atomic.Int64

	readCalls atomic.Int64
	readBytes atomic.Int64
	maxSeen   atomic.Int64
}

func newP0ccChunkedReadConn(conn net.Conn, maxChunk int) *p0ccChunkedReadConn {
	if maxChunk < 1 {
		maxChunk = 1
	}
	return &p0ccChunkedReadConn{Conn: conn, maxChunk: maxChunk}
}

func (c *p0ccChunkedReadConn) Read(p []byte) (int, error) {
	return p0ccChunkedRead(c.Conn, c.maxChunk, &c.readCalls, &c.readBytes, &c.maxSeen, p)
}

func (c *p0ccChunkedReadConn) Close() error {
	c.closeCalls.Add(1)
	return c.Conn.Close()
}

func (c *p0ccChunkedReadConn) stats() p0ccReadStats {
	return p0ccReadStats{
		calls:    c.readCalls.Load(),
		bytes:    c.readBytes.Load(),
		maxChunk: c.maxSeen.Load(),
	}
}

// p0ccFragmentWriteConn 在内部把每次 Write 拆成 1..maxChunk 字节的小块写给底层，但对上层
// 报告完整 n=len(p), err=nil，符合 io.Writer 契约；同时检测并发 Write。
type p0ccFragmentWriteConn struct {
	net.Conn
	maxChunk   int
	closeCalls atomic.Int64
	tracker    *p0ccWriteTracker
}

func newP0ccFragmentWriteConn(conn net.Conn, maxChunk int) *p0ccFragmentWriteConn {
	if maxChunk < 1 {
		maxChunk = 1
	}
	return &p0ccFragmentWriteConn{Conn: conn, maxChunk: maxChunk, tracker: &p0ccWriteTracker{}}
}

func (c *p0ccFragmentWriteConn) Write(p []byte) (int, error) {
	return p0ccFragmentWrite(c.Conn, c.tracker, c.maxChunk, p)
}

func (c *p0ccFragmentWriteConn) Close() error {
	c.closeCalls.Add(1)
	return c.Conn.Close()
}

// p0ccDeadlineConn 显式转发 SetReadDeadline/SetWriteDeadline/SetDeadline 并记录调用，
// 可武装写超时（等到写 deadline 后返回 net.Error timeout）或读超时（返回 timeout）。
type p0ccDeadlineConn struct {
	net.Conn

	mu                sync.Mutex
	lastReadDeadline  time.Time
	lastWriteDeadline time.Time

	readDeadlineSets  atomic.Int64
	writeDeadlineSets atomic.Int64
	deadlineSets      atomic.Int64
	timedOutWrites    atomic.Int64
	timedOutReads     atomic.Int64
	closeCalls        atomic.Int64

	writeTimeoutArmed atomic.Bool
	readTimeoutArmed  atomic.Bool

	closeOnce sync.Once
	closed    chan struct{}
}

func newP0ccDeadlineConn(conn net.Conn) *p0ccDeadlineConn {
	return &p0ccDeadlineConn{Conn: conn, closed: make(chan struct{})}
}

func (c *p0ccDeadlineConn) SetReadDeadline(t time.Time) error {
	c.readDeadlineSets.Add(1)
	c.mu.Lock()
	c.lastReadDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *p0ccDeadlineConn) SetWriteDeadline(t time.Time) error {
	c.writeDeadlineSets.Add(1)
	c.mu.Lock()
	c.lastWriteDeadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0ccDeadlineConn) SetDeadline(t time.Time) error {
	c.deadlineSets.Add(1)
	c.readDeadlineSets.Add(1)
	c.writeDeadlineSets.Add(1)
	c.mu.Lock()
	c.lastReadDeadline = t
	c.lastWriteDeadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *p0ccDeadlineConn) lastRead() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastReadDeadline
}

func (c *p0ccDeadlineConn) lastWrite() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastWriteDeadline
}

func (c *p0ccDeadlineConn) armWriteTimeout() { c.writeTimeoutArmed.Store(true) }
func (c *p0ccDeadlineConn) armReadTimeout()  { c.readTimeoutArmed.Store(true) }

func (c *p0ccDeadlineConn) Read(p []byte) (int, error) {
	if c.readTimeoutArmed.Load() {
		c.timedOutReads.Add(1)
		return 0, p0ccTimeoutError{}
	}
	return c.Conn.Read(p)
}

func (c *p0ccDeadlineConn) Write(p []byte) (int, error) {
	if !c.writeTimeoutArmed.Load() {
		return c.Conn.Write(p)
	}
	dl := c.lastWrite()
	if dl.IsZero() {
		c.timedOutWrites.Add(1)
		return 0, p0ccTimeoutError{}
	}
	timer := time.NewTimer(time.Until(dl))
	defer timer.Stop()
	select {
	case <-timer.C:
		c.timedOutWrites.Add(1)
		return 0, p0ccTimeoutError{}
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *p0ccDeadlineConn) Close() error {
	c.closeCalls.Add(1)
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// p0ccCombinedConn 组合分片读、分片写、写并发检测、deadline 转发与 Close 计数。
type p0ccCombinedConn struct {
	net.Conn
	readMaxChunk  int
	writeMaxChunk int
	tracker       *p0ccWriteTracker

	readCalls    atomic.Int64
	readBytes    atomic.Int64
	maxReadSeen  atomic.Int64
	closeCalls   atomic.Int64
	readDLCount  atomic.Int64
	writeDLCount atomic.Int64
	deadlineSets atomic.Int64

	mu                sync.Mutex
	lastReadDeadline  time.Time
	lastWriteDeadline time.Time
}

func newP0ccCombinedConn(conn net.Conn, readMaxChunk, writeMaxChunk int) *p0ccCombinedConn {
	if readMaxChunk < 1 {
		readMaxChunk = 1
	}
	if writeMaxChunk < 1 {
		writeMaxChunk = 1
	}
	return &p0ccCombinedConn{
		Conn:          conn,
		readMaxChunk:  readMaxChunk,
		writeMaxChunk: writeMaxChunk,
		tracker:       &p0ccWriteTracker{},
	}
}

func (c *p0ccCombinedConn) Read(p []byte) (int, error) {
	return p0ccChunkedRead(c.Conn, c.readMaxChunk, &c.readCalls, &c.readBytes, &c.maxReadSeen, p)
}

func (c *p0ccCombinedConn) Write(p []byte) (int, error) {
	return p0ccFragmentWrite(c.Conn, c.tracker, c.writeMaxChunk, p)
}

func (c *p0ccCombinedConn) SetReadDeadline(t time.Time) error {
	c.readDLCount.Add(1)
	c.mu.Lock()
	c.lastReadDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *p0ccCombinedConn) SetWriteDeadline(t time.Time) error {
	c.writeDLCount.Add(1)
	c.mu.Lock()
	c.lastWriteDeadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0ccCombinedConn) SetDeadline(t time.Time) error {
	c.deadlineSets.Add(1)
	c.readDLCount.Add(1)
	c.writeDLCount.Add(1)
	c.mu.Lock()
	c.lastReadDeadline = t
	c.lastWriteDeadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *p0ccCombinedConn) lastWriteDeadlineValue() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastWriteDeadline
}

func (c *p0ccCombinedConn) Close() error {
	c.closeCalls.Add(1)
	return c.Conn.Close()
}

func (c *p0ccCombinedConn) readStats() p0ccReadStats {
	return p0ccReadStats{
		calls:    c.readCalls.Load(),
		bytes:    c.readBytes.Load(),
		maxChunk: c.maxReadSeen.Load(),
	}
}

type p0ccServer struct {
	srv     *httptest.Server
	wsURL   string
	addr    string
	rec     *p0WORecorder
	newConn chan *websocket.Conn
	pongs   chan string

	mu    sync.Mutex
	conns []*websocket.Conn
	wg    sync.WaitGroup
}

func newP0ccServer(t *testing.T, useTLS bool) *p0ccServer {
	t.Helper()
	s := &p0ccServer{
		rec:     &p0WORecorder{},
		newConn: make(chan *websocket.Conn, 8),
		pongs:   make(chan string, 32),
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.wg.Add(1)
		defer s.wg.Done()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conn.SetPongHandler(func(appData string) error {
			select {
			case s.pongs <- appData:
			default:
			}
			return nil
		})
		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		select {
		case s.newConn <- conn:
		default:
		}
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			s.rec.add(messageType, data)
		}
	})
	if useTLS {
		s.srv = httptest.NewTLSServer(handler)
		s.wsURL = "wss" + strings.TrimPrefix(s.srv.URL, "https")
	} else {
		s.srv = httptest.NewServer(handler)
		s.wsURL = "ws" + strings.TrimPrefix(s.srv.URL, "http")
	}
	s.addr = s.srv.Listener.Addr().String()
	t.Cleanup(func() {
		s.mu.Lock()
		for _, conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.srv.Close()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("p0cc server handlers did not exit")
		}
	})
	return s
}

func p0ccServerConn(t *testing.T, s *p0ccServer) *websocket.Conn {
	t.Helper()
	select {
	case conn := <-s.newConn:
		return conn
	case <-time.After(2 * time.Second):
		t.Fatal("p0cc server connection not available")
		return nil
	}
}

func p0ccDialCustom(
	t *testing.T,
	wsURL string,
	configure func(*ClientConfig),
	wrap func(net.Conn) net.Conn,
) (*ClientConnect, net.Conn) {
	t.Helper()
	var mu sync.Mutex
	var captured net.Conn
	dialer := &websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wrapped := wrap(raw)
			mu.Lock()
			captured = wrapped
			mu.Unlock()
			return wrapped, nil
		},
	}
	conf := &ClientConfig{
		ConnectUrl:      wsURL,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    2 * time.Second,
		ProtocolVersion: "v1",
		Logger:          p0WireDiscardLogger(),
		Dialer:          dialer,
	}
	if configure != nil {
		configure(conf)
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial custom conn client (%s): %v", wsURL, err)
	}
	mu.Lock()
	w := captured
	mu.Unlock()
	if w == nil {
		t.Fatal("p0cc custom conn wrapper was not installed by dialer")
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, w
}

func p0ccModeConfig(mode string) string {
	if mode == WriteEngineSingleWriter {
		return WriteEngineSingleWriter
	}
	return WriteEngineLegacy
}

func p0ccRawFrame(typ ws.ClientMessageType, payload []byte) []byte {
	return connectCovRawFrame(typ, payload)
}

func p0ccSummarizeFrames(snap []p0WORecordedFrame) []string {
	out := make([]string, 0, len(snap))
	for _, f := range snap {
		switch f.messageType {
		case websocket.TextMessage:
			out = append(out, "text:"+string(f.data))
		case websocket.BinaryMessage:
			if len(f.data) < 4 {
				out = append(out, fmt.Sprintf("bin:short:%x", f.data))
				continue
			}
			typ := p0WORawFrameType(f.data)
			if typ == ws.HEARTBEAT {
				continue
			}
			if typ == ws.AUTH {
				out = append(out, "auth:"+string(f.data[4:]))
				continue
			}
			out = append(out, fmt.Sprintf("bin:%d:%s", typ, string(f.data[4:])))
		default:
			out = append(out, fmt.Sprintf("type:%d:%x", f.messageType, f.data))
		}
	}
	return out
}

func p0ccRecvEvent(t *testing.T, ch <-chan string, desc string) string {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(2 * time.Second):
		t.Fatalf("%s: timed out waiting for event", desc)
		return ""
	}
}

func p0ccRecvExact(t *testing.T, ch <-chan string, desc, want string) {
	t.Helper()
	got := p0ccRecvEvent(t, ch, desc)
	if got != want {
		t.Fatalf("%s: got %q, want %q", desc, got, want)
	}
}

func p0ccRequireStringSet(t *testing.T, ch <-chan string, want []string, timeout time.Duration) {
	t.Helper()
	remaining := make(map[string]int, len(want))
	for _, w := range want {
		remaining[w]++
	}
	left := len(want)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for left > 0 {
		select {
		case got := <-ch:
			if remaining[got] == 0 {
				t.Fatalf("unexpected value %q (remaining=%v)", got, remaining)
			}
			remaining[got]--
			left--
		case <-timer.C:
			t.Fatalf("timed out waiting for values %v (remaining=%v)", want, remaining)
		}
	}
}

func p0ccRequireSummary(t *testing.T, rec *p0WORecorder, want []string, minHeartbeats int) {
	t.Helper()
	waitFor(t, 3*time.Second, func() bool {
		snap := rec.snapshot()
		if len(p0ccSummarizeFrames(snap)) < len(want) {
			return false
		}
		return p0WOCountRawType(snap, ws.HEARTBEAT) >= minHeartbeats
	}, "server did not receive expected frames")
	snap := rec.snapshot()
	if got := p0ccSummarizeFrames(snap); !reflect.DeepEqual(got, want) {
		t.Fatalf("server frame order/payload mismatch:\n got: %#v\nwant: %#v", got, want)
	}
	if got := p0WOCountRawType(snap, ws.HEARTBEAT); got < minHeartbeats {
		t.Fatalf("server HEARTBEAT frames=%d, want >=%d", got, minHeartbeats)
	}
}

func p0ccCloseBounded(t *testing.T, c *ClientConnect) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("p0cc Close did not return within bound")
		return nil
	}
}

func p0ccRequireCloseIdempotent(t *testing.T, first, second error) {
	t.Helper()
	if (first == nil) != (second == nil) {
		t.Fatalf("Close idempotence mismatch: first=%v second=%v", first, second)
	}
	if first != nil && second != nil && first.Error() != second.Error() {
		t.Fatalf("Close idempotence error mismatch: first=%v second=%v", first, second)
	}
}

func p0ccWaitSettled(t *testing.T, c *ClientConnect) {
	t.Helper()
	if done := c.closeDoneChan(); done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("p0cc closeDone not closed within bound")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.waitContext(ctx); err != nil {
		t.Fatalf("p0cc listen goroutines did not exit within bound: %v", err)
	}
	if c.sendQueue != nil {
		c.sendQueue.mu.Lock()
		workerDone := c.sendQueue.workerDone
		c.sendQueue.mu.Unlock()
		if workerDone != nil {
			select {
			case <-workerDone:
			case <-time.After(2 * time.Second):
				t.Fatal("p0cc async writer worker did not exit within bound")
			}
		}
	}
	waitFor(t, 2*time.Second, func() bool {
		return c.asyncWorkersDoneChan() == nil
	}, "p0cc async lifecycle workers did not exit within bound")
}

func p0ccRequireWriteTracker(t *testing.T, tr *p0ccWriteTracker, maxChunk int, requireFragment bool) {
	t.Helper()
	if tr.concurrent.Load() || tr.maxInFlight.Load() > 1 {
		t.Fatalf("concurrent net.Conn.Write detected: concurrent=%v maxInFlight=%d",
			tr.concurrent.Load(), tr.maxInFlight.Load())
	}
	if in := tr.inFlight.Load(); in != 0 {
		t.Fatalf("in-flight writes not drained: %d", in)
	}
	if tr.upperCalls.Load() <= 0 {
		t.Fatal("no upper-level net.Conn.Write calls recorded")
	}
	if tr.innerCalls.Load() <= 0 || tr.bytes.Load() <= 0 {
		t.Fatalf("no inner writes/bytes recorded: innerCalls=%d bytes=%d",
			tr.innerCalls.Load(), tr.bytes.Load())
	}
	if got := tr.maxInnerChunk.Load(); got <= 0 || got > int64(maxChunk) {
		t.Fatalf("max inner write chunk=%d, want in (0,%d]", got, maxChunk)
	}
	if requireFragment && tr.innerCalls.Load() <= tr.upperCalls.Load() {
		t.Fatalf("write was not fragmented: innerCalls=%d upperCalls=%d",
			tr.innerCalls.Load(), tr.upperCalls.Load())
	}
}

func p0ccRequireReadStats(t *testing.T, st p0ccReadStats, maxChunk int) {
	t.Helper()
	if st.calls <= 0 || st.bytes <= 0 {
		t.Fatalf("no chunked reads recorded: %+v", st)
	}
	if st.maxChunk <= 0 || st.maxChunk > int64(maxChunk) {
		t.Fatalf("max read chunk=%d, want in (0,%d]", st.maxChunk, maxChunk)
	}
}

func TestP0CustomConnChunkedReadReassembly(t *testing.T) {
	authPayload := []byte(`{"token":"p0cc-auth-read"}`)
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		for _, auth := range []bool{true, false} {
			mode := mode
			auth := auth
			name := mode + "/auth"
			if !auth {
				name = mode + "/no_auth"
			}
			t.Run(name, func(t *testing.T) {
				srv := newP0ccServer(t, false)
				authVal := append([]byte(nil), authPayload...)
				client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
					conf.NoAuth = !auth
					conf.WriteEngineMode = p0ccModeConfig(mode)
					conf.HeartbeatTime = time.Hour
					conf.WriteTimeout = 2 * time.Second
				}, func(raw net.Conn) net.Conn {
					return newP0ccChunkedReadConn(raw, 3)
				})
				chunkConn := rawConn.(*p0ccChunkedReadConn)

				events := make(chan string, 64)
				client.OnBinaryMessage = func(messageType uint32, _ *ClientConnect, message *[]byte) error {
					events <- fmt.Sprintf("bin:%d:%s", messageType, string(*message))
					return nil
				}
				client.OnPing = func(message *[]byte) error {
					events <- "ping:" + string(*message)
					return nil
				}
				client.OnPong = func(message *[]byte) error {
					events <- "pong:" + string(*message)
					return nil
				}
				client.OnHeartbeat = func(data *[]byte) error {
					events <- fmt.Sprintf("hb:%x", *data)
					return nil
				}

				if auth {
					if err := client.SendAuthData(&authVal); err != nil {
						t.Fatalf("SendAuthData: %v", err)
					}
				}
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				waitFor(t, 2*time.Second, func() bool {
					return p0WOCountRawType(srv.rec.snapshot(), ws.HEARTBEAT) >= 1
				}, "initial heartbeat not received by server")
				if !client.isAuth() {
					t.Fatal("client should be auth-ready")
				}
				serverConn := p0ccServerConn(t, srv)

				payloadA := bytes.Repeat([]byte("A"), 220)
				payloadB := []byte{0x00, 0x01, 0x00, 'B', 0x7f, 0x00, 'B', '2'}
				if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(101, payloadA)); err != nil {
					t.Fatalf("server write inbound 101: %v", err)
				}
				if err := serverConn.WriteControl(websocket.PingMessage, []byte("cc-srv-ping"), time.Now().Add(time.Second)); err != nil {
					t.Fatalf("server write ping: %v", err)
				}
				if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(ws.HEARTBEAT, []byte{20})); err != nil {
					t.Fatalf("server write inbound heartbeat: %v", err)
				}
				if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(102, payloadB)); err != nil {
					t.Fatalf("server write inbound 102: %v", err)
				}
				if err := serverConn.WriteControl(websocket.PongMessage, []byte("cc-srv-pong"), time.Now().Add(time.Second)); err != nil {
					t.Fatalf("server write pong: %v", err)
				}
				if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(103, nil)); err != nil {
					t.Fatalf("server write inbound 103: %v", err)
				}
				wantEvents := []string{
					"bin:101:" + string(payloadA),
					"ping:cc-srv-ping",
					"hb:14",
					"bin:102:" + string(payloadB),
					"pong:cc-srv-pong",
					"bin:103:",
				}
				for i, want := range wantEvents {
					p0ccRecvExact(t, events, fmt.Sprintf("server->client event %d", i), want)
				}

				if err := client.Ping("cc-client-ping"); err != nil {
					t.Fatalf("client Ping: %v", err)
				}
				p0ccRecvExact(t, events, "client ping pong callback", "pong:cc-client-ping")
				if err := client.Pong("cc-client-pong"); err != nil {
					t.Fatalf("client Pong: %v", err)
				}
				p0ccRequireStringSet(t, srv.pongs, []string{"cc-srv-ping", "cc-client-pong"}, 2*time.Second)

				var releases atomic.Int32
				outPayloads := []string{"cc-out-1", "cc-out-2"}
				for _, p := range outPayloads {
					frame := p0ccRawFrame(connectBinaryType, []byte(p))
					if err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) }); err != nil {
						t.Fatalf("SendBytesOwned %q: %v", p, err)
					}
				}
				textPayload := []byte("cc-text-owned")
				if err := client.SendTextOwned(append([]byte(nil), textPayload...), func() { releases.Add(1) }); err != nil {
					t.Fatalf("SendTextOwned: %v", err)
				}
				waitFor(t, 2*time.Second, func() bool { return releases.Load() == 3 }, "owned callbacks did not fire exactly once each")
				if err := p0WOSendOneHeartbeat(client); err != nil {
					t.Fatalf("explicit heartbeat: %v", err)
				}

				wantSummary := make([]string, 0, 4)
				if auth {
					wantSummary = append(wantSummary, "auth:"+string(authVal))
				}
				for _, p := range outPayloads {
					wantSummary = append(wantSummary, "bin:100:"+p)
				}
				wantSummary = append(wantSummary, "text:"+string(textPayload))
				p0ccRequireSummary(t, srv.rec, wantSummary, 2)

				closeErr1 := p0ccCloseBounded(t, client)
				closeErr2 := p0ccCloseBounded(t, client)
				p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
				p0ccWaitSettled(t, client)
				if got := client.GetStatus(); got != ws.CLOSED {
					t.Fatalf("client status=%v, want CLOSED", got)
				}
				if got := releases.Load(); got != 3 {
					t.Fatalf("owned callbacks after close=%d, want 3", got)
				}
				if chunkConn.closeCalls.Load() < 1 {
					t.Fatal("chunked read conn Close was not called")
				}
				p0ccRequireReadStats(t, chunkConn.stats(), 3)
			})
		}
	}
}

func TestP0CustomConnFragmentWrite(t *testing.T) {
	authPayload := []byte(`{"token":"p0cc-auth-write"}`)
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		for _, auth := range []bool{true, false} {
			mode := mode
			auth := auth
			name := mode + "/auth"
			if !auth {
				name = mode + "/no_auth"
			}
			t.Run(name, func(t *testing.T) {
				srv := newP0ccServer(t, false)
				authVal := append([]byte(nil), authPayload...)
				client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
					conf.NoAuth = !auth
					conf.WriteEngineMode = p0ccModeConfig(mode)
					conf.HeartbeatTime = time.Hour
					conf.WriteTimeout = 2 * time.Second
				}, func(raw net.Conn) net.Conn {
					return newP0ccFragmentWriteConn(raw, 3)
				})
				fragConn := rawConn.(*p0ccFragmentWriteConn)

				pongCh := make(chan string, 8)
				client.OnPong = func(message *[]byte) error {
					pongCh <- string(*message)
					return nil
				}

				if auth {
					if err := client.SendAuthData(&authVal); err != nil {
						t.Fatalf("SendAuthData: %v", err)
					}
				}
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				waitFor(t, 2*time.Second, func() bool {
					return p0WOCountRawType(srv.rec.snapshot(), ws.HEARTBEAT) >= 1
				}, "initial heartbeat not received by server")

				var releases atomic.Int32
				payloads := []string{"cc-frag-1", "cc-frag-2"}
				for _, p := range payloads {
					frame := p0ccRawFrame(connectBinaryType, []byte(p))
					if err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) }); err != nil {
						t.Fatalf("SendBytesOwned %q: %v", p, err)
					}
				}
				textPayload := []byte("cc-frag-text")
				if err := client.SendTextOwned(append([]byte(nil), textPayload...), func() { releases.Add(1) }); err != nil {
					t.Fatalf("SendTextOwned: %v", err)
				}
				waitFor(t, 2*time.Second, func() bool { return releases.Load() == 3 }, "owned callbacks did not fire exactly once each")
				if err := p0WOSendOneHeartbeat(client); err != nil {
					t.Fatalf("explicit heartbeat: %v", err)
				}
				if err := client.Ping("cc-frag-ping"); err != nil {
					t.Fatalf("client Ping: %v", err)
				}
				p0ccRecvExact(t, pongCh, "client ping pong callback", "cc-frag-ping")
				if err := client.Pong("cc-frag-pong"); err != nil {
					t.Fatalf("client Pong: %v", err)
				}
				p0ccRequireStringSet(t, srv.pongs, []string{"cc-frag-pong"}, 2*time.Second)

				wantSummary := make([]string, 0, 4)
				if auth {
					wantSummary = append(wantSummary, "auth:"+string(authVal))
				}
				for _, p := range payloads {
					wantSummary = append(wantSummary, "bin:100:"+p)
				}
				wantSummary = append(wantSummary, "text:"+string(textPayload))
				p0ccRequireSummary(t, srv.rec, wantSummary, 2)

				const burst = 6
				burstPayloads := make([]string, burst)
				burstReleases := make([]atomic.Int32, burst)
				errCh := make(chan error, burst)
				for i := 0; i < burst; i++ {
					i := i
					go func() {
						burstPayloads[i] = fmt.Sprintf("cc-frag-burst-%d", i)
						frame := p0ccRawFrame(connectBinaryType, []byte(burstPayloads[i]))
						errCh <- client.SendBytesOwned(append([]byte(nil), frame...), func() { burstReleases[i].Add(1) })
					}()
				}
				for i := 0; i < burst; i++ {
					select {
					case err := <-errCh:
						if err != nil {
							t.Fatalf("burst SendBytesOwned: %v", err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("burst SendBytesOwned did not complete")
					}
				}
				for i := 0; i < burst; i++ {
					i := i
					waitFor(t, 2*time.Second, func() bool {
						return burstReleases[i].Load() == 1
					}, fmt.Sprintf("burst %d owned callback not fired exactly once", i))
				}
				waitFor(t, 3*time.Second, func() bool {
					sum := p0ccSummarizeFrames(srv.rec.snapshot())
					if len(sum) != len(wantSummary)+burst {
						return false
					}
					for i, want := range wantSummary {
						if sum[i] != want {
							return false
						}
					}
					counts := make(map[string]int, len(sum))
					for _, s := range sum {
						counts[s]++
					}
					for i := 0; i < burst; i++ {
						if counts["bin:100:"+burstPayloads[i]] != 1 {
							return false
						}
					}
					return true
				}, "server did not receive all burst frames")

				p0ccRequireWriteTracker(t, fragConn.tracker, 3, true)
				if fragConn.closeCalls.Load() != 0 {
					t.Fatal("conn Close called before client Close")
				}
				closeErr1 := p0ccCloseBounded(t, client)
				closeErr2 := p0ccCloseBounded(t, client)
				p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
				p0ccWaitSettled(t, client)
				if got := client.GetStatus(); got != ws.CLOSED {
					t.Fatalf("client status=%v, want CLOSED", got)
				}
				if fragConn.closeCalls.Load() < 1 {
					t.Fatal("fragment write conn Close was not called")
				}
				if got := releases.Load(); got != 3 {
					t.Fatalf("sequential owned callbacks after close=%d, want 3", got)
				}
				for i := 0; i < burst; i++ {
					if got := burstReleases[i].Load(); got != 1 {
						t.Fatalf("burst %d owned callbacks after close=%d, want 1", i, got)
					}
				}
			})
		}
	}
}

func TestP0CustomConnDeadlinePropagationAndTimeout(t *testing.T) {
	t.Run("write_timeout_legacy", func(t *testing.T) {
		p0ccRunWriteTimeoutCase(t, WriteEngineLegacy)
	})
	t.Run("write_timeout_single_writer", func(t *testing.T) {
		p0ccRunWriteTimeoutCase(t, WriteEngineSingleWriter)
	})
	t.Run("read_timeout_legacy", func(t *testing.T) {
		p0ccRunReadTimeoutCase(t, WriteEngineLegacy)
	})
	t.Run("read_timeout_single_writer", func(t *testing.T) {
		p0ccRunReadTimeoutCase(t, WriteEngineSingleWriter)
	})
}

func p0ccRunWriteTimeoutCase(t *testing.T, mode string) {
	t.Helper()
	const writeTimeout = 80 * time.Millisecond
	srv := newP0ccServer(t, false)
	client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
		conf.NoAuth = true
		conf.WriteEngineMode = p0ccModeConfig(mode)
		conf.HeartbeatTime = time.Hour
		conf.WriteTimeout = writeTimeout
	}, func(raw net.Conn) net.Conn {
		return newP0ccDeadlineConn(raw)
	})
	dlConn := rawConn.(*p0ccDeadlineConn)
	if err := client.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(srv.rec.snapshot(), ws.HEARTBEAT) >= 1
	}, "initial heartbeat not received by server")

	if got := dlConn.writeDeadlineSets.Load(); got <= 0 {
		t.Fatalf("client writes did not propagate SetWriteDeadline: calls=%d", got)
	}
	if dl := dlConn.lastWrite(); dl.IsZero() {
		t.Fatal("last propagated write deadline is zero after client write")
	}

	readDL := time.Now().Add(500 * time.Millisecond)
	readBefore := dlConn.readDeadlineSets.Load()
	if err := dlConn.SetReadDeadline(readDL); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if got := dlConn.readDeadlineSets.Load(); got != readBefore+1 {
		t.Fatalf("SetReadDeadline propagation count=%d, want %d", got, readBefore+1)
	}
	if got := dlConn.lastRead(); !got.Equal(readDL) {
		t.Fatalf("last propagated read deadline=%v, want %v", got, readDL)
	}
	if err := dlConn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}
	if got := dlConn.lastRead(); !got.IsZero() {
		t.Fatalf("cleared read deadline=%v, want zero", got)
	}
	writeDirectBefore := dlConn.writeDeadlineSets.Load()
	writeDL := time.Now().Add(750 * time.Millisecond)
	if err := dlConn.SetWriteDeadline(writeDL); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if got := dlConn.writeDeadlineSets.Load(); got != writeDirectBefore+1 {
		t.Fatalf("SetWriteDeadline propagation count=%d, want %d", got, writeDirectBefore+1)
	}
	if got := dlConn.lastWrite(); !got.Equal(writeDL) {
		t.Fatalf("last propagated write deadline=%v, want %v", got, writeDL)
	}
	if err := dlConn.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetWriteDeadline: %v", err)
	}
	if got := dlConn.lastWrite(); !got.IsZero() {
		t.Fatalf("cleared write deadline=%v, want zero", got)
	}
	writeBeforeArm := dlConn.writeDeadlineSets.Load()

	dlConn.armWriteTimeout()
	var releases atomic.Int32
	frame := p0ccRawFrame(connectBinaryType, []byte("cc-deadline-write"))
	start := time.Now()
	err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) })
	if err == nil {
		t.Fatal("SendBytesOwned succeeded despite injected write timeout")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("SendBytesOwned err=%v, want net.Error with Timeout()", err)
	}
	waitFor(t, 2*time.Second, func() bool { return releases.Load() == 1 }, "owned callback not fired exactly once after timeout")
	if got := releases.Load(); got != 1 {
		t.Fatalf("owned callbacks=%d, want 1", got)
	}
	if got := dlConn.timedOutWrites.Load(); got != 1 {
		t.Fatalf("timedOutWrites=%d, want 1", got)
	}
	if got := dlConn.writeDeadlineSets.Load(); got <= writeBeforeArm {
		t.Fatalf("write deadline was not refreshed for timed-out write: calls=%d, before=%d", got, writeBeforeArm)
	}
	if dl := dlConn.lastWrite(); !dl.After(start) {
		t.Fatalf("write deadline=%v was not set after timeout arm time %v", dl, start)
	}

	if mode == WriteEngineSingleWriter {
		waitFor(t, 2*time.Second, func() bool {
			return client.GetStatus() == ws.CLOSED
		}, "single_writer did not converge to CLOSED after write timeout")
		closeErr1 := p0ccCloseBounded(t, client)
		if closeErr1 == nil {
			t.Fatal("single_writer Close returned nil after write timeout")
		}
		var closeNetErr net.Error
		if !errors.As(closeErr1, &closeNetErr) || !closeNetErr.Timeout() {
			t.Fatalf("single_writer Close err=%v, want timeout net.Error", closeErr1)
		}
		closeErr2 := p0ccCloseBounded(t, client)
		p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
	} else {
		// legacy 同步写失败按设计仅返回错误，不主动关闭连接。
		if got := client.GetStatus(); got != ws.CONNECTED {
			t.Fatalf("legacy status=%v, want CONNECTED before explicit Close", got)
		}
		closeErr1 := p0ccCloseBounded(t, client)
		closeErr2 := p0ccCloseBounded(t, client)
		p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
	}
	p0ccWaitSettled(t, client)
	if got := client.GetStatus(); got != ws.CLOSED {
		t.Fatalf("client status=%v, want CLOSED", got)
	}
	if got := releases.Load(); got != 1 {
		t.Fatalf("owned callbacks after close=%d, want 1", got)
	}
	if dlConn.closeCalls.Load() < 1 {
		t.Fatal("deadline conn Close was not called")
	}
	if err := client.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("post-close SendBytes err=%v, want ErrClientClosed", err)
	}
}

func p0ccRunReadTimeoutCase(t *testing.T, mode string) {
	t.Helper()
	srv := newP0ccServer(t, false)
	client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
		conf.NoAuth = true
		conf.WriteEngineMode = p0ccModeConfig(mode)
		conf.HeartbeatTime = time.Hour
		conf.WriteTimeout = 2 * time.Second
	}, func(raw net.Conn) net.Conn {
		return newP0ccDeadlineConn(raw)
	})
	dlConn := rawConn.(*p0ccDeadlineConn)
	dlConn.armReadTimeout()
	if err := client.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return client.GetStatus() == ws.CLOSED
	}, "client did not converge to CLOSED after read timeout")
	waitFor(t, 2*time.Second, func() bool {
		return dlConn.timedOutReads.Load() >= 1
	}, "simulated read timeout was not observed")
	closeErr1 := p0ccCloseBounded(t, client)
	closeErr2 := p0ccCloseBounded(t, client)
	p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
	p0ccWaitSettled(t, client)
	if dlConn.closeCalls.Load() < 1 {
		t.Fatal("deadline conn Close was not called after read timeout")
	}
	if got := client.GetStatus(); got != ws.CLOSED {
		t.Fatalf("client status=%v, want CLOSED", got)
	}
}

func TestP0CustomConnCombinedTLSAndClose(t *testing.T) {
	authPayload := []byte(`{"token":"p0cc-auth-combined"}`)
	cases := []struct {
		name string
		tls  bool
		auth bool
		mode string
	}{
		{name: "combined_legacy_auth", tls: false, auth: true, mode: WriteEngineLegacy},
		{name: "combined_single_writer_no_auth", tls: false, auth: false, mode: WriteEngineSingleWriter},
		{name: "tls_combined_single_writer_auth", tls: true, auth: true, mode: WriteEngineSingleWriter},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			srv := newP0ccServer(t, tc.tls)
			authVal := append([]byte(nil), authPayload...)
			var tlsCfg *tls.Config
			if tc.tls {
				certPool, serverName := serverCertPool(t, srv.srv)
				tlsCfg = &tls.Config{RootCAs: certPool, ServerName: serverName}
			}
			client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
				conf.NoAuth = !tc.auth
				conf.WriteEngineMode = p0ccModeConfig(tc.mode)
				conf.HeartbeatTime = time.Hour
				conf.WriteTimeout = 2 * time.Second
				if tlsCfg != nil {
					conf.TLSClientConfig = tlsCfg
				}
			}, func(raw net.Conn) net.Conn {
				return newP0ccCombinedConn(raw, 3, 3)
			})
			comb := rawConn.(*p0ccCombinedConn)

			events := make(chan string, 32)
			client.OnBinaryMessage = func(messageType uint32, _ *ClientConnect, message *[]byte) error {
				events <- fmt.Sprintf("bin:%d:%s", messageType, string(*message))
				return nil
			}
			client.OnPing = func(message *[]byte) error {
				events <- "ping:" + string(*message)
				return nil
			}
			client.OnPong = func(message *[]byte) error {
				events <- "pong:" + string(*message)
				return nil
			}

			if tc.auth {
				if err := client.SendAuthData(&authVal); err != nil {
					t.Fatalf("SendAuthData: %v", err)
				}
			}
			if err := client.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			waitFor(t, 2*time.Second, func() bool {
				return p0WOCountRawType(srv.rec.snapshot(), ws.HEARTBEAT) >= 1
			}, "initial heartbeat not received by server")
			serverConn := p0ccServerConn(t, srv)

			inPayload := bytes.Repeat([]byte{0x00, 0x11, 0x22, 0x33}, 64)
			if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(301, inPayload)); err != nil {
				t.Fatalf("server write inbound frame: %v", err)
			}
			p0ccRecvExact(t, events, "combined inbound data", "bin:301:"+string(inPayload))
			if err := serverConn.WriteControl(websocket.PingMessage, []byte("cc-comb-srv-ping"), time.Now().Add(time.Second)); err != nil {
				t.Fatalf("server write ping: %v", err)
			}
			p0ccRecvExact(t, events, "combined inbound ping", "ping:cc-comb-srv-ping")
			if err := client.Ping("cc-comb-client-ping"); err != nil {
				t.Fatalf("client Ping: %v", err)
			}
			p0ccRecvExact(t, events, "combined client ping pong", "pong:cc-comb-client-ping")
			if err := client.Pong("cc-comb-client-pong"); err != nil {
				t.Fatalf("client Pong: %v", err)
			}
			p0ccRequireStringSet(t, srv.pongs, []string{"cc-comb-srv-ping", "cc-comb-client-pong"}, 2*time.Second)

			var releases atomic.Int32
			outPayloads := []string{"cc-comb-out-1", "cc-comb-out-2"}
			for _, p := range outPayloads {
				frame := p0ccRawFrame(connectBinaryType, []byte(p))
				if err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) }); err != nil {
					t.Fatalf("SendBytesOwned %q: %v", p, err)
				}
			}
			textPayload := []byte("cc-comb-text")
			if err := client.SendTextOwned(append([]byte(nil), textPayload...), func() { releases.Add(1) }); err != nil {
				t.Fatalf("SendTextOwned: %v", err)
			}
			waitFor(t, 2*time.Second, func() bool { return releases.Load() == 3 }, "owned callbacks did not fire exactly once each")

			wantSummary := make([]string, 0, 4)
			if tc.auth {
				wantSummary = append(wantSummary, "auth:"+string(authVal))
			}
			for _, p := range outPayloads {
				wantSummary = append(wantSummary, "bin:100:"+p)
			}
			wantSummary = append(wantSummary, "text:"+string(textPayload))
			p0ccRequireSummary(t, srv.rec, wantSummary, 1)

			const burst = 4
			burstPayloads := make([]string, burst)
			burstReleases := make([]atomic.Int32, burst)
			errCh := make(chan error, burst)
			for i := 0; i < burst; i++ {
				i := i
				go func() {
					burstPayloads[i] = fmt.Sprintf("cc-comb-burst-%d", i)
					frame := p0ccRawFrame(connectBinaryType, []byte(burstPayloads[i]))
					errCh <- client.SendBytesOwned(append([]byte(nil), frame...), func() { burstReleases[i].Add(1) })
				}()
			}
			for i := 0; i < burst; i++ {
				select {
				case err := <-errCh:
					if err != nil {
						t.Fatalf("combined burst SendBytesOwned: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("combined burst SendBytesOwned did not complete")
				}
			}
			for i := 0; i < burst; i++ {
				i := i
				waitFor(t, 2*time.Second, func() bool {
					return burstReleases[i].Load() == 1
				}, fmt.Sprintf("combined burst %d owned callback not fired exactly once", i))
			}
			waitFor(t, 3*time.Second, func() bool {
				sum := p0ccSummarizeFrames(srv.rec.snapshot())
				if len(sum) != len(wantSummary)+burst {
					return false
				}
				for i, want := range wantSummary {
					if sum[i] != want {
						return false
					}
				}
				counts := make(map[string]int, len(sum))
				for _, s := range sum {
					counts[s]++
				}
				for i := 0; i < burst; i++ {
					if counts["bin:100:"+burstPayloads[i]] != 1 {
						return false
					}
				}
				return true
			}, "combined server did not receive all burst frames")

			p0ccRequireWriteTracker(t, comb.tracker, 3, true)
			p0ccRequireReadStats(t, comb.readStats(), 3)
			if comb.writeDLCount.Load() <= 0 || comb.lastWriteDeadlineValue().IsZero() {
				t.Fatal("combined conn did not observe propagated write deadlines")
			}
			if comb.closeCalls.Load() != 0 {
				t.Fatal("combined conn Close called before client Close")
			}

			closeErr1 := p0ccCloseBounded(t, client)
			closeErr2 := p0ccCloseBounded(t, client)
			p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
			p0ccWaitSettled(t, client)
			if got := client.GetStatus(); got != ws.CLOSED {
				t.Fatalf("client status=%v, want CLOSED", got)
			}
			if comb.closeCalls.Load() < 1 {
				t.Fatal("combined conn Close was not called")
			}
			if got := releases.Load(); got != 3 {
				t.Fatalf("combined owned callbacks after close=%d, want 3", got)
			}
			for i := 0; i < burst; i++ {
				if got := burstReleases[i].Load(); got != 1 {
					t.Fatalf("combined burst %d owned callbacks after close=%d, want 1", i, got)
				}
			}
			p0ccRequireWriteTracker(t, comb.tracker, 3, true)
		})
	}
}
