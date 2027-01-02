package connect

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// p0sc 前缀用于本文件的外部特殊 net.Conn 语义测试辅助，避免与其他 P0 测试冲突。

// p0scWriteState 统计 Write 调用次数/字节并检测并发写。
type p0scWriteState struct {
	calls       atomic.Int64
	bytes       atomic.Int64
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	concurrent  atomic.Bool
}

func (s *p0scWriteState) begin() func() {
	n := s.inFlight.Add(1)
	for {
		m := s.maxInFlight.Load()
		if n <= m || s.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	if n > 1 {
		s.concurrent.Store(true)
	}
	return func() { s.inFlight.Add(-1) }
}

func p0scRequireNoConcurrentWrites(t *testing.T, s *p0scWriteState) {
	t.Helper()
	if s.concurrent.Load() || s.maxInFlight.Load() > 1 {
		t.Fatalf("concurrent net.Conn.Write detected: concurrent=%v maxInFlight=%d",
			s.concurrent.Load(), s.maxInFlight.Load())
	}
	if got := s.inFlight.Load(); got != 0 {
		t.Fatalf("in-flight writes not drained: %d", got)
	}
	if s.calls.Load() <= 0 || s.bytes.Load() <= 0 {
		t.Fatalf("no writes observed: calls=%d bytes=%d", s.calls.Load(), s.bytes.Load())
	}
}

// p0scDeadlineState 记录 Set*Deadline 调用与最后设置的 deadline。
type p0scDeadlineState struct {
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time

	readSets  atomic.Int64
	writeSets atomic.Int64
	sets      atomic.Int64
}

func (d *p0scDeadlineState) setRead(t time.Time) {
	d.readSets.Add(1)
	d.mu.Lock()
	d.readDeadline = t
	d.mu.Unlock()
}

func (d *p0scDeadlineState) setWrite(t time.Time) {
	d.writeSets.Add(1)
	d.mu.Lock()
	d.writeDeadline = t
	d.mu.Unlock()
}

func (d *p0scDeadlineState) setBoth(t time.Time) {
	d.sets.Add(1)
	d.readSets.Add(1)
	d.writeSets.Add(1)
	d.mu.Lock()
	d.readDeadline = t
	d.writeDeadline = t
	d.mu.Unlock()
}

func (d *p0scDeadlineState) lastRead() time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.readDeadline
}

func (d *p0scDeadlineState) lastWrite() time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.writeDeadline
}

func p0scCheckDeadlineDelegation(t *testing.T, conn net.Conn, d *p0scDeadlineState) {
	t.Helper()
	readDL := time.Now().Add(500 * time.Millisecond)
	r0 := d.readSets.Load()
	if err := conn.SetReadDeadline(readDL); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if got := d.readSets.Load(); got != r0+1 {
		t.Fatalf("SetReadDeadline count=%d, want %d", got, r0+1)
	}
	if got := d.lastRead(); !got.Equal(readDL) {
		t.Fatalf("last read deadline=%v, want %v", got, readDL)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}
	if got := d.lastRead(); !got.IsZero() {
		t.Fatalf("cleared read deadline=%v, want zero", got)
	}

	writeDL := time.Now().Add(600 * time.Millisecond)
	w0 := d.writeSets.Load()
	if err := conn.SetWriteDeadline(writeDL); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if got := d.writeSets.Load(); got != w0+1 {
		t.Fatalf("SetWriteDeadline count=%d, want %d", got, w0+1)
	}
	if got := d.lastWrite(); !got.Equal(writeDL) {
		t.Fatalf("last write deadline=%v, want %v", got, writeDL)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetWriteDeadline: %v", err)
	}
	if got := d.lastWrite(); !got.IsZero() {
		t.Fatalf("cleared write deadline=%v, want zero", got)
	}

	both := time.Now().Add(700 * time.Millisecond)
	s0, r1, w1 := d.sets.Load(), d.readSets.Load(), d.writeSets.Load()
	if err := conn.SetDeadline(both); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	if d.sets.Load() != s0+1 || d.readSets.Load() != r1+1 || d.writeSets.Load() != w1+1 {
		t.Fatalf("SetDeadline counters: sets=%d/%d read=%d/%d write=%d/%d",
			d.sets.Load(), s0+1, d.readSets.Load(), r1+1, d.writeSets.Load(), w1+1)
	}
	if !d.lastRead().Equal(both) || !d.lastWrite().Equal(both) {
		t.Fatalf("SetDeadline last values read=%v write=%v, want %v", d.lastRead(), d.lastWrite(), both)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetDeadline: %v", err)
	}
	if !d.lastRead().IsZero() || !d.lastWrite().IsZero() {
		t.Fatalf("cleared deadlines read=%v write=%v, want zero", d.lastRead(), d.lastWrite())
	}
}

func p0scRequireGoroutinesBackTo(t *testing.T, base map[string]int) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		got := countClientGoroutines()
		return got["watchContext"] == base["watchContext"] &&
			got["reciveData"] == base["reciveData"] &&
			got["Heartbeat"] == base["Heartbeat"]
	}, "p0sc client goroutines did not exit within bound")
}

// p0scSyscallConn 包装真实 *net.TCPConn，显式实现 syscall.Conn。
type p0scSyscallConn struct {
	net.Conn
	tcp *net.TCPConn

	syscallCalls atomic.Int64
	writes       p0scWriteState
	deadlines    p0scDeadlineState

	closeCalls atomic.Int64
	closeOnce  sync.Once
	closeErr   error
}

var (
	_ net.Conn     = (*p0scSyscallConn)(nil)
	_ syscall.Conn = (*p0scSyscallConn)(nil)
)

func newP0scSyscallConn(raw net.Conn) *p0scSyscallConn {
	tcp, ok := raw.(*net.TCPConn)
	if !ok {
		panic(fmt.Sprintf("p0scSyscallConn requires *net.TCPConn, got %T", raw))
	}
	return &p0scSyscallConn{Conn: raw, tcp: tcp}
}

func (c *p0scSyscallConn) SyscallConn() (syscall.RawConn, error) {
	c.syscallCalls.Add(1)
	return c.tcp.SyscallConn()
}

func (c *p0scSyscallConn) Read(p []byte) (int, error) {
	return c.Conn.Read(p)
}

func (c *p0scSyscallConn) Write(p []byte) (int, error) {
	end := c.writes.begin()
	defer end()
	c.writes.calls.Add(1)
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.writes.bytes.Add(int64(n))
	}
	return n, err
}

func (c *p0scSyscallConn) Close() error {
	c.closeCalls.Add(1)
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

func (c *p0scSyscallConn) SetReadDeadline(t time.Time) error {
	c.deadlines.setRead(t)
	return c.Conn.SetReadDeadline(t)
}

func (c *p0scSyscallConn) SetWriteDeadline(t time.Time) error {
	c.deadlines.setWrite(t)
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0scSyscallConn) SetDeadline(t time.Time) error {
	c.deadlines.setBoth(t)
	return c.Conn.SetDeadline(t)
}

// p0scErrorFields 以字段形式保存 net.Error 语义，便于断言字段值。
type p0scErrorFields struct {
	Timeout   bool
	Temporary bool
	Err       error
}

// p0scProxyTimeoutError 是代理式 wrapper 返回的自定义 net.Error。
type p0scProxyTimeoutError struct {
	p0scErrorFields
	Op string
}

var _ net.Error = (*p0scProxyTimeoutError)(nil)

func (e *p0scProxyTimeoutError) Error() string {
	if e.Err == nil {
		return "p0sc proxy " + e.Op + " timeout"
	}
	return "p0sc proxy " + e.Op + " timeout: " + e.Err.Error()
}

func (e *p0scProxyTimeoutError) Timeout() bool { return e.p0scErrorFields.Timeout }

func (e *p0scProxyTimeoutError) Temporary() bool { return e.p0scErrorFields.Temporary }

func (e *p0scProxyTimeoutError) Unwrap() error { return e.p0scErrorFields.Err }

func newP0scProxyTimeoutError(op string) *p0scProxyTimeoutError {
	return &p0scProxyTimeoutError{
		Op: op,
		p0scErrorFields: p0scErrorFields{
			Timeout:   true,
			Temporary: true,
			Err:       os.ErrDeadlineExceeded,
		},
	}
}

func p0scRequireProxyCustomError(t *testing.T, err error, op string) *p0scProxyTimeoutError {
	t.Helper()
	var custom *p0scProxyTimeoutError
	if !errors.As(err, &custom) {
		t.Fatalf("%s error=%v (%T), want *p0scProxyTimeoutError", op, err, err)
	}
	var netErr net.Error = custom
	if !netErr.Timeout() || !netErr.Temporary() {
		t.Fatalf("%s net.Error Timeout=%v Temporary=%v, want both true",
			op, netErr.Timeout(), netErr.Temporary())
	}
	if custom.Err == nil {
		t.Fatalf("%s custom error Err field is nil", op)
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("%s error=%v does not unwrap to os.ErrDeadlineExceeded", op, err)
	}
	if custom.Error() == "" {
		t.Fatalf("%s custom error message is empty", op)
	}
	return custom
}

// p0scRequireProxyNetError 校验经过 gorilla websocket 归一化后的 net.Error 语义
// （gorilla 将底层 net.Error 转为 *websocket.netError，仅保留 Error/Timeout/Temporary）。
func p0scRequireProxyNetError(t *testing.T, err error, op string) {
	t.Helper()
	var netErr net.Error
	if !errors.As(err, &netErr) {
		t.Fatalf("%s error=%v (%T) does not implement net.Error", op, err, err)
	}
	if !netErr.Timeout() {
		t.Fatalf("%s net.Error Timeout=%v, want true", op, netErr.Timeout())
	}
	// gorilla 的 hideTempErr 会丢失 Temporary（保留 Timeout），底层自定义错误字段已单独校验。
	if !strings.Contains(err.Error(), "p0sc proxy") {
		t.Fatalf("%s error=%q does not retain custom proxy error message", op, err.Error())
	}
}

// p0scProxyConn 模拟中间盒：委托 Read/Write/Close/Set*Deadline，按需在 deadline 读/写时
// 返回带 Timeout/Temporary/Err 字段的自定义 net.Error。
type p0scProxyConn struct {
	net.Conn
	deadlines p0scDeadlineState

	readTimeoutArmed  atomic.Bool
	writeTimeoutArmed atomic.Bool
	readTimeouts      atomic.Int64
	writeTimeouts     atomic.Int64
	lastReadErr       atomic.Pointer[p0scProxyTimeoutError]
	lastWriteErr      atomic.Pointer[p0scProxyTimeoutError]

	closeCalls  atomic.Int64
	closeOnce   sync.Once
	closeErr    error
	closeSignal sync.Once
	closed      chan struct{}
}

var _ net.Conn = (*p0scProxyConn)(nil)

func newP0scProxyConn(conn net.Conn) *p0scProxyConn {
	return &p0scProxyConn{Conn: conn, closed: make(chan struct{})}
}

func (c *p0scProxyConn) armReadTimeout()  { c.readTimeoutArmed.Store(true) }
func (c *p0scProxyConn) armWriteTimeout() { c.writeTimeoutArmed.Store(true) }

func (c *p0scProxyConn) Read(p []byte) (int, error) {
	if c.readTimeoutArmed.Load() {
		c.readTimeouts.Add(1)
		err := newP0scProxyTimeoutError("read")
		c.lastReadErr.Store(err)
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *p0scProxyConn) Write(p []byte) (int, error) {
	if !c.writeTimeoutArmed.Load() {
		return c.Conn.Write(p)
	}
	dl := c.deadlines.lastWrite()
	if dl.IsZero() {
		return c.recordWriteTimeout()
	}
	wait := time.Until(dl)
	if wait <= 0 {
		return c.recordWriteTimeout()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return c.recordWriteTimeout()
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *p0scProxyConn) recordWriteTimeout() (int, error) {
	c.writeTimeouts.Add(1)
	err := newP0scProxyTimeoutError("write")
	c.lastWriteErr.Store(err)
	return 0, err
}

func (c *p0scProxyConn) Close() error {
	c.closeCalls.Add(1)
	c.closeSignal.Do(func() { close(c.closed) })
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

func (c *p0scProxyConn) SetReadDeadline(t time.Time) error {
	c.deadlines.setRead(t)
	return c.Conn.SetReadDeadline(t)
}

func (c *p0scProxyConn) SetWriteDeadline(t time.Time) error {
	c.deadlines.setWrite(t)
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0scProxyConn) SetDeadline(t time.Time) error {
	c.deadlines.setBoth(t)
	return c.Conn.SetDeadline(t)
}

// p0scMinimalConn 仅实现 net.Conn（不实现 syscall.Conn / CloseWrite 等可选接口）。
type p0scMinimalConn struct {
	net.Conn
	reads      atomic.Int64
	writes     atomic.Int64
	closeCalls atomic.Int64
	closeOnce  sync.Once
	closeErr   error
}

var _ net.Conn = (*p0scMinimalConn)(nil)

func newP0scMinimalConn(conn net.Conn) *p0scMinimalConn {
	return &p0scMinimalConn{Conn: conn}
}

func (c *p0scMinimalConn) Read(p []byte) (int, error) {
	c.reads.Add(1)
	return c.Conn.Read(p)
}

func (c *p0scMinimalConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func (c *p0scMinimalConn) Close() error {
	c.closeCalls.Add(1)
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

// p0scTLSConn 包装 *tls.Conn（tls.Conn 实现 net.Conn 但不实现 syscall.Conn）。
type p0scTLSConn struct {
	net.Conn
	tlsConn       *tls.Conn
	isSyscallConn bool
	writes        p0scWriteState
	deadlines     p0scDeadlineState
	closeCalls    atomic.Int64
	closeOnce     sync.Once
	closeErr      error
}

var _ net.Conn = (*p0scTLSConn)(nil)

func newP0scTLSConn(tc *tls.Conn) *p0scTLSConn {
	_, isSyscallConn := any(tc).(syscall.Conn)
	return &p0scTLSConn{Conn: tc, tlsConn: tc, isSyscallConn: isSyscallConn}
}

func (c *p0scTLSConn) Read(p []byte) (int, error) {
	return c.tlsConn.Read(p)
}

func (c *p0scTLSConn) Write(p []byte) (int, error) {
	end := c.writes.begin()
	defer end()
	c.writes.calls.Add(1)
	n, err := c.tlsConn.Write(p)
	if n > 0 {
		c.writes.bytes.Add(int64(n))
	}
	return n, err
}

func (c *p0scTLSConn) Close() error {
	c.closeCalls.Add(1)
	c.closeOnce.Do(func() { c.closeErr = c.tlsConn.Close() })
	return c.closeErr
}

func (c *p0scTLSConn) SetReadDeadline(t time.Time) error {
	c.deadlines.setRead(t)
	return c.tlsConn.SetReadDeadline(t)
}

func (c *p0scTLSConn) SetWriteDeadline(t time.Time) error {
	c.deadlines.setWrite(t)
	return c.tlsConn.SetWriteDeadline(t)
}

func (c *p0scTLSConn) SetDeadline(t time.Time) error {
	c.deadlines.setBoth(t)
	return c.tlsConn.SetDeadline(t)
}

func p0scInstallHandlers(client *ClientConnect, events chan<- string) {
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
}

func p0scStartClient(t *testing.T, srv *p0ccServer, client *ClientConnect, auth bool, authPayload []byte) {
	t.Helper()
	if auth {
		payload := append([]byte(nil), authPayload...)
		if err := client.SendAuthData(&payload); err != nil {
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
}

func p0scExchangeInboundAndControl(
	t *testing.T,
	srv *p0ccServer,
	serverConn *websocket.Conn,
	client *ClientConnect,
	events <-chan string,
	inboundType ws.ClientMessageType,
	prefix string,
) {
	t.Helper()
	inPayload := bytes.Repeat([]byte{0x10, 0x21, 0x32, 0x43}, 48)
	if err := serverConn.WriteMessage(websocket.BinaryMessage, p0ccRawFrame(inboundType, inPayload)); err != nil {
		t.Fatalf("server write inbound frame: %v", err)
	}
	p0ccRecvExact(t, events, prefix+" inbound data",
		fmt.Sprintf("bin:%d:%s", inboundType, string(inPayload)))

	srvPing := prefix + "-srv-ping"
	if err := serverConn.WriteControl(websocket.PingMessage, []byte(srvPing), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("server write ping: %v", err)
	}
	p0ccRecvExact(t, events, prefix+" inbound ping", "ping:"+srvPing)

	srvPong := prefix + "-srv-pong"
	if err := serverConn.WriteControl(websocket.PongMessage, []byte(srvPong), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("server write pong: %v", err)
	}
	p0ccRecvExact(t, events, prefix+" inbound pong", "pong:"+srvPong)

	cliPing := prefix + "-cli-ping"
	if err := client.Ping(cliPing); err != nil {
		t.Fatalf("client Ping: %v", err)
	}
	p0ccRecvExact(t, events, prefix+" client ping pong", "pong:"+cliPing)

	cliPong := prefix + "-cli-pong"
	if err := client.Pong(cliPong); err != nil {
		t.Fatalf("client Pong: %v", err)
	}
	p0ccRequireStringSet(t, srv.pongs, []string{srvPing, cliPong}, 2*time.Second)
}

func p0scSendOwnedSequential(
	t *testing.T,
	client *ClientConnect,
	prefix string,
	payloads []string,
	textPayload string,
) []string {
	t.Helper()
	var releases atomic.Int32
	total := len(payloads)
	if textPayload != "" {
		total++
	}
	out := make([]string, 0, len(payloads))
	for i, p := range payloads {
		p = fmt.Sprintf("%s-%d-%s", prefix, i, p)
		out = append(out, p)
		frame := p0ccRawFrame(connectBinaryType, []byte(p))
		if err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) }); err != nil {
			t.Fatalf("SendBytesOwned %q: %v", p, err)
		}
	}
	if textPayload != "" {
		textPayload = prefix + "-" + textPayload
		if err := client.SendTextOwned([]byte(textPayload), func() { releases.Add(1) }); err != nil {
			t.Fatalf("SendTextOwned: %v", err)
		}
	}
	waitFor(t, 2*time.Second, func() bool { return releases.Load() == int32(total) },
		"owned callbacks did not fire exactly once each")
	if err := p0WOSendOneHeartbeat(client); err != nil {
		t.Fatalf("explicit heartbeat: %v", err)
	}
	return out
}

func p0scSendOwnedBurst(t *testing.T, client *ClientConnect, prefix string, n int) []string {
	t.Helper()
	payloads := make([]string, n)
	releases := make([]atomic.Int32, n)
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		payloads[i] = fmt.Sprintf("%s-%d", prefix, i)
		go func(i int, payload string) {
			frame := p0ccRawFrame(connectBinaryType, []byte(payload))
			errCh <- client.SendBytesOwned(append([]byte(nil), frame...), func() { releases[i].Add(1) })
		}(i, payloads[i])
	}
	for i := 0; i < n; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("burst SendBytesOwned: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("burst SendBytesOwned did not complete")
		}
	}
	for i := 0; i < n; i++ {
		i := i
		waitFor(t, 2*time.Second, func() bool { return releases[i].Load() == 1 },
			fmt.Sprintf("burst %d owned callback not fired exactly once", i))
	}
	return payloads
}

func p0scRequireBurstSummary(
	t *testing.T,
	rec *p0WORecorder,
	wantPrefix []string,
	burstPayloads []string,
	desc string,
) {
	t.Helper()
	waitFor(t, 3*time.Second, func() bool {
		sum := p0ccSummarizeFrames(rec.snapshot())
		if len(sum) != len(wantPrefix)+len(burstPayloads) {
			return false
		}
		for i, want := range wantPrefix {
			if sum[i] != want {
				return false
			}
		}
		counts := make(map[string]int, len(sum))
		for _, s := range sum {
			counts[s]++
		}
		for _, p := range burstPayloads {
			if counts["bin:100:"+p] != 1 {
				return false
			}
		}
		return true
	}, desc)
}

func TestP0SyscallConnWrapperFlow(t *testing.T) {
	authPayload := []byte(`{"token":"p0sc-syscall-auth"}`)
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		for _, auth := range []bool{true, false} {
			mode := mode
			auth := auth
			name := mode + "/auth"
			if !auth {
				name = mode + "/no_auth"
			}
			t.Run(name, func(t *testing.T) {
				base := countClientGoroutines()
				srv := newP0ccServer(t, false)
				client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
					conf.NoAuth = !auth
					conf.WriteEngineMode = p0ccModeConfig(mode)
					conf.HeartbeatTime = time.Hour
					conf.WriteTimeout = 2 * time.Second
				}, func(raw net.Conn) net.Conn {
					return newP0scSyscallConn(raw)
				})
				sc := rawConn.(*p0scSyscallConn)

				if _, ok := any(sc).(syscall.Conn); !ok {
					t.Fatal("p0scSyscallConn does not satisfy syscall.Conn")
				}
				raw, err := sc.SyscallConn()
				if err != nil || raw == nil {
					t.Fatalf("SyscallConn() raw=%v err=%v", raw, err)
				}
				if got := sc.syscallCalls.Load(); got != 1 {
					t.Fatalf("SyscallConn calls=%d, want 1", got)
				}
				fdOK := false
				if err := raw.Control(func(fd uintptr) { fdOK = fd != ^uintptr(0) }); err != nil {
					t.Fatalf("raw.Control: %v", err)
				}
				if !fdOK {
					t.Fatal("raw.Control did not expose a valid file descriptor")
				}
				p0scCheckDeadlineDelegation(t, sc, &sc.deadlines)

				events := make(chan string, 64)
				p0scInstallHandlers(client, events)
				p0scStartClient(t, srv, client, auth, authPayload)
				serverConn := p0ccServerConn(t, srv)

				p0scExchangeInboundAndControl(t, srv, serverConn, client, events, 401, "p0sc-sys")

				outPayloads := []string{"out1", "out2"}
				textPayload := "text"
				wantSummary := make([]string, 0, 4)
				if auth {
					wantSummary = append(wantSummary, "auth:"+string(authPayload))
				}
				sentPayloads := p0scSendOwnedSequential(t, client, "p0sc-sys", outPayloads, textPayload)
				for _, p := range sentPayloads {
					wantSummary = append(wantSummary, "bin:100:"+p)
				}
				wantSummary = append(wantSummary, "text:p0sc-sys-text")
				p0ccRequireSummary(t, srv.rec, wantSummary, 2)

				burstPayloads := p0scSendOwnedBurst(t, client, "p0sc-sys-burst", 4)
				p0scRequireBurstSummary(t, srv.rec, wantSummary, burstPayloads,
					"server did not receive all syscall-conn burst frames")

				if got := sc.deadlines.writeSets.Load(); got <= 0 || sc.deadlines.lastWrite().IsZero() {
					t.Fatalf("syscall conn did not observe propagated write deadlines: sets=%d last=%v",
						got, sc.deadlines.lastWrite())
				}
				if sc.closeCalls.Load() != 0 {
					t.Fatal("syscall conn Close called before client Close")
				}
				p0scRequireNoConcurrentWrites(t, &sc.writes)

				closeErr1 := p0ccCloseBounded(t, client)
				closeErr2 := p0ccCloseBounded(t, client)
				p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
				p0ccWaitSettled(t, client)
				if got := client.GetStatus(); got != ws.CLOSED {
					t.Fatalf("client status=%v, want CLOSED", got)
				}
				if sc.closeCalls.Load() < 1 {
					t.Fatal("syscall conn Close was not called")
				}
				err = raw.Control(func(uintptr) {})
				if err == nil || !errors.Is(err, net.ErrClosed) {
					t.Fatalf("raw syscall conn after Close err=%v, want net.ErrClosed", err)
				}
				p0scRequireNoConcurrentWrites(t, &sc.writes)
				p0scRequireGoroutinesBackTo(t, base)
			})
		}
	}
}

func TestP0SyscallConnProxyCustomNetError(t *testing.T) {
	t.Run("write_timeout_legacy", func(t *testing.T) {
		p0scRunProxyWriteTimeoutCase(t, WriteEngineLegacy)
	})
	t.Run("write_timeout_single_writer", func(t *testing.T) {
		p0scRunProxyWriteTimeoutCase(t, WriteEngineSingleWriter)
	})
	t.Run("read_timeout_legacy", func(t *testing.T) {
		p0scRunProxyReadTimeoutCase(t, WriteEngineLegacy)
	})
	t.Run("read_timeout_single_writer", func(t *testing.T) {
		p0scRunProxyReadTimeoutCase(t, WriteEngineSingleWriter)
	})
}

func p0scRunProxyWriteTimeoutCase(t *testing.T, mode string) {
	t.Helper()
	const writeTimeout = 80 * time.Millisecond
	base := countClientGoroutines()
	srv := newP0ccServer(t, false)
	client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
		conf.NoAuth = true
		conf.WriteEngineMode = p0ccModeConfig(mode)
		conf.HeartbeatTime = time.Hour
		conf.WriteTimeout = writeTimeout
	}, func(raw net.Conn) net.Conn {
		return newP0scProxyConn(raw)
	})
	proxy := rawConn.(*p0scProxyConn)
	p0scCheckDeadlineDelegation(t, proxy, &proxy.deadlines)
	if err := client.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(srv.rec.snapshot(), ws.HEARTBEAT) >= 1
	}, "initial heartbeat not received by server")

	if got := proxy.deadlines.writeSets.Load(); got <= 0 || proxy.deadlines.lastWrite().IsZero() {
		t.Fatalf("client writes did not propagate SetWriteDeadline: sets=%d last=%v",
			got, proxy.deadlines.lastWrite())
	}
	writeBeforeArm := proxy.deadlines.writeSets.Load()
	proxy.armWriteTimeout()

	var releases atomic.Int32
	frame := p0ccRawFrame(connectBinaryType, []byte("p0sc-proxy-write-timeout"))
	start := time.Now()
	err := client.SendBytesOwned(append([]byte(nil), frame...), func() { releases.Add(1) })
	if err == nil {
		t.Fatal("SendBytesOwned succeeded despite injected proxy write timeout")
	}
	p0scRequireProxyNetError(t, err, "write")
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("write timeout took %v, want bounded", elapsed)
	}
	waitFor(t, 2*time.Second, func() bool { return releases.Load() == 1 },
		"owned callback not fired exactly once after proxy timeout")
	if got := releases.Load(); got != 1 {
		t.Fatalf("owned callbacks=%d, want 1", got)
	}
	if got := proxy.writeTimeouts.Load(); got != 1 {
		t.Fatalf("proxy write timeouts=%d, want 1", got)
	}
	if lastErr := proxy.lastWriteErr.Load(); lastErr == nil {
		t.Fatal("proxy last write error not recorded")
	} else {
		p0scRequireProxyCustomError(t, lastErr, "recorded write")
	}
	if got := proxy.deadlines.writeSets.Load(); got <= writeBeforeArm {
		t.Fatalf("write deadline was not refreshed for timed-out write: calls=%d before=%d", got, writeBeforeArm)
	}
	if dl := proxy.deadlines.lastWrite(); !dl.After(start) {
		t.Fatalf("write deadline=%v was not set after timeout arm time %v", dl, start)
	}

	if mode == WriteEngineSingleWriter {
		waitFor(t, 2*time.Second, func() bool {
			return client.GetStatus() == ws.CLOSED
		}, "single_writer did not converge to CLOSED after proxy write timeout")
		closeErr1 := p0ccCloseBounded(t, client)
		if closeErr1 == nil {
			t.Fatal("single_writer Close returned nil after proxy write timeout")
		}
		p0scRequireProxyNetError(t, closeErr1, "single_writer close")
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
	if proxy.closeCalls.Load() < 1 {
		t.Fatal("proxy conn Close was not called")
	}
	p0scRequireGoroutinesBackTo(t, base)
	if err := client.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("post-close SendBytes err=%v, want ErrClientClosed", err)
	}
}

func p0scRunProxyReadTimeoutCase(t *testing.T, mode string) {
	t.Helper()
	base := countClientGoroutines()
	srv := newP0ccServer(t, false)
	client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
		conf.NoAuth = true
		conf.WriteEngineMode = p0ccModeConfig(mode)
		conf.HeartbeatTime = time.Hour
		conf.WriteTimeout = 2 * time.Second
	}, func(raw net.Conn) net.Conn {
		return newP0scProxyConn(raw)
	})
	proxy := rawConn.(*p0scProxyConn)
	p0scCheckDeadlineDelegation(t, proxy, &proxy.deadlines)
	proxy.armReadTimeout()
	if err := client.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return client.GetStatus() == ws.CLOSED
	}, "client did not converge to CLOSED after proxy read timeout")
	waitFor(t, 2*time.Second, func() bool {
		return proxy.readTimeouts.Load() >= 1
	}, "proxy read timeout was not observed")
	if lastErr := proxy.lastReadErr.Load(); lastErr == nil {
		t.Fatal("proxy last read error not recorded")
	} else {
		p0scRequireProxyCustomError(t, lastErr, "recorded read")
	}
	closeErr1 := p0ccCloseBounded(t, client)
	closeErr2 := p0ccCloseBounded(t, client)
	p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
	p0ccWaitSettled(t, client)
	if proxy.closeCalls.Load() < 1 {
		t.Fatal("proxy conn Close was not called after read timeout")
	}
	if got := client.GetStatus(); got != ws.CLOSED {
		t.Fatalf("client status=%v, want CLOSED", got)
	}
	p0scRequireGoroutinesBackTo(t, base)
}

func TestP0SyscallConnPartialOptionalInterfaces(t *testing.T) {
	authPayload := []byte(`{"token":"p0sc-minimal-auth"}`)
	type p0scCloseWriter interface {
		CloseWrite() error
	}
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			base := countClientGoroutines()
			srv := newP0ccServer(t, false)
			client, rawConn := p0ccDialCustom(t, srv.wsURL, func(conf *ClientConfig) {
				conf.NoAuth = false
				conf.WriteEngineMode = p0ccModeConfig(mode)
				conf.HeartbeatTime = time.Hour
				conf.WriteTimeout = 2 * time.Second
			}, func(raw net.Conn) net.Conn {
				return newP0scMinimalConn(raw)
			})
			mc := rawConn.(*p0scMinimalConn)
			if _, ok := mc.Conn.(*net.TCPConn); !ok {
				t.Fatalf("underlying conn type=%T, want *net.TCPConn", mc.Conn)
			}
			if _, ok := any(mc).(syscall.Conn); ok {
				t.Fatal("p0scMinimalConn unexpectedly satisfies syscall.Conn")
			}
			if _, ok := any(mc).(p0scCloseWriter); ok {
				t.Fatal("p0scMinimalConn unexpectedly satisfies CloseWrite()")
			}

			events := make(chan string, 64)
			p0scInstallHandlers(client, events)
			p0scStartClient(t, srv, client, true, authPayload)
			serverConn := p0ccServerConn(t, srv)

			p0scExchangeInboundAndControl(t, srv, serverConn, client, events, 501, "p0sc-min")

			outPayloads := p0scSendOwnedSequential(t, client, "p0sc-min", []string{"out"}, "text")
			wantSummary := []string{
				"auth:" + string(authPayload),
				"bin:100:" + outPayloads[0],
				"text:p0sc-min-text",
			}
			p0ccRequireSummary(t, srv.rec, wantSummary, 2)

			if mc.reads.Load() <= 0 || mc.writes.Load() <= 0 {
				t.Fatalf("minimal conn did not observe read/write: reads=%d writes=%d",
					mc.reads.Load(), mc.writes.Load())
			}
			if mc.closeCalls.Load() != 0 {
				t.Fatal("minimal conn Close called before client Close")
			}
			closeErr1 := p0ccCloseBounded(t, client)
			closeErr2 := p0ccCloseBounded(t, client)
			p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
			p0ccWaitSettled(t, client)
			if got := client.GetStatus(); got != ws.CLOSED {
				t.Fatalf("client status=%v, want CLOSED", got)
			}
			if mc.closeCalls.Load() < 1 {
				t.Fatal("minimal conn Close was not called")
			}
			p0scRequireGoroutinesBackTo(t, base)
		})
	}
}

func p0scDialPreTLS(
	t *testing.T,
	srv *p0ccServer,
	configure func(*ClientConfig),
) (*ClientConnect, *p0scTLSConn) {
	t.Helper()
	certPool, serverName := serverCertPool(t, srv.srv)
	var mu sync.Mutex
	var captured *p0scTLSConn
	dialer := &websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			tc := tls.Client(raw, &tls.Config{RootCAs: certPool, ServerName: serverName})
			if err := tc.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			wrapped := newP0scTLSConn(tc)
			mu.Lock()
			captured = wrapped
			mu.Unlock()
			return wrapped, nil
		},
	}
	conf := &ClientConfig{
		// ws:// 配合 NetDialContext 内已建立的 TLS 连接，避免 gorilla 再次包裹 TLS。
		ConnectUrl:      "ws://" + srv.addr,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    2 * time.Second,
		ProtocolVersion: "v1",
		Logger:          p0WireDiscardLogger(),
		Dialer:          dialer,
	}
	if configure != nil {
		configure(conf)
	}
	client, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial pre-TLS wrapped client: %v", err)
	}
	mu.Lock()
	w := captured
	mu.Unlock()
	if w == nil {
		t.Fatal("pre-TLS conn wrapper was not installed by dialer")
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, w
}

func TestP0SyscallConnTLSWrapperFlow(t *testing.T) {
	authPayload := []byte(`{"token":"p0sc-tls-auth"}`)
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			base := countClientGoroutines()
			srv := newP0ccServer(t, true)
			client, tlsConn := p0scDialPreTLS(t, srv, func(conf *ClientConfig) {
				conf.NoAuth = false
				conf.WriteEngineMode = p0ccModeConfig(mode)
				conf.HeartbeatTime = time.Hour
				conf.WriteTimeout = 2 * time.Second
			})
			if tlsConn.tlsConn == nil {
				t.Fatal("TLS wrapper does not wrap *tls.Conn")
			}
			if tlsConn.isSyscallConn {
				t.Fatal("tls.Conn unexpectedly satisfies syscall.Conn")
			}
			if _, ok := any(tlsConn.tlsConn).(syscall.Conn); ok {
				t.Fatal("underlying *tls.Conn unexpectedly satisfies syscall.Conn")
			}
			p0scCheckDeadlineDelegation(t, tlsConn, &tlsConn.deadlines)

			events := make(chan string, 64)
			p0scInstallHandlers(client, events)
			p0scStartClient(t, srv, client, true, authPayload)
			serverConn := p0ccServerConn(t, srv)

			p0scExchangeInboundAndControl(t, srv, serverConn, client, events, 601, "p0sc-tls")

			outPayloads := p0scSendOwnedSequential(t, client, "p0sc-tls", []string{"out1", "out2"}, "text")
			wantSummary := []string{"auth:" + string(authPayload)}
			for _, p := range outPayloads {
				wantSummary = append(wantSummary, "bin:100:"+p)
			}
			wantSummary = append(wantSummary, "text:p0sc-tls-text")
			p0ccRequireSummary(t, srv.rec, wantSummary, 2)

			burstPayloads := p0scSendOwnedBurst(t, client, "p0sc-tls-burst", 4)
			p0scRequireBurstSummary(t, srv.rec, wantSummary, burstPayloads,
				"server did not receive all TLS-wrapper burst frames")

			if got := tlsConn.deadlines.writeSets.Load(); got <= 0 || tlsConn.deadlines.lastWrite().IsZero() {
				t.Fatalf("TLS conn did not observe propagated write deadlines: sets=%d last=%v",
					got, tlsConn.deadlines.lastWrite())
			}
			if tlsConn.closeCalls.Load() != 0 {
				t.Fatal("TLS conn Close called before client Close")
			}
			p0scRequireNoConcurrentWrites(t, &tlsConn.writes)

			closeErr1 := p0ccCloseBounded(t, client)
			closeErr2 := p0ccCloseBounded(t, client)
			p0ccRequireCloseIdempotent(t, closeErr1, closeErr2)
			p0ccWaitSettled(t, client)
			if got := client.GetStatus(); got != ws.CLOSED {
				t.Fatalf("client status=%v, want CLOSED", got)
			}
			if tlsConn.closeCalls.Load() < 1 {
				t.Fatal("TLS conn Close was not called")
			}
			p0scRequireNoConcurrentWrites(t, &tlsConn.writes)
			p0scRequireGoroutinesBackTo(t, base)
		})
	}
}
