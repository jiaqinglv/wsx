//go:build ws_faultinject

package connect

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// p0pt 前缀用于本文件的 payload 尺寸/写超时/对端关闭组合测试辅助，
// 避免与其他 p0 故障注入测试冲突。

// p0ptPayloadSizes 覆盖协议帧头、WebSocket 长度字段（<=125 / 126+）与常见尺寸边界。
// 0 对数据帧有效（仅 4 字节协议类型头）；AUTH 空 payload 由 SendAuthData 语义视为无认证，
// 不产生 AUTH 帧，因此 AUTH sweep 显式跳过 0 并在日志中说明。
var p0ptPayloadSizes = []int{
	0, 1, 2, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64,
	127, 128, 255, 256, 512, 1024,
}

type p0ptMatrix struct {
	useTLS bool
	mode   string
}

func p0ptMatrices() []p0ptMatrix {
	out := make([]p0ptMatrix, 0, 4)
	for _, useTLS := range []bool{false, true} {
		for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
			out = append(out, p0ptMatrix{useTLS: useTLS, mode: mode})
		}
	}
	return out
}

func (m p0ptMatrix) name() string {
	scheme := "ws"
	if m.useTLS {
		scheme = "tls"
	}
	return scheme + "_" + m.mode
}

func p0ptPayload(size int, seed byte) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(int(seed) + i*37)
	}
	return p
}

// p0ptOffsets 返回代表性短写偏移：0、len/2、len-1（去重并保序）。
func p0ptOffsets(writeBytes int64) []int {
	n := int(writeBytes)
	if n <= 1 {
		return []int{0}
	}
	raw := []int{0, n / 2, n - 1}
	seen := make(map[int]bool, len(raw))
	out := make([]int, 0, len(raw))
	for _, off := range raw {
		if seen[off] {
			continue
		}
		seen[off] = true
		out = append(out, off)
	}
	return out
}

// p0ptStartAndWaitInitialHeartbeat 启动客户端并等待初始心跳既被服务端接收，也被底层
// wrapper 统计完成入账（避免服务端先收到字节、wrapper 尚未累加字节的竞态）。
func p0ptStartAndWaitInitialHeartbeat(t *testing.T, c *ClientConnect, recv <-chan asyncRecvFrame, statsFn func() p0WriteCounters) p0WriteCounters {
	t.Helper()
	beforeStart := statsFn()
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	waitFor(t, 2*time.Second, func() bool {
		s := statsFn()
		return s.calls == beforeStart.calls+1 && s.bytes > beforeStart.bytes
	}, "initial heartbeat write not recorded in wrapper stats")
	return statsFn()
}

type p0ptWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

// p0ptCalibrateDataWrite 成功发送目标数据帧并记录 p0ShortWriteConn 观察到的帧写/关闭写统计。
func p0ptCalibrateDataWrite(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0ptMatrix, frame []byte) p0ptWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0ptStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
	var released atomic.Int32
	if err := c.SendBytesOwned(append([]byte(nil), frame...), func() { released.Add(1) }); err != nil {
		t.Fatalf("calibrate data write: %v", err)
	}
	if got := released.Load(); got != 1 {
		t.Fatalf("calibrate owned release calls = %d, want 1", got)
	}
	afterSend := wrapper.stats()
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("calibrate data Close: %v", err)
	}
	p0WaitSettled(t, c)
	afterClose := wrapper.stats()
	return p0ptWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

// p0ptCalibrateAuthWrite 参考 p0swCalibrateWrite：AUTH 校准不调用 Start，避免成功 AUTH 后
// 初始心跳与写入统计窗口竞争。
func p0ptCalibrateAuthWrite(t *testing.T, rawURL string, m p0ptMatrix, token []byte) p0ptWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := wrapper.stats()
	tok := append([]byte(nil), token...)
	if err := c.SendAuthData(&tok); err != nil {
		t.Fatalf("calibrate AUTH write: %v", err)
	}
	afterSend := wrapper.stats()
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("calibrate AUTH Close: %v", err)
	}
	p0WaitSettled(t, c)
	afterClose := wrapper.stats()
	return p0ptWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0ptRunDataShortWrite(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0ptMatrix, off int, prof p0ptWriteProfile, frame []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0ptStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)

	wrapper.armNextShortWrite(off, io.ErrShortWrite)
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
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("SendBytesOwned err = %v, want io.ErrShortWrite", err)
	}
	p0WaitSignal(t, released, "owned release callback not called after short write")
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls = %d, want 1", got)
	}

	after := wrapper.stats()
	if m.mode == WriteEngineSingleWriter {
		if after.calls < base.calls+1 || after.bytes < base.bytes+int64(off) {
			t.Fatalf("injected write not observed: base=%+v after=%+v off=%d", base, after, off)
		}
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after short write")
		after = wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if after.calls != wantCalls || after.bytes != wantBytes {
			t.Fatalf("single_writer write stats = %+v, want calls=%d bytes=%d", after, wantCalls, wantBytes)
		}
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("subsequent SendBytes err = %v, want ErrClientClosed", err)
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
		}
		closeErr := p0CloseBounded(t, c)
		if closeErr == nil || !errors.Is(closeErr, io.ErrShortWrite) {
			t.Fatalf("single_writer Close err = %v, want injected short write error", closeErr)
		}
		p0WaitSettled(t, c)
		if got := wrapper.stats(); got != after {
			t.Fatalf("single_writer writes after settle = %+v, want %+v", got, after)
		}
	} else {
		if got := c.GetStatus(); got != ws.CONNECTED {
			t.Fatalf("legacy status = %v, want CONNECTED after sync write failure", got)
		}
		if after.calls != base.calls+1 {
			t.Fatalf("write calls after short write = %d, want %d", after.calls, base.calls+1)
		}
		if want := base.bytes + int64(off); after.bytes != want {
			t.Fatalf("write bytes after short write = %d, want %d", after.bytes, want)
		}
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); err == nil || !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("legacy subsequent SendBytes err = %v, want sticky io.ErrShortWrite", err)
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("legacy subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
		}
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("legacy Close err = %v", err)
		}
		p0WaitSettled(t, c)
		p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
		wantSettled := p0WriteCounters{
			calls: after.calls + prof.closeCalls,
			bytes: after.bytes + prof.closeBytes,
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("legacy writes after settle = %+v, want %+v", got, wantSettled)
		}
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("legacy post-close SendBytes reached conn: %+v -> %+v", wantSettled, got)
		}
	}
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls after settle = %d, want 1", got)
	}
}

func p0ptRunAuthShortWrite(t *testing.T, rawURL string, m p0ptMatrix, off int, prof p0ptWriteProfile, token []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	base := wrapper.stats()

	tok := append([]byte(nil), token...)
	wrapper.armNextShortWrite(off, io.ErrShortWrite)
	authErr := c.SendAuthData(&tok)
	if authErr == nil {
		t.Fatal("SendAuthData succeeded after injected short write")
	}
	if !errors.Is(authErr, io.ErrShortWrite) {
		t.Fatalf("SendAuthData err = %v, want io.ErrShortWrite", authErr)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatal("failed AUTH marked auth ready")
	}
	data := connectCovRawFrame(connectBinaryType, p0ptPayload(16, 0x23))
	if m.mode == WriteEngineSingleWriter {
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH short write")
		afterAuth := wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if afterAuth.calls != wantCalls || afterAuth.bytes != wantBytes {
			t.Fatalf("AUTH write stats = %+v, want calls=%d bytes=%d", afterAuth, wantCalls, wantBytes)
		}
		if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("post-auth-failure SendBytes err = %v, want ErrClientClosed", err)
		}
		if c.isAuth() || c.IsAuthenticated() {
			t.Fatal("auth became ready after failed AUTH follow-up data")
		}
		afterData := wrapper.stats()
		if afterData != afterAuth {
			t.Fatalf("data reached conn after AUTH failure: %+v -> %+v", afterAuth, afterData)
		}
		closeErr := p0CloseBounded(t, c)
		p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after explicit Close")
		p0WaitSettled(t, c)
		if closeErr == nil || !errors.Is(closeErr, io.ErrShortWrite) {
			t.Fatalf("single_writer Close err = %v, want injected AUTH error", closeErr)
		}
		if got := wrapper.stats(); got != afterAuth {
			t.Fatalf("writes after settle = %+v, want %+v", got, afterAuth)
		}
		if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
		}
		if got := wrapper.stats(); got != afterAuth {
			t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", afterAuth, got)
		}
		return
	}

	if got := c.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("legacy status = %v, want CONNECTED after AUTH write failure", got)
	}
	afterAuth := wrapper.stats()
	if afterAuth.calls != base.calls+1 {
		t.Fatalf("AUTH write calls = %d, want %d", afterAuth.calls, base.calls+1)
	}
	if want := base.bytes + int64(off); afterAuth.bytes != want {
		t.Fatalf("AUTH write bytes = %d, want %d", afterAuth.bytes, want)
	}
	if err := c.SendBytes(&data); err == nil || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("legacy post-auth-failure SendBytes err = %v, want sticky io.ErrShortWrite", err)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatal("auth became ready after failed AUTH follow-up data")
	}
	if got := wrapper.stats(); got != afterAuth {
		t.Fatalf("data reached conn after AUTH failure: %+v -> %+v", afterAuth, got)
	}
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("legacy Close err = %v", err)
	}
	p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after explicit Close")
	p0WaitSettled(t, c)
	wantSettled := p0WriteCounters{
		calls: afterAuth.calls + prof.closeCalls,
		bytes: afterAuth.bytes + prof.closeBytes,
	}
	if got := wrapper.stats(); got != wantSettled {
		t.Fatalf("writes after settle = %+v, want %+v", got, wantSettled)
	}
	if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
	}
	if got := wrapper.stats(); got != wantSettled {
		t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", wantSettled, got)
	}
}

// TestP0PayloadTimeoutShortWriteDataSweep 对数据帧 payload 长度边界做短写偏移 sweep：
// 每个 payload 长度在 ws/tls × legacy/single_writer 下选择代表性 wrapper 写偏移
// （0、len/2、len-1），断言错误传播、收敛、owned 回调恰好一次与无额外写。
func TestP0PayloadTimeoutShortWriteDataSweep(t *testing.T) {
	for _, m := range p0ptMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			rawURL, recv := p0swNewRecvServer(t, m.useTLS)
			for _, size := range p0ptPayloadSizes {
				size := size
				frame := connectCovRawFrame(connectBinaryType, p0ptPayload(size, 0x31))
				prof := p0ptCalibrateDataWrite(t, rawURL, recv, m, frame)
				if prof.writeCalls != 1 {
					t.Fatalf("size=%d: calibrated data write calls = %d, want 1", size, prof.writeCalls)
				}
				if prof.writeBytes <= 0 {
					t.Fatalf("size=%d: calibrated data write bytes = %d, want > 0", size, prof.writeBytes)
				}
				offsets := p0ptOffsets(prof.writeBytes)
				t.Logf("data matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d closeCalls=%d closeBytes=%d offsets=%v",
					m.name(), size, len(frame), prof.writeBytes, prof.closeCalls, prof.closeBytes, offsets)
				for _, off := range offsets {
					off := off
					t.Run(fmt.Sprintf("size_%04d/off_%04d", size, off), func(t *testing.T) {
						p0ptRunDataShortWrite(t, rawURL, recv, m, off, prof, frame)
					})
				}
			}
		})
	}
}

// TestP0PayloadTimeoutShortWriteAuthSweep 对 AUTH 帧 payload 长度边界做短写偏移 sweep。
// payload=0 不可行：SendAuthData(nil/空) 按契约走无认证就绪且不发 AUTH 帧，因此跳过。
func TestP0PayloadTimeoutShortWriteAuthSweep(t *testing.T) {
	for _, m := range p0ptMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			rawURL, _ := p0swNewRecvServer(t, m.useTLS)
			for _, size := range p0ptPayloadSizes {
				if size == 0 {
					t.Logf("AUTH matrix=%s payloadSize=0 skipped: SendAuthData treats nil/empty payload as no-auth and emits no frame", m.name())
					continue
				}
				size := size
				token := p0ptPayload(size, 0x32)
				prof := p0ptCalibrateAuthWrite(t, rawURL, m, token)
				if prof.writeCalls != 1 {
					t.Fatalf("size=%d: calibrated AUTH write calls = %d, want 1", size, prof.writeCalls)
				}
				if prof.writeBytes <= 0 {
					t.Fatalf("size=%d: calibrated AUTH write bytes = %d, want > 0", size, prof.writeBytes)
				}
				offsets := p0ptOffsets(prof.writeBytes)
				frameLen := 4 + size
				t.Logf("auth matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d closeCalls=%d closeBytes=%d offsets=%v",
					m.name(), size, frameLen, prof.writeBytes, prof.closeCalls, prof.closeBytes, offsets)
				for _, off := range offsets {
					off := off
					t.Run(fmt.Sprintf("size_%04d/off_%04d", size, off), func(t *testing.T) {
						p0ptRunAuthShortWrite(t, rawURL, m, off, prof, token)
					})
				}
			}
		})
	}
}

// p0ptTimeoutConn 在武装的下一次 Write 上按 SetWriteDeadline 记录的 deadline 阻塞，
// 到期返回 os.ErrDeadlineExceeded（保持 net.Error.Timeout()==true）。
type p0ptTimeoutConn struct {
	net.Conn

	writeCalls atomic.Int64
	writeBytes atomic.Int64

	mu       sync.Mutex
	armed    bool
	failCall int64

	deadlineMu        sync.Mutex
	lastWriteDeadline time.Time
	deadlineCalls     int64

	entered   chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newP0ptTimeoutConn(conn net.Conn) *p0ptTimeoutConn {
	return &p0ptTimeoutConn{
		Conn:    conn,
		entered: make(chan struct{}, 4),
		closed:  make(chan struct{}),
	}
}

func (c *p0ptTimeoutConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.lastWriteDeadline = t
	c.deadlineCalls++
	c.deadlineMu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0ptTimeoutConn) Write(p []byte) (int, error) {
	call := c.writeCalls.Add(1)
	c.mu.Lock()
	fail := c.armed && call == c.failCall
	c.mu.Unlock()
	if !fail {
		n, err := c.Conn.Write(p)
		c.writeBytes.Add(int64(n))
		return n, err
	}
	select {
	case c.entered <- struct{}{}:
	default:
	}
	c.deadlineMu.Lock()
	dl := c.lastWriteDeadline
	c.deadlineMu.Unlock()
	if dl.IsZero() {
		return 0, os.ErrDeadlineExceeded
	}
	timer := time.NewTimer(time.Until(dl))
	defer timer.Stop()
	select {
	case <-timer.C:
		return 0, os.ErrDeadlineExceeded
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *p0ptTimeoutConn) armNextWriteDeadline() int64 {
	call := c.writeCalls.Load() + 1
	c.mu.Lock()
	c.armed = true
	c.failCall = call
	c.mu.Unlock()
	return call
}

func (c *p0ptTimeoutConn) stats() p0WriteCounters {
	return p0WriteCounters{calls: c.writeCalls.Load(), bytes: c.writeBytes.Load()}
}

func (c *p0ptTimeoutConn) deadlineSnapshot() (time.Time, int64) {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	return c.lastWriteDeadline, c.deadlineCalls
}

func (c *p0ptTimeoutConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func p0ptDialTimeoutClient(t *testing.T, rawURL string, conf *ClientConfig, useTLS bool) (*ClientConnect, *p0ptTimeoutConn) {
	t.Helper()
	var wrapper *p0ptTimeoutConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			w := newP0ptTimeoutConn(raw)
			wrapper = w
			return w, nil
		},
	}
	if useTLS {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 本地测试服务端证书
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
		t.Fatalf("p0pt timeout dial (%s tls=%v): %v", rawURL, useTLS, err)
	}
	if wrapper == nil {
		t.Fatal("p0pt timeout wrapper not installed by dialer")
	}
	t.Cleanup(func() { _ = wrapper.Close() })
	return c, wrapper
}

func p0ptAssertTimeoutErr(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got nil error, want write timeout", what)
	}
	// gorilla/websocket 通过 hideTempErr 将底层 timeout 错误规范化为实现
	// net.Error 且 Timeout()==true 的 "i/o timeout"，不再保留 os.ErrDeadlineExceeded
	// 的 errors.Is 链，因此这里断言公开可观察的 timeout net.Error 语义。
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("%s: err=%v, want net.Error with Timeout()==true", what, err)
	}
}

// p0ptCalibrateCloseWrites 测量同矩阵下一次显式 Close 的底层写次数/字节（TLS 下为 close_notify）。
func p0ptCalibrateCloseWrites(t *testing.T, rawURL string, m p0ptMatrix) p0WriteCounters {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := wrapper.stats()
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("calibrate close Close: %v", err)
	}
	p0WaitSettled(t, c)
	after := wrapper.stats()
	return p0WriteCounters{calls: after.calls - base.calls, bytes: after.bytes - base.bytes}
}

// TestP0PayloadTimeoutWriteTimeoutData 验证数据帧写超时：错误暴露、owned 回调一次、
// 无后续数据写、按 legacy/single_writer 生产语义收敛并有界清理。
func TestP0PayloadTimeoutWriteTimeoutData(t *testing.T) {
	const writeTimeout = 50 * time.Millisecond
	for _, m := range p0ptMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			rawURL, recv := p0swNewRecvServer(t, m.useTLS)
			closeProf := p0ptCalibrateCloseWrites(t, rawURL, m)
			c, wrapper := p0ptDialTimeoutClient(t, rawURL, &ClientConfig{
				HeartbeatTime:   time.Hour,
				NoAuth:          true,
				WriteEngineMode: m.mode,
				WriteTimeout:    writeTimeout,
			}, m.useTLS)
			base := p0ptStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
			wrapper.armNextWriteDeadline()
			beforeSend := time.Now()

			frame := connectCovRawFrame(connectBinaryType, p0ptPayload(32, 0x41))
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
			case <-wrapper.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("armed data write did not enter timeout wrapper")
			}
			select {
			case err := <-sendDone:
				t.Fatalf("SendBytesOwned returned before write deadline: %v", err)
			default:
			}
			dl, calls := wrapper.deadlineSnapshot()
			if dl.IsZero() || calls == 0 {
				t.Fatal("write deadline was not set on blocking write")
			}
			if d := dl.Sub(beforeSend); d <= 0 || d > writeTimeout+time.Second {
				t.Fatalf("write deadline delta = %v, want in (0, %v]", d, writeTimeout+time.Second)
			}
			var sendErr error
			select {
			case sendErr = <-sendDone:
			case <-time.After(2 * time.Second):
				t.Fatal("SendBytesOwned did not return after write deadline")
			}
			p0ptAssertTimeoutErr(t, sendErr, "data SendBytesOwned")
			p0WaitSignal(t, released, "owned release callback not called after write timeout")
			if got := releaseCalls.Load(); got != 1 {
				t.Fatalf("owned release calls = %d, want 1", got)
			}
			if m.mode == WriteEngineSingleWriter {
				p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after write timeout")
				after := wrapper.stats()
				// 数据帧写超时不得写出数据字节；single_writer 失败收敛会关闭连接，
				// TLS 下按 closeProf（close_notify）计入底层关闭写。
				wantCalls := base.calls + 1 + closeProf.calls
				wantBytes := base.bytes + closeProf.bytes
				if after.calls != wantCalls || after.bytes != wantBytes {
					t.Fatalf("write timeout stats = %+v, base=%+v closeProf=%+v; want calls=%d bytes=%d", after, base, closeProf, wantCalls, wantBytes)
				}
				t.Logf("data timeout matrix=%s payloadSize=32 base=%+v after=%+v closeProf=%+v", m.name(), base, after, closeProf)
				closeErr := p0CloseBounded(t, c)
				if closeErr == nil {
					t.Fatal("single_writer Close err = nil, want timeout fatal error")
				}
				p0ptAssertTimeoutErr(t, closeErr, "single_writer Close")
				p0WaitSettled(t, c)
				subBase := wrapper.stats()
				if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("subsequent SendBytes err = %v, want ErrClientClosed", err)
				}
				if got := wrapper.stats(); got != subBase {
					t.Fatalf("subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
				}
			} else {
				after := wrapper.stats()
				if after.calls != base.calls+1 || after.bytes != base.bytes {
					t.Fatalf("write timeout stats = %+v, base=%+v; want calls=%d bytes=%d", after, base, base.calls+1, base.bytes)
				}
				t.Logf("data timeout matrix=%s payloadSize=32 base=%+v after=%+v", m.name(), base, after)
				if got := c.GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy status = %v, want CONNECTED after sync write timeout", got)
				}
				subBase := wrapper.stats()
				if err := c.SendBytes(&frame); err == nil {
					t.Fatal("legacy subsequent SendBytes succeeded after write timeout")
				} else {
					p0ptAssertTimeoutErr(t, err, "legacy subsequent SendBytes")
				}
				if got := wrapper.stats(); got != subBase {
					t.Fatalf("legacy subsequent SendBytes reached conn: %+v -> %+v", subBase, got)
				}
				if err := p0CloseBounded(t, c); err != nil {
					t.Fatalf("legacy Close err = %v", err)
				}
				p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
				p0WaitSettled(t, c)
				postBase := wrapper.stats()
				if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
				}
				if got := wrapper.stats(); got != postBase {
					t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", postBase, got)
				}
			}
			if got := releaseCalls.Load(); got != 1 {
				t.Fatalf("owned release calls after settle = %d, want 1", got)
			}
		})
	}
}

// TestP0PayloadTimeoutWriteTimeoutAuth 验证 AUTH 帧写超时：错误暴露、AUTH 不置就绪、
// 无后续数据写、按生产语义收敛并有界清理。
func TestP0PayloadTimeoutWriteTimeoutAuth(t *testing.T) {
	const writeTimeout = 50 * time.Millisecond
	for _, m := range p0ptMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			rawURL, _ := p0swNewRecvServer(t, m.useTLS)
			closeProf := p0ptCalibrateCloseWrites(t, rawURL, m)
			c, wrapper := p0ptDialTimeoutClient(t, rawURL, &ClientConfig{
				HeartbeatTime:   time.Hour,
				WriteEngineMode: m.mode,
				WriteTimeout:    writeTimeout,
			}, m.useTLS)
			if err := c.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			base := wrapper.stats()
			wrapper.armNextWriteDeadline()
			beforeSend := time.Now()

			token := p0ptPayload(16, 0x42)
			sendDone := make(chan error, 1)
			go func() { sendDone <- c.SendAuthData(&token) }()
			select {
			case <-wrapper.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("armed AUTH write did not enter timeout wrapper")
			}
			select {
			case err := <-sendDone:
				t.Fatalf("SendAuthData returned before write deadline: %v", err)
			default:
			}
			dl, calls := wrapper.deadlineSnapshot()
			if dl.IsZero() || calls == 0 {
				t.Fatal("AUTH write deadline was not set on blocking write")
			}
			if d := dl.Sub(beforeSend); d <= 0 || d > writeTimeout+time.Second {
				t.Fatalf("AUTH write deadline delta = %v, want in (0, %v]", d, writeTimeout+time.Second)
			}
			var authErr error
			select {
			case authErr = <-sendDone:
			case <-time.After(2 * time.Second):
				t.Fatal("SendAuthData did not return after write deadline")
			}
			p0ptAssertTimeoutErr(t, authErr, "SendAuthData")
			if c.isAuth() || c.IsAuthenticated() {
				t.Fatal("failed AUTH timeout marked auth ready")
			}
			data := connectCovRawFrame(connectBinaryType, p0ptPayload(16, 0x43))

			if m.mode == WriteEngineSingleWriter {
				p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH write timeout")
				after := wrapper.stats()
				wantCalls := base.calls + 1 + closeProf.calls
				wantBytes := base.bytes + closeProf.bytes
				if after.calls != wantCalls || after.bytes != wantBytes {
					t.Fatalf("AUTH timeout stats = %+v, base=%+v closeProf=%+v; want calls=%d bytes=%d", after, base, closeProf, wantCalls, wantBytes)
				}
				t.Logf("AUTH timeout matrix=%s payloadSize=16 base=%+v after=%+v closeProf=%+v", m.name(), base, after, closeProf)
				closeErr := p0CloseBounded(t, c)
				if closeErr == nil {
					t.Fatal("single_writer Close err = nil, want timeout fatal error")
				}
				p0ptAssertTimeoutErr(t, closeErr, "single_writer Close")
				p0WaitSettled(t, c)
				postBase := wrapper.stats()
				if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-auth-timeout SendBytes err = %v, want ErrClientClosed", err)
				}
				if got := wrapper.stats(); got != postBase {
					t.Fatalf("data reached conn after AUTH timeout: %+v -> %+v", postBase, got)
				}
			} else {
				after := wrapper.stats()
				if after.calls != base.calls+1 || after.bytes != base.bytes {
					t.Fatalf("AUTH timeout stats = %+v, base=%+v; want calls=%d bytes=%d", after, base, base.calls+1, base.bytes)
				}
				t.Logf("AUTH timeout matrix=%s payloadSize=16 base=%+v after=%+v", m.name(), base, after)
				if got := c.GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy status = %v, want CONNECTED after AUTH write timeout", got)
				}
				subBase := wrapper.stats()
				if err := c.SendBytes(&data); err == nil {
					t.Fatal("legacy SendBytes succeeded after AUTH write timeout")
				} else {
					p0ptAssertTimeoutErr(t, err, "legacy post-auth-timeout SendBytes")
				}
				if c.isAuth() || c.IsAuthenticated() {
					t.Fatal("auth became ready after failed AUTH follow-up data")
				}
				if got := wrapper.stats(); got != subBase {
					t.Fatalf("data reached conn after AUTH timeout: %+v -> %+v", subBase, got)
				}
				if err := p0CloseBounded(t, c); err != nil {
					t.Fatalf("legacy Close err = %v", err)
				}
				p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
				p0WaitSettled(t, c)
				postBase := wrapper.stats()
				if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
				}
				if got := wrapper.stats(); got != postBase {
					t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", postBase, got)
				}
			}
		})
	}
}

// p0ptGateConn 在武装的下一次 Write 上阻塞，用于确定性地制造“对端在数据写进行中关闭”。
type p0ptGateConn struct {
	net.Conn
	writeCalls atomic.Int64
	mu         sync.Mutex
	armed      bool
	entered    chan struct{}
	proceed    chan struct{}
	closed     chan struct{}
	proceedOne sync.Once
	closeOnce  sync.Once
}

func newP0ptGateConn(conn net.Conn) *p0ptGateConn {
	return &p0ptGateConn{
		Conn:    conn,
		entered: make(chan struct{}, 4),
		proceed: make(chan struct{}),
		closed:  make(chan struct{}),
	}
}

func (c *p0ptGateConn) armNextWrite() {
	c.mu.Lock()
	c.armed = true
	c.mu.Unlock()
}

func (c *p0ptGateConn) Write(p []byte) (int, error) {
	c.writeCalls.Add(1)
	c.mu.Lock()
	armed := c.armed
	if armed {
		c.armed = false
	}
	c.mu.Unlock()
	if !armed {
		return c.Conn.Write(p)
	}
	select {
	case c.entered <- struct{}{}:
	default:
	}
	select {
	case <-c.proceed:
		return c.Conn.Write(p)
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *p0ptGateConn) releaseWrite() {
	c.proceedOne.Do(func() { close(c.proceed) })
}

func (c *p0ptGateConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// p0ptPeerCloseMode 描述服务端关闭方式：完全关闭或仅关闭 TCP 写侧（半关闭）。
type p0ptPeerCloseMode int

const (
	p0ptPeerCloseFull p0ptPeerCloseMode = iota
	p0ptPeerCloseHalf
)

func (m p0ptPeerCloseMode) String() string {
	if m == p0ptPeerCloseHalf {
		return "half_close"
	}
	return "close"
}

type p0ptPeerFrame struct {
	opcode int
	data   []byte
}

// p0ptPeerServer 是本地原始 TCP/TLS WebSocket 服务端：完成最小握手后解析客户端 WS 帧，
// 记录 binary 帧并通过 act 确定性地关闭连接或 TCP 写侧。
type p0ptPeerServer struct {
	ln     net.Listener
	url    string
	useTLS bool

	wg sync.WaitGroup

	hsDone chan struct{}
	hsOnce sync.Once

	readDone chan struct{}
	readOnce sync.Once

	mu       sync.Mutex
	conn     net.Conn
	conns    []net.Conn
	frames   []p0ptPeerFrame
	changed  chan struct{}
	stopping bool
	closed   bool
}

func p0ptServerTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("p0pt generate server key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "p0pt-peer-server"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("p0pt create server certificate: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
}

func p0ptNewPeerServer(t *testing.T, useTLS bool) *p0ptPeerServer {
	t.Helper()
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("p0pt peer listen: %v", err)
	}
	ln := rawLn
	if useTLS {
		ln = tls.NewListener(rawLn, p0ptServerTLSConfig(t))
	}
	s := &p0ptPeerServer{
		ln:       ln,
		useTLS:   useTLS,
		hsDone:   make(chan struct{}),
		readDone: make(chan struct{}),
		changed:  make(chan struct{}),
	}
	scheme := "ws"
	if useTLS {
		scheme = "wss"
	}
	s.url = scheme + "://" + rawLn.Addr().String()
	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(func() { s.shutdown(t) })
	return s
}

func (s *p0ptPeerServer) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, conn)
		s.wg.Add(1)
		s.mu.Unlock()
		go s.handleConn(conn)
	}
}

func (s *p0ptPeerServer) handleConn(conn net.Conn) {
	defer s.wg.Done()
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		_ = conn.Close()
		return
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := io.WriteString(conn, resp); err != nil {
		return
	}
	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()
	s.hsOnce.Do(func() { close(s.hsDone) })
	for {
		opcode, data, err := p0ptReadWSFrame(br)
		if err != nil {
			s.markReadClosed()
			return
		}
		if opcode == 8 { // close
			s.markReadClosed()
			return
		}
		if opcode == 9 || opcode == 10 { // ping/pong control
			continue
		}
		s.mu.Lock()
		s.frames = append(s.frames, p0ptPeerFrame{opcode: opcode, data: data})
		s.broadcastLocked()
		s.mu.Unlock()
	}
}

func p0ptReadWSFrame(r *bufio.Reader) (int, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode := int(hdr[0] & 0x0f)
	masked := hdr[1]&0x80 != 0
	length := int64(hdr[1] & 0x7f)
	switch length {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		length = int64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		length = int64(binary.BigEndian.Uint64(b[:]))
	}
	if length < 0 || length > 4*1024*1024 {
		return 0, nil, fmt.Errorf("p0pt ws frame length %d out of range", length)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range data {
			data[i] ^= mask[i%4]
		}
	}
	return opcode, data, nil
}

func (s *p0ptPeerServer) broadcastLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *p0ptPeerServer) markReadClosed() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.broadcastLocked()
	}
	s.mu.Unlock()
	s.readOnce.Do(func() { close(s.readDone) })
}

func (s *p0ptPeerServer) waitHandshake(t *testing.T) {
	t.Helper()
	select {
	case <-s.hsDone:
	case <-time.After(2 * time.Second):
		t.Fatal("p0pt peer WebSocket handshake timeout")
	}
}

func (s *p0ptPeerServer) act(t *testing.T, mode p0ptPeerCloseMode) {
	t.Helper()
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		t.Fatal("p0pt peer connection not ready")
	}
	switch mode {
	case p0ptPeerCloseFull:
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("p0pt peer full close: %v", err)
		}
	case p0ptPeerCloseHalf:
		if tc, ok := conn.(*tls.Conn); ok {
			if err := tc.CloseWrite(); err != nil {
				t.Fatalf("p0pt peer TLS close_write: %v", err)
			}
		} else if cw, ok := conn.(interface{ CloseWrite() error }); ok {
			if err := cw.CloseWrite(); err != nil {
				t.Fatalf("p0pt peer TCP close_write: %v", err)
			}
		} else if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("p0pt peer fallback close: %v", err)
		}
	}
}

func (s *p0ptPeerServer) snapshot() []p0ptPeerFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]p0ptPeerFrame, len(s.frames))
	copy(out, s.frames)
	return out
}

func (s *p0ptPeerServer) waitFrames(t *testing.T, timeout time.Duration, desc string, pred func([]p0ptPeerFrame) bool) []p0ptPeerFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		s.mu.Lock()
		snap := make([]p0ptPeerFrame, len(s.frames))
		copy(snap, s.frames)
		changed := s.changed
		closed := s.closed
		s.mu.Unlock()
		if pred(snap) {
			return snap
		}
		if closed {
			t.Fatalf("%s: peer connection read loop closed with %d frame(s) before condition satisfied", desc, len(snap))
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("%s: timeout after %s with %d frame(s)", desc, timeout, len(snap))
		}
	}
}

func (s *p0ptPeerServer) waitReadDone(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-s.readDone:
	case <-time.After(timeout):
		t.Fatal("p0pt peer read loop did not exit within bound")
	}
}

func (s *p0ptPeerServer) shutdown(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	s.stopping = true
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	_ = s.ln.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("p0pt peer server handlers did not exit within bound")
	}
}

func p0ptFrameTypeCounts(frames []p0ptPeerFrame) map[ws.ClientMessageType]int {
	counts := make(map[ws.ClientMessageType]int, len(frames))
	for _, f := range frames {
		if f.opcode != websocket.BinaryMessage {
			continue
		}
		counts[asyncFrameType(f.data)]++
	}
	return counts
}

func p0ptDialGateClient(t *testing.T, rawURL string, conf *ClientConfig, useTLS bool) (*ClientConnect, *p0ptGateConn) {
	t.Helper()
	var wrapper *p0ptGateConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			w := newP0ptGateConn(raw)
			wrapper = w
			return w, nil
		},
	}
	if useTLS {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 本地测试服务端证书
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
		t.Fatalf("p0pt gate dial (%s tls=%v): %v", rawURL, useTLS, err)
	}
	if wrapper == nil {
		t.Fatal("p0pt gate wrapper not installed by dialer")
	}
	t.Cleanup(func() { _ = wrapper.Close() })
	return c, wrapper
}

// p0ptRunPeerBeforeAuth：服务端在 AUTH 尚未发送/响应前关闭或半关闭。
func p0ptRunPeerBeforeAuth(t *testing.T, m p0ptMatrix, action p0ptPeerCloseMode) {
	t.Helper()
	srv := p0ptNewPeerServer(t, m.useTLS)
	c, wrapper := p0DialWrapperClient(t, srv.url, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	srv.waitHandshake(t)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.act(t, action)
	p0WaitStatus(t, c, ws.CLOSED, "client did not converge to CLOSED after peer close before AUTH")
	_ = p0CloseBounded(t, c)
	p0WaitSettled(t, c)
	srv.waitReadDone(t, 2*time.Second)

	if frames := srv.snapshot(); len(frames) != 0 {
		t.Fatalf("peer captured %d frame(s) before AUTH close, want 0", len(frames))
	}
	base := wrapper.stats()
	token := p0ptPayload(8, 0x51)
	if err := c.SendAuthData(&token); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendAuthData after peer close err = %v, want ErrClientClosed", err)
	}
	frame := connectCovRawFrame(connectBinaryType, p0ptPayload(8, 0x52))
	if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendBytes after peer close err = %v, want ErrClientClosed", err)
	}
	if got := wrapper.stats(); got != base {
		t.Fatalf("post-close sends reached conn: %+v -> %+v", base, got)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatal("auth marked ready after peer close before AUTH")
	}
}

// p0ptRunPeerAfterAuth：服务端收到 AUTH 后（无 AUTH 响应协议语义）关闭或半关闭。
func p0ptRunPeerAfterAuth(t *testing.T, m p0ptMatrix, action p0ptPeerCloseMode) {
	t.Helper()
	srv := p0ptNewPeerServer(t, m.useTLS)
	c, wrapper := p0DialWrapperClient(t, srv.url, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	srv.waitHandshake(t)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	token := p0ptPayload(16, 0x53)
	if err := c.SendAuthData(&token); err != nil {
		t.Fatalf("SendAuthData: %v", err)
	}
	if !c.IsAuthenticated() {
		t.Fatal("successful SendAuthData did not mark auth ready")
	}
	srv.waitFrames(t, 2*time.Second, "AUTH frame", func(frames []p0ptPeerFrame) bool {
		for _, f := range frames {
			if f.opcode == websocket.BinaryMessage && asyncFrameType(f.data) == ws.AUTH {
				return true
			}
		}
		return false
	})
	srv.act(t, action)
	p0WaitStatus(t, c, ws.CLOSED, "client did not converge to CLOSED after peer close after AUTH")
	_ = p0CloseBounded(t, c)
	p0WaitSettled(t, c)
	srv.waitReadDone(t, 2*time.Second)

	final := srv.snapshot()
	counts := p0ptFrameTypeCounts(final)
	if counts[ws.AUTH] != 1 {
		t.Fatalf("peer captured AUTH count = %d, want 1 (frames=%d)", counts[ws.AUTH], len(final))
	}
	for typ, n := range counts {
		if typ == ws.HEARTBEAT || typ == ws.AUTH {
			continue
		}
		if n != 0 {
			t.Fatalf("peer captured unexpected frame type=%d count=%d after AUTH close", typ, n)
		}
	}
	base := wrapper.stats()
	data := connectCovRawFrame(connectBinaryType, p0ptPayload(16, 0x54))
	if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendBytes after peer close err = %v, want ErrClientClosed", err)
	}
	if got := wrapper.stats(); got != base {
		t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", base, got)
	}
	if got := len(srv.snapshot()); got != len(final) {
		t.Fatalf("peer frame count changed after client closed: %d -> %d", len(final), got)
	}
}

// p0ptRunPeerDuringDataWrite：服务端在客户端数据帧写被闸门阻塞期间关闭或半关闭。
func p0ptRunPeerDuringDataWrite(t *testing.T, m p0ptMatrix, action p0ptPeerCloseMode) {
	t.Helper()
	srv := p0ptNewPeerServer(t, m.useTLS)
	c, gate := p0ptDialGateClient(t, srv.url, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	srv.waitHandshake(t)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 等待初始心跳到达服务端，确保后续武装的下一次写就是数据帧。
	srv.waitFrames(t, 2*time.Second, "initial heartbeat", func(frames []p0ptPeerFrame) bool {
		return len(frames) >= 1
	})

	gate.armNextWrite()
	frame := connectCovRawFrame(connectBinaryType, p0ptPayload(256, 0x55))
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
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		_ = gate.Close()
		t.Fatal("data frame write did not enter gate")
	}
	select {
	case err := <-sendDone:
		t.Fatalf("SendBytesOwned returned before peer close action: %v", err)
	default:
	}

	srv.act(t, action)
	gate.releaseWrite()

	select {
	case <-sendDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SendBytesOwned did not return after peer close action")
	}
	p0WaitSignal(t, released, "owned release callback not called after peer close during data write")
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls = %d, want 1", got)
	}
	p0WaitStatus(t, c, ws.CLOSED, "client did not converge to CLOSED after peer close during data write")
	_ = p0CloseBounded(t, c)
	p0WaitSettled(t, c)
	srv.waitReadDone(t, 2*time.Second)

	final := srv.snapshot()
	counts := p0ptFrameTypeCounts(final)
	for typ, n := range counts {
		if typ == ws.HEARTBEAT || typ == ws.AUTH {
			continue
		}
		if n > 1 {
			t.Fatalf("peer captured %d data frame(s) type=%d, want at most 1 in-flight frame", n, typ)
		}
	}
	base := gate.writeCalls.Load()
	data := connectCovRawFrame(connectBinaryType, p0ptPayload(16, 0x56))
	if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendBytes after peer close err = %v, want ErrClientClosed", err)
	}
	if got := gate.writeCalls.Load(); got != base {
		t.Fatalf("post-close SendBytes reached conn: writeCalls %d -> %d", base, got)
	}
	if got := len(srv.snapshot()); got != len(final) {
		t.Fatalf("peer frame count changed after client closed: %d -> %d", len(final), got)
	}
}

// TestP0PeerHalfCloseCombos 验证 plain/TLS × legacy/single_writer 下，服务端在
// AUTH 前、AUTH 后、数据写进行中执行完全关闭/半关闭时客户端的收敛与清理行为。
func TestP0PeerHalfCloseCombos(t *testing.T) {
	actions := []struct {
		mode p0ptPeerCloseMode
		name string
	}{
		{p0ptPeerCloseFull, "close"},
		{p0ptPeerCloseHalf, "half_close"},
	}
	scenarios := []struct {
		name string
		run  func(t *testing.T, m p0ptMatrix, action p0ptPeerCloseMode)
	}{
		{"before_auth", p0ptRunPeerBeforeAuth},
		{"after_auth", p0ptRunPeerAfterAuth},
		{"during_data_write", p0ptRunPeerDuringDataWrite},
	}
	for _, m := range p0ptMatrices() {
		for _, action := range actions {
			for _, sc := range scenarios {
				m, action, sc := m, action, sc
				t.Run(strings.Join([]string{m.name(), action.name, sc.name}, "/"), func(t *testing.T) {
					sc.run(t, m, action.mode)
				})
			}
		}
	}
}
