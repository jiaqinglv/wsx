//go:build ws_faultinject

package connect

import (
	"errors"
	"fmt"
	"io"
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

// p0sw 前缀用于本文件的短写偏移穷举辅助，避免与其他故障注入测试冲突。

func p0swDataFrame() []byte {
	return connectCovRawFrame(connectBinaryType, []byte("p0sw"))
}

func p0swAuthToken() []byte {
	return []byte("p0sw")
}

// p0swTLSRecvServer 是本地 TLS WebSocket 测试服务端，记录收到的消息用于等待初始心跳。
type p0swTLSRecvServer struct {
	srv   *httptest.Server
	url   string
	recv  chan asyncRecvFrame
	mu    sync.Mutex
	conns []*websocket.Conn
	wg    sync.WaitGroup
}

func p0swNewTLSRecvServer(t *testing.T) *p0swTLSRecvServer {
	t.Helper()
	s := &p0swTLSRecvServer{recv: make(chan asyncRecvFrame, 128)}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	s.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.wg.Add(1)
		defer s.wg.Done()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			select {
			case s.recv <- asyncRecvFrame{typ: mt, data: append([]byte(nil), data...)}:
			default:
			}
		}
	}))
	s.url = "wss" + strings.TrimPrefix(s.srv.URL, "https")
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
			t.Error("p0sw TLS server handlers did not exit")
		}
	})
	return s
}

func p0swNewRecvServer(t *testing.T, useTLS bool) (string, <-chan asyncRecvFrame) {
	t.Helper()
	if useTLS {
		s := p0swNewTLSRecvServer(t)
		return s.url, s.recv
	}
	ts, recv := newAsyncRecvServer(t)
	return ts.wsURL, recv
}

type p0swWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

// p0swCalibrateWrite 成功发送一次目标帧并返回 p0ShortWriteConn 观察到的帧写与关闭写（如 TLS close_notify）
// 的调用次数与字节数。AUTH 校准不调用 Start，避免认证成功后初始心跳与统计窗口竞争；
// 数据校准等待初始心跳后开始统计。
func p0swCalibrateWrite(t *testing.T, useTLS bool, mode string, authPath bool) p0swWriteProfile {
	t.Helper()
	rawURL, recv := p0swNewRecvServer(t, useTLS)
	conf := &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}
	if !authPath {
		conf.NoAuth = true
	}
	c, wrapper := p0DialWrapperClient(t, rawURL, conf, useTLS)
	var base, afterSend p0WriteCounters
	if authPath {
		base = wrapper.stats()
		token := p0swAuthToken()
		if err := c.SendAuthData(&token); err != nil {
			t.Fatalf("calibrate AUTH write: %v", err)
		}
		afterSend = wrapper.stats()
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("calibrate AUTH Close: %v", err)
		}
	} else {
		if err := c.Start(); err != nil {
			t.Fatalf("calibrate Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		base = wrapper.stats()
		frame := p0swDataFrame()
		var released atomic.Int32
		if err := c.SendBytesOwned(append([]byte(nil), frame...), func() { released.Add(1) }); err != nil {
			t.Fatalf("calibrate data write: %v", err)
		}
		if got := released.Load(); got != 1 {
			t.Fatalf("calibrate owned release calls = %d, want 1", got)
		}
		afterSend = wrapper.stats()
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("calibrate data Close: %v", err)
		}
	}
	p0WaitSettled(t, c)
	afterClose := wrapper.stats()
	return p0swWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0swDataOffsetMatrix() []struct {
	useTLS bool
	mode   string
} {
	var out []struct {
		useTLS bool
		mode   string
	}
	for _, useTLS := range []bool{false, true} {
		for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
			out = append(out, struct {
				useTLS bool
				mode   string
			}{useTLS, mode})
		}
	}
	return out
}

func p0swMatrixName(useTLS bool, mode string) string {
	if useTLS {
		return "tls_" + mode
	}
	return "ws_" + mode
}

func p0swRunDataOffset(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, useTLS bool, mode string, off int, prof p0swWriteProfile) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, useTLS)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	base := wrapper.stats()

	frame := p0swDataFrame()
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
	if mode == WriteEngineSingleWriter {
		if after.calls < base.calls+1 || after.bytes < base.bytes+int64(off) {
			t.Fatalf("injected write not observed: base=%+v after=%+v off=%d", base, after, off)
		}
	} else {
		if after.calls != base.calls+1 {
			t.Fatalf("write calls after short write = %d, want %d", after.calls, base.calls+1)
		}
		if want := base.bytes + int64(off); after.bytes != want {
			t.Fatalf("write bytes after short write = %d, want %d", after.bytes, want)
		}
	}

	if mode == WriteEngineSingleWriter {
		// single_writer 失败路径会主动关闭连接；TLS 下该关闭会同步写出 close_notify 记录，
		// 因此先等待 CLOSED 收敛再对总写入做精确断言。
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

func TestP0ShortWriteSweepDataFrame(t *testing.T) {
	frame := p0swDataFrame()
	for _, m := range p0swDataOffsetMatrix() {
		m := m
		t.Run(p0swMatrixName(m.useTLS, m.mode), func(t *testing.T) {
			prof := p0swCalibrateWrite(t, m.useTLS, m.mode, false)
			if prof.writeCalls != 1 {
				t.Fatalf("calibrated data write calls = %d, want 1", prof.writeCalls)
			}
			if prof.writeBytes <= 0 {
				t.Fatalf("calibrated data write bytes = %d, want > 0", prof.writeBytes)
			}
			t.Logf("data protocolFrameLen=%d wrapperWriteLen=%d closeNotifyCalls=%d closeNotifyBytes=%d",
				len(frame), prof.writeBytes, prof.closeCalls, prof.closeBytes)
			rawURL, recv := p0swNewRecvServer(t, m.useTLS)
			for off := 0; off < int(prof.writeBytes); off++ {
				off := off
				t.Run(fmt.Sprintf("offset_%02d", off), func(t *testing.T) {
					p0swRunDataOffset(t, rawURL, recv, m.useTLS, m.mode, off, prof)
				})
			}
		})
	}
}

func p0swRunAuthOffset(t *testing.T, rawURL string, useTLS bool, mode string, off int, prof p0swWriteProfile) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, useTLS)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	base := wrapper.stats()

	token := p0swAuthToken()
	wrapper.armNextShortWrite(off, io.ErrShortWrite)
	authErr := c.SendAuthData(&token)
	if authErr == nil {
		t.Fatal("SendAuthData succeeded after injected short write")
	}
	if !errors.Is(authErr, io.ErrShortWrite) {
		t.Fatalf("SendAuthData err = %v, want io.ErrShortWrite", authErr)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatal("failed AUTH marked auth ready")
	}
	data := p0swDataFrame()
	if mode == WriteEngineSingleWriter {
		// 失败 worker 会主动关闭连接并触发 TLS close_notify，先等 CLOSED 收敛再精确断言写入总量。
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH short write")
		afterAuth := wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if afterAuth.calls != wantCalls || afterAuth.bytes != wantBytes {
			t.Fatalf("AUTH write stats = %+v, want calls=%d bytes=%d", afterAuth, wantCalls, wantBytes)
		}
		dataErr := c.SendBytes(&data)
		if !errors.Is(dataErr, ws.ErrClientClosed) {
			t.Fatalf("post-auth-failure SendBytes err = %v, want ErrClientClosed", dataErr)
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
	dataErr := c.SendBytes(&data)
	if dataErr == nil || !errors.Is(dataErr, io.ErrShortWrite) {
		t.Fatalf("legacy post-auth-failure SendBytes err = %v, want sticky io.ErrShortWrite", dataErr)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatal("auth became ready after failed AUTH follow-up data")
	}
	afterData := wrapper.stats()
	if afterData != afterAuth {
		t.Fatalf("data reached conn after AUTH failure: %+v -> %+v", afterAuth, afterData)
	}
	closeErr := p0CloseBounded(t, c)
	if closeErr != nil {
		t.Fatalf("legacy Close err = %v", closeErr)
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

func TestP0ShortWriteSweepAuthFrame(t *testing.T) {
	token := p0swAuthToken()
	for _, m := range p0swDataOffsetMatrix() {
		m := m
		t.Run(p0swMatrixName(m.useTLS, m.mode), func(t *testing.T) {
			prof := p0swCalibrateWrite(t, m.useTLS, m.mode, true)
			if prof.writeCalls != 1 {
				t.Fatalf("calibrated AUTH write calls = %d, want 1", prof.writeCalls)
			}
			if prof.writeBytes <= 0 {
				t.Fatalf("calibrated AUTH write bytes = %d, want > 0", prof.writeBytes)
			}
			t.Logf("auth protocolFrameLen=%d wrapperWriteLen=%d closeNotifyCalls=%d closeNotifyBytes=%d",
				len(connectCovRawFrame(ws.AUTH, token)), prof.writeBytes, prof.closeCalls, prof.closeBytes)
			rawURL, _ := p0swNewRecvServer(t, m.useTLS)
			for off := 0; off < int(prof.writeBytes); off++ {
				off := off
				t.Run(fmt.Sprintf("offset_%02d", off), func(t *testing.T) {
					p0swRunAuthOffset(t, rawURL, m.useTLS, m.mode, off, prof)
				})
			}
		})
	}
}
