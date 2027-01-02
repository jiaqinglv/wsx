//go:build ws_faultinject

package connect

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

// p0tf 前缀用于本文件的 plain/TLS payload × wrapper 全字节偏移短写穷举辅助，
// 避免与其他故障注入测试冲突。

// p0tfMaxDataPayload 覆盖协议帧头、WebSocket 长度字段、4 字节 mask 与
// TLS 1.3 记录开销（5 字节头 + 1 字节 inner type + 16 字节 tag）。
// 0..64 完整覆盖 TLS record 长度线性变化区间，运行时仍满足预算。
const p0tfMaxDataPayload = 64

// p0tfMaxAuthPayload 覆盖 AUTH 帧 payload 尺寸 1..16（AUTH payload=0 不产生帧）。
const p0tfMaxAuthPayload = 16

type p0tfWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

type p0tfMatrix struct {
	useTLS bool
	mode   string
}

func p0tfMatrices() []p0tfMatrix {
	out := make([]p0tfMatrix, 0, 4)
	for _, useTLS := range []bool{false, true} {
		for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
			out = append(out, p0tfMatrix{useTLS: useTLS, mode: mode})
		}
	}
	return out
}

func (m p0tfMatrix) name() string {
	if m.useTLS {
		return "tls_" + m.mode
	}
	return "ws_" + m.mode
}

func p0tfStartAndWaitInitialHeartbeat(t *testing.T, c *ClientConnect, recv <-chan asyncRecvFrame, statsFn func() p0WriteCounters) p0WriteCounters {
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

// p0tfCalibrateData 成功发送一次目标数据帧并返回 wrapper 观察到的帧写与
// 关闭写（TLS 下为 close_notify）的调用次数与字节数。
func p0tfCalibrateData(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0tfMatrix, frame []byte) p0tfWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0tfStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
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
	return p0tfWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

// p0tfCalibrateAuth 同 p0swCalibrateWrite：AUTH 校准不调用 Start，
// 避免认证成功后初始心跳与统计窗口竞争。
func p0tfCalibrateAuth(t *testing.T, rawURL string, m p0tfMatrix, token []byte) p0tfWriteProfile {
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
	return p0tfWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0tfRunDataOffset(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0tfMatrix, off int, prof p0tfWriteProfile, frame []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0tfStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)

	wrapper.armNextShortWrite(off, io.ErrShortWrite)
	var releaseCalls atomic.Int32
	var releaseOnce sync.Once
	released := make(chan struct{})
	err := c.SendBytesOwned(append([]byte(nil), frame...), func() {
		releaseCalls.Add(1)
		releaseOnce.Do(func() { close(released) })
	})
	if err == nil {
		t.Fatalf("off=%d: SendBytesOwned succeeded after injected short write", off)
	}
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("off=%d: SendBytesOwned err = %v, want io.ErrShortWrite", off, err)
	}
	p0WaitSignal(t, released, "owned release callback not called after short write")
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("off=%d: owned release calls = %d, want 1", off, got)
	}

	after := wrapper.stats()
	if m.mode == WriteEngineSingleWriter {
		if after.calls < base.calls+1 || after.bytes < base.bytes+int64(off) {
			t.Fatalf("off=%d: injected write not observed: base=%+v after=%+v", off, base, after)
		}
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after short write")
		after = wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if after.calls != wantCalls || after.bytes != wantBytes {
			t.Fatalf("off=%d: single_writer write stats = %+v, want calls=%d bytes=%d", off, after, wantCalls, wantBytes)
		}
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("off=%d: subsequent SendBytes err = %v, want ErrClientClosed", off, err)
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("off=%d: subsequent SendBytes reached conn: %+v -> %+v", off, subBase, got)
		}
		closeErr := p0CloseBounded(t, c)
		if closeErr == nil || !errors.Is(closeErr, io.ErrShortWrite) {
			t.Fatalf("off=%d: single_writer Close err = %v, want injected short write error", off, closeErr)
		}
		p0WaitSettled(t, c)
		if got := wrapper.stats(); got != after {
			t.Fatalf("off=%d: single_writer writes after settle = %+v, want %+v", off, got, after)
		}
	} else {
		if after.calls != base.calls+1 {
			t.Fatalf("off=%d: write calls after short write = %d, want %d", off, after.calls, base.calls+1)
		}
		if want := base.bytes + int64(off); after.bytes != want {
			t.Fatalf("off=%d: write bytes after short write = %d, want %d", off, after.bytes, want)
		}
		if got := c.GetStatus(); got != ws.CONNECTED {
			t.Fatalf("off=%d: legacy status = %v, want CONNECTED after sync write failure", off, got)
		}
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); err == nil || !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("off=%d: legacy subsequent SendBytes err = %v, want sticky io.ErrShortWrite", off, err)
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("off=%d: legacy subsequent SendBytes reached conn: %+v -> %+v", off, subBase, got)
		}
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("off=%d: legacy Close err = %v", off, err)
		}
		p0WaitSettled(t, c)
		p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
		wantSettled := p0WriteCounters{
			calls: after.calls + prof.closeCalls,
			bytes: after.bytes + prof.closeBytes,
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("off=%d: legacy writes after settle = %+v, want %+v", off, got, wantSettled)
		}
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("off=%d: post-close SendBytes err = %v, want ErrClientClosed", off, err)
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("off=%d: legacy post-close SendBytes reached conn: %+v -> %+v", off, got, wantSettled)
		}
	}
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("off=%d: owned release calls after settle = %d, want 1", off, got)
	}
}

func p0tfRunAuthOffset(t *testing.T, rawURL string, m p0tfMatrix, off int, prof p0tfWriteProfile, token []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	if err := c.Start(); err != nil {
		t.Fatalf("off=%d: Start: %v", off, err)
	}
	base := wrapper.stats()

	tok := append([]byte(nil), token...)
	wrapper.armNextShortWrite(off, io.ErrShortWrite)
	authErr := c.SendAuthData(&tok)
	if authErr == nil {
		t.Fatalf("off=%d: SendAuthData succeeded after injected short write", off)
	}
	if !errors.Is(authErr, io.ErrShortWrite) {
		t.Fatalf("off=%d: SendAuthData err = %v, want io.ErrShortWrite", off, authErr)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatalf("off=%d: failed AUTH marked auth ready", off)
	}
	data := connectCovRawFrame(connectBinaryType, []byte("p0tf-auth-followup"))
	if m.mode == WriteEngineSingleWriter {
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH short write")
		afterAuth := wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if afterAuth.calls != wantCalls || afterAuth.bytes != wantBytes {
			t.Fatalf("off=%d: AUTH write stats = %+v, want calls=%d bytes=%d", off, afterAuth, wantCalls, wantBytes)
		}
		if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("off=%d: post-auth-failure SendBytes err = %v, want ErrClientClosed", off, err)
		}
		if c.isAuth() || c.IsAuthenticated() {
			t.Fatalf("off=%d: auth became ready after failed AUTH follow-up data", off)
		}
		if got := wrapper.stats(); got != afterAuth {
			t.Fatalf("off=%d: data reached conn after AUTH failure: %+v -> %+v", off, afterAuth, got)
		}
		closeErr := p0CloseBounded(t, c)
		p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after explicit Close")
		p0WaitSettled(t, c)
		if closeErr == nil || !errors.Is(closeErr, io.ErrShortWrite) {
			t.Fatalf("off=%d: single_writer Close err = %v, want injected AUTH error", off, closeErr)
		}
		if got := wrapper.stats(); got != afterAuth {
			t.Fatalf("off=%d: writes after settle = %+v, want %+v", off, got, afterAuth)
		}
		if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("off=%d: post-close SendBytes err = %v, want ErrClientClosed", off, err)
		}
		if got := wrapper.stats(); got != afterAuth {
			t.Fatalf("off=%d: post-close SendBytes reached conn: %+v -> %+v", off, got, afterAuth)
		}
		return
	}

	if got := c.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("off=%d: legacy status = %v, want CONNECTED after AUTH write failure", off, got)
	}
	afterAuth := wrapper.stats()
	if afterAuth.calls != base.calls+1 {
		t.Fatalf("off=%d: AUTH write calls = %d, want %d", off, afterAuth.calls, base.calls+1)
	}
	if want := base.bytes + int64(off); afterAuth.bytes != want {
		t.Fatalf("off=%d: AUTH write bytes = %d, want %d", off, afterAuth.bytes, want)
	}
	if err := c.SendBytes(&data); err == nil || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("off=%d: legacy post-auth-failure SendBytes err = %v, want sticky io.ErrShortWrite", off, err)
	}
	if c.isAuth() || c.IsAuthenticated() {
		t.Fatalf("off=%d: auth became ready after failed AUTH follow-up data", off)
	}
	if got := wrapper.stats(); got != afterAuth {
		t.Fatalf("off=%d: data reached conn after AUTH failure: %+v -> %+v", off, afterAuth, got)
	}
	if err := p0CloseBounded(t, c); err != nil {
		t.Fatalf("off=%d: legacy Close err = %v", off, err)
	}
	p0WaitStatus(t, c, ws.CLOSED, "client not CLOSED after explicit Close")
	p0WaitSettled(t, c)
	wantSettled := p0WriteCounters{
		calls: afterAuth.calls + prof.closeCalls,
		bytes: afterAuth.bytes + prof.closeBytes,
	}
	if got := wrapper.stats(); got != wantSettled {
		t.Fatalf("off=%d: writes after settle = %+v, want %+v", off, got, wantSettled)
	}
	if err := c.SendBytes(&data); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("off=%d: post-close SendBytes err = %v, want ErrClientClosed", off, err)
	}
	if got := wrapper.stats(); got != wantSettled {
		t.Fatalf("off=%d: post-close SendBytes reached conn: %+v -> %+v", off, got, wantSettled)
	}
}

func p0tfSweepDataMode(t *testing.T, m p0tfMatrix) {
	t.Helper()
	calibURL, calibRecv := p0swNewRecvServer(t, m.useTLS)
	rawURL, recv := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	for size := 0; size <= p0tfMaxDataPayload; size++ {
		size := size
		frame := connectCovRawFrame(connectBinaryType, p0ptPayload(size, 0x61))
		prof := p0tfCalibrateData(t, calibURL, calibRecv, m, frame)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated data write calls = %d, want 1", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated data write bytes = %d, want > 0", size, prof.writeBytes)
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("data matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, len(frame), prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%02d/off_%02d", size, off), func(t *testing.T) {
				t.Parallel()
				p0tfRunDataOffset(t, rawURL, recv, m, off, prof, frame)
			})
		}
	}
	t.Logf("data full sweep matrix=%s sizes=%d totalOffsets=%d totalSubtests=%d",
		m.name(), p0tfMaxDataPayload+1, totalOffsets, totalSubtests)
}

func p0tfSweepAuthMode(t *testing.T, m p0tfMatrix) {
	t.Helper()
	calibURL, _ := p0swNewRecvServer(t, m.useTLS)
	rawURL, _ := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	for size := 1; size <= p0tfMaxAuthPayload; size++ {
		size := size
		token := p0ptPayload(size, 0x62)
		prof := p0tfCalibrateAuth(t, calibURL, m, token)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated AUTH write calls = %d, want 1", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated AUTH write bytes = %d, want > 0", size, prof.writeBytes)
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("auth matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, 4+size, prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%02d/off_%02d", size, off), func(t *testing.T) {
				t.Parallel()
				p0tfRunAuthOffset(t, rawURL, m, off, prof, token)
			})
		}
	}
	t.Logf("auth full sweep matrix=%s sizes=%d totalOffsets=%d totalSubtests=%d",
		m.name(), p0tfMaxAuthPayload, totalOffsets, totalSubtests)
}

// TestP0PayloadTLSFullSweepData 穷举 plain/TLS WebSocket 数据帧 payload 尺寸
// 0..p0tfMaxDataPayload 与每个尺寸校准后 wrapper 写长度内全部字节偏移
// 0..(writeLen-1) 的确定性短写（single_writer 与 legacy）。
func TestP0PayloadTLSFullSweepData(t *testing.T) {
	for _, m := range p0tfMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			p0tfSweepDataMode(t, m)
		})
	}
}

// TestP0PayloadTLSFullSweepAuth 穷举 plain/TLS WebSocket AUTH 帧 payload 尺寸
// 1..p0tfMaxAuthPayload 与每个尺寸校准后 wrapper 写长度内全部字节偏移的确定性短写
// （single_writer 与 legacy）。
func TestP0PayloadTLSFullSweepAuth(t *testing.T) {
	for _, m := range p0tfMatrices() {
		m := m
		t.Run(m.name(), func(t *testing.T) {
			p0tfSweepAuthMode(t, m)
		})
	}
}

// p0tfCalibrateCloseWrites 测量同矩阵下一次显式 Close 的底层写次数/字节
// （TLS 下为 close_notify）。
func p0tfCalibrateCloseWrites(t *testing.T, rawURL string, m p0tfMatrix) p0WriteCounters {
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

// p0tfRunTimeoutRetry 在 TLS 写超时后验证显式重试不会被隐式重发：
// 重试立即返回错误/已关闭且不产生额外写；随后显式 Close 有界收敛。
// 生产语义不保证超时后自动重发，也不支持在原连接上成功重试。
func p0tfRunTimeoutRetry(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0tfMatrix, payloadSize int) {
	t.Helper()
	const writeTimeout = 50 * time.Millisecond
	closeProf := p0tfCalibrateCloseWrites(t, rawURL, m)
	c, wrapper := p0ptDialTimeoutClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    writeTimeout,
	}, m.useTLS)
	base := p0ptStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
	wrapper.armNextWriteDeadline()

	frame := connectCovRawFrame(connectBinaryType, p0ptPayload(payloadSize, 0x63))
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

	afterTimeout := wrapper.stats()
	if m.mode == WriteEngineSingleWriter {
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after write timeout")
		afterTimeout = wrapper.stats()
		wantCalls := base.calls + 1 + closeProf.calls
		wantBytes := base.bytes + closeProf.bytes
		if afterTimeout.calls != wantCalls || afterTimeout.bytes != wantBytes {
			t.Fatalf("timeout stats = %+v, base=%+v closeProf=%+v; want calls=%d bytes=%d",
				afterTimeout, base, closeProf, wantCalls, wantBytes)
		}
		// 显式重试必须被拒绝且不写连接（无隐式/显式 resend）。
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("retry SendBytes err = %v, want ErrClientClosed", err)
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("retry SendBytes reached conn: %+v -> %+v", subBase, got)
		}
		closeErr := p0CloseBounded(t, c)
		if closeErr == nil {
			t.Fatal("single_writer Close err = nil, want timeout fatal error")
		}
		p0ptAssertTimeoutErr(t, closeErr, "single_writer Close")
		p0WaitSettled(t, c)
	} else {
		if afterTimeout.calls != base.calls+1 || afterTimeout.bytes != base.bytes {
			t.Fatalf("timeout stats = %+v, base=%+v; want calls=%d bytes=%d",
				afterTimeout, base, base.calls+1, base.bytes)
		}
		if got := c.GetStatus(); got != ws.CONNECTED {
			t.Fatalf("legacy status = %v, want CONNECTED after write timeout", got)
		}
		// legacy 同步写错误为粘性；显式重试返回同一 timeout 错误且不写连接。
		subBase := wrapper.stats()
		if err := c.SendBytes(&frame); err == nil {
			t.Fatal("legacy retry SendBytes succeeded after write timeout")
		} else {
			p0ptAssertTimeoutErr(t, err, "legacy retry SendBytes")
		}
		if got := wrapper.stats(); got != subBase {
			t.Fatalf("legacy retry SendBytes reached conn: %+v -> %+v", subBase, got)
		}
		if err := p0CloseBounded(t, c); err != nil {
			t.Fatalf("legacy Close err = %v", err)
		}
		p0WaitStatus(t, c, ws.CLOSED, "legacy client not CLOSED after explicit Close")
		p0WaitSettled(t, c)
		wantSettled := p0WriteCounters{
			calls: afterTimeout.calls + closeProf.calls,
			bytes: afterTimeout.bytes + closeProf.bytes,
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("legacy writes after settle = %+v, want %+v", got, wantSettled)
		}
		if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("post-close SendBytes err = %v, want ErrClientClosed", err)
		}
		if got := wrapper.stats(); got != wantSettled {
			t.Fatalf("post-close SendBytes reached conn: %+v -> %+v", got, wantSettled)
		}
	}
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("owned release calls after settle = %d, want 1", got)
	}
}

// TestP0PayloadTLSFullSweepTimeoutRetry 验证 TLS 下写超时后显式 Close/重试语义：
// 超时错误暴露、owned 回调恰好一次、重试不产生写入、显式 Close 有界收敛，
// 且所有写（含 TLS close_notify）与校准一致。不假设任何自动 resend。
func TestP0PayloadTLSFullSweepTimeoutRetry(t *testing.T) {
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		m := p0tfMatrix{useTLS: true, mode: mode}
		t.Run(m.name(), func(t *testing.T) {
			rawURL, recv := p0swNewRecvServer(t, true)
			for _, size := range []int{0, p0tfMaxDataPayload} {
				size := size
				t.Run(fmt.Sprintf("size_%02d", size), func(t *testing.T) {
					p0tfRunTimeoutRetry(t, rawURL, recv, m, size)
				})
			}
		})
	}
}
