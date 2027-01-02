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

// p0fs 前缀用于本文件的 payload 尺寸 × 全写偏移短写穷举辅助，
// 避免与其他故障注入测试冲突。

type p0fsWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

func p0fsStartAndWaitInitialHeartbeat(t *testing.T, c *ClientConnect, recv <-chan asyncRecvFrame, statsFn func() p0WriteCounters) p0WriteCounters {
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

func p0fsCalibrateData(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, mode string, frame []byte) p0fsWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, false)
	base := p0fsStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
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
	return p0fsWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0fsCalibrateAuth(t *testing.T, rawURL string, mode string, token []byte) p0fsWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, false)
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
	return p0fsWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0fsRunDataOffset(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, mode string, off int, prof p0fsWriteProfile, frame []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, false)
	base := p0fsStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)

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
	if mode == WriteEngineSingleWriter {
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
		after := wrapper.stats()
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

func p0fsRunAuthOffset(t *testing.T, rawURL string, mode string, off int, prof p0fsWriteProfile, token []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		WriteEngineMode: mode,
		WriteTimeout:    time.Second,
	}, false)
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
	data := connectCovRawFrame(connectBinaryType, []byte("p0fs-auth-followup"))
	if mode == WriteEngineSingleWriter {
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

func p0fsSweepDataMode(t *testing.T, mode string) {
	t.Helper()
	calibURL, calibRecv := p0swNewRecvServer(t, false)
	rawURL, recv := p0swNewRecvServer(t, false)
	totalOffsets := 0
	totalSubtests := 0
	for size := 0; size <= 64; size++ {
		size := size
		frame := connectCovRawFrame(connectBinaryType, p0ptPayload(size, 0x61))
		prof := p0fsCalibrateData(t, calibURL, calibRecv, mode, frame)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated data write calls = %d, want 1", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated data write bytes = %d, want > 0", size, prof.writeBytes)
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("data mode=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			mode, size, len(frame), prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%02d/off_%02d", size, off), func(t *testing.T) {
				p0fsRunDataOffset(t, rawURL, recv, mode, off, prof, frame)
			})
		}
	}
	t.Logf("data full sweep mode=%s sizes=65 totalOffsets=%d totalSubtests=%d", mode, totalOffsets, totalSubtests)
}

func p0fsSweepAuthMode(t *testing.T, mode string) {
	t.Helper()
	calibURL, _ := p0swNewRecvServer(t, false)
	rawURL, _ := p0swNewRecvServer(t, false)
	totalOffsets := 0
	totalSubtests := 0
	for size := 1; size <= 16; size++ {
		size := size
		token := p0ptPayload(size, 0x62)
		prof := p0fsCalibrateAuth(t, calibURL, mode, token)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated AUTH write calls = %d, want 1", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated AUTH write bytes = %d, want > 0", size, prof.writeBytes)
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("auth mode=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			mode, size, 4+size, prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%02d/off_%02d", size, off), func(t *testing.T) {
				p0fsRunAuthOffset(t, rawURL, mode, off, prof, token)
			})
		}
	}
	t.Logf("auth full sweep mode=%s sizes=16 totalOffsets=%d totalSubtests=%d", mode, totalOffsets, totalSubtests)
}

// TestP0PayloadFullSweepData 穷举 plain WebSocket 数据帧 payload 尺寸 0..64
// 与每个尺寸校准后 wrapper 写长度内全部字节偏移 0..(writeLen-1) 的确定性短写。
func TestP0PayloadFullSweepData(t *testing.T) {
	for _, mode := range []string{WriteEngineSingleWriter, WriteEngineLegacy} {
		mode := mode
		t.Run("ws_"+mode, func(t *testing.T) {
			p0fsSweepDataMode(t, mode)
		})
	}
}

// TestP0PayloadFullSweepAuth 穷举 plain WebSocket AUTH 帧 payload 尺寸 1..16
// 与每个尺寸校准后 wrapper 写长度内全部字节偏移的确定性短写。
func TestP0PayloadFullSweepAuth(t *testing.T) {
	for _, mode := range []string{WriteEngineSingleWriter} {
		mode := mode
		t.Run("ws_"+mode, func(t *testing.T) {
			p0fsSweepAuthMode(t, mode)
		})
	}
}
