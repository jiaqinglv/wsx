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

// p0as 前缀用于本文件的“全 payload 尺寸 >=65 × wrapper 全写字节偏移”
// 短写穷举，避免与其他故障注入测试冲突。它把 p0_payload_full_sweep 的
// 0..64 覆盖补全到 65..128，并对 TLS/legacy 使用有明确预算的子集。

const (
	p0asPlainDataMin = 65
	p0asPlainDataMax = 128
	p0asTLSDataMin   = 65
	p0asTLSDataMax   = 80
	p0asAuthMin      = 65
	p0asAuthMax      = 80
)

type p0asWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

type p0asMatrix struct {
	useTLS bool
	mode   string
}

func (m p0asMatrix) name() string {
	if m.useTLS {
		return "tls_" + m.mode
	}
	return "ws_" + m.mode
}

func p0asStartAndWaitInitialHeartbeat(t *testing.T, c *ClientConnect, recv <-chan asyncRecvFrame, statsFn func() p0WriteCounters) p0WriteCounters {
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

// p0asCalibrateData 成功发送一次目标数据帧并返回 wrapper 观察到的帧写与
// 关闭写（TLS 下为 close_notify）的调用次数与字节数。
func p0asCalibrateData(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0asMatrix, frame []byte) p0asWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0asStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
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
	return p0asWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

// p0asCalibrateAuth 同 p0swCalibrateWrite：AUTH 校准不调用 Start，
// 避免认证成功后初始心跳与统计窗口竞争。
func p0asCalibrateAuth(t *testing.T, rawURL string, m p0asMatrix, token []byte) p0asWriteProfile {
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
	return p0asWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0asRunDataOffset(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0asMatrix, off int, prof p0asWriteProfile, frame []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0asStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)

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

func p0asRunAuthOffset(t *testing.T, rawURL string, m p0asMatrix, off int, prof p0asWriteProfile, token []byte) {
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
	data := connectCovRawFrame(connectBinaryType, []byte("p0as-auth-followup"))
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

func p0asSweepDataRange(t *testing.T, m p0asMatrix, minSize, maxSize int, seed byte) {
	t.Helper()
	start := time.Now()
	calibURL, calibRecv := p0swNewRecvServer(t, m.useTLS)
	rawURL, recv := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	sizesLog := make([]int, 0, maxSize-minSize+1)
	t.Cleanup(func() {
		t.Logf("data all-sizes sweep matrix=%s sizes=%d..%d(%d) totalOffsets=%d totalSubtests=%d elapsed=%v",
			m.name(), minSize, maxSize, len(sizesLog), totalOffsets, totalSubtests, time.Since(start))
	})
	for size := minSize; size <= maxSize; size++ {
		size := size
		sizesLog = append(sizesLog, size)
		frame := connectCovRawFrame(connectBinaryType, p0ptPayload(size, seed))
		if len(frame) <= size {
			t.Fatalf("size=%d: protocol frame len=%d, want > payload size", size, len(frame))
		}
		prof := p0asCalibrateData(t, calibURL, calibRecv, m, frame)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated data write calls = %d, want 1 (single wrapper Write)", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated data write bytes = %d, want > 0", size, prof.writeBytes)
		}
		if prof.writeBytes < int64(len(frame)) {
			t.Fatalf("size=%d: calibrated write bytes=%d < protocol frame len=%d", size, prof.writeBytes, len(frame))
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("data all-sizes matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, len(frame), prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%03d/off_%03d", size, off), func(t *testing.T) {
				t.Parallel()
				p0asRunDataOffset(t, rawURL, recv, m, off, prof, frame)
			})
		}
	}
}

func p0asSweepAuthRange(t *testing.T, m p0asMatrix, minSize, maxSize int, seed byte) {
	t.Helper()
	start := time.Now()
	calibURL, _ := p0swNewRecvServer(t, m.useTLS)
	rawURL, _ := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	sizesLog := make([]int, 0, maxSize-minSize+1)
	t.Cleanup(func() {
		t.Logf("auth all-sizes sweep matrix=%s sizes=%d..%d(%d) totalOffsets=%d totalSubtests=%d elapsed=%v",
			m.name(), minSize, maxSize, len(sizesLog), totalOffsets, totalSubtests, time.Since(start))
	})
	for size := minSize; size <= maxSize; size++ {
		size := size
		sizesLog = append(sizesLog, size)
		token := p0ptPayload(size, seed)
		prof := p0asCalibrateAuth(t, calibURL, m, token)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated AUTH write calls = %d, want 1 (single wrapper Write)", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated AUTH write bytes = %d, want > 0", size, prof.writeBytes)
		}
		if prof.writeBytes < int64(4+size) {
			t.Fatalf("size=%d: calibrated AUTH write bytes=%d < protocol frame len=%d", size, prof.writeBytes, 4+size)
		}
		offsets := int(prof.writeBytes)
		totalOffsets += offsets
		t.Logf("auth all-sizes matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, 4+size, prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%03d/off_%03d", size, off), func(t *testing.T) {
				t.Parallel()
				p0asRunAuthOffset(t, rawURL, m, off, prof, token)
			})
		}
	}
}

// TestP0PayloadAllSizesSweepData 穷举 plain WebSocket 数据帧 payload 尺寸
// 65..128（single_writer 与 legacy 全偏移），以及 TLS 子集 65..80
// （single_writer 全偏移），每个尺寸的所有 wrapper 写字节偏移 0..(writeLen-1)。
func TestP0PayloadAllSizesSweepData(t *testing.T) {
	t.Run("ws_"+WriteEngineSingleWriter+"_sizes_65_128", func(t *testing.T) {
		p0asSweepDataRange(t, p0asMatrix{useTLS: false, mode: WriteEngineSingleWriter}, p0asPlainDataMin, p0asPlainDataMax, 0x81)
	})
	t.Run("ws_"+WriteEngineLegacy+"_sizes_65_128", func(t *testing.T) {
		p0asSweepDataRange(t, p0asMatrix{useTLS: false, mode: WriteEngineLegacy}, p0asPlainDataMin, p0asPlainDataMax, 0x82)
	})
	t.Run("tls_"+WriteEngineSingleWriter+"_sizes_65_80", func(t *testing.T) {
		p0asSweepDataRange(t, p0asMatrix{useTLS: true, mode: WriteEngineSingleWriter}, p0asTLSDataMin, p0asTLSDataMax, 0x83)
	})
}

// TestP0PayloadAllSizesSweepAuth 穷举 plain WebSocket AUTH 帧 payload 尺寸
// 65..80（single_writer 与 legacy 全偏移），每个尺寸的所有 wrapper 写字节偏移。
func TestP0PayloadAllSizesSweepAuth(t *testing.T) {
	t.Run("ws_"+WriteEngineSingleWriter+"_sizes_65_80", func(t *testing.T) {
		p0asSweepAuthRange(t, p0asMatrix{useTLS: false, mode: WriteEngineSingleWriter}, p0asAuthMin, p0asAuthMax, 0x84)
	})
	t.Run("ws_"+WriteEngineLegacy+"_sizes_65_80", func(t *testing.T) {
		p0asSweepAuthRange(t, p0asMatrix{useTLS: false, mode: WriteEngineLegacy}, p0asAuthMin, p0asAuthMax, 0x85)
	})
}
