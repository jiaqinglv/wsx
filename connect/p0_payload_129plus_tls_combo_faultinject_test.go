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

// p0plt 前缀用于本文件的 payload 129+ × wrapper 全写字节偏移短写穷举与
// TLS 超时/重试组合测试，避免与其他故障注入测试冲突。

const (
	p0pltPlainDataMin = 129
	p0pltPlainDataMax = 256
	p0pltTLSDataMin   = 129
	// Full 129..192 in both TLS modes measured ~27.9s normal on the 4-core
	// runner; reduced to 129..160 (the prompt's explicit fallback) so the
	// complete file stays within the normal/race budget while plain
	// single_writer keeps full 129..256 coverage.
	p0pltTLSDataMax = 160
	p0pltAuthMin    = 129
	p0pltAuthMax    = 160
	// Plain legacy keeps full offsets through 160 and representative offsets
	// above it; full offsets for 129..256 in both plain modes took >36s normal
	// and would exceed the race budget.
	p0pltLegacyFullMax = 160
)

var p0pltTLSRetrySizes = []int{129, 192, 256}

type p0pltWriteProfile struct {
	writeCalls int64
	writeBytes int64
	closeCalls int64
	closeBytes int64
}

type p0pltMatrix struct {
	useTLS bool
	mode   string
}

func (m p0pltMatrix) name() string {
	if m.useTLS {
		return "tls_" + m.mode
	}
	return "ws_" + m.mode
}

func p0pltStartAndWaitInitialHeartbeat(t *testing.T, c *ClientConnect, recv <-chan asyncRecvFrame, statsFn func() p0WriteCounters) p0WriteCounters {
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

// p0pltCalibrateData 成功发送一次目标数据帧并返回 wrapper 观察到的帧写与
// 关闭写（TLS 下为 close_notify）的调用次数与字节数。
func p0pltCalibrateData(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0pltMatrix, frame []byte) p0pltWriteProfile {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0pltStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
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
	return p0pltWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

// p0pltCalibrateAuth 不调用 Start，避免认证成功后初始心跳与统计窗口竞争。
func p0pltCalibrateAuth(t *testing.T, rawURL string, m p0pltMatrix, token []byte) p0pltWriteProfile {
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
	return p0pltWriteProfile{
		writeCalls: afterSend.calls - base.calls,
		writeBytes: afterSend.bytes - base.bytes,
		closeCalls: afterClose.calls - afterSend.calls,
		closeBytes: afterClose.bytes - afterSend.bytes,
	}
}

func p0pltRunDataOffset(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0pltMatrix, off int, prof p0pltWriteProfile, frame []byte) {
	t.Helper()
	c, wrapper := p0DialWrapperClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    time.Second,
	}, m.useTLS)
	base := p0pltStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)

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
			t.Fatalf("off=%d: single_writer write stats = %+v, want calls=%d bytes=%d (closeCalls=%d closeBytes=%d)",
				off, after, wantCalls, wantBytes, prof.closeCalls, prof.closeBytes)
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

func p0pltRunAuthOffset(t *testing.T, rawURL string, m p0pltMatrix, off int, prof p0pltWriteProfile, token []byte) {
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
	data := connectCovRawFrame(connectBinaryType, []byte("p0plt-auth-followup"))
	if m.mode == WriteEngineSingleWriter {
		p0WaitStatus(t, c, ws.CLOSED, "single_writer did not converge to CLOSED after AUTH short write")
		afterAuth := wrapper.stats()
		wantCalls := base.calls + 1 + prof.closeCalls
		wantBytes := base.bytes + int64(off) + prof.closeBytes
		if afterAuth.calls != wantCalls || afterAuth.bytes != wantBytes {
			t.Fatalf("off=%d: AUTH write stats = %+v, want calls=%d bytes=%d (closeCalls=%d closeBytes=%d)",
				off, afterAuth, wantCalls, wantBytes, prof.closeCalls, prof.closeBytes)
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

// p0pltRepresentativeOffsets 返回确定性代表偏移（去重并保序）：0、n/4、
// n/2、3n/4、n-1。
func p0pltRepresentativeOffsets(writeBytes int64) []int {
	n := int(writeBytes)
	if n <= 1 {
		return []int{0}
	}
	raw := []int{0, n / 4, n / 2, (3 * n) / 4, n - 1}
	seen := make(map[int]bool, len(raw))
	out := make([]int, 0, len(raw))
	for _, off := range raw {
		if off < 0 || off >= n || seen[off] {
			continue
		}
		seen[off] = true
		out = append(out, off)
	}
	return out
}

func p0pltSweepDataRange(t *testing.T, m p0pltMatrix, minSize, maxSize, fullMaxSize int, seed byte) {
	t.Helper()
	start := time.Now()
	calibURL, calibRecv := p0swNewRecvServer(t, m.useTLS)
	rawURL, recv := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	totalFullSizes := 0
	sizesLog := make([]int, 0, maxSize-minSize+1)
	t.Cleanup(func() {
		t.Logf("data 129+ sweep matrix=%s sizes=%d..%d(%d) fullOffsetsSizes=%d totalOffsets=%d totalSubtests=%d elapsed=%v",
			m.name(), minSize, maxSize, len(sizesLog), totalFullSizes, totalOffsets, totalSubtests, time.Since(start))
	})
	for size := minSize; size <= maxSize; size++ {
		size := size
		sizesLog = append(sizesLog, size)
		frame := connectCovRawFrame(connectBinaryType, p0ptPayload(size, seed))
		if len(frame) <= size {
			t.Fatalf("size=%d: protocol frame len=%d, want > payload size", size, len(frame))
		}
		prof := p0pltCalibrateData(t, calibURL, calibRecv, m, frame)
		if prof.writeCalls != 1 {
			t.Fatalf("size=%d: calibrated data write calls = %d, want 1 (single wrapper Write)", size, prof.writeCalls)
		}
		if prof.writeBytes <= 0 {
			t.Fatalf("size=%d: calibrated data write bytes = %d, want > 0", size, prof.writeBytes)
		}
		if prof.writeBytes < int64(len(frame)) {
			t.Fatalf("size=%d: calibrated write bytes=%d < protocol frame len=%d", size, prof.writeBytes, len(frame))
		}
		var offsets []int
		full := size <= fullMaxSize
		if full {
			totalFullSizes++
			offsets = make([]int, int(prof.writeBytes))
			for i := range offsets {
				offsets[i] = i
			}
		} else {
			offsets = p0pltRepresentativeOffsets(prof.writeBytes)
		}
		totalOffsets += len(offsets)
		t.Logf("data 129+ matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d fullOffsets=%v offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, len(frame), prof.writeBytes, full, len(offsets), prof.closeCalls, prof.closeBytes)
		for _, off := range offsets {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%03d/off_%03d", size, off), func(t *testing.T) {
				t.Parallel()
				p0pltRunDataOffset(t, rawURL, recv, m, off, prof, frame)
			})
		}
	}
}

func p0pltSweepAuthRange(t *testing.T, m p0pltMatrix, minSize, maxSize int, seed byte) {
	t.Helper()
	start := time.Now()
	calibURL, _ := p0swNewRecvServer(t, m.useTLS)
	rawURL, _ := p0swNewRecvServer(t, m.useTLS)
	totalOffsets := 0
	totalSubtests := 0
	sizesLog := make([]int, 0, maxSize-minSize+1)
	t.Cleanup(func() {
		t.Logf("auth 129+ sweep matrix=%s sizes=%d..%d(%d) totalOffsets=%d totalSubtests=%d elapsed=%v",
			m.name(), minSize, maxSize, len(sizesLog), totalOffsets, totalSubtests, time.Since(start))
	})
	for size := minSize; size <= maxSize; size++ {
		size := size
		sizesLog = append(sizesLog, size)
		token := p0ptPayload(size, seed)
		prof := p0pltCalibrateAuth(t, calibURL, m, token)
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
		t.Logf("auth 129+ matrix=%s payloadSize=%d protocolFrameLen=%d wrapperWriteBytes=%d offsets=%d closeCalls=%d closeBytes=%d",
			m.name(), size, 4+size, prof.writeBytes, offsets, prof.closeCalls, prof.closeBytes)
		for off := 0; off < offsets; off++ {
			off := off
			totalSubtests++
			t.Run(fmt.Sprintf("size_%03d/off_%03d", size, off), func(t *testing.T) {
				t.Parallel()
				p0pltRunAuthOffset(t, rawURL, m, off, prof, token)
			})
		}
	}
}

// TestP0Payload129PlusDataSweep 穷举数据帧 payload 129..256（plain
// single_writer 全偏移）与 129..160（plain legacy 全偏移，161..256 使用
// 代表偏移；TLS single_writer/legacy 全偏移）每个尺寸的 wrapper 写字节
// 偏移短写（含 TLS close_notify 精确统计）。
func TestP0Payload129PlusDataSweep(t *testing.T) {
	t.Run("ws_"+WriteEngineSingleWriter+"_sizes_129_256", func(t *testing.T) {
		p0pltSweepDataRange(t, p0pltMatrix{useTLS: false, mode: WriteEngineSingleWriter}, p0pltPlainDataMin, p0pltPlainDataMax, p0pltPlainDataMax, 0x91)
	})
	t.Run("ws_"+WriteEngineLegacy+"_sizes_129_256", func(t *testing.T) {
		p0pltSweepDataRange(t, p0pltMatrix{useTLS: false, mode: WriteEngineLegacy}, p0pltPlainDataMin, p0pltPlainDataMax, p0pltLegacyFullMax, 0x92)
	})
	t.Run("tls_"+WriteEngineSingleWriter+"_sizes_129_160", func(t *testing.T) {
		p0pltSweepDataRange(t, p0pltMatrix{useTLS: true, mode: WriteEngineSingleWriter}, p0pltTLSDataMin, p0pltTLSDataMax, p0pltTLSDataMax, 0x93)
	})
	t.Run("tls_"+WriteEngineLegacy+"_sizes_129_160", func(t *testing.T) {
		p0pltSweepDataRange(t, p0pltMatrix{useTLS: true, mode: WriteEngineLegacy}, p0pltTLSDataMin, p0pltTLSDataMax, p0pltTLSDataMax, 0x94)
	})
}

// TestP0Payload129PlusAuthSweep 穷举 plain AUTH 帧 payload 129..160 在
// single_writer 下每个尺寸的 wrapper 全写字节偏移短写。
func TestP0Payload129PlusAuthSweep(t *testing.T) {
	t.Run("ws_"+WriteEngineSingleWriter+"_sizes_129_160", func(t *testing.T) {
		p0pltSweepAuthRange(t, p0pltMatrix{useTLS: false, mode: WriteEngineSingleWriter}, p0pltAuthMin, p0pltAuthMax, 0x95)
	})
}

// p0pltCalibrateCloseWrites 测量同矩阵下一次显式 Close 的底层写次数/字节
// （TLS 下为 close_notify）。
func p0pltCalibrateCloseWrites(t *testing.T, rawURL string, m p0pltMatrix) p0WriteCounters {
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

// p0pltRunTimeoutRetry 在 TLS 写超时后验证显式重试不会被隐式重发：
// 重试立即返回错误/已关闭且不产生额外写；随后显式 Close 有界收敛。
// 生产语义不保证超时后自动重发，也不支持在原连接上成功重试。
func p0pltRunTimeoutRetry(t *testing.T, rawURL string, recv <-chan asyncRecvFrame, m p0pltMatrix, closeProf p0WriteCounters, payloadSize int) {
	t.Helper()
	const writeTimeout = 50 * time.Millisecond
	if closeProf.calls != 1 || closeProf.bytes <= 0 {
		t.Fatalf("close calibration = %+v, want exactly one TLS close_notify write with bytes>0", closeProf)
	}
	c, wrapper := p0ptDialTimeoutClient(t, rawURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		NoAuth:          true,
		WriteEngineMode: m.mode,
		WriteTimeout:    writeTimeout,
	}, m.useTLS)
	base := p0ptStartAndWaitInitialHeartbeat(t, c, recv, wrapper.stats)
	wrapper.armNextWriteDeadline()

	frame := connectCovRawFrame(connectBinaryType, p0ptPayload(payloadSize, 0x96))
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
		if got := wrapper.stats(); got != afterTimeout {
			t.Fatalf("single_writer writes after settle = %+v, want %+v", got, afterTimeout)
		}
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

// TestP0Payload129PlusTLSRetryCombos 验证 TLS 下代表性大 payload 尺寸
// 129/192/256 的写超时/显式重试组合：超时错误暴露、owned 回调恰好一次、
// 重试不产生写入、single_writer 关闭收敛 / legacy 粘性错误语义，且所有写
// （含 TLS close_notify）与校准精确一致，不假设任何自动 resend。
func TestP0Payload129PlusTLSRetryCombos(t *testing.T) {
	for _, mode := range []string{WriteEngineLegacy, WriteEngineSingleWriter} {
		m := p0pltMatrix{useTLS: true, mode: mode}
		t.Run(m.name(), func(t *testing.T) {
			rawURL, recv := p0swNewRecvServer(t, true)
			closeProf := p0pltCalibrateCloseWrites(t, rawURL, m)
			for _, size := range p0pltTLSRetrySizes {
				size := size
				t.Run(fmt.Sprintf("size_%03d", size), func(t *testing.T) {
					p0pltRunTimeoutRetry(t, rawURL, recv, m, closeProf, size)
				})
			}
		})
	}
}
