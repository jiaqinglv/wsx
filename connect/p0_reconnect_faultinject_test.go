//go:build ws_faultinject

package connect

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// p0rc 前缀用于本文件的 P0 reconnect/supervisor/outbox 故障注入辅助，
// 避免与其他 P0 测试文件的辅助/测试名称冲突。

const (
	p0rcWait      = 2 * time.Second
	p0rcCloseWait = 3 * time.Second
)

func p0rcFrameType(data []byte) ws.ClientMessageType {
	if len(data) < 4 {
		return 0
	}
	return ws.ClientMessageType(binary.BigEndian.Uint32(data[:4]))
}

func p0rcRawFrame(payload string) []byte {
	return connectCovRawFrame(100, []byte(payload))
}

// p0rcNewFrameServer 创建只转发业务帧（过滤 HEARTBEAT/AUTH）的测试服务端。
func p0rcNewFrameServer(t *testing.T) (*testWSServer, chan []byte) {
	t.Helper()
	frames := make(chan []byte, 256)
	ts := newTestWSServer(t, func(_ int, data []byte) {
		typ := p0rcFrameType(data)
		if typ == ws.HEARTBEAT || typ == ws.AUTH {
			return
		}
		select {
		case frames <- append([]byte(nil), data...):
		default:
			t.Errorf("p0rc test server frame buffer overflow")
		}
	})
	return ts, frames
}

func p0rcWaitFrame(t *testing.T, frames <-chan []byte, desc string) []byte {
	t.Helper()
	select {
	case got := <-frames:
		return got
	case <-time.After(p0rcWait):
		t.Fatalf("%s: timed out waiting for business frame", desc)
		return nil
	}
}

func p0rcWaitAsyncBusinessFrame(t *testing.T, ch <-chan asyncRecvFrame, desc string) []byte {
	t.Helper()
	timer := time.NewTimer(p0rcWait)
	defer timer.Stop()
	for {
		select {
		case f := <-ch:
			typ := p0rcFrameType(f.data)
			if typ == ws.HEARTBEAT || typ == ws.AUTH {
				continue
			}
			return f.data
		case <-timer.C:
			t.Fatalf("%s: timed out waiting for business frame", desc)
			return nil
		}
	}
}

func p0rcDrainFrames(frames <-chan []byte) [][]byte {
	var out [][]byte
	for {
		select {
		case got := <-frames:
			out = append(out, got)
		default:
			return out
		}
	}
}

func p0rcAssertFrameEqual(t *testing.T, got, want []byte, desc string) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("%s: got %x, want %x", desc, got, want)
	}
}

func p0rcSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(p0rcWait):
		t.Fatalf("%s: timed out waiting for signal", desc)
	}
}

func p0rcCloseBounded(t *testing.T, rc *ReconnectClient) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- rc.CloseContext(context.Background()) }()
	select {
	case err := <-done:
		return err
	case <-time.After(p0rcCloseWait):
		t.Fatalf("ReconnectClient.CloseContext did not return within %s", p0rcCloseWait)
		return nil
	}
}

func p0rcAssertReconnectDrained(t *testing.T, rc *ReconnectClient) {
	t.Helper()
	if done := rc.reconnectWaitDoneChan(); done != nil {
		select {
		case <-done:
		case <-time.After(p0rcWait):
			t.Fatal("reconnect loop did not exit")
		}
	}
	if done := rc.notifierDone(); done != nil {
		select {
		case <-done:
		case <-time.After(p0rcWait):
			t.Fatal("notify loop did not exit")
		}
	}
	if gid := rc.reconnectGID.Load(); gid != 0 {
		t.Fatalf("reconnectGID = %d, want 0", gid)
	}
	rc.notifyMu.Lock()
	inflight := rc.notifyTerminalInflight
	reserved := len(rc.notifySessionReserved)
	rc.notifyMu.Unlock()
	if inflight != 0 || reserved != 0 {
		t.Fatalf("terminal notify inflight=%d reserved=%d, want 0/0", inflight, reserved)
	}
}

func p0rcWaitGoroutinesSettled(t *testing.T, baseline, slack int, desc string) {
	t.Helper()
	deadline := time.Now().Add(p0rcWait)
	for runtime.NumGoroutine() > baseline+slack {
		if time.Now().After(deadline) {
			t.Fatalf("%s: goroutines=%d, baseline=%d slack=%d", desc, runtime.NumGoroutine(), baseline, slack)
		}
		runtime.Gosched()
	}
}

// p0rcLogCapture 并发安全日志捕获器，通知通道只用于事件驱动等待。
type p0rcLogCapture struct {
	mu     sync.Mutex
	msgs   []string
	notify chan string
}

func newP0rcLogCapture() *p0rcLogCapture {
	return &p0rcLogCapture{notify: make(chan string, 256)}
}

func (h *p0rcLogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (h *p0rcLogCapture) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.msgs = append(h.msgs, r.Message)
	h.mu.Unlock()
	select {
	case h.notify <- r.Message:
	default:
	}
	return nil
}

func (h *p0rcLogCapture) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *p0rcLogCapture) WithGroup(string) slog.Handler      { return h }

func (h *p0rcLogCapture) waitMessage(t *testing.T, want, desc string) {
	t.Helper()
	timer := time.NewTimer(p0rcWait)
	defer timer.Stop()
	for {
		select {
		case got := <-h.notify:
			if got == want {
				return
			}
		case <-timer.C:
			h.mu.Lock()
			msgs := append([]string(nil), h.msgs...)
			h.mu.Unlock()
			t.Fatalf("%s: log %q not observed; logs=%v", desc, want, msgs)
		}
	}
}

func (h *p0rcLogCapture) countMessage(want string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, msg := range h.msgs {
		if msg == want {
			n++
		}
	}
	return n
}

// p0rcRejectDataWriteConn 允许 HTTP 握手写通过，拒绝握手后的 WebSocket 帧写
// （客户端帧首字节 FIN 位为 1，而 HTTP "GET " 首字节高位为 0），用于确定性
// 注入重连会话数据写失败且不产生半帧。
type p0rcRejectDataWriteConn struct {
	net.Conn
	reject atomic.Bool
	writes atomic.Int64
}

func newP0rcRejectDataWriteConn(conn net.Conn) *p0rcRejectDataWriteConn {
	c := &p0rcRejectDataWriteConn{Conn: conn}
	c.reject.Store(true)
	return c
}

func (c *p0rcRejectDataWriteConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	if c.reject.Load() && len(p) > 0 && p[0]&0x80 != 0 {
		return 0, errors.New("p0rc injected websocket frame write failure")
	}
	return c.Conn.Write(p)
}

// TestP0ReconnectFaultSupervisorFencing 验证 supervisor 模式下旧会话迟到
// OnClose/OnBinary/OnError 在新会话活跃期间被 fencing：不改变 current、不消费/释放
// 新会话预留终态槽位、不派发用户回调；通知排序、终态槽位与背压保持，Close 有界且无泄漏。
func TestP0ReconnectFaultSupervisorFencing(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ts := newTestWSServer(t, nil)

	var (
		notifyMu sync.Mutex
		order    []string
	)
	appendOrder := func(label string) {
		notifyMu.Lock()
		order = append(order, label)
		notifyMu.Unlock()
	}
	reconnected := make(chan int, 4)
	closedIDs := make(chan int64, 4)
	var binaryCalls atomic.Int32
	var errorCalls atomic.Int32

	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ID:              21,
			Name:            "p0rc-supervisor",
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			Logger:          newBenchLogging(),
		},
		MinBackoff:              5 * time.Millisecond,
		MaxBackoff:              5 * time.Millisecond,
		Jitter:                  -1,
		StableDuration:          time.Hour,
		TerminalNotifyQueueSize: 1,
		CloseTimeout:            time.Second,
		SupervisorMode:          ReconnectSupervisorSupervisor,
		Logger:                  newBenchLogging(),
		OnReconnect: func(attempt int) {
			reconnected <- attempt
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.SetOnClose(func(id int64, _ string) error {
		appendOrder("close")
		closedIDs <- id
		return nil
	})
	rc.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error {
		binaryCalls.Add(1)
		return nil
	})
	rc.SetOnError(func(ws.EventError, error) {
		errorCalls.Add(1)
	})
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	conn1 := <-ts.newConn
	waitFor(t, p0rcWait, func() bool { return rc.Current() != nil }, "first session not connected")
	oldClient := rc.Current()
	if gen := oldClient.sessionGeneration.Load(); gen != 1 {
		t.Fatalf("first generation = %d, want 1", gen)
	}
	oldClose := oldClient.onCloseHandler()
	oldBinary := oldClient.onBinaryMessageHandler()
	oldError := oldClient.onErrorHandler()
	if oldClose == nil || oldBinary == nil || oldError == nil {
		t.Fatal("first session handlers not installed")
	}

	_ = conn1.Close()
	select {
	case id := <-closedIDs:
		if id != 21 {
			t.Fatalf("first OnClose id = %d, want 21", id)
		}
	case <-time.After(p0rcWait):
		t.Fatal("first session OnClose not delivered")
	}
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("OnReconnect attempt = %d, want 1", attempt)
		}
	case <-time.After(p0rcWait):
		t.Fatal("OnReconnect not delivered")
	}
	waitFor(t, p0rcWait, func() bool {
		cur := rc.Current()
		return cur != nil && cur != oldClient
	}, "second session not connected")
	newClient := rc.Current()
	if gen := newClient.sessionGeneration.Load(); gen != 2 {
		t.Fatalf("second generation = %d, want 2", gen)
	}

	snapshotNotify := func() (int, int, bool, bool) {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		_, hasOld := rc.notifySessionReserved[oldClient]
		_, hasNew := rc.notifySessionReserved[newClient]
		return rc.notifyTerminalInflight, len(rc.notifySessionReserved), hasOld, hasNew
	}
	inflight, reserved, hasOld, hasNew := snapshotNotify()
	if inflight != 1 || reserved != 1 || hasOld || !hasNew {
		t.Fatalf("notify state before stale callbacks: inflight=%d reserved=%d old=%v new=%v", inflight, reserved, hasOld, hasNew)
	}

	// 新会话活跃期间投递旧会话迟到回调/错误/关闭（多次调用保持幂等）。
	errorBefore := errorCalls.Load()
	binaryBefore := binaryCalls.Load()
	msg := []byte("stale-binary")
	if err := oldBinary(100, oldClient, &msg); err != nil {
		t.Fatalf("stale OnBinary err = %v", err)
	}
	oldError(ws.WS_READ_MESSAGE_ERROR, errors.New("stale-error"))
	for i := 0; i < 2; i++ {
		if err := oldClose(oldClient.GetID(), oldClient.GetName()); err != nil {
			t.Fatalf("stale OnClose[%d] err = %v", i, err)
		}
	}
	if rc.Current() != newClient {
		t.Fatal("stale callbacks mutated current session")
	}
	if binaryCalls.Load() != binaryBefore || errorCalls.Load() != errorBefore {
		t.Fatalf("stale callbacks invoked user handlers: binary=%d->%d error=%d->%d",
			binaryBefore, binaryCalls.Load(), errorBefore, errorCalls.Load())
	}
	select {
	case id := <-closedIDs:
		t.Fatalf("stale old session produced duplicate OnClose id=%d", id)
	default:
	}
	inflight, reserved, hasOld, hasNew = snapshotNotify()
	if inflight != 1 || reserved != 1 || hasOld || !hasNew {
		t.Fatalf("stale callbacks mutated notify slots: inflight=%d reserved=%d old=%v new=%v", inflight, reserved, hasOld, hasNew)
	}

	// 容量 1 已被新会话预留占满：终态背压返回 ErrReconnectNotifyFull，旧会话迟到关闭不得释放槽位。
	rc.mu.Lock()
	_, enqErr := rc.enqueueNotifyLocked(func() {}, true, true)
	rc.mu.Unlock()
	if !errors.Is(enqErr, ErrReconnectNotifyFull) {
		t.Fatalf("terminal enqueue while reserved err = %v, want ErrReconnectNotifyFull", enqErr)
	}
	backpressureBefore := rc.TerminalNotifyBackpressureCount()
	if backpressureBefore != 1 {
		t.Fatalf("backpressure = %d, want 1", backpressureBefore)
	}
	if err := oldClose(oldClient.GetID(), oldClient.GetName()); err != nil {
		t.Fatalf("stale OnClose after backpressure err = %v", err)
	}
	if got := rc.TerminalNotifyBackpressureCount(); got != backpressureBefore {
		t.Fatalf("stale OnClose changed backpressure %d -> %d", backpressureBefore, got)
	}
	inflight, _, _, _ = snapshotNotify()
	if inflight != 1 {
		t.Fatalf("stale OnClose released active slot: inflight=%d, want 1", inflight)
	}

	// 通知 FIFO：阻塞通知器后入队 A/B 并关闭客户端，终态 OnClose 在队列尾部且槽位保留。
	notifyMu.Lock()
	order = nil
	notifyMu.Unlock()
	entered := make(chan struct{})
	release := make(chan struct{})
	rc.enqueueCallback(func() {
		appendOrder("block")
		close(entered)
		<-release
	})
	p0rcSignal(t, entered, "notifier did not enter blocking callback")
	rc.enqueueCallback(func() { appendOrder("A") })
	rc.enqueueCallback(func() { appendOrder("B") })

	closeRes := make(chan error, 1)
	go func() { closeRes <- rc.CloseContext(context.Background()) }()
	p0rcSignal(t, rc.Done(), "Done not closed")
	waitFor(t, p0rcWait, func() bool {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		return rc.notifyTerminalCount == 1 && rc.notifyTerminalInflight == 1
	}, "final OnClose terminal slot not preserved/queued")
	select {
	case id := <-closedIDs:
		t.Fatalf("OnClose delivered while notifier blocked: id=%d", id)
	default:
	}
	select {
	case err := <-closeRes:
		t.Fatalf("CloseContext returned while notifier callback blocked: err=%v", err)
	default:
	}
	close(release)
	select {
	case err := <-closeRes:
		if err != nil {
			t.Fatalf("CloseContext err = %v", err)
		}
	case <-time.After(p0rcCloseWait):
		t.Fatal("CloseContext did not return after releasing notifier")
	}
	notifyMu.Lock()
	gotOrder := append([]string(nil), order...)
	notifyMu.Unlock()
	wantOrder := []string{"block", "A", "B", "close"}
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("notification order = %v, want %v", gotOrder, wantOrder)
	}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("notification order = %v, want %v", gotOrder, wantOrder)
		}
	}
	select {
	case id := <-closedIDs:
		if id != 21 {
			t.Fatalf("final OnClose id = %d, want 21", id)
		}
	case <-time.After(p0rcWait):
		t.Fatal("final OnClose not delivered")
	}
	select {
	case id := <-closedIDs:
		t.Fatalf("unexpected extra OnClose id=%d", id)
	default:
	}
	p0rcAssertReconnectDrained(t, rc)
	p0rcWaitGoroutinesSettled(t, baseline, 10, "supervisor goroutines not settled")
}

// TestP0ReconnectFaultOutboxFlushReconnect 验证 opt-in outbox 的 Size/MaxBytes/reject
// 配置、重连后 FIFO 恰好一次重放、被拒绝帧不会静默补发，以及默认关闭 outbox 时断线
// 发送明确失败且重连后无任何静默重放。
func TestP0ReconnectFaultOutboxFlushReconnect(t *testing.T) {
	baseConf := func(url string, dialer *websocket.Dialer) ReconnectConfig {
		return ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      url,
				NoAuth:          true,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Dialer:          dialer,
				Logger:          newBenchLogging(),
			},
			MinBackoff:     5 * time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   time.Second,
			Logger:         newBenchLogging(),
		}
	}

	t.Run("size_reject_fifo_exactly_once", func(t *testing.T) {
		ts, frames := p0rcNewFrameServer(t)
		secondDial := make(chan struct{})
		release := make(chan struct{})
		var dials atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(secondDial)
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		conf := baseConf(ts.wsURL, dialer)
		conf.Outbox = OutboxConfig{Enabled: true, Size: 2, MaxBytes: 4096}
		reconnected := make(chan int, 4)
		conf.OnReconnect = func(attempt int) { reconnected <- attempt }
		rc, err := NewReconnectClient(context.Background(), conf)
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		_ = conn1.Close()
		p0rcSignal(t, secondDial, "second dial did not start")
		waitFor(t, p0rcWait, func() bool { return rc.Current() == nil }, "current not cleared during reconnect")

		f1 := p0rcRawFrame("p0rc-outbox-1")
		f2 := p0rcRawFrame("p0rc-outbox-2")
		f3 := p0rcRawFrame("p0rc-outbox-3")
		if err := rc.SendBytes(&f1); err != nil {
			t.Fatalf("SendBytes f1: %v", err)
		}
		if err := rc.SendBytes(&f2); err != nil {
			t.Fatalf("SendBytes f2: %v", err)
		}
		if got := rc.OutboxLen(); got != 2 {
			t.Fatalf("OutboxLen = %d, want 2", got)
		}
		if err := rc.SendBytes(&f3); !errors.Is(err, ws.ErrSendQueueFull) {
			t.Fatalf("SendBytes full err = %v, want ErrSendQueueFull", err)
		}
		if got := rc.OutboxLen(); got != 2 {
			t.Fatalf("OutboxLen after reject = %d, want 2", got)
		}

		close(release)
		select {
		case attempt := <-reconnected:
			if attempt != 1 {
				t.Fatalf("OnReconnect attempt = %d, want 1", attempt)
			}
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnect not delivered")
		}
		marker := p0rcRawFrame("p0rc-outbox-marker")
		if err := rc.SendBytes(&marker); err != nil {
			t.Fatalf("SendBytes marker: %v", err)
		}
		for i, want := range [][]byte{f1, f2, marker} {
			p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, fmt.Sprintf("frame %d", i)), want, fmt.Sprintf("outbox replay frame %d", i))
		}
		if got := rc.OutboxLen(); got != 0 {
			t.Fatalf("OutboxLen after flush = %d, want 0", got)
		}
		if extra := p0rcDrainFrames(frames); len(extra) != 0 {
			t.Fatalf("unexpected extra frames after marker: %d", len(extra))
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
	})

	t.Run("max_bytes_reject", func(t *testing.T) {
		ts, frames := p0rcNewFrameServer(t)
		secondDial := make(chan struct{})
		release := make(chan struct{})
		var dials atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(secondDial)
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		conf := baseConf(ts.wsURL, dialer)
		conf.Outbox = OutboxConfig{Enabled: true, Size: 10, MaxBytes: 12}
		reconnected := make(chan int, 4)
		conf.OnReconnect = func(attempt int) { reconnected <- attempt }
		rc, err := NewReconnectClient(context.Background(), conf)
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		_ = conn1.Close()
		p0rcSignal(t, secondDial, "second dial did not start")
		waitFor(t, p0rcWait, func() bool { return rc.Current() == nil }, "current not cleared during reconnect")

		oversize := p0rcRawFrame("0123456789") // 14 bytes > 12
		if err := rc.SendBytes(&oversize); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("oversize outbox err = %v, want ErrQueuedBytesExceeded", err)
		}
		accepted := p0rcRawFrame("1234") // 8 bytes
		if err := rc.SendBytes(&accepted); err != nil {
			t.Fatalf("accepted outbox frame: %v", err)
		}
		second := p0rcRawFrame("5678") // 8 bytes, cumulative 16 > 12
		if err := rc.SendBytes(&second); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("cumulative outbox err = %v, want ErrQueuedBytesExceeded", err)
		}
		if got := rc.OutboxLen(); got != 1 {
			t.Fatalf("OutboxLen = %d, want 1", got)
		}

		close(release)
		select {
		case <-reconnected:
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnect not delivered")
		}
		marker := p0rcRawFrame("p0rc-outbox-bytes-marker")
		if err := rc.SendBytes(&marker); err != nil {
			t.Fatalf("SendBytes marker: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "accepted frame"), accepted, "accepted outbox frame")
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "marker"), marker, "post-flush marker")
		if extra := p0rcDrainFrames(frames); len(extra) != 0 {
			t.Fatalf("unexpected frames after marker: %d", len(extra))
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
	})

	t.Run("default_off_no_replay", func(t *testing.T) {
		ts, frames := p0rcNewFrameServer(t)
		secondDial := make(chan struct{})
		release := make(chan struct{})
		var dials atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(secondDial)
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		conf := baseConf(ts.wsURL, dialer)
		reconnected := make(chan int, 4)
		conf.OnReconnect = func(attempt int) { reconnected <- attempt }
		rc, err := NewReconnectClient(context.Background(), conf)
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if rc.outbox != nil || rc.OutboxLen() != 0 {
			t.Fatal("default outbox must be disabled")
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		before := p0rcRawFrame("p0rc-default-before")
		if err := rc.SendBytes(&before); err != nil {
			t.Fatalf("SendBytes before disconnect: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "before disconnect frame"), before, "pre-disconnect frame")
		_ = conn1.Close()
		p0rcSignal(t, secondDial, "second dial did not start")
		waitFor(t, p0rcWait, func() bool { return rc.Current() == nil }, "current not cleared during reconnect")

		disconnected := p0rcRawFrame("p0rc-default-disconnected")
		if err := rc.SendBytes(&disconnected); !errors.Is(err, ErrReconnectNotConnected) {
			t.Fatalf("disconnected SendBytes err = %v, want ErrReconnectNotConnected", err)
		}
		text := []byte("p0rc-default-text")
		if err := rc.SendText(&text); !errors.Is(err, ErrReconnectNotConnected) {
			t.Fatalf("disconnected SendText err = %v, want ErrReconnectNotConnected", err)
		}
		if err := rc.SendData(100, map[string]string{"k": "v"}); !errors.Is(err, ErrReconnectNotConnected) {
			t.Fatalf("disconnected SendData err = %v, want ErrReconnectNotConnected", err)
		}
		if rc.OutboxLen() != 0 {
			t.Fatalf("default off OutboxLen = %d, want 0", rc.OutboxLen())
		}

		close(release)
		select {
		case <-reconnected:
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnect not delivered")
		}
		marker := p0rcRawFrame("p0rc-default-marker")
		if err := rc.SendBytes(&marker); err != nil {
			t.Fatalf("SendBytes marker: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "marker after reconnect"), marker, "post-reconnect marker")
		if extra := p0rcDrainFrames(frames); len(extra) != 0 {
			t.Fatalf("default off outbox silently replayed %d frame(s)", len(extra))
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
	})
}

// TestP0ReconnectFaultOutboxFailureLoggedRetried 验证重连后 outbox flush 失败会记录
// 明确错误日志、保留待发帧（不静默丢弃/不重复发送），并在下一次重连成功后恰好一次补发。
func TestP0ReconnectFaultOutboxFailureLoggedRetried(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ts, frames := p0rcNewFrameServer(t)
	logs := newP0rcLogCapture()
	logger := slog.New(logs)

	thirdDialEntered := make(chan struct{})
	releaseThird := make(chan struct{})
	var dials atomic.Int32
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			n := dials.Add(1)
			if n == 3 {
				close(thirdDialEntered)
				select {
				case <-releaseThird:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if n == 2 {
				return newP0rcRejectDataWriteConn(raw), nil
			}
			return raw, nil
		},
	}
	reconnected := make(chan int, 4)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			Dialer:          dialer,
			Logger:          logger,
		},
		MinBackoff:     5 * time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Jitter:         -1,
		StableDuration: time.Hour,
		CloseTimeout:   time.Second,
		Outbox:         OutboxConfig{Enabled: true, Size: 4, MaxBytes: 4096},
		Logger:         logger,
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
	conn1 := <-ts.newConn
	waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
	_ = conn1.Close()
	waitFor(t, p0rcWait, func() bool { return rc.Current() == nil }, "current not cleared during reconnect")

	outboxFrame := p0rcRawFrame("p0rc-flush-fail-retain")
	if err := rc.SendBytes(&outboxFrame); err != nil {
		t.Fatalf("enqueue outbox frame: %v", err)
	}
	if got := rc.OutboxLen(); got != 1 {
		t.Fatalf("OutboxLen before reconnect = %d, want 1", got)
	}

	// 第二次连接拒绝所有 WebSocket 帧写：outbox flush 失败必须记录日志并保留待发帧。
	p0rcSignal(t, thirdDialEntered, "third dial did not start after second session failure")
	logs.waitMessage(t, "reconnect outbox flush failed", "outbox flush failure log")
	if got := rc.OutboxLen(); got != 1 {
		t.Fatalf("failed flush dropped frame: OutboxLen=%d, want 1", got)
	}
	if extra := p0rcDrainFrames(frames); len(extra) != 0 {
		t.Fatalf("failed flush unexpectedly delivered %d frame(s)", len(extra))
	}
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("OnReconnect attempt after failed flush = %d, want 1", attempt)
		}
	case <-time.After(p0rcWait):
		t.Fatal("OnReconnect for failed-flush session not delivered")
	}

	close(releaseThird)
	select {
	case attempt := <-reconnected:
		if attempt != 2 {
			t.Fatalf("OnReconnect attempt after retry = %d, want 2", attempt)
		}
	case <-time.After(p0rcWait):
		t.Fatal("OnReconnect retry session not delivered")
	}
	marker := p0rcRawFrame("p0rc-flush-fail-marker")
	if err := rc.SendBytes(&marker); err != nil {
		t.Fatalf("SendBytes marker: %v", err)
	}
	p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "retried outbox frame"), outboxFrame, "retried outbox frame")
	p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "marker"), marker, "post-retry marker")
	if got := rc.OutboxLen(); got != 0 {
		t.Fatalf("OutboxLen after successful retry = %d, want 0", got)
	}
	if got := logs.countMessage("reconnect outbox flush failed"); got != 1 {
		t.Fatalf("outbox flush failure log count = %d, want 1", got)
	}
	if extra := p0rcDrainFrames(frames); len(extra) != 0 {
		t.Fatalf("duplicate frame after retry: %d", len(extra))
	}
	if err := p0rcCloseBounded(t, rc); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p0rcAssertReconnectDrained(t, rc)
	p0rcWaitGoroutinesSettled(t, baseline, 10, "outbox retry goroutines not settled")
}

// TestP0ReconnectFaultNotifyBackpressureCancel 验证通知队列/终态背压与重连/关闭交互：
// 终态槽位耗尽时 Start 返回 ErrReconnectNotifyFull；重连循环背压等待期间 context 取消
// 或 Stop 有界收敛；Close 在通知回调阻塞时受 CloseTimeout 有界返回，释放后无泄漏。
func TestP0ReconnectFaultNotifyBackpressureCancel(t *testing.T) {
	t.Run("start_returns_notify_full_bounded", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:                  ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, Logger: newBenchLogging()},
			TerminalNotifyQueueSize: 1,
			CloseTimeout:            300 * time.Millisecond,
			Logger:                  newBenchLogging(),
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		entered := make(chan struct{})
		release := make(chan struct{})
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		p0rcSignal(t, entered, "notifier did not block")
		rc.mu.Lock()
		if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
			rc.mu.Unlock()
			t.Fatalf("prefill terminal slot err = %v", err)
		}
		rc.mu.Unlock()
		startRes := make(chan error, 1)
		go func() { startRes <- rc.Start() }()
		select {
		case err := <-startRes:
			if !errors.Is(err, ErrReconnectNotifyFull) {
				t.Fatalf("Start err = %v, want ErrReconnectNotifyFull", err)
			}
		case <-time.After(p0rcWait):
			t.Fatal("Start did not return bounded on terminal full")
		}
		if got := rc.TerminalNotifyBackpressureCount(); got != 1 {
			t.Fatalf("backpressure = %d, want 1", got)
		}
		select {
		case conn := <-ts.newConn:
			_ = conn.Close()
			t.Fatal("Start created a session while terminal slots were full")
		default:
		}
		// notify 回调仍阻塞时 Close 必须受 CloseTimeout 约束有界返回。
		closeStart := time.Now()
		closeErr := rc.CloseContext(context.Background())
		if !errors.Is(closeErr, ws.ErrCloseTimeout) {
			close(release)
			t.Fatalf("CloseContext err = %v, want ErrCloseTimeout", closeErr)
		}
		if elapsed := time.Since(closeStart); elapsed > p0rcWait {
			t.Fatalf("CloseContext took too long: %s", elapsed)
		}
		close(release)
		waitFor(t, p0rcWait, func() bool {
			done := rc.notifierDone()
			if done == nil {
				return true
			}
			select {
			case <-done:
				return true
			default:
				return false
			}
		}, "notifier did not exit after release")
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("final Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "notify full goroutines not settled")
	})

	t.Run("cancel_during_backpressure", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		ts := newTestWSServer(t, nil)
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		var closeCalls atomic.Int32
		closedIDs := make(chan int64, 4)
		rc, err := NewReconnectClient(parent, ReconnectConfig{
			Client: ClientConfig{
				ID:              31,
				ConnectUrl:      ts.wsURL,
				NoAuth:          true,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Logger:          newBenchLogging(),
			},
			MinBackoff:              2 * time.Millisecond,
			MaxBackoff:              2 * time.Millisecond,
			Jitter:                  -1,
			StableDuration:          time.Hour,
			TerminalNotifyQueueSize: 1,
			CloseTimeout:            120 * time.Millisecond,
			Logger:                  newBenchLogging(),
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		rc.SetOnClose(func(id int64, _ string) error {
			closeCalls.Add(1)
			closedIDs <- id
			return nil
		})
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")

		entered := make(chan struct{})
		release := make(chan struct{})
		rc.enqueueCallback(func() {
			close(entered)
			<-release
		})
		p0rcSignal(t, entered, "notifier did not block")

		_ = conn1.Close()
		waitFor(t, p0rcWait, func() bool {
			return rc.Current() == nil && rc.TerminalNotifyBackpressureCount() > 0
		}, "reconnect loop did not hit terminal backpressure")
		if got := rc.TerminalNotifyBackpressureCount(); got != 1 {
			t.Fatalf("backpressure = %d, want 1", got)
		}

		// 背压等待中取消父 context：Done 必须关闭，Close 有界返回（通知回调仍阻塞 -> ErrCloseTimeout）。
		cancel()
		p0rcSignal(t, rc.Done(), "Done not closed after cancel during backpressure")
		closeStart := time.Now()
		closeErr := rc.CloseContext(context.Background())
		if !errors.Is(closeErr, ws.ErrCloseTimeout) {
			close(release)
			t.Fatalf("CloseContext err = %v, want ErrCloseTimeout while notifier blocked", closeErr)
		}
		if elapsed := time.Since(closeStart); elapsed > p0rcWait {
			t.Fatalf("CloseContext took too long: %s", elapsed)
		}
		close(release)
		waitFor(t, p0rcWait, func() bool {
			done := rc.notifierDone()
			if done == nil {
				return true
			}
			select {
			case <-done:
				return true
			default:
				return false
			}
		}, "notifier did not drain after release")
		select {
		case id := <-closedIDs:
			if id != 31 {
				t.Fatalf("OnClose id = %d, want 31", id)
			}
		case <-time.After(p0rcWait):
			t.Fatal("queued terminal OnClose not delivered")
		}
		if got := closeCalls.Load(); got != 1 {
			t.Fatalf("OnClose calls = %d, want 1", got)
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("final Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "backpressure cancel goroutines not settled")
	})

	t.Run("cancel_during_dial", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		ts := newTestWSServer(t, nil)
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		secondDialEntered := make(chan struct{})
		var dials atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(secondDialEntered)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		rc, err := NewReconnectClient(parent, ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				NoAuth:          true,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Dialer:          dialer,
				Logger:          newBenchLogging(),
			},
			MinBackoff:     2 * time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   300 * time.Millisecond,
			Logger:         newBenchLogging(),
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		_ = conn1.Close()
		p0rcSignal(t, secondDialEntered, "second dial did not enter")
		cancel()
		p0rcSignal(t, rc.Done(), "Done not closed after cancel during dial")
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close during dial cancel: %v", err)
		}
		select {
		case conn := <-ts.newConn:
			_ = conn.Close()
			t.Fatal("unexpected session created after cancel during dial")
		default:
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "dial cancel goroutines not settled")
	})

	t.Run("stop_during_dial_bounded", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		ts := newTestWSServer(t, nil)
		secondDialEntered := make(chan struct{})
		var dials atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(secondDialEntered)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				NoAuth:          true,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Dialer:          dialer,
				Logger:          newBenchLogging(),
			},
			MinBackoff:     2 * time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   300 * time.Millisecond,
			Logger:         newBenchLogging(),
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		_ = conn1.Close()
		p0rcSignal(t, secondDialEntered, "second dial did not enter")
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close during reconnect dial: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "stop during dial goroutines not settled")
	})
}

// TestP0ReconnectFaultFaultpointCoordination 通过 faultpoint 钩子协调 reconnect/outbox/
// close 路径：断线入队 outbox 后重连 flush、owned 发送在写阻塞时关闭；验证
// state_transition/enqueue_before/enqueue_after/budget_reserve/budget_release/close/
// worker_wake 均被触发，outbox 重放恰好一次且 owned onRelease/OnReconnect/OnClose 恰好一次。
func TestP0ReconnectFaultFaultpointCoordination(t *testing.T) {
	baseline := runtime.NumGoroutine()
	points := []faultpoint.Point{
		faultpoint.PointStateTransition,
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointBudgetRelease,
		faultpoint.PointClose,
		faultpoint.PointWorkerWake,
		faultpoint.PointQueueFull,
	}
	counts := make(map[faultpoint.Point]*atomic.Int64, len(points))
	signals := make(map[faultpoint.Point]chan struct{}, len(points))
	unregisters := make([]func(), 0, len(points))
	for _, pt := range points {
		counter := &atomic.Int64{}
		ch := make(chan struct{}, 32)
		counts[pt] = counter
		signals[pt] = ch
		pt := pt
		unregisters = append(unregisters, faultpoint.Register(pt, func() {
			counter.Add(1)
			select {
			case ch <- struct{}{}:
			default:
			}
		}))
	}
	defer func() {
		for _, unregister := range unregisters {
			unregister()
		}
	}()

	ts, recv := newAsyncRecvServer(t)
	logger := newBenchLogging()
	gates := make(chan *asyncWriteGateConn, 4)
	secondDial := make(chan struct{})
	releaseSecond := make(chan struct{})
	var dials atomic.Int32
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if dials.Add(1) == 2 {
				close(secondDial)
				select {
				case <-releaseSecond:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			gate := newAsyncWriteGateConn(raw)
			gates <- gate
			return gate, nil
		},
	}
	reconnected := make(chan int, 4)
	closedIDs := make(chan int64, 4)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ID:              41,
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			WriteEngineMode: WriteEngineLegacy,
			SendQueue: SendQueueConfig{
				Enabled:           true,
				Size:              8,
				MaxQueuedBytes:    1 << 20,
				WriteTimeout:      2 * time.Second,
				CloseDrainTimeout: 80 * time.Millisecond,
			},
			Dialer: dialer,
			Logger: logger,
		},
		MinBackoff:     5 * time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Jitter:         -1,
		StableDuration: time.Hour,
		CloseTimeout:   2 * time.Second,
		Outbox:         OutboxConfig{Enabled: true, Size: 4, MaxBytes: 4096},
		Logger:         logger,
		OnReconnect: func(attempt int) {
			reconnected <- attempt
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.SetOnClose(func(id int64, _ string) error {
		closedIDs <- id
		return nil
	})
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate1 := <-gates
	waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "first session not connected")
	oldClient := rc.Current()
	if oldClient == nil {
		t.Fatal("first session nil")
	}
	_ = gate1

	baseCounts := make(map[faultpoint.Point]int64, len(points))
	for _, pt := range points {
		baseCounts[pt] = counts[pt].Load()
	}

	conn1 := <-ts.newConn
	_ = conn1.Close()
	p0rcSignal(t, secondDial, "second dial did not start")
	waitFor(t, p0rcWait, func() bool { return rc.Current() == nil }, "current not cleared during reconnect")
	select {
	case id := <-closedIDs:
		if id != 41 {
			t.Fatalf("first session OnClose id = %d, want 41", id)
		}
	case <-time.After(p0rcWait):
		t.Fatal("first session OnClose not delivered before reconnect flush test")
	}

	outboxFrame := p0rcRawFrame("p0rc-fp-outbox")
	if err := rc.SendBytes(&outboxFrame); err != nil {
		t.Fatalf("outbox enqueue: %v", err)
	}
	if got := rc.OutboxLen(); got != 1 {
		t.Fatalf("OutboxLen = %d, want 1", got)
	}

	close(releaseSecond)
	gate2 := <-gates
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("OnReconnect attempt = %d, want 1", attempt)
		}
	case <-time.After(p0rcWait):
		t.Fatal("OnReconnect not delivered")
	}
	waitFor(t, p0rcWait, func() bool {
		cur := rc.Current()
		return cur != nil && cur != oldClient
	}, "second session not connected")
	replayed := p0rcWaitAsyncBusinessFrame(t, recv, "outbox flush frame")
	p0rcAssertFrameEqual(t, replayed, outboxFrame, "outbox flush frame")
	if got := rc.OutboxLen(); got != 0 {
		t.Fatalf("OutboxLen after flush = %d, want 0", got)
	}

	// owned 发送在 gate 上阻塞写入，随后关闭客户端：onRelease 必须恰好执行一次。
	gate2.armed.Store(true)
	ownedFrame := p0rcRawFrame("p0rc-fp-owned")
	var releaseCalls atomic.Int32
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	if err := rc.SendBytesOwned(ownedFrame, func() {
		releaseCalls.Add(1)
		releaseOnce.Do(func() { close(releaseCh) })
	}); err != nil {
		t.Fatalf("SendBytesOwned: %v", err)
	}
	gate2.waitEntered(t)
	if got := releaseCalls.Load(); got != 0 {
		t.Fatalf("onRelease fired before write finished: %d", got)
	}

	closeRes := make(chan error, 1)
	go func() { closeRes <- rc.CloseContext(context.Background()) }()
	select {
	case err := <-closeRes:
		if err != nil {
			t.Fatalf("CloseContext err = %v", err)
		}
	case <-time.After(p0rcCloseWait):
		t.Fatal("CloseContext did not return within bound")
	}
	p0rcSignal(t, releaseCh, "owned onRelease callback not called after close")
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("onRelease calls = %d, want 1", got)
	}
	select {
	case id := <-closedIDs:
		if id != 41 {
			t.Fatalf("final OnClose id = %d, want 41", id)
		}
	case <-time.After(p0rcWait):
		t.Fatal("OnClose not delivered")
	}
	select {
	case id := <-closedIDs:
		t.Fatalf("duplicate OnClose id=%d", id)
	default:
	}

	// 所有 faultpoint 必须在本轮 reconnect/outbox/close 路径中被再次触发。
	for _, pt := range points {
		if pt == faultpoint.PointQueueFull {
			continue
		}
		before := baseCounts[pt]
		after := counts[pt].Load()
		if after <= before {
			t.Fatalf("faultpoint %q not triggered: before=%d after=%d", pt, before, after)
		}
	}
	select {
	case <-signals[faultpoint.PointClose]:
	case <-time.After(p0rcWait):
		t.Fatal("PointClose signal not observed")
	}

	// 关闭后不得重复发送 outbox 帧或 delivered owned 帧。
	if extra := p0rcDrainAsyncBusinessFrames(recv); len(extra) != 0 {
		t.Fatalf("unexpected extra business frames after close: %d", len(extra))
	}
	if got := releaseCalls.Load(); got != 1 {
		t.Fatalf("onRelease calls after close settle = %d, want 1", got)
	}
	p0rcAssertReconnectDrained(t, rc)
	p0rcWaitGoroutinesSettled(t, baseline, 12, "faultpoint goroutines not settled")
}

func p0rcDrainAsyncBusinessFrames(ch <-chan asyncRecvFrame) [][]byte {
	var out [][]byte
	for {
		select {
		case f := <-ch:
			typ := p0rcFrameType(f.data)
			if typ == ws.HEARTBEAT || typ == ws.AUTH {
				continue
			}
			out = append(out, f.data)
		default:
			return out
		}
	}
}

// TestP0ReconnectFaultAuthIsolation 验证 AuthProvider 失败永久停止且不再拨号/重放，
// 瞬时拨号失败保留可重试状态且每次会话使用独立认证数据，认证帧写失败按瞬时重试，
// 不产生跨会话数据泄漏。
func TestP0ReconnectFaultAuthIsolation(t *testing.T) {
	type authFailure struct {
		attempt int
		err     error
	}

	t.Run("auth_provider_failure_permanent_stop", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		frames := make(chan []byte, 64)
		authTokens := make(chan []byte, 8)
		ts := newTestWSServer(t, func(_ int, data []byte) {
			switch p0rcFrameType(data) {
			case ws.AUTH:
				authTokens <- append([]byte(nil), data[4:]...)
			case ws.HEARTBEAT:
			default:
				frames <- append([]byte(nil), data...)
			}
		})
		providerErr := errors.New("p0rc token expired")
		var providerCalls atomic.Int32
		failed := make(chan authFailure, 1)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Logger:          newBenchLogging(),
			},
			AuthProvider: func() ([]byte, error) {
				if providerCalls.Add(1) == 1 {
					return []byte("p0rc-token-1"), nil
				}
				return nil, providerErr
			},
			MinBackoff:     2 * time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   time.Second,
			Logger:         newBenchLogging(),
			OnReconnectFailed: func(attempt int, err error) {
				failed <- authFailure{attempt: attempt, err: err}
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		select {
		case token := <-authTokens:
			if string(token) != "p0rc-token-1" {
				t.Fatalf("first auth token = %q", token)
			}
		case <-time.After(p0rcWait):
			t.Fatal("first auth token not received")
		}
		marker := p0rcRawFrame("p0rc-auth-marker-1")
		if err := rc.SendBytes(&marker); err != nil {
			t.Fatalf("SendBytes session1: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "session1 frame"), marker, "session1 frame")
		_ = conn1.Close()

		select {
		case got := <-failed:
			if got.attempt != 1 {
				t.Fatalf("OnReconnectFailed attempt = %d, want 1", got.attempt)
			}
			if !errors.Is(got.err, providerErr) {
				t.Fatalf("OnReconnectFailed err = %v, want cause %v", got.err, providerErr)
			}
			if errors.Is(got.err, ErrReconnectAuthFailed) {
				t.Fatalf("OnReconnectFailed err leaked wrapper: %v", got.err)
			}
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnectFailed not called for auth provider error")
		}
		p0rcSignal(t, rc.Done(), "Done not closed after permanent auth failure")
		waitFor(t, p0rcWait, func() bool { return providerCalls.Load() == 2 }, "auth provider should stop after permanent failure")
		select {
		case conn := <-ts.newConn:
			_ = conn.Close()
			t.Fatal("new session created despite permanent auth failure")
		default:
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := rc.Start(); !errors.Is(err, ErrReconnectClientClosed) {
			t.Fatalf("Start after auth failure err = %v, want ErrReconnectClientClosed", err)
		}
		if got := providerCalls.Load(); got != 2 {
			t.Fatalf("provider calls after close = %d, want 2", got)
		}
		if extra := p0rcDrainFrames(frames); len(extra) != 0 {
			t.Fatalf("cross-session replay after auth failure: %d frame(s)", len(extra))
		}
		select {
		case token := <-authTokens:
			t.Fatalf("unexpected additional auth token %q", token)
		default:
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "auth failure goroutines not settled")
	})

	t.Run("transient_dial_retry_and_fresh_auth_per_session", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		frames := make(chan []byte, 64)
		authTokens := make(chan []byte, 8)
		ts := newTestWSServer(t, func(_ int, data []byte) {
			switch p0rcFrameType(data) {
			case ws.AUTH:
				authTokens <- append([]byte(nil), data[4:]...)
			case ws.HEARTBEAT:
			default:
				frames <- append([]byte(nil), data...)
			}
		})
		transientErr := errors.New("p0rc transient dial error")
		var dialCalls atomic.Int32
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dialCalls.Add(1) == 1 {
					return nil, transientErr
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}
		var providerCalls atomic.Int32
		reconnected := make(chan int, 4)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Dialer:          dialer,
				Logger:          newBenchLogging(),
			},
			AuthProvider: func() ([]byte, error) {
				n := providerCalls.Add(1)
				return []byte(fmt.Sprintf("p0rc-session-token-%d", n)), nil
			},
			MinBackoff:     2 * time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   time.Second,
			Logger:         newBenchLogging(),
			OnReconnect: func(attempt int) {
				reconnected <- attempt
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		if err := rc.Start(); !errors.Is(err, transientErr) {
			t.Fatalf("first Start err = %v, want transient %v", err, transientErr)
		}
		if providerCalls.Load() != 1 {
			t.Fatalf("provider calls after failed dial = %d, want 1", providerCalls.Load())
		}
		if rc.isStopped() {
			t.Fatal("transient dial failure must not permanently stop")
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("retry Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after retry Start")
		select {
		case token := <-authTokens:
			if string(token) != "p0rc-session-token-2" {
				t.Fatalf("first established auth token = %q, want p0rc-session-token-2", token)
			}
		case <-time.After(p0rcWait):
			t.Fatal("auth token for retried Start not received")
		}
		marker1 := p0rcRawFrame("p0rc-auth-retry-marker-1")
		if err := rc.SendBytes(&marker1); err != nil {
			t.Fatalf("SendBytes session1: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "session1 marker"), marker1, "session1 marker")

		_ = conn1.Close()
		select {
		case attempt := <-reconnected:
			if attempt != 1 {
				t.Fatalf("OnReconnect attempt = %d, want 1", attempt)
			}
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnect not delivered")
		}
		select {
		case token := <-authTokens:
			if string(token) != "p0rc-session-token-3" {
				t.Fatalf("reconnect auth token = %q, want p0rc-session-token-3", token)
			}
		case <-time.After(p0rcWait):
			t.Fatal("reconnect auth token not received")
		}
		if providerCalls.Load() != 3 {
			t.Fatalf("provider calls after reconnect = %d, want 3", providerCalls.Load())
		}
		marker2 := p0rcRawFrame("p0rc-auth-retry-marker-2")
		if err := rc.SendBytes(&marker2); err != nil {
			t.Fatalf("SendBytes session2: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "session2 marker"), marker2, "session2 marker")
		if extra := p0rcDrainFrames(frames); len(extra) != 0 {
			t.Fatalf("cross-session data duplicated: %d frame(s)", len(extra))
		}
		select {
		case token := <-authTokens:
			t.Fatalf("unexpected extra auth token %q", token)
		default:
		}
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "transient dial goroutines not settled")
	})

	t.Run("auth_write_failure_transient_retry", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		frames := make(chan []byte, 64)
		authTokens := make(chan []byte, 8)
		ts := newTestWSServer(t, func(_ int, data []byte) {
			switch p0rcFrameType(data) {
			case ws.AUTH:
				authTokens <- append([]byte(nil), data[4:]...)
			case ws.HEARTBEAT:
			default:
				frames <- append([]byte(nil), data...)
			}
		})
		var authSendCalls atomic.Int32
		var authWriteErr = errors.New("p0rc transient auth write failure")
		reconnected := make(chan int, 4)
		failed := make(chan error, 4)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:      ts.wsURL,
				HeartbeatTime:   time.Hour,
				ProtocolVersion: "v1",
				Logger:          newBenchLogging(),
			},
			AuthData:       []byte("p0rc-auth-frame"),
			MinBackoff:     2 * time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
			Jitter:         -1,
			StableDuration: time.Hour,
			CloseTimeout:   time.Second,
			Logger:         newBenchLogging(),
			OnReconnect: func(attempt int) {
				reconnected <- attempt
			},
			OnReconnectFailed: func(_ int, err error) {
				failed <- err
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
			if authSendCalls.Add(1) == 2 {
				return authWriteErr
			}
			return client.SendAuthData(data)
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		conn1 := <-ts.newConn
		waitFor(t, p0rcWait, func() bool { return rc.IsConnected() }, "not connected after start")
		select {
		case token := <-authTokens:
			if string(token) != "p0rc-auth-frame" {
				t.Fatalf("session1 auth token = %q", token)
			}
		case <-time.After(p0rcWait):
			t.Fatal("session1 auth token not received")
		}
		_ = conn1.Close()

		select {
		case attempt := <-reconnected:
			if attempt != 2 {
				t.Fatalf("OnReconnect attempt after transient auth write failure = %d, want 2", attempt)
			}
		case <-time.After(p0rcWait):
			t.Fatal("OnReconnect not delivered after transient auth write failure retry")
		}
		select {
		case err := <-failed:
			t.Fatalf("OnReconnectFailed must not fire for transient auth write failure: %v", err)
		default:
		}
		if got := authSendCalls.Load(); got != 3 {
			t.Fatalf("auth send calls = %d, want 3", got)
		}
		// 第二次会话在认证帧写失败后关闭，第三次会话才成功送达认证帧。
		select {
		case token := <-authTokens:
			if string(token) != "p0rc-auth-frame" {
				t.Fatalf("retry session auth token = %q", token)
			}
		case <-time.After(p0rcWait):
			t.Fatal("retry session auth token not received")
		}
		marker := p0rcRawFrame("p0rc-auth-write-marker")
		if err := rc.SendBytes(&marker); err != nil {
			t.Fatalf("SendBytes retry session: %v", err)
		}
		p0rcAssertFrameEqual(t, p0rcWaitFrame(t, frames, "retry session marker"), marker, "retry session marker")
		if err := p0rcCloseBounded(t, rc); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0rcAssertReconnectDrained(t, rc)
		p0rcWaitGoroutinesSettled(t, baseline, 10, "auth write retry goroutines not settled")
	})
}
