package connect

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// p0CapturedFrame 是服务端捕获到的单条 client->server WebSocket 应用消息。
type p0CapturedFrame struct {
	messageType int
	data        []byte
}

// p0WireCapture 是本地原始帧捕获服务端：按顺序记录每条 client->server 应用消息的
// 字节副本，支持等待指定条件/帧数、观察关闭信号以及观察是否出现额外帧。
type p0WireCapture struct {
	srv    *httptest.Server
	wsURL  string
	wg     sync.WaitGroup
	mu     sync.Mutex
	conns  []*websocket.Conn
	frames []p0CapturedFrame
	// changed 在帧列表追加或连接关闭时被关闭并替换，用于无轮询等待。
	changed  chan struct{}
	closed   bool
	closedCh chan struct{}
	readErr  error
}

func newP0WireCapture(t *testing.T) *p0WireCapture {
	t.Helper()
	c := &p0WireCapture{
		changed:  make(chan struct{}),
		closedCh: make(chan struct{}),
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.wg.Add(1)
		defer c.wg.Done()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c.mu.Lock()
		c.conns = append(c.conns, conn)
		c.mu.Unlock()
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				c.mu.Lock()
				if !c.closed {
					c.closed = true
					c.readErr = err
					close(c.closedCh)
					c.broadcastLocked()
				}
				c.mu.Unlock()
				return
			}
			copied := append([]byte(nil), data...)
			c.mu.Lock()
			c.frames = append(c.frames, p0CapturedFrame{messageType: messageType, data: copied})
			c.broadcastLocked()
			c.mu.Unlock()
		}
	}))
	c.wsURL = "ws" + strings.TrimPrefix(c.srv.URL, "http")
	t.Cleanup(func() {
		c.mu.Lock()
		conns := append([]*websocket.Conn(nil), c.conns...)
		c.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		c.srv.Close()
		done := make(chan struct{})
		go func() {
			c.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("p0 capture server handlers did not exit")
		}
	})
	return c
}

func (c *p0WireCapture) broadcastLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *p0WireCapture) snapshot() []p0CapturedFrame {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]p0CapturedFrame, len(c.frames))
	copy(out, c.frames)
	return out
}

func (c *p0WireCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.frames)
}

// waitUntil 等待快照满足 pred；连接关闭仍不满足或超时则失败。
func (c *p0WireCapture) waitUntil(t *testing.T, timeout time.Duration, desc string, pred func([]p0CapturedFrame) bool) []p0CapturedFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		c.mu.Lock()
		snap := make([]p0CapturedFrame, len(c.frames))
		copy(snap, c.frames)
		changed := c.changed
		closed := c.closed
		readErr := c.readErr
		c.mu.Unlock()
		if pred(snap) {
			return snap
		}
		if closed {
			t.Fatalf("%s: capture connection closed with %d frame(s) before condition satisfied: %v", desc, len(snap), readErr)
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("%s: timeout after %s with %d captured frame(s)", desc, timeout, len(snap))
		}
	}
}

func (c *p0WireCapture) waitClosed(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-c.closedCh:
	case <-timer.C:
		t.Fatalf("capture connection did not signal close within %s (frames=%d)", timeout, c.count())
	}
}

// assertNoNewFrames 在完整观察窗口内确认捕获帧数保持为 baseline；
// 即使连接已关闭也走完整个窗口（无轮询，事件驱动）。
func (c *p0WireCapture) assertNoNewFrames(t *testing.T, baseline int, observe time.Duration) {
	t.Helper()
	timer := time.NewTimer(observe)
	defer timer.Stop()
	for {
		c.mu.Lock()
		n := len(c.frames)
		changed := c.changed
		c.mu.Unlock()
		if n != baseline {
			t.Fatalf("capture frame count changed from %d to %d during %s observation", baseline, n, observe)
		}
		select {
		case <-changed:
		case <-timer.C:
			c.mu.Lock()
			n = len(c.frames)
			c.mu.Unlock()
			if n != baseline {
				t.Fatalf("capture frame count changed from %d to %d by end of %s observation", baseline, n, observe)
			}
			return
		}
	}
}

type p0WireDecodedFrame struct {
	messageType int
	msgType     ws.ClientMessageType
	payload     []byte
	raw         []byte
}

// p0WireDecodeAndAssert 断言每条捕获消息都是完整的 BinaryMessage，且能按指定 codec
// 解码为合法的非零消息类型、无畸形/截断帧，并可逐字节重编码为原始消息（规范化校验）。
func p0WireDecodeAndAssert(t *testing.T, frames []p0CapturedFrame, codec protocol.Codec) []p0WireDecodedFrame {
	t.Helper()
	out := make([]p0WireDecodedFrame, 0, len(frames))
	for i, frame := range frames {
		if frame.messageType != websocket.BinaryMessage {
			t.Fatalf("frame %d: websocket message type=%d, want binary(%d)", i, frame.messageType, websocket.BinaryMessage)
		}
		msgType, payload, err := codec.DecodeFrame(frame.data)
		if err != nil {
			t.Fatalf("frame %d: %s decode failed (len=%d prefix=%x): %v", i, codec, len(frame.data), p0WirePrefix(frame.data, 16), err)
		}
		if msgType == 0 {
			t.Fatalf("frame %d: decoded message type is zero", i)
		}
		headerSize := codec.FrameHeaderSize()
		if len(frame.data) < headerSize {
			t.Fatalf("frame %d: raw length %d shorter than %s header %d", i, len(frame.data), codec, headerSize)
		}
		if len(payload) != len(frame.data)-headerSize {
			t.Fatalf("frame %d: payload length %d != raw %d - header %d (leftover/trailing bytes)", i, len(payload), len(frame.data), headerSize)
		}
		canonical, err := codec.EncodeFrame(msgType, payload)
		if err != nil {
			t.Fatalf("frame %d: re-encode type=%d failed: %v", i, msgType, err)
		}
		if !bytes.Equal(canonical, frame.data) {
			t.Fatalf("frame %d: raw frame is not canonical for %s (possible leftover/trailing garbage): raw=%x canonical=%x",
				i, codec, p0WirePrefix(frame.data, 32), p0WirePrefix(canonical, 32))
		}
		out = append(out, p0WireDecodedFrame{
			messageType: frame.messageType,
			msgType:     msgType,
			payload:     payload,
			raw:         frame.data,
		})
	}
	return out
}

func p0WirePrefix(data []byte, limit int) []byte {
	if len(data) > limit {
		data = data[:limit]
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out
}

func p0WireDecodedFunc(frames []p0CapturedFrame, codec protocol.Codec, fn func(p0WireDecodedFrame) bool) int {
	n := 0
	for _, frame := range frames {
		if frame.messageType != websocket.BinaryMessage {
			continue
		}
		msgType, payload, err := codec.DecodeFrame(frame.data)
		if err != nil {
			continue
		}
		if fn(p0WireDecodedFrame{messageType: frame.messageType, msgType: msgType, payload: payload, raw: frame.data}) {
			n++
		}
	}
	return n
}

func p0WireCountType(frames []p0CapturedFrame, codec protocol.Codec, typ ws.ClientMessageType) int {
	return p0WireDecodedFunc(frames, codec, func(frame p0WireDecodedFrame) bool {
		return frame.msgType == typ
	})
}

func p0WireNonHeartbeatCount(frames []p0CapturedFrame, codec protocol.Codec) int {
	return p0WireDecodedFunc(frames, codec, func(frame p0WireDecodedFrame) bool {
		return frame.msgType != ws.HEARTBEAT
	})
}

func p0WireNonHeartbeatFrames(decoded []p0WireDecodedFrame) []p0WireDecodedFrame {
	out := make([]p0WireDecodedFrame, 0, len(decoded))
	for _, frame := range decoded {
		if frame.msgType != ws.HEARTBEAT {
			out = append(out, frame)
		}
	}
	return out
}

func p0WireEncodeFrame(t *testing.T, codec protocol.Codec, typ ws.ClientMessageType, payload []byte) []byte {
	t.Helper()
	frame, err := codec.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("encode %s frame type=%d payload=%x: %v", codec, typ, payload, err)
	}
	return frame
}

func p0WireAssertFrame(t *testing.T, idx int, got p0WireDecodedFrame, codec protocol.Codec, wantType ws.ClientMessageType, wantPayload []byte) {
	t.Helper()
	if got.msgType != wantType {
		t.Fatalf("frame %d: type=%d, want %d (payload=%x)", idx, got.msgType, wantType, p0WirePrefix(got.payload, 32))
	}
	if !bytes.Equal(got.payload, wantPayload) {
		t.Fatalf("frame %d: payload=%x, want %x", idx, p0WirePrefix(got.payload, 64), p0WirePrefix(wantPayload, 64))
	}
	wantRaw := p0WireEncodeFrame(t, codec, wantType, wantPayload)
	if !bytes.Equal(got.raw, wantRaw) {
		t.Fatalf("frame %d: raw=%x, want exact frame %x", idx, p0WirePrefix(got.raw, 64), p0WirePrefix(wantRaw, 64))
	}
}

func p0WireWaitHeartbeat(t *testing.T, capture *p0WireCapture, codec protocol.Codec) []p0CapturedFrame {
	t.Helper()
	return capture.waitUntil(t, 2*time.Second, "initial HEARTBEAT frame", func(frames []p0CapturedFrame) bool {
		return p0WireCountType(frames, codec, ws.HEARTBEAT) >= 1
	})
}

func p0WireDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func p0WireNewClient(t *testing.T, capture *p0WireCapture, version string, configure func(*ClientConfig)) *ClientConnect {
	t.Helper()
	conf := &ClientConfig{
		ConnectUrl:      capture.wsURL,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    2 * time.Second,
		ProtocolVersion: version,
		Logger:          p0WireDiscardLogger(),
	}
	if configure != nil {
		configure(conf)
	}
	client, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial p0 capture client (version=%s): %v", version, err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})
	return client
}

type p0WireMode struct {
	name    string
	version string
	codec   protocol.Codec
}

func p0WireModes(version string) []p0WireMode {
	var codec protocol.Codec
	if version == "v2" {
		codec = protocol.CodecV2{}
	} else {
		codec = protocol.CodecV1{}
	}
	return []p0WireMode{
		{name: "legacy_sync", version: version, codec: codec},
		{name: "legacy_async", version: version, codec: codec},
		{name: "single_writer_sync", version: version, codec: codec},
		{name: "single_writer_async", version: version, codec: codec},
	}
}

func (m p0WireMode) apply(conf *ClientConfig) {
	switch m.name {
	case "legacy_sync":
		// 默认写路径同步直写。
	case "legacy_async":
		conf.SendQueue = SendQueueConfig{Enabled: true, Size: 64, MaxQueuedBytes: 1 << 20}
	case "single_writer_sync":
		conf.WriteEngineMode = WriteEngineSingleWriter
	case "single_writer_async":
		conf.WriteEngineMode = WriteEngineSingleWriter
		conf.SendQueue = SendQueueConfig{Enabled: true, Size: 64, MaxQueuedBytes: 1 << 20}
	default:
		panic("unknown p0 write mode: " + m.name)
	}
}

// TestP0WireCaptureAuthOrdering 断言认证模式下首个应用帧为携带精确 payload 的
// AUTH 帧，后续数据帧按发送顺序完整解码；覆盖 unified/single_writer 与 legacy 异步。
func TestP0WireCaptureAuthOrdering(t *testing.T) {
	authPayload := []byte(`{"type":1,"id":7,"timestamp":1700000000,"token":"p0-auth-token"}`)
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			if mode.name == "legacy_sync" {
				continue
			}
			mode := mode
			t.Run(version+"/"+mode.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				client := p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
					conf.NoAuth = false
					mode.apply(conf)
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				if err := client.SendAuthData(&authPayload); err != nil {
					t.Fatalf("SendAuthData: %v", err)
				}

				data1 := p0WireEncodeFrame(t, mode.codec, 100, []byte("data-one"))
				data2 := p0WireEncodeFrame(t, mode.codec, 101, []byte{0x00, 0x01, 0x00, 'd', 'a', 't', 'a'})
				if err := client.SendBytes(&data1); err != nil {
					t.Fatalf("SendBytes data1: %v", err)
				}
				if err := client.SendBytes(&data2); err != nil {
					t.Fatalf("SendBytes data2: %v", err)
				}

				snap := capture.waitUntil(t, 2*time.Second, "AUTH + 2 data frames", func(frames []p0CapturedFrame) bool {
					return p0WireNonHeartbeatCount(frames, mode.codec) >= 3
				})
				decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
				if len(decoded) == 0 || decoded[0].msgType != ws.AUTH {
					t.Fatalf("first captured application frame is not AUTH: %+v", decoded)
				}
				p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.AUTH, authPayload)
				if n := p0WireCountType(snap, mode.codec, ws.AUTH); n != 1 {
					t.Fatalf("captured AUTH frame count=%d, want 1", n)
				}
				business := p0WireNonHeartbeatFrames(decoded)
				if len(business) != 3 {
					t.Fatalf("captured non-heartbeat frame count=%d, want 3", len(business))
				}
				p0WireAssertFrame(t, 1, business[1], mode.codec, 100, []byte("data-one"))
				p0WireAssertFrame(t, 2, business[2], mode.codec, 101, []byte{0x00, 0x01, 0x00, 'd', 'a', 't', 'a'})
			})
		}
	}
}

// TestP0WireCaptureNoAuthAndEmptyAuth 断言 NoAuth=true 与 nil/空 AuthData 都不产生
// AUTH 帧，数据帧直接在本地就绪后作为首个非心跳应用帧按序发出。
func TestP0WireCaptureNoAuthAndEmptyAuth(t *testing.T) {
	type variant struct {
		name    string
		noAuth  bool
		authVal *[]byte
	}
	empty := []byte{}
	variants := []variant{
		{name: "NoAuth", noAuth: true},
		{name: "empty_AuthData_nil", authVal: nil},
		{name: "empty_AuthData_zero_len", authVal: &empty},
	}
	for _, mode := range p0WireModes("v1") {
		for _, tc := range variants {
			mode := mode
			tc := tc
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				client := p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
					conf.NoAuth = tc.noAuth
					mode.apply(conf)
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				if !tc.noAuth {
					if err := client.SendAuthData(tc.authVal); err != nil {
						t.Fatalf("SendAuthData: %v", err)
					}
				}
				// 先将 Start/就绪触发的首个心跳同步到捕获端，避免后续顺序竞争。
				snap := p0WireWaitHeartbeat(t, capture, mode.codec)
				decodedBefore := p0WireDecodeAndAssert(t, snap, mode.codec)
				heartbeats := 0
				for _, frame := range decodedBefore {
					if frame.msgType == ws.HEARTBEAT {
						heartbeats++
						p0WireAssertFrame(t, 0, frame, mode.codec, ws.HEARTBEAT, []byte{20})
					}
					if frame.msgType == ws.AUTH {
						t.Fatalf("unexpected AUTH frame before data: payload=%x", frame.payload)
					}
				}
				if heartbeats != 1 {
					t.Fatalf("initial HEARTBEAT count=%d, want 1", heartbeats)
				}

				dataPayload := []byte("no-auth-data")
				dataFrame := p0WireEncodeFrame(t, mode.codec, 100, dataPayload)
				if err := client.SendBytes(&dataFrame); err != nil {
					t.Fatalf("SendBytes after local ready: %v", err)
				}
				snap = capture.waitUntil(t, 2*time.Second, "data frame after ready", func(frames []p0CapturedFrame) bool {
					return p0WireNonHeartbeatCount(frames, mode.codec) >= 1
				})
				if got := len(snap); got != 2 {
					t.Fatalf("captured frame count=%d, want heartbeat+data=2", got)
				}
				capture.assertNoNewFrames(t, 2, 50*time.Millisecond)
				snap = capture.snapshot()
				decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
				if len(decoded) != 2 {
					t.Fatalf("decoded frame count=%d, want 2", len(decoded))
				}
				p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.HEARTBEAT, []byte{20})
				p0WireAssertFrame(t, 1, decoded[1], mode.codec, 100, dataPayload)
				if n := p0WireCountType(snap, mode.codec, ws.AUTH); n != 0 {
					t.Fatalf("captured AUTH frame count=%d, want 0", n)
				}
			})
		}
	}
}

// TestP0WireCaptureAuthGateDifference 文档化并断言 legacy_compat 同步预认证允许数据先于
// AUTH 的既有行为，与 unified_gate/single_writer 预认证拒绝且不产生数据帧的差异。
func TestP0WireCaptureAuthGateDifference(t *testing.T) {
	authPayload := []byte(`{"token":"p0-gate"}`)
	for _, version := range []string{"v1", "v2"} {
		var codec protocol.Codec = protocol.CodecV1{}
		if version == "v2" {
			codec = protocol.CodecV2{}
		}
		t.Run(version+"/legacy_compat_sync_data_before_auth", func(t *testing.T) {
			capture := newP0WireCapture(t)
			client := p0WireNewClient(t, capture, version, func(conf *ClientConfig) {
				conf.AuthGateMode = AuthGateLegacyCompat
			})
			if err := client.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			dataPayload := []byte("pre-auth-data")
			dataFrame := p0WireEncodeFrame(t, codec, 100, dataPayload)
			if err := client.SendBytes(&dataFrame); err != nil {
				t.Fatalf("legacy_compat pre-auth SendBytes err=%v, want nil", err)
			}
			capture.waitUntil(t, 2*time.Second, "pre-auth data frame", func(frames []p0CapturedFrame) bool {
				return p0WireNonHeartbeatCount(frames, codec) >= 1
			})
			if err := client.SendAuthData(&authPayload); err != nil {
				t.Fatalf("SendAuthData: %v", err)
			}
			snap := capture.waitUntil(t, 2*time.Second, "pre-auth data then AUTH", func(frames []p0CapturedFrame) bool {
				return p0WireNonHeartbeatCount(frames, codec) >= 2
			})
			decoded := p0WireDecodeAndAssert(t, snap, codec)
			business := p0WireNonHeartbeatFrames(decoded)
			if len(business) < 2 {
				t.Fatalf("captured non-heartbeat frames=%d, want >=2", len(business))
			}
			p0WireAssertFrame(t, 0, business[0], codec, 100, dataPayload)
			p0WireAssertFrame(t, 1, business[1], codec, ws.AUTH, authPayload)
		})

		gateCases := []struct {
			name string
			mode p0WireMode
			conf func(*ClientConfig)
		}{
			{
				name: "unified_gate_sync_reject",
				mode: p0WireMode{name: "legacy_sync", version: version, codec: codec},
				conf: func(conf *ClientConfig) { conf.AuthGateMode = AuthGateUnified },
			},
			{
				name: "single_writer_preauth_reject",
				mode: p0WireMode{name: "single_writer_sync", version: version, codec: codec},
			},
		}
		for _, gc := range gateCases {
			gc := gc
			t.Run(version+"/"+gc.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				client := p0WireNewClient(t, capture, gc.mode.version, func(conf *ClientConfig) {
					conf.NoAuth = false
					gc.mode.apply(conf)
					if gc.conf != nil {
						gc.conf(conf)
					}
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				dataPayload := []byte("must-not-send")
				dataFrame := p0WireEncodeFrame(t, gc.mode.codec, 100, dataPayload)
				if err := client.SendBytes(&dataFrame); !errors.Is(err, ws.ErrNotAuthenticated) {
					t.Fatalf("pre-auth SendBytes err=%v, want ErrNotAuthenticated", err)
				}
				if err := client.Send(ws.ClientMessage{Message: &dataFrame}); !errors.Is(err, ws.ErrNotAuthenticated) {
					t.Fatalf("pre-auth Send err=%v, want ErrNotAuthenticated", err)
				}
				capture.assertNoNewFrames(t, 0, 100*time.Millisecond)

				if err := client.SendAuthData(&authPayload); err != nil {
					t.Fatalf("SendAuthData: %v", err)
				}
				snap := capture.waitUntil(t, 2*time.Second, "AUTH frame after gate release", func(frames []p0CapturedFrame) bool {
					return p0WireNonHeartbeatCount(frames, gc.mode.codec) >= 1
				})
				decoded := p0WireDecodeAndAssert(t, snap, gc.mode.codec)
				business := p0WireNonHeartbeatFrames(decoded)
				if len(business) != 1 {
					t.Fatalf("captured non-heartbeat frame count=%d, want only AUTH", len(business))
				}
				p0WireAssertFrame(t, 0, business[0], gc.mode.codec, ws.AUTH, authPayload)
				if n := p0WireCountType(snap, gc.mode.codec, 100); n != 0 {
					t.Fatalf("pre-auth data-type frame captured %d time(s), want 0", n)
				}
			})
		}
	}
}

// TestP0WireCaptureCloseNoDataAfterClose 断言 Close 后无额外数据帧到达，且关闭后的
// Send/SendBytes 返回闭合错误并保持捕获帧数不变。
func TestP0WireCaptureCloseNoDataAfterClose(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			mode := mode
			t.Run(version+"/"+mode.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				client := p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
					conf.NoAuth = true
					mode.apply(conf)
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				p0WireWaitHeartbeat(t, capture, mode.codec)

				dataPayload := []byte("last-data-before-close")
				dataFrame := p0WireEncodeFrame(t, mode.codec, 100, dataPayload)
				if err := client.SendBytes(&dataFrame); err != nil {
					t.Fatalf("SendBytes: %v", err)
				}
				snap := capture.waitUntil(t, 2*time.Second, "data frame before Close", func(frames []p0CapturedFrame) bool {
					return p0WireNonHeartbeatCount(frames, mode.codec) >= 1
				})
				decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
				business := p0WireNonHeartbeatFrames(decoded)
				if len(business) != 1 {
					t.Fatalf("non-heartbeat frame count=%d, want 1", len(business))
				}
				p0WireAssertFrame(t, 0, business[0], mode.codec, 100, dataPayload)
				baseline := len(snap)
				if baseline != 2 {
					t.Fatalf("baseline captured frames=%d, want heartbeat+data=2", baseline)
				}

				if err := client.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				capture.waitClosed(t, 2*time.Second)
				capture.assertNoNewFrames(t, baseline, 100*time.Millisecond)

				probe := p0WireEncodeFrame(t, mode.codec, 100, []byte("post-close-probe"))
				if err := client.SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-close SendBytes err=%v, want ErrClientClosed", err)
				}
				if err := client.Send(ws.ClientMessage{Message: &probe}); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("post-close Send err=%v, want ErrClientClosed", err)
				}
				capture.assertNoNewFrames(t, baseline, 100*time.Millisecond)
				if got := capture.count(); got != baseline {
					t.Fatalf("capture count after close/Send=%d, want unchanged %d", got, baseline)
				}
			})
		}
	}
}

// TestP0WireCaptureNoFrameMisalignment 断言多帧不同长度/含零字节的二进制 payload 在
// v1/v2 与同步、异步、单写引擎路径下都按完整、规范、精确的帧顺序到达，无截断/合并/交错。
func TestP0WireCaptureNoFrameMisalignment(t *testing.T) {
	payloadSizes := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 255, 256, 1024, 4096}
	buildPayload := func(i, size int) []byte {
		payload := make([]byte, size)
		for j := range payload {
			payload[j] = byte((j*37 + i*13) & 0xff)
		}
		if size > 0 {
			payload[0] = 0x00
			payload[size-1] = 0x00
		}
		if size > 3 {
			payload[size/2] = 0x00
		}
		if i == 3 {
			// 故意伪装成 v2 帧头的内容作为 payload，防止边界误切分。
			copy(payload, []byte{'W', 'S', 2, 0, 0, 0, 0, 100})
		}
		return payload
	}

	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			mode := mode
			t.Run(version+"/"+mode.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				client := p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
					conf.NoAuth = true
					conf.SendQueue = SendQueueConfig{}
					mode.apply(conf)
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				p0WireWaitHeartbeat(t, capture, mode.codec)
				baseline := capture.count()
				if baseline != 1 {
					t.Fatalf("baseline after initial heartbeat=%d, want 1", baseline)
				}

				type expectedFrame struct {
					typ     ws.ClientMessageType
					payload []byte
					raw     []byte
				}
				expected := make([]expectedFrame, 0, len(payloadSizes))
				for i, size := range payloadSizes {
					payload := buildPayload(i, size)
					typ := ws.ClientMessageType(100 + i%5)
					raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
					expected = append(expected, expectedFrame{
						typ:     typ,
						payload: payload,
						raw:     raw,
					})
					frame := append([]byte(nil), raw...)
					if err := client.SendBytes(&frame); err != nil {
						t.Fatalf("SendBytes frame %d (size=%d): %v", i, size, err)
					}
				}

				wantTotal := baseline + len(expected)
				capture.waitUntil(t, 2*time.Second, "all misalignment-probe frames", func(frames []p0CapturedFrame) bool {
					return len(frames) >= wantTotal
				})
				capture.assertNoNewFrames(t, wantTotal, 40*time.Millisecond)
				snap := capture.snapshot()
				if len(snap) != wantTotal {
					t.Fatalf("captured frame count=%d, want %d", len(snap), wantTotal)
				}
				decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
				p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.HEARTBEAT, []byte{20})
				business := p0WireNonHeartbeatFrames(decoded)
				if len(business) != len(expected) {
					t.Fatalf("business frame count=%d, want %d", len(business), len(expected))
				}
				for i, want := range expected {
					got := business[i]
					p0WireAssertFrame(t, i, got, mode.codec, want.typ, want.payload)
					if !bytes.Equal(got.raw, want.raw) {
						t.Fatalf("business frame %d (payload size=%d): raw=%x, want exact %x",
							i, len(want.payload), p0WirePrefix(got.raw, 64), p0WirePrefix(want.raw, 64))
					}
				}
			})
		}
	}
}
