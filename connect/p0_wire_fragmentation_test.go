package connect

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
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

// p0wfPattern 描述 client->server 原始 TCP 字节流的分片尺寸序列（循环使用）。
type p0wfPattern struct {
	name  string
	sizes []int
}

var p0wfPatterns = []p0wfPattern{
	{name: "byte_1", sizes: []int{1}},
	{name: "byte_2", sizes: []int{2}},
	{name: "byte_3", sizes: []int{3}},
	{name: "byte_5", sizes: []int{5}},
	{name: "byte_7", sizes: []int{7}},
	{name: "irregular_header_payload_split", sizes: []int{1, 2, 4, 8, 3, 5, 7, 13, 2, 11}},
}

var p0wfSelectedPatterns = []p0wfPattern{
	p0wfPatterns[0],
	p0wfPatterns[5],
}

// p0wfProxy 是确定性的原始 TCP 分片代理：把 client->server 字节流按 pattern 切成
// 小片写入服务端，可选在每片前插入受控延迟（不重排字节）；server->client 原样转发。
type p0wfProxy struct {
	ln      net.Listener
	target  string
	pattern []int
	delay   time.Duration
	addr    string

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeCh   chan struct{}

	mu     sync.Mutex
	conns  []net.Conn
	closed bool

	wg            sync.WaitGroup
	chunks        atomic.Int64
	delayedChunks atomic.Int64
	bytesUp       atomic.Int64
	bytesDown     atomic.Int64
	maxChunk      atomic.Int64
	delayEntered  chan struct{}
}

func newP0wfProxy(t *testing.T, target string, pattern []int, delay time.Duration) *p0wfProxy {
	t.Helper()
	if len(pattern) == 0 {
		t.Fatal("p0wf proxy pattern must not be empty")
	}
	for _, size := range pattern {
		if size <= 0 {
			t.Fatalf("p0wf proxy pattern contains non-positive chunk size %d", size)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("p0wf proxy listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &p0wfProxy{
		ln:           ln,
		target:       target,
		pattern:      append([]int(nil), pattern...),
		delay:        delay,
		addr:         ln.Addr().String(),
		ctx:          ctx,
		cancel:       cancel,
		closeCh:      make(chan struct{}),
		delayEntered: make(chan struct{}, 1),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(func() { p.shutdown(t) })
	return p
}

func (p *p0wfProxy) url(scheme string) string {
	return scheme + "://" + p.addr
}

func (p *p0wfProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = conn.Close()
			return
		}
		p.wg.Add(1)
		p.mu.Unlock()
		go p.handleConn(conn)
	}
}

func (p *p0wfProxy) handleConn(client net.Conn) {
	defer p.wg.Done()
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	target, err := dialer.DialContext(p.ctx, "tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	if tc, ok := client.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	if tc, ok := target.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = client.Close()
		_ = target.Close()
		return
	}
	p.conns = append(p.conns, client, target)
	p.mu.Unlock()

	var pipes sync.WaitGroup
	pipes.Add(2)
	go func() {
		defer pipes.Done()
		p.pipeUp(client, target)
	}()
	go func() {
		defer pipes.Done()
		p.pipeDown(target, client)
	}()
	pipes.Wait()
	_ = client.Close()
	_ = target.Close()
}

func (p *p0wfProxy) pipeUp(src, dst net.Conn) {
	buf := make([]byte, 32*1024)
	idx := 0
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			off := 0
			for off < n {
				size := p.pattern[idx%len(p.pattern)]
				idx++
				if size > n-off {
					size = n - off
				}
				chunk := buf[off : off+size]
				if p.delay > 0 {
					select {
					case p.delayEntered <- struct{}{}:
					default:
					}
					timer := time.NewTimer(p.delay)
					select {
					case <-timer.C:
						p.delayedChunks.Add(1)
					case <-p.closeCh:
						timer.Stop()
						return
					}
				}
				written := 0
				for written < len(chunk) {
					wn, writeErr := dst.Write(chunk[written:])
					if wn > 0 {
						written += wn
					}
					if writeErr != nil || wn == 0 {
						return
					}
				}
				off += size
				p.chunks.Add(1)
				p.bytesUp.Add(int64(size))
				size64 := int64(size)
				for {
					m := p.maxChunk.Load()
					if size64 <= m || p.maxChunk.CompareAndSwap(m, size64) {
						break
					}
				}
			}
		}
		if readErr != nil {
			p0wfCloseWrite(dst)
			return
		}
	}
}

func (p *p0wfProxy) pipeDown(src, dst net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			written := 0
			for written < n {
				wn, writeErr := dst.Write(buf[written:n])
				if wn > 0 {
					written += wn
					p.bytesDown.Add(int64(wn))
				}
				if writeErr != nil || wn == 0 {
					return
				}
			}
		}
		if readErr != nil {
			p0wfCloseWrite(dst)
			return
		}
	}
}

func p0wfCloseWrite(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
		return
	}
	_ = conn.Close()
}

func (p *p0wfProxy) shutdown(t *testing.T) {
	t.Helper()
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		close(p.closeCh)
		p.cancel()
		_ = p.ln.Close()
		p.mu.Lock()
		conns := append([]net.Conn(nil), p.conns...)
		p.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		t.Errorf("p0wf proxy did not shut down within 2s (chunks=%d)", p.chunks.Load())
	}
}

func (p *p0wfProxy) assertFragmented(t *testing.T, pattern p0wfPattern) {
	t.Helper()
	up := p.bytesUp.Load()
	chunks := p.chunks.Load()
	if up <= 0 || chunks <= 0 {
		t.Fatalf("p0wf proxy observed no client->server bytes (bytesUp=%d chunks=%d)", up, chunks)
	}
	maxSize := 0
	for _, size := range pattern.sizes {
		if size > maxSize {
			maxSize = size
		}
	}
	if got := p.maxChunk.Load(); got > int64(maxSize) {
		t.Fatalf("p0wf proxy chunk size=%d exceeds pattern max=%d", got, maxSize)
	}
	minChunks := (up + int64(maxSize) - 1) / int64(maxSize)
	if chunks < minChunks {
		t.Fatalf("p0wf proxy chunks=%d < minimum %d for bytesUp=%d pattern max=%d", chunks, minChunks, up, maxSize)
	}
}

// newP0wfTLSCapture 构建与 newP0WireCapture 行为一致的 TLS (wss) 捕获服务端，
// 复用 p0WireCapture 的帧等待/解码辅助方法。
func newP0wfTLSCapture(t *testing.T) *p0WireCapture {
	t.Helper()
	c := &p0WireCapture{
		changed:  make(chan struct{}),
		closedCh: make(chan struct{}),
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}
	c.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.wg.Add(1)
		defer c.wg.Done()
		if r.TLS == nil {
			http.Error(w, "tls required", http.StatusBadRequest)
			return
		}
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
	c.wsURL = "wss" + strings.TrimPrefix(c.srv.URL, "https")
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
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			t.Error("p0wf TLS capture server handlers did not exit")
		}
	})
	return c
}

func p0wfNewClient(t *testing.T, capture *p0WireCapture, proxy *p0wfProxy, mode p0WireMode, scheme string, configure func(*ClientConfig)) *ClientConnect {
	t.Helper()
	return p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
		conf.ConnectUrl = proxy.url(scheme)
		mode.apply(conf)
		if configure != nil {
			configure(conf)
		}
	})
}

func p0wfFinish(t *testing.T, client *ClientConnect, capture *p0WireCapture, proxy *p0wfProxy) {
	t.Helper()
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	capture.waitClosed(t, 2*time.Second)
	proxy.shutdown(t)
}

func p0wfBuildPayload(i, size int) []byte {
	payload := make([]byte, size)
	for j := range payload {
		payload[j] = byte((j*41 + i*17 + 3) & 0xff)
	}
	if size > 0 {
		payload[0] = 0x00
		payload[size-1] = 0x00
	}
	if size > 3 {
		payload[size/2] = 0x00
	}
	if i == 2 && size >= 8 {
		copy(payload, []byte{'W', 'S', 2, 0, 0, 0, 0, 100})
	}
	return payload
}

type p0wfExpectedFrame struct {
	typ     ws.ClientMessageType
	payload []byte
	raw     []byte
}

// TestP0WireFragmentationReassembly 断言 v1/v2、全部写引擎模式、1/2/3/5/7 与不规则
// 分片下服务端捕获到的帧仍完整、规范、按序，无错位/截断/合并。
func TestP0WireFragmentationReassembly(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0wfPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
					client := p0wfNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
						conf.NoAuth = true
					})
					if err := client.Start(); err != nil {
						t.Fatalf("Start: %v", err)
					}
					p0WireWaitHeartbeat(t, capture, mode.codec)
					baseline := capture.count()
					if baseline != 1 {
						t.Fatalf("baseline after initial heartbeat=%d, want 1", baseline)
					}

					payloads := [][]byte{
						[]byte("frag-one"),
						{0x00, 0x01, 0x00, 'b', 0x00, 0xff},
						bytes.Repeat([]byte{0x5a}, 61),
					}
					expected := make([]p0wfExpectedFrame, 0, len(payloads))
					for i, payload := range payloads {
						typ := ws.ClientMessageType(110 + i)
						raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
						expected = append(expected, p0wfExpectedFrame{typ: typ, payload: payload, raw: raw})
						frame := append([]byte(nil), raw...)
						if err := client.SendBytes(&frame); err != nil {
							t.Fatalf("SendBytes frame %d: %v", i, err)
						}
					}

					wantTotal := baseline + len(expected)
					capture.waitUntil(t, 3*time.Second, "all fragmented frames", func(frames []p0CapturedFrame) bool {
						return len(frames) >= wantTotal
					})
					capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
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
							t.Fatalf("business frame %d: raw=%x, want exact %x",
								i, p0WirePrefix(got.raw, 64), p0WirePrefix(want.raw, 64))
						}
					}
					proxy.assertFragmented(t, pattern)
					p0wfFinish(t, client, capture, proxy)
				})
			}
		}
	}
}

// TestP0WireFragmentationVariedPayloads 断言多种长度/含零字节/伪装帧头 payload 的
// 多个数据帧在分片下仍按精确规范字节顺序到达。
func TestP0WireFragmentationVariedPayloads(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 5, 7, 8, 9, 15, 16, 31, 63, 127, 255}
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0wfSelectedPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
					client := p0wfNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
						conf.NoAuth = true
					})
					if err := client.Start(); err != nil {
						t.Fatalf("Start: %v", err)
					}
					p0WireWaitHeartbeat(t, capture, mode.codec)
					baseline := capture.count()

					expected := make([]p0wfExpectedFrame, 0, len(sizes))
					for i, size := range sizes {
						payload := p0wfBuildPayload(i, size)
						typ := ws.ClientMessageType(100 + i%5)
						raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
						expected = append(expected, p0wfExpectedFrame{typ: typ, payload: payload, raw: raw})
						frame := append([]byte(nil), raw...)
						if err := client.SendBytes(&frame); err != nil {
							t.Fatalf("SendBytes frame %d (size=%d): %v", i, size, err)
						}
					}

					wantTotal := baseline + len(expected)
					capture.waitUntil(t, 3*time.Second, "all varied payload frames", func(frames []p0CapturedFrame) bool {
						return len(frames) >= wantTotal
					})
					capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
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
					proxy.assertFragmented(t, pattern)
					p0wfFinish(t, client, capture, proxy)
				})
			}
		}
	}
}

// TestP0WireFragmentationAuthOrdering 断言 NoAuth=false 时在分片下 AUTH 仍是首个
// 应用帧、无数据先于 AUTH、AUTH 仅一次，后续数据帧按序完整到达。
func TestP0WireFragmentationAuthOrdering(t *testing.T) {
	authPayload := []byte(`{"type":1,"id":7,"timestamp":1700000000,"token":"p0wf-auth-token"}`)
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			if mode.name == "legacy_sync" {
				continue
			}
			for _, pattern := range p0wfSelectedPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
					client := p0wfNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
						conf.NoAuth = false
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

					snap := capture.waitUntil(t, 3*time.Second, "fragmented AUTH + 2 data frames", func(frames []p0CapturedFrame) bool {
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
					p0WireAssertFrame(t, 0, business[0], mode.codec, ws.AUTH, authPayload)
					p0WireAssertFrame(t, 1, business[1], mode.codec, 100, []byte("data-one"))
					p0WireAssertFrame(t, 2, business[2], mode.codec, 101, []byte{0x00, 0x01, 0x00, 'd', 'a', 't', 'a'})
					proxy.assertFragmented(t, pattern)
					p0wfFinish(t, client, capture, proxy)
				})
			}
		}
	}
}

// TestP0WireFragmentationNoAuthAndEmptyAuth 断言分片下 NoAuth=true 与 nil/空 AuthData
// 都不产生 AUTH 帧，数据帧作为首个非心跳应用帧完整到达。
func TestP0WireFragmentationNoAuthAndEmptyAuth(t *testing.T) {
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
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0wfSelectedPatterns {
				for _, tc := range variants {
					mode := mode
					pattern := pattern
					tc := tc
					t.Run(version+"/"+mode.name+"/"+pattern.name+"/"+tc.name, func(t *testing.T) {
						capture := newP0WireCapture(t)
						proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
						client := p0wfNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
							conf.NoAuth = tc.noAuth
						})
						if err := client.Start(); err != nil {
							t.Fatalf("Start: %v", err)
						}
						if !tc.noAuth {
							if err := client.SendAuthData(tc.authVal); err != nil {
								t.Fatalf("SendAuthData: %v", err)
							}
						}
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

						dataPayload := []byte("no-auth-fragmented-data")
						dataFrame := p0WireEncodeFrame(t, mode.codec, 100, dataPayload)
						if err := client.SendBytes(&dataFrame); err != nil {
							t.Fatalf("SendBytes after local ready: %v", err)
						}
						snap = capture.waitUntil(t, 3*time.Second, "fragmented data frame after ready", func(frames []p0CapturedFrame) bool {
							return p0WireNonHeartbeatCount(frames, mode.codec) >= 1
						})
						if got := len(snap); got != 2 {
							t.Fatalf("captured frame count=%d, want heartbeat+data=2", got)
						}
						capture.assertNoNewFrames(t, 2, 15*time.Millisecond)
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
						proxy.assertFragmented(t, pattern)
						p0wfFinish(t, client, capture, proxy)
					})
				}
			}
		}
	}
}

// TestP0WireFragmentationCloseNoExtraData 断言分片下发送数据帧后 Close 不再产生额外
// 数据帧，且关闭后的 Send/SendBytes 返回闭合错误。
func TestP0WireFragmentationCloseNoExtraData(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0wfSelectedPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
					client := p0wfNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
						conf.NoAuth = true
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
					snap := capture.waitUntil(t, 3*time.Second, "fragmented data frame before Close", func(frames []p0CapturedFrame) bool {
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
					capture.assertNoNewFrames(t, baseline, 25*time.Millisecond)

					probe := p0WireEncodeFrame(t, mode.codec, 100, []byte("post-close-probe"))
					if err := client.SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
						t.Fatalf("post-close SendBytes err=%v, want ErrClientClosed", err)
					}
					if err := client.Send(ws.ClientMessage{Message: &probe}); !errors.Is(err, ws.ErrClientClosed) {
						t.Fatalf("post-close Send err=%v, want ErrClientClosed", err)
					}
					capture.assertNoNewFrames(t, baseline, 25*time.Millisecond)
					if got := capture.count(); got != baseline {
						t.Fatalf("capture count after close/Send=%d, want unchanged %d", got, baseline)
					}
					proxy.assertFragmented(t, pattern)
					proxy.shutdown(t)
				})
			}
		}
	}
}

// TestP0WireFragmentationDelayedWrites 断言在每片写入前插入受控延迟（不重排字节）时，
// 帧顺序、内容与规范字节仍保持精确一致。
func TestP0WireFragmentationDelayedWrites(t *testing.T) {
	pattern := p0wfPattern{name: "byte_1_2_3_5_7_delayed", sizes: []int{1, 2, 3, 5, 7}}
	modes := []string{"legacy_async", "single_writer_async"}
	for _, version := range []string{"v1", "v2"} {
		for _, modeName := range modes {
			var selected p0WireMode
			for _, m := range p0WireModes(version) {
				if m.name == modeName {
					selected = m
					break
				}
			}
			t.Run(version+"/"+modeName+"/"+pattern.name, func(t *testing.T) {
				capture := newP0WireCapture(t)
				proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 150*time.Microsecond)
				client := p0wfNewClient(t, capture, proxy, selected, "ws", func(conf *ClientConfig) {
					conf.NoAuth = true
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				p0WireWaitHeartbeat(t, capture, selected.codec)
				baseline := capture.count()

				payload1 := []byte("delayed-one")
				payload2 := []byte{0x00, 'd', 'e', 'l', 'a', 'y', 'e', 'd', 0xff}
				raw1 := p0WireEncodeFrame(t, selected.codec, 120, payload1)
				raw2 := p0WireEncodeFrame(t, selected.codec, 121, payload2)
				if err := client.SendBytes(&raw1); err != nil {
					t.Fatalf("SendBytes 1: %v", err)
				}
				if err := client.SendBytes(&raw2); err != nil {
					t.Fatalf("SendBytes 2: %v", err)
				}

				wantTotal := baseline + 2
				capture.waitUntil(t, 3*time.Second, "delayed fragmented frames", func(frames []p0CapturedFrame) bool {
					return len(frames) >= wantTotal
				})
				capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
				snap := capture.snapshot()
				if len(snap) != wantTotal {
					t.Fatalf("captured frame count=%d, want %d", len(snap), wantTotal)
				}
				decoded := p0WireDecodeAndAssert(t, snap, selected.codec)
				p0WireAssertFrame(t, 0, decoded[0], selected.codec, ws.HEARTBEAT, []byte{20})
				business := p0WireNonHeartbeatFrames(decoded)
				if len(business) != 2 {
					t.Fatalf("business frame count=%d, want 2", len(business))
				}
				p0WireAssertFrame(t, 0, business[0], selected.codec, 120, payload1)
				p0WireAssertFrame(t, 1, business[1], selected.codec, 121, payload2)
				if !bytes.Equal(business[0].raw, raw1) || !bytes.Equal(business[1].raw, raw2) {
					t.Fatalf("delayed fragmented raw bytes mismatch: got=%x/%x want=%x/%x",
						business[0].raw, business[1].raw, raw1, raw2)
				}
				if proxy.delayedChunks.Load() <= 0 {
					t.Fatal("p0wf proxy did not apply any controlled delayed writes")
				}
				proxy.assertFragmented(t, pattern)
				p0wfFinish(t, client, capture, proxy)
			})
		}
	}
}

// TestP0WireFragmentationTLS 断言 wss 连接经由原始 TCP 分片代理（TLS 记录在 TCP
// 字节边界被切开）后，v1/v2 帧仍完整规范、按序到达，且代理有界关闭。
func TestP0WireFragmentationTLS(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0wfSelectedPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0wfTLSCapture(t)
					proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, 0)
					pool := x509.NewCertPool()
					pool.AddCert(capture.srv.Certificate())
					client := p0wfNewClient(t, capture, proxy, mode, "wss", func(conf *ClientConfig) {
						conf.NoAuth = true
						conf.TLSClientConfig = &tls.Config{
							RootCAs:    pool,
							MinVersion: tls.VersionTLS12,
						}
					})
					if err := client.Start(); err != nil {
						t.Fatalf("Start TLS client through fragmenting proxy: %v", err)
					}
					p0WireWaitHeartbeat(t, capture, mode.codec)
					baseline := capture.count()

					payloads := [][]byte{
						[]byte("tls-frag-one"),
						{0x00, 0x02, 0x00, 't', 'l', 's', 0x00},
						bytes.Repeat([]byte{0xa5}, 47),
					}
					expected := make([]p0wfExpectedFrame, 0, len(payloads))
					for i, payload := range payloads {
						typ := ws.ClientMessageType(130 + i)
						raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
						expected = append(expected, p0wfExpectedFrame{typ: typ, payload: payload, raw: raw})
						frame := append([]byte(nil), raw...)
						if err := client.SendBytes(&frame); err != nil {
							t.Fatalf("SendBytes TLS frame %d: %v", i, err)
						}
					}

					wantTotal := baseline + len(expected)
					capture.waitUntil(t, 3*time.Second, "all fragmented TLS frames", func(frames []p0CapturedFrame) bool {
						return len(frames) >= wantTotal
					})
					capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
					snap := capture.snapshot()
					if len(snap) != wantTotal {
						t.Fatalf("captured TLS frame count=%d, want %d", len(snap), wantTotal)
					}
					decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
					p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.HEARTBEAT, []byte{20})
					business := p0WireNonHeartbeatFrames(decoded)
					if len(business) != len(expected) {
						t.Fatalf("business TLS frame count=%d, want %d", len(business), len(expected))
					}
					for i, want := range expected {
						got := business[i]
						p0WireAssertFrame(t, i, got, mode.codec, want.typ, want.payload)
						if !bytes.Equal(got.raw, want.raw) {
							t.Fatalf("business TLS frame %d: raw=%x, want exact %x",
								i, p0WirePrefix(got.raw, 64), p0WirePrefix(want.raw, 64))
						}
					}
					proxy.assertFragmented(t, pattern)
					p0wfFinish(t, client, capture, proxy)
				})
			}
		}
	}
}

// TestP0WireFragmentationProxyShutdownBounded 断言代理在活动延迟管道与空闲连接下都能
// 有界关闭且重复关闭幂等，不留下挂起 goroutine。
func TestP0WireFragmentationProxyShutdownBounded(t *testing.T) {
	t.Run("active_delayed_pipe", func(t *testing.T) {
		capture := newP0WireCapture(t)
		proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), []int{1, 2, 3}, 5*time.Second)
		raw, err := net.Dial("tcp", proxy.addr)
		if err != nil {
			t.Fatalf("dial p0wf proxy: %v", err)
		}
		defer raw.Close()
		if _, err := raw.Write([]byte{0x42}); err != nil {
			t.Fatalf("write partial byte to p0wf proxy: %v", err)
		}
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-proxy.delayEntered:
		case <-timer.C:
			t.Fatal("p0wf proxy did not enter delayed write")
		}
		proxy.shutdown(t)
		proxy.shutdown(t)
	})
	t.Run("idle_connection", func(t *testing.T) {
		capture := newP0WireCapture(t)
		proxy := newP0wfProxy(t, capture.srv.Listener.Addr().String(), []int{1, 2, 3}, 0)
		raw, err := net.Dial("tcp", proxy.addr)
		if err != nil {
			t.Fatalf("dial p0wf proxy: %v", err)
		}
		defer raw.Close()
		proxy.shutdown(t)
		proxy.shutdown(t)
	})
}
