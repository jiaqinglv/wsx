package connect

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

// P0 网络丢包/重传模型说明：
//
// 这里的代理只在 TCP 字节流层“扣留”选中的 chunk（不立即写入对端），随后在后续
// 字节继续到达时按原始顺序一次性释放这些 chunk（模拟重传延迟后的按序恢复）。
// 代理绝不重排字节、绝不重复发送字节、也绝不丢字节——因为对应用层而言，TCP 保证
// 的是可靠有序字节流；真实网络中的乱序/重复包会被内核 TCP 栈重组/去重。
// 真实网络包级丢包、重传、乱序、重复投递以及链路 MTU/拥塞行为仍然属于外部/底层
// 网络栈范畴，不在本确定性字节流代理模拟范围内。

// p0lrPattern 描述 client->server 字节流被切成 chunk 的尺寸序列（循环使用）。
type p0lrPattern struct {
	name  string
	sizes []int
}

var p0lrPatterns = []p0lrPattern{
	{name: "byte_1", sizes: []int{1}},
	{name: "byte_3", sizes: []int{3}},
	{name: "irregular_tls_boundary", sizes: []int{1, 2, 4, 8, 3, 5, 7, 13, 2, 11}},
}

var p0lrSelectedPatterns = []p0lrPattern{
	p0lrPatterns[0],
	p0lrPatterns[2],
}

// p0lrWithhold 描述扣留/释放策略：每隔 mod 个 chunk 选一个进入扣留态；
// 扣留态期间后续 chunk 继续按序追加到 pending，达到字节/块阈值或读空闲超时后
// 按原始顺序 flush 到服务端，形成可重复的 withhold/release 周期。
type p0lrWithhold struct {
	name          string
	mod           int
	releaseBytes  int
	releaseChunks int
	idleRelease   time.Duration
}

var p0lrWithholds = []p0lrWithhold{
	{name: "every2_release16b", mod: 2, releaseBytes: 16, idleRelease: 2 * time.Millisecond},
	{name: "every3_release3chunks", mod: 3, releaseChunks: 3, idleRelease: 2 * time.Millisecond},
}

// p0lrProxy 确定性字节流扣留/释放代理：server->client 原样转发；client->server
// 按 pattern 切 chunk，按 withhold 策略扣留并按序释放。可选 TLS 字节边界切分。
type p0lrProxy struct {
	ln      net.Listener
	target  string
	pattern []int
	policy  p0lrWithhold
	addr    string

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeCh   chan struct{}

	mu     sync.Mutex
	conns  []net.Conn
	closed bool

	wg sync.WaitGroup

	chunks          atomic.Int64
	bytesRead       atomic.Int64
	bytesUp         atomic.Int64
	bytesDown       atomic.Int64
	withheldChunks  atomic.Int64
	withheldBytes   atomic.Int64
	releaseCycles   atomic.Int64
	releasedBytes   atomic.Int64
	maxPending      atomic.Int64
	withheldEntered chan struct{}
}

func newP0lrProxy(t *testing.T, target string, pattern []int, policy p0lrWithhold) *p0lrProxy {
	t.Helper()
	if len(pattern) == 0 {
		t.Fatal("p0lr proxy pattern must not be empty")
	}
	for _, size := range pattern {
		if size <= 0 {
			t.Fatalf("p0lr proxy pattern contains non-positive chunk size %d", size)
		}
	}
	if policy.mod <= 0 {
		t.Fatalf("p0lr withhold mod=%d, want > 0", policy.mod)
	}
	if policy.releaseBytes <= 0 && policy.releaseChunks <= 0 && policy.idleRelease <= 0 {
		t.Fatalf("p0lr withhold policy %q has no release trigger", policy.name)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("p0lr proxy listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &p0lrProxy{
		ln:              ln,
		target:          target,
		pattern:         append([]int(nil), pattern...),
		policy:          policy,
		addr:            ln.Addr().String(),
		ctx:             ctx,
		cancel:          cancel,
		closeCh:         make(chan struct{}),
		withheldEntered: make(chan struct{}, 1),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(func() { p.shutdown(t) })
	return p
}

func (p *p0lrProxy) url(scheme string) string {
	return scheme + "://" + p.addr
}

func (p *p0lrProxy) acceptLoop() {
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

func (p *p0lrProxy) handleConn(client net.Conn) {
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

func p0lrWriteAll(dst net.Conn, data []byte, counter *atomic.Int64) bool {
	written := 0
	for written < len(data) {
		wn, err := dst.Write(data[written:])
		if wn > 0 {
			written += wn
			if counter != nil {
				counter.Add(int64(wn))
			}
		}
		if err != nil || wn == 0 {
			return false
		}
	}
	return true
}

func (p *p0lrProxy) updateMaxPending(n int64) {
	for {
		m := p.maxPending.Load()
		if n <= m || p.maxPending.CompareAndSwap(m, n) {
			return
		}
	}
}

func (p *p0lrProxy) pipeUp(src, dst net.Conn) {
	buf := make([]byte, 32*1024)
	var pending []byte
	pendingHasWithheld := false
	heldChunks := 0
	chunkSeq := 0
	patternIdx := 0

	flush := func() bool {
		if len(pending) == 0 {
			pendingHasWithheld = false
			heldChunks = 0
			return true
		}
		if pendingHasWithheld {
			p.releaseCycles.Add(1)
			p.releasedBytes.Add(int64(len(pending)))
		}
		ok := p0lrWriteAll(dst, pending, &p.bytesUp)
		pending = pending[:0]
		pendingHasWithheld = false
		heldChunks = 0
		return ok
	}

	appendPending := func(chunk []byte, selected bool) bool {
		if len(pending) == 0 && !selected {
			p.chunks.Add(1)
			return p0lrWriteAll(dst, chunk, &p.bytesUp)
		}
		if selected {
			p.withheldChunks.Add(1)
			p.withheldBytes.Add(int64(len(chunk)))
			pendingHasWithheld = true
			select {
			case p.withheldEntered <- struct{}{}:
			default:
			}
		}
		pending = append(pending, chunk...)
		heldChunks++
		p.updateMaxPending(int64(len(pending)))
		p.chunks.Add(1)
		return true
	}

	for {
		if pendingHasWithheld && p.policy.idleRelease > 0 {
			_ = src.SetReadDeadline(time.Now().Add(p.policy.idleRelease))
		} else {
			_ = src.SetReadDeadline(time.Time{})
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			p.bytesRead.Add(int64(n))
			off := 0
			for off < n {
				size := p.pattern[patternIdx%len(p.pattern)]
				patternIdx++
				if size > n-off {
					size = n - off
				}
				chunk := buf[off : off+size]
				selected := chunkSeq%p.policy.mod == 0
				chunkSeq++
				if !appendPending(chunk, selected) {
					return
				}
				off += size
				if pendingHasWithheld &&
					((p.policy.releaseBytes > 0 && len(pending) >= p.policy.releaseBytes) ||
						(p.policy.releaseChunks > 0 && heldChunks >= p.policy.releaseChunks)) {
					if !flush() {
						return
					}
				}
			}
		}
		if readErr != nil {
			if ne, ok := readErr.(net.Error); ok && ne.Timeout() {
				if pendingHasWithheld {
					if !flush() {
						return
					}
				}
				continue
			}
			if !flush() {
				return
			}
			_ = src.SetReadDeadline(time.Time{})
			p0lrCloseWrite(dst)
			return
		}
	}
}

func (p *p0lrProxy) pipeDown(src, dst net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			if !p0lrWriteAll(dst, buf[:n], &p.bytesDown) {
				return
			}
		}
		if readErr != nil {
			p0lrCloseWrite(dst)
			return
		}
	}
}

func p0lrCloseWrite(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
		return
	}
	_ = conn.Close()
}

func (p *p0lrProxy) shutdown(t *testing.T) {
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
		t.Errorf("p0lr proxy did not shut down within 2s (chunks=%d withheld=%d)",
			p.chunks.Load(), p.withheldChunks.Load())
	}
}

func (p *p0lrProxy) assertWithheldAndReleased(t *testing.T) {
	t.Helper()
	if p.bytesRead.Load() <= 0 || p.bytesUp.Load() <= 0 {
		t.Fatalf("p0lr proxy observed no client->server bytes (read=%d up=%d)",
			p.bytesRead.Load(), p.bytesUp.Load())
	}
	if p.chunks.Load() <= 0 {
		t.Fatal("p0lr proxy observed no chunks")
	}
	if p.withheldChunks.Load() <= 0 {
		t.Fatal("p0lr proxy did not withhold any chunk")
	}
	if p.releaseCycles.Load() <= 0 {
		t.Fatal("p0lr proxy did not release any withheld cycle")
	}
	if p.releasedBytes.Load() <= 0 {
		t.Fatal("p0lr proxy released zero withheld bytes")
	}
	if p.maxPending.Load() <= 0 {
		t.Fatal("p0lr proxy observed zero pending bytes")
	}
}

func p0lrNewClient(t *testing.T, capture *p0WireCapture, proxy *p0lrProxy, mode p0WireMode, scheme string, configure func(*ClientConfig)) *ClientConnect {
	t.Helper()
	return p0WireNewClient(t, capture, mode.version, func(conf *ClientConfig) {
		conf.ConnectUrl = proxy.url(scheme)
		mode.apply(conf)
		if configure != nil {
			configure(conf)
		}
	})
}

func p0lrFinish(t *testing.T, client *ClientConnect, capture *p0WireCapture, proxy *p0lrProxy) {
	t.Helper()
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	capture.waitClosed(t, 2*time.Second)
	proxy.assertWithheldAndReleased(t)
	proxy.shutdown(t)
}

func p0lrBuildPayload(i, size int) []byte {
	payload := make([]byte, size)
	for j := range payload {
		payload[j] = byte((j*29 + i*11 + 7) & 0xff)
	}
	if size > 0 {
		payload[0] = 0x00
		payload[size-1] = 0x00
	}
	if size > 3 {
		payload[size/2] = 0x00
	}
	if i == 4 && size >= 8 {
		copy(payload, []byte{'W', 'S', 2, 0, 0, 0, 0, 100})
	}
	return payload
}

type p0lrExpectedFrame struct {
	typ     ws.ClientMessageType
	payload []byte
	raw     []byte
}

func p0lrAssertBusinessFrames(t *testing.T, mode p0WireMode, snap []p0CapturedFrame, expected []p0lrExpectedFrame) {
	t.Helper()
	decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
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
}

// TestP0WireLossRetransmitFrames 断言 v1/v2、全部写模式、多种产物尺寸在扣留/释放
// 代理下仍按精确规范字节顺序到达，无截断/合并/错位，且代理确实执行了扣留与释放。
func TestP0WireLossRetransmitFrames(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 5, 8, 13, 31, 63, 127, 255}
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0lrSelectedPatterns {
				for _, policy := range p0lrWithholds {
					mode := mode
					pattern := pattern
					policy := policy
					t.Run(version+"/"+mode.name+"/"+pattern.name+"/"+policy.name, func(t *testing.T) {
						capture := newP0WireCapture(t)
						proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, policy)
						client := p0lrNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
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

						expected := make([]p0lrExpectedFrame, 0, len(sizes)+1)
						for i, size := range sizes {
							payload := p0lrBuildPayload(i, size)
							typ := ws.ClientMessageType(100 + i%5)
							raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
							expected = append(expected, p0lrExpectedFrame{typ: typ, payload: payload, raw: raw})
						}
						// 额外伪装成 v2 帧头的 payload，验证跨 chunk 释放不产生错位。
						disguised := p0lrBuildPayload(4, 96)
						disguisedRaw := p0WireEncodeFrame(t, mode.codec, 140, disguised)
						expected = append(expected, p0lrExpectedFrame{typ: 140, payload: disguised, raw: disguisedRaw})

						for i, want := range expected {
							frame := append([]byte(nil), want.raw...)
							if err := client.SendBytes(&frame); err != nil {
								t.Fatalf("SendBytes frame %d (size=%d): %v", i, len(want.payload), err)
							}
						}

						wantTotal := baseline + len(expected)
						capture.waitUntil(t, 3*time.Second, "all withheld/released frames", func(frames []p0CapturedFrame) bool {
							return len(frames) >= wantTotal
						})
						capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
						snap := capture.snapshot()
						if len(snap) != wantTotal {
							t.Fatalf("captured frame count=%d, want %d", len(snap), wantTotal)
						}
						decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
						p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.HEARTBEAT, []byte{20})
						p0lrAssertBusinessFrames(t, mode, snap, expected)
						proxy.assertWithheldAndReleased(t)
						p0lrFinish(t, client, capture, proxy)
					})
				}
			}
		}
	}
}

// TestP0WireLossRetransmitAuthOrdering 断言扣留/释放代理下 AUTH 仍为首个应用帧且
// 只出现一次，后续不同长度数据帧按精确规范字节顺序到达。
func TestP0WireLossRetransmitAuthOrdering(t *testing.T) {
	authPayload := []byte(`{"type":1,"id":7,"timestamp":1700000000,"token":"p0lr-auth-token"}`)
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			if mode.name == "legacy_sync" {
				continue
			}
			for _, pattern := range p0lrSelectedPatterns {
				for _, policy := range p0lrWithholds {
					mode := mode
					pattern := pattern
					policy := policy
					t.Run(version+"/"+mode.name+"/"+pattern.name+"/"+policy.name, func(t *testing.T) {
						capture := newP0WireCapture(t)
						proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, policy)
						client := p0lrNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
							conf.NoAuth = false
						})
						if err := client.Start(); err != nil {
							t.Fatalf("Start: %v", err)
						}
						if err := client.SendAuthData(&authPayload); err != nil {
							t.Fatalf("SendAuthData: %v", err)
						}

						expected := []p0lrExpectedFrame{
							{typ: ws.AUTH, payload: authPayload, raw: p0WireEncodeFrame(t, mode.codec, ws.AUTH, authPayload)},
						}
						payloads := [][]byte{
							[]byte("data-one"),
							{0x00, 0x01, 0x00, 'd', 'a', 't', 'a'},
							bytes.Repeat([]byte{0x3c}, 77),
						}
						for i, payload := range payloads {
							typ := ws.ClientMessageType(100 + i)
							raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
							expected = append(expected, p0lrExpectedFrame{typ: typ, payload: payload, raw: raw})
						}
						for i, want := range expected[1:] {
							frame := append([]byte(nil), want.raw...)
							if err := client.SendBytes(&frame); err != nil {
								t.Fatalf("SendBytes data %d: %v", i, err)
							}
						}

						snap := capture.waitUntil(t, 3*time.Second, "withheld AUTH + data frames", func(frames []p0CapturedFrame) bool {
							return p0WireCountType(frames, mode.codec, ws.HEARTBEAT) >= 1 &&
								p0WireNonHeartbeatCount(frames, mode.codec) >= len(expected)
						})
						capture.assertNoNewFrames(t, len(snap), 15*time.Millisecond)
						snap = capture.snapshot()
						decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
						if len(decoded) == 0 || decoded[0].msgType != ws.AUTH {
							t.Fatalf("first captured application frame is not AUTH: %+v", decoded)
						}
						if n := p0WireCountType(snap, mode.codec, ws.AUTH); n != 1 {
							t.Fatalf("captured AUTH frame count=%d, want 1", n)
						}
						p0lrAssertBusinessFrames(t, mode, snap, expected)
						proxy.assertWithheldAndReleased(t)
						p0lrFinish(t, client, capture, proxy)
					})
				}
			}
		}
	}
}

// TestP0WireLossRetransmitNoAuthAndEmptyAuth 断言扣留/释放代理下 NoAuth=true 与
// nil/零长度 AuthData 都不产生 AUTH 帧，数据帧作为首个非心跳应用帧精确到达。
func TestP0WireLossRetransmitNoAuthAndEmptyAuth(t *testing.T) {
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
	policy := p0lrWithholds[0]
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, tc := range variants {
				mode := mode
				tc := tc
				t.Run(version+"/"+mode.name+"/"+tc.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), p0lrPatterns[1].sizes, policy)
					client := p0lrNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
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

					payload := []byte("no-auth-withheld-data")
					typ := ws.ClientMessageType(100)
					raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
					frame := append([]byte(nil), raw...)
					if err := client.SendBytes(&frame); err != nil {
						t.Fatalf("SendBytes after ready: %v", err)
					}
					snap = capture.waitUntil(t, 3*time.Second, "withheld data frame after ready", func(frames []p0CapturedFrame) bool {
						return p0WireNonHeartbeatCount(frames, mode.codec) >= 1
					})
					capture.assertNoNewFrames(t, 2, 15*time.Millisecond)
					snap = capture.snapshot()
					if len(snap) != 2 {
						t.Fatalf("captured frame count=%d, want heartbeat+data=2", len(snap))
					}
					decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
					p0WireAssertFrame(t, 0, decoded[0], mode.codec, ws.HEARTBEAT, []byte{20})
					if n := p0WireCountType(snap, mode.codec, ws.AUTH); n != 0 {
						t.Fatalf("captured AUTH frame count=%d, want 0", n)
					}
					p0lrAssertBusinessFrames(t, mode, snap, []p0lrExpectedFrame{
						{typ: typ, payload: payload, raw: raw},
					})
					proxy.assertWithheldAndReleased(t)
					p0lrFinish(t, client, capture, proxy)
				})
			}
		}
	}
}

// TestP0WireLossRetransmitCloseNoExtraData 断言扣留/释放代理下发送数据帧后 Close
// 不再产生额外数据帧，关闭后 Send/SendBytes 返回闭合错误且代理有界退出。
func TestP0WireLossRetransmitCloseNoExtraData(t *testing.T) {
	policy := p0lrWithholds[0]
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			for _, pattern := range p0lrSelectedPatterns {
				mode := mode
				pattern := pattern
				t.Run(version+"/"+mode.name+"/"+pattern.name, func(t *testing.T) {
					capture := newP0WireCapture(t)
					proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, policy)
					client := p0lrNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
						conf.NoAuth = true
					})
					if err := client.Start(); err != nil {
						t.Fatalf("Start: %v", err)
					}
					p0WireWaitHeartbeat(t, capture, mode.codec)

					payload := []byte("last-data-before-close")
					raw := p0WireEncodeFrame(t, mode.codec, 100, payload)
					frame := append([]byte(nil), raw...)
					if err := client.SendBytes(&frame); err != nil {
						t.Fatalf("SendBytes: %v", err)
					}
					snap := capture.waitUntil(t, 3*time.Second, "withheld data frame before Close", func(frames []p0CapturedFrame) bool {
						return p0WireNonHeartbeatCount(frames, mode.codec) >= 1
					})
					decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
					business := p0WireNonHeartbeatFrames(decoded)
					if len(business) != 1 {
						t.Fatalf("non-heartbeat frame count=%d, want 1", len(business))
					}
					p0WireAssertFrame(t, 0, business[0], mode.codec, 100, payload)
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
					proxy.assertWithheldAndReleased(t)
					proxy.shutdown(t)
				})
			}
		}
	}
}

// TestP0WireLossRetransmitSustained 断言持续数据流经历多轮扣留/释放周期后不丢字节、
// 捕获帧仍精确规范有序，且代理确实产生多次 withhold/release 循环。
func TestP0WireLossRetransmitSustained(t *testing.T) {
	policy := p0lrWithhold{name: "sustained_repeated_cycles", mod: 2, releaseBytes: 8, releaseChunks: 2, idleRelease: 2 * time.Millisecond}
	const frameCount = 48
	for _, version := range []string{"v1", "v2"} {
		for _, modeName := range []string{"legacy_async", "single_writer_async"} {
			t.Run(version+"/"+modeName, func(t *testing.T) {
				var selected p0WireMode
				for _, m := range p0WireModes(version) {
					if m.name == modeName {
						selected = m
						break
					}
				}
				capture := newP0WireCapture(t)
				proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), p0lrPatterns[2].sizes, policy)
				client := p0lrNewClient(t, capture, proxy, selected, "ws", func(conf *ClientConfig) {
					conf.NoAuth = true
				})
				if err := client.Start(); err != nil {
					t.Fatalf("Start: %v", err)
				}
				p0WireWaitHeartbeat(t, capture, selected.codec)
				baseline := capture.count()

				expected := make([]p0lrExpectedFrame, 0, frameCount)
				for i := 0; i < frameCount; i++ {
					size := 17 + (i*23)%113
					payload := p0lrBuildPayload(i, size)
					typ := ws.ClientMessageType(100 + i%7)
					raw := p0WireEncodeFrame(t, selected.codec, typ, payload)
					expected = append(expected, p0lrExpectedFrame{typ: typ, payload: payload, raw: raw})
					frame := append([]byte(nil), raw...)
					if err := client.SendBytes(&frame); err != nil {
						t.Fatalf("SendBytes frame %d (size=%d): %v", i, size, err)
					}
				}

				wantTotal := baseline + len(expected)
				capture.waitUntil(t, 3*time.Second, "sustained withheld/released frames", func(frames []p0CapturedFrame) bool {
					return len(frames) >= wantTotal
				})
				capture.assertNoNewFrames(t, wantTotal, 15*time.Millisecond)
				snap := capture.snapshot()
				if len(snap) != wantTotal {
					t.Fatalf("captured frame count=%d, want %d", len(snap), wantTotal)
				}
				decoded := p0WireDecodeAndAssert(t, snap, selected.codec)
				p0WireAssertFrame(t, 0, decoded[0], selected.codec, ws.HEARTBEAT, []byte{20})
				p0lrAssertBusinessFrames(t, selected, snap, expected)
				proxy.assertWithheldAndReleased(t)
				if cycles := proxy.releaseCycles.Load(); cycles < 2 {
					t.Fatalf("p0lr proxy release cycles=%d, want repeated cycles >= 2", cycles)
				}
				p0lrFinish(t, client, capture, proxy)
			})
		}
	}
}

// TestP0WireLossRetransmitTLS 断言 wss 经由扣留/释放原始 TCP 代理（TLS 记录在 TCP
// 字节边界被切开并延迟释放）可完成握手，AUTH 与后续数据帧仍精确有序到达。
func TestP0WireLossRetransmitTLS(t *testing.T) {
	authPayload := []byte(`{"type":1,"id":9,"timestamp":1700000000,"token":"p0lr-tls-token"}`)
	for _, version := range []string{"v1", "v2"} {
		for _, mode := range p0WireModes(version) {
			if mode.name == "legacy_sync" {
				continue
			}
			for _, pattern := range p0lrSelectedPatterns {
				for _, policy := range p0lrWithholds {
					mode := mode
					pattern := pattern
					policy := policy
					t.Run(version+"/"+mode.name+"/"+pattern.name+"/"+policy.name, func(t *testing.T) {
						capture := newP0wfTLSCapture(t)
						proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), pattern.sizes, policy)
						pool := x509.NewCertPool()
						pool.AddCert(capture.srv.Certificate())
						client := p0lrNewClient(t, capture, proxy, mode, "wss", func(conf *ClientConfig) {
							conf.NoAuth = false
							conf.TLSClientConfig = &tls.Config{
								RootCAs:    pool,
								MinVersion: tls.VersionTLS12,
							}
						})
						if err := client.Start(); err != nil {
							t.Fatalf("Start TLS client through loss/retransmit proxy: %v", err)
						}
						if err := client.SendAuthData(&authPayload); err != nil {
							t.Fatalf("SendAuthData over TLS: %v", err)
						}

						expected := []p0lrExpectedFrame{
							{typ: ws.AUTH, payload: authPayload, raw: p0WireEncodeFrame(t, mode.codec, ws.AUTH, authPayload)},
						}
						payloads := [][]byte{
							[]byte("tls-withheld-one"),
							{0x00, 0x02, 0x00, 't', 'l', 's', 0x00},
							bytes.Repeat([]byte{0xa5}, 53),
						}
						for i, payload := range payloads {
							typ := ws.ClientMessageType(150 + i)
							raw := p0WireEncodeFrame(t, mode.codec, typ, payload)
							expected = append(expected, p0lrExpectedFrame{typ: typ, payload: payload, raw: raw})
						}
						for i, want := range expected[1:] {
							frame := append([]byte(nil), want.raw...)
							if err := client.SendBytes(&frame); err != nil {
								t.Fatalf("SendBytes TLS frame %d: %v", i, err)
							}
						}

						snap := capture.waitUntil(t, 3*time.Second, "withheld TLS AUTH + data frames", func(frames []p0CapturedFrame) bool {
							return p0WireCountType(frames, mode.codec, ws.HEARTBEAT) >= 1 &&
								p0WireNonHeartbeatCount(frames, mode.codec) >= len(expected)
						})
						capture.assertNoNewFrames(t, len(snap), 15*time.Millisecond)
						snap = capture.snapshot()
						decoded := p0WireDecodeAndAssert(t, snap, mode.codec)
						if len(decoded) == 0 || decoded[0].msgType != ws.AUTH {
							t.Fatalf("first captured TLS application frame is not AUTH: %+v", decoded)
						}
						if n := p0WireCountType(snap, mode.codec, ws.AUTH); n != 1 {
							t.Fatalf("captured TLS AUTH frame count=%d, want 1", n)
						}
						p0lrAssertBusinessFrames(t, mode, snap, expected)
						proxy.assertWithheldAndReleased(t)
						if proxy.bytesRead.Load() <= int64(len(authPayload)) {
							t.Fatalf("p0lr TLS proxy only saw %d client->server bytes, handshake likely bypassed proxy", proxy.bytesRead.Load())
						}
						p0lrFinish(t, client, capture, proxy)
					})
				}
			}
		}
	}
}

// TestP0WireLossRetransmitProxyShutdownBounded 断言扣留态活动管道与空闲连接下代理
// 都能有界关闭且重复关闭幂等，不挂起。
func TestP0WireLossRetransmitProxyShutdownBounded(t *testing.T) {
	t.Run("active_withheld_pipe", func(t *testing.T) {
		capture := newP0WireCapture(t)
		// 不设空闲释放且阈值极大，使首个 chunk 进入扣留态后保持 pending。
		policy := p0lrWithhold{name: "hold_until_shutdown", mod: 1, releaseBytes: 1 << 20}
		proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), []int{1, 2, 3}, policy)
		raw, err := net.Dial("tcp", proxy.addr)
		if err != nil {
			t.Fatalf("dial p0lr proxy: %v", err)
		}
		defer raw.Close()
		if _, err := raw.Write([]byte{0x42}); err != nil {
			t.Fatalf("write partial byte to p0lr proxy: %v", err)
		}
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-proxy.withheldEntered:
		case <-timer.C:
			t.Fatal("p0lr proxy did not enter withheld state")
		}
		proxy.shutdown(t)
		proxy.shutdown(t)
	})
	t.Run("idle_connection", func(t *testing.T) {
		capture := newP0WireCapture(t)
		policy := p0lrWithhold{name: "idle", mod: 2, releaseBytes: 16, idleRelease: 2 * time.Millisecond}
		proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), []int{1, 2, 3}, policy)
		raw, err := net.Dial("tcp", proxy.addr)
		if err != nil {
			t.Fatalf("dial p0lr proxy: %v", err)
		}
		defer raw.Close()
		proxy.shutdown(t)
		proxy.shutdown(t)
	})
	t.Run("idempotent_after_normal_use", func(t *testing.T) {
		capture := newP0WireCapture(t)
		policy := p0lrWithholds[0]
		proxy := newP0lrProxy(t, capture.srv.Listener.Addr().String(), p0lrPatterns[0].sizes, policy)
		mode := p0WireModes("v1")[0]
		client := p0lrNewClient(t, capture, proxy, mode, "ws", func(conf *ClientConfig) {
			conf.NoAuth = true
		})
		if err := client.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		p0WireWaitHeartbeat(t, capture, mode.codec)
		if err := client.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		capture.waitClosed(t, 2*time.Second)
		proxy.assertWithheldAndReleased(t)
		proxy.shutdown(t)
		proxy.shutdown(t)
	})
}
