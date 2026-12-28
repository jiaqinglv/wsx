package ws

import (
	"crypto/sha1"
	"encoding/base64"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// benchWriteSinkConn 是最小化的 net.Conn 测试桩：完成一次 WebSocket 客户端握手后，
// 将 WriteMessage 的帧写入直接计数丢弃，用于隔离并测量 client 每消息写入热路径。
type benchWriteSinkConn struct {
	mu          sync.Mutex
	resp        []byte
	respOff     int
	closed      chan struct{}
	closeOnce   sync.Once
	writes      atomic.Int64
	batchTarget atomic.Int64
	batchDone   chan struct{}
}

func newBenchWriteSinkConn() *benchWriteSinkConn {
	return &benchWriteSinkConn{closed: make(chan struct{}), batchDone: make(chan struct{}, 1)}
}

func (c *benchWriteSinkConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if c.respOff < len(c.resp) {
		n := copy(p, c.resp[c.respOff:])
		c.respOff += n
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()
	<-c.closed
	return 0, io.EOF
}

func (c *benchWriteSinkConn) Write(p []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	// 握手请求以 "GET " 开头；数据帧不会，仅统计握手后的写入次数。
	if len(p) > 4 && string(p[:4]) == "GET " {
		c.mu.Lock()
		c.resp = handshakeResponse(p)
		c.mu.Unlock()
		return len(p), nil
	}
	if n := c.writes.Add(1); n == c.batchTarget.Load() {
		select {
		case c.batchDone <- struct{}{}:
		default:
		}
	}
	return len(p), nil
}

func handshakeResponse(req []byte) []byte {
	key := ""
	for _, line := range strings.Split(string(req), "\r\n") {
		if len(line) > 18 && strings.EqualFold(line[:18], "Sec-WebSocket-Key:") {
			key = strings.TrimSpace(line[18:])
			break
		}
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	return []byte("HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n")
}

func (c *benchWriteSinkConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *benchWriteSinkConn) LocalAddr() net.Addr              { return benchAddr("local") }
func (c *benchWriteSinkConn) RemoteAddr() net.Addr             { return benchAddr("remote") }
func (c *benchWriteSinkConn) SetDeadline(time.Time) error      { return nil }
func (c *benchWriteSinkConn) SetReadDeadline(time.Time) error  { return nil }
func (c *benchWriteSinkConn) SetWriteDeadline(time.Time) error { return nil }

type benchAddr string

func (a benchAddr) Network() string { return "tcp" }
func (a benchAddr) String() string  { return string(a) }

func newBenchClientConn(b *testing.B) (*websocket.Conn, *benchWriteSinkConn) {
	b.Helper()
	sink := newBenchWriteSinkConn()
	wsConn, _, err := websocket.NewClient(sink, &url.URL{Scheme: "ws", Host: "bench.local", Path: "/"}, nil, 0, 0)
	if err != nil {
		b.Fatalf("websocket handshake failed: %v", err)
	}
	sink.writes.Store(0)
	return wsConn, sink
}

// BenchmarkClientWriteLoopLoopback 测量 writeLoop 消费发送队列并经 writeRaw 写出一条
// 小消息的每消息热路径开销（含预算 claim/finish、getConn、deadline、SendMutex、gorilla 写入）。
// 采用分批预入队 + 批次完成后唤醒的方式，避免生产者空转与队列锁竞争掩盖 writer 开销。
func BenchmarkClientWriteLoopLoopback(b *testing.B) {
	const (
		batchSize  = 512
		queueCap   = 1024
		payloadLen = 64
	)
	wsConn, sink := newBenchClientConn(b)
	c := NewWebSocketClient(1, "bench", "/", PC_WEB, wsConn, nil)
	testSetSendQueue(c, queueCap)
	payload := make([]byte, payloadLen)
	msg := outboundMessage{
		messageType: websocket.BinaryMessage,
		data:        payload,
		localBytes:  int64(len(payload)),
		budgeted:    true,
	}

	// 启动 writeLoop 但不经过入队路径，单独测量 writer 消费每条消息的热路径。
	c.sendOnce.Do(func() {
		c.writerStarted.Store(true)
		go c.writeLoop()
	})

	b.ReportAllocs()
	b.ResetTimer()
	writes := 0
	for writes < b.N {
		n := batchSize
		if rem := b.N - writes; rem < n {
			n = rem
		}
		writes += n
		sink.batchTarget.Store(int64(writes))
		for j := 0; j < n; j++ {
			if !c.reserveQueuedBytes(int64(len(payload))) {
				b.Fatal("reserve queued bytes failed")
			}
			if !c.tryEnqueueSend(msg) {
				b.Fatalf("enqueue failed at batch offset %d", j)
			}
		}
		<-sink.batchDone
	}
	b.StopTimer()

	testCloseSendQueue(c)
	_ = wsConn.Close()
	_ = sink.Close()
}
