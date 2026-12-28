package connect

import (
	"context"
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
)

func newBenchWSServer(b testing.TB) (string, func()) {
	b.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var mu sync.Mutex
	var conns []*websocket.Conn
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		conns = append(conns, conn)
		mu.Unlock()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	cleanup := func() {
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
		srv.Close()
	}
	return "ws" + strings.TrimPrefix(srv.URL, "http"), cleanup
}

func newBenchLogging() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newBenchClient(b testing.TB, wsURL string) *ClientConnect {
	b.Helper()
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		Logger:          newBenchLogging(),
	}, nil)
	if err != nil {
		b.Fatalf("dial failed: %v", err)
	}
	return c
}

func BenchmarkClientConnectSendData(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	c := newBenchClient(b, wsURL)
	defer c.Close()
	payload := map[string]string{"k": "v"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.SendData(ws.ClientMessageType(100), payload); err != nil {
			b.Fatalf("SendData failed: %v", err)
		}
	}
}

func BenchmarkClientConnectSendBytes(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	c := newBenchClient(b, wsURL)
	defer c.Close()
	payload := []byte("payload-0123456789")
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.SendBytes(&payload); err != nil {
			b.Fatalf("SendBytes failed: %v", err)
		}
	}
}

func BenchmarkClientConnectHeartbeatWrite(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	c := newBenchClient(b, wsURL)
	defer c.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		heartbeat := c.heartbeatFrame()
		if err := c.writeMessage(websocket.BinaryMessage, heartbeat); err != nil {
			b.Fatalf("heartbeat write failed: %v", err)
		}
	}
}

func BenchmarkReconnectDelay(b *testing.B) {
	rc := &ReconnectClient{
		conf: ReconnectConfig{
			MinBackoff: 100 * time.Millisecond,
			MaxBackoff: 30 * time.Second,
			Multiplier: 2,
			Jitter:     0.3,
		},
		randFloat: func() float64 { return 0.5 },
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = rc.reconnectDelay((i % 16) + 1)
	}
}

func BenchmarkReconnectNotifyDrain(b *testing.B) {
	rc := &ReconnectClient{
		notifyWake:    make(chan struct{}, 1),
		notifyStop:    make(chan struct{}),
		notifyStarted: true,
	}
	fn := func() {}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rc.enqueueNotify(fn, true, false)
		rc.drainNotify()
	}
}

func BenchmarkWebSocketClientServerStop(b *testing.B) {
	const clientsN = 64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		clients := make([]*ClientConnect, clientsN)
		for j := range clients {
			clients[j] = &ClientConnect{
				status:    ws.CONNECTED,
				rwMutex:   new(sync.RWMutex),
				sendMutex: new(sync.Mutex),
				Logger:    newBenchLogging(),
				closed:    make(chan struct{}),
			}
		}
		s := &WebSocketClientServer{
			Clients: clients,
			RWMutex: new(sync.RWMutex),
		}
		b.StartTimer()
		if err := s.Stop(context.Background()); err != nil {
			b.Fatalf("Stop failed: %v", err)
		}
	}
}

func BenchmarkReconnectNotifyRingFullEvict(b *testing.B) {
	rc := &ReconnectClient{
		notifyWake:    make(chan struct{}, 1),
		notifyStop:    make(chan struct{}),
		notifyStarted: true,
		conf:          ReconnectConfig{Logger: newBenchLogging()},
	}
	fn := func() {}
	for i := 0; i < maxNotifyQueue; i++ {
		rc.enqueueNotify(fn, true, false)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rc.enqueueNotify(fn, true, false)
	}
}

func BenchmarkReconnectNotifyTerminalSlotEnqueueDrain(b *testing.B) {
	rc := &ReconnectClient{
		notifyWake:    make(chan struct{}, 1),
		notifyStop:    make(chan struct{}),
		notifyStarted: true,
		conf:          ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1},
	}
	fn := func() {}
	// 预热环形队列底层数组，测量稳定态路径。
	rc.enqueueNotify(fn, true, true)
	rc.drainNotify()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rc.enqueueNotify(fn, true, true)
		rc.drainNotify()
	}
}
