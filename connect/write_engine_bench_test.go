package connect

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// newWriteEngineBenchServer 启动最小回环 WebSocket 服务端用于单帧串行写基准（P0 最小基准门禁输入）。
func newWriteEngineBenchServer(b *testing.B) (string, func()) {
	b.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conns := make(chan *websocket.Conn, 1)
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		select {
		case conns <- conn:
		default:
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	return url, func() {
		select {
		case conn := <-conns:
			_ = conn.Close()
		default:
		}
		srv.Close()
	}
}

func benchmarkSingleFrameWrite(b *testing.B, mode string) {
	b.Helper()
	url, stop := newWriteEngineBenchServer(b)
	defer stop()
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      url,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: mode,
	}, nil)
	if err != nil {
		b.Fatalf("dial: %v", err)
	}
	if err := c.Start(); err != nil {
		b.Fatalf("Start: %v", err)
	}
	defer c.Close()
	frame := connectCovRawFrame(100, []byte("bench-payload"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.SendBytes(&frame); err != nil {
			b.Fatalf("SendBytes: %v", err)
		}
	}
}

// BenchmarkSingleFrameWriteLegacy 测量默认同步直写单帧路径（P0 基线）。
func BenchmarkSingleFrameWriteLegacy(b *testing.B) {
	benchmarkSingleFrameWrite(b, WriteEngineLegacy)
}

// BenchmarkSingleFrameWriteSingleWriter 测量统一单写引擎单帧串行写路径（opt-in 对照）。
func BenchmarkSingleFrameWriteSingleWriter(b *testing.B) {
	benchmarkSingleFrameWrite(b, WriteEngineSingleWriter)
}
