package connect

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

func newBenchAsyncClient(b testing.TB, wsURL string, size int, maxBytes int64) *ClientConnect {
	b.Helper()
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    5 * time.Second,
		ProtocolVersion: "v1",
		Logger:          newBenchLogging(),
		SendQueue: SendQueueConfig{
			Enabled:           true,
			Size:              size,
			MaxQueuedBytes:    maxBytes,
			CloseDrainTimeout: time.Second,
		},
	}, nil)
	if err != nil {
		b.Fatalf("dial failed: %v", err)
	}
	if err := c.Start(); err != nil {
		b.Fatalf("Start failed: %v", err)
	}
	return c
}

// BenchmarkClientConnectAsyncSendRejectEnqueueWorker 测量异步 Reject 模式入队+单写 worker 端到端吞吐。
func BenchmarkClientConnectAsyncSendRejectEnqueueWorker(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	c := newBenchAsyncClient(b, wsURL, 4096, int64(64*1024*1024))
	defer c.Close()
	payload := []byte("payload-0123456789")
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for {
			err := c.SendBytes(&payload)
			if err == nil {
				break
			}
			if errors.Is(err, ws.ErrSendQueueFull) {
				runtime.Gosched()
				continue
			}
			b.Fatalf("SendBytes failed: %v", err)
		}
	}
}

// BenchmarkClientConnectAsyncSendRejectQueueFull 测量队列满/Reject 拒绝路径（无网络写）。
func BenchmarkClientConnectAsyncSendRejectQueueFull(b *testing.B) {
	q := newSendQueue(SendQueueConfig{
		Enabled:           true,
		Size:              1,
		MaxQueuedBytes:    1024,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
	})
	q.started = true
	c := &ClientConnect{
		status:    ws.CONNECTED,
		authReady: true,
		rwMutex:   new(sync.RWMutex),
		closed:    make(chan struct{}),
		Logger:    newBenchLogging(),
		sendQueue: q,
	}
	if err := c.enqueueAsyncData(2, []byte("full")); err != nil {
		b.Fatalf("prefill failed: %v", err)
	}
	payload := []byte("next")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.enqueueAsyncData(2, payload); !errors.Is(err, ws.ErrSendQueueFull) {
			b.Fatalf("expected ErrSendQueueFull, got %v", err)
		}
	}
}

// BenchmarkClientConnectAsyncClose 测量异步会话空闲关闭（含 worker 退出/finishClose）。
func BenchmarkClientConnectAsyncClose(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		c := newBenchAsyncClient(b, wsURL, 8, 4096)
		b.StartTimer()
		if err := c.Close(); err != nil {
			b.Fatalf("Close failed: %v", err)
		}
	}
}

// BenchmarkClientConnectAsyncErrorNotifyQueueFull 测量有界错误通知队列满时的淘汰/拒绝入队路径。
func BenchmarkClientConnectAsyncErrorNotifyQueueFull(b *testing.B) {
	c := &ClientConnect{Logger: newBenchLogging()}
	c.asyncErrMu.Lock()
	c.asyncErrRing = make([]asyncErrorEvent, defaultAsyncErrorNotifyQueueSize)
	c.asyncErrCount = defaultAsyncErrorNotifyQueueSize - 1
	c.asyncErrRunning = true
	c.asyncErrMu.Unlock()
	err := errors.New("bench async error")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, err)
	}
}
