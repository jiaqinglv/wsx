package ws

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func benchmarkSpaceBroadcastAsyncRealEnqueue(b *testing.B, n int) {
	cfg := &WSConfig{
		Addr:                       "async-bench",
		SendQueueSize:              256,
		MaxQueuedBytes:             64 * 1024 * 1024,
		SpaceBroadcastAsyncEnabled: true,
		SpaceBroadcastWorkers:      4,
	}
	srv := &Server{
		cfg:         cfg,
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		OnClosed:    func(*Client) error { return nil },
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	sp, err := NewSpace("bench-room", nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		b.Fatal(err)
	}
	clients := make([]*Client, 0, n)
	for i := 0; i < n; i++ {
		c := NewWebSocketClient(int64(i+1), fmt.Sprintf("bench-%d", i+1), "/", PC_WEB, &websocket.Conn{}, srv)
		c.OnError = func(EventError, error) {}
		c.sendOnce.Do(func() {})
		if err := sp.Join(c); err != nil {
			b.Fatal(err)
		}
		clients = append(clients, c)
	}
	payload := []byte("benchmark-payload")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task, err := srv.SendAllSpaceBytesAsync(context.Background(), "bench-room", &payload)
		if err != nil {
			b.Fatal(err)
		}
		if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != n {
			b.Fatalf("res=%+v err=%v", res, err)
		}
		for _, c := range clients {
			asyncDrainClient(c)
		}
	}
}

func BenchmarkSpaceBroadcastAsyncRealEnqueue100(b *testing.B) {
	benchmarkSpaceBroadcastAsyncRealEnqueue(b, 100)
}
