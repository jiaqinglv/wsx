package ws

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

// benchmarkBinaryType 避免基准依赖其他测试文件中的测试常量。
const benchmarkBinaryType ClientMessageType = 100

func BenchmarkNewSendMessage(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 1024)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg, err := NewSendMessage(benchmarkBinaryType, &payload)
		if err != nil {
			b.Fatal(err)
		}
		if msg == nil || msg.Message == nil {
			b.Fatal("nil message")
		}
	}
}

func BenchmarkNewClientMessageWithLimit(b *testing.B) {
	payload := bytes.Repeat([]byte("b"), 1024)
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(benchmarkBinaryType))
	copy(frame[4:], payload)
	limit := int64(len(frame))
	b.ReportAllocs()
	b.SetBytes(int64(len(frame)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg, err := NewClientMessageWithLimit(&frame, limit)
		if err != nil {
			b.Fatal(err)
		}
		if len(*msg.Data) != len(payload) {
			b.Fatalf("payload length = %d, want %d", len(*msg.Data), len(payload))
		}
	}
}

func BenchmarkParseClientAuthMessage(b *testing.B) {
	data, err := json.Marshal(ClientAuthMessage{
		ClientType: ClientType(1),
		ID:         42,
		Timestamp:  123456789,
		Token:      "benchmark-token",
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		auth, err := ParseClientAuthMessage(data)
		if err != nil {
			b.Fatal(err)
		}
		if auth == nil {
			b.Fatal("nil auth message")
		}
	}
}

func BenchmarkCurrentGoroutineID(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = currentGoroutineID()
	}
}

func BenchmarkCallbackDispatch(b *testing.B) {
	srv := &Server{logger: covDiscardLogger()}
	scope := &callbackScope{}
	gid := scope.goroutineID()
	fn := func() {}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := srv.runServerCallbackWithGID("bench", gid, fn); err != nil {
			b.Fatal(err)
		}
	}
}

func newHeartbeatBenchServer(n int) *Server {
	now := time.Now()
	srv := &Server{
		config:      &WSConfig{Addr: "x", HeartbeatTimeSeconds: 60, AuthTimeoutSeconds: 60},
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		OnError:     func(error) {},
		logger:      covDiscardLogger(),
	}
	for i := 0; i < n; i++ {
		c := &Client{ID: int64(i + 1), ConnectTime: now, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, true, false, "", now)}
		c.updateHartBeat()
		srv.clients.Insert(c.ID, c)
	}
	return srv
}

func BenchmarkCheckHeartbeat100(b *testing.B) {
	srv := newHeartbeatBenchServer(100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := srv.CheckHeartbeat(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckHeartbeat1000(b *testing.B) {
	srv := newHeartbeatBenchServer(1000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := srv.CheckHeartbeat(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckHeartbeat10000(b *testing.B) {
	srv := newHeartbeatBenchServer(10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := srv.CheckHeartbeat(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMapRange1000(b *testing.B) {
	m := NewMap[int, int]()
	for i := 0; i < 1000; i++ {
		m.Set(i, i)
	}
	count := 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Range(func(int, int) bool {
			count++
			return true
		})
	}
	_ = count
}

func BenchmarkMapRangeInto1000(b *testing.B) {
	m := NewMap[int, int]()
	for i := 0; i < 1000; i++ {
		m.Set(i, i)
	}
	var buf []mapEntry[int, int]
	count := 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = m.RangeInto(buf, func(int, int) bool {
			count++
			return true
		})
	}
	_ = count
}
