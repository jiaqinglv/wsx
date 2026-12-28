package ws

import (
	"runtime"
	"testing"
	"unsafe"

	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// TestOutboxQueueIdleMemoryEstimate 验证每连接发送队列不再按 capacity 预分配
// outboundMessage 槽位：默认/性能配置下 50k 空闲或低水位连接只占用小缓冲。
func TestOutboxQueueIdleMemoryEstimate(t *testing.T) {
	const (
		sampleQueues = 1000
		capacity     = 1024
		targetConns  = 50000
	)
	msgSize := int(unsafe.Sizeof(outboundMessage{}))
	legacyPerQueue := msgSize * capacity

	runtime.GC()
	var before, idle, oneMsg runtime.MemStats
	runtime.ReadMemStats(&before)
	qs := make([]*clientstate.OutboxQueue[outboundMessage], sampleQueues)
	for i := range qs {
		qs[i] = clientstate.NewOutboxQueue[outboundMessage](capacity)
	}
	runtime.ReadMemStats(&idle)
	idlePerQueue := (idle.TotalAlloc - before.TotalAlloc) / sampleQueues

	for _, q := range qs {
		if !q.TryEnqueue(outboundMessage{messageType: 1}) {
			t.Fatal("enqueue failed")
		}
		if _, ok := q.TryDequeue(); !ok {
			t.Fatal("dequeue failed")
		}
		if q.Len() != 0 || q.Cap() != capacity {
			t.Fatalf("queue Len/Cap = %d/%d, want 0/%d", q.Len(), q.Cap(), capacity)
		}
	}
	runtime.ReadMemStats(&oneMsg)
	touchedPerQueue := (oneMsg.TotalAlloc - idle.TotalAlloc) / sampleQueues

	t.Logf("outboundMessage sizeof=%d B legacy/channel-slot queue=%d B/queue; lazy idle=%d B/queue; lazy after 1 msg=%d B/queue; 50k estimate: legacy=%.1f MiB idle=%.1f MiB touched=%.1f MiB",
		msgSize, legacyPerQueue, idlePerQueue, touchedPerQueue,
		float64(legacyPerQueue)*targetConns/(1024*1024),
		float64(idlePerQueue)*targetConns/(1024*1024),
		float64(touchedPerQueue)*targetConns/(1024*1024))

	if idlePerQueue > 4096 {
		t.Fatalf("idle queue alloc = %d B/queue, want <= 4096 B (must not preallocate capacity slots)", idlePerQueue)
	}
	if touchedPerQueue > 8192 {
		t.Fatalf("touched queue alloc = %d B/queue, want <= 8192 B", touchedPerQueue)
	}
	runtime.KeepAlive(qs)
}
