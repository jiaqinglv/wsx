package clientstate

import (
	"sync"
	"testing"
)

func TestOutboxSemantics(t *testing.T) {
	// 零值 nil channel 表示未启用队列。
	var nilOut Outbox[int]
	if nilOut.Enabled() || nilOut.Len() != 0 || nilOut.Cap() != 0 || nilOut.Recv() != nil {
		t.Fatalf("zero Outbox = enabled:%v len:%d cap:%d recv:%v", nilOut.Enabled(), nilOut.Len(), nilOut.Cap(), nilOut.Recv())
	}
	if nilOut.TryEnqueue(1) {
		t.Fatal("nil Outbox TryEnqueue should fail")
	}
	if v, ok := nilOut.TryDequeue(); ok || v != 0 {
		t.Fatalf("nil Outbox TryDequeue = %d,%v", v, ok)
	}

	// NewOutbox(0) 必须是非 nil 无缓冲队列。
	unbuffered := NewOutbox[int](0)
	if !unbuffered.Enabled() || unbuffered.Len() != 0 || unbuffered.Cap() != 0 || unbuffered.Recv() == nil {
		t.Fatalf("unbuffered Outbox = enabled:%v len:%d cap:%d recv:%v", unbuffered.Enabled(), unbuffered.Len(), unbuffered.Cap(), unbuffered.Recv())
	}
	if unbuffered.TryEnqueue(1) {
		t.Fatal("unbuffered Outbox TryEnqueue without receiver should fail")
	}
	if v, ok := unbuffered.TryDequeue(); ok || v != 0 {
		t.Fatalf("empty unbuffered TryDequeue = %d,%v", v, ok)
	}

	// 有界 FIFO 与满/空分支。
	out := NewOutbox[int](2)
	if !out.Enabled() || out.Cap() != 2 || out.Len() != 0 {
		t.Fatalf("bounded Outbox = enabled:%v cap:%d len:%d", out.Enabled(), out.Cap(), out.Len())
	}
	if !out.TryEnqueue(10) || !out.TryEnqueue(20) {
		t.Fatal("bounded TryEnqueue should succeed")
	}
	if out.TryEnqueue(30) {
		t.Fatal("full Outbox TryEnqueue should fail")
	}
	if out.Len() != 2 {
		t.Fatalf("bounded Len = %d, want 2", out.Len())
	}
	if v, ok := out.TryDequeue(); !ok || v != 10 {
		t.Fatalf("first TryDequeue = %d,%v", v, ok)
	}
	if v, ok := out.TryDequeue(); !ok || v != 20 {
		t.Fatalf("second TryDequeue = %d,%v", v, ok)
	}
	if v, ok := out.TryDequeue(); ok || v != 0 {
		t.Fatalf("drained TryDequeue = %d,%v", v, ok)
	}

	// Recv 与 TryEnqueue/TryDequeue 共享同一底层 channel。
	if !out.TryEnqueue(40) {
		t.Fatal("enqueue for Recv failed")
	}
	select {
	case v := <-out.Recv():
		if v != 40 {
			t.Fatalf("Recv got %d, want 40", v)
		}
	default:
		t.Fatal("Recv should see enqueued value")
	}

	// 已关闭 channel：TryDequeue 返回 false；TryEnqueue 保持 panic（不 recover）。
	closed := NewOutbox[int](1)
	close(closed)
	if v, ok := closed.TryDequeue(); ok || v != 0 {
		t.Fatalf("closed TryDequeue = %d,%v", v, ok)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("TryEnqueue on closed Outbox should panic")
			}
		}()
		_ = closed.TryEnqueue(1)
	}()

	// 泛型值原样搬运（不复制/清零 payload 引用）。
	type payload struct{ data []byte }
	p := &payload{data: []byte("payload")}
	ref := NewOutbox[*payload](1)
	if !ref.TryEnqueue(p) {
		t.Fatal("payload enqueue failed")
	}
	got, ok := ref.TryDequeue()
	if !ok || got != p || string(got.data) != "payload" {
		t.Fatalf("payload TryDequeue = %p,%v", got, ok)
	}

	// 并发入队/出队无丢失（容量足够）。
	concurrent := NewOutbox[int](64)
	var wg sync.WaitGroup
	const total = 64
	sum := make(chan int, total)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			if !concurrent.TryEnqueue(v) {
				t.Errorf("concurrent enqueue %d failed", v)
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < total; i++ {
		if v, ok := concurrent.TryDequeue(); ok {
			sum <- v
		}
	}
	close(sum)
	seen := make(map[int]bool, total)
	for v := range sum {
		seen[v] = true
	}
	if len(seen) != total {
		t.Fatalf("concurrent dequeue got %d distinct values, want %d", len(seen), total)
	}
}
