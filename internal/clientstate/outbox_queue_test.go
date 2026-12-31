package clientstate

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOutboxQueueZeroValueAndNil(t *testing.T) {
	var zero OutboxQueue[int]
	if zero.Enabled() || zero.Len() != 0 || zero.Cap() != 0 || zero.Recv() != nil || zero.Closed() {
		t.Fatalf("zero OutboxQueue = enabled:%v len:%d cap:%d recv:%v closed:%v",
			zero.Enabled(), zero.Len(), zero.Cap(), zero.Recv(), zero.Closed())
	}
	if zero.TryEnqueue(1) {
		t.Fatal("zero OutboxQueue TryEnqueue should fail")
	}
	if v, ok := zero.TryDequeue(); ok || v != 0 {
		t.Fatalf("zero OutboxQueue TryDequeue = %d,%v", v, ok)
	}
	zero.Close()
	zero.Close()
	if zero.Closed() {
		t.Fatal("zero OutboxQueue Close should be a no-op")
	}

	var nilQueue *OutboxQueue[int]
	if nilQueue.Enabled() || nilQueue.Len() != 0 || nilQueue.Cap() != 0 || nilQueue.Recv() != nil || nilQueue.Closed() {
		t.Fatalf("nil OutboxQueue = enabled:%v len:%d cap:%d recv:%v closed:%v",
			nilQueue.Enabled(), nilQueue.Len(), nilQueue.Cap(), nilQueue.Recv(), nilQueue.Closed())
	}
	if nilQueue.TryEnqueue(1) {
		t.Fatal("nil OutboxQueue TryEnqueue should fail")
	}
	if v, ok := nilQueue.TryDequeue(); ok || v != 0 {
		t.Fatalf("nil OutboxQueue TryDequeue = %d,%v", v, ok)
	}
	nilQueue.Close()
	if nilQueue.Closed() {
		t.Fatal("nil OutboxQueue Closed should be false")
	}
}

func TestOutboxQueueBoundedFIFOAndRecv(t *testing.T) {
	q := NewOutboxQueue[int](2)
	if !q.Enabled() || q.Len() != 0 || q.Cap() != 2 || q.Recv() == nil || q.Closed() {
		t.Fatalf("bounded OutboxQueue = enabled:%v len:%d cap:%d recv:%v closed:%v",
			q.Enabled(), q.Len(), q.Cap(), q.Recv(), q.Closed())
	}
	if !q.TryEnqueue(10) || !q.TryEnqueue(20) {
		t.Fatal("bounded TryEnqueue should succeed")
	}
	if q.TryEnqueue(30) {
		t.Fatal("full OutboxQueue TryEnqueue should fail")
	}
	if q.Len() != 2 {
		t.Fatalf("bounded Len = %d, want 2", q.Len())
	}
	if v, ok := q.TryDequeue(); !ok || v != 10 {
		t.Fatalf("first TryDequeue = %d,%v", v, ok)
	}
	if v, ok := q.TryDequeue(); !ok || v != 20 {
		t.Fatalf("second TryDequeue = %d,%v", v, ok)
	}
	if v, ok := q.TryDequeue(); ok || v != 0 {
		t.Fatalf("drained TryDequeue = %d,%v", v, ok)
	}

	// Recv 与入队共享同一底层 channel，可被 select 消费。
	if !q.TryEnqueue(40) {
		t.Fatal("enqueue for Recv failed")
	}
	select {
	case v := <-q.Recv():
		if v != 40 {
			t.Fatalf("Recv got %d, want 40", v)
		}
	default:
		t.Fatal("Recv should see enqueued value")
	}
}

func TestOutboxQueueUnbuffered(t *testing.T) {
	q := NewOutboxQueue[int](0)
	if !q.Enabled() || q.Cap() != 0 || q.Len() != 0 {
		t.Fatalf("unbuffered OutboxQueue = enabled:%v cap:%d len:%d", q.Enabled(), q.Cap(), q.Len())
	}
	if q.TryEnqueue(1) {
		t.Fatal("unbuffered TryEnqueue without receiver should fail")
	}
	if v, ok := q.TryDequeue(); ok || v != 0 {
		t.Fatalf("empty unbuffered TryDequeue = %d,%v", v, ok)
	}
	q.Close()
	if !q.Closed() || q.Closed() == false {
		t.Fatal("unbuffered Close should mark closed")
	}
}

func TestOutboxQueueCloseSemantics(t *testing.T) {
	q := NewOutboxQueue[int](3)
	if !q.TryEnqueue(1) || !q.TryEnqueue(2) {
		t.Fatal("enqueue before close failed")
	}
	q.Close()
	if !q.Closed() {
		t.Fatal("queue should be closed")
	}
	if q.Len() != 0 {
		t.Fatalf("closed OutboxQueue Len = %d, want 0", q.Len())
	}
	if q.TryEnqueue(3) {
		t.Fatal("TryEnqueue on closed queue should return false without panic")
	}
	if v, ok := q.TryDequeue(); ok || v != 0 {
		t.Fatalf("closed TryDequeue = %d,%v, want 0,false", v, ok)
	}
	select {
	case v, ok := <-q.Recv():
		if ok || v != 0 {
			t.Fatalf("closed Recv = %d,%v, want 0,false", v, ok)
		}
	default:
		t.Fatal("closed Recv channel should be closed and ready")
	}
	// 重复关闭幂等。
	q.Close()
	q.Close()
	if !q.Closed() {
		t.Fatal("queue should remain closed")
	}

	// 空队列关闭同样安全。
	empty := NewOutboxQueue[int](1)
	empty.Close()
	if !empty.Closed() {
		t.Fatal("empty queue should close")
	}
}

func TestOutboxQueueRecvUnblocksOnClose(t *testing.T) {
	q := NewOutboxQueue[int](1)
	result := make(chan struct {
		v  int
		ok bool
	}, 1)
	go func() {
		v, ok := <-q.Recv()
		result <- struct {
			v  int
			ok bool
		}{v, ok}
	}()
	q.Close()
	select {
	case got := <-result:
		if got.ok || got.v != 0 {
			t.Fatalf("Recv after close = %d,%v, want 0,false", got.v, got.ok)
		}
	case <-time.After(time.Second):
		t.Fatal("Recv did not unblock after Close")
	}
}

func TestOutboxQueueConcurrentProducersConsumersClose(t *testing.T) {
	q := NewOutboxQueue[int](8)
	const (
		producers    = 8
		consumers    = 4
		perProducer  = 200
		closeWorkers = 4
	)
	var (
		wg       sync.WaitGroup
		enqueued atomic.Int64
		consumed atomic.Int64
	)
	start := make(chan struct{})

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			<-start
			for i := 0; i < perProducer; i++ {
				if q.TryEnqueue(base + i) {
					enqueued.Add(1)
				}
				runtime.Gosched()
			}
		}(p * perProducer)
	}
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				if _, ok := q.TryDequeue(); ok {
					consumed.Add(1)
					continue
				}
				if q.Closed() {
					return
				}
				select {
				case _, ok := <-q.Recv():
					if ok {
						consumed.Add(1)
						continue
					}
					return
				default:
					runtime.Gosched()
				}
			}
		}()
	}
	for c := 0; c < closeWorkers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 20; i++ {
				runtime.Gosched()
			}
			q.Close()
		}()
	}
	close(start)
	wg.Wait()

	if !q.Closed() {
		t.Fatal("queue should be closed after concurrent close")
	}
	if q.Len() != 0 {
		t.Fatalf("closed queue Len = %d, want 0", q.Len())
	}
	if consumed.Load() > enqueued.Load() {
		t.Fatalf("consumed %d > enqueued %d", consumed.Load(), enqueued.Load())
	}
	if q.TryEnqueue(1) {
		t.Fatal("TryEnqueue after concurrent close should return false")
	}
	if v, ok := q.TryDequeue(); ok || v != 0 {
		t.Fatalf("TryDequeue after concurrent close = %d,%v", v, ok)
	}
	select {
	case v, ok := <-q.Recv():
		if ok || v != 0 {
			t.Fatalf("Recv after concurrent close = %d,%v", v, ok)
		}
	default:
		t.Fatal("Recv channel should be closed")
	}
}

func TestOutboxQueueDrainAndCloseAndDrain(t *testing.T) {
	var zero OutboxQueue[int]
	if zero.Drain() != nil || zero.CloseAndDrain() != nil {
		t.Fatal("zero queue Drain/CloseAndDrain should be nil")
	}
	var nilQueue *OutboxQueue[int]
	if nilQueue.Drain() != nil || nilQueue.CloseAndDrain() != nil {
		t.Fatal("nil queue Drain/CloseAndDrain should be nil")
	}

	q := NewOutboxQueue[int](3)
	if got := q.Drain(); got != nil {
		t.Fatalf("empty Drain = %v, want nil", got)
	}
	if !q.TryEnqueue(1) || !q.TryEnqueue(2) || !q.TryEnqueue(3) {
		t.Fatal("enqueue failed")
	}
	drained := q.Drain()
	if len(drained) != 3 || drained[0] != 1 || drained[1] != 2 || drained[2] != 3 {
		t.Fatalf("Drain = %v, want [1 2 3]", drained)
	}
	if q.Closed() || q.Len() != 0 || !q.TryEnqueue(4) {
		t.Fatal("Drain must keep queue open and empty")
	}
	closedDrained := q.CloseAndDrain()
	if len(closedDrained) != 1 || closedDrained[0] != 4 {
		t.Fatalf("CloseAndDrain = %v, want [4]", closedDrained)
	}
	if !q.Closed() || q.Len() != 0 {
		t.Fatal("CloseAndDrain must close and clear queue")
	}
	if got := q.CloseAndDrain(); got != nil {
		t.Fatalf("second CloseAndDrain = %v, want nil", got)
	}
	if got := q.Drain(); got != nil {
		t.Fatalf("Drain after close = %v, want nil", got)
	}

	empty := NewOutboxQueue[int](1)
	if got := empty.CloseAndDrain(); got != nil {
		t.Fatalf("empty CloseAndDrain = %v, want nil", got)
	}
	if !empty.Closed() {
		t.Fatal("empty CloseAndDrain must close queue")
	}
}

func TestOutboxQueueRingGrowthWrapAndShrink(t *testing.T) {
	q := NewOutboxQueue[int](8)
	for i := 0; i < 8; i++ {
		if !q.TryEnqueue(i) {
			t.Fatalf("enqueue %d failed", i)
		}
	}
	if q.TryEnqueue(99) {
		t.Fatal("queue beyond capacity should fail")
	}
	// 交错出队/入队制造环回绕并保持 FIFO。
	for i := 0; i < 4; i++ {
		v, ok := q.TryDequeue()
		if !ok || v != i {
			t.Fatalf("dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	for i := 8; i < 12; i++ {
		if !q.TryEnqueue(i) {
			t.Fatalf("wrap enqueue %d failed", i)
		}
	}
	for i := 4; i < 12; i++ {
		v, ok := q.TryDequeue()
		if !ok || v != i {
			t.Fatalf("wrap dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("Len after drain = %d, want 0", q.Len())
	}
}

func TestOutboxQueueRecvMigratesRingFIFO(t *testing.T) {
	q := NewOutboxQueue[int](4)
	if !q.TryEnqueue(1) || !q.TryEnqueue(2) {
		t.Fatal("ring enqueue failed")
	}
	recv := q.Recv()
	if recv != q.Recv() {
		t.Fatal("Recv should return the same underlying channel")
	}
	for _, want := range []int{1, 2} {
		v, ok := <-recv
		if !ok || v != want {
			t.Fatalf("migrated Recv = %d,%v, want %d,true", v, ok, want)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("Len after migration drain = %d, want 0", q.Len())
	}
	if !q.TryEnqueue(3) {
		t.Fatal("channel-mode enqueue failed")
	}
	if v, ok := q.TryDequeue(); !ok || v != 3 {
		t.Fatalf("channel-mode TryDequeue = %d,%v, want 3,true", v, ok)
	}
}

func TestOutboxQueueWaitNotifiesAndCloses(t *testing.T) {
	var zero OutboxQueue[int]
	if zero.Wait() != nil {
		t.Fatal("zero Wait should be nil")
	}
	var nilQueue *OutboxQueue[int]
	if nilQueue.Wait() != nil {
		t.Fatal("nil Wait should be nil")
	}
	q := NewOutboxQueue[int](2)
	wait := q.Wait()
	if wait == nil || wait != q.Wait() {
		t.Fatal("Wait should return a stable non-nil channel")
	}
	if !q.TryEnqueue(7) {
		t.Fatal("enqueue failed")
	}
	select {
	case <-wait:
	case <-time.After(time.Second):
		t.Fatal("Wait did not notify on enqueue")
	}
	if v, ok := q.TryDequeue(); !ok || v != 7 {
		t.Fatalf("TryDequeue = %d,%v, want 7,true", v, ok)
	}
	// 队列已有元素时首次 Wait 应立即就绪。
	if !q.TryEnqueue(8) {
		t.Fatal("enqueue 8 failed")
	}
	already := NewOutboxQueue[int](2)
	if !already.TryEnqueue(1) {
		t.Fatal("already enqueue failed")
	}
	select {
	case <-already.Wait():
	case <-time.After(time.Second):
		t.Fatal("Wait should be ready when queue already non-empty")
	}
	q.Close()
	select {
	case _, ok := <-wait:
		if ok {
			t.Fatal("Wait channel should be closed after Close")
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not unblock on Close")
	}
	if q.Wait() != wait {
		t.Fatal("Wait after Close should return same closed channel")
	}
	// 关闭后新建 Wait 也应立即返回已关闭 channel。
	closedWait := NewOutboxQueue[int](1)
	closedWait.Close()
	select {
	case _, ok := <-closedWait.Wait():
		if ok {
			t.Fatal("closed queue Wait channel should be closed")
		}
	default:
		t.Fatal("closed queue Wait should be ready")
	}
}

func TestOutboxQueueLowWatermarkShrink(t *testing.T) {
	// 覆盖回绕状态下低水位压缩（第一段来自缓冲末尾、第二段来自开头）。
	q := NewOutboxQueue[int](64)
	for i := 0; i < 64; i++ {
		if !q.TryEnqueue(i) {
			t.Fatalf("initial enqueue %d failed", i)
		}
	}
	for i := 0; i < 10; i++ {
		if v, ok := q.TryDequeue(); !ok || v != i {
			t.Fatalf("initial dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	for i := 64; i < 74; i++ {
		if !q.TryEnqueue(i) {
			t.Fatalf("wrap enqueue %d failed", i)
		}
	}
	if q.Len() != 64 || len(q.buf) != 64 {
		t.Fatalf("full queue len=%d bufCap=%d, want 64/64", q.Len(), len(q.buf))
	}
	// 出队到 len/4=16，触发低水位压缩；此时环跨越缓冲区末尾。
	for i := 10; i < 58; i++ {
		if v, ok := q.TryDequeue(); !ok || v != i {
			t.Fatalf("wrap dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	if q.Len() != 16 {
		t.Fatalf("Len after low-watermark dequeue = %d, want 16", q.Len())
	}
	if len(q.buf) != 16 || q.head != 0 {
		t.Fatalf("low-watermark shrink bufCap=%d head=%d, want 16/0", len(q.buf), q.head)
	}
	for i := 58; i < 74; i++ {
		if v, ok := q.TryDequeue(); !ok || v != i {
			t.Fatalf("post-shrink dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}

	// 小剩余元素压缩到 outboxMinRingCap（不进入放大循环）。
	small := NewOutboxQueue[int](17)
	for i := 0; i < 17; i++ {
		if !small.TryEnqueue(i) {
			t.Fatalf("small enqueue %d failed", i)
		}
	}
	for i := 0; i < 13; i++ {
		if v, ok := small.TryDequeue(); !ok || v != i {
			t.Fatalf("small dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	if small.Len() != 4 || len(small.buf) != outboxMinRingCap || small.head != 0 {
		t.Fatalf("small shrink len=%d bufCap=%d head=%d, want 4/%d/0",
			small.Len(), len(small.buf), small.head, outboxMinRingCap)
	}
	for i := 13; i < 17; i++ {
		if v, ok := small.TryDequeue(); !ok || v != i {
			t.Fatalf("small post-shrink dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	if small.grown || small.buf != nil {
		t.Fatalf("emptied grown queue should release buf: grown=%v bufCap=%d", small.grown, len(small.buf))
	}

	// 环绕满环扩容：growth 复制需要拼接尾部与头部两段。
	wrapGrow := NewOutboxQueue[int](32)
	for i := 0; i < 8; i++ {
		if !wrapGrow.TryEnqueue(i) {
			t.Fatalf("wrap-grow enqueue %d failed", i)
		}
	}
	for i := 0; i < 4; i++ {
		if v, ok := wrapGrow.TryDequeue(); !ok || v != i {
			t.Fatalf("wrap-grow dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
	for i := 8; i < 17; i++ {
		if !wrapGrow.TryEnqueue(i) {
			t.Fatalf("wrap-grow enqueue %d failed", i)
		}
	}
	if len(wrapGrow.buf) != 16 || wrapGrow.head != 0 {
		t.Fatalf("wrap-grow bufCap=%d head=%d, want 16/0", len(wrapGrow.buf), wrapGrow.head)
	}
	for i := 4; i < 17; i++ {
		if v, ok := wrapGrow.TryDequeue(); !ok || v != i {
			t.Fatalf("wrap-grow post dequeue = %d,%v, want %d,true", v, ok, i)
		}
	}
}

func TestOutboxQueueConcurrentCapAndRecv(t *testing.T) {
	q := NewOutboxQueue[int](4)
	if !q.TryEnqueue(1) {
		t.Fatal("enqueue failed")
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if q.Cap() != 4 || q.Len() < 0 {
				t.Errorf("unexpected snapshot cap=%d len=%d", q.Cap(), q.Len())
				return
			}
			runtime.Gosched()
		}
	}()
	ch := q.Recv()
	if v, ok := <-ch; !ok || v != 1 {
		t.Fatalf("Recv = %d,%v, want 1,true", v, ok)
	}
	wg.Wait()
	if q.Cap() != 4 {
		t.Fatalf("Cap after migration = %d, want 4", q.Cap())
	}
}

func TestOutboxQueueLazyIdleAllocation(t *testing.T) {
	const (
		queues   = 500
		capLimit = 1024
	)
	type msg struct{ data [88]byte }
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	qs := make([]*OutboxQueue[msg], queues)
	for i := range qs {
		qs[i] = NewOutboxQueue[msg](capLimit)
	}
	runtime.ReadMemStats(&after)
	perQueue := (after.TotalAlloc - before.TotalAlloc) / queues
	if perQueue > 4096 {
		t.Fatalf("idle queue alloc = %d B/queue (cap=%d), want <= 4096 B (no capacity preallocation)", perQueue, capLimit)
	}
	// 入队/出队一条消息后仍保持小缓冲，且语义正常。
	if !qs[0].TryEnqueue(msg{}) {
		t.Fatal("enqueue failed")
	}
	if _, ok := qs[0].TryDequeue(); !ok {
		t.Fatal("dequeue failed")
	}
	runtime.KeepAlive(qs)
}
