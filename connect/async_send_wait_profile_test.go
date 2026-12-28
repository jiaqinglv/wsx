package connect

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func waitProfileSendQueueConfig(size int, maxBytes int64) SendQueueConfig {
	return SendQueueConfig{
		Enabled:           true,
		Size:              size,
		MaxQueuedBytes:    maxBytes,
		WriteTimeout:      5 * time.Second,
		CloseDrainTimeout: 5 * time.Second,
		FullPolicy:        SendFullPolicyWait,
		WaitTimeout:       2 * time.Second,
		MaxWaiters:        64,
		MaxWaiterBytes:    4096,
	}
}

// TestClientConnectAsyncWaitSlowReaderBackpressure 用可控写门闩模拟慢网络/慢读消费者：
// worker 阻塞在网络写上，队列被填满后 Wait 发送按 FIFO 挂起；通过 channel 逐帧释放写并断言
// 顺序/统计/预算释放，整个场景无 sleep、有界等待，验证不死锁且关闭后无残留 waiter。
func TestClientConnectAsyncWaitSlowReaderBackpressure(t *testing.T) {
	const (
		queueSize  = 4
		waiters    = 6
		payloadLen = 8
		total      = queueSize + waiters
	)
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  5 * time.Second,
		SendQueue:     waitProfileSendQueueConfig(queueSize, 4096),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)

	for i := 0; i < queueSize; i++ {
		payload := []byte(fmt.Sprintf("frame-%02d", i))
		if len(payload) != payloadLen {
			t.Fatalf("payload len=%d want %d", len(payload), payloadLen)
		}
		if err := c.SendBytes(&payload); err != nil {
			t.Fatalf("prefill %d failed: %v", i, err)
		}
	}
	gate.waitEntered(t)
	waitFor(t, 2*time.Second, func() bool {
		s := c.SendQueueStats()
		return s.InFlight == 1 && s.Queued == queueSize-1 && s.Enqueued == queueSize
	}, "queue did not fill under slow consumer")

	waiterDone := make([]chan error, waiters)
	for i := 0; i < waiters; i++ {
		payload := []byte(fmt.Sprintf("frame-%02d", queueSize+i))
		done := make(chan error, 1)
		waiterDone[i] = done
		go func(done chan error, payload []byte) {
			done <- c.SendBytes(&payload)
		}(done, payload)
		waitFor(t, time.Second, func() bool {
			return c.SendQueueStats().Waiters == i+1
		}, fmt.Sprintf("waiter %d not registered", i))
	}
	stats := c.SendQueueStats()
	if stats.Waiters != waiters || stats.WaiterBytes != int64(waiters*payloadLen) ||
		stats.Queued != queueSize-1 || stats.InFlight != 1 || stats.QueuedBytes != int64((queueSize-1)*payloadLen) ||
		stats.Enqueued != uint64(queueSize) || stats.Rejected != 0 || stats.WaitTimeouts != 0 {
		t.Fatalf("slow-consumer wait stats mismatch: %+v", stats)
	}
	for i, done := range waiterDone {
		select {
		case err := <-done:
			t.Fatalf("waiter %d returned before queue drained: %v", i, err)
		default:
		}
	}

	// 按 channel 节奏逐帧释放网络写：每次只放行一次 Write，并断言写出顺序严格 FIFO。
	for i := 0; i < total; i++ {
		gate.allow(1)
		frame := asyncRecvFrameWithin(t, recv, 2*time.Second, fmt.Sprintf("frame %d not received", i))
		want := fmt.Sprintf("frame-%02d", i)
		if string(frame.data) != want {
			t.Fatalf("frame %d=%q want %q", i, frame.data, want)
		}
	}
	for i, done := range waiterDone {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("waiter %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d did not return after drain", i)
		}
	}
	waitFor(t, 2*time.Second, func() bool {
		s := c.SendQueueStats()
		return s.Waiters == 0 && s.WaiterBytes == 0 && s.Queued == 0 && s.InFlight == 0 &&
			s.QueuedBytes == 0 && s.Enqueued == uint64(total) && s.Written == uint64(total) &&
			s.WaitTimeouts == 0 && s.Rejected == 0
	}, "queue/wait budgets not drained")

	gate.releaseAll()
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	q := c.sendQueue
	q.mu.Lock()
	done := q.workerDone
	leftover := q.count != 0 || q.inFlightCount != 0 || q.queuedBytes != 0 || q.inFlightBytes != 0 ||
		q.waitersHead != nil || q.waiterCount != 0 || q.waiterBytes != 0
	q.mu.Unlock()
	if leftover {
		t.Fatal("queue retained state after slow-consumer drain/close")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("async worker did not exit after close")
	}
}

// TestClientConnectAsyncWaitCancelTimeoutCloseNoLeak 覆盖慢网络阻塞下的 Wait 取消/超时返回与清理：
// 被取消或超时的帧不得写出、不得泄漏 waiter 预算；剩余等待者在放行后按序写出，关闭后 worker 退出。
func TestClientConnectAsyncWaitCancelTimeoutCloseNoLeak(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	cfg := waitProfileSendQueueConfig(1, 64)
	cfg.WaitTimeout = 40 * time.Millisecond
	cfg.MaxWaiters = 4
	cfg.MaxWaiterBytes = 64
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  5 * time.Second,
		SendQueue:     cfg,
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("blocked!")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first SendBytes failed: %v", err)
	}
	gate.waitEntered(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancelled := []byte("cancel!!")
	cancelCh := make(chan error, 1)
	go func() { cancelCh <- c.SendBytesContext(ctx, &cancelled) }()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "cancel waiter not registered")
	cancel()
	select {
	case err := <-cancelCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter err=%v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled waiter did not return")
	}
	waitFor(t, time.Second, func() bool {
		s := c.SendQueueStats()
		return s.Waiters == 0 && s.WaiterBytes == 0 && s.WaitTimeouts == 0
	}, "cancel waiter budget not released")

	timedOut := []byte("timeout!")
	start := time.Now()
	if err := c.SendBytes(&timedOut); !errors.Is(err, ws.ErrSendWaitTimeout) {
		t.Fatalf("timeout waiter err=%v, want ErrSendWaitTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < cfg.WaitTimeout || elapsed > 2*time.Second {
		t.Fatalf("timeout waiter elapsed=%v, want bounded >=%v", elapsed, cfg.WaitTimeout)
	}
	stats := c.SendQueueStats()
	if stats.WaitTimeouts != 1 || stats.Waiters != 0 || stats.WaiterBytes != 0 || stats.Rejected != 0 {
		t.Fatalf("timeout wait stats mismatch: %+v", stats)
	}

	last := []byte("lastframe")
	lastCh := make(chan error, 1)
	go func() { lastCh <- c.SendBytes(&last) }()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "final waiter not registered")
	gate.releaseAll()
	frames, err := asyncBusinessFrames(recv, 2, 2*time.Second)
	if err != nil {
		t.Fatalf("business frames missing: %v", err)
	}
	if string(frames[0]) != "blocked!" || string(frames[1]) != "lastframe" {
		t.Fatalf("unexpected frames written: %q %q", frames[0], frames[1])
	}
	select {
	case err := <-lastCh:
		if err != nil {
			t.Fatalf("final waiter failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("final waiter did not return")
	}
	waitFor(t, 2*time.Second, func() bool {
		s := c.SendQueueStats()
		return s.Waiters == 0 && s.WaiterBytes == 0 && s.Queued == 0 && s.InFlight == 0 &&
			s.Enqueued == 2 && s.Written == 2 && s.WaitTimeouts == 1
	}, "final wait stats not drained")

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	q := c.sendQueue
	q.mu.Lock()
	done := q.workerDone
	leftover := q.count != 0 || q.inFlightCount != 0 || q.queuedBytes != 0 || q.inFlightBytes != 0 ||
		q.waitersHead != nil || q.waiterCount != 0 || q.waiterBytes != 0
	for i := range q.ring {
		if q.ring[i].data != nil {
			leftover = true
		}
	}
	q.mu.Unlock()
	if leftover {
		t.Fatal("queue retained data/waiter references after cancel/timeout close")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("async worker did not exit after close")
	}
}

// newWaitBenchAsyncClient 构造 Wait 模式异步客户端；dialer 可为 nil。
func newWaitBenchAsyncClient(tb testing.TB, wsURL string, dialer *websocket.Dialer, cfg SendQueueConfig) *ClientConnect {
	tb.Helper()
	cfg.Enabled = true
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	if cfg.CloseDrainTimeout == 0 {
		cfg.CloseDrainTimeout = time.Second
	}
	if cfg.FullPolicy == "" {
		cfg.FullPolicy = SendFullPolicyWait
	}
	if cfg.WaitTimeout == 0 {
		cfg.WaitTimeout = 5 * time.Second
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    5 * time.Second,
		ProtocolVersion: "v1",
		Logger:          newBenchLogging(),
		Dialer:          dialer,
		SendQueue:       cfg,
	}, nil)
	if err != nil {
		tb.Fatalf("dial failed: %v", err)
	}
	if err := c.Start(); err != nil {
		tb.Fatalf("Start failed: %v", err)
	}
	return c
}

// BenchmarkClientConnectAsyncSendWaitEnqueueWorker 测量 Wait 模式正常消费者下端到端发送吞吐与分配。
func BenchmarkClientConnectAsyncSendWaitEnqueueWorker(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	cfg := waitProfileSendQueueConfig(64, 1<<20)
	cfg.MaxWaiterBytes = 1 << 20
	cfg.WaitTimeout = 5 * time.Second
	c := newWaitBenchAsyncClient(b, wsURL, nil, cfg)
	defer func() {
		if err := c.Close(); err != nil {
			b.Fatalf("Close failed: %v", err)
		}
	}()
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

// BenchmarkClientConnectAsyncSendWaitSlowConsumer 以写门闩模拟慢网络/慢读消费者：
// 预填满队列后每次发送都进入 Wait 背压，consumer 通过 channel 逐次放行写，测量等待/授权路径。
func BenchmarkClientConnectAsyncSendWaitSlowConsumer(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	var gate *asyncWriteGateConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			gate = newAsyncWriteGateConn(raw)
			return gate, nil
		},
	}
	const queueSize = 8
	cfg := waitProfileSendQueueConfig(queueSize, 1<<20)
	cfg.MaxWaiterBytes = 1 << 20
	cfg.WaitTimeout = 5 * time.Second
	c := newWaitBenchAsyncClient(b, wsURL, dialer, cfg)
	if gate == nil {
		b.Fatal("dialer gate not initialized")
	}
	gate.armed.Store(true)
	payload := []byte("slow-payload-0000")
	for i := 0; i < queueSize; i++ {
		if err := c.SendBytes(&payload); err != nil {
			b.Fatalf("prefill %d failed: %v", i, err)
		}
	}

	stop := make(chan struct{})
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			select {
			case <-stop:
				return
			case <-gate.entered:
				select {
				case <-stop:
					return
				case gate.proceed <- struct{}{}:
				}
			}
		}
	}()

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.SendBytes(&payload); err != nil {
			b.Fatalf("SendBytes failed: %v", err)
		}
	}
	b.StopTimer()
	close(stop)
	<-consumerDone
	gate.releaseAll()
	if err := c.Close(); err != nil {
		b.Fatalf("Close failed: %v", err)
	}
}

// waitFullQueueBenchClient 构造无 worker 的满队列手动客户端，用于稳定测量 Wait 超时/取消返回路径。
func waitFullQueueBenchClient(b *testing.B, waitTimeout time.Duration) *ClientConnect {
	b.Helper()
	q := newSendQueue(SendQueueConfig{
		Enabled:           true,
		Size:              1,
		MaxQueuedBytes:    1024,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
		FullPolicy:        SendFullPolicyWait,
		WaitTimeout:       waitTimeout,
		MaxWaiters:        64,
		MaxWaiterBytes:    1024,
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
	if err := c.enqueueAsyncData(websocket.BinaryMessage, []byte("full")); err != nil {
		b.Fatalf("prefill failed: %v", err)
	}
	return c
}

// waitCancelOnWaitContext 在预检（Err/Done 各一次）后、进入 waitForGrant 捕获 Done 时立即取消，
// 无需 sleep 或额外 goroutine 即可稳定压测 Wait 取消返回路径。
type waitCancelOnWaitContext struct {
	done  chan struct{}
	calls atomic.Int32
}

func newWaitCancelOnWaitContext() *waitCancelOnWaitContext {
	return &waitCancelOnWaitContext{done: make(chan struct{})}
}

func (c *waitCancelOnWaitContext) reset() {
	c.done = make(chan struct{})
	c.calls.Store(0)
}

func (c *waitCancelOnWaitContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *waitCancelOnWaitContext) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.done)
	}
	return c.done
}
func (c *waitCancelOnWaitContext) Err() error {
	if c.calls.Load() >= 2 {
		return context.Canceled
	}
	return nil
}
func (c *waitCancelOnWaitContext) Value(any) any { return nil }

// BenchmarkClientConnectAsyncSendWaitCancel 测量 Wait 模式下等待被 ctx 取消时的返回吞吐与分配。
func BenchmarkClientConnectAsyncSendWaitCancel(b *testing.B) {
	c := waitFullQueueBenchClient(b, 5*time.Second)
	ctx := newWaitCancelOnWaitContext()
	payload := []byte("next")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx.reset()
		if err := c.enqueueAsyncDataContext(ctx, websocket.BinaryMessage, payload); !errors.Is(err, context.Canceled) {
			b.Fatalf("expected context.Canceled, got %v", err)
		}
	}
}

// BenchmarkClientConnectAsyncSendWaitTimeout 测量 Wait 模式 WaitTimeout（1ms 下限）到期返回路径。
func BenchmarkClientConnectAsyncSendWaitTimeout(b *testing.B) {
	c := waitFullQueueBenchClient(b, time.Millisecond)
	payload := []byte("next")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.enqueueAsyncData(websocket.BinaryMessage, payload); !errors.Is(err, ws.ErrSendWaitTimeout) {
			b.Fatalf("expected ErrSendWaitTimeout, got %v", err)
		}
	}
}
