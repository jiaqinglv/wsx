package connect

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

// p0cdr 前缀用于本文件的 timer/deadline 与 close-drain / wait-timeout 竞态测试辅助，
// 避免与其他 P0 测试符号冲突。

func p0cdrQueueConfig(size int, maxBytes int64, writeTimeout, drainTimeout, waitTimeout time.Duration, policy SendFullPolicy) SendQueueConfig {
	return SendQueueConfig{
		Enabled:           true,
		Size:              size,
		MaxQueuedBytes:    maxBytes,
		WriteTimeout:      writeTimeout,
		CloseDrainTimeout: drainTimeout,
		FullPolicy:        policy,
		WaitTimeout:       waitTimeout,
		MaxWaiters:        16,
		MaxWaiterBytes:    maxBytes,
	}
}

type p0cdrCloseProbe struct {
	onCloseCalls           atomic.Int32
	workerDoneAtOnClose    atomic.Bool
	closeCompleteAtOnClose atomic.Bool
	sawWorkerDone          atomic.Bool
}

func p0cdrInstallCloseProbe(c *ClientConnect) *p0cdrCloseProbe {
	p := &p0cdrCloseProbe{}
	q := c.sendQueue
	c.OnClose = func(int64, string) error {
		p.onCloseCalls.Add(1)
		if c.closeComplete() {
			p.closeCompleteAtOnClose.Store(true)
		}
		q.mu.Lock()
		done := q.workerDone
		q.mu.Unlock()
		if done != nil {
			p.sawWorkerDone.Store(true)
			select {
			case <-done:
				p.workerDoneAtOnClose.Store(true)
			default:
			}
		}
		return nil
	}
	return p
}

func p0cdrWaitUntil(deadline time.Time) {
	if d := time.Until(deadline); d > 0 {
		timer := time.NewTimer(d)
		<-timer.C
		timer.Stop()
	}
}

func p0cdrWaitPast(deadline time.Time) {
	p0cdrWaitUntil(deadline)
	for time.Now().Before(deadline) {
		runtime.Gosched()
	}
}

func p0cdrWaitClosing(t *testing.T, c *ClientConnect) time.Time {
	t.Helper()
	q := c.sendQueue
	var deadline time.Time
	waitFor(t, 2*time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		if !q.closing {
			return false
		}
		deadline = q.drainDeadline
		return true
	}, "close did not install closing latch")
	if deadline.IsZero() {
		t.Fatal("closing latch installed without drain deadline")
	}
	return deadline
}

func p0cdrRecvError(t *testing.T, ch <-chan error, msg string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
		return nil
	}
}

func p0cdrWaitCloseResult(t *testing.T, ch <-chan error, started time.Time, max time.Duration) error {
	t.Helper()
	err := p0cdrRecvError(t, ch, "Close did not return")
	if elapsed := time.Since(started); elapsed > max {
		t.Fatalf("Close exceeded bounded wait: %v > %v (err=%v)", elapsed, max, err)
	}
	return err
}

func p0cdrWaitDrained(t *testing.T, c *ClientConnect) {
	t.Helper()
	waitFor(t, 3*time.Second, func() bool {
		if !c.closeComplete() {
			return false
		}
		c.asyncErrMu.Lock()
		errDrained := c.asyncErrCount == 0 && !c.asyncErrRunning
		c.asyncErrMu.Unlock()
		c.asyncLogMu.Lock()
		logDrained := c.asyncLogCount == 0 && !c.asyncLogRunning
		c.asyncLogMu.Unlock()
		q := c.sendQueue
		q.mu.Lock()
		done := q.workerDone
		clean := q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0 &&
			q.waiterCount == 0 && q.waiterBytes == 0 && q.waitersHead == nil && q.waitersTail == nil
		q.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			default:
				return false
			}
		}
		return errDrained && logDrained && clean
	}, "client close/drain did not converge")
}

func p0cdrAssertBudgetsDrained(t *testing.T, c *ClientConnect) {
	t.Helper()
	stats := c.SendQueueStats()
	if stats.Queued != 0 || stats.InFlight != 0 || stats.QueuedBytes != 0 || stats.Waiters != 0 || stats.WaiterBytes != 0 {
		t.Fatalf("queue budgets not drained: %+v", stats)
	}
	q := c.sendQueue
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.count != 0 || q.inFlightCount != 0 || q.queuedBytes != 0 || q.inFlightBytes != 0 ||
		q.waiterCount != 0 || q.waiterBytes != 0 || q.waitersHead != nil || q.waitersTail != nil {
		t.Fatalf("internal queue budgets not drained: count=%d inflight=%d qbytes=%d ibytes=%d waiters=%d wbytes=%d",
			q.count, q.inFlightCount, q.queuedBytes, q.inFlightBytes, q.waiterCount, q.waiterBytes)
	}
}

func p0cdrAssertCloseProbe(t *testing.T, c *ClientConnect, p *p0cdrCloseProbe) {
	t.Helper()
	p0cdrWaitDrained(t, c)
	if got := p.onCloseCalls.Load(); got != 1 {
		t.Fatalf("OnClose calls=%d, want 1", got)
	}
	if !p.sawWorkerDone.Load() {
		t.Fatal("OnClose fired before workerDone channel existed")
	}
	if !p.workerDoneAtOnClose.Load() {
		t.Fatal("OnClose fired before worker exited")
	}
	if p.closeCompleteAtOnClose.Load() {
		t.Fatal("closeDone closed before OnClose completed")
	}
	if !c.closeComplete() {
		t.Fatal("closeDone not closed after Close returned")
	}
	if _, status := c.getConn(); status != ws.CLOSED {
		t.Fatalf("status=%v, want CLOSED", status)
	}
	p0cdrAssertBudgetsDrained(t, c)
}

func p0cdrRunDrainRaceRound(t *testing.T, ts *testWSServer, recv chan asyncRecvFrame, drain time.Duration, mode string, offset time.Duration) {
	t.Helper()
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     p0cdrQueueConfig(2, 256, 2*time.Second, drain, 2*time.Second, SendFullPolicyWait),
	})
	probe := p0cdrInstallCloseProbe(c)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)

	var inflightCalls, queuedCalls, waiterOwnedCalls atomic.Int32
	if err := c.SendBytesOwned([]byte("p0cdr-inflight"), func() { inflightCalls.Add(1) }); err != nil {
		t.Fatalf("in-flight owned send: %v", err)
	}
	gate.waitEntered(t)
	if err := c.SendBytesOwned([]byte("p0cdr-queued"), func() { queuedCalls.Add(1) }); err != nil {
		t.Fatalf("queued owned send: %v", err)
	}
	waiterOwnedRes := make(chan error, 1)
	go func() {
		waiterOwnedRes <- c.SendBytesOwned([]byte("p0cdr-waiter"), func() { waiterOwnedCalls.Add(1) })
	}()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "owned waiter not registered")
	waiterPlainRes := make(chan error, 1)
	go func() {
		payload := []byte("p0cdr-plain")
		waiterPlainRes <- c.SendBytes(&payload)
	}()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 2 }, "plain waiter not registered")
	if inflightCalls.Load() != 0 || queuedCalls.Load() != 0 || waiterOwnedCalls.Load() != 0 {
		t.Fatal("owned callbacks fired before writer/close settlement")
	}

	closeRes := make(chan error, 1)
	closeStart := time.Now()
	go func() { closeRes <- c.Close() }()
	deadline := p0cdrWaitClosing(t, c)
	switch mode {
	case "immediate":
		gate.releaseAll()
	case "race":
		target := deadline.Add(offset)
		go func() {
			if offset > 0 {
				p0cdrWaitPast(target)
			} else {
				p0cdrWaitUntil(target)
			}
			gate.releaseAll()
		}()
	default:
		t.Fatalf("unknown mode %q", mode)
	}

	err := p0cdrWaitCloseResult(t, closeRes, closeStart, time.Second)
	if mode == "immediate" {
		if err != nil {
			t.Fatalf("Close before deadline err=%v, want nil", err)
		}
	} else if err != nil && !errors.Is(err, ws.ErrCloseTimeout) {
		t.Fatalf("Close race err=%v, want nil or ErrCloseTimeout", err)
	}
	if errW := p0cdrRecvError(t, waiterOwnedRes, "owned waiter did not resolve"); !errors.Is(errW, ws.ErrClientClosed) {
		t.Fatalf("owned waiter err=%v, want ErrClientClosed", errW)
	}
	if errW := p0cdrRecvError(t, waiterPlainRes, "plain waiter did not resolve"); !errors.Is(errW, ws.ErrClientClosed) {
		t.Fatalf("plain waiter err=%v, want ErrClientClosed", errW)
	}
	waitFor(t, time.Second, func() bool {
		return inflightCalls.Load() == 1 && queuedCalls.Load() == 1 && waiterOwnedCalls.Load() == 1
	}, "owned callbacks not settled exactly once")
	p0cdrAssertCloseProbe(t, c, probe)
	if inflightCalls.Load() != 1 || queuedCalls.Load() != 1 || waiterOwnedCalls.Load() != 1 {
		t.Fatalf("owned callback calls inflight=%d queued=%d waiter=%d, want 1 each",
			inflightCalls.Load(), queuedCalls.Load(), waiterOwnedCalls.Load())
	}
}

func TestP0CloseDrainRaceDeadlineVsWriterCompletion(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	baseline := runtime.NumGoroutine()
	defer func() {
		waitFor(t, 3*time.Second, func() bool {
			return runtime.NumGoroutine() <= baseline+4
		}, "close/drain race goroutine leak")
	}()

	t.Run("writer completes before deadline", func(t *testing.T) {
		p0cdrRunDrainRaceRound(t, ts, recv, 200*time.Millisecond, "immediate", 0)
	})

	t.Run("writer completion races deadline", func(t *testing.T) {
		offsets := []time.Duration{-6 * time.Millisecond, 0, 4 * time.Millisecond}
		for round := 0; round < 3; round++ {
			for _, off := range offsets {
				off := off
				p0cdrRunDrainRaceRound(t, ts, recv, 20*time.Millisecond, "race", off)
			}
		}
	})
}

type p0cdrWaiterOutcome struct {
	calls  atomic.Int32
	result chan error
	ctx    context.Context
	cancel context.CancelFunc
}

func p0cdrRunWaitTimeoutRaceRound(t *testing.T, ts *testWSServer, recv chan asyncRecvFrame, waitTimeout time.Duration, releaseAt time.Duration) {
	t.Helper()
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     p0cdrQueueConfig(1, 256, 2*time.Second, time.Second, waitTimeout, SendFullPolicyWait),
	})
	probe := p0cdrInstallCloseProbe(c)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("p0cdr-first")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send: %v", err)
	}
	gate.waitEntered(t)

	const waiterCount = 4
	outcomes := make([]*p0cdrWaiterOutcome, waiterCount)
	for i := 0; i < waiterCount; i++ {
		out := &p0cdrWaiterOutcome{result: make(chan error, 1)}
		outcomes[i] = out
		payload := []byte(fmt.Sprintf("p0cdr-w%d", i))
		go func() {
			out.result <- c.SendBytesOwned(payload, func() { out.calls.Add(1) })
		}()
	}
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == waiterCount }, "waiters not registered")
	registeredAt := time.Now()
	go func() {
		p0cdrWaitUntil(registeredAt.Add(releaseAt))
		gate.releaseAll()
	}()

	granted := 0
	timedOut := 0
	for _, out := range outcomes {
		err := p0cdrRecvError(t, out.result, "waiter did not settle")
		switch {
		case err == nil:
			granted++
		case errors.Is(err, ws.ErrSendWaitTimeout):
			timedOut++
		default:
			t.Fatalf("waiter err=%v, want nil or ErrSendWaitTimeout", err)
		}
	}
	if granted+timedOut != waiterCount {
		t.Fatalf("settled=%d, want %d", granted+timedOut, waiterCount)
	}
	waitFor(t, 2*time.Second, func() bool {
		stats := c.SendQueueStats()
		return stats.Queued == 0 && stats.InFlight == 0 && stats.Waiters == 0 &&
			stats.Enqueued == uint64(1+granted) && stats.Written == uint64(1+granted) &&
			stats.WaitTimeouts == uint64(timedOut)
	}, "wait timeout race stats mismatch")
	for i, out := range outcomes {
		if got := out.calls.Load(); got != 1 {
			t.Fatalf("waiter %d callback calls=%d, want 1", i, got)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p0cdrAssertCloseProbe(t, c, probe)
}

func p0cdrRunCtxCancelRaceRound(t *testing.T, ts *testWSServer, recv chan asyncRecvFrame) {
	t.Helper()
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     p0cdrQueueConfig(1, 256, 2*time.Second, time.Second, 2*time.Second, SendFullPolicyWait),
	})
	probe := p0cdrInstallCloseProbe(c)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("p0cdr-first-ctx")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send: %v", err)
	}
	gate.waitEntered(t)

	const waiterCount = 4
	outcomes := make([]*p0cdrWaiterOutcome, waiterCount)
	for i := 0; i < waiterCount; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		out := &p0cdrWaiterOutcome{result: make(chan error, 1), ctx: ctx, cancel: cancel}
		outcomes[i] = out
		payload := []byte(fmt.Sprintf("p0cdr-c%d", i))
		go func() {
			out.result <- c.SendBytesOwnedContext(ctx, payload, func() { out.calls.Add(1) })
		}()
	}
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == waiterCount }, "ctx waiters not registered")

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		gate.releaseAll()
	}()
	go func() {
		defer wg.Done()
		<-start
		for _, out := range outcomes {
			out.cancel()
		}
	}()
	close(start)
	wg.Wait()

	granted := 0
	canceled := 0
	for _, out := range outcomes {
		err := p0cdrRecvError(t, out.result, "ctx waiter did not settle")
		switch {
		case err == nil:
			granted++
		case errors.Is(err, context.Canceled):
			canceled++
		default:
			t.Fatalf("ctx waiter err=%v, want nil or context.Canceled", err)
		}
		out.cancel()
	}
	if granted+canceled != waiterCount {
		t.Fatalf("settled=%d, want %d", granted+canceled, waiterCount)
	}
	waitFor(t, 2*time.Second, func() bool {
		stats := c.SendQueueStats()
		return stats.Queued == 0 && stats.InFlight == 0 && stats.Waiters == 0 &&
			stats.Enqueued == uint64(1+granted) && stats.Written == uint64(1+granted) &&
			stats.WaitTimeouts == 0
	}, "ctx cancel race stats mismatch")
	for i, out := range outcomes {
		if got := out.calls.Load(); got != 1 {
			t.Fatalf("ctx waiter %d callback calls=%d, want 1", i, got)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p0cdrAssertCloseProbe(t, c, probe)
}

func TestP0CloseDrainRaceWaitTimeoutVsGrant(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	baseline := runtime.NumGoroutine()
	defer func() {
		waitFor(t, 3*time.Second, func() bool {
			return runtime.NumGoroutine() <= baseline+4
		}, "wait timeout race goroutine leak")
	}()

	t.Run("wait timeout races grant", func(t *testing.T) {
		const waitTimeout = 25 * time.Millisecond
		releaseOffsets := []time.Duration{
			-15 * time.Millisecond,
			-2 * time.Millisecond,
			2 * time.Millisecond,
			10 * time.Millisecond,
		}
		for round := 0; round < 3; round++ {
			for _, off := range releaseOffsets {
				p0cdrRunWaitTimeoutRaceRound(t, ts, recv, waitTimeout, off)
			}
		}
	})

	t.Run("ctx cancel races grant", func(t *testing.T) {
		for round := 0; round < 4; round++ {
			p0cdrRunCtxCancelRaceRound(t, ts, recv)
		}
	})
}

func TestP0CloseDrainRaceLateEnqueueCloseRetryAndMultipleClients(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	baseline := runtime.NumGoroutine()
	defer func() {
		waitFor(t, 3*time.Second, func() bool {
			return runtime.NumGoroutine() <= baseline+4
		}, "late enqueue/close retry goroutine leak")
	}()

	t.Run("late enqueue rejected while closing and retries converge", func(t *testing.T) {
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     p0cdrQueueConfig(4, 512, 2*time.Second, 300*time.Millisecond, 2*time.Second, SendFullPolicyWait),
		})
		probe := p0cdrInstallCloseProbe(c)
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)

		var inflightCalls, queuedCalls atomic.Int32
		if err := c.SendBytesOwned([]byte("p0cdr-close-inflight"), func() { inflightCalls.Add(1) }); err != nil {
			t.Fatalf("in-flight send: %v", err)
		}
		gate.waitEntered(t)
		if err := c.SendBytesOwned([]byte("p0cdr-close-queued"), func() { queuedCalls.Add(1) }); err != nil {
			t.Fatalf("queued send: %v", err)
		}

		closeRes := make(chan error, 1)
		go func() { closeRes <- c.Close() }()
		p0cdrWaitClosing(t, c)

		var lateOwnedCalls [3]atomic.Int32
		for i := range lateOwnedCalls {
			payload := []byte(fmt.Sprintf("p0cdr-late-%d", i))
			err := c.SendBytesOwned(payload, func() { lateOwnedCalls[i].Add(1) })
			if !errors.Is(err, ws.ErrClientClosed) {
				t.Fatalf("late owned send %d err=%v, want ErrClientClosed", i, err)
			}
			if got := lateOwnedCalls[i].Load(); got != 1 {
				t.Fatalf("late owned send %d callback calls=%d, want 1", i, got)
			}
			plain := []byte(fmt.Sprintf("p0cdr-late-plain-%d", i))
			if err := c.SendBytes(&plain); !errors.Is(err, ws.ErrClientClosed) {
				t.Fatalf("late plain send %d err=%v, want ErrClientClosed", i, err)
			}
		}
		if c.closeComplete() {
			t.Fatal("closeDone must not close before worker exits")
		}

		gate.releaseAll()
		if err := p0cdrWaitCloseResult(t, closeRes, time.Now(), time.Second); err != nil {
			t.Fatalf("Close: %v", err)
		}
		waitFor(t, time.Second, func() bool {
			return inflightCalls.Load() == 1 && queuedCalls.Load() == 1
		}, "close callbacks not settled")
		for i := range lateOwnedCalls {
			if got := lateOwnedCalls[i].Load(); got != 1 {
				t.Fatalf("late owned send %d callback calls=%d, want 1", i, got)
			}
		}
		p0cdrAssertCloseProbe(t, c, probe)

		// 并发 Close 重试共享首轮结果，不重复回调。
		var wg sync.WaitGroup
		retryErrs := make([]error, 4)
		for i := range retryErrs {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				retryErrs[i] = c.Close()
			}(i)
		}
		wg.Wait()
		for i, err := range retryErrs {
			if err != nil {
				t.Fatalf("Close retry %d err=%v, want nil", i, err)
			}
		}
		// 关闭完成后继续 enqueue 仍被拒绝且 owned 回调恰好一次。
		var postCalls atomic.Int32
		if err := c.SendBytesOwned([]byte("p0cdr-after-close"), func() { postCalls.Add(1) }); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("post-close owned send err=%v, want ErrClientClosed", err)
		}
		if got := postCalls.Load(); got != 1 {
			t.Fatalf("post-close callback calls=%d, want 1", got)
		}
		if got := probe.onCloseCalls.Load(); got != 1 {
			t.Fatalf("OnClose calls after retries=%d, want 1", got)
		}
	})

	t.Run("multiple clients enqueue-close race rounds", func(t *testing.T) {
		const rounds = 6
		for round := 0; round < rounds; round++ {
			c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
				ConnectUrl:    ts.wsURL,
				NoAuth:        true,
				HeartbeatTime: time.Hour,
				SendQueue:     p0cdrQueueConfig(8, 1024, 2*time.Second, 200*time.Millisecond, 2*time.Second, SendFullPolicyWait),
			})
			probe := p0cdrInstallCloseProbe(c)
			if err := c.Start(); err != nil {
				t.Fatalf("round %d Start: %v", round, err)
			}
			asyncWaitInitialHeartbeat(t, recv)
			_ = gate

			const senders = 6
			var calls [senders]atomic.Int32
			results := make([]chan error, senders)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < senders; i++ {
				results[i] = make(chan error, 1)
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					payload := []byte(fmt.Sprintf("p0cdr-r%d-s%d", round, i))
					results[i] <- c.SendBytesOwned(payload, func() { calls[i].Add(1) })
				}(i)
			}
			closeRes := make(chan error, 1)
			closeStart := time.Now()
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				closeRes <- c.Close()
			}()
			close(start)
			wg.Wait()

			if err := p0cdrWaitCloseResult(t, closeRes, closeStart, time.Second); err != nil {
				t.Fatalf("round %d Close: %v", round, err)
			}
			for i := 0; i < senders; i++ {
				err := p0cdrRecvError(t, results[i], fmt.Sprintf("round %d sender %d did not return", round, i))
				if err != nil && !errors.Is(err, ws.ErrClientClosed) && !errors.Is(err, ws.ErrSendQueueFull) {
					t.Fatalf("round %d sender %d err=%v", round, i, err)
				}
				waitFor(t, 2*time.Second, func() bool { return calls[i].Load() == 1 }, "sender callback not settled")
				if got := calls[i].Load(); got != 1 {
					t.Fatalf("round %d sender %d callback calls=%d, want 1", round, i, got)
				}
			}
			p0cdrAssertCloseProbe(t, c, probe)

			// 每个客户端关闭后 Close 重试不产生重复 OnClose，且迟到 enqueue 被拒绝。
			if err := c.Close(); err != nil {
				t.Fatalf("round %d Close retry: %v", round, err)
			}
			var postCalls atomic.Int32
			if err := c.SendBytesOwned([]byte("p0cdr-late-round"), func() { postCalls.Add(1) }); !errors.Is(err, ws.ErrClientClosed) {
				t.Fatalf("round %d post-close send err=%v, want ErrClientClosed", round, err)
			}
			if got := postCalls.Load(); got != 1 {
				t.Fatalf("round %d post-close callback calls=%d, want 1", round, got)
			}
			if got := probe.onCloseCalls.Load(); got != 1 {
				t.Fatalf("round %d OnClose calls=%d, want 1", round, got)
			}
		}
	})
}
