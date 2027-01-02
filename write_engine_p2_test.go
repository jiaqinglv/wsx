package ws

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func p2NewPathServer(t *testing.T, pool bool, queueSize int) *Server {
	t.Helper()
	srv := writerPoolTestServer(t, pool, 1)
	if queueSize > 0 {
		srv.config.SendQueueSize = queueSize
	}
	return srv
}

func p2WaitSignal(t *testing.T, ch <-chan struct{}, where string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timeout waiting for %s", where)
	}
}

// TestP2WriteEngineDefaultsAndOptIn 固化 P2 默认/回退契约：默认仍 legacy per-conn
// writeLoop，writer_pool 与 space async 默认关闭；显式 opt-in 才启用调度器。
func TestP2WriteEngineDefaultsAndOptIn(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.WriterPoolEnabled {
		t.Fatal("writer_pool_enabled default must remain false")
	}
	if cfg.SpaceBroadcastAsyncEnabled {
		t.Fatal("space_broadcast_async_enabled default must remain false")
	}

	legacySrv := p2NewPathServer(t, false, 0)
	legacySink := newBenchWriteSinkConn()
	legacySink.batchTarget.Store(1)
	legacy, _ := writerPoolNewClientWithNetConn(t, legacySrv, 1, legacySink)
	setRootClientProtocol(legacy, "v1", false)
	if legacy.writerPoolMode || legacy.writerPoolSched.Load() != nil {
		t.Fatal("legacy default client must not carry writer pool state")
	}
	legacyPayload := []byte("legacy-default")
	if err := legacy.SendBytes(&legacyPayload); err != nil {
		t.Fatalf("legacy SendBytes: %v", err)
	}
	p2WaitSignal(t, legacySink.batchDone, "legacy default write")
	if !legacy.writerStarted.Load() || legacy.writerPoolMode {
		t.Fatal("legacy default must start per-connection writeLoop")
	}
	if err := legacy.Close(); err != nil {
		t.Fatalf("legacy Close: %v", err)
	}
	p2WaitSignal(t, legacy.writerDone, "legacy writerDone")

	poolSrv := p2NewPathServer(t, true, 0)
	poolSink := newBenchWriteSinkConn()
	poolSink.batchTarget.Store(1)
	pooled, _ := writerPoolNewClientWithNetConn(t, poolSrv, 2, poolSink)
	setRootClientProtocol(pooled, "v1", false)
	if !pooled.writerPoolMode {
		t.Fatal("writer_pool opt-in client must snapshot writerPoolMode")
	}
	poolPayload := []byte("pool-optin")
	if err := pooled.SendBytes(&poolPayload); err != nil {
		t.Fatalf("pool SendBytes: %v", err)
	}
	p2WaitSignal(t, poolSink.batchDone, "pool opt-in write")
	if pooled.writerPoolSched.Load() == nil {
		t.Fatal("pool opt-in must register scheduler")
	}
	if err := pooled.Close(); err != nil {
		t.Fatalf("pool Close: %v", err)
	}
	p2WaitSignal(t, pooled.writerDone, "pool writerDone")
}

// TestP2WriteDrainCoreBranches 覆盖共享排空核心的批上限/软时间片/活跃切换关闭/
// 失败/空队列分支与 deadline 解析分支（含 legacy/pool 共享路径）。
func TestP2WriteDrainCoreBranches(t *testing.T) {
	var nilClient *Client
	if n, out := nilClient.drainWriteQueue(writeDrainRequest{}); n != 0 || out != writeDrainEmpty {
		t.Fatalf("nil drain = (%d,%v)", n, out)
	}
	disabled := covNewClient(7000, nil, nil)
	testDisableSendQueue(disabled)
	if n, out := disabled.drainWriteQueue(writeDrainRequest{}); n != 0 || out != writeDrainEmpty {
		t.Fatalf("disabled drain = (%d,%v)", n, out)
	}

	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(7001, cc, nil)
	testSetSendQueue(c, 8)
	enqueueRaw := func(n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			if !testSendEnqueue(c, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("p2")}) {
				t.Fatalf("raw enqueue %d failed", i)
			}
		}
	}
	readPeer := func(n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			if err := sc.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := sc.ReadMessage(); err != nil {
				t.Fatalf("peer read %d: %v", i, err)
			}
		}
	}

	// 活跃请求（closing=false）逐条写空队列。
	enqueueRaw(1)
	if n, out := c.drainWriteQueue(writeDrainRequest{}); n != 1 || out != writeDrainEmpty {
		t.Fatalf("active drain = (%d,%v)", n, out)
	}
	readPeer(1)

	// 批上限让出。
	enqueueRaw(2)
	if n, out := c.drainWriteQueue(writeDrainRequest{maxItems: 1}); n != 1 || out != writeDrainYielded {
		t.Fatalf("maxItems drain = (%d,%v)", n, out)
	}
	if testSendLen(c) != 1 {
		t.Fatalf("post-yield queue len = %d, want 1", testSendLen(c))
	}
	if n, out := c.drainWriteQueue(writeDrainRequest{}); n != 1 || out != writeDrainEmpty {
		t.Fatalf("remaining drain = (%d,%v)", n, out)
	}
	readPeer(2)

	// 软时间片让出（处理至少一条后到达截止）。
	enqueueRaw(2)
	if n, out := c.drainWriteQueue(writeDrainRequest{sliceDeadline: time.Unix(1, 0)}); n != 1 || out != writeDrainYielded {
		t.Fatalf("slice drain = (%d,%v)", n, out)
	}
	if n, out := c.drainWriteQueue(writeDrainRequest{}); n != 1 || out != writeDrainEmpty {
		t.Fatalf("slice remaining drain = (%d,%v)", n, out)
	}
	readPeer(2)

	// 活跃路径出队后观察到池已关闭，切换关闭排空并使用缓存 deadline。
	c.signalClosedCh()
	enqueueRaw(1)
	var cached time.Time
	if n, out := c.drainWriteQueue(writeDrainRequest{followPoolClose: true, drainDeadline: &cached}); n != 1 || out != writeDrainEmpty {
		t.Fatalf("followPoolClose drain = (%d,%v)", n, out)
	}
	if cached.IsZero() {
		t.Fatal("followPoolClose did not resolve drain deadline")
	}
	readPeer(1)

	// 写失败（无连接）收敛 failed，已出队条目预算释放。
	fail := covNewClient(7002, nil, nil)
	testSetSendQueue(fail, 2)
	if !testSendEnqueue(fail, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}) {
		t.Fatal("enqueue fail message")
	}
	if n, out := fail.drainWriteQueue(writeDrainRequest{}); n != 1 || out != writeDrainFailed {
		t.Fatalf("failed drain = (%d,%v)", n, out)
	}

	// resolveWriteDrainDeadline 分支：缓存命中/已有 drainDeadline/默认回退。
	cache := time.Unix(42, 0)
	if got := c.resolveWriteDrainDeadline(&cache); !got.Equal(cache) {
		t.Fatalf("cached deadline = %v, want %v", got, cache)
	}
	c.drainDeadline.Store(time.Unix(0, 777).UnixNano())
	var resolved time.Time
	if got := c.resolveWriteDrainDeadline(&resolved); got.UnixNano() != 777 || !resolved.Equal(got) {
		t.Fatalf("drainDeadline resolve = %v/%v", got, resolved)
	}
	if got := c.resolveWriteDrainDeadline(nil); !got.Equal(time.Unix(0, 777)) {
		t.Fatalf("nil-cache deadline = %v, want 777", got)
	}
	fallback := covNewClient(7003, nil, nil)
	before := time.Now()
	got := fallback.resolveWriteDrainDeadline(nil)
	if got.Before(before.Add(clientDrainTimeout-time.Second)) || got.After(time.Now().Add(clientDrainTimeout+time.Second)) {
		t.Fatalf("fallback drain deadline out of range: %v", got)
	}
}

// TestP2WriteFailureAndDiscardBranches 验证共享写失败上报与丢弃释放分支。
func TestP2WriteFailureAndDiscardBranches(t *testing.T) {
	reported := 0
	open := covNewClient(7010, nil, nil)
	open.OnError = func(EventError, error) { reported++ }
	open.asyncCloseStarted.Store(true)
	open.reportWriteFailure(errors.New("report-branch"))
	if reported != 1 {
		t.Fatalf("active write failure reports = %d, want 1", reported)
	}
	open.reportWriteFailure(errWriteDeadlineExceeded)
	if reported != 1 {
		t.Fatalf("deadline write failure must suppress report, got %d", reported)
	}
	closed := covNewClient(7011, nil, nil)
	closed.connState.MarkClosed()
	closed.asyncCloseStarted.Store(true)
	closed.OnError = func(EventError, error) { reported++ }
	closed.reportWriteFailure(errors.New("closed-branch"))
	if reported != 1 {
		t.Fatalf("closed write failure must suppress report, got %d", reported)
	}

	// discardQueuedMessage 同时释放预算与租约（幂等恰好一次）。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := p2NewPathServer(t, false, 0)
	c := covNewClient(7012, cc, srv)
	setRootClientProtocol(c, "v1", false)
	c.sendOnce.Do(func() {})
	var calls atomic.Int32
	released := make(chan struct{})
	var once sync.Once
	if err := c.SendBytesOwned([]byte("discard"), func() {
		calls.Add(1)
		once.Do(func() { close(released) })
	}); err != nil {
		t.Fatalf("SendBytesOwned: %v", err)
	}
	msg, ok := testSendTryDequeue(c)
	if !ok {
		t.Fatal("dequeue owned message failed")
	}
	c.discardQueuedMessage(msg)
	p2WaitSignal(t, released, "discard lease release")
	if calls.Load() != 1 || c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("discard state calls=%d local=%d global=%d", calls.Load(), c.localBudget.Used(), srv.GlobalQueuedBytes())
	}
}

// TestP2WritePathLegacyPoolEquivalence 对照 legacy 与 writer_pool 在成功、队列满、
// 写失败、超时强关、关闭竞态/回调/预算/lease 下的行为等价，使用 channel 同步。
func TestP2WritePathLegacyPoolEquivalence(t *testing.T) {
	for _, pool := range []bool{false, true} {
		name := "legacy"
		if pool {
			name = "pool"
		}
		t.Run(name+"/success_owned_budget_lease", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 0)
			sink := newBenchWriteSinkConn()
			sink.batchTarget.Store(1)
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, sink)
			setRootClientProtocol(c, "v1", false)
			var calls atomic.Int32
			released := make(chan struct{})
			var once sync.Once
			if err := c.SendBytesOwned([]byte("p2-success"), func() {
				calls.Add(1)
				once.Do(func() { close(released) })
			}); err != nil {
				t.Fatalf("SendBytesOwned: %v", err)
			}
			p2WaitSignal(t, sink.batchDone, "success write")
			p2WaitSignal(t, released, "success lease release")
			if calls.Load() != 1 {
				t.Fatalf("release calls = %d, want 1", calls.Load())
			}
			waitForCondition(t, 2*time.Second, func() bool {
				return c.localBudget.Used() == 0 && srv.GlobalQueuedBytes() == 0
			}, "owned budget did not settle after lease release")
			if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
				t.Fatalf("budget leak local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			p2WaitSignal(t, c.writerDone, "writerDone")
		})

		t.Run(name+"/queue_full", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 1)
			srv.config.MaxTotalQueuedBytes = 1 << 20
			gate := &wpGateConn{
				benchWriteSinkConn: newBenchWriteSinkConn(),
				started:            make(chan struct{}),
				release:            make(chan struct{}),
			}
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
			setRootClientProtocol(c, "v1", false)
			var releaseOnce sync.Once
			releaseGate := func() { releaseOnce.Do(func() { close(gate.release) }) }
			t.Cleanup(releaseGate)

			firstReleased := make(chan struct{})
			var firstCalls atomic.Int32
			if err := c.SendBytesOwned([]byte("one"), func() {
				firstCalls.Add(1)
				close(firstReleased)
			}); err != nil {
				t.Fatalf("first SendBytesOwned: %v", err)
			}
			p2WaitSignal(t, gate.started, "first blocked write")
			two := []byte("two")
			if err := c.SendBytes(&two); err != nil {
				t.Fatalf("second SendBytes: %v", err)
			}
			var thirdCalls atomic.Int32
			thirdReleased := make(chan struct{})
			err := c.SendBytesOwned([]byte("three"), func() {
				thirdCalls.Add(1)
				close(thirdReleased)
			})
			if !errors.Is(err, ErrSendQueueFull) {
				t.Fatalf("third SendBytesOwned err = %v, want ErrSendQueueFull", err)
			}
			p2WaitSignal(t, thirdReleased, "rejected lease release")
			if thirdCalls.Load() != 1 {
				t.Fatalf("rejected callback calls = %d, want 1", thirdCalls.Load())
			}
			wantInFlightAndQueued := int64(len("one") + len("two"))
			if c.localBudget.Used() != wantInFlightAndQueued || srv.GlobalQueuedBytes() != wantInFlightAndQueued {
				t.Fatalf("queued budget local=%d global=%d, want %d", c.localBudget.Used(), srv.GlobalQueuedBytes(), wantInFlightAndQueued)
			}
			releaseGate()
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			p2WaitSignal(t, c.writerDone, "writerDone")
			p2WaitSignal(t, firstReleased, "first lease release")
			if firstCalls.Load() != 1 {
				t.Fatalf("first callback calls = %d, want 1", firstCalls.Load())
			}
			if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
				t.Fatalf("post-close budget local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
			}
			if c.localBudget.Anomalies() != 0 || srv.Stats().BudgetAnomalies != 0 {
				t.Fatalf("budget anomalies client=%d server=%d", c.localBudget.Anomalies(), srv.Stats().BudgetAnomalies)
			}
		})

		t.Run(name+"/write_failure", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 0)
			failConn := &wpFailConn{benchWriteSinkConn: newBenchWriteSinkConn()}
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, failConn)
			setRootClientProtocol(c, "v1", false)
			events := make(chan EventError, 4)
			c.OnError = func(et EventError, _ error) {
				select {
				case events <- et:
				default:
				}
			}
			var calls atomic.Int32
			released := make(chan struct{})
			var once sync.Once
			if err := c.SendBytesOwned([]byte("fail"), func() {
				calls.Add(1)
				once.Do(func() { close(released) })
			}); err != nil {
				t.Fatalf("SendBytesOwned: %v", err)
			}
			p2WaitSignal(t, released, "failure lease release")
			select {
			case et := <-events:
				if et != WRITE_MESSAGE_ERROR {
					t.Fatalf("first error event = %v, want WRITE_MESSAGE_ERROR", et)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("write failure was not reported")
			}
			p2WaitSignal(t, c.writerDone, "writerDone after write failure")
			_ = c.Close()
			if calls.Load() != 1 {
				t.Fatalf("failure callback calls = %d, want 1", calls.Load())
			}
			if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
				t.Fatalf("post-failure budget local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
			}
		})

		t.Run(name+"/timeout_force_close", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 0)
			stuck := &wpStuckConn{
				benchWriteSinkConn: newBenchWriteSinkConn(),
				started:            make(chan struct{}),
				unblock:            make(chan struct{}),
			}
			var unblockOnce sync.Once
			unblock := func() { unblockOnce.Do(func() { close(stuck.unblock) }) }
			t.Cleanup(unblock)
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, stuck)
			setRootClientProtocol(c, "v1", false)
			var firstCalls, queuedCalls atomic.Int32
			firstReleased := make(chan struct{})
			queuedReleased := make(chan struct{})
			if err := c.SendBytesOwned([]byte("stuck"), func() {
				firstCalls.Add(1)
				close(firstReleased)
			}); err != nil {
				t.Fatalf("first SendBytesOwned: %v", err)
			}
			p2WaitSignal(t, stuck.started, "stuck write start")
			if err := c.SendBytesOwned([]byte("queued"), func() {
				queuedCalls.Add(1)
				close(queuedReleased)
			}); err != nil {
				t.Fatalf("queued SendBytesOwned: %v", err)
			}
			closeDone := make(chan error, 1)
			go func() { closeDone <- c.Close() }()
			p2WaitSignal(t, queuedReleased, "queued lease release on force close")
			var closeErr error
			select {
			case closeErr = <-closeDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Close force timeout did not converge")
			}
			if closeErr != nil {
				t.Fatalf("Close force timeout err = %v", closeErr)
			}
			if !c.connForceClosed.Load() {
				t.Fatal("force close flag not set")
			}
			if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
				t.Fatalf("force close budget local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
			}
			if firstCalls.Load() != 0 {
				t.Fatal("in-flight lease must not release before writer exits")
			}
			if queuedCalls.Load() != 1 {
				t.Fatalf("queued callback calls = %d, want 1", queuedCalls.Load())
			}
			unblock()
			p2WaitSignal(t, firstReleased, "in-flight lease release after writer exit")
			p2WaitSignal(t, c.writerDone, "writerDone after unblock")
			if firstCalls.Load() != 1 {
				t.Fatalf("in-flight callback calls = %d, want 1", firstCalls.Load())
			}
		})

		t.Run(name+"/close_race", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 64)
			sink := newBenchWriteSinkConn()
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, sink)
			setRootClientProtocol(c, "v1", false)
			const (
				senders = 8
				perSend = 16
				total   = senders * perSend
			)
			var callbacks atomic.Int32
			cbDone := make(chan struct{})
			var cbOnce sync.Once
			start := make(chan struct{})
			var wg sync.WaitGroup
			errCh := make(chan error, total)
			for i := 0; i < senders; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for j := 0; j < perSend; j++ {
						err := c.SendBytesOwned([]byte("race-payload"), func() {
							if callbacks.Add(1) == total {
								cbOnce.Do(func() { close(cbDone) })
							}
						})
						if err != nil &&
							!errors.Is(err, ErrClientClosed) &&
							!errors.Is(err, ErrSendQueueFull) &&
							!errors.Is(err, ErrQueuedBytesExceeded) {
							errCh <- err
						}
					}
				}()
			}
			closeDone := make(chan error, 1)
			go func() {
				<-start
				closeDone <- c.Close()
			}()
			close(start)
			wg.Wait()
			var closeErr error
			select {
			case closeErr = <-closeDone:
			case <-time.After(5 * time.Second):
				t.Fatal("close race did not converge")
			}
			if closeErr != nil {
				t.Fatalf("Close race err = %v", closeErr)
			}
			p2WaitSignal(t, cbDone, "all leased callbacks")
			close(errCh)
			for err := range errCh {
				t.Fatalf("unexpected SendBytesOwned error: %v", err)
			}
			if callbacks.Load() != total {
				t.Fatalf("callbacks = %d, want %d", callbacks.Load(), total)
			}
			if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
				t.Fatalf("close race budget local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
			}
			if c.localBudget.Anomalies() != 0 || srv.Stats().BudgetAnomalies != 0 {
				t.Fatalf("close race anomalies client=%d server=%d", c.localBudget.Anomalies(), srv.Stats().BudgetAnomalies)
			}
			if c.writerStarted.Load() {
				p2WaitSignal(t, c.writerDone, "writerDone after close race")
			}
		})
	}
}
