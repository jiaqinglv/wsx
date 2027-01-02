package connect

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

type failWriteConn struct {
	net.Conn
	fail atomic.Bool
}

func (c *failWriteConn) Write(p []byte) (int, error) {
	if c.fail.Load() {
		return 0, errors.New("write boom")
	}
	return c.Conn.Write(p)
}

func TestWriteEngineConfigValidationAndModes(t *testing.T) {
	if err := validateWriteEngineMode("bogus"); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid mode err = %v", err)
	}
	for _, mode := range []string{"", WriteEngineLegacy, WriteEngineSingleWriter} {
		if err := validateWriteEngineMode(mode); err != nil {
			t.Fatalf("mode %q err = %v", mode, err)
		}
	}
	bad := &ClientConfig{ConnectUrl: "ws://127.0.0.1:1", WriteEngineMode: "bad"}
	if err := bad.Validate(); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("Validate invalid mode err = %v", err)
	}
	if _, err := NewWebSocketClient(bad, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewWebSocketClient invalid mode err = %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{Client: *bad}); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewReconnectClient invalid mode err = %v", err)
	}

	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue:       SendQueueConfig{Size: 2},
	}, nil)
	if err != nil {
		t.Fatalf("single writer sync client: %v", err)
	}
	if c.sendQueue == nil || !c.sendQueue.syncWait || c.sendQueue.asyncEnabled || !c.sendQueue.unifiedWriter {
		t.Fatalf("single writer sync queue = %#v", c.sendQueue)
	}
	if stats := c.SendQueueStats(); stats.Enabled {
		t.Fatalf("sync engine stats should be zero: %+v", stats)
	}
	_ = c.Close()

	asyncClient, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue:       SendQueueConfig{Enabled: true, Size: 2},
	}, nil)
	if err != nil {
		t.Fatalf("single writer async client: %v", err)
	}
	if asyncClient.sendQueue == nil || asyncClient.sendQueue.syncWait || !asyncClient.sendQueue.asyncEnabled {
		t.Fatalf("single writer async queue = %#v", asyncClient.sendQueue)
	}
	if stats := asyncClient.SendQueueStats(); !stats.Enabled {
		t.Fatalf("async engine stats disabled: %+v", stats)
	}
	_ = asyncClient.Close()
}

func TestWriteEngineSingleWriterSyncSendAndControl(t *testing.T) {
	frames := make(chan []byte, 32)
	ts := newTestWSServer(t, func(_ int, data []byte) {
		select {
		case frames <- append([]byte(nil), data...):
		default:
		}
	})
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := c.Ping("pre"); err != nil {
		t.Fatalf("pre-start ping: %v", err)
	}
	if err := c.Pong("pre"); err != nil {
		t.Fatalf("pre-start pong: %v", err)
	}
	frame := connectCovRawFrame(100, []byte("x"))
	if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("pre-start send err = %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()

	payload := "hello"
	b := []byte(payload)
	if err := c.Send(ws.ClientMessage{Message: &frame}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := c.SendBytes(&frame); err != nil {
		t.Fatalf("SendBytes: %v", err)
	}
	text := []byte("text-frame")
	if err := c.SendText(&text); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if err := c.SendData(100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendData: %v", err)
	}
	if err := c.SendContext(context.Background(), ws.ClientMessage{Message: &frame}); err != nil {
		t.Fatalf("SendContext: %v", err)
	}
	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	if err := c.SendBytesContext(liveCtx, &frame); err != nil {
		t.Fatalf("SendBytesContext: %v", err)
	}
	if err := c.SendTextContext(context.Background(), &text); err != nil {
		t.Fatalf("SendTextContext: %v", err)
	}
	if err := c.SendDataContext(context.Background(), 100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendDataContext: %v", err)
	}
	if err := c.SendBytesContext(context.Background(), &b); err != nil {
		t.Fatalf("SendBytesContext frame err = %v", err)
	}
	if err := c.Ping("post"); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if err := c.Pong("post"); err != nil {
		t.Fatalf("Pong: %v", err)
	}
	if err := c.writeControlPong([]byte("pong")); err != nil {
		t.Fatalf("writeControlPong: %v", err)
	}
	waitFor(t, time.Second, func() bool { return len(frames) >= 6 }, "server did not receive frames")
}

func TestWriteEngineSingleWriterAuthGate(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	frame := connectCovRawFrame(100, []byte("x"))
	if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth send err = %v", err)
	}
	auth := []byte("token")
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData: %v", err)
	}
	if err := c.SendBytes(&frame); err != nil {
		t.Fatalf("post-auth send: %v", err)
	}
	ownedReleased := make(chan struct{}, 1)
	if err := c.SendBytesOwned(append([]byte(nil), frame...), func() {
		select {
		case ownedReleased <- struct{}{}:
		default:
		}
	}); err != nil {
		t.Fatalf("SendBytesOwned: %v", err)
	}
	select {
	case <-ownedReleased:
	case <-time.After(time.Second):
		t.Fatal("owned release not called")
	}
	_ = c.Close()
}

func TestWriteEngineSingleWriterCancelAndFailure(t *testing.T) {
	received := make(chan struct{}, 16)
	ts := newTestWSServer(t, func(_ int, _ []byte) {
		select {
		case received <- struct{}{}:
		default:
		}
	})
	conf := &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue:       SendQueueConfig{Size: 2, MaxQueuedBytes: 1 << 20},
		WriteTimeout:    5 * time.Second,
	}
	c, gate, _ := newAsyncClientWithGate(t, ts, conf)
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	<-received // 先消费 Start 后立即发送的首个心跳，避免干扰 gate 判定
	gate.armed.Store(true)
	frame := connectCovRawFrame(100, []byte("x"))

	firstDone := make(chan error, 1)
	go func() { firstDone <- c.SendBytes(&frame) }()
	gate.waitEntered(t)

	// 已入队未出队：ctx 取消确定未发送。
	ctx1, cancel1 := context.WithCancel(context.Background())
	errCh1 := make(chan error, 1)
	go func() {
		p := append([]byte(nil), frame...)
		errCh1 <- c.SendBytesContext(ctx1, &p)
	}()
	waitFor(t, time.Second, func() bool {
		c.sendQueue.mu.Lock()
		defer c.sendQueue.mu.Unlock()
		return c.sendQueue.count == 1
	}, "second frame not queued")
	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancel err = %v", err)
	}

	// 队列满进入同步 waiter 等待，取消时释放租约且未发送。
	ctx2, cancel2 := context.WithCancel(context.Background())
	released := make(chan struct{}, 1)
	errCh2 := make(chan error, 1)
	go func() {
		p := append([]byte(nil), frame...)
		errCh2 <- c.SendBytesOwnedContext(ctx2, p, func() {
			select {
			case released <- struct{}{}:
			default:
			}
		})
	}()
	waitFor(t, time.Second, func() bool {
		select {
		case err := <-errCh2:
			t.Fatalf("third frame returned early: %v", err)
		default:
		}
		c.sendQueue.mu.Lock()
		defer c.sendQueue.mu.Unlock()
		return c.sendQueue.waiterCount == 1
	}, "third frame not waiting")
	cancel2()
	if err := <-errCh2; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting cancel err = %v", err)
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("canceled waiting owned lease not released")
	}

	gate.proceed <- struct{}{}
	if err := <-firstDone; err != nil {
		t.Fatalf("first send: %v", err)
	}
	waitFor(t, time.Second, func() bool {
		c.sendQueue.mu.Lock()
		defer c.sendQueue.mu.Unlock()
		return c.sendQueue.count == 0 && c.sendQueue.inFlightCount == 0
	}, "canceled queued frame not skipped")

	// 已出队写入中取消：返回可能已写出错误，writer 继续完成写。
	ctx3, cancel3 := context.WithCancel(context.Background())
	errCh3 := make(chan error, 1)
	go func() {
		p := append([]byte(nil), frame...)
		errCh3 <- c.SendBytesContext(ctx3, &p)
	}()
	gate.waitEntered(t)
	cancel3()
	err := <-errCh3
	if !errors.Is(err, ErrSendMayHaveBeenWritten) || !errors.Is(err, context.Canceled) {
		t.Fatalf("in-flight cancel err = %v", err)
	}
	gate.proceed <- struct{}{}
	gate.releaseAll()

	// 预算超限直接拒绝。
	if err := (&ClientConnect{}).sendQueueTestBudget(t, frame); err != nil {
		t.Fatal(err)
	}
}

func (c *ClientConnect) sendQueueTestBudget(t *testing.T, frame []byte) error {
	t.Helper()
	ts := newTestWSServer(t, nil)
	client, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue:       SendQueueConfig{Size: 2, MaxQueuedBytes: 2},
	}, nil)
	if err != nil {
		t.Fatalf("budget dial: %v", err)
	}
	if err := client.Start(); err != nil {
		t.Fatalf("budget Start: %v", err)
	}
	defer client.Close()
	if err := client.SendBytes(&frame); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("budget err = %v", err)
	}
	return nil
}

func TestWriteEngineSingleWriterWriteFailureCloses(t *testing.T) {
	received := make(chan struct{}, 4)
	ts := newTestWSServer(t, func(_ int, _ []byte) {
		select {
		case received <- struct{}{}:
		default:
		}
	})
	var wrapper *failWriteConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wrapper = &failWriteConn{Conn: raw}
			return wrapper, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    200 * time.Millisecond,
		Dialer:          dialer,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-received
	wrapper.fail.Store(true)
	frame := connectCovRawFrame(100, []byte("x"))
	if err := c.SendBytes(&frame); err == nil {
		t.Fatal("expected write failure")
	}
	waitFor(t, 2*time.Second, func() bool { return c.GetStatus() == ws.CLOSED }, "connection not closed after write failure")
	if err := c.SendBytes(&frame); err == nil {
		t.Fatal("send after failure should error")
	}
	_ = c.Close()
}

func TestWriteEngineHelperBranches(t *testing.T) {
	if (*ClientConnect)(nil).unifiedWriterEnabled() {
		t.Fatal("nil client unified writer must be false")
	}
	if err := (*ClientConnect)(nil).asyncWriteControl(websocket.PingMessage, nil, time.Now()); err == nil {
		t.Fatal("nil client asyncWriteControl must error")
	}
	if err := (&ClientConnect{}).asyncWriteControl(websocket.PingMessage, nil, time.Now()); err == nil {
		t.Fatal("nil sendMutex asyncWriteControl must error")
	}
	closedConnClient := &ClientConnect{
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		status:    ws.CLOSED,
		conn:      &websocket.Conn{},
	}
	if err := closedConnClient.asyncWriteControl(websocket.PingMessage, nil, time.Now()); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("closed asyncWriteControl err = %v", err)
	}
	if err := (*ClientConnect)(nil).submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("nil submitEngineControl err = %v", err)
	}
	if err := (&ClientConnect{}).submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("nil rwMutex submitEngineControl err = %v", err)
	}
	closed := connectCovManualClient()
	closed.status = ws.CLOSEING
	if err := closed.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("closed status submitEngineControl err = %v", err)
	}
	noQueue := connectCovManualClient()
	if err := noQueue.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("no queue submitEngineControl err = %v", err)
	}
	nonUnified := connectCovManualClient()
	nonUnified.sendQueue = newSendQueue(SendQueueConfig{Enabled: true})
	if err := nonUnified.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("non unified submitEngineControl err = %v", err)
	}
	closingQ := newSendQueue(SendQueueConfig{Enabled: true})
	closingQ.unifiedWriter = true
	qc := connectCovManualClient()
	qc.sendQueue = closingQ
	closingQ.mu.Lock()
	closingQ.closing = true
	closingQ.mu.Unlock()
	if err := qc.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("closing queue control err = %v", err)
	}
	closingQ.mu.Lock()
	closingQ.closing = false
	closingQ.fatalErr = errors.New("fatal")
	closingQ.mu.Unlock()
	if err := qc.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("fatal queue control err = %v", err)
	}
	closingQ.mu.Lock()
	closingQ.fatalErr = nil
	closingQ.mu.Unlock()
	if err := qc.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("not started control err = %v", err)
	}
	fullQ := newSendQueue(SendQueueConfig{Enabled: true, Size: 1, MaxQueuedBytes: 1024})
	fullQ.unifiedWriter = true
	fullQ.started = true
	fullQ.mu.Lock()
	if err := fullQ.enqueueFrameLocked(asyncFrame{kind: asyncFrameData, data: []byte("x"), size: 1}, false); err != nil {
		fullQ.mu.Unlock()
		t.Fatalf("prefill: %v", err)
	}
	fullQ.mu.Unlock()
	fc := connectCovManualClient()
	fc.sendQueue = fullQ
	if err := fc.submitEngineControl(websocket.PingMessage, nil); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full control err = %v", err)
	}

	// submitSingleWriterSync 基础分支。
	if err := noQueue.submitSingleWriterSync(context.Background(), websocket.BinaryMessage, []byte("x"), nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("no queue sync err = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := noQueue.submitSingleWriterSync(canceled, websocket.BinaryMessage, []byte("x"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled sync err = %v", err)
	}
	if err := noQueue.submitSingleWriterSync(nil, websocket.BinaryMessage, []byte("x"), nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("nil ctx sync err = %v", err)
	}

	// waitSyncGrant 分支。
	q := newSendQueue(SendQueueConfig{Enabled: true, Size: 1})
	op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	granted := &asyncWaiter{state: waiterStateGranted, done: make(chan struct{})}
	close(granted.done)
	if err := noQueue.waitSyncGrant(context.Background(), q, op, granted); err != nil {
		t.Fatalf("granted wait err = %v", err)
	}
	closedWaiter := &asyncWaiter{state: waiterStateClosed, done: make(chan struct{})}
	close(closedWaiter.done)
	if err := noQueue.waitSyncGrant(context.Background(), q, op, closedWaiter); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("closed waiter err = %v", err)
	}
	if err := noQueue.waitSyncGrant(canceled, q, op, &asyncWaiter{state: waiterStateGranted, done: make(chan struct{})}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx granted err = %v", err)
	}
	if err := noQueue.waitSyncGrant(canceled, q, op, &asyncWaiter{state: waiterStateClosed, done: make(chan struct{})}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx closed err = %v", err)
	}

	// cancelSyncOp：结果已就绪 / writing / 非 writing 无结果。
	opDone := &syncOp{state: syncOpDone, result: make(chan error, 1)}
	opDone.result <- nil
	if err := cancelSyncOp(q, opDone, context.Canceled); err != nil {
		t.Fatalf("cancel ready result err = %v", err)
	}
	opWriting := &syncOp{state: syncOpWriting, result: make(chan error, 1)}
	if err := cancelSyncOp(q, opWriting, context.Canceled); !errors.Is(err, ErrSendMayHaveBeenWritten) {
		t.Fatalf("cancel writing err = %v", err)
	}
	opIdle := &syncOp{state: syncOpDone, result: make(chan error, 1)}
	if err := cancelSyncOp(q, opIdle, context.Canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel idle err = %v", err)
	}
}
func TestWriteEngineSingleWriterWaiterGrantAndQueueFailBranches(t *testing.T) {
	received := make(chan struct{}, 16)
	ts := newTestWSServer(t, func(_ int, _ []byte) {
		select {
		case received <- struct{}{}:
		default:
		}
	})
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue:       SendQueueConfig{Size: 1, MaxQueuedBytes: 1 << 20},
		WriteTimeout:    5 * time.Second,
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	<-received
	gate.armed.Store(true)
	frame := connectCovRawFrame(100, []byte("g"))
	first := make(chan error, 1)
	go func() { first <- c.SendBytes(&frame) }()
	gate.waitEntered(t)
	second := make(chan error, 1)
	go func() {
		p := append([]byte(nil), frame...)
		second <- c.SendBytesContext(context.Background(), &p)
	}()
	waitFor(t, time.Second, func() bool {
		c.sendQueue.mu.Lock()
		defer c.sendQueue.mu.Unlock()
		return c.sendQueue.waiterCount == 1
	}, "second not waiting")
	gate.proceed <- struct{}{}
	gate.waitEntered(t)
	gate.proceed <- struct{}{}
	if err := <-first; err != nil {
		t.Fatalf("first err = %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("second err = %v", err)
	}
	gate.releaseAll()

	// 直接覆盖 failLockedWithError 中排队帧 op 结果唤醒与 unlock 后清理路径。
	q := newSendQueue(SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 1024})
	op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{kind: asyncFrameData, data: []byte("q"), size: 1, op: op}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("enqueue fail frame: %v", err)
	}
	failErr := errors.New("queue fail")
	waiters, leases := q.failLockedWithError(failErr)
	q.mu.Unlock()
	if len(waiters) != 1 || len(leases) != 0 || op.state != syncOpDone {
		t.Fatalf("failLockedWithError waiters=%d leases=%d state=%d", len(waiters), len(leases), op.state)
	}
	signalAsyncWaiters(waiters, failErr)
	if err := <-op.result; err == nil || err.Error() != "queue fail" {
		t.Fatalf("queued op result err = %v", err)
	}

	// 直接覆盖 closeWaitersLocked 对未授权 sync waiter 的 op 状态清理。
	q2 := newSendQueue(SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 1024})
	op2 := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	w := &asyncWaiter{frame: asyncFrame{kind: asyncFrameData, data: []byte("w"), size: 1, op: op2}, bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	q2.mu.Lock()
	q2.appendWaiterLocked(w)
	leases2 := q2.closeWaitersLocked(errConnectionClosed)
	q2.mu.Unlock()
	if len(leases2) != 0 || op2.state != syncOpDone || w.state != waiterStateClosed {
		t.Fatalf("closeWaitersLocked result leases=%d op=%d waiter=%d", len(leases2), op2.state, w.state)
	}
}
