package connect

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

func connectOwnedWaitCallback(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

func TestConnectOwnedSyncPaths(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		NoAuth:        true,
	})
	defer c.Close()

	var calls atomic.Int32
	payload := []byte("owned-sync")
	if err := c.SendBytesOwned(payload, func() { calls.Add(1) }); err != nil {
		t.Fatalf("SendBytesOwned: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("sync bytes release calls=%d, want 1", calls.Load())
	}
	f := asyncRecvFrameWithin(t, recv, 2*time.Second, "own sync bytes not received")
	if f.typ != websocket.BinaryMessage || string(f.data) != string(payload) {
		t.Fatalf("sync bytes frame typ=%d data=%q", f.typ, f.data)
	}

	calls.Store(0)
	if err := c.SendTextOwned([]byte("owned-text"), func() { calls.Add(1) }); err != nil {
		t.Fatalf("SendTextOwned: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("sync text release calls=%d", calls.Load())
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "own sync text not received")
	if f.typ != websocket.TextMessage || string(f.data) != "owned-text" {
		t.Fatalf("sync text frame typ=%d data=%q", f.typ, f.data)
	}

	calls.Store(0)
	if err := c.SendBytesOwnedContext(context.Background(), []byte("owned-ctx"), func() { calls.Add(1) }); err != nil {
		t.Fatalf("SendBytesOwnedContext: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("sync ctx release calls=%d", calls.Load())
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "own sync ctx not received")
	if f.typ != websocket.BinaryMessage || string(f.data) != "owned-ctx" {
		t.Fatalf("sync ctx frame typ=%d data=%q", f.typ, f.data)
	}

	calls.Store(0)
	if err := c.SendTextOwnedContext(context.Background(), []byte("owned-ctx-text"), func() { calls.Add(1) }); err != nil {
		t.Fatalf("SendTextOwnedContext: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("sync ctx text release calls=%d", calls.Load())
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "own sync ctx text not received")
	if f.typ != websocket.TextMessage || string(f.data) != "owned-ctx-text" {
		t.Fatalf("sync ctx text frame typ=%d data=%q", f.typ, f.data)
	}

	// 取消的 ctx 在写前拒绝并恰好释放一次。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls.Store(0)
	if err := c.SendBytesOwnedContext(ctx, []byte("canceled"), func() { calls.Add(1) }); !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("canceled ctx err=%v calls=%d", err, calls.Load())
	}

	// nil payload 兼容：写出空帧并释放一次。
	calls.Store(0)
	if err := c.SendBytesOwned(nil, func() { calls.Add(1) }); err != nil || calls.Load() != 1 {
		t.Fatalf("nil payload err=%v calls=%d", err, calls.Load())
	}
	f = asyncRecvFrameWithin(t, recv, 2*time.Second, "nil payload frame not received")
	if f.typ != websocket.BinaryMessage || len(f.data) != 0 {
		t.Fatalf("nil payload frame typ=%d data=%q", f.typ, f.data)
	}

	// nil 回调兼容。
	if err := c.SendTextOwned([]byte("nil-cb"), nil); err != nil {
		t.Fatalf("nil callback send: %v", err)
	}
	_ = asyncRecvFrameWithin(t, recv, 2*time.Second, "nil callback frame not received")

	// 已关闭连接写失败仍释放一次。
	closed := newAsyncClient(t, ts, &ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, NoAuth: true})
	if err := closed.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	calls.Store(0)
	if err := closed.SendBytesOwned([]byte("closed"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("closed send err=%v calls=%d", err, calls.Load())
	}

	// nil ctx 回退 Background 正常发送。
	calls.Store(0)
	if err := c.SendBytesOwnedContext(nil, []byte("nil-ctx"), func() { calls.Add(1) }); err != nil || calls.Load() != 1 {
		t.Fatalf("nil ctx err=%v calls=%d", err, calls.Load())
	}
	_ = asyncRecvFrameWithin(t, recv, 2*time.Second, "nil ctx frame not received")

	// nil ClientConnect 释放一次并返回错误。
	var nilClient *ClientConnect
	calls.Store(0)
	if err := nilClient.SendBytesOwned([]byte("nil"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("nil client err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := nilClient.SendTextOwned([]byte("nil"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("nil client text err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := nilClient.SendBytesOwnedContext(context.Background(), []byte("nil"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("nil client ctx err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := nilClient.SendTextOwnedContext(context.Background(), []byte("nil"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("nil client text ctx err=%v calls=%d", err, calls.Load())
	}
}

func TestConnectOwnedAsyncQueueSuccessAndErrors(t *testing.T) {
	t.Run("success and pre-start errors", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
			SendQueue:     asyncSendQueueConfig(8, 4096),
		})
		var calls atomic.Int32
		// 未 Start 时入队校验失败并释放回调。
		if err := c.SendBytesOwned([]byte("early"), func() { calls.Add(1) }); !errors.Is(err, ws.ErrClientClosed) || calls.Load() != 1 {
			t.Fatalf("pre-start err=%v calls=%d", err, calls.Load())
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)

		released := make(chan struct{})
		calls.Store(0)
		payload := []byte("owned-async")
		if err := c.SendBytesOwned(payload, func() {
			calls.Add(1)
			close(released)
		}); err != nil {
			t.Fatalf("async SendBytesOwned: %v", err)
		}
		frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
		if err != nil || string(frames[0]) != string(payload) {
			t.Fatalf("async bytes frames=%q err=%v", frames, err)
		}
		connectOwnedWaitCallback(t, released, "async bytes release not called")
		if calls.Load() != 1 {
			t.Fatalf("async bytes calls=%d", calls.Load())
		}

		released = make(chan struct{})
		calls.Store(0)
		if err := c.SendTextOwned([]byte("owned-async-text"), func() {
			calls.Add(1)
			close(released)
		}); err != nil {
			t.Fatalf("async SendTextOwned: %v", err)
		}
		frames, err = asyncBusinessFrames(recv, 1, 2*time.Second)
		if err != nil || string(frames[0]) != "owned-async-text" {
			t.Fatalf("async text frames=%q err=%v", frames, err)
		}
		connectOwnedWaitCallback(t, released, "async text release not called")

		// ctx 取消在入队前拒绝并释放。
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls.Store(0)
		if err := c.SendTextOwnedContext(ctx, []byte("cancel"), func() { calls.Add(1) }); !errors.Is(err, context.Canceled) || calls.Load() != 1 {
			t.Fatalf("async canceled err=%v calls=%d", err, calls.Load())
		}

		// 未认证错误释放。
		tsAuth, _ := newAsyncRecvServer(t)
		authClient := newAsyncClient(t, tsAuth, &ClientConfig{
			ConnectUrl:    tsAuth.wsURL,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := authClient.Start(); err != nil {
			t.Fatalf("auth Start: %v", err)
		}
		calls.Store(0)
		if err := authClient.SendBytesOwnedContext(context.Background(), []byte("unauth"), func() { calls.Add(1) }); !errors.Is(err, ws.ErrNotAuthenticated) || calls.Load() != 1 {
			t.Fatalf("unauth err=%v calls=%d", err, calls.Load())
		}
		_ = authClient.Close()
		if err := c.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	})

	t.Run("write failure releases in-flight and queued leases", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)

		inflightDone := make(chan struct{})
		queuedDone := make(chan struct{})
		var inflightCalls, queuedCalls atomic.Int32
		if err := c.SendBytesOwned([]byte("in-flight"), func() {
			inflightCalls.Add(1)
			close(inflightDone)
		}); err != nil {
			t.Fatalf("first owned send: %v", err)
		}
		gate.waitEntered(t)
		if err := c.SendBytesOwned([]byte("queued"), func() {
			queuedCalls.Add(1)
			close(queuedDone)
		}); err != nil {
			t.Fatalf("second owned send: %v", err)
		}
		if inflightCalls.Load() != 0 || queuedCalls.Load() != 0 {
			t.Fatal("leases released before writer exit")
		}
		// 写失败：in-flight 在写返回后释放，排队帧由 asyncWorkerFail 释放。
		_ = gate.Close()
		connectOwnedWaitCallback(t, inflightDone, "in-flight release not called")
		connectOwnedWaitCallback(t, queuedDone, "queued release not called")
		if inflightCalls.Load() != 1 || queuedCalls.Load() != 1 {
			t.Fatalf("failure release calls inflight=%d queued=%d", inflightCalls.Load(), queuedCalls.Load())
		}
		waitFor(t, 2*time.Second, func() bool { return c.isClosed() }, "client should close after write failure")
		_ = c.Close()
	})

	t.Run("wait cancel releases waiter lease", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		cfg := SendQueueConfig{
			Enabled:           true,
			Size:              1,
			MaxQueuedBytes:    1024,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: 200 * time.Millisecond,
			FullPolicy:        SendFullPolicyWait,
			WaitTimeout:       2 * time.Second,
			MaxWaiters:        4,
			MaxWaiterBytes:    1024,
		}
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
			SendQueue:     cfg,
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		inflightDone := make(chan struct{})
		var inflightCalls atomic.Int32
		if err := c.SendBytesOwned([]byte("in-flight"), func() {
			inflightCalls.Add(1)
			close(inflightDone)
		}); err != nil {
			t.Fatalf("first owned send: %v", err)
		}
		gate.waitEntered(t)

		ctx, cancel := context.WithCancel(context.Background())
		var waiterCalls atomic.Int32
		errCh := make(chan error, 1)
		go func() {
			errCh <- c.SendBytesOwnedContext(ctx, []byte("waiter"), func() { waiterCalls.Add(1) })
		}()
		q := c.sendQueue
		waitFor(t, time.Second, func() bool {
			q.mu.Lock()
			defer q.mu.Unlock()
			return q.waiterCount == 1
		}, "waiter not queued")
		cancel()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("wait cancel err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("wait cancel did not return")
		}
		if waiterCalls.Load() != 1 {
			t.Fatalf("waiter release calls=%d, want 1", waiterCalls.Load())
		}
		if inflightCalls.Load() != 0 {
			t.Fatal("in-flight lease released while writer blocked")
		}
		gate.releaseAll()
		connectOwnedWaitCallback(t, inflightDone, "in-flight release not called after releaseAll")
		_ = c.Close()
	})

	t.Run("close rejects waiter and releases only after writer exits", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		cfg := SendQueueConfig{
			Enabled:           true,
			Size:              1,
			MaxQueuedBytes:    1024,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: 300 * time.Millisecond,
			FullPolicy:        SendFullPolicyWait,
			WaitTimeout:       2 * time.Second,
			MaxWaiters:        4,
			MaxWaiterBytes:    1024,
		}
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
			SendQueue:     cfg,
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		var inflightCalls, waiterCalls atomic.Int32
		inflightDone := make(chan struct{})
		waiterDone := make(chan struct{})
		if err := c.SendBytesOwned([]byte("in-flight"), func() {
			inflightCalls.Add(1)
			close(inflightDone)
		}); err != nil {
			t.Fatalf("first owned send: %v", err)
		}
		gate.waitEntered(t)
		waiterErr := make(chan error, 1)
		go func() {
			waiterErr <- c.SendBytesOwnedContext(context.Background(), []byte("waiter"), func() {
				waiterCalls.Add(1)
				close(waiterDone)
			})
		}()
		q := c.sendQueue
		waitFor(t, time.Second, func() bool {
			q.mu.Lock()
			defer q.mu.Unlock()
			return q.waiterCount == 1
		}, "waiter not queued")

		closeErr := make(chan error, 1)
		go func() { closeErr <- c.Close() }()
		// 关门闩立即拒绝 waiter 并释放其租约。
		connectOwnedWaitCallback(t, waiterDone, "waiter release on close not called")
		if err := <-waiterErr; !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("waiter close err=%v", err)
		}
		if waiterCalls.Load() != 1 || inflightCalls.Load() != 0 {
			t.Fatalf("close release calls waiter=%d inflight=%d", waiterCalls.Load(), inflightCalls.Load())
		}
		gate.releaseAll()
		connectOwnedWaitCallback(t, inflightDone, "in-flight release not called on close")
		if inflightCalls.Load() != 1 {
			t.Fatalf("in-flight close release calls=%d", inflightCalls.Load())
		}
		select {
		case <-closeErr:
		case <-time.After(3 * time.Second):
			t.Fatal("Close did not finish")
		}
	})

	t.Run("direct queue cleanup releases leases", func(t *testing.T) {
		q := newSendQueue(SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 64})
		var ringCalls, waiterCalls atomic.Int32
		ringLease := clientstate.NewPayloadLease(func() { ringCalls.Add(1) })
		ringLease.Enqueue()
		q.ring[0] = asyncFrame{kind: asyncFrameData, data: []byte("x"), size: 1, lease: ringLease}
		q.count = 1
		q.queuedBytes = 1
		waiterLease := clientstate.NewPayloadLease(func() { waiterCalls.Add(1) })
		waiterLease.Enqueue()
		w := &asyncWaiter{
			frame: asyncFrame{kind: asyncFrameData, data: []byte("w"), size: 1, lease: waiterLease},
			bytes: 1,
			state: waiterStateWaiting,
			done:  make(chan struct{}),
		}
		q.appendWaiterLocked(w)
		q.failLocked()
		if ringCalls.Load() != 1 || waiterCalls.Load() != 1 {
			t.Fatalf("direct fail releases ring=%d waiter=%d", ringCalls.Load(), waiterCalls.Load())
		}

		// closeWaitersLocked(nil) 默认错误路径。
		q2 := newSendQueue(SendQueueConfig{Enabled: true, Size: 1, MaxQueuedBytes: 16})
		q2.appendWaiterLocked(&asyncWaiter{
			frame: asyncFrame{kind: asyncFrameData, size: 1},
			bytes: 1,
			state: waiterStateWaiting,
			done:  make(chan struct{}),
		})
		if leases := q2.closeWaitersLocked(nil); len(leases) != 0 {
			t.Fatalf("nil error closeWaiters leases=%d", len(leases))
		}
	})
}

func TestReconnectOwnedSendPaths(t *testing.T) {
	called := make(chan asyncRecvFrame, 16)
	ts := newTestWSServer(t, func(messageType int, data []byte) {
		if len(data) >= 4 {
			typ := asyncFrameType(data)
			if typ == ws.HEARTBEAT || typ == ws.AUTH {
				return
			}
		}
		called <- asyncRecvFrame{typ: messageType, data: append([]byte(nil), data...)}
	})
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ID:              1,
			Name:            "reconnect-owned",
			ConnectUrl:      ts.wsURL,
			HeartbeatTime:   time.Hour,
			NoAuth:          true,
			ProtocolVersion: "v1",
		},
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
		Multiplier: 2,
		Jitter:     0,
		MaxRetries: 3,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	defer rc.Close()

	// 未启动时所有所有权方法立即释放一次。
	var calls atomic.Int32
	var nilCbCalls atomic.Int32
	if err := rc.SendBytesOwned([]byte("d"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("pre-start SendBytesOwned err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := rc.SendTextOwned([]byte("d"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("pre-start SendTextOwned err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := rc.SendBytesOwnedContext(context.Background(), []byte("d"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("pre-start SendBytesOwnedContext err=%v calls=%d", err, calls.Load())
	}
	calls.Store(0)
	if err := rc.SendTextOwnedContext(context.Background(), []byte("d"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("pre-start SendTextOwnedContext err=%v calls=%d", err, calls.Load())
	}
	_ = rc.SendTextOwned([]byte("nilcb"), func() { nilCbCalls.Add(1) })
	if nilCbCalls.Load() != 1 {
		t.Fatalf("nil callback pre-start calls=%d", nilCbCalls.Load())
	}
	if err := rc.SendBytesOwned([]byte("nil"), nil); err == nil {
		t.Fatal("pre-start nil callback should still error")
	}

	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	reconnectWait(t, 2*time.Second, rc.IsConnected, "reconnect client not connected")

	var syncCalls atomic.Int32
	if err := rc.SendBytesOwned([]byte("rc-bytes"), func() { syncCalls.Add(1) }); err != nil || syncCalls.Load() != 1 {
		t.Fatalf("SendBytesOwned err=%v calls=%d", err, syncCalls.Load())
	}
	f := asyncRecvFrameWithin(t, called, 2*time.Second, "rc bytes not received")
	if f.typ != websocket.BinaryMessage || string(f.data) != "rc-bytes" {
		t.Fatalf("rc bytes frame typ=%d data=%q", f.typ, f.data)
	}
	syncCalls.Store(0)
	if err := rc.SendTextOwned([]byte("rc-text"), func() { syncCalls.Add(1) }); err != nil || syncCalls.Load() != 1 {
		t.Fatalf("SendTextOwned err=%v calls=%d", err, syncCalls.Load())
	}
	f = asyncRecvFrameWithin(t, called, 2*time.Second, "rc text not received")
	if f.typ != websocket.TextMessage || string(f.data) != "rc-text" {
		t.Fatalf("rc text frame typ=%d data=%q", f.typ, f.data)
	}
	syncCalls.Store(0)
	if err := rc.SendBytesOwnedContext(context.Background(), []byte("rc-ctx"), func() { syncCalls.Add(1) }); err != nil || syncCalls.Load() != 1 {
		t.Fatalf("SendBytesOwnedContext err=%v calls=%d", err, syncCalls.Load())
	}
	f = asyncRecvFrameWithin(t, called, 2*time.Second, "rc ctx not received")
	if f.typ != websocket.BinaryMessage || string(f.data) != "rc-ctx" {
		t.Fatalf("rc ctx frame typ=%d data=%q", f.typ, f.data)
	}
	syncCalls.Store(0)
	if err := rc.SendTextOwnedContext(context.Background(), []byte("rc-ctx-text"), func() { syncCalls.Add(1) }); err != nil || syncCalls.Load() != 1 {
		t.Fatalf("SendTextOwnedContext err=%v calls=%d", err, syncCalls.Load())
	}
	f = asyncRecvFrameWithin(t, called, 2*time.Second, "rc ctx text not received")
	if f.typ != websocket.TextMessage || string(f.data) != "rc-ctx-text" {
		t.Fatalf("rc ctx text frame typ=%d data=%q", f.typ, f.data)
	}

	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	calls.Store(0)
	if err := rc.SendBytesOwned([]byte("closed"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
		t.Fatalf("closed SendBytesOwned err=%v calls=%d", err, calls.Load())
	}
}
