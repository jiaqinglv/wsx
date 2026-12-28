package ws

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/framepool"
)

func ownedTestClient(t *testing.T, id int64, srv *Server) (*Client, *websocket.Conn) {
	t.Helper()
	cc, peer, cleanup := covWSPair(t)
	c := covNewClient(id, cc, srv)
	c.OnError = func(EventError, error) {}
	// 既有所有权单播测试围绕 v1 原始帧断言；显式固定 v1。
	setRootClientProtocol(c, "v1", false)
	t.Cleanup(func() {
		_ = c.Close()
		cleanup()
	})
	return c, peer
}

func ownedDrainMsgs(c *Client) []outboundMessage {
	return testSendDrain(c, false)
}

func ownedCompleteQueuedMsg(c *Client, msg outboundMessage, writeErr error) {
	if msg.lease != nil {
		msg.lease.StartWrite()
		msg.lease.WriteDone(writeErr)
		msg.lease.Release()
	}
	c.releaseMessageBudget(msg)
}

func TestOwnedPayloadHelpersAndFramePool(t *testing.T) {
	// FramePool 公开别名与构造校验。
	if _, err := NewFramePool(FramePoolConfig{MaxBuffers: 0, MaxBufferBytes: 8, MaxTotalBytes: 8}); !errors.Is(err, framepool.ErrInvalidConfig) {
		t.Fatalf("invalid frame pool err=%v", err)
	}
	pool, err := NewFramePool(FramePoolConfig{MaxBuffers: 1, MaxBufferBytes: 32, MaxTotalBytes: 32, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}
	buf := pool.Acquire(16)
	if len(buf) != 16 {
		t.Fatalf("Acquire len=%d", len(buf))
	}
	if !pool.Put(buf) {
		t.Fatal("Put acquired buffer failed")
	}
	stats := FramePoolStats(pool.Stats())
	if stats.Release != 1 || stats.CurrentBuffers != 1 {
		t.Fatalf("pool stats=%+v", stats)
	}

	// sharedPayloadOwner：基准引用 + 每个收件人租约，归零恰好一次（panic 隔离）。
	var calls atomic.Int32
	owner := newSharedPayloadOwner(func() {
		calls.Add(1)
		panic("owned release panic")
	})
	lease1 := owner.newLease()
	lease2 := owner.newLease()
	if !lease1.Enqueue() || !lease2.Enqueue() {
		t.Fatal("lease enqueue failed")
	}
	if !lease1.StartWrite() || !lease2.StartWrite() {
		t.Fatal("lease start write failed")
	}
	lease1.WriteDone(nil)
	lease2.WriteDone(errors.New("fail"))
	if !lease1.Release() || !lease2.Release() {
		t.Fatal("lease release failed")
	}
	if calls.Load() != 0 {
		t.Fatalf("base ref still held but callback called %d", calls.Load())
	}
	owner.releaseBase()
	owner.releaseBase() // 幂等
	if calls.Load() != 1 {
		t.Fatalf("release callback calls=%d, want 1", calls.Load())
	}

	// nil owner / nil callback / 预置 releaseRun 边界。
	var nilOwner *sharedPayloadOwner
	nilOwner.releaseBase()
	nilOwner.releaseRef()
	if nilOwner.newLease() == nil {
		t.Fatal("nil owner newLease returned nil")
	}
	nilCbOwner := newSharedPayloadOwner(nil)
	nilCbOwner.releaseBase()
	preset := &sharedPayloadOwner{onRelease: func() { calls.Add(1) }}
	preset.remaining.Store(1)
	preset.releaseRun.Store(true)
	preset.releaseRef()
	if calls.Load() != 1 {
		t.Fatalf("preset releaseRun should not run callback, calls=%d", calls.Load())
	}
	invokeOwnedRelease(nil)
	abortOwnedCallback(nil)

	// abortOwnedCallback 对 panic 隔离且恰好一次。
	panicCalls := 0
	abortOwnedCallback(func() {
		panicCalls++
		panic("callback panic")
	})
	if panicCalls != 1 {
		t.Fatalf("abortOwnedCallback panic calls=%d", panicCalls)
	}

	// callOwnedPayload panic 路径中止并重新 panic。
	var panicOwnerCalls atomic.Int32
	panicOwner := newSharedPayloadOwner(func() { panicOwnerCalls.Add(1) })
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("callOwnedPayload should re-panic")
		}
		panicOwner.releaseBase()
		if panicOwnerCalls.Load() != 1 {
			t.Fatalf("panic owner release calls=%d, want 1", panicOwnerCalls.Load())
		}
	}()
	_ = callOwnedPayload(panicOwner, func(*clientstate.PayloadLease) error {
		panic("helper panic")
	})
}

func TestSpaceOwnedUnicastPaths(t *testing.T) {
	t.Run("validation errors release once", func(t *testing.T) {
		var calls atomic.Int32
		cb := func() { calls.Add(1) }
		var nilSpace *Space
		if err := nilSpace.SendBytesOwned(1, []byte("x"), cb); !errors.Is(err, ErrSpaceNotFound) || calls.Load() != 1 {
			t.Fatalf("nil space err=%v calls=%d", err, calls.Load())
		}
		calls.Store(0)
		if err := nilSpace.SendTextOwned(1, []byte("x"), cb); !errors.Is(err, ErrSpaceNotFound) || calls.Load() != 1 {
			t.Fatalf("nil space text err=%v calls=%d", err, calls.Load())
		}

		sp, err := NewSpace("owned-del", nil)
		if err != nil {
			t.Fatal(err)
		}
		sp.markDeleted()
		calls.Store(0)
		if err := sp.SendBytesOwned(1, []byte("x"), cb); !errors.Is(err, ErrSpaceDeleted) || calls.Load() != 1 {
			t.Fatalf("deleted space err=%v calls=%d", err, calls.Load())
		}
		calls.Store(0)
		if err := sp.SendTextOwned(1, []byte("x"), cb); !errors.Is(err, ErrSpaceDeleted) || calls.Load() != 1 {
			t.Fatalf("deleted space text err=%v calls=%d", err, calls.Load())
		}

		live, err := NewSpace("owned-missing", nil)
		if err != nil {
			t.Fatal(err)
		}
		calls.Store(0)
		if err := live.SendBytesOwned(999, []byte("x"), cb); !errors.Is(err, ErrClientNotFound) || calls.Load() != 1 {
			t.Fatalf("missing target err=%v calls=%d", err, calls.Load())
		}
	})

	t.Run("sync write and write failure", func(t *testing.T) {
		c, peer := ownedTestClient(t, 1, nil)
		testDisableSendQueue(c) // 强制同步直写
		sp := sfbJoinSpace(t, "owned-sync", c)
		var calls atomic.Int32
		payload := []byte("owned-sync-payload")
		if err := sp.SendBytesOwned(c.ID, payload, func() { calls.Add(1) }); err != nil {
			t.Fatalf("SendBytesOwned sync: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("sync release calls=%d, want 1", calls.Load())
		}
		mt, got := supportReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(got) != string(payload) {
			t.Fatalf("sync frame mt=%d payload=%q", mt, got)
		}

		// 文本同步成功。
		calls.Store(0)
		if err := sp.SendTextOwned(c.ID, []byte("owned-sync-text"), func() { calls.Add(1) }); err != nil {
			t.Fatalf("SendTextOwned sync: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("sync text release calls=%d", calls.Load())
		}
		mt, got = supportReadMessage(t, peer)
		if mt != websocket.TextMessage || string(got) != "owned-sync-text" {
			t.Fatalf("sync text mt=%d payload=%q", mt, got)
		}

		// 同步写失败仍释放一次。
		failCC, failPeer, failCleanup := covWSPair(t)
		defer failCleanup()
		failClient := covNewClient(2, failCC, nil)
		testDisableSendQueue(failClient)
		failSP := sfbJoinSpace(t, "owned-sync-fail", failClient)
		_ = failCC.Close()
		_ = failPeer.Close()
		calls.Store(0)
		if err := failSP.SendTextOwned(failClient.ID, []byte("fail"), func() { calls.Add(1) }); err == nil {
			t.Fatal("sync write on closed conn should fail")
		}
		if calls.Load() != 1 {
			t.Fatalf("sync fail release calls=%d, want 1", calls.Load())
		}
		_ = failClient.Close()
	})

	t.Run("queue success and writer release", func(t *testing.T) {
		c, peer := ownedTestClient(t, 3, nil)
		sp := sfbJoinSpace(t, "owned-queue", c)
		released := make(chan struct{})
		var calls atomic.Int32
		payload := []byte("owned-queue-payload")
		if err := sp.SendBytesOwned(c.ID, payload, func() {
			calls.Add(1)
			close(released)
		}); err != nil {
			t.Fatalf("SendBytesOwned queued: %v", err)
		}
		mt, got := supportReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(got) != string(payload) {
			t.Fatalf("queued frame mt=%d payload=%q", mt, got)
		}
		select {
		case <-released:
		case <-time.After(2 * time.Second):
			t.Fatal("queued owned release not called")
		}
		if calls.Load() != 1 {
			t.Fatalf("queued release calls=%d", calls.Load())
		}
		if err := c.Close(); err != nil {
			t.Fatalf("close client: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("release after close calls=%d", calls.Load())
		}
	})

	t.Run("queue reject and helper error release", func(t *testing.T) {
		// 队列满路径：writer 禁用，队列预置一条后 SendBytesOwned 返回 ErrSendQueueFull 并释放。
		full := covNewClient(4, &websocket.Conn{}, nil)
		setRootClientProtocol(full, "v1", false)
		full.sendOnce.Do(func() {})
		testSetSendQueue(full, 1)
		testFillSendQueue(full, 1)
		sp := sfbJoinSpace(t, "owned-full", full)
		var calls atomic.Int32
		if err := sp.SendBytesOwned(full.ID, []byte("x"), func() { calls.Add(1) }); !errors.Is(err, ErrSendQueueFull) || calls.Load() != 1 {
			t.Fatalf("queue full err=%v calls=%d", err, calls.Load())
		}
		if _, ok := testSendTryDequeue(full); !ok {
			t.Fatal("expected queued placeholder message")
		}

		// 已关闭客户端：WithLease defer 中止租约。
		closed := covNewClient(5, &websocket.Conn{}, nil)
		setRootClientProtocol(closed, "v1", false)
		closed.sendOnce.Do(func() {})
		closedSP := sfbJoinSpace(t, "owned-closed", closed)
		closed.rwMutex.Lock()
		testSetClientStatus(closed, CLOSED)
		closed.rwMutex.Unlock()
		calls.Store(0)
		if err := closedSP.SendTextOwned(closed.ID, []byte("x"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
			t.Fatalf("closed client err=%v calls=%d", err, calls.Load())
		}

		// RecheckAuth 回调路径（成功与拒绝）。
		authSP, err := NewSpace("owned-auth", func(*Client) bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		authSP.SetRequireAuth(false)
		authSP.SetRecheckAuthOnSend(true)
		authClient := sfbClient(6, nil)
		if err := authSP.Join(authClient); err != nil {
			t.Fatal(err)
		}
		calls.Store(0)
		if err := authSP.SendBytesOwned(authClient.ID, []byte("auth-ok"), func() { calls.Add(1) }); err != nil {
			t.Fatalf("recheck auth send: %v", err)
		}
		msgs := ownedDrainMsgs(authClient)
		if len(msgs) != 1 {
			t.Fatalf("auth owned msgs=%d", len(msgs))
		}
		ownedCompleteQueuedMsg(authClient, msgs[0], nil)
		if calls.Load() != 1 {
			t.Fatalf("auth owned release calls=%d", calls.Load())
		}

		allowDeny := true
		denySP, err := NewSpace("owned-auth-deny", func(*Client) bool { return allowDeny })
		if err != nil {
			t.Fatal(err)
		}
		denySP.SetRequireAuth(false)
		denySP.SetRecheckAuthOnSend(true)
		denyClient := sfbClient(7, nil)
		if err := denySP.Join(denyClient); err != nil {
			t.Fatal(err)
		}
		allowDeny = false
		calls.Store(0)
		if err := denySP.SendTextOwned(denyClient.ID, []byte("deny"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
			t.Fatalf("recheck auth deny err=%v calls=%d", err, calls.Load())
		}
	})
}

func TestSpaceOwnedBroadcastSharedPayload(t *testing.T) {
	t.Run("shared ref waits for every writer", func(t *testing.T) {
		c1, peer := ownedTestClient(t, 11, nil)
		c2 := sfbClient(12, nil)
		sp := sfbJoinSpace(t, "owned-bc-shared", c1, c2)
		released := make(chan struct{})
		var calls atomic.Int32
		payload := []byte("shared-payload")
		errs := sp.SendAllBytesOwned(0, payload, func() {
			calls.Add(1)
			close(released)
		})
		if len(errs) != 0 {
			t.Fatalf("SendAllBytesOwned errs=%v", errs)
		}
		mt, got := supportReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(got) != string(payload) {
			t.Fatalf("broadcast frame mt=%d payload=%q", mt, got)
		}
		// c2 writer 未退出前不得释放共享 payload。
		select {
		case <-released:
			t.Fatal("shared payload released before all writers exited")
		default:
		}
		msgs := ownedDrainMsgs(c2)
		if len(msgs) != 1 {
			t.Fatalf("c2 queued msgs=%d", len(msgs))
		}
		ownedCompleteQueuedMsg(c2, msgs[0], nil)
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "shared release not called")
		select {
		case <-released:
		default:
			t.Fatal("shared release channel not closed")
		}

		// 文本广播成功路径。
		calls.Store(0)
		errs = sp.SendAllTextOwned(0, []byte("shared-text"), func() { calls.Add(1) })
		if len(errs) != 0 {
			t.Fatalf("SendAllTextOwned errs=%v", errs)
		}
		mt, got = supportReadMessage(t, peer)
		if mt != websocket.TextMessage || string(got) != "shared-text" {
			t.Fatalf("text broadcast mt=%d payload=%q", mt, got)
		}
		msgs = ownedDrainMsgs(c2)
		if len(msgs) != 1 {
			t.Fatalf("c2 text msgs=%d", len(msgs))
		}
		ownedCompleteQueuedMsg(c2, msgs[0], nil)
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "text release not called")
	})

	t.Run("validation and empty paths release once", func(t *testing.T) {
		var nilSpace *Space
		var calls atomic.Int32
		if errs := nilSpace.SendAllBytesOwned(0, []byte("x"), func() { calls.Add(1) }); errs != nil || calls.Load() != 1 {
			t.Fatalf("nil space errs=%v calls=%d", errs, calls.Load())
		}
		calls.Store(0)
		if errs := nilSpace.SendAllTextOwned(0, []byte("x"), func() { calls.Add(1) }); errs != nil || calls.Load() != 1 {
			t.Fatalf("nil space text errs=%v calls=%d", errs, calls.Load())
		}

		sp, err := NewSpace("owned-bc-del", nil)
		if err != nil {
			t.Fatal(err)
		}
		sp.markDeleted()
		calls.Store(0)
		if errs := sp.SendAllBytesOwned(0, []byte("x"), func() { calls.Add(1) }); len(errs) != 1 || !errors.Is(errs[0], ErrSpaceDeleted) || calls.Load() != 1 {
			t.Fatalf("deleted broadcast errs=%v calls=%d", errs, calls.Load())
		}
		calls.Store(0)
		if errs := sp.SendAllTextOwned(0, []byte("x"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
			t.Fatalf("deleted text broadcast errs=%v calls=%d", errs, calls.Load())
		}

		empty, err := NewSpace("owned-bc-empty", nil)
		if err != nil {
			t.Fatal(err)
		}
		calls.Store(0)
		if errs := empty.SendAllBytesOwned(0, []byte("x"), func() { calls.Add(1) }); errs != nil || calls.Load() != 1 {
			t.Fatalf("empty broadcast errs=%v calls=%d", errs, calls.Load())
		}

		// panic 回调被隔离。
		panicCalls := 0
		if errs := empty.SendAllTextOwned(0, nil, func() { panicCalls++; panic("panic") }); errs != nil || panicCalls != 1 {
			t.Fatalf("panic broadcast errs=%v calls=%d", errs, panicCalls)
		}
	})

	t.Run("recheck auth and skipped recipients", func(t *testing.T) {
		allow := true
		authSP, err := NewSpace("owned-bc-auth", func(*Client) bool { return allow })
		if err != nil {
			t.Fatal(err)
		}
		authSP.SetRequireAuth(false)
		authSP.SetRecheckAuthOnSend(true)
		c1 := sfbClient(21, nil)
		if err := authSP.Join(c1); err != nil {
			t.Fatal(err)
		}
		allow = false
		var calls atomic.Int32
		errs := authSP.SendAllBytesOwned(0, []byte("deny"), func() { calls.Add(1) })
		if len(errs) != 1 || calls.Load() != 1 {
			t.Fatalf("recheck deny errs=%v calls=%d", errs, calls.Load())
		}

		// 关闭成员静默跳过；有效成员仍收到并释放共享 payload。
		okClient, peer := ownedTestClient(t, 22, nil)
		closed := covNewClient(23, &websocket.Conn{}, nil)
		closed.sendOnce.Do(func() {})
		sp := sfbJoinSpace(t, "owned-bc-skip", okClient, closed)
		closed.rwMutex.Lock()
		testSetClientStatus(closed, CLOSED)
		closed.rwMutex.Unlock()
		calls.Store(0)
		errs = sp.SendAllTextOwned(0, []byte("skip-ok"), func() { calls.Add(1) })
		if len(errs) != 0 {
			t.Fatalf("skip broadcast errs=%v", errs)
		}
		mt, got := supportReadMessage(t, peer)
		if mt != websocket.TextMessage || string(got) != "skip-ok" {
			t.Fatalf("skip broadcast frame mt=%d payload=%q", mt, got)
		}
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "skip broadcast release not called")
	})

	t.Run("shared frame budget with owned leases", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		c1 := sfbClient(31, srv)
		c2 := sfbClient(32, srv)
		closed := sfbClient(33, srv)
		sp := sfbJoinSpace(t, "owned-sfb", c1, c2, closed)
		supportSetStatus(closed, CLOSED)
		var calls atomic.Int32
		payload := []byte("owned-frame!")
		errs := sp.SendAllBytesOwned(0, payload, func() { calls.Add(1) })
		if len(errs) != 0 {
			t.Fatalf("frame owned errs=%v", errs)
		}
		if calls.Load() != 0 {
			t.Fatal("frame owned released before writer completion")
		}
		msgs1 := ownedDrainMsgs(c1)
		msgs2 := ownedDrainMsgs(c2)
		if len(msgs1) != 1 || len(msgs2) != 1 {
			t.Fatalf("frame msgs c1=%d c2=%d", len(msgs1), len(msgs2))
		}
		if msgs1[0].frame == nil || msgs1[0].lease == nil || msgs2[0].lease == nil {
			t.Fatalf("frame/lease missing: %+v %+v", msgs1[0], msgs2[0])
		}
		ownedCompleteQueuedMsg(c1, msgs1[0], nil)
		if calls.Load() != 0 {
			t.Fatal("frame owned released before second writer completion")
		}
		ownedCompleteQueuedMsg(c2, msgs2[0], nil)
		if calls.Load() != 1 {
			t.Fatalf("frame owned release calls=%d, want 1", calls.Load())
		}
	})
}

func TestOwnedSendWrappersAndServerSync(t *testing.T) {
	client, _ := ownedTestClient(t, 41, nil)
	other := sfbClient(42, nil)
	sp := sfbJoinSpace(t, "owned-wrap", client, other)
	_ = sp

	var calls atomic.Int32
	// Client 查找失败路径。
	var nilClient *Client
	if errs := nilClient.SendAllSpaceBytesOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("nil client errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := nilClient.SendAllSpaceTextOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("nil client text errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := (&Client{}).SendAllSpaceBytesOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("no spaces errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := (&Client{}).SendAllSpaceTextOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("no spaces text errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := client.SendAllSpaceBytesOwned("missing", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("missing space errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := client.SendAllSpaceTextOwned("missing", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("missing space text errs=%v calls=%d", errs, calls.Load())
	}

	// Client 包装成功路径：排除自身，仅 other 收到。
	calls.Store(0)
	if errs := client.SendAllSpaceBytesOwned("owned-wrap", []byte("wrap-bytes"), func() { calls.Add(1) }); len(errs) != 0 {
		t.Fatalf("client owned bytes errs=%v", errs)
	}
	msgs := ownedDrainMsgs(other)
	if len(msgs) != 1 {
		t.Fatalf("client owned bytes delivered=%d", len(msgs))
	}
	ownedCompleteQueuedMsg(other, msgs[0], nil)
	if calls.Load() != 1 {
		t.Fatalf("client owned bytes release calls=%d", calls.Load())
	}
	calls.Store(0)
	if errs := client.SendAllSpaceTextOwned("owned-wrap", []byte("wrap-text"), func() { calls.Add(1) }); len(errs) != 0 {
		t.Fatalf("client owned text errs=%v", errs)
	}
	msgs = ownedDrainMsgs(other)
	if len(msgs) != 1 {
		t.Fatalf("client owned text delivered=%d", len(msgs))
	}
	ownedCompleteQueuedMsg(other, msgs[0], nil)
	if calls.Load() != 1 {
		t.Fatalf("client owned text release calls=%d", calls.Load())
	}

	// Server 同步包装错误分支。
	var nilSrv *Server
	calls.Store(0)
	if errs := nilSrv.SendAllSpaceBytesOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("nil server errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := nilSrv.SendAllSpaceTextOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("nil server text errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := (&Server{}).SendAllSpaceBytesOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("no spaces server errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := (&Server{}).SendAllSpaceTextOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("no spaces server text errs=%v calls=%d", errs, calls.Load())
	}

	stopped := covManualServer()
	atomic.StoreInt32(&stopped.state, serverStateStopped)
	calls.Store(0)
	if errs := stopped.SendAllSpaceBytesOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || !errors.Is(errs[0], ErrServerClosed) || calls.Load() != 1 {
		t.Fatalf("stopped server errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := stopped.SendAllSpaceTextOwned("x", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("stopped server text errs=%v calls=%d", errs, calls.Load())
	}

	srv := covManualServer()
	srvClient := sfbClient(51, srv)
	srvOther := sfbClient(52, srv)
	srvSpace := sfbJoinSpace(t, "owned-srv", srvClient, srvOther)
	if err := srv.JoinSpace(srvSpace); err != nil {
		t.Fatal(err)
	}
	calls.Store(0)
	if errs := srv.SendAllSpaceBytesOwned("missing", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("server missing space errs=%v calls=%d", errs, calls.Load())
	}
	calls.Store(0)
	if errs := srv.SendAllSpaceTextOwned("missing", []byte("d"), func() { calls.Add(1) }); len(errs) != 1 || calls.Load() != 1 {
		t.Fatalf("server missing space text errs=%v calls=%d", errs, calls.Load())
	}

	calls.Store(0)
	if errs := srv.SendAllSpaceBytesOwned("owned-srv", []byte("srv-bytes"), func() { calls.Add(1) }); len(errs) != 0 {
		t.Fatalf("server owned bytes errs=%v", errs)
	}
	for _, c := range []*Client{srvClient, srvOther} {
		msgs := ownedDrainMsgs(c)
		if len(msgs) != 1 {
			t.Fatalf("server owned bytes msgs=%d", len(msgs))
		}
		ownedCompleteQueuedMsg(c, msgs[0], nil)
	}
	waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "server owned bytes release not called")

	calls.Store(0)
	if errs := srv.SendAllSpaceTextOwned("owned-srv", []byte("srv-text"), func() { calls.Add(1) }); len(errs) != 0 {
		t.Fatalf("server owned text errs=%v", errs)
	}
	for _, c := range []*Client{srvClient, srvOther} {
		msgs := ownedDrainMsgs(c)
		if len(msgs) != 1 {
			t.Fatalf("server owned text msgs=%d", len(msgs))
		}
		ownedCompleteQueuedMsg(c, msgs[0], nil)
	}
	waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "server owned text release not called")
}

func TestOwnedAsyncBroadcastPaths(t *testing.T) {
	t.Run("submit failures release once", func(t *testing.T) {
		ctx := context.Background()
		var calls atomic.Int32
		var nilSrv *Server
		if _, err := nilSrv.SendAllSpaceBytesOwnedAsync(ctx, "x", []byte("d"), func() { calls.Add(1) }); !errors.Is(err, ErrSpaceNotFound) || calls.Load() != 1 {
			t.Fatalf("nil server err=%v calls=%d", err, calls.Load())
		}
		calls.Store(0)
		if _, err := nilSrv.SendAllSpaceTextOwnedAsync(ctx, "x", []byte("d"), func() { calls.Add(1) }); !errors.Is(err, ErrSpaceNotFound) || calls.Load() != 1 {
			t.Fatalf("nil server text err=%v calls=%d", err, calls.Load())
		}

		disabled := asyncTestServer(t, nil)
		disabled.cfg.SpaceBroadcastAsyncEnabled = false
		calls.Store(0)
		if _, err := disabled.SendAllSpaceBytesOwnedAsync(ctx, "x", []byte("d"), func() { calls.Add(1) }); !errors.Is(err, ErrSpaceBroadcastDisabled) || calls.Load() != 1 {
			t.Fatalf("disabled err=%v calls=%d", err, calls.Load())
		}

		srv := asyncTestServer(t, nil)
		asyncRegisterSpace(t, srv, "owned-async-missing")
		calls.Store(0)
		if _, err := srv.SendAllSpaceTextOwnedAsync(ctx, "missing", []byte("d"), func() { calls.Add(1) }); err == nil || calls.Load() != 1 {
			t.Fatalf("missing space err=%v calls=%d", err, calls.Load())
		}
	})

	t.Run("non-frame success with cancel keeps queued lease", func(t *testing.T) {
		srv := asyncTestServer(t, func(cfg *WSConfig) {
			cfg.SpaceBroadcastWorkers = 1
		})
		sp := asyncRegisterSpace(t, srv, "owned-async-basic")
		c := asyncJoinClient(t, srv, sp, 1)
		var calls atomic.Int32
		payload := []byte("owned-async")
		task, err := srv.SendAllSpaceBytesOwnedAsync(context.Background(), "owned-async-basic", payload, func() { calls.Add(1) })
		if err != nil {
			t.Fatalf("owned async submit: %v", err)
		}
		if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
			t.Fatalf("owned async result=%+v err=%v", res, err)
		}
		if calls.Load() != 0 {
			t.Fatal("async owned released before writer completion")
		}
		task.Cancel()
		if calls.Load() != 0 {
			t.Fatal("async cancel released queued payload")
		}
		msgs := ownedDrainMsgs(c)
		if len(msgs) != 1 || msgs[0].lease == nil {
			t.Fatalf("async owned msgs=%+v", msgs)
		}
		ownedCompleteQueuedMsg(c, msgs[0], nil)
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "async owned release not called")

		// 文本空/nil payload 路径。
		calls.Store(0)
		task2, err := srv.SendAllSpaceTextOwnedAsync(context.Background(), "owned-async-basic", nil, func() { calls.Add(1) })
		if err != nil {
			t.Fatalf("owned async text submit: %v", err)
		}
		if res, err := task2.Wait(context.Background()); err != nil || res.Enqueued != 1 {
			t.Fatalf("owned async text result=%+v err=%v", res, err)
		}
		msgs = ownedDrainMsgs(c)
		if len(msgs) != 1 || len(msgs[0].data) != 0 {
			t.Fatalf("async empty payload msgs=%+v", msgs)
		}
		ownedCompleteQueuedMsg(c, msgs[0], nil)
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "async empty release not called")
	})

	t.Run("frame path and skipped recipient", func(t *testing.T) {
		srv := asyncTestServer(t, func(cfg *WSConfig) {
			cfg.SpaceBroadcastWorkers = 1
			cfg.SharedPayloadSingleCharge = true
			cfg.MaxTotalQueuedBytes = 1 << 20
			cfg.SetConfigGeneration(1)
		})
		sp := asyncRegisterSpace(t, srv, "owned-async-frame")
		c1 := asyncJoinClient(t, srv, sp, 11)
		c2 := asyncJoinClient(t, srv, sp, 12)
		closed := asyncJoinClient(t, srv, sp, 13)
		closed.rwMutex.Lock()
		testSetClientStatus(closed, CLOSED)
		closed.rwMutex.Unlock()
		var calls atomic.Int32
		payload := []byte("owned-async-frame")
		task, err := srv.SendAllSpaceBytesOwnedAsync(context.Background(), "owned-async-frame", payload, func() { calls.Add(1) })
		if err != nil {
			t.Fatalf("owned async frame submit: %v", err)
		}
		res, err := task.Wait(context.Background())
		if err != nil || res.Enqueued != 2 || res.Skipped != 1 {
			t.Fatalf("owned async frame result=%+v err=%v", res, err)
		}
		if calls.Load() != 0 {
			t.Fatal("async frame owned released before writers")
		}
		msgs1 := ownedDrainMsgs(c1)
		msgs2 := ownedDrainMsgs(c2)
		if len(msgs1) != 1 || len(msgs2) != 1 {
			t.Fatalf("async frame msgs c1=%d c2=%d", len(msgs1), len(msgs2))
		}
		if msgs1[0].frame == nil || msgs1[0].lease == nil || msgs2[0].lease == nil {
			t.Fatalf("async frame missing frame/lease: %+v %+v", msgs1[0], msgs2[0])
		}
		ownedCompleteQueuedMsg(c1, msgs1[0], nil)
		if calls.Load() != 0 {
			t.Fatal("async frame released before second writer")
		}
		ownedCompleteQueuedMsg(c2, msgs2[0], nil)
		waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "async frame release not called")
	})
}
