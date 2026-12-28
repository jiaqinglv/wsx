package ws

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

func TestSendOwnedValidationAndImmediateRelease(t *testing.T) {
	// nil client -> ErrInvalidMessage 且回调恰好一次。
	var nilClient *Client
	var calls atomic.Int32
	err := nilClient.SendBytesOwned([]byte("x"), func() { calls.Add(1) })
	if !errors.Is(err, ErrInvalidMessage) || calls.Load() != 1 {
		t.Fatalf("nil client err=%v calls=%d", err, calls.Load())
	}

	// 回调 panic 被隔离且恰好一次语义不受影响。
	panicCalls := 0
	err = nilClient.SendTextOwned([]byte("x"), func() {
		panicCalls++
		panic("release panic")
	})
	if !errors.Is(err, ErrInvalidMessage) || panicCalls != 1 {
		t.Fatalf("panic release err=%v calls=%d", err, panicCalls)
	}

	// nil RWMutex -> ErrClientClosed 且释放。
	uninit := &Client{}
	calls.Store(0)
	err = uninit.SendBytesOwned([]byte("x"), func() { calls.Add(1) })
	if !errors.Is(err, ErrClientClosed) || calls.Load() != 1 {
		t.Fatalf("uninit err=%v calls=%d", err, calls.Load())
	}

	// 已关闭客户端 -> ErrClientClosed 且释放。
	closed := covNewClient(610, &websocket.Conn{}, nil)
	closed.rwMutex.Lock()
	testSetClientStatus(closed, CLOSED)
	closed.rwMutex.Unlock()
	calls.Store(0)
	err = closed.SendBytesOwned([]byte("x"), func() { calls.Add(1) })
	if !errors.Is(err, ErrClientClosed) || calls.Load() != 1 {
		t.Fatalf("closed err=%v calls=%d", err, calls.Load())
	}
}

func TestSendOwnedSyncPath(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	syncClient := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	setRootClientProtocol(syncClient, "v1", false)
	// sendCh 未启用（nil 队列）走同步直写路径，写完成后立即释放。
	var calls atomic.Int32
	if err := syncClient.SendBytesOwned([]byte("sync-payload"), func() { calls.Add(1) }); err != nil {
		t.Fatalf("sync SendBytesOwned: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("sync release calls=%d, want 1", calls.Load())
	}

	// 同步写失败路径：关闭连接后写失败仍需释放一次并返回错误。
	failCC, _, failCleanup := covWSPair(t)
	defer failCleanup()
	failClient := covNewClient(611, failCC, nil)
	setRootClientProtocol(failClient, "v1", false)
	testDisableSendQueue(failClient)
	_ = failCC.Close()
	calls.Store(0)
	err := failClient.SendTextOwned([]byte("fail-payload"), func() { calls.Add(1) })
	if err == nil {
		t.Fatal("sync write on closed conn should fail")
	}
	if calls.Load() != 1 {
		t.Fatalf("sync failure release calls=%d, want 1", calls.Load())
	}
	_ = failClient.Close()
}

func TestSendOwnedQueuedSuccessAndFailure(t *testing.T) {
	// 队列成功路径：writer 写完释放一次。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	client := covNewClient(612, cc, nil)
	setRootClientProtocol(client, "v1", false)
	done := make(chan struct{})
	var calls atomic.Int32
	if err := client.SendBytesOwned([]byte("queued-payload"), func() {
		calls.Add(1)
		close(done)
	}); err != nil {
		t.Fatalf("queued SendBytesOwned: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("queued owned release not called")
	}
	if calls.Load() != 1 {
		t.Fatalf("queued release calls=%d, want 1", calls.Load())
	}
	_ = client.Close()

	// 队列写失败路径：writer 仍退出并释放一次。
	failCC, _, failCleanup := covWSPair(t)
	defer failCleanup()
	failClient := covNewClient(613, failCC, nil)
	setRootClientProtocol(failClient, "v1", false)
	_ = failCC.Close()
	failDone := make(chan struct{})
	var failCalls atomic.Int32
	if err := failClient.SendTextOwned([]byte("queued-fail"), func() {
		failCalls.Add(1)
		close(failDone)
	}); err != nil {
		t.Fatalf("queued send before failure: %v", err)
	}
	select {
	case <-failDone:
	case <-time.After(2 * time.Second):
		t.Fatal("queued failure release not called")
	}
	if failCalls.Load() != 1 {
		t.Fatalf("queued failure release calls=%d, want 1", failCalls.Load())
	}
	_ = failClient.Close()
}

func TestSendOwnedQueueRejectAndBudgetFailure(t *testing.T) {
	// 本地预算不足 -> ErrQueuedBytesExceeded 且释放一次。
	budget := covNewClient(614, &websocket.Conn{}, nil)
	setRootClientProtocol(budget, "v1", false)
	budget.localBudget.SetLimit(1)
	var calls atomic.Int32
	err := budget.SendBytesOwned([]byte("toolong"), func() { calls.Add(1) })
	if !errors.Is(err, ErrQueuedBytesExceeded) || calls.Load() != 1 {
		t.Fatalf("budget failure err=%v calls=%d", err, calls.Load())
	}

	// 队列已满 -> ErrSendQueueFull 且回滚预算并释放一次。
	full := covNewClient(615, &websocket.Conn{}, nil)
	setRootClientProtocol(full, "v1", false)
	full.sendOnce.Do(func() {})
	testSetSendQueue(full, 1)
	testFillSendQueue(full, 1)
	calls.Store(0)
	err = full.SendBytesOwned([]byte("abc"), func() { calls.Add(1) })
	if !errors.Is(err, ErrSendQueueFull) || calls.Load() != 1 {
		t.Fatalf("queue full err=%v calls=%d", err, calls.Load())
	}
	if got := full.localBudget.Used(); got != 0 {
		t.Fatalf("queue full local budget used=%d, want 0", got)
	}
}

func TestSendOwnedDiscardPathsReleaseLease(t *testing.T) {
	// claimInFlight 拒绝（已 finalized）路径释放。
	var claimCalls atomic.Int32
	c := &Client{}
	c.inFlightFinalized = true
	lease := clientstate.NewPayloadLease(func() { claimCalls.Add(1) })
	lease.Enqueue()
	if c.claimInFlight(outboundMessage{lease: lease}) {
		t.Fatal("finalized claimInFlight should fail")
	}
	if claimCalls.Load() != 1 {
		t.Fatalf("claimInFlight discard release calls=%d, want 1", claimCalls.Load())
	}

	// releaseRemainingQueuedMessages 清理路径释放。
	var queueCalls atomic.Int32
	q := &Client{}
	testSetSendQueue(q, 1)
	qLease := clientstate.NewPayloadLease(func() { queueCalls.Add(1) })
	qLease.Enqueue()
	if !testSendEnqueue(q, outboundMessage{lease: qLease}) {
		t.Fatal("enqueue queued lease failed")
	}
	q.releaseRemainingQueuedMessages()
	if queueCalls.Load() != 1 {
		t.Fatalf("remaining queue release calls=%d, want 1", queueCalls.Load())
	}
}
