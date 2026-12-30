package connect

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

type coverageDoneNilErrCtx struct{}

func (coverageDoneNilErrCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (coverageDoneNilErrCtx) Done() <-chan struct{}       { return nil }
func (coverageDoneNilErrCtx) Err() error                  { return errors.New("ctx error") }
func (coverageDoneNilErrCtx) Value(any) any               { return nil }

func TestCoverageAsyncSendRemainingBranches(t *testing.T) {
	// enqueueDataWaitLocked single-frame size limit.
	q := newSendQueue(asyncSendQueueConfig(1, 4))
	if _, err := q.enqueueDataWaitLocked(asyncFrame{size: 5}); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("wait frame too large err=%v", err)
	}

	// reject policy full path and q==nil branch.
	q2 := newSendQueue(asyncSendQueueConfig(1, 4))
	q2.started = true
	c2 := &ClientConnect{status: ws.CONNECTED, authReady: true, rwMutex: new(sync.RWMutex), closed: make(chan struct{}), sendQueue: q2}
	if err := c2.enqueueAsyncDataOwnedContextWithTrigger(context.Background(), websocket.BinaryMessage, []byte("a"), nil, false); err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	if err := c2.enqueueAsyncDataOwnedContextWithTrigger(context.Background(), websocket.BinaryMessage, []byte("b"), nil, false); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full enqueue err=%v, want ErrSendQueueFull", err)
	}
	cNil := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	if err := cNil.enqueueAsyncDataCopyContext(context.Background(), websocket.BinaryMessage, []byte("x")); !errors.Is(err, errAsyncNotStarted) {
		t.Fatalf("nil queue copy ctx err=%v", err)
	}
	if err := cNil.enqueueAsyncDataOwnedContextWithTrigger(context.Background(), websocket.BinaryMessage, []byte("x"), nil, false); !errors.Is(err, errAsyncNotStarted) {
		t.Fatalf("nil queue owned err=%v", err)
	}

	// copy context nil ctx and canceled ctx.
	q3 := newSendQueue(asyncSendQueueConfig(2, 16))
	q3.started = true
	c3 := &ClientConnect{status: ws.CONNECTED, authReady: true, rwMutex: new(sync.RWMutex), closed: make(chan struct{}), sendQueue: q3}
	if err := c3.enqueueAsyncDataCopyContext(nil, websocket.BinaryMessage, []byte("z")); err != nil {
		t.Fatalf("copy nil ctx: %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c3.enqueueAsyncDataCopyContext(canceled, websocket.BinaryMessage, []byte("z")); !errors.Is(err, context.Canceled) {
		t.Fatalf("copy canceled ctx err=%v", err)
	}

	// waitForGrant timer branch with cancelled-but-Done-nil context error.
	cfg := asyncSendQueueConfig(2, 16)
	cfg.FullPolicy = SendFullPolicyWait
	cfg.WaitTimeout = time.Millisecond
	norm, err := normalizeSendQueueConfig(cfg, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	qw := newSendQueue(norm)
	w := &asyncWaiter{bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	qw.mu.Lock()
	qw.appendWaiterLocked(w)
	qw.mu.Unlock()
	if err := qw.waitForGrant(coverageDoneNilErrCtx{}, w, w.done); err == nil || err.Error() != "ctx error" {
		t.Fatalf("waitForGrant timer ctx err=%v", err)
	}

	// requestAsyncHeartbeat fallback when maxWaiters <= 0.
	qhb := &sendQueue{started: true}
	qhb.cond = sync.NewCond(&qhb.mu)
	chb := &ClientConnect{status: ws.CONNECTED, authReady: true, rwMutex: new(sync.RWMutex), closed: make(chan struct{}), sendQueue: qhb}
	hbDone := make(chan error, 1)
	go func() { hbDone <- chb.requestAsyncHeartbeat() }()
	deadline := time.Now().Add(time.Second)
	for {
		qhb.mu.Lock()
		n := len(qhb.hbWaiters)
		var waiter chan error
		if n > 0 {
			waiter = qhb.hbWaiters[0]
		}
		qhb.mu.Unlock()
		if waiter != nil {
			waiter <- nil
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("heartbeat waiter not queued")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-hbDone:
		if err != nil {
			t.Fatalf("requestAsyncHeartbeat err=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("requestAsyncHeartbeat did not return")
	}
}

func TestCoverageClientContextHelperBranches(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.beginAsyncWorker()
	nilClient.endAsyncWorker()
	if nilClient.asyncWorkersDoneChan() != nil {
		t.Fatal("nil client workers done chan should be nil")
	}
	if stop, panicked := contextAfterFunc(nil, func() {}); stop != nil || panicked != nil {
		t.Fatalf("contextAfterFunc(nil) stop=%v panicked=%v", stop != nil, panicked != nil)
	}
	if stop, panicked := contextAfterFunc(connectCovPanicContext{}, func() {}); stop != nil || panicked == nil {
		t.Fatalf("contextAfterFunc(panic) stop=%v panicked=%v", stop != nil, panicked != nil)
	}
	if done := safeContextDone(connectCovPanicContext{}); done != nil {
		t.Fatal("safeContextDone panic should return nil")
	}
}

func TestCoverageStartContextWatchBranches(t *testing.T) {
	// panicked context path.
	closedClient := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex), closed: make(chan struct{}), closeDone: make(chan struct{})}
	close(closedClient.closeDone)
	released := make(chan struct{}, 1)
	markRelease := func() {
		select {
		case released <- struct{}{}:
		default:
		}
	}
	closedClient.startContextWatch(connectCovPanicContext{}, markRelease)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("panicked context should call release")
	}

	// nil ctx -> stop == nil path.
	closedClient.startContextWatch(nil, markRelease)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("nil ctx should call release")
	}

	// already-closed client path with stop() returning true.
	tctx := newTrackingAfterFuncContext()
	closedClient.startContextWatch(tctx, markRelease)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("closed client should stop and release watch")
	}

	// panic inside watch Close recovered by watch defer.
	watchCtx := newTrackingAfterFuncContext()
	c := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{}), closeDone: make(chan struct{})}
	close(c.closeDone)
	c.startContextWatch(watchCtx, markRelease)
	c.rwMutex.Lock()
	c.ctxWatchStop = func() bool { panic("watch close panic") }
	c.rwMutex.Unlock()
	watchCtx.cancel()
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("watch panic path should call release")
	}

	// direct watchContext canceled ctx branch.
	wc := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	wc.watchContext(canceled)
}

func TestCoverageProtocolAutoDecodeAndCommit(t *testing.T) {
	p := connectProtocolForConfig("auto", false)
	p.lockAutoInbound(protocol.CodecV1{})
	v2Frame := connectV2Frame(t, 100, []byte("v2"))
	if _, _, protoErr, err := p.decodeUnlockedAuto(protocol.CodecV2{}, v2Frame, 0); !protoErr || !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("decodeUnlockedAuto mismatch err=%v protoErr=%v", err, protoErr)
	}
	auto := connectProtocolForConfig("auto", false)
	if _, _, protoErr, err := auto.decodeInbound(v2Frame, 1); !protoErr || !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("auto unlocked decode max err=%v protoErr=%v", err, protoErr)
	}
	locked := connectProtocolForConfig("auto", false)
	locked.lockAutoInbound(protocol.CodecV2{})
	if _, _, protoErr, err := locked.decodeInbound(v2Frame, 1); !protoErr || !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("auto locked decode max err=%v protoErr=%v", err, protoErr)
	}
	lockedV2 := connectProtocolForConfig("auto", false)
	lockedV2.lockAutoInbound(protocol.CodecV2{})
	if typ, payload, protoErr, err := lockedV2.decodeInbound(v2Frame, 0); err != nil || protoErr || typ != 100 || string(payload) != "v2" {
		t.Fatalf("locked v2 fast path typ=%v payload=%q protoErr=%v err=%v", typ, payload, protoErr, err)
	}
	if _, _, protoErr, err := lockedV2.decodeInbound([]byte{0x57}, 0); !protoErr || err == nil {
		t.Fatalf("locked v2 short frame protoErr=%v err=%v", protoErr, err)
	}
	lockedV1 := connectProtocolForConfig("auto", false)
	lockedV1.lockAutoInbound(protocol.CodecV1{})
	if _, _, protoErr, err := lockedV1.decodeInbound([]byte{0, 0, 0, 1}, 1); !protoErr || !errors.Is(err, ws.ErrMessageTooLarge) {
		t.Fatalf("locked v1 decode error protoErr=%v err=%v", protoErr, err)
	}
}

func TestCoverageEffectiveTLSClientConfigDefaultDialerNil(t *testing.T) {
	old := websocket.DefaultDialer
	defer func() { websocket.DefaultDialer = old }()
	if got := effectiveTLSClientConfig(&ClientConfig{TLSClientConfig: &tlsConfigMarker}); got != &tlsConfigMarker {
		t.Fatal("explicit TLS config mismatch")
	}
	if got := effectiveTLSClientConfig(nil); got != old.TLSClientConfig {
		t.Fatal("default dialer TLS config mismatch")
	}
	websocket.DefaultDialer = nil
	if got := effectiveTLSClientConfig(nil); got != nil {
		t.Fatalf("nil default dialer TLS config = %v", got)
	}
	if got := effectiveTLSClientConfig(&ClientConfig{}); got != nil {
		t.Fatalf("empty config nil default dialer TLS config = %v", got)
	}
}

var tlsConfigMarker = tls.Config{ServerName: "coverage-marker"}

func TestCoverageReconnectRemainingBranches(t *testing.T) {
	// adoptSession replacing an existing current session releases old slot.
	oldClient := &ClientConnect{}
	newClient := &ClientConnect{}
	rc := &ReconnectClient{ctx: context.Background(), current: oldClient}
	if !rc.adoptSession(newClient) {
		t.Fatal("adoptSession should succeed")
	}
	if rc.current != newClient {
		t.Fatal("adoptSession did not replace current")
	}
	rc.reconnectWg.Done()

	// reconnectDelay NaN and MaxInt64 clamps.
	nanRC := &ReconnectClient{
		conf:      ReconnectConfig{MinBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond, Multiplier: 2, Jitter: 0.5},
		randFloat: func() float64 { return math.NaN() },
	}
	if got := nanRC.reconnectDelay(1); got != time.Millisecond {
		t.Fatalf("NaN jitter delay = %v, want min", got)
	}
	maxRC := &ReconnectClient{conf: ReconnectConfig{MinBackoff: time.Duration(math.MaxInt64), MaxBackoff: time.Duration(math.MaxInt64), Multiplier: 2, Jitter: 0}}
	if got := maxRC.reconnectDelay(1); got != time.Duration(math.MaxInt64) {
		t.Fatalf("max delay = %v, want MaxInt64", got)
	}

	// CloseContext waitCloseDone error on stopCloseDone timeout.
	timeoutRC := &ReconnectClient{closed: make(chan struct{}), conf: ReconnectConfig{CloseTimeout: time.Millisecond}}
	timeoutRC.stopCloseDone = make(chan struct{})
	if err := timeoutRC.CloseContext(context.Background()); !errors.Is(err, ws.ErrCloseTimeout) {
		t.Fatalf("CloseContext stopCloseDone err=%v, want ErrCloseTimeout", err)
	}

	// finishDeferredClose backoff loop with cap until Close stops returning ErrCloseInProgress.
	deferredClient := &ClientConnect{
		status:    ws.CLOSED,
		rwMutex:   new(sync.RWMutex),
		closed:    make(chan struct{}),
		closeDone: make(chan struct{}),
		sendQueue: &sendQueue{},
	}
	close(deferredClient.closeDone)
	deferredClient.workerGID.Store(currentGoroutineID())
	done := make(chan struct{})
	go func() {
		time.Sleep(200 * time.Millisecond)
		deferredClient.workerGID.Store(0)
	}()
	(&ReconnectClient{}).finishDeferredClose(deferredClient, done)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("finishDeferredClose did not finish")
	}

	// doStart adopt failure when stopped and no parent cancellation.
	ts := newTestWSServer(t, nil)
	var stoppedRC *ReconnectClient
	stoppedRC, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: ts.wsURL, ProtocolVersion: "v1"},
		AuthProvider: func() ([]byte, error) {
			stoppedRC.mu.Lock()
			stoppedRC.stopped = true
			stoppedRC.stoppedAtomic.Store(true)
			stoppedRC.mu.Unlock()
			return []byte("auth"), nil
		},
	})
	if err != nil {
		t.Fatalf("new reconnect client: %v", err)
	}
	if err := stoppedRC.doStart(); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("doStart stopped err=%v, want ErrReconnectClientClosed", err)
	}
	if err := stoppedRC.CloseContext(context.Background()); err != nil {
		t.Fatalf("stoppedRC close err=%v", err)
	}

	// stop() deferring a reentrant close that returns ErrCloseInProgress.
	stopClient := &ClientConnect{
		status:    ws.CLOSED,
		rwMutex:   new(sync.RWMutex),
		closed:    make(chan struct{}),
		closeDone: make(chan struct{}),
		sendQueue: &sendQueue{},
	}
	close(stopClient.closeDone)
	stopClient.workerGID.Store(currentGoroutineID())
	stopRC := &ReconnectClient{closed: make(chan struct{}), conf: ReconnectConfig{CloseTimeout: time.Second}}
	stopRC.current = stopClient
	stopRC.stop()
	stopClient.workerGID.Store(0)
	select {
	case <-stopRC.stopCloseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("deferred stop close did not finish")
	}
}
