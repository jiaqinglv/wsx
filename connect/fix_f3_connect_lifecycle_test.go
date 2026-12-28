package connect

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

func TestFixF3ReconnectCloseFromAsyncOnError(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		},
		MinBackoff: time.Millisecond,
		MaxBackoff: time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	cur := rc.Current()
	if cur == nil {
		t.Fatal("expected current session after Start")
	}
	entered := make(chan struct{})
	closeErr := make(chan error, 1)
	var once sync.Once
	rc.SetOnError(func(ws.EventError, error) {
		once.Do(func() {
			close(entered)
			closeErr <- rc.Close()
		})
	})
	// 触发会话异步错误通知 worker -> OnError 内重入 Close。
	cur.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("boom"))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect OnError not invoked")
	}
	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatalf("reconnect Close from OnError: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close from async OnError blocked")
	}
	select {
	case <-rc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect Done not closed")
	}
	waitFor(t, 2*time.Second, func() bool {
		_, status := cur.getConn()
		return status == ws.CLOSED && cur.closeComplete()
	}, "underlying session not fully closed")
}

func TestFixF3ClientServerStopReentrantFromOnCloseWait(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var s WebSocketClientServer
	s.CloseTimeout = 2 * time.Second
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c, err := s.NewClientConnect(&ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	proceed := make(chan struct{})
	inner := make(chan error, 1)
	c.OnClose = func(int64, string) error {
		close(entered)
		<-proceed
		inner <- s.Stop(context.Background())
		return nil
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	<-entered
	stop1 := make(chan error, 1)
	go func() { stop1 <- s.Stop(context.Background()) }()
	waitFor(t, 2*time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.stopping
	}, "Stop#1 did not start")
	close(proceed)
	select {
	case err := <-inner:
		if !errors.Is(err, ErrStopFromClientCloseCallback) {
			t.Fatalf("reentrant Stop err=%v, want ErrStopFromClientCloseCallback", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reentrant Stop deadlocked")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("external Close err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("external Close did not finish")
	}
	select {
	case err := <-stop1:
		if err != nil {
			t.Fatalf("Stop#1 err=%v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Stop#1 did not finish")
	}
}

func TestFixF3BeginCloseOnReleaseReentrantCloseFast(t *testing.T) {
	q := newSendQueue(SendQueueConfig{
		Enabled:           true,
		Size:              1,
		MaxQueuedBytes:    1024,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
		FullPolicy:        SendFullPolicyWait,
		MaxWaiters:        4,
		MaxWaiterBytes:    1024,
	})
	c := &ClientConnect{
		status:    ws.CONNECTED,
		authReady: true,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    newBenchLogging(),
		sendQueue: q,
	}
	var (
		reentrantErr error
		closedBefore bool
		releaseCalls atomic.Int32
		closeElapsed time.Duration
	)
	lease := clientstate.NewPayloadLease(func() {
		releaseCalls.Add(1)
		select {
		case <-c.closed:
			closedBefore = true
		default:
		}
		start := time.Now()
		reentrantErr = c.Close()
		closeElapsed = time.Since(start)
	})
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{kind: asyncFrameData, data: []byte("fill"), size: 4}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("fill queue: %v", err)
	}
	lease.Enqueue()
	if _, err := q.enqueueDataWaitLocked(asyncFrame{kind: asyncFrameData, data: []byte("wait"), size: 4, lease: lease}); err != nil {
		q.mu.Unlock()
		t.Fatalf("enqueue waiter: %v", err)
	}
	q.mu.Unlock()
	owner, st := c.beginCloseContext(context.Background())
	if !owner {
		t.Fatal("expected owner close")
	}
	if releaseCalls.Load() != 1 {
		t.Fatalf("onRelease calls=%d, want 1", releaseCalls.Load())
	}
	if !closedBefore {
		t.Fatal("closed channel must be closed before onRelease callback")
	}
	if !errors.Is(reentrantErr, ws.ErrCloseInProgress) {
		t.Fatalf("reentrant Close err=%v, want ErrCloseInProgress", reentrantErr)
	}
	if closeElapsed > 200*time.Millisecond {
		t.Fatalf("reentrant Close blocked for %v", closeElapsed)
	}
	_ = c.runCloseContext(context.Background(), st)
}

func TestFixF3ReconnectCloseContextWaitChannelReuse(t *testing.T) {
	rc := &ReconnectClient{
		ctx:    context.Background(),
		closed: make(chan struct{}),
		conf:   ReconnectConfig{CloseTimeout: time.Millisecond},
	}
	rc.reconnectWg.Add(1)
	first := rc.reconnectWaitDoneChan()
	for i := 0; i < 32; i++ {
		if err := rc.CloseContext(context.Background()); !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("CloseContext #%d err=%v, want ErrCloseTimeout", i, err)
		}
	}
	if got := rc.reconnectWaitDoneChan(); got != first {
		t.Fatal("reconnect wait channel must be reused across CloseContext calls")
	}
	rc.reconnectWg.Done()
	if err := rc.CloseContext(context.Background()); err != nil {
		t.Fatalf("CloseContext after loop exit err=%v", err)
	}
}

func TestFixF3HeartbeatWaitersBounded(t *testing.T) {
	q := newSendQueue(SendQueueConfig{
		Enabled:           true,
		Size:              2,
		MaxQueuedBytes:    1024,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
		FullPolicy:        SendFullPolicyReject,
		MaxWaiters:        1,
		MaxWaiterBytes:    1024,
	})
	q.started = true
	c := &ClientConnect{
		status:    ws.CONNECTED,
		authReady: true,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    newBenchLogging(),
		sendQueue: q,
	}
	first := make(chan error, 1)
	go func() { first <- c.requestAsyncHeartbeat() }()
	waitFor(t, time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.hbPending && len(q.hbWaiters) == 1
	}, "first heartbeat waiter not registered")
	if err := c.requestAsyncHeartbeat(); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("second heartbeat err=%v, want ErrSendQueueFull", err)
	}
	owner, st := c.beginCloseContext(context.Background())
	if !owner {
		t.Fatal("expected owner close")
	}
	_ = c.runCloseContext(context.Background(), st)
	select {
	case err := <-first:
		if !errors.Is(err, errConnectionClosed) {
			t.Fatalf("first heartbeat err=%v, want connection closed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("heartbeat waiter not released by close")
	}
}

func TestFixF3WriteAsyncFramePanicReleasesLease(t *testing.T) {
	var releases atomic.Int32
	lease := clientstate.NewPayloadLease(func() { releases.Add(1) })
	lease.Enqueue()
	lease.StartWrite()
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		_ = runAsyncLeaseWrite(lease, func() error {
			panic("write panic")
		})
	}()
	if panicked == nil {
		t.Fatal("expected write panic to propagate")
	}
	if releases.Load() != 1 {
		t.Fatalf("onRelease calls=%d, want 1", releases.Load())
	}
	if state := lease.State(); state != clientstate.LeaseReleased {
		t.Fatalf("lease state=%v, want LeaseReleased", state)
	}
	// 正常错误路径同样恰好释放一次。
	lease2 := clientstate.NewPayloadLease(func() { releases.Add(1) })
	lease2.Enqueue()
	lease2.StartWrite()
	if err := runAsyncLeaseWrite(lease2, func() error { return errors.New("write err") }); err == nil {
		t.Fatal("expected write error")
	}
	if releases.Load() != 2 {
		t.Fatalf("onRelease total=%d, want 2", releases.Load())
	}
}

func TestFixF3AsyncWorkerLifecycleBounded(t *testing.T) {
	h := &blockingLogHandler{entered: make(chan struct{}), release: make(chan struct{})}
	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    slog.New(h),
	}
	c.enqueueAsyncLog(slog.LevelError, "blocked log")
	select {
	case <-h.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async log worker not entered")
	}
	start := time.Now()
	c.waitAsyncWorkersBounded(20 * time.Millisecond)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("bounded wait exceeded: %v", elapsed)
	}
	if c.asyncWorkersDoneChan() == nil {
		t.Fatal("worker should still be tracked while blocked")
	}
	close(h.release)
	waitFor(t, 2*time.Second, func() bool { return c.asyncWorkersDoneChan() == nil }, "worker lifecycle not cleared")
}

func TestFixF3ReconnectStartCloseConcurrent(t *testing.T) {
	for i := 0; i < 8; i++ {
		ts := newTestWSServer(t, nil)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:    ts.wsURL,
				NoAuth:        true,
				HeartbeatTime: time.Hour,
			},
			MinBackoff:   time.Millisecond,
			MaxBackoff:   time.Millisecond,
			Jitter:       -1,
			CloseTimeout: 500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		startErr := make(chan error, 1)
		go func() { startErr <- rc.Start() }()
		closeErr := make(chan error, 1)
		go func() { closeErr <- rc.Close() }()
		select {
		case err := <-startErr:
			if err != nil && !errors.Is(err, ErrReconnectClientClosed) {
				t.Fatalf("Start err=%v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Start did not finish")
		}
		select {
		case err := <-closeErr:
			if err != nil {
				t.Fatalf("Close err=%v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close did not finish")
		}
		if got := rc.Current(); got != nil {
			t.Fatal("Current should be nil after close")
		}
	}
}
