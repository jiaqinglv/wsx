package connect

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestCov100CloseClientWithContextWaitDone(t *testing.T) {
	// waitDone 已关闭 -> 直接返回 nil。
	closedClient := connectCovManualClient()
	closedClient.rwMutex.Lock()
	closedClient.status = ws.CLOSED
	closedClient.closeDone = make(chan struct{})
	close(closedClient.closeDone)
	closedClient.rwMutex.Unlock()
	if err := closeClientWithContextLogger(context.Background(), closedClient, slog.Default()); err != nil {
		t.Fatalf("closed waitDone err = %v", err)
	}

	// waitDone 未关闭且 ctx 取消 -> 返回 ctx.Err。
	waitClient := connectCovManualClient()
	waitClient.rwMutex.Lock()
	waitClient.status = ws.CLOSEING
	waitClient.closeDone = make(chan struct{})
	waitClient.rwMutex.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := closeClientWithContextLogger(ctx, waitClient, slog.Default()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitDone timeout err = %v", err)
	}
}

func TestCov100ReconnectLoggerAndSessionClosedDefault(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:     ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: 50 * time.Millisecond},
		Logger:     slog.Default(),
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient logger: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start logger: %v", err)
	}
	serverConn := <-ts.newConn
	_ = serverConn
	_ = rc.Close()

	// sessionClosed 缓冲满时 select default 分支。
	ts2 := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	c := &ReconnectClient{
		ctx:    ctx,
		cancel: cancel,
		conf: ReconnectConfig{
			Client: ClientConfig{ConnectUrl: ts2.wsURL, HeartbeatTime: 50 * time.Millisecond},
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	client, _, err := c.connectSession()
	if err != nil {
		t.Fatalf("connectSession: %v", err)
	}
	conn2 := <-ts2.newConn
	defer conn2.Close()
	// 连续触发两次 OnClose：第一次写满容量 1 的 channel，第二次命中 default。
	_ = client.OnClose(1, "x")
	_ = client.OnClose(1, "x")
	_ = client.Close()
	cancel()
}

func TestCov100ReconnectLoopStoppedBranches(t *testing.T) {
	// connectSession 非认证失败后强制 stopped，回到内层循环顶部返回。
	rc := &ReconnectClient{
		ctx:    context.Background(),
		cancel: func() {},
		conf: ReconnectConfig{
			Client:     ClientConfig{ConnectUrl: "ws://example.invalid", HeartbeatTime: 50 * time.Millisecond},
			MinBackoff: 5 * time.Millisecond,
			MaxBackoff: 10 * time.Millisecond,
			Jitter:     -1,
			MaxRetries: 5,
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	rc.conf.Client.dialContext = func(context.Context, string) (*websocket.Conn, *http.Response, error) {
		rc.mu.Lock()
		rc.stopped = true
		rc.mu.Unlock()
		return nil, nil, errors.New("dial stopped")
	}
	closedCh := make(chan error)
	close(closedCh)
	rc.reconnectWg.Add(1)
	rc.reconnectLoop(closedCh)
	close(rc.closed)

	// 363: 退避等待期间强制 stopped，timer 后返回。
	randomReady := make(chan struct{})
	rc2 := &ReconnectClient{
		ctx:    context.Background(),
		cancel: func() {},
		conf: ReconnectConfig{
			MinBackoff: 5 * time.Millisecond,
			MaxBackoff: 10 * time.Millisecond,
			Jitter:     0.5,
			MaxRetries: 5,
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
		randFloat: func() float64 {
			close(randomReady)
			return 0
		},
	}
	closed2 := make(chan error)
	close(closed2)
	rc2.reconnectWg.Add(1)
	done := make(chan struct{})
	go func() {
		rc2.reconnectLoop(closed2)
		close(done)
	}()
	select {
	case <-randomReady:
	case <-time.After(time.Second):
		t.Fatal("reconnectLoop did not compute backoff")
	}
	rc2.mu.Lock()
	rc2.stopped = true
	rc2.mu.Unlock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnectLoop did not stop during backoff")
	}
	close(rc2.closed)
}

func TestCov100WaitAuthOrClosedCtxCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &ClientConnect{
		rwMutex:     new(sync.RWMutex),
		closed:      make(chan struct{}),
		authCh:      make(chan struct{}),
		baseContext: ctx,
	}
	if c.waitAuthOrClosed() {
		t.Fatal("waitAuthOrClosed should return false on ctx cancel")
	}
}

func TestCov100ReconnectNotifierBranches(t *testing.T) {
	// wake channel 已满走 default，队列达到容量上限时丢弃最旧回调。
	rc := &ReconnectClient{
		notifyWake:    make(chan struct{}, 1),
		notifyStop:    make(chan struct{}),
		notifyStarted: true,
	}
	rc.notifyWake <- struct{}{}
	for i := 0; i < maxNotifyQueue+2; i++ {
		rc.enqueueCallback(func() {})
	}
	rc.notifyMu.Lock()
	normalLen := rc.notifyNormalCount
	dropped := rc.notifyDropped
	rc.notifyMu.Unlock()
	if normalLen != maxNotifyQueue || dropped != 2 {
		t.Fatalf("notify queue len=%d dropped=%d", normalLen, dropped)
	}
	rc.stopNotifier()
	// 关闭后继续入队被丢弃。
	rc.enqueueCallback(func() {})
	// nil 回调与已停止拒绝路径。
	var nilRC *ReconnectClient
	nilRC.enqueueCallback(func() {})
	rc.notifyStop = nil
	rc.stopNotifier()

	// drainNotify 执行遗留回调（普通与终态各一条，验证相对序号顺序）。
	rc2 := &ReconnectClient{}
	called := 0
	rc2.notifyMu.Lock()
	rc2.pushNormalLocked(notifyItem{fn: func() { called = called*10 + 1 }})
	rc2.notifyMu.Unlock()
	rc2.drainNotify()
	if called != 1 {
		t.Fatal("drainNotify did not run callback")
	}
	rc2.notifyMu.Lock()
	if ok, _ := rc2.tryAcquireTerminalSlotLocked(); !ok {
		t.Fatal("acquire terminal slot failed")
	}
	rc2.pushTerminalLocked(notifyItem{fn: func() { called = called*10 + 2 }})
	rc2.notifyMu.Unlock()
	rc2.drainNotify()
	if called != 12 {
		t.Fatalf("drainNotify terminal/order got %d", called)
	}
	// notifyLoop stopCh 路径调用 drainNotify 并退出。
	stopCh := make(chan struct{})
	close(stopCh)
	rc2.notifyLoop(make(chan struct{}), stopCh)
	rc2.runNotify(nil)
}
