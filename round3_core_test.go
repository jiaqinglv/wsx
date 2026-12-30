package ws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/safecall"
)

// ==================== P0-1.6 回调内重入 Stop ====================

func TestRound3StopFromCallbacksNoDeadlock(t *testing.T) {
	// OnConnect 内调用 Stop 立即返回明确错误，不等待自身在途任务。
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	connectStopErr := make(chan error, 1)
	var srv *Server
	var err error
	srv, err = NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(*http.Request, *Client) error {
		connectStopErr <- srv.Stop(context.Background())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-connectStopErr:
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("OnConnect reentrant Stop err = %v, want ErrStopFromCallback", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect callback Stop deadlocked")
	}
	_ = conn.Close()
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("outer Stop after OnConnect: %v", err)
	}

	// OnClosed（处于 Stop 关闭 worker 中）调用 Stop 不得等待 stopDone 自锁。
	closedStopErr := make(chan error, 1)
	closeSrv := covManualServer()
	closedCallback := make(chan struct{})
	closeSrv.OnClosed = func(*Client) error {
		closedStopErr <- closeSrv.Stop(context.Background())
		close(closedCallback)
		return nil
	}
	c := covNewClient(901, nil, closeSrv)
	closeSrv.clients.Insert(c.ID, c)
	stopCtx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	done := make(chan error, 1)
	go func() { done <- closeSrv.Stop(stopCtx2) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Stop with OnClosed reentrant call: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop deadlocked with OnClosed callback")
	}
	select {
	case <-closedCallback:
	default:
		t.Fatal("OnClosed callback not invoked")
	}
	select {
	case err := <-closedStopErr:
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("OnClosed reentrant Stop err = %v, want ErrStopFromCallback", err)
		}
	default:
		t.Fatal("OnClosed reentrant Stop result missing")
	}

	// OnError 回调内调用 Stop 同样返回明确错误。
	errSrv := covManualServer()
	onErrorStopErr := make(chan error, 1)
	errSrv.OnError = func(error) {
		onErrorStopErr <- errSrv.Stop(context.Background())
	}
	errSrv.reportError(errors.New("boom"))
	select {
	case err := <-onErrorStopErr:
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("OnError reentrant Stop err = %v, want ErrStopFromCallback", err)
		}
	case <-time.After(time.Second):
		t.Fatal("OnError reentrant Stop deadlocked")
	}
}

// ==================== P1-3.1 OnConnect 超时收敛/有界并发 ====================

func TestRound3OnConnectTimeoutReleasesInFlightAndConverges(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	srv := covManualServer()
	srv.OnConnect = func(*http.Request, *Client) error {
		close(started)
		<-release
		close(exited)
		return nil
	}
	reqCtx, reqCancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer reqCancel()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil).WithContext(reqCtx)
	invokeDone := make(chan error, 1)
	go func() { invokeDone <- srv.invokeOnConnect(req, nil) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("OnConnect did not start")
	}
	select {
	case err := <-invokeDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("OnConnect timeout err = %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("OnConnect timeout not returned")
	}
	// 超时后回调仍阻塞，但 inFlight 已释放，Stop 可在有限时间内收敛。
	inFlightDone := make(chan error, 1)
	go func() { inFlightDone <- srv.inFlight.wait(context.Background()) }()
	select {
	case err := <-inFlightDone:
		if err != nil {
			t.Fatalf("inFlight wait after timeout: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("inFlight not released after OnConnect timeout")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("Stop after OnConnect timeout: %v", err)
	}
	// 释放不可控回调后其协程最终退出（有界并发保证不会无限积累）。
	close(release)
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("OnConnect callback goroutine did not exit")
	}
	// 回调退出后回调标记清理完成。
	waitForCondition(t, time.Second, func() bool {
		return goroutineSetEmpty(&srv.callbackGoroutines)
	}, "OnConnect callback goroutine marker not cleaned")
}

func TestRound3OnConnectConcurrencyLimit(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	srv.OnConnect = func(*http.Request, *Client) error {
		close(started)
		<-release
		return nil
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	firstDone := make(chan error, 1)
	go func() { firstDone <- srv.invokeOnConnect(req, nil) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first OnConnect did not start")
	}
	if err := srv.invokeOnConnect(req, nil); !errors.Is(err, ErrOnConnectConcurrency) {
		t.Fatalf("second OnConnect err = %v, want ErrOnConnectConcurrency", err)
	}
	releaseFn()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first OnConnect: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first OnConnect not finished")
	}
	// 槽位释放后下一次调用可成功（等待在途/残留计数真正归零，避免调度抖动）。
	waitForCondition(t, 2*time.Second, func() bool {
		st := srv.Stats()
		return st.OnConnectActive == 0 && st.OnConnectResidual == 0
	}, "OnConnect slot did not release")
	srv.OnConnect = func(*http.Request, *Client) error { return nil }
	if err := srv.invokeOnConnect(req, nil); err != nil {
		t.Fatalf("OnConnect after slot release: %v", err)
	}
}

// ==================== P1-3.2 写协程/排空 panic 预算归还 ====================

func TestRound3WritePanicReleasesQueuedBytes(t *testing.T) {
	// writeLoop panic：当前帧与剩余队列的本地/全局预算都归还。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 1024, MaxQueuedBytes: 1024, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	c := NewWebSocketClient(920, "panic-budget", "/", PC_WEB, cc, srv)
	c.OnError = func(EventError, error) {}
	c.sendOnce.Do(func() {}) // 阻止 enqueue 自动启动写协程，先预置两条消息
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("first"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("second"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if got := srv.GlobalQueuedBytes(); got == 0 {
		t.Fatal("expected global queued bytes reserved")
	}
	c.rwMutex.Lock()
	testSetClientConn(c, &websocket.Conn{})
	testSetClientStatus(c, CONNECTED)
	c.rwMutex.Unlock()
	c.writeLoop()
	deadline := time.Now().Add(2 * time.Second)
	for (c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0) && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if got := c.localBudget.Used(); got != 0 {
		t.Fatalf("local queued bytes after write panic = %d, want 0", got)
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global queued bytes after write panic = %d, want 0", got)
	}
	designWaitStatus(t, c, CLOSED, 2*time.Second)

	// drainSendQueue panic：当前帧预算立即释放，剩余帧可被清理归零。
	cc2, _, cleanup2 := covWSPair(t)
	defer cleanup2()
	srv2 := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 1024, MaxQueuedBytes: 1024, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	d := NewWebSocketClient(921, "drain-panic", "/", PC_WEB, cc2, srv2)
	d.sendOnce.Do(func() {})
	if err := d.enqueueWithGuard(websocket.BinaryMessage, []byte("frame1"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.enqueueWithGuard(websocket.BinaryMessage, []byte("frame2"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	d.rwMutex.Lock()
	testSetClientConn(d, &websocket.Conn{})
	testSetClientStatus(d, CONNECTED)
	d.rwMutex.Unlock()
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		d.drainSendQueue()
	}()
	if recovered == nil {
		t.Fatal("expected drainSendQueue panic")
	}
	if got := d.localBudget.Used(); got != int64(len("frame2")) {
		t.Fatalf("local queued bytes after drain panic = %d, want %d", got, len("frame2"))
	}
	if got := srv2.GlobalQueuedBytes(); got != int64(len("frame2")) {
		t.Fatalf("global queued bytes after drain panic = %d, want %d", got, len("frame2"))
	}
	d.releaseRemainingQueuedMessages()
	if d.localBudget.Used() != 0 || srv2.GlobalQueuedBytes() != 0 {
		t.Fatalf("bytes not released after cleanup: local=%d global=%d", d.localBudget.Used(), srv2.GlobalQueuedBytes())
	}
}

// ==================== P1-3.3 认证成功重置心跳时间 ====================

func TestRound3SlowAuthResetsHeartbeatTime(t *testing.T) {
	for _, explicitSetAuth := range []bool{false, true} {
		srv := covManualServer()
		srv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 10}
		srv.config = srv.cfg
		srv.OnAuth = func(c *Client, _ *[]byte) error {
			if explicitSetAuth {
				c.SetAuth(true)
			}
			return nil
		}
		c := covNewClient(930, nil, srv)
		testSetClientConnectTime(c, time.Now().Add(-5*time.Second))
		c.connState.SetHeartbeatTime(time.Now().Add(-5 * time.Second))
		srv.clients.Insert(c.ID, c)
		if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte(`{"id":1}`)), nil, nil) {
			t.Fatalf("explicit=%v AUTH success should continue", explicitSetAuth)
		}
		if !c.IsAuthenticated() {
			t.Fatalf("explicit=%v auth state not set", explicitSetAuth)
		}
		if err := srv.CheckHeartbeat(); err != nil {
			t.Fatal(err)
		}
		if c.GetStatus() == CLOSED {
			t.Fatalf("explicit=%v slow auth client closed by heartbeat timeout", explicitSetAuth)
		}
	}
}

// ==================== P1-3.4 控制帧刷新读截止 ====================

func TestRound3ControlFramesKeepalive(t *testing.T) {
	// 已认证连接仅发送 Ping 控制帧，IdleTimeout 不应断开连接。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.cfg = &WSConfig{IdleTimeout: 1}
	srv.config = srv.cfg
	c := covNewClient(940, cc, srv)
	c.SetAuth(true)
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	for i := 0; i < 4; i++ {
		if err := sc.WriteControl(websocket.PingMessage, []byte("keepalive"), time.Now().Add(time.Second)); err != nil {
			t.Fatalf("write ping %d: %v", i, err)
		}
		select {
		case <-done:
			t.Fatalf("authenticated connection closed by idle timeout after ping %d", i)
		case <-time.After(350 * time.Millisecond):
		}
	}
	_ = sc.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData did not stop")
	}
	_ = c.Close()

	// 未认证阶段 Ping 不得续期绝对认证截止时间。
	ucc, usc, ucleanup := covWSPair(t)
	defer ucleanup()
	usrv := covServer()
	usrv.cfg = &WSConfig{IdleTimeout: 10, AuthTimeoutSeconds: 10}
	usrc := covNewClient(941, ucc, usrv)
	usrc.setAuthDeadline(time.Now().Add(180 * time.Millisecond))
	_ = ucc.SetReadDeadline(time.Now().Add(180 * time.Millisecond))
	udone := make(chan struct{})
	go func() {
		usrc.reciveData()
		close(udone)
	}()
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	start := time.Now()
loop:
	for {
		select {
		case <-udone:
			break loop
		case <-ticker.C:
			if time.Since(start) > 600*time.Millisecond {
				t.Fatal("unauth pin control frame extended auth deadline")
			}
			_ = usc.WriteControl(websocket.PingMessage, []byte("p"), time.Now().Add(time.Second))
		}
	}
	if elapsed := time.Since(start); elapsed > 900*time.Millisecond {
		t.Fatalf("unauth auth deadline extended: %v", elapsed)
	}
	_ = usc.Close()
}

// ==================== P1-3.5 releaseTask 提前取消 ====================

func TestRound3ReleaseTaskEarlyCancel(t *testing.T) {
	p, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	srv := covManualServer()
	mustSetTask(t, srv, p)
	taskStarted := make(chan struct{})
	taskRelease := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(taskStarted)
		<-taskRelease
	}); err != nil {
		t.Fatal(err)
	}
	<-taskStarted
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.releaseTask(ctx) }()
	deadline := time.Now().Add(time.Second)
	for !p.IsClosed() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !p.IsClosed() {
		t.Fatal("releaseTask did not start task pool release")
	}
	cancel()
	start := time.Now()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("releaseTask early cancel err = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("releaseTask did not return promptly after cancel: %v", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("releaseTask ignored early ctx cancel")
	}
	close(taskRelease)
	if err := srv.releaseTask(context.Background()); err != nil {
		t.Fatalf("releaseTask retry after completion: %v", err)
	}
	// 完成结果缓存：再次重试立即成功。
	retryStart := time.Now()
	if err := srv.releaseTask(context.Background()); err != nil {
		t.Fatalf("releaseTask cached retry: %v", err)
	}
	if time.Since(retryStart) > 200*time.Millisecond {
		t.Fatal("releaseTask cached completion not observed immediately")
	}
}

// ==================== P2 waitWriterDrain 上界与写协程自等待 ====================

func TestRound3WaitWriterDrainBoundAndWriterSelf(t *testing.T) {
	if (*Client)(nil).isCurrentWriterGoroutine() {
		t.Fatal("nil client should not be writer goroutine")
	}
	if (&Client{}).isCurrentWriterGoroutine() {
		t.Fatal("zero writer id should not match")
	}

	c := covNewClient(950, nil, nil)
	c.writerDone = make(chan struct{})
	c.writerStarted.Store(true)
	start := time.Now()
	c.waitWriterDrain(time.Now().Add(50 * time.Millisecond))
	elapsed := time.Since(start)
	if elapsed < 40*time.Millisecond {
		t.Fatalf("waitWriterDrain returned before deadline: %v", elapsed)
	}
	upper := 50*time.Millisecond + clientWriterStopGrace + 300*time.Millisecond
	if elapsed > upper {
		t.Fatalf("waitWriterDrain exceeded total bound: %v > %v", elapsed, upper)
	}

	// 写协程内调用 waitWriterDrain 跳过自等待。
	self := covNewClient(951, nil, nil)
	self.writerDone = make(chan struct{})
	self.writerStarted.Store(true)
	self.writerGoroutine.Store(currentGoroutineID())
	selfStart := time.Now()
	self.waitWriterDrain(time.Now().Add(time.Second))
	if time.Since(selfStart) > 200*time.Millisecond {
		t.Fatal("waitWriterDrain self-wait blocked")
	}
	// 写协程内首次 Close 也不等待自身 writerDone。
	selfCloseStart := time.Now()
	if err := self.Close(); err != nil {
		t.Fatalf("self writer Close err = %v", err)
	}
	if time.Since(selfCloseStart) > 300*time.Millisecond {
		t.Fatalf("self writer Close blocked: %v", time.Since(selfCloseStart))
	}
	if self.GetStatus() != CLOSED {
		t.Fatalf("self writer Close status = %v, want CLOSED", self.GetStatus())
	}
	// 已关闭状态下写协程重入 Close 返回 ErrCloseInProgress 而非等待 closeDone。
	closedSelf := covNewClient(952, nil, nil)
	supportSetStatus(closedSelf, CLOSEING)
	closedSelf.writerGoroutine.Store(currentGoroutineID())
	if err := closedSelf.Close(); !errors.Is(err, ErrCloseInProgress) {
		t.Fatalf("closed writer reentrant Close err = %v, want ErrCloseInProgress", err)
	}

	// 真实写失败路径中 OnError 回调内调用 Close 不发生自等待。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	lc := covNewClient(953, cc, nil)
	setRootClientProtocol(lc, "v1", false)
	innerDone := make(chan error, 1)
	callbackDone := make(chan struct{})
	lc.OnError = func(et EventError, _ error) {
		if et == WRITE_MESSAGE_ERROR {
			innerDone <- lc.Close()
			close(callbackDone)
		}
	}
	_ = cc.Close()
	payload := []byte("write-fail")
	callbackStart := time.Now()
	if err := lc.SendBytes(&payload); err != nil {
		t.Fatalf("SendBytes: %v", err)
	}
	select {
	case <-callbackDone:
	case <-time.After(time.Second):
		t.Fatal("OnError Close inside writer deadlocked")
	}
	if time.Since(callbackStart) > 800*time.Millisecond {
		t.Fatalf("OnError Close inside writer took too long: %v", time.Since(callbackStart))
	}
	select {
	case err := <-innerDone:
		if errors.Is(err, ErrCloseTimeout) {
			t.Fatalf("inner Close timed out: %v", err)
		}
	default:
	}
	designWaitStatus(t, lc, CLOSED, 2*time.Second)
}

// ==================== P2 真实关闭链路与 Close 帧 ====================

func TestRound3PeerCloseSemantics(t *testing.T) {
	// handleMessage 收到 CloseMessage 时自定义 OnClose 未 Close 也不得遗留 CONNECTED。
	direct := covNewClient(960, nil, nil)
	called := false
	direct.OnClose = func(*[]byte) error { called = true; return nil }
	if direct.handleMessageWithScope(websocket.CloseMessage, []byte("bye"), nil, nil) {
		t.Fatal("CloseMessage should stop reading")
	}
	if !called {
		t.Fatal("custom OnClose callback not called")
	}
	if direct.GetStatus() != CLOSED {
		t.Fatalf("CloseMessage custom callback left status=%v, want CLOSED", direct.GetStatus())
	}

	// 真实 Close 帧：ReadMessage 返回 CloseError 时触发 Client.OnClose 与 Server.OnClosed 并清理。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	closedServer := make(chan struct{}, 1)
	srv.OnClosed = func(*Client) error {
		closedServer <- struct{}{}
		return nil
	}
	c := covNewClient(961, cc, srv)
	c.SetAuth(true)
	srv.clients.Insert(c.ID, c)
	var gotClosePayload atomic.Value
	clientClosed := make(chan struct{}, 1)
	c.OnClose = func(message *[]byte) error {
		if message != nil {
			gotClosePayload.Store(append([]byte(nil), (*message)...))
		}
		clientClosed <- struct{}{}
		return nil // 自定义回调不调用 Close，框架需兜底关闭
	}
	var readErr atomic.Int32
	c.OnError = func(et EventError, _ error) {
		if et == WS_READ_MESSAGE_ERROR {
			readErr.Add(1)
		}
	}
	recvDone := make(chan struct{})
	go func() {
		c.reciveData()
		close(recvDone)
	}()
	closeFrame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye")
	if err := sc.WriteMessage(websocket.CloseMessage, closeFrame); err != nil {
		t.Fatal(err)
	}
	select {
	case <-clientClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("Client.OnClose not invoked on real close frame")
	}
	select {
	case <-closedServer:
	case <-time.After(2 * time.Second):
		t.Fatal("Server.OnClosed not invoked on real close frame")
	}
	select {
	case <-recvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData did not exit on close frame")
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status after real close frame = %v, want CLOSED", c.GetStatus())
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("client still registered after real close frame")
	}
	if got, ok := gotClosePayload.Load().([]byte); !ok || len(got) == 0 {
		t.Fatalf("OnClose payload missing: %v", gotClosePayload.Load())
	}
	if readErr.Load() != 0 {
		t.Fatalf("clean close frame reported as read error %d times", readErr.Load())
	}
}

// ==================== P2 OnAuth 关闭/超时隔离 ====================

func TestRound3OnAuthPostReturnValidation(t *testing.T) {
	// OnAuth 回调内关闭连接后返回 nil：不提交认证状态且停止读取。
	srv := covServer()
	c := covNewClient(970, nil, srv)
	srv.OnAuth = func(c *Client, _ *[]byte) error {
		_ = c.Close()
		return nil
	}
	if c.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil) {
		t.Fatal("OnAuth closed connection should stop reading")
	}
	if c.IsAuthenticated() {
		t.Fatal("closed OnAuth should not commit authenticated state")
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c.GetStatus())
	}

	// OnAuth 返回时认证截止时间已过：撤销认证状态、上报 AUTH_ERROR 并关闭。
	srv2 := covServer()
	srv2.OnAuth = func(c *Client, _ *[]byte) error {
		c.SetAuth(true)
		return nil
	}
	c2 := covNewClient(971, nil, srv2)
	c2.setAuthDeadline(time.Now().Add(-time.Second))
	authErr := make(chan error, 1)
	c2.OnError = func(et EventError, err error) {
		if et == AUTH_ERROR {
			authErr <- err
		}
	}
	if c2.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil) {
		t.Fatal("expired auth should stop reading")
	}
	if c2.IsAuthenticated() {
		t.Fatal("expired auth should reset IsAuth to false")
	}
	if c2.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c2.GetStatus())
	}
	select {
	case err := <-authErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("auth deadline error = %v", err)
		}
	default:
		t.Fatal("expected AUTH_ERROR on expired auth deadline")
	}

	// 合法慢认证（未超认证截止）仍成功提交。
	srv3 := covServer()
	srv3.OnAuth = func(_ *Client, _ *[]byte) error {
		return nil
	}
	c3 := covNewClient(972, nil, srv3)
	c3.setAuthDeadline(time.Now().Add(time.Second))
	if !c3.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil) {
		t.Fatal("valid slow auth should continue")
	}
	if !c3.IsAuthenticated() {
		t.Fatal("valid slow auth should be authenticated")
	}
}

// ==================== P2 reportError 并发不丢与重入计数 ====================

func TestRound3ReportErrorConcurrentAndReentrant(t *testing.T) {
	var nilClient *Client
	if nilClient.DroppedErrorCount() != 0 || nilClient.ConsecutiveDroppedCount() != 0 {
		t.Fatal("nil count accessors should be zero")
	}
	nilClient.SetSlowConsumerMaxDrops(1)

	// 同 goroutine 重入仍抑制并计数。
	reentrant := covNewClient(980, nil, nil)
	calls := 0
	reentrant.OnError = func(EventError, error) {
		calls++
		reentrant.reportError(CLOSE_ERROR, errors.New("nested"))
	}
	reentrant.reportError(PING_ERROR, errors.New("outer"))
	if calls != 1 {
		t.Fatalf("reentrant calls = %d, want 1", calls)
	}
	if got := reentrant.DroppedErrorCount(); got != 1 {
		t.Fatalf("dropped error count = %d, want 1", got)
	}

	// 并发错误全部串行通知，不丢失。
	concurrent := covNewClient(981, nil, nil)
	const goroutines = 32
	var handled atomic.Int32
	var active atomic.Int32
	var maxActive atomic.Int32
	concurrent.OnError = func(EventError, error) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		handled.Add(1)
		active.Add(-1)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			concurrent.reportError(PING_ERROR, errors.New("concurrent"))
		}()
	}
	close(start)
	wg.Wait()
	if handled.Load() != goroutines {
		t.Fatalf("concurrent error callbacks = %d, want %d", handled.Load(), goroutines)
	}
	if concurrent.DroppedErrorCount() != 0 {
		t.Fatalf("concurrent errors dropped = %d, want 0", concurrent.DroppedErrorCount())
	}
	if maxActive.Load() != 1 {
		t.Fatalf("OnError callbacks overlapped: max active = %d", maxActive.Load())
	}
}

// ==================== P2 慢消费者隔离策略 ====================

func TestRound3SlowConsumerPolicy(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(990, cc, nil)
	c.SetSlowConsumerMaxDrops(-1)
	if c.ConsecutiveDroppedCount() != 0 {
		t.Fatal("fresh client consecutive drops should be zero")
	}
	c.SetSlowConsumerMaxDrops(1)
	if got := c.slowConsumerMaxDrops.Load(); got != 1 {
		t.Fatalf("slow consumer threshold = %d, want 1", got)
	}
	c.sendOnce.Do(func() {})
	testSetSendQueue(c, 1)
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("ok"), false, nil, 0); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("drop"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("second send err = %v, want ErrSendQueueFull", err)
	}
	// 达到阈值触发异步关闭与 QUEUE_FULL_ERROR 上报。
	designWaitStatus(t, c, CLOSED, 2*time.Second)
	if c.ConsecutiveDroppedCount() != 1 || c.DroppedMessageCount() != 1 {
		t.Fatalf("drop counters consecutive=%d total=%d", c.ConsecutiveDroppedCount(), c.DroppedMessageCount())
	}

	// 未达阈值时成功入队会清零连续丢弃计数。
	cc2, _, cleanup2 := covWSPair(t)
	defer cleanup2()
	rc := covNewClient(991, cc2, nil)
	rc.SetSlowConsumerMaxDrops(5)
	rc.sendOnce.Do(func() {})
	testSetSendQueue(rc, 1)
	if err := rc.enqueueWithGuard(websocket.BinaryMessage, []byte("one"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := rc.enqueueWithGuard(websocket.BinaryMessage, []byte("two"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("expected queue full, got %v", err)
	}
	if rc.ConsecutiveDroppedCount() != 1 {
		t.Fatalf("consecutive drops = %d, want 1", rc.ConsecutiveDroppedCount())
	}
	msg := testSendRecv(rc)
	rc.releaseQueuedBytes(int64(len(msg.data)))
	if err := rc.enqueueWithGuard(websocket.BinaryMessage, []byte("three"), false, nil, 0); err != nil {
		t.Fatalf("send after dequeue: %v", err)
	}
	if rc.ConsecutiveDroppedCount() != 0 {
		t.Fatalf("consecutive drops not reset after success: %d", rc.ConsecutiveDroppedCount())
	}
	_ = rc.Close()
}

// ==================== P2 panic 关闭边界/清理/Start 兼容 ====================

func TestRound3FinishCloseAfterPanicBoundary(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	closedCalls := 0
	srv.OnClosed = func(*Client) error {
		closedCalls++
		return errors.New("finish close business error")
	}
	var reported EventError
	var reportMu sync.Mutex
	c := covNewClient(1000, cc, srv)
	c.OnError = func(et EventError, _ error) {
		reportMu.Lock()
		reported = et
		reportMu.Unlock()
	}
	srv.clients.Insert(c.ID, c)
	c.writerStarted.Store(true)
	c.writerDone = make(chan struct{})
	close(c.writerDone)
	c.drainDeadline.Store(time.Now().Add(time.Second).UnixNano())
	c.finishClosePanic(true, nil, nil, nil)
	if closedCalls != 1 {
		t.Fatalf("finishCloseAfterPanic OnClosed calls = %d, want 1", closedCalls)
	}
	reportMu.Lock()
	if reported != CLOSE_ERROR {
		reportMu.Unlock()
		t.Fatalf("reported event = %v, want CLOSE_ERROR", reported)
	}
	reportMu.Unlock()
	if c.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c.GetStatus())
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("client not removed in finishCloseAfterPanic")
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not signaled")
	}
	// 再次调用不会重复触发 OnClosed。
	c.finishClosePanic(true, nil, nil, nil)
	if closedCalls != 1 {
		t.Fatalf("second finishCloseAfterPanic OnClosed calls = %d, want 1", closedCalls)
	}

	// OnClosed panic 在 panic 清理路径被隔离并上报 CLOSE_ERROR。
	srvPanic := covServer()
	srvPanic.OnClosed = func(*Client) error { panic("finish callback panic") }
	var panicReported atomic.Bool
	pc := covNewClient(1001, nil, srvPanic)
	pc.OnError = func(et EventError, _ error) {
		if et == CLOSE_ERROR {
			panicReported.Store(true)
		}
	}
	srvPanic.clients.Insert(pc.ID, pc)
	pc.finishClosePanic(true, nil, nil, nil)
	select {
	case <-pc.closeDone:
	default:
		t.Fatal("closeDone not signaled after OnClosed panic")
	}
	if !panicReported.Load() {
		t.Fatal("OnClosed panic not reported as CLOSE_ERROR")
	}
}

func TestRound3CloseBusinessErrorAndStopCleanup(t *testing.T) {
	// 正常关闭路径 OnClosed 业务 error 与已有错误合并返回。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.OnClosed = func(*Client) error { return errors.New("closed business") }
	c := covNewClient(1010, cc, srv)
	_ = cc.Close()
	if err := c.Close(); err == nil || !strings.Contains(err.Error(), "closed business") {
		t.Fatalf("Close error = %v, want include OnClosed business error", err)
	}

	// Stop 聚合单客户端关闭/OnClosed 业务错误并在完成清理后返回，同时进入 stopped 状态。
	stopSrv := covManualServer()
	var closedCount atomic.Int32
	stopSrv.OnClosed = func(*Client) error {
		closedCount.Add(1)
		return errors.New("stop closed business")
	}
	lc := covNewClient(1011, nil, stopSrv)
	stopSrv.clients.Insert(lc.ID, lc)
	err := stopSrv.Stop(context.Background())
	if err == nil || !strings.Contains(err.Error(), "stop closed business") {
		t.Fatalf("Stop with OnClosed business error = %v, want aggregated error", err)
	}
	if closedCount.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", closedCount.Load())
	}
	if stopSrv.clients.Len() != 0 {
		t.Fatalf("clients left after Stop: %d", stopSrv.clients.Len())
	}
	if atomic.LoadInt32(&stopSrv.state) != serverStateStopped {
		t.Fatal("server should reach stopped state")
	}
}

func TestRound3CheckHeartbeatAndStopCleanupClientsMap(t *testing.T) {
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 100, AuthTimeoutSeconds: 100}
	srv.clients.Insert(1, nil)
	nilMutexClient := &Client{ID: 2}
	srv.clients.Insert(2, nilMutexClient)
	preClosed := covNewClient(3, nil, srv)
	_ = preClosed.Close()
	srv.clients.Insert(3, preClosed)
	live := covNewClient(4, nil, srv)
	live.SetAuth(true)
	srv.clients.Insert(4, live)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.clients.Get(1); ok {
		t.Fatal("nil client entry not cleaned")
	}
	if _, ok := srv.clients.Get(2); ok {
		t.Fatal("nil mutex client entry not cleaned")
	}
	if _, ok := srv.clients.Get(3); ok {
		t.Fatal("closed client entry not cleaned")
	}
	if _, ok := srv.clients.Get(4); !ok {
		t.Fatal("live client should remain")
	}

	// Stop 成功前清理 nil/closed 条目。
	stopSrv := covManualServer()
	stopSrv.clients.Insert(11, nil)
	closedC := covNewClient(12, nil, stopSrv)
	_ = closedC.Close()
	stopSrv.clients.Insert(12, closedC)
	if err := stopSrv.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if stopSrv.clients.Len() != 0 {
		t.Fatalf("clients map not cleaned by Stop: %d", stopSrv.clients.Len())
	}
}

func TestRound3StartWithNilServerMutex(t *testing.T) {
	srv := &Server{
		config:     covValidConfig(),
		HttpServer: &http.Server{},
		logger:     covDiscardLogger(),
		OnError:    func(error) {},
		listenFn: func(string, string) (net.Listener, error) {
			return net.Listen("tcp", "127.0.0.1:0")
		},
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start with nil serverMutex: %v", err)
	}
	if srv.Addr() == "" {
		t.Fatal("Addr should be populated with fallback server lock")
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("Stop with nil serverMutex: %v", err)
	}
}

// ==================== safe.go goroutine id 解析分支 ====================

func TestRound3ParseGoroutineIDEdges(t *testing.T) {
	if got := safecall.ParseGoroutineID(nil); got != 0 {
		t.Fatalf("empty stack id = %d, want 0", got)
	}
	if got := safecall.ParseGoroutineID([]byte("goroutine notnum [")); got != 0 {
		t.Fatalf("invalid id = %d, want 0", got)
	}
	if got := safecall.ParseGoroutineID([]byte("goroutine 42 [running]:")); got != 42 {
		t.Fatalf("valid id = %d, want 42", got)
	}
}
