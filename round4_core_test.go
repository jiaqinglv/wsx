package ws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/pkg/idgen"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// ==================== P0 1.2 慢消费者丢弃限频/阈值 ====================

func TestRound4SlowConsumerDropRateLimitAndGoroutines(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(4001, cc, nil)
	c.sendOnce.Do(func() {}) // 不启动写协程，确保队列满丢弃
	testSetSendQueue(c, 0)
	var mu sync.Mutex
	var reports []error
	c.OnError = func(et EventError, err error) {
		if et == QUEUE_FULL_ERROR {
			mu.Lock()
			reports = append(reports, err)
			mu.Unlock()
		}
	}
	before := runtime.NumGoroutine()
	for i := 0; i < 500; i++ {
		if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("drop"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
			t.Fatalf("send %d err = %v", i, err)
		}
	}
	runtime.Gosched()
	after := runtime.NumGoroutine()
	if after-before > 20 {
		t.Fatalf("drop path spawned too many goroutines: before=%d after=%d", before, after)
	}
	if got := c.DroppedMessageCount(); got != 500 {
		t.Fatalf("dropped messages = %d, want 500", got)
	}
	stats := c.Stats()
	if stats.DropErrorReports != 1 || stats.SuppressedDropReports != 499 {
		t.Fatalf("drop report stats = reports:%d suppressed:%d, want 1/499", stats.DropErrorReports, stats.SuppressedDropReports)
	}
	mu.Lock()
	if len(reports) != 1 {
		t.Fatalf("OnError reports = %d, want 1 (rate limited)", len(reports))
	}
	mu.Unlock()

	// 时间窗过后合并上报抑制数量。
	c.dropReportLast.Store(time.Now().Add(-2 * time.Second).UnixNano())
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("drop"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("post-window send err = %v", err)
	}
	mu.Lock()
	if len(reports) != 2 || !strings.Contains(reports[1].Error(), "suppressed 499 drop reports") {
		t.Fatalf("aggregated drop report = %v", reports)
	}
	mu.Unlock()
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestRound4SlowConsumerThresholdCASAndDynamicLower(t *testing.T) {
	srv := covManualServer()
	var closedCount atomic.Int32
	srv.OnClosed = func(*Client) error {
		closedCount.Add(1)
		return nil
	}
	c := covNewClient(4010, nil, srv)
	srv.clients.Insert(c.ID, c)
	var thresholdReports atomic.Int32
	c.OnError = func(et EventError, err error) {
		if et == QUEUE_FULL_ERROR && strings.Contains(err.Error(), "slow consumer dropped") {
			thresholdReports.Add(1)
		}
	}
	c.SetSlowConsumerMaxDrops(10)
	for i := 0; i < 4; i++ {
		c.recordDroppedWithError(nil)
	}
	if c.slowConsumerTripped.Load() {
		t.Fatal("threshold should not trip below limit")
	}
	// 运行时下调阈值后，下一次丢弃 consecutve>=limit 必须触发隔离。
	c.SetSlowConsumerMaxDrops(5)
	c.recordDroppedWithError(nil)
	waitForCondition(t, 2*time.Second, func() bool { return closedCount.Load() == 1 }, "threshold OnClosed not invoked")
	designWaitStatus(t, c, CLOSED, 2*time.Second)
	if got := thresholdReports.Load(); got != 1 {
		t.Fatalf("threshold reports = %d, want 1", got)
	}
	// 隔离后继续丢弃不重复触发阈值上报。
	c.recordDroppedWithError(nil)
	if got := thresholdReports.Load(); got != 1 {
		t.Fatalf("threshold reports after trip = %d, want 1", got)
	}

	// 并发越过阈值仅触发一次（CAS）。
	conc := covNewClient(4011, nil, nil)
	conc.SetSlowConsumerMaxDrops(1)
	var concReports atomic.Int32
	conc.OnError = func(et EventError, err error) {
		if et == QUEUE_FULL_ERROR && strings.Contains(err.Error(), "slow consumer dropped") {
			concReports.Add(1)
		}
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			conc.recordDroppedWithError(nil)
		}()
	}
	close(start)
	wg.Wait()
	if got := concReports.Load(); got != 1 {
		t.Fatalf("concurrent threshold reports = %d, want 1", got)
	}
	designWaitStatus(t, conc, CLOSED, 2*time.Second)
}

// ==================== P1 3.1 / 3.2 / 3.5 阻塞回调与 Stop 重试 ====================

func TestRound4BlockingOnClosedConcurrentCloseAndStopRetry(t *testing.T) {
	sentinel := errors.New("closed business")
	release := make(chan struct{})
	var closedCalls atomic.Int32
	srv := covManualServer()
	srv.OnClosed = func(*Client) error {
		closedCalls.Add(1)
		<-release
		return sentinel
	}
	c := covNewClient(4020, nil, srv)
	srv.clients.Insert(c.ID, c)

	// 并发 Close 等待首个 Close 的 OnClosed 完成后共享聚合错误。
	first := make(chan error, 1)
	go func() { first <- c.Close() }()
	waitForCondition(t, time.Second, func() bool {
		return c.Stats().OnClosedRunning
	}, "OnClosed did not start")
	second := make(chan error, 1)
	go func() { second <- c.Close() }()
	select {
	case err := <-second:
		t.Fatalf("concurrent Close returned before OnClosed finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-first; !errors.Is(err, sentinel) {
		t.Fatalf("first Close err = %v, want sentinel", err)
	}
	if err := <-second; !errors.Is(err, sentinel) {
		t.Fatalf("second Close err = %v, want shared sentinel", err)
	}
	// 关闭完成后再次 Close 仍共享首个错误。
	if err := c.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("subsequent Close err = %v, want shared sentinel", err)
	}

	// Stop 首轮超时后在途 worker 保留 closingClients；重试必须继续等待并返回 ctx 错误。
	block := make(chan struct{})
	srv2 := covManualServer()
	srv2.OnClosed = func(*Client) error {
		<-block
		return sentinel
	}
	c2 := covNewClient(4021, nil, srv2)
	srv2.clients.Insert(c2.ID, c2)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	if err := srv2.Stop(ctx1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Stop err = %v, want deadline exceeded", err)
	}
	if st := srv2.Stats(); st.ClosingClients != 1 || !st.Stopping {
		t.Fatalf("closing stats after timeout = %+v", st)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	if err := srv2.Stop(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("retry while blocked err = %v, want deadline exceeded", err)
	}
	close(block)
	waitForCondition(t, 2*time.Second, func() bool {
		return !c2.Stats().OnClosedRunning
	}, "OnClosed did not finish")
	if err := srv2.Stop(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("final Stop err = %v, want sentinel aggregated", err)
	}
	if !strings.Contains(srv2.Stop(context.Background()).Error(), "closed business") {
		t.Fatal("subsequent Stop should return aggregated stop error")
	}
	if got := closedCalls.Load(); got != 1 {
		t.Fatalf("first server OnClosed calls = %d, want 1", got)
	}
}

func TestRound4BlockingOnErrorDoesNotBlockCloseAndHeartbeat(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	c := covNewClient(4030, nil, nil)
	c.OnError = func(EventError, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
	}
	done := make(chan struct{})
	go func() {
		c.reportError(PING_ERROR, errors.New("blocking"))
		close(done)
	}()
	<-started
	// 阻塞中的 OnError 不应永久卡住调用方；等待超时计数增长。
	waitForCondition(t, 2*time.Second, func() bool {
		return c.Stats().ReportTimeouts >= 1
	}, "reportError wait timeout not observed")
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close with blocked OnError: %v", err)
	}
	if elapsed := time.Since(start); elapsed > clientErrorReportWaitTimeout+300*time.Millisecond {
		t.Fatalf("Close blocked by OnError for %v", elapsed)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked reportError caller did not return")
	}
	// 关闭后新错误走同步兜底路径仍可观测。
	c.OnError = func(EventError, error) {}
	c.reportError(PING_ERROR, errors.New("after close"))

	// 心跳遇到阻塞 OnClosed 时 CheckHeartbeat 必须快速返回，不阻塞心跳循环。
	hbRelease := make(chan struct{})
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 100}
	srv.config = srv.cfg
	srv.OnClosed = func(*Client) error {
		<-hbRelease
		return nil
	}
	hc := covNewClient(4031, nil, srv)
	hc.SetAuth(true)
	hc.connState.SetHeartbeatTime(time.Now().Add(-5 * time.Second))
	srv.clients.Insert(hc.ID, hc)
	hbStart := time.Now()
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat: %v", err)
	}
	if time.Since(hbStart) > 500*time.Millisecond {
		t.Fatalf("CheckHeartbeat blocked by OnClosed: %v", time.Since(hbStart))
	}
	waitForCondition(t, time.Second, func() bool {
		return hc.getStatus() == CLOSED
	}, "heartbeat client did not reach CLOSED")
	close(hbRelease)
}

// ==================== P1 3.3 OnConnect 槽位/异常保护 ====================

func TestRound4OnConnectNilRequestSlotRecoveryAndPanic(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	if err := srv.invokeOnConnect(nil, nil); err == nil {
		t.Fatal("nil request should fail without consuming slot")
	}
	if st := srv.Stats(); st.OnConnectActive != 0 {
		t.Fatalf("nil request leaked slot: %+v", st)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnConnect = func(*http.Request, *Client) error {
		close(started)
		<-release
		return nil
	}
	reqCtx, reqCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer reqCancel()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil).WithContext(reqCtx)
	done := make(chan error, 1)
	go func() { done <- srv.invokeOnConnect(req, nil) }()
	<-started
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout err = %v", err)
	}
	// 槽位已释放且残留达到上限（1）时拒绝新连接。
	if st := srv.Stats(); st.OnConnectTimeouts != 1 || st.OnConnectResidual != 1 || st.OnConnectActive != 0 {
		t.Fatalf("after timeout stats = %+v", st)
	}
	if err := srv.invokeOnConnect(req, nil); !errors.Is(err, ErrOnConnectConcurrency) {
		t.Fatalf("residual cap err = %v, want ErrOnConnectConcurrency", err)
	}
	close(release)
	waitForCondition(t, time.Second, func() bool {
		return srv.Stats().OnConnectResidual == 0
	}, "OnConnect residual not released")

	// panic 回调隔离并释放槽位/在途计数。
	srv2 := covManualServer()
	srv2.MaxConcurrentOnConnect = 1
	srv2.OnConnect = func(*http.Request, *Client) error { panic("connect panic") }
	req2 := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	if err := srv2.invokeOnConnect(req2, nil); err == nil {
		t.Fatal("panic OnConnect should return error")
	}
	srv2.OnConnect = func(*http.Request, *Client) error { return nil }
	if err := srv2.invokeOnConnect(req2, nil); err != nil {
		t.Fatalf("invoke after panic: %v", err)
	}

	// 返回前必须已归还槽位/在途计数：单槽位下立即连续调用不得因释放滞后被拒绝。
	for i := 0; i < 100; i++ {
		srv2.OnConnect = func(*http.Request, *Client) error { panic("connect panic") }
		if err := srv2.invokeOnConnect(req2, nil); err == nil {
			t.Fatalf("panic OnConnect iter %d should return error", i)
		}
		if st := srv2.Stats(); st.OnConnectActive != 0 || st.OnConnectResidual != 0 {
			t.Fatalf("panic OnConnect iter %d leaked slot: %+v", i, st)
		}
		srv2.OnConnect = func(*http.Request, *Client) error { return nil }
		if err := srv2.invokeOnConnect(req2, nil); err != nil {
			t.Fatalf("invoke after panic iter %d: %v", i, err)
		}
	}

	// invokeAuth 完成返回前同样归还认证槽位：单槽位下连续调用均须成功。
	authSrv := covManualServer()
	authSrv.MaxConcurrentOnConnect = 1
	authSrv.OnAuth = func(*Client, *[]byte) error { return nil }
	authClient := covNewClient(4055, nil, authSrv)
	authClient.setAuthDeadline(time.Now().Add(30 * time.Second))
	for i := 0; i < 100; i++ {
		if cbErr, panicErr := authClient.invokeAuth(authSrv, nil); cbErr != nil || panicErr != nil {
			t.Fatalf("invokeAuth iter %d: cbErr=%v panicErr=%v", i, cbErr, panicErr)
		}
	}

	// 回调取消请求上下文后立即返回：完成与超时同刻就绪时不得泄漏槽位/残留。
	raceSrv := covManualServer()
	for i := 0; i < 200; i++ {
		reqCtx, reqCancel := context.WithCancel(context.Background())
		raceReq := httptest.NewRequest(http.MethodGet, "http://example.com/", nil).WithContext(reqCtx)
		raceSrv.OnConnect = func(*http.Request, *Client) error {
			reqCancel()
			return nil
		}
		err := raceSrv.invokeOnConnect(raceReq, nil)
		reqCancel()
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancel race iter %d err = %v", i, err)
		}
	}
	waitForCondition(t, time.Second, func() bool {
		st := raceSrv.Stats()
		return st.OnConnectActive == 0 && st.OnConnectResidual == 0
	}, "cancel race OnConnect slots not released")
}

func TestRound4OnAuthTimeoutConcurrencyAndStopConvergence(t *testing.T) {
	// 直接调用 acquireAuthSlot 覆盖 nil/限额/残留上限/默认分支。
	if _, ok := (*Server)(nil).acquireAuthSlot(); ok {
		t.Fatal("nil server acquireAuthSlot should fail")
	}
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	sem, ok := srv.acquireAuthSlot()
	if !ok {
		t.Fatal("first auth slot should succeed")
	}
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("second auth slot should fail when full")
	}
	<-sem
	srv.authResidual.Store(1)
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("residual cap should reject auth slot")
	}
	srv.authResidual.Store(0)

	// 槽位满时 invokeAuth 返回明确错误。
	srv.authMu.Lock()
	if srv.authSem == nil {
		srv.authSem = make(chan struct{}, 1)
	}
	srv.authSem <- struct{}{}
	srv.authMu.Unlock()
	blockedClient := covNewClient(4040, nil, srv)
	if cbErr, _ := blockedClient.invokeAuth(srv, nil); cbErr == nil {
		t.Fatal("invokeAuth with full semaphore should fail")
	}
	<-srv.authSem

	// 默认并发上限分支（MaxConcurrentOnConnect=0）。
	defSrv := covManualServer()
	sem2, ok := defSrv.acquireAuthSlot()
	if !ok {
		t.Fatal("default auth slot should succeed")
	}
	<-sem2

	// 阻塞 OnAuth 按认证截止时间收敛并记录残留。
	authStarted := make(chan struct{})
	authRelease := make(chan struct{})
	srv3 := covManualServer()
	srv3.OnAuth = func(*Client, *[]byte) error {
		close(authStarted)
		<-authRelease
		return nil
	}
	c := covNewClient(4041, nil, srv3)
	c.setAuthDeadline(time.Now().Add(60 * time.Millisecond))
	done := make(chan bool, 1)
	go func() {
		done <- c.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`)), nil, nil)
	}()
	<-authStarted
	select {
	case cont := <-done:
		if cont {
			t.Fatal("timed out auth callback should stop reading")
		}
	case <-time.After(time.Second):
		t.Fatal("OnAuth timeout not enforced")
	}
	if c.GetStatus() != CLOSED || c.IsAuthenticated() {
		t.Fatalf("auth timeout state status=%v auth=%v", c.GetStatus(), c.IsAuthenticated())
	}
	if st := srv3.Stats(); st.AuthTimeouts != 1 || st.AuthResidual != 1 {
		t.Fatalf("auth stats after timeout = %+v", st)
	}
	close(authRelease)
	waitForCondition(t, time.Second, func() bool {
		return srv3.Stats().AuthResidual == 0
	}, "auth residual not released")

	// 真实服务中阻塞 OnAuth：认证截止时间到期后连接关闭，Stop 在有限时间内收敛。
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.AuthTimeoutSeconds = 1
	cfg.ConnectTimeoutSeconds = 1
	authStarted2 := make(chan struct{})
	authRelease2 := make(chan struct{})
	var once sync.Once
	realSrv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	realSrv.OnAuth = func(*Client, *[]byte) error {
		once.Do(func() { close(authStarted2) })
		<-authRelease2
		return nil
	}
	if err := realSrv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+realSrv.Addr()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`))); err != nil {
		t.Fatal(err)
	}
	<-authStarted2
	stopStart := time.Now()
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := realSrv.Stop(stopCtx); err != nil {
		t.Fatalf("Stop with blocking OnAuth: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > 2500*time.Millisecond {
		t.Fatalf("Stop took too long with blocking OnAuth: %v", elapsed)
	}
	_ = conn.Close()
	close(authRelease2)
	waitForCondition(t, time.Second, func() bool {
		return realSrv.Stats().AuthResidual == 0
	}, "real auth residual not released")
}

// ==================== P1 3.4 / 3.6 Stop(nil)、慢 OnConnect + Auth 预算 ====================

func TestRound4StopNilAfterBaseContextCanceled(t *testing.T) {
	cfg := covValidConfig()
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	base, cancelBase := context.WithCancel(context.Background())
	if err := srv.Start(base); err != nil {
		t.Fatal(err)
	}
	cancelBase()
	start := time.Now()
	if err := srv.Stop(nil); err != nil {
		t.Fatalf("Stop(nil) after canceled BaseContex: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Stop(nil) did not converge quickly")
	}
	if atomic.LoadInt32(&srv.state) != serverStateStopped {
		t.Fatal("server should be stopped")
	}

	// StopTimeout 配置生效：无截止时间 ctx 使用 StopTimeout 作为上界。
	block := make(chan struct{})
	blockedSrv := covManualServer()
	blockedSrv.StopTimeout = 40 * time.Millisecond
	blockedSrv.OnClosed = func(*Client) error {
		<-block
		return nil
	}
	bc := covNewClient(4050, nil, blockedSrv)
	blockedSrv.clients.Insert(bc.ID, bc)
	if err := blockedSrv.Stop(nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("StopTimeout err = %v, want deadline exceeded", err)
	}
	close(block)
	waitForCondition(t, time.Second, func() bool {
		return !bc.Stats().OnClosedRunning
	}, "blocked OnClosed not finished")
	blockedSrv.StopTimeout = 2 * time.Second
	if err := blockedSrv.Stop(nil); err != nil {
		t.Fatalf("retry Stop(nil): %v", err)
	}
}

func TestRound4SlowOnConnectDoesNotConsumeAuthBudget(t *testing.T) {
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.DefaultAcceptAuth = true
	cfg.ConnectTimeoutSeconds = 2
	cfg.AuthTimeoutSeconds = 1
	connected := make(chan *Client, 1)
	fake := clock.NewFake(time.Unix(2000, 0))
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(_ *http.Request, c *Client) error {
		// 通过实例 Fake clock 推进超过认证预算，OnConnect 自身同步返回，避免真实 Sleep 抖动。
		fake.Advance(2 * time.Second)
		connected <- c
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.clock = fake
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`))); err != nil {
		t.Fatal(err)
	}
	var client *Client
	select {
	case client = <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnect did not finish")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return client.IsAuthenticated() && client.GetStatus() == CONNECTED
	}, "AUTH after slow OnConnect should be accepted")
}

// ==================== P2 finish close / malformed / CloseError / Ping ====================

func TestRound4FinishCloseAfterPanicSegmentedCleanup(t *testing.T) {
	srv := covServer()
	var closedCalls atomic.Int32
	srv.OnClosed = func(*Client) error {
		closedCalls.Add(1)
		return nil
	}
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(4060, cc, srv)
	c.sendOnce.Do(func() {})
	testSetSendQueue(c, 4)
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("queued"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	srv.clients.Insert(c.ID, c)
	c.rwMutex.Lock()
	testSetClientConn(c, &websocket.Conn{}) // Close 触发 panic，验证后续阶段仍执行
	c.rwMutex.Unlock()
	c.finishClosePanic(true, nil, nil, nil)
	if closedCalls.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", closedCalls.Load())
	}
	if _, ok := srv.clients.Get(c.ID); ok {
		t.Fatal("client not removed from registry after panic stage")
	}
	if c.localBudget.Used() != 0 {
		t.Fatalf("queued bytes not released: %d", c.localBudget.Used())
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not signaled")
	}
}

func TestRound4MalformedFrameThresholdAndCloseError1006(t *testing.T) {
	srv := covServer()
	srv.cfg = &WSConfig{MaxMessageSize: 1024, EventNameWhitelist: []string{"allowed"}, MalformedFramePolicy: "default"}
	srv.config = srv.cfg
	c := covNewClient(4070, nil, srv)
	c.SetAuth(true)
	var schemaErrs atomic.Int32
	c.OnError = func(et EventError, _ error) {
		if et == DATA_SCHEMA_ERROR {
			schemaErrs.Add(1)
		}
	}
	for i := 0; i < defaultMaxMalformedFrames; i++ {
		cont := c.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil)
		if i < defaultMaxMalformedFrames-1 && !cont {
			t.Fatalf("malformed frame %d should continue", i)
		}
		if i == defaultMaxMalformedFrames-1 && cont {
			t.Fatal("malformed threshold should close connection")
		}
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("malformed threshold status = %v, want CLOSED", c.GetStatus())
	}
	if c.Stats().MalformedFrames != defaultMaxMalformedFrames {
		t.Fatalf("malformed frames = %d", c.Stats().MalformedFrames)
	}

	// CloseError 1006 不伪造合法 Close 负载，按读错误上报。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	closeClient := covNewClient(4071, cc, nil)
	var onCloseCalls atomic.Int32
	var readErrs atomic.Int32
	closeClient.OnClose = func(*[]byte) error {
		onCloseCalls.Add(1)
		return nil
	}
	closeClient.OnError = func(et EventError, _ error) {
		if et == WS_READ_MESSAGE_ERROR {
			readErrs.Add(1)
		}
	}
	closeClient.handleReadError(&websocket.CloseError{Code: websocket.CloseAbnormalClosure, Text: "unexpected EOF"})
	if onCloseCalls.Load() != 0 {
		t.Fatalf("1006 should not invoke OnClose with fake frame: %d", onCloseCalls.Load())
	}
	if readErrs.Load() != 1 {
		t.Fatalf("1006 read errors = %d, want 1", readErrs.Load())
	}
	if closeClient.GetStatus() != CLOSED {
		t.Fatalf("1006 status = %v, want CLOSED", closeClient.GetStatus())
	}
}

func TestRound4PingUpdatesHeartbeatAndConcurrentPongIsolation(t *testing.T) {
	c := covNewClient(4080, nil, nil)
	c.SetAuth(true)
	before := c.GetHeartbeatTime()
	time.Sleep(2 * time.Millisecond)
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, nil), nil, nil) {
		t.Fatal("PING should continue")
	}
	if !c.GetHeartbeatTime().After(before) {
		t.Fatal("application PING did not update HeartbeatTime")
	}

	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	rc := covNewClient(4081, cc, nil)
	rc.SetAuth(true)
	pongCh := make(chan string, 1)
	sc.SetPongHandler(func(appData string) error {
		if appData == "auto-reply" {
			select {
			case pongCh <- appData:
			default:
			}
		}
		return nil
	})
	readDone := make(chan struct{})
	go func() {
		_ = sc.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, _ = sc.ReadMessage()
		close(readDone)
	}()
	recvDone := make(chan struct{})
	go func() {
		rc.reciveData()
		close(recvDone)
	}()
	stopPong := make(chan struct{})
	var pongWG sync.WaitGroup
	pongWG.Add(1)
	go func() {
		defer pongWG.Done()
		for {
			select {
			case <-stopPong:
				return
			default:
				_ = rc.Pong("user-concurrent")
			}
		}
	}()
	if err := sc.WriteControl(websocket.PingMessage, []byte("auto-reply"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	gotAuto := false
	deadline := time.After(2 * time.Second)
	for !gotAuto {
		select {
		case data := <-pongCh:
			if data == "auto-reply" {
				gotAuto = true
			}
		case <-deadline:
			t.Fatal("concurrent Pong suppressed automatic ping reply")
		}
	}
	close(stopPong)
	pongWG.Wait()
	_ = sc.Close()
	<-readDone
	<-recvDone
	_ = rc.Close()
}

// ==================== P2 统计/辅助函数/空值分支 ====================

func TestRound4StatsAndAuxiliaryBranches(t *testing.T) {
	if st := (*Client)(nil).Stats(); st.Status != CLOSED {
		t.Fatalf("nil client stats = %+v", st)
	}
	if st := (*Server)(nil).Stats(); st.Clients != 0 || st.State != 0 {
		t.Fatalf("nil server stats = %+v", st)
	}
	c := covNewClient(4090, nil, nil)
	if st := c.Stats(); st.CloseDone || st.Status != CONNECTED {
		t.Fatalf("fresh client stats = %+v", st)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if st := c.Stats(); !st.CloseDone || st.Status != CLOSED {
		t.Fatalf("closed client stats = %+v", st)
	}
	(*Client)(nil).setCloseResult(errors.New("ignored"))
	if err := (*Client)(nil).closeResult(); err != nil {
		t.Fatalf("nil closeResult = %v", err)
	}

	// Server Stats nil maps + onConnectSem 已初始化分支。
	emptySrv := &Server{serverMutex: new(sync.RWMutex)}
	emptySrv.Stats()
	srv := covManualServer()
	srv.clients.Insert(1, covNewClient(4091, nil, srv))
	sp, _ := NewSpace("stats-space", nil)
	testAddServerSpace(srv, "stats-space", sp)
	srv.legacyPendingConns = 3
	sem, ok := srv.acquireOnConnectSlot()
	if !ok {
		t.Fatal("acquire slot failed")
	}
	st := srv.Stats()
	if st.Clients != 1 || st.Spaces != 1 || st.PendingConnections != 3 || st.OnConnectActive != 1 {
		t.Fatalf("server stats = %+v", st)
	}
	<-sem

	// waitDoneWithContext / waitChannels 分支。
	if err := waitDoneWithContext(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	closedCh := make(chan struct{})
	close(closedCh)
	if err := waitDoneWithContext(context.Background(), closedCh); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitDoneWithContext(canceled, make(chan struct{})); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitDoneWithContext canceled = %v", err)
	}
	if err := srv.waitChannels(canceled, []chan struct{}{make(chan struct{})}); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitChannels canceled = %v", err)
	}

	// SetAuth 拒绝已关闭或认证截止时间已过的连接提交认证。
	expired := covNewClient(4092, nil, nil)
	expired.setAuthDeadline(time.Now().Add(-time.Second))
	expired.SetAuth(true)
	if expired.IsAuthenticated() {
		t.Fatal("expired auth deadline should reject SetAuth(true)")
	}
	closedAuth := covNewClient(4093, nil, nil)
	if err := closedAuth.Close(); err != nil {
		t.Fatal(err)
	}
	closedAuth.SetAuth(true)
	if closedAuth.IsAuthenticated() {
		t.Fatal("closed client should reject SetAuth(true)")
	}

	// goroutineSet 0 ID 不入集合。
	var gs goroutineSet
	if gs.add(0) != 0 || gs.contains(0) {
		t.Fatal("goroutineSet 0 should be ignored")
	}
	gs.leave(0)
}

func TestRound4ServerOptionPanicAndDerivedFieldPriority(t *testing.T) {
	cfg := covValidConfig()
	if _, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(*Server) {
		panic("option panic")
	}, nil); err == nil {
		t.Fatal("ServerOption panic should return error")
	}

	// ServerOption 直接设置的 MaxConcurrentOnConnect/TimeOut 优先，且任务池基于最终配置创建。
	captured := pool.Options{}
	srv := covManualServer()
	srv.config = &WSConfig{Addr: "127.0.0.1:0", GoRoutineSize: 2}
	srv.cfg = nil
	srv.MaxConcurrentOnConnect = 0
	srv.TimeOut = 0
	srv.newSnowflakeFn = func(int64) (*idgen.Snowflake, error) { return srv.id, nil }
	origPool := srv.newPoolFn
	srv.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
		captured = opts
		if origPool != nil {
			return origPool(opts)
		}
		return pool.New(opts)
	}
	res, err := srv.finishInit(func(s *Server) {
		s.config.GoRoutineSize = 5
		s.MaxConcurrentOnConnect = 7
		s.TimeOut = 3 * time.Second
	}, 1, pool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.MaxConcurrentOnConnect != 7 || res.TimeOut != 3*time.Second {
		t.Fatalf("option direct fields overwritten: max=%d timeout=%v", res.MaxConcurrentOnConnect, res.TimeOut)
	}
	if captured.Size != 0 {
		t.Fatalf("finishInit eagerly created task pool: %+v", captured)
	}
	taskPool := res.GetTask()
	if taskPool == nil {
		t.Fatal("lazy GetTask did not create task pool")
	}
	if captured.Size != 5 {
		t.Fatalf("task pool not created from final config: size=%d", captured.Size)
	}
	_ = taskPool.ReleaseContext(context.Background())

	// 手工 Start 同步派生字段并保留显式 MaxConcurrentOnConnect/TimeOut。
	manual := &Server{
		config: &WSConfig{
			Addr:                  "127.0.0.1:0",
			AllowAllOrigins:       true,
			IdleTimeout:           -1,
			MaxConnections:        10,
			SendQueueSize:         4,
			WriteTimeoutSeconds:   1,
			HeartbeatSleepTime:    100,
			HeartbeatTimeSeconds:  5,
			AuthTimeoutSeconds:    5,
			ConnectTimeoutSeconds: 5,
			MaxMessageSize:        1024,
		},
		HttpServer:             &http.Server{},
		logger:                 covDiscardLogger(),
		MaxConcurrentOnConnect: 9,
		TimeOut:                2 * time.Second,
		listenFn: func(string, string) (net.Listener, error) {
			return net.Listen("tcp", "127.0.0.1:0")
		},
	}
	if err := manual.Start(context.Background()); err != nil {
		t.Fatalf("manual Start: %v", err)
	}
	if manual.MaxConcurrentOnConnect != 9 || manual.TimeOut != 2*time.Second || manual.CheckOrigin == nil ||
		manual.HttpServer.IdleTimeout != 0 || manual.stopCh == nil || manual.wg == nil {
		t.Fatalf("manual Start derived fields mismatch: max=%d timeout=%v check=%v idle=%v", manual.MaxConcurrentOnConnect, manual.TimeOut, manual.CheckOrigin != nil, manual.HttpServer.IdleTimeout)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := manual.Stop(stopCtx); err != nil {
		t.Fatalf("manual Stop: %v", err)
	}
}

func TestRound4CloseClientsPremarkedWorkerWaitCanceled(t *testing.T) {
	srv := covManualServer()
	c := covNewClient(4095, nil, srv)
	srv.clients.Insert(c.ID, c)
	srv.markClosingClient(c.ID)
	defer srv.unmarkClosingClient(c.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := srv.closeClients(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("closeClients for premaked in-flight client err = %v", err)
	}
}
