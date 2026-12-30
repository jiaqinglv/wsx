package ws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// newRound9RunningServer 通过公开 Start 生命周期启动一个可停止的 Server（真实监听 127.0.0.1:0），
// 替代测试中直接写入 state=Running 的白盒注入；Cleanup 保证重复 Stop 收敛且无 goroutine 泄漏。
func newRound9RunningServer(t *testing.T) *Server {
	t.Helper()
	return newRound9RunningServerWithTask(t, nil)
}

// newRound9RunningServerWithTask 在 Start 前通过 SetTaskChecked 绑定任务池，
// 再以真实 Start 生命周期启动 Server；满足 v2 "仅 Start 前可设置任务池" 契约。
func newRound9RunningServerWithTask(t *testing.T, p *pool.Pool) *Server {
	t.Helper()
	srv := covManualServer()
	srv.HttpServer = &http.Server{}
	if p != nil {
		if err := srv.SetTaskChecked(p); err != nil {
			t.Fatalf("SetTaskChecked before start: %v", err)
		}
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("start round9 server: %v", err)
	}
	t.Cleanup(func() {
		_ = srv.Stop(context.Background())
	})
	return srv
}

// round9BlockUpgrade 通过真实 UpgradeHTTP 握手前的 OnHandshake 回调阻塞制造在途连接计数，
// 返回释放函数等待该 Upgrade 流程退出（行为化替代 inFlight.add/done 注入）。
func round9BlockUpgrade(t *testing.T, srv *Server) func() {
	t.Helper()
	started := make(chan struct{})
	unblock := make(chan struct{})
	done := make(chan struct{})
	srv.OnHandshake = func(*http.Request, Header) {
		close(started)
		<-unblock
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec := httptest.NewRecorder()
	go func() {
		defer close(done)
		srv.UpgradeHTTP(rec, req)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked upgrade did not reach OnHandshake")
	}
	var once sync.Once
	return func() {
		once.Do(func() { close(unblock) })
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("blocked upgrade did not exit")
		}
	}
}

// round9BlockWaitGroup 仅用于构造 waitGroup 阶段超时：Server.wg 仅由 Start 内部 goroutine 增加，
// 无法从公开 API 阻塞，因此集中到该 helper 注入一个未完成 WaitGroup。
func round9BlockWaitGroup(srv *Server) func() {
	wg := &sync.WaitGroup{}
	wg.Add(1)
	srv.wg = wg
	var once sync.Once
	return func() { once.Do(wg.Done) }
}

// round9RegisterClient 将测试客户端登记到 Server 注册表；Server 无公开注册入口，
// 集中到该 helper 避免在断言用例中散落私有字段访问。
func round9RegisterClient(srv *Server, c *Client) {
	srv.clients.Insert(c.ID, c)
}

// round9InstallNilClosingEntry 注入 nil closingEntry 以覆盖防御性清理分支。
func round9InstallNilClosingEntry(srv *Server, id int64) {
	srv.closingMu.Lock()
	srv.closingClients = map[int64]*closingEntry{id: nil}
	srv.closingMu.Unlock()
}

func newRound9Pool(t *testing.T, size int) *pool.Pool {
	t.Helper()
	p, err := pool.New(pool.Options{Size: size, Logger: covDiscardLogger()})
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	return p
}

func TestRound9StopTaskContextSelfCallMatrix(t *testing.T) {
	t.Run("SubmitGuarded root and derived ctx", func(t *testing.T) {
		before := runtime.NumGoroutine()
		p := newRound9Pool(t, 1)
		srv := newRound9RunningServerWithTask(t, p)

		done := make(chan struct{})
		var rootErr, derivedErr error
		if err := p.SubmitGuarded(context.Background(), func(taskCtx context.Context) {
			rootErr = srv.Stop(taskCtx)
			derivedCtx, cancel := context.WithCancel(taskCtx)
			derivedErr = srv.Stop(derivedCtx)
			cancel()
			close(done)
		}); err != nil {
			t.Fatalf("SubmitGuarded: %v", err)
		}
		<-done

		if !errors.Is(rootErr, pool.ErrReleaseFromTask) {
			t.Fatalf("root Stop err = %v, want ErrReleaseFromTask", rootErr)
		}
		if !errors.Is(derivedErr, pool.ErrReleaseFromTask) {
			t.Fatalf("derived Stop err = %v, want ErrReleaseFromTask", derivedErr)
		}
		st := srv.Stats()
		if st.State != serverStateRunning {
			t.Fatalf("state = %d, want running %d", st.State, serverStateRunning)
		}
		if st.Stopping || st.StopAttempts != 0 || st.StopLastErrorStage != "" {
			t.Fatalf("self-stop mutated stop state: %+v", st)
		}
		if st.StopDurationNanos != 0 || st.StopHeartbeatNanos != 0 || st.StopClearSpacesNanos != 0 {
			t.Fatalf("self-stop recorded stage metrics: %+v", st)
		}
		if p.Stats().Release != 0 {
			t.Fatalf("self-stop released task pool: %+v", p.Stats())
		}
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatalf("release pool: %v", err)
		}
		// 行为化证明 self-stop 未关闭 stopCh/未启动释放：正常 Stop 仍可完成一次。
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("normal stop after self-stop: %v", err)
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("normal stop after self-stop stats: %+v", st)
		}
		waitForCondition(t, 2*time.Second, func() bool {
			return runtime.NumGoroutine() <= before+2
		}, "self-stop leaked goroutines")
	})

	t.Run("RunGuarded", func(t *testing.T) {
		before := runtime.NumGoroutine()
		p := newRound9Pool(t, 1)
		srv := newRound9RunningServerWithTask(t, p)

		var stopErr error
		if err := p.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			stopErr = srv.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded: %v", err)
		}
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("RunGuarded Stop err = %v, want ErrReleaseFromTask", stopErr)
		}
		st := srv.Stats()
		if st.State != serverStateRunning {
			t.Fatalf("state = %d, want running %d", st.State, serverStateRunning)
		}
		if st.Stopping || st.StopAttempts != 0 {
			t.Fatalf("RunGuarded self-stop mutated stats: %+v", st)
		}
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatalf("release pool: %v", err)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("normal stop after RunGuarded self-stop: %v", err)
		}
		waitForCondition(t, 2*time.Second, func() bool {
			return runtime.NumGoroutine() <= before+2
		}, "RunGuarded self-stop leaked goroutines")
	})

	t.Run("escaped ctx after task end uses normal Stop", func(t *testing.T) {
		p := newRound9Pool(t, 1)
		srv := newRound9RunningServerWithTask(t, p)
		var escaped context.Context
		if err := p.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			escaped = taskCtx
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded: %v", err)
		}
		if p.IsTaskContext(escaped) {
			t.Fatal("escaped ctx still recognized as active task context")
		}
		if err := srv.Stop(escaped); err != nil {
			t.Fatalf("Stop with escaped ctx err = %v, want nil normal stop", err)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("normal stop after task end stats = %+v", st)
		}
	})

	t.Run("cross pool ctx uses normal Stop", func(t *testing.T) {
		pCtx := newRound9Pool(t, 1)
		defer pCtx.ReleaseTimeoutContext(context.Background(), time.Second)
		pServer := newRound9Pool(t, 1)
		srv := newRound9RunningServerWithTask(t, pServer)

		var stopErr error
		if err := pCtx.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			stopErr = srv.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded: %v", err)
		}
		if stopErr != nil {
			t.Fatalf("cross-pool Stop err = %v, want nil", stopErr)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("cross-pool normal stop stats = %+v", st)
		}
	})

	t.Run("nil GetTask uses normal Stop and runtime SetTaskChecked is rejected", func(t *testing.T) {
		p := newRound9Pool(t, 1)

		srvNil := newRound9RunningServer(t)
		var nilTaskErr error
		if err := p.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			nilTaskErr = srvNil.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded nil task: %v", err)
		}
		if nilTaskErr != nil {
			t.Fatalf("Stop with nil GetTask err = %v, want nil", nilTaskErr)
		}
		if st := srvNil.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 {
			t.Fatalf("nil GetTask normal stop stats = %+v", st)
		}

		srvSwap := newRound9RunningServerWithTask(t, p)
		var swapErr, stopErr error
		if err := p.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			swapErr = srvSwap.SetTaskChecked(nil)
			stopErr = srvSwap.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded runtime swap: %v", err)
		}
		requireServerStateError(t, swapErr, ErrServerAlreadyStarted)
		if got := srvSwap.GetTask(); got != p {
			t.Fatal("rejected runtime SetTaskChecked mutated task pool")
		}
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("Stop after rejected swap err = %v, want ErrReleaseFromTask", stopErr)
		}
		if st := srvSwap.Stats(); st.State != serverStateRunning || st.StopAttempts != 0 {
			t.Fatalf("registered lease self-stop mutated stats: %+v", st)
		}
		if stats := p.Stats(); stats.Closed || stats.Release != 0 {
			t.Fatalf("registered lease self-stop released pool: %+v", stats)
		}
		if err := srvSwap.Stop(context.Background()); err != nil {
			t.Fatalf("normal stop after rejected swap self-stop: %v", err)
		}
		if stats := p.Stats(); !stats.Closed || stats.Release != 1 {
			t.Fatalf("pool stats after normal stop = %+v", stats)
		}
		if st := srvSwap.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 {
			t.Fatalf("post-swap normal stop stats = %+v", st)
		}
	})

	t.Run("unguarded Stop ctx keeps bounded limitation", func(t *testing.T) {
		p := newRound9Pool(t, 1)
		srv := covManualServer()
		mustSetTask(t, srv, p)
		srv.StopTimeout = 15 * time.Millisecond
		started := make(chan struct{})
		result := make(chan error, 1)
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			close(started)
			result <- srv.Stop(context.Background())
		}); err != nil {
			t.Fatalf("SubmitGuarded: %v", err)
		}
		<-started
		err := <-result
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unguarded task Stop err = %v, want DeadlineExceeded", err)
		}
		if errors.Is(err, pool.ErrReleaseFromTask) {
			t.Fatal("unguarded task Stop unexpectedly returned ErrReleaseFromTask")
		}
		if st := srv.Stats(); st.StopAttempts != 1 || st.StopLastErrorStage != "releaseTask" {
			t.Fatalf("unguarded task Stop stats = %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("retry Stop after unguarded task returned: %v", err)
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" {
			t.Fatalf("unguarded retry stats = %+v", st)
		}
	})
}

func TestRound9StopStageStatsSuccessAndPrecheck(t *testing.T) {
	t.Run("all stages success", func(t *testing.T) {
		srv := covManualServer()
		srv.HttpServer = &http.Server{}
		p := newRound9Pool(t, 1)
		mustSetTask(t, srv, p)
		sp, err := NewSpace("round9-stop", nil)
		if err != nil {
			t.Fatalf("NewSpace: %v", err)
		}
		testAddServerSpace(srv, "round9-stop", sp)
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		st := srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("stop identity stats = %+v", st)
		}
		if st.StopDurationNanos <= 0 || st.StopCloseDurationNanos <= 0 ||
			st.StopHeartbeatNanos <= 0 || st.StopInFlightNanos <= 0 ||
			st.StopHTTPShutdownNanos <= 0 || st.StopWaitGroupNanos <= 0 ||
			st.StopReleaseTaskNanos <= 0 || st.StopClearSpacesNanos <= 0 {
			t.Fatalf("missing stage durations: %+v", st)
		}
		if st.ClosingClients != 0 || st.ClosingClientsRunning != 0 || st.ClosingClientsQueued != 0 {
			t.Fatalf("closing stats after stop = %+v", st)
		}
	})

	t.Run("nil HttpServer zero value safe", func(t *testing.T) {
		srv := &Server{}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("zero Server Stop: %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("zero Server stop stats = %+v", st)
		}
		if st.StopHTTPShutdownNanos != 0 {
			t.Fatalf("nil HttpServer recorded shutdown duration: %+v", st)
		}
		if st.StopHeartbeatNanos <= 0 || st.StopInFlightNanos <= 0 ||
			st.StopWaitGroupNanos <= 0 || st.StopReleaseTaskNanos <= 0 ||
			st.StopClearSpacesNanos <= 0 {
			t.Fatalf("zero Server stage durations missing: %+v", st)
		}
	})

	t.Run("ctx precheck failure records stage and clears on retry", func(t *testing.T) {
		srv := covManualServer()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Stop canceled err = %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "precheck" || !st.Stopping {
			t.Fatalf("precheck stats = %+v", st)
		}
		if st.StopHeartbeatNanos <= 0 || st.StopDurationNanos <= 0 {
			t.Fatalf("precheck timing missing: %+v", st)
		}
		if st.StopInFlightNanos != 0 || st.StopHTTPShutdownNanos != 0 ||
			st.StopWaitGroupNanos != 0 || st.StopReleaseTaskNanos != 0 ||
			st.StopClearSpacesNanos != 0 {
			t.Fatalf("precheck should not record later stages: %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("retry after precheck: %v", err)
		}
		st = srv.Stats()
		if st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" {
			t.Fatalf("retry precheck stats = %+v", st)
		}
		if st.StopInFlightNanos <= 0 || st.StopWaitGroupNanos <= 0 ||
			st.StopReleaseTaskNanos <= 0 || st.StopClearSpacesNanos <= 0 {
			t.Fatalf("retry precheck stage timings missing: %+v", st)
		}
	})
}

func TestRound9StopStageFailurePaths(t *testing.T) {
	t.Run("waitInFlight failure", func(t *testing.T) {
		srv := covManualServer()
		release := round9BlockUpgrade(t, srv)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waitInFlight Stop err = %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "waitInFlight" {
			t.Fatalf("waitInFlight stats = %+v", st)
		}
		if st.StopInFlightNanos <= 0 || st.StopHeartbeatNanos <= 0 {
			t.Fatalf("waitInFlight timing missing: %+v", st)
		}
		if st.StopWaitGroupNanos != 0 || st.StopReleaseTaskNanos != 0 || st.StopClearSpacesNanos != 0 {
			t.Fatalf("waitInFlight should not record later stages: %+v", st)
		}
		release()
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("waitInFlight retry: %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
			t.Fatalf("waitInFlight retry stats = %+v", st)
		}
	})

	t.Run("closeClients failure with running closing entry", func(t *testing.T) {
		srv := covManualServer()
		started := make(chan struct{})
		release := make(chan struct{})
		srv.OnClosed = func(*Client) error {
			close(started)
			<-release
			return nil
		}
		c := covNewClient(9101, nil, srv)
		round9RegisterClient(srv, c)
		ctx, cancel := context.WithCancel(context.Background())
		stopCh := make(chan error, 1)
		go func() { stopCh <- srv.Stop(ctx) }()
		<-started
		st := srv.Stats()
		if st.ClosingClients != 1 || st.ClosingClientsRunning != 1 || st.ClosingClientsQueued != 0 || !st.Stopping {
			t.Fatalf("running closing stats = %+v", st)
		}
		cancel()
		if err := <-stopCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("closeClients Stop err = %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "closeClients" {
			t.Fatalf("closeClients failure stats = %+v", st)
		}
		if st.StopCloseDurationNanos <= 0 || st.StopInFlightNanos <= 0 {
			t.Fatalf("closeClients timing missing: %+v", st)
		}
		if st.StopHTTPShutdownNanos != 0 || st.StopWaitGroupNanos != 0 ||
			st.StopReleaseTaskNanos != 0 || st.StopClearSpacesNanos != 0 {
			t.Fatalf("closeClients failure recorded later stages: %+v", st)
		}
		close(release)
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("closeClients retry: %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped ||
			st.ClosingClients != 0 || st.ClosingClientsRunning != 0 || st.ClosingClientsQueued != 0 {
			t.Fatalf("closeClients retry stats = %+v", st)
		}
		if st.StopWaitGroupNanos <= 0 || st.StopClearSpacesNanos <= 0 {
			t.Fatalf("closeClients retry timing missing: %+v", st)
		}
	})

	t.Run("httpShutdown failure", func(t *testing.T) {
		handlerStarted := make(chan struct{})
		handlerRelease := make(chan struct{})
		hs := &http.Server{Handler: http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			close(handlerStarted)
			<-handlerRelease
		})}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		go hs.Serve(ln)
		reqDone := make(chan struct{})
		go func() {
			resp, err := http.Get("http://" + ln.Addr().String())
			if err == nil {
				resp.Body.Close()
			}
			close(reqDone)
		}()
		<-handlerStarted
		srv := covManualServer()
		srv.HttpServer = hs
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("httpShutdown Stop err = %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "httpShutdown" {
			t.Fatalf("httpShutdown stats = %+v", st)
		}
		if st.StopHTTPShutdownNanos <= 0 || st.StopInFlightNanos <= 0 {
			t.Fatalf("httpShutdown timing missing: %+v", st)
		}
		if st.StopWaitGroupNanos != 0 || st.StopReleaseTaskNanos != 0 || st.StopClearSpacesNanos != 0 {
			t.Fatalf("httpShutdown failure recorded later stages: %+v", st)
		}
		close(handlerRelease)
		<-reqDone
		_ = hs.Close()
		retryCtx, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer retryCancel()
		if err := srv.Stop(retryCtx); err != nil {
			t.Fatalf("httpShutdown retry: %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
			t.Fatalf("httpShutdown retry stats = %+v", st)
		}
		if st.StopWaitGroupNanos <= 0 || st.StopClearSpacesNanos <= 0 {
			t.Fatalf("httpShutdown retry timing missing: %+v", st)
		}
	})

	t.Run("waitGroup failure", func(t *testing.T) {
		srv := covManualServer()
		releaseWG := round9BlockWaitGroup(srv)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waitGroup Stop err = %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "waitGroup" {
			t.Fatalf("waitGroup stats = %+v", st)
		}
		if st.StopWaitGroupNanos <= 0 || st.StopCloseDurationNanos <= 0 {
			t.Fatalf("waitGroup timing missing: %+v", st)
		}
		if st.StopReleaseTaskNanos != 0 || st.StopClearSpacesNanos != 0 {
			t.Fatalf("waitGroup failure recorded later stages: %+v", st)
		}
		releaseWG()
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("waitGroup retry: %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
			t.Fatalf("waitGroup retry stats = %+v", st)
		}
		if st.StopReleaseTaskNanos <= 0 || st.StopClearSpacesNanos <= 0 {
			t.Fatalf("waitGroup retry timing missing: %+v", st)
		}
	})

	t.Run("releaseTask failure", func(t *testing.T) {
		p := newRound9Pool(t, 1)
		srv := covManualServer()
		mustSetTask(t, srv, p)
		started := make(chan struct{})
		release := make(chan struct{})
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			close(started)
			<-release
		}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		<-started
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("releaseTask Stop err = %v", err)
		}
		st := srv.Stats()
		if st.StopAttempts != 1 || st.StopLastErrorStage != "releaseTask" {
			t.Fatalf("releaseTask stats = %+v", st)
		}
		if st.StopReleaseTaskNanos <= 0 || st.StopWaitGroupNanos <= 0 {
			t.Fatalf("releaseTask timing missing: %+v", st)
		}
		if st.StopClearSpacesNanos != 0 {
			t.Fatalf("releaseTask failure recorded clearSpaces: %+v", st)
		}
		close(release)
		retryCtx, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer retryCancel()
		if err := srv.Stop(retryCtx); err != nil {
			t.Fatalf("releaseTask retry: %v", err)
		}
		st = srv.Stats()
		if st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
			t.Fatalf("releaseTask retry stats = %+v", st)
		}
		if st.StopClearSpacesNanos <= 0 {
			t.Fatalf("releaseTask retry missing clearSpaces timing: %+v", st)
		}
	})
}

func TestRound9ClosingEntryStatesAndNilEdges(t *testing.T) {
	srv := covManualServer()
	if ch := srv.closingClientChannel(7); ch != nil {
		t.Fatal("missing closing entry should return nil channel")
	}
	srv.markClosingClientRunning(7)

	round9InstallNilClosingEntry(srv, 8)
	if chans := srv.closingClientChannels(); len(chans) != 0 {
		t.Fatalf("nil closing entry channels = %d, want 0", len(chans))
	}
	st := srv.Stats()
	if st.ClosingClients != 1 || st.ClosingClientsRunning != 0 || st.ClosingClientsQueued != 0 {
		t.Fatalf("nil closing entry stats = %+v", st)
	}
	if err := srv.closeClientForStop(context.Background(), &Client{ID: 8}); err != nil {
		t.Fatalf("closeClientForStop with nil entry err = %v", err)
	}

	srv2 := covManualServer()
	if !srv2.markClosingClient(9) || srv2.markClosingClient(9) {
		t.Fatal("markClosingClient duplicate handling failed")
	}
	ch := srv2.closingClientChannel(9)
	if ch == nil {
		t.Fatal("queued closing entry missing channel")
	}
	st = srv2.Stats()
	if st.ClosingClients != 1 || st.ClosingClientsQueued != 1 || st.ClosingClientsRunning != 0 {
		t.Fatalf("queued closing stats = %+v", st)
	}
	srv2.markClosingClientRunning(9)
	st = srv2.Stats()
	if st.ClosingClients != 1 || st.ClosingClientsRunning != 1 || st.ClosingClientsQueued != 0 {
		t.Fatalf("running closing stats = %+v", st)
	}
	srv2.unmarkClosingClient(9)
	select {
	case <-ch:
	default:
		t.Fatal("unmark did not close entry done channel")
	}
	st = srv2.Stats()
	if st.ClosingClients != 0 || st.ClosingClientsRunning != 0 || st.ClosingClientsQueued != 0 {
		t.Fatalf("closing stats after unmark = %+v", st)
	}
}

func TestRound9StopConcurrentMetricsNoRace(t *testing.T) {
	srv := covManualServer()
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		close(started)
		<-release
		return nil
	}
	c := covNewClient(9201, nil, srv)
	round9RegisterClient(srv, c)

	stopReaders := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stopReaders:
				return
			default:
				_ = srv.Stats()
				runtime.Gosched()
			}
		}
	}()

	first := make(chan error, 1)
	go func() { first <- srv.Stop(context.Background()) }()
	<-started
	if st := srv.Stats(); st.ClosingClientsRunning != 1 || st.ClosingClientsQueued != 0 {
		t.Fatalf("concurrent closing stats while blocked = %+v", st)
	}

	var waiters sync.WaitGroup
	waiterErrs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		waiters.Add(1)
		go func() {
			defer waiters.Done()
			waiterErrs <- srv.Stop(context.Background())
		}()
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first Stop err = %v", err)
	}
	waiters.Wait()
	close(waiterErrs)
	for err := range waiterErrs {
		if err != nil {
			t.Fatalf("concurrent Stop err = %v", err)
		}
	}
	close(stopReaders)
	<-readerDone

	st := srv.Stats()
	if st.StopAttempts != 1 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
		t.Fatalf("concurrent stop stats = %+v", st)
	}
	if st.ClosingClients != 0 || st.ClosingClientsRunning != 0 || st.ClosingClientsQueued != 0 {
		t.Fatalf("concurrent closing stats after stop = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("post-stop Stop err = %v", err)
	}
	if st := srv.Stats(); st.StopAttempts != 1 {
		t.Fatalf("stopped Stop should not increment attempts: %+v", st)
	}
}

func TestRound9StopTaskSnapshotConsistency(t *testing.T) {
	t.Run("SetTaskChecked during Stop is rejected and entry pool released once", func(t *testing.T) {
		pOld := newRound9Pool(t, 1)
		pNew := newRound9Pool(t, 1)
		pAfter := newRound9Pool(t, 1)
		defer pNew.ReleaseTimeoutContext(context.Background(), time.Second)
		defer pAfter.ReleaseTimeoutContext(context.Background(), time.Second)

		srv := covManualServer()
		mustSetTask(t, srv, pOld)
		started := make(chan struct{})
		release := make(chan struct{})
		srv.OnClosed = func(*Client) error {
			close(started)
			<-release
			return nil
		}
		c := covNewClient(9301, nil, srv)
		round9RegisterClient(srv, c)

		stopCh := make(chan error, 1)
		go func() { stopCh <- srv.Stop(context.Background()) }()
		<-started
		// Stop 已捕获 pOld 快照；在 closeClients 阶段暂停时运行期换池必须被拒绝。
		requireServerStateError(t, srv.SetTaskChecked(pNew), ErrServerClosed)
		close(release)
		if err := <-stopCh; err != nil {
			t.Fatalf("Stop with mid-stop SetTaskChecked err = %v", err)
		}

		if got := srv.GetTask(); got != pOld {
			t.Fatal("Stop modified task pointer; expected original pool to remain")
		}
		if oldStats := pOld.Stats(); !oldStats.Closed || oldStats.Release != 1 {
			t.Fatalf("entry snapshot pool not released exactly once: %+v", oldStats)
		}
		if newStats := pNew.Stats(); newStats.Closed || newStats.Release != 0 {
			t.Fatalf("rejected replacement pool mutated during in-flight Stop: %+v", newStats)
		}

		// Stop 后再次换池仍被拒绝，已 stopped 的 Stop 不应释放新池或重复释放旧池。
		requireServerStateError(t, srv.SetTaskChecked(pAfter), ErrServerClosed)
		if got := srv.GetTask(); got != pOld {
			t.Fatal("post-stop rejected SetTaskChecked mutated task pool")
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("post-stop Stop err = %v", err)
		}
		if oldStats := pOld.Stats(); oldStats.Release != 1 {
			t.Fatalf("post-stop Stop duplicate-released old pool: %+v", oldStats)
		}
		if afterStats := pAfter.Stats(); afterStats.Closed || afterStats.Release != 0 {
			t.Fatalf("post-stop Stop released rejected pool: %+v", afterStats)
		}
		if st := srv.Stats(); st.StopAttempts != 1 || st.State != serverStateStopped {
			t.Fatalf("post-stop metrics = %+v", st)
		}
	})

	t.Run("retry after release binds keeps first once pool", func(t *testing.T) {
		pOld := newRound9Pool(t, 1)
		pNew := newRound9Pool(t, 1)
		defer pNew.ReleaseTimeoutContext(context.Background(), time.Second)

		srv := covManualServer()
		mustSetTask(t, srv, pOld)
		started := make(chan struct{})
		release := make(chan struct{})
		if err := pOld.SubmitGuarded(context.Background(), func(context.Context) {
			close(started)
			<-release
		}); err != nil {
			t.Fatalf("SubmitGuarded: %v", err)
		}
		<-started
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first Stop err = %v, want DeadlineExceeded", err)
		}
		if st := srv.Stats(); st.StopLastErrorStage != "releaseTask" {
			t.Fatalf("first Stop stage stats = %+v", st)
		}
		// 首次释放 once 已绑定 pOld；重试前运行期换池被拒绝，重试仍只等待 pOld 释放。
		requireServerStateError(t, srv.SetTaskChecked(pNew), ErrServerClosed)
		close(release)
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("retry Stop with rejected replacement task err = %v", err)
		}
		if oldStats := pOld.Stats(); !oldStats.Closed || oldStats.Release != 1 {
			t.Fatalf("bound old pool stats = %+v", oldStats)
		}
		if newStats := pNew.Stats(); newStats.Closed || newStats.Release != 0 {
			t.Fatalf("rejected replacement pool released by retry after once binding: %+v", newStats)
		}
		if got := srv.GetTask(); got != pOld {
			t.Fatal("retry Stop or rejected SetTaskChecked modified task pointer")
		}
		if st := srv.Stats(); st.StopAttempts != 2 || st.StopLastErrorStage != "" || st.State != serverStateStopped {
			t.Fatalf("retry snapshot stats = %+v", st)
		}
	})

	t.Run("runtime swap rejected and registered lease detects self call", func(t *testing.T) {
		pCtx := newRound9Pool(t, 1)
		pCurrent := newRound9Pool(t, 1)
		defer pCurrent.ReleaseTimeoutContext(context.Background(), time.Second)

		srv := newRound9RunningServerWithTask(t, pCtx)
		var swapErr, stopErr error
		if err := pCtx.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			// 运行期换池被拒绝；当前已登记租约任务内自调用 Stop 仍被拒绝。
			swapErr = srv.SetTaskChecked(pCurrent)
			stopErr = srv.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded: %v", err)
		}
		requireServerStateError(t, swapErr, ErrServerAlreadyStarted)
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("Stop with rejected swap err = %v, want ErrReleaseFromTask", stopErr)
		}
		if got := srv.GetTask(); got != pCtx {
			t.Fatal("rejected runtime swap mutated task pointer")
		}
		if stats := pCurrent.Stats(); stats.Closed || stats.Release != 0 {
			t.Fatalf("rejected replacement pool mutated: %+v", stats)
		}
		if stats := pCtx.Stats(); stats.Closed || stats.Release != 0 {
			t.Fatalf("self-stop released registered pool: %+v", stats)
		}
		if st := srv.Stats(); st.State != serverStateRunning || st.StopAttempts != 0 {
			t.Fatalf("registered self-stop stats = %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("normal stop after self-stop: %v", err)
		}
		if stats := pCtx.Stats(); !stats.Closed || stats.Release != 1 {
			t.Fatalf("registered pool stats after Stop = %+v", stats)
		}
		if stats := pCurrent.Stats(); stats.Closed || stats.Release != 0 {
			t.Fatalf("rejected pool stats after Stop = %+v", stats)
		}
		if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 || st.StopLastErrorStage != "" {
			t.Fatalf("post-swap Stop stats = %+v", st)
		}
	})

	t.Run("same pool freshness and repeated Stop release once", func(t *testing.T) {
		p := newRound9Pool(t, 1)
		srv := covManualServer()
		mustSetTask(t, srv, p)
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if stats := p.Stats(); !stats.Closed || stats.Release != 1 {
			t.Fatalf("fresh Stop release stats = %+v", stats)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("repeated Stop: %v", err)
		}
		if stats := p.Stats(); stats.Release != 1 {
			t.Fatalf("repeated Stop duplicate-released task pool: %+v", stats)
		}
	})
}
