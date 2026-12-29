package connect

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// blockingDeadlineContext 在 Deadline 中阻塞，用于验证 beginClose 不在持锁状态下调用 ctx 方法。
type blockingDeadlineContext struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingDeadlineContext) Deadline() (time.Time, bool) {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return time.Time{}, false
}
func (c *blockingDeadlineContext) Done() <-chan struct{} { return nil }
func (c *blockingDeadlineContext) Err() error            { return nil }
func (c *blockingDeadlineContext) Value(any) any         { return nil }

// blockingErrContext 在 Err 中阻塞，用于验证 Close/Start 不在持锁状态下调用 ctx.Err。
type blockingErrContext struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *blockingErrContext) Done() <-chan struct{}       { return nil }
func (c *blockingErrContext) Err() error {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return nil
}
func (c *blockingErrContext) Value(any) any { return nil }

func TestAsyncCloseAndStartCaptureContextOutsideLocks(t *testing.T) {
	t.Run("beginClose Deadline outside q.mu and RWMutex", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		ctx := &blockingDeadlineContext{entered: make(chan struct{}), release: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- c.CloseContext(ctx) }()
		select {
		case <-ctx.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("ctx.Deadline not called")
		}
		q := c.sendQueue
		if !q.mu.TryLock() {
			t.Fatal("beginCloseContext held sendQueue.mu while calling ctx.Deadline")
		}
		q.mu.Unlock()
		if !c.rwMutex.TryRLock() {
			t.Fatal("beginCloseContext held RWMutex while calling ctx.Deadline")
		}
		c.rwMutex.RUnlock()
		close(ctx.release)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("CloseContext err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("CloseContext did not finish")
		}
	})

	t.Run("beginClose Err outside q.mu and RWMutex", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		ctx := &blockingErrContext{entered: make(chan struct{}), release: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- c.CloseContext(ctx) }()
		select {
		case <-ctx.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("ctx.Err not called")
		}
		q := c.sendQueue
		if !q.mu.TryLock() {
			t.Fatal("beginCloseContext held sendQueue.mu while calling ctx.Err")
		}
		q.mu.Unlock()
		if !c.rwMutex.TryRLock() {
			t.Fatal("beginCloseContext held RWMutex while calling ctx.Err")
		}
		c.rwMutex.RUnlock()
		close(ctx.release)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("CloseContext err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("CloseContext did not finish")
		}
	})

	t.Run("Start BaseContext Err outside locks", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
			Logger:        newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		ctx := &blockingErrContext{entered: make(chan struct{}), release: make(chan struct{})}
		c.baseContext = ctx
		done := make(chan error, 1)
		go func() { done <- c.Start() }()
		select {
		case <-ctx.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not call BaseContext.Err")
		}
		q := c.sendQueue
		if !q.mu.TryLock() {
			t.Fatal("Start held sendQueue.mu while calling ctx.Err")
		}
		q.mu.Unlock()
		if !c.rwMutex.TryLock() {
			t.Fatal("Start held RWMutex while calling ctx.Err")
		}
		c.rwMutex.Unlock()
		close(ctx.release)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Start err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not finish")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close err=%v", err)
		}
	})
}

func TestAsyncSlowOnErrorDoesNotBlockWorkerOrClose(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  5 * time.Second,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var writeErrSeen atomic.Bool
	c.OnError = func(et ws.EventError, _ error) {
		if et == ws.WRITE_MESSAGE_ERROR {
			writeErrSeen.Store(true)
			once.Do(func() {
				close(entered)
				<-release
			})
		}
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	payload := []byte("slow-onerror")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("SendBytes failed: %v", err)
	}
	gate.waitEntered(t)
	_ = gate.Close()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("OnError not entered")
	}
	q := c.sendQueue
	q.mu.Lock()
	done := q.workerDone
	cleared := q.fatalErr != nil && q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0
	q.mu.Unlock()
	if !cleared {
		t.Fatal("async failure state not cleared before OnError release")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker blocked by slow OnError")
	}
	closeStart := time.Now()
	closeErr := c.Close()
	if elapsed := time.Since(closeStart); elapsed > time.Second {
		t.Fatalf("Close blocked by slow OnError: %v", elapsed)
	}
	if closeErr == nil {
		t.Fatal("Close should expose async write failure")
	}
	if !c.closeComplete() {
		t.Fatal("closeDone must complete without waiting slow OnError")
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool { return writeErrSeen.Load() }, "slow OnError should finish after release")
	waitFor(t, 2*time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "error notifier did not drain/exit")
}

func TestAsyncBoundedCloseWaitTimeoutRetryAndConvergence(t *testing.T) {
	newManual := func(drain time.Duration, workerDone chan struct{}) (*ClientConnect, *sendQueue) {
		q := newSendQueue(SendQueueConfig{
			Enabled:           true,
			Size:              4,
			MaxQueuedBytes:    4096,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: drain,
		})
		q.started = true
		q.workerDone = workerDone
		c := &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			Logger:    newBenchLogging(),
			sendQueue: q,
		}
		return c, q
	}

	t.Run("timeout returns bounded and deferred finish after worker exit", func(t *testing.T) {
		workerDone := make(chan struct{})
		c, _ := newManual(20*time.Millisecond, workerDone)
		closeCalls := atomic.Int32{}
		c.OnClose = func(int64, string) error {
			closeCalls.Add(1)
			return nil
		}
		start := time.Now()
		err := c.Close()
		if !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("Close err=%v, want ErrCloseTimeout", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Close exceeded bounded wait: %v", elapsed)
		}
		if _, status := c.getConn(); status != ws.CLOSEING {
			t.Fatalf("status=%v, want CLOSEING before worker exits", status)
		}
		if c.closeComplete() {
			t.Fatal("closeDone must not close before worker exit")
		}
		// 重试在 worker 仍未退出时受 ctx 约束返回，不永久阻塞。
		retryCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := c.CloseContext(retryCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("retry CloseContext err=%v, want DeadlineExceeded", err)
		}
		// 再次以已取消 ctx 重试：不得派生第二个异步收尾协程覆盖首轮关闭错误。
		canceledCtx, cancelCanceled := context.WithCancel(context.Background())
		cancelCanceled()
		if err := c.CloseContext(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("extra canceled CloseContext err=%v, want context.Canceled", err)
		}
		close(workerDone)
		waitFor(t, 2*time.Second, func() bool {
			_, status := c.getConn()
			return status == ws.CLOSED && c.closeComplete()
		}, "deferred finish did not converge after worker exit")
		if closeCalls.Load() != 1 {
			t.Fatalf("OnClose calls=%d, want 1", closeCalls.Load())
		}
		if err := c.Close(); !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("converged Close err=%v, want ErrCloseTimeout", err)
		}
		if closeCalls.Load() != 1 {
			t.Fatalf("OnClose calls after retry=%d, want 1", closeCalls.Load())
		}
	})

	t.Run("ctx cancel bounded and retry converges", func(t *testing.T) {
		workerDone := make(chan struct{})
		c, _ := newManual(5*time.Second, workerDone)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		err := c.CloseContext(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CloseContext err=%v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("canceled Close exceeded bounded wait: %v", elapsed)
		}
		if _, status := c.getConn(); status != ws.CLOSEING {
			t.Fatalf("status=%v, want CLOSEING", status)
		}
		close(workerDone)
		waitFor(t, 2*time.Second, func() bool { return c.closeComplete() }, "canceled close did not converge")
		if err := c.Close(); !errors.Is(err, context.Canceled) {
			t.Fatalf("converged Close err=%v, want context.Canceled", err)
		}
	})
}

func TestAsyncCloseHelperBranches(t *testing.T) {
	t.Run("waitAsyncWorkerDoneBounded branches", func(t *testing.T) {
		if !waitAsyncWorkerDoneBounded(nil, time.Millisecond) {
			t.Fatal("nil done should be treated exited")
		}
		closed := make(chan struct{})
		close(closed)
		if !waitAsyncWorkerDoneBounded(closed, time.Millisecond) {
			t.Fatal("already closed done should return true")
		}
		late := make(chan struct{})
		go func() {
			runtime.Gosched()
			close(late)
		}()
		if !waitAsyncWorkerDoneBounded(late, time.Second) {
			t.Fatal("late close should return true")
		}
		never := make(chan struct{})
		if waitAsyncWorkerDoneBounded(never, 5*time.Millisecond) {
			t.Fatal("timeout should return false")
		}
	})

	t.Run("asyncForceCloseGrace branches", func(t *testing.T) {
		c := &ClientConnect{}
		qZero := &sendQueue{}
		if got := c.asyncForceCloseGrace(qZero, nil); got != defaultAsyncForceCloseGrace {
			t.Fatalf("zero timeout grace=%v", got)
		}
		qLarge := &sendQueue{closeDrainTimeout: time.Second}
		if got := c.asyncForceCloseGrace(qLarge, context.Background()); got != defaultAsyncForceCloseGrace {
			t.Fatalf("large timeout grace=%v", got)
		}
		qSmall := &sendQueue{closeDrainTimeout: time.Millisecond}
		if got := c.asyncForceCloseGrace(qSmall, nil); got != minAsyncForceCloseGrace {
			t.Fatalf("small timeout grace=%v", got)
		}
		qMid := &sendQueue{closeDrainTimeout: 100 * time.Millisecond}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		if got := c.asyncForceCloseGrace(qMid, ctx); got <= 0 || got >= 100*time.Millisecond {
			t.Fatalf("deadline-capped grace=%v", got)
		}
	})

	t.Run("scheduleAsyncFinish nil queue and nil done branches", func(t *testing.T) {
		c := &ClientConnect{
			status:  ws.CONNECTED,
			rwMutex: new(sync.RWMutex),
			closed:  make(chan struct{}),
			Logger:  newBenchLogging(),
		}
		c.scheduleAsyncFinish(closeState{doneCh: make(chan struct{})}, nil)
		waitFor(t, time.Second, func() bool { return c.closeComplete() }, "nil queue schedule finish")

		c2 := &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			closed:    make(chan struct{}),
			Logger:    newBenchLogging(),
			sendQueue: newSendQueue(SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 16, WriteTimeout: time.Second, CloseDrainTimeout: time.Second}),
		}
		c2.scheduleAsyncFinish(closeState{doneCh: make(chan struct{})}, nil)
		waitFor(t, time.Second, func() bool { return c2.closeComplete() }, "nil workerDone schedule finish")
	})

	t.Run("workerGID reentrant close", func(t *testing.T) {
		c := &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			closed:    make(chan struct{}),
			sendQueue: newSendQueue(SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 16, WriteTimeout: time.Second, CloseDrainTimeout: time.Second}),
		}
		c.workerGID.Store(currentGoroutineID())
		if err := c.Close(); !errors.Is(err, ws.ErrCloseInProgress) {
			t.Fatalf("workerGID Close err=%v, want ErrCloseInProgress", err)
		}
		c.workerGID.Store(0)
	})
}

func TestAsyncErrorNotifyBoundedQueueAndReuse(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("nil"))
	nilClient.reportErrorAsync(ws.WRITE_MESSAGE_ERROR, errors.New("nil report"))
	c := &ClientConnect{Logger: newBenchLogging()}
	c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, nil)

	entered := make(chan struct{})
	release := make(chan struct{})
	var first sync.Once
	var delivered atomic.Int32
	var last sentinelRecorder
	c.OnError = func(et ws.EventError, err error) {
		delivered.Add(1)
		last.record(et, err)
		first.Do(func() {
			close(entered)
			<-release
		})
	}
	c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("first"))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("notifier did not enter OnError")
	}
	for i := 0; i < defaultAsyncErrorNotifyQueueSize; i++ {
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("queued"))
	}
	fatalErr := errors.New("final fatal error")
	c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, fatalErr)
	if got := c.asyncErrDropped.Load(); got != 1 {
		t.Fatalf("dropped count=%d, want 1", got)
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "notifier did not drain")
	if got := delivered.Load(); got != defaultAsyncErrorNotifyQueueSize+1 {
		t.Fatalf("delivered=%d, want %d", got, defaultAsyncErrorNotifyQueueSize+1)
	}
	if last.last != fatalErr {
		t.Fatalf("latest fatal error not preserved: %v", last.last)
	}

	// 队列 worker 退出后再次入队应重新启动并正常派发。
	c.enqueueAsyncError(ws.RECOVER_ERROR, errors.New("after restart"))
	waitFor(t, 2*time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "notifier restart drain")
	if got := delivered.Load(); got != defaultAsyncErrorNotifyQueueSize+2 {
		t.Fatalf("delivered after restart=%d, want %d", got, defaultAsyncErrorNotifyQueueSize+2)
	}
}

type sentinelRecorder struct {
	mu   sync.Mutex
	last error
}

func (r *sentinelRecorder) record(_ ws.EventError, err error) {
	r.mu.Lock()
	r.last = err
	r.mu.Unlock()
}

func TestAsyncErrorNotifyStress(t *testing.T) {
	c := &ClientConnect{Logger: newBenchLogging()}
	var calls atomic.Int64
	c.OnError = func(ws.EventError, error) { calls.Add(1) }
	const workers = 8
	const perWorker = 50
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("stress"))
			}
		}()
	}
	wg.Wait()
	waitFor(t, 5*time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "stress notifier did not drain")
	if got := calls.Load() + int64(c.asyncErrDropped.Load()); got != workers*perWorker {
		t.Fatalf("delivered+dropped=%d, want %d", got, workers*perWorker)
	}
}

// armedDoneContext 记录并通知 Done() 已被调用，可选仅在 armed 后通知（避免拨号阶段干扰）。
type armedDoneContext struct {
	context.Context
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
}

func (c *armedDoneContext) Done() <-chan struct{} {
	done := c.Context.Done()
	if c.armed.Load() {
		c.once.Do(func() { close(c.entered) })
	}
	return done
}

func TestStartCanceledWhileWaitingForSendQueueLock(t *testing.T) {
	ts, _ := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	base, cancel := context.WithCancel(context.Background())
	gate := &armedDoneContext{Context: base, entered: make(chan struct{})}
	gate.armed.Store(true)
	c.baseContext = gate

	q := c.sendQueue
	q.mu.Lock()
	result := make(chan error, 1)
	go func() { result <- c.Start() }()
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		q.mu.Unlock()
		t.Fatal("Start did not capture ctx.Done before waiting lock")
	}
	cancel()
	q.mu.Unlock()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start err=%v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after lock release")
	}
	q.mu.Lock()
	started := q.started
	workerDone := q.workerDone
	q.mu.Unlock()
	if started || workerDone != nil {
		t.Fatalf("canceled Start must not start worker: started=%v workerDone=%v", started, workerDone)
	}
	c.rwMutex.RLock()
	state := c.listenState
	listenDone := c.listenDone
	c.rwMutex.RUnlock()
	if state != listenNotStarted || listenDone != nil {
		t.Fatalf("canceled Start mutated listen state: state=%d listenDone=%v", state, listenDone)
	}
}

func TestNewClientConnectCanceledWhileWaitingForServerLock(t *testing.T) {
	ts := newTestWSServer(t, nil)
	parent, cancel := context.WithCancel(context.Background())
	gate := &armedDoneContext{Context: parent, entered: make(chan struct{})}
	var srv WebSocketClientServer
	if err := srv.Start(gate); err != nil {
		t.Fatalf("server Start failed: %v", err)
	}
	locked := make(chan struct{})
	conf := &ClientConfig{
		ConnectUrl: ts.wsURL,
		NoAuth:     true,
		Logger:     newBenchLogging(),
		dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
			conn, resp, err := websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			if err == nil {
				gate.armed.Store(true)
				srv.mu.Lock()
				close(locked)
			}
			return conn, resp, err
		},
	}
	result := make(chan struct {
		c   *ClientConnect
		err error
	}, 1)
	go func() {
		c, err := srv.NewClientConnect(conf, nil, nil)
		result <- struct {
			c   *ClientConnect
			err error
		}{c: c, err: err}
	}()
	var unlocked bool
	unlock := func() {
		if !unlocked {
			unlocked = true
			srv.mu.Unlock()
		}
	}
	select {
	case <-locked:
	case <-time.After(2 * time.Second):
		t.Fatal("NewClientConnect did not reach registration lock")
	}
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		unlock()
		t.Fatal("NewClientConnect did not capture ctx.Done before waiting lock")
	}
	cancel()
	unlock()
	select {
	case res := <-result:
		if res.c != nil || !errors.Is(res.err, context.Canceled) {
			t.Fatalf("NewClientConnect got c=%v err=%v, want nil/context.Canceled", res.c, res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NewClientConnect did not return after lock release")
	}
	srv.RWMutex.RLock()
	registered := len(srv.Clients)
	srv.RWMutex.RUnlock()
	if registered != 0 {
		t.Fatalf("canceled NewClientConnect registered %d clients", registered)
	}
}

func TestContextDoneAndCancelErrHelpers(t *testing.T) {
	if safeContextDone(nil) != nil {
		t.Fatal("nil ctx Done should be nil")
	}
	if contextDoneClosed(nil) {
		t.Fatal("nil done should not be closed")
	}
	open := make(chan struct{})
	if contextDoneClosed(open) {
		t.Fatal("open done should not be closed")
	}
	closed := make(chan struct{})
	close(closed)
	if !contextDoneClosed(closed) {
		t.Fatal("closed done should be closed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := resolveCanceledContextErr(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolve canceled err=%v", err)
	}
	preErr := errors.New("pre-captured cancel")
	if err := resolveCanceledContextErr(context.Background(), preErr); !errors.Is(err, preErr) {
		t.Fatalf("resolve preErr=%v", err)
	}
	if err := resolveCanceledContextErr(context.Background(), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolve fallback err=%v", err)
	}
}

type blockingLogHandler struct {
	mu        sync.Mutex
	msgs      []string
	entered   chan struct{}
	release   chan struct{}
	blockOnce sync.Once
}

func (h *blockingLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *blockingLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.msgs = append(h.msgs, r.Message)
	h.mu.Unlock()
	h.blockOnce.Do(func() {
		close(h.entered)
		<-h.release
	})
	return nil
}
func (h *blockingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *blockingLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *blockingLogHandler) hasMessage(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, msg := range h.msgs {
		if strings.Contains(msg, substr) {
			return true
		}
	}
	return false
}

type countLogHandler struct {
	mu   sync.Mutex
	msgs []string
}

func (h *countLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.msgs = append(h.msgs, r.Message)
	h.mu.Unlock()
	return nil
}
func (h *countLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *countLogHandler) countMessage(substr string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, msg := range h.msgs {
		if strings.Contains(msg, substr) {
			n++
		}
	}
	return n
}

func asyncLogDrained(c *ClientConnect) bool {
	c.asyncLogMu.Lock()
	defer c.asyncLogMu.Unlock()
	return c.asyncLogCount == 0 && !c.asyncLogRunning
}

func TestAsyncSlowLoggerDoesNotBlockWorkerOrClose(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.enqueueAsyncLog(slog.LevelError, "nil client")

	h := &blockingLogHandler{entered: make(chan struct{}), release: make(chan struct{})}
	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    slog.New(h),
	}
	// 预置满错误队列并阻止 notifier 启动，仅验证淘汰日志与关闭路径的非阻塞性。
	c.asyncErrRing = make([]asyncErrorEvent, defaultAsyncErrorNotifyQueueSize)
	for i := range c.asyncErrRing {
		c.asyncErrRing[i] = asyncErrorEvent{et: ws.WRITE_MESSAGE_ERROR, err: errors.New("old")}
	}
	c.asyncErrCount = len(c.asyncErrRing)
	c.asyncErrRunning = true

	err := errors.New("overflow")
	start := time.Now()
	c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, err)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("first overflow blocked: %v", elapsed)
	}
	select {
	case <-h.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async logger not entered")
	}
	// 继续产生足够淘汰以触发限频日志与有界日志队列满分支，均不得阻塞调用方。
	extra := defaultAsyncErrorDropLogInterval * 9
	for i := 0; i < extra; i++ {
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, err)
	}
	if got := c.AsyncErrorDroppedCount(); got != uint64(1+extra) {
		t.Fatalf("AsyncErrorDroppedCount=%d, want %d", got, 1+extra)
	}
	closeStart := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > time.Second {
		t.Fatalf("Close blocked by slow logger: %v", elapsed)
	}
	close(h.release)
	waitFor(t, 2*time.Second, func() bool { return h.hasMessage("dropped oldest error") }, "drop log not emitted")
	waitFor(t, 2*time.Second, func() bool { return asyncLogDrained(c) }, "async log queue not drained")
}

func TestAsyncCloseInfoLogAsyncAndRecover(t *testing.T) {
	h := &countLogHandler{}
	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    slog.New(h),
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return h.countMessage("connection closed") == 1 && asyncLogDrained(c)
	}, "async close info log not emitted")
}

func TestAsyncErrorDropLogRateLimited(t *testing.T) {
	h := &countLogHandler{}
	var nilClient *ClientConnect
	if nilClient.AsyncErrorDroppedCount() != 0 {
		t.Fatal("nil client AsyncErrorDroppedCount should be 0")
	}
	c := &ClientConnect{Logger: slog.New(h)}
	if got := c.AsyncErrorDroppedCount(); got != 0 {
		t.Fatalf("initial AsyncErrorDroppedCount=%d", got)
	}
	c.asyncErrRing = make([]asyncErrorEvent, defaultAsyncErrorNotifyQueueSize)
	for i := range c.asyncErrRing {
		c.asyncErrRing[i] = asyncErrorEvent{et: ws.WRITE_MESSAGE_ERROR, err: errors.New("old")}
	}
	c.asyncErrCount = len(c.asyncErrRing)
	c.asyncErrRunning = true

	total := 1 + defaultAsyncErrorDropLogInterval*2
	err := errors.New("overflow")
	for i := 0; i < total; i++ {
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, err)
	}
	if got := c.AsyncErrorDroppedCount(); got != uint64(total) {
		t.Fatalf("AsyncErrorDroppedCount=%d, want %d", got, total)
	}
	wantLogs := 1 + total/defaultAsyncErrorDropLogInterval
	// total=1+2*N: ordinals 1, N, 2N -> 3 logs
	if wantLogs != 3 {
		wantLogs = 1 + (total-1)/defaultAsyncErrorDropLogInterval
	}
	waitFor(t, 2*time.Second, func() bool {
		return h.countMessage("dropped oldest error") == wantLogs && asyncLogDrained(c)
	}, "drop log rate limit mismatch")
}

func TestAsyncErrorDroppedCountConcurrent(t *testing.T) {
	c := &ClientConnect{Logger: newBenchLogging()}
	c.asyncErrRing = make([]asyncErrorEvent, defaultAsyncErrorNotifyQueueSize)
	for i := range c.asyncErrRing {
		c.asyncErrRing[i] = asyncErrorEvent{et: ws.WRITE_MESSAGE_ERROR, err: errors.New("old")}
	}
	c.asyncErrCount = len(c.asyncErrRing)
	c.asyncErrRunning = true
	const workers = 8
	const perWorker = 100
	err := errors.New("overflow")
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, err)
				_ = c.AsyncErrorDroppedCount()
			}
		}()
	}
	wg.Wait()
	want := uint64(workers * perWorker)
	if got := c.AsyncErrorDroppedCount(); got != want {
		t.Fatalf("concurrent AsyncErrorDroppedCount=%d, want %d", got, want)
	}
	waitFor(t, 2*time.Second, func() bool { return asyncLogDrained(c) }, "async log not drained")
}
