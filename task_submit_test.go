package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/pkg/pool"
	"github.com/panjf2000/ants/v2"
)

type taskTestCtxKey struct{}

func requireServerStateError(t *testing.T, err error, cause error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *Error (%v)", err, err)
	}
	if apiErr.Category != ErrorCategoryServer || apiErr.Code != ErrorCodeState {
		t.Fatalf("error = %+v, want category=%s code=%d", apiErr, ErrorCategoryServer, ErrorCodeState)
	}
	if cause != nil && !errors.Is(err, cause) {
		t.Fatalf("error %v does not wrap %v", err, cause)
	}
}

func mustSetTask(t *testing.T, srv *Server, p *pool.Pool) {
	t.Helper()
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("SetTaskChecked: %v", err)
	}
}

func TestServerTaskNilAndSnapshotErrors(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.SubmitTask(context.Background(), func(context.Context) {}); err == nil {
		t.Fatal("nil Server SubmitTask should error")
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryServer ||
			apiErr.Code != ErrorCodeInvalidArgument {
			t.Fatalf("nil Server SubmitTask err = %#v", err)
		}
	}
	if err := nilSrv.RunTask(context.Background(), func(context.Context) error { return nil }); err == nil {
		t.Fatal("nil Server RunTask should error")
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryServer ||
			apiErr.Code != ErrorCodeInvalidArgument {
			t.Fatalf("nil Server RunTask err = %#v", err)
		}
	}
	if err := nilSrv.SetTaskChecked(nil); err == nil {
		t.Fatal("nil Server SetTaskChecked should error")
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryServer ||
			apiErr.Code != ErrorCodeInvalidArgument {
			t.Fatalf("nil Server SetTaskChecked err = %#v", err)
		}
	}

	srv := covManualServer()
	if err := srv.SubmitTask(context.Background(), nil); !errors.Is(err, pool.ErrNilTask) {
		t.Fatalf("SubmitTask nil task err = %v, want ErrNilTask", err)
	}
	if err := srv.RunTask(context.Background(), nil); !errors.Is(err, pool.ErrNilTask) {
		t.Fatalf("RunTask nil task err = %v, want ErrNilTask", err)
	}
	// 正常配置的 Created Server 首次提交/运行会惰性创建任务池。
	if err := srv.RunTask(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("RunTask lazy create err = %v", err)
	}
	lazyPool := srv.GetTask()
	if lazyPool == nil {
		t.Fatal("lazy task pool not created by RunTask")
	}
	if err := lazyPool.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("release lazy task pool: %v", err)
	}
	// 未配置且无法惰性创建时仍返回 state 错误。
	noCfg := &Server{}
	requireServerStateError(t, noCfg.SubmitTask(context.Background(), func(context.Context) {}), nil)
	requireServerStateError(t, noCfg.RunTask(context.Background(), func(context.Context) error { return nil }), nil)

	p := newRound9Pool(t, 1)
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("SetTaskChecked created err = %v", err)
	}

	atomic.StoreInt32(&srv.state, serverStateStopping)
	requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
	requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)

	atomic.StoreInt32(&srv.state, serverStateStopped)
	requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
	requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)
}

func TestServerSetTaskCheckedStates(t *testing.T) {
	srv := covManualServer()
	pOld := newRound9Pool(t, 1)
	pNew := newRound9Pool(t, 1)
	defer pOld.ReleaseTimeoutContext(context.Background(), time.Second)
	defer pNew.ReleaseTimeoutContext(context.Background(), time.Second)

	if err := srv.SetTaskChecked(pOld); err != nil {
		t.Fatalf("SetTaskChecked created err = %v", err)
	}
	if srv.GetTask() != pOld {
		t.Fatal("SetTaskChecked did not install task pool")
	}
	if err := srv.SetTaskChecked(nil); err != nil {
		t.Fatalf("SetTaskChecked nil task err = %v", err)
	}
	if srv.GetTask() != nil {
		t.Fatal("SetTaskChecked(nil) did not clear task pool")
	}
	if err := srv.SetTaskChecked(pOld); err != nil {
		t.Fatalf("SetTaskChecked re-install err = %v", err)
	}

	atomic.StoreInt32(&srv.state, serverStateRunning)
	requireServerStateError(t, srv.SetTaskChecked(pNew), ErrServerAlreadyStarted)
	if srv.GetTask() != pOld {
		t.Fatal("rejected running SetTaskChecked mutated task pool")
	}

	atomic.StoreInt32(&srv.state, serverStateStopping)
	requireServerStateError(t, srv.SetTaskChecked(pNew), ErrServerClosed)
	if srv.GetTask() != pOld {
		t.Fatal("rejected stopping SetTaskChecked mutated task pool")
	}

	atomic.StoreInt32(&srv.state, serverStateStopped)
	requireServerStateError(t, srv.SetTaskChecked(pNew), ErrServerClosed)
	if srv.GetTask() != pOld {
		t.Fatal("rejected stopped SetTaskChecked mutated task pool")
	}

}

func TestServerSetTaskCheckedLifecycle(t *testing.T) {
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	oldPool := srv.GetTask()
	if oldPool == nil {
		t.Fatal("NewServer did not create task pool")
	}
	pNew := newRound9Pool(t, 1)
	if err := srv.SetTaskChecked(pNew); err != nil {
		t.Fatalf("SetTaskChecked before Start err = %v", err)
	}
	if srv.GetTask() != pNew {
		t.Fatal("SetTaskChecked before Start did not install pool")
	}
	if err := oldPool.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("release replaced initial pool: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pRejected := newRound9Pool(t, 1)
	defer pRejected.ReleaseTimeoutContext(context.Background(), time.Second)
	requireServerStateError(t, srv.SetTaskChecked(pRejected), ErrServerAlreadyStarted)
	if srv.GetTask() != pNew {
		t.Fatal("SetTaskChecked after Start mutated task pool")
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if st := pNew.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("stopped server pool stats = %+v", st)
	}
	requireServerStateError(t, srv.SetTaskChecked(pRejected), ErrServerClosed)
	if srv.GetTask() != pNew {
		t.Fatal("SetTaskChecked after Stop mutated task pool")
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("repeated Stop: %v", err)
	}
}

func TestServerSubmitRunTaskSuccessAndPropagation(t *testing.T) {
	srv := covManualServer()
	p := newRound9Pool(t, 2)
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("SetTaskChecked: %v", err)
	}

	ctx := context.WithValue(context.Background(), taskTestCtxKey{}, "value")
	var submitValue any
	var submitIsTask bool
	submitDone := make(chan struct{})
	if err := srv.SubmitTask(ctx, func(taskCtx context.Context) {
		submitValue = taskCtx.Value(taskTestCtxKey{})
		submitIsTask = srv.GetTask().IsTaskContext(taskCtx)
		close(submitDone)
	}); err != nil {
		t.Fatalf("SubmitTask err = %v", err)
	}
	select {
	case <-submitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitTask task did not run")
	}
	if submitValue != "value" {
		t.Fatalf("SubmitTask ctx value = %v, want value", submitValue)
	}
	if !submitIsTask {
		t.Fatal("SubmitTask task context not recognized by IsTaskContext")
	}

	var runValue any
	var runIsTask bool
	if err := srv.RunTask(ctx, func(taskCtx context.Context) error {
		runValue = taskCtx.Value(taskTestCtxKey{})
		runIsTask = srv.GetTask().IsTaskContext(taskCtx)
		return nil
	}); err != nil {
		t.Fatalf("RunTask err = %v", err)
	}
	if runValue != "value" {
		t.Fatalf("RunTask ctx value = %v, want value", runValue)
	}
	if !runIsTask {
		t.Fatal("RunTask task context not recognized by IsTaskContext")
	}

	var nilSubmitCtx context.Context
	nilSubmitDone := make(chan struct{})
	if err := srv.SubmitTask(nil, func(taskCtx context.Context) {
		nilSubmitCtx = taskCtx
		close(nilSubmitDone)
	}); err != nil {
		t.Fatalf("SubmitTask nil ctx err = %v", err)
	}
	select {
	case <-nilSubmitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitTask nil ctx task did not run")
	}
	if nilSubmitCtx == nil || nilSubmitCtx.Err() != nil {
		t.Fatalf("SubmitTask nil ctx task ctx = %v", nilSubmitCtx)
	}

	var nilRunCtx context.Context
	if err := srv.RunTask(nil, func(taskCtx context.Context) error {
		nilRunCtx = taskCtx
		return nil
	}); err != nil {
		t.Fatalf("RunTask nil ctx err = %v", err)
	}
	if nilRunCtx == nil || nilRunCtx.Err() != nil {
		t.Fatalf("RunTask nil ctx task ctx = %v", nilRunCtx)
	}

	taskErr := errors.New("task failed")
	if err := srv.RunTask(ctx, func(context.Context) error {
		return taskErr
	}); err != taskErr {
		t.Fatalf("RunTask error = %v, want exact %v", err, taskErr)
	}
	if err := srv.RunTask(ctx, func(context.Context) error {
		panic("run panic")
	}); !errors.Is(err, pool.ErrTaskPanicked) {
		t.Fatalf("RunTask panic err = %v, want ErrTaskPanicked", err)
	}
	panicDone := make(chan struct{})
	if err := srv.SubmitTask(ctx, func(context.Context) {
		defer close(panicDone)
		panic("submit panic")
	}); err != nil {
		t.Fatalf("SubmitTask panic task err = %v", err)
	}
	select {
	case <-panicDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitTask panic task did not run")
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.SubmitTask(canceled, func(context.Context) {
		t.Error("canceled SubmitTask task should not run")
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitTask canceled err = %v, want context.Canceled", err)
	}
	if err := srv.RunTask(canceled, func(context.Context) error {
		t.Error("canceled RunTask task should not run")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunTask canceled err = %v, want context.Canceled", err)
	}
}

func assertTaskSelfStopStateUnchanged(t *testing.T, srv *Server, p *pool.Pool) {
	t.Helper()
	if got := atomic.LoadInt32(&srv.state); got != serverStateRunning {
		t.Fatalf("self-stop changed state to %d, want running", got)
	}
	st := srv.Stats()
	if st.Stopping || st.StopAttempts != 0 || st.StopLastErrorStage != "" {
		t.Fatalf("self-stop mutated stop state: %+v", st)
	}
	if st.StopDurationNanos != 0 || st.StopHeartbeatNanos != 0 || st.StopClearSpacesNanos != 0 {
		t.Fatalf("self-stop recorded stage metrics: %+v", st)
	}
	if srv.stopState.Running() {
		t.Fatal("self-stop set stop state running")
	}
	select {
	case <-srv.stopCh:
		t.Fatal("self-stop closed stopCh")
	default:
	}
	srv.taskMu.Lock()
	frozen := srv.taskFrozen
	for _, lease := range srv.taskLeases {
		if lease.releaseDone != nil {
			srv.taskMu.Unlock()
			t.Fatal("self-stop started task release")
		}
	}
	srv.taskMu.Unlock()
	if frozen {
		t.Fatal("self-stop froze task leases")
	}
	if pst := p.Stats(); pst.Closed || pst.Release != 0 {
		t.Fatalf("self-stop released task pool: %+v", pst)
	}
}

func TestServerTaskStopSelfCallDetection(t *testing.T) {
	t.Run("SubmitTask", func(t *testing.T) {
		srv := covManualServer()
		p := newRound9Pool(t, 1)
		defer p.ReleaseTimeoutContext(context.Background(), time.Second)
		if err := srv.SetTaskChecked(p); err != nil {
			t.Fatalf("SetTaskChecked: %v", err)
		}
		atomic.StoreInt32(&srv.state, serverStateRunning)

		var stopErr, derivedErr error
		var isTaskCtx bool
		done := make(chan struct{})
		if err := srv.SubmitTask(context.Background(), func(taskCtx context.Context) {
			isTaskCtx = srv.GetTask().IsTaskContext(taskCtx)
			stopErr = srv.Stop(taskCtx)
			derived, cancel := context.WithCancel(taskCtx)
			derivedErr = srv.Stop(derived)
			cancel()
			close(done)
		}); err != nil {
			t.Fatalf("SubmitTask: %v", err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("SubmitTask self-stop task did not finish")
		}
		if !isTaskCtx {
			t.Fatal("SubmitTask task ctx not recognized by GetTask().IsTaskContext")
		}
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("Stop(taskCtx) err = %v, want ErrReleaseFromTask", stopErr)
		}
		if !errors.Is(derivedErr, pool.ErrReleaseFromTask) {
			t.Fatalf("Stop(derivedCtx) err = %v, want ErrReleaseFromTask", derivedErr)
		}
		assertTaskSelfStopStateUnchanged(t, srv, p)
	})

	t.Run("RunTask", func(t *testing.T) {
		srv := covManualServer()
		p := newRound9Pool(t, 1)
		defer p.ReleaseTimeoutContext(context.Background(), time.Second)
		if err := srv.SetTaskChecked(p); err != nil {
			t.Fatalf("SetTaskChecked: %v", err)
		}
		atomic.StoreInt32(&srv.state, serverStateRunning)

		var stopErr error
		var isTaskCtx bool
		err := srv.RunTask(context.Background(), func(taskCtx context.Context) error {
			isTaskCtx = srv.GetTask().IsTaskContext(taskCtx)
			stopErr = srv.Stop(taskCtx)
			return stopErr
		})
		if !isTaskCtx {
			t.Fatal("RunTask task ctx not recognized by GetTask().IsTaskContext")
		}
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("Stop(taskCtx) err = %v, want ErrReleaseFromTask", stopErr)
		}
		if !errors.Is(err, pool.ErrReleaseFromTask) {
			t.Fatalf("RunTask returned err = %v, want ErrReleaseFromTask", err)
		}
		assertTaskSelfStopStateUnchanged(t, srv, p)
	})
}

func TestServerTaskStopWaitsAndRejectsAfter(t *testing.T) {
	p := newRound9Pool(t, 4)
	srv := covManualServer()
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("SetTaskChecked: %v", err)
	}
	atomic.StoreInt32(&srv.state, serverStateRunning)

	gate := make(chan struct{})
	started := make(chan struct{}, 2)
	var completed atomic.Int32
	if err := srv.SubmitTask(context.Background(), func(context.Context) {
		started <- struct{}{}
		<-gate
		completed.Add(1)
	}); err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	runDone := make(chan error, 1)
	go func() {
		runDone <- srv.RunTask(context.Background(), func(context.Context) error {
			started <- struct{}{}
			<-gate
			completed.Add(1)
			return nil
		})
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("submitted task did not start")
		}
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop(context.Background()) }()
	waitForCondition(t, 2*time.Second, func() bool {
		return atomic.LoadInt32(&srv.state) == serverStateStopping && p.Stats().Closed
	}, "Stop did not enter task pool release")
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before task completion: %v", err)
	default:
	}

	requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
	requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)

	close(gate)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not finish after tasks completed")
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("RunTask err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunTask did not finish")
	}
	if got := completed.Load(); got != 2 {
		t.Fatalf("completed tasks = %d, want 2", got)
	}
	if st := p.Stats(); !st.Closed || st.Active != 0 {
		t.Fatalf("pool stats after Stop = %+v", st)
	}
	if got := atomic.LoadInt32(&srv.state); got != serverStateStopped {
		t.Fatalf("state after Stop = %d, want stopped", got)
	}
	requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
	requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)
}

func TestServerTaskConcurrentSubmitRunAndStop(t *testing.T) {
	p, err := pool.New(pool.Options{Size: 8, Nonblocking: true, Logger: covDiscardLogger()})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	srv := covManualServer()
	if err := srv.SetTaskChecked(p); err != nil {
		t.Fatalf("SetTaskChecked: %v", err)
	}
	atomic.StoreInt32(&srv.state, serverStateRunning)

	const producers = 8
	const iterations = 40
	start := make(chan struct{})
	var accepted, completed atomic.Int64
	var unexpectedMu sync.Mutex
	var unexpected []error
	var wg sync.WaitGroup
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for j := 0; j < iterations; j++ {
				var callErr error
				if id%2 == 0 {
					callErr = srv.SubmitTask(context.Background(), func(context.Context) {
						completed.Add(1)
					})
				} else {
					callErr = srv.RunTask(context.Background(), func(context.Context) error {
						completed.Add(1)
						return nil
					})
				}
				if callErr == nil {
					accepted.Add(1)
					continue
				}
				if errors.Is(callErr, ErrServerClosed) ||
					errors.Is(callErr, ants.ErrPoolClosed) ||
					errors.Is(callErr, ants.ErrPoolOverload) {
					continue
				}
				unexpectedMu.Lock()
				unexpected = append(unexpected, callErr)
				unexpectedMu.Unlock()
				return
			}
		}(i)
	}
	close(start)
	waitForCondition(t, 2*time.Second, func() bool {
		return accepted.Load() > 0
	}, "no concurrent task submission accepted")

	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop(context.Background()) }()
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("concurrent Stop err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent Stop deadlocked")
	}
	wg.Wait()

	unexpectedMu.Lock()
	for _, callErr := range unexpected {
		t.Errorf("unexpected task error: %v", callErr)
	}
	unexpectedMu.Unlock()

	if accepted.Load() == 0 {
		t.Fatal("expected at least one accepted task")
	}
	if completed.Load() != accepted.Load() {
		t.Fatalf("completed tasks = %d, accepted = %d", completed.Load(), accepted.Load())
	}
	if st := p.Stats(); !st.Closed || st.Active != 0 {
		t.Fatalf("pool stats after concurrent Stop = %+v", st)
	}
	requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
	requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)
}

func TestServerTaskMultiGenerationReleaseAndRetry(t *testing.T) {
	srv := covManualServer()
	pOld := newRound9Pool(t, 2)
	pNew := newRound9Pool(t, 2)
	// v2 契约：任务池只能在 Start 前通过 SetTaskChecked 设置；Start 前多次设置会
	// 安装多代租约，旧代际作为 retired 仍保留登记与自调用识别。
	mustSetTask(t, srv, pOld)
	mustSetTask(t, srv, pNew)
	atomic.StoreInt32(&srv.state, serverStateRunning)

	// 旧代际池任务仍须被 O(1) 识别为已登记租约，自调用 Stop 被拒绝。
	started := make(chan struct{})
	allowStop := make(chan struct{})
	stopErrCh := make(chan error, 1)
	if err := pOld.SubmitGuarded(context.Background(), func(taskCtx context.Context) {
		close(started)
		<-allowStop
		stopErrCh <- srv.Stop(taskCtx)
	}); err != nil {
		t.Fatalf("pOld.SubmitGuarded old generation: %v", err)
	}
	<-started
	close(allowStop)
	if err := <-stopErrCh; !errors.Is(err, pool.ErrReleaseFromTask) {
		t.Fatalf("retired lease self-stop err = %v, want ErrReleaseFromTask", err)
	}
	if st := srv.Stats(); st.State != serverStateRunning || st.StopAttempts != 0 {
		t.Fatalf("retired self-stop mutated stats: %+v", st)
	}
	if st := pOld.Stats(); st.Closed || st.Release != 0 {
		t.Fatalf("retired self-stop released old pool: %+v", st)
	}

	oldStarted := make(chan struct{})
	oldGate := make(chan struct{})
	if err := pOld.SubmitGuarded(context.Background(), func(context.Context) {
		close(oldStarted)
		<-oldGate
	}); err != nil {
		t.Fatalf("pOld.Submit: %v", err)
	}
	<-oldStarted
	newStarted := make(chan struct{})
	newGate := make(chan struct{})
	if err := srv.SubmitTask(context.Background(), func(context.Context) {
		close(newStarted)
		<-newGate
	}); err != nil {
		t.Fatalf("SubmitTask new generation: %v", err)
	}
	<-newStarted

	timeoutStop := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		return srv.Stop(ctx)
	}
	if err := timeoutStop(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Stop err = %v, want DeadlineExceeded", err)
	}
	if st := srv.Stats(); st.StopLastErrorStage != "releaseTask" {
		t.Fatalf("first Stop stage stats = %+v", st)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return pOld.Stats().Closed && pNew.Stats().Closed
	}, "multi-generation pools not closed on releaseTask")
	if got := pOld.Stats(); got.Release != 1 {
		t.Fatalf("old pool first release stats = %+v", got)
	}
	if got := pNew.Stats(); got.Release != 1 {
		t.Fatalf("new pool first release stats = %+v", got)
	}

	if err := timeoutStop(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second Stop err = %v, want DeadlineExceeded", err)
	}
	if got := pOld.Stats(); got.Release != 1 {
		t.Fatalf("retry duplicated old pool release: %+v", got)
	}
	if got := pNew.Stats(); got.Release != 1 {
		t.Fatalf("retry duplicated new pool release: %+v", got)
	}

	close(oldGate)
	close(newGate)
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("final Stop err = %v", err)
	}
	if got := pOld.Stats(); !got.Closed || got.Release != 1 || got.Active != 0 {
		t.Fatalf("old pool final stats = %+v", got)
	}
	if got := pNew.Stats(); !got.Closed || got.Release != 1 || got.Active != 0 {
		t.Fatalf("new pool final stats = %+v", got)
	}
	if st := srv.Stats(); st.State != serverStateStopped || st.StopLastErrorStage != "" {
		t.Fatalf("final Stop stats = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("repeated final Stop err = %v", err)
	}
	if got := pOld.Stats(); got.Release != 1 {
		t.Fatalf("repeated Stop released old pool again: %+v", got)
	}
	if got := pNew.Stats(); got.Release != 1 {
		t.Fatalf("repeated Stop released new pool again: %+v", got)
	}
}

func TestServerTaskLeaseReleaseCompatibilityAndDedupe(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.releaseTask(nil); err != nil {
		t.Fatalf("nil Server releaseTask err = %v", err)
	}
	srv := covManualServer()
	if err := srv.releaseTaskLeases(context.Background(), []*taskLease{nil, {}}); err != nil {
		t.Fatalf("releaseTaskLeases nil entries err = %v", err)
	}

	p := newRound9Pool(t, 1)
	mustSetTask(t, srv, p)
	if err := srv.releaseTaskWithTask(context.Background(), p); err != nil {
		t.Fatalf("releaseTaskWithTask registered err = %v", err)
	}
	if st := p.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("registered releaseTaskWithTask stats = %+v", st)
	}

	external := newRound9Pool(t, 1)
	srvExternal := covManualServer()
	if err := srvExternal.releaseTaskWithTask(context.Background(), external); err != nil {
		t.Fatalf("releaseTaskWithTask external err = %v", err)
	}
	if st := external.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("external releaseTaskWithTask stats = %+v", st)
	}

	// 同一池重复 SetTaskChecked 安装多代租约，Stop 按池去重仍只释放恰好一次。
	dupPool := newRound9Pool(t, 1)
	srvDup := covManualServer()
	mustSetTask(t, srvDup, dupPool)
	mustSetTask(t, srvDup, dupPool)
	if err := srvDup.Stop(context.Background()); err != nil {
		t.Fatalf("duplicate lease Stop err = %v", err)
	}
	if st := dupPool.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("duplicate lease pool stats = %+v", st)
	}
}
