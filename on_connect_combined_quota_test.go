package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func onConnectTestRequest(ctx context.Context) *http.Request {
	return httptest.NewRequest(http.MethodGet, "http://example.com/", nil).WithContext(ctx)
}

func TestOnConnectCombinedQuotaDefaultHelper(t *testing.T) {
	if (*Server)(nil).onConnectCombinedQuotaEnabled() {
		t.Fatal("nil server combined quota should be disabled")
	}
	if (&Server{}).onConnectCombinedQuotaEnabled() {
		t.Fatal("zero server without config should be disabled")
	}
	srv := covManualServer()
	if !srv.onConnectCombinedQuotaEnabled() {
		t.Fatal("default combined quota should be enabled")
	}
	srv.config.OnConnectCombinedQuotaLegacy = true
	if srv.onConnectCombinedQuotaEnabled() {
		t.Fatal("legacy combined quota should be explicitly disabled")
	}
}

func TestOnConnectCombinedQuotaAcquireBranches(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	srv.config.OnConnectCombinedQuota = true

	sem, ok := srv.acquireOnConnectSlot()
	if !ok {
		t.Fatal("first combined OnConnect admission should succeed")
	}
	if got := srv.onConnectCombined.Load(); got != 1 {
		t.Fatalf("onConnectCombined = %d, want 1", got)
	}
	if _, ok := srv.acquireOnConnectSlot(); ok {
		t.Fatal("second combined OnConnect admission should be rejected")
	}
	if got := srv.onConnectCombined.Load(); got != 1 {
		t.Fatalf("rejected admission changed onConnectCombined to %d, want 1", got)
	}
	<-sem
	srv.onConnectCombined.Add(-1)

	// Combined quota is still available but the active semaphore is full:
	// reservation must roll back instead of leaking one quota unit.
	semChan, _ := srv.onConnectSemaphore()
	semChan <- struct{}{}
	if _, ok := srv.acquireOnConnectSlot(); ok {
		t.Fatal("admission with full active semaphore should be rejected")
	}
	if got := srv.onConnectCombined.Load(); got != 0 {
		t.Fatalf("semaphore rollback left onConnectCombined=%d, want 0", got)
	}
	<-semChan
}

func TestOnConnectCombinedQuotaLifecycle(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 2
	srv.config.OnConnectCombinedQuota = true

	started := make(chan int, 4)
	releases := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var releaseOnce [2]sync.Once
	releaseFn := func(i int) {
		releaseOnce[i].Do(func() { close(releases[i]) })
	}
	t.Cleanup(func() {
		releaseFn(0)
		releaseFn(1)
	})

	var seq atomic.Int32
	srv.OnConnect = func(*http.Request, *Client) error {
		id := int(seq.Add(1))
		started <- id
		<-releases[id-1]
		return nil
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- srv.invokeOnConnect(onConnectTestRequest(ctx1), nil) }()
	select {
	case id := <-started:
		if id != 1 {
			t.Fatalf("first callback id = %d, want 1", id)
		}
	case <-time.After(time.Second):
		t.Fatal("first OnConnect did not start")
	}
	cancel1()
	select {
	case err := <-done1:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("timed out OnConnect err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out OnConnect did not return")
	}
	if st := srv.Stats(); st.OnConnectResidual != 1 || st.OnConnectActive != 0 || st.OnConnectTimeouts != 1 {
		t.Fatalf("stats after timeout = %+v, want residual=1 active=0 timeouts=1", st)
	}
	if got := srv.onConnectCombined.Load(); got != 1 {
		t.Fatalf("onConnectCombined after timeout = %d, want 1", got)
	}

	done2 := make(chan error, 1)
	go func() { done2 <- srv.invokeOnConnect(onConnectTestRequest(context.Background()), nil) }()
	select {
	case id := <-started:
		if id != 2 {
			t.Fatalf("second callback id = %d, want 2", id)
		}
	case <-time.After(time.Second):
		t.Fatal("second OnConnect did not start")
	}
	if got := srv.onConnectCombined.Load(); got != 2 {
		t.Fatalf("onConnectCombined with one active+one residual = %d, want 2", got)
	}
	if err := srv.invokeOnConnect(onConnectTestRequest(context.Background()), nil); !errors.Is(err, ErrOnConnectConcurrency) {
		t.Fatalf("third OnConnect err = %v, want ErrOnConnectConcurrency", err)
	}
	if got := srv.onConnectCombined.Load(); got != 2 {
		t.Fatalf("rejected third OnConnect changed onConnectCombined to %d, want 2", got)
	}

	releaseFn(1)
	select {
	case err := <-done2:
		if err != nil {
			t.Fatalf("second OnConnect: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second OnConnect did not finish")
	}
	if got := srv.onConnectCombined.Load(); got != 1 {
		t.Fatalf("onConnectCombined after active completion = %d, want 1 (residual retained)", got)
	}

	releaseFn(0)
	waitForCondition(t, time.Second, func() bool {
		return srv.onConnectResidual.Load() == 0 && srv.onConnectCombined.Load() == 0
	}, "combined OnConnect quota not fully released")
	waitForCondition(t, time.Second, func() bool {
		return goroutineSetEmpty(&srv.callbackGoroutines)
	}, "combined OnConnect callback goroutines not cleaned")
}

func TestOnConnectCombinedQuotaOffKeepsSeparateLimits(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 2
	srv.config.OnConnectCombinedQuotaLegacy = true
	if srv.onConnectCombinedQuotaEnabled() {
		t.Fatal("combined quota should be disabled by explicit legacy setting")
	}

	started := make(chan int, 4)
	releases := []chan struct{}{
		make(chan struct{}),
		make(chan struct{}),
		make(chan struct{}),
	}
	var releaseOnce [3]sync.Once
	releaseFn := func(i int) {
		releaseOnce[i].Do(func() { close(releases[i]) })
	}
	t.Cleanup(func() {
		for i := range releases {
			releaseFn(i)
		}
	})
	var seq atomic.Int32
	srv.OnConnect = func(*http.Request, *Client) error {
		id := int(seq.Add(1))
		started <- id
		<-releases[id-1]
		return nil
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- srv.invokeOnConnect(onConnectTestRequest(ctx1), nil) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("residual setup callback did not start")
	}
	cancel1()
	select {
	case err := <-done1:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("timed out OnConnect err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out OnConnect did not return")
	}

	activeDones := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { activeDones <- srv.invokeOnConnect(onConnectTestRequest(context.Background()), nil) }()
	}
	for i := 0; i < 2; i++ {
		select {
		case id := <-started:
			if id < 2 || id > 3 {
				t.Fatalf("active callback id = %d, want 2 or 3", id)
			}
		case <-time.After(time.Second):
			t.Fatal("active OnConnect callback did not start under separate limits")
		}
	}
	if err := srv.invokeOnConnect(onConnectTestRequest(context.Background()), nil); !errors.Is(err, ErrOnConnectConcurrency) {
		t.Fatalf("admission beyond active limit err = %v, want ErrOnConnectConcurrency", err)
	}

	releaseFn(1)
	releaseFn(2)
	for i := 0; i < 2; i++ {
		select {
		case err := <-activeDones:
			if err != nil {
				t.Fatalf("active OnConnect: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("active OnConnect did not finish")
		}
	}
	releaseFn(0)
	waitForCondition(t, time.Second, func() bool {
		return srv.onConnectResidual.Load() == 0 && srv.onConnectCombined.Load() == 0
	}, "default separate-limit OnConnect cleanup failed")
}

func TestCombinedQuotaExplicitOffRejectBranches(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	srv.config.OnConnectCombinedQuotaLegacy = true
	srv.onConnectResidual.Store(1)
	if _, ok := srv.acquireOnConnectSlot(); ok {
		t.Fatal("off-mode OnConnect residual limit should reject")
	}
	srv.onConnectResidual.Store(0)
	sem, ok := srv.acquireOnConnectSlot()
	if !ok {
		t.Fatal("off-mode OnConnect admission failed")
	}
	<-sem
	srv.onConnectSemaphore()
	srv.onConnectSem <- struct{}{}
	if _, ok := srv.acquireOnConnectSlot(); ok {
		t.Fatal("off-mode OnConnect full active semaphore should reject")
	}
	<-srv.onConnectSem

	srv.authResidual.Store(1)
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("off-mode OnAuth residual limit should reject")
	}
	srv.authResidual.Store(0)
	authSem, ok := srv.acquireAuthSlot()
	if !ok {
		t.Fatal("off-mode OnAuth admission failed")
	}
	<-authSem
	srv.authMu.Lock()
	srv.authSem <- struct{}{}
	srv.authMu.Unlock()
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("off-mode OnAuth full active semaphore should reject")
	}
	select {
	case <-srv.authSem:
	default:
		t.Fatal("OnAuth semaphore not full before cleanup")
	}
}

func TestAuthCombinedQuotaAcquireAndInvokeBranches(t *testing.T) {
	srv := covManualServer()
	srv.MaxConcurrentOnConnect = 1
	srv.config.OnConnectCombinedQuota = true

	sem, ok := srv.acquireAuthSlot()
	if !ok {
		t.Fatal("first combined OnAuth admission should succeed")
	}
	if got := srv.authCombined.Load(); got != 1 {
		t.Fatalf("authCombined = %d, want 1", got)
	}
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("second combined OnAuth admission should be rejected")
	}
	if got := srv.authCombined.Load(); got != 1 {
		t.Fatalf("rejected OnAuth admission changed authCombined to %d, want 1", got)
	}
	<-sem
	srv.authCombined.Add(-1)

	srv.authMu.Lock()
	authSem := srv.authSem
	srv.authMu.Unlock()
	authSem <- struct{}{}
	if _, ok := srv.acquireAuthSlot(); ok {
		t.Fatal("OnAuth admission with full active semaphore should be rejected")
	}
	if got := srv.authCombined.Load(); got != 0 {
		t.Fatalf("OnAuth semaphore rollback left authCombined=%d, want 0", got)
	}
	<-authSem

	// Normal combined OnAuth completion releases quota.
	srv.OnAuth = func(*Client, *[]byte) error { return nil }
	c := covNewClient(9301, nil, srv)
	c.setAuthDeadline(time.Now().Add(time.Second))
	if cbErr, panicErr := c.invokeAuth(srv, nil); cbErr != nil || panicErr != nil {
		t.Fatalf("normal OnAuth invoke = (%v, %v)", cbErr, panicErr)
	}
	if got := srv.authCombined.Load(); got != 0 {
		t.Fatalf("authCombined after normal completion = %d, want 0", got)
	}

	// Timed-out combined OnAuth retains quota until callback exits.
	srv3 := covManualServer()
	srv3.MaxConcurrentOnConnect = 1
	srv3.config.OnConnectCombinedQuota = true
	started := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	srv3.OnAuth = func(*Client, *[]byte) error {
		close(started)
		<-release
		close(exited)
		return nil
	}
	blocked := covNewClient(9302, nil, srv3)
	blocked.setAuthDeadline(time.Now().Add(100 * time.Millisecond))
	authDone := make(chan struct {
		cbErr    error
		panicErr error
	}, 1)
	go func() {
		cbErr, panicErr := blocked.invokeAuth(srv3, nil)
		authDone <- struct {
			cbErr    error
			panicErr error
		}{cbErr: cbErr, panicErr: panicErr}
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("blocked OnAuth did not start")
	}
	select {
	case res := <-authDone:
		if !errors.Is(res.cbErr, context.DeadlineExceeded) || res.panicErr != nil {
			t.Fatalf("timed out OnAuth = (%v, %v), want deadline exceeded", res.cbErr, res.panicErr)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out OnAuth did not return")
	}
	if st := srv3.Stats(); st.AuthResidual != 1 || st.AuthTimeouts != 1 {
		t.Fatalf("auth stats after timeout = %+v, want residual=1 timeouts=1", st)
	}
	if got := srv3.authCombined.Load(); got != 1 {
		t.Fatalf("authCombined after timeout = %d, want 1", got)
	}
	next := covNewClient(9303, nil, srv3)
	next.setAuthDeadline(time.Now().Add(time.Second))
	if cbErr, _ := next.invokeAuth(srv3, nil); cbErr == nil {
		t.Fatal("combined OnAuth quota should reject second admission while residual is running")
	}
	if got := srv3.authCombined.Load(); got != 1 {
		t.Fatalf("rejected OnAuth admission changed authCombined to %d, want 1", got)
	}

	releaseFn()
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("blocked OnAuth did not exit")
	}
	waitForCondition(t, time.Second, func() bool {
		return srv3.authResidual.Load() == 0 && srv3.authCombined.Load() == 0
	}, "combined OnAuth quota not released on callback exit")
}
