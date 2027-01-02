package ws

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

type callbackContextTestKey struct{}

// stopFromChild 在子 goroutine 中调用 srv.Stop(ctx) 并返回结果。
func stopFromChild(ctx context.Context, srv *Server) error {
	done := make(chan error, 1)
	go func() {
		done <- srv.Stop(ctx)
	}()
	return <-done
}

func assertServerStatsUnchanged(t *testing.T, before, after ServerStats) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("server state/metrics changed: before=%+v after=%+v", before, after)
	}
}

func TestCallbackContextMessageCallbackChildStop(t *testing.T) {
	t.Run("OnBinaryMessage", func(t *testing.T) {
		srv := covManualServer()
		before := srv.Stats()
		client := covNewClient(7101, nil, srv)
		client.SetAuth(true)
		resultCh := make(chan error, 1)
		srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
			ctx := srv.CallbackContext(context.Background())
			if !srv.hasActiveCallbackContext(ctx) {
				resultCh <- errors.New("callback context token not active")
				return nil
			}
			resultCh <- stopFromChild(ctx, srv)
			return nil
		})
		if !client.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(120), []byte("bin")), nil, nil) {
			t.Fatal("binary message should be handled")
		}
		err := <-resultCh
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("child Stop(ctx) = %v, want ErrStopFromCallback", err)
		}
		if got := srv.Stats(); got.State != serverStateCreated || got.StopAttempts != 0 {
			t.Fatalf("unexpected stop state/metrics after callback token Stop: %+v", got)
		}
		assertServerStatsUnchanged(t, before, srv.Stats())
		if !goroutineSetEmpty(&srv.callbackGoroutines) {
			t.Fatal("callback goroutine marker leaked after OnBinaryMessage")
		}
	})

	t.Run("OnEventMessage", func(t *testing.T) {
		srv := covManualServer()
		before := srv.Stats()
		client := covNewClient(7102, nil, srv)
		client.SetAuth(true)
		resultCh := make(chan error, 1)
		srv.OnEventMessage = func(_ *Client, message *EventMessage) error {
			if message == nil || message.EventName != "callback.event" {
				resultCh <- errors.New("unexpected event message")
				return nil
			}
			ctx := srv.CallbackContext(context.Background())
			if !srv.hasActiveCallbackContext(ctx) {
				resultCh <- errors.New("callback context token not active")
				return nil
			}
			resultCh <- stopFromChild(ctx, srv)
			return nil
		}
		frame := covFrame(SYS_MESSAGE, emitEventFrame(t, EventMessage{
			EventName: "callback.event",
			MessageID: "mid",
			Data:      []byte("payload"),
		}))
		if !client.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
			t.Fatal("event message should be handled")
		}
		err := <-resultCh
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("child Stop(ctx) = %v, want ErrStopFromCallback", err)
		}
		if got := srv.Stats(); got.State != serverStateCreated || got.StopAttempts != 0 {
			t.Fatalf("unexpected stop state/metrics after callback token Stop: %+v", got)
		}
		assertServerStatsUnchanged(t, before, srv.Stats())
		if !goroutineSetEmpty(&srv.callbackGoroutines) {
			t.Fatal("callback goroutine marker leaked after OnEventMessage")
		}
	})
}

func TestCallbackContextDerivedNestedAndExpiry(t *testing.T) {
	srv := covManualServer()
	var outerCtx, innerCtx context.Context
	cbErr, panicErr := srv.runServerCallbackErr("outer", func() error {
		outerCtx = srv.CallbackContext(context.Background())
		if outerCtx == nil || !srv.hasActiveCallbackContext(outerCtx) {
			return errors.New("outer callback token not active")
		}
		// 直接回调内重入保持原有语义。
		if err := srv.Stop(context.Background()); !errors.Is(err, ErrStopFromCallback) {
			return fmt.Errorf("direct Stop = %v, want ErrStopFromCallback", err)
		}
		if err := srv.Stop(outerCtx); !errors.Is(err, ErrStopFromCallback) {
			return fmt.Errorf("direct Stop(outerCtx) = %v, want ErrStopFromCallback", err)
		}

		// WithCancel/WithValue/WithTimeout 派生 context 均保留令牌。
		cancelCtx, cancel := context.WithCancel(outerCtx)
		defer cancel()
		valueCtx := context.WithValue(outerCtx, callbackContextTestKey{}, "v")
		timeoutCtx, cancelTimeout := context.WithTimeout(outerCtx, time.Minute)
		defer cancelTimeout()
		for _, derived := range []context.Context{cancelCtx, valueCtx, timeoutCtx} {
			derived := derived
			if err := stopFromChild(derived, srv); !errors.Is(err, ErrStopFromCallback) {
				return fmt.Errorf("derived child Stop = %v, want ErrStopFromCallback", err)
			}
		}

		// 同 goroutine 嵌套回调：外层令牌在内层执行期间仍有效，内层令牌仅绑定内层调用。
		innerErr, innerPanic := srv.runServerCallbackErr("inner", func() error {
			innerCtx = srv.CallbackContext(context.Background())
			if !srv.hasActiveCallbackContext(innerCtx) {
				return errors.New("inner callback token not active")
			}
			if !srv.hasActiveCallbackContext(outerCtx) {
				return errors.New("outer callback token lost during nested callback")
			}
			for _, ctx := range []context.Context{innerCtx, outerCtx} {
				if err := stopFromChild(ctx, srv); !errors.Is(err, ErrStopFromCallback) {
					return fmt.Errorf("nested child Stop = %v, want ErrStopFromCallback", err)
				}
			}
			return nil
		})
		if innerPanic != nil {
			return innerPanic
		}
		if innerErr != nil {
			return innerErr
		}
		// 内层返回后其令牌失效，但外层回调仍活跃，外层令牌继续有效。
		if srv.hasActiveCallbackContext(innerCtx) {
			return errors.New("inner callback token still active after inner return")
		}
		if !srv.hasActiveCallbackContext(outerCtx) {
			return errors.New("outer callback token expired after inner return")
		}
		return nil
	})
	if panicErr != nil {
		t.Fatalf("outer callback panic: %v", panicErr)
	}
	if cbErr != nil {
		t.Fatalf("outer callback error: %v", cbErr)
	}
	if srv.hasActiveCallbackContext(outerCtx) || srv.hasActiveCallbackContext(innerCtx) {
		t.Fatal("callback token still active after callback returned")
	}
	if !goroutineSetEmpty(&srv.callbackGoroutines) {
		t.Fatal("callback goroutine marker leaked")
	}

	// 回调返回后即使子 goroutine 仍持有 ctx，令牌也已过期，Stop 按普通调用执行。
	expiredCtx, cancel := context.WithTimeout(outerCtx, 2*time.Second)
	defer cancel()
	if err := stopFromChild(expiredCtx, srv); err != nil {
		t.Fatalf("Stop with expired callback ctx = %v, want nil", err)
	}
	if got := srv.Stats(); got.State != serverStateStopped || got.StopAttempts != 1 {
		t.Fatalf("expired token Stop did not proceed normally: %+v", got)
	}
}

func TestCallbackContextExpiredTokenDoesNotReviveOnGoroutineReuse(t *testing.T) {
	srv := covManualServer()
	var oldCtx context.Context
	if err := srv.runServerCallback("first", func() {
		oldCtx = srv.CallbackContext(context.Background())
		if !srv.hasActiveCallbackContext(oldCtx) {
			t.Error("first callback token not active")
		}
	}); err != nil {
		t.Fatal(err)
	}
	if srv.hasActiveCallbackContext(oldCtx) {
		t.Fatal("old token active immediately after callback return")
	}
	var revived bool
	if err := srv.runServerCallback("second", func() {
		revived = srv.hasActiveCallbackContext(oldCtx)
		if !srv.hasActiveCallbackContext(srv.CallbackContext(context.Background())) {
			t.Error("second callback token not active")
		}
	}); err != nil {
		t.Fatal(err)
	}
	if revived {
		t.Fatal("expired token revived during later callback on same goroutine")
	}
	if err := srv.Stop(oldCtx); err != nil {
		t.Fatalf("Stop(oldCtx) = %v, want nil", err)
	}
	if got := srv.Stats(); got.State != serverStateStopped || got.StopAttempts != 1 {
		t.Fatalf("old token affected Stop: %+v", got)
	}
}

func TestCallbackContextCrossServerIsolation(t *testing.T) {
	srvA := covManualServer()
	srvB := covManualServer()
	cbErr, panicErr := srvA.runServerCallbackErr("srvA", func() error {
		ctxA := srvA.CallbackContext(context.Background())
		if !srvA.hasActiveCallbackContext(ctxA) {
			return errors.New("srvA token not active")
		}
		if srvB.hasActiveCallbackContext(ctxA) {
			return errors.New("srvB accepted srvA token")
		}
		parent := context.WithValue(context.Background(), callbackContextTestKey{}, "outer")
		if got := srvB.CallbackContext(parent); got != parent {
			return errors.New("CallbackContext on non-owner server should return parent unchanged")
		}
		derived, cancel := context.WithTimeout(ctxA, 2*time.Second)
		defer cancel()
		err := stopFromChild(derived, srvB)
		if errors.Is(err, ErrStopFromCallback) {
			return errors.New("srvB.Stop returned ErrStopFromCallback for srvA token")
		}
		if err != nil {
			return fmt.Errorf("srvB.Stop(ctxA) = %v, want nil", err)
		}
		return nil
	})
	if panicErr != nil {
		t.Fatalf("callback panic: %v", panicErr)
	}
	if cbErr != nil {
		t.Fatalf("callback error: %v", cbErr)
	}
	if got := srvB.Stats(); got.State != serverStateStopped || got.StopAttempts != 1 {
		t.Fatalf("srvB Stop did not proceed normally: %+v", got)
	}
	if got := srvA.Stats(); got.State != serverStateCreated || got.StopAttempts != 0 {
		t.Fatalf("srvA unexpectedly affected by srvB Stop: %+v", got)
	}
	if err := srvA.Stop(context.Background()); err != nil {
		t.Fatalf("srvA cleanup Stop = %v", err)
	}
}

func TestCallbackContextOutsideAndNilHandling(t *testing.T) {
	var nilSrv *Server
	parent := context.WithValue(context.Background(), callbackContextTestKey{}, "parent")
	if got := nilSrv.CallbackContext(parent); got != parent {
		t.Fatal("nil Server CallbackContext should return parent unchanged")
	}
	if got := nilSrv.CallbackContext(nil); got != nil {
		t.Fatal("nil Server CallbackContext(nil) should return nil")
	}
	if nilSrv.hasActiveCallbackContext(parent) {
		t.Fatal("nil Server hasActiveCallbackContext = true")
	}

	srv := covManualServer()
	if got := srv.CallbackContext(parent); got != parent {
		t.Fatal("outside callback CallbackContext should return parent unchanged")
	}
	if got := srv.CallbackContext(nil); got != nil {
		t.Fatal("outside callback CallbackContext(nil) should return nil")
	}
	if srv.hasActiveCallbackContext(nil) {
		t.Fatal("hasActiveCallbackContext(nil) = true")
	}
	if srv.hasActiveCallbackContext(parent) {
		t.Fatal("hasActiveCallbackContext(parent) = true")
	}
	wrongType := context.WithValue(context.Background(), callbackContextKey{}, "not-a-token")
	if srv.hasActiveCallbackContext(wrongType) {
		t.Fatal("hasActiveCallbackContext(wrong token type) = true")
	}
	var nilToken *callbackContextToken
	if nilToken.activeFor(srv) {
		t.Fatal("nil token activeFor = true")
	}
	if (&callbackContextToken{server: srv, gid: 1, scopeID: 1}).activeFor(nil) {
		t.Fatal("token activeFor(nil server) = true")
	}
	if (&callbackContextToken{server: srv, scopeID: 1}).activeFor(srv) {
		t.Fatal("token with zero gid activeFor = true")
	}
	if (&callbackContextToken{server: srv, gid: currentGoroutineID()}).activeFor(srv) {
		t.Fatal("token with zero scopeID activeFor = true")
	}
	if (&callbackContextToken{server: srv, gid: currentGoroutineID(), scopeID: 1}).activeFor(srv) {
		t.Fatal("stale scope token activeFor = true")
	}
	var scopeSet goroutineSet
	if scopeSet.activeScopeID(0) != 0 {
		t.Fatal("activeScopeID(0) != 0")
	}
	if scopeSet.hasScopeID(0, 1) || scopeSet.hasScopeID(1, 0) || scopeSet.hasScopeID(currentGoroutineID(), 1) {
		t.Fatal("hasScopeID on empty/zero ids = true")
	}

	// 回调内 nil parent 承载令牌，nil ctx 的直接回调重入仍被识别。
	var nilParentCtx context.Context
	cbErr, panicErr := srv.runServerCallbackErr("nil-parent", func() error {
		nilParentCtx = srv.CallbackContext(nil)
		if nilParentCtx == nil || !srv.hasActiveCallbackContext(nilParentCtx) {
			return errors.New("nil parent callback context missing token")
		}
		if err := stopFromChild(nilParentCtx, srv); !errors.Is(err, ErrStopFromCallback) {
			return fmt.Errorf("child Stop(nil parent ctx) = %v, want ErrStopFromCallback", err)
		}
		if err := srv.Stop(nil); !errors.Is(err, ErrStopFromCallback) {
			return fmt.Errorf("direct Stop(nil) = %v, want ErrStopFromCallback", err)
		}
		return nil
	})
	if panicErr != nil {
		t.Fatalf("callback panic: %v", panicErr)
	}
	if cbErr != nil {
		t.Fatalf("callback error: %v", cbErr)
	}
	if srv.hasActiveCallbackContext(nilParentCtx) {
		t.Fatal("nil parent token still active after callback")
	}

	// Stop(nil) 外部调用按正常路径执行。
	if err := srv.Stop(nil); err != nil {
		t.Fatalf("Stop(nil) = %v, want nil", err)
	}
	if got := srv.Stats(); got.State != serverStateStopped || got.StopAttempts != 1 {
		t.Fatalf("Stop(nil) did not proceed normally: %+v", got)
	}
}

func TestCallbackContextTaskGuardPrecedence(t *testing.T) {
	srv := covManualServer()
	var checked bool
	runErr := srv.RunTask(context.Background(), func(taskCtx context.Context) error {
		cbErr, panicErr := srv.runServerCallbackErr("precedence", func() error {
			cbCtx := srv.CallbackContext(taskCtx)
			if !srv.hasActiveCallbackContext(cbCtx) {
				return errors.New("callback token missing on task ctx")
			}
			if err := srv.Stop(cbCtx); !errors.Is(err, pool.ErrReleaseFromTask) {
				return fmt.Errorf("Stop(cbCtx) = %v, want ErrReleaseFromTask", err)
			}
			if err := srv.Stop(taskCtx); !errors.Is(err, pool.ErrReleaseFromTask) {
				return fmt.Errorf("Stop(taskCtx) = %v, want ErrReleaseFromTask", err)
			}
			checked = true
			return nil
		})
		if panicErr != nil {
			return panicErr
		}
		return cbErr
	})
	if runErr != nil {
		t.Fatalf("RunTask precedence callback = %v", runErr)
	}
	if !checked {
		t.Fatal("precedence checks not executed")
	}
	if got := srv.Stats(); got.State != serverStateCreated || got.StopAttempts != 0 {
		t.Fatalf("task guard precedence Stop mutated server: %+v", got)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("cleanup Stop = %v", err)
	}
}

func TestCallbackContextConcurrentCallbacks(t *testing.T) {
	srv := covManualServer()
	before := srv.Stats()
	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var escaped context.Context
			cbErr, panicErr := srv.runServerCallbackErr("concurrent", func() error {
				ctx := srv.CallbackContext(context.Background())
				escaped = ctx
				if !srv.hasActiveCallbackContext(ctx) {
					return errors.New("callback token not active")
				}
				childErrCh := make(chan error, 1)
				go func() {
					derived, cancel := context.WithTimeout(
						context.WithValue(ctx, callbackContextTestKey{}, i), time.Minute)
					defer cancel()
					childErrCh <- srv.Stop(derived)
				}()
				if err := <-childErrCh; !errors.Is(err, ErrStopFromCallback) {
					return fmt.Errorf("child Stop = %v, want ErrStopFromCallback", err)
				}
				return nil
			})
			if panicErr != nil {
				errs <- panicErr
				return
			}
			if cbErr != nil {
				errs <- cbErr
				return
			}
			if srv.hasActiveCallbackContext(escaped) {
				errs <- errors.New("escaped token still active after callback returned")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	waitForCondition(t, time.Second, func() bool {
		return goroutineSetEmpty(&srv.callbackGoroutines)
	}, "callback goroutine markers leaked after concurrent callbacks")
	assertServerStatsUnchanged(t, before, srv.Stats())
}
