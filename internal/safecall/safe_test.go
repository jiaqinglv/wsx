package safecall

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type panicLogger struct{}

func (panicLogger) Handle(context.Context, slog.Record) error { panic("logger panic") }
func (panicLogger) Enabled(context.Context, slog.Level) bool  { return true }
func (panicLogger) WithAttrs([]slog.Attr) slog.Handler        { return panicLogger{} }
func (panicLogger) WithGroup(string) slog.Handler             { return panicLogger{} }

func TestPanicAndCallbackHelpers(t *testing.T) {
	if err := PanicToError(errors.New("boom")); err == nil || err.Error() != "boom" {
		t.Fatalf("PanicToError(error) = %v", err)
	}
	if err := PanicToError("boom"); err == nil || err.Error() != "panic recovered: boom" {
		t.Fatalf("PanicToError(string) = %v", err)
	}
	logger := slog.New(panicLogger{})
	SafeLogPanic(logger, "where", "panic", nil)
	SafeLogError(logger, "msg")
	SafeLogPanic(nil, "where", "panic", nil)
	SafeLogError(nil, "msg", "k", "v")

	calls := 0
	RunUserCallback(nil, "normal", func() { calls++ })
	if calls != 1 {
		t.Fatal("normal callback not executed")
	}
	if err := RunUserCallback(nil, "panic", func() { panic("boom") }); err == nil {
		t.Fatal("panic callback should return error")
	}
	if cbErr, panicErr := RunUserCallbackErr(nil, "err", func() error { return errors.New("x") }); cbErr == nil || panicErr != nil {
		t.Fatalf("RunUserCallbackErr err=%v panic=%v", cbErr, panicErr)
	}
	if _, panicErr := RunUserCallbackErr(nil, "panic", func() error { panic("x") }); panicErr == nil {
		t.Fatal("RunUserCallbackErr panic should be isolated")
	}
	if ok, panicErr := RunUserCallbackBool(nil, "true", func() bool { return true }); !ok || panicErr != nil {
		t.Fatalf("RunUserCallbackBool true=%v panic=%v", ok, panicErr)
	}
	if ok, panicErr := RunUserCallbackBool(nil, "false", func() bool { return false }); ok || panicErr != nil {
		t.Fatalf("RunUserCallbackBool false=%v panic=%v", ok, panicErr)
	}
	if _, panicErr := RunUserCallbackBool(nil, "panic", func() bool { panic("x") }); panicErr == nil {
		t.Fatal("RunUserCallbackBool panic should be isolated")
	}
}

func TestGoroutineIDHelpers(t *testing.T) {
	if ParseGoroutineID(nil) != 0 {
		t.Fatal("nil stack should parse must be 0")
	}
	if ParseGoroutineID([]byte("goroutine notnum [")) != 0 {
		t.Fatal("non numeric id must be 0")
	}
	if ParseGoroutineID([]byte("goroutine ")) != 0 {
		t.Fatal("empty id must be 0")
	}
	if got := ParseGoroutineID([]byte("goroutine 42 [running]:")); got != 42 {
		t.Fatalf("ParseGoroutineID = %d, want 42", got)
	}
	if CurrentGoroutineID() == 0 {
		t.Fatal("current goroutine id must be non-zero")
	}
}

func TestSubtractLowerBound(t *testing.T) {
	var counter atomic.Int64
	var anomalies atomic.Uint64
	counter.Store(10)
	if !SubtractLowerBound(&counter, 3, &anomalies) || counter.Load() != 7 {
		t.Fatalf("subtract failed counter=%d", counter.Load())
	}
	if SubtractLowerBound(&counter, 8, &anomalies) || counter.Load() != 7 || anomalies.Load() != 1 {
		t.Fatalf("underflow handling counter=%d anomalies=%d", counter.Load(), anomalies.Load())
	}
}

func waitFlightWaiters(t *testing.T, ft *FlightTracker, want int) {
	t.Helper()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		ft.mu.Lock()
		got := len(ft.waiters)
		ft.mu.Unlock()
		if got == want {
			return
		}
		select {
		case <-timer.C:
			t.Fatalf("FlightTracker waiters = %d, want %d", got, want)
		default:
			runtime.Gosched()
		}
	}
}

func TestFlightTracker(t *testing.T) {
	var nilTracker *FlightTracker
	_ = nilTracker // zero value pointer not required by callers; test zero value below
	var ft FlightTracker
	if err := ft.Wait(nil); err != nil {
		t.Fatalf("Wait(empty) err = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ft.Wait(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait(canceled) err = %v", err)
	}
	ft.Add()
	ft.Add()
	ft.Done()
	done := make(chan error, 1)
	go func() { done <- ft.Wait(context.Background()) }()
	ft.Done()
	if err := <-done; err != nil {
		t.Fatalf("Wait wake err = %v", err)
	}

	// Wait timeout branch: ctx finishes while a waiter is registered.
	ft.Add()
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer timeoutCancel()
	if err := ft.Wait(timeoutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait(timeout) err = %v", err)
	}
	ft.Done()

	// Multiple waiters and concurrent done wake all waiters.
	ft.Add()
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- ft.Wait(context.Background())
		}()
	}
	waitFlightWaiters(t, &ft, 2)
	ft.Done()
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("concurrent Wait err = %v", err)
		}
	}

	// Done with no active tasks should not panic or underflow.
	ft.Done()
}
