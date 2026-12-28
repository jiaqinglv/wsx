package serverstate

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestLifecycleIsStoppedAndStopFailed(t *testing.T) {
	l := NewLifecycle()
	if l.IsStopped() {
		t.Fatal("created lifecycle should not be stopped")
	}
	if err := l.StopFailed(); !errors.Is(err, ErrNotStopping) {
		t.Fatalf("StopFailed on Created err = %v, want ErrNotStopping", err)
	}
	if l.TryStopFailed() || l.Load() != StateCreated {
		t.Fatal("TryStopFailed on Created should be false and state unchanged")
	}

	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	if err := l.StopFailed(); !errors.Is(err, ErrNotStopping) {
		t.Fatalf("StopFailed on Running err = %v, want ErrNotStopping", err)
	}
	if l.TryStopFailed() || l.Load() != StateRunning {
		t.Fatal("TryStopFailed on Running should be false and state unchanged")
	}

	if err := l.BeginStop(); err != nil {
		t.Fatal(err)
	}
	if err := l.StopFailed(); err != nil {
		t.Fatalf("StopFailed on Stopping err = %v", err)
	}
	if !l.TryStopFailed() || l.Load() != StateStopping {
		t.Fatal("StopFailed/TryStopFailed on Stopping should be idempotent")
	}
	if l.IsStopped() {
		t.Fatal("stopping lifecycle should not report stopped")
	}

	if err := l.FinishStop(); err != nil {
		t.Fatal(err)
	}
	if !l.IsStopped() {
		t.Fatal("stopped lifecycle should report stopped")
	}
	if err := l.StopFailed(); !errors.Is(err, ErrNotStopping) {
		t.Fatalf("StopFailed on Stopped err = %v, want ErrNotStopping", err)
	}
	if l.TryStopFailed() || l.Load() != StateStopped {
		t.Fatal("TryStopFailed on Stopped should be false and state unchanged")
	}
}

func TestLifecycleStopFailedInvalidState(t *testing.T) {
	l := NewLifecycle()
	l.state.Store(int32(State(77)))
	if err := l.StopFailed(); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("StopFailed invalid err = %v, want ErrInvalidState", err)
	}
	if l.TryStopFailed() {
		t.Fatal("TryStopFailed invalid should be false")
	}
}

func TestLifecycleReset(t *testing.T) {
	l := NewLifecycle()
	if err := l.Reset(); err != nil || l.Load() != StateCreated {
		t.Fatalf("Reset on Created err = %v state = %v", err, l.Load())
	}
	if !l.TryReset() || l.Load() != StateCreated {
		t.Fatal("TryReset on Created should succeed idempotently")
	}

	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	if err := l.Reset(); !errors.Is(err, ErrCannotReset) {
		t.Fatalf("Reset on Running err = %v, want ErrCannotReset", err)
	}
	if l.TryReset() || l.Load() != StateRunning {
		t.Fatal("TryReset on Running should be false and state unchanged")
	}

	if err := l.BeginStop(); err != nil {
		t.Fatal(err)
	}
	if err := l.Reset(); !errors.Is(err, ErrCannotReset) {
		t.Fatalf("Reset on Stopping err = %v, want ErrCannotReset", err)
	}
	if l.TryReset() || l.Load() != StateStopping {
		t.Fatal("TryReset on Stopping should be false and state unchanged")
	}

	if err := l.FinishStop(); err != nil {
		t.Fatal(err)
	}
	if err := l.Reset(); err != nil || l.Load() != StateCreated {
		t.Fatalf("Reset on Stopped err = %v state = %v", err, l.Load())
	}
	if l.IsRunning() || l.IsStopped() || !l.CanStart() {
		t.Fatal("reset lifecycle predicates mismatch")
	}
	// 复用同一实例重新运行并停止。
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	if err := l.BeginStop(); err != nil {
		t.Fatal(err)
	}
	if err := l.FinishStop(); err != nil {
		t.Fatal(err)
	}
	if err := l.Reset(); err != nil || !l.TryReset() {
		t.Fatalf("reset reuse err = %v state = %v", err, l.Load())
	}

	l.state.Store(int32(State(88)))
	if err := l.Reset(); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Reset invalid err = %v, want ErrInvalidState", err)
	}
	if l.TryReset() {
		t.Fatal("TryReset invalid should be false")
	}
}

func TestLifecycleConcurrentStopFailedAndFinish(t *testing.T) {
	const workers = 32
	for iter := 0; iter < 50; iter++ {
		l := NewLifecycle()
		if err := l.BeginStop(); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var failed atomic.Int32
		var finished atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers * 2)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				if l.TryStopFailed() {
					failed.Add(1)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				if l.TryFinishStop() {
					finished.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if l.Load() != StateStopped {
			t.Fatalf("concurrent StopFailed/FinishStop final state = %v", l.Load())
		}
		if finished.Load() != workers {
			t.Fatalf("FinishStop successes = %d, want %d", finished.Load(), workers)
		}
		if failed.Load() > workers {
			t.Fatalf("StopFailed successes = %d, want <= %d", failed.Load(), workers)
		}
	}
}

func TestLifecycleConcurrentResetAndStart(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		l := NewLifecycle()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			l.TryReset()
		}()
		go func() {
			defer wg.Done()
			<-start
			l.TryStart()
		}()
		close(start)
		wg.Wait()
		switch l.Load() {
		case StateCreated, StateRunning:
			// Reset 与 Start 竞争后只允许处于 Created 或 Running，且状态仍可继续推进。
			if err := l.BeginStop(); err != nil {
				t.Fatalf("BeginStop after race err = %v", err)
			}
			if err := l.FinishStop(); err != nil {
				t.Fatalf("FinishStop after race err = %v", err)
			}
			if err := l.Reset(); err != nil {
				t.Fatalf("Reset after race err = %v", err)
			}
		default:
			t.Fatalf("unexpected state after Reset/Start race: %v", l.Load())
		}
	}
}
