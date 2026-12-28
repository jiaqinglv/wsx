package serverstate

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestStateStringAll(t *testing.T) {
	cases := []struct {
		state State
		want  string
	}{
		{StateCreated, "created"},
		{StateRunning, "running"},
		{StateStopping, "stopping"},
		{StateStopped, "stopped"},
		{State(99), ""},
	}
	for _, tc := range cases {
		if got := tc.state.String(); got != tc.want {
			t.Fatalf("State(%d).String() = %q, want %q", tc.state, got, tc.want)
		}
	}
}

func TestLifecycleZeroValue(t *testing.T) {
	var l Lifecycle
	if l.Load() != StateCreated || l.State() != StateCreated {
		t.Fatalf("zero Lifecycle state = %v/%v, want Created", l.Load(), l.State())
	}
	if !l.CanStart() || l.IsRunning() || l.IsStoppingOrStopped() {
		t.Fatal("zero Lifecycle predicates mismatch")
	}
	if got := l.String(); got != "created" {
		t.Fatalf("zero Lifecycle String = %q, want created", got)
	}

	// 零值直接 Stop：Created -> Stopping -> Stopped。
	if !l.TryBeginStop() || l.Load() != StateStopping {
		t.Fatalf("zero TryBeginStop state = %v", l.Load())
	}
	if !l.IsStoppingOrStopped() || l.IsRunning() || l.CanStart() {
		t.Fatal("stopping predicates mismatch")
	}
	if got := l.String(); got != "stopping" {
		t.Fatalf("stopping String = %q", got)
	}
	if !l.TryFinishStop() || l.Load() != StateStopped {
		t.Fatalf("zero TryFinishStop state = %v", l.Load())
	}
	if l.String() != "stopped" || !l.IsStoppingOrStopped() || l.IsRunning() || l.CanStart() {
		t.Fatal("stopped predicates/String mismatch")
	}
}

func TestNewLifecycleTransitions(t *testing.T) {
	l := NewLifecycle()
	if l.State() != StateCreated || !l.CanStart() {
		t.Fatal("NewLifecycle should start Created")
	}
	if err := l.Start(); err != nil {
		t.Fatalf("Start err = %v", err)
	}
	if l.Load() != StateRunning || !l.IsRunning() || l.CanStart() || l.IsStoppingOrStopped() {
		t.Fatal("running predicates mismatch")
	}
	if got := l.String(); got != "running" {
		t.Fatalf("running String = %q", got)
	}
	if err := l.Start(); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start err = %v, want ErrAlreadyStarted", err)
	}
	if l.TryStart() {
		t.Fatal("TryStart on Running should be false")
	}
	if l.Load() != StateRunning {
		t.Fatal("rejected Start must not change state")
	}

	if err := l.BeginStop(); err != nil {
		t.Fatalf("BeginStop err = %v", err)
	}
	if l.Load() != StateStopping {
		t.Fatalf("state after BeginStop = %v", l.Load())
	}
	// BeginStop 幂等。
	if err := l.BeginStop(); err != nil || l.Load() != StateStopping {
		t.Fatalf("idempotent BeginStop err = %v state = %v", err, l.Load())
	}
	if !l.TryBeginStop() || l.Load() != StateStopping {
		t.Fatal("TryBeginStop on Stopping should succeed idempotently")
	}
	if err := l.Start(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Start on Stopping err = %v, want ErrClosed", err)
	}
	if l.TryStart() {
		t.Fatal("TryStart on Stopping should be false")
	}

	if err := l.FinishStop(); err != nil {
		t.Fatalf("FinishStop err = %v", err)
	}
	if l.Load() != StateStopped || !l.IsStoppingOrStopped() || l.IsRunning() {
		t.Fatal("state after FinishStop mismatch")
	}
	// FinishStop 与 BeginStop 在 Stopped 上均幂等，Start 仍拒绝。
	if err := l.FinishStop(); err != nil || l.Load() != StateStopped {
		t.Fatalf("idempotent FinishStop err = %v state = %v", err, l.Load())
	}
	if !l.TryFinishStop() || !l.TryBeginStop() || l.Load() != StateStopped {
		t.Fatal("idempotent Try* on Stopped should succeed")
	}
	if err := l.BeginStop(); err != nil || l.Load() != StateStopped {
		t.Fatalf("BeginStop on Stopped err = %v state = %v", err, l.Load())
	}
	if err := l.Start(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Start on Stopped err = %v, want ErrClosed", err)
	}
	if l.TryStart() {
		t.Fatal("TryStart on Stopped should be false")
	}
}

func TestLifecycleInvalidTransitions(t *testing.T) {
	// Created 不能 FinishStop。
	created := NewLifecycle()
	if err := created.FinishStop(); !errors.Is(err, ErrNotStopping) {
		t.Fatalf("FinishStop on Created err = %v, want ErrNotStopping", err)
	}
	if created.TryFinishStop() || created.Load() != StateCreated {
		t.Fatal("TryFinishStop on Created should be false and state unchanged")
	}

	// Running 不能 FinishStop。
	running := NewLifecycle()
	if err := running.Start(); err != nil {
		t.Fatal(err)
	}
	if err := running.FinishStop(); !errors.Is(err, ErrNotStopping) {
		t.Fatalf("FinishStop on Running err = %v, want ErrNotStopping", err)
	}
	if running.TryFinishStop() || running.Load() != StateRunning {
		t.Fatal("TryFinishStop on Running should be false and state unchanged")
	}

	// Created 可直接 TryBeginStop。
	direct := NewLifecycle()
	if !direct.TryBeginStop() || direct.Load() != StateStopping {
		t.Fatal("TryBeginStop on Created should move to Stopping")
	}
}

func TestLifecycleInvalidInternalState(t *testing.T) {
	l := NewLifecycle()
	l.state.Store(int32(State(99)))
	if l.Load() != State(99) || l.State() != State(99) {
		t.Fatal("Load/State should expose invalid value")
	}
	if l.String() != "" || l.CanStart() || l.IsRunning() || l.IsStoppingOrStopped() {
		t.Fatal("invalid state predicates/String should be false/empty")
	}
	if err := l.Start(); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Start invalid err = %v", err)
	}
	if l.TryStart() {
		t.Fatal("TryStart invalid should be false")
	}
	if err := l.BeginStop(); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("BeginStop invalid err = %v", err)
	}
	if l.TryBeginStop() {
		t.Fatal("TryBeginStop invalid should be false")
	}
	if err := l.FinishStop(); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("FinishStop invalid err = %v", err)
	}
	if l.TryFinishStop() {
		t.Fatal("TryFinishStop invalid should be false")
	}
	if l.Load() != State(99) {
		t.Fatal("invalid state should remain unchanged")
	}
}

func TestLifecycleConcurrentStart(t *testing.T) {
	const workers = 64
	l := NewLifecycle()
	var successes atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if l.TryStart() {
				successes.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := successes.Load(); got != 1 {
		t.Fatalf("concurrent TryStart successes = %d, want 1", got)
	}
	if l.Load() != StateRunning || !l.IsRunning() {
		t.Fatalf("state after concurrent Start = %v", l.Load())
	}
}

func TestLifecycleConcurrentStartAndBeginStop(t *testing.T) {
	const workers = 64
	for iter := 0; iter < 20; iter++ {
		l := NewLifecycle()
		var starts atomic.Int32
		var beginStops atomic.Int32
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers * 2)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				if l.TryStart() {
					starts.Add(1)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				if l.TryBeginStop() {
					beginStops.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if starts.Load() > 1 {
			t.Fatalf("concurrent Start successes = %d, want <= 1", starts.Load())
		}
		if beginStops.Load() != workers {
			t.Fatalf("BeginStop successes = %d, want %d", beginStops.Load(), workers)
		}
		if !l.IsStoppingOrStopped() {
			t.Fatalf("state after concurrent Start/BeginStop = %v", l.Load())
		}
		// 收敛到 Stopped；Start 永远不能回退状态。
		if !l.TryFinishStop() || l.Load() != StateStopped {
			t.Fatalf("finish failed in state %v", l.Load())
		}
		if l.TryStart() {
			t.Fatal("Start after concurrent stop must fail")
		}
	}
}

func TestLifecycleConcurrentBeginStop(t *testing.T) {
	const workers = 64
	l := NewLifecycle()
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	var successes atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if l.TryBeginStop() {
				successes.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if successes.Load() != workers {
		t.Fatalf("concurrent TryBeginStop successes = %d, want %d", successes.Load(), workers)
	}
	if l.Load() != StateStopping {
		t.Fatalf("state after concurrent BeginStop = %v", l.Load())
	}
}

func TestLifecycleConcurrentFinishStop(t *testing.T) {
	const workers = 64
	l := NewLifecycle()
	if err := l.BeginStop(); err != nil {
		t.Fatal(err)
	}
	var successes atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if l.TryFinishStop() {
				successes.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if successes.Load() != workers {
		t.Fatalf("concurrent TryFinishStop successes = %d, want %d", successes.Load(), workers)
	}
	if l.Load() != StateStopped {
		t.Fatalf("state after concurrent FinishStop = %v", l.Load())
	}
}

func TestLifecycleConcurrentAllOperations(t *testing.T) {
	const workers = 32
	const rounds = 100
	l := NewLifecycle()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers * 3)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < rounds; j++ {
				l.TryStart()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < rounds; j++ {
				l.TryBeginStop()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < rounds; j++ {
				l.TryFinishStop()
			}
		}()
	}
	close(start)
	wg.Wait()
	if !l.TryBeginStop() || !l.TryFinishStop() {
		t.Fatal("lifecycle did not converge to Stopped")
	}
	if l.Load() != StateStopped || l.TryStart() || l.CanStart() || !l.IsStoppingOrStopped() {
		t.Fatalf("final state = %v, want Stopped", l.Load())
	}
}
