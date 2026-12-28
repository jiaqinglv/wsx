package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func TestPoolSubmitRetriesTransientOverload(t *testing.T) {
	var calls atomic.Int32
	ran := make(chan struct{}, 1)
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if calls.Add(1) == 1 {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()

	if err := p.SubmitGuarded(context.Background(), func(context.Context) { ran <- struct{}{} }); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	select {
	case <-ran:
	default:
		t.Fatal("task did not run after transient overload")
	}
	if calls.Load() != 2 {
		t.Fatalf("submit calls = %d, want 2", calls.Load())
	}
}

func TestPoolSubmitCancelDuringTransientOverload(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	entered := make(chan struct{}, 1)
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if fail.Load() {
			select {
			case entered <- struct{}{}:
			default:
			}
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(ctx, func(context.Context) {
			t.Error("task should not run")
		})
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("submit seam not called")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SubmitContext did not return after cancel")
	}
	// Slot must be released after canceled retry.
	fail.Store(false)
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit() after canceled retry error = %v", err)
	}
	if got := p.Waiting(); got != 0 {
		t.Fatalf("Waiting() = %d, want 0", got)
	}
}

func TestPoolSubmitPersistentOverloadReturns(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var calls atomic.Int32
	ran := make(chan struct{}, 1)
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		calls.Add(1)
		if fail.Load() {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, OverloadRetryWindow: 30 * time.Millisecond, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()

	err = p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	if !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit() error = %v, want ErrPoolOverload", err)
	}
	if calls.Load() < 2 {
		t.Fatalf("submit calls = %d, want retries", calls.Load())
	}
	fail.Store(false)
	if err := p.SubmitGuarded(context.Background(), func(context.Context) { ran <- struct{}{} }); err != nil {
		t.Fatalf("Submit() after overload error = %v", err)
	}
	select {
	case <-ran:
	default:
		t.Fatal("task did not run after overload cleared")
	}
}

func TestPoolSubmitRetryContextCanceledBeforeWait(t *testing.T) {
	var calls atomic.Int32
	deps := defaultPoolDeps()
	ctx, cancel := context.WithCancel(context.Background())
	deps.submit = func(_ *ants.Pool, task func()) error {
		if calls.Add(1) == 1 {
			cancel()
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()

	if err := p.SubmitGuarded(ctx, func(context.Context) {
		t.Error("task should not run")
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("submit calls = %d, want 1", calls.Load())
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit() after canceled overload error = %v", err)
	}
}

func TestPoolSubmitRetryWakesOnReleaseNotify(t *testing.T) {
	started := make(chan struct{})
	unblock := make(chan struct{})
	overloaded := make(chan struct{}, 1)
	deps := defaultPoolDeps()
	var calls atomic.Int32
	deps.submit = func(pool *ants.Pool, task func()) error {
		if calls.Add(1) == 2 {
			select {
			case overloaded <- struct{}{}:
			default:
			}
			return ants.ErrPoolOverload
		}
		return pool.Submit(task)
	}
	p, err := newWithDeps(Options{Size: 2, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()
	p.retryBackoff = time.Second
	p.retryWindow = 2 * time.Second

	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	done := make(chan error, 1)
	go func() {
		done <- p.SubmitGuarded(context.Background(), func(context.Context) {})
	}()
	select {
	case <-overloaded:
	case <-time.After(time.Second):
		t.Fatal("submit seam not called")
	}
	close(unblock)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Submit did not wake on release notification")
	}
}
