package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

type flakyCtx struct {
	context.Context
	calls atomic.Int32
}

func (c *flakyCtx) Err() error {
	if c.calls.Add(1) <= 1 {
		return nil
	}
	return context.Canceled
}

func TestPoolNonblockingAndMaxBlocking(t *testing.T) {
	p, err := New(Options{Size: 1, Nonblocking: true, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	blocker := make(chan struct{})
	started := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-blocker
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit(nonblocking saturated) error = %v, want ErrPoolOverload", err)
	}
	if err := p.RunGuarded(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Run(nonblocking saturated) error = %v, want ErrPoolOverload", err)
	}
	close(blocker)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}

	// MaxBlockingTasks limits waiters.
	p2, err := New(Options{Size: 1, MaxBlockingTasks: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p2.ReleaseTimeoutContext(context.Background(), time.Second) }()
	blocker2 := make(chan struct{})
	started2 := make(chan struct{})
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-blocker2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	waitDone := make(chan error, 1)
	go func() { waitDone <- p2.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, p2, time.Second, "Waiting", func() bool { return p2.Waiting() == 1 })
	if p2.Waiting() != 1 {
		t.Fatalf("Waiting() = %d, want 1", p2.Waiting())
	}
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit(max blocking exceeded) error = %v, want ErrPoolOverload", err)
	}
	close(blocker2)
	if err := <-waitDone; err != nil {
		t.Fatalf("waiting Submit() error = %v", err)
	}
}

func TestPoolCanceledWaitingAndCanceledTask(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.ReleaseTimeoutContext(context.Background(), time.Second) }()
	blocker := make(chan struct{})
	started := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-blocker
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	// Saturated acquire sees ctx.Err after SubmitContext pre-check.
	custom := &flakyCtx{Context: context.Background()}
	if err := p.SubmitGuarded(custom, func(context.Context) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext(saturated canceled) error = %v, want context.Canceled", err)
	}

	// Waiting Submit returns ctx error when canceled.
	ctx, cancel := context.WithCancel(context.Background())
	waitDone := make(chan error, 1)
	go func() { waitDone <- p.SubmitGuarded(ctx, func(context.Context) {}) }()
	waitState(t, p, time.Second, "Waiting", func() bool { return p.Waiting() == 1 })
	cancel()
	if err := <-waitDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext(wait cancel) error = %v, want context.Canceled", err)
	}
	// Waiting Submit wakes and runs when slot is freed.
	woken := make(chan struct{}, 1)
	wakeDone := make(chan error, 1)
	go func() {
		wakeDone <- p.SubmitGuarded(context.Background(), func(context.Context) { woken <- struct{}{} })
	}()
	waitState(t, p, time.Second, "Waiting", func() bool { return p.Waiting() == 1 })
	close(blocker)
	select {
	case <-woken:
	case <-time.After(time.Second):
		t.Fatal("woken submitter did not run")
	}
	if err := <-wakeDone; err != nil {
		t.Fatalf("woken Submit() error = %v", err)
	}

	// Run task sees canceled ctx before executing.
	customRun := &flakyCtx{Context: context.Background()}
	var ran atomic.Bool
	if err := p.RunGuarded(customRun, func(context.Context) error {
		ran.Store(true)
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(canceled before task) error = %v, want context.Canceled", err)
	}
	if ran.Load() {
		t.Fatal("task ran with canceled context")
	}

	// Submit error after admission releases the slot.
	var failSubmit atomic.Bool
	failSubmit.Store(true)
	failDeps := defaultPoolDeps()
	failDeps.submit = func(_ *ants.Pool, task func()) error {
		if failSubmit.Load() {
			return errors.New("submit failed")
		}
		task()
		return nil
	}
	pErr, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, failDeps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pErr.ReleaseTimeoutContext(context.Background(), time.Second) }()
	if err := pErr.SubmitGuarded(context.Background(), func(context.Context) {}); err == nil {
		t.Fatal("Submit(submit error) error = nil")
	}
	failSubmit.Store(false)
	if err := pErr.RunGuarded(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Run(after released slot) error = %v", err)
	}
}
