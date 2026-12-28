package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func TestPoolReleaseWaitsForRunningTask(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finished := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
		close(finished)
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	released := make(chan struct{})
	go func() {
		p.ReleaseContext(context.Background())
		close(released)
	}()

	waitState(t, p, time.Second, "Release closing", func() bool { return p.IsClosed() })
	select {
	case <-released:
		t.Fatal("Release returned before running task finished")
	default:
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("Submit() during Release error = %v, want ErrPoolClosed", err)
	}

	close(unblock)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Release did not return after running task finished")
	}
	select {
	case <-finished:
	default:
		t.Fatal("task did not finish before Release returned")
	}
}

func TestPoolReleaseTimeoutWaitsForRunningTask(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finished := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
		close(finished)
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	timedOut := make(chan error, 1)
	go func() {
		timedOut <- p.ReleaseTimeoutContext(context.Background(), 30*time.Millisecond)
	}()
	select {
	case err := <-timedOut:
		if !errors.Is(err, ants.ErrTimeout) {
			t.Fatalf("ReleaseTimeout() error = %v, want ErrTimeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReleaseTimeout did not time out")
	}
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after ReleaseTimeout")
	}

	close(unblock)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("task did not finish")
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("second ReleaseTimeout() error = %v, want nil after task finished", err)
	}
}

func TestPoolReleaseTimeoutCompletesAfterTaskFinishes(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	result := make(chan error, 1)
	go func() {
		result <- p.ReleaseTimeoutContext(context.Background(), time.Second)
	}()
	waitState(t, p, time.Second, "ReleaseTimeout closing", func() bool { return p.IsClosed() })
	select {
	case err := <-result:
		t.Fatalf("ReleaseTimeout returned early with %v", err)
	default:
	}
	close(unblock)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("ReleaseTimeout() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReleaseTimeout did not return after task finished")
	}
}

func TestPoolReleaseWakesBlockedSubmit(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	waitResult := make(chan error, 1)
	go func() {
		waitResult <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("blocked task should not run") })
	}()
	waitState(t, p, time.Second, "Waiting", func() bool { return p.Waiting() == 1 })
	if p.Waiting() != 1 {
		t.Fatalf("Waiting() = %d, want 1", p.Waiting())
	}

	released := make(chan struct{})
	go func() {
		p.ReleaseContext(context.Background())
		close(released)
	}()

	select {
	case err := <-waitResult:
		if !errors.Is(err, ants.ErrPoolClosed) {
			t.Fatalf("blocked Submit() error = %v, want ErrPoolClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Submit did not wake on Release")
	}
	if p.Waiting() != 0 {
		t.Fatalf("Waiting() = %d after wake, want 0", p.Waiting())
	}

	close(unblock)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Release did not return")
	}
}

func TestPoolReleaseAbortsRetry(t *testing.T) {
	entered := make(chan struct{}, 1)
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		return ants.ErrPoolOverload
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryWindow = 10 * time.Second
	p.retryBackoff = 5 * time.Second

	submitResult := make(chan error, 1)
	go func() {
		submitResult <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("submit seam not called")
	}

	released := make(chan struct{})
	go func() {
		p.ReleaseContext(context.Background())
		close(released)
	}()
	select {
	case err := <-submitResult:
		if !errors.Is(err, ants.ErrPoolClosed) {
			t.Fatalf("Submit() error = %v, want ErrPoolClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("retrying Submit did not abort on Release")
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Release did not return after aborting retry")
	}
}

func TestPoolReleaseIdempotent(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
	p.ReleaseContext(context.Background())
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("repeated ReleaseTimeout() error = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after repeated Release")
	}
	if err := p.RunGuarded(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("Run() on released pool error = %v, want ErrPoolClosed", err)
	}
}
