package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func TestPoolTuneValidation(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())

	p.TuneContext(context.Background(), 0)
	if p.Cap() != 2 {
		t.Fatalf("Tune(0) Cap() = %d, want 2", p.Cap())
	}
	p.TuneContext(context.Background(), -1)
	if p.Cap() != 2 {
		t.Fatalf("Tune(-1) Cap() = %d, want 2", p.Cap())
	}
	p.TuneContext(context.Background(), 2)
	if p.Cap() != 2 {
		t.Fatalf("Tune(same) Cap() = %d, want 2", p.Cap())
	}
	p.TuneContext(context.Background(), 5)
	if p.Cap() != 5 {
		t.Fatalf("Tune(5) Cap() = %d, want 5", p.Cap())
	}

	pre, err := New(Options{Size: 2, PreAlloc: true, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer pre.ReleaseContext(context.Background())
	pre.TuneContext(context.Background(), 4)
	if pre.Cap() != 2 {
		t.Fatalf("Tune on PreAlloc Cap() = %d, want 2", pre.Cap())
	}

	unlimited, err := New(Options{Size: -1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer unlimited.ReleaseContext(context.Background())
	unlimited.TuneContext(context.Background(), 4)
	if unlimited.Cap() != -1 {
		t.Fatalf("Tune on unlimited Cap() = %d, want -1", unlimited.Cap())
	}
}

func TestPoolReleaseTimeoutNonPositive(t *testing.T) {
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

	for _, timeout := range []time.Duration{0, -time.Second} {
		if err := p.ReleaseTimeoutContext(context.Background(), timeout); !errors.Is(err, ants.ErrTimeout) {
			t.Fatalf("ReleaseTimeout(%v) error = %v, want ErrTimeout", timeout, err)
		}
		if !p.IsClosed() {
			t.Fatalf("IsClosed() = false after ReleaseTimeout(%v)", timeout)
		}
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolClosed) {
			t.Fatalf("Submit() after ReleaseTimeout(%v) error = %v, want ErrPoolClosed", timeout, err)
		}
	}

	close(unblock)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() after task finish error = %v", err)
	}
}

func TestPoolWaitActiveCanceled(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())

	p.mu.Lock()
	p.active = 1
	p.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.waitActive(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitActive(canceled) error = %v, want context.Canceled", err)
	}

	p.mu.Lock()
	p.active = 0
	p.mu.Unlock()
	if err := p.waitActive(ctx); err != nil {
		t.Fatalf("waitActive(active=0) error = %v, want nil", err)
	}
}

func TestPoolRetryWindowDefaultWaitsPastLegacyWindow(t *testing.T) {
	start := time.Now()
	ran := make(chan struct{})
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if time.Since(start) < 150*time.Millisecond {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	if err := p.SubmitGuarded(context.Background(), func(context.Context) { close(ran) }); err != nil {
		t.Fatalf("Submit() error = %v, want nil after transient overload", err)
	}
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("task did not run")
	}
}

func TestPoolRetryWindowConfigurableSuccess(t *testing.T) {
	start := time.Now()
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if time.Since(start) < 20*time.Millisecond {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 1, OverloadRetryWindow: time.Second, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
}
