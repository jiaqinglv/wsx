package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

type cancelAfterFirstCheck struct {
	context.Context
	calls atomic.Int32
}

func (c *cancelAfterFirstCheck) Err() error {
	if c.calls.Add(1) <= 1 {
		return nil
	}
	return context.Canceled
}

func TestPoolSubmitContextSkipsCanceled(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	custom := &cancelAfterFirstCheck{Context: context.Background()}
	called := atomic.Bool{}
	if err := p.SubmitGuarded(custom, func(context.Context) { called.Store(true) }); err != nil {
		t.Fatalf("SubmitContext() error = %v", err)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
	if called.Load() {
		t.Fatal("task ran with canceled context")
	}
}

func TestPoolNewError(t *testing.T) {
	deps := defaultPoolDeps()
	deps.newAnts = func(int, ...ants.Option) (*ants.Pool, error) { return nil, errors.New("pool failed") }
	if _, err := newWithDeps(Options{}, deps); err == nil {
		t.Fatal("New(pool error) error = nil")
	}
}
