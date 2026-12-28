package stopnotify

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type testCtx struct {
	deadline time.Time
	hasDL    bool
	done     <-chan struct{}
	err      error
}

func (c testCtx) Deadline() (time.Time, bool) { return c.deadline, c.hasDL }
func (c testCtx) Done() <-chan struct{}       { return c.done }
func (c testCtx) Err() error                  { return c.err }
func (c testCtx) Value(any) any               { return nil }

type doneHookContext struct {
	base    context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *doneHookContext) Deadline() (time.Time, bool) { return c.base.Deadline() }
func (c *doneHookContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.base.Done()
}
func (c *doneHookContext) Err() error      { return c.base.Err() }
func (c *doneHookContext) Value(k any) any { return c.base.Value(k) }

func TestNormalize(t *testing.T) {
	got := Normalize("", 0, 0, 0, 0)
	if got.Mode != "sync" || got.Workers != 4 || got.QueueSize != 1024 || got.ErrorQueueSize != 256 || got.Timeout != 5*time.Second {
		t.Fatalf("defaults mismatch: %+v", got)
	}
	if got := Normalize("async", 3, 20, 10, 7); got.Mode != "async" || got.Workers != 3 || got.QueueSize != 20 || got.ErrorQueueSize != 10 || got.Timeout != 7*time.Second {
		t.Fatalf("async mismatch: %+v", got)
	}
	if got := Normalize("weird", 100, 1<<30, 1<<30, 1000); got.Mode != "sync" || got.Workers != MaxWorkers ||
		got.QueueSize != MaxQueueSize || got.ErrorQueueSize != MaxErrorQueueSize || got.Timeout != time.Duration(MaxTimeoutSeconds)*time.Second {
		t.Fatalf("clamp mismatch: %+v", got)
	}
}

func TestWaitForSlot(t *testing.T) {
	if err := WaitForSlot(make(chan struct{}), nil, time.Now().Add(-time.Second)); !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("expired no ctx err=%v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := WaitForSlot(make(chan struct{}), canceled, time.Now().Add(-time.Second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired canceled err=%v", err)
	}
	wake := make(chan struct{})
	entered := make(chan struct{})
	ctx := &doneHookContext{base: context.Background(), entered: entered}
	go func() {
		<-entered
		close(wake)
	}()
	if err := WaitForSlot(wake, ctx, time.Now().Add(time.Second)); err != nil {
		t.Fatalf("wake err=%v", err)
	}
	if err := WaitForSlot(make(chan struct{}), canceled, time.Time{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx no deadline err=%v", err)
	}
	if err := WaitForSlot(make(chan struct{}), nil, time.Now().Add(5*time.Millisecond)); !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("timer nil ctx err=%v", err)
	}
	if err := WaitForSlot(make(chan struct{}), context.Background(), time.Now().Add(5*time.Millisecond)); !errors.Is(err, ErrSlotWaitTimeout) {
		t.Fatalf("timer background ctx err=%v", err)
	}
	custom := testCtx{deadline: time.Now().Add(-time.Second), hasDL: true, done: make(chan struct{}), err: context.Canceled}
	if err := WaitForSlot(make(chan struct{}), custom, time.Now().Add(10*time.Millisecond)); !errors.Is(err, context.Canceled) {
		t.Fatalf("timer expired ctx err=%v", err)
	}
}

func TestJoinPending(t *testing.T) {
	pending := errors.New("pending")
	if err := JoinPending(pending); !errors.Is(err, pending) {
		t.Fatalf("pending only err=%v", err)
	}
	if err := JoinPending(pending, pending); !errors.Is(err, pending) || errors.Is(err, context.Canceled) {
		t.Fatalf("duplicate err=%v", err)
	}
	if err := JoinPending(pending, context.Canceled); !errors.Is(err, pending) || !errors.Is(err, context.Canceled) {
		t.Fatalf("joined err=%v", err)
	}
}
