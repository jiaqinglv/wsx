package callbackcontrol

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type blockingErrContext struct {
	done      chan struct{}
	errGate   chan struct{}
	errCalled chan struct{}
	once      sync.Once
}

func (c *blockingErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *blockingErrContext) Done() <-chan struct{}       { return c.done }
func (c *blockingErrContext) Value(any) any               { return nil }
func (c *blockingErrContext) Err() error {
	select {
	case <-c.done:
		c.once.Do(func() { close(c.errCalled) })
		<-c.errGate
		return context.Canceled
	default:
		return nil
	}
}

func TestControllerCompletionWinsAgainstTimeoutOrCancelRace(t *testing.T) {
	c, _ := New(1)
	ctx := &blockingErrContext{
		done:      make(chan struct{}),
		errGate:   make(chan struct{}),
		errCalled: make(chan struct{}),
	}
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Do(ctx, time.Second, func() {
			close(started)
			<-release
		})
	}()
	<-started
	close(ctx.done)
	<-ctx.errCalled

	// 回调在取消判定期间完成，完成状态必须先于放弃结算生效。
	close(release)
	waitFor(t, "callback completion released slot", func() bool {
		return c.Stats().Active == 0
	})
	close(ctx.errGate)
	if err := recvErr(t, done); err != nil {
		t.Fatalf("Do = %v", err)
	}
	st := c.Stats()
	if st.Acquired != 1 || st.Timeouts != 0 || st.Residual != 0 || st.Active != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestControllerAdmissionTimeoutRejectsWithoutResidual(t *testing.T) {
	c, _ := New(1)
	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- c.Do(context.Background(), 0, func() {
			close(started)
			<-release
		})
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	ran := false
	err := c.Do(ctx, 0, func() { ran = true })
	if !errors.Is(err, context.DeadlineExceeded) || ran {
		t.Fatalf("admission timeout Do = %v ran=%v", err, ran)
	}
	st := c.Stats()
	if st.Rejected != 1 || st.Acquired != 1 || st.Timeouts != 0 || st.Residual != 0 || st.Active != 1 {
		t.Fatalf("stats during admission timeout = %+v", st)
	}

	close(release)
	if err := recvErr(t, firstDone); err != nil {
		t.Fatalf("first Do = %v", err)
	}
	if st := c.Stats(); st.Active != 0 || st.Acquired != 1 || st.Rejected != 1 {
		t.Fatalf("final stats = %+v", st)
	}
}
