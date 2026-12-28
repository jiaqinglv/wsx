package callbackcontrol

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-timer.C:
			if cond() {
				return
			}
			t.Fatalf("timeout waiting for %s", what)
		default:
			runtime.Gosched()
		}
	}
}

func TestNewControllerValidation(t *testing.T) {
	for _, cap := range []int{-1, 0} {
		c, err := New(cap)
		if !errors.Is(err, ErrInvalidCapacity) || c != nil {
			t.Fatalf("New(%d) = %v,%v", cap, c, err)
		}
	}
	c, err := New(2)
	if err != nil || c.Capacity() != 2 || c.Stats() != (Stats{}) {
		t.Fatalf("New(2) = cap %d stats %+v err %v", c.Capacity(), c.Stats(), err)
	}
}

func TestControllerNilAndZeroValueSafety(t *testing.T) {
	var nilC *Controller
	if nilC.Capacity() != 0 || nilC.Stats() != (Stats{}) {
		t.Fatal("nil Controller accessors")
	}
	if err := nilC.Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Do = %v", err)
	}
	nilC.Close()
	nilC.ResetStats()

	var zero Controller
	if zero.Capacity() != 0 || zero.Stats() != (Stats{}) {
		t.Fatal("zero Controller accessors")
	}
	if err := zero.Do(context.Background(), time.Second, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero Do = %v", err)
	}
	zero.Close()
	zero.ResetStats()
}

func TestControllerDoSynchronousSuccessAndPanic(t *testing.T) {
	c, _ := New(1)
	ran := false
	if err := c.Do(nil, 0, func() { ran = true }); err != nil {
		t.Fatalf("sync Do: %v", err)
	}
	if !ran {
		t.Fatal("callback not invoked")
	}
	if st := c.Stats(); st.Acquired != 1 || st.Active != 0 || st.Rejected != 0 || st.Residual != 0 {
		t.Fatalf("stats after sync success = %+v", st)
	}

	err := c.Do(context.Background(), -time.Second, func() { panic("boom") })
	var pe *PanicError
	if !errors.As(err, &pe) || pe.Value != "boom" || !strings.Contains(pe.Error(), "boom") {
		t.Fatalf("panic err = %v", err)
	}
	if st := c.Stats(); st.Acquired != 2 || st.Active != 0 {
		t.Fatalf("stats after panic = %+v", st)
	}
}

func TestControllerDoValidationAndRejection(t *testing.T) {
	c, _ := New(1)
	if err := c.Do(context.Background(), 0, nil); !errors.Is(err, ErrNilFunc) {
		t.Fatalf("nil fn = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Do(canceled, 0, func() {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx = %v", err)
	}
	if st := c.Stats(); st.Rejected != 2 || st.Acquired != 0 {
		t.Fatalf("stats rejected = %+v", st)
	}

	// 占满容量，第二个调用在等待槽位时上下文超时被拒绝。
	hold := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Do(context.Background(), 0, func() { <-hold })
	}()
	waitFor(t, "first callback active", func() bool { return c.Stats().Active == 1 })
	tctx, tcancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer tcancel()
	if err := c.Do(tctx, 0, func() {}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full controller Do = %v", err)
	}
	close(hold)
	if err := <-done; err != nil {
		t.Fatalf("first Do = %v", err)
	}
	if st := c.Stats(); st.Rejected != 3 || st.Acquired != 1 || st.Active != 0 {
		t.Fatalf("stats after rejection = %+v", st)
	}
}

func TestControllerCloseRejectsFutureDo(t *testing.T) {
	c, _ := New(1)
	hold := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Do(context.Background(), 0, func() { <-hold })
	}()
	waitFor(t, "callback active", func() bool { return c.Stats().Active == 1 })
	c.Close()
	c.Close()
	if err := c.Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Do after close = %v", err)
	}
	close(hold)
	if err := <-done; err != nil {
		t.Fatalf("in-flight Do = %v", err)
	}
	st := c.Stats()
	if st.Rejected != 1 || st.Acquired != 1 || st.Active != 0 {
		t.Fatalf("stats after close = %+v", st)
	}
}

func TestControllerDoAsyncSuccessAndPanic(t *testing.T) {
	c, _ := New(1)
	if err := c.Do(context.Background(), time.Second, func() {}); err != nil {
		t.Fatalf("async success = %v", err)
	}
	st := c.Stats()
	if st.Acquired != 1 || st.Timeouts != 0 || st.Residual != 0 || st.Active != 0 {
		t.Fatalf("stats async success = %+v", st)
	}

	err := c.Do(context.Background(), time.Second, func() { panic(42) })
	var pe *PanicError
	if !errors.As(err, &pe) || pe.Value != 42 {
		t.Fatalf("async panic = %v", err)
	}
	if st := c.Stats(); st.Acquired != 2 || st.Active != 0 || st.Residual != 0 {
		t.Fatalf("stats async panic = %+v", st)
	}
}

func TestControllerDoTimeoutResidual(t *testing.T) {
	c, _ := New(1)
	release := make(chan struct{})
	err := c.Do(context.Background(), 15*time.Millisecond, func() { <-release })
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("timeout Do = %v", err)
	}
	st := c.Stats()
	if st.Timeouts != 1 || st.Residual != 1 || st.Active != 1 || st.Acquired != 1 {
		t.Fatalf("stats during residual = %+v", st)
	}
	close(release)
	waitFor(t, "residual drain", func() bool {
		s := c.Stats()
		return s.Residual == 0 && s.Active == 0
	})
	// 槽位已回收，可继续执行。
	if err := c.Do(context.Background(), time.Second, func() {}); err != nil {
		t.Fatalf("Do after residual = %v", err)
	}
	if st := c.Stats(); st.Acquired != 2 || st.Timeouts != 1 {
		t.Fatalf("stats after reuse = %+v", st)
	}
}

func TestControllerDoContextCancelDuringExecution(t *testing.T) {
	c, _ := New(1)
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Do(ctx, time.Second, func() { <-release })
	}()
	waitFor(t, "callback active", func() bool { return c.Stats().Active == 1 })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx cancel Do = %v", err)
	}
	st := c.Stats()
	if st.Residual != 1 || st.Timeouts != 0 || st.Active != 1 {
		t.Fatalf("stats after cancel = %+v", st)
	}
	close(release)
	waitFor(t, "residual after cancel", func() bool {
		s := c.Stats()
		return s.Residual == 0 && s.Active == 0
	})
}

func TestControllerStatsResetAndMonotonic(t *testing.T) {
	c, _ := New(2)
	if err := c.Do(context.Background(), 0, nil); !errors.Is(err, ErrNilFunc) {
		t.Fatal(err)
	}
	if err := c.Do(context.Background(), 0, func() {}); err != nil {
		t.Fatal(err)
	}
	block := make(chan struct{})
	if err := c.Do(context.Background(), 10*time.Millisecond, func() { <-block }); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	first := c.Stats()
	if first.Acquired != 2 || first.Rejected != 1 || first.Timeouts != 1 || first.Residual != 1 {
		t.Fatalf("stats first = %+v", first)
	}
	c.ResetStats()
	reset := c.Stats()
	if reset.Acquired != 0 || reset.Rejected != 0 || reset.Timeouts != 0 {
		t.Fatalf("stats after reset = %+v", reset)
	}
	if reset.Residual != 1 || reset.Active != 1 {
		t.Fatalf("reset should preserve live gauges: %+v", reset)
	}
	// 重置后计数重新单调增长。
	if err := c.Do(context.Background(), 0, func() {}); err != nil {
		t.Fatal(err)
	}
	after := c.Stats()
	if after.Acquired != 1 || after.Acquired < reset.Acquired {
		t.Fatalf("stats after reset+do = %+v", after)
	}
	close(block)
	waitFor(t, "residual drain", func() bool {
		s := c.Stats()
		return s.Residual == 0 && s.Active == 0
	})
}

func TestControllerConcurrentDo(t *testing.T) {
	c, _ := New(3)
	const workers = 48
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- c.Do(context.Background(), time.Second, func() { runtime.Gosched() })
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Do = %v", err)
		}
	}
	st := c.Stats()
	if st.Acquired != workers || st.Active != 0 || st.Residual != 0 || st.Timeouts != 0 {
		t.Fatalf("stats concurrent = %+v", st)
	}
}
