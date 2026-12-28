package callbackcontrol

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestControllerDoWithGIDReusesWorkerAndPassesStableGID(t *testing.T) {
	c, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	seen := make(map[uint64]struct{})
	for i := 0; i < 200; i++ {
		var got uint64
		if err := c.DoWithGID(context.Background(), time.Second, func(gid uint64) {
			got = gid
		}); err != nil {
			t.Fatalf("DoWithGID iteration %d: %v", i, err)
		}
		if got == 0 {
			t.Fatalf("iteration %d got zero gid", i)
		}
		seen[got] = struct{}{}
	}
	if len(seen) == 0 || len(seen) > c.Capacity() {
		t.Fatalf("unique callback goroutines = %d, want in [1, capacity %d] (per-task goroutine?)", len(seen), c.Capacity())
	}
}

func TestSequencerDoWithGIDOrderResidualAndPanic(t *testing.T) {
	ctrl, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()
	seq := NewSequencer(ctrl)

	var gid uint64
	err = seq.DoWithGID(context.Background(), time.Second, func(got uint64) {
		gid = got
		panic("gid panic")
	})
	var pe *PanicError
	if !errors.As(err, &pe) || pe.Value != "gid panic" {
		t.Fatalf("panic = %v", err)
	}
	if gid == 0 {
		t.Fatal("DoWithGID did not provide worker gid")
	}

	started := make(chan struct{})
	release := make(chan struct{})
	err = seq.DoWithGID(context.Background(), 15*time.Millisecond, func(uint64) {
		close(started)
		<-release
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("timeout = %v", err)
	}
	<-started
	var secondRan atomic.Bool
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- seq.DoWithGID(context.Background(), time.Second, func(got uint64) {
			if got == 0 {
				t.Error("second got zero gid")
			}
			secondRan.Store(true)
		})
	}()
	select {
	case err := <-secondDone:
		t.Fatalf("second ran before residual finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := recvErr(t, secondDone); err != nil {
		t.Fatalf("second = %v", err)
	}
	if !secondRan.Load() {
		t.Fatal("second did not run")
	}
	waitFor(t, "residual drain", func() bool {
		st := ctrl.Stats()
		return st.Residual == 0 && st.Active == 0
	})
	st := ctrl.Stats()
	if st.Acquired != 3 || st.Timeouts != 1 || st.Rejected != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestControllerAbandonedTaskRecycleAlternatesWithNormal(t *testing.T) {
	c, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 0; i < 5; i++ {
		release := make(chan struct{})
		if err := c.Do(context.Background(), 5*time.Millisecond, func() { <-release }); !errors.Is(err, ErrTimeout) {
			t.Fatalf("iteration %d timeout = %v", i, err)
		}
		close(release)
		waitFor(t, "residual drain", func() bool {
			st := c.Stats()
			return st.Residual == 0 && st.Active == 0
		})
		if err := c.Do(context.Background(), time.Second, func() { panic("normal") }); err == nil {
			t.Fatalf("iteration %d expected panic error", i)
		}
	}
	st := c.Stats()
	if st.Timeouts != 5 || st.Acquired != 10 || st.Residual != 0 || st.Active != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestControllerCloseConvergesIdleAndActiveWorkers(t *testing.T) {
	c, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := c.Do(context.Background(), time.Second, func() {}); err != nil {
			t.Fatal(err)
		}
	}
	started := make(chan struct{})
	release := make(chan struct{})
	activeDone := make(chan error, 1)
	go func() {
		activeDone <- c.Do(context.Background(), time.Second, func() {
			close(started)
			<-release
		})
	}()
	<-started
	c.Close()
	c.Close()
	if err := c.Do(context.Background(), time.Second, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Do after close = %v", err)
	}
	close(release)
	if err := recvErr(t, activeDone); err != nil {
		t.Fatalf("active Do = %v", err)
	}
	waitFor(t, "workers exit after close", func() bool {
		c.poolMu.Lock()
		workers := c.workers
		idle := len(c.idle)
		c.poolMu.Unlock()
		st := c.Stats()
		return workers == 0 && idle == 0 && st.Active == 0 && st.Residual == 0
	})
}
