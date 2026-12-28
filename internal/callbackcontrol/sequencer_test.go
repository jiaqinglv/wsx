package callbackcontrol

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type scriptedContext struct {
	done   <-chan struct{}
	errs   []error
	calls  int
	onCall func(call int)
}

func (c *scriptedContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *scriptedContext) Done() <-chan struct{}       { return c.done }
func (c *scriptedContext) Value(any) any               { return nil }
func (c *scriptedContext) Err() error {
	c.calls++
	if c.onCall != nil {
		c.onCall(c.calls)
	}
	if c.calls <= len(c.errs) {
		return c.errs[c.calls-1]
	}
	return nil
}

func sequencerNodes(s *Sequencer) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for p := s.head; p != nil; p = p.next {
		n++
	}
	return n
}

func recvErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for Do result")
		return nil
	}
}

func TestSequencerNilZeroAndValidation(t *testing.T) {
	var nilSeq *Sequencer
	nilSeq.Close()
	if err := nilSeq.Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Sequencer Do = %v", err)
	}

	var zero Sequencer
	zero.Close()
	zero.Close()
	if err := zero.Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero Sequencer Do = %v", err)
	}

	if err := NewSequencer(nil).Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Controller Sequencer Do = %v", err)
	}
	if err := NewSequencer(&Controller{}).Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero Controller Sequencer Do = %v", err)
	}

	ctrl, _ := New(1)
	seq := NewSequencer(ctrl)
	seq.Close()
	seq.Close()
	if err := seq.Do(context.Background(), 0, func() {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed Sequencer Do = %v", err)
	}
	if st := ctrl.Stats(); st.Rejected != 1 {
		t.Fatalf("closed Sequencer stats = %+v", st)
	}

	ctrl2, _ := New(1)
	seq2 := NewSequencer(ctrl2)
	if err := seq2.Do(context.Background(), 0, nil); !errors.Is(err, ErrNilFunc) {
		t.Fatalf("nil fn = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := seq2.Do(canceled, 0, func() {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx = %v", err)
	}
	if st := ctrl2.Stats(); st.Rejected != 2 || st.Acquired != 0 {
		t.Fatalf("validation stats = %+v", st)
	}
}

func TestSequencerReadyAdmissionChecks(t *testing.T) {
	t.Run("ctx canceled after ready", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		ctx := &scriptedContext{errs: []error{nil, context.Canceled}}
		ran := false
		err := seq.Do(ctx, 0, func() { ran = true })
		if !errors.Is(err, context.Canceled) || ran {
			t.Fatalf("Do = %v ran=%v", err, ran)
		}
		if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("stopped after ready", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		ctx := &scriptedContext{errs: []error{nil, nil}}
		ctx.onCall = func(call int) {
			if call == 2 {
				seq.Close()
			}
		}
		ran := false
		err := seq.Do(ctx, 0, func() { ran = true })
		if !errors.Is(err, ErrClosed) || ran {
			t.Fatalf("Do = %v ran=%v", err, ran)
		}
		if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("enqueue after close", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		ctx := &scriptedContext{errs: []error{nil}}
		ctx.onCall = func(call int) {
			if call == 1 {
				seq.Close()
			}
		}
		ran := false
		err := seq.Do(ctx, 0, func() { ran = true })
		if !errors.Is(err, ErrClosed) || ran {
			t.Fatalf("Do = %v ran=%v", err, ran)
		}
		if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("enqueue after controller close", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		ctx := &scriptedContext{errs: []error{nil}}
		ctx.onCall = func(call int) {
			if call == 1 {
				ctrl.Close()
			}
		}
		err := seq.Do(ctx, 0, func() {})
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Do = %v", err)
		}
		if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})
}

func TestSequencerQueueCloseAndContextCancel(t *testing.T) {
	t.Run("sequencer close rejects queued", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		started := make(chan struct{})
		release := make(chan struct{})
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- seq.Do(context.Background(), 0, func() {
				close(started)
				<-release
			})
		}()
		<-started

		var secondRan atomic.Bool
		secondDone := make(chan error, 1)
		go func() {
			secondDone <- seq.Do(context.Background(), 0, func() { secondRan.Store(true) })
		}()
		waitFor(t, "second queued", func() bool { return sequencerNodes(seq) == 2 })
		seq.Close()
		if err := recvErr(t, secondDone); !errors.Is(err, ErrClosed) {
			t.Fatalf("queued Do = %v", err)
		}
		if secondRan.Load() {
			t.Fatal("queued callback ran after close")
		}
		close(release)
		if err := recvErr(t, firstDone); err != nil {
			t.Fatalf("running Do = %v", err)
		}
		st := ctrl.Stats()
		if st.Acquired != 1 || st.Rejected != 1 || st.Active != 0 || st.Residual != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("controller close rejects queued", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		started := make(chan struct{})
		release := make(chan struct{})
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- seq.Do(context.Background(), 0, func() {
				close(started)
				<-release
			})
		}()
		<-started
		secondDone := make(chan error, 1)
		go func() {
			secondDone <- seq.Do(context.Background(), 0, func() {})
		}()
		waitFor(t, "second queued", func() bool { return sequencerNodes(seq) == 2 })
		ctrl.Close()
		if err := recvErr(t, secondDone); !errors.Is(err, ErrClosed) {
			t.Fatalf("queued Do = %v", err)
		}
		close(release)
		if err := recvErr(t, firstDone); err != nil {
			t.Fatalf("running Do = %v", err)
		}
		st := ctrl.Stats()
		if st.Acquired != 1 || st.Rejected != 1 || st.Active != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("cancel middle preserves order", func(t *testing.T) {
		ctrl, _ := New(1)
		seq := NewSequencer(ctrl)
		started := make(chan struct{})
		release := make(chan struct{})
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- seq.Do(context.Background(), 0, func() {
				close(started)
				<-release
			})
		}()
		<-started

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		secondDone := make(chan error, 1)
		go func() {
			secondDone <- seq.Do(ctx, 0, func() {})
		}()
		waitFor(t, "second queued", func() bool { return sequencerNodes(seq) == 2 })

		var thirdRan atomic.Bool
		thirdDone := make(chan error, 1)
		go func() {
			thirdDone <- seq.Do(context.Background(), 0, func() { thirdRan.Store(true) })
		}()
		waitFor(t, "third queued", func() bool { return sequencerNodes(seq) == 3 })

		cancel()
		if err := recvErr(t, secondDone); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled queued Do = %v", err)
		}
		select {
		case err := <-thirdDone:
			t.Fatalf("third finished before first released: %v", err)
		default:
		}
		close(release)
		if err := recvErr(t, firstDone); err != nil {
			t.Fatalf("first Do = %v", err)
		}
		if err := recvErr(t, thirdDone); err != nil {
			t.Fatalf("third Do = %v", err)
		}
		if !thirdRan.Load() {
			t.Fatal("third callback did not run")
		}
		st := ctrl.Stats()
		if st.Acquired != 2 || st.Rejected != 1 || st.Active != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})
}

func TestSequencerOrderTimeoutResidualBlocksNext(t *testing.T) {
	ctrl, _ := New(1)
	seq := NewSequencer(ctrl)
	started := make(chan struct{})
	release := make(chan struct{})
	err := seq.Do(context.Background(), 15*time.Millisecond, func() {
		close(started)
		<-release
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("timeout Do = %v", err)
	}
	<-started
	st := ctrl.Stats()
	if st.Timeouts != 1 || st.Residual != 1 || st.Active != 1 || st.Acquired != 1 {
		t.Fatalf("stats during residual = %+v", st)
	}

	var events []string
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- seq.Do(nil, 0, func() {
			events = append(events, "second")
		})
	}()
	waitFor(t, "second queued", func() bool { return sequencerNodes(seq) == 2 })
	select {
	case err := <-secondDone:
		t.Fatalf("second completed while residual still blocked: %v", err)
	default:
	}

	events = append(events, "release")
	close(release)
	if err := recvErr(t, secondDone); err != nil {
		t.Fatalf("second Do = %v", err)
	}
	if len(events) != 2 || events[0] != "release" || events[1] != "second" {
		t.Fatalf("events = %v", events)
	}
	waitFor(t, "residual drain", func() bool {
		s := ctrl.Stats()
		return s.Residual == 0 && s.Active == 0
	})
	st = ctrl.Stats()
	if st.Acquired != 2 || st.Timeouts != 1 || st.Rejected != 0 {
		t.Fatalf("stats after second = %+v", st)
	}
}

func TestSequencerPanicAndAsyncCompletion(t *testing.T) {
	ctrl, _ := New(1)
	seq := NewSequencer(ctrl)

	err := seq.Do(context.Background(), 0, func() { panic("sync boom") })
	var pe *PanicError
	if !errors.As(err, &pe) || pe.Value != "sync boom" || !strings.Contains(pe.Error(), "boom") {
		t.Fatalf("sync panic = %v", err)
	}

	err = seq.Do(context.Background(), time.Second, func() { panic("async boom") })
	pe = nil
	if !errors.As(err, &pe) || pe.Value != "async boom" {
		t.Fatalf("async panic = %v", err)
	}

	if err := seq.Do(context.Background(), time.Second, func() {}); err != nil {
		t.Fatalf("async success = %v", err)
	}
	st := ctrl.Stats()
	if st.Acquired != 3 || st.Active != 0 || st.Residual != 0 || st.Timeouts != 0 || st.Rejected != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestSequencerCloseInterruptsControllerAdmissionWait(t *testing.T) {
	ctrl, _ := New(1)
	blocker := NewSequencer(ctrl)
	seq := NewSequencer(ctrl)

	started := make(chan struct{})
	release := make(chan struct{})
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- blocker.Do(context.Background(), 0, func() {
			close(started)
			<-release
		})
	}()
	<-started

	entered := make(chan struct{})
	var enteredOnce sync.Once
	ctx := &scriptedContext{done: make(chan struct{}), errs: []error{nil, nil, nil}}
	ctx.onCall = func(call int) {
		if call == 3 {
			enteredOnce.Do(func() { close(entered) })
		}
	}
	result := make(chan error, 1)
	go func() {
		result <- seq.Do(ctx, 0, func() { t.Error("canceled sequencer task must not run") })
	}()
	<-entered
	seq.Close()
	if err := recvErr(t, result); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sequencer Do after Close = %v, want ErrClosed", err)
	}
	if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 1 {
		t.Fatalf("stats = %+v", st)
	}
	close(release)
	if err := recvErr(t, blockerDone); err != nil {
		t.Fatalf("blocker Do = %v", err)
	}
}

func TestSequencerDoWithStopPrecheck(t *testing.T) {
	ctrl, _ := New(1)
	stop := make(chan struct{})
	close(stop)
	ran := false
	err := ctrl.doWithStop(context.Background(), stop, 0, func() { ran = true }, nil)
	if !errors.Is(err, ErrClosed) || ran {
		t.Fatalf("doWithStop = %v ran=%v, want ErrClosed", err, ran)
	}
	if st := ctrl.Stats(); st.Rejected != 1 || st.Acquired != 0 {
		t.Fatalf("stats = %+v", st)
	}
}
