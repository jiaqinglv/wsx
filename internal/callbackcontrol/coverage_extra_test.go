package callbackcontrol

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCoverageInvokeGIDSyncAndPanic(t *testing.T) {
	c, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var gotGID uint64
	if err := c.DoWithGID(context.Background(), 0, func(gid uint64) {
		gotGID = gid
	}); err != nil {
		t.Fatalf("DoWithGID sync = %v", err)
	}
	if gotGID == 0 {
		t.Fatal("DoWithGID sync gid = 0")
	}
	err = c.DoWithGID(context.Background(), 0, func(uint64) { panic("gid boom") })
	var pe *PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("DoWithGID panic err = %v, want PanicError", err)
	}
}

func TestCoverageReleaseHookFnAndEmpty(t *testing.T) {
	called := false
	releaseHook{fn: func() { called = true }}.run()
	if !called {
		t.Fatal("releaseHook fn not called")
	}
	releaseHook{}.run()
}

func TestCoverageWorkerTimerLosesIdleSlot(t *testing.T) {
	c, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w := &worker{ctrl: c, tasks: make(chan *task, 1)}
	workerDone := make(chan struct{})
	go func() {
		w.run(nil)
		close(workerDone)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		c.poolMu.Lock()
		n := len(c.idle)
		if n == 1 {
			c.idle = nil
			c.poolMu.Unlock()
			break
		}
		c.poolMu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("worker did not become idle")
		}
		time.Sleep(time.Millisecond)
	}

	time.Sleep(400 * time.Millisecond)
	if err := c.gate.acquire(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	tk := acquireTask(c, nil, func() {}, releaseHook{})
	w.tasks <- tk
	select {
	case <-tk.done:
	case <-time.After(time.Second):
		t.Fatal("worker did not execute task after idle timeout race")
	}

	// Worker idle timeout with stolen slot and nil task exits cleanly.
	deadline = time.Now().Add(time.Second)
	for {
		c.poolMu.Lock()
		n := len(c.idle)
		if n == 1 {
			c.idle = nil
			c.poolMu.Unlock()
			break
		}
		c.poolMu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("worker did not return to idle")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	w.tasks <- nil
	select {
	case <-workerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit after nil task")
	}
}

func TestCoveragePendingQueueEnqueueAndDequeue(t *testing.T) {
	c, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// 模拟 worker 容量已满且无空闲 worker，enqueueTask 走有界 pending 入队分支。
	c.poolMu.Lock()
	c.workers = c.capacity
	c.poolMu.Unlock()

	tk := acquireTask(c, nil, func() {}, releaseHook{})
	c.enqueueTask(tk)
	c.poolMu.Lock()
	if len(c.pending) != 1 || c.pending[0] != tk {
		c.poolMu.Unlock()
		t.Fatalf("pending after enqueue = %+v, want single task", c.pending)
	}
	c.poolClosed = true
	c.poolMu.Unlock()

	// executeTask 会释放一个槽位；预先占用匹配的 Gate 槽位。
	if err := c.gate.acquire(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	w := &worker{ctrl: c, tasks: make(chan *task, 1)}
	done := make(chan struct{})
	go func() {
		w.run(nil)
		close(done)
	}()
	select {
	case err := <-tk.done:
		if err != nil {
			t.Fatalf("pending task err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not dequeue pending task")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit after poolClosed and pending drained")
	}
	c.poolMu.Lock()
	pending := len(c.pending)
	workers := c.workers
	c.poolMu.Unlock()
	if pending != 0 || workers != 0 {
		t.Fatalf("after drain pending=%d workers=%d, want 0/0", pending, workers)
	}
	recycleTask(tk)
}
