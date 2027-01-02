package connect

import (
	"context"
	"errors"
	"testing"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// p0NewQueue constructs a deterministic queue fixture with the given ring size and byte budget.
func p0NewQueue(size int, maxQueuedBytes int64) *sendQueue {
	return newSendQueue(SendQueueConfig{
		Enabled:        true,
		Size:           size,
		MaxQueuedBytes: maxQueuedBytes,
	})
}

func TestP0SyncOpStateTransitionsAndSettlement(t *testing.T) {
	t.Run("queued to writing and writing cancel", func(t *testing.T) {
		q := p0NewQueue(2, 16)
		c := &ClientConnect{}
		op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		frame := asyncFrame{
			kind:        asyncFrameData,
			messageType: 1,
			data:        []byte("abc"),
			size:        3,
			op:          op,
		}
		q.mu.Lock()
		if err := q.enqueueFrameLocked(frame, false); err != nil {
			q.mu.Unlock()
			t.Fatalf("enqueue sync op frame: %v", err)
		}
		popped := q.popFrameLocked()
		q.mu.Unlock()
		if popped.op != op || string(popped.data) != "abc" || popped.size != 3 {
			t.Fatalf("popped frame mismatch: %+v", popped)
		}
		if op.state != syncOpWriting {
			t.Fatalf("popFrameLocked state = %d, want syncOpWriting", op.state)
		}
		q.mu.Lock()
		gotInflightOp := q.inFlightOp
		gotCount, gotQueued, gotInflightCount, gotInflightBytes := q.count, q.queuedBytes, q.inFlightCount, q.inFlightBytes
		q.mu.Unlock()
		if gotInflightOp != op || gotCount != 0 || gotQueued != 0 || gotInflightCount != 1 || gotInflightBytes != 3 {
			t.Fatalf("queue after pop: op=%v count=%d queued=%d inFlightCount=%d inFlightBytes=%d",
				gotInflightOp == op, gotCount, gotQueued, gotInflightCount, gotInflightBytes)
		}

		// Writing state cannot be rolled back by cancel; it must report possible write.
		err := cancelSyncOp(q, op, context.Canceled)
		if !errors.Is(err, ErrSendMayHaveBeenWritten) || !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel writing err = %v, want ErrSendMayHaveBeenWritten wrapping context.Canceled", err)
		}
		if op.state != syncOpWriting {
			t.Fatalf("writing op state after cancel = %d, want syncOpWriting", op.state)
		}
		if len(op.result) != 0 {
			t.Fatalf("writing cancel unexpectedly settled result len=%d", len(op.result))
		}

		// Settlement is recorded once in done state with the exact result delivered once.
		writeErr := errors.New("exact write failure")
		q.mu.Lock()
		op.state = syncOpDone
		op.result <- writeErr
		q.mu.Unlock()
		got := c.waitSyncResult(context.Background(), q, op)
		if got != writeErr {
			t.Fatalf("waitSyncResult got %v, want exact %v", got, writeErr)
		}
		if op.state != syncOpDone {
			t.Fatalf("done op state = %d, want syncOpDone", op.state)
		}
		if len(op.result) != 0 {
			t.Fatalf("result buffer not drained after settlement read")
		}
		select {
		case extra := <-op.result:
			t.Fatalf("unexpected duplicate settlement result: %v", extra)
		default:
		}
		// Calling cancel after settlement must not overwrite state or inject a result.
		laterErr := context.DeadlineExceeded
		if got := cancelSyncOp(q, op, laterErr); got != laterErr {
			t.Fatalf("cancel after done err = %v, want %v", got, laterErr)
		}
		if op.state != syncOpDone || len(op.result) != 0 {
			t.Fatalf("cancel after done mutated op: state=%d resultLen=%d", op.state, len(op.result))
		}
	})

	t.Run("queued cancel and waitSyncResult ctx cancel", func(t *testing.T) {
		q := p0NewQueue(2, 16)
		c := &ClientConnect{}
		op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		q.mu.Lock()
		if err := q.enqueueFrameLocked(asyncFrame{
			kind: asyncFrameData, messageType: 1, data: []byte("q"), size: 1, op: op,
		}, false); err != nil {
			q.mu.Unlock()
			t.Fatalf("enqueue queued op: %v", err)
		}
		q.mu.Unlock()

		if err := cancelSyncOp(q, op, context.Canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("queued cancel err = %v, want context.Canceled", err)
		}
		if op.state != syncOpCanceled {
			t.Fatalf("queued cancel state = %d, want syncOpCanceled", op.state)
		}
		if len(op.result) != 0 {
			t.Fatalf("queued cancel wrote result unexpectedly")
		}
		// Cancellation is one-way: repeated cancel leaves canceled state and empty result.
		if err := cancelSyncOp(q, op, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("repeat queued cancel err = %v, want context.DeadlineExceeded", err)
		}
		if op.state != syncOpCanceled || len(op.result) != 0 {
			t.Fatalf("repeat queued cancel mutated op: state=%d resultLen=%d", op.state, len(op.result))
		}

		// waitSyncResult canceled ctx path cancels an still-queued op through cancelSyncOp.
		q2 := p0NewQueue(2, 16)
		op2 := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		q2.mu.Lock()
		if err := q2.enqueueFrameLocked(asyncFrame{
			kind: asyncFrameData, messageType: 1, data: []byte("r"), size: 1, op: op2,
		}, false); err != nil {
			q2.mu.Unlock()
			t.Fatalf("enqueue op2: %v", err)
		}
		q2.mu.Unlock()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := c.waitSyncResult(ctx, q2, op2); !errors.Is(err, context.Canceled) {
			t.Fatalf("waitSyncResult canceled err = %v, want context.Canceled", err)
		}
		if op2.state != syncOpCanceled || len(op2.result) != 0 {
			t.Fatalf("waitSyncResult canceled op state=%d resultLen=%d", op2.state, len(op2.result))
		}
	})

	t.Run("closed waiter path sets done and wakes waitSyncGrant", func(t *testing.T) {
		q := p0NewQueue(2, 16)
		c := &ClientConnect{}
		var releases int
		lease := clientstate.NewPayloadLease(func() { releases++ })
		if !lease.Enqueue() {
			t.Fatal("lease enqueue failed")
		}
		op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		w := &asyncWaiter{
			frame: asyncFrame{
				kind: asyncFrameData, messageType: 1, data: []byte("xy"), size: 2, lease: lease, op: op,
			},
			bytes: 2,
			state: waiterStateWaiting,
			done:  make(chan struct{}),
		}
		closedErr := errors.New("exact queue closure")
		q.mu.Lock()
		q.appendWaiterLocked(w)
		leases := q.closeWaitersLocked(closedErr)
		q.mu.Unlock()
		if len(leases) != 1 || leases[0] != lease {
			t.Fatalf("closeWaitersLocked leases = %d/%v, want the waiter lease", len(leases), leases)
		}
		if op.state != syncOpDone {
			t.Fatalf("closed waiter op state = %d, want syncOpDone", op.state)
		}
		if w.state != waiterStateClosed || w.err != closedErr {
			t.Fatalf("closed waiter state=%d err=%v, want closed/%v", w.state, w.err, closedErr)
		}
		if len(op.result) != 0 {
			t.Fatalf("closeWaitersLocked settled result unexpectedly")
		}
		if err := c.waitSyncGrant(context.Background(), q, op, w); err != closedErr {
			t.Fatalf("waitSyncGrant closed err = %v, want exact %v", err, closedErr)
		}
		abortConnectLease(leases[0])
		if releases != 1 || lease.State() != clientstate.LeaseReleased {
			t.Fatalf("lease release count=%d state=%d, want 1/LeaseReleased", releases, lease.State())
		}
	})

	t.Run("fail path sets done and wakes exact result without double settlement", func(t *testing.T) {
		q := p0NewQueue(2, 16)
		c := &ClientConnect{}
		op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		q.mu.Lock()
		if err := q.enqueueFrameLocked(asyncFrame{
			kind: asyncFrameData, messageType: 1, data: []byte("z"), size: 1, op: op,
		}, false); err != nil {
			q.mu.Unlock()
			t.Fatalf("enqueue fail frame: %v", err)
		}
		failErr := errors.New("exact fail wake")
		waiters, leases := q.failLockedWithError(failErr)
		q.mu.Unlock()
		if len(waiters) != 1 || len(leases) != 0 || op.state != syncOpDone {
			t.Fatalf("failLockedWithError waiters=%d leases=%d state=%d", len(waiters), len(leases), op.state)
		}
		if len(op.result) != 0 {
			t.Fatalf("failLockedWithError wrote result before waiter signal")
		}
		// A second fail on the drained queue must not re-settle or produce extra wakeups.
		q.mu.Lock()
		waiters2, leases2 := q.failLockedWithError(errors.New("second fail"))
		q.mu.Unlock()
		if len(waiters2) != 0 || len(leases2) != 0 || op.state != syncOpDone || len(op.result) != 0 {
			t.Fatalf("second fail mutated op: waiters=%d leases=%d state=%d resultLen=%d",
				len(waiters2), len(leases2), op.state, len(op.result))
		}
		signalAsyncWaiters(waiters, failErr)
		if got := c.waitSyncResult(context.Background(), q, op); got != failErr {
			t.Fatalf("waitSyncResult fail got %v, want exact %v", got, failErr)
		}
		if len(op.result) != 0 {
			t.Fatalf("fail result buffer not drained")
		}
		select {
		case extra := <-op.result:
			t.Fatalf("unexpected second fail result: %v", extra)
		default:
		}
	})
}

func TestP0AsyncWaiterGrantFIFO(t *testing.T) {
	// Budget 3 keeps later small waiter from jumping ahead of blocked head waiter.
	q := p0NewQueue(2, 3)
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("p"), size: 1,
	}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("enqueue prefill: %v", err)
	}
	w1 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, messageType: 1, data: []byte("abc"), size: 3},
		bytes: 3,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	w2 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, messageType: 1, data: []byte("x"), size: 1},
		bytes: 1,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	q.appendWaiterLocked(w1)
	q.appendWaiterLocked(w2)
	if q.waiterCount != 2 || q.waiterBytes != 4 {
		q.mu.Unlock()
		t.Fatalf("waiters after append: count=%d bytes=%d", q.waiterCount, q.waiterBytes)
	}
	// Head w1 (3 bytes) cannot fit alongside queued 1 byte; w2 (1 byte) could fit but must not jump.
	q.grantWaitersLocked()
	headBuf, tailBuf := q.waitersHead, q.waitersTail
	waitCount, waitBytes := q.waiterCount, q.waiterBytes
	ringCount, queuedBytes := q.count, q.queuedBytes
	q.mu.Unlock()
	if headBuf != w1 || tailBuf != w2 || waitCount != 2 || waitBytes != 4 {
		t.Fatalf("head waiter was bypassed: head=%v tail=%v count=%d bytes=%d",
			headBuf == w1, tailBuf == w2, waitCount, waitBytes)
	}
	if ringCount != 1 || queuedBytes != 1 {
		t.Fatalf("queue mutated while head waiter blocked: count=%d bytes=%d", ringCount, queuedBytes)
	}
	if w1.state != waiterStateWaiting || w2.state != waiterStateWaiting {
		t.Fatalf("waiter states before capacity: w1=%d w2=%d", w1.state, w2.state)
	}
	for name, done := range map[string]chan struct{}{"w1": w1.done, "w2": w2.done} {
		select {
		case <-done:
			t.Fatalf("%s done closed while still waiting", name)
		default:
		}
	}

	// Finish prefill: budget frees, w1 grants first, w2 remains waiting because w1 consumes budget.
	q.mu.Lock()
	prefill := q.popFrameLocked()
	q.finishInFlightLocked()
	countAfterW1, queuedAfterW1 := q.count, q.queuedBytes
	waiterCountAfterW1, waiterBytesAfterW1 := q.waiterCount, q.waiterBytes
	headAfterW1 := q.waitersHead
	q.mu.Unlock()
	if string(prefill.data) != "p" {
		t.Fatalf("prefill popped = %q", prefill.data)
	}
	if w1.state != waiterStateGranted || w2.state != waiterStateWaiting || headAfterW1 != w2 {
		t.Fatalf("FIFO grant after prefill: w1=%d w2=%d headIsW2=%v", w1.state, w2.state, headAfterW1 == w2)
	}
	if countAfterW1 != 1 || queuedAfterW1 != 3 || waiterCountAfterW1 != 1 || waiterBytesAfterW1 != 1 {
		t.Fatalf("queue after w1 grant: count=%d queued=%d waiters=%d waiterBytes=%d",
			countAfterW1, queuedAfterW1, waiterCountAfterW1, waiterBytesAfterW1)
	}
	select {
	case <-w1.done:
	default:
		t.Fatal("granted w1 done not closed")
	}
	select {
	case <-w2.done:
		t.Fatal("w2 done closed before it was granted")
	default:
	}

	// Drain w1; w2 is then granted and preserves FIFO order.
	q.mu.Lock()
	firstGranted := q.popFrameLocked()
	q.finishInFlightLocked()
	secondGranted := q.popFrameLocked()
	q.finishInFlightLocked()
	finalCount, finalQueued := q.count, q.queuedBytes
	finalWaiters, finalWaiterBytes := q.waiterCount, q.waiterBytes
	finalInflight := q.inFlightCount
	q.mu.Unlock()
	if string(firstGranted.data) != "abc" || string(secondGranted.data) != "x" {
		t.Fatalf("granted frame order: first=%q second=%q", firstGranted.data, secondGranted.data)
	}
	if w2.state != waiterStateGranted {
		t.Fatalf("w2 state = %d, want granted", w2.state)
	}
	select {
	case <-w2.done:
	default:
		t.Fatal("granted w2 done not closed")
	}
	if finalCount != 0 || finalQueued != 0 || finalWaiters != 0 || finalWaiterBytes != 0 || finalInflight != 0 {
		t.Fatalf("queue not drained: count=%d queued=%d waiters=%d waiterBytes=%d inflight=%d",
			finalCount, finalQueued, finalWaiters, finalWaiterBytes, finalInflight)
	}
}

func TestP0AsyncWaiterCancelTransitions(t *testing.T) {
	q := p0NewQueue(2, 8)
	var releases int
	lease := clientstate.NewPayloadLease(func() { releases++ })
	if !lease.Enqueue() {
		t.Fatal("lease enqueue failed")
	}
	w1 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, messageType: 1, data: []byte("abc"), size: 3, lease: lease},
		bytes: 3,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	w2 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, messageType: 1, data: []byte("de"), size: 2},
		bytes: 2,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	q.mu.Lock()
	q.appendWaiterLocked(w1)
	q.appendWaiterLocked(w2)
	q.mu.Unlock()

	cancelErr := errors.New("exact cancel error")
	if err := q.cancelWaiter(w1, cancelErr, false); err != cancelErr {
		t.Fatalf("cancel waiting err = %v, want exact %v", err, cancelErr)
	}
	q.mu.Lock()
	count, bytes := q.waiterCount, q.waiterBytes
	head, tail := q.waitersHead, q.waitersTail
	timeouts := q.waitTimeouts
	q.mu.Unlock()
	if w1.state != waiterStateCanceled {
		t.Fatalf("w1 state = %d, want canceled", w1.state)
	}
	if count != 1 || bytes != 2 || head != w2 || tail != w2 {
		t.Fatalf("budget/list after cancel: count=%d bytes=%d headIsW2=%v tailIsW2=%v",
			count, bytes, head == w2, tail == w2)
	}
	if timeouts != 0 {
		t.Fatalf("non-timeout cancel incremented waitTimeouts=%d", timeouts)
	}
	if w1.prev != nil || w1.next != nil || w1.frame.lease != nil || w1.frame.op != nil || len(w1.frame.data) != 0 {
		t.Fatalf("canceled waiter retained links/frame: %+v", w1)
	}
	select {
	case <-w1.done:
	default:
		t.Fatal("canceled waiter done not closed")
	}
	if releases != 1 || lease.State() != clientstate.LeaseReleased {
		t.Fatalf("canceled waiter lease releases=%d state=%d", releases, lease.State())
	}
	if w2.state != waiterStateWaiting {
		t.Fatalf("unrelated w2 state changed to %d", w2.state)
	}
	select {
	case <-w2.done:
		t.Fatal("unrelated w2 done closed")
	default:
	}

	// Cancel remaining waiter releases all waiter budget.
	if err := q.cancelWaiter(w2, cancelErr, false); err != cancelErr {
		t.Fatalf("cancel w2 err = %v, want exact %v", err, cancelErr)
	}
	q.mu.Lock()
	count, bytes = q.waiterCount, q.waiterBytes
	head, tail = q.waitersHead, q.waitersTail
	q.mu.Unlock()
	if count != 0 || bytes != 0 || head != nil || tail != nil || w2.state != waiterStateCanceled {
		t.Fatalf("waiter budget not fully released: count=%d bytes=%d head=%v tail=%v state=%d",
			count, bytes, head, tail, w2.state)
	}

	// Granted cancel is a no-op preserving granted state and pending done.
	granted := &asyncWaiter{bytes: 4, state: waiterStateGranted, done: make(chan struct{})}
	for i := 0; i < 2; i++ {
		if err := q.cancelWaiter(granted, context.Canceled, true); err != nil {
			t.Fatalf("granted cancel #%d err = %v, want nil", i, err)
		}
	}
	if granted.state != waiterStateGranted {
		t.Fatalf("granted cancel mutated waiter: state=%d", granted.state)
	}
	select {
	case <-granted.done:
		t.Fatal("granted cancel closed done")
	default:
	}

	// Closed cancel returns the recorded closure error and preserves closed state/error.
	closedErr := errors.New("exact closure error")
	closed := &asyncWaiter{bytes: 2, state: waiterStateClosed, err: closedErr, done: make(chan struct{})}
	close(closed.done)
	for i := 0; i < 2; i++ {
		if err := q.cancelWaiter(closed, context.Canceled, true); err != closedErr {
			t.Fatalf("closed cancel #%d err = %v, want exact %v", i, err, closedErr)
		}
	}
	if closed.state != waiterStateClosed || closed.err != closedErr {
		t.Fatalf("closed cancel mutated waiter: state=%d err=%v", closed.state, closed.err)
	}
	select {
	case <-closed.done:
	default:
		t.Fatal("closed waiter done should remain closed")
	}
}

func TestP0CloseWaitersReleasesLeases(t *testing.T) {
	q := p0NewQueue(4, 16)
	var releases1, releases2 int
	lease1 := clientstate.NewPayloadLease(func() { releases1++ })
	lease2 := clientstate.NewPayloadLease(func() { releases2++ })
	if !lease1.Enqueue() || !lease2.Enqueue() {
		t.Fatal("lease enqueue failed")
	}
	closureErr := errors.New("exact closure err")
	op := &syncOp{state: syncOpQueued, result: make(chan error, 1)}
	w1 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, data: []byte("a"), size: 1, lease: lease1},
		bytes: 1,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	w2 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, data: []byte("bc"), size: 2},
		bytes: 2,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	w3 := &asyncWaiter{
		frame: asyncFrame{kind: asyncFrameData, data: []byte("def"), size: 3, lease: lease2, op: op},
		bytes: 3,
		state: waiterStateWaiting,
		done:  make(chan struct{}),
	}
	q.mu.Lock()
	q.appendWaiterLocked(w1)
	q.appendWaiterLocked(w2)
	q.appendWaiterLocked(w3)
	if q.waiterCount != 3 || q.waiterBytes != 6 {
		q.mu.Unlock()
		t.Fatalf("pre-close waiters count=%d bytes=%d", q.waiterCount, q.waiterBytes)
	}
	leases := q.closeWaitersLocked(closureErr)
	count, bytes := q.waiterCount, q.waiterBytes
	head, tail := q.waitersHead, q.waitersTail
	q.mu.Unlock()

	if len(leases) != 2 || leases[0] != lease1 || leases[1] != lease2 {
		t.Fatalf("closeWaitersLocked leases mismatch: len=%d", len(leases))
	}
	if count != 0 || bytes != 0 || head != nil || tail != nil {
		t.Fatalf("waiter budget not released: count=%d bytes=%d head=%v tail=%v", count, bytes, head, tail)
	}
	for name, w := range map[string]*asyncWaiter{"w1": w1, "w2": w2, "w3": w3} {
		if w.state != waiterStateClosed || w.err != closureErr {
			t.Fatalf("%s closed state=%d err=%v", name, w.state, w.err)
		}
		if w.prev != nil || w.next != nil || len(w.frame.data) != 0 || w.frame.lease != nil || w.frame.op != nil {
			t.Fatalf("%s retained links/frame after close", name)
		}
		select {
		case <-w.done:
		default:
			t.Fatalf("%s done not closed", name)
		}
	}
	if op.state != syncOpDone || len(op.result) != 0 {
		t.Fatalf("closed sync waiter op state=%d resultLen=%d", op.state, len(op.result))
	}
	// closeWaitersLocked only detaches leases; caller aborts/releases returned leases once.
	if releases1 != 0 || releases2 != 0 {
		t.Fatalf("leases released before caller abort: %d/%d", releases1, releases2)
	}
	for _, lease := range leases {
		abortConnectLease(lease)
	}
	if releases1 != 1 || releases2 != 1 || lease1.State() != clientstate.LeaseReleased || lease2.State() != clientstate.LeaseReleased {
		t.Fatalf("lease abort counts=%d/%d states=%d/%d", releases1, releases2, lease1.State(), lease2.State())
	}
}

func TestP0QueueCapacityAndBudgetEdges(t *testing.T) {
	q := p0NewQueue(2, 8)
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("123456"), size: 6,
	}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("initial enqueue: %v", err)
	}
	snapshot := func() (count int, queuedBytes int64, inflightCount int, inflightBytes int64) {
		return q.count, q.queuedBytes, q.inFlightCount, q.inFlightBytes
	}
	assertUnchanged := func(op string, wantCount int, wantQueued int64, wantInflightCount int, wantInflightBytes int64) {
		t.Helper()
		count, queued, inflightCount, inflightBytes := snapshot()
		if count != wantCount || queued != wantQueued || inflightCount != wantInflightCount || inflightBytes != wantInflightBytes {
			q.mu.Unlock()
			t.Fatalf("%s mutated stats: count=%d queued=%d inflight=%d/%d", op, count, queued, inflightCount, inflightBytes)
		}
	}
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("123"), size: 3,
	}, false); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		q.mu.Unlock()
		t.Fatalf("enqueue over cumulative budget err = %v, want ErrQueuedBytesExceeded", err)
	}
	assertUnchanged("cumulative bytes reject", 1, 6, 0, 0)
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("123456789"), size: 9,
	}, false); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		q.mu.Unlock()
		t.Fatalf("enqueue over single-frame max err = %v, want ErrQueuedBytesExceeded", err)
	}
	assertUnchanged("single frame bytes reject", 1, 6, 0, 0)

	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("12"), size: 2,
	}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("second enqueue: %v", err)
	}
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: nil, size: 0,
	}, false); !errors.Is(err, ws.ErrSendQueueFull) {
		q.mu.Unlock()
		t.Fatalf("enqueue full err = %v, want ErrSendQueueFull", err)
	}
	assertUnchanged("full count reject", 2, 8, 0, 0)

	// In-flight frame must continue counting against both frame slots and byte budget.
	popped := q.popFrameLocked()
	if string(popped.data) != "123456" {
		q.mu.Unlock()
		t.Fatalf("popped data = %q", popped.data)
	}
	// queued 2 bytes + inflight 6 bytes = 8; one more byte exceeds budget.
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("x"), size: 1,
	}, false); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		q.mu.Unlock()
		t.Fatalf("enqueue over budget with inflight err = %v, want ErrQueuedBytesExceeded", err)
	}
	assertUnchanged("inflight bytes reject", 1, 2, 1, 6)
	// Zero-byte frame fits bytes but count + inflight already reach ring size.
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: nil, size: 0,
	}, false); !errors.Is(err, ws.ErrSendQueueFull) {
		q.mu.Unlock()
		t.Fatalf("enqueue full with inflight err = %v, want ErrSendQueueFull", err)
	}
	assertUnchanged("inflight full reject", 1, 2, 1, 6)
	q.mu.Unlock()
}

func TestP0AsyncWorkerSkipsCanceledSyncOp(t *testing.T) {
	q := p0NewQueue(2, 16)
	q.closing = true
	var releases int
	lease := clientstate.NewPayloadLease(func() { releases++ })
	if !lease.Enqueue() {
		t.Fatal("lease enqueue failed")
	}
	op := &syncOp{state: syncOpCanceled, result: make(chan error, 1)}
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{
		kind: asyncFrameData, messageType: 1, data: []byte("skip"), size: 4, lease: lease, op: op,
	}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("enqueue canceled frame: %v", err)
	}
	q.mu.Unlock()

	c := &ClientConnect{}
	// With closing=true, worker skips the canceled head, clears in-flight budget, aborts the lease,
	// then exits because no queued frames remain.
	c.asyncWorkerLoop(q)

	q.mu.Lock()
	count, queuedBytes := q.count, q.queuedBytes
	inflightCount, inflightBytes := q.inFlightCount, q.inFlightBytes
	inflightOp, inflightLease := q.inFlightOp, q.inFlightLease
	written, closedFrames := q.written, q.closedFrames
	q.mu.Unlock()
	if count != 0 || queuedBytes != 0 || inflightCount != 0 || inflightBytes != 0 {
		t.Fatalf("canceled skip left budget: count=%d queued=%d inflight=%d/%d",
			count, queuedBytes, inflightCount, inflightBytes)
	}
	if inflightOp != nil || inflightLease != nil {
		t.Fatalf("canceled skip left inflight refs: op/lease non-nil")
	}
	if op.state != syncOpCanceled || len(op.result) != 0 {
		t.Fatalf("skipped op mutated: state=%d resultLen=%d", op.state, len(op.result))
	}
	select {
	case err := <-op.result:
		t.Fatalf("canceled op unexpectedly settled with %v", err)
	default:
	}
	if written != 0 || closedFrames != 0 {
		t.Fatalf("canceled skip counted write/drop: written=%d closedFrames=%d", written, closedFrames)
	}
	if releases != 1 || lease.State() != clientstate.LeaseReleased {
		t.Fatalf("canceled skip lease releases=%d state=%d", releases, lease.State())
	}
}
