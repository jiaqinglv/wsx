package connect

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// This file contains deterministic, bounded, exhaustive event-sequence
// explorers for the write-engine state machines. Every transition is applied
// directly to the production sendQueue/syncOp/asyncWaiter structures under
// their own locking; there are no goroutines, network operations or timers.

var (
	p0mClosureErr = errors.New("p0m waiter closure")
	p0mFailErr    = errors.New("p0m queue failure")
	p0mWriteErr   = errors.New("p0m write failure")
)

func p0mChanClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

type p0mQueueSnap struct {
	count          int
	head           int
	queuedBytes    int64
	inFlightCount  int
	inFlightBytes  int64
	inFlightKind   asyncFrameKind
	inFlightLease  *clientstate.PayloadLease
	inFlightOp     *syncOp
	waiterCount    int
	waiterBytes    int64
	written        uint64
	closedFrames   uint64
	enqueued       uint64
	rejected       uint64
	waitTimeouts   uint64
	ringSig        string
	waitersHead    *asyncWaiter
	waitersTail    *asyncWaiter
	maxQueuedBytes int64
	maxWaiters     int
	maxWaiterBytes int64
	ringSize       int
}

// p0mSnapshotQueue locks q, validates structural queue/waiter/budget
// invariants, and returns a deterministic snapshot of the mutable state.
func p0mSnapshotQueue(t *testing.T, q *sendQueue, label string) p0mQueueSnap {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()

	s := p0mQueueSnap{
		count:          q.count,
		head:           q.head,
		queuedBytes:    q.queuedBytes,
		inFlightCount:  q.inFlightCount,
		inFlightBytes:  q.inFlightBytes,
		inFlightKind:   q.inFlightKind,
		inFlightLease:  q.inFlightLease,
		inFlightOp:     q.inFlightOp,
		waiterCount:    q.waiterCount,
		waiterBytes:    q.waiterBytes,
		written:        q.written,
		closedFrames:   q.closedFrames,
		enqueued:       q.enqueued,
		rejected:       q.rejected,
		waitTimeouts:   q.waitTimeouts,
		waitersHead:    q.waitersHead,
		waitersTail:    q.waitersTail,
		maxQueuedBytes: q.maxQueuedBytes,
		maxWaiters:     q.maxWaiters,
		maxWaiterBytes: q.maxWaiterBytes,
		ringSize:       q.size,
	}

	if q.size <= 0 || q.maxQueuedBytes <= 0 || q.maxWaiters <= 0 || q.maxWaiterBytes <= 0 {
		t.Fatalf("%s: invalid queue limits size=%d maxQueuedBytes=%d maxWaiters=%d maxWaiterBytes=%d",
			label, q.size, q.maxQueuedBytes, q.maxWaiters, q.maxWaiterBytes)
	}
	if q.count < 0 || q.count > q.size {
		t.Fatalf("%s: ring count out of bounds: count=%d size=%d", label, q.count, q.size)
	}
	if q.inFlightCount < 0 || q.inFlightCount > 1 {
		t.Fatalf("%s: inFlightCount=%d, want 0 or 1", label, q.inFlightCount)
	}
	if q.count+q.inFlightCount > q.size {
		t.Fatalf("%s: ring capacity exceeded: count=%d inFlight=%d size=%d",
			label, q.count, q.inFlightCount, q.size)
	}
	if q.queuedBytes < 0 || q.inFlightBytes < 0 {
		t.Fatalf("%s: negative byte budget: queued=%d inFlight=%d",
			label, q.queuedBytes, q.inFlightBytes)
	}
	if q.queuedBytes+q.inFlightBytes > q.maxQueuedBytes {
		t.Fatalf("%s: byte budget exceeded: queued=%d inFlight=%d max=%d",
			label, q.queuedBytes, q.inFlightBytes, q.maxQueuedBytes)
	}
	if q.waiterCount < 0 || q.waiterCount > q.maxWaiters {
		t.Fatalf("%s: waiter count out of bounds: count=%d max=%d",
			label, q.waiterCount, q.maxWaiters)
	}
	if q.waiterBytes < 0 || q.waiterBytes > q.maxWaiterBytes {
		t.Fatalf("%s: waiter bytes out of bounds: bytes=%d max=%d",
			label, q.waiterBytes, q.maxWaiterBytes)
	}

	var ringBytes int64
	var ring strings.Builder
	for i := 0; i < q.count; i++ {
		idx := (q.head + i) % q.size
		fr := q.ring[idx]
		if fr.size < 0 || fr.size > q.maxQueuedBytes {
			t.Fatalf("%s: ring frame size out of bounds at %d: %d", label, i, fr.size)
		}
		ringBytes += fr.size
		fmt.Fprintf(&ring, "[k=%d/s=%d/l=%t/o=%t]", fr.kind, fr.size, fr.lease != nil, fr.op != nil)
	}
	if ringBytes != q.queuedBytes {
		t.Fatalf("%s: ring bytes=%d != queuedBytes=%d", label, ringBytes, q.queuedBytes)
	}
	if q.inFlightCount == 0 {
		if q.inFlightBytes != 0 || q.inFlightLease != nil || q.inFlightOp != nil ||
			q.inFlightAuth != nil || q.inFlightKind != asyncFrameData {
			t.Fatalf("%s: empty in-flight has residual fields: bytes=%d lease=%v op=%v kind=%d",
				label, q.inFlightBytes, q.inFlightLease != nil, q.inFlightOp != nil, q.inFlightKind)
		}
	} else {
		if q.inFlightBytes < 0 || q.inFlightBytes > q.maxQueuedBytes {
			t.Fatalf("%s: in-flight bytes out of bounds: %d", label, q.inFlightBytes)
		}
	}
	s.ringSig = ring.String()

	if q.waiterCount == 0 {
		if q.waitersHead != nil || q.waitersTail != nil || q.waiterBytes != 0 {
			t.Fatalf("%s: empty waiter list has residual state head=%v tail=%v bytes=%d",
				label, q.waitersHead != nil, q.waitersTail != nil, q.waiterBytes)
		}
	} else {
		seen := make(map[*asyncWaiter]bool, q.waiterCount)
		cur := q.waitersHead
		prev := (*asyncWaiter)(nil)
		listCount := 0
		var listBytes int64
		for cur != nil {
			if seen[cur] {
				t.Fatalf("%s: cycle in waiter list", label)
			}
			seen[cur] = true
			if cur.state != waiterStateWaiting {
				t.Fatalf("%s: waiter in list has non-waiting state=%d", label, cur.state)
			}
			if cur.prev != prev {
				t.Fatalf("%s: waiter prev link corrupted", label)
			}
			if p0mChanClosed(cur.done) {
				t.Fatalf("%s: waiting waiter done channel is closed", label)
			}
			if cur.bytes <= 0 || cur.bytes != cur.frame.size {
				t.Fatalf("%s: waiting waiter bytes=%d frame size=%d", label, cur.bytes, cur.frame.size)
			}
			listCount++
			listBytes += cur.bytes
			if listCount > q.waiterCount {
				t.Fatalf("%s: waiter list longer than waiterCount=%d", label, q.waiterCount)
			}
			prev = cur
			cur = cur.next
		}
		if prev != q.waitersTail {
			t.Fatalf("%s: waiter tail mismatch", label)
		}
		if listCount != q.waiterCount || listBytes != q.waiterBytes {
			t.Fatalf("%s: waiter accounting mismatch: list=%d/%d fields=%d/%d",
				label, listCount, listBytes, q.waiterCount, q.waiterBytes)
		}
	}
	return s
}

// ---------------------------------------------------------------------------
// Sync-op state machine explorer
// ---------------------------------------------------------------------------

const (
	p0mSyncEnqueue = iota
	p0mSyncPop
	p0mSyncWriteSuccess
	p0mSyncWriteFail
	p0mSyncFail
	p0mSyncCancel
	p0mSyncEventCount
)

var p0mSyncEventNames = [p0mSyncEventCount]string{
	"enqueue", "pop", "write-success", "write-fail", "fail", "cancel",
}

type p0mSyncFixture struct {
	q               *sendQueue
	c               *ClientConnect
	op              *syncOp
	lease           *clientstate.PayloadLease
	releases        int
	enqueued        bool
	resultDelivered int
}

func p0mNewSyncFixture(t *testing.T) *p0mSyncFixture {
	t.Helper()
	fx := &p0mSyncFixture{
		q:  p0NewQueue(2, 6),
		c:  &ClientConnect{},
		op: &syncOp{state: syncOpQueued, result: make(chan error, 1)},
	}
	fx.lease = clientstate.NewPayloadLease(func() { fx.releases++ })
	return fx
}

type p0mSyncSnap struct {
	opState          syncOpState
	resultLen        int
	delivered        int
	enqueued         bool
	leaseState       clientstate.LeaseState
	releases         int
	count            int
	inFlightCount    int
	waiterCount      int
	queuedBytes      int64
	inFlightBytes    int64
	queuedWritten    uint64
	closedFrames     uint64
	ringSig          string
	inFlightOpSet    bool
	inFlightLeaseSet bool
}

func p0mSyncSnapOf(fx *p0mSyncFixture) p0mSyncSnap {
	qs := p0mSnapshotQueueNoAssert(fx.q)
	return p0mSyncSnap{
		opState:          fx.op.state,
		resultLen:        len(fx.op.result),
		delivered:        fx.resultDelivered,
		enqueued:         fx.enqueued,
		leaseState:       fx.lease.State(),
		releases:         fx.releases,
		count:            qs.count,
		inFlightCount:    qs.inFlightCount,
		waiterCount:      qs.waiterCount,
		queuedBytes:      qs.queuedBytes,
		inFlightBytes:    qs.inFlightBytes,
		queuedWritten:    qs.written,
		closedFrames:     qs.closedFrames,
		ringSig:          qs.ringSig,
		inFlightOpSet:    qs.inFlightOp != nil,
		inFlightLeaseSet: qs.inFlightLease != nil,
	}
}

// p0mSnapshotQueueNoAssert reads only fields needed for signatures; it is used
// after assertions have already run.
func p0mSnapshotQueueNoAssert(q *sendQueue) p0mQueueSnap {
	q.mu.Lock()
	defer q.mu.Unlock()
	var ring strings.Builder
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		fmt.Fprintf(&ring, "[k=%d/s=%d/l=%t/o=%t/os=%d]", fr.kind, fr.size, fr.lease != nil, fr.op != nil, func() uint8 {
			if fr.op == nil {
				return 255
			}
			return uint8(fr.op.state)
		}())
	}
	return p0mQueueSnap{
		count:          q.count,
		head:           q.head,
		queuedBytes:    q.queuedBytes,
		inFlightCount:  q.inFlightCount,
		inFlightBytes:  q.inFlightBytes,
		inFlightKind:   q.inFlightKind,
		inFlightLease:  q.inFlightLease,
		inFlightOp:     q.inFlightOp,
		waiterCount:    q.waiterCount,
		waiterBytes:    q.waiterBytes,
		written:        q.written,
		closedFrames:   q.closedFrames,
		enqueued:       q.enqueued,
		rejected:       q.rejected,
		waitTimeouts:   q.waitTimeouts,
		ringSig:        ring.String(),
		waitersHead:    q.waitersHead,
		waitersTail:    q.waitersTail,
		maxQueuedBytes: q.maxQueuedBytes,
		maxWaiters:     q.maxWaiters,
		maxWaiterBytes: q.maxWaiterBytes,
		ringSize:       q.size,
	}
}

func p0mSyncSignature(t *testing.T, fx *p0mSyncFixture) string {
	t.Helper()
	s := p0mSyncSnapOf(fx)
	return fmt.Sprintf("enq=%t op=%d res=%d/%d lease=%d/%d q=%d/%d/%d/%d/%d/%d opIn=%t lIn=%t wr=%d cf=%d ring=%s",
		s.enqueued, s.opState, s.resultLen, s.delivered, s.leaseState, s.releases,
		s.count, s.waiterCount, s.queuedBytes, s.inFlightCount, s.inFlightBytes, s.queuedWritten,
		s.inFlightOpSet, s.inFlightLeaseSet, s.queuedWritten, s.closedFrames, s.ringSig)
}

func p0mSyncApply(t *testing.T, fx *p0mSyncFixture, event int) bool {
	t.Helper()
	q := fx.q
	switch event {
	case p0mSyncEnqueue:
		if fx.enqueued {
			return false
		}
		if !fx.lease.Enqueue() {
			t.Fatalf("sync enqueue: lease.Enqueue failed")
		}
		frame := asyncFrame{
			kind:        asyncFrameData,
			messageType: 1,
			data:        []byte("abc"),
			size:        3,
			lease:       fx.lease,
			op:          fx.op,
		}
		q.mu.Lock()
		err := q.enqueueFrameLocked(frame, false)
		if err == nil {
			q.enqueued++
		}
		q.mu.Unlock()
		if err != nil {
			t.Fatalf("sync enqueue: %v", err)
		}
		fx.enqueued = true
		return true

	case p0mSyncPop:
		q.mu.Lock()
		if q.inFlightCount != 0 || q.count == 0 {
			q.mu.Unlock()
			return false
		}
		head := q.ring[q.head]
		if head.op != nil && head.op.state == syncOpCanceled {
			skipped := q.popFrameLocked()
			q.clearInFlightLocked()
			lease := skipped.lease
			q.grantWaitersLocked()
			q.mu.Unlock()
			abortConnectLease(lease)
			return true
		}
		_ = q.popFrameLocked()
		q.mu.Unlock()
		return true

	case p0mSyncWriteSuccess:
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		op := q.inFlightOp
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("write-success: lease StartWrite failed in state=%d", lease.State())
			}
			if !lease.WriteDone(nil) {
				t.Fatalf("write-success: lease WriteDone failed in state=%d", lease.State())
			}
			if !lease.Release() {
				t.Fatalf("write-success: lease Release failed in state=%d", lease.State())
			}
		}
		q.mu.Lock()
		q.finishInFlightLocked()
		if op != nil {
			op.state = syncOpDone
			if len(op.result) != 0 {
				q.mu.Unlock()
				t.Fatalf("write-success: result channel already full (would block)")
			}
			op.result <- nil
			fx.resultDelivered++
		}
		q.mu.Unlock()
		return true

	case p0mSyncWriteFail:
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("write-fail: lease StartWrite failed in state=%d", lease.State())
			}
			if !lease.WriteDone(p0mWriteErr) {
				t.Fatalf("write-fail: lease WriteDone failed in state=%d", lease.State())
			}
			if !lease.Release() {
				t.Fatalf("write-fail: lease Release failed in state=%d", lease.State())
			}
		}
		q.mu.Lock()
		waiters, leases := q.failLockedWithError(p0mWriteErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		beforeLen := len(fx.op.result)
		signalAsyncWaiters(waiters, p0mWriteErr)
		if len(fx.op.result) > beforeLen {
			fx.resultDelivered++
		}
		return true

	case p0mSyncFail:
		q.mu.Lock()
		if q.count == 0 && q.inFlightCount == 0 && q.waiterCount == 0 {
			q.mu.Unlock()
			return false
		}
		waiters, leases := q.failLockedWithError(p0mFailErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		beforeLen := len(fx.op.result)
		signalAsyncWaiters(waiters, p0mFailErr)
		if len(fx.op.result) > beforeLen {
			fx.resultDelivered++
		}
		return true

	case p0mSyncCancel:
		if !fx.enqueued {
			return false
		}
		beforeState := fx.op.state
		err := cancelSyncOp(q, fx.op, context.Canceled)
		switch beforeState {
		case syncOpQueued:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel queued: err=%v, want context.Canceled", err)
			}
			if fx.op.state != syncOpCanceled {
				t.Fatalf("cancel queued: state=%d, want canceled", fx.op.state)
			}
		case syncOpWriting:
			if !errors.Is(err, ErrSendMayHaveBeenWritten) || !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel writing: err=%v, want ErrSendMayHaveBeenWritten wrapping context.Canceled", err)
			}
			if fx.op.state != syncOpWriting {
				t.Fatalf("cancel writing rewound state to %d", fx.op.state)
			}
		}
		// Other states leave op state unchanged; cancelSyncOp itself never rewinds.
		return true
	}
	t.Fatalf("unknown sync event %d", event)
	return false
}

func p0mSyncAssertAfter(t *testing.T, fx *p0mSyncFixture, before p0mSyncSnap, event int) {
	t.Helper()
	label := fmt.Sprintf("sync event %s", p0mSyncEventNames[event])
	_ = p0mSnapshotQueue(t, fx.q, label)
	after := p0mSyncSnapOf(fx)

	// Terminal syncOp states never regress to queued/writing.
	isTerminal := func(st syncOpState) bool { return st == syncOpDone || st == syncOpCanceled }
	if isTerminal(before.opState) && !isTerminal(after.opState) {
		t.Fatalf("%s: terminal op state regressed %d -> %d", label, before.opState, after.opState)
	}
	if before.opState == syncOpCanceled && after.opState == syncOpWriting {
		t.Fatalf("%s: canceled op rewound to writing", label)
	}

	// Result capacity 1 receives at most one settlement.
	if cap(fx.op.result) != 1 {
		t.Fatalf("%s: result channel capacity=%d, want 1", label, cap(fx.op.result))
	}
	if after.resultLen < 0 || after.resultLen > cap(fx.op.result) || after.resultLen > 1 {
		t.Fatalf("%s: result channel buffered length out of bounds: %d", label, after.resultLen)
	}
	if after.delivered > 1 || after.delivered < before.delivered {
		t.Fatalf("%s: result delivery regressed/invalid: before=%d after=%d", label, before.delivered, after.delivered)
	}
	if after.delivered > before.delivered && before.delivered != 0 {
		t.Fatalf("%s: duplicate result settlement: before=%d after=%d", label, before.delivered, after.delivered)
	}

	// Lease release callback runs exactly once, and released is absorbing.
	if after.releases > 1 || after.releases < before.releases {
		t.Fatalf("%s: lease release callback count invalid: before=%d after=%d", label, before.releases, after.releases)
	}
	if before.leaseState == clientstate.LeaseReleased && after.leaseState != clientstate.LeaseReleased {
		t.Fatalf("%s: released lease changed state to %d", label, after.leaseState)
	}
	if after.leaseState == clientstate.LeaseReleased && after.releases != 1 {
		t.Fatalf("%s: released lease callback count=%d, want 1", label, after.releases)
	}
	if after.releases != 0 && after.leaseState != clientstate.LeaseReleased {
		t.Fatalf("%s: release callback fired while lease state=%d", label, after.leaseState)
	}
	switch after.leaseState {
	case clientstate.LeaseOwned, clientstate.LeaseQueued, clientstate.LeaseReleased:
	default:
		t.Fatalf("%s: lease left in non-quiescent state=%d", label, after.leaseState)
	}

	// Terminal drain must release the owned frame lease exactly once.
	if fx.enqueued && after.count == 0 && after.inFlightCount == 0 && after.waiterCount == 0 {
		if after.leaseState != clientstate.LeaseReleased || after.releases != 1 {
			t.Fatalf("%s: terminal drain left lease state=%d releases=%d", label, after.leaseState, after.releases)
		}
	}
}

func TestP0StateModelSyncOpExhaustive(t *testing.T) {
	const maxDepth = 8
	events := make([]int, p0mSyncEventCount)
	for i := range events {
		events[i] = i
	}

	visited := make(map[string]bool)
	states := 1
	transitions := 0

	// Root state assertions.
	root := p0mNewSyncFixture(t)
	_ = p0mSnapshotQueue(t, root.q, "sync root")
	visited[p0mSyncSignature(t, root)] = true

	queue := [][]int{{}}
	for len(queue) > 0 {
		path := queue[0]
		queue = queue[1:]
		if len(path) >= maxDepth {
			continue
		}
		for _, ev := range events {
			// Rebuild the fixture by replaying the path deterministically.
			fx := p0mNewSyncFixture(t)
			ok := true
			for _, pe := range path {
				prev := p0mSyncSnapOf(fx)
				if !p0mSyncApply(t, fx, pe) {
					t.Fatalf("replay path=%v: event %s not applicable", path, p0mSyncEventNames[pe])
				}
				p0mSyncAssertAfter(t, fx, prev, pe)
			}
			before := p0mSyncSnapOf(fx)
			if !p0mSyncApply(t, fx, ev) {
				ok = false
			}
			if !ok {
				continue
			}
			p0mSyncAssertAfter(t, fx, before, ev)
			transitions++
			sig := p0mSyncSignature(t, fx)
			if visited[sig] {
				continue
			}
			visited[sig] = true
			states++
			child := append(append([]int(nil), path...), ev)
			if len(child) < maxDepth {
				queue = append(queue, child)
			}
		}
	}
	t.Logf("p0m sync state model: uniqueStates=%d uniqueSequences=%d transitions=%d maxDepth=%d events=%d",
		states, states-1, transitions, maxDepth, len(events))
	if states <= 1 {
		t.Fatal("sync state model explored no transitions")
	}
}

// ---------------------------------------------------------------------------
// Async waiter state machine explorer
// ---------------------------------------------------------------------------

const (
	p0mWaiterAdd = iota
	p0mWaiterGrant
	p0mWaiterPop
	p0mWaiterFinish
	p0mWaiterCancelWaiting
	p0mWaiterTimeoutWaiting
	p0mWaiterCancelGranted
	p0mWaiterCancelClosed
	p0mWaiterCloseWaiters
	p0mWaiterFail
	p0mWaiterEventCount
)

var p0mWaiterEventNames = [p0mWaiterEventCount]string{
	"add-waiter", "grant", "pop", "finish",
	"cancel-waiting", "timeout-waiting", "cancel-granted", "cancel-closed",
	"close-waiters", "fail",
}

const p0mWaiterCount = 2

type p0mWaiterFixture struct {
	q        *sendQueue
	c        *ClientConnect
	waiters  [p0mWaiterCount]*asyncWaiter
	leases   [p0mWaiterCount]*clientstate.PayloadLease
	releases [p0mWaiterCount]int
	nextAdd  int
	added    [p0mWaiterCount]bool
}

func p0mNewWaiterFixture(t *testing.T) *p0mWaiterFixture {
	t.Helper()
	fx := &p0mWaiterFixture{
		q: newSendQueue(SendQueueConfig{
			Enabled:        true,
			Size:           2,
			MaxQueuedBytes: 2,
			FullPolicy:     SendFullPolicyWait,
			MaxWaiters:     2,
			MaxWaiterBytes: 3,
		}),
		c: &ClientConnect{},
	}
	for i := 0; i < p0mWaiterCount; i++ {
		idx := i
		fx.leases[i] = clientstate.NewPayloadLease(func() { fx.releases[idx]++ })
		size := int64(2)
		if i == 1 {
			size = 1
		}
		fx.waiters[i] = &asyncWaiter{
			bytes: size,
			state: waiterStateWaiting,
			done:  make(chan struct{}),
		}
	}
	return fx
}

type p0mWaiterSnap struct {
	nextAdd       int
	added         [p0mWaiterCount]bool
	states        [p0mWaiterCount]uint8
	errNil        [p0mWaiterCount]bool
	frameCleared  [p0mWaiterCount]bool
	frameLeaseIs  [p0mWaiterCount]bool
	frameSize     [p0mWaiterCount]int64
	doneClosed    [p0mWaiterCount]bool
	leaseStates   [p0mWaiterCount]clientstate.LeaseState
	releases      [p0mWaiterCount]int
	count         int
	inFlightCount int
	waiterCount   int
	waiterBytes   int64
	queuedBytes   int64
	inFlightBytes int64
	written       uint64
	closedFrames  uint64
	rejected      uint64
	waitTimeouts  uint64
	ringSig       string
	inFlightLease *clientstate.PayloadLease
	ringLeases    []*clientstate.PayloadLease
}

func p0mWaiterSnapOf(fx *p0mWaiterFixture) p0mWaiterSnap {
	q := fx.q
	q.mu.Lock()
	s := p0mWaiterSnap{
		nextAdd:       fx.nextAdd,
		added:         fx.added,
		count:         q.count,
		inFlightCount: q.inFlightCount,
		waiterCount:   q.waiterCount,
		waiterBytes:   q.waiterBytes,
		queuedBytes:   q.queuedBytes,
		inFlightBytes: q.inFlightBytes,
		written:       q.written,
		closedFrames:  q.closedFrames,
		rejected:      q.rejected,
		waitTimeouts:  q.waitTimeouts,
		inFlightLease: q.inFlightLease,
	}
	var ring strings.Builder
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		s.ringLeases = append(s.ringLeases, fr.lease)
		fmt.Fprintf(&ring, "[k=%d/s=%d/l=%t/o=%t]", fr.kind, fr.size, fr.lease != nil, fr.op != nil)
	}
	s.ringSig = ring.String()
	for i, w := range fx.waiters {
		s.states[i] = w.state
		s.errNil[i] = w.err == nil
		s.frameCleared[i] = w.prev == nil && w.next == nil &&
			w.frame.lease == nil && w.frame.op == nil && len(w.frame.data) == 0
		s.frameLeaseIs[i] = w.frame.lease == fx.leases[i]
		s.frameSize[i] = w.frame.size
		s.doneClosed[i] = p0mChanClosed(w.done)
	}
	q.mu.Unlock()
	for i := range fx.leases {
		s.leaseStates[i] = fx.leases[i].State()
		s.releases[i] = fx.releases[i]
	}
	return s
}

func p0mWaiterSignature(s p0mWaiterSnap) string {
	return fmt.Sprintf("add=%d/%t st=%v errNil=%v clr=%v fl=%v dc=%v ls=%v rel=%v q=%d/%d/%d/%d/%d wr=%d cf=%d rej=%d to=%d ring=%s",
		s.nextAdd, s.added, s.states, s.errNil, s.frameCleared, s.frameLeaseIs, s.doneClosed,
		s.leaseStates, s.releases,
		s.count, s.inFlightCount, s.waiterCount, s.waiterBytes, s.queuedBytes,
		s.written, s.closedFrames, s.rejected, s.waitTimeouts, s.ringSig)
}

func p0mWaiterLeaseRefIndex(fx *p0mWaiterFixture, lease *clientstate.PayloadLease) int {
	for i := range fx.leases {
		if fx.leases[i] == lease {
			return i
		}
	}
	return -1
}

func p0mWaiterApply(t *testing.T, fx *p0mWaiterFixture, event int) bool {
	t.Helper()
	q := fx.q
	switch event {
	case p0mWaiterAdd:
		if fx.nextAdd >= p0mWaiterCount {
			return false
		}
		i := fx.nextAdd
		w := fx.waiters[i]
		q.mu.Lock()
		if q.waiterCount >= q.maxWaiters || q.waiterBytes+w.bytes > q.maxWaiterBytes {
			q.rejected++
			q.mu.Unlock()
			fx.nextAdd++
			return true
		}
		if w.state != waiterStateWaiting {
			q.mu.Unlock()
			t.Fatalf("add-waiter: waiter %d already transitioned to %d", i, w.state)
		}
		if !fx.leases[i].Enqueue() {
			q.mu.Unlock()
			t.Fatalf("add-waiter: lease %d Enqueue failed", i)
		}
		data := make([]byte, int(w.bytes))
		w.frame = asyncFrame{
			kind:        asyncFrameData,
			messageType: 1,
			data:        data,
			size:        w.bytes,
			lease:       fx.leases[i],
		}
		q.appendWaiterLocked(w)
		q.mu.Unlock()
		fx.added[i] = true
		fx.nextAdd++
		return true

	case p0mWaiterGrant:
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		q.grantWaitersLocked()
		q.mu.Unlock()
		return true

	case p0mWaiterPop:
		q.mu.Lock()
		if q.inFlightCount != 0 || q.count == 0 {
			q.mu.Unlock()
			return false
		}
		_ = q.popFrameLocked()
		q.mu.Unlock()
		return true

	case p0mWaiterFinish:
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease == nil {
			t.Fatalf("finish: in-flight frame has nil lease")
		}
		if !lease.StartWrite() {
			t.Fatalf("finish: lease StartWrite failed in state=%d", lease.State())
		}
		if !lease.WriteDone(nil) {
			t.Fatalf("finish: lease WriteDone failed in state=%d", lease.State())
		}
		if !lease.Release() {
			t.Fatalf("finish: lease Release failed in state=%d", lease.State())
		}
		q.mu.Lock()
		q.finishInFlightLocked()
		q.mu.Unlock()
		return true

	case p0mWaiterCancelWaiting:
		q.mu.Lock()
		w := q.waitersHead
		q.mu.Unlock()
		if w == nil {
			return false
		}
		if err := q.cancelWaiter(w, context.Canceled, false); err != context.Canceled {
			t.Fatalf("cancel-waiting: err=%v, want exact context.Canceled", err)
		}
		return true

	case p0mWaiterTimeoutWaiting:
		q.mu.Lock()
		w := q.waitersTail
		before := q.waitTimeouts
		q.mu.Unlock()
		if w == nil {
			return false
		}
		if err := q.cancelWaiter(w, ws.ErrSendWaitTimeout, true); err != ws.ErrSendWaitTimeout {
			t.Fatalf("timeout-waiting: err=%v, want exact ErrSendWaitTimeout", err)
		}
		q.mu.Lock()
		after := q.waitTimeouts
		q.mu.Unlock()
		if after != before+1 {
			t.Fatalf("timeout-waiting: waitTimeouts before=%d after=%d", before, after)
		}
		return true

	case p0mWaiterCancelGranted:
		q.mu.Lock()
		idx := -1
		for i := 0; i < p0mWaiterCount; i++ {
			if fx.added[i] && fx.waiters[i].state == waiterStateGranted {
				idx = i
				break
			}
		}
		if idx < 0 {
			q.mu.Unlock()
			return false
		}
		w := fx.waiters[idx]
		beforeCount, beforeQueued := q.count, q.queuedBytes
		beforeWC, beforeWB := q.waiterCount, q.waiterBytes
		beforeTO := q.waitTimeouts
		q.mu.Unlock()
		beforeLeaseState := fx.leases[idx].State()
		beforeRel := fx.releases[idx]
		if err := q.cancelWaiter(w, context.Canceled, false); err != nil {
			t.Fatalf("cancel-granted: err=%v, want nil", err)
		}
		q.mu.Lock()
		afterCount, afterQueued := q.count, q.queuedBytes
		afterWC, afterWB := q.waiterCount, q.waiterBytes
		afterTO := q.waitTimeouts
		state := w.state
		wErr := w.err
		q.mu.Unlock()
		if state != waiterStateGranted {
			t.Fatalf("cancel-granted: state changed to %d", state)
		}
		if wErr != nil {
			t.Fatalf("cancel-granted: err changed to %v", wErr)
		}
		if afterCount != beforeCount || afterQueued != beforeQueued ||
			afterWC != beforeWC || afterWB != beforeWB || afterTO != beforeTO {
			t.Fatalf("cancel-granted withdrew/mutated frame or budget: count=%d/%d queued=%d/%d waiters=%d/%d/%d/%d to=%d/%d",
				beforeCount, afterCount, beforeQueued, afterQueued, beforeWC, afterWC, beforeWB, afterWB, beforeTO, afterTO)
		}
		if fx.leases[idx].State() != beforeLeaseState || fx.releases[idx] != beforeRel {
			t.Fatalf("cancel-granted mutated lease: state=%d->%d releases=%d->%d",
				beforeLeaseState, fx.leases[idx].State(), beforeRel, fx.releases[idx])
		}
		if !p0mChanClosed(w.done) {
			t.Fatalf("cancel-granted: granted waiter done channel closed state lost")
		}
		return true

	case p0mWaiterCancelClosed:
		q.mu.Lock()
		idx := -1
		for i := 0; i < p0mWaiterCount; i++ {
			if fx.added[i] && fx.waiters[i].state == waiterStateClosed {
				idx = i
				break
			}
		}
		if idx < 0 {
			q.mu.Unlock()
			return false
		}
		w := fx.waiters[idx]
		wantErr := w.err
		q.mu.Unlock()
		if wantErr == nil {
			t.Fatalf("cancel-closed: closed waiter has nil error")
		}
		if err := q.cancelWaiter(w, context.Canceled, true); err != wantErr {
			t.Fatalf("cancel-closed: err=%v, want recorded %v", err, wantErr)
		}
		if w.state != waiterStateClosed || w.err != wantErr {
			t.Fatalf("cancel-closed: mutated closed waiter state=%d err=%v", w.state, w.err)
		}
		return true

	case p0mWaiterCloseWaiters:
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		leases := q.closeWaitersLocked(p0mClosureErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		return true

	case p0mWaiterFail:
		q.mu.Lock()
		if q.count == 0 && q.inFlightCount == 0 && q.waiterCount == 0 {
			q.mu.Unlock()
			return false
		}
		waiters, leases := q.failLockedWithError(p0mFailErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		signalAsyncWaiters(waiters, p0mFailErr)
		return true
	}
	t.Fatalf("unknown waiter event %d", event)
	return false
}

func p0mWaiterTransitionOK(from, to uint8) bool {
	switch from {
	case waiterStateWaiting:
		return to == waiterStateWaiting || to == waiterStateGranted || to == waiterStateCanceled || to == waiterStateClosed
	case waiterStateGranted:
		return to == waiterStateGranted
	case waiterStateCanceled:
		return to == waiterStateCanceled
	case waiterStateClosed:
		return to == waiterStateClosed
	default:
		return false
	}
}

func p0mWaiterAssertAfter(t *testing.T, fx *p0mWaiterFixture, before p0mWaiterSnap, event int) {
	t.Helper()
	label := fmt.Sprintf("waiter event %s", p0mWaiterEventNames[event])
	_ = p0mSnapshotQueue(t, fx.q, label)
	after := p0mWaiterSnapOf(fx)

	// Single-transition waiter state machine.
	for i := 0; i < p0mWaiterCount; i++ {
		if !p0mWaiterTransitionOK(before.states[i], after.states[i]) {
			t.Fatalf("%s: waiter %d illegal transition %d -> %d", label, i, before.states[i], after.states[i])
		}
		if before.leaseStates[i] == clientstate.LeaseReleased && after.leaseStates[i] != clientstate.LeaseReleased {
			t.Fatalf("%s: waiter %d released lease changed state %d -> %d",
				label, i, before.leaseStates[i], after.leaseStates[i])
		}
		if after.releases[i] > 1 || after.releases[i] < before.releases[i] {
			t.Fatalf("%s: waiter %d release count invalid %d -> %d", label, i, before.releases[i], after.releases[i])
		}
		if after.leaseStates[i] == clientstate.LeaseReleased {
			if after.releases[i] != 1 {
				t.Fatalf("%s: waiter %d lease released callback=%d want 1", label, i, after.releases[i])
			}
		} else if after.releases[i] != 0 {
			t.Fatalf("%s: waiter %d release callback=%d while lease state=%d", label, i, after.releases[i], after.leaseStates[i])
		}
		switch after.leaseStates[i] {
		case clientstate.LeaseOwned, clientstate.LeaseQueued, clientstate.LeaseReleased:
		default:
			t.Fatalf("%s: waiter %d lease left in non-quiescent state=%d", label, i, after.leaseStates[i])
		}
	}

	// Waiter shape and reference invariants.
	leaseRefs := [p0mWaiterCount]int{}
	for i := 0; i < p0mWaiterCount; i++ {
		st := after.states[i]
		switch st {
		case waiterStateWaiting:
			if after.doneClosed[i] {
				t.Fatalf("%s: awaiting waiter %d done channel closed", label, i)
			}
			if after.added[i] {
				if !after.frameLeaseIs[i] || after.frameSize[i] != fx.waiters[i].bytes {
					t.Fatalf("%s: waiting waiter %d frame mismatch size=%d bytes=%d",
						label, i, after.frameSize[i], fx.waiters[i].bytes)
				}
				leaseRefs[i]++
				if after.leaseStates[i] != clientstate.LeaseQueued {
					t.Fatalf("%s: waiting waiter %d lease state=%d want queued", label, i, after.leaseStates[i])
				}
			} else {
				if !after.frameCleared[i] || after.leaseStates[i] != clientstate.LeaseOwned {
					t.Fatalf("%s: unadded waiter %d has residual frame/lease state=%d",
						label, i, after.leaseStates[i])
				}
			}
		case waiterStateGranted:
			if !after.doneClosed[i] || !after.errNil[i] || !after.frameCleared[i] {
				t.Fatalf("%s: granted waiter %d shape invalid done=%t errNil=%t cleared=%t",
					label, i, after.doneClosed[i], after.errNil[i], after.frameCleared[i])
			}
		case waiterStateCanceled:
			// Production cancelWaiter clears the frame/budget and closes done but
			// does not persist the cancellation error on the waiter.
			if !after.doneClosed[i] || !after.frameCleared[i] {
				t.Fatalf("%s: canceled waiter %d shape invalid done=%t cleared=%t",
					label, i, after.doneClosed[i], after.frameCleared[i])
			}
		case waiterStateClosed:
			if !after.doneClosed[i] || after.errNil[i] || !after.frameCleared[i] {
				t.Fatalf("%s: closed waiter %d shape invalid done=%t errNil=%t cleared=%t",
					label, i, after.doneClosed[i], after.errNil[i], after.frameCleared[i])
			}
		default:
			t.Fatalf("%s: waiter %d unknown state %d", label, i, st)
		}
	}
	for _, lease := range after.ringLeases {
		if idx := p0mWaiterLeaseRefIndex(fx, lease); idx >= 0 {
			leaseRefs[idx]++
		}
	}
	if idx := p0mWaiterLeaseRefIndex(fx, after.inFlightLease); idx >= 0 {
		leaseRefs[idx]++
	}
	for i := 0; i < p0mWaiterCount; i++ {
		state := after.leaseStates[i]
		if state == clientstate.LeaseQueued && leaseRefs[i] != 1 {
			t.Fatalf("%s: queued lease %d has %d refs, want 1", label, i, leaseRefs[i])
		}
		if (state == clientstate.LeaseOwned || state == clientstate.LeaseReleased) && leaseRefs[i] != 0 {
			t.Fatalf("%s: non-queued lease %d state=%d still referenced %d times",
				label, i, state, leaseRefs[i])
		}
	}

	// Terminal drain: every introduced lease is released exactly once.
	if after.count == 0 && after.inFlightCount == 0 && after.waiterCount == 0 {
		for i := 0; i < p0mWaiterCount; i++ {
			if after.added[i] {
				if after.leaseStates[i] != clientstate.LeaseReleased || after.releases[i] != 1 {
					t.Fatalf("%s: terminal drain added waiter %d lease state=%d releases=%d",
						label, i, after.leaseStates[i], after.releases[i])
				}
			}
		}
	}

	// Monotonic counters.
	if after.written < before.written || after.closedFrames < before.closedFrames ||
		after.rejected < before.rejected || after.waitTimeouts < before.waitTimeouts {
		t.Fatalf("%s: monotonic queue counters regressed", label)
	}
}

func TestP0StateModelWaiterExhaustive(t *testing.T) {
	const maxDepth = 6
	events := make([]int, p0mWaiterEventCount)
	for i := range events {
		events[i] = i
	}

	visited := make(map[string]bool)
	states := 1
	transitions := 0

	root := p0mNewWaiterFixture(t)
	_ = p0mSnapshotQueue(t, root.q, "waiter root")
	visited[p0mWaiterSignature(p0mWaiterSnapOf(root))] = true

	queue := [][]int{{}}
	for len(queue) > 0 {
		path := queue[0]
		queue = queue[1:]
		if len(path) >= maxDepth {
			continue
		}
		for _, ev := range events {
			fx := p0mNewWaiterFixture(t)
			for _, pe := range path {
				prev := p0mWaiterSnapOf(fx)
				if !p0mWaiterApply(t, fx, pe) {
					t.Fatalf("replay path=%v: event %s not applicable", path, p0mWaiterEventNames[pe])
				}
				p0mWaiterAssertAfter(t, fx, prev, pe)
			}
			before := p0mWaiterSnapOf(fx)
			if !p0mWaiterApply(t, fx, ev) {
				continue
			}
			p0mWaiterAssertAfter(t, fx, before, ev)
			transitions++
			sig := p0mWaiterSignature(p0mWaiterSnapOf(fx))
			if visited[sig] {
				continue
			}
			visited[sig] = true
			states++
			child := append(append([]int(nil), path...), ev)
			if len(child) < maxDepth {
				queue = append(queue, child)
			}
		}
	}
	t.Logf("p0m waiter state model: uniqueStates=%d uniqueSequences=%d transitions=%d maxDepth=%d events=%d",
		states, states-1, transitions, maxDepth, len(events))
	if states <= 1 {
		t.Fatal("waiter state model explored no transitions")
	}
}
