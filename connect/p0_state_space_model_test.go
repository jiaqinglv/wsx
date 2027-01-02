package connect

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// P0 state-space closure models. Unlike the bounded sequence tests in
// p0_state_machine_model_test.go, these explorers deduplicate canonical states
// and explore the reachable transition graph to closure (no artificial depth
// cap) with a high safety cap so that any future unbounded-growth regression
// fails loudly.
const p0ssStateSafetyCap = 200000

const p0ssWaiterSlots = 2

var (
	p0ssClosureErr = errors.New("p0ss waiter closure")
	p0ssFailErr    = errors.New("p0ss queue failure")
	p0ssWriteErr   = errors.New("p0ss write failure")
	p0ssCancelErr  = errors.New("p0ss cancel")
)

func p0ssChanClosed(ch <-chan struct{}) bool {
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

func p0ssChanLen(ch chan error) int {
	if ch == nil {
		return 0
	}
	return len(ch)
}

type p0ssFixture struct {
	q *sendQueue
	c *ClientConnect

	// Fixed object identities.
	op    *syncOp
	lease *clientstate.PayloadLease

	// Two explicit waiter slots with independent leases.
	waiters  [p0ssWaiterSlots]*asyncWaiter
	wleases  [p0ssWaiterSlots]*clientstate.PayloadLease
	releases [1 + p0ssWaiterSlots]int
	added    [p0ssWaiterSlots]bool
	nextAdd  int

	// Bookkeeping for immutable input object usage so the graph stays finite.
	opSubmitted   bool
	opSubmittedAs int // 0 none, 1 direct, 2 wait
	resultSends   int
	resultReads   int
}

func p0ssNewFixture() *p0ssFixture {
	fx := &p0ssFixture{
		q: newSendQueue(SendQueueConfig{
			Enabled:        true,
			Size:           2,
			MaxQueuedBytes: 4,
			FullPolicy:     SendFullPolicyWait,
			MaxWaiters:     2,
			MaxWaiterBytes: 4,
		}),
		c:  &ClientConnect{},
		op: &syncOp{state: syncOpQueued, result: make(chan error, 1)},
	}
	fx.lease = clientstate.NewPayloadLease(func() { fx.releases[0]++ })
	for i := 0; i < p0ssWaiterSlots; i++ {
		idx := i
		fx.wleases[i] = clientstate.NewPayloadLease(func() { fx.releases[1+idx]++ })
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

func p0ssLeaseIndex(fx *p0ssFixture, l *clientstate.PayloadLease) int {
	if l == nil {
		return -1
	}
	if l == fx.lease {
		return 0
	}
	for i := range fx.wleases {
		if l == fx.wleases[i] {
			return 1 + i
		}
	}
	return -2
}

func p0ssOpIndex(fx *p0ssFixture, op *syncOp) int {
	if op == nil {
		return -1
	}
	if op == fx.op {
		return 0
	}
	return -2
}

func p0ssRingSig(fx *p0ssFixture) string {
	q := fx.q
	var b strings.Builder
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		opState := -1
		if fr.op != nil {
			opState = int(fr.op.state)
		}
		fmt.Fprintf(&b, "[k=%d/mt=%d/s=%d/d=%d/li=%d/oi=%d/ois=%d/auth=%t]",
			fr.kind, fr.messageType, fr.size, len(fr.data),
			p0ssLeaseIndex(fx, fr.lease), p0ssOpIndex(fx, fr.op), opState, fr.authDone != nil)
	}
	return b.String()
}

// p0ssCanonicalKey captures the complete observable production state for
// canonical deduplication. Monotonic counters are included because they are
// part of the queue contract; they stay bounded because every frame/waiter
// source is submitted at most once.
func p0ssCanonicalKey(fx *p0ssFixture) string {
	q := fx.q
	q.mu.Lock()
	defer q.mu.Unlock()

	var b strings.Builder
	fmt.Fprintf(&b, "q:cnt=%d/head=%d/qb=%d/if=%d/%d/k=%d/li=%d/oi=%d/ia=%t/wc=%d/wb=%d/wh=%t/wt=%t",
		q.count, q.head, q.queuedBytes,
		q.inFlightCount, q.inFlightBytes, q.inFlightKind,
		p0ssLeaseIndex(fx, q.inFlightLease), p0ssOpIndex(fx, q.inFlightOp),
		q.inFlightAuth != nil,
		q.waiterCount, q.waiterBytes, q.waitersHead != nil, q.waitersTail != nil)
	fmt.Fprintf(&b, "/flags=started:%t,closing:%t,authPend:%t,hbPend:%t,fatal:%t,drain:%t,lastDrop=%d",
		q.started, q.closing, q.authPending, q.hbPending,
		q.fatalErr != nil, q.drainErr != nil, q.lastDropped)
	fmt.Fprintf(&b, "/ctr=enq=%d,wr=%d,rej=%d,to=%d,cf=%d/hb=%d/%d",
		q.enqueued, q.written, q.rejected, q.waitTimeouts, q.closedFrames,
		len(q.hbWaiters), len(q.inFlightHB))
	fmt.Fprintf(&b, "/ring=%s", p0ssRingSig(fx))

	// Waiter list in FIFO order with state/error/done/frame shape.
	fmt.Fprintf(&b, "/wl=")
	for w := q.waitersHead; w != nil; w = w.next {
		slot := -1
		for i := range fx.waiters {
			if fx.waiters[i] == w {
				slot = i
				break
			}
		}
		fmt.Fprintf(&b, "[slot=%d/st=%d/err=%t/bytes=%d/fs=%d/li=%d/oi=%d/dc=%t]",
			slot, w.state, w.err != nil, w.bytes, w.frame.size,
			p0ssLeaseIndex(fx, w.frame.lease), p0ssOpIndex(fx, w.frame.op),
			p0ssChanClosed(w.done))
	}

	for i, w := range fx.waiters {
		fmt.Fprintf(&b, "/w%d=st:%d,err:%t,dc:%t,clr:%t,li:%d,fs:%d,added:%t",
			i, w.state, w.err != nil, p0ssChanClosed(w.done),
			w.prev == nil && w.next == nil && w.frame.lease == nil && w.frame.op == nil && len(w.frame.data) == 0,
			p0ssLeaseIndex(fx, w.frame.lease), w.frame.size, fx.added[i])
	}
	fmt.Fprintf(&b, "/wlstates=")
	for i := range fx.wleases {
		fmt.Fprintf(&b, "%d/%d,", fx.wleases[i].State(), fx.releases[1+i])
	}
	fmt.Fprintf(&b, "/op=st:%d,res:%d,sent:%d,read:%d,ls:%d,rel:%d,sub:%t/%d,nextAdd:%d",
		fx.op.state, p0ssChanLen(fx.op.result), fx.resultSends, fx.resultReads,
		fx.lease.State(), fx.releases[0], fx.opSubmitted, fx.opSubmittedAs, fx.nextAdd)
	return b.String()
}

// p0ssExtractState parses a "st:<N>" marker following prefix in a canonical key.
func p0ssExtractState(key, prefix string) int {
	p := strings.Index(key, prefix)
	if p < 0 {
		return -1
	}
	p += len(prefix)
	end := p
	for end < len(key) && key[end] >= '0' && key[end] <= '9' {
		end++
	}
	if end == p {
		return -1
	}
	n := 0
	for i := p; i < end; i++ {
		n = n*10 + int(key[i]-'0')
	}
	return n
}

func p0ssWaiterStateFromKey(key string, idx int) int {
	return p0ssExtractState(key, fmt.Sprintf("/w%d=st:", idx))
}

func p0ssOpStateFromKey(key string) int {
	return p0ssExtractState(key, "/op=st:")
}

// p0ssCheckInvariants validates structural and behavioral invariants after every
// transition.
func p0ssCheckInvariants(t *testing.T, fx *p0ssFixture, before, after, event string) {
	t.Helper()
	q := fx.q
	q.mu.Lock()
	if q.count < 0 || q.count > q.size || q.inFlightCount < 0 || q.inFlightCount > 1 ||
		q.count+q.inFlightCount > q.size {
		q.mu.Unlock()
		t.Fatalf("%s: capacity invariant violated count=%d inFlight=%d size=%d",
			event, q.count, q.inFlightCount, q.size)
	}
	if q.queuedBytes < 0 || q.inFlightBytes < 0 || q.queuedBytes+q.inFlightBytes > q.maxQueuedBytes {
		q.mu.Unlock()
		t.Fatalf("%s: byte budget invariant violated queued=%d inFlight=%d max=%d",
			event, q.queuedBytes, q.inFlightBytes, q.maxQueuedBytes)
	}
	if q.waiterCount < 0 || q.waiterCount > q.maxWaiters || q.waiterBytes < 0 || q.waiterBytes > q.maxWaiterBytes {
		q.mu.Unlock()
		t.Fatalf("%s: waiter budget invariant violated count=%d max=%d bytes=%d maxBytes=%d",
			event, q.waiterCount, q.maxWaiters, q.waiterBytes, q.maxWaiterBytes)
	}
	var ringBytes int64
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		if fr.size < 0 || fr.size > q.maxQueuedBytes {
			q.mu.Unlock()
			t.Fatalf("%s: ring frame size out of bounds: %d", event, fr.size)
		}
		ringBytes += fr.size
	}
	if ringBytes != q.queuedBytes {
		q.mu.Unlock()
		t.Fatalf("%s: ring bytes=%d != queuedBytes=%d", event, ringBytes, q.queuedBytes)
	}
	if q.inFlightCount == 0 &&
		(q.inFlightBytes != 0 || q.inFlightLease != nil || q.inFlightOp != nil ||
			q.inFlightAuth != nil || q.inFlightKind != asyncFrameData) {
		q.mu.Unlock()
		t.Fatalf("%s: empty in-flight has residual fields", event)
	}
	if q.waiterCount == 0 && (q.waitersHead != nil || q.waitersTail != nil || q.waiterBytes != 0) {
		q.mu.Unlock()
		t.Fatalf("%s: empty waiter list has residual state", event)
	}
	listCount := 0
	var listBytes int64
	seen := make(map[*asyncWaiter]bool)
	for w := q.waitersHead; w != nil; w = w.next {
		if seen[w] {
			q.mu.Unlock()
			t.Fatalf("%s: cycle in waiter list", event)
		}
		seen[w] = true
		if w.state != waiterStateWaiting {
			q.mu.Unlock()
			t.Fatalf("%s: waiter in list has state=%d, want waiting", event, w.state)
		}
		if p0ssChanClosed(w.done) {
			q.mu.Unlock()
			t.Fatalf("%s: waiting waiter has closed done", event)
		}
		listCount++
		listBytes += w.bytes
	}
	if listCount != q.waiterCount || listBytes != q.waiterBytes {
		q.mu.Unlock()
		t.Fatalf("%s: waiter accounting list=%d/%d fields=%d/%d",
			event, listCount, listBytes, q.waiterCount, q.waiterBytes)
	}
	if cap(fx.op.result) != 1 {
		q.mu.Unlock()
		t.Fatalf("%s: result channel cap=%d, want 1", event, cap(fx.op.result))
	}
	resLen := len(fx.op.result)
	if resLen < 0 || resLen > 1 {
		q.mu.Unlock()
		t.Fatalf("%s: result channel len=%d out of bounds", event, resLen)
	}
	sent, reads := fx.resultSends, fx.resultReads
	q.mu.Unlock()

	// No duplicate result delivery and exact channel accounting.
	if sent > 1 {
		t.Fatalf("%s: duplicate result settlement sent=%d", event, sent)
	}
	if reads > sent || resLen != sent-reads {
		t.Fatalf("%s: result channel accounting len=%d sent=%d reads=%d", event, resLen, sent, reads)
	}

	// Lease release conservation.
	var leaseStates [1 + p0ssWaiterSlots]clientstate.LeaseState
	var releases [1 + p0ssWaiterSlots]int
	leaseStates[0] = fx.lease.State()
	releases[0] = fx.releases[0]
	for i := range fx.wleases {
		leaseStates[1+i] = fx.wleases[i].State()
		releases[1+i] = fx.releases[1+i]
	}
	for i := range leaseStates {
		if releases[i] > 1 || releases[i] < 0 {
			t.Fatalf("%s: lease %d release count=%d out of bounds", event, i, releases[i])
		}
		if leaseStates[i] == clientstate.LeaseReleased {
			if releases[i] != 1 {
				t.Fatalf("%s: lease %d released with release count=%d", event, i, releases[i])
			}
		} else if releases[i] != 0 {
			t.Fatalf("%s: lease %d release count=%d while state=%d", event, i, releases[i], leaseStates[i])
		}
		switch leaseStates[i] {
		case clientstate.LeaseOwned, clientstate.LeaseQueued, clientstate.LeaseReleased:
		default:
			t.Fatalf("%s: lease %d in non-quiescent state=%d", event, i, leaseStates[i])
		}
	}

	// Op state cannot be resurrected from a terminal state.
	bs := p0ssOpStateFromKey(before)
	as := p0ssOpStateFromKey(after)
	if bs >= 0 && as >= 0 {
		terminal := func(st int) bool { return st == int(syncOpDone) || st == int(syncOpCanceled) }
		if terminal(bs) && !terminal(as) {
			t.Fatalf("%s: op state resurrected %d -> %d", event, bs, as)
		}
		if bs == int(syncOpCanceled) && as == int(syncOpWriting) {
			t.Fatalf("%s: canceled op rewound to writing", event)
		}
	}

	// One-way waiter state transitions (waiting -> granted/canceled/closed;
	// terminal states absorbing).
	for i := 0; i < p0ssWaiterSlots; i++ {
		bs := p0ssWaiterStateFromKey(before, i)
		as := p0ssWaiterStateFromKey(after, i)
		if bs < 0 || as < 0 {
			t.Fatalf("%s: missing waiter %d state in canonical key", event, i)
		}
		ok := false
		switch uint8(bs) {
		case waiterStateWaiting:
			ok = uint8(as) == waiterStateWaiting || uint8(as) == waiterStateGranted ||
				uint8(as) == waiterStateCanceled || uint8(as) == waiterStateClosed
		case waiterStateGranted:
			ok = uint8(as) == waiterStateGranted
		case waiterStateCanceled:
			ok = uint8(as) == waiterStateCanceled
		case waiterStateClosed:
			ok = uint8(as) == waiterStateClosed
		}
		if !ok {
			t.Fatalf("%s: waiter %d illegal transition %d -> %d", event, i, bs, as)
		}
	}

	// Terminal drain must not leave any introduced lease queued.
	q.mu.Lock()
	drained := q.count == 0 && q.inFlightCount == 0 && q.waiterCount == 0
	q.mu.Unlock()
	if drained {
		if leaseStates[0] == clientstate.LeaseQueued {
			t.Fatalf("%s: terminal drain left op lease queued", event)
		}
		for i := range fx.wleases {
			if fx.added[i] && leaseStates[1+i] == clientstate.LeaseQueued {
				t.Fatalf("%s: terminal drain left waiter %d lease queued", event, i)
			}
		}
	}
}

// p0ssApply applies one event directly through production queue/op/waiter code.
// It returns false when the event's preconditions are not met.
func p0ssApply(t *testing.T, fx *p0ssFixture, event string) bool {
	t.Helper()
	q := fx.q
	switch event {

	case "enqueue-op-direct":
		if fx.opSubmitted {
			return false
		}
		fx.opSubmitted = true
		fx.opSubmittedAs = 1
		if !fx.lease.Enqueue() {
			t.Fatalf("enqueue-op-direct: lease.Enqueue failed")
		}
		frame := asyncFrame{
			kind: asyncFrameData, messageType: 1, data: []byte("ab"), size: 2,
			lease: fx.lease, op: fx.op,
		}
		q.mu.Lock()
		err := q.enqueueFrameLocked(frame, false)
		if err != nil {
			q.rejected++
		} else {
			q.enqueued++
		}
		q.mu.Unlock()
		if err != nil {
			abortConnectLease(fx.lease)
		}
		return true

	case "enqueue-op-wait":
		if fx.opSubmitted {
			return false
		}
		fx.opSubmitted = true
		fx.opSubmittedAs = 2
		if !fx.lease.Enqueue() {
			t.Fatalf("enqueue-op-wait: lease.Enqueue failed")
		}
		frame := asyncFrame{
			kind: asyncFrameData, messageType: 1, data: []byte("ab"), size: 2,
			lease: fx.lease, op: fx.op,
		}
		q.mu.Lock()
		_, err := q.enqueueDataWaitLocked(frame)
		q.mu.Unlock()
		if err != nil {
			abortConnectLease(fx.lease)
		}
		return true

	case "enqueue-waiter-slot":
		if fx.nextAdd >= p0ssWaiterSlots {
			return false
		}
		i := fx.nextAdd
		w := fx.waiters[i]
		fx.nextAdd++
		q.mu.Lock()
		if q.waiterCount >= q.maxWaiters || q.waiterBytes+w.bytes > q.maxWaiterBytes {
			q.rejected++
			q.mu.Unlock()
			return true
		}
		if w.state != waiterStateWaiting || fx.added[i] {
			q.mu.Unlock()
			t.Fatalf("enqueue-waiter-slot: waiter %d bad state %d", i, w.state)
		}
		if !fx.wleases[i].Enqueue() {
			q.mu.Unlock()
			t.Fatalf("enqueue-waiter-slot: lease %d Enqueue failed", i)
		}
		w.frame = asyncFrame{
			kind: asyncFrameData, messageType: 1, data: make([]byte, int(w.bytes)),
			size: w.bytes, lease: fx.wleases[i],
		}
		q.appendWaiterLocked(w)
		fx.added[i] = true
		q.mu.Unlock()
		return true

	case "pop":
		q.mu.Lock()
		if q.inFlightCount != 0 || q.count == 0 {
			q.mu.Unlock()
			return false
		}
		head := q.ring[q.head]
		_ = q.popFrameLocked()
		q.mu.Unlock()
		if head.op != nil && head.op.state == syncOpCanceled {
			// Worker skip path for canceled queued op.
			q.mu.Lock()
			q.clearInFlightLocked()
			q.grantWaitersLocked()
			q.mu.Unlock()
			abortConnectLease(head.lease)
		}
		return true

	case "write-success":
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("write-success: StartWrite failed state=%d", lease.State())
			}
			if !lease.WriteDone(nil) {
				t.Fatalf("write-success: WriteDone failed state=%d", lease.State())
			}
			if !lease.Release() {
				t.Fatalf("write-success: Release failed state=%d", lease.State())
			}
		}
		q.mu.Lock()
		op := q.inFlightOp
		q.finishInFlightLocked()
		if op != nil && op.state != syncOpCanceled && op.state != syncOpDone {
			op.state = syncOpDone
			if op.result != nil {
				if len(op.result) != 0 {
					q.mu.Unlock()
					t.Fatalf("write-success: result already full (duplicate delivery)")
				}
				op.result <- nil
				fx.resultSends++
			}
		}
		q.mu.Unlock()
		return true

	case "write-fail":
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("write-fail: StartWrite failed state=%d", lease.State())
			}
			if !lease.WriteDone(p0ssWriteErr) {
				t.Fatalf("write-fail: WriteDone failed state=%d", lease.State())
			}
			if !lease.Release() {
				t.Fatalf("write-fail: Release failed state=%d", lease.State())
			}
		}
		q.mu.Lock()
		waiters, leases := q.failLockedWithError(p0ssWriteErr)
		settled := 0
		for _, ch := range waiters {
			if ch == fx.op.result {
				settled++
			}
		}
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		signalAsyncWaiters(waiters, p0ssWriteErr)
		fx.resultSends += settled
		return true

	case "cancel-op":
		if !fx.opSubmitted {
			return false
		}
		beforeLen := len(fx.op.result)
		err := cancelSyncOp(q, fx.op, p0ssCancelErr)
		afterLen := len(fx.op.result)
		if afterLen < beforeLen {
			fx.resultReads++
		}
		_ = err
		return true

	case "grant-waiters":
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		q.grantWaitersLocked()
		q.mu.Unlock()
		return true

	case "cancel-waiting-head":
		q.mu.Lock()
		w := q.waitersHead
		q.mu.Unlock()
		if w == nil {
			return false
		}
		if err := q.cancelWaiter(w, p0ssCancelErr, false); err != p0ssCancelErr {
			t.Fatalf("cancel-waiting-head: err=%v", err)
		}
		return true

	case "timeout-waiting-tail":
		q.mu.Lock()
		w := q.waitersTail
		q.mu.Unlock()
		if w == nil {
			return false
		}
		if err := q.cancelWaiter(w, ws.ErrSendWaitTimeout, true); err != ws.ErrSendWaitTimeout {
			t.Fatalf("timeout-waiting-tail: err=%v", err)
		}
		return true

	case "cancel-granted":
		q.mu.Lock()
		idx := -1
		for i := 0; i < p0ssWaiterSlots; i++ {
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
		q.mu.Unlock()
		if err := q.cancelWaiter(w, p0ssCancelErr, false); err != nil {
			t.Fatalf("cancel-granted: err=%v", err)
		}
		return true

	case "cancel-closed":
		q.mu.Lock()
		idx := -1
		for i := 0; i < p0ssWaiterSlots; i++ {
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
		want := w.err
		q.mu.Unlock()
		if err := q.cancelWaiter(w, p0ssCancelErr, true); err != want {
			t.Fatalf("cancel-closed: err=%v want=%v", err, want)
		}
		return true

	case "close-waiters":
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		leases := q.closeWaitersLocked(p0ssClosureErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		return true

	case "queue-close":
		q.mu.Lock()
		if q.closing {
			q.mu.Unlock()
			return false
		}
		q.closing = true
		q.cond.Broadcast()
		q.mu.Unlock()
		return true

	case "queue-fail":
		q.mu.Lock()
		if q.fatalErr != nil || (q.count == 0 && q.inFlightCount == 0 && q.waiterCount == 0) {
			q.mu.Unlock()
			return false
		}
		if q.fatalErr == nil {
			q.fatalErr = p0ssFailErr
		}
		waiters, leases := q.failLockedWithError(p0ssFailErr)
		settled := 0
		for _, ch := range waiters {
			if ch == fx.op.result {
				settled++
			}
		}
		q.cond.Broadcast()
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		signalAsyncWaiters(waiters, p0ssFailErr)
		fx.resultSends += settled
		return true

	case "read-result":
		if p0ssChanLen(fx.op.result) == 0 {
			return false
		}
		select {
		case <-fx.op.result:
			fx.resultReads++
		default:
			return false
		}
		return true
	}
	t.Fatalf("unknown p0ss event %q", event)
	return false
}

func p0ssEventNames() []string {
	return []string{
		"enqueue-op-direct",
		"enqueue-op-wait",
		"enqueue-waiter-slot",
		"pop",
		"write-success",
		"write-fail",
		"cancel-op",
		"grant-waiters",
		"cancel-waiting-head",
		"timeout-waiting-tail",
		"cancel-granted",
		"cancel-closed",
		"close-waiters",
		"queue-close",
		"queue-fail",
		"read-result",
	}
}

func p0ssReplay(t *testing.T, path []string) *p0ssFixture {
	t.Helper()
	fx := p0ssNewFixture()
	for _, ev := range path {
		if !p0ssApply(t, fx, ev) {
			t.Fatalf("replay path=%v: event %q not applicable", path, ev)
		}
	}
	return fx
}

// TestP0StateSpaceClosure performs canonical-state BFS to closure over the
// combined write-engine state machine.
func TestP0StateSpaceClosure(t *testing.T) {
	events := p0ssEventNames()
	visited := make(map[string][]string)
	root := p0ssNewFixture()
	rootKey := p0ssCanonicalKey(root)
	p0ssCheckInvariants(t, root, rootKey, rootKey, "root")
	visited[rootKey] = nil

	type node struct {
		key  string
		path []string
	}
	queue := []node{{key: rootKey}}
	transitions := 0
	transitionsToNew := 0
	attempted := 0
	maxPathLen := 0

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		verify := p0ssReplay(t, cur.path)
		if got := p0ssCanonicalKey(verify); got != cur.key {
			t.Fatalf("replay path=%v produced key mismatch:\n got=%s\nwant=%s",
				cur.path, got, cur.key)
		}
		for _, ev := range events {
			attempted++
			edgeFx := p0ssReplay(t, cur.path)
			before := p0ssCanonicalKey(edgeFx)
			if !p0ssApply(t, edgeFx, ev) {
				continue
			}
			after := p0ssCanonicalKey(edgeFx)
			p0ssCheckInvariants(t, edgeFx, before, after, ev)
			transitions++
			if _, ok := visited[after]; ok {
				continue
			}
			transitionsToNew++
			childPath := append(append([]string(nil), cur.path...), ev)
			if len(childPath) > maxPathLen {
				maxPathLen = len(childPath)
			}
			visited[after] = childPath
			if len(visited)+1 > p0ssStateSafetyCap {
				t.Fatalf("state space exceeded safety cap %d (states=%d)", p0ssStateSafetyCap, len(visited))
			}
			queue = append(queue, node{key: after, path: childPath})
		}
	}

	t.Logf("p0ss closure: states=%d transitions=%d transitionsToNewStates=%d attempted=%d maxDiscoveryPathLen=%d events=%d",
		len(visited), transitions, transitionsToNew, attempted, maxPathLen, len(events))
	if len(visited) <= 1 {
		t.Fatal("p0ss closure explorer visited no transitions")
	}
}

// TestP0StateSpaceReachablePaths asserts key P0 paths are applicable and keep
// invariants while exercising terminal/edge behaviors.
func TestP0StateSpaceReachablePaths(t *testing.T) {
	seqs := [][]string{
		{"enqueue-op-direct", "pop", "write-success", "read-result"},
		{"enqueue-op-direct", "pop", "write-fail"},
		{"enqueue-op-direct", "cancel-op", "pop"},
		{"enqueue-op-direct", "pop", "cancel-op", "write-success"},
		{"enqueue-waiter-slot", "grant-waiters", "pop", "write-success"},
		{"enqueue-waiter-slot", "cancel-waiting-head"},
		{"enqueue-waiter-slot", "timeout-waiting-tail"},
		{"enqueue-waiter-slot", "close-waiters", "cancel-closed"},
		{"enqueue-waiter-slot", "grant-waiters", "cancel-granted"},
		{"enqueue-waiter-slot", "queue-fail"},
		{"enqueue-waiter-slot", "grant-waiters", "pop", "queue-fail"},
		{"enqueue-op-wait"},
		{"enqueue-waiter-slot", "grant-waiters", "enqueue-waiter-slot", "enqueue-op-wait", "grant-waiters", "close-waiters"},
	}
	for _, seq := range seqs {
		fx := p0ssNewFixture()
		for _, ev := range seq {
			before := p0ssCanonicalKey(fx)
			if !p0ssApply(t, fx, ev) {
				t.Fatalf("sequence %v: event %q not applicable", seq, ev)
			}
			after := p0ssCanonicalKey(fx)
			p0ssCheckInvariants(t, fx, before, after, ev)
		}
	}
}
