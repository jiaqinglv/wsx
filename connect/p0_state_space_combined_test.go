package connect

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// P0 combined state-space closure explorer.
//
// This file strengthens the bounded model checks in p0_state_machine_model_test.go
// and p0_state_space_model_test.go by exploring a single combined finite state
// space that includes queue sizes 2 and 3, two sync operations, two explicit
// waiters (plus up to two dynamic waiters created by the production wait-enqueue
// path), and close/fatal/drain flags. Transitions are applied directly through
// the production sendQueue/syncOp/asyncWaiter code under q.mu. There are no
// goroutines, sleeps, timers, or network operations. The explorer does not claim
// arbitrary goroutine model checking; it explores the finite queue state machine
// to closure under a safety cap.
//
// Close-like flag transitions: q.closing is set directly under q.mu (mirroring
// the queue latch assignments in ClientConnect close), and drain flags are
// transitioned through small direct-under-lock helpers that mirror
// forceAsyncDrain (drainErr set once, drainCanceled set once) without closing a
// real network connection. Full ClientConnect.Close/asyncCloseSession are not
// called because they require a live connection, timers, and worker goroutines.

const (
	p0scbStateSafetyCap  = 500000
	p0scbExplicitWaiters = 2
	p0scbSyncOps         = 2
	p0scbTotalWaiters    = p0scbExplicitWaiters + p0scbSyncOps
	p0scbTotalLeases     = p0scbExplicitWaiters + p0scbSyncOps
)

var (
	p0scbClosureErr = errors.New("p0scb waiter closure")
	p0scbFailErr    = errors.New("p0scb queue failure")
	p0scbWriteErr   = errors.New("p0scb write failure")
	p0scbCancelErr  = errors.New("p0scb cancel")
	p0scbDrainErr   = errors.New("p0scb drain timeout")
)

// Error classes used for compact canonical hashing.
const (
	p0scbErrNone uint8 = iota
	p0scbErrClosure
	p0scbErrFail
	p0scbErrWrite
	p0scbErrCancel
	p0scbErrDrain
	p0scbErrTimeout
	p0scbErrClosed
	p0scbErrOther
)

func p0scbErrClass(err error) uint8 {
	switch {
	case err == nil:
		return p0scbErrNone
	case errors.Is(err, p0scbClosureErr):
		return p0scbErrClosure
	case errors.Is(err, p0scbFailErr):
		return p0scbErrFail
	case errors.Is(err, p0scbWriteErr):
		return p0scbErrWrite
	case errors.Is(err, p0scbCancelErr):
		return p0scbErrCancel
	case errors.Is(err, p0scbDrainErr):
		return p0scbErrDrain
	case errors.Is(err, ws.ErrSendWaitTimeout):
		return p0scbErrTimeout
	case errors.Is(err, errConnectionClosed):
		return p0scbErrClosed
	default:
		return p0scbErrOther
	}
}

func p0scbErrFromClass(c uint8) error {
	switch c {
	case p0scbErrNone:
		return nil
	case p0scbErrClosure:
		return p0scbClosureErr
	case p0scbErrFail:
		return p0scbFailErr
	case p0scbErrWrite:
		return p0scbWriteErr
	case p0scbErrCancel:
		return p0scbCancelErr
	case p0scbErrDrain:
		return p0scbDrainErr
	case p0scbErrTimeout:
		return ws.ErrSendWaitTimeout
	case p0scbErrClosed:
		return errConnectionClosed
	default:
		return errors.New("p0scb other error")
	}
}

func p0scbChanClosed(ch <-chan struct{}) bool {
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

type p0scbConfig struct {
	queueSize  int
	maxBytes   int64
	maxWaiters int
	maxWBytes  int64
}

var p0scbConfigs = []p0scbConfig{
	{queueSize: 2, maxBytes: 4, maxWaiters: 2, maxWBytes: 4},
	{queueSize: 3, maxBytes: 5, maxWaiters: 2, maxWBytes: 4},
}

// p0scbFixture is a deterministic fixture with fixed object identities.
type p0scbFixture struct {
	q *sendQueue
	c *ClientConnect

	ops      [p0scbSyncOps]*syncOp
	leases   [p0scbTotalLeases]*clientstate.PayloadLease
	releases [p0scbTotalLeases]int
	opSizes  [p0scbSyncOps]int64

	excWaiters [p0scbExplicitWaiters]*asyncWaiter
	dynWaiters [p0scbSyncOps]*asyncWaiter
	excBytes   [p0scbExplicitWaiters]int64
	dynBytes   [p0scbSyncOps]int64

	submitted   [p0scbSyncOps]bool
	submittedAs [p0scbSyncOps]int // 0 none, 1 direct, 2 wait
	consumedExc [p0scbExplicitWaiters]bool
	addedExc    [p0scbExplicitWaiters]bool

	resultSends [p0scbSyncOps]int
	resultReads [p0scbSyncOps]int
}

func p0scbNewFixture(cfg p0scbConfig) *p0scbFixture {
	fx := &p0scbFixture{
		q: newSendQueue(SendQueueConfig{
			Enabled:        true,
			Size:           cfg.queueSize,
			MaxQueuedBytes: cfg.maxBytes,
			FullPolicy:     SendFullPolicyWait,
			MaxWaiters:     cfg.maxWaiters,
			MaxWaiterBytes: cfg.maxWBytes,
		}),
		c: &ClientConnect{},
	}
	fx.opSizes = [p0scbSyncOps]int64{2, 1}
	for i := 0; i < p0scbSyncOps; i++ {
		idx := i
		fx.ops[i] = &syncOp{state: syncOpQueued, result: make(chan error, 1)}
		fx.leases[idx] = clientstate.NewPayloadLease(func() { fx.releases[idx]++ })
	}
	fx.excBytes = [p0scbExplicitWaiters]int64{2, 1}
	for i := 0; i < p0scbExplicitWaiters; i++ {
		idx := p0scbSyncOps + i
		fx.leases[idx] = clientstate.NewPayloadLease(func() { fx.releases[idx]++ })
		fx.excWaiters[i] = &asyncWaiter{
			bytes: fx.excBytes[i],
			state: waiterStateWaiting,
			done:  make(chan struct{}),
		}
	}
	fx.dynBytes = [p0scbSyncOps]int64{2, 1}
	return fx
}

func p0scbLeaseIndex(fx *p0scbFixture, l *clientstate.PayloadLease) int {
	if l == nil {
		return -1
	}
	for i := range fx.leases {
		if fx.leases[i] == l {
			return i
		}
	}
	return -2
}

func p0scbOpIndex(fx *p0scbFixture, op *syncOp) int {
	if op == nil {
		return -1
	}
	for i := range fx.ops {
		if fx.ops[i] == op {
			return i
		}
	}
	return -2
}

func p0scbWaiterIndex(fx *p0scbFixture, w *asyncWaiter) int {
	if w == nil {
		return -1
	}
	for i := range fx.excWaiters {
		if fx.excWaiters[i] == w {
			return i
		}
	}
	for i := range fx.dynWaiters {
		if fx.dynWaiters[i] == w {
			return p0scbExplicitWaiters + i
		}
	}
	return -2
}

// ---------------------------------------------------------------------------
// Snapshots, canonical keys, and materialization.
// ---------------------------------------------------------------------------

type p0scbFrameSnap struct {
	kind        asyncFrameKind
	messageType int
	size        int64
	dataLen     int
	lease       int
	op          int
	authDone    bool
}

type p0scbWaiterSnap struct {
	exists     bool
	inList     bool
	state      uint8
	errClass   uint8
	doneClosed bool
	bytes      int64
	frame      p0scbFrameSnap
	consumed   bool
	added      bool
}

type p0scbLeaseSnap struct {
	state    clientstate.LeaseState
	releases int
}

type p0scbOpSnap struct {
	state       syncOpState
	resultLen   int
	resultClass uint8
	submitted   bool
	submittedAs int
	sends       int
	reads       int
}

type p0scbSnap struct {
	cfg p0scbConfig

	count         int
	head          int
	queuedBytes   int64
	inFlightCount int
	inFlightBytes int64
	inFlightKind  asyncFrameKind
	inFlightLease int
	inFlightOp    int
	inFlightAuth  bool
	waiterCount   int
	waiterBytes   int64
	hasHead       bool
	hasTail       bool

	started         bool
	closing         bool
	drainCanceled   bool
	drainErrClass   uint8
	fatalErrClass   uint8
	authPending     bool
	hbPending       bool
	lastDropped     int
	failureNotified bool
	hbWaitersLen    int
	inFlightHBLen   int

	enqueued     uint64
	written      uint64
	rejected     uint64
	waitTimeouts uint64
	closedFrames uint64

	ring   []p0scbFrameSnap
	order  []int // waiter slots in FIFO list order
	exc    [p0scbExplicitWaiters]p0scbWaiterSnap
	dyn    [p0scbSyncOps]p0scbWaiterSnap
	leases [p0scbTotalLeases]p0scbLeaseSnap
	ops    [p0scbSyncOps]p0scbOpSnap
}

func p0scbFrameSnapOf(fx *p0scbFixture, fr asyncFrame) p0scbFrameSnap {
	return p0scbFrameSnap{
		kind: fr.kind, messageType: fr.messageType, size: fr.size, dataLen: len(fr.data),
		lease: p0scbLeaseIndex(fx, fr.lease), op: p0scbOpIndex(fx, fr.op),
		authDone: fr.authDone != nil,
	}
}

func p0scbWaiterSnapOf(fx *p0scbFixture, w *asyncWaiter, inList bool) p0scbWaiterSnap {
	return p0scbWaiterSnap{
		exists:     true,
		inList:     inList,
		state:      w.state,
		errClass:   p0scbErrClass(w.err),
		doneClosed: p0scbChanClosed(w.done),
		bytes:      w.bytes,
		frame:      p0scbFrameSnapOf(fx, w.frame),
	}
}

func p0scbBufferedResult(op *syncOp) error {
	if op == nil || op.result == nil || len(op.result) == 0 {
		return nil
	}
	select {
	case err := <-op.result:
		op.result <- err
		return err
	default:
		return nil
	}
}

func p0scbSnapshot(fx *p0scbFixture) p0scbSnap {
	q := fx.q
	q.mu.Lock()
	s := p0scbSnap{
		cfg: p0scbConfig{
			queueSize: q.size, maxBytes: q.maxQueuedBytes,
			maxWaiters: q.maxWaiters, maxWBytes: q.maxWaiterBytes,
		},
		count: q.count, head: q.head, queuedBytes: q.queuedBytes,
		inFlightCount: q.inFlightCount, inFlightBytes: q.inFlightBytes,
		inFlightKind:  q.inFlightKind,
		inFlightLease: p0scbLeaseIndex(fx, q.inFlightLease),
		inFlightOp:    p0scbOpIndex(fx, q.inFlightOp),
		inFlightAuth:  q.inFlightAuth != nil,
		waiterCount:   q.waiterCount,
		waiterBytes:   q.waiterBytes,
		hasHead:       q.waitersHead != nil,
		hasTail:       q.waitersTail != nil,
		started:       q.started, closing: q.closing,
		drainCanceled: q.drainCanceled,
		drainErrClass: p0scbErrClass(q.drainErr),
		fatalErrClass: p0scbErrClass(q.fatalErr),
		authPending:   q.authPending, hbPending: q.hbPending,
		lastDropped: q.lastDropped, failureNotified: q.failureNotified,
		hbWaitersLen: len(q.hbWaiters), inFlightHBLen: len(q.inFlightHB),
		enqueued: q.enqueued, written: q.written, rejected: q.rejected,
		waitTimeouts: q.waitTimeouts, closedFrames: q.closedFrames,
	}
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		s.ring = append(s.ring, p0scbFrameSnapOf(fx, fr))
	}
	inList := make(map[*asyncWaiter]bool)
	for w := q.waitersHead; w != nil; w = w.next {
		idx := p0scbWaiterIndex(fx, w)
		if idx < 0 {
			panic("p0scb snapshot: unregistered waiter in list")
		}
		inList[w] = true
		s.order = append(s.order, idx)
	}
	for i, w := range fx.excWaiters {
		ws := p0scbWaiterSnapOf(fx, w, inList[w])
		ws.consumed = fx.consumedExc[i]
		ws.added = fx.addedExc[i]
		s.exc[i] = ws
	}
	for i, w := range fx.dynWaiters {
		if w == nil {
			s.dyn[i] = p0scbWaiterSnap{exists: false}
			continue
		}
		s.dyn[i] = p0scbWaiterSnapOf(fx, w, inList[w])
	}
	for i := range fx.ops {
		op := fx.ops[i]
		s.ops[i] = p0scbOpSnap{
			state: op.state, resultLen: len(op.result),
			resultClass: p0scbErrClass(p0scbBufferedResult(op)),
			submitted:   fx.submitted[i], submittedAs: fx.submittedAs[i],
			sends: fx.resultSends[i], reads: fx.resultReads[i],
		}
	}
	q.mu.Unlock()

	for i := range fx.leases {
		s.leases[i] = p0scbLeaseSnap{state: fx.leases[i].State(), releases: fx.releases[i]}
	}
	return s
}

// p0scbKey builds a canonical deterministic key from a snapshot.
func p0scbKey(s p0scbSnap) string {
	var b strings.Builder
	fmt.Fprintf(&b, "cfg:%d/%d/%d/%d", s.cfg.queueSize, s.cfg.maxBytes, s.cfg.maxWaiters, s.cfg.maxWBytes)
	fmt.Fprintf(&b, "/q:%d/%d/%d/%d/%d/%d/%d/%d/%t/%d/%d/%t/%t",
		s.count, s.head, s.queuedBytes, s.inFlightCount, s.inFlightBytes,
		s.inFlightKind, s.inFlightLease, s.inFlightOp, s.inFlightAuth,
		s.waiterCount, s.waiterBytes, s.hasHead, s.hasTail)
	fmt.Fprintf(&b, "/fl:%t,%t,%t,%t,%d,%d,%t,%d,%t,%d,%d",
		s.started, s.closing, s.authPending, s.hbPending,
		s.fatalErrClass, s.drainErrClass, s.drainCanceled,
		s.lastDropped, s.failureNotified, s.hbWaitersLen, s.inFlightHBLen)
	fmt.Fprintf(&b, "/ctr:%d,%d,%d,%d,%d", s.enqueued, s.written, s.rejected, s.waitTimeouts, s.closedFrames)
	b.WriteString("/ring:")
	frameSig := func(fr p0scbFrameSnap) {
		opState := -1
		if fr.op >= 0 && fr.op < p0scbSyncOps {
			opState = int(s.ops[fr.op].state)
		}
		fmt.Fprintf(&b, "[%d,%d,%d,%d,%d,%d,%d,%t]",
			fr.kind, fr.messageType, fr.size, fr.dataLen, fr.lease, fr.op, opState, fr.authDone)
	}
	for _, fr := range s.ring {
		frameSig(fr)
	}
	b.WriteString("/order:")
	for _, slot := range s.order {
		fmt.Fprintf(&b, "%d,", slot)
	}
	b.WriteString("/w:")
	printW := func(slot int, ws p0scbWaiterSnap) {
		fmt.Fprintf(&b, "%d:%t,%t,%d,%d,%t,%d,", slot, ws.exists, ws.inList, ws.state,
			ws.errClass, ws.doneClosed, ws.bytes)
		frameSig(ws.frame)
		fmt.Fprintf(&b, ",%t,%t;", ws.consumed, ws.added)
	}
	for i, ws := range s.exc {
		printW(i, ws)
	}
	for i, ws := range s.dyn {
		printW(p0scbExplicitWaiters+i, ws)
	}
	b.WriteString("/lease:")
	for i, ls := range s.leases {
		fmt.Fprintf(&b, "%d:%d/%d,", i, ls.state, ls.releases)
	}
	b.WriteString("/op:")
	for i, os := range s.ops {
		fmt.Fprintf(&b, "%d:%d,%d,%d,%t,%d,%d,%d;",
			i, os.state, os.resultLen, os.resultClass, os.submitted, os.submittedAs, os.sends, os.reads)
	}
	return b.String()
}

func p0scbMaterializeFrame(fx *p0scbFixture, fs p0scbFrameSnap) asyncFrame {
	fr := asyncFrame{
		kind:        fs.kind,
		messageType: fs.messageType,
		size:        fs.size,
	}
	if fs.dataLen > 0 {
		fr.data = make([]byte, fs.dataLen)
	}
	if fs.lease >= 0 && fs.lease < len(fx.leases) {
		fr.lease = fx.leases[fs.lease]
	}
	if fs.op >= 0 && fs.op < len(fx.ops) {
		fr.op = fx.ops[fs.op]
	}
	if fs.authDone {
		fr.authDone = make(chan error, 1)
	}
	return fr
}

// p0scbMaterialize reconstructs a fresh live fixture matching snapshot s.
func p0scbMaterialize(s p0scbSnap) *p0scbFixture {
	fx := &p0scbFixture{
		q: newSendQueue(SendQueueConfig{
			Enabled:        true,
			Size:           s.cfg.queueSize,
			MaxQueuedBytes: s.cfg.maxBytes,
			FullPolicy:     SendFullPolicyWait,
			MaxWaiters:     s.cfg.maxWaiters,
			MaxWaiterBytes: s.cfg.maxWBytes,
		}),
		c:        &ClientConnect{},
		opSizes:  [p0scbSyncOps]int64{2, 1},
		excBytes: [p0scbExplicitWaiters]int64{2, 1},
		dynBytes: [p0scbSyncOps]int64{2, 1},
	}
	for i := range fx.leases {
		ls := s.leases[i]
		var cb func()
		if ls.state != clientstate.LeaseReleased {
			idx := i
			cb = func() { fx.releases[idx]++ }
		}
		l := clientstate.NewPayloadLease(cb)
		switch ls.state {
		case clientstate.LeaseOwned:
		case clientstate.LeaseQueued:
			if !l.Enqueue() {
				panic("p0scb materialize: Enqueue failed")
			}
		case clientstate.LeaseReleased:
			if !l.Abort() || !l.Release() {
				panic("p0scb materialize: Release setup failed")
			}
		default:
			panic(fmt.Sprintf("p0scb materialize: lease state %d", ls.state))
		}
		fx.leases[i] = l
		fx.releases[i] = ls.releases
	}
	for i := range fx.ops {
		os := s.ops[i]
		op := &syncOp{state: os.state, result: make(chan error, 1)}
		if os.resultLen == 1 {
			op.result <- p0scbErrFromClass(os.resultClass)
		}
		fx.ops[i] = op
		fx.submitted[i] = os.submitted
		fx.submittedAs[i] = os.submittedAs
		fx.resultSends[i] = os.sends
		fx.resultReads[i] = os.reads
	}
	for i := range fx.excWaiters {
		ws := s.exc[i]
		w := &asyncWaiter{
			bytes: fx.excBytes[i],
			state: ws.state,
			err:   p0scbErrFromClass(ws.errClass),
			done:  make(chan struct{}),
		}
		if ws.doneClosed {
			close(w.done)
		}
		w.frame = p0scbMaterializeFrame(fx, ws.frame)
		fx.excWaiters[i] = w
		fx.consumedExc[i] = ws.consumed
		fx.addedExc[i] = ws.added
	}
	for i := range fx.dynWaiters {
		ws := s.dyn[i]
		if !ws.exists {
			fx.dynWaiters[i] = nil
			continue
		}
		w := &asyncWaiter{
			bytes: fx.dynBytes[i],
			state: ws.state,
			err:   p0scbErrFromClass(ws.errClass),
			done:  make(chan struct{}),
		}
		if ws.doneClosed {
			close(w.done)
		}
		w.frame = p0scbMaterializeFrame(fx, ws.frame)
		fx.dynWaiters[i] = w
	}

	q := fx.q
	q.mu.Lock()
	q.head = s.head
	q.count = s.count
	q.queuedBytes = s.queuedBytes
	q.inFlightCount = s.inFlightCount
	q.inFlightBytes = s.inFlightBytes
	q.inFlightKind = s.inFlightKind
	if s.inFlightLease >= 0 {
		q.inFlightLease = fx.leases[s.inFlightLease]
	}
	if s.inFlightOp >= 0 {
		q.inFlightOp = fx.ops[s.inFlightOp]
	}
	if s.inFlightAuth {
		q.inFlightAuth = make(chan error, 1)
	}
	q.started = s.started
	q.closing = s.closing
	q.drainCanceled = s.drainCanceled
	q.drainErr = p0scbErrFromClass(s.drainErrClass)
	q.fatalErr = p0scbErrFromClass(s.fatalErrClass)
	q.authPending = s.authPending
	q.hbPending = s.hbPending
	q.lastDropped = s.lastDropped
	q.failureNotified = s.failureNotified
	q.enqueued = s.enqueued
	q.written = s.written
	q.rejected = s.rejected
	q.waitTimeouts = s.waitTimeouts
	q.closedFrames = s.closedFrames
	for i, fs := range s.ring {
		idx := (q.head + i) % q.size
		q.ring[idx] = p0scbMaterializeFrame(fx, fs)
	}
	waiterBySlot := make([]*asyncWaiter, p0scbTotalWaiters)
	for i := range fx.excWaiters {
		waiterBySlot[i] = fx.excWaiters[i]
	}
	for i := range fx.dynWaiters {
		waiterBySlot[p0scbExplicitWaiters+i] = fx.dynWaiters[i]
	}
	for _, slot := range s.order {
		if slot < 0 || slot >= p0scbTotalWaiters || waiterBySlot[slot] == nil {
			panic(fmt.Sprintf("p0scb materialize: bad waiter slot %d", slot))
		}
		q.appendWaiterLocked(waiterBySlot[slot])
	}
	q.mu.Unlock()
	return fx
}

// ---------------------------------------------------------------------------
// Events and execution.
// ---------------------------------------------------------------------------

type p0scbEventKind int

const (
	p0scbEvEnqueueDirect p0scbEventKind = iota
	p0scbEvEnqueueWait
	p0scbEvCancelQueued
	p0scbEvCancelWriting
	p0scbEvReadResult
	p0scbEvEnqueueWaiter
	p0scbEvCancelWaiting
	p0scbEvTimeoutWaiting
	p0scbEvCancelGranted
	p0scbEvCancelClosed
	p0scbEvPop
	p0scbEvWriteSuccess
	p0scbEvWriteFail
	p0scbEvGrantWaiters
	p0scbEvCloseWaiters
	p0scbEvBeginClose
	p0scbEvDrainTimeout
	p0scbEvDrainCancel
	p0scbEvQueueFail
)

type p0scbEvent struct {
	name string
	kind p0scbEventKind
	slot int
}

func p0scbEvents() []p0scbEvent {
	var evs []p0scbEvent
	for i := 0; i < p0scbSyncOps; i++ {
		evs = append(evs,
			p0scbEvent{fmt.Sprintf("enqueue-op%d-direct", i), p0scbEvEnqueueDirect, i},
			p0scbEvent{fmt.Sprintf("enqueue-op%d-wait", i), p0scbEvEnqueueWait, i},
			p0scbEvent{fmt.Sprintf("cancel-op%d-queued", i), p0scbEvCancelQueued, i},
			p0scbEvent{fmt.Sprintf("cancel-op%d-writing", i), p0scbEvCancelWriting, i},
			p0scbEvent{fmt.Sprintf("read-op%d-result", i), p0scbEvReadResult, i},
		)
	}
	for i := 0; i < p0scbExplicitWaiters; i++ {
		evs = append(evs, p0scbEvent{fmt.Sprintf("enqueue-waiter%d", i), p0scbEvEnqueueWaiter, i})
	}
	for i := 0; i < p0scbTotalWaiters; i++ {
		evs = append(evs,
			p0scbEvent{fmt.Sprintf("cancel-waiting-slot%d", i), p0scbEvCancelWaiting, i},
			p0scbEvent{fmt.Sprintf("timeout-waiting-slot%d", i), p0scbEvTimeoutWaiting, i},
		)
	}
	evs = append(evs,
		p0scbEvent{"cancel-granted", p0scbEvCancelGranted, 0},
		p0scbEvent{"cancel-closed", p0scbEvCancelClosed, 0},
		p0scbEvent{"pop", p0scbEvPop, 0},
		p0scbEvent{"write-success", p0scbEvWriteSuccess, 0},
		p0scbEvent{"write-fail", p0scbEvWriteFail, 0},
		p0scbEvent{"grant-waiters", p0scbEvGrantWaiters, 0},
		p0scbEvent{"close-waiters", p0scbEvCloseWaiters, 0},
		p0scbEvent{"begin-close", p0scbEvBeginClose, 0},
		p0scbEvent{"force-drain-timeout", p0scbEvDrainTimeout, 0},
		p0scbEvent{"force-drain-canceled", p0scbEvDrainCancel, 0},
		p0scbEvent{"queue-fail", p0scbEvQueueFail, 0},
	)
	return evs
}

func p0scbWaiterSnapBySlot(s p0scbSnap, slot int) p0scbWaiterSnap {
	if slot < p0scbExplicitWaiters {
		return s.exc[slot]
	}
	return s.dyn[slot-p0scbExplicitWaiters]
}

func p0scbInList(s p0scbSnap, slot int) bool {
	for _, x := range s.order {
		if x == slot {
			return true
		}
	}
	return false
}

// p0scbPossible cheaply filters events that cannot be applicable from snapshot s.
func p0scbPossible(s p0scbSnap, ev p0scbEvent) bool {
	switch ev.kind {
	case p0scbEvEnqueueDirect, p0scbEvEnqueueWait:
		return !s.ops[ev.slot].submitted && !s.closing && s.fatalErrClass == p0scbErrNone
	case p0scbEvCancelQueued:
		return s.ops[ev.slot].submitted && s.ops[ev.slot].state == syncOpQueued
	case p0scbEvCancelWriting:
		return s.ops[ev.slot].submitted && s.ops[ev.slot].state == syncOpWriting
	case p0scbEvReadResult:
		return s.ops[ev.slot].resultLen > 0
	case p0scbEvEnqueueWaiter:
		ws := s.exc[ev.slot]
		return !ws.consumed && !s.closing && s.fatalErrClass == p0scbErrNone && ws.state == waiterStateWaiting
	case p0scbEvCancelWaiting, p0scbEvTimeoutWaiting:
		ws := p0scbWaiterSnapBySlot(s, ev.slot)
		return ws.exists && p0scbInList(s, ev.slot) && ws.state == waiterStateWaiting
	case p0scbEvCancelGranted:
		for i := 0; i < p0scbTotalWaiters; i++ {
			ws := p0scbWaiterSnapBySlot(s, i)
			if ws.exists && ws.state == waiterStateGranted {
				return true
			}
		}
		return false
	case p0scbEvCancelClosed:
		for i := 0; i < p0scbTotalWaiters; i++ {
			ws := p0scbWaiterSnapBySlot(s, i)
			if ws.exists && ws.state == waiterStateClosed {
				return true
			}
		}
		return false
	case p0scbEvPop:
		return s.inFlightCount == 0 && s.count > 0
	case p0scbEvWriteSuccess, p0scbEvWriteFail:
		return s.inFlightCount > 0
	case p0scbEvGrantWaiters:
		return len(s.order) > 0
	case p0scbEvCloseWaiters:
		return len(s.order) > 0
	case p0scbEvBeginClose:
		return !s.closing
	case p0scbEvDrainTimeout:
		return s.closing && s.drainErrClass == p0scbErrNone
	case p0scbEvDrainCancel:
		return s.closing && !s.drainCanceled
	case p0scbEvQueueFail:
		if s.fatalErrClass != p0scbErrNone {
			return false
		}
		return s.count > 0 || s.inFlightCount > 0 || len(s.order) > 0
	}
	return false
}

func p0scbWaiterPtrBySlot(fx *p0scbFixture, slot int) *asyncWaiter {
	if slot < p0scbExplicitWaiters {
		return fx.excWaiters[slot]
	}
	return fx.dynWaiters[slot-p0scbExplicitWaiters]
}

// p0scbApply applies one event through production queue/op/waiter methods.
func p0scbApply(t *testing.T, fx *p0scbFixture, ev p0scbEvent) bool {
	t.Helper()
	q := fx.q
	switch ev.kind {
	case p0scbEvEnqueueDirect:
		i := ev.slot
		if fx.submitted[i] {
			return false
		}
		q.mu.Lock()
		blocked := q.closing || q.fatalErr != nil
		q.mu.Unlock()
		if blocked {
			return false
		}
		fx.submitted[i] = true
		fx.submittedAs[i] = 1
		if !fx.leases[i].Enqueue() {
			t.Fatalf("%s: lease.Enqueue failed", ev.name)
		}
		size := fx.opSizes[i]
		frame := asyncFrame{
			kind: asyncFrameData, messageType: 1, data: make([]byte, size), size: size,
			lease: fx.leases[i], op: fx.ops[i],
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
			abortConnectLease(fx.leases[i])
		}
		return true

	case p0scbEvEnqueueWait:
		i := ev.slot
		if fx.submitted[i] {
			return false
		}
		q.mu.Lock()
		blocked := q.closing || q.fatalErr != nil
		q.mu.Unlock()
		if blocked {
			return false
		}
		fx.submitted[i] = true
		fx.submittedAs[i] = 2
		if !fx.leases[i].Enqueue() {
			t.Fatalf("%s: lease.Enqueue failed", ev.name)
		}
		size := fx.opSizes[i]
		frame := asyncFrame{
			kind: asyncFrameData, messageType: 1, data: make([]byte, size), size: size,
			lease: fx.leases[i], op: fx.ops[i],
		}
		q.mu.Lock()
		w, err := q.enqueueDataWaitLocked(frame)
		if w != nil {
			fx.dynWaiters[i] = w
		}
		q.mu.Unlock()
		if err != nil {
			abortConnectLease(fx.leases[i])
		}
		return true

	case p0scbEvCancelQueued:
		i := ev.slot
		if !fx.submitted[i] || fx.ops[i].state != syncOpQueued {
			return false
		}
		if err := cancelSyncOp(q, fx.ops[i], p0scbCancelErr); err != p0scbCancelErr {
			t.Fatalf("%s: err=%v, want exact cancel error", ev.name, err)
		}
		if fx.ops[i].state != syncOpCanceled {
			t.Fatalf("%s: state=%d, want canceled", ev.name, fx.ops[i].state)
		}
		return true

	case p0scbEvCancelWriting:
		i := ev.slot
		if !fx.submitted[i] || fx.ops[i].state != syncOpWriting {
			return false
		}
		before := len(fx.ops[i].result)
		err := cancelSyncOp(q, fx.ops[i], p0scbCancelErr)
		if !errors.Is(err, ErrSendMayHaveBeenWritten) || !errors.Is(err, p0scbCancelErr) {
			t.Fatalf("%s: err=%v, want ErrSendMayHaveBeenWritten wrapping cancel error", ev.name, err)
		}
		if fx.ops[i].state != syncOpWriting {
			t.Fatalf("%s: writing op state changed to %d", ev.name, fx.ops[i].state)
		}
		if len(fx.ops[i].result) != before {
			t.Fatalf("%s: writing cancel mutated result channel", ev.name)
		}
		return true

	case p0scbEvReadResult:
		i := ev.slot
		if len(fx.ops[i].result) == 0 {
			return false
		}
		select {
		case <-fx.ops[i].result:
			fx.resultReads[i]++
		default:
			return false
		}
		return true

	case p0scbEvEnqueueWaiter:
		j := ev.slot
		w := fx.excWaiters[j]
		if fx.consumedExc[j] {
			return false
		}
		q.mu.Lock()
		if q.closing || q.fatalErr != nil {
			q.mu.Unlock()
			return false
		}
		fx.consumedExc[j] = true
		if q.waiterCount >= q.maxWaiters || q.waiterBytes+w.bytes > q.maxWaiterBytes {
			q.rejected++
			q.mu.Unlock()
			return true
		}
		if w.state != waiterStateWaiting {
			q.mu.Unlock()
			t.Fatalf("%s: waiter already transitioned to %d", ev.name, w.state)
		}
		if !fx.leases[p0scbSyncOps+j].Enqueue() {
			q.mu.Unlock()
			t.Fatalf("%s: waiter lease Enqueue failed", ev.name)
		}
		w.frame = asyncFrame{
			kind: asyncFrameData, messageType: 1,
			data: make([]byte, int(w.bytes)), size: w.bytes,
			lease: fx.leases[p0scbSyncOps+j],
		}
		q.appendWaiterLocked(w)
		fx.addedExc[j] = true
		q.mu.Unlock()
		return true

	case p0scbEvCancelWaiting:
		w := p0scbWaiterPtrBySlot(fx, ev.slot)
		if w == nil {
			return false
		}
		if err := q.cancelWaiter(w, p0scbCancelErr, false); err != p0scbCancelErr {
			t.Fatalf("%s: err=%v, want exact cancel error", ev.name, err)
		}
		return true

	case p0scbEvTimeoutWaiting:
		w := p0scbWaiterPtrBySlot(fx, ev.slot)
		if w == nil {
			return false
		}
		q.mu.Lock()
		before := q.waitTimeouts
		q.mu.Unlock()
		if err := q.cancelWaiter(w, ws.ErrSendWaitTimeout, true); err != ws.ErrSendWaitTimeout {
			t.Fatalf("%s: err=%v, want exact wait timeout", ev.name, err)
		}
		q.mu.Lock()
		after := q.waitTimeouts
		q.mu.Unlock()
		if after != before+1 {
			t.Fatalf("%s: waitTimeouts before=%d after=%d", ev.name, before, after)
		}
		return true

	case p0scbEvCancelGranted:
		slot := -1
		for i := 0; i < p0scbTotalWaiters; i++ {
			w := p0scbWaiterPtrBySlot(fx, i)
			if w != nil && w.state == waiterStateGranted {
				slot = i
				break
			}
		}
		if slot < 0 {
			return false
		}
		w := p0scbWaiterPtrBySlot(fx, slot)
		if err := q.cancelWaiter(w, p0scbCancelErr, false); err != nil {
			t.Fatalf("%s: err=%v, want nil", ev.name, err)
		}
		if w.state != waiterStateGranted || w.err != nil || !p0scbChanClosed(w.done) {
			t.Fatalf("%s: granted waiter mutated", ev.name)
		}
		return true

	case p0scbEvCancelClosed:
		slot := -1
		for i := 0; i < p0scbTotalWaiters; i++ {
			w := p0scbWaiterPtrBySlot(fx, i)
			if w != nil && w.state == waiterStateClosed {
				slot = i
				break
			}
		}
		if slot < 0 {
			return false
		}
		w := p0scbWaiterPtrBySlot(fx, slot)
		want := w.err
		if want == nil {
			t.Fatalf("%s: closed waiter has nil error", ev.name)
		}
		if err := q.cancelWaiter(w, p0scbCancelErr, true); err != want {
			t.Fatalf("%s: err=%v, want recorded %v", ev.name, err, want)
		}
		if w.state != waiterStateClosed || w.err != want {
			t.Fatalf("%s: closed waiter mutated", ev.name)
		}
		return true

	case p0scbEvPop:
		q.mu.Lock()
		if q.inFlightCount != 0 || q.count == 0 {
			q.mu.Unlock()
			return false
		}
		head := q.ring[q.head]
		_ = q.popFrameLocked()
		q.mu.Unlock()
		if head.op != nil && head.op.state == syncOpCanceled {
			q.mu.Lock()
			q.clearInFlightLocked()
			q.grantWaitersLocked()
			q.mu.Unlock()
			abortConnectLease(head.lease)
		}
		return true

	case p0scbEvWriteSuccess:
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("%s: StartWrite failed state=%d", ev.name, lease.State())
			}
			if !lease.WriteDone(nil) {
				t.Fatalf("%s: WriteDone failed state=%d", ev.name, lease.State())
			}
			if !lease.Release() {
				t.Fatalf("%s: Release failed state=%d", ev.name, lease.State())
			}
		}
		q.mu.Lock()
		op := q.inFlightOp
		opIdx := p0scbOpIndex(fx, op)
		q.finishInFlightLocked()
		if op != nil && op.state != syncOpCanceled && op.state != syncOpDone {
			op.state = syncOpDone
			if op.result != nil {
				if len(op.result) != 0 {
					q.mu.Unlock()
					t.Fatalf("%s: duplicate result delivery", ev.name)
				}
				op.result <- nil
				if opIdx >= 0 {
					fx.resultSends[opIdx]++
				}
			}
		}
		q.mu.Unlock()
		return true

	case p0scbEvWriteFail:
		q.mu.Lock()
		if q.inFlightCount == 0 {
			q.mu.Unlock()
			return false
		}
		lease := q.inFlightLease
		q.mu.Unlock()
		if lease != nil {
			if !lease.StartWrite() {
				t.Fatalf("%s: StartWrite failed state=%d", ev.name, lease.State())
			}
			if !lease.WriteDone(p0scbWriteErr) {
				t.Fatalf("%s: WriteDone failed state=%d", ev.name, lease.State())
			}
			if !lease.Release() {
				t.Fatalf("%s: Release failed state=%d", ev.name, lease.State())
			}
		}
		q.mu.Lock()
		beforeLens := [p0scbSyncOps]int{}
		for i := range fx.ops {
			beforeLens[i] = len(fx.ops[i].result)
		}
		drainFail := q.closing && q.drainErr != nil
		failErr := p0scbWriteErr
		if drainFail {
			failErr = q.drainErr
		} else if q.fatalErr == nil {
			q.fatalErr = p0scbWriteErr
		}
		waiters, leases := q.failLockedWithError(failErr)
		q.cond.Broadcast()
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		signalAsyncWaiters(waiters, failErr)
		for i := range fx.ops {
			if len(fx.ops[i].result) > beforeLens[i] {
				fx.resultSends[i] += len(fx.ops[i].result) - beforeLens[i]
			}
		}
		return true

	case p0scbEvGrantWaiters:
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		q.grantWaitersLocked()
		q.mu.Unlock()
		return true

	case p0scbEvCloseWaiters:
		q.mu.Lock()
		if q.waitersHead == nil {
			q.mu.Unlock()
			return false
		}
		leases := q.closeWaitersLocked(p0scbClosureErr)
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		return true

	case p0scbEvBeginClose:
		q.mu.Lock()
		if q.closing {
			q.mu.Unlock()
			return false
		}
		q.closing = true
		q.cond.Broadcast()
		q.mu.Unlock()
		return true

	case p0scbEvDrainTimeout:
		q.mu.Lock()
		if !q.closing || q.drainErr != nil {
			q.mu.Unlock()
			return false
		}
		q.drainErr = p0scbDrainErr
		q.cond.Broadcast()
		q.mu.Unlock()
		return true

	case p0scbEvDrainCancel:
		q.mu.Lock()
		if !q.closing || q.drainCanceled {
			q.mu.Unlock()
			return false
		}
		q.drainCanceled = true
		if q.drainErr == nil {
			q.drainErr = p0scbCancelErr
		}
		q.cond.Broadcast()
		q.mu.Unlock()
		return true

	case p0scbEvQueueFail:
		q.mu.Lock()
		if q.fatalErr != nil || (q.count == 0 && q.inFlightCount == 0 && q.waiterCount == 0) {
			q.mu.Unlock()
			return false
		}
		if q.fatalErr == nil {
			q.fatalErr = p0scbFailErr
		}
		beforeLens := [p0scbSyncOps]int{}
		for i := range fx.ops {
			beforeLens[i] = len(fx.ops[i].result)
		}
		waiters, leases := q.failLockedWithError(p0scbFailErr)
		q.cond.Broadcast()
		q.mu.Unlock()
		for _, l := range leases {
			abortConnectLease(l)
		}
		signalAsyncWaiters(waiters, p0scbFailErr)
		for i := range fx.ops {
			if len(fx.ops[i].result) > beforeLens[i] {
				fx.resultSends[i] += len(fx.ops[i].result) - beforeLens[i]
			}
		}
		return true
	}
	t.Fatalf("unknown p0scb event %s", ev.name)
	return false
}

// ---------------------------------------------------------------------------
// Invariants.
// ---------------------------------------------------------------------------

func p0scbFindWaiterByPtr(fx *p0scbFixture, target *asyncWaiter) int {
	if target == nil {
		return -1
	}
	for i, w := range fx.excWaiters {
		if w == target {
			return i
		}
	}
	for i, w := range fx.dynWaiters {
		if w == target {
			return p0scbExplicitWaiters + i
		}
	}
	return -1
}

func p0scbCheckInvariants(t *testing.T, fx *p0scbFixture, before, after p0scbSnap, event string) {
	t.Helper()
	q := fx.q
	q.mu.Lock()

	// Capacity.
	if q.count < 0 || q.count > q.size || q.inFlightCount < 0 || q.inFlightCount > 1 ||
		q.count+q.inFlightCount > q.size {
		q.mu.Unlock()
		t.Fatalf("%s: capacity invariant count=%d inFlight=%d size=%d", event, q.count, q.inFlightCount, q.size)
	}
	// Byte budgets.
	if q.queuedBytes < 0 || q.inFlightBytes < 0 ||
		q.queuedBytes+q.inFlightBytes > q.maxQueuedBytes {
		q.mu.Unlock()
		t.Fatalf("%s: byte budget invariant queued=%d inFlight=%d max=%d",
			event, q.queuedBytes, q.inFlightBytes, q.maxQueuedBytes)
	}
	if q.waiterCount < 0 || q.waiterCount > q.maxWaiters ||
		q.waiterBytes < 0 || q.waiterBytes > q.maxWaiterBytes {
		q.mu.Unlock()
		t.Fatalf("%s: waiter budget invariant count=%d/%d bytes=%d/%d",
			event, q.waiterCount, q.maxWaiters, q.waiterBytes, q.maxWaiterBytes)
	}
	// Ring accounting.
	var ringBytes int64
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		if fr.size < 0 || fr.size > q.maxQueuedBytes {
			q.mu.Unlock()
			t.Fatalf("%s: ring frame size out of bounds: %d", event, fr.size)
		}
		if fr.kind == asyncFrameData && fr.size != int64(len(fr.data)) {
			q.mu.Unlock()
			t.Fatalf("%s: ring frame size=%d data=%d", event, fr.size, len(fr.data))
		}
		if fr.lease != nil && fr.op != nil {
			// op frame lease must belong to that op
			if fr.lease != fx.leases[p0scbOpIndex(fx, fr.op)] {
				q.mu.Unlock()
				t.Fatalf("%s: op frame lease mismatch", event)
			}
		}
		if fr.kind == asyncFrameData {
			idx := p0scbLeaseIndex(fx, fr.lease)
			if idx < 0 {
				q.mu.Unlock()
				t.Fatalf("%s: data frame has unregistered lease %d", event, idx)
			}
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
	if q.inFlightCount == 1 {
		if q.inFlightBytes < 0 || q.inFlightBytes > q.maxQueuedBytes {
			q.mu.Unlock()
			t.Fatalf("%s: in-flight bytes out of bounds: %d", event, q.inFlightBytes)
		}
		if p0scbLeaseIndex(fx, q.inFlightLease) < 0 {
			q.mu.Unlock()
			t.Fatalf("%s: in-flight frame has unregistered lease", event)
		}
	}
	// Waiter list integrity.
	if q.waiterCount == 0 &&
		(q.waitersHead != nil || q.waitersTail != nil || q.waiterBytes != 0) {
		q.mu.Unlock()
		t.Fatalf("%s: empty waiter list has residual state", event)
	}
	seen := make(map[*asyncWaiter]bool)
	listCount := 0
	var listBytes int64
	var prev *asyncWaiter
	for w := q.waitersHead; w != nil; w = w.next {
		if seen[w] {
			q.mu.Unlock()
			t.Fatalf("%s: cycle in waiter list", event)
		}
		seen[w] = true
		if w.prev != prev {
			q.mu.Unlock()
			t.Fatalf("%s: waiter prev link corrupted", event)
		}
		if w.state != waiterStateWaiting {
			q.mu.Unlock()
			t.Fatalf("%s: waiter in list state=%d, want waiting", event, w.state)
		}
		if p0scbChanClosed(w.done) {
			q.mu.Unlock()
			t.Fatalf("%s: waiting waiter has closed done", event)
		}
		if w.bytes <= 0 || w.bytes != w.frame.size || int64(len(w.frame.data)) != w.bytes {
			q.mu.Unlock()
			t.Fatalf("%s: waiting waiter bytes=%d frame size=%d data=%d",
				event, w.bytes, w.frame.size, len(w.frame.data))
		}
		if p0scbFindWaiterByPtr(fx, w) < 0 {
			q.mu.Unlock()
			t.Fatalf("%s: unregistered waiter in list", event)
		}
		listCount++
		listBytes += w.bytes
		if listCount > q.waiterCount {
			q.mu.Unlock()
			t.Fatalf("%s: waiter list longer than waiterCount=%d", event, q.waiterCount)
		}
		prev = w
	}
	if prev != q.waitersTail {
		q.mu.Unlock()
		t.Fatalf("%s: waiter tail mismatch", event)
	}
	if listCount != q.waiterCount || listBytes != q.waiterBytes {
		q.mu.Unlock()
		t.Fatalf("%s: waiter accounting list=%d/%d fields=%d/%d",
			event, listCount, listBytes, q.waiterCount, q.waiterBytes)
	}
	// Gather lease references before unlocking.
	var leaseRefs [p0scbTotalLeases]int
	for i := 0; i < q.count; i++ {
		fr := q.ring[(q.head+i)%q.size]
		if idx := p0scbLeaseIndex(fx, fr.lease); idx >= 0 {
			leaseRefs[idx]++
		}
	}
	if idx := p0scbLeaseIndex(fx, q.inFlightLease); idx >= 0 {
		leaseRefs[idx]++
	}
	for w := q.waitersHead; w != nil; w = w.next {
		if idx := p0scbLeaseIndex(fx, w.frame.lease); idx >= 0 {
			leaseRefs[idx]++
		}
	}
	// Stored counters and flags.
	enqueued, written, rejected := q.enqueued, q.written, q.rejected
	waitTimeouts, closedFrames := q.waitTimeouts, q.closedFrames
	lastDropped := q.lastDropped
	q.mu.Unlock()

	// Waiter shape and one-way transitions for all logical waiter slots.
	for slot := 0; slot < p0scbTotalWaiters; slot++ {
		var w *asyncWaiter
		var logicalExists bool
		if slot < p0scbExplicitWaiters {
			w = fx.excWaiters[slot]
			logicalExists = true
		} else {
			w = fx.dynWaiters[slot-p0scbExplicitWaiters]
			logicalExists = w != nil
		}
		var bs, as p0scbWaiterSnap
		bs = p0scbWaiterSnapBySlot(before, slot)
		as = p0scbWaiterSnapBySlot(after, slot)
		if !logicalExists {
			if as.exists {
				// placeholder: cannot happen through snapshot path; snapshot has exists=logicalExists
				t.Fatalf("%s: waiter slot %d existence mismatch", event, slot)
			}
			continue
		}
		// One-way state machine (nonexistent dynamic waiter may be created once).
		if !bs.exists {
			if as.exists && as.state != waiterStateWaiting && as.state != waiterStateGranted {
				t.Fatalf("%s: dynamic waiter %d created in state %d", event, slot, as.state)
			}
		} else {
			ok := false
			switch bs.state {
			case waiterStateWaiting:
				ok = as.state == waiterStateWaiting || as.state == waiterStateGranted ||
					as.state == waiterStateCanceled || as.state == waiterStateClosed
			case waiterStateGranted, waiterStateCanceled, waiterStateClosed:
				ok = as.state == bs.state
			}
			if !ok {
				t.Fatalf("%s: waiter %d illegal transition %d -> %d", event, slot, bs.state, as.state)
			}
		}
		// Shape invariants.
		switch w.state {
		case waiterStateWaiting:
			if p0scbChanClosed(w.done) {
				t.Fatalf("%s: waiting waiter %d has closed done", event, slot)
			}
			if w.err != nil {
				t.Fatalf("%s: waiting waiter %d has err=%v", event, slot, w.err)
			}
			if slot < p0scbExplicitWaiters {
				if fx.addedExc[slot] {
					if w.prev == nil && w.next == nil && w.frame.lease == nil {
						t.Fatalf("%s: added waiter %d lost frame/list", event, slot)
					}
				} else {
					if w.prev != nil || w.next != nil || w.frame.lease != nil ||
						w.frame.op != nil || len(w.frame.data) != 0 || w.bytes != fx.excBytes[slot] {
						t.Fatalf("%s: unadded waiter %d has residual frame", event, slot)
					}
				}
			}
		case waiterStateGranted:
			if !p0scbChanClosed(w.done) || w.err != nil || w.prev != nil || w.next != nil ||
				w.frame.lease != nil || w.frame.op != nil || len(w.frame.data) != 0 {
				t.Fatalf("%s: granted waiter %d shape invalid", event, slot)
			}
		case waiterStateCanceled:
			if !p0scbChanClosed(w.done) || w.prev != nil || w.next != nil ||
				w.frame.lease != nil || w.frame.op != nil || len(w.frame.data) != 0 {
				t.Fatalf("%s: canceled waiter %d shape invalid", event, slot)
			}
		case waiterStateClosed:
			if !p0scbChanClosed(w.done) || w.err == nil || w.prev != nil || w.next != nil ||
				w.frame.lease != nil || w.frame.op != nil || len(w.frame.data) != 0 {
				t.Fatalf("%s: closed waiter %d shape invalid", event, slot)
			}
		default:
			t.Fatalf("%s: waiter %d unknown state %d", event, slot, w.state)
		}
	}

	// Explicit waiter consumed/added invariants.
	for i := 0; i < p0scbExplicitWaiters; i++ {
		if fx.addedExc[i] && !fx.consumedExc[i] {
			t.Fatalf("%s: waiter %d added without consumption", event, i)
		}
		if !fx.consumedExc[i] {
			if fx.excWaiters[i].state != waiterStateWaiting || fx.excWaiters[i].frame.lease != nil ||
				fx.consumedExc[i] {
				t.Fatalf("%s: unconsumed waiter %d mutated", event, i)
			}
		}
		if !fx.addedExc[i] && fx.consumedExc[i] {
			// Rejected waiter injection leaves waiter untouched and lease owned.
			if fx.excWaiters[i].state != waiterStateWaiting {
				t.Fatalf("%s: rejected waiter %d state changed to %d", event, i, fx.excWaiters[i].state)
			}
			if l := fx.leases[p0scbSyncOps+i]; l.State() != clientstate.LeaseOwned || fx.releases[p0scbSyncOps+i] != 0 {
				t.Fatalf("%s: rejected waiter %d lease state=%d releases=%d",
					event, i, l.State(), fx.releases[p0scbSyncOps+i])
			}
		}
	}

	// Lease conservation: exactly-once release and reference counts.
	for i := range fx.leases {
		st := fx.leases[i].State()
		rel := fx.releases[i]
		if rel < 0 || rel > 1 {
			t.Fatalf("%s: lease %d release count=%d", event, i, rel)
		}
		if st == clientstate.LeaseReleased {
			if rel != 1 {
				t.Fatalf("%s: released lease %d releases=%d", event, i, rel)
			}
			if leaseRefs[i] != 0 {
				t.Fatalf("%s: released lease %d still referenced %d", event, i, leaseRefs[i])
			}
		} else {
			if rel != 0 {
				t.Fatalf("%s: unreleased lease %d releases=%d state=%d", event, i, rel, st)
			}
			switch st {
			case clientstate.LeaseOwned:
				if leaseRefs[i] != 0 {
					t.Fatalf("%s: owned lease %d referenced %d", event, i, leaseRefs[i])
				}
			case clientstate.LeaseQueued:
				if leaseRefs[i] != 1 {
					t.Fatalf("%s: queued lease %d refs=%d, want 1", event, i, leaseRefs[i])
				}
			default:
				t.Fatalf("%s: lease %d in non-quiescent state %d", event, i, st)
			}
		}
		if before.leases[i].state == clientstate.LeaseReleased &&
			st != clientstate.LeaseReleased {
			t.Fatalf("%s: lease %d state resurrected from released", event, i)
		}
		if before.leases[i].releases > rel {
			t.Fatalf("%s: lease %d release count regressed", event, i)
		}
	}

	// Per-op result exactly-once and terminal monotonicity.
	for i := 0; i < p0scbSyncOps; i++ {
		op := fx.ops[i]
		bs, as := before.ops[i], after.ops[i]
		resLen := len(op.result)
		if cap(op.result) != 1 {
			t.Fatalf("%s: op %d result cap=%d", event, i, cap(op.result))
		}
		if resLen < 0 || resLen > 1 {
			t.Fatalf("%s: op %d result len=%d out of bounds", event, i, resLen)
		}
		if fx.resultSends[i] < 0 || fx.resultSends[i] > 1 {
			t.Fatalf("%s: op %d result sends=%d", event, i, fx.resultSends[i])
		}
		if fx.resultReads[i] < 0 || fx.resultReads[i] > fx.resultSends[i] {
			t.Fatalf("%s: op %d reads=%d sends=%d", event, i, fx.resultReads[i], fx.resultSends[i])
		}
		if resLen != fx.resultSends[i]-fx.resultReads[i] {
			t.Fatalf("%s: op %d result len=%d sends=%d reads=%d",
				event, i, resLen, fx.resultSends[i], fx.resultReads[i])
		}
		if fx.resultSends[i] < bs.sends || fx.resultReads[i] < bs.reads ||
			fx.resultSends[i] > as.sends || fx.resultReads[i] > as.reads {
			t.Fatalf("%s: op %d result counters inconsistent with snapshots", event, i)
		}
		// Terminal op state monotonic (done/canceled are terminal; canceled may
		// settle to done via production failLockedWithError, never back to live).
		isTerm := func(st syncOpState) bool { return st == syncOpDone || st == syncOpCanceled }
		if isTerm(bs.state) && !isTerm(op.state) {
			t.Fatalf("%s: op %d terminal state regressed %d -> %d", event, i, bs.state, op.state)
		}
		if bs.state == syncOpDone && op.state != syncOpDone {
			t.Fatalf("%s: op %d done state changed to %d", event, i, op.state)
		}
		if bs.state == syncOpCanceled && (op.state == syncOpQueued || op.state == syncOpWriting) {
			t.Fatalf("%s: op %d canceled state rewound to %d", event, i, op.state)
		}
		legal := false
		switch bs.state {
		case syncOpQueued:
			legal = op.state == syncOpQueued || op.state == syncOpWriting ||
				op.state == syncOpDone || op.state == syncOpCanceled
		case syncOpWriting:
			legal = op.state == syncOpWriting || op.state == syncOpDone
		case syncOpDone:
			legal = op.state == syncOpDone
		case syncOpCanceled:
			legal = op.state == syncOpCanceled || op.state == syncOpDone
		}
		if !legal {
			t.Fatalf("%s: op %d illegal transition %d -> %d", event, i, bs.state, op.state)
		}
	}

	// Monotonic nonnegative counters and drain/fatal close-like flags.
	if enqueued < before.enqueued || written < before.written ||
		rejected < before.rejected || waitTimeouts < before.waitTimeouts ||
		closedFrames < before.closedFrames {
		t.Fatalf("%s: monotonic queue counters regressed", event)
	}
	if lastDropped < 0 {
		t.Fatalf("%s: negative lastDropped=%d", event, lastDropped)
	}
	if before.fatalErrClass != p0scbErrNone && after.fatalErrClass != before.fatalErrClass {
		t.Fatalf("%s: fatal flag changed after set", event)
	}
	if before.closing && !after.closing {
		t.Fatalf("%s: closing flag cleared", event)
	}
	if before.drainCanceled && !after.drainCanceled {
		t.Fatalf("%s: drainCanceled flag cleared", event)
	}
	if before.drainErrClass != p0scbErrNone && after.drainErrClass != before.drainErrClass {
		t.Fatalf("%s: drainErr changed after set", event)
	}

	// Terminal drain: every submitted/accepted lease must be released once
	// (rejected waiter injections leave their unused lease owned).
	drained := after.count == 0 && after.inFlightCount == 0 && len(after.order) == 0
	if drained {
		for i := 0; i < p0scbSyncOps; i++ {
			if after.ops[i].submitted && after.leases[i].state != clientstate.LeaseReleased {
				t.Fatalf("%s: drained op %d lease state=%d", event, i, after.leases[i].state)
			}
		}
		for i := 0; i < p0scbExplicitWaiters; i++ {
			if after.exc[i].added && after.leases[p0scbSyncOps+i].state != clientstate.LeaseReleased {
				t.Fatalf("%s: drained waiter %d lease state=%d", event, i, after.leases[p0scbSyncOps+i].state)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Explorer and tests.
// ---------------------------------------------------------------------------

type p0scbNode struct {
	snap  p0scbSnap
	depth int
}

func p0scbExplore(t *testing.T, cfg p0scbConfig) (states, transitions, attempted, maxDepth int) {
	t.Helper()
	events := p0scbEvents()
	rootFx := p0scbNewFixture(cfg)
	rootSnap := p0scbSnapshot(rootFx)
	rootKey := p0scbKey(rootSnap)
	// Verify materialization round-trip.
	matRoot := p0scbMaterialize(rootSnap)
	if got := p0scbKey(p0scbSnapshot(matRoot)); got != rootKey {
		t.Fatalf("root materialize key mismatch:\n got=%s\nwant=%s", got, rootKey)
	}
	p0scbCheckInvariants(t, rootFx, rootSnap, rootSnap, "root")

	visited := map[string]struct{}{rootKey: {}}
	queue := []p0scbNode{{snap: rootSnap}}
	states = 1
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.depth > maxDepth {
			maxDepth = cur.depth
		}
		// Use cur.snap as the "before" state to avoid a redundant snapshot and
		// channel peek per edge; materialization is round-trip verified at the
		// root, and every new state is derived from a real production transition.
		for _, ev := range events {
			attempted++
			if !p0scbPossible(cur.snap, ev) {
				continue
			}
			fx := p0scbMaterialize(cur.snap)
			before := cur.snap
			if !p0scbApply(t, fx, ev) {
				t.Fatalf("event %s listed as possible but not applicable", ev.name)
			}
			after := p0scbSnapshot(fx)
			p0scbCheckInvariants(t, fx, before, after, ev.name)
			transitions++
			key := p0scbKey(after)
			if _, ok := visited[key]; ok {
				continue
			}
			if len(visited)+1 > p0scbStateSafetyCap {
				t.Fatalf("state space exceeded safety cap %d (states=%d)",
					p0scbStateSafetyCap, len(visited))
			}
			visited[key] = struct{}{}
			states++
			queue = append(queue, p0scbNode{snap: after, depth: cur.depth + 1})
		}
	}
	return states, transitions, attempted, maxDepth
}

func TestP0StateSpaceCombined(t *testing.T) {
	totalStates, totalTransitions, totalAttempted := 0, 0, 0
	events := p0scbEvents()
	for _, cfg := range p0scbConfigs {
		t.Run(fmt.Sprintf("size%d", cfg.queueSize), func(t *testing.T) {
			states, transitions, attempted, maxDepth := p0scbExplore(t, cfg)
			t.Logf("p0scb combined config=%+v: states=%d transitions=%d attempted=%d maxDepth=%d events=%d",
				cfg, states, transitions, attempted, maxDepth, len(events))
			if states <= 1 {
				t.Fatal("combined explorer visited no transitions")
			}
			totalStates += states
			totalTransitions += transitions
			totalAttempted += attempted
		})
	}
	t.Logf("p0scb combined total: states=%d transitions=%d attempted=%d configs=%d events=%d safetyCap=%d",
		totalStates, totalTransitions, totalAttempted, len(p0scbConfigs), len(events), p0scbStateSafetyCap)
}

// TestP0StateSpaceCombinedReachablePaths asserts key combined paths across both
// queue sizes and close/drain flags while preserving all invariants.
func TestP0StateSpaceCombinedReachablePaths(t *testing.T) {
	seqs := [][]string{
		{"enqueue-op0-direct", "pop", "write-success", "read-op0-result"},
		{"enqueue-op0-wait", "pop", "write-success", "read-op0-result"},
		{"enqueue-op0-direct", "enqueue-op1-direct", "pop", "write-success", "pop", "write-success", "read-op0-result"},
		{"enqueue-waiter0", "enqueue-waiter1", "grant-waiters", "pop", "write-success"},
		{"enqueue-waiter0", "cancel-waiting-slot0"},
		{"enqueue-waiter0", "timeout-waiting-slot0"},
		{"enqueue-waiter0", "enqueue-waiter1", "timeout-waiting-slot0"},
		{"enqueue-waiter0", "close-waiters", "cancel-closed"},
		{"enqueue-waiter0", "grant-waiters", "cancel-granted"},
		{"enqueue-waiter0", "grant-waiters", "pop", "queue-fail"},
		{"enqueue-op0-direct", "cancel-op0-queued", "pop"},
		{"enqueue-op0-direct", "pop", "cancel-op0-writing", "write-fail"},
		{"enqueue-op0-direct", "pop", "write-fail"},
		{"enqueue-op0-direct", "begin-close", "force-drain-timeout", "pop", "write-fail"},
		{"enqueue-op0-direct", "begin-close", "force-drain-canceled", "pop", "write-success"},
		{"enqueue-waiter0", "begin-close", "queue-fail"},
	}
	events := p0scbEvents()
	byName := make(map[string]p0scbEvent, len(events))
	for _, ev := range events {
		byName[ev.name] = ev
	}
	for _, cfg := range p0scbConfigs {
		allSeqs := seqs
		if cfg.queueSize == 2 {
			// Fill the queue so the dynamic op-wait waiter stays waiting and can
			// be canceled while waiting.
			allSeqs = append(append([][]string(nil), seqs...), []string{
				"enqueue-op1-direct", "enqueue-waiter0", "enqueue-op0-wait",
				"cancel-waiting-slot2",
			})
		} else {
			// size=3 fits op1 + waiter0 + dynamic op0 waiter, exercising dynamic
			// waiter creation and grant through production grantWaitersLocked.
			allSeqs = append(append([][]string(nil), seqs...), []string{
				"enqueue-op1-direct", "enqueue-waiter0", "enqueue-op0-wait",
				"cancel-granted",
			})
		}
		for _, seq := range allSeqs {
			fx := p0scbNewFixture(cfg)
			for _, name := range seq {
				ev, ok := byName[name]
				if !ok {
					t.Fatalf("unknown event %q", name)
				}
				before := p0scbSnapshot(fx)
				if !p0scbApply(t, fx, ev) {
					t.Fatalf("config=%+v sequence=%v: event %q not applicable", cfg, seq, name)
				}
				after := p0scbSnapshot(fx)
				p0scbCheckInvariants(t, fx, before, after, name)
			}
		}
	}
}
