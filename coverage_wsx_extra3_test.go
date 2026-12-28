package ws

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"crypto/rand"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestExtraSpaceFatherAdapterErrorBranches(t *testing.T) {
	makeCycle := func(childName, parentName string) (*Space, *Space) {
		c, _ := NewSpace(childName, nil)
		p, _ := NewSpace(parentName, nil)
		ad := adapterForOwner(nil)
		keyC := ad.key(childName)
		keyP := ad.key(parentName)
		if err := ad.manager.EnsureSpace(keyC); err != nil {
			t.Fatal(err)
		}
		if err := ad.manager.EnsureSpace(keyP); err != nil {
			t.Fatal(err)
		}
		if err := ad.manager.SetParent(keyP, keyC); err != nil {
			t.Fatalf("setup parent cycle: %v", err)
		}
		return c, p
	}
	c1, p1 := makeCycle("err-child-1", "err-parent-1")
	c1.SetFatherSpace(p1)
	// unchecked error swallowed
	if err := c1.SetFatherSpaceChecked(p1); err == nil {
		t.Fatal("unchecked/checked pair should report father cycle")
	}
	c2, p2 := makeCycle("err-child-2", "err-parent-2")
	if err := c2.SetFatherSpaceChecked(p2); err == nil {
		t.Fatal("SetFatherSpaceChecked should report father cycle")
	}
}

func TestExtraTLSCloneEd25519AndWriterPoolLeftovers(t *testing.T) {
	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cp := cloneX509CertificateFallback(&x509.Certificate{PublicKey: edPub})
	if _, ok := cp.PublicKey.(ed25519.PublicKey); !ok {
		t.Fatalf("ed25519 clone type = %T", cp.PublicKey)
	}

	// writer pool stop nil ctx nonnil scheduler.
	sNilCtx := newWriterPoolScheduler(1, 0, 0)
	if err := sNilCtx.stop(nil); err != nil {
		t.Fatalf("stop nil ctx = %v", err)
	}

	// popShardLocked trailing head reset with incomplete stale batch (<64).
	c := &Client{ID: 1}
	s := newWriterPoolScheduler(1, 0, 0)
	sh := &s.shards[0]
	sh.ready = []writerPoolToken{{client: c, epoch: 1}, {client: c, epoch: 2}}
	sh.queued = map[*Client]uint64{}
	if _, ok := s.popShardLocked(sh); ok {
		t.Fatal("stale ready should not pop")
	}
	if sh.head != 0 || len(sh.ready) != 0 {
		t.Fatalf("trailing reset head=%d len=%d", sh.head, len(sh.ready))
	}

	// tryPopShards negative start with multi-shard.
	sMulti := newWriterPoolScheduler(2, 1, 0)
	if _, ok := sMulti.tryPopShards(-1); ok {
		t.Fatal("empty multi shard pop should fail")
	}

	// timeout classifier true branch.
	if !isWriterPoolTimeoutError(context.DeadlineExceeded) {
		t.Fatal("deadline exceeded should be timeout")
	}

	// nextTokenFor stopCh closed + token appears between tries.
	s477 := newWriterPoolScheduler(2, 1, 0)
	close(s477.stopCh)
	sh0 := &s477.shards[0]
	tokClient := &Client{ID: 77}
	var stopToggle atomic.Bool
	go func() {
		for !stopToggle.Load() {
			sh0.state.Store(0)
			sh0.state.Store(writerPoolShardReadyInc | writerPoolShardPendingInc)
		}
	}()
	for i := 0; i < 200000; i++ {
		sh0.mu.Lock()
		sh0.ready = []writerPoolToken{{client: tokClient, epoch: 1}}
		sh0.queued = map[*Client]uint64{tokClient: 1}
		sh0.head = 0
		sh0.mu.Unlock()
		_, _ = s477.nextTokenFor(0, false)
	}
	stopToggle.Store(true)

	// schedulePoolWrite CAS failure continue branch.
	pool := newWriterPoolScheduler(1, 0, 0)
	pool.stopping.Store(true)
	cc := &Client{ID: 88}
	cc.writerPoolSched.Store(pool)
	stop2 := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop2:
				return
			default:
			}
			cc.writerPoolState.Store(int32(writerPoolIdle))
			cc.writerPoolState.Store(int32(writerPoolScheduled))
		}
	}()
	for i := 0; i < 200000; i++ {
		cc.writerPoolState.Store(int32(writerPoolIdle))
		cc.schedulePoolWrite()
	}
	close(stop2)
	runtime.Gosched()
}

type extraAuthClock struct {
	now time.Time
	ch  chan time.Time
}

func (c *extraAuthClock) Now() time.Time                         { return c.now }
func (c *extraAuthClock) Since(t time.Time) time.Duration        { return c.now.Sub(t) }
func (c *extraAuthClock) NewTimer(time.Duration) clock.Timer     { return extraAuthTimer{ch: c.ch} }
func (c *extraAuthClock) NewTicker(d time.Duration) clock.Ticker { return clock.Real{}.NewTicker(d) }
func (c *extraAuthClock) AfterFunc(time.Duration, func()) clock.StopFunc {
	return func() bool { return false }
}

type extraAuthTimer struct{ ch chan time.Time }

func (t extraAuthTimer) C() <-chan time.Time      { return t.ch }
func (t extraAuthTimer) Stop() bool               { return true }
func (t extraAuthTimer) Reset(time.Duration) bool { return false }

func TestExtraStopNotifyAndCloseRaceBranches(t *testing.T) {
	// prepareStopNotifier second state check under lock.
	srv := covManualServer()
	srv.stopNotifyMu.Lock()
	type res struct {
		n  *stopNotifier
		ok bool
	}
	ch := make(chan res, 1)
	go func() {
		n, ok := srv.prepareStopNotifier(normalizeStopNotifyConfig(nil))
		ch <- res{n, ok}
	}()
	waitForCondition(t, time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "prepareStopNotifier") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, "prepareStopNotifier did not block on stopNotifyMu")
	atomic.StoreInt32(&srv.state, serverStateStopped)
	srv.stopNotifyMu.Unlock()
	out := <-ch
	if out.ok || out.n != nil {
		t.Fatalf("stopped prepare = %v,%v", out.n, out.ok)
	}

	// enqueueStopNotifyError stopping check after prepare: toggle race.
	srv2 := covManualServer()
	n := &stopNotifier{
		server:         srv2,
		errorQueueSize: 1 << 30,
		queueSize:      32,
		slotWake:       make(chan struct{}),
	}
	n.cond = sync.NewCond(&n.mu)
	srv2.stopNotify = n
	cfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async"})
	var stopTog atomic.Bool
	go func() {
		for !stopTog.Load() {
			n.mu.Lock()
			n.stopping = !n.stopping
			n.mu.Unlock()
		}
	}()
	for i := 0; i < 100000; i++ {
		_ = srv2.enqueueStopNotifyError(&Client{ID: 1}, func(EventError, error) {}, DATA_SCHEMA_ERROR, errors.New("x"), cfg)
		if i%64 == 0 {
			n.mu.Lock()
			n.errorQueue = nil
			n.mu.Unlock()
		}
	}
	stopTog.Store(true)
	waitForCondition(t, time.Second, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		return true
	}, "acquire notify mutex")
	n.mu.Lock()
	n.stopping = false
	n.mu.Unlock()

	// finalizeCallbackPhase already-finalized with entry/server -> releaseStopCallback.
	srv3 := covManualServer()
	cFin := covNewClient(940, nil, srv3)
	cFin.OnError = func(EventError, error) {}
	o := &closeOutcome{}
	entry := &closingEntry{done: make(chan struct{}), client: cFin, outcome: o, slotState: closingSlotAdmitted, committed: true}
	_ = cFin.finalizeCloseOutcome(o, srv3, nil, nil, false, entry)
	if err := cFin.finalizeCallbackPhase(o, srv3, false, false, entry); err != nil {
		t.Fatalf("already finalized phase = %v", err)
	}

	// closeForStopAsync admitStopCallback errStopNotifierStopped via ctx.Err hook.
	srv4 := covManualServer()
	n4 := &stopNotifier{server: srv4, errorQueueSize: 8, queueSize: 8, slotWake: make(chan struct{})}
	n4.cond = sync.NewCond(&n4.mu)
	srv4.stopNotify = n4
	cFor := covNewClient(941, nil, srv4)
	cFor.OnError = func(EventError, error) {}
	ctx := &extraStopCtx{Context: context.Background(), notify: n4}
	if err := cFor.closeForStopAsync(ctx, cfg); err != nil {
		t.Fatalf("closeForStopAsync = %v", err)
	}
	if !n4.stopping || !cFor.isClosedStatus(cFor.getStatus()) {
		t.Fatal("closeForStopAsync should stop notifier path and close client")
	}

	// closeInternalAsync admitStopCallback errStopNotifierStopped via closingMu pause.
	srv5 := covManualServer()
	n5 := &stopNotifier{server: srv5, errorQueueSize: 8, queueSize: 8, slotWake: make(chan struct{})}
	n5.cond = sync.NewCond(&n5.mu)
	srv5.stopNotify = n5
	cAsync := covNewClient(942, nil, srv5)
	cAsync.OnError = func(EventError, error) {}
	srv5.closingMu.Lock()
	done := make(chan error, 1)
	go func() { done <- cAsync.closeInternalAsync(cfg) }()
	waitForCondition(t, time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "admitStopCallback") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, "admitStopCallback did not block on closingMu")
	n5.mu.Lock()
	n5.stopping = true
	n5.mu.Unlock()
	srv5.closingMu.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("closeInternalAsync stopped notifier = %v", err)
	}
}

type extraStopCtx struct {
	context.Context
	notify *stopNotifier
	once   sync.Once
}

func (c *extraStopCtx) Err() error {
	c.once.Do(func() {
		c.notify.mu.Lock()
		c.notify.stopping = true
		c.notify.mu.Unlock()
	})
	return nil
}

func TestExtraInvokeAuthTimerFinishedBranch(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)

	s := covManualServer()
	s.config = &WSConfig{AuthTimeoutSeconds: 5}
	s.cfg = s.config
	c := covNewClient(950, nil, s)
	c.OnError = func(EventError, error) {}
	for i := 0; i < 200; i++ {
		clk := &extraAuthClock{now: time.Unix(100, 0), ch: make(chan time.Time)}
		c.hbClock = clk
		started := make(chan struct{})
		s.OnAuth = func(*Client, *[]byte) error {
			close(started)
			close(clk.ch)
			return nil
		}
		done := make(chan error, 1)
		data := []byte("auth")
		go func() {
			_, _ = c.invokeAuth(s, &data)
			done <- nil
		}()
		<-started
		<-done
	}
	waitForCondition(t, time.Second, func() bool { return s.authResidual.Load() == 0 }, "auth residual did not drain")
}
