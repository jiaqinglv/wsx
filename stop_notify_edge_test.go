package ws

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

type stopNotifyTestCtx struct {
	deadline time.Time
	hasDL    bool
	done     <-chan struct{}
	err      error
}

func (c stopNotifyTestCtx) Deadline() (time.Time, bool) { return c.deadline, c.hasDL }
func (c stopNotifyTestCtx) Done() <-chan struct{}       { return c.done }
func (c stopNotifyTestCtx) Err() error                  { return c.err }
func (c stopNotifyTestCtx) Value(any) any               { return nil }

func TestStopNotifyHelperEdgeBranches(t *testing.T) {
	if got := normalizeStopNotifyConfig(nil); got.mode != "sync" || got.workers != 4 ||
		got.queueSize != 1024 || got.errorQueueSize != 256 || got.timeout != 5*time.Second {
		t.Fatalf("nil normalize = %+v", got)
	}
	cfg := covValidConfig()
	cfg.StopNotifyMode = "weird"
	cfg.StopNotifyWorkers = 100
	cfg.StopNotifyQueueSize = 1 << 30
	cfg.StopNotifyErrorQueueSize = 1 << 30
	cfg.StopNotifyTimeoutSeconds = 1000
	got := normalizeStopNotifyConfig(cfg)
	if got.mode != "sync" || got.workers != maxStopNotifyWorkers ||
		got.queueSize != maxStopNotifyQueueSize || got.errorQueueSize != maxStopNotifyErrorQueueSize ||
		got.timeout != time.Duration(maxStopNotifyTimeoutSeconds)*time.Second {
		t.Fatalf("clamped normalize = %+v", got)
	}
	if got := (*Client)(nil).effectiveStopNotifyConfig(); got.mode != "sync" {
		t.Fatalf("nil client stop notify config = %+v", got)
	}
	if (*Server)(nil).currentStopNotifier() != nil {
		t.Fatal("nil server notifier should be nil")
	}
	if n, ok := (*Server)(nil).prepareStopNotifier(normalizeStopNotifyConfig(nil)); n != nil || ok {
		t.Fatalf("nil server prepare = %v,%v", n, ok)
	}
	stopped := covManualServer()
	atomic.StoreInt32(&stopped.state, serverStateStopped)
	if n, ok := stopped.prepareStopNotifier(normalizeStopNotifyConfig(cfg)); n != nil || ok {
		t.Fatalf("stopped server prepare = %v,%v", n, ok)
	}

	closeClosingEntryDoneLocked(nil)
	closeClosingEntryDoneLocked(&closingEntry{})
	closedEntry := &closingEntry{done: make(chan struct{})}
	close(closedEntry.done)
	closeClosingEntryDoneLocked(closedEntry)

	if err := joinPendingErrors(); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("pending only err = %v", err)
	}
	if err := joinPendingErrors(ErrStopCallbacksPending); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("pending duplicate err = %v", err)
	}
	if err := joinPendingErrors(context.Canceled); !errors.Is(err, ErrStopCallbacksPending) || !errors.Is(err, context.Canceled) {
		t.Fatalf("pending joined err = %v", err)
	}

	if entry, owner, err := (*Server)(nil).admitStopCallback(nil, nil, nil, nil, time.Time{}, 0); entry != nil || owner || err != nil {
		t.Fatalf("nil admit = %v,%v,%v", entry, owner, err)
	}
	srv := covManualServer()
	asyncCfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async", StopNotifyWorkers: 1})
	notify, ok := srv.prepareStopNotifier(asyncCfg)
	if !ok || notify == nil {
		t.Fatal("prepare notifier failed")
	}
	c := covNewClient(9970, nil, srv)
	outcome := c.ensureCloseOutcome()
	entry, owner, err := srv.admitStopCallback(nil, c, outcome, notify, time.Now().Add(time.Second), 7)
	if err != nil || !owner || entry == nil {
		t.Fatalf("first admit = %v,%v,%v", entry, owner, err)
	}
	entryAgain, ownerAgain, errAgain := srv.admitStopCallback(nil, c, outcome, notify, time.Now().Add(time.Second), 8)
	if errAgain != nil || ownerAgain || entryAgain != entry {
		t.Fatalf("second admit = %v,%v,%v", entryAgain, ownerAgain, errAgain)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	c2 := covNewClient(9971, nil, srv)
	if entry, owner, err := srv.admitStopCallback(canceled, c2, c2.ensureCloseOutcome(), notify, time.Now().Add(time.Second), 0); entry != nil || owner || !errors.Is(err, ErrStopCallbacksPending) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admit = %v,%v,%v", entry, owner, err)
	}
	srv.releaseStopCallback(entry, nil)
	srv.shutdownStopNotifier(time.Now().Add(2 * time.Second))

	// waitForStopSlot edges.
	if err := waitForStopSlot(nil, make(chan struct{}), time.Now().Add(-time.Second)); !errors.Is(err, errStopSlotWaitTimeout) {
		t.Fatalf("past deadline slot wait = %v", err)
	}
	if err := waitForStopSlot(canceled, make(chan struct{}), time.Now().Add(-time.Second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("past deadline canceled slot wait = %v", err)
	}
	wake := make(chan struct{})
	close(wake)
	if err := waitForStopSlot(nil, wake, time.Now().Add(time.Second)); err != nil {
		t.Fatalf("wake slot wait = %v", err)
	}
	if err := waitForStopSlot(canceled, make(chan struct{}), time.Time{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx-done slot wait = %v", err)
	}
	customCtx := stopNotifyTestCtx{err: context.Canceled}
	if err := waitForStopSlot(customCtx, make(chan struct{}), time.Now().Add(10*time.Millisecond)); !errors.Is(err, context.Canceled) {
		t.Fatalf("timer ctx-err slot wait = %v", err)
	}

	// submitStopTerminal nil/no-notifier guard branches.
	(*Server)(nil).submitStopTerminal(nil)
	srv.submitStopTerminal(nil)
	srv.submitStopTerminal(&closingEntry{})
	srvNoNotify := covManualServer()
	srvNoNotify.submitStopTerminal(&closingEntry{outcome: &closeOutcome{}, client: &Client{ID: 1}})

	// releaseStopCallback guard/no-notifier/idempotent branches.
	(*Server)(nil).releaseStopCallback(nil, nil)
	srvNoNotify.releaseStopCallback(nil, nil)
	srvNoNotify.releaseStopCallback(&closingEntry{}, nil)
	nClient := covNewClient(9972, nil, nil)
	nEntry := &closingEntry{done: make(chan struct{}), client: nClient, slotState: closingSlotAdmitted, hasStopWorker: true}
	if srvNoNotify.closingClients == nil {
		srvNoNotify.closingClients = make(map[int64]*closingEntry)
	}
	srvNoNotify.closingClients[nClient.ID] = nEntry
	srvNoNotify.releaseStopCallback(nEntry, nil)
	if srvNoNotify.closingClients[nClient.ID] != nEntry {
		t.Fatal("worker-owned admitted entry removed before workerDone")
	}
	srvNoNotify.releaseStopCallback(nEntry, nil) // idempotent finalized path
	srvNoNotify.unmarkClosingClient(nClient.ID)
	if _, ok := srvNoNotify.closingClients[nClient.ID]; ok {
		t.Fatal("entry not removed after workerDone+finalized")
	}

	// closingEntryForClient / waitClientResourceReady branches.
	if (*Server)(nil).closingEntryForClient(nil) != nil {
		t.Fatal("nil closingEntryForClient")
	}
	if srv.closingEntryForClient(nil) != nil || srv.closingEntryForClient(covNewClient(9973, nil, nil)) != nil {
		t.Fatal("missing closingEntryForClient should be nil")
	}
	if err := (*Server)(nil).waitClientResourceReady(nil, nil, time.Time{}); err != nil {
		t.Fatalf("nil waitClientResourceReady: %v", err)
	}
	if err := srv.waitClientResourceReady(nil, nil, time.Time{}); err != nil {
		t.Fatalf("nil client waitClientResourceReady: %v", err)
	}
	if err := srv.waitClientResourceReady(context.Background(), covNewClient(9974, nil, srv), time.Now()); err != nil {
		t.Fatalf("no outcome waitClientResourceReady: %v", err)
	}

	// abortStopCallbackAdmission / outcomeFinalError branches.
	(*Server)(nil).abortStopCallbackAdmission(nil, nil)
	srv.abortStopCallbackAdmission(nil, nil)
	if outcomeFinalError(nil) != nil {
		t.Fatal("nil outcomeFinalError should be nil")
	}
	baseSentinel := errors.New("base")
	for _, tc := range []struct {
		name string
		o    *closeOutcome
	}{
		{"nil", nil},
		{"closeDone", func() *closeOutcome {
			o := &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{}), baseErr: baseSentinel, callbackErr: errors.New("cb")}
			close(o.resourceDone)
			close(o.closeDone)
			return o
		}()},
		{"resourceDone", func() *closeOutcome {
			o := &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{}), baseErr: baseSentinel}
			close(o.resourceDone)
			return o
		}()},
		{"open", &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{})}},
	} {
		t.Run("abort_"+tc.name, func(t *testing.T) {
			cc := covNewClient(int64(9980+len(tc.name)), nil, nil)
			ee := &closingEntry{done: make(chan struct{}), client: cc, outcome: tc.o, slotState: closingSlotAdmitted}
			srv.closingMu.Lock()
			if srv.closingClients == nil {
				srv.closingClients = make(map[int64]*closingEntry)
			}
			srv.closingClients[cc.ID] = ee
			srv.closingMu.Unlock()
			srv.abortStopCallbackAdmission(ee, tc.o)
			if !ee.finalized {
				t.Fatal("abort did not release slot")
			}
		})
	}

	// enqueueStopNotifyError guards/stopping.
	if (*Server)(nil).enqueueStopNotifyError(nil, nil, PING_ERROR, nil, asyncCfg) {
		t.Fatal("nil server enqueue accepted")
	}
	if srv.enqueueStopNotifyError(nil, nil, PING_ERROR, errors.New("x"), asyncCfg) {
		t.Fatal("nil client enqueue accepted")
	}
	if srv.enqueueStopNotifyError(c, nil, PING_ERROR, errors.New("x"), asyncCfg) {
		t.Fatal("nil handler enqueue accepted")
	}
	if srv.enqueueStopNotifyError(c, func(EventError, error) {}, PING_ERROR, nil, asyncCfg) {
		t.Fatal("nil err enqueue accepted")
	}
	if stopped.enqueueStopNotifyError(c, func(EventError, error) {}, PING_ERROR, errors.New("x"), asyncCfg) {
		t.Fatal("stopped server enqueue accepted")
	}

	// shutdownStopNotifier nil/no-notifier/zero deadline/past deadline.
	(*Server)(nil).shutdownStopNotifier(time.Time{})
	(*Server)(nil).shutdownStopNotifier(time.Now())
	srvNoNotify.shutdownStopNotifier(time.Time{})
	srvNoNotify.shutdownStopNotifier(time.Now().Add(-time.Second))
	srv2 := covManualServer()
	notify2, _ := srv2.prepareStopNotifier(asyncCfg)
	srv2.shutdownStopNotifier(time.Time{})
	<-notify2.exitCh
	srv2.shutdownStopNotifier(time.Now().Add(-time.Second))

	// shutdown timer branch with blocked worker.
	srv3 := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	srv3.OnClosed = func(*Client) error {
		close(started)
		<-release
		return nil
	}
	bc := covNewClient(9990, nil, srv3)
	srv3.clients.Insert(bc.ID, bc)
	bDone := make(chan error, 1)
	go func() { bDone <- bc.Close() }()
	<-started
	srv3.shutdownStopNotifier(time.Now().Add(time.Millisecond))
	close(release)
	<-bDone
	srv3.shutdownStopNotifier(time.Time{})
}

func TestClientOutcomeHelperEdgeBranches(t *testing.T) {
	if (*Client)(nil).ensureCloseOutcome() != nil {
		t.Fatal("nil ensure outcome should be nil")
	}
	c := covNewClient(9991, nil, nil)
	o := c.ensureCloseOutcome()
	c.closeDone = nil
	if c.ensureCloseOutcome() != o || c.closeDone != o.closeDone {
		t.Fatal("existing outcome did not restore closeDone")
	}
	(*Client)(nil).finishCloseResource(nil, nil)
	c.finishCloseResource(nil, nil)
	if outcomeBaseIfResourceDone(nil) != nil || outcomeBaseIfResourceDone(&closeOutcome{}) != nil {
		t.Fatal("nil outcome base lookup should be nil")
	}
	open := &closeOutcome{resourceDone: make(chan struct{})}
	if outcomeBaseIfResourceDone(open) != nil {
		t.Fatal("open resource base should be nil")
	}
	(*Client)(nil).finalizeCloseOutcome(nil, nil, nil, nil, false, nil)
	c.finalizeCloseOutcome(nil, nil, nil, nil, false, nil)
	if c.currentCloseOutcome() == nil {
		t.Fatal("current outcome missing")
	}
	if (*Client)(nil).currentCloseOutcome() != nil {
		t.Fatal("nil current outcome should be nil")
	}

	// reportAsyncNotifyError edges.
	(*Client)(nil).reportAsyncNotifyError(CLOSE_ERROR, nil)
	c.reportAsyncNotifyError(CLOSE_ERROR, nil)
	noHandler := covNewClient(9992, nil, nil)
	noHandler.OnError = nil
	noHandler.reportAsyncNotifyError(CLOSE_ERROR, errors.New("no handler"))
	handlerClient := covNewClient(9993, nil, nil)
	var handled atomic.Int32
	handlerClient.OnError = func(EventError, error) { handled.Add(1) }
	handlerClient.reportAsyncNotifyError(CLOSE_ERROR, errors.New("queued"))
	waitForCondition(t, time.Second, func() bool { return handled.Load() == 1 }, "reportAsync fallback queue did not run")

	// finishClosePanic nil receiver / panic cleanup variants.
	(*Client)(nil).finishClosePanic(false, nil, nil, nil)
	called := false
	calledSrv := covManualServer()
	calledSrv.OnClosed = func(*Client) error { called = true; return nil }
	pc := covNewClient(9994, nil, calledSrv)
	oc := pc.ensureCloseOutcome()
	pc.completeCloseAfterResource(false, calledSrv, oc, nil)
	if called {
		t.Fatal("completeCloseAfterResource(notify=false) called OnClosed")
	}
	if cb, pe := pc.runOnClosed(nil); cb != nil || pe != nil {
		t.Fatal("nil runOnClosed should return nil")
	}
	if cb, pe := pc.runOnClosed(calledSrv); cb != nil || pe != nil || !called {
		t.Fatalf("direct runOnClosed = %v,%v called=%v", cb, pe, called)
	}
	// runOnClosed nil OnClosed + duplicate CAS.
	nilCB := covNewClient(9995, nil, covManualServer())
	nilCB.WSServer.OnClosed = nil
	if cb, pe := nilCB.runOnClosed(nilCB.WSServer); cb != nil || pe != nil {
		t.Fatalf("nil OnClosed callback = %v,%v", cb, pe)
	}
	nilCB.WSServer.OnClosed = func(*Client) error { return nil }
	if cb, pe := nilCB.runOnClosed(nilCB.WSServer); cb != nil || pe != nil {
		t.Fatalf("first OnClosed = %v,%v", cb, pe)
	}
	if cb, pe := nilCB.runOnClosed(nilCB.WSServer); cb != nil || pe != nil {
		t.Fatalf("second OnClosed = %v,%v", cb, pe)
	}

	(*Client)(nil).submitAsyncTerminal(nil, nil)
	c.submitAsyncTerminal(nil, nil)
	c.submitAsyncTerminal(covManualServer(), nil)
	if (*Client)(nil).closeInternalSync(true) != nil {
		t.Fatal("nil closeInternalSync should be nil")
	}

	// asyncCloseConfig edges.
	if _, ok := (*Client)(nil).asyncCloseConfig(); ok {
		t.Fatal("nil asyncCloseConfig should be false")
	}
	syncClient := covNewClient(9996, nil, covManualServer())
	syncClient.config = &WSConfig{StopNotifyMode: "sync"}
	if _, ok := syncClient.asyncCloseConfig(); ok {
		t.Fatal("sync asyncCloseConfig should be false")
	}
	noServer := covNewClient(9997, nil, nil)
	noServer.config = &WSConfig{StopNotifyMode: "async"}
	if _, ok := noServer.asyncCloseConfig(); ok {
		t.Fatal("isolated async config should be false")
	}
	serverSync := covManualServer()
	cAsyncOnSync := covNewClient(9998, nil, serverSync)
	cAsyncOnSync.config = &WSConfig{StopNotifyMode: "async"}
	if _, ok := cAsyncOnSync.asyncCloseConfig(); ok {
		t.Fatal("server sync without notifier should fall back")
	}

	// Wait helper edges.
	if err := c.waitCloseDoneChannel(time.Time{}, nil, nil, nil); err != nil {
		t.Fatalf("nil channel wait = %v", err)
	}
	waitSrv := newStopNotifyAsyncServer(t, nil)
	openCh := make(chan struct{})
	if err := c.waitCloseDoneChannel(time.Now().Add(-time.Second), waitSrv, openCh, nil); !errors.Is(err, ErrStopCallbacksPending) || waitSrv.Stats().StopCallbackWaitTimeout < 1 {
		t.Fatalf("past deadline wait = %v", err)
	}
	shortTimer := time.Now().Add(10 * time.Millisecond)
	if err := c.waitCloseDoneChannel(shortTimer, waitSrv, openCh, nil); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("timer wait = %v", err)
	}
	c.closeDone = make(chan struct{})
	close(c.closeDone)
	if err := c.waitOutcomeCloseDone(time.Now().Add(time.Second), waitSrv, nil); err != nil {
		t.Fatalf("nil outcome closed wait = %v", err)
	}
	// waitCloseResultBounded o.closeDone fallback when c.closeDone nil.
	c2 := covNewClient(9999, nil, nil)
	odo := &closeOutcome{closeDone: make(chan struct{})}
	close(odo.closeDone)
	c2.closeDone = nil
	if err := c2.waitCloseResultBounded(time.Now().Add(time.Second), nil, odo); err != nil {
		t.Fatalf("outcome closeDone fallback = %v", err)
	}

	// waitOutcomeResourceDone branches.
	if waitOutcomeResourceDone(context.Background(), nil, time.Now(), nil) != nil {
		t.Fatal("nil resource outcome wait should be nil")
	}
	if waitOutcomeResourceDone(context.Background(), &closeOutcome{}, time.Now(), nil) != nil {
		t.Fatal("nil resourceDone wait should be nil")
	}
	closedRes := &closeOutcome{resourceDone: make(chan struct{})}
	close(closedRes.resourceDone)
	if err := waitOutcomeResourceDone(context.Background(), closedRes, time.Time{}, nil); err != nil {
		t.Fatalf("closed resource wait = %v", err)
	}
	openRes := &closeOutcome{resourceDone: make(chan struct{})}
	if err := waitOutcomeResourceDone(nil, openRes, time.Now().Add(-time.Second), nil); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("past deadline resource wait = %v", err)
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	resSrv := covManualServer()
	if err := waitOutcomeResourceDone(cancelCtx, openRes, time.Now().Add(time.Second), resSrv); !errors.Is(err, ErrStopCallbacksPending) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled resource wait = %v", err)
	}
	if err := waitOutcomeResourceDone(context.Background(), openRes, time.Now().Add(10*time.Millisecond), resSrv); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("timer resource wait = %v", err)
	}
	asyncRes := &closeOutcome{resourceDone: make(chan struct{})}
	go func() {
		time.Sleep(5 * time.Millisecond)
		close(asyncRes.resourceDone)
	}()
	if err := waitOutcomeResourceDone(context.Background(), asyncRes, time.Time{}, nil); err != nil {
		t.Fatalf("zero deadline async resource wait = %v", err)
	}
	if err := resourceWaitTimeoutError(nil, nil); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("resource timeout nil ctx/server = %v", err)
	}

	// async closed-status reentrant and prepare-fail branches.
	asyncSrv := newStopNotifyAsyncServer(t, func(cfg *WSConfig) { cfg.StopNotifyWorkers = 1 })
	reentrant := covNewClient(10001, nil, asyncSrv)
	testSetClientStatus(reentrant, CLOSED)
	reentrant.onClosedGID.Store(currentGoroutineID())
	if err := reentrant.Close(); !errors.Is(err, ErrCloseInProgress) {
		t.Fatalf("async onClosed reentrant Close = %v", err)
	}
	writerReentrant := covNewClient(10002, nil, asyncSrv)
	testSetClientStatus(writerReentrant, CLOSED)
	writerReentrant.writerGoroutine.Store(currentGoroutineID())
	if err := writerReentrant.Close(); !errors.Is(err, ErrCloseInProgress) {
		t.Fatalf("async writer reentrant Close = %v", err)
	}
	asyncSrv.config.StopNotifyMode = "async"
	atomic.StoreInt32(&asyncSrv.state, serverStateStopped)
	stoppedClient := covNewClient(10003, nil, asyncSrv)
	if stoppedClient.config == nil {
		stoppedClient.config = asyncSrv.configSnapshot().Clone()
	}
	if err := stoppedClient.Close(); err != nil {
		t.Fatalf("closed server async fallback Close = %v", err)
	}

	// prepare-not-ok branch in closeForStopAsync and direct helper edges.
	cfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async", StopNotifyWorkers: 1})
	(*Client)(nil).closeForStopAsync(nil, cfg)
	nilMutexC := &Client{ID: 10004, WSServer: asyncSrv}
	if err := nilMutexC.closeForStopAsync(nil, cfg); err == nil || !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil mutex closeForStopAsync = %v", err)
	}
	noSrv := covNewClient(10005, nil, nil)
	noSrv.config = &WSConfig{StopNotifyMode: "async"}
	if err := noSrv.closeForStopAsync(nil, cfg); err != nil || noSrv.GetStatus() != CLOSED {
		t.Fatalf("no-server closeForStopAsync = %v status=%v", err, noSrv.GetStatus())
	}
	stopped2 := covManualServer()
	atomic.StoreInt32(&stopped2.state, serverStateStopped)
	fs := covNewClient(10006, nil, stopped2)
	fs.config = stopped2.configSnapshot().Clone()
	fs.config.StopNotifyMode = "async"
	if err := fs.closeForStopAsync(context.Background(), cfg); err != nil || fs.GetStatus() != CLOSED {
		t.Fatalf("prepare-fail closeForStopAsync = %v status=%v", err, fs.GetStatus())
	}
	if got := stopPerClientDeadline(nil, time.Second); time.Until(got) <= 0 {
		t.Fatalf("nil ctx deadline = %v", got)
	}
	if got := stopPerClientDeadline(context.Background(), time.Second); time.Until(got) <= 0 {
		t.Fatalf("background ctx deadline = %v", got)
	}

	// closeForStopAsync closed-status branches.
	closedSrv := newStopNotifyAsyncServer(t, func(cfg *WSConfig) { cfg.StopNotifyWorkers = 1 })
	cc1 := covNewClient(10007, nil, closedSrv)
	testSetClientStatus(cc1, CLOSED)
	cc1.ensureCloseOutcome()
	cc1.finishCloseResource(cc1.outcome, nil)
	if err := cc1.closeForStopAsync(context.Background(), cfg); err != nil {
		t.Fatalf("closed resource-ready closeForStopAsync = %v", err)
	}
	cc2 := covNewClient(10008, nil, closedSrv)
	testSetClientStatus(cc2, CLOSED)
	o2 := cc2.ensureCloseOutcome()
	deadlineCtx, dcancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer dcancel()
	if err := cc2.closeForStopAsync(deadlineCtx, cfg); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("closed resource-pending closeForStopAsync = %v", err)
	}
	_ = o2
	closedSrv.shutdownStopNotifier(time.Now().Add(time.Second))

	// closeClientsDetailed async ctx nil/canceled and not-closed branch.
	ccSrv := covManualServer()
	ccAsyncCfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async", StopNotifyWorkers: 1})
	if _, fatal := ccSrv.closeClientsDetailedWithConfig(nil, ccAsyncCfg); fatal != nil {
		t.Fatalf("nil ctx async closeClients = %v", fatal)
	}
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if _, fatal := ccSrv.closeClientsDetailedWithConfig(cctx, ccAsyncCfg); !errors.Is(fatal, context.Canceled) {
		t.Fatalf("canceled async closeClients = %v", fatal)
	}
	ccSrv.shutdownStopNotifier(time.Now().Add(time.Second))

	// closeClientForStopAsync direct edges.
	edgeSrv := covManualServer()
	edgeCfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async", StopNotifyWorkers: 1})
	if err := edgeSrv.closeClientForStopAsync(context.Background(), edgeCfg, nil); err != nil {
		t.Fatalf("nil client async stop close: %v", err)
	}
	if err := edgeSrv.closeClientForStopAsync(context.Background(), edgeCfg, nil); err != nil {
		t.Fatal(err)
	}
	// nil closing entry value returns nil.
	edgeSrv.closingMu.Lock()
	edgeSrv.closingClients = map[int64]*closingEntry{10010: nil}
	edgeSrv.closingMu.Unlock()
	if err := edgeSrv.closeClientForStopAsync(context.Background(), edgeCfg, covNewClient(10010, nil, edgeSrv)); err != nil {
		t.Fatalf("nil entry async stop close: %v", err)
	}
	// wait done error (canceled ctx) and status closed path.
	nr := covNewClient(10011, nil, edgeSrv)
	edgeSrv.closingMu.Lock()
	edgeSrv.closingClients[nr.ID] = &closingEntry{done: make(chan struct{}), hasStopWorker: true}
	edgeSrv.closingMu.Unlock()
	canceledCtx, ccancel2 := context.WithCancel(context.Background())
	ccancel2()
	if err := edgeSrv.closeClientForStopAsync(canceledCtx, edgeCfg, nr); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait-done canceled async stop close: %v", err)
	}
	// status closed after wait done path.
	doneC := covNewClient(10012, nil, edgeSrv)
	testSetClientStatus(doneC, CLOSED)
	doneC.ensureCloseOutcome()
	doneC.finishCloseResource(doneC.outcome, nil)
	entryDone := &closingEntry{done: make(chan struct{}), hasStopWorker: true}
	close(entryDone.done)
	edgeSrv.closingMu.Lock()
	edgeSrv.closingClients[doneC.ID] = entryDone
	edgeSrv.closingMu.Unlock()
	if err := edgeSrv.closeClientForStopAsync(context.Background(), edgeCfg, doneC); err != nil {
		t.Fatalf("status-closed async stop close: %v", err)
	}
	// retry continue branch: done closed, still connected -> loop re-marks and closes.
	retryC := covNewClient(10013, nil, edgeSrv)
	entryRetry := &closingEntry{done: make(chan struct{}), hasStopWorker: true}
	close(entryRetry.done)
	edgeSrv.closingMu.Lock()
	edgeSrv.closingClients[retryC.ID] = entryRetry
	edgeSrv.closingMu.Unlock()
	if err := edgeSrv.closeClientForStopAsync(context.Background(), edgeCfg, retryC); err != nil {
		t.Fatalf("retry async stop close: %v", err)
	}
	if retryC.GetStatus() != CLOSED {
		t.Fatalf("retry async stop close status = %v", retryC.GetStatus())
	}
	edgeSrv.shutdownStopNotifier(time.Now().Add(time.Second))

	// closeClients async not-closed branch: admitted resource-ready entry but client status CONNECTED.
	notClosedSrv := newStopNotifyAsyncServer(t, func(cfg *WSConfig) { cfg.StopNotifyWorkers = 1 })
	nc := covNewClient(10014, nil, notClosedSrv)
	notClosedSrv.clients.Insert(nc.ID, nc)
	ncOut := nc.ensureCloseOutcome()
	nc.finishCloseResource(ncOut, nil)
	notifyNC, _ := notClosedSrv.prepareStopNotifier(normalizeStopNotifyConfig(notClosedSrv.config))
	ncEntry, _, _ := notClosedSrv.admitStopCallback(nil, nc, ncOut, notifyNC, time.Now().Add(time.Second), 0)
	if _, fatal := notClosedSrv.closeClientsDetailedWithConfig(context.Background(), normalizeStopNotifyConfig(notClosedSrv.config)); fatal == nil {
		t.Fatal("async closeClients should fail for unclosed client")
	}
	notClosedSrv.releaseStopCallback(ncEntry, nil)
	notClosedSrv.shutdownStopNotifier(time.Now().Add(time.Second))

	// clientResourceDoneChannel/Finished edges.
	if clientResourceDoneChannel(nil) != nil {
		t.Fatal("nil resource channel")
	}
	if clientResourceFinished(nil) || clientResourceFinished(covNewClient(10015, nil, nil)) {
		t.Fatal("connected client should not be resource finished")
	}
	closedNoOutcome := covNewClient(10016, nil, nil)
	testSetClientStatus(closedNoOutcome, CLOSED)
	if !clientResourceFinished(closedNoOutcome) {
		t.Fatal("closed no outcome should be finished")
	}
	closedOpen := covNewClient(10017, nil, nil)
	testSetClientStatus(closedOpen, CLOSED)
	oo := closedOpen.ensureCloseOutcome()
	if clientResourceFinished(closedOpen) {
		t.Fatal("closed open resource should not be finished")
	}
	closedOpen.finishCloseResource(oo, nil)
	if !clientResourceFinished(closedOpen) {
		t.Fatal("closed finished resource should be finished")
	}

	// waitCallbackDone direct branches.
	ws := covManualServer()
	if err := ws.waitCallbackDone(context.Background(), nil, time.Time{}); err != nil {
		t.Fatalf("nil callback wait: %v", err)
	}
	closedCh := make(chan struct{})
	close(closedCh)
	if err := ws.waitCallbackDone(context.Background(), closedCh, time.Time{}); err != nil {
		t.Fatalf("closed callback wait: %v", err)
	}
	wctx, wcancel := context.WithCancel(context.Background())
	wcancel()
	if err := ws.waitCallbackDone(wctx, make(chan struct{}), time.Now().Add(time.Second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled callback wait: %v", err)
	}
	if err := ws.waitCallbackDone(context.Background(), make(chan struct{}), time.Now().Add(-time.Second)); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("past deadline callback wait: %v", err)
	}
	if err := ws.waitCallbackDone(context.Background(), make(chan struct{}), time.Now().Add(10*time.Millisecond)); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("timer callback wait: %v", err)
	}
	// ctxDone select branch with future deadline.
	wctx2, wcancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(5 * time.Millisecond)
		wcancel2()
	}()
	if err := ws.waitCallbackDone(wctx2, make(chan struct{}), time.Now().Add(time.Second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctxDone callback wait: %v", err)
	}
	// callbackWaitTimeoutError deadline fallback via custom ctx.
	customDL := stopNotifyTestCtx{deadline: time.Now().Add(-time.Second), hasDL: true, err: nil}
	if err := ws.callbackWaitTimeoutError(customDL, time.Now().Add(-time.Second)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline fallback timeout err: %v", err)
	}
	if err := ws.callbackWaitTimeoutError(nil, time.Time{}); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("nil ctx timeout err: %v", err)
	}

	// clientCloseErrors sorted output.
	sortSrv := covManualServer()
	sortSrv.recordClientCloseError(10, errors.New("ten"))
	sortSrv.recordClientCloseError(2, errors.New("two"))
	sortSrv.recordClientCloseError(5, nil)
	errs := sortSrv.clientCloseErrors()
	if len(errs) != 2 || errs[0].Error() != "two" || errs[1].Error() != "ten" {
		t.Fatalf("sorted close errors = %v", errs)
	}
}

func TestStopNotifyAsyncOwnerReuseAndDirectEdges(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	cfg := normalizeStopNotifyConfig(srv.config)
	c := covNewClient(10100, nil, srv)
	out := c.ensureCloseOutcome()
	notify, _ := srv.prepareStopNotifier(cfg)
	entry, owner, err := srv.admitStopCallback(nil, c, out, notify, time.Now().Add(time.Second), 0)
	if err != nil || !owner {
		t.Fatalf("pre-admit = %v %v", owner, err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	waitGoroutineStackContains(t, "waitOutcomeCloseDone", 1, time.Second, "owner=false Close did not reach outcome wait")
	c.rwMutex.Lock()
	testSetClientStatus(c, CLOSED)
	c.rwMutex.Unlock()
	c.finishCloseResource(out, nil)
	srv.submitStopTerminal(entry)
	if err := <-closeDone; err != nil {
		t.Fatalf("owner=false Close err = %v", err)
	}
	waitForCondition(t, time.Second, func() bool { return srv.Stats().StopCallbacksPending == 0 }, "owner=false Close did not release slot")

	// closeForStopAsync owner=false wait resource path.
	cf := covNewClient(10101, nil, srv)
	outf := cf.ensureCloseOutcome()
	entryF, ownerF, errF := srv.admitStopCallback(nil, cf, outf, notify, time.Now().Add(time.Second), 0)
	if errF != nil || !ownerF {
		t.Fatalf("pre-admit stop = %v %v", ownerF, errF)
	}
	cf.finishCloseResource(outf, nil)
	if err := cf.closeForStopAsync(context.Background(), cfg); err != nil {
		t.Fatalf("owner=false closeForStopAsync err = %v", err)
	}
	srv.releaseStopCallback(entryF, nil)
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
}

func TestStopNotifyAsyncRunOwnerClosedRaceBranches(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	srv.OnClosed = func(*Client) error { return nil }
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, _ := srv.prepareStopNotifier(cfg)
	deadline := time.Now().Add(time.Second)

	// 1) closed status + closeDone closed, waitCallback true/false through abort.
	c1 := covNewClient(10110, nil, srv)
	o1 := c1.ensureCloseOutcome()
	testSetClientStatus(c1, CLOSED)
	c1.signalCloseDone()
	e1, _, _ := srv.admitStopCallback(nil, c1, o1, notify, deadline, 0)
	if err := c1.runAsyncCloseOwner(cfg, e1, o1, deadline, true); err != nil {
		t.Fatalf("closed race wait true = %v", err)
	}
	c1b := covNewClient(10111, nil, srv)
	o1b := c1b.ensureCloseOutcome()
	testSetClientStatus(c1b, CLOSED)
	c1b.signalCloseDone()
	e1b, _, _ := srv.admitStopCallback(nil, c1b, o1b, notify, deadline, 0)
	if err := c1b.runAsyncCloseOwner(cfg, e1b, o1b, deadline, false); err != nil {
		t.Fatalf("closed race wait false = %v", err)
	}

	// 2) closed status + closeDone open, waitCallback true/false.
	c2 := covNewClient(10112, nil, srv)
	o2 := c2.ensureCloseOutcome()
	testSetClientStatus(c2, CLOSED)
	c2.finishCloseResource(o2, nil)
	e2, _, _ := srv.admitStopCallback(nil, c2, o2, notify, deadline, 0)
	if err := c2.runAsyncCloseOwner(cfg, e2, o2, deadline, true); err != nil {
		t.Fatalf("closed race open wait true = %v", err)
	}
	c2b := covNewClient(10113, nil, srv)
	o2b := c2b.ensureCloseOutcome()
	testSetClientStatus(c2b, CLOSED)
	c2b.finishCloseResource(o2b, nil)
	e2b, _, _ := srv.admitStopCallback(nil, c2b, o2b, notify, deadline, 0)
	if err := c2b.runAsyncCloseOwner(cfg, e2b, o2b, deadline, false); err != nil {
		t.Fatalf("closed race open wait false = %v", err)
	}
	// 3) closeDone nil branch: outcome exists but closeDone cleared.
	c3 := covNewClient(10114, nil, srv)
	o3 := c3.ensureCloseOutcome()
	testSetClientStatus(c3, CLOSED)
	c3.closeDone = nil
	c3.finishCloseResource(o3, nil)
	e3, _, _ := srv.admitStopCallback(nil, c3, o3, notify, deadline, 0)
	if err := c3.runAsyncCloseOwner(cfg, e3, o3, deadline, false); err != nil {
		t.Fatalf("closed race nil done = %v", err)
	}
	waitForCondition(t, time.Second, func() bool { return srv.Stats().StopCallbacksPending == 0 }, "closed race slots not released")
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
}

func TestStopNotifyAsyncRunOwnerPanicRecovery(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	ph := &clientDesignPanicHandler{panicInfo: func() bool { return true }}
	srv.logger = slog.New(ph)
	srv.OnClosed = func(*Client) error { return nil }
	sp, err := NewSpace("async-panic-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := covNewClient(10120, nil, srv)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err == nil {
		// Panic cleanup may recover without propagating if logger panic was isolated; still require closeDone/slot cleanup.
		select {
		case <-c.closeDone:
		default:
			t.Fatal("closeDone not closed")
		}
	}
	waitForCondition(t, 2*time.Second, func() bool { return srv.Stats().StopCallbacksPending == 0 && c.Stats().CloseDone }, "panic recovery did not finalize slot")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after panic recovery: %v", err)
	}
}

func TestStopNotifyAsyncDrainFailureWithClientError(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	recorded := errors.New("recorded business")
	srv.recordClientCloseError(1, recorded)
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		close(started)
		<-release
		return nil
	}
	c := covNewClient(10130, nil, srv)
	srv.clients.Insert(c.ID, c)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	err := srv.Stop(ctx)
	if !errors.Is(err, ErrStopCallbacksPending) || !errors.Is(err, recorded) {
		t.Fatalf("drain pending with clientErr = %v", err)
	}
	<-started
	close(release)
	waitForCondition(t, 2*time.Second, func() bool { return c.Stats().CloseDone }, "callback did not finalize")
	if err := srv.Stop(context.Background()); !errors.Is(err, recorded) {
		t.Fatalf("retry Stop should aggregate recorded error: %v", err)
	}
	if st := srv.Stats(); st.State != serverStateStopped {
		t.Fatalf("retry stats = %+v", st)
	}
}

func TestStopNotifyAsyncCloseClientsAsyncEdges(t *testing.T) {
	// Admission fatal branch with background ctx (notify timeout smaller than ctx).
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(c *Client) error {
		if c.ID == 10140 {
			close(started)
			<-release
		}
		return nil
	}
	holder := covNewClient(10140, nil, srv)
	srv.clients.Insert(holder.ID, holder)
	holderDone := make(chan error, 1)
	go func() { holderDone <- holder.Close() }()
	<-started
	blocked := covNewClient(10141, nil, srv)
	srv.clients.Insert(blocked.ID, blocked)
	fastCfg := stopNotifyConfig{mode: "async", workers: 1, queueSize: 1, errorQueueSize: 4, timeout: 20 * time.Millisecond}
	if _, fatal := srv.closeClientsDetailedWithConfig(context.Background(), fastCfg); !errors.Is(fatal, ErrStopCallbacksPending) {
		t.Fatalf("admission fatal async closeClients = %v", fatal)
	}
	close(release)
	_ = <-holderDone
	waitForCondition(t, 2*time.Second, func() bool { return holder.Stats().CloseDone }, "holder closeDone not finalized")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("cleanup Stop: %v", err)
	}

	// Pending admitted resource wait timeout branch.
	srv2 := newStopNotifyAsyncServer(t, func(c *WSConfig) { c.StopNotifyWorkers = 1 })
	notify2, _ := srv2.prepareStopNotifier(fastCfg)
	cp := covNewClient(10142, nil, srv2)
	op := &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{})}
	ep, _, _ := srv2.admitStopCallback(nil, cp, op, notify2, time.Now().Add(time.Second), 0)
	if _, fatal := srv2.closeClientsDetailedWithConfig(context.Background(), fastCfg); !errors.Is(fatal, ErrStopCallbacksPending) {
		t.Fatalf("resource wait fatal async closeClients = %v", fatal)
	}
	srv2.releaseStopCallback(ep, nil)
	srv2.shutdownStopNotifier(time.Time{})

	// pendingAdmittedEntries sorted order with two admitted entries.
	srv3 := covManualServer()
	sortCfg := fastCfg
	sortCfg.queueSize = 4
	notify3, _ := srv3.prepareStopNotifier(sortCfg)
	ca := covNewClient(10150, nil, srv3)
	cb := covNewClient(10144, nil, srv3)
	oa := &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{})}
	ob := &closeOutcome{resourceDone: make(chan struct{}), closeDone: make(chan struct{})}
	ea, _, _ := srv3.admitStopCallback(nil, ca, oa, notify3, time.Now().Add(time.Second), 0)
	eb, _, _ := srv3.admitStopCallback(nil, cb, ob, notify3, time.Now().Add(time.Second), 0)
	entries := srv3.pendingAdmittedEntries()
	if len(entries) != 2 || entries[0] != eb || entries[1] != ea {
		t.Fatalf("pendingAdmittedEntries order = %+v", entries)
	}
	srv3.releaseStopCallback(ea, nil)
	srv3.releaseStopCallback(eb, nil)
	srv3.shutdownStopNotifier(time.Time{})

	// Worker loop ctx.Err return branch with blocked writer drain.
	srv4 := newStopNotifyAsyncServer(t, func(c *WSConfig) { c.StopNotifyWorkers = 1 })
	srv4.StopClientConcurrency = 1
	srv4.OnClosed = func(*Client) error { return nil }
	w1 := covNewClient(10160, nil, srv4)
	w1.writerStarted.Store(true)
	w1.writerDone = make(chan struct{})
	w2 := covNewClient(10161, nil, srv4)
	srv4.clients.Insert(w1.ID, w1)
	srv4.clients.Insert(w2.ID, w2)
	sctx, scancel := context.WithCancel(context.Background())
	stopDone := make(chan error, 1)
	go func() { stopDone <- srv4.Stop(sctx) }()
	<-w1.closedCh
	scancel()
	close(w1.writerDone)
	err := <-stopDone
	if !errors.Is(err, ErrStopCallbacksPending) && !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel worker loop Stop err = %v", err)
	}
	if err := srv4.Stop(context.Background()); err != nil {
		t.Fatalf("retry after cancel worker loop: %v", err)
	}
}

func TestStopNotifyAsyncMoreHelperEdges(t *testing.T) {
	if (*Server)(nil).closingEntryByID(1) != nil {
		t.Fatal("nil server closingEntryByID")
	}
	srv := covManualServer()
	c := covNewClient(10170, nil, srv)
	e := &closingEntry{done: make(chan struct{}), client: c}
	srv.closingMu.Lock()
	if srv.closingClients == nil {
		srv.closingClients = make(map[int64]*closingEntry)
	}
	srv.closingClients[c.ID] = e
	srv.closingMu.Unlock()
	if got := srv.closingEntryForClient(c); got != e {
		t.Fatalf("closingEntryForClient = %v, want %v", got, e)
	}
	// waitClientResourceReady admitted entry branch.
	out := c.ensureCloseOutcome()
	c.finishCloseResource(out, nil)
	e.slotState = closingSlotAdmitted
	e.outcome = out
	if err := srv.waitClientResourceReady(context.Background(), c, time.Now().Add(time.Second)); err != nil {
		t.Fatalf("waitClientResourceReady admitted = %v", err)
	}
	srv.closingMu.Lock()
	delete(srv.closingClients, c.ID)
	srv.closingMu.Unlock()

	// closeClientForStopAsync entry with nil done channel.
	srv.closingMu.Lock()
	srv.closingClients[10171] = &closingEntry{hasStopWorker: true}
	srv.closingMu.Unlock()
	cfg := normalizeStopNotifyConfig(&WSConfig{StopNotifyMode: "async", StopNotifyWorkers: 1})
	if err := srv.closeClientForStopAsync(context.Background(), cfg, covNewClient(10171, nil, srv)); err != nil {
		t.Fatalf("nil done entry async stop close = %v", err)
	}
	srv.shutdownStopNotifier(time.Now().Add(time.Second))

	// enqueueStopNotifyError stopping branch.
	srv2 := covManualServer()
	notify, _ := srv2.prepareStopNotifier(cfg)
	srv2.shutdownStopNotifier(time.Time{})
	<-notify.exitCh
	ec := covNewClient(10172, nil, srv2)
	if srv2.enqueueStopNotifyError(ec, func(EventError, error) {}, PING_ERROR, errors.New("x"), cfg) {
		t.Fatal("stopping notifier accepted error")
	}

	// shutdown stop-notifier default branch when past deadline and workers still busy.
	srv3 := newStopNotifyAsyncServer(t, func(cc *WSConfig) {
		cc.StopNotifyWorkers = 1
		cc.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	srv3.OnClosed = func(*Client) error {
		close(started)
		<-release
		return nil
	}
	bc := covNewClient(10173, nil, srv3)
	srv3.clients.Insert(bc.ID, bc)
	bDone := make(chan error, 1)
	go func() { bDone <- bc.Close() }()
	<-started
	srv3.shutdownStopNotifier(time.Now().Add(-time.Second))
	close(release)
	_ = <-bDone
	srv3.shutdownStopNotifier(time.Time{})

	// closeInternalSync panic with pre-closed closeDone covering panic defer baseErr fallback.
	panicSrv := covManualServer()
	var pcount atomic.Int32
	panicSrv.logger = slog.New(&clientDesignPanicHandler{panicInfo: func() bool { return pcount.Add(1) <= 2 }})
	sp, err := NewSpace("sync-panic-preclosed", nil)
	if err != nil {
		t.Fatal(err)
	}
	pc := covNewClient(10174, nil, panicSrv)
	if err := pc.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	pc.closeDone = make(chan struct{})
	close(pc.closeDone)
	_ = pc.closeInternalSync(true)
}

func TestStopNotifyAsyncRunOwnerPanicNilResultBranch(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	srv.logger = slog.New(&clientDesignPanicHandler{panicInfo: func() bool { return true }})
	srv.OnClosed = func(*Client) error { return nil }
	sp, err := NewSpace("async-panic-nil-result", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := covNewClient(10180, nil, srv)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, _ := srv.prepareStopNotifier(cfg)
	outcome := c.ensureCloseOutcome()
	// Pre-complete resource with nil base error so panic path finalize result stays nil.
	c.finishCloseResource(outcome, nil)
	entry, owner, err := srv.admitStopCallback(nil, c, outcome, notify, time.Now().Add(time.Second), 0)
	if err != nil || !owner {
		t.Fatalf("pre-admit = %v %v", owner, err)
	}
	if err := c.runAsyncCloseOwner(cfg, entry, outcome, time.Now().Add(time.Second), true); err != nil {
		t.Fatalf("panic nil-result runAsyncCloseOwner err = %v", err)
	}
	waitForCondition(t, time.Second, func() bool { return srv.Stats().StopCallbacksPending == 0 }, "slot not released")
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
}

func TestStopNotifyAsyncReportErrorNoWaitFallback(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) { c.StopNotifyWorkers = 1 })
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, _ := srv.prepareStopNotifier(cfg)
	srv.shutdownStopNotifier(time.Time{})
	<-notify.exitCh
	c := covNewClient(10190, nil, srv)
	var called atomic.Int32
	c.OnError = func(EventError, error) { called.Add(1) }
	done := make(chan struct{})
	go func() {
		c.reportAsyncNotifyError(CLOSE_ERROR, errors.New("late notify"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reportAsyncNotifyError fallback blocked")
	}
	waitForCondition(t, time.Second, func() bool { return called.Load() == 1 }, "nonblocking fallback OnError not delivered")
}

func TestStopNotifyAsyncCallbackReentrancyAndStopRemaining(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	stopErrCh := make(chan error, 1)
	closeErrCh := make(chan error, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	var c *Client
	srv.OnClosed = func(cb *Client) error {
		close(started)
		stopErrCh <- srv.Stop(context.Background())
		closeErrCh <- cb.Close()
		<-release
		return nil
	}
	c = covNewClient(10195, nil, srv)
	srv.clients.Insert(c.ID, c)
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	<-started
	if err := <-stopErrCh; !errors.Is(err, ErrStopFromCallback) {
		t.Fatalf("async OnClosed reentrant Stop err = %v, want ErrStopFromCallback", err)
	}
	if err := <-closeErrCh; !errors.Is(err, ErrCloseInProgress) {
		t.Fatalf("async OnClosed reentrant Close err = %v, want ErrCloseInProgress", err)
	}
	// While callback pending, resource is finished and only callback remains.
	st := srv.Stats()
	if st.StopRemainingClients != 0 {
		t.Fatalf("async StopRemainingClients should track resource readiness: %+v", st)
	}
	if st.StopCallbacksPending != 1 {
		t.Fatalf("pending callbacks = %+v", st)
	}
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close after reentrant callbacks: %v", err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("final Stop: %v", err)
	}
}
