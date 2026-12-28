package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCloseOutcomeAdapterHelpersAndZeroValue(t *testing.T) {
	if outcomeState(nil) != nil {
		t.Fatal("nil outcome state should be nil")
	}
	if outcomeResourceDone(nil) != nil {
		t.Fatal("nil outcome resource channel should be nil")
	}
	if outcomeCloseDone(nil) != nil {
		t.Fatal("nil outcome close channel should be nil")
	}
	if outcomeBaseError(nil) != nil {
		t.Fatal("nil outcome base error should be nil")
	}
	if outcomeBaseIfResourceDone(nil) != nil {
		t.Fatal("nil outcome base-if-done should be nil")
	}

	// 零值兼容 outcome：nil 通道与 nil 错误镜像惰性建立内部状态。
	zero := &closeOutcome{}
	if outcomeResourceDone(zero) != nil || outcomeCloseDone(zero) != nil || outcomeBaseError(zero) != nil {
		t.Fatal("zero outcome helpers should return zero values before adapter init")
	}
	state := outcomeState(zero)
	if state == nil || zero.CloseOutcome != state || state.ResourceClosed() || state.IsFinalized() {
		t.Fatal("zero outcome did not initialize internal state")
	}
	if zero.resourceDone == nil || zero.closeDone == nil || state.ResourceDone() != zero.resourceDone || state.CloseDone() != zero.closeDone {
		t.Fatal("zero outcome channels should be created and mirrored")
	}
	if state.BaseError() != nil || state.CallbackError() != nil || state.PanicError() != nil {
		t.Fatal("zero outcome errors should remain nil")
	}

	// 直接构造的兼容 outcome：保留通道身份并同步已有错误镜像。
	base := errors.New("base")
	callback := errors.New("callback")
	panicErr := errors.New("panic")
	rd := make(chan struct{})
	cd := make(chan struct{})
	literal := &closeOutcome{
		resourceDone: rd,
		closeDone:    cd,
		baseErr:      base,
		callbackErr:  callback,
		panicErr:     panicErr,
	}
	if outcomeResourceDone(literal) != rd {
		t.Fatal("literal resourceDone fallback mismatch")
	}
	if outcomeCloseDone(literal) != cd {
		t.Fatal("literal closeDone fallback mismatch")
	}
	if outcomeBaseError(literal) != base {
		t.Fatal("literal baseErr fallback mismatch")
	}
	literalState := outcomeState(literal)
	if literalState.ResourceDone() != rd || literalState.CloseDone() != cd {
		t.Fatal("literal outcome channel identity changed")
	}
	if literalState.BaseError() != base || literalState.CallbackError() != callback || literalState.PanicError() != panicErr {
		t.Fatal("literal outcome errors were not seeded into internal state")
	}
	if outcomeResourceDone(literal) != rd || outcomeCloseDone(literal) != cd || outcomeBaseError(literal) != base {
		t.Fatal("adapted outcome helper mismatch")
	}
	if outcomeBaseIfResourceDone(literal) != nil {
		t.Fatal("open literal outcome should not report base error")
	}
}

func TestCloseOutcomeFinishResourceLiteralAndDuplicate(t *testing.T) {
	c := &Client{}
	base := errors.New("base")
	o := &closeOutcome{
		resourceDone: make(chan struct{}),
		closeDone:    make(chan struct{}),
	}
	c.finishCloseResource(o, base)
	if !o.ResourceClosed() || o.BaseError() != base || o.baseErr != base {
		t.Fatalf("resource close state closed=%v base=%v mirror=%v", o.ResourceClosed(), o.BaseError(), o.baseErr)
	}
	if got := outcomeBaseIfResourceDone(o); got != base {
		t.Fatalf("outcomeBaseIfResourceDone = %v, want base", got)
	}
	// 重复资源完成必须保持首次错误且不重复关闭。
	c.finishCloseResource(o, errors.New("later"))
	if o.BaseError() != base || o.baseErr != base {
		t.Fatalf("duplicate finish overwrote base: state=%v mirror=%v", o.BaseError(), o.baseErr)
	}
	select {
	case <-o.ResourceDone():
	default:
		t.Fatal("ResourceDone should be closed")
	}
	select {
	case <-o.CloseDone():
		t.Fatal("CloseDone should remain open after resource stage")
	default:
	}
}

func TestCloseOutcomeFinalizeLiteralDuplicateOnce(t *testing.T) {
	base := errors.New("base")
	callback := errors.New("callback")
	o := &closeOutcome{
		resourceDone: make(chan struct{}),
		closeDone:    make(chan struct{}),
		baseErr:      base,
	}

	srv := covManualServer()
	c := covNewClient(12001, nil, srv)
	var reports atomic.Int32
	c.OnError = func(EventError, error) { reports.Add(1) }
	c.finishCloseResource(o, base)
	entry := &closingEntry{
		done:      make(chan struct{}),
		client:    c,
		outcome:   o,
		slotState: closingSlotAdmitted,
	}
	srv.closingMu.Lock()
	if srv.closingClients == nil {
		srv.closingClients = make(map[int64]*closingEntry)
	}
	srv.closingClients[c.ID] = entry
	srv.closingMu.Unlock()

	result := c.finalizeCloseOutcome(o, srv, callback, nil, false, entry)
	if result == nil || !errors.Is(result, base) || !errors.Is(result, callback) {
		t.Fatalf("finalize result = %v, want base+callback", result)
	}
	if !entry.finalized || entry.firstErr != result {
		t.Fatalf("slot not released once: finalized=%v firstErr=%v", entry.finalized, entry.firstErr)
	}
	if reports.Load() != 1 {
		t.Fatalf("callback error reports = %d, want 1", reports.Load())
	}
	if o.callbackErr != callback || o.callbackErr != o.CallbackError() || o.baseErr != base || o.baseErr != o.BaseError() {
		t.Fatal("finalize mirrors not updated from internal state")
	}
	if finalErr := outcomeFinalError(o); !errors.Is(finalErr, base) || !errors.Is(finalErr, callback) {
		t.Fatalf("outcomeFinalError = %v", finalErr)
	}
	select {
	case <-o.CloseDone():
	default:
		t.Fatal("CloseDone should be closed after finalize")
	}

	// 重复 finalize 不得重复聚合/上报/释放槽位。
	second := c.finalizeCloseOutcome(o, srv, errors.New("late-cb"), errors.New("late-panic"), false, entry)
	if second != result {
		t.Fatalf("duplicate finalize result = %v, want %v", second, result)
	}
	if reports.Load() != 1 {
		t.Fatalf("duplicate finalize re-reported: %d", reports.Load())
	}
	if entry.firstErr != result {
		t.Fatalf("duplicate finalize overwrote slot error: %v", entry.firstErr)
	}
	if o.callbackErr != callback || o.panicErr != nil {
		t.Fatalf("duplicate finalize changed mirrors: cb=%v panic=%v", o.callbackErr, o.panicErr)
	}
}

func TestCloseOutcomeConcurrentCloseIdentityAndPanicIsolation(t *testing.T) {
	srv := covServer()
	callbackErr := errors.New("close-callback")
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	srv.OnClosed = func(*Client) error {
		once.Do(func() { close(started) })
		<-release
		return callbackErr
	}
	c := covNewClient(12002, nil, srv)
	var reports atomic.Int32
	c.OnError = func(EventError, error) { reports.Add(1) }

	o := c.ensureCloseOutcome()
	if c.closeDone == nil || o.CloseDone() != c.closeDone {
		t.Fatal("ensureCloseOutcome did not preserve closeDone identity")
	}
	c.closeDone = nil
	if again := c.ensureCloseOutcome(); again != o {
		t.Fatal("ensureCloseOutcome should return same outcome")
	}
	if c.closeDone != o.CloseDone() {
		t.Fatal("ensureCloseOutcome did not restore closeDone lazy identity")
	}

	const workers = 8
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() { results <- c.Close() }()
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("OnClosed did not start")
	}
	select {
	case <-c.closeDone:
		t.Fatal("closeDone closed before callback completed")
	default:
	}
	close(release)
	for i := 0; i < workers; i++ {
		if err := <-results; !errors.Is(err, callbackErr) {
			t.Fatalf("concurrent Close err = %v, want callback error", err)
		}
	}
	if reports.Load() != 1 {
		t.Fatalf("close callback error reports = %d, want 1", reports.Load())
	}
	// 已由内部 finalize 关闭的 closeDone 再走兼容 signal 不得二次关闭。
	c.signalCloseDone()
	if !c.Stats().CloseDone {
		t.Fatal("closeDone should remain closed")
	}

	// panic 清洗路径：finishClosePanic 通过同一 outcome finalize 且 closeDone 关闭。
	panicSrv := covServer()
	panicSrv.OnClosed = func(*Client) error { panic("close panic") }
	pc := covNewClient(12003, nil, panicSrv)
	po := pc.ensureCloseOutcome()
	resourceBase := errors.New("resource-base")
	pc.finishCloseResource(po, resourceBase)
	pc.finishClosePanic(true, po, nil, errors.New("panic-base"))
	if res := pc.closeResult(); res == nil || !errors.Is(res, resourceBase) {
		t.Fatalf("panic path result = %v, want resource base error", res)
	}
	select {
	case <-po.CloseDone():
	default:
		t.Fatal("panic path did not close outcome CloseDone")
	}
	if err := waitOutcomeResourceDone(context.Background(), po, time.Now().Add(time.Second), nil); err != nil {
		t.Fatalf("panic path resource wait = %v", err)
	}
}
