package clientstate

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCloseOutcomeZeroValue(t *testing.T) {
	var o CloseOutcome
	resource := o.ResourceDone()
	closeCh := o.CloseDone()
	if resource == nil || closeCh == nil {
		t.Fatal("zero CloseOutcome channels should be initialized lazily")
	}
	if resource != o.ResourceDone() {
		t.Fatal("ResourceDone should return the same channel")
	}
	if closeCh != o.CloseDone() || o.Done() != closeCh {
		t.Fatal("CloseDone and Done should return the same channel")
	}
	select {
	case <-resource:
		t.Fatal("zero ResourceDone should still be open")
	default:
	}
	select {
	case <-closeCh:
		t.Fatal("zero CloseDone should still be open")
	default:
	}
	if o.Result() != nil {
		t.Fatal("zero CloseOutcome Result before Finalize should be nil")
	}

	o.MarkResourceDone()
	select {
	case <-resource:
	default:
		t.Fatal("MarkResourceDone should close ResourceDone")
	}
	select {
	case <-closeCh:
		t.Fatal("CloseDone should remain open after MarkResourceDone")
	default:
	}
	o.MarkResourceDone(errors.New("ignored"))
	if err := o.Finalize(); err != nil {
		t.Fatalf("zero CloseOutcome Finalize = %v, want nil", err)
	}
	select {
	case <-closeCh:
	default:
		t.Fatal("Finalize should close CloseDone")
	}
	if o.Result() != nil {
		t.Fatalf("zero CloseOutcome Result = %v, want nil", o.Result())
	}
	if err := o.Finalize(); err != nil {
		t.Fatalf("repeated Finalize = %v, want nil", err)
	}
	if o.Done() != closeCh {
		t.Fatal("Done should remain stable after Finalize")
	}
}

func TestCloseOutcomeMarkBeforeChannelCreation(t *testing.T) {
	var o CloseOutcome
	base := errors.New("base")
	o.MarkResourceDone(base)
	select {
	case <-o.ResourceDone():
	default:
		t.Fatal("MarkResourceDone before ResourceDone should produce closed channel")
	}
	if got := o.Finalize(); got != base {
		t.Fatalf("Finalize = %v, want base", got)
	}
}

func TestCloseOutcomeFinalizeClosesResource(t *testing.T) {
	var o CloseOutcome
	resource := o.ResourceDone()
	closeCh := o.CloseDone()
	select {
	case <-resource:
		t.Fatal("ResourceDone should start open")
	default:
	}
	if err := o.Finalize(); err != nil {
		t.Fatalf("Finalize = %v, want nil", err)
	}
	select {
	case <-resource:
	default:
		t.Fatal("Finalize should ensure ResourceDone is closed")
	}
	select {
	case <-closeCh:
	default:
		t.Fatal("Finalize should close CloseDone")
	}
}

func TestCloseOutcomeErrorsJoinStableOrderOnce(t *testing.T) {
	o := NewCloseOutcome()
	if o.ResourceDone() == nil || o.CloseDone() == nil {
		t.Fatal("NewCloseOutcome channels should be non-nil")
	}
	select {
	case <-o.ResourceDone():
		t.Fatal("new ResourceDone should start open")
	default:
	}
	select {
	case <-o.CloseDone():
		t.Fatal("new CloseDone should start open")
	default:
	}

	base := errors.New("base")
	callback := errors.New("callback")
	panicErr := errors.New("panic")
	o.MarkResourceDone(base)
	o.MarkResourceDone(errors.New("later-ignored"))
	o.SetBaseError(base)
	o.SetCallbackError(callback)
	o.SetPanicError(panicErr)

	select {
	case <-o.ResourceDone():
	default:
		t.Fatal("MarkResourceDone should close ResourceDone")
	}
	select {
	case <-o.CloseDone():
		t.Fatal("CloseDone should not close before Finalize")
	default:
	}

	result := o.Finalize()
	if result == nil {
		t.Fatal("Finalize should return joined error")
	}
	if got := o.Result(); got != result {
		t.Fatalf("Result = %v, want %v", got, result)
	}
	if !errors.Is(result, base) || !errors.Is(result, callback) || !errors.Is(result, panicErr) {
		t.Fatalf("joined error missing causes: %v", result)
	}
	text := result.Error()
	baseIdx := strings.Index(text, "base")
	cbIdx := strings.Index(text, "callback")
	panicIdx := strings.Index(text, "panic")
	if baseIdx < 0 || cbIdx < 0 || panicIdx < 0 || !(baseIdx < cbIdx && cbIdx < panicIdx) {
		t.Fatalf("joined error order = %q, want base,callback,panic", text)
	}

	// Finalize 之后的 Set/Mark 均被忽略，结果保持不可变。
	o.SetBaseError(errors.New("late-base"))
	o.SetCallbackError(errors.New("late-callback"))
	o.SetPanicError(errors.New("late-panic"))
	o.MarkResourceDone(errors.New("late-resource"))
	select {
	case <-o.CloseDone():
	default:
		t.Fatal("Finalize should close CloseDone")
	}
	if got := o.Finalize(); got != result {
		t.Fatalf("repeated Finalize = %v, want original result", got)
	}
	if got := o.Result(); got != result {
		t.Fatalf("Result after repeated Finalize = %v, want original", got)
	}
}

func TestCloseOutcomeSingleErrorAndOptionalArgs(t *testing.T) {
	base := errors.New("base")
	single := NewCloseOutcome()
	single.SetCallbackError(base)
	if got := single.Finalize(); got != base {
		t.Fatalf("single error Finalize = %v, want original error", got)
	}

	panicErr := errors.New("panic")
	withPanic := NewCloseOutcome()
	withPanic.SetCallbackError(errors.New("replaced"))
	withPanic.SetPanicError(errors.New("also-replaced"))
	if got := withPanic.Finalize(nil, panicErr); got != panicErr {
		t.Fatalf("Finalize(nil, panic) = %v, want panic error", got)
	}

	cb := errors.New("callback")
	withCallback := NewCloseOutcome()
	withCallback.SetBaseError(base)
	if got := withCallback.Finalize(cb); !errors.Is(got, base) || !errors.Is(got, cb) {
		t.Fatalf("Finalize(callback) = %v, want base+callback", got)
	}
}

func TestCloseOutcomeConcurrentMarkFinalizeResult(t *testing.T) {
	o := NewCloseOutcome()
	base := errors.New("base")
	callback := errors.New("callback")
	panicErr := errors.New("panic")
	o.SetCallbackError(callback)
	o.SetPanicError(panicErr)

	const workers = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			o.MarkResourceDone(base)
			result := o.Finalize()
			if result == nil {
				t.Errorf("Finalize should return non-nil error")
			}
			if o.Result() != result {
				t.Errorf("Result mismatch: %v vs %v", o.Result(), result)
			}
			results <- result
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var first error
	for result := range results {
		if first == nil {
			first = result
			continue
		}
		if result != first {
			t.Fatalf("concurrent Finalize returned different results: %v vs %v", result, first)
		}
	}
	if first == nil {
		t.Fatal("concurrent Finalize never produced a result")
	}
	if !errors.Is(first, base) || !errors.Is(first, callback) || !errors.Is(first, panicErr) {
		t.Fatalf("concurrent Finalize missing causes: %v", first)
	}
	select {
	case <-o.ResourceDone():
	default:
		t.Fatal("ResourceDone should be closed")
	}
	select {
	case <-o.CloseDone():
	default:
		t.Fatal("CloseDone should be closed")
	}
}

func TestCloseOutcomeWaitersUnblock(t *testing.T) {
	o := NewCloseOutcome()
	resourceWait := make(chan struct{})
	closeWait := make(chan struct{})
	go func() {
		<-o.ResourceDone()
		close(resourceWait)
	}()
	go func() {
		<-o.Done()
		close(closeWait)
	}()

	o.MarkResourceDone()
	select {
	case <-resourceWait:
	case <-time.After(time.Second):
		t.Fatal("waiter on ResourceDone did not unblock")
	}
	select {
	case <-closeWait:
		t.Fatal("Done should not unblock before Finalize")
	default:
	}
	o.Finalize()
	select {
	case <-closeWait:
	case <-time.After(time.Second):
		t.Fatal("waiter on Done did not unblock after Finalize")
	}
}

func TestCloseOutcomeAccessorsAndCustomChannels(t *testing.T) {
	all := NewCloseOutcomeWithChannels(nil, nil)
	if all.ResourceDone() == nil || all.CloseDone() == nil {
		t.Fatal("nil channels should be initialized")
	}

	rd := make(chan struct{})
	cd := make(chan struct{})
	o := NewCloseOutcomeWithChannels(rd, cd)
	if o.ResourceDone() != rd || o.CloseDone() != cd {
		t.Fatal("custom channels should be preserved")
	}
	if o.ResourceClosed() || o.IsFinalized() {
		t.Fatal("new outcome should not be closed/finalized")
	}
	if o.BaseError() != nil || o.CallbackError() != nil || o.PanicError() != nil {
		t.Fatal("new outcome errors should be nil")
	}
	base := errors.New("base")
	callback := errors.New("callback")
	panicErr := errors.New("panic")
	o.MarkResourceDone(base)
	o.MarkResourceDone(errors.New("late"))
	if !o.ResourceClosed() || o.BaseError() != base {
		t.Fatalf("resource state = closed:%v base:%v", o.ResourceClosed(), o.BaseError())
	}
	o.SetCallbackError(callback)
	o.SetPanicError(panicErr)
	if o.CallbackError() != callback || o.PanicError() != panicErr {
		t.Fatal("callback/panic accessors mismatch")
	}
	if o.IsFinalized() {
		t.Fatal("outcome should not be finalized before BeginFinalize")
	}

	result, first := o.BeginFinalize()
	if !first || result == nil {
		t.Fatalf("BeginFinalize = %v, %v", result, first)
	}
	if o.Result() != nil {
		t.Fatal("Result should remain nil before CommitFinalize")
	}
	if !o.IsFinalized() {
		t.Fatal("outcome should be finalized after BeginFinalize")
	}
	select {
	case <-cd:
		t.Fatal("CloseDone should not close before CommitFinalize")
	default:
	}
	o.CommitFinalize()
	if o.Result() != result {
		t.Fatalf("Result = %v, want %v", o.Result(), result)
	}
	o.CommitFinalize()
	if res2, first2 := o.BeginFinalize(); first2 || res2 != result {
		t.Fatalf("second BeginFinalize = %v, %v want %v, false", res2, first2, result)
	}
}

func TestCloseOutcomeBeginFinalizeWaitsForCommit(t *testing.T) {
	o := NewCloseOutcome()
	base := errors.New("base")
	if _, first := o.BeginFinalize(base); !first {
		t.Fatal("first BeginFinalize should claim")
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		result, first := o.BeginFinalize()
		if first {
			t.Errorf("second BeginFinalize should not claim")
		}
		done <- result
	}()
	<-started
	select {
	case <-done:
		t.Fatal("second BeginFinalize returned before CommitFinalize")
	default:
	}
	o.CommitFinalize()
	if result := <-done; result != base {
		t.Fatalf("second BeginFinalize result = %v, want base", result)
	}
}

func TestCloseOutcomePreclosedChannelsAndEarlyCommit(t *testing.T) {
	var zero CloseOutcome
	zero.CommitFinalize()
	if zero.ResourceClosed() || zero.IsFinalized() {
		t.Fatal("CommitFinalize before finalize should be a no-op")
	}
	select {
	case <-zero.CloseDone():
		t.Fatal("CloseDone should remain open after no-op CommitFinalize")
	default:
	}

	rd := make(chan struct{})
	cd := make(chan struct{})
	close(rd)
	close(cd)
	o := NewCloseOutcomeWithChannels(rd, cd)
	base := errors.New("base")
	o.MarkResourceDone(base)
	if !o.ResourceClosed() || o.BaseError() != base {
		t.Fatal("preclosed resource should mark safely")
	}
	if err := o.Finalize(); err != base {
		t.Fatalf("preclosed Finalize = %v, want base", err)
	}
}
