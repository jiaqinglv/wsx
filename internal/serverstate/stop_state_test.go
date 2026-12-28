package serverstate

import (
	"context"
	"errors"
	"fmt"
	"github.com/jiaqinglv/wsx/internal/apierror"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStopProgressSnapshotAndReset(t *testing.T) {
	var p StopProgress
	p.MarkStageDone(StagePrecheck)
	p.MarkStageDone(StageCloseClients)
	p.SetLastErrorStage("closeClients")

	snap := p.Snapshot()
	if !snap.Done[StagePrecheck] || !snap.Done[StageCloseClients] ||
		snap.Done[StageHeartbeat] || snap.LastErrorStage != "closeClients" {
		t.Fatalf("Snapshot = %+v", snap)
	}

	// 快照是值拷贝：后续变更不影响已取得快照。
	p.MarkStageDone(StageHeartbeat)
	p.ClearLastErrorStage()
	if !snap.Done[StagePrecheck] || snap.Done[StageHeartbeat] || snap.LastErrorStage != "closeClients" {
		t.Fatalf("old snapshot mutated: %+v", snap)
	}
	next := p.Snapshot()
	if !next.Done[StageHeartbeat] || next.LastErrorStage != "" {
		t.Fatalf("next snapshot = %+v", next)
	}

	p.Reset()
	after := p.Snapshot()
	for stage := Stage(0); stage < StageCount; stage++ {
		if after.Done[stage] {
			t.Fatalf("stage %d still done after Reset", stage)
		}
	}
	if after.LastErrorStage != "" || p.StageDone(StagePrecheck) || p.LastErrorStage() != "" {
		t.Fatalf("Reset did not clear progress: %+v", after)
	}
	// 空状态重复 Reset 幂等。
	p.Reset()
}

func TestStopStateZeroValue(t *testing.T) {
	var s StopState
	if s.Running() || s.Attempts() != 0 || s.Error() != nil {
		t.Fatal("zero StopState should be idle/empty")
	}
	if s.StageDone(StagePrecheck) || s.LastErrorStage() != "" {
		t.Fatal("zero StopState progress should be empty")
	}
	snap := s.Snapshot()
	if snap.Running || snap.Attempt != 0 || snap.Attempts != 0 || snap.Err != nil {
		t.Fatalf("zero StopSnapshot = %+v", snap)
	}
	for stage := Stage(0); stage < StageCount; stage++ {
		if snap.Progress.Done[stage] {
			t.Fatalf("zero snapshot stage %d done", stage)
		}
	}
	if snap.Progress.LastErrorStage != "" {
		t.Fatalf("zero snapshot lastErrorStage = %q", snap.Progress.LastErrorStage)
	}
	if err := s.Wait(nil); err != nil {
		t.Fatalf("zero Wait(nil) err = %v", err)
	}
	if err := s.Wait(context.Background()); err != nil {
		t.Fatalf("zero Wait err = %v", err)
	}
	if s.Complete(errors.New("no active")) {
		t.Fatal("Complete without active attempt should return false")
	}
	if a, owner := s.Retry(); a != nil || owner {
		t.Fatalf("Retry without history = %v/%v, want nil/false", a, owner)
	}
	if err := s.Reset(); err != nil {
		t.Fatalf("zero Reset err = %v", err)
	}
}

func TestStopStateBeginJoinCompleteWait(t *testing.T) {
	var s StopState
	first, owner := s.Begin()
	if !owner || first == nil {
		t.Fatal("first Begin should be owner")
	}
	if first.Seq() != 1 || s.Attempts() != 1 || !s.Running() {
		t.Fatalf("after Begin seq=%d attempts=%d running=%v", first.Seq(), s.Attempts(), s.Running())
	}
	if first.Completed() || first.Err() != nil {
		t.Fatal("new attempt should be incomplete and errorless")
	}
	select {
	case <-first.Done():
		t.Fatal("new attempt done channel should be open")
	default:
	}

	second, owner := s.Begin()
	if owner || second != first {
		t.Fatal("concurrent Begin should join active attempt as non-owner")
	}
	if s.Attempts() != 1 {
		t.Fatalf("joining Begin incremented attempts to %d", s.Attempts())
	}
	snap := s.Snapshot()
	if !snap.Running || snap.Attempt != 1 || snap.Attempts != 1 || snap.Err != nil {
		t.Fatalf("running snapshot = %+v", snap)
	}

	pending := errors.Join(fmt.Errorf("client: %w", apierror.ErrStopCallbacksPending), context.Canceled)
	const waiters = 8
	results := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			results <- second.Wait(context.Background())
		}()
	}
	if !second.Complete(pending) {
		t.Fatal("active attempt Complete should return true")
	}
	for i := 0; i < waiters; i++ {
		select {
		case err := <-results:
			if !errors.Is(err, apierror.ErrStopCallbacksPending) || !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter err = %v, want joined pending/canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("waiter was not notified")
		}
	}
	if !second.Completed() {
		t.Fatal("completed attempt should report Completed")
	}
	if !errors.Is(s.Error(), apierror.ErrStopCallbacksPending) || !errors.Is(first.Err(), apierror.ErrStopCallbacksPending) {
		t.Fatalf("published error mismatch: s=%v attempt=%v", s.Error(), first.Err())
	}
	// 重复 Complete（StopState 与 attempt 两级）均为 false 且不覆盖已持久化错误。
	if s.Complete(errors.New("duplicate")) || second.Complete(errors.New("stale")) {
		t.Fatal("duplicate Complete should be rejected")
	}
	if !errors.Is(s.Error(), apierror.ErrStopCallbacksPending) {
		t.Fatalf("duplicate Complete overwrote error: %v", s.Error())
	}
	if s.Running() || s.Attempts() != 1 {
		t.Fatalf("post-complete running=%v attempts=%d", s.Running(), s.Attempts())
	}
	snap = s.Snapshot()
	if snap.Running || snap.Attempt != 0 || snap.Attempts != 1 || !errors.Is(snap.Err, apierror.ErrStopCallbacksPending) {
		t.Fatalf("completed snapshot = %+v", snap)
	}
	// 完成后 Wait（含 nil ctx）立即返回结果。
	if err := first.Wait(nil); !errors.Is(err, apierror.ErrStopCallbacksPending) {
		t.Fatalf("completed Wait(nil) err = %v", err)
	}
	if err := s.Wait(nil); !errors.Is(err, apierror.ErrStopCallbacksPending) {
		t.Fatalf("StopState Wait after complete err = %v", err)
	}
}

func TestStopStateWaitCancellationAndCompletion(t *testing.T) {
	var s StopState
	attempt, owner := s.Begin()
	if !owner {
		t.Fatal("Begin should be owner")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := attempt.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("attempt Wait canceled err = %v", err)
	}
	if err := s.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("StopState Wait canceled err = %v", err)
	}
	if attempt.Completed() {
		t.Fatal("canceled waiter must not complete attempt")
	}
	if !s.Complete(nil) {
		t.Fatal("Complete after cancellation should succeed")
	}
	if err := attempt.Wait(context.Background()); err != nil {
		t.Fatalf("completed Wait err = %v, want nil", err)
	}
	if err := s.Wait(context.Background()); err != nil {
		t.Fatalf("StopState completed Wait err = %v, want nil", err)
	}
	// 等待中完成：唤醒后在 select 的 done 分支返回结果。
	attempt, owner = s.Retry()
	if !owner {
		t.Fatal("Retry after completion should be owner")
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	errs := make(chan error, 1)
	go func() {
		errs <- attempt.Wait(waitCtx)
	}()
	if !attempt.Complete(context.DeadlineExceeded) {
		t.Fatal("concurrent Complete should succeed")
	}
	select {
	case err := <-errs:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("woken waiter err = %v, want deadline exceeded result", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter was not woken")
	}
}

func TestStopStateRetryErrorPersistenceAndStaleComplete(t *testing.T) {
	var s StopState
	first, owner := s.Begin()
	if !owner || first.Seq() != 1 {
		t.Fatal("first Begin mismatch")
	}
	pending := fmt.Errorf("stop: %w", apierror.ErrStopCallbacksPending)
	if !first.Complete(pending) {
		t.Fatal("first Complete should succeed")
	}
	if s.Error() != pending {
		t.Fatalf("first persisted err = %v", s.Error())
	}

	second, owner := s.Retry()
	if !owner || second == nil || second.Seq() != 2 {
		t.Fatalf("Retry second = %v/%v", second, owner)
	}
	if s.Attempts() != 2 || !s.Running() || s.Error() != pending {
		t.Fatalf("retry state attempts=%d running=%v err=%v", s.Attempts(), s.Running(), s.Error())
	}
	snap := s.Snapshot()
	if !snap.Running || snap.Attempt != 2 || snap.Attempts != 2 || snap.Err != pending {
		t.Fatalf("retry snapshot = %+v", snap)
	}
	// 活动期间 Retry/Begin 都返回当前 attempt 且非 owner。
	if a, owner := s.Retry(); owner || a != second {
		t.Fatal("Retry while active should join active attempt")
	}
	if a, owner := s.Begin(); owner || a != second {
		t.Fatal("Begin while active should join active attempt")
	}
	// 旧 attempt 的延迟 Complete 不能影响当前重试。
	if first.Complete(errors.New("stale complete")) {
		t.Fatal("stale attempt Complete should be rejected")
	}
	if s.Error() != pending || !s.Running() {
		t.Fatalf("stale Complete changed state err=%v running=%v", s.Error(), s.Running())
	}
	if !s.Complete(nil) {
		t.Fatal("second Complete should succeed")
	}
	if s.Error() != nil || s.Running() || s.Attempts() != 2 {
		t.Fatalf("after second complete attempts=%d running=%v err=%v", s.Attempts(), s.Running(), s.Error())
	}
	if first.Err() != pending || second.Err() != nil {
		t.Fatalf("attempt result isolation broken: first=%v second=%v", first.Err(), second.Err())
	}

	// 成功后可继续显式重试（由调用方决定是否允许），客户端业务错误同样持久化。
	third, owner := s.Retry()
	if !owner || third.Seq() != 3 {
		t.Fatal("third Retry mismatch")
	}
	clientErr := errors.New("client close error")
	if !third.Complete(clientErr) {
		t.Fatal("third Complete should succeed")
	}
	if s.Error() != clientErr || s.Attempts() != 3 {
		t.Fatalf("third result err=%v attempts=%d", s.Error(), s.Attempts())
	}
}

func TestStopStateReset(t *testing.T) {
	var s StopState
	first, owner := s.Begin()
	if !owner {
		t.Fatal("Begin should be owner")
	}
	s.MarkStageDone(StagePrecheck)
	s.SetLastErrorStage("precheck")
	if err := s.Reset(); !errors.Is(err, ErrStopActive) {
		t.Fatalf("Reset active err = %v, want ErrStopActive", err)
	}
	if !s.Running() || s.Attempts() != 1 || !s.StageDone(StagePrecheck) || s.LastErrorStage() != "precheck" {
		t.Fatal("rejected Reset must not modify state")
	}
	firstErr := errors.New("first failure")
	if !first.Complete(firstErr) {
		t.Fatal("first Complete should succeed")
	}

	second, owner := s.Retry()
	if !owner {
		t.Fatal("Retry should be owner")
	}
	s.MarkStageDone(StageHeartbeat)
	if !second.Complete(nil) {
		t.Fatal("second Complete should succeed")
	}
	if err := s.Reset(); err != nil {
		t.Fatalf("Reset idle err = %v", err)
	}
	if s.Running() || s.Attempts() != 0 || s.Error() != nil {
		t.Fatalf("after Reset running=%v attempts=%d err=%v", s.Running(), s.Attempts(), s.Error())
	}
	for stage := Stage(0); stage < StageCount; stage++ {
		if s.StageDone(stage) {
			t.Fatalf("stage %d still done after Reset", stage)
		}
	}
	if s.LastErrorStage() != "" {
		t.Fatalf("LastErrorStage after Reset = %q", s.LastErrorStage())
	}
	snap := s.Snapshot()
	if snap.Running || snap.Attempt != 0 || snap.Attempts != 0 || snap.Err != nil {
		t.Fatalf("snapshot after Reset = %+v", snap)
	}
	if first.Err() != firstErr || second.Err() != nil {
		t.Fatalf("old attempts should retain results: first=%v second=%v", first.Err(), second.Err())
	}
	if err := s.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after Reset err = %v", err)
	}
	// Reset 后序号重新从 1 开始。
	again, owner := s.Begin()
	if !owner || again.Seq() != 1 || s.Attempts() != 1 {
		t.Fatalf("Begin after Reset seq=%d owner=%v attempts=%d", again.Seq(), owner, s.Attempts())
	}
}

func TestStopStateProgressAndSnapshotConsistency(t *testing.T) {
	var s StopState
	s.MarkStageDone(StagePrecheck)
	s.MarkStageDone(StageCloseClients)
	s.SetLastErrorStage("closeClients")

	snap1 := s.Snapshot()
	if !snap1.Progress.Done[StagePrecheck] || !snap1.Progress.Done[StageCloseClients] ||
		snap1.Progress.Done[StageHeartbeat] || snap1.Progress.LastErrorStage != "closeClients" {
		t.Fatalf("snap1 progress = %+v", snap1.Progress)
	}
	if s.LastErrorStage() != "closeClients" || !s.StageDone(StageCloseClients) || s.StageDone(StageHeartbeat) {
		t.Fatal("StopState progress delegation mismatch")
	}
	if s.StageDone(StageCount) {
		t.Fatal("invalid StageDone should be false")
	}
	s.MarkStageDone(StageCount)
	if s.StageDone(StageCount) {
		t.Fatal("invalid MarkStageDone should be ignored")
	}

	s.MarkStageDone(StageHeartbeat)
	s.ClearLastErrorStage()
	if !snap1.Progress.Done[StagePrecheck] || snap1.Progress.Done[StageHeartbeat] ||
		snap1.Progress.LastErrorStage != "closeClients" {
		t.Fatalf("old snapshot mutated: %+v", snap1.Progress)
	}
	snap2 := s.Snapshot()
	if !snap2.Progress.Done[StageHeartbeat] || snap2.Progress.LastErrorStage != "" {
		t.Fatalf("snap2 progress = %+v", snap2.Progress)
	}
	if s.LastErrorStage() != "" || !s.StageDone(StageHeartbeat) {
		t.Fatal("progress after clear/update mismatch")
	}
}

func TestStopStateConcurrentBeginJoinWait(t *testing.T) {
	const (
		workers = 16
		rounds  = 100
	)
	var s StopState
	for round := 0; round < rounds; round++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		var owners atomic.Int32
		attempts := make([]*StopAttempt, workers)
		ownerFlags := make([]bool, workers)
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				<-start
				a, owner := s.Begin()
				attempts[idx] = a
				ownerFlags[idx] = owner
				if owner {
					owners.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		if owners.Load() != 1 {
			t.Fatalf("round %d owners = %d, want 1", round, owners.Load())
		}
		if s.Attempts() != 1 {
			t.Fatalf("round %d attempts = %d, want 1", round, s.Attempts())
		}
		var active *StopAttempt
		for i := 0; i < workers; i++ {
			if ownerFlags[i] {
				active = attempts[i]
			}
			if attempts[i] == nil {
				t.Fatalf("round %d missing attempt", round)
			}
		}
		for i := 0; i < workers; i++ {
			if attempts[i] != active {
				t.Fatalf("round %d joined different attempt", round)
			}
		}

		wantErr := fmt.Errorf("round %d: %w", round, apierror.ErrStopCallbacksPending)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		results := make(chan error, workers)
		startWait := make(chan struct{})
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-startWait
				results <- attempts[0].Wait(ctx)
			}()
		}
		close(startWait)
		if !active.Complete(wantErr) {
			t.Fatalf("round %d Complete failed", round)
		}
		wg.Wait()
		for i := 0; i < workers; i++ {
			select {
			case err := <-results:
				if !errors.Is(err, apierror.ErrStopCallbacksPending) || err != wantErr {
					t.Fatalf("round %d waiter err = %v, want %v", round, err, wantErr)
				}
			default:
				t.Fatalf("round %d missing waiter result", round)
			}
		}
		if s.Running() || s.Error() != wantErr {
			t.Fatalf("round %d post state running=%v err=%v", round, s.Running(), s.Error())
		}
		if err := s.Reset(); err != nil {
			t.Fatalf("round %d Reset err = %v", round, err)
		}
		cancel()
	}
}

func TestStopStateConcurrentSequentialAttemptsIsolation(t *testing.T) {
	const rounds = 100
	var s StopState
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 1; i <= rounds; i++ {
		var attempt *StopAttempt
		var owner bool
		if i == 1 {
			attempt, owner = s.Begin()
		} else {
			attempt, owner = s.Retry()
		}
		if !owner || attempt.Seq() != uint64(i) || s.Attempts() != uint64(i) {
			t.Fatalf("attempt %d mismatch seq=%d attempts=%d owner=%v", i, attempt.Seq(), s.Attempts(), owner)
		}
		var wantErr error
		if i%2 == 1 {
			wantErr = fmt.Errorf("attempt %d: %w", i, apierror.ErrStopCallbacksPending)
		}
		const waiters = 4
		results := make(chan error, waiters)
		for w := 0; w < waiters; w++ {
			go func(a *StopAttempt) {
				results <- a.Wait(ctx)
			}(attempt)
		}
		if !attempt.Complete(wantErr) {
			t.Fatalf("attempt %d Complete failed", i)
		}
		for w := 0; w < waiters; w++ {
			if err := <-results; err != wantErr {
				t.Fatalf("attempt %d waiter err = %v, want %v", i, err, wantErr)
			}
		}
		if attempt.Err() != wantErr || s.Error() != wantErr {
			t.Fatalf("attempt %d persisted err mismatch", i)
		}
		if attempt.Completed() != true {
			t.Fatalf("attempt %d not marked completed", i)
		}
	}
}

func TestStopStateConcurrentSnapshotInvariants(t *testing.T) {
	var s StopState
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			a, _ := s.Begin()
			s.MarkStageDone(Stage(i % int(StageCount)))
			if i%3 == 0 {
				a.Complete(fmt.Errorf("err %d", i))
			} else {
				a.Complete(nil)
			}
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		snap := s.Snapshot()
		if snap.Running {
			if snap.Attempt == 0 || snap.Attempt != snap.Attempts {
				t.Fatalf("running snapshot invariant broken: %+v", snap)
			}
		} else if snap.Attempt != 0 {
			t.Fatalf("idle snapshot attempt = %d, want 0", snap.Attempt)
		}
		if snap.Attempts < snap.Attempt {
			t.Fatalf("snapshot attempts < attempt: %+v", snap)
		}
		_ = snap.Progress.Done
		_ = snap.Progress.LastErrorStage
	}
}

func BenchmarkStopStateBeginComplete(b *testing.B) {
	var s StopState
	for i := 0; i < b.N; i++ {
		if _, owner := s.Begin(); !owner {
			b.Fatal("unexpected non-owner")
		}
		if !s.Complete(nil) {
			b.Fatal("complete failed")
		}
	}
}
