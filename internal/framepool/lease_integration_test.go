package framepool

import (
	"errors"
	"sync"
	"testing"

	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// TestPayloadLeaseFramepoolReleaseThenPut simulates the full lease contract:
// acquire -> enqueue -> start write -> WriteDone -> Release (Put in callback).
func TestPayloadLeaseFramepoolReleaseThenPut(t *testing.T) {
	const size = 1024
	p, err := New(Config{
		MaxBuffers:     1,
		MaxBufferBytes: size,
		MaxTotalBytes:  size,
		ClearOnPut:     true,
	})
	if err != nil {
		t.Fatal(err)
	}

	buf := p.Acquire(size)
	if len(buf) != size {
		t.Fatalf("Acquire(%d) len = %d", size, len(buf))
	}
	ptr := &buf[0]
	for i := range buf {
		buf[i] = byte(i)
	}

	var (
		lease         *clientstate.PayloadLease
		events        []string
		callbackState clientstate.LeaseState = 255
		putResult     bool
		callbackCount int
	)
	lease = clientstate.NewPayloadLease(func() {
		callbackCount++
		callbackState = lease.State()
		events = append(events, "release-callback")
		putResult = p.Put(buf)
	})

	if got := lease.State(); got != clientstate.LeaseOwned {
		t.Fatalf("initial state = %v, want owned", got)
	}
	if lease.Release() {
		t.Fatal("Release while owned should be rejected")
	}
	if callbackCount != 0 || p.Stats().Put != 0 {
		t.Fatalf("premature Release ran callback or Put: callbackCount=%d stats=%+v", callbackCount, p.Stats())
	}

	if !lease.Enqueue() {
		t.Fatal("Enqueue failed")
	}
	events = append(events, "enqueue")
	if got := lease.State(); got != clientstate.LeaseQueued {
		t.Fatalf("state after Enqueue = %v, want queued", got)
	}
	if lease.Release() {
		t.Fatal("Release while queued should be rejected")
	}
	if callbackCount != 0 || p.Stats().Put != 0 {
		t.Fatalf("Release before writer ran callback or Put: callbackCount=%d stats=%+v", callbackCount, p.Stats())
	}

	if !lease.StartWrite() {
		t.Fatal("StartWrite failed")
	}
	events = append(events, "start-write")
	if got := lease.State(); got != clientstate.LeaseInFlight {
		t.Fatalf("state after StartWrite = %v, want in-flight", got)
	}
	buf[0] = 0xEE // writer owns and mutates the payload while in-flight.
	if lease.Release() {
		t.Fatal("Release while in-flight should be rejected")
	}
	if callbackCount != 0 || p.Stats().Put != 0 {
		t.Fatalf("Release before WriteDone ran callback or Put: callbackCount=%d stats=%+v", callbackCount, p.Stats())
	}

	if !lease.WriteDone(nil) {
		t.Fatal("WriteDone failed")
	}
	events = append(events, "write-done")
	if got := lease.State(); got != clientstate.LeaseWritten {
		t.Fatalf("state after WriteDone = %v, want written", got)
	}

	if !lease.Release() {
		t.Fatal("Release after WriteDone failed")
	}
	if callbackCount != 1 {
		t.Fatalf("callbackCount = %d, want 1", callbackCount)
	}
	if callbackState != clientstate.LeaseReleased {
		t.Fatalf("callback saw state %v, want released", callbackState)
	}
	if !putResult {
		t.Fatal("Put inside release callback was rejected")
	}
	if got := p.Stats(); got.Put != 1 || got.Release != 1 || got.CurrentBuffers != 1 || got.CurrentBytes != size {
		t.Fatalf("stats after release callback = %+v", got)
	}

	wantEvents := []string{"enqueue", "start-write", "write-done", "release-callback"}
	if len(events) != len(wantEvents) {
		t.Fatalf("events = %v, want %v", events, wantEvents)
	}
	for i := range wantEvents {
		if events[i] != wantEvents[i] {
			t.Fatalf("event[%d] = %q, want %q (all events %v)", i, events[i], wantEvents[i], events)
		}
	}

	// Duplicate Release must not invoke the callback or Put the buffer twice.
	if lease.Release() {
		t.Fatal("second Release should be rejected")
	}
	if callbackCount != 1 {
		t.Fatalf("callbackCount after duplicate Release = %d, want 1", callbackCount)
	}
	if got := p.Stats(); got.Put != 1 || got.Release != 1 {
		t.Fatalf("stats after duplicate Release = %+v", got)
	}

	// The next Acquire reuses the returned buffer, and ClearOnPut zeroed it.
	reused := p.Acquire(size)
	if got := p.Stats(); got.Reuse != 1 {
		t.Fatalf("stats after reuse Acquire = %+v", got)
	}
	if &reused[0] != ptr {
		t.Fatal("expected Acquire to reuse the buffer returned via Release callback")
	}
	for i, b := range reused {
		if b != 0 {
			t.Fatalf("cleared buffer byte %d = %d, want 0", i, b)
		}
	}
	if !p.Put(reused) {
		t.Fatal("Put of reused buffer rejected")
	}
}

// TestPayloadLeaseFramepoolForceAbortInFlight verifies that ForceAbort during
// in-flight keeps the payload checked out until WriteDone, rejects Release
// before WriteDone, and only then releases and Puts the buffer.
func TestPayloadLeaseFramepoolForceAbortInFlight(t *testing.T) {
	const size = 512
	p, err := New(Config{
		MaxBuffers:     1,
		MaxBufferBytes: size,
		MaxTotalBytes:  size,
	})
	if err != nil {
		t.Fatal(err)
	}

	buf := p.Acquire(size)
	ptr := &buf[0]
	buf[0] = 0x42

	var (
		lease         *clientstate.PayloadLease
		events        []string
		callbackState clientstate.LeaseState = 255
		putResult     bool
		callbackCount int
	)
	lease = clientstate.NewPayloadLease(func() {
		callbackCount++
		callbackState = lease.State()
		events = append(events, "release-callback")
		putResult = p.Put(buf)
	})

	if !lease.Enqueue() {
		t.Fatal("Enqueue failed")
	}
	if !lease.StartWrite() {
		t.Fatal("StartWrite failed")
	}
	events = append(events, "start-write")
	if !lease.ForceAbort() {
		t.Fatal("ForceAbort in-flight failed")
	}
	events = append(events, "force-abort")
	if got := lease.State(); got != clientstate.LeaseInFlight {
		t.Fatalf("state after in-flight ForceAbort = %v, want in-flight", got)
	}
	if lease.ForceAbort() {
		t.Fatal("second ForceAbort in-flight should be rejected")
	}
	if lease.Release() {
		t.Fatal("Release while in-flight after ForceAbort should be rejected")
	}
	if callbackCount != 0 || p.Stats().Put != 0 || p.Stats().Release != 0 || p.Stats().CurrentBuffers != 0 {
		t.Fatalf("in-flight abort released early: callbackCount=%d stats=%+v", callbackCount, p.Stats())
	}

	// While the writer still owns the buffer, the pool must not reuse it.
	other := p.Acquire(size)
	if &other[0] == ptr {
		t.Fatal("pool reused a buffer still owned by the in-flight writer")
	}
	if got := p.Stats(); got.Reuse != 0 || got.Put != 0 {
		t.Fatalf("stats while writer in-flight = %+v", got)
	}

	// Writer exits after abort was requested: state becomes aborted regardless of err.
	if !lease.WriteDone(errors.New("writer exited after force abort")) {
		t.Fatal("WriteDone after ForceAbort failed")
	}
	events = append(events, "write-done")
	if got := lease.State(); got != clientstate.LeaseAborted {
		t.Fatalf("state after aborted WriteDone = %v, want aborted", got)
	}
	if lease.Release() == false {
		t.Fatal("Release after WriteDone failed")
	}
	if callbackCount != 1 || callbackState != clientstate.LeaseReleased || !putResult {
		t.Fatalf("callback mismatch: count=%d state=%v put=%v", callbackCount, callbackState, putResult)
	}
	if got := p.Stats(); got.Put != 1 || got.Release != 1 || got.CurrentBuffers != 1 {
		t.Fatalf("stats after abort release = %+v", got)
	}
	wantEvents := []string{"start-write", "force-abort", "write-done", "release-callback"}
	if len(events) != len(wantEvents) {
		t.Fatalf("events = %v, want %v", events, wantEvents)
	}
	for i := range wantEvents {
		if events[i] != wantEvents[i] {
			t.Fatalf("event[%d] = %q, want %q (all events %v)", i, events[i], wantEvents[i], events)
		}
	}

	// After Release the buffer is back in the pool and can be reused.
	if lease.Release() {
		t.Fatal("duplicate Release should be rejected")
	}
	reused := p.Acquire(size)
	if &reused[0] != ptr {
		t.Fatal("expected buffer to be reusable only after Release callback Put")
	}
	if got := p.Stats(); got.Reuse != 1 || got.Put != 1 {
		t.Fatalf("stats after reuse = %+v", got)
	}
}

// TestPayloadLeaseFramepoolTerminalPaths covers failed writes and aborts before
// the writer takes ownership; both require Release before the buffer is Puted.
func TestPayloadLeaseFramepoolTerminalPaths(t *testing.T) {
	cases := []struct {
		name  string
		drive func(t *testing.T, lease *clientstate.PayloadLease)
		want  clientstate.LeaseState
	}{
		{
			name: "write_failed",
			drive: func(t *testing.T, lease *clientstate.PayloadLease) {
				if !lease.Enqueue() || !lease.StartWrite() {
					t.Fatal("failed to enqueue/start write")
				}
				if !lease.WriteDone(errors.New("write failed")) {
					t.Fatal("WriteDone(err) failed")
				}
			},
			want: clientstate.LeaseFailed,
		},
		{
			name: "abort_queued",
			drive: func(t *testing.T, lease *clientstate.PayloadLease) {
				if !lease.Enqueue() {
					t.Fatal("Enqueue failed")
				}
				if !lease.Abort() {
					t.Fatal("Abort while queued failed")
				}
			},
			want: clientstate.LeaseAborted,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const size = 128
			p, err := New(Config{
				MaxBuffers:     1,
				MaxBufferBytes: size,
				MaxTotalBytes:  size,
			})
			if err != nil {
				t.Fatal(err)
			}
			buf := p.Acquire(size)
			ptr := &buf[0]

			putCalled := false
			lease := clientstate.NewPayloadLease(func() {
				putCalled = p.Put(buf)
			})
			tc.drive(t, lease)
			if got := lease.State(); got != tc.want {
				t.Fatalf("state = %v, want %v", got, tc.want)
			}
			if p.Stats().Put != 0 {
				t.Fatalf("Put ran before Release: %+v", p.Stats())
			}
			if !lease.Release() {
				t.Fatal("Release failed")
			}
			if !putCalled {
				t.Fatal("Put in release callback failed")
			}
			if lease.Release() {
				t.Fatal("duplicate Release should be rejected")
			}
			if got := p.Stats(); got.Put != 1 || got.Release != 1 || got.CurrentBuffers != 1 {
				t.Fatalf("stats after release = %+v", got)
			}
			reused := p.Acquire(size)
			if &reused[0] != ptr {
				t.Fatal("expected buffer reuse after Release callback Put")
			}
		})
	}
}

// TestPayloadLeaseFramepoolInFlightWriterOrdering uses a concurrent writer to
// confirm that ForceAbort in-flight and Release cannot return the buffer to the
// pool until the writer calls WriteDone.
func TestPayloadLeaseFramepoolInFlightWriterOrdering(t *testing.T) {
	const size = 256
	p, err := New(Config{
		MaxBuffers:     1,
		MaxBufferBytes: size,
		MaxTotalBytes:  size,
		ClearOnPut:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	buf := p.Acquire(size)
	ptr := &buf[0]

	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}
	var (
		lease         *clientstate.PayloadLease
		callbackState clientstate.LeaseState
		callbackCount int
		putResult     bool
	)
	lease = clientstate.NewPayloadLease(func() {
		mu.Lock()
		defer mu.Unlock()
		callbackCount++
		callbackState = lease.State()
		putResult = p.Put(buf)
		events = append(events, "release-callback")
	})
	if !lease.Enqueue() {
		t.Fatal("Enqueue failed")
	}
	record("enqueue")

	writerStarted := make(chan struct{})
	finishWriter := make(chan struct{})
	writerDone := make(chan clientstate.LeaseState, 1)
	go func() {
		if !lease.StartWrite() {
			close(writerStarted)
			writerDone <- lease.State()
			return
		}
		record("start-write")
		close(writerStarted)
		<-finishWriter
		buf[0] = 0x7F // writer still owns the payload until WriteDone.
		lease.WriteDone(nil)
		record("write-done")
		writerDone <- lease.State()
	}()

	<-writerStarted
	if got := lease.State(); got != clientstate.LeaseInFlight {
		t.Fatalf("state after writer started = %v, want in-flight", got)
	}
	if !lease.ForceAbort() {
		t.Fatal("ForceAbort in-flight failed")
	}
	record("force-abort")
	if got := lease.State(); got != clientstate.LeaseInFlight {
		t.Fatalf("state after ForceAbort = %v, want in-flight", got)
	}
	if lease.Release() {
		t.Fatal("Release before writer WriteDone should be rejected")
	}
	if got := p.Stats(); got.Put != 0 || got.Release != 0 || got.CurrentBuffers != 0 {
		t.Fatalf("buffer returned to pool before writer completion: %+v", got)
	}

	// Checked-out buffer must not be handed out again while writer is active.
	other := p.Acquire(size)
	if &other[0] == ptr {
		t.Fatal("pool reused buffer while writer still in-flight")
	}
	if got := p.Stats(); got.Reuse != 0 || got.Put != 0 {
		t.Fatalf("stats before writer completion = %+v", got)
	}

	close(finishWriter)
	if got := <-writerDone; got != clientstate.LeaseAborted {
		t.Fatalf("writer observed state %v, want aborted", got)
	}
	if !lease.Release() {
		t.Fatal("Release after writer completion failed")
	}

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	gotState := callbackState
	gotCount := callbackCount
	gotResult := putResult
	mu.Unlock()
	if gotCount != 1 || gotState != clientstate.LeaseReleased || !gotResult {
		t.Fatalf("callback mismatch: count=%d state=%v put=%v", gotCount, gotState, gotResult)
	}
	wantEvents := []string{"enqueue", "start-write", "force-abort", "write-done", "release-callback"}
	if len(gotEvents) != len(wantEvents) {
		t.Fatalf("events = %v, want %v", gotEvents, wantEvents)
	}
	for i := range wantEvents {
		if gotEvents[i] != wantEvents[i] {
			t.Fatalf("event[%d] = %q, want %q (all events %v)", i, gotEvents[i], wantEvents[i], gotEvents)
		}
	}
	if got := p.Stats(); got.Put != 1 || got.Release != 1 || got.CurrentBuffers != 1 {
		t.Fatalf("stats after release = %+v", got)
	}

	reused := p.Acquire(size)
	if &reused[0] != ptr {
		t.Fatal("expected buffer reuse after writer-driven Release callback Put")
	}
}
