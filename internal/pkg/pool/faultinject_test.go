//go:build ws_faultinject

package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/panjf2000/ants/v2"
)

func TestPoolFaultpointsTriggerAndUnregister(t *testing.T) {
	var mu sync.Mutex
	counts := map[faultpoint.Point]int{}
	var current atomic.Pointer[Pool]
	points := []faultpoint.Point{
		faultpoint.PointStateTransition,
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointBudgetRelease,
		faultpoint.PointClose,
		faultpoint.PointWorkerWake,
		faultpoint.PointQueueFull,
	}
	unregisters := make([]func(), 0, len(points))
	for _, pt := range points {
		pt := pt
		unregisters = append(unregisters, faultpoint.Register(pt, func() {
			// Hooks must run outside the pool lock; Stats would deadlock otherwise.
			if p := current.Load(); p != nil {
				_ = p.Stats()
			}
			mu.Lock()
			counts[pt]++
			mu.Unlock()
		}))
	}
	count := func(pt faultpoint.Point) int {
		mu.Lock()
		defer mu.Unlock()
		return counts[pt]
	}
	snapshot := func() map[faultpoint.Point]int {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[faultpoint.Point]int, len(counts))
		for k, v := range counts {
			out[k] = v
		}
		return out
	}

	// Typical Submit plus nonblocking capacity-full rejection and Tune state change.
	p1, err := New(Options{Size: 1, Nonblocking: true, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	current.Store(p1)
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p1.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := p1.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit(nonblocking full) error = %v, want ErrPoolOverload", err)
	}
	p1.TuneContext(context.Background(), 2)
	close(unblock)
	if err := p1.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
	if got := p1.Stats().Active; got != 0 {
		t.Fatalf("Active() = %d, want 0", got)
	}

	// Blocking admission waiter woken by slot release, then Release close.
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	current.Store(p2)
	started2 := make(chan struct{})
	unblock2 := make(chan struct{})
	if err := p2.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-unblock2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	woken := make(chan struct{})
	submitErr := make(chan error, 1)
	go func() {
		submitErr <- p2.SubmitGuarded(context.Background(), func(context.Context) { close(woken) })
	}()
	waitState(t, p2, time.Second, "admit waiter", func() bool { return p2.Waiting() == 1 })
	close(unblock2)
	waitChan(t, woken, time.Second, "woken task ran")
	if err := waitErrChan(t, submitErr, time.Second, "woken Submit"); err != nil {
		t.Fatalf("woken Submit() error = %v", err)
	}
	p2.ReleaseContext(context.Background())

	// Retry path produces repeated enqueue hooks and releases the reserved slot.
	deps := defaultPoolDeps()
	var attempts atomic.Int32
	deps.submit = func(ap *ants.Pool, task func()) error {
		if attempts.Add(1) == 1 {
			return ants.ErrPoolOverload
		}
		return ap.Submit(task)
	}
	p3, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	current.Store(p3)
	p3.retryBackoff = time.Millisecond
	p3.retryMaxBackoff = time.Millisecond
	if err := p3.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit(retry) error = %v", err)
	}
	if attempts.Load() < 2 {
		t.Fatalf("submit attempts = %d, want at least 2", attempts.Load())
	}
	p3.ReleaseContext(context.Background())

	// Post-admission overload rejection path.
	var rejected atomic.Int32
	deps2 := defaultPoolDeps()
	deps2.submit = func(*ants.Pool, func()) error {
		rejected.Add(1)
		return ants.ErrPoolOverload
	}
	p4, err := newWithDeps(Options{Size: 1, Nonblocking: true, Logger: discardLogger()}, deps2)
	if err != nil {
		t.Fatal(err)
	}
	current.Store(p4)
	if err := p4.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("Submit(post-admission overload) error = %v, want ErrPoolOverload", err)
	}
	if rejected.Load() != 1 {
		t.Fatalf("submit calls = %d, want 1", rejected.Load())
	}
	p4.ReleaseContext(context.Background())

	for _, pt := range points {
		if got := count(pt); got == 0 {
			t.Fatalf("faultpoint %q was not triggered", pt)
		}
	}

	// Unregister is idempotent and stops hooks from firing.
	for _, unregister := range unregisters {
		unregister()
		unregister()
	}
	before := snapshot()
	p5, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	current.Store(p5)
	if err := p5.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit after unregister error = %v", err)
	}
	p5.ReleaseContext(context.Background())
	if got := snapshot(); len(got) != len(before) {
		t.Fatalf("hook map changed after unregister: before=%v after=%v", before, got)
	} else {
		for pt, n := range before {
			if got[pt] != n {
				t.Fatalf("faultpoint %q fired after unregister: %d -> %d", pt, n, got[pt])
			}
		}
	}

}
