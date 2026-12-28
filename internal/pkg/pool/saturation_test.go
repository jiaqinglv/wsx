package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func TestPoolRealAntsSequentialSubmitNoFalseOverload(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	for i := 0; i < 200; i++ {
		done := make(chan struct{})
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			// 制造任务完成与 ants worker 归还之间的调度竞争窗口。
			for j := 0; j < 200; j++ {
				_ = j
			}
			close(done)
		}); err != nil {
			t.Fatalf("Submit(%d) error = %v", i, err)
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("task %d did not run", i)
		}
	}
}

func TestPoolRealAntsConcurrentSubmit(t *testing.T) {
	p, err := New(Options{Size: 4, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	const workers = 32
	const perWorker = 20
	var wg sync.WaitGroup
	var tasks sync.WaitGroup
	tasks.Add(workers * perWorker)
	var ran atomic.Int64
	errCh := make(chan error, workers*perWorker)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				if err := p.SubmitGuarded(context.Background(), func(context.Context) {
					ran.Add(1)
					tasks.Done()
				}); err != nil {
					tasks.Done()
					errCh <- err
				}
			}
		}()
	}
	waitGroupTimeout(t, &wg, 5*time.Second)
	close(errCh)
	for err := range errCh {
		t.Fatalf("Submit() error = %v", err)
	}
	waitGroupTimeout(t, &tasks, 5*time.Second)
	if got := ran.Load(); got != workers*perWorker {
		t.Fatalf("completed tasks = %d, want %d", got, workers*perWorker)
	}
}

func TestPoolRealAntsConcurrentCancelAndClose(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	block := make(chan struct{})
	started := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	const blockedSubmits = 5
	const canceledWaits = 5
	submitResults := make(chan error, blockedSubmits)
	for i := 0; i < blockedSubmits; i++ {
		go func() { submitResults <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	}
	type ctxResult struct {
		err         error
		ctxCanceled bool
	}
	cancelResults := make(chan error, canceledWaits)
	cancels := make([]context.CancelFunc, 0, canceledWaits)
	for i := 0; i < canceledWaits; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		go func() {
			cancelResults <- p.SubmitGuarded(ctx, func(context.Context) {})
		}()
	}
	waitState(t, p, 2*time.Second, "all waiters", func() bool { return p.Waiting() == blockedSubmits+canceledWaits })
	for _, cancel := range cancels {
		cancel()
	}
	for i := 0; i < canceledWaits; i++ {
		select {
		case err := <-cancelResults:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("SubmitContext(canceled) error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("canceled SubmitContext did not return")
		}
	}
	waitState(t, p, 2*time.Second, "blocked waiters", func() bool { return p.Waiting() == blockedSubmits })

	if err := p.ReleaseTimeoutContext(context.Background(), 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeout(0) error = %v, want ErrTimeout", err)
	}
	close(block)
	for i := 0; i < blockedSubmits; i++ {
		select {
		case err := <-submitResults:
			if !errors.Is(err, ants.ErrPoolClosed) {
				t.Fatalf("blocked Submit() error = %v, want ErrPoolClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked Submit did not return after ReleaseTimeout")
		}
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after ReleaseTimeout")
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("Submit() after release error = %v, want ErrPoolClosed", err)
	}
}

func TestPoolRealAntsSaturationRejectsNonblocking(t *testing.T) {
	p, err := New(Options{Size: 1, Nonblocking: true, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	for i := 0; i < 10; i++ {
		if err := p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("nonblocking overload task should not run") }); !errors.Is(err, ants.ErrPoolOverload) {
			t.Fatalf("Submit(nonblocking saturated) error = %v, want ErrPoolOverload", err)
		}
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			t.Error("nonblocking overload task should not run")
		}); !errors.Is(err, ants.ErrPoolOverload) {
			t.Fatalf("SubmitContext(nonblocking saturated) error = %v, want ErrPoolOverload", err)
		}
	}
	close(unblock)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolWaitersWakeWithoutClose(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	const normalWaiters = 3
	const canceledWaiters = 2
	results := make(chan error, normalWaiters+canceledWaiters)
	var normalTasks sync.WaitGroup
	normalTasks.Add(normalWaiters)
	for i := 0; i < normalWaiters; i++ {
		go func() {
			results <- p.SubmitGuarded(context.Background(), func(context.Context) { normalTasks.Done() })
		}()
	}
	cancels := make([]context.CancelFunc, 0, canceledWaiters)
	for i := 0; i < canceledWaiters; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		go func() {
			results <- p.SubmitGuarded(ctx, func(context.Context) {
				t.Error("canceled waiter task should not run")
			})
		}()
	}
	waitState(t, p, 2*time.Second, "all waiters", func() bool {
		return p.Waiting() == normalWaiters+canceledWaiters
	})
	for _, cancel := range cancels {
		cancel()
	}
	canceled := 0
	for canceled < canceledWaiters {
		select {
		case err := <-results:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("SubmitContext(canceled) error = %v, want context.Canceled", err)
			}
			canceled++
		case <-time.After(2 * time.Second):
			t.Fatal("canceled waiter did not return")
		}
	}
	waitState(t, p, 2*time.Second, "normal waiters", func() bool { return p.Waiting() == normalWaiters })
	close(unblock)
	for i := 0; i < normalWaiters; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("Submit() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("normal waiter did not wake")
		}
	}
	waitGroupTimeout(t, &normalTasks, 2*time.Second)
}
