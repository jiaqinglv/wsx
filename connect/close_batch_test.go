package connect

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

func assertCloseBatchGoroutinesSettled(t *testing.T, baseline int) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseline
	}, "close batch feeder/worker goroutine leaked")
}

func receiveStopResult(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return")
		return nil
	}
}

func TestCloseClientBatchEmptyNilAndCanceledContext(t *testing.T) {
	s := &WebSocketClientServer{}
	if waitErr, errs := s.closeClientBatch(context.Background(), nil); waitErr != nil || len(errs) != 0 {
		t.Fatalf("empty batch = %v, %v", waitErr, errs)
	}

	c := connectCovManualClient()
	s = &WebSocketClientServer{Clients: []*ClientConnect{c}, RWMutex: new(sync.RWMutex), CloseTimeout: time.Second}
	if waitErr, errs := s.closeClientBatch(nil, []*ClientConnect{c}); waitErr != nil || len(errs) != 0 {
		t.Fatalf("nil ctx batch = %v, %v", waitErr, errs)
	}
	if !c.closeComplete() {
		t.Fatal("nil ctx client did not close")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	untouched := connectCovManualClient()
	waitErr, errs := s.closeClientBatch(ctx, []*ClientConnect{untouched})
	if !errors.Is(waitErr, context.Canceled) || len(errs) != 0 {
		t.Fatalf("canceled batch = %v, %v", waitErr, errs)
	}
	if untouched.closeComplete() {
		t.Fatal("canceled batch must not start closing clients")
	}
	if _, status := untouched.getConn(); status != ws.CONNECTED {
		t.Fatalf("canceled batch changed status to %v", status)
	}
}

func TestClientServerStopBatchCtxCancelAndRetry(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const clientCount = 4
	entered := make(chan int, clientCount)
	release := make(chan struct{})
	calls := make([]atomic.Int32, clientCount)
	clients := make([]*ClientConnect, clientCount)
	for i := range clients {
		idx := i
		clients[idx] = &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				calls[idx].Add(1)
				entered <- idx
				<-release
				return nil
			},
		}
	}
	s := &WebSocketClientServer{
		Clients:          clients,
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 1,
		CloseTimeout:     2 * time.Second,
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- s.Stop(ctx) }()

	select {
	case idx := <-entered:
		if idx != 0 {
			t.Fatalf("first blocked OnClose idx = %d, want 0", idx)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first OnClose was not entered")
	}
	cancel()
	err := receiveStopResult(t, result)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop err = %v, want context.Canceled", err)
	}
	// feeder 在 ctx 取消后中止，未完成的客户端保留供后续 Stop 重试。
	if got := calls[0].Load(); got != 1 {
		t.Fatalf("client0 OnClose calls = %d, want 1", got)
	}
	for i := 1; i < clientCount; i++ {
		if got := calls[i].Load(); got != 0 {
			t.Fatalf("client%d OnClose calls = %d, want 0 before retry", i, got)
		}
	}
	s.RWMutex.RLock()
	tracked := len(s.Clients)
	s.RWMutex.RUnlock()
	if tracked != clientCount {
		t.Fatalf("tracked clients after ctx cancel = %d, want %d", tracked, clientCount)
	}

	close(release)
	waitFor(t, 2*time.Second, func() bool { return clients[0].closeComplete() }, "first client did not finish close")
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop err = %v", err)
	}
	for i := range clients {
		if got := calls[i].Load(); got != 1 {
			t.Fatalf("client%d OnClose calls = %d, want 1", i, got)
		}
	}
	s.RWMutex.RLock()
	tracked = len(s.Clients)
	s.RWMutex.RUnlock()
	if tracked != 0 {
		t.Fatalf("tracked clients after retry = %d, want 0", tracked)
	}
	assertCloseBatchGoroutinesSettled(t, baseline)
}

func TestClientServerStopBatchShortDeadlineAndRetry(t *testing.T) {
	baseline := runtime.NumGoroutine()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		OnClose: func(int64, string) error {
			calls.Add(1)
			close(entered)
			<-release
			return nil
		},
	}
	s := &WebSocketClientServer{
		Clients:          []*ClientConnect{c},
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 1,
		CloseTimeout:     2 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.Stop(ctx) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("OnClose was not entered")
	}
	err := receiveStopResult(t, result)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop err = %v, want context.DeadlineExceeded", err)
	}
	s.RWMutex.RLock()
	tracked := len(s.Clients)
	s.RWMutex.RUnlock()
	if tracked != 1 {
		t.Fatalf("tracked clients after deadline = %d, want 1", tracked)
	}

	close(release)
	waitFor(t, 2*time.Second, func() bool { return c.closeComplete() }, "client did not finish close")
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop err = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("OnClose calls = %d, want 1", calls.Load())
	}
	assertCloseBatchGoroutinesSettled(t, baseline)
}

func TestClientServerStopBatchConcurrentRetryConverges(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const clientCount = 3
	entered := make(chan struct{}, clientCount)
	release := make(chan struct{})
	calls := make([]atomic.Int32, clientCount)
	clients := make([]*ClientConnect, clientCount)
	for i := range clients {
		idx := i
		clients[idx] = &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				calls[idx].Add(1)
				entered <- struct{}{}
				<-release
				return nil
			},
		}
	}
	s := &WebSocketClientServer{
		Clients:          clients,
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 1,
		CloseTimeout:     2 * time.Second,
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstResult := make(chan error, 1)
	go func() { firstResult <- s.Stop(firstCtx) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first Stop did not enter OnClose")
	}
	secondResult := make(chan error, 1)
	go func() { secondResult <- s.Stop(context.Background()) }()
	cancelFirst()
	if err := receiveStopResult(t, firstResult); !errors.Is(err, context.Canceled) {
		t.Fatalf("first Stop err = %v, want context.Canceled", err)
	}
	close(release)
	if err := receiveStopResult(t, secondResult); err != nil {
		t.Fatalf("second Stop err = %v", err)
	}
	for i := range clients {
		if got := calls[i].Load(); got != 1 {
			t.Fatalf("client%d OnClose calls = %d, want 1", i, got)
		}
	}
	s.RWMutex.RLock()
	tracked := len(s.Clients)
	s.RWMutex.RUnlock()
	if tracked != 0 {
		t.Fatalf("tracked clients after concurrent retry = %d, want 0", tracked)
	}
	assertCloseBatchGoroutinesSettled(t, baseline)
}

type closeBatchPanicDeadlineContext struct {
	err error
}

func (c *closeBatchPanicDeadlineContext) Deadline() (time.Time, bool) { panic(c.err) }
func (c *closeBatchPanicDeadlineContext) Done() <-chan struct{}       { return nil }
func (c *closeBatchPanicDeadlineContext) Err() error                  { return nil }
func (c *closeBatchPanicDeadlineContext) Value(any) any               { return nil }

func TestClientServerStopBatchPanicWorkerIsolatedAndRetry(t *testing.T) {
	baseline := runtime.NumGoroutine()
	panicErr := errors.New("close batch client panic")
	panicClient := connectCovManualClient()
	panicClient.Logger = newBenchLogging()
	panicClient.sendQueue = newSendQueue(SendQueueConfig{
		Enabled:           true,
		Size:              1,
		MaxQueuedBytes:    64,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
	})
	var panicCalls atomic.Int32
	panicClient.OnClose = func(int64, string) error {
		panicCalls.Add(1)
		return nil
	}
	normalClient := connectCovManualClient()
	normalClient.Logger = newBenchLogging()
	var normalCalls atomic.Int32
	normalClient.OnClose = func(int64, string) error {
		normalCalls.Add(1)
		return nil
	}
	s := &WebSocketClientServer{
		Clients:          []*ClientConnect{panicClient, normalClient},
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 1,
		CloseTimeout:     2 * time.Second,
	}
	err := s.Stop(&closeBatchPanicDeadlineContext{err: panicErr})
	if !errors.Is(err, panicErr) {
		t.Fatalf("Stop err = %v, want panic error", err)
	}
	// 同一 worker 在 panic 隔离后继续关闭后续客户端。
	if normalCalls.Load() != 1 || !normalClient.closeComplete() {
		t.Fatalf("normal client was not closed after worker panic: calls=%d complete=%v", normalCalls.Load(), normalClient.closeComplete())
	}
	s.RWMutex.RLock()
	tracked := append([]*ClientConnect(nil), s.Clients...)
	s.RWMutex.RUnlock()
	if len(tracked) != 1 || tracked[0] != panicClient {
		t.Fatalf("tracked after panic = %v, want only panic client", tracked)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop err = %v", err)
	}
	if panicCalls.Load() != 1 || !panicClient.closeComplete() {
		t.Fatalf("panic client retry calls=%d complete=%v", panicCalls.Load(), panicClient.closeComplete())
	}
	s.RWMutex.RLock()
	tracked = append([]*ClientConnect(nil), s.Clients...)
	s.RWMutex.RUnlock()
	if len(tracked) != 0 {
		t.Fatalf("tracked after retry = %v, want empty", tracked)
	}
	assertCloseBatchGoroutinesSettled(t, baseline)
}
