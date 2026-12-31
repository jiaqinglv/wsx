package ws

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type callbackReportedError struct {
	event EventError
	err   error
}

func TestBindServerLifecycleMergeDuplicateRejectStop(t *testing.T) {
	cfg := covValidConfig()
	cfg.IdleTimeout = -1
	var aCalls, bCalls, prevCalls int
	knownErr := errors.New("route failure")

	routerA := NewBinaryRouter()
	routerA.Use(201, func(*Client, *[]byte) error {
		aCalls++
		return nil
	})
	routerA.Use(203, func(*Client, *[]byte) error {
		return knownErr
	})
	routerB := NewBinaryRouter()
	routerB.Use(202, func(*Client, *[]byte) error {
		bCalls++
		return nil
	})

	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnBinaryMessage = func(messageType uint32, _ *Client, _ *[]byte) error {
			prevCalls++
			if messageType == 204 {
				return knownErr
			}
			return nil
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := routerA.BindServer(nil); err == nil {
		t.Fatal("BindServer(nil) should fail")
	}
	if err := routerA.BindServer(srv); err != nil {
		t.Fatalf("BindServer(A): %v", err)
	}
	if err := routerB.BindServer(srv); err != nil {
		t.Fatalf("BindServer(B): %v", err)
	}
	// Re-binding the same router merges again instead of erroring or panicking.
	if err := routerA.BindServer(srv); err != nil {
		t.Fatalf("duplicate BindServer(A): %v", err)
	}

	if err := srv.OnBinaryMessage(201, nil, nil); err != nil || aCalls != 1 || prevCalls != 0 {
		t.Fatalf("route 201 err=%v aCalls=%d prevCalls=%d", err, aCalls, prevCalls)
	}
	if err := srv.OnBinaryMessage(202, nil, nil); err != nil || bCalls != 1 || prevCalls != 0 {
		t.Fatalf("route 202 err=%v bCalls=%d prevCalls=%d", err, bCalls, prevCalls)
	}
	if err := srv.OnBinaryMessage(203, nil, nil); !errors.Is(err, knownErr) || prevCalls != 0 {
		t.Fatalf("route 203 err=%v prevCalls=%d", err, prevCalls)
	}
	if err := srv.OnBinaryMessage(204, nil, nil); !errors.Is(err, knownErr) || prevCalls != 1 {
		t.Fatalf("route 204 fallback err=%v prevCalls=%d", err, prevCalls)
	}

	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopped := false
	t.Cleanup(func() {
		if stopped {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	// Binding after Start is rejected and leaves the merged handler untouched.
	if err := routerB.BindServer(srv); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("BindServer after Start err = %v, want ErrServerAlreadyStarted", err)
	}
	c := covNewClient(9920, nil, srv)
	c.SetAuth(true)
	frame := covFrame(ClientMessageType(201), []byte("payload"))
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary dispatch on started server stopped unexpectedly")
	}
	if aCalls != 2 || bCalls != 1 || prevCalls != 1 {
		t.Fatalf("post-start dispatch calls a=%d b=%d prev=%d, want 2/1/1", aCalls, bCalls, prevCalls)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if err := srv.Stop(ctx); err != nil {
		cancel()
		t.Fatalf("Stop: %v", err)
	}
	cancel()
	stopped = true

	// No restart after Stop.
	if err := srv.Start(context.Background()); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("restart after Stop err = %v, want ErrServerClosed", err)
	}
	// BindServer rejects stopped servers as non-created state and keeps the field intact.
	if err := routerB.BindServer(srv); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("BindServer after Stop err = %v, want ErrServerAlreadyStarted", err)
	}
	if err := srv.OnBinaryMessage(201, nil, nil); err != nil || aCalls != 3 {
		t.Fatalf("post-stop bound handler err=%v aCalls=%d", err, aCalls)
	}

	// Updating through the callback lock after Stop takes effect without a stale snapshot.
	var postStopCalls int
	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = func(uint32, *Client, *[]byte) error {
		postStopCalls++
		return nil
	}
	srv.callbackCfgMu.Unlock()
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("post-stop dispatch stopped unexpectedly")
	}
	if postStopCalls != 1 || aCalls != 3 {
		t.Fatalf("post-stop update calls post=%d a=%d, want 1/3", postStopCalls, aCalls)
	}

	// Disabling after Stop falls back to UNKNOWN_MESSAGE_TYPE.
	errCh := make(chan callbackReportedError, 2)
	c.OnError = func(event EventError, err error) {
		errCh <- callbackReportedError{event: event, err: err}
	}
	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = nil
	srv.callbackCfgMu.Unlock()
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("post-stop disabled dispatch stopped unexpectedly")
	}
	select {
	case rep := <-errCh:
		if rep.event != UNKNOWN_MESSAGE_TYPE || !errors.Is(rep.err, ErrEventNotFound) {
			t.Fatalf("post-stop disabled error = (%v, %v), want UNKNOWN_MESSAGE_TYPE/ErrEventNotFound", rep.event, rep.err)
		}
	case <-time.After(time.Second):
		t.Fatal("post-stop nil handler did not report UNKNOWN_MESSAGE_TYPE")
	}
}

func TestOnBinaryMessageBehaviorStartNilAndRuntimeUpdates(t *testing.T) {
	cfg := covValidConfig()
	cfg.IdleTimeout = -1
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	c := covNewClient(9921, nil, srv)
	c.SetAuth(true)
	errCh := make(chan callbackReportedError, 4)
	c.OnError = func(event EventError, err error) {
		errCh <- callbackReportedError{event: event, err: err}
	}
	frame := covFrame(ClientMessageType(205), []byte("payload"))

	expectUnknown := func(label string) {
		t.Helper()
		if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
			t.Fatalf("%s: dispatch stopped unexpectedly", label)
		}
		select {
		case rep := <-errCh:
			if rep.event != UNKNOWN_MESSAGE_TYPE || !errors.Is(rep.err, ErrEventNotFound) {
				t.Fatalf("%s: error = (%v, %v), want UNKNOWN_MESSAGE_TYPE/ErrEventNotFound", label, rep.event, rep.err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s: missing UNKNOWN_MESSAGE_TYPE report", label)
		}
	}
	expectNoError := func(label string) {
		t.Helper()
		if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
			t.Fatalf("%s: dispatch stopped unexpectedly", label)
		}
		select {
		case rep := <-errCh:
			t.Fatalf("%s: unexpected error report (%v, %v)", label, rep.event, rep.err)
		default:
		}
	}

	// Started with a nil handler: UNKNOWN_MESSAGE_TYPE rather than a stale snapshot path.
	expectUnknown("nil handler at Start")

	var firstCalls, secondCalls atomic.Int64
	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = func(uint32, *Client, *[]byte) error {
		firstCalls.Add(1)
		return nil
	}
	srv.callbackCfgMu.Unlock()
	expectNoError("set handler after Start")
	expectNoError("second dispatch with first handler")
	if firstCalls.Load() != 2 {
		t.Fatalf("first handler calls = %d, want 2", firstCalls.Load())
	}

	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = func(uint32, *Client, *[]byte) error {
		secondCalls.Add(1)
		return nil
	}
	srv.callbackCfgMu.Unlock()
	expectNoError("replace handler after Start")
	if firstCalls.Load() != 2 || secondCalls.Load() != 1 {
		t.Fatalf("replaced handler calls = (%d,%d), want (2,1)", firstCalls.Load(), secondCalls.Load())
	}

	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = nil
	srv.callbackCfgMu.Unlock()
	expectUnknown("disable handler after Start")
	if firstCalls.Load() != 2 || secondCalls.Load() != 1 {
		t.Fatalf("disabled handler calls = (%d,%d), want (2,1)", firstCalls.Load(), secondCalls.Load())
	}

	// Handler that fails with ErrEventNotFound is reported as a callback error,
	// distinct from the nil-handler UNKNOWN_MESSAGE_TYPE path.
	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = func(uint32, *Client, *[]byte) error {
		return ErrEventNotFound
	}
	srv.callbackCfgMu.Unlock()
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("ErrEventNotFound handler dispatch stopped unexpectedly")
	}
	select {
	case rep := <-errCh:
		if rep.event != CALLBACK_ERROR || !errors.Is(rep.err, ErrEventNotFound) {
			t.Fatalf("handler error report = (%v, %v), want CALLBACK_ERROR/ErrEventNotFound", rep.event, rep.err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler ErrEventNotFound was not reported")
	}

	// BindServer before Start on a server whose handler started nil works after Start.
	cfg2 := covValidConfig()
	cfg2.IdleTimeout = -1
	bindSrv, err := NewServer(context.Background(), cfg2, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var boundCalls int
	router := NewBinaryRouter()
	router.Use(206, func(*Client, *[]byte) error {
		boundCalls++
		return nil
	})
	if err := router.BindServer(bindSrv); err != nil {
		t.Fatalf("BindServer before Start from nil handler: %v", err)
	}
	if err := bindSrv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = bindSrv.Stop(ctx)
	})
	bc := covNewClient(9922, nil, bindSrv)
	bc.SetAuth(true)
	if !bc.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(206), []byte("x")), nil, nil) {
		t.Fatal("bound router dispatch stopped unexpectedly")
	}
	if boundCalls != 1 {
		t.Fatalf("bound router calls = %d, want 1", boundCalls)
	}
}

func TestCallbackRuntimeHandlerSwapConcurrentDispatch(t *testing.T) {
	cfg := covValidConfig()
	cfg.IdleTimeout = -1
	var firstCalls, secondCalls atomic.Int64
	handler1 := func(uint32, *Client, *[]byte) error {
		firstCalls.Add(1)
		return nil
	}
	handler2 := func(uint32, *Client, *[]byte) error {
		secondCalls.Add(1)
		return nil
	}
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnBinaryMessage = handler1
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	const clientsN = 4
	const messagesPerClient = 25
	clients := make([]*Client, clientsN)
	errCh := make(chan callbackReportedError, clientsN*messagesPerClient)
	for i := range clients {
		c := covNewClient(int64(9930+i), nil, srv)
		c.SetAuth(true)
		c.OnError = func(event EventError, err error) {
			errCh <- callbackReportedError{event: event, err: err}
		}
		clients[i] = c
	}
	frame := covFrame(ClientMessageType(207), []byte("swap"))
	if !clients[0].handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("initial handler1 dispatch stopped unexpectedly")
	}
	if firstCalls.Load() != 1 {
		t.Fatalf("initial handler1 calls = %d, want 1", firstCalls.Load())
	}
	srv.callbackCfgMu.Lock()
	srv.OnBinaryMessage = handler2
	srv.callbackCfgMu.Unlock()
	if !clients[0].handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("initial handler2 dispatch stopped unexpectedly")
	}
	if secondCalls.Load() != 1 {
		t.Fatalf("initial handler2 calls = %d, want 1", secondCalls.Load())
	}

	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for i := 0; i < messagesPerClient; i++ {
				if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
					t.Errorf("concurrent dispatch stopped unexpectedly")
					return
				}
			}
		}(c)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			srv.callbackCfgMu.Lock()
			if i%2 == 0 {
				srv.OnBinaryMessage = handler1
			} else {
				srv.OnBinaryMessage = handler2
			}
			srv.callbackCfgMu.Unlock()
			runtime.Gosched()
		}
	}()
	wg.Wait()
	close(errCh)
	for rep := range errCh {
		t.Fatalf("unexpected concurrent callback error (%v, %v)", rep.event, rep.err)
	}
	total := firstCalls.Load() + secondCalls.Load()
	want := int64(2 + clientsN*messagesPerClient)
	if total != want {
		t.Fatalf("total handler calls = %d, want %d", total, want)
	}
	if firstCalls.Load() == 0 || secondCalls.Load() == 0 {
		t.Fatalf("both handlers should be observable: first=%d second=%d", firstCalls.Load(), secondCalls.Load())
	}
}
