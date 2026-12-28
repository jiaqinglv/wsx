//go:build ws_faultinject

package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestFaultpointProductionHooks(t *testing.T) {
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
	counts := make(map[faultpoint.Point]*atomic.Int64, len(points))
	wakeCh := make(chan struct{}, 8)
	releaseCh := make(chan struct{}, 8)
	queueFullCh := make(chan struct{}, 8)
	for _, p := range points {
		counts[p] = new(atomic.Int64)
	}
	unregisters := make([]func(), 0, len(points))
	for _, p := range points {
		point := p
		unregisters = append(unregisters, faultpoint.Register(point, func() {
			counts[point].Add(1)
			switch point {
			case faultpoint.PointWorkerWake:
				select {
				case wakeCh <- struct{}{}:
				default:
				}
			case faultpoint.PointBudgetRelease:
				select {
				case releaseCh <- struct{}{}:
				default:
				}
			case faultpoint.PointQueueFull:
				select {
				case queueFullCh <- struct{}{}:
				default:
				}
			}
		}))
	}
	unregistered := false
	unregisterAll := func() {
		if unregistered {
			return
		}
		unregistered = true
		for _, unregister := range unregisters {
			unregister()
			unregister()
		}
	}
	t.Cleanup(unregisterAll)

	// Real client enqueue / budget reserve+release / writer wake / close.
	clientConn, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covManualServer()
	client := covNewClient(7101, clientConn, srv)
	client.OnError = func(EventError, error) {}
	srv.clients.Insert(client.ID, client)

	payload := []byte("hook")
	if err := client.SendText(&payload); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	select {
	case <-wakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("PointWorkerWake hook not fired")
	}
	select {
	case <-releaseCh:
	case <-time.After(2 * time.Second):
		t.Fatal("PointBudgetRelease hook not fired")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Client.Close: %v", err)
	}

	// Queue full path with writer disabled so the bounded sendCh stays full.
	fullClient := &Client{conn: &websocket.Conn{}, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (&websocket.Conn{} != nil), "")}
	testSetSendQueue(fullClient, 1)
	fullClient.localBudget.SetLimit(64)
	fullClient.sendOnce.Do(func() {})
	if err := fullClient.enqueueWithGuard(websocket.TextMessage, []byte("one"), false, nil, 0); err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	if err := fullClient.enqueueWithGuard(websocket.TextMessage, []byte("two"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("queue full err = %v, want ErrSendQueueFull", err)
	}
	select {
	case <-queueFullCh:
	case <-time.After(2 * time.Second):
		t.Fatal("PointQueueFull hook not fired")
	}

	// Budget exceeded path also reports PointQueueFull with budget rollback.
	budgetClient := &Client{conn: &websocket.Conn{}, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (&websocket.Conn{} != nil), "")}
	testSetSendQueue(budgetClient, 2)
	budgetClient.localBudget.SetLimit(3)
	budgetClient.sendOnce.Do(func() {})
	if err := budgetClient.enqueueWithGuard(websocket.TextMessage, []byte("abc"), false, nil, 0); err != nil {
		t.Fatalf("budget enqueue: %v", err)
	}
	if err := budgetClient.enqueueWithGuard(websocket.TextMessage, []byte("de"), false, nil, 0); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("budget exceeded err = %v, want ErrQueuedBytesExceeded", err)
	}

	// Server Stop transitions state and fires PointStateTransition.
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("Server.Stop: %v", err)
	}

	for _, p := range points {
		if got := counts[p].Load(); got == 0 {
			t.Fatalf("faultpoint %s was not triggered", p)
		}
	}

	snapshot := make(map[faultpoint.Point]int64, len(points))
	for _, p := range points {
		snapshot[p] = counts[p].Load()
	}
	unregisterAll()
	if err := fullClient.enqueueWithGuard(websocket.TextMessage, []byte("three"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("queue full after unregister err = %v", err)
	}
	for _, p := range points {
		faultpoint.Trigger(p)
		if got := counts[p].Load(); got != snapshot[p] {
			t.Fatalf("hook for %s fired after unregister: %d -> %d", p, snapshot[p], got)
		}
	}
}
