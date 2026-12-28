//go:build ws_faultinject

package ws

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestFaultInjectOwnedSendCallbacksExactlyOnce(t *testing.T) {
	points := []faultpoint.Point{
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointBudgetRelease,
		faultpoint.PointQueueFull,
	}
	counts := make(map[faultpoint.Point]*atomic.Int64, len(points))
	for _, pt := range points {
		counter := &atomic.Int64{}
		counts[pt] = counter
		unregister := faultpoint.Register(pt, func() { counter.Add(1) })
		defer unregister()
	}

	// 队列满失败路径：回调恰好一次且触发 PointQueueFull/预算释放。
	full := covNewClient(301, &websocket.Conn{}, nil)
	setRootClientProtocol(full, "v1", false)
	full.sendOnce.Do(func() {})
	testSetSendQueue(full, 1)
	testFillSendQueue(full, 1)
	fullSP := sfbJoinSpace(t, "fault-owned-full", full)
	var failCalls atomic.Int32
	if err := fullSP.SendBytesOwned(full.ID, []byte("full"), func() { failCalls.Add(1) }); !errors.Is(err, ErrSendQueueFull) || failCalls.Load() != 1 {
		t.Fatalf("fault queue full err=%v calls=%d", err, failCalls.Load())
	}
	if _, ok := testSendTryDequeue(full); !ok {
		t.Fatal("expected queued placeholder message")
	}

	// 成功广播路径 + writer 完成后释放。
	c1 := sfbClient(302, nil)
	c2 := sfbClient(303, nil)
	sp := sfbJoinSpace(t, "fault-owned-ok", c1, c2)
	released := make(chan struct{})
	var calls atomic.Int32
	if errs := sp.SendAllBytesOwned(0, []byte("fault-ok"), func() {
		calls.Add(1)
		close(released)
	}); len(errs) != 0 {
		t.Fatalf("fault broadcast errs=%v", errs)
	}
	for _, c := range []*Client{c1, c2} {
		msgs := ownedDrainMsgs(c)
		if len(msgs) != 1 {
			t.Fatalf("fault client %d msgs=%d", c.ID, len(msgs))
		}
		ownedCompleteQueuedMsg(c, msgs[0], nil)
	}
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("fault owned release not called")
	}
	if calls.Load() != 1 {
		t.Fatalf("fault owned calls=%d", calls.Load())
	}
	for _, pt := range points {
		if counts[pt].Load() == 0 {
			t.Fatalf("faultpoint %s not triggered", pt)
		}
	}
}
