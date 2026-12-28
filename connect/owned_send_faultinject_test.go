//go:build ws_faultinject

package connect

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestFaultInjectConnectOwnedSendCallbacksExactlyOnce(t *testing.T) {
	points := []faultpoint.Point{
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointWorkerWake,
		faultpoint.PointStateTransition,
		faultpoint.PointClose,
	}
	counts := make(map[faultpoint.Point]*atomic.Int64, len(points))
	for _, pt := range points {
		counter := &atomic.Int64{}
		counts[pt] = counter
		unregister := faultpoint.Register(pt, func() { counter.Add(1) })
		defer unregister()
	}

	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		NoAuth:        true,
		SendQueue:     asyncSendQueueConfig(8, 4096),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	asyncWaitInitialHeartbeat(t, recv)

	released := make(chan struct{})
	var calls atomic.Int32
	if err := c.SendBytesOwned([]byte("fault-owned-connect"), func() {
		calls.Add(1)
		close(released)
	}); err != nil {
		t.Fatalf("fault owned async send: %v", err)
	}
	frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
	if err != nil || string(frames[0]) != "fault-owned-connect" {
		t.Fatalf("fault frames=%q err=%v", frames, err)
	}
	connectOwnedWaitCallback(t, released, "fault owned release not called")
	if calls.Load() != 1 {
		t.Fatalf("fault owned calls=%d", calls.Load())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("fault owned Close: %v", err)
	}
	for _, pt := range points {
		if counts[pt].Load() == 0 {
			t.Fatalf("faultpoint %s not triggered", pt)
		}
	}
}
