//go:build ws_faultinject

package connect

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestFaultInjectConnectAsyncSendQueueFullAndClose(t *testing.T) {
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
	for _, pt := range points {
		counter := &atomic.Int64{}
		counts[pt] = counter
		unregister := faultpoint.Register(pt, func() { counter.Add(1) })
		defer unregister()
	}

	// 典型 async send 路径 + 注册/注销 hook 行为。
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled:           true,
			Size:              8,
			MaxQueuedBytes:    1024,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: time.Second,
		},
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)

	var tempCalls atomic.Int64
	tempUnregister := faultpoint.Register(faultpoint.PointEnqueueBefore, func() { tempCalls.Add(1) })
	payload := []byte("fault-inject")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("first SendBytes err = %v", err)
	}
	if got := tempCalls.Load(); got == 0 {
		t.Fatal("registered hook did not fire")
	}
	tempUnregister()
	tempUnregister() // idempotent
	before := tempCalls.Load()
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("second SendBytes err = %v", err)
	}
	if got := tempCalls.Load(); got != before {
		t.Fatalf("unregistered hook fired: before=%d after=%d", before, got)
	}
	if _, err := asyncBusinessFrames(recv, 2, 2*time.Second); err != nil {
		t.Fatalf("async frames not received: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	for _, pt := range []faultpoint.Point{
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointWorkerWake,
		faultpoint.PointStateTransition,
		faultpoint.PointClose,
	} {
		if counts[pt].Load() == 0 {
			t.Fatalf("point %q was not triggered by async send/close path", pt)
		}
	}

	// 队列满路径与写失败释放预算路径。
	ts2, recv2 := newAsyncRecvServer(t)
	c2, gate, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled:           true,
			Size:              1,
			MaxQueuedBytes:    64,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: time.Second,
		},
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start gate client failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv2)
	gate.armed.Store(true)
	queued := []byte("blocked")
	if err := c2.SendBytes(&queued); err != nil {
		t.Fatalf("first gated SendBytes err = %v", err)
	}
	gate.waitEntered(t)
	full := []byte("full")
	if err := c2.SendBytes(&full); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("queue full err = %v, want ErrSendQueueFull", err)
	}
	if counts[faultpoint.PointQueueFull].Load() == 0 {
		t.Fatal("PointQueueFull was not triggered")
	}
	if err := gate.Close(); err != nil {
		t.Fatalf("gate Close err = %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return counts[faultpoint.PointBudgetRelease].Load() > 0
	}, "PointBudgetRelease was not triggered by write failure")
	_ = c2.Close()
}
