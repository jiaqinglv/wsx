//go:build ws_faultinject

package ws

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// TestP2FaultInjectionCoreSettlement 在故障注入构建下验证共享写路径核心的
// 预算预留/释放、唤醒、入队观测点计数守恒，覆盖 legacy 与 writer_pool 成功/写失败
// 与队列满拒绝路径，且回调恰好一次。
func TestP2FaultInjectionCoreSettlement(t *testing.T) {
	points := []faultpoint.Point{
		faultpoint.PointEnqueueBefore,
		faultpoint.PointEnqueueAfter,
		faultpoint.PointBudgetReserve,
		faultpoint.PointBudgetRelease,
		faultpoint.PointQueueFull,
		faultpoint.PointWorkerWake,
	}
	counts := make(map[faultpoint.Point]*atomic.Int64, len(points))
	for _, pt := range points {
		counter := &atomic.Int64{}
		counts[pt] = counter
		unregister := faultpoint.Register(pt, func() { counter.Add(1) })
		defer unregister()
	}

	for _, pool := range []bool{false, true} {
		name := "legacy"
		if pool {
			name = "pool"
		}
		t.Run(name+"/success", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 0)
			sink := newBenchWriteSinkConn()
			sink.batchTarget.Store(2)
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, sink)
			setRootClientProtocol(c, "v1", false)
			var calls atomic.Int32
			released := make(chan struct{})
			var once sync.Once
			if err := c.SendBytesOwned([]byte("fi-success"), func() {
				calls.Add(1)
				once.Do(func() { close(released) })
			}); err != nil {
				t.Fatalf("SendBytesOwned: %v", err)
			}
			plain := []byte("fi-plain")
			if err := c.SendBytes(&plain); err != nil {
				t.Fatalf("SendBytes: %v", err)
			}
			p2WaitSignal(t, sink.batchDone, "fault success writes")
			p2WaitSignal(t, released, "fault success release")
			if calls.Load() != 1 {
				t.Fatalf("callback calls = %d, want 1", calls.Load())
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			p2WaitSignal(t, c.writerDone, "writerDone")
			for _, pt := range []faultpoint.Point{
				faultpoint.PointEnqueueBefore,
				faultpoint.PointEnqueueAfter,
				faultpoint.PointBudgetReserve,
				faultpoint.PointBudgetRelease,
				faultpoint.PointWorkerWake,
			} {
				if counts[pt].Load() == 0 {
					t.Fatalf("faultpoint %s not triggered on success", pt)
				}
			}
			if reserve, release := counts[faultpoint.PointBudgetReserve].Load(), counts[faultpoint.PointBudgetRelease].Load(); reserve != release {
				t.Fatalf("budget points reserve=%d release=%d, want equal", reserve, release)
			}
		})
		t.Run(name+"/write_failure", func(t *testing.T) {
			srv := p2NewPathServer(t, pool, 0)
			failConn := &wpFailConn{benchWriteSinkConn: newBenchWriteSinkConn()}
			c, _ := writerPoolNewClientWithNetConn(t, srv, 1, failConn)
			setRootClientProtocol(c, "v1", false)
			c.OnError = func(EventError, error) {}
			beforeReserve := counts[faultpoint.PointBudgetReserve].Load()
			beforeRelease := counts[faultpoint.PointBudgetRelease].Load()
			var calls atomic.Int32
			released := make(chan struct{})
			if err := c.SendBytesOwned([]byte("fi-fail"), func() {
				calls.Add(1)
				close(released)
			}); err != nil {
				t.Fatalf("SendBytesOwned: %v", err)
			}
			p2WaitSignal(t, released, "fault failure release")
			p2WaitSignal(t, c.writerDone, "writerDone after fault write failure")
			_ = c.Close()
			if calls.Load() != 1 {
				t.Fatalf("callback calls = %d, want 1", calls.Load())
			}
			reserveDelta := counts[faultpoint.PointBudgetReserve].Load() - beforeReserve
			releaseDelta := counts[faultpoint.PointBudgetRelease].Load() - beforeRelease
			if reserveDelta != 1 || releaseDelta != 1 {
				t.Fatalf("fault failure budget deltas reserve=%d release=%d, want 1/1", reserveDelta, releaseDelta)
			}
		})
	}

	t.Run("queue_full_reject", func(t *testing.T) {
		c := covNewClient(7201, &websocket.Conn{}, nil)
		c.OnError = func(EventError, error) {}
		testSetSendQueue(c, 1)
		c.sendOnce.Do(func() {})
		setRootClientProtocol(c, "v1", false)
		if !testSendEnqueue(c, outboundMessage{}) {
			t.Fatal("prefill queue failed")
		}
		beforeReserve := counts[faultpoint.PointBudgetReserve].Load()
		beforeRelease := counts[faultpoint.PointBudgetRelease].Load()
		beforeFull := counts[faultpoint.PointQueueFull].Load()
		var calls atomic.Int32
		err := c.SendBytesOwned([]byte("fi-full"), func() { calls.Add(1) })
		if !errors.Is(err, ErrSendQueueFull) || calls.Load() != 1 {
			t.Fatalf("queue full err=%v calls=%d", err, calls.Load())
		}
		if counts[faultpoint.PointBudgetReserve].Load() != beforeReserve+1 ||
			counts[faultpoint.PointBudgetRelease].Load() != beforeRelease+1 ||
			counts[faultpoint.PointQueueFull].Load() != beforeFull+1 {
			t.Fatalf("queue full fault counts reserve=%d release=%d full=%d",
				counts[faultpoint.PointBudgetReserve].Load()-beforeReserve,
				counts[faultpoint.PointBudgetRelease].Load()-beforeRelease,
				counts[faultpoint.PointQueueFull].Load()-beforeFull)
		}
		// 清理占位条目释放预算。
		for _, msg := range testSendDrain(c, false) {
			c.discardQueuedMessage(msg)
		}
	})
}
