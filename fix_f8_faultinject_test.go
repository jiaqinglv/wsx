//go:build ws_faultinject

package ws

import (
	"sync/atomic"
	"testing"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestF8FaultInjectOwnedCloseReleasesExactlyOnce(t *testing.T) {
	var closeHits, budgetRelease, budgetReserve, enqueueAfter atomic.Int32
	unregisterClose := faultpoint.Register(faultpoint.PointClose, func() { closeHits.Add(1) })
	unregisterRelease := faultpoint.Register(faultpoint.PointBudgetRelease, func() { budgetRelease.Add(1) })
	unregisterReserve := faultpoint.Register(faultpoint.PointBudgetReserve, func() { budgetReserve.Add(1) })
	unregisterEnqueue := faultpoint.Register(faultpoint.PointEnqueueAfter, func() { enqueueAfter.Add(1) })
	defer unregisterClose()
	defer unregisterRelease()
	defer unregisterReserve()
	defer unregisterEnqueue()

	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(8401, cc, nil)
	setRootClientProtocol(c, "v1", false)
	c.sendOnce.Do(func() {}) // 不启动写协程，消息驻留队列
	testSetSendQueue(c, 4)
	var releases atomic.Int32
	if err := c.SendBytesOwned([]byte("fault-close-owned"), func() { releases.Add(1) }); err != nil {
		t.Fatalf("SendBytesOwned: %v", err)
	}
	if budgetReserve.Load() == 0 || enqueueAfter.Load() == 0 {
		t.Fatalf("enqueue faultpoints reserve=%d after=%d", budgetReserve.Load(), enqueueAfter.Load())
	}
	if releases.Load() != 0 {
		t.Fatalf("onRelease fired before close: %d", releases.Load())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if releases.Load() != 1 {
		t.Fatalf("onRelease calls after Close = %d, want 1", releases.Load())
	}
	if closeHits.Load() == 0 || budgetRelease.Load() == 0 {
		t.Fatalf("close faultpoints close=%d release=%d", closeHits.Load(), budgetRelease.Load())
	}
	if got := c.localBudget.Used(); got != 0 {
		t.Fatalf("local budget after close = %d, want 0", got)
	}
	// 重复 Close 不得重复释放所有权或预算。
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if releases.Load() != 1 {
		t.Fatalf("onRelease calls after duplicate Close = %d, want 1", releases.Load())
	}
}
