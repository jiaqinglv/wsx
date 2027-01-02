//go:build ws_faultinject

package ws

import (
	"sync/atomic"
	"testing"

	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// TestWriterPoolPF08FaultInjectionSlowQueueFull 验证慢队列满驱逐路径在 faultinject
// 构建下触发 PointQueueFull 观测点，且驱逐收敛计数与终态保持正确。
func TestWriterPoolPF08FaultInjectionSlowQueueFull(t *testing.T) {
	var fired atomic.Int64
	unregister := faultpoint.Register(faultpoint.PointQueueFull, func() {
		fired.Add(1)
	})
	defer unregister()

	sched, _ := wpPF08Scheduler(1, false)
	for i := 0; i < writerPoolSlowQueueCapacity; i++ {
		c := &Client{ID: int64(200 + i)}
		c.writerDone = make(chan struct{})
		c.writerPoolState.Store(int32(writerPoolScheduled))
		wpPF08MarkSlow(sched, c)
		if !sched.submit(writerPoolToken{client: c, epoch: 1}) {
			t.Fatalf("submit slow %d rejected", i)
		}
	}
	overflow := &Client{ID: 9999}
	overflow.writerDone = make(chan struct{})
	overflow.writerPoolState.Store(int32(writerPoolScheduled))
	wpPF08MarkSlow(sched, overflow)
	if !sched.submit(writerPoolToken{client: overflow, epoch: 1}) {
		t.Fatal("slow queue-full submit rejected")
	}
	if fired.Load() == 0 {
		t.Fatal("PointQueueFull hook was not fired on slow queue full")
	}
	if writerPoolState(overflow.writerPoolState.Load()) != writerPoolTerminal {
		t.Fatal("overflow client not terminal")
	}
}
