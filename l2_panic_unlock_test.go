package ws

import (
	"strings"
	"sync"
	"testing"
	"time"
)

// TestL2FinishCloseAfterPanicLockedUnlocksOnLockedSectionPanic 验证
// finishCloseAfterPanicLocked 持锁临界区内部发生 panic 时，defer 能释放
// Client.rwMutex；恢复后再次调用可完成关闭并正常释放第二临界区锁。
//
// panic 注入方式：writerPoolMode + writerStarted 使 ensurePoolDrainScheduled
// 在第一临界区调用 schedulePoolWrite，零值 writerPoolScheduler 的分片切片为空，
// submit 访问 shards[0] 触发 index out of range panic（无需修改生产代码）。
// 第二临界区仅调用 nil-safe 的 ConnState.MarkClosed，无测试可注入 panic 的 hook
// 或可构造的 panic 状态；它与第一临界区共用同一 locked+defer 保护，故此处覆盖
// 该共享解锁路径，并在恢复后验证第二临界区可正常完成与再次获取锁。
func TestL2FinishCloseAfterPanicLockedUnlocksOnLockedSectionPanic(t *testing.T) {
	c := &Client{
		ID:             12001,
		rwMutex:        new(sync.RWMutex),
		closedCh:       make(chan struct{}),
		connState:      testClientConnState(CONNECTED, false, true, ""),
		writerPoolMode: true,
	}
	c.writerStarted.Store(true)
	c.writerPoolSched.Store(new(writerPoolScheduler))

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_, _, _, _ = c.finishCloseAfterPanicLocked(c.rwMutex)
	}()
	if recovered == nil {
		t.Fatal("expected panic from malformed writer pool scheduler inside locked section")
	}
	if err, ok := recovered.(error); !ok || !strings.Contains(err.Error(), "index out of range") {
		t.Fatalf("recovered panic = %#v, want index out of range", recovered)
	}

	// panic 已发生在临界区内（关闭信号与 drainDeadline 已写入）。
	select {
	case <-c.closedCh:
	default:
		t.Fatal("closedCh not signaled before panic")
	}
	if c.drainDeadline.Load() == 0 {
		t.Fatal("drainDeadline not set before panic")
	}

	// defer 必须释放 rwMutex，其他 goroutine 可在有限时间内重新获取该锁。
	acquired := make(chan struct{})
	go func() {
		c.rwMutex.Lock()
		c.rwMutex.Unlock()
		close(acquired)
	}()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("rwMutex remained locked after panic in locked critical section")
	}

	// 恢复后再次调用不再触发 panic，第二临界区正常完成并释放锁且返回一致。
	conn, id, server, exited := c.finishCloseAfterPanicLocked(c.rwMutex)
	if conn != nil || id != c.ID || server != nil || len(exited) != 0 {
		t.Fatalf("recovered close = conn=%v id=%d server=%v exited=%d", conn, id, server, len(exited))
	}
	reacquired := make(chan struct{})
	go func() {
		c.rwMutex.Lock()
		c.rwMutex.Unlock()
		close(reacquired)
	}()
	select {
	case <-reacquired:
	case <-time.After(time.Second):
		t.Fatal("rwMutex remained locked after recovered close")
	}
}
