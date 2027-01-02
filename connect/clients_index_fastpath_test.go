package connect

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestClientInRegistryIndexFastPathAndFallback 覆盖内部 clientIdx 快速命中与
// 外部原地替换/重排、索引缺失或越界时的线性回退语义。
func TestClientInRegistryIndexFastPathAndFallback(t *testing.T) {
	a := connectCovManualClient()
	b := connectCovManualClient()
	c := connectCovManualClient()
	s := &WebSocketClientServer{
		RWMutex: new(sync.RWMutex),
		Clients: []*ClientConnect{a, b, c},
	}
	// 索引缺失时走回退扫描。
	if !s.clientInRegistryLocked(c) {
		t.Fatal("missing index should fall back to scan and find client")
	}
	if s.clientInRegistryLocked(nil) {
		t.Fatal("nil client must not be in registry")
	}
	s.rebuildClientIndexLocked()
	// 索引命中快速路径。
	if !s.clientInRegistryLocked(a) {
		t.Fatal("indexed client should hit fast path")
	}
	// 仅交换中间元素（签名不变）：索引失配时回退扫描仍能命中。
	s.Clients[1], s.Clients[2] = s.Clients[2], s.Clients[1]
	if !s.clientInRegistryLocked(c) {
		t.Fatal("stale index must fall back to scan and find moved client")
	}
	// 索引越界/失配且目标已不在列表时回退扫描返回 false。
	s.Clients = s.Clients[:1]
	if s.clientInRegistryLocked(c) {
		t.Fatal("removed client must not be reported in registry")
	}
}

// TestClosingGIDLookupIndexFastPathAndMiddleReorderFallback 通过关闭 GID 查询行为
// 覆盖索引快速路径与公开 Clients 中间重排后的回退扫描语义，保持 owner/GID 清理兼容。
func TestClosingGIDLookupIndexFastPathAndMiddleReorderFallback(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	a := connectCovManualClient()
	b := connectCovManualClient()
	c := connectCovManualClient()
	d := connectCovManualClient()
	replacement := connectCovManualClient()
	s.Clients = []*ClientConnect{a, b, c, d}
	// 预热 registry 签名与 clientIdx。
	if pf11BehaviorQuery(s, 1) {
		t.Fatal("no closing client should match before gid set")
	}
	if !s.claimClientOwner(c) {
		t.Fatal("empty owner should be claimed")
	}
	const gid = uint64(4242)
	c.closingGID.Store(gid)
	s.syncClientClosingGID(c)
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("indexed closing client should match via fast path")
	}
	// 仅重排中间元素（len/cap/first/last 签名不变）：索引指向失配位置，
	// 回退扫描仍应命中真实成员 c 且不破坏 owner。
	s.RWMutex.Lock()
	s.Clients[1], s.Clients[2] = s.Clients[2], s.Clients[1]
	s.RWMutex.Unlock()
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("reordered middle client should still match via fallback scan")
	}
	if c.ownerServer.Load() != s {
		t.Fatal("owner should remain bound after reorder lookup")
	}
	// 中间元素被替换为不含关闭 GID 的新客户端：旧候选不得假阳性并清理 owner。
	s.RWMutex.Lock()
	s.Clients[1] = replacement
	s.RWMutex.Unlock()
	if pf11BehaviorQuery(s, gid) {
		t.Fatal("removed closing client candidate must not match")
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("stale owner should be cleared after filtering non-member client")
	}
}

// oneShotDoneContext 仅在首次 Done() 调用返回已关闭通道，其余返回 nil，
// 用于确定性触发 closeClientBatch feeder 的 ctxDone 分支（避免与 workersDone 就绪竞态）。
type oneShotDoneContext struct {
	closed atomic.Bool
	done   chan struct{}
}

func newOneShotDoneContext() *oneShotDoneContext {
	return &oneShotDoneContext{done: make(chan struct{})}
}

func (c *oneShotDoneContext) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *oneShotDoneContext) Done() <-chan struct{} {
	if c.closed.CompareAndSwap(false, true) {
		close(c.done)
		return c.done
	}
	return nil
}

func (c *oneShotDoneContext) Err() error    { return nil }
func (c *oneShotDoneContext) Value(any) any { return nil }

// TestCloseClientBatchFeederCtxDoneBranch 确定性覆盖 feeder 在 ctx Done 关闭时退出分支。
func TestCloseClientBatchFeederCtxDoneBranch(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseConcurrency: 1, CloseTimeout: time.Second}
	clients := []*ClientConnect{connectCovManualClient(), connectCovManualClient()}
	errs, waitErr := s.closeClientBatch(newOneShotDoneContext(), clients)
	if waitErr != nil || len(errs) != 0 {
		t.Fatalf("ctx done batch = %v, %v", waitErr, errs)
	}
}
