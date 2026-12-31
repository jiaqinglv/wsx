package ws

import (
	"testing"
	"time"
)

// TestCleanupClosedClientsMultiBatch 覆盖超过单批上限的关闭条目清理：
// 所有 CLOSED/nil 条目均被删除，未关闭客户端保持不变。
func TestCleanupClosedClientsMultiBatch(t *testing.T) {
	srv := covManualServer()
	const closedCount = cleanupClosedClientsBatchSize*2 + 3
	for i := 0; i < closedCount; i++ {
		c := covNewClient(int64(1000+i), nil, srv)
		testSetClientStatus(c, CLOSED)
		srv.clients.Insert(c.ID, c)
	}
	// 一个 nil 占位条目也应被清理。
	srv.clients.Insert(int64(900), nil)

	liveA := covNewClient(5001, nil, srv)
	testSetClientStatus(liveA, CONNECTED)
	liveB := covNewClient(5002, nil, srv)
	testSetClientStatus(liveB, CLOSEING)
	srv.clients.Insert(liveA.ID, liveA)
	srv.clients.Insert(liveB.ID, liveB)

	srv.cleanupClosedClients()

	if got := srv.clients.Len(); got != 2 {
		t.Fatalf("clients len = %d, want 2", got)
	}
	for i := 0; i < closedCount; i++ {
		if _, ok := srv.clients.Get(int64(1000 + i)); ok {
			t.Fatalf("closed client %d still registered", 1000+i)
		}
	}
	if _, ok := srv.clients.Get(900); ok {
		t.Fatal("nil placeholder still registered")
	}
	if got, ok := srv.clients.Get(liveA.ID); !ok || got != liveA {
		t.Fatal("connected client removed by cleanup")
	}
	if got, ok := srv.clients.Get(liveB.ID); !ok || got != liveB {
		t.Fatal("closing client removed by cleanup")
	}
}

// TestCleanupClosedClientsScanUsesReadLock 验证扫描阶段持有读锁而非写锁，
// 清理被客户端锁阻塞期间其它读路径仍可获取读锁。
func TestCleanupClosedClientsScanUsesReadLock(t *testing.T) {
	srv := covManualServer()
	closed := covNewClient(7001, nil, srv)
	closed.rwMutex.Lock()
	testSetClientStatus(closed, CLOSED)
	closed.rwMutex.Unlock()
	srv.clients.Insert(closed.ID, closed)

	closed.rwMutex.Lock()
	done := make(chan struct{})
	go func() {
		srv.cleanupClosedClients()
		close(done)
	}()
	waitScanMuHeldLock(t, srv.serverLock())
	if !srv.serverLock().TryRLock() {
		closed.rwMutex.Unlock()
		t.Fatal("cleanupClosedClients scan holds write lock; want read lock so readers can proceed")
	}
	srv.serverLock().RUnlock()
	closed.rwMutex.Unlock()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cleanupClosedClients did not finish")
	}
	if _, ok := srv.clients.Get(closed.ID); ok {
		t.Fatal("closed client still registered after cleanup")
	}
}
