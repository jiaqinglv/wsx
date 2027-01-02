package connect

import (
	"context"
	"sync"
	"testing"
)

// TestClientsShardingLockedGuardBranches 覆盖分片索引/清理入口对 nil 客户端与 gid==0 的保护分支，
// 并确保无效调用不会污染既有分片索引。
func TestClientsShardingLockedGuardBranches(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c := connectCovManualClient()
	c.ownerServer.Store(s)
	const gid = uint64(123)
	c.storeClosingGID(gid)

	shard := s.closingGIDShardForClient(c)
	shard.mu.Lock()
	s.indexClosingGIDShardLocked(shard, nil, gid)
	s.indexClosingGIDShardLocked(shard, c, 0)
	shard.mu.Unlock()
	if _, ok := shardingTestByClientGID(s, c); !ok {
		t.Fatal("guard calls should not remove or alter existing client index")
	}
	if n := shardingTestIndexCount(s, gid); n != 1 {
		t.Fatalf("gid %d indexed clients = %d, want 1", gid, n)
	}

	s.closingGIDMu.Lock()
	s.removeClosingGIDIndexLocked(nil)
	s.closingGIDMu.Unlock()
	if n := shardingTestIndexCount(s, gid); n != 1 {
		t.Fatalf("remove(nil) altered index: got %d, want 1", n)
	}
}

// TestClientsShardingGIDReuseAndOwnerSemantics 覆盖 GID 复用、陈旧候选清理与外部直接修改 Clients
// 后的 owner 归属/校正语义，确认分片索引持续以当前 Clients 与 closingGID 为准。
func TestClientsShardingGIDReuseAndOwnerSemantics(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	oldClient := connectCovManualClient()
	newClient := connectCovManualClient()
	const gid = uint64(555)

	oldClient.storeClosingGID(gid)
	newClient.storeClosingGID(gid)
	s.mu.Lock()
	s.Clients = []*ClientConnect{oldClient, newClient}
	s.mu.Unlock()
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("shared gid should match indexed clients")
	}
	if oldClient.ownerServer.Load() != s || newClient.ownerServer.Load() != s {
		t.Fatal("valid candidates should claim owner on query")
	}

	// oldClient 退出后 GID 复用给 newClient：旧候选被清理，新候选仍命中。
	oldClient.clearClosingGID(gid)
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{newClient}
	s.RWMutex.Unlock()
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("reused gid should still match new client")
	}
	if n := shardingTestIndexCount(s, gid); n != 1 {
		t.Fatalf("reused gid indexed clients = %d, want 1", n)
	}

	// 外部修改 Clients 移除 newClient 后，查询应清理陈旧候选并回收 owner，不再假阳性。
	s.RWMutex.Lock()
	s.Clients = nil
	s.RWMutex.Unlock()
	if pf11BehaviorQuery(s, gid) {
		t.Fatal("stale candidate should not match after external Clients removal")
	}
	if n := shardingTestIndexCount(s, gid); n != 0 {
		t.Fatalf("stale candidate count = %d, want 0", n)
	}

	// 外部重新加入：重建后恢复索引并命中。
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{newClient}
	s.RWMutex.Unlock()
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("external Clients re-add should rebuild and match gid")
	}

	// owner 缺失的客户端（外部手工构造）在查询时校正归属并命中。
	ownerless := connectCovManualClient()
	ownerless.closingGID.Store(gid)
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{ownerless}
	s.RWMutex.Unlock()
	if !pf11BehaviorQuery(s, gid) {
		t.Fatal("ownerless client gid should match")
	}
	if ownerless.ownerServer.Load() != s {
		t.Fatal("query should claim missing owner")
	}
}

// TestClientsShardingSameClientMultipleServers 覆盖同一客户端被手工加入多个 Server 时
// 保留既有 owner、不抢占索引，以及从次要 Server 外部移除不影响原 Server 的索引。
func TestClientsShardingSameClientMultipleServers(t *testing.T) {
	primary := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	secondary := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c := connectCovManualClient()
	const gid = uint64(909)
	primary.Clients = []*ClientConnect{c}
	if !primary.claimClientOwner(c) {
		t.Fatal("primary should claim empty owner")
	}
	c.storeClosingGID(gid)
	if c.ownerServer.Load() != primary {
		t.Fatal("store should bind empty owner to primary")
	}

	secondary.Clients = []*ClientConnect{c}
	secondary.mu.Lock()
	if !secondary.hasClientClosingByGIDLocked(gid) {
		secondary.mu.Unlock()
		t.Fatal("secondary should observe client closing gid")
	}
	secondary.mu.Unlock()
	if c.ownerServer.Load() != primary {
		t.Fatal("secondary must not steal existing owner")
	}

	// 从次要 Server 外部移除：只清理次要 Server 的陈旧候选，不回收 primary 的 owner。
	secondary.RWMutex.Lock()
	secondary.Clients = nil
	secondary.RWMutex.Unlock()
	if pf11BehaviorQuery(secondary, gid) {
		t.Fatal("secondary stale candidate should not match")
	}
	if c.ownerServer.Load() != primary {
		t.Fatal("secondary cleanup must preserve primary owner")
	}
	if !pf11BehaviorQuery(primary, gid) {
		t.Fatal("primary index should remain valid")
	}

	// 增量更新仍只同步到 owner（primary），不影响次要 Server。
	c.clearClosingGID(gid)
	if pf11BehaviorQuery(primary, gid) {
		t.Fatal("primary should clear gid after owner update")
	}
}

// TestWatchContextClosedChannelBranch 覆盖 watchContext 在连接关闭通道已关闭时直接返回的分支。
func TestWatchContextClosedChannelBranch(t *testing.T) {
	c := connectCovManualClient()
	close(c.closed)
	c.watchContext(context.Background())
}
