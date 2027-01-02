package connect

import (
	"sync"
	"testing"
)

// shardingTestIndexCount 返回全部分片上指定 gid 的索引客户端总数。
func shardingTestIndexCount(s *WebSocketClientServer, gid uint64) int {
	s.closingGIDMu.RLock()
	defer s.closingGIDMu.RUnlock()
	n := 0
	for i := range s.closingGIDShards {
		shard := &s.closingGIDShards[i]
		shard.mu.Lock()
		n += len(shard.byGID[gid])
		shard.mu.Unlock()
	}
	return n
}

// shardingTestByClientGID 返回指定客户端在分片索引中的 gid 映射。
func shardingTestByClientGID(s *WebSocketClientServer, client *ClientConnect) (uint64, bool) {
	s.closingGIDMu.RLock()
	defer s.closingGIDMu.RUnlock()
	shard := s.closingGIDShardForClient(client)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	gid, ok := shard.byClient[client]
	return gid, ok
}

// TestClientsShardingGIDIndexAcrossShards 覆盖 GID 索引按客户端分片后的跨分片索引、
// GID 复用迁移、owner 过滤与清理语义。
func TestClientsShardingGIDIndexAcrossShards(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	clients := make([]*ClientConnect, 32)
	for i := range clients {
		clients[i] = connectCovManualClient()
		clients[i].ownerServer.Store(s)
	}
	firstShard := closingGIDShardFor(clients[0])
	hasOtherShard := false
	for _, c := range clients[1:] {
		if closingGIDShardFor(c) != firstShard {
			hasOtherShard = true
			break
		}
	}
	if !hasOtherShard {
		t.Fatal("expected clients across multiple shards")
	}
	s.Clients = append([]*ClientConnect(nil), clients...)
	s.mu.Lock()
	s.hasClientClosingByGIDLocked(1)
	s.mu.Unlock()

	const sharedGID = uint64(777)
	for _, c := range clients {
		c.storeClosingGID(sharedGID)
	}
	if n := shardingTestIndexCount(s, sharedGID); n != len(clients) {
		t.Fatalf("shared gid indexed = %d, want %d", n, len(clients))
	}
	if !pf11BehaviorQuery(s, sharedGID) {
		t.Fatal("shared gid should match across shards")
	}
	// 迁移到新 GID：旧 GID 集合移除，新 GID 生效。
	clients[0].storeClosingGID(888)
	if shardingTestIndexCount(s, sharedGID) != len(clients)-1 {
		t.Fatal("migrated client still indexed under old gid")
	}
	if gid, ok := shardingTestByClientGID(s, clients[0]); !ok || gid != 888 {
		t.Fatalf("migrated client index = %d,%v want 888,true", gid, ok)
	}
	if pf11BehaviorQuery(s, sharedGID) == false || pf11BehaviorQuery(s, 888) == false {
		t.Fatal("old/new gid should still match valid clients")
	}
	for _, c := range clients {
		gid := c.closingGID.Load()
		c.clearClosingGID(gid)
	}
	if shardingTestIndexCount(s, sharedGID) != 0 || shardingTestIndexCount(s, 888) != 0 {
		t.Fatal("cleared gids should leave empty shard indexes")
	}
	// owner 不匹配时同步只清理索引不回加。
	orphan := connectCovManualClient()
	orphan.closingGID.Store(999)
	s.syncClientClosingGID(orphan)
	if shardingTestIndexCount(s, 999) != 0 {
		t.Fatal("non-owner client should not be indexed")
	}
	s.removeClientClosingGIDIndex(nil)
}

// TestClientsShardingConcurrentUpdatesQueriesAndRebuild 覆盖并发分片更新、查询与重建，
// 结束后索引精确无陈旧条目。
func TestClientsShardingConcurrentUpdatesQueriesAndRebuild(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	const clientCount = 32
	clients := make([]*ClientConnect, clientCount)
	for i := range clients {
		clients[i] = connectCovManualClient()
		clients[i].ownerServer.Store(s)
	}
	s.Clients = append([]*ClientConnect(nil), clients...)
	s.mu.Lock()
	s.hasClientClosingByGIDLocked(1)
	s.mu.Unlock()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				c := clients[(w+i)%len(clients)]
				gid := uint64(1 + (w+i)%4)
				c.storeClosingGID(gid)
				_ = pf11BehaviorQuery(s, gid)
				c.clearClosingGID(gid)
				_ = pf11BehaviorQuery(s, gid)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			s.rebuildClosingGIDIndexLockedForTest()
		}
	}()
	wg.Wait()

	// 清空并验证旧 GID 无残留。
	for _, c := range clients {
		if gid := c.closingGID.Load(); gid != 0 {
			c.clearClosingGID(gid)
		}
	}
	for gid := uint64(1); gid <= 4; gid++ {
		if pf11BehaviorQuery(s, gid) {
			t.Fatalf("stale gid %d matched after concurrent cleanup", gid)
		}
	}
	// 唯一 GID 精确命中并归属本 Server。
	for i, c := range clients {
		gid := uint64(1000 + i)
		c.storeClosingGID(gid)
		if !pf11BehaviorQuery(s, gid) {
			t.Fatalf("client %d gid %d not matched", i, gid)
		}
		if c.ownerServer.Load() != s {
			t.Fatalf("client %d owner not bound", i)
		}
	}
	for i, c := range clients {
		c.clearClosingGID(uint64(1000 + i))
	}
}

// TestClientsShardingStaleNilCandidateCleanup 覆盖分片索引中 nil/失效候选的清理分支。
func TestClientsShardingStaleNilCandidateCleanup(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c := connectCovManualClient()
	s.Clients = []*ClientConnect{c}
	s.mu.Lock()
	s.hasClientClosingByGIDLocked(1)
	s.mu.Unlock()

	const gid = uint64(42)
	shard := s.closingGIDShardForClient(c)
	shard.mu.Lock()
	shard.byGID = map[uint64]map[*ClientConnect]struct{}{gid: {nil: {}}}
	shard.mu.Unlock()
	if pf11BehaviorQuery(s, gid) {
		t.Fatal("nil candidate should not match")
	}
	// 外部移除客户端后陈旧候选不造成假阳性并清理 owner。
	c.closingGID.Store(gid)
	c.ownerServer.Store(s)
	s.RWMutex.Lock()
	s.Clients = nil
	s.RWMutex.Unlock()
	if pf11BehaviorQuery(s, gid) {
		t.Fatal("removed client candidate should not match")
	}
	// 签名刷新后再注入外部残留候选，触发清理与 owner 校正分支。
	shard.mu.Lock()
	if shard.byGID == nil {
		shard.byGID = make(map[uint64]map[*ClientConnect]struct{})
	}
	shard.byGID[gid] = map[*ClientConnect]struct{}{c: {}}
	shard.mu.Unlock()
	if pf11BehaviorQuery(s, gid) {
		t.Fatal("removed stale candidate should not match")
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("removed candidate owner should be cleared")
	}
}
