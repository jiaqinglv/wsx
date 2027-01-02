package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestHeartbeatLegacyCleanupBatches(t *testing.T) {
	srv := &Server{clients: NewMap[int64, *Client]()}
	total := legacyCleanupBatchSize*2 + 3
	targets := make([]heartbeatTarget, 0, total)
	for i := 0; i < total; i++ {
		id := int64(i + 1)
		c := &Client{ID: id}
		srv.clients.Insert(id, c)
		targets = append(targets, heartbeatTarget{id: id, client: c})
	}
	srv.applyLegacyCleanupTargets(targets)
	if srv.clients.Len() != 0 {
		t.Fatalf("cleanup left %d clients", srv.clients.Len())
	}
	// Empty target list is a no-op.
	srv.applyLegacyCleanupTargets(nil)
}

func TestHeartbeatHealthCheckHealthyCompatSnapshot(t *testing.T) {
	fake := clock.NewFake(time.Unix(21000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	compatClient := &Client{
		ID:        77,
		rwMutex:   new(sync.RWMutex),
		connState: testClientConnState(CONNECTED, false, false, ""),
	}
	srv.clients.Insert(compatClient.ID, compatClient)
	setHeartbeatPublishedForTest(srv, srv.heartbeatIdx, map[int64]heartbeatCompatEntry{
		compatClient.ID: {client: compatClient, token: 0},
	})
	if !srv.heartbeatHealthCheck() {
		t.Fatal("healthy compat snapshot failed health check")
	}
}

// TestHeartbeatLegacyCleanupCrossBatchReplacementProtected 验证 legacy 分批清理跨批释放
// ServerMutex 后，同一 ID 的新客户端（含 registry owner 更换）不会被旧目标误删，
// 且旧目标本身（无替换时）仍会被完整删除，registry/心跳索引保持健康一致。
func TestHeartbeatLegacyCleanupCrossBatchReplacementProtected(t *testing.T) {
	type cleanupFixture struct {
		srv     *Server
		olds    []*Client
		old65   *Client
		old66   *Client
		new65   *Client
		new66   *Client
		targets []heartbeatTarget
	}
	build := func(t *testing.T) cleanupFixture {
		t.Helper()
		fake := clock.NewFake(time.Unix(22000, 0))
		srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
		forceHBIndexQualified(srv)
		f := cleanupFixture{srv: srv}
		f.olds = make([]*Client, 0, legacyCleanupBatchSize)
		for i := 1; i <= legacyCleanupBatchSize; i++ {
			c := registerHBClient(t, srv, int64(i), true)
			f.olds = append(f.olds, c)
			f.targets = append(f.targets, heartbeatTarget{id: c.ID, client: c})
		}
		f.old65 = registerHBClient(t, srv, int64(legacyCleanupBatchSize+1), true)
		f.old66 = registerHBClient(t, srv, int64(legacyCleanupBatchSize+2), true)
		return f
	}
	replace := func(t *testing.T, srv *Server, old *Client) *Client {
		t.Helper()
		if !srv.deleteClientOwner(old.ID, old) {
			t.Fatalf("remove old client %d failed", old.ID)
		}
		return registerHBClient(t, srv, old.ID, true)
	}
	verify := func(t *testing.T, f cleanupFixture, newIDs ...int64) {
		t.Helper()
		for _, old := range f.olds {
			if _, ok := f.srv.clients.Get(old.ID); ok {
				t.Fatalf("old client %d not cleaned", old.ID)
			}
			if _, ok := f.srv.registry.Lookup(old.ID); ok {
				t.Fatalf("old client %d left registry entry", old.ID)
			}
		}
		for _, id := range newIDs {
			var want *Client
			switch id {
			case f.old65.ID:
				want = f.new65
			case f.old66.ID:
				want = f.new66
			}
			if want == nil {
				t.Fatalf("unknown replacement id %d", id)
			}
			got, ok := f.srv.clients.Get(id)
			if !ok || got != want {
				t.Fatalf("replacement client %d was deleted or replaced: ok=%v got=%p want=%p", id, ok, got, want)
			}
			entry, ok := f.srv.registry.Lookup(id)
			if !ok {
				t.Fatalf("replacement client %d missing registry entry", id)
			}
			if entry.Owner != clientOwnerTag(want) || entry.Token != want.connState.RegistrationToken() {
				t.Fatalf("replacement client %d registry owner/token mismatch: entry=%+v", id, entry)
			}
		}
		if !f.srv.heartbeatHealthCheck() {
			t.Fatal("heartbeat health check failed after cleanup/replacement")
		}
		st := f.srv.Stats()
		if int64(st.HeartbeatIndexTracked) != int64(len(newIDs)) || st.HeartbeatIndexCompat != 0 {
			t.Fatalf("index gauges after cleanup = %+v", st)
		}
		for _, id := range newIDs {
			cur, _ := f.srv.clients.Get(id)
			strip := f.srv.heartbeatIdx.shardFor(id)
			strip.mu.Lock()
			e, ok := strip.entries[id]
			strip.mu.Unlock()
			if !ok || e.token != cur.connState.RegistrationToken() {
				t.Fatalf("replacement client %d index token mismatch: entry=%+v", id, e)
			}
		}
	}

	t.Run("internal_second_batch_replacement", func(t *testing.T) {
		f := build(t)
		// 第二批目标在 apply 内部循环开始前已被新客户端替换：旧目标仍指向旧指针。
		f.new65 = replace(t, f.srv, f.old65)
		f.new66 = replace(t, f.srv, f.old66)
		f.targets = append(f.targets,
			heartbeatTarget{id: f.old65.ID, client: f.old65},
			heartbeatTarget{id: f.old66.ID, client: nil},
		)
		if !f.srv.heartbeatHealthCheck() {
			t.Fatal("pre-cleanup health check failed")
		}
		f.srv.applyLegacyCleanupTargets(f.targets)
		verify(t, f, f.new65.ID, f.new66.ID)
	})

	t.Run("between_batches_replacement", func(t *testing.T) {
		f := build(t)
		f.srv.applyLegacyCleanupTargets(f.targets)
		// 跨批间隙：旧客户端已移除，同 ID 新客户端完成注册（新 owner/token）。
		f.new65 = replace(t, f.srv, f.old65)
		f.new66 = replace(t, f.srv, f.old66)
		f.srv.applyLegacyCleanupTargets([]heartbeatTarget{
			{id: f.old65.ID, client: f.old65},
			{id: f.old66.ID, client: nil},
		})
		verify(t, f, f.new65.ID, f.new66.ID)
	})
}

// TestHeartbeatHealthCheckMismatchBranches 对可预期的索引/兼容集合损坏逐项验证
// heartbeatHealthCheck 能检出（并在可恢复项还原后恢复健康），覆盖坏样本 token 与计数失配。
func TestHeartbeatHealthCheckMismatchBranches(t *testing.T) {
	type mutation struct {
		name   string
		apply  func(t *testing.T, srv *Server, c *Client)
		repair func(t *testing.T, srv *Server, c *Client)
	}
	cases := []mutation{
		{
			name: "nil_index_client_count_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				setHeartbeatPublishedForTest(srv, nil, nil)
				srv.clients.Insert(999, &Client{ID: 999})
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Del(999)
				cfg := deriveHeartbeatConfig(srv.configSnapshot())
				if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
					t.Fatalf("rebuild failed: %v", err)
				}
			},
		},
		{
			name: "entries_tracked_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.tracked++
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.tracked--
				sh.mu.Unlock()
			},
		},
		{
			name: "bucket_map_missing_entry",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				for key := range sh.buckets {
					delete(sh.buckets, key)
					break
				}
				sh.mu.Unlock()
			},
			// 删除后无法原地恢复 map 指针；重建索引验证恢复健康。
			repair: func(t *testing.T, srv *Server, c *Client) {
				cfg := deriveHeartbeatConfig(srv.configSnapshot())
				if err := srv.rebuildHeartbeatIndex(cfg, srv.heartbeatNow(), false); err != nil {
					t.Fatalf("rebuild failed: %v", err)
				}
			},
		},
		{
			name: "bucket_heap_extra_entry",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.heap = append(sh.heap, &heartbeatBucket{key: 1 << 60, heapIndex: len(sh.heap)})
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.heap = sh.heap[:len(sh.heap)-1]
				sh.mu.Unlock()
			},
		},
		{
			name: "bucket_count_exceeds_tracked",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.bucketsN = sh.tracked + 1
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.bucketsN = sh.tracked
				sh.mu.Unlock()
			},
		},
		{
			name: "negative_bucket_count",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.bucketsN = -1
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.bucketsN = int64(len(sh.buckets))
				sh.mu.Unlock()
			},
		},
		{
			name: "idx_tracked_atomic_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				srv.heartbeatIdx.tracked.Add(1)
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.heartbeatIdx.tracked.Add(-1)
			},
		},
		{
			name: "idx_buckets_atomic_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				srv.heartbeatIdx.buckets.Add(1)
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.heartbeatIdx.buckets.Add(-1)
			},
		},
		{
			name: "client_count_vs_tracked_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Insert(998, &Client{ID: 998})
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Del(998)
			},
		},
		{
			name: "sample_client_missing",
			apply: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Del(c.ID)
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Set(c.ID, c)
			},
		},
		{
			name: "sample_client_nil",
			apply: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Set(c.ID, nil)
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				srv.clients.Set(c.ID, c)
			},
		},
		{
			name: "sample_entry_zero_token",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.entries[c.ID].token = 0
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.entries[c.ID].token = c.connState.RegistrationToken()
				sh.mu.Unlock()
			},
		},
		{
			name: "sample_entry_token_mismatch",
			apply: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.entries[c.ID].token = c.connState.RegistrationToken() + 1
				sh.mu.Unlock()
			},
			repair: func(t *testing.T, srv *Server, c *Client) {
				sh := srv.heartbeatIdx.shardFor(c.ID)
				sh.mu.Lock()
				sh.entries[c.ID].token = c.connState.RegistrationToken()
				sh.mu.Unlock()
			},
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := clock.NewFake(time.Unix(int64(23000+i), 0))
			srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
			forceHBIndexQualified(srv)
			c := registerHBClient(t, srv, int64(800+i), true)
			if !srv.heartbeatHealthCheck() {
				t.Fatal("baseline health check failed")
			}
			tc.apply(t, srv, c)
			if srv.heartbeatHealthCheck() {
				t.Fatalf("%s corruption not detected", tc.name)
			}
			if tc.repair != nil {
				tc.repair(t, srv, c)
				if !srv.heartbeatHealthCheck() {
					t.Fatalf("%s repair did not restore healthy state", tc.name)
				}
			}
		})
	}

	t.Run("compat_pointer_mismatch", func(t *testing.T) {
		direct := &Server{
			clients:     NewMap[int64, *Client](),
			serverMutex: new(sync.RWMutex),
		}
		directIdx := newHeartbeatIndex(
			deriveHeartbeatConfig(newHBTestConfig("index", 4, 1000, 5, 5)), 1)
		setHeartbeatPublishedForTest(direct, directIdx, nil)
		cur := &Client{ID: 950}
		direct.clients.Insert(cur.ID, cur)
		setHeartbeatPublishedForTest(direct, directIdx, map[int64]heartbeatCompatEntry{
			cur.ID: {client: &Client{ID: cur.ID}, token: 0},
		})
		if direct.heartbeatHealthCheck() {
			t.Fatal("compat pointer mismatch not detected")
		}
		setHeartbeatPublishedForTest(direct, directIdx, map[int64]heartbeatCompatEntry{
			cur.ID: {client: cur, token: 0},
		})
		if !direct.heartbeatHealthCheck() {
			t.Fatal("healthy compat snapshot rejected")
		}
	})

	t.Run("compat_client_missing", func(t *testing.T) {
		direct := &Server{
			clients:     NewMap[int64, *Client](),
			serverMutex: new(sync.RWMutex),
		}
		setHeartbeatPublishedForTest(direct, nil, map[int64]heartbeatCompatEntry{951: {client: &Client{ID: 951}, token: 0}})
		if direct.heartbeatHealthCheck() {
			t.Fatal("missing compat client not detected")
		}
	})
}
