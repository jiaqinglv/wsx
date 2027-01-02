package ws

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

func TestServerClientsShardsPilot(t *testing.T) {
	defaultSrv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0"}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := defaultSrv.clients.ShardCount(); got != 16 {
		t.Fatalf("default clients shards = %d, want 16", got)
	}
	shardedSrv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0", ServerClientsShards: 8}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := shardedSrv.clients.ShardCount(); got != 8 {
		t.Fatalf("sharded clients shards = %d, want 8", got)
	}
	singleSrv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0", ServerClientsShards: 1}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := singleSrv.clients.ShardCount(); got != 1 {
		t.Fatalf("single-shard fallback clients shards = %d, want 1", got)
	}
	if _, ok := shardedSrv.clients.Get(1); ok {
		t.Fatal("empty sharded clients should not contain id 1")
	}
}

func TestActiveCallbacksLocklessCount(t *testing.T) {
	var nilSrv *Server
	if nilSrv.ActiveCallbacks() != 0 {
		t.Fatal("nil Server ActiveCallbacks should be 0")
	}
	var nilSet *goroutineSet
	if nilSet.count() != 0 {
		t.Fatal("nil goroutineSet count should be 0")
	}
	var gs goroutineSet
	if gs.count() != 0 {
		t.Fatal("zero goroutineSet count should be 0")
	}
	if id := gs.add(0); id != 0 {
		t.Fatalf("add(0) = %d", id)
	}
	gs.leave(0)
	if gs.count() != 0 {
		t.Fatal("zero-id add/leave must not change count")
	}
	gs.add(42)
	if got := gs.count(); got != 1 {
		t.Fatalf("count after add = %d, want 1", got)
	}
	gs.add(42)
	if got := gs.count(); got != 2 {
		t.Fatalf("nested count after add = %d, want 2", got)
	}
	gs.leave(42)
	if got := gs.count(); got != 1 {
		t.Fatalf("count after first leave = %d, want 1", got)
	}
	gs.leave(42)
	if got := gs.count(); got != 0 {
		t.Fatalf("count after leave = %d, want 0", got)
	}

	srv := covServer()
	if srv.ActiveCallbacks() != 0 {
		t.Fatal("new Server ActiveCallbacks should be 0")
	}
	srv.callbackGoroutines.add(7)
	if got := srv.ActiveCallbacks(); got != 1 {
		t.Fatalf("Server ActiveCallbacks = %d, want 1", got)
	}
	srv.callbackGoroutines.leave(7)
	if got := srv.ActiveCallbacks(); got != 0 {
		t.Fatalf("Server ActiveCallbacks after leave = %d, want 0", got)
	}
}

func TestMembershipShadowPrecheck(t *testing.T) {
	var nilSpace *Space
	if nilSpace.MembershipShadowMismatches() != 0 {
		t.Fatal("nil Space MembershipShadowMismatches should be 0")
	}

	space, err := NewSpace("shadow", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &Client{ID: 88, rwMutex: &sync.RWMutex{}, spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CONNECTED, true, false, "")}
	if err := space.Join(client); err != nil {
		t.Fatal(err)
	}
	member := space.snapshotMembers()[0]
	if member.version == 0 {
		t.Fatal("member snapshot version should be non-zero after join")
	}

	closing, auth, current := space.broadcastMemberState(client, member.token, member.version)
	if closing || !auth || !current {
		t.Fatalf("fresh shadow state closing=%v auth=%v current=%v", closing, auth, current)
	}
	if got := space.MembershipShadowMismatches(); got != 0 {
		t.Fatalf("fresh shadow mismatches = %d, want 0", got)
	}

	// 版本失配只计入 shadow 观测，仍返回当前成员精确复核结果。
	closing, auth, current = space.broadcastMemberState(client, member.token, member.version-1)
	if closing || !auth || !current {
		t.Fatalf("stale shadow state closing=%v auth=%v current=%v", closing, auth, current)
	}
	if got := space.MembershipShadowMismatches(); got != 1 {
		t.Fatalf("stale shadow mismatches = %d, want 1", got)
	}

	// 异步关闭路径提前返回，不读取空间状态。
	client.asyncCloseStarted.Store(true)
	closing, _, current = space.broadcastMemberState(client, member.token, 0)
	client.asyncCloseStarted.Store(false)
	if !closing || current {
		t.Fatalf("async closing state closing=%v current=%v", closing, current)
	}

	// nil RWMutex 视为关闭。
	noLock := &Client{ID: 89}
	closing, _, current = space.broadcastMemberState(noLock, 0, 0)
	if !closing || current {
		t.Fatalf("nil RWMutex state closing=%v current=%v", closing, current)
	}

	// 已关闭状态视为关闭。
	client.rwMutex.Lock()
	testSetClientStatus(client, CLOSED)
	client.rwMutex.Unlock()
	closing, _, current = space.broadcastMemberState(client, member.token, member.version)
	if !closing || current {
		t.Fatalf("closed state closing=%v current=%v", closing, current)
	}
	// 恢复连接状态供清理检查。
	client.rwMutex.Lock()
	testSetClientStatus(client, CONNECTED)
	client.rwMutex.Unlock()
}

func BenchmarkServerClientsMixedReadWrite(b *testing.B) {
	const n = 1024
	for _, shards := range []int{0, 1, 2, 8, 16} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			srv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0", ServerClientsShards: shards}, nil, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			clients := make([]*Client, n)
			for i := 0; i < n; i++ {
				id := int64(i + 1)
				clients[i] = &Client{ID: id}
				srv.clients.Insert(id, clients[i])
			}
			// 近似混合比例：56/64 读、6/64 写、2/64 全量快照（模拟读多写少 + 低频快照）。
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				sum := 0
				for pb.Next() {
					key := int64(i&(n-1) + 1)
					switch i & 63 {
					case 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
						16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
						32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
						48, 49, 50, 51, 52, 53, 54, 55:
						if c, ok := srv.clients.Get(int64((i*31)&(n-1) + 1)); ok && c != nil {
							sum++
						}
					case 56, 57, 58, 59, 60, 61:
						srv.clients.Set(key, clients[(i*7)&(n-1)])
					default:
						seen := 0
						srv.clients.Range(func(int64, *Client) bool {
							seen++
							return true
						})
						sum += seen
					}
					i++
				}
				if sum < 0 {
					b.Errorf("unexpected mixed sum %d", sum)
				}
			})
		})
	}
}

func BenchmarkServerClientsLookup(b *testing.B) {
	for _, shards := range []int{1, 8} {
		b.Run(map[bool]string{true: "sharded8", false: "single"}[shards > 1], func(b *testing.B) {
			srv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0", ServerClientsShards: shards}, nil, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			const n = 1024
			for i := 0; i < n; i++ {
				srv.clients.Insert(int64(i+1), &Client{ID: int64(i + 1)})
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_, _ = srv.clients.Get(int64((i % n) + 1))
					i++
				}
			})
		})
	}
}
