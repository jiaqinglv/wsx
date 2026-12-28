package ws

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newShadowObsClient 构造不带连接的最小测试客户端（CONNECTED + 已认证），
// 用于驱动 Space 成员版本 shadow 观测路径；不启动写协程/网络。
func newShadowObsClient(id int64) *Client {
	c := NewWebSocketClient(id, fmt.Sprintf("shadow-obs-%d", id), "/", PC_WEB, nil, nil)
	testSetClientAuth(c, true)
	return c
}

// TestShadowObservationSteadyConcurrentBroadcast 在成员集合稳定、RecheckAuthOnSend 开启的
// 条件下并发执行广播，验证 memberVersion shadow 零失配，并记录 checks/mismatches/耗时。
func TestShadowObservationSteadyConcurrentBroadcast(t *testing.T) {
	const (
		members    = 16
		goroutines = 8
		iterations = 100
	)
	sp, err := NewSpace("shadow-obs-steady", nil)
	if err != nil {
		t.Fatal(err)
	}
	sp.SetRecheckAuthOnSend(true)
	var authCalls atomic.Uint64
	sp.SetSpaceAuth(func(c *Client) bool {
		authCalls.Add(1)
		return true
	})
	for i := 0; i < members; i++ {
		c := newShadowObsClient(int64(i + 1))
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}
	// Join 阶段也会触发一次 SpaceAuth 校验；这里只统计广播 shadow 路径的回调次数。
	authCalls.Store(0)

	payload := []byte("shadow-steady")
	start := make(chan struct{})
	var wg sync.WaitGroup
	var broadcastErrCount atomic.Uint64
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				// 无连接成员会走发送拒绝错误路径，但 shadow 预检已在发送前执行。
				if errs := sp.SendAllBytes(0, &payload); len(errs) > 0 {
					broadcastErrCount.Add(uint64(len(errs)))
				}
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)

	checks := uint64(members * goroutines * iterations)
	mismatches := sp.MembershipShadowMismatches()
	if mismatches != 0 {
		t.Fatalf("steady concurrent broadcast shadow mismatches = %d, want 0", mismatches)
	}
	if got := authCalls.Load(); got != checks {
		t.Fatalf("auth checks = %d, want %d", got, checks)
	}
	t.Logf("shadow steady: checks=%d mismatches=%d auth_calls=%d broadcast_errors=%d elapsed=%s",
		checks, mismatches, authCalls.Load(), broadcastErrCount.Load(), elapsed)
}

// TestShadowObservationConcurrentChurnAndBroadcast 并发混合 Join/Exit/DeleteClient/
// Rename/重连（新 *Client 同 ID）/广播，验证无数据竞争且成员双表最终一致，并记录
// 观测到的 checks/mismatches/耗时（并发成员变更期间版本推进本身会触发失配计数）。
func TestShadowObservationConcurrentChurnAndBroadcast(t *testing.T) {
	const (
		stableMembers = 8
		broadcasters  = 4
		broadcastIter = 80
		churnWorkers  = 4
		churnIDs      = 4
		churnIter     = 120
	)
	sp, err := NewSpace("shadow-obs-churn", nil)
	if err != nil {
		t.Fatal(err)
	}
	sp.SetRecheckAuthOnSend(true)
	var authCalls atomic.Uint64
	sp.SetSpaceAuth(func(c *Client) bool {
		authCalls.Add(1)
		return true
	})
	for i := 0; i < stableMembers; i++ {
		c := newShadowObsClient(int64(100 + i))
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}

	// 独立空空间用于真实 Rename 成功路径（目标空间有成员时 Rename 合法地拒绝）。
	renSpace, err := NewSpace("shadow-obs-rename", nil)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup

	var broadcastOK atomic.Uint64
	for g := 0; g < broadcasters; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			payload := []byte("shadow-churn-broadcast")
			for i := 0; i < broadcastIter; i++ {
				_ = sp.SendAllBytes(0, &payload)
				broadcastOK.Add(1)
			}
		}()
	}

	for w := 0; w < churnWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			baseID := int64(1000 + worker*churnIDs)
			for i := 0; i < churnIter; i++ {
				id := baseID + int64(i%churnIDs)
				// 重连模型：新连接（新 *Client 指针）复用同一客户端 ID。
				c := newShadowObsClient(id)
				if err := sp.Join(c); err == nil {
					// 交替执行 ExitSpace / DeleteClient / 直接重连 Join。
					switch i % 3 {
					case 0:
						_ = c.ExitSpace(sp.GetName())
					case 1:
						_ = sp.DeleteClient(id)
					default:
						_ = c.ExitSpace(sp.GetName())
						if nc := newShadowObsClient(id); nc != nil {
							_ = sp.Join(nc)
						}
					}
				}
				// 目标空间已有成员时 Rename 应拒绝；空空间 Rename 成功，均不改成员版本语义。
				if err := sp.Rename("shadow-obs-churn"); err != nil {
					t.Errorf("idempotent rename err = %v", err)
				}
				alt := fmt.Sprintf("shadow-obs-rename-%d", i%2)
				if err := renSpace.Rename(alt); err != nil {
					t.Errorf("empty space rename err = %v", err)
				}
			}
		}(w)
	}

	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)

	// 清理 churn 成员后校验稳定成员双侧索引一致。
	for w := 0; w < churnWorkers; w++ {
		baseID := int64(1000 + w*churnIDs)
		for j := 0; j < churnIDs; j++ {
			id := baseID + int64(j)
			_ = sp.DeleteClient(id)
			if sp.HasClient(id) {
				t.Fatalf("churn client %d still in space after cleanup", id)
			}
		}
	}
	for i := 0; i < stableMembers; i++ {
		id := int64(100 + i)
		if !sp.HasClient(id) {
			t.Fatalf("stable client %d removed by churn", id)
		}
	}
	if got := sp.MemberCount(); got != stableMembers {
		t.Fatalf("member count after churn cleanup = %d, want %d", got, stableMembers)
	}
	snap := sp.Snapshot()
	if len(snap.Members) != stableMembers {
		t.Fatalf("snapshot members = %d, want %d", len(snap.Members), stableMembers)
	}
	checksUpperBound := uint64(broadcasters*broadcastIter*(stableMembers+churnWorkers*churnIDs) + churnWorkers*churnIter)
	t.Logf("shadow churn: broadcasts=%d checks_upper_bound=%d auth_calls=%d mismatches=%d elapsed=%s",
		broadcastOK.Load(), checksUpperBound, authCalls.Load(), sp.MembershipShadowMismatches(), elapsed)
}

// TestShadowObservationVersionInvariant 用单一 checker 精确计数每次 shadow 比对：
// - 版本未变时必须与最终精确复核一致（current=true，无假阴性/假阳性）；
// - 版本变化时 shadowMismatches 恰好递增一次（并发成员变更下该计数预期非零）。
func TestShadowObservationVersionInvariant(t *testing.T) {
	sp, err := NewSpace("shadow-obs-invariant", nil)
	if err != nil {
		t.Fatal(err)
	}
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(c *Client) bool { return true })
	stable := newShadowObsClient(200)
	if err := sp.Join(stable); err != nil {
		t.Fatal(err)
	}
	firstSnapshot := sp.snapshotMembers()
	if len(firstSnapshot) != 1 {
		t.Fatalf("initial members = %d, want 1", len(firstSnapshot))
	}
	stableMember := firstSnapshot[0]

	checks := 0
	check := func(name string, member spaceMember, wantMismatch, wantCurrent bool) {
		t.Helper()
		before := sp.MembershipShadowMismatches()
		closing, _, current := sp.broadcastMemberState(member.client, member.token, member.version)
		after := sp.MembershipShadowMismatches()
		checks++
		if closing {
			t.Fatalf("%s: member unexpectedly closing", name)
		}
		gotMismatch := after > before
		if gotMismatch != wantMismatch {
			t.Fatalf("%s: mismatch delta = %v, want %v", name, gotMismatch, wantMismatch)
		}
		if current != wantCurrent {
			t.Fatalf("%s: current = %v, want %v", name, current, wantCurrent)
		}
	}

	// 版本未变：shadow 比对零失配且与精确复核一致。
	check("fresh", stableMember, false, true)

	// 其他成员 Join 推进空间级版本：对稳定成员是良性版本推进（仍为当前成员）。
	other := newShadowObsClient(201)
	if err := sp.Join(other); err != nil {
		t.Fatal(err)
	}
	check("version-advance-benign", stableMember, true, true)

	// 快照后删除成员：版本推进且精确复核拒绝。
	otherSnapshot := sp.snapshotMembers()
	var otherMember spaceMember
	for _, m := range otherSnapshot {
		if m.id == other.ID {
			otherMember = m
		}
	}
	if otherMember.client != other {
		t.Fatal("other member not found in snapshot")
	}
	if err := sp.DeleteClient(other.ID); err != nil {
		t.Fatal(err)
	}
	check("deleted-after-snapshot", otherMember, true, false)

	// 重连模型：同 ID 新 *Client 替换旧连接，旧快照 token 必须被精确拒绝。
	if err := stable.ExitSpace(sp.GetName()); err != nil {
		t.Fatal(err)
	}
	reconnected := newShadowObsClient(stable.ID)
	if err := sp.Join(reconnected); err != nil {
		t.Fatal(err)
	}
	check("reconnect-stale", stableMember, true, false)
	check("reconnect-fresh", sp.snapshotMembers()[0], false, true)

	// Rename 不改变成员版本，也不产生 shadow 失配。
	if err := reconnected.ExitSpace(sp.GetName()); err != nil {
		t.Fatal(err)
	}
	beforeRename := sp.MemberVersion()
	if err := sp.Rename("shadow-obs-invariant-renamed"); err != nil {
		t.Fatal(err)
	}
	if got := sp.MemberVersion(); got != beforeRename {
		t.Fatalf("rename changed memberVersion %d -> %d", beforeRename, got)
	}
	mismatches := sp.MembershipShadowMismatches()
	if mismatches != 3 {
		t.Fatalf("shadow mismatches = %d, want 3", mismatches)
	}
	t.Logf("shadow invariant: checks=%d mismatches=%d (version-advance/deleted/reconnect counted; rename did not bump version)",
		checks, mismatches)
}

// BenchmarkMembershipShadowCheck 测量每次成员 shadow 版本比对（含成员快照摊销）的耗时。
func BenchmarkMembershipShadowCheck(b *testing.B) {
	const members = 16
	sp, err := NewSpace("shadow-bench", nil)
	if err != nil {
		b.Fatal(err)
	}
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(c *Client) bool { return true })
	for i := 0; i < members; i++ {
		c := newShadowObsClient(int64(300 + i))
		if err := sp.Join(c); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		members := sp.snapshotMembers()
		for _, m := range members {
			closing, _, current := sp.broadcastMemberState(m.client, m.token, m.version)
			if closing || !current {
				b.Fatalf("unexpected shadow state closing=%v current=%v", closing, current)
			}
		}
	}
	b.StopTimer()
	if mismatches := sp.MembershipShadowMismatches(); mismatches != 0 {
		b.Fatalf("benchmark shadow mismatches = %d, want 0", mismatches)
	}
	if b.N > 0 {
		checks := float64(b.N) * members
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/checks, "ns/check")
	}
}
