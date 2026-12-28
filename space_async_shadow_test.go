package ws

import (
	"context"
	"sync/atomic"
	"testing"
)

// TestSpaceAsyncShadowVersionPrecheckMatch 验证异步认证重检路径在成员集合稳定、
// 快照版本未推进时只读 shadow 比对零失配，且广播结果/回调次数/default 语义不变。
func TestSpaceAsyncShadowVersionPrecheckMatch(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, nil)
	sp := asyncRegisterSpace(t, srv, "async-shadow-match")
	const members = 4
	clients := make([]*Client, 0, members)
	for i := int64(1); i <= members; i++ {
		clients = append(clients, asyncJoinClient(t, srv, sp, i))
	}
	var authCalls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		authCalls.Add(1)
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	authCalls.Store(0)

	payload := []byte("async-shadow-match")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "async-shadow-match", &payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != members || res.Enqueued != members || res.Failed != 0 {
		t.Fatalf("match res=%+v err=%v", res, err)
	}
	if got := sp.MembershipShadowMismatches(); got != 0 {
		t.Fatalf("steady async shadow mismatches = %d, want 0", got)
	}
	if got := authCalls.Load(); got != members {
		t.Fatalf("auth calls = %d, want %d", got, members)
	}
	for i, c := range clients {
		msgs := asyncDrainClient(c)
		if len(msgs) != 1 {
			t.Fatalf("client[%d] msgs=%d, want 1", i, len(msgs))
		}
		if string(msgs[0].data) != string(payload) {
			t.Fatalf("client[%d] payload=%q, want %q", i, msgs[0].data, payload)
		}
	}
}

// TestSpaceAsyncShadowVersionPrecheckMismatch 确定性构造快照后版本推进的异步批次：
// shadow 恰好递增一次失配，但最终仍按精确 token 复核入队（fail-open 观测，不改语义）。
func TestSpaceAsyncShadowVersionPrecheckMismatch(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	h := srv.spaceBroadcastHubForUse()
	sp := asyncRegisterSpace(t, srv, "async-shadow-mismatch")
	c1 := asyncJoinClient(t, srv, sp, 1)
	_ = asyncJoinClient(t, srv, sp, 2)
	authFn := func(*Client) bool { return true }
	sp.SetSpaceAuth(authFn)
	sp.SetRecheckAuthOnSend(true)

	staleSnapshot := sp.snapshotMembers()
	var stale spaceMember
	for _, m := range staleSnapshot {
		if m.id == c1.ID {
			stale = m
		}
	}
	if stale.client != c1 || stale.version == 0 {
		t.Fatalf("stale snapshot member = %+v", stale)
	}
	// 良性推进空间级成员版本：新成员加入后旧快照版本与当前 Manager 版本不同。
	_ = asyncJoinClient(t, srv, sp, 3)

	before := sp.MembershipShadowMismatches()
	task := newDirectTask(ctx, sp)
	task.hub = h
	task.authBound = true
	task.authFunc = authFn
	task.authVersion = sp.policyVersion.Load()
	task.snapshotTaken = true
	task.dispatchComplete = true
	task.pendingBatches = 1
	task.result.Recipients = 1
	batch := &broadcastBatch{task: task, members: []spaceMember{stale}}
	h.runBatch(batch)

	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != 1 || res.Enqueued != 1 || res.Failed != 0 {
		t.Fatalf("mismatch res=%+v err=%v", res, err)
	}
	if delta := sp.MembershipShadowMismatches() - before; delta != 1 {
		t.Fatalf("async shadow mismatch delta = %d, want 1", delta)
	}
	if msgs := asyncDrainClient(c1); len(msgs) != 1 {
		t.Fatalf("c1 enqueued msgs = %d, want 1", len(msgs))
	}
}

// TestSpaceAsyncShadowVersionPrecheckDisabled 验证未启用认证重检（默认及 auth/recheck 缺一）
// 时异步路径不执行版本 shadow 比对：陈旧版本快照不累计失配，且无额外 shadow 统计变化。
func TestSpaceAsyncShadowVersionPrecheckDisabled(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		auth    SpaceAuth
		recheck bool
	}{
		{name: "default", auth: nil, recheck: false},
		{name: "auth-set-recheck-off", auth: func(*Client) bool { return true }, recheck: false},
		{name: "recheck-without-auth", auth: nil, recheck: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
			h := srv.spaceBroadcastHubForUse()
			sp := asyncRegisterSpace(t, srv, "async-shadow-disabled")
			c1 := asyncJoinClient(t, srv, sp, 1)
			_ = asyncJoinClient(t, srv, sp, 2)
			if tc.auth != nil {
				sp.SetSpaceAuth(tc.auth)
			}
			sp.SetRecheckAuthOnSend(tc.recheck)

			staleSnapshot := sp.snapshotMembers()
			var stale spaceMember
			for _, m := range staleSnapshot {
				if m.id == c1.ID {
					stale = m
				}
			}
			_ = asyncJoinClient(t, srv, sp, 3)

			beforeMismatches := sp.MembershipShadowMismatches()
			beforeStats := srv.Stats()
			task := newDirectTask(ctx, sp)
			task.hub = h
			task.authBound = false
			task.snapshotTaken = true
			task.dispatchComplete = true
			task.pendingBatches = 1
			task.result.Recipients = 1
			batch := &broadcastBatch{task: task, members: []spaceMember{stale}}
			h.runBatch(batch)

			res, err := task.Wait(ctx)
			if err != nil || res.Recipients != 1 || res.Enqueued != 1 || res.Failed != 0 {
				t.Fatalf("disabled res=%+v err=%v", res, err)
			}
			if got := sp.MembershipShadowMismatches(); got != beforeMismatches {
				t.Fatalf("disabled shadow mismatches changed %d -> %d", beforeMismatches, got)
			}
			afterStats := srv.Stats()
			if afterStats.SpaceManagerShadowChecks != beforeStats.SpaceManagerShadowChecks ||
				afterStats.SpaceManagerShadowMismatches != beforeStats.SpaceManagerShadowMismatches {
				t.Fatalf("disabled shadow stats changed: before=%+v after=%+v", beforeStats, afterStats)
			}
			if msgs := asyncDrainClient(c1); len(msgs) != 1 {
				t.Fatalf("disabled enqueued msgs = %d, want 1", len(msgs))
			}
		})
	}
}
