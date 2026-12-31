package ws

import (
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestClientHotpathReadDeadlineCache(t *testing.T) {
	var nilClient *Client
	nilClient.storeReadDeadline(nil, time.Now(), 0)
	if conn, status, auth := nilClient.getConnStatusAuth(); conn != nil || status != CLOSED || auth {
		t.Fatalf("nil getConnStatusAuth = %v,%v,%v", conn, status, auth)
	}
	if conn, status, auth := (&Client{}).getConnStatusAuth(); conn != nil || status != CLOSED || auth {
		t.Fatalf("no-mutex getConnStatusAuth = %v,%v,%v", conn, status, auth)
	}

	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: 1}
	c := covNewClient(9901, cc, srv)
	if conn, status, auth := c.getConnStatusAuth(); conn != cc || status != CONNECTED || auth {
		t.Fatalf("getConnStatusAuth = %v,%v,%v", conn, status, auth)
	}

	// 每次刷新都按 now+idle 重新下发读截止并更新缓存，不复用旧截止。
	c.refreshReadDeadline(cc)
	first := c.readDeadlineCache.Load()
	if first == nil || first.conn != cc || first.idle != time.Second || first.deadline.IsZero() {
		t.Fatalf("first deadline cache = %+v", first)
	}
	time.Sleep(20 * time.Millisecond)
	c.refreshReadDeadline(cc)
	second := c.readDeadlineCache.Load()
	if second == nil || second == first || !second.deadline.After(first.deadline) {
		t.Fatalf("second refresh must renew deadline: first=%+v second=%+v", first, second)
	}
	if remaining := time.Until(second.deadline); remaining < 900*time.Millisecond || remaining > 1100*time.Millisecond {
		t.Fatalf("second refresh remaining = %v, want ~idle", remaining)
	}

	// 旧缓存剩余超过 idle/2 时也必须重新下发为 now+idle，避免缩短有效空闲窗口。
	cachedHigh := &clientReadDeadlineState{conn: cc, deadline: time.Now().Add(750 * time.Millisecond), idle: time.Second}
	c.readDeadlineCache.Store(cachedHigh)
	c.refreshReadDeadline(cc)
	renewed := c.readDeadlineCache.Load()
	if renewed == nil || renewed == cachedHigh || !renewed.deadline.After(cachedHigh.deadline.Add(200*time.Millisecond)) {
		t.Fatalf("high-remaining cached deadline must be refreshed: cached=%+v refreshed=%+v", cachedHigh, renewed)
	}

	// 临近截止时同样重新下发并更新缓存。
	near := &clientReadDeadlineState{conn: cc, deadline: time.Now().Add(10 * time.Millisecond), idle: time.Second}
	c.readDeadlineCache.Store(near)
	c.refreshReadDeadline(cc)
	renewedNear := c.readDeadlineCache.Load()
	if renewedNear == nil || renewedNear == near || !renewedNear.deadline.After(near.deadline) {
		t.Fatalf("near-deadline refresh = %+v", renewedNear)
	}

	// 连接变化与空闲超时配置变化均触发重新下发。
	cc2, sc2, cleanup2 := covWSPair(t)
	defer cleanup2()
	_ = sc2
	c.refreshReadDeadline(cc2)
	third := c.readDeadlineCache.Load()
	if third == nil || third.conn != cc2 || third.idle != time.Second {
		t.Fatalf("conn-change refresh = %+v", third)
	}
	c.config = &WSConfig{IdleTimeout: 2}
	c.refreshReadDeadline(cc2)
	fourth := c.readDeadlineCache.Load()
	if fourth == nil || fourth.conn != cc2 || fourth.idle != 2*time.Second {
		t.Fatalf("idle-change refresh = %+v", fourth)
	}

	// 关闭空闲超时：清零截止并缓存，重复调用复用零截止缓存。
	c.config = &WSConfig{IdleTimeout: -1}
	c.refreshReadDeadline(cc2)
	cleared := c.readDeadlineCache.Load()
	if cleared == nil || !cleared.deadline.IsZero() || cleared.idle != 0 {
		t.Fatalf("cleared deadline cache = %+v", cleared)
	}
	c.refreshReadDeadline(cc2)
	if got := c.readDeadlineCache.Load(); got != cleared {
		t.Fatalf("expected cached zero deadline reuse, got %+v", got)
	}

	// 未认证绝对截止：首次写入、相同截止复用、截止变化刷新、连接变化刷新。
	c.config = &WSConfig{IdleTimeout: 1}
	c.setAuthDeadline(time.Now().Add(time.Minute))
	c.applyReadDeadlineBeforeReadAuth(cc2, false)
	authFirst := c.readDeadlineCache.Load()
	if authFirst == nil || authFirst.conn != cc2 || authFirst.idle != 0 || authFirst.deadline.IsZero() {
		t.Fatalf("auth deadline cache = %+v", authFirst)
	}
	c.applyReadDeadlineBeforeReadAuth(cc2, false)
	if got := c.readDeadlineCache.Load(); got != authFirst {
		t.Fatalf("expected cached auth deadline reuse, got %+v", got)
	}
	c.setAuthDeadline(time.Now().Add(2 * time.Minute))
	c.applyReadDeadlineBeforeReadAuth(cc2, false)
	authSecond := c.readDeadlineCache.Load()
	if authSecond == authFirst || !authSecond.deadline.After(authFirst.deadline) {
		t.Fatalf("auth deadline change = %+v", authSecond)
	}
	c.applyReadDeadlineBeforeReadAuth(cc, false)
	if got := c.readDeadlineCache.Load(); got == nil || got.conn != cc {
		t.Fatalf("auth conn change = %+v", got)
	}

	// nil 连接守卫与已认证分支。
	c.refreshReadDeadline(nil)
	c.refreshReadDeadlineAfterControl(nil)
	c.applyReadDeadlineBeforeRead(nil)
	c.applyReadDeadlineBeforeReadAuth(nil, true)
	c.applyReadDeadlineBeforeReadAuth(nil, false)
	c.SetAuth(true)
	c.refreshReadDeadlineAfterControl(cc)
	c.applyReadDeadlineBeforeRead(cc)
	c.applyReadDeadlineBeforeReadAuth(cc, true)
	_ = sc
}

func TestClientHotpathInFlightRotation(t *testing.T) {
	var nilClient *Client
	if nilClient.finishAndClaimInFlight(outboundMessage{}) {
		t.Fatal("nil receiver finishAndClaimInFlight should fail")
	}

	// finalized：拒绝新条目并按条目释放其预算。
	finalized := covNewClient(9910, nil, nil)
	if !finalized.reserveQueuedBytes(2) {
		t.Fatal("reserve finalized budget failed")
	}
	finalized.inFlightFinalized = true
	if finalized.finishAndClaimInFlight(outboundMessage{localBytes: 2, budgeted: true}) {
		t.Fatal("finalized finishAndClaimInFlight should reject")
	}
	if finalized.localBudget.Used() != 0 {
		t.Fatalf("finalized release used = %d", finalized.localBudget.Used())
	}

	// 替换在途条目：单临界区释放上一条并认领下一条。
	rotate := covNewClient(9911, nil, nil)
	if !rotate.reserveQueuedBytes(7) {
		t.Fatal("reserve rotate budget failed")
	}
	m1 := outboundMessage{localBytes: 3, budgeted: true}
	m2 := outboundMessage{localBytes: 4, budgeted: true}
	if !rotate.claimInFlight(m1) {
		t.Fatal("initial claim failed")
	}
	if !rotate.finishAndClaimInFlight(m2) {
		t.Fatal("rotation claim failed")
	}
	if got := rotate.localBudget.Used(); got != 4 {
		t.Fatalf("rotation local used = %d, want 4", got)
	}
	rotate.inFlightMu.Lock()
	busy := rotate.inFlightBusy
	rotate.inFlightMu.Unlock()
	if !busy {
		t.Fatal("rotation should keep next message in flight")
	}
	rotate.finishInFlight()
	if rotate.localBudget.Used() != 0 {
		t.Fatalf("finish after rotation used = %d", rotate.localBudget.Used())
	}

	// 下一条不带预算时只释放上一条并清空在途槽位。
	unbudgeted := covNewClient(9912, nil, nil)
	if !unbudgeted.reserveQueuedBytes(3) || !unbudgeted.claimInFlight(m1) {
		t.Fatal("unbudgeted setup failed")
	}
	if !unbudgeted.finishAndClaimInFlight(outboundMessage{data: []byte("x")}) {
		t.Fatal("unbudgeted rotation should succeed")
	}
	if unbudgeted.localBudget.Used() != 0 {
		t.Fatalf("unbudgeted rotation used = %d", unbudgeted.localBudget.Used())
	}
	unbudgeted.inFlightMu.Lock()
	busy = unbudgeted.inFlightBusy
	unbudgeted.inFlightMu.Unlock()
	if busy {
		t.Fatal("unbudgeted next should leave slot idle")
	}

	// 无上一条在途条目时的认领/非预算快速路径。
	fresh := covNewClient(9913, nil, nil)
	if !fresh.finishAndClaimInFlight(outboundMessage{budgeted: true}) {
		t.Fatal("fresh budgeted claim failed")
	}
	fresh.inFlightMu.Lock()
	busy = fresh.inFlightBusy
	fresh.inFlightMu.Unlock()
	if !busy {
		t.Fatal("fresh budgeted claim should mark busy")
	}
	if !fresh.finishAndClaimInFlight(outboundMessage{}) {
		t.Fatal("unbudgeted claim after busy failed")
	}
	fresh.inFlightMu.Lock()
	busy = fresh.inFlightBusy
	fresh.inFlightMu.Unlock()
	if busy {
		t.Fatal("unbudgeted claim after busy should clear slot")
	}
	if !fresh.finishAndClaimInFlight(outboundMessage{}) {
		t.Fatal("unbudgeted claim without previous failed")
	}
}

func TestClientHotpathWriteLoopBurst(t *testing.T) {
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(9920, cc, nil)
	c.sendOnce.Do(func() {}) // 阻止自动启动，手工构造连续队列批次
	const count = 3
	for i := 0; i < count; i++ {
		if !c.reserveQueuedBytes(1) {
			t.Fatal("reserve burst budget failed")
		}
		if !testSendEnqueue(c, outboundMessage{messageType: websocket.BinaryMessage, data: []byte{byte('a' + i)}, localBytes: 1, budgeted: true}) {
			t.Fatal("enqueue burst message failed")
		}
	}
	c.writerStarted.Store(true)
	done := make(chan struct{})
	go func() {
		c.writeLoop()
		close(done)
	}()
	for i := 0; i < count; i++ {
		if err := sc.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		msgType, data, err := sc.ReadMessage()
		if err != nil {
			t.Fatalf("read burst %d: %v", i, err)
		}
		if msgType != websocket.BinaryMessage || len(data) != 1 || data[0] != byte('a'+i) {
			t.Fatalf("burst %d = (%d,%q)", i, msgType, data)
		}
	}
	waitForCondition(t, time.Second, func() bool { return c.localBudget.Used() == 0 }, "burst budget did not drain")
	c.inFlightMu.Lock()
	busy := c.inFlightBusy
	c.inFlightMu.Unlock()
	if busy {
		t.Fatal("burst left in-flight slot busy")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close burst client: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("writeLoop did not exit after Close")
	}

	// finalized 后队列仍有条目：写循环认领失败并归还条目预算后退出。
	cc2, _, cleanup2 := covWSPair(t)
	defer cleanup2()
	fc := covNewClient(9921, cc2, nil)
	fc.sendOnce.Do(func() {})
	fc.inFlightFinalized = true
	if !fc.reserveQueuedBytes(1) {
		t.Fatal("reserve finalized writeLoop budget failed")
	}
	if !testSendEnqueue(fc, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("late"), localBytes: 1, budgeted: true}) {
		t.Fatal("enqueue finalized writeLoop message failed")
	}
	fc.writeLoop()
	if fc.localBudget.Used() != 0 {
		t.Fatalf("finalized writeLoop budget used = %d", fc.localBudget.Used())
	}
}

func TestClientHotpathFinishCloseOutsideLock(t *testing.T) {
	// exists=false（仅反向指针残留）：退出阶段清理反向指针且不误删空间成员。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(9930, cc, nil)
	ghost, err := NewSpace("hotpath-ghost", nil)
	if err != nil {
		t.Fatal(err)
	}
	testSetClientSpaceRef(c, "hotpath-ghost", ghost)
	_, _, _, exited := c.finishCloseAfterPanicLocked(c.rwMutex)
	if len(exited) != 0 {
		t.Fatalf("ghost shadow exited = %v", exited)
	}
	if _, _, ok := ghost.getMember(c.ID); ok {
		t.Fatal("ghost cleanup created membership")
	}
	if _, ok := c.GetSpaces().Get("hotpath-ghost"); ok {
		t.Fatal("ghost client space ref not cleaned")
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status after ghost close = %v", c.GetStatus())
	}

	// 退出日志 panic：锁外 panic 隔离 + token 复核兜底移除成员。
	var panics atomic.Int32
	h := &clientDesignPanicHandler{panicInfo: func() bool { panics.Add(1); return true }}
	srv := covServer()
	srv.logger = slog.New(h)
	cc2, _, cleanup2 := covWSPair(t)
	defer cleanup2()
	c2 := covNewClient(9931, cc2, srv)
	sp, err := NewSpace("hotpath-panic", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := sp.Join(c2); err != nil {
		t.Fatal(err)
	}
	_, _, _, exited2 := c2.finishCloseAfterPanicLocked(c2.rwMutex)
	if len(exited2) != 0 {
		t.Fatalf("panic shadow exited = %v", exited2)
	}
	if _, _, ok := sp.getMember(c2.ID); ok {
		t.Fatal("panic cleanup did not remove member")
	}
	if c2.GetSpace("hotpath-panic") != nil {
		t.Fatal("panic cleanup did not remove client space ref")
	}
	if panics.Load() == 0 {
		t.Fatal("expected exit log panic to be exercised")
	}
	if c2.GetStatus() != CLOSED {
		t.Fatalf("status after panic close = %v", c2.GetStatus())
	}
	c2.rwMutex.Lock()
	c2.rwMutex.Unlock()
}
