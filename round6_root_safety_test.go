package ws

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== 预算条目记录/下界/配置变更/强关在途结算 ====================

func TestRound6BudgetEntryRecordAndConfigMutationRelease(t *testing.T) {
	// 手工构造的 nil 防御分支。
	var nilClient *Client
	nilClient.releaseMessageBudget(outboundMessage{budgeted: true, localBytes: 1})
	nilClient.finishInFlight()
	if nilClient.settleInFlightBudget() {
		t.Fatal("nil client force settle should be false")
	}
	nilClient.claimInFlight(outboundMessage{budgeted: true, localBytes: 1})
	nilClient.stopErrorReporter()
	var nilSrv *Server
	nilSrv.releaseGlobalChargedBytes(1)
	nilSrv.releaseGlobalChargedBytes(0)
	(&Server{}).releaseGlobalChargedBytes(0)

	// 释放按条目预留记录执行，不依赖释放时的当前配置。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 20, MaxQueuedBytes: 20, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	c := NewWebSocketClient(6001, "budget-record", "/", PC_WEB, cc, srv)
	c.sendOnce.Do(func() {})
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("0123456789"), false, nil, 0); err != nil {
		t.Fatalf("enqueue budgeted message: %v", err)
	}
	msg := testSendRecv(c)
	if !msg.budgeted || msg.localBytes != 10 || msg.globalBytes != 10 || !msg.globalCharged || msg.globalServer != srv {
		t.Fatalf("budget record = %+v", msg)
	}
	// 重新入队一条并修改配置为禁用全局预算，释放仍应返回已占用全局字节。
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("0123456789"), false, nil, 0); err != nil {
		t.Fatalf("re-enqueue: %v", err)
	}
	if srv.GlobalQueuedBytes() != 20 || c.localBudget.Used() != 20 {
		t.Fatalf("before config mutation global=%d local=%d", srv.GlobalQueuedBytes(), c.localBudget.Used())
	}
	srv.cfg = &WSConfig{Addr: "x", MaxTotalQueuedBytes: 0}
	srv.config = srv.cfg
	c.releaseRemainingQueuedMessages()
	if srv.GlobalQueuedBytes() != 10 || c.localBudget.Used() != 10 {
		t.Fatalf("after release remaining global=%d local=%d", srv.GlobalQueuedBytes(), c.localBudget.Used())
	}
	c.releaseMessageBudget(msg)
	if srv.GlobalQueuedBytes() != 0 || c.localBudget.Used() != 0 {
		t.Fatalf("after entry release global=%d local=%d", srv.GlobalQueuedBytes(), c.localBudget.Used())
	}
	if c.Stats().BudgetAnomalies != 0 || srv.Stats().BudgetAnomalies != 0 {
		t.Fatalf("unexpected anomalies client=%d server=%d", c.Stats().BudgetAnomalies, srv.Stats().BudgetAnomalies)
	}

	// 兼容裸释放路径：带 Server 时同步归还全局预算。
	srvRaw := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100}}
	raw := covNewClient(6002, nil, srvRaw)
	if !raw.reserveQueuedBytes(5) || !srvRaw.reserveGlobalQueuedBytes(5) {
		t.Fatal("raw reserve failed")
	}
	raw.releaseQueuedBytes(5)
	if raw.localBudget.Used() != 0 || srvRaw.GlobalQueuedBytes() != 0 {
		t.Fatalf("raw release local=%d global=%d", raw.localBudget.Used(), srvRaw.GlobalQueuedBytes())
	}

	// 条目记录原始全局 owner：WSServer 被清空/替换后仍归还到原 Server，不泄漏、不虚增异常。
	ccD, _, cleanupD := covWSPair(t)
	defer cleanupD()
	detached := covNewClient(6003, ccD, srvRaw)
	detached.sendOnce.Do(func() {})
	if err := detached.enqueueWithGuard(websocket.BinaryMessage, []byte("xy"), false, nil, 0); err != nil {
		t.Fatalf("detached enqueue: %v", err)
	}
	detachedMsg := testSendRecv(detached)
	if !detachedMsg.globalCharged || detachedMsg.globalServer != srvRaw || detachedMsg.globalBytes != 2 || srvRaw.GlobalQueuedBytes() != 2 {
		t.Fatalf("detached record=%+v global=%d", detachedMsg, srvRaw.GlobalQueuedBytes())
	}
	detached.WSServer = nil
	before := detached.localBudget.Anomalies()
	detached.releaseMessageBudget(detachedMsg)
	if detached.localBudget.Used() != 0 || srvRaw.GlobalQueuedBytes() != 0 {
		t.Fatalf("detached release leaked local=%d global=%d", detached.localBudget.Used(), srvRaw.GlobalQueuedBytes())
	}
	if detached.localBudget.Anomalies() != before {
		t.Fatalf("detached release anomalies = %d, want %d", detached.localBudget.Anomalies(), before)
	}

	// 替换 WSServer 为另一个 Server 同样归还到原 owner Server。
	srvOther := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100}}
	ccR, _, cleanupR := covWSPair(t)
	defer cleanupR()
	replaced := covNewClient(6004, ccR, srvRaw)
	replaced.sendOnce.Do(func() {})
	if err := replaced.enqueueWithGuard(websocket.BinaryMessage, []byte("zz"), false, nil, 0); err != nil {
		t.Fatalf("replaced enqueue: %v", err)
	}
	replacedMsg := testSendRecv(replaced)
	replaced.WSServer = srvOther
	replaced.releaseMessageBudget(replacedMsg)
	if srvRaw.GlobalQueuedBytes() != 0 || srvOther.GlobalQueuedBytes() != 0 || replaced.localBudget.Used() != 0 {
		t.Fatalf("replaced release raw=%d other=%d local=%d", srvRaw.GlobalQueuedBytes(), srvOther.GlobalQueuedBytes(), replaced.localBudget.Used())
	}
}

func TestRound6InFlightBudgetOwnershipAndForceSettle(t *testing.T) {
	// 全局已计费在途帧：强关结算一次，writer 后到释放幂等 no-op，payload 保持完整。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100, MaxQueuedBytes: 100, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	c := NewWebSocketClient(6011, "inflight", "/", PC_WEB, cc, srv)
	c.sendOnce.Do(func() {})
	payload := []byte("inflight")
	if err := c.enqueueWithGuard(websocket.BinaryMessage, payload, false, nil, 0); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	msg := testSendRecv(c)
	if c.localBudget.Used() != int64(len(payload)) || srv.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("queued before claim local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
	}
	if !c.claimInFlight(msg) {
		t.Fatal("claim should succeed")
	}
	if !c.settleInFlightBudget() {
		t.Fatal("first force settle should release")
	}
	if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("after force settle local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
	}
	if c.Stats().ForceSettledEntries != 1 || srv.Stats().ForceSettledEntries != 1 {
		t.Fatalf("force settled stats client=%d server=%d", c.Stats().ForceSettledEntries, srv.Stats().ForceSettledEntries)
	}
	if c.settleInFlightBudget() {
		t.Fatal("second force settle must be idempotent no-op")
	}
	c.finishInFlight() // writer 后到释放必须 no-op
	c.finishInFlight()
	if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 || c.Stats().ForceSettledEntries != 1 {
		t.Fatalf("after late writer release local=%d global=%d settled=%d", c.localBudget.Used(), srv.GlobalQueuedBytes(), c.Stats().ForceSettledEntries)
	}
	if string(msg.data) != "inflight" {
		t.Fatalf("payload mutated after force settle: %q", msg.data)
	}

	// writer 正常路径先释放，随后强关结算 no-op（新客户端，避免复用已 finalized 的实例）。
	ccN, _, cleanupN := covWSPair(t)
	defer cleanupN()
	srvN := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100, MaxQueuedBytes: 100, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	cN := NewWebSocketClient(6014, "normal-finish", "/", PC_WEB, ccN, srvN)
	cN.sendOnce.Do(func() {})
	if err := cN.enqueueWithGuard(websocket.BinaryMessage, []byte("normal"), false, nil, 0); err != nil {
		t.Fatalf("enqueue normal: %v", err)
	}
	msg2 := testSendRecv(cN)
	if !cN.claimInFlight(msg2) {
		t.Fatal("normal claim should succeed")
	}
	cN.finishInFlight()
	if cN.localBudget.Used() != 0 || srvN.GlobalQueuedBytes() != 0 {
		t.Fatalf("after normal finish local=%d global=%d", cN.localBudget.Used(), srvN.GlobalQueuedBytes())
	}
	if cN.settleInFlightBudget() {
		t.Fatal("settle after normal finish must be no-op")
	}
	if cN.Stats().ForceSettledEntries != 0 || srvN.Stats().ForceSettledEntries != 0 {
		t.Fatalf("normal finish counted as force settled client=%d server=%d", cN.Stats().ForceSettledEntries, srvN.Stats().ForceSettledEntries)
	}

	// waitWriterDrain 超时宽限期后结算在途预算；writerStarted=true 与 false 两条路径。
	srvW := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 50, MaxQueuedBytes: 50, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	ccW, _, cleanupW := covWSPair(t)
	defer cleanupW()
	cw := NewWebSocketClient(6012, "wait-settle", "/", PC_WEB, ccW, srvW)
	cw.sendOnce.Do(func() {})
	if err := cw.enqueueWithGuard(websocket.BinaryMessage, []byte("wait"), false, nil, 0); err != nil {
		t.Fatalf("enqueue wait: %v", err)
	}
	msgW := testSendRecv(cw)
	if !cw.claimInFlight(msgW) {
		t.Fatal("wait claim should succeed")
	}
	cw.writerStarted.Store(true)
	cw.writerDone = make(chan struct{})
	cw.waitWriterDrain(time.Now().Add(-time.Second))
	if cw.localBudget.Used() != 0 || srvW.GlobalQueuedBytes() != 0 || cw.Stats().ForceSettledEntries != 1 {
		t.Fatalf("timeout wait settle local=%d global=%d settled=%d", cw.localBudget.Used(), srvW.GlobalQueuedBytes(), cw.Stats().ForceSettledEntries)
	}
	cw.finishInFlight()

	ccW2, _, cleanupW2 := covWSPair(t)
	defer cleanupW2()
	cw2 := covNewClient(6013, ccW2, nil)
	cw2.sendOnce.Do(func() {})
	if err := cw2.enqueueWithGuard(websocket.BinaryMessage, []byte("no-start"), false, nil, 0); err != nil {
		t.Fatalf("enqueue no-start: %v", err)
	}
	msgW2 := testSendRecv(cw2)
	if !cw2.claimInFlight(msgW2) {
		t.Fatal("no-start claim should succeed")
	}
	cw2.writerDone = make(chan struct{})
	cw2.waitWriterDrain(time.Now().Add(-time.Second))
	if cw2.localBudget.Used() != 0 || cw2.Stats().ForceSettledEntries != 1 {
		t.Fatalf("no-writer-start settle local=%d settled=%d", cw2.localBudget.Used(), cw2.Stats().ForceSettledEntries)
	}
	cw2.finishInFlight()
}

func TestRound6InFlightFinalizedBusyAndBlockedWriter(t *testing.T) {
	// Close 已 finalized 后，出队但尚未 claim 的消息在 claim 阶段按条目释放一次且不写出，重复多次不双扣。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 1000, MaxQueuedBytes: 1000, SendQueueSize: 32},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	c := NewWebSocketClient(6025, "finalized", "/", PC_WEB, cc, srv)
	c.sendOnce.Do(func() {})
	const lateCount = 20
	msgs := make([]outboundMessage, 0, lateCount)
	for i := 0; i < lateCount; i++ {
		if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("late!"), false, nil, 0); err != nil {
			t.Fatalf("enqueue late %d: %v", i, err)
		}
	}
	for i := 0; i < lateCount; i++ {
		msgs = append(msgs, testSendRecv(c))
	}
	if c.localBudget.Used() != lateCount*5 || srv.GlobalQueuedBytes() != lateCount*5 {
		t.Fatalf("pre-close local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close finalized client: %v", err)
	}
	for i, msg := range msgs {
		if i%2 == 0 {
			if c.writeQueuedMessage(msg) {
				t.Fatalf("finalized writeQueuedMessage %d should be rejected", i)
			}
		} else if c.drainQueuedMessage(msg, time.Now()) {
			t.Fatalf("finalized drainQueuedMessage %d should be rejected", i)
		}
	}
	if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("finalized late release local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
	}
	if c.Stats().BudgetAnomalies != 0 || srv.Stats().BudgetAnomalies != 0 {
		t.Fatalf("finalized late anomalies client=%d server=%d", c.Stats().BudgetAnomalies, srv.Stats().BudgetAnomalies)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("repeated Close: %v", err)
	}
	if c.localBudget.Used() != 0 || srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("after repeated Close local=%d global=%d", c.localBudget.Used(), srv.GlobalQueuedBytes())
	}

	// busy 异常：不会覆盖当前槽位，按条目释放第二条消息预算并停止写出。
	ccBusy, _, cleanupBusy := covWSPair(t)
	defer cleanupBusy()
	srvBusy := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100, MaxQueuedBytes: 100, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	busy := NewWebSocketClient(6026, "busy", "/", PC_WEB, ccBusy, srvBusy)
	busy.sendOnce.Do(func() {})
	if err := busy.enqueueWithGuard(websocket.BinaryMessage, []byte("one"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := busy.enqueueWithGuard(websocket.BinaryMessage, []byte("two"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	m1 := testSendRecv(busy)
	m2 := testSendRecv(busy)
	if !busy.claimInFlight(m1) {
		t.Fatal("first busy claim should succeed")
	}
	if busy.claimInFlight(m2) {
		t.Fatal("second busy claim should be rejected")
	}
	if busy.Stats().BudgetAnomalies != 1 {
		t.Fatalf("busy anomalies = %d, want 1", busy.Stats().BudgetAnomalies)
	}
	if busy.localBudget.Used() != 3 || srvBusy.GlobalQueuedBytes() != 3 {
		t.Fatalf("after busy reject local=%d global=%d, want remaining first=3", busy.localBudget.Used(), srvBusy.GlobalQueuedBytes())
	}
	busy.finishInFlight()
	if busy.localBudget.Used() != 0 || srvBusy.GlobalQueuedBytes() != 0 || busy.Stats().BudgetAnomalies != 1 {
		t.Fatalf("after busy finish local=%d global=%d anomalies=%d", busy.localBudget.Used(), srvBusy.GlobalQueuedBytes(), busy.Stats().BudgetAnomalies)
	}

	// 真实阻塞 writer：占住 SendMutex 使 writer 在 in-flight 写出中阻塞，Close 超时强关后预算归零，
	// 释放 SendMutex 后 writer 退出不双扣/不下溢。
	ccB, _, cleanupB := covWSPair(t)
	defer cleanupB()
	srvB := &Server{
		cfg:         &WSConfig{Addr: "x", MaxTotalQueuedBytes: 100, MaxQueuedBytes: 100, SendQueueSize: 8},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
	blocked := NewWebSocketClient(6027, "blocked-sendmutex", "/", PC_WEB, ccB, srvB)
	blocked.sendMutex.Lock()
	if err := blocked.enqueueWithGuard(websocket.BinaryMessage, []byte("blocked-first"), false, nil, 0); err != nil {
		t.Fatalf("enqueue blocked-first: %v", err)
	}
	waitForCondition(t, time.Second, func() bool {
		blocked.inFlightMu.Lock()
		defer blocked.inFlightMu.Unlock()
		return blocked.inFlightBusy
	}, "writer did not claim in-flight before blocking on SendMutex")
	if err := blocked.enqueueWithGuard(websocket.BinaryMessage, []byte("queued-second"), false, nil, 0); err != nil {
		t.Fatalf("enqueue queued-second: %v", err)
	}
	closeErrCh := make(chan error, 1)
	go func() { closeErrCh <- blocked.Close() }()
	select {
	case <-blocked.closeDone:
	case <-time.After(4 * time.Second):
		blocked.sendMutex.Unlock()
		t.Fatal("Close did not finish within bounded drain+grace")
	}
	if blocked.localBudget.Used() != 0 || srvB.GlobalQueuedBytes() != 0 {
		blocked.sendMutex.Unlock()
		t.Fatalf("after CloseDone local=%d global=%d", blocked.localBudget.Used(), srvB.GlobalQueuedBytes())
	}
	if blocked.Stats().BudgetAnomalies != 0 || srvB.Stats().BudgetAnomalies != 0 {
		blocked.sendMutex.Unlock()
		t.Fatalf("after CloseDone anomalies client=%d server=%d", blocked.Stats().BudgetAnomalies, srvB.Stats().BudgetAnomalies)
	}
	if blocked.Stats().ForceSettledEntries != 1 || srvB.Stats().ForceSettledEntries != 1 {
		blocked.sendMutex.Unlock()
		t.Fatalf("force settled client=%d server=%d", blocked.Stats().ForceSettledEntries, srvB.Stats().ForceSettledEntries)
	}
	blocked.sendMutex.Unlock()
	select {
	case <-blocked.writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked writer did not exit after SendMutex release")
	}
	<-closeErrCh
	if blocked.localBudget.Used() != 0 || srvB.GlobalQueuedBytes() != 0 {
		t.Fatalf("after writer exit local=%d global=%d", blocked.localBudget.Used(), srvB.GlobalQueuedBytes())
	}
	if blocked.Stats().BudgetAnomalies != 0 || srvB.Stats().BudgetAnomalies != 0 {
		t.Fatalf("after writer exit anomalies client=%d server=%d", blocked.Stats().BudgetAnomalies, srvB.Stats().BudgetAnomalies)
	}
}

// ==================== reportQueue 有界化 ====================

func TestRound6ReportQueueBoundedDropDrainAndClose(t *testing.T) {
	c := covNewClient(6020, nil, nil)
	release := make(chan struct{})
	started := make(chan struct{})
	var calls atomic.Int32
	c.OnError = func(EventError, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
	}
	// 模拟写协程调用：reportError 入队后立即返回，不等待回调。
	gid := currentGoroutineID()
	c.writerGoroutine.Store(gid)
	c.reportError(PING_ERROR, errors.New("first"))
	<-started
	for i := 0; i < defaultErrorReportQueueLimit; i++ {
		c.reportError(PING_ERROR, fmt.Errorf("fill-%d", i))
	}
	start := time.Now()
	c.reportError(PING_ERROR, errors.New("drop-1"))
	c.reportError(PING_ERROR, errors.New("drop-2"))
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("full report queue blocked caller for %v", elapsed)
	}
	if got := c.Stats().ReportQueueDropped; got != 2 {
		t.Fatalf("report queue dropped = %d, want 2", got)
	}
	if c.DroppedErrorCount() != 0 {
		t.Fatalf("reentrant dropped errors = %d, want 0", c.DroppedErrorCount())
	}
	close(release)
	waitForCondition(t, 2*time.Second, func() bool {
		return calls.Load() == int32(1+defaultErrorReportQueueLimit)
	}, "queued error reports did not drain")
	c.writerGoroutine.Store(0)
	if err := c.Close(); err != nil {
		t.Fatalf("close drained client: %v", err)
	}

	// Close 先排空已入队任务再退出；关闭后新错误重启一次性 worker 串行处理。
	c2 := covNewClient(6021, nil, nil)
	release2 := make(chan struct{})
	started2 := make(chan struct{})
	var calls2 atomic.Int32
	c2.OnError = func(EventError, error) {
		if calls2.Add(1) == 1 {
			close(started2)
			<-release2
		}
	}
	c2.writerGoroutine.Store(gid)
	c2.reportError(PING_ERROR, errors.New("block"))
	<-started2
	const queued = 10
	for i := 0; i < queued; i++ {
		c2.reportError(PING_ERROR, errors.New("queued"))
	}
	closeStart := time.Now()
	if err := c2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("Close blocked by report queue for %v", elapsed)
	}
	close(release2)
	waitForCondition(t, 2*time.Second, func() bool {
		return calls2.Load() == int32(1+queued)
	}, "Close did not drain queued error reports")
	c2.writerGoroutine.Store(0)
	var fallback atomic.Int32
	c2.OnError = func(EventError, error) { fallback.Add(1) }
	c2.reportError(PING_ERROR, errors.New("after close"))
	if fallback.Load() != 1 {
		t.Fatalf("post-close late report calls = %d, want 1", fallback.Load())
	}

	// 并发 reportError：全部错误要么被处理要么计数为队列满丢弃，无泄漏。
	c3 := covNewClient(6022, nil, nil)
	var handled atomic.Int32
	c3.OnError = func(EventError, error) { handled.Add(1) }
	const total = 300
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-startCh
			c3.reportError(PING_ERROR, fmt.Errorf("concurrent-%d", i))
		}(i)
	}
	close(startCh)
	wg.Wait()
	waitForCondition(t, 3*time.Second, func() bool {
		return uint64(handled.Load())+c3.Stats().ReportQueueDropped == total
	}, "concurrent reports not accounted")
	if got := uint64(handled.Load()) + c3.Stats().ReportQueueDropped; got != total {
		t.Fatalf("handled+dropped = %d, want %d", got, total)
	}
	if c3.DroppedErrorCount() != 0 {
		t.Fatalf("concurrent dropped reentrant = %d", c3.DroppedErrorCount())
	}
	if err := c3.Close(); err != nil {
		t.Fatalf("close concurrent client: %v", err)
	}
}

func TestRound6ReportQueueCriticalPriorityAndSerialOnError(t *testing.T) {
	gid := currentGoroutineID()
	// 队列满时关键 CLOSE_ERROR 挤出非关键任务腾位；非关键新错误丢新计数。
	c := covNewClient(6030, nil, nil)
	gate := make(chan struct{})
	started := make(chan struct{})
	var calls atomic.Int32
	var criticalSeen atomic.Bool
	c.OnError = func(et EventError, _ error) {
		if et == CLOSE_ERROR {
			criticalSeen.Store(true)
		}
		if calls.Add(1) == 1 {
			close(started)
			<-gate
		}
	}
	c.writerGoroutine.Store(gid)
	c.reportError(PING_ERROR, errors.New("blocker"))
	<-started
	for i := 0; i < defaultErrorReportQueueLimit; i++ {
		c.reportError(PING_ERROR, fmt.Errorf("noncrit-%d", i))
	}
	if got := c.Stats().ReportQueueDropped; got != 0 {
		t.Fatalf("unexpected drops before overflow: %d", got)
	}
	c.reportError(CLOSE_ERROR, errors.New("critical-kept"))
	if got := c.Stats().ReportQueueDropped; got != 1 {
		t.Fatalf("evicted noncritical drops = %d, want 1", got)
	}
	c.reportError(PING_ERROR, errors.New("noncrit-drop"))
	if got := c.Stats().ReportQueueDropped; got != 2 {
		t.Fatalf("noncritical overflow drops = %d, want 2", got)
	}
	close(gate)
	waitForCondition(t, 2*time.Second, func() bool {
		return calls.Load() == int32(1+defaultErrorReportQueueLimit)
	}, "critical priority queue did not drain")
	if !criticalSeen.Load() {
		t.Fatal("critical CLOSE_ERROR was not delivered")
	}
	c.writerGoroutine.Store(0)
	if err := c.Close(); err != nil {
		t.Fatalf("close critical priority client: %v", err)
	}

	// 队列全部为关键错误仍满时，新关键/非关键错误都丢弃并计数。
	c2 := covNewClient(6031, nil, nil)
	gate2 := make(chan struct{})
	started2 := make(chan struct{})
	var calls2 atomic.Int32
	c2.OnError = func(EventError, error) {
		if calls2.Add(1) == 1 {
			close(started2)
			<-gate2
		}
	}
	c2.writerGoroutine.Store(gid)
	c2.reportError(CLOSE_ERROR, errors.New("blocker-critical"))
	<-started2
	for i := 0; i < defaultErrorReportQueueLimit; i++ {
		c2.reportError(CLOSE_ERROR, fmt.Errorf("crit-%d", i))
	}
	c2.reportError(PING_ERROR, errors.New("noncrit-when-critical-full"))
	c2.reportError(CLOSE_ERROR, errors.New("crit-drop"))
	if got := c2.Stats().ReportQueueDropped; got != 2 {
		t.Fatalf("all-critical overflow drops = %d, want 2", got)
	}
	close(gate2)
	waitForCondition(t, 2*time.Second, func() bool {
		return calls2.Load() == int32(1+defaultErrorReportQueueLimit)
	}, "all-critical queue did not drain")
	c2.writerGoroutine.Store(0)
	if err := c2.Close(); err != nil {
		t.Fatalf("close all-critical client: %v", err)
	}

	// Close 期间慢 OnError 阻塞：Close 不阻塞；关闭前后任务始终串行执行不重叠。
	c3 := covNewClient(6032, nil, nil)
	var active, maxActive, calls3 atomic.Int32
	gate3 := make(chan struct{})
	started3 := make(chan struct{})
	done3 := make(chan struct{})
	c3.OnError = func(EventError, error) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		n := calls3.Add(1)
		if n == 1 {
			close(started3)
			<-gate3
		}
		if n == 3 {
			close(done3)
		}
		active.Add(-1)
	}
	c3.writerGoroutine.Store(gid)
	c3.reportError(PING_ERROR, errors.New("block"))
	<-started3
	c3.reportError(CLOSE_ERROR, errors.New("queued-before-close"))
	closeStart := time.Now()
	if err := c3.Close(); err != nil {
		t.Fatalf("Close with blocked OnError: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("Close blocked by OnError for %v", elapsed)
	}
	c3.writerGoroutine.Store(0)
	lateDone := make(chan struct{})
	go func() {
		c3.reportError(PING_ERROR, errors.New("late-after-close"))
		close(lateDone)
	}()
	select {
	case <-lateDone:
		t.Fatal("late reportErrorMessage completed before blocking OnError released")
	case <-time.After(30 * time.Millisecond):
	}
	close(gate3)
	select {
	case <-lateDone:
	case <-time.After(2 * time.Second):
		t.Fatal("late report after Close did not complete")
	}
	<-done3
	if calls3.Load() != 3 {
		t.Fatalf("serial OnError calls = %d, want 3", calls3.Load())
	}
	if maxActive.Load() != 1 {
		t.Fatalf("OnError callbacks overlapped: maxActive=%d", maxActive.Load())
	}

	// OnError 内重入 reportError 被抑制，重入调用 Close 不自死锁；panic 隔离后后续任务继续。
	c4 := covNewClient(6033, nil, nil)
	c4.OnError = func(EventError, error) {
		c4.reportError(PING_ERROR, errors.New("nested"))
		if err := c4.Close(); err != nil {
			t.Errorf("Close inside OnError: %v", err)
		}
	}
	c4.reportError(PING_ERROR, errors.New("outer"))
	if c4.DroppedErrorCount() != 1 {
		t.Fatalf("reentrant dropped = %d, want 1", c4.DroppedErrorCount())
	}
	if !c4.Stats().CloseDone {
		t.Fatal("Close inside OnError did not complete")
	}

	c5 := covNewClient(6034, nil, nil)
	var calls5 atomic.Int32
	c5.OnError = func(EventError, error) {
		if calls5.Add(1) == 1 {
			panic("onerror panic")
		}
	}
	c5.reportError(PING_ERROR, errors.New("panic-first"))
	c5.reportError(PING_ERROR, errors.New("after-panic"))
	if calls5.Load() != 2 {
		t.Fatalf("panic isolated callback follow-up calls = %d, want 2", calls5.Load())
	}
	if err := c5.Close(); err != nil {
		t.Fatalf("close panic callback client: %v", err)
	}
}

// ==================== 心跳单飞/同一 now/owner 删除 ====================

func waitScanMuHeld(t *testing.T, srv *Server) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if srv.heartbeatScanMu.TryLock() {
			srv.heartbeatScanMu.Unlock()
			runtime.Gosched()
			continue
		}
		return
	}
	t.Fatal("heartbeat scan lock was not acquired")
}

func TestRound6CheckHeartbeatSingleFlightAndOwner(t *testing.T) {
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 100}
	srv.config = srv.cfg

	blocked := covNewClient(6100, nil, srv)
	blocked.SetAuth(true)
	blocked.updateHartBeat()
	srv.clients.Insert(blocked.ID, blocked)
	other := covNewClient(6101, nil, srv)
	other.SetAuth(true)
	other.updateHartBeat()
	srv.clients.Insert(other.ID, other)

	// 阻塞第一个扫描读取 blocked 的 RWMutex，验证第二个 CheckHeartbeat 被单飞串行。
	blocked.rwMutex.Lock()
	firstDone := make(chan error, 1)
	go func() { firstDone <- srv.CheckHeartbeat() }()
	waitScanMuHeld(t, srv)
	secondDone := make(chan error, 1)
	go func() { secondDone <- srv.CheckHeartbeat() }()
	select {
	case err := <-secondDone:
		t.Fatalf("concurrent CheckHeartbeat completed without serialization: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	blocked.rwMutex.Unlock()
	if err := <-firstDone; err != nil {
		t.Fatalf("first CheckHeartbeat: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second CheckHeartbeat: %v", err)
	}
	if stats := srv.Stats(); stats.HeartbeatScans != 2 {
		t.Fatalf("heartbeat scans = %d, want 2", stats.HeartbeatScans)
	}

	// 旧超时连接扫描命中后、投递异步关闭前同 ID 被新连接替换：不得误关新连接。
	srv2 := covManualServer()
	srv2.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 100}
	srv2.config = srv2.cfg
	old := covNewClient(6110, nil, srv2)
	old.SetAuth(true)
	old.connState.SetLastSeenUnixNano(time.Now().Add(-5 * time.Second).UnixNano())
	old.rwMutex.Lock()
	srv2.clients.Insert(old.ID, old)
	scanDone := make(chan error, 1)
	go func() { scanDone <- srv2.CheckHeartbeat() }()
	waitScanMuHeld(t, srv2)
	replacement := covNewClient(old.ID, nil, srv2)
	replacement.SetAuth(true)
	replacement.updateHartBeat()
	srv2.clients.Set(replacement.ID, replacement)
	old.rwMutex.Unlock()
	if err := <-scanDone; err != nil {
		t.Fatalf("owner CheckHeartbeat: %v", err)
	}
	if replacement.GetStatus() != CONNECTED {
		t.Fatalf("replacement closed by stale heartbeat target: %v", replacement.GetStatus())
	}
	if got, ok := srv2.clients.Get(old.ID); !ok || got != replacement {
		t.Fatal("replacement registry entry lost")
	}
	if st := srv2.Stats(); st.HeartbeatTimeouts != 0 || st.HeartbeatCloseDispatch != 0 {
		t.Fatalf("stale owner heartbeat stats timeouts=%d dispatch=%d, want 0/0", st.HeartbeatTimeouts, st.HeartbeatCloseDispatch)
	}

	// timeout<=0 回退 5s：6s 未活动的已认证连接仍应超时。
	srv3 := covManualServer()
	srv3.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 0, AuthTimeoutSeconds: 100}
	srv3.config = srv3.cfg
	fallback := covNewClient(6120, nil, srv3)
	fallback.SetAuth(true)
	fallback.connState.SetLastSeenUnixNano(time.Now().Add(-6 * time.Second).UnixNano())
	srv3.clients.Insert(fallback.ID, fallback)
	if err := srv3.CheckHeartbeat(); err != nil {
		t.Fatalf("fallback timeout CheckHeartbeat: %v", err)
	}
	if srv3.Stats().HeartbeatTimeouts != 1 {
		t.Fatalf("fallback heartbeat timeouts = %d, want 1", srv3.Stats().HeartbeatTimeouts)
	}
	waitForCondition(t, time.Second, func() bool { return fallback.GetStatus() == CLOSED }, "fallback timeout client not closed")

	// cleanupClosedClients owner CompareAndDelete：同 ID 新注册连接不被旧清理删除。
	srv4 := covManualServer()
	closedOld := covNewClient(6130, nil, srv4)
	closedOld.rwMutex.Lock()
	testSetClientStatus(closedOld, CLOSED)
	closedOld.rwMutex.Unlock()
	srv4.clients.Insert(closedOld.ID, closedOld)
	closedOld.rwMutex.Lock()
	cleanupDone := make(chan struct{})
	go func() {
		srv4.cleanupClosedClients()
		close(cleanupDone)
	}()
	waitScanMuHeldLock(t, srv4.serverLock())
	newLive := covNewClient(closedOld.ID, nil, srv4)
	newLive.SetAuth(true)
	srv4.clients.Set(newLive.ID, newLive)
	closedOld.rwMutex.Unlock()
	select {
	case <-cleanupDone:
	case <-time.After(time.Second):
		t.Fatal("cleanupClosedClients did not finish")
	}
	if got, ok := srv4.clients.Get(closedOld.ID); !ok || got != newLive {
		t.Fatal("stale cleanup deleted re-registered client")
	}

	// triggerAsyncClose 返回是否由本次调用成功启动异步关闭。
	var nilTrigger *Client
	if nilTrigger.triggerAsyncClose() {
		t.Fatal("nil triggerAsyncClose should false")
	}
	tc := covNewClient(6140, nil, nil)
	if !tc.triggerAsyncClose() {
		t.Fatal("first triggerAsyncClose should true")
	}
	if tc.triggerAsyncClose() {
		t.Fatal("second triggerAsyncClose should false")
	}
	waitForCondition(t, time.Second, func() bool { return tc.GetStatus() == CLOSED }, "triggerAsyncClose client not closed")
}

func waitScanMuHeldLock(t *testing.T, mu *sync.RWMutex) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if mu.TryLock() {
			mu.Unlock()
			runtime.Gosched()
			continue
		}
		return
	}
	t.Fatal("server lock was not acquired")
}

// ==================== 公共字段 TOCTOU nil/零值兼容 ====================

func TestRound6ZeroValueSpacesNilSafe(t *testing.T) {
	zeroClient := &Client{}
	if zeroClient.GetSpace("x") != nil {
		t.Fatal("zero client space should be nil")
	}
	payload := []byte("x")
	if errs := zeroClient.SendAllSpace("x", 1, nil); len(errs) != 1 || !errors.Is(errs[0], ErrSpaceNotFound) {
		t.Fatalf("SendAllSpace nil spaces = %v", errs)
	}
	if errs := zeroClient.SendAllSpaceBytes("x", &payload); len(errs) != 1 || !errors.Is(errs[0], ErrSpaceNotFound) {
		t.Fatalf("SendAllSpaceBytes nil spaces = %v", errs)
	}
	if errs := zeroClient.SendAllSpaceText("x", &payload); len(errs) != 1 || !errors.Is(errs[0], ErrSpaceNotFound) {
		t.Fatalf("SendAllSpaceText nil spaces = %v", errs)
	}
	if err := zeroClient.SendClient("x", 1, 1, nil); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("SendClient nil spaces = %v", err)
	}
	exitClient := &Client{rwMutex: new(sync.RWMutex)}
	if err := exitClient.ExitSpace("x"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("ExitSpace nil spaces = %v", err)
	}

	var nilSrv *Server
	if nilSrv.GetSpace("x") != nil {
		t.Fatal("nil server space should be nil")
	}
	if _, err := nilSrv.LookupSpace("x"); err == nil {
		t.Fatal("nil server LookupSpace should error")
	}
	if _, err := (&Server{}).LookupSpace("x"); err == nil {
		t.Fatal("nil spaces LookupSpace should error")
	}
	if err := (&Server{}).ExitSpace("x", 1); err == nil {
		t.Fatal("nil spaces ExitSpace should error")
	}
	if errs := (&Server{}).SendAllSpace("x", 1, nil); len(errs) != 1 || !errors.Is(errs[0], ErrSpaceNotFound) {
		t.Fatalf("server SendAllSpace nil spaces = %v", errs)
	}
	if err := (&Server{}).SendClient("x", 1, 1, nil); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("server SendClient nil spaces = %v", err)
	}
	(&Server{}).clearSpaces()
	nilSrv.clearSpaces()
}
