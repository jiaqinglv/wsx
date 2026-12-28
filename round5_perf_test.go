package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestRound5CallbackScopeAndReentry(t *testing.T) {
	// nil scope 回退实时解析；非 nil scope 首次解析后缓存。
	var nilScope *callbackScope
	if nilScope.goroutineID() == 0 {
		t.Fatal("nil callbackScope should resolve current goroutine ID")
	}
	scope := &callbackScope{}
	gid := scope.goroutineID()
	if gid == 0 {
		t.Fatal("callbackScope goroutine ID should be non-zero")
	}
	if again := scope.goroutineID(); again != gid || scope.gid.Load() != gid {
		t.Fatalf("callbackScope should cache gid: first=%d again=%d cached=%d", gid, again, scope.gid.Load())
	}

	srv := covManualServer()
	// WithGID 路径同样登记回调 goroutine，回调内重入 Stop 返回 ErrStopFromCallback。
	var inside bool
	if err := srv.runServerCallbackWithGID("round5.withgid", gid, func() {
		inside = srv.inUserCallback()
	}); err != nil {
		t.Fatalf("runServerCallbackWithGID: %v", err)
	}
	if !inside {
		t.Fatal("cached gid callback should be tracked as user callback")
	}
	sentinel := errors.New("callback err")
	cbErr, panicErr := srv.runServerCallbackErrWithGID("round5.withgid.err", gid, func() error {
		return sentinel
	})
	if !errors.Is(cbErr, sentinel) || panicErr != nil {
		t.Fatalf("runServerCallbackErrWithGID err=%v panic=%v", cbErr, panicErr)
	}
	// 通用 wrapper 保留低频解析路径。
	cbErr, panicErr = srv.runServerCallbackErr("round5.legacy.err", func() error {
		return sentinel
	})
	if !errors.Is(cbErr, sentinel) || panicErr != nil {
		t.Fatalf("runServerCallbackErr err=%v panic=%v", cbErr, panicErr)
	}
	stopErrCh := make(chan error, 1)
	_ = srv.runServerCallbackWithGID("round5.stop", gid, func() {
		stopErrCh <- srv.Stop(context.Background())
	})
	select {
	case err := <-stopErrCh:
		if !errors.Is(err, ErrStopFromCallback) {
			t.Fatalf("reentrant Stop err = %v, want ErrStopFromCallback", err)
		}
	default:
		t.Fatal("reentrant Stop result missing")
	}
	waitForCondition(t, time.Second, func() bool {
		return goroutineSetEmpty(&srv.callbackGoroutines)
	}, "callback goroutine marker leaked")

	// Client WithGID wrapper：带 Server 时登记回调 goroutine，无 Server 时仍隔离 panic。
	client := covNewClient(5001, nil, srv)
	cbErr, panicErr = client.runCallbackErrWithGID("Client.round5", gid, func() error {
		if !srv.inUserCallback() {
			return errors.New("client callback not tracked")
		}
		return nil
	})
	if cbErr != nil || panicErr != nil {
		t.Fatalf("client runCallbackErrWithGID err=%v panic=%v", cbErr, panicErr)
	}
	if err := client.runCallbackWithGID("Client.round5.void", gid, func() {}); err != nil {
		t.Fatalf("client runCallbackWithGID: %v", err)
	}
	standalone := covNewClient(5002, nil, nil)
	cbErr, panicErr = standalone.runCallbackErr("Client.round5.standalone", func() error {
		return sentinel
	})
	if !errors.Is(cbErr, sentinel) || panicErr != nil {
		t.Fatalf("standalone runCallbackErr err=%v panic=%v", cbErr, panicErr)
	}
	if err := standalone.runCallbackWithGID("Client.round5.standalone.void", gid, func() {}); err != nil {
		t.Fatalf("standalone runCallbackWithGID: %v", err)
	}

	// notifyPeerClose 通用 wrapper 路径。
	closedCalls := 0
	closeClient := covNewClient(5003, nil, nil)
	closeClient.OnClose = func(*[]byte) error {
		closedCalls++
		return nil
	}
	closeClient.notifyPeerClose([]byte("bye"))
	if closedCalls != 1 {
		t.Fatalf("notifyPeerClose OnClose calls = %d, want 1", closedCalls)
	}

	// reportErrorWithGID nil server/err 防御分支与无 OnError 日志分支。
	var nilSrv *Server
	nilSrv.reportErrorWithGID(errors.New("nil"), gid)
	srv.reportErrorWithGID(nil, gid)
	logSrv := covManualServer()
	logSrv.reportErrorWithGID(errors.New("log only"), gid)
	reported := make(chan error, 1)
	cbSrv := covManualServer()
	cbSrv.OnError = func(err error) { reported <- err }
	cbSrv.reportErrorWithGID(sentinel, gid)
	select {
	case got := <-reported:
		if !errors.Is(got, sentinel) {
			t.Fatalf("reportErrorWithGID err = %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("reportErrorWithGID callback not invoked")
	}

	// 真实读协程多次消息回调复用同一缓存 scope，且回调内重入 Stop 被识别。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	readSrv := covManualServer()
	readSrv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 100, AuthTimeoutSeconds: 100}
	readSrv.config = readSrv.cfg
	rc := covNewClient(5004, cc, readSrv)
	rc.SetAuth(true)
	stopResults := make(chan error, 2)
	readSrv.OnTextMessage = func(_ *Client, _ string, _ *[]byte) error {
		stopResults <- readSrv.Stop(context.Background())
		return nil
	}
	recvDone := make(chan struct{})
	go func() {
		rc.reciveData()
		close(recvDone)
	}()
	for i := 0; i < 2; i++ {
		if err := sc.WriteMessage(websocket.TextMessage, []byte(`{"event_name":"evt"}`)); err != nil {
			t.Fatalf("write text %d: %v", i, err)
		}
		select {
		case err := <-stopResults:
			if !errors.Is(err, ErrStopFromCallback) {
				t.Fatalf("reciveData callback reentrant Stop err = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatalf("text callback %d not invoked", i)
		}
	}
	_ = sc.Close()
	select {
	case <-recvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData did not exit")
	}
	_ = rc.Close()
}

func TestRound5HeartbeatAtomicLastSeenStatsAndPing(t *testing.T) {
	// 原子 lastSeen 超时路径与 Stats 指标。
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 10}
	srv.config = srv.cfg
	timedOut := covNewClient(5101, nil, srv)
	timedOut.SetAuth(true)
	timedOut.updateHartBeat()
	timedOut.connState.SetLastSeenUnixNano(time.Now().Add(-5 * time.Second).UnixNano())
	// HeartbeatTime 保持新值，验证检查优先使用原子 lastSeen 而非旧锁字段。
	srv.clients.Insert(timedOut.ID, timedOut)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat atomic timeout: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return timedOut.getStatus() == CLOSED
	}, "atomic lastSeen timeout did not close client")
	st := srv.Stats()
	if st.HeartbeatScans == 0 || st.HeartbeatTimeouts == 0 || st.HeartbeatCloseDispatch == 0 {
		t.Fatalf("heartbeat stats missing: %+v", st)
	}
	if st.HeartbeatScanNanos < 0 {
		t.Fatalf("heartbeat scan nanos = %d", st.HeartbeatScanNanos)
	}

	// 活跃连接仅扫描不清理。
	srvLive := covManualServer()
	srvLive.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 100, AuthTimeoutSeconds: 100}
	srvLive.config = srvLive.cfg
	live := covNewClient(5102, nil, srvLive)
	live.SetAuth(true)
	live.updateHartBeat()
	srvLive.clients.Insert(live.ID, live)
	if err := srvLive.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if live.getStatus() == CLOSED {
		t.Fatal("live atomic lastSeen client closed unexpectedly")
	}
	if ast := srvLive.Stats(); ast.HeartbeatScans == 0 || ast.HeartbeatTimeouts != 0 {
		t.Fatalf("live heartbeat stats = %+v", ast)
	}

	// lastSeen=0 且 HeartbeatTimeRWMutex=nil 时回退 ConnectTime。
	srvNoMutex := covManualServer()
	srvNoMutex.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 10}
	srvNoMutex.config = srvNoMutex.cfg
	manual := &Client{ID: 5103, ConnectTime: time.Now().Add(-5 * time.Second), rwMutex: new(sync.RWMutex), WSServer: srvNoMutex, connState: testClientConnState(CONNECTED, true, false, "")}
	srvNoMutex.clients.Insert(manual.ID, manual)
	if err := srvNoMutex.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return manual.getStatus() == CLOSED
	}, "fallback ConnectTime timeout did not close client")

	// 未认证超时走认证超时并计入心跳超时统计。
	srvAuth := covManualServer()
	srvAuth.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 100, AuthTimeoutSeconds: 1}
	srvAuth.config = srvAuth.cfg
	unauth := covNewClient(5104, nil, srvAuth)
	testSetClientConnectTime(unauth, time.Now().Add(-5*time.Second))
	srvAuth.clients.Insert(unauth.ID, unauth)
	if err := srvAuth.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return unauth.getStatus() == CLOSED
	}, "unauthenticated auth timeout did not close client")
	if st := srvAuth.Stats(); st.HeartbeatTimeouts == 0 || st.HeartbeatCloseDispatch == 0 {
		t.Fatalf("auth timeout stats = %+v", st)
	}

	// 只发送控制帧 Ping 的真实连接应刷新原子 lastSeen 与 HeartbeatTime，且不被心跳误杀。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	pingSrv := covManualServer()
	pingSrv.cfg = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 10}
	pingSrv.config = pingSrv.cfg
	pc := covNewClient(5105, cc, pingSrv)
	pc.SetAuth(true)
	pingSrv.clients.Insert(pc.ID, pc)
	recvDone := make(chan struct{})
	go func() {
		pc.reciveData()
		close(recvDone)
	}()
	beforeHB := pc.GetHeartbeatTime()
	beforeSeen := pc.connState.LastSeenUnixNano()
	time.Sleep(2 * time.Millisecond)
	if err := sc.WriteControl(websocket.PingMessage, []byte("keepalive"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		if pc.connState.LastSeenUnixNano() <= beforeSeen {
			return false
		}
		afterHB := pc.GetHeartbeatTime()
		return afterHB.After(beforeHB)
	}, "control ping did not refresh both atomic lastSeen and HeartbeatTime")
	if err := pingSrv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if pc.getStatus() == CLOSED {
		t.Fatal("ping-only client closed by heartbeat")
	}
	_ = sc.Close()
	select {
	case <-recvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("ping reciveData did not exit")
	}
	_ = pc.Close()
}

func TestRound5StopClientConcurrencyAndStats(t *testing.T) {
	if got := (*Server)(nil).stopClientConcurrency(); got != defaultStopClientCloseConcurrency {
		t.Fatalf("nil server stop concurrency = %d, want default", got)
	}
	const concurrency = 3
	const clientsN = 7
	srv := covManualServer()
	srv.StopClientConcurrency = concurrency
	var active, maxActive atomic.Int32
	started := make(chan struct{}, clientsN)
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		started <- struct{}{}
		<-release
		active.Add(-1)
		return nil
	}
	for i := 0; i < clientsN; i++ {
		c := covNewClient(int64(5200+i), nil, srv)
		srv.clients.Insert(c.ID, c)
	}
	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop(context.Background()) }()
	for i := 0; i < concurrency; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d concurrent OnClosed started, want %d", i, concurrency)
		}
	}
	select {
	case <-started:
		t.Fatal("more OnClosed workers started than configured concurrency")
	case <-time.After(30 * time.Millisecond):
	}
	if got := maxActive.Load(); got != concurrency {
		t.Fatalf("max concurrent OnClosed = %d, want %d", got, concurrency)
	}
	close(release)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop with configured concurrency: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Stop with configured concurrency did not finish")
	}
	st := srv.Stats()
	if st.StopDurationNanos <= 0 || st.StopCloseDurationNanos <= 0 {
		t.Fatalf("stop timing stats missing: %+v", st)
	}
	if st.StopRemainingClients != 0 || st.ClosingClients != 0 {
		t.Fatalf("stop remaining stats = %+v", st)
	}

	// closeDone 为 nil 的已关闭客户端统计为完成（覆盖 clientCloseFinished 分支）。
	srvDone := covManualServer()
	doneClient := &Client{ID: 5299, rwMutex: new(sync.RWMutex), WSServer: srvDone, connState: testClientConnState(CLOSED, false, false, "")}
	srvDone.clients.Insert(doneClient.ID, doneClient)
	if err := srvDone.closeClients(context.Background()); err != nil {
		t.Fatalf("closeClients with closed client no closeDone: %v", err)
	}
	if st := srvDone.Stats(); st.StopRemainingClients != 0 || st.StopCloseDurationNanos <= 0 {
		t.Fatalf("closeClients stats = %+v", st)
	}
}

func TestRound5GlobalBudgetFastPathAndDisabled(t *testing.T) {
	srv := &Server{cfg: &WSConfig{MaxTotalQueuedBytes: 100, Addr: "x"}}
	if !srv.reserveGlobalQueuedBytes(80) {
		t.Fatal("reserve 80 failed")
	}
	srv.releaseGlobalQueuedBytes(30)
	if got := srv.GlobalQueuedBytes(); got != 50 {
		t.Fatalf("global queued after add release = %d, want 50", got)
	}
	// 超量释放不再“钳制 0”：保持原计数、递增异常计数，随后合法释放才归零。
	srv.releaseGlobalQueuedBytes(70)
	if got := srv.GlobalQueuedBytes(); got != 50 {
		t.Fatalf("global queued after over-release = %d, want 50", got)
	}
	if srv.metrics.Snapshot().BudgetAnomalies != 1 {
		t.Fatalf("over-release anomalies = %d, want 1", srv.metrics.Snapshot().BudgetAnomalies)
	}
	srv.releaseGlobalQueuedBytes(50)
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global queued after valid release = %d, want 0", got)
	}

	// 并发合法释放：每份预留恰好释放一次，最终账本归零且无异常。
	conc := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 1000}}
	if !conc.reserveGlobalQueuedBytes(100) {
		t.Fatal("concurrent reserve failed")
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			conc.releaseGlobalQueuedBytes(50)
		}()
	}
	close(start)
	wg.Wait()
	if got := conc.GlobalQueuedBytes(); got != 0 || conc.metrics.Snapshot().BudgetAnomalies != 0 {
		t.Fatalf("concurrent valid releases: queued=%d anomalies=%d", got, conc.metrics.Snapshot().BudgetAnomalies)
	}

	// 并发超量重复释放：仅一次成功，不下溢且不吞并其他合法预留。
	dup := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 1000}}
	if !dup.reserveGlobalQueuedBytes(100) {
		t.Fatal("duplicate reserve failed")
	}
	start = make(chan struct{})
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			dup.releaseGlobalQueuedBytes(80)
		}()
	}
	close(start)
	wg.Wait()
	if got := dup.GlobalQueuedBytes(); got != 20 || dup.metrics.Snapshot().BudgetAnomalies != 1 {
		t.Fatalf("concurrent over-release: queued=%d anomalies=%d, want 20/1", got, dup.metrics.Snapshot().BudgetAnomalies)
	}
	if !dup.reserveGlobalQueuedBytes(30) {
		t.Fatal("concurrent reserve after release should fit remaining capacity")
	}
	if got := dup.GlobalQueuedBytes(); got != 50 {
		t.Fatalf("reserve after partial release = %d, want 50", got)
	}
	dup.releaseGlobalQueuedBytes(50)
	if got := dup.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("final ledger = %d, want 0", got)
	}

	// 关闭全局预算时不执行原子记账。
	disabled := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 0}}
	if !disabled.reserveGlobalQueuedBytes(10) {
		t.Fatal("disabled budget reserve should succeed")
	}
	disabled.releaseGlobalQueuedBytes(5)
	if got := disabled.GlobalQueuedBytes(); got != 0 || disabled.metrics.Snapshot().BudgetAnomalies != 0 {
		t.Fatalf("disabled budget global queued = %d anomalies=%d", got, disabled.metrics.Snapshot().BudgetAnomalies)
	}

	// 本地配额释放：合法释放精确扣减，超量/重复释放不下溢并记录异常。
	local := covNewClient(5301, nil, nil)
	if !local.reserveQueuedBytes(30) {
		t.Fatal("reserve local 30 failed")
	}
	local.releaseLocalQueuedBytes(10)
	if got := local.localBudget.Used(); got != 20 {
		t.Fatalf("local queued after add release = %d, want 20", got)
	}
	local.releaseLocalQueuedBytes(50)
	if got := local.localBudget.Used(); got != 20 {
		t.Fatalf("local queued after over-release = %d, want 20", got)
	}
	if local.localBudget.Anomalies() != 1 {
		t.Fatalf("local over-release anomalies = %d, want 1", local.localBudget.Anomalies())
	}
	local.releaseLocalQueuedBytes(20)
	if got := local.localBudget.Used(); got != 0 {
		t.Fatalf("local queued after valid release = %d, want 0", got)
	}
	local.releaseLocalQueuedBytes(1)
	if got := local.localBudget.Used(); got != 0 || local.localBudget.Anomalies() != 2 {
		t.Fatalf("local duplicate release: queued=%d anomalies=%d", got, local.localBudget.Anomalies())
	}

	// 预算关闭时入队只记本地字节。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	noBudgetSrv := &Server{cfg: &WSConfig{Addr: "x", MaxTotalQueuedBytes: 0}, serverMutex: new(sync.RWMutex)}
	qc := NewWebSocketClient(5302, "queue", "/", PC_WEB, cc, noBudgetSrv)
	qc.sendOnce.Do(func() {})
	payload := []byte("0123456789ab")
	if err := qc.enqueueWithGuard(websocket.BinaryMessage, payload, false, nil, 0); err != nil {
		t.Fatalf("send with disabled global budget: %v", err)
	}
	if qc.localBudget.Used() != int64(len(payload)) || noBudgetSrv.GlobalQueuedBytes() != 0 {
		t.Fatalf("disabled budget queue bytes local=%d global=%d", qc.localBudget.Used(), noBudgetSrv.GlobalQueuedBytes())
	}
	qc.releaseRemainingQueuedMessages()
	if qc.localBudget.Used() != 0 {
		t.Fatalf("local queue bytes after release = %d", qc.localBudget.Used())
	}
}

func goroutineSetEmpty(gs *goroutineSet) bool {
	for i := range gs.shards {
		gs.shards[i].mu.Lock()
		n := len(gs.shards[i].ids)
		gs.shards[i].mu.Unlock()
		if n > 0 {
			return false
		}
	}
	return true
}

func TestGoroutineSetShardedConcurrentSafety(t *testing.T) {
	var gs goroutineSet
	if gs.add(0) != 0 || gs.contains(0) {
		t.Fatal("add(0) must be ignored")
	}
	if !goroutineSetEmpty(&gs) {
		t.Fatal("new goroutineSet should be empty")
	}
	gs.add(42)
	if goroutineSetEmpty(&gs) {
		t.Fatal("non-empty goroutineSet should report false")
	}
	gs.leave(42)
	// 覆盖嵌套计数与跨分片 ID。
	for _, id := range []uint64{1, 2, 65, 128, 1 << 20, (1 << 40) | 7} {
		gs.add(id)
		gs.add(id)
		if !gs.contains(id) {
			t.Fatalf("id %d should be contained", id)
		}
		gs.leave(id)
		if !gs.contains(id) {
			t.Fatalf("id %d should remain after nested leave", id)
		}
		gs.leave(id)
		if gs.contains(id) {
			t.Fatalf("id %d should be removed", id)
		}
	}
	// 并发 add/contains/leave 跨分片。
	const workers = 64
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		id := uint64(i+1) * 97
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				gs.add(id)
				_ = gs.contains(id)
				gs.leave(id)
			}
			if gs.contains(id) {
				t.Errorf("id %d leaked in goroutineSet", id)
			}
		}()
	}
	wg.Wait()
}
