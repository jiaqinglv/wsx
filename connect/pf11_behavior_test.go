package connect

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// pf11BehaviorQuery 以生产约定（持有 s.mu）查询 GID 关闭索引，供并发行为断言复用。
func pf11BehaviorQuery(s *WebSocketClientServer, gid uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasClientClosingByGIDLocked(gid)
}

// pf11BehaviorClients 返回当前公开 Clients 的集合快照。
func pf11BehaviorClients(s *WebSocketClientServer) map[*ClientConnect]struct{} {
	if s.RWMutex != nil {
		s.RWMutex.RLock()
		defer s.RWMutex.RUnlock()
	}
	out := make(map[*ClientConnect]struct{}, len(s.Clients))
	for _, c := range s.Clients {
		if c != nil {
			out[c] = struct{}{}
		}
	}
	return out
}

// pf11BehaviorRegister 模拟并发注册：在服务端锁域内追加客户端、重建索引并刷新签名。
func pf11BehaviorRegister(s *WebSocketClientServer, c *ClientConnect) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.RWMutex == nil {
		s.RWMutex = new(sync.RWMutex)
	}
	s.RWMutex.Lock()
	defer s.RWMutex.Unlock()
	s.Clients = append(s.Clients, c)
	s.rebuildClientIndexLocked()
	s.noteClientRegistrySignatureLocked()
}

func pf11BehaviorWait[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

// TestPF11BehaviorConcurrentNewClientConnectAndStop 覆盖真实网络注册与 Stop 并发：
// 注册成功后必须被 Stop 关闭并移除，与 Stop 竞态失败的注册返回 ErrClientClosed，停止后不可再注册。
func TestPF11BehaviorConcurrentNewClientConnectAndStop(t *testing.T) {
	ts := newTestWSServer(t, nil)
	s := &WebSocketClientServer{CloseTimeout: 2 * time.Second, CloseConcurrency: 4}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first, err := s.NewClientConnect(&ClientConfig{
		ID:            1,
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect first: %v", err)
	}

	const total = 8
	type registerResult struct {
		client *ClientConnect
		err    error
	}
	results := make(chan registerResult, total)
	start := make(chan struct{})
	for i := 1; i < total; i++ {
		i := i
		go func() {
			<-start
			c, err := s.NewClientConnect(&ClientConfig{
				ID:            int64(i + 1),
				ConnectUrl:    ts.wsURL,
				NoAuth:        true,
				HeartbeatTime: time.Hour,
			}, nil, nil)
			results <- registerResult{client: c, err: err}
		}()
	}
	stopRes := make(chan error, 1)
	go func() {
		<-start
		stopRes <- s.Stop(context.Background())
	}()
	close(start)

	accepted := []*ClientConnect{first}
	for i := 1; i < total; i++ {
		r := pf11BehaviorWait(t, results, "concurrent NewClientConnect did not return")
		if r.err != nil {
			if !errors.Is(r.err, ws.ErrClientClosed) {
				t.Fatalf("concurrent NewClientConnect err = %v, want ErrClientClosed", r.err)
			}
			continue
		}
		accepted = append(accepted, r.client)
	}
	if err := pf11BehaviorWait(t, stopRes, "Stop did not return"); err != nil {
		t.Fatalf("Stop err = %v", err)
	}

	if got := pf11BehaviorClients(s); len(got) != 0 {
		t.Fatalf("clients remained after Stop: %d", len(got))
	}
	for _, c := range accepted {
		if c == nil {
			continue
		}
		if c.ownerServer.Load() != nil {
			t.Fatal("ownerServer remained bound after Stop")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("client status = %v, want CLOSED", status)
		}
	}
	s.mu.Lock()
	stopped, shutdown, stopping := s.stopped, s.shutdown, s.stopping
	s.mu.Unlock()
	if !stopped || shutdown || stopping {
		t.Fatalf("Stop state not converged: stopped=%v shutdown=%v stopping=%v", stopped, shutdown, stopping)
	}
	if _, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("NewClientConnect after Stop err = %v, want ErrClientClosed", err)
	}
}

// TestPF11BehaviorConcurrentRegistryMutationAndGIDStress 覆盖并发注册、移除、外部直接修改公开
// Clients、签名变化与索引重建交错：结束后集合精确、无陈旧 GID 命中、剩余成员 owner/index 自洽。
func TestPF11BehaviorConcurrentRegistryMutationAndGIDStress(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	const registryN, removableN, addedN = 8, 4, 4
	base := make([]*ClientConnect, registryN)
	for i := range base {
		base[i] = connectCovManualClient()
	}
	removable := make([]*ClientConnect, removableN)
	for i := range removable {
		removable[i] = connectCovManualClient()
	}
	added := make([]*ClientConnect, addedN)
	for i := range added {
		added[i] = connectCovManualClient()
	}
	s.Clients = append(append([]*ClientConnect(nil), base...), removable...)
	if got := s.snapshotClients(); len(got) != registryN+removableN {
		t.Fatalf("initial snapshot len = %d, want %d", len(got), registryN+removableN)
	}
	// 部分客户端预先绑定 owner，其余保持 nil 以覆盖回退扫描校正 owner 的分支。
	s.claimClientOwner(base[0])

	all := append(append(append([]*ClientConnect(nil), base...), removable...), added...)
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				c := all[(w+i)%len(all)]
				gid := uint64(1 + (w+i)%5) // GID 复用
				c.storeClosingGID(gid)
				_ = pf11BehaviorQuery(s, gid)
				c.clearClosingGID(gid)
				_ = pf11BehaviorQuery(s, gid)
			}
		}()
	}
	// 外部直接交换首尾元素，触发签名变化与惰性重建；仅原地修改不复活已移除项。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 80; i++ {
			s.RWMutex.Lock()
			n := len(s.Clients)
			if n >= 2 {
				s.Clients[0], s.Clients[n-1] = s.Clients[n-1], s.Clients[0]
			}
			s.RWMutex.Unlock()
		}
	}()
	// 并发注册新客户端。
	for _, c := range added {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			pf11BehaviorRegister(s, c)
		}()
	}
	// 并发重建/快照路径。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_ = s.snapshotClients()
		}
	}()
	// 并发移除部分客户端。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, c := range removable {
			s.removeClient(c)
		}
	}()
	wg.Wait()

	got := pf11BehaviorClients(s)
	if len(got) != registryN+addedN {
		t.Fatalf("final clients len = %d, want %d", len(got), registryN+addedN)
	}
	for _, c := range base {
		if _, ok := got[c]; !ok {
			t.Fatal("base client missing from final registry")
		}
	}
	for _, c := range added {
		if _, ok := got[c]; !ok {
			t.Fatal("added client missing from final registry")
		}
	}
	for _, c := range removable {
		if _, ok := got[c]; ok {
			t.Fatal("removed client resurrected in final registry")
		}
	}

	// 清理所有客户端临时 GID，旧 GID 不应再命中（陈旧候选被清理）。
	for _, c := range all {
		if gid := c.closingGID.Load(); gid != 0 {
			c.clearClosingGID(gid)
		}
	}
	for gid := uint64(1); gid <= 5; gid++ {
		if pf11BehaviorQuery(s, gid) {
			t.Fatalf("stale gid %d still matched after cleanup", gid)
		}
	}
	// 剩余成员设置唯一 GID 后应命中并归属本 Server；被移除成员设置 GID 也不得命中。
	for i, c := range base {
		gid := uint64(5000 + i)
		c.storeClosingGID(gid)
		if !pf11BehaviorQuery(s, gid) {
			t.Fatalf("base[%d] gid %d did not match", i, gid)
		}
		if c.ownerServer.Load() != s {
			t.Fatalf("base[%d] owner was not corrected to server", i)
		}
	}
	for i, c := range added {
		gid := uint64(6000 + i)
		c.storeClosingGID(gid)
		if !pf11BehaviorQuery(s, gid) {
			t.Fatalf("added[%d] gid %d did not match", i, gid)
		}
		if c.ownerServer.Load() != s {
			t.Fatalf("added[%d] owner was not corrected to server", i)
		}
	}
	for i, c := range removable {
		gid := uint64(7000 + i)
		c.closingGID.Store(gid)
		if pf11BehaviorQuery(s, gid) {
			t.Fatalf("removed[%d] gid %d must not match", i, gid)
		}
		if c.ownerServer.Load() != nil {
			t.Fatalf("removed[%d] owner must remain nil", i)
		}
	}
}

// TestPF11BehaviorSharedClientReentrantStopBothServers 覆盖同一客户端共享到多个 Server 时，
// 外部 Close 的 OnClose 内重入两个 Server 的 Stop 均立即返回重入错误，且后续清理陈旧候选。
func TestPF11BehaviorSharedClientReentrantStopBothServers(t *testing.T) {
	s1 := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseTimeout: time.Second}
	s2 := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseTimeout: time.Second}
	c := connectCovManualClient()
	s1.Clients = []*ClientConnect{c}
	s2.Clients = []*ClientConnect{c}
	_ = s1.snapshotClients()
	_ = s2.snapshotClients()
	c.ownerServer.Store(s1)

	inner := make(chan [2]error, 1)
	var closingGID atomic.Uint64
	c.SetOnClose(func(int64, string) error {
		closingGID.Store(c.closingGID.Load())
		e1 := s1.Stop(context.Background())
		e2 := s2.Stop(context.Background())
		inner <- [2]error{e1, e2}
		return nil
	})
	closeRes := make(chan error, 1)
	go func() { closeRes <- c.Close() }()
	if err := pf11BehaviorWait(t, closeRes, "Close blocked on reentrant Stop"); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	errs := pf11BehaviorWait(t, inner, "OnClose reentrant Stop did not run")
	for i, err := range errs {
		if !errors.Is(err, ErrStopFromClientCloseCallback) {
			t.Fatalf("server %d reentrant Stop err = %v, want ErrStopFromClientCloseCallback", i+1, err)
		}
	}
	for i, s := range []*WebSocketClientServer{s1, s2} {
		s.mu.Lock()
		shutdown, stopping := s.shutdown, s.stopping
		s.mu.Unlock()
		if shutdown || stopping {
			t.Fatalf("server %d state changed by reentrant Stop: shutdown=%v stopping=%v", i+1, shutdown, stopping)
		}
	}
	gid := closingGID.Load()
	if gid == 0 {
		t.Fatal("closing GID not captured inside OnClose")
	}
	if pf11BehaviorQuery(s1, gid) || pf11BehaviorQuery(s2, gid) {
		t.Fatal("stale closing gid matched after client close")
	}
	s2.closingGIDMu.Lock()
	_, stale := s2.closingGIDByClient[c]
	s2.closingGIDMu.Unlock()
	if stale {
		t.Fatal("stale closing candidate not cleaned from second server index")
	}
	if c.ownerServer.Load() != s1 {
		t.Fatal("shared client owner should remain on original server")
	}
}

// TestPF11BehaviorReentrantStopInServerCloseCallback 覆盖 Stop 关闭 worker 内 OnClose 回调
// 重入 Stop：应识别 close worker 立即返回 nil，不死锁且 Stop 正常收敛。
func TestPF11BehaviorReentrantStopInServerCloseCallback(t *testing.T) {
	ts := newTestWSServer(t, nil)
	s := &WebSocketClientServer{CloseTimeout: 2 * time.Second}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	c, err := s.NewClientConnect(&ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	inner := make(chan error, 1)
	c.SetOnClose(func(int64, string) error {
		inner <- s.Stop(context.Background())
		return nil
	})
	stopRes := make(chan error, 1)
	go func() { stopRes <- s.Stop(context.Background()) }()
	if err := pf11BehaviorWait(t, stopRes, "outer Stop did not return"); err != nil {
		t.Fatalf("outer Stop err = %v", err)
	}
	if err := pf11BehaviorWait(t, inner, "reentrant Stop in close worker did not return"); err != nil {
		t.Fatalf("reentrant Stop in close worker err = %v, want nil", err)
	}
	if got := pf11BehaviorClients(s); len(got) != 0 {
		t.Fatalf("clients remain after Stop: %d", len(got))
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("ownerServer not cleared after Stop")
	}
	s.mu.Lock()
	stopped, shutdown := s.stopped, s.shutdown
	s.mu.Unlock()
	if !stopped || shutdown {
		t.Fatalf("Stop not converged: stopped=%v shutdown=%v", stopped, shutdown)
	}
}

// TestPF11BehaviorGIDReuseStaleCandidateCleanupConcurrent 覆盖共享客户端在非 owner Server
// 留下的陈旧候选与另一客户端复用同一 GID 时的并发查询清理行为。
func TestPF11BehaviorGIDReuseStaleCandidateCleanupConcurrent(t *testing.T) {
	s1 := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	s2 := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c := connectCovManualClient()
	d := connectCovManualClient()
	s1.Clients = []*ClientConnect{c}
	s2.Clients = []*ClientConnect{c, d}
	_ = s1.snapshotClients()
	_ = s2.snapshotClients()
	c.ownerServer.Store(s1)
	d.ownerServer.Store(s2)

	const gid = uint64(7)
	c.storeClosingGID(gid)
	if !pf11BehaviorQuery(s2, gid) {
		t.Fatal("shared server should match shared client closing gid via fallback")
	}
	// 清除 owner 侧索引，非 owner Server s2 中留下陈旧候选（closingGID 已为 0）。
	c.clearClosingGID(gid)
	d.storeClosingGID(gid)

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if !pf11BehaviorQuery(s2, gid) {
					t.Errorf("s2 gid %d missing valid client during stale cleanup (worker %d iter %d)", gid, w, i)
					return
				}
				if pf11BehaviorQuery(s1, gid) {
					t.Errorf("s1 gid %d should not match after clear (worker %d iter %d)", gid, w, i)
					return
				}
			}
		}()
	}
	wg.Wait()

	s2.closingGIDMu.Lock()
	_, stale := s2.closingGIDByClient[c]
	s2.closingGIDMu.Unlock()
	if stale {
		t.Fatal("stale candidate c not cleaned from s2 while gid reused by d")
	}
	if !pf11BehaviorQuery(s2, gid) {
		t.Fatal("reused gid should still match valid client d")
	}
	// 清除 d 后旧 GID 不再命中；再由 c 在 owner Server 复用同一 GID，共享 Server 回退仍可命中。
	d.clearClosingGID(gid)
	if pf11BehaviorQuery(s2, gid) {
		t.Fatal("cleared reused gid should not match")
	}
	c.storeClosingGID(gid)
	if !pf11BehaviorQuery(s1, gid) || !pf11BehaviorQuery(s2, gid) {
		t.Fatal("reused gid should match on owner and shared servers")
	}
	c.clearClosingGID(gid)
}

// TestPF11BehaviorStopCancelPendingRetryAndLifecycle 覆盖 Stop 被 ctx 取消时保留 pending、
// 期间 Start/NewClientConnect 被拒绝，释放关闭回调后重试 Stop 收敛并恢复 Start。
func TestPF11BehaviorStopCancelPendingRetryAndLifecycle(t *testing.T) {
	ts := newTestWSServer(t, nil)
	s := &WebSocketClientServer{CloseTimeout: 2 * time.Second, CloseConcurrency: 2}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	c, err := s.NewClientConnect(&ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	c.SetOnClose(func(int64, string) error {
		close(closeEntered)
		<-releaseClose
		return nil
	})

	stopCtx, cancelStop := context.WithCancel(context.Background())
	defer cancelStop()
	stopRes := make(chan error, 1)
	go func() { stopRes <- s.Stop(stopCtx) }()
	pf11BehaviorWait(t, closeEntered, "client OnClose not entered during Stop")

	if _, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("NewClientConnect during Stop err = %v, want ErrClientClosed", err)
	}
	if err := s.Start(context.Background()); !errors.Is(err, ws.ErrServerClosed) {
		t.Fatalf("Start during Stop err = %v, want ErrServerClosed", err)
	}
	cancelStop()
	if err := pf11BehaviorWait(t, stopRes, "Stop did not return after ctx cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Stop err = %v, want context.Canceled", err)
	}
	// 未完成停止（shutdown=true）期间仍拒绝 Start/注册。
	s.mu.Lock()
	shutdown := s.shutdown
	s.mu.Unlock()
	if !shutdown {
		t.Fatal("shutdown should remain true while pending client not closed")
	}
	if err := s.Start(context.Background()); !errors.Is(err, ws.ErrServerClosed) {
		t.Fatalf("Start while shutdown err = %v, want ErrServerClosed", err)
	}
	if _, err := s.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("NewClientConnect while shutdown err = %v, want ErrClientClosed", err)
	}

	close(releaseClose)
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop err = %v", err)
	}
	if got := pf11BehaviorClients(s); len(got) != 0 {
		t.Fatalf("clients remain after retry Stop: %d", len(got))
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("ownerServer not cleared after retry Stop")
	}
	if _, status := c.getConn(); status != ws.CLOSED {
		t.Fatalf("client status = %v, want CLOSED", status)
	}
	s.mu.Lock()
	stopped, shutdown, pending := s.stopped, s.shutdown, len(s.pendingClients)
	s.mu.Unlock()
	if !stopped || shutdown || pending != 0 {
		t.Fatalf("retry Stop not converged: stopped=%v shutdown=%v pending=%d", stopped, shutdown, pending)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start after converged Stop err = %v", err)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after restart err = %v", err)
	}
}

// TestPF11BehaviorStopAggregatesCloseErrorAndRetries 覆盖关闭回调错误聚合、重复 Stop 返回相同
// 固化错误以及 Start/Stop 生命周期重置错误语义。
func TestPF11BehaviorStopAggregatesCloseErrorAndRetries(t *testing.T) {
	ts := newTestWSServer(t, nil)
	s := &WebSocketClientServer{CloseTimeout: 2 * time.Second}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	c, err := s.NewClientConnect(&ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	sentinel := errors.New("pf11 close callback failure")
	c.SetOnClose(func(int64, string) error { return sentinel })
	if err := s.Stop(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("Stop err = %v, want sentinel close error", err)
	}
	if err := s.Stop(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("second Stop err = %v, want stored sentinel error", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start after Stop: %v", err)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after Start reset err = %v, want nil", err)
	}
}

// TestPF11BehaviorRegistrySignatureAndRemoveBoundaries 覆盖公开 Clients 外部修改后的
// removeClient/snapshotClients 行为边界与 Stop 后注册拒绝。
func TestPF11BehaviorRegistrySignatureAndRemoveBoundaries(t *testing.T) {
	var nilServer *WebSocketClientServer
	nilServer.removeClient(nil)
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseTimeout: 2 * time.Second}
	s.removeClient(nil)
	missing := connectCovManualClient()
	s.removeClient(missing)

	a := connectCovManualClient()
	b := connectCovManualClient()
	c := connectCovManualClient()
	d := connectCovManualClient()
	s.Clients = []*ClientConnect{a, b, c}
	if got := s.snapshotClients(); len(got) != 3 {
		t.Fatalf("initial snapshot len = %d, want 3", len(got))
	}
	for _, cl := range []*ClientConnect{a, b, c} {
		s.claimClientOwner(cl)
	}
	// 仅替换中间元素（len/cap/first/last 不变）：旧签名不触发重建，但仍须正确移除新元素。
	s.RWMutex.Lock()
	s.Clients[1] = d
	s.RWMutex.Unlock()
	s.removeClient(b) // b 已不在 Clients 中，不应移除 d/a/c
	got := pf11BehaviorClients(s)
	if len(got) != 3 {
		t.Fatalf("clients after removing missing b len = %d, want 3", len(got))
	}
	if _, ok := got[d]; !ok {
		t.Fatal("replacement client d was removed by missing remove")
	}
	if b.ownerServer.Load() != nil {
		t.Fatal("removeClient missing client should clear its owner binding")
	}
	if a.ownerServer.Load() != s || c.ownerServer.Load() != s {
		t.Fatal("unrelated clients owner changed")
	}
	s.removeClient(d)
	got = pf11BehaviorClients(s)
	if len(got) != 2 {
		t.Fatalf("clients after removing replacement d len = %d, want 2", len(got))
	}
	if _, ok := got[a]; !ok {
		t.Fatal("client a missing after removing d")
	}
	if _, ok := got[c]; !ok {
		t.Fatal("client c missing after removing d")
	}
	if d.ownerServer.Load() != nil {
		t.Fatal("removed replacement d owner not cleared")
	}

	// 公开 Clients 含 nil 占位时快照清理占位并保持有效客户端。
	s.RWMutex.Lock()
	s.Clients = append(s.Clients, nil)
	s.RWMutex.Unlock()
	snap := s.snapshotClients()
	if len(snap) != 2 {
		t.Fatalf("snapshot with nil len = %d, want 2", len(snap))
	}
	// 仅剩 nil 占位时快照清空 Clients，Stop 无客户端直接收敛。
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{nil}
	s.RWMutex.Unlock()
	if snap := s.snapshotClients(); len(snap) != 0 {
		t.Fatalf("all-nil snapshot len = %d, want 0", len(snap))
	}
	if got := pf11BehaviorClients(s); len(got) != 0 {
		t.Fatalf("all-nil clients not cleared: %d", len(got))
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop with no clients err = %v", err)
	}
	if _, err := s.NewClientConnect(&ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("NewClientConnect after Stop err = %v, want ErrClientClosed", err)
	}
	if err := nilServer.Start(context.Background()); err != nil {
		t.Fatalf("nil server Start err = %v", err)
	}
	if err := nilServer.Stop(context.Background()); err != nil {
		t.Fatalf("nil server Stop err = %v", err)
	}
}

// pf11BehaviorDeadlineConn 在首次写时阻塞至写 deadline 到期并返回超时错误，模拟真实 socket
// 写超时失败路径；后续写入直通底层真实连接。
type pf11BehaviorDeadlineConn struct {
	net.Conn
	block    atomic.Bool
	entered  chan struct{}
	mu       sync.Mutex
	deadline time.Time
}

func (c *pf11BehaviorDeadlineConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *pf11BehaviorDeadlineConn) Write(p []byte) (int, error) {
	if c.block.CompareAndSwap(true, false) {
		select {
		case c.entered <- struct{}{}:
		default:
		}
		c.mu.Lock()
		deadline := c.deadline
		c.mu.Unlock()
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			<-timer.C
		}
		return 0, os.ErrDeadlineExceeded
	}
	return c.Conn.Write(p)
}

// TestPF11BehaviorWriteDeadlineTimeoutThenRecovery 补充 pf03 deadline 缺口：真实 socket 上
// 首次写按 deadline 超时失败后，同连接后续写快速失败且 Close 正常收敛，新连接可正常发送。
func TestPF11BehaviorWriteDeadlineTimeoutThenRecovery(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	var wrapper *pf11BehaviorDeadlineConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wrapper = &pf11BehaviorDeadlineConn{
				Conn:    raw,
				entered: make(chan struct{}, 1),
			}
			return wrapper, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    25 * time.Millisecond,
		ProtocolVersion: "v1",
		Dialer:          dialer,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	if accepted := pf11BehaviorWait(t, ts.newConn, "server conn not ready"); accepted != nil {
		defer accepted.Close()
	}
	wrapper.block.Store(true)
	payload := []byte("deadline-timeout")
	if err := c.SendBytes(&payload); err == nil {
		t.Fatal("SendBytes should fail when underlying write deadline expires")
	}
	select {
	case <-wrapper.entered:
	default:
		t.Fatal("blocking write wrapper was not entered")
	}
	start := time.Now()
	if err := c.SendBytes(&payload); err == nil {
		t.Fatal("subsequent SendBytes after fatal write timeout should fail")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("subsequent failed SendBytes took %v, want fast failure", elapsed)
	}
	closeRes := make(chan error, 1)
	go func() { closeRes <- c.Close() }()
	if err := pf11BehaviorWait(t, closeRes, "Close after write timeout did not return"); err != nil {
		t.Fatalf("Close err = %v", err)
	}

	// 新连接恢复正常写与发送。
	c2, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
	}, nil)
	if err != nil {
		t.Fatalf("recovery dial failed: %v", err)
	}
	defer c2.Close()
	defer pf11BehaviorWait(t, ts.newConn, "recovery server conn not ready").Close()
	payload2 := []byte("recovered")
	if err := c2.SendBytes(&payload2); err != nil {
		t.Fatalf("recovery SendBytes failed: %v", err)
	}
	frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
	if err != nil || string(frames[0]) != "recovered" {
		t.Fatalf("recovery frames=%q err=%v", frames, err)
	}
}
