package connect

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// TestH2ExternalClientsScenarioAReentrantStop 覆盖公开 Clients 直接赋值且 owner 缺失的兼容路径：
// 签名已记录后客户端关闭（未走 NewClientConnect/bindCloseCallback），OnClose 内重入 Stop
// 必须立即返回 ErrStopFromClientCloseCallback，不能自等待到 CloseTimeout，并校正 owner/索引。
func TestH2ExternalClientsScenarioAReentrantStop(t *testing.T) {
	c := connectCovManualClient()
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseTimeout: time.Second}
	s.Clients = []*ClientConnect{c}
	// 记录当前 Clients 签名（c 尚未关闭，索引为空），复现“签名已记录后关闭”的假阴性前提。
	if s.hasClientClosingByGIDLocked(1) {
		t.Fatal("non-closing client should not match gid")
	}
	innerErr := make(chan error, 1)
	c.OnClose = func(int64, string) error {
		innerErr <- s.Stop(context.Background())
		return nil
	}
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("client Close err = %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("reentrant Stop waited %v, close timeout=%v (self-wait regression)", elapsed, s.CloseTimeout)
	}
	select {
	case err := <-innerErr:
		if !errors.Is(err, ErrStopFromClientCloseCallback) {
			t.Fatalf("reentrant Stop err = %v, want ErrStopFromClientCloseCallback", err)
		}
	default:
		t.Fatal("reentrant Stop not invoked")
	}
	if c.ownerServer.Load() != s {
		t.Fatal("fallback scan did not correct missing ownerServer")
	}
	s.mu.Lock()
	if s.shutdown || s.stopping {
		s.mu.Unlock()
		t.Fatal("reentrant Stop early return should not mark shutdown/stopping")
	}
	s.mu.Unlock()
	// Stop 重试：外部 Close 完成后后续 Stop 正常收敛并移除客户端。
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("subsequent Stop err = %v", err)
	}
	s.mu.Lock()
	stopped, shutdown := s.stopped, s.shutdown
	s.mu.Unlock()
	if !stopped || shutdown {
		t.Fatalf("Stop did not converge: stopped=%v shutdown=%v", stopped, shutdown)
	}
}

// TestH2ExternalRemovalScenarioBNoFalsePositive 覆盖正常客户端被外部从 Clients 移除且签名已刷新后
// owner 仍残留：关闭时 storeClosingGID 会重新入索引，但查询必须过滤非当前 Clients 成员，
// OnClose 内 Stop 应正常停止而非误判为重入。
func TestH2ExternalRemovalScenarioBNoFalsePositive(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var s WebSocketClientServer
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
	serverConn := <-ts.newConn
	defer serverConn.Close()
	if c.ownerServer.Load() != &s {
		t.Fatal("expected ownerServer bound by NewClientConnect")
	}
	// 外部直接移除客户端并刷新签名。
	s.RWMutex.Lock()
	s.Clients = nil
	s.RWMutex.Unlock()
	if s.hasClientClosingByGIDLocked(1) {
		t.Fatal("removed client should not match")
	}
	innerErr := make(chan error, 1)
	c.OnClose = func(int64, string) error {
		innerErr <- s.Stop(context.Background())
		return nil
	}
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Stop in OnClose waited %v (false positive self-wait)", elapsed)
	}
	select {
	case err := <-innerErr:
		if err != nil {
			t.Fatalf("Stop from removed client OnClose err = %v, want nil", err)
		}
	default:
		t.Fatal("Stop in OnClose not invoked")
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("stale ownerServer should be cleared after filtering non-member client")
	}
	s.mu.Lock()
	stopped, shutdown := s.stopped, s.shutdown
	s.mu.Unlock()
	if !stopped || shutdown {
		t.Fatalf("Stop from OnClose did not converge: stopped=%v shutdown=%v", stopped, shutdown)
	}
}

// TestH2ExternalMiddleElementReplacement 覆盖 len/cap/first/last 签名不变但中间元素被替换：
// 陈旧索引候选不能造成假阳性（并清理 owner），替换后的新成员可通过回退扫描命中并校正 owner。
func TestH2ExternalMiddleElementReplacement(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	cA := connectCovManualClient()
	cB := connectCovManualClient()
	cC := connectCovManualClient()
	cD := connectCovManualClient()
	s.Clients = []*ClientConnect{cA, cB, cC}
	if s.hasClientClosingByGIDLocked(1) {
		t.Fatal("empty registry should not match")
	}
	cB.ownerServer.Store(s)
	cB.closingGID.Store(77)
	s.syncClientClosingGID(cB)
	if !s.hasClientClosingByGIDLocked(77) {
		t.Fatal("indexed middle client should match before replacement")
	}
	// 仅替换中间元素：len/cap/first/last 均不变，签名不会触发重建。
	s.Clients[1] = cD
	if s.hasClientClosingByGIDLocked(77) {
		t.Fatal("replaced-out middle client must not cause false positive")
	}
	if cB.ownerServer.Load() != nil {
		t.Fatal("stale owner of replaced-out client should be cleared")
	}
	cD.closingGID.Store(88)
	if !s.hasClientClosingByGIDLocked(88) {
		t.Fatal("replacement client should match via fallback scan")
	}
	if cD.ownerServer.Load() != s {
		t.Fatal("replacement client owner should be corrected")
	}
}

// TestH2ClosingGIDReuseAndStaleCandidates 覆盖 GID 复用、客户端迁移 GID 与索引条目错配清理。
func TestH2ClosingGIDReuseAndStaleCandidates(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c1 := connectCovManualClient()
	c2 := connectCovManualClient()
	s.Clients = []*ClientConnect{c1, c2}
	c1.ownerServer.Store(s)
	c2.ownerServer.Store(s)

	c1.closingGID.Store(9)
	s.syncClientClosingGID(c1)
	c2.closingGID.Store(9)
	s.syncClientClosingGID(c2)
	if !s.hasClientClosingByGIDLocked(9) {
		t.Fatal("shared gid should match")
	}
	// 同一 GID 下一个清除后仍命中另一个；全部清除后不再命中。
	c1.clearClosingGID(9)
	if !s.hasClientClosingByGIDLocked(9) {
		t.Fatal("gid should still match remaining client")
	}
	c2.clearClosingGID(9)
	if s.hasClientClosingByGIDLocked(9) {
		t.Fatal("cleared gid should not match")
	}
	// GID 复用：同一客户端迁移到新 GID 时旧索引移除、新索引生效。
	c1.closingGID.Store(9)
	s.syncClientClosingGID(c1)
	c1.closingGID.Store(15)
	s.syncClientClosingGID(c1)
	if s.hasClientClosingByGIDLocked(9) {
		t.Fatal("old gid should not match after client migrated")
	}
	if !s.hasClientClosingByGIDLocked(15) {
		t.Fatal("new gid should match after migration")
	}

	// 索引状态不一致：byClient 映射到已迁移 GID 时，从旧 GID 集合安全移除残留指针且不误删新映射。
	shC1 := s.closingGIDShardForClient(c1)
	shC2 := s.closingGIDShardForClient(c2)
	s.closingGIDMu.Lock()
	shC2.mu.Lock()
	if shC2.byGID == nil {
		shC2.byGID = make(map[uint64]map[*ClientConnect]struct{})
	}
	if shC2.byGID[15] == nil {
		shC2.byGID[15] = make(map[*ClientConnect]struct{})
	}
	shC2.byGID[15][c2] = struct{}{}
	if shC2.byClient == nil {
		shC2.byClient = make(map[*ClientConnect]uint64)
	}
	shC2.byClient[c2] = 21
	shC2.mu.Unlock()
	s.dropClosingGIDCandidateLocked(c2, 15)
	s.dropClosingGIDCandidateLocked(c2, 15) // 再次移除同 gid 的空集合分支
	s.dropClosingGIDCandidateLocked(c2, 21)
	s.dropClosingGIDCandidateLocked(nil, 21)
	s.closingGIDMu.Unlock()
	if !s.hasClientClosingByGIDLocked(15) {
		t.Fatal("valid gid entry should survive stale candidate cleanup")
	}

	// 覆盖 clientInRegistryLocked nil 分支与无映射残留集合清理分支。
	if s.clientInRegistryLocked(nil) {
		t.Fatal("nil client should not be in registry")
	}
	s.closingGIDMu.Lock()
	shC1.mu.Lock()
	if shC1.byClient != nil {
		delete(shC1.byClient, c1)
	}
	if shC1.byGID == nil {
		shC1.byGID = make(map[uint64]map[*ClientConnect]struct{})
	}
	shC1.byGID[15] = map[*ClientConnect]struct{}{nil: {}, c1: {}}
	shC1.mu.Unlock()
	shC2.mu.Lock()
	delete(shC2.byClient, c2)
	shC2.mu.Unlock()
	s.dropClosingGIDCandidateLocked(nil, 15)
	s.dropClosingGIDCandidateLocked(c2, 15)
	shC1.mu.Lock()
	shC1.byGID[15] = map[*ClientConnect]struct{}{c1: {}}
	shC1.mu.Unlock()
	s.closingGIDMu.Unlock()
	if !s.hasClientClosingByGIDLocked(15) {
		t.Fatal("remaining valid entry should survive orphan cleanup")
	}
	// 空集合清理分支与 nil 参数防御分支。
	s.closingGIDMu.Lock()
	shC2.mu.Lock()
	if shC2.byGID == nil {
		shC2.byGID = make(map[uint64]map[*ClientConnect]struct{})
	}
	shC2.byGID[15] = map[*ClientConnect]struct{}{c2: {}}
	delete(shC2.byClient, c2)
	shC2.mu.Unlock()
	s.dropClosingGIDCandidateLocked(c2, 15)
	shC2.mu.Lock()
	_, exists := shC2.byGID[15]
	shC2.mu.Unlock()
	s.indexClosingGIDLocked(nil, 1)
	s.indexClosingGIDLocked(c1, 0)
	s.closingGIDMu.Unlock()
	if exists {
		t.Fatal("empty gid set should be removed")
	}
	var nilServer *WebSocketClientServer
	if nilServer.claimClientOwner(c1) || (&WebSocketClientServer{}).claimClientOwner(nil) {
		t.Fatal("nil server/client claim should return false")
	}
}

// TestH2SharedClientAcrossServersOwnership 覆盖同一客户端出现在多个 Server 的 Clients 中：
// 不抢占其他 Server 的 owner；removeClient 只清理本 Server 索引与归属；另一 Server 仍可回退扫描。
func TestH2SharedClientAcrossServersOwnership(t *testing.T) {
	s1 := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	s2 := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c := connectCovManualClient()
	s1.Clients = []*ClientConnect{c}
	s2.Clients = []*ClientConnect{c}
	c.ownerServer.Store(s1)
	c.closingGID.Store(33)
	s1.syncClientClosingGID(c)
	if !s1.hasClientClosingByGIDLocked(33) {
		t.Fatal("owner server should match via index")
	}
	if !s2.hasClientClosingByGIDLocked(33) {
		t.Fatal("shared server should match via fallback scan")
	}
	if c.ownerServer.Load() != s1 {
		t.Fatal("shared server must not steal existing owner")
	}
	// s2 移除客户端：不得清除 s1 的 owner 或破坏 s1 索引。
	s2.removeClient(c)
	if c.ownerServer.Load() != s1 {
		t.Fatal("removeClient on non-owner server must not clear owner")
	}
	if !s1.hasClientClosingByGIDLocked(33) {
		t.Fatal("non-owner remove broke owner server index")
	}
	// 重新放回 s2 并从 s1 移除：s1 清理归属，s2 仍维持跟踪并接管空 owner。
	s2.Clients = []*ClientConnect{c}
	s1.removeClient(c)
	if c.ownerServer.Load() != nil {
		t.Fatal("owner server remove should clear owner")
	}
	if s1.hasClientClosingByGIDLocked(33) {
		t.Fatal("removed client should not match on old server")
	}
	if !s2.hasClientClosingByGIDLocked(33) {
		t.Fatal("client should still be tracked by second server")
	}
	if c.ownerServer.Load() != s2 {
		t.Fatal("second server should claim cleared owner")
	}
}

// TestH2ClientServerConcurrentOwnerAndIndex 覆盖 owner 绑定/移除、store/clearClosingGID 与索引重建的并发交错。
func TestH2ClientServerConcurrentOwnerAndIndex(t *testing.T) {
	const workers = 8
	clients := make([]*ClientConnect, 24)
	for i := range clients {
		clients[i] = connectCovManualClient()
		clients[i].ownerServer.Store(nil)
	}
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), Clients: append([]*ClientConnect(nil), clients...)}
	// 预热签名并绑定部分 owner。
	s.mu.Lock()
	s.hasClientClosingByGIDLocked(1)
	s.mu.Unlock()
	for i := 0; i < len(clients); i += 2 {
		s.claimClientOwner(clients[i])
	}

	var wg sync.WaitGroup
	// 并发 store/clear/sync/查询。
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				c := clients[(w+i)%len(clients)]
				gid := uint64(100 + (w+i)%7)
				c.closingGID.Store(gid)
				s.syncClientClosingGID(c)
				s.mu.Lock()
				s.hasClientClosingByGIDLocked(gid)
				s.mu.Unlock()
				c.clearClosingGID(gid)
				s.mu.Lock()
				s.hasClientClosingByGIDLocked(gid)
				s.mu.Unlock()
			}
		}()
	}
	// 并发外部 Clients 重排触发签名重建与 owner 校正。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			s.mu.Lock()
			s.RWMutex.Lock()
			rotated := append([]*ClientConnect(nil), s.Clients...)
			rotated[0], rotated[len(rotated)-1] = rotated[len(rotated)-1], rotated[0]
			s.Clients = rotated
			s.RWMutex.Unlock()
			s.rebuildClosingGIDIndexLockedForTest()
			s.mu.Unlock()
		}
	}()
	// 并发 removeClient（仅移除前一半客户端，避免全部移除后其他 goroutine 仍引用导致语义歧义）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, c := range clients[:len(clients)/2] {
			s.removeClient(c)
		}
	}()
	wg.Wait()

	// 剩余 Clients 中的客户端索引/owner 必须自洽：命中查询的客户端 owner 属于 s 或被校正。
	for _, c := range s.Clients {
		if c == nil {
			continue
		}
		c.closingGID.Store(999)
		s.mu.Lock()
		ok := s.hasClientClosingByGIDLocked(999)
		s.mu.Unlock()
		if !ok {
			t.Fatal("current registry client should match after setting closing gid")
		}
		if c.ownerServer.Load() != s {
			t.Fatal("current registry client owner should be s after fallback scan")
		}
	}
}

// rebuildClosingGIDIndexLockedForTest 在测试中按调用约定持有 closingGIDMu 重建索引。
func (s *WebSocketClientServer) rebuildClosingGIDIndexLockedForTest() {
	s.closingGIDMu.Lock()
	defer s.closingGIDMu.Unlock()
	s.rebuildClosingGIDIndexLocked()
}

// TestH2PendingConcurrentRecordAndCollect 覆盖 pending 重复收集、并发 record/collect 与全部完成后的清空。
func TestH2PendingConcurrentRecordAndCollect(t *testing.T) {
	clients := make([]*ClientConnect, 12)
	for i := range clients {
		clients[i] = connectCovManualClient()
	}
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), Clients: append([]*ClientConnect(nil), clients...)}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				s.mu.Lock()
				s.recordPendingLocked()
				if i%4 == 0 {
					if err := s.collectPendingLocked(); err != nil {
						s.mu.Unlock()
						t.Errorf("collectPendingLocked err = %v", err)
						return
					}
				}
				s.mu.Unlock()
			}
		}()
	}
	wg.Wait()
	s.mu.Lock()
	if len(s.pendingClients) != len(clients) {
		s.mu.Unlock()
		t.Fatalf("pending clients len = %d, want %d (duplicate collection?)", len(s.pendingClients), len(clients))
	}
	seen := make(map[*ClientConnect]struct{}, len(s.pendingClients))
	for _, c := range s.pendingClients {
		if _, dup := seen[c]; dup {
			s.mu.Unlock()
			t.Fatal("duplicate pending client recorded")
		}
		seen[c] = struct{}{}
	}
	s.mu.Unlock()
	// 全部完成后并发收集应清空且无错误。
	for _, c := range clients {
		c.rwMutex.Lock()
		c.status = ws.CLOSED
		c.rwMutex.Unlock()
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.mu.Lock()
			defer s.mu.Unlock()
			if err := s.collectPendingLocked(); err != nil {
				t.Errorf("final collectPendingLocked err = %v", err)
			}
		}()
	}
	wg.Wait()
	s.mu.Lock()
	if s.pendingClients != nil || s.pendingSet != nil || s.pendingSetLen != 0 {
		s.mu.Unlock()
		t.Fatalf("pending not cleared: %#v %#v %d", s.pendingClients, s.pendingSet, s.pendingSetLen)
	}
	s.mu.Unlock()
}

// TestH2SharedProtocolStateConcurrentEncodeAndHeartbeat 覆盖共享 v1/v2 协议状态并发 encode/heartbeat 与 auto 锁定。
func TestH2SharedProtocolStateConcurrentEncodeAndHeartbeat(t *testing.T) {
	v1 := newConnectProtocol("v1", true)
	v2 := newConnectProtocol("v2", false)
	auto := newConnectProtocol("auto", false)
	wantV1Heartbeat := append([]byte(nil), v1.heartbeatFrame()...)
	wantV2Heartbeat := append([]byte(nil), v2.heartbeatFrame()...)
	const workers = 16
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if got := v1.heartbeatFrame(); !bytes.Equal(got, wantV1Heartbeat) {
					errCh <- errors.New("shared v1 heartbeat frame mismatch")
					return
				}
				if got := v2.heartbeatFrame(); !bytes.Equal(got, wantV2Heartbeat) {
					errCh <- errors.New("shared v2 heartbeat frame mismatch")
					return
				}
				payload := []byte{byte(idx), byte(i)}
				if _, err := v1.encodeFrame(ws.HEARTBEAT, payload); err != nil {
					errCh <- err
					return
				}
				if _, err := v2.encodeJSONFrame(ws.HEARTBEAT, map[string]int{"w": idx, "i": i}); err != nil {
					errCh <- err
					return
				}
				if st := auto.lockedState(); st != connectV2ProtocolState {
					errCh <- errors.New("auto protocol did not lock to shared v2 state")
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent protocol state error: %v", err)
	}
}

// fakeCodec 用于验证未知协议版本不会静默共享 v2 状态。
type fakeCodec struct {
	version uint8
	calls   atomic.Int32
}

func (c *fakeCodec) EncodeFrame(msgType protocol.ClientMessageType, payload []byte) ([]byte, error) {
	c.calls.Add(1)
	return append([]byte{byte(c.version)}, payload...), nil
}

func (c *fakeCodec) DecodeFrame(frame []byte) (protocol.ClientMessageType, []byte, error) {
	return 1, frame, nil
}

func (c *fakeCodec) FrameHeaderSize() int { return 1 }

func (c *fakeCodec) Version() protocol.CodecVersion { return protocol.CodecVersion(c.version) }

// TestL8UnknownCodecDoesNotShareV2State 覆盖 lockedProtocolStateForCodec 未知版本分支：
// 显式 v1/v2 才共享状态，未知版本使用连接本地构造状态而非兜底共享 v2。
func TestL8UnknownCodecDoesNotShareV2State(t *testing.T) {
	if lockedProtocolStateForCodec(protocol.CodecV1{}) != connectV1ProtocolState {
		t.Fatal("v1 should reuse shared v1 state")
	}
	if lockedProtocolStateForCodec(protocol.CodecV2{}) != connectV2ProtocolState {
		t.Fatal("v2 should reuse shared v2 state")
	}
	codec := &fakeCodec{version: 3}
	state := lockedProtocolStateForCodec(codec)
	if state == connectV2ProtocolState || state == connectV1ProtocolState {
		t.Fatal("unknown codec must not reuse shared v1/v2 state")
	}
	if state.version != protocol.CodecVersion(3) || !state.locked || state.codec != codec {
		t.Fatalf("unknown codec state = %#v", state)
	}
	if got := state.heartbeat; !bytes.Equal(got, []byte{3, 20}) {
		t.Fatalf("unknown codec heartbeat = %v, want local encode of heartbeat payload", got)
	}
	if codec.calls.Load() != 1 {
		t.Fatalf("unknown codec encode calls = %d, want 1", codec.calls.Load())
	}
	// 每次遇到未知版本应独立构造本地状态，避免跨连接共享未知 codec 状态。
	if other := lockedProtocolStateForCodec(&fakeCodec{version: 4}); other == state {
		t.Fatal("unknown codec states should be connection-local")
	}
	// auto 入站嗅探到未知版本时也应使用连接本地状态而非共享 v2。
	auto := newConnectProtocol("auto", false)
	auto.lockAutoInbound(codec)
	if st := auto.state.Load(); st == connectV2ProtocolState || st == connectV1ProtocolState || st.codec != codec {
		t.Fatal("auto inbound lock with unknown codec should store connection-local state")
	}
	if auto.state.Load().version != protocol.CodecVersion(3) {
		t.Fatalf("auto unknown codec locked version = %v", auto.state.Load().version)
	}
}

// TestL7ReconnectDialerMutationAfterConstructionIgnored 覆盖构造后修改调用方 Dialer 被忽略：
// Dialer 已在 NewReconnectClient 构造时克隆，首次建连/重连均复用构造期副本。
func TestL7ReconnectDialerMutationAfterConstructionIgnored(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var originalDials atomic.Int32
	var mutatedDials atomic.Int32
	dialer := &websocket.Dialer{
		Subprotocols: []string{"proto-a"},
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			originalDials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Dialer:        dialer,
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	// 构造后修改调用方 Dialer 及 Tls/Subprotocols 等可变字段。
	dialer.Subprotocols[0] = "mutated"
	dialer.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		mutatedDials.Add(1)
		return nil, errors.New("mutated dialer must not be used")
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	serverConn := <-ts.newConn
	defer serverConn.Close()
	if originalDials.Load() != 1 {
		t.Fatalf("original dialer dials = %d, want 1", originalDials.Load())
	}
	if mutatedDials.Load() != 0 {
		t.Fatalf("mutated dialer dials = %d, want 0", mutatedDials.Load())
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestL7ReconnectSessionSnapshotReusedAcrossReconnectAndIgnoresLaterChanges 验证快照首次建连后
// 跨会话复用，并且首次建连后修改调用方持有的 Dialer 不会影响后续重连会话。
func TestL7ReconnectSessionSnapshotReusedAcrossReconnectAndIgnoresLaterChanges(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var dials atomic.Int32
	dialer := &websocket.Dialer{
		Subprotocols: []string{"proto-a"},
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Dialer:        dialer,
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := <-ts.newConn
	firstSnap := rc.sessionConfig
	if firstSnap == nil {
		t.Fatal("session snapshot not prepared")
	}
	// 首次会话后修改调用方 dialer 字段（TLS/Subprotocols 指向同一底层对象也会被隔离）。
	dialer.Subprotocols[0] = "mutated-after-start"
	if dialer.Subprotocols[0] == rc.conf.Client.Dialer.Subprotocols[0] {
		t.Fatal("caller dialer mutation leaked into reconnect snapshot")
	}
	_ = first.Close()
	second := <-ts.newConn
	defer second.Close()
	waitFor(t, 2*time.Second, func() bool { return dials.Load() >= 2 }, "reconnect did not dial again")
	if rc.sessionConfig != firstSnap {
		t.Fatal("session snapshot should be reused across reconnect sessions")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
