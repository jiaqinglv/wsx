package connect

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestAuthGateModesAndCompatMatrix(t *testing.T) {
	if err := validateAuthGateMode("bogus"); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid auth gate err = %v", err)
	}
	for _, mode := range []string{"", AuthGateLegacyCompat, AuthGateUnified} {
		if err := validateAuthGateMode(mode); err != nil {
			t.Fatalf("auth gate %q err = %v", mode, err)
		}
	}
	if err := validateWriteBatchMode("framed_batch"); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("framed_batch err = %v", err)
	}
	for _, mode := range []string{"", WriteBatchSingleFrame} {
		if err := validateWriteBatchMode(mode); err != nil {
			t.Fatalf("batch mode %q err = %v", mode, err)
		}
	}

	badAuth := &ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1", AuthGateMode: "bad"}
	if err := badAuth.Validate(); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("Validate bad auth err = %v", err)
	}
	if _, err := NewWebSocketClient(badAuth, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewWebSocketClient bad auth err = %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{Client: *badAuth}); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewReconnectClient bad auth err = %v", err)
	}
	badBatch := &ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1", WriteBatchMode: "framed_batch"}
	if err := badBatch.Validate(); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("Validate bad batch err = %v", err)
	}
	if _, err := NewWebSocketClient(badBatch, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewWebSocketClient bad batch err = %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{Client: *badBatch}); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("NewReconnectClient bad batch err = %v", err)
	}

	// unified_gate 在 legacy 同步路径生效：认证前拒绝数据帧，控制帧允许；空 AuthData 例外直接就绪。
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		AuthGateMode:    AuthGateUnified,
		WriteBatchMode:  WriteBatchSingleFrame,
	}, nil)
	if err != nil {
		t.Fatalf("dial unified gate: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	frame := connectCovRawFrame(100, []byte("auth-gate"))
	text := []byte("text")
	if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendBytes err = %v", err)
	}
	if err := c.SendText(&text); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendText err = %v", err)
	}
	if err := c.Send(ws.ClientMessage{Message: &frame}); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth Send err = %v", err)
	}
	if err := c.SendData(100, map[string]string{"k": "v"}); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendData err = %v", err)
	}
	if err := c.SendBytesContext(context.Background(), &frame); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendBytesContext err = %v", err)
	}
	if err := c.SendDataContext(context.Background(), 100, map[string]string{"k": "v"}); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendDataContext err = %v", err)
	}
	if err := c.SendBytesOwned(append([]byte(nil), frame...), func() {}); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth SendBytesOwned err = %v", err)
	}
	// 合法 WebSocket 控制帧不触发统一 AUTH 门闸。
	if err := c.Ping("pre-auth"); err != nil {
		t.Fatalf("pre-auth Ping err = %v", err)
	}
	if err := c.Pong("pre-auth"); err != nil {
		t.Fatalf("pre-auth Pong err = %v", err)
	}
	// 空 AuthData 按无认证就绪处理（不发 AUTH 帧）。
	if err := c.SendAuthData(nil); err != nil {
		t.Fatalf("empty auth data err = %v", err)
	}
	if err := c.SendBytes(&frame); err != nil {
		t.Fatalf("post-empty-auth SendBytes err = %v", err)
	}
	if err := c.SendBytesOwned(append([]byte(nil), frame...), func() {}); err != nil {
		t.Fatalf("post-empty-auth owned err = %v", err)
	}
	_ = c.Close()

	// NoAuth=true 例外在 unified_gate 下构造即就绪。
	cNoAuth, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		AuthGateMode:    AuthGateUnified,
	}, nil)
	if err != nil {
		t.Fatalf("dial noauth: %v", err)
	}
	if !cNoAuth.isAuth() {
		t.Fatal("NoAuth client should be auth ready")
	}
	if err := cNoAuth.Start(); err != nil {
		t.Fatalf("Start noauth: %v", err)
	}
	if err := cNoAuth.SendBytes(&frame); err != nil {
		t.Fatalf("NoAuth unified gate SendBytes err = %v", err)
	}
	_ = cNoAuth.Close()

	// legacy_compat 默认保持既有同步预认证发送行为。
	legacy, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
	}, nil)
	if err != nil {
		t.Fatalf("dial legacy: %v", err)
	}
	if err := legacy.Start(); err != nil {
		t.Fatalf("Start legacy: %v", err)
	}
	if err := legacy.SendBytes(&frame); err != nil {
		t.Fatalf("legacy pre-auth sync send should succeed: %v", err)
	}
	auth := []byte("token")
	if err := legacy.SendAuthData(&auth); err != nil {
		t.Fatalf("legacy SendAuthData: %v", err)
	}
	_ = legacy.Close()

	// single_writer 统一门闸下：控制帧认证前允许，心跳协议数据帧仍被拒绝。
	engine, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		AuthGateMode:    AuthGateUnified,
	}, nil)
	if err != nil {
		t.Fatalf("dial engine: %v", err)
	}
	if err := engine.Start(); err != nil {
		t.Fatalf("Start engine: %v", err)
	}
	if err := engine.Ping("engine-pre-auth"); err != nil {
		t.Fatalf("engine pre-auth ping err = %v", err)
	}
	if err := engine.requestAsyncHeartbeat(); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("pre-auth heartbeat err = %v", err)
	}
	_ = engine.Close()
}

func TestCloseOwnerIndexModeValidationAndBranches(t *testing.T) {
	if err := validateCloseOwnerIndexMode("bad"); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid owner index mode err = %v", err)
	}
	for _, mode := range []string{"", CloseOwnerIndexLegacyGID, CloseOwnerIndexOwnerToken} {
		if err := validateCloseOwnerIndexMode(mode); err != nil {
			t.Fatalf("owner index mode %q err = %v", mode, err)
		}
	}
	bad := &WebSocketClientServer{CloseOwnerIndexMode: "bad"}
	if err := bad.Start(context.Background()); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("bad mode Start err = %v", err)
	}
	if _, err := bad.NewClientConnect(&ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("bad mode NewClientConnect err = %v", err)
	}

	// nil/空索引辅助分支。
	idx := newCloseOwnerTokenIndex()
	idx.sync(nil, nil)
	idx.sync(&WebSocketClientServer{}, nil)
	idx.removeClient(nil)
	idx.removeCandidate(nil, 1, 1)
	if idx.candidates(1) != nil {
		t.Fatal("empty candidates should be nil")
	}
	var nilIdx *closeOwnerTokenIndex
	nilIdx.sync(nil, nil)
	nilIdx.removeClient(nil)
	nilIdx.removeCandidate(nil, 1, 1)

	s := &WebSocketClientServer{CloseOwnerIndexMode: CloseOwnerIndexOwnerToken, RWMutex: new(sync.RWMutex)}
	s.syncClientClosingGID(nil)
	s.ownerTokenIndex().sync(nil, nil)
	s.ownerTokenIndex().removeClient(nil)
	// owner 不匹配分支：先移除旧条目后返回。
	orphan := connectCovManualClient()
	orphan.closingGID.Store(7)
	orphan.closeOwnerToken.Store(70)
	s.ownerTokenIndex().sync(s, orphan)
	if s.ownerTokenIndex().candidates(7) != nil {
		t.Fatal("orphan not owned by server should not be indexed")
	}
	// owner 匹配但 gid/token 为 0：同步摘除旧条目后不登记。
	zero := connectCovManualClient()
	zero.ownerServer.Store(s)
	s.ownerTokenIndex().sync(s, zero)
	zero.closingGID.Store(8)
	s.ownerTokenIndex().sync(s, zero)
	if s.ownerTokenIndex().candidates(8) != nil {
		t.Fatal("zero token entry should not be indexed")
	}

	c := connectCovManualClient()
	if !s.AddClient(c) {
		t.Fatal("owner token AddClient failed")
	}
	const gid = uint64(4242)
	c.storeClosingGID(gid)
	if !s.hasClientClosingByGIDLocked(gid) {
		t.Fatal("active owner token should match closing gid")
	}
	// 同步清理：清除后索引不再命中。
	c.clearClosingGID(gid)
	if s.hasClientClosingByGIDLocked(gid) {
		t.Fatal("cleared owner token should not match")
	}
	// GID/令牌不一致的陈旧候选项应被清理（不触发回退扫描命中）。
	c.storeClosingGID(gid)
	c.closingGID.Store(gid + 1)
	if s.hasClientClosingByGIDLocked(gid) {
		t.Fatal("stale token candidate should not match")
	}
	if idx := s.ownerTokenIndex(); idx.candidates(gid) != nil {
		t.Fatal("stale candidate not cleaned")
	}
	c.closingGID.Store(0)
	c.closeOwnerToken.Store(0)
	// 候选存在但已从注册表外部移除：清理候选并回收 owner。
	c.storeClosingGID(gid)
	s.RWMutex.Lock()
	s.Clients = nil
	s.RWMutex.Unlock()
	if s.hasClientClosingByGIDLocked(gid) {
		t.Fatal("client removed from Clients should not match")
	}
	if c.ownerServer.Load() == s {
		t.Fatal("removed stale candidate owner not cleared")
	}
	// 回退扫描公开 Clients：裸 gid（token=0）不命中；storeClosingGID 登记的客户端命中并补建索引。
	bare := connectCovManualClient()
	bare.closingGID.Store(gid)
	bareToken := connectCovManualClient()
	bareToken.storeClosingGID(gid)
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{nil, bare, bareToken}
	s.RWMutex.Unlock()
	if !s.hasClientClosingByGIDLocked(gid) {
		t.Fatal("fallback scan should match tokenized client")
	}
	if s.ownerTokenIndex().candidates(gid) == nil {
		t.Fatal("fallback scan did not index candidate")
	}
	// removeClient 清理 owner token 索引条目。
	s.RemoveClient(bareToken)
	if s.ownerTokenIndex().candidates(gid) != nil {
		t.Fatal("RemoveClient did not clean owner token index")
	}

	// 多 Server 共享同一客户端：主 Server 失效索引，次 Server 回退扫描仍可识别关闭中客户端。
	primary := &WebSocketClientServer{CloseOwnerIndexMode: CloseOwnerIndexOwnerToken, RWMutex: new(sync.RWMutex)}
	secondary := &WebSocketClientServer{CloseOwnerIndexMode: CloseOwnerIndexOwnerToken, RWMutex: new(sync.RWMutex)}
	shared := connectCovManualClient()
	if !primary.AddClient(shared) {
		t.Fatal("primary AddClient failed")
	}
	secondary.RWMutex.Lock()
	secondary.Clients = []*ClientConnect{shared}
	secondary.RWMutex.Unlock()
	const sharedGID = uint64(7171)
	shared.storeClosingGID(sharedGID)
	if !primary.hasClientClosingByGIDLocked(sharedGID) || !secondary.hasClientClosingByGIDLocked(sharedGID) {
		t.Fatal("shared client close must be visible on primary and secondary")
	}
	shared.clearClosingGID(sharedGID)
	if primary.hasClientClosingByGIDLocked(sharedGID) || secondary.hasClientClosingByGIDLocked(sharedGID) {
		t.Fatal("shared client clear must be visible on both servers")
	}
}

func TestCloseOwnerIndexReentrantStop(t *testing.T) {
	ts := newTestWSServer(t, nil)
	srv := &WebSocketClientServer{
		CloseOwnerIndexMode: CloseOwnerIndexOwnerToken,
		RWMutex:             new(sync.RWMutex),
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	client, err := srv.NewClientConnect(&ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	serverConn := <-ts.newConn
	defer serverConn.Close()
	var stopErr error
	client.SetOnClose(func(int64, string) error {
		stopErr = srv.Stop(context.Background())
		return nil
	})
	if err := client.Close(); err != nil {
		t.Fatalf("client Close: %v", err)
	}
	if !errors.Is(stopErr, ErrStopFromClientCloseCallback) {
		t.Fatalf("reentrant Stop err = %v, want ErrStopFromClientCloseCallback", stopErr)
	}
	// 关闭完成后正常 Stop 收敛（无残留客户端）。
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("final Stop: %v", err)
	}
}

func TestReconnectSupervisorGenerationFencing(t *testing.T) {
	bad := ReconnectConfig{
		Client:         ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
		SupervisorMode: "bad",
	}
	if _, err := NewReconnectClient(context.Background(), bad); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("bad supervisor mode err = %v", err)
	}
	for _, mode := range []string{"", ReconnectSupervisorLegacy, ReconnectSupervisorSupervisor} {
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:         ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
			SupervisorMode: mode,
		})
		if err != nil {
			t.Fatalf("supervisor mode %q err = %v", mode, err)
		}
		_ = rc.Close()
	}

	legacy, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
	})
	if err != nil {
		t.Fatalf("legacy reconnect: %v", err)
	}
	if legacy.nextSessionGeneration() != 0 || !legacy.isCurrentSessionGeneration(nil) {
		t.Fatal("legacy mode should not fence session generations")
	}
	_ = legacy.Close()

	ts := newTestWSServer(t, nil)
	var binaryCalls atomic.Int32
	var errorCalls atomic.Int32
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
		},
		MinBackoff:     5 * time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Jitter:         -1,
		SupervisorMode: ReconnectSupervisorSupervisor,
		CloseTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("supervisor reconnect: %v", err)
	}
	defer rc.Close()
	rc.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error {
		binaryCalls.Add(1)
		return nil
	})
	rc.SetOnError(func(ws.EventError, error) {
		errorCalls.Add(1)
	})
	if rc.isCurrentSessionGeneration(nil) {
		t.Fatal("nil client should not be current generation")
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	firstConn := <-ts.newConn
	waitFor(t, 2*time.Second, func() bool { return rc.Current() != nil }, "first session not connected")
	oldClient := rc.Current()
	if gen := oldClient.sessionGeneration.Load(); gen != 1 {
		t.Fatalf("first session generation = %d, want 1", gen)
	}
	_ = firstConn.Close()
	waitFor(t, 2*time.Second, func() bool {
		cur := rc.Current()
		return cur != nil && cur != oldClient
	}, "second session not connected")
	newClient := rc.Current()
	if gen := newClient.sessionGeneration.Load(); gen != 2 {
		t.Fatalf("second session generation = %d, want 2", gen)
	}
	if rc.isCurrentSessionGeneration(oldClient) {
		t.Fatal("old session must be fenced after reconnect")
	}
	if !rc.isCurrentSessionGeneration(newClient) {
		t.Fatal("new session should be active generation")
	}
	// 断线重连过程可能已上报读错误；以当前计数为基线验证旧会话迟到回调被屏蔽。
	errorBefore := errorCalls.Load()
	binaryBefore := binaryCalls.Load()
	// 旧会话迟到回调：OnClose/OnBinaryMessage/OnError 全部被屏蔽且不影响新会话。
	if h := oldClient.onCloseHandler(); h != nil {
		if err := h(oldClient.GetID(), oldClient.GetName()); err != nil {
			t.Fatalf("stale OnClose err = %v", err)
		}
	}
	if h := oldClient.onBinaryMessageHandler(); h != nil {
		msg := []byte{1, 2, 3}
		if err := h(100, oldClient, &msg); err != nil {
			t.Fatalf("stale OnBinary err = %v", err)
		}
	}
	if h := oldClient.onErrorHandler(); h != nil {
		h(ws.WS_READ_MESSAGE_ERROR, errors.New("stale error"))
	}
	if binaryCalls.Load() != binaryBefore || errorCalls.Load() != errorBefore {
		t.Fatalf("stale callbacks invoked: binary=%d->%d error=%d->%d", binaryBefore, binaryCalls.Load(), errorBefore, errorCalls.Load())
	}
	if rc.Current() != newClient {
		t.Fatal("stale callback altered current session")
	}
	// 当前会话回调正常放行。
	if h := newClient.onBinaryMessageHandler(); h != nil {
		msg := []byte{4}
		if err := h(100, newClient, &msg); err != nil {
			t.Fatalf("current OnBinary err = %v", err)
		}
	}
	if binaryCalls.Load() != binaryBefore+1 {
		t.Fatalf("current binary callback calls = %d, want %d", binaryCalls.Load(), binaryBefore+1)
	}
	// 无 generation 的构造会话在 supervisor 模式下也被屏蔽。
	zeroGen := connectCovManualClient()
	if rc.isCurrentSessionGeneration(zeroGen) {
		t.Fatal("zero generation client should be fenced")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRCUPublicProjectionConflictAndConcurrency(t *testing.T) {
	s := &WebSocketClientServer{ClientsRegistryMode: ClientsRegistryRCU, RWMutex: new(sync.RWMutex)}
	a := connectCovManualClient()
	b := connectCovManualClient()
	if !s.AddClient(a) || !s.AddClient(b) {
		t.Fatal("rcu AddClient failed")
	}
	// 外部直接修改公开只读投影：权威快照不受影响。
	s.mu.Lock()
	s.Clients = []*ClientConnect{b, a, a}
	s.mu.Unlock()
	snap := s.SnapshotClients()
	if len(snap) != 2 {
		t.Fatalf("authoritative snapshot len = %d, want 2", len(snap))
	}
	seen := 0
	s.ForEachClient(func(*ClientConnect) bool { seen++; return true })
	if seen != 2 {
		t.Fatalf("ForEach len = %d, want 2", seen)
	}
	// 冲突：投影已含目标客户端但权威集合未含时，AddClient 以权威集合为准返回 true 且不重复追加。
	c := connectCovManualClient()
	s.mu.Lock()
	s.Clients = append(s.Clients, c)
	s.mu.Unlock()
	if !s.AddClient(c) {
		t.Fatal("rcu AddClient should report authoritative add true despite projection duplicate")
	}
	if s.AddClient(c) {
		t.Fatal("rcu duplicate AddClient should be false")
	}
	if !s.RemoveClient(a) || !s.RemoveClient(b) || !s.RemoveClient(c) {
		t.Fatal("rcu RemoveClient failed")
	}
	if s.hasClientsLocked() || len(s.SnapshotClients()) != 0 {
		t.Fatal("rcu projection not emptied")
	}

	// 并发 Add/Remove/Snapshot/ForEach（无固定 sleep），-race 验证。
	conc := &WebSocketClientServer{ClientsRegistryMode: ClientsRegistryRCU, RWMutex: new(sync.RWMutex)}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 32; j++ {
				cl := connectCovManualClient()
				if conc.AddClient(cl) {
					_ = conc.SnapshotClients()
					conc.ForEachClient(func(*ClientConnect) bool { return true })
					conc.RemoveClient(cl)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(conc.SnapshotClients()) != 0 {
		t.Fatal("concurrent rcu registry not empty")
	}
}

func TestSingleWriterSlowWriteCloseAndSerialPath(t *testing.T) {
	received := make(chan struct{}, 8)
	ts := newTestWSServer(t, func(_ int, _ []byte) {
		select {
		case received <- struct{}{}:
		default:
		}
	})
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    5 * time.Second,
		SendQueue: SendQueueConfig{
			Size:              4,
			MaxQueuedBytes:    1 << 20,
			CloseDrainTimeout: 20 * time.Millisecond,
		},
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-received
	gate.armed.Store(true)
	frame := connectCovRawFrame(100, []byte("slow"))
	sendDone := make(chan error, 1)
	go func() { sendDone <- c.SendBytes(&frame) }()
	gate.waitEntered(t)
	// 关闭排空超时强制关闭底层连接，中断阻塞写；同步 Send 返回错误且 bounded 返回。
	closeErr := c.Close()
	if closeErr != nil && !errors.Is(closeErr, ws.ErrCloseTimeout) && !errors.Is(closeErr, ws.ErrClientClosed) {
		t.Fatalf("Close unexpected err = %v", closeErr)
	}
	select {
	case err := <-sendDone:
		if err == nil {
			t.Fatal("blocked Send should fail after forced close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Send did not return after Close")
	}
	// 写超时/关闭后统一引擎保持非零写状态：后续发送返回错误。
	if err := c.SendBytes(&frame); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("post-close SendBytes err = %v", err)
	}
	_ = gate.Close()
}

func TestWriteEngineNoLockHeldIOAndPrestartAuthClose(t *testing.T) {
	// 写归属等待：busy 时第二个写者进入 cond 等待且状态锁不跨 I/O 持有。
	ts := newTestWSServer(t, nil)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    5 * time.Second,
	})
	release := c.beginEngineWrite()
	waited := make(chan struct{})
	go func() {
		close(waited)
		unlock := c.beginEngineWrite()
		unlock()
	}()
	<-waited
	waitFor(t, time.Second, func() bool {
		c.engineWriteMu.Lock()
		defer c.engineWriteMu.Unlock()
		return c.engineWriteWaiters == 1
	}, "second writer did not wait on engine write ownership")
	// 状态锁未被 I/O 持有：释放者如常运行且等待者只受 busy 状态约束。
	c.engineWriteMu.Lock()
	busy := c.engineWriteBusy
	c.engineWriteMu.Unlock()
	if !busy {
		t.Fatal("engine write busy flag not set")
	}
	release()
	waitFor(t, time.Second, func() bool {
		c.engineWriteMu.Lock()
		defer c.engineWriteMu.Unlock()
		return c.engineWriteWaiters == 0 && !c.engineWriteBusy
	}, "engine write ownership not released")
	_ = c.Close()

	// Pre-start AUTH 写无 q.mu 持锁：阻塞写期间 Ping 控制帧等待写归属；写完成后成功。
	c2, gate2, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    5 * time.Second,
	})
	gate2.armed.Store(true)
	auth := []byte("token")
	authDone := make(chan error, 1)
	go func() { authDone <- c2.SendAuthData(&auth) }()
	gate2.waitEntered(t)
	pingDone := make(chan error, 1)
	go func() { pingDone <- c2.Ping("pre") }()
	waitFor(t, time.Second, func() bool {
		c2.engineWriteMu.Lock()
		defer c2.engineWriteMu.Unlock()
		return c2.engineWriteWaiters == 1
	}, "pre-start control did not wait for write ownership")
	gate2.proceed <- struct{}{}
	if err := <-authDone; err != nil {
		t.Fatalf("pre-start auth err = %v", err)
	}
	gate2.waitEntered(t)
	gate2.proceed <- struct{}{}
	if err := <-pingDone; err != nil {
		t.Fatalf("pre-start ping err = %v", err)
	}
	_ = c2.Close()

	// Pre-start AUTH 写期间并发 Close：写失败按关闭收敛（不污染 fatalErr）。
	c3, gate3, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    5 * time.Second,
		SendQueue: SendQueueConfig{
			Size:              4,
			MaxQueuedBytes:    4096,
			CloseDrainTimeout: 20 * time.Millisecond,
		},
	})
	gate3.armed.Store(true)
	auth3 := []byte("token3")
	auth3Done := make(chan error, 1)
	go func() { auth3Done <- c3.SendAuthData(&auth3) }()
	gate3.waitEntered(t)
	_ = c3.Close()
	select {
	case err := <-auth3Done:
		if err == nil {
			t.Fatal("pre-start auth during close should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pre-start auth did not return after close")
	}
	if c3.isAuth() {
		t.Fatal("closed pre-start auth must not mark auth ready")
	}
	_ = gate.Close()
	_ = gate2.Close()
	_ = gate3.Close()
}

func TestWriteEnginePrestartAuthFailureNonClosingBranch(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var wrapper *failWriteConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wrapper = &failWriteConn{Conn: raw}
			return wrapper, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		SendQueue: SendQueueConfig{
			Size:              4,
			MaxQueuedBytes:    4096,
			CloseDrainTimeout: 20 * time.Millisecond,
		},
		Dialer: dialer,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if wrapper == nil {
		t.Fatal("wrapper not set")
	}
	wrapper.fail.Store(true)
	auth := []byte("token")
	if err := c.SendAuthData(&auth); err == nil {
		t.Fatal("pre-start auth write failure expected")
	}
	if c.isAuth() {
		t.Fatal("failed auth must not mark ready")
	}
	if !c.isClosed() {
		t.Fatal("failed pre-start auth should close connection")
	}
	_ = c.Close()
}
