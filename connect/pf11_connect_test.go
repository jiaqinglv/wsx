package connect

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestPF11ClientServerGIDIndexBranches(t *testing.T) {
	var nilServer *WebSocketClientServer
	nilServer.syncClientClosingGID(nil)
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	s.syncClientClosingGID(nil)

	// owner 匹配但 gid==0 分支。
	cZero := connectCovManualClient()
	cZero.ownerServer.Store(s)
	s.syncClientClosingGID(cZero)

	// 同一 gid 下第二个客户端命中已有集合，增量更新不重复建 map。
	c1 := connectCovManualClient()
	c1.ownerServer.Store(s)
	c1.closingGID.Store(11)
	s.syncClientClosingGID(c1)
	c2 := connectCovManualClient()
	c2.ownerServer.Store(s)
	c2.closingGID.Store(11)
	s.syncClientClosingGID(c2)
	// 查询会校验索引候选仍是当前 Clients 成员，合成用例显式登记两客户端。
	s.Clients = []*ClientConnect{c1, c2}
	if n := shardingTestIndexCount(s, 11); n != 2 {
		t.Fatalf("gid 11 indexed clients = %d, want 2", n)
	}

	// clear 一个后集合仍保留；全部清零后删除 gid 项并清理客户端映射。
	c1.clearClosingGID(11)
	if !s.hasClientClosingByGIDLocked(11) {
		t.Fatal("gid 11 should still be indexed after one clear")
	}
	c2.clearClosingGID(11)
	if s.hasClientClosingByGIDLocked(11) {
		t.Fatal("gid 11 should be removed after all clients clear")
	}
	// CAS 失败分支与再次 clear 清理所有权分支。
	c2.closingGID.Store(5)
	c2.clearClosingGID(99)
	c2.clearClosingGID(5)

	// owner 不匹配分支：清理已登记索引后返回，不再回加。
	c3 := connectCovManualClient()
	c3.closingGID.Store(21)
	s.syncClientClosingGID(c3)

	// 索引状态不一致（byClient 有记录但 index 集合缺失）时安全删除。
	shC3 := s.closingGIDShardForClient(c3)
	s.closingGIDMu.Lock()
	shC3.mu.Lock()
	if shC3.byClient == nil {
		shC3.byClient = make(map[*ClientConnect]uint64)
	}
	shC3.byClient[c3] = 77
	shC3.mu.Unlock()
	s.removeClosingGIDIndexLocked(c3)
	s.closingGIDMu.Unlock()
}

func TestPF11ClientServerManualClientsAndRegistrySignature(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	// 无锁实例路径。
	if (&WebSocketClientServer{}).hasClientClosingByGIDLocked(1) {
		t.Fatal("no-lock server should not report closing")
	}
	c := connectCovManualClient()
	c.closingGID.Store(31)
	// 空 Clients 但旧签名非空 -> 触发重建并清理签名。
	s.registryFirst = c
	if s.hasClientClosingByGIDLocked(31) {
		t.Fatal("empty registry should not match stale signature")
	}
	// 容量/长度签名不匹配分支。
	s.registryCap = 1
	if s.hasClientClosingByGIDLocked(31) {
		t.Fatal("cap mismatch registry should not match")
	}
	s.registryCap = 0
	s.registryLen = 1
	if s.hasClientClosingByGIDLocked(31) {
		t.Fatal("len mismatch registry should not match")
	}

	// 外部直接修改 Clients（含 nil 项）后重建 GID 索引。
	s.registryLen = -1
	s.Clients = []*ClientConnect{nil, c}
	if !s.hasClientClosingByGIDLocked(31) {
		t.Fatal("manual client gid should be indexed after lazy rebuild")
	}
	// 追加 gid==0 客户端并改变长度触发重建（跳过 nil 与 gid 0）。
	c0 := connectCovManualClient()
	s.RWMutex.Lock()
	s.Clients = append(s.Clients, c0)
	s.RWMutex.Unlock()
	if !s.hasClientClosingByGIDLocked(31) {
		t.Fatal("existing closing gid lost after rebuild with extra client")
	}
	// 集合中客户端 gid 已变化时按当前值校验返回 false。
	c.closingGID.Store(0)
	if s.hasClientClosingByGIDLocked(31) {
		t.Fatal("stale gid entry should not match current gid")
	}
	// 重建后没有任何关闭中客户端 -> 清理索引 map。
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{c0}
	s.RWMutex.Unlock()
	if s.hasClientClosingByGIDLocked(31) {
		t.Fatal("no closing client should match")
	}
}

func TestPF11ClientServerPendingSetBranches(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	// pendingClients 为空时 ensurePendingSet 清理路径。
	s.recordPendingLocked()

	open := connectCovManualClient()
	s.pendingClients = []*ClientConnect{nil, open}
	s.pendingSet = nil
	s.pendingSetLen = 0
	s.Clients = []*ClientConnect{open}
	s.recordPendingLocked()
	if len(s.pendingClients) != 2 {
		t.Fatalf("pending with nil kept len=%d, want 2", len(s.pendingClients))
	}
	// 集合已存在且长度一致：命中 found 跳过重复项。
	s.recordPendingLocked()
	if len(s.pendingClients) != 2 {
		t.Fatalf("pending duplicate append len=%d, want 2", len(s.pendingClients))
	}
	// 集合存在时追加新客户端（不重建 map）。
	c2 := connectCovManualClient()
	s.Clients = []*ClientConnect{open, c2}
	s.recordPendingLocked()
	if len(s.pendingClients) != 3 {
		t.Fatalf("pending append len=%d, want 3", len(s.pendingClients))
	}

	// 无 pending 时对 Clients 中未完成客户端首次追加（set==nil 分支）。
	s2 := &WebSocketClientServer{RWMutex: new(sync.RWMutex), Clients: []*ClientConnect{open}}
	s2.recordPendingLocked()
	if len(s2.pendingClients) != 1 {
		t.Fatalf("fresh pending len=%d, want 1", len(s2.pendingClients))
	}

	// 已完成的 pending 被收集并清空集合/映射。
	done := connectCovManualClient()
	done.rwMutex.Lock()
	done.status = ws.CLOSED
	done.rwMutex.Unlock()
	s2.pendingClients = []*ClientConnect{done}
	s2.pendingSet = nil
	s2.pendingSetLen = 0
	if err := s2.collectPendingLocked(); err != nil {
		t.Fatalf("collect completed pending err=%v", err)
	}
	s2.mu.Lock()
	if s2.pendingClients != nil || s2.pendingSet != nil || s2.pendingSetLen != 0 {
		s2.mu.Unlock()
		t.Fatalf("pending not cleared: %#v %#v %d", s2.pendingClients, s2.pendingSet, s2.pendingSetLen)
	}
	s2.mu.Unlock()
}

func TestPF11ClientServerRemoveClientRegistryChangedBranches(t *testing.T) {
	// 空 Clients + registryChanged 分支。
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), registryLen: 3}
	c := connectCovManualClient()
	c.ownerServer.Store(s)
	s.removeClient(c)
	if s.registryLen != 0 {
		t.Fatalf("registryLen after empty remove = %d, want 0", s.registryLen)
	}
	if c.ownerServer.Load() != nil {
		t.Fatal("owner server should be cleared on remove")
	}

	// 非空 Clients 但目标不在列表中且 registryChanged 分支。
	existing := connectCovManualClient()
	s2 := &WebSocketClientServer{
		Clients:     []*ClientConnect{existing},
		RWMutex:     new(sync.RWMutex),
		registryLen: 99,
	}
	missing := connectCovManualClient()
	s2.removeClient(missing)
	if len(s2.Clients) != 1 || s2.Clients[0] != existing {
		t.Fatalf("missing remove changed Clients: %#v", s2.Clients)
	}

	// registryChanged=false 且目标缺失：走仅重建索引后返回的分支。
	s3 := &WebSocketClientServer{
		Clients:       []*ClientConnect{existing},
		RWMutex:       new(sync.RWMutex),
		registryLen:   1,
		registryCap:   cap([]*ClientConnect{existing}),
		registryFirst: existing,
		registryLast:  existing,
	}
	s3.removeClient(missing)
	if len(s3.Clients) != 1 {
		t.Fatalf("missing remove on stable registry changed len=%d", len(s3.Clients))
	}
}

func TestPF11ReconnectPreparedConfigReuseAndValidation(t *testing.T) {
	// 配置错误：准备失败分支与缓存错误路径。
	invalid := &ReconnectClient{
		ctx:    context.Background(),
		conf:   ReconnectConfig{Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", MaxMessageSize: 3}},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	for i := 0; i < 2; i++ {
		if _, _, err := invalid.connectSession(); !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("invalid connectSession attempt %d err=%v", i, err)
		}
	}
	if invalid.sessionConfig != nil || invalid.sessionConfigErr == nil {
		t.Fatalf("invalid prepared snapshot=%v err=%v", invalid.sessionConfig, invalid.sessionConfigErr)
	}

	// 重连多次复用同一不可变配置快照。
	ts := newTestWSServer(t, nil)
	var dials atomic.Int32
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				dials.Add(1)
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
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
	firstSnap := rc.sessionConfig
	if firstSnap == nil {
		t.Fatal("session config snapshot not prepared")
	}
	firstConn := <-ts.newConn
	_ = firstConn.Close()
	secondConn := <-ts.newConn
	defer secondConn.Close()
	waitFor(t, 2*time.Second, func() bool { return dials.Load() >= 2 }, "reconnect did not dial again")
	if rc.sessionConfig != firstSnap {
		t.Fatal("session config snapshot should be reused across reconnect attempts")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestPF11ReconnectNormalizeClonesDialer(t *testing.T) {
	ts := newTestWSServer(t, nil)
	dialer := &websocket.Dialer{
		Subprotocols:    []string{"proto-a"},
		TLSClientConfig: &tls.Config{ServerName: "orig.example"}, //nolint:gosec // 测试配置
	}
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: ts.wsURL, Dialer: dialer},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if rc.conf.Client.Dialer == nil || rc.conf.Client.Dialer == dialer {
		t.Fatal("dialer should be cloned into reconnect snapshot")
	}
	dialer.Subprotocols[0] = "mutated"
	dialer.TLSClientConfig.ServerName = "mutated.example"
	if got := rc.conf.Client.Dialer.Subprotocols[0]; got != "proto-a" {
		t.Fatalf("cloned dialer subprotocols mutated: %q", got)
	}
	if got := rc.conf.Client.Dialer.TLSClientConfig.ServerName; got != "orig.example" {
		t.Fatalf("cloned dialer TLS mutated: %q", got)
	}
	if rc.conf.Client.Dialer.TLSClientConfig == dialer.TLSClientConfig {
		t.Fatal("dialer TLS config should be deep copied")
	}
}

type pf11StagedErrContext struct {
	calls atomic.Int32
}

func (*pf11StagedErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (*pf11StagedErrContext) Done() <-chan struct{}       { return nil }
func (*pf11StagedErrContext) Value(any) any               { return nil }
func (c *pf11StagedErrContext) Err() error {
	if c.calls.Add(1) == 1 {
		return nil
	}
	return context.Canceled
}

func TestPF11ClientServerBatchWorkersDoneBranch(t *testing.T) {
	s := &WebSocketClientServer{RWMutex: new(sync.RWMutex), CloseConcurrency: 2}
	clients := []*ClientConnect{connectCovManualClient(), connectCovManualClient()}
	errs, waitErr := s.closeClientBatch(&pf11StagedErrContext{}, clients)
	if waitErr != nil || len(errs) != 0 {
		t.Fatalf("staged cancel batch = %v, %v", waitErr, errs)
	}
}

func TestPF11ClientServerRegistryChangeInSnapshotAndNewClient(t *testing.T) {
	// snapshotClients 检测到公开 Clients 被外部替换后重建索引。
	existing := connectCovManualClient()
	s := &WebSocketClientServer{
		Clients:     []*ClientConnect{existing},
		RWMutex:     new(sync.RWMutex),
		registryLen: 99,
	}
	snap := s.snapshotClients()
	if len(snap) != 1 || snap[0] != existing {
		t.Fatalf("snapshot external clients = %#v", snap)
	}

	// NewClientConnect 追加前检测到外部 Clients 变更并重建索引。
	ts := newTestWSServer(t, nil)
	srv := &WebSocketClientServer{
		Clients:     []*ClientConnect{existing},
		RWMutex:     new(sync.RWMutex),
		registryLen: 99,
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	client, err := srv.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	serverConn := <-ts.newConn
	defer serverConn.Close()
	srv.RWMutex.RLock()
	n := len(srv.Clients)
	srv.RWMutex.RUnlock()
	if n != 2 {
		t.Fatalf("clients len=%d, want 2", n)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if client.ownerServer.Load() != nil {
		t.Fatal("client ownerServer not cleared after Stop")
	}
}
