package ws

import (
	"errors"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	internalregistry "github.com/jiaqinglv/wsx/internal/registry"
)

func TestRegistryReservationErrorAndCompatRelease(t *testing.T) {
	// registry 已关闭时 reserve 映射为 ErrServerClosed。
	s := covManualServer()
	s.config.MaxConnections = 5
	s.registry, _ = internalregistry.New(0)
	s.registry.CloseAdmission()
	if err := s.reserveConn(); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("closed registry reserve = %v, want ErrServerClosed", err)
	}

	// 无 registry 兼容路径：release 递减 pendingConns 投影。
	manual := covManualServer()
	manual.pendingConns = 1
	manual.releaseConnReservation()
	if manual.pendingConns != 0 {
		t.Fatalf("manual pendingConns = %d, want 0", manual.pendingConns)
	}
	manual.releaseConnReservation()
	if manual.pendingConns != 0 {
		t.Fatalf("manual pendingConns underflow = %d", manual.pendingConns)
	}
}

func TestRegistryTryRegisterLegacyAndRollback(t *testing.T) {
	// 兼容 reserveConn -> tryRegisterClient 消费队列凭证。
	s := covManualServer()
	s.config.MaxConnections = 5
	if err := s.reserveConn(); err != nil {
		t.Fatalf("reserveConn: %v", err)
	}
	c := covNewClient(6001, nil, s)
	if !s.tryRegisterClient(c) {
		t.Fatal("legacy reservation registration failed")
	}
	if s.Stats().PendingConnections != 0 || c.connState.RegistrationToken() == 0 {
		t.Fatalf("post register stats=%+v token=%d", s.Stats(), c.connState.RegistrationToken())
	}
	if _, ok := s.registry.Lookup(c.ID); !ok {
		t.Fatal("registry missing registered client")
	}
	if !s.deleteClientOwner(c.ID, c) {
		t.Fatal("delete registered client failed")
	}
	if _, ok := s.registry.Lookup(c.ID); ok {
		t.Fatal("registry entry survived delete")
	}

	// 凭证消费失败时回收到兼容队列，后续 release 可归还。
	failSrv := covManualServer()
	failSrv.config.MaxConnections = 5
	if err := failSrv.reserveConn(); err != nil {
		t.Fatalf("reserveConn failSrv: %v", err)
	}
	failSrv.registry.CloseAdmission()
	failC := covNewClient(6002, nil, failSrv)
	if failSrv.tryRegisterClient(failC) {
		t.Fatal("registration under closed admission succeeded")
	}
	if len(failSrv.connReservations) != 1 {
		t.Fatalf("reservation not restored to compat queue: %d", len(failSrv.connReservations))
	}
	failSrv.releaseConnReservation()
	if failSrv.Stats().PendingConnections != 0 {
		t.Fatalf("pending after release = %d", failSrv.Stats().PendingConnections)
	}

	// Map Insert 冲突时回滚 registry 并恢复兼容预留凭证。
	dupSrv := covManualServer()
	dupSrv.config.MaxConnections = 5
	if err := dupSrv.reserveConn(); err != nil {
		t.Fatalf("reserveConn dupSrv: %v", err)
	}
	existing := covNewClient(6003, nil, dupSrv)
	dupSrv.clients.Insert(existing.ID, existing)
	dupC := covNewClient(6003, nil, dupSrv)
	if dupSrv.tryRegisterClient(dupC) {
		t.Fatal("duplicate map insert unexpectedly registered")
	}
	if dupSrv.clients.Len() != 1 {
		t.Fatalf("duplicate test mutated map: len=%d", dupSrv.clients.Len())
	}
	if _, ok := dupSrv.registry.Lookup(dupC.ID); ok {
		t.Fatal("registry entry not rolled back after map insert failure")
	}
	if len(dupSrv.connReservations) != 1 {
		t.Fatalf("reservation not replaced after rollback: %d", len(dupSrv.connReservations))
	}
	dupSrv.releaseConnReservation()
	if dupSrv.Stats().PendingConnections != 0 {
		t.Fatalf("pending after rollback release = %d", dupSrv.Stats().PendingConnections)
	}
}

func TestRegistryTokenExhaustedRebuildAndSync(t *testing.T) {
	fake := clock.NewFake(time.Unix(20000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	c1 := registerHBClient(t, srv, 6101, true)
	// 显式占用下一个自动 token，迫使 c2 注册触发 ErrTokenExhausted 与重建。
	if _, err := srv.registry.Register(6999, internalregistry.TokenNamespaceBit|2); err != nil {
		t.Fatalf("seed explicit token: %v", err)
	}
	c2 := NewWebSocketClient(6102, "c2", "/", PC_WEB, nil, srv)
	c2.SetAuth(true)
	if !srv.tryRegisterClient(c2) {
		t.Fatal("register after token exhaustion failed")
	}
	if c1.connState.RegistrationToken() == 0 || c2.connState.RegistrationToken() == 0 || c1.connState.RegistrationToken() == c2.connState.RegistrationToken() {
		t.Fatalf("rebuilt tokens invalid c1=%d c2=%d", c1.connState.RegistrationToken(), c2.connState.RegistrationToken())
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("heartbeat health check after token rebuild failed")
	}
	if srv.registryEpoch.Load() != srv.registry.Epoch() || srv.registrationTokenSeq.Load() != srv.registry.TokenSequence() {
		t.Fatalf("projection mismatch epoch=%d/%d seq=%d/%d", srv.registryEpoch.Load(), srv.registry.Epoch(), srv.registrationTokenSeq.Load(), srv.registry.TokenSequence())
	}
	// 手动重建入口与兼容 helper。
	nowInfo := srv.heartbeatNow()
	srv.rebuildRegistrationTokensLocked(nowInfo)
	ownerC := NewWebSocketClient(6103, "owner", "/", PC_WEB, nil, srv)
	srv.clients.Insert(ownerC.ID, ownerC)
	srv.registerClientOwnerLocked(ownerC)
	if ownerC.connState.RegistrationToken() == 0 {
		t.Fatal("registerClientOwnerLocked did not assign token")
	}
	srv.registerClientOwnerLocked(ownerC) // duplicate -> error branch returns
	if !srv.deleteClientOwner(ownerC.ID, ownerC) {
		t.Fatal("delete owner client failed")
	}
}
