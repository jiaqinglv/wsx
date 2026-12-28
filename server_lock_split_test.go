package ws

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// TestServerLockSplitDomainIndependence verifies that the split locks really are
// independent: holding the registry lock does not block space/addr/heartbeat reads,
// holding spacesMu does not block client registration or addr reads, and holding
// heartbeatIndexMu does not block space/addr snapshots.
func TestServerLockSplitDomainIndependence(t *testing.T) {
	srv := covManualServer()
	srv.addrMu.Lock()
	srv.addr = "127.0.0.1:41001"
	srv.addrMu.Unlock()
	sp, err := NewSpace("lock-split-indep", nil)
	if err != nil {
		t.Fatal(err)
	}
	testAddServerSpace(srv, "lock-split-indep", sp)

	waitDone := func(t *testing.T, name string, fn func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			fn()
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s blocked on unrelated lock", name)
		}
	}

	// Hold registry lock: spaces/addr/snapshot readers must still proceed.
	srv.serverLock().Lock()
	waitDone(t, "space/addr reads with registry lock held", func() {
		if got := srv.Addr(); got != "127.0.0.1:41001" {
			t.Errorf("Addr = %q", got)
		}
		if got := srv.SpaceCount(); got != 1 {
			t.Errorf("SpaceCount = %d", got)
		}
		if got := srv.GetSpaces(); got == nil || got.Len() != 1 {
			t.Errorf("GetSpaces = %v", got)
		}
		if !srv.HasSpace("lock-split-indep") {
			t.Error("HasSpace missing independent space")
		}
		if got := srv.SnapshotSpaces(); len(got) != 1 {
			t.Errorf("SnapshotSpaces len = %d", len(got))
		}
	})
	// Registration still waits for the registry lock.
	regResult := make(chan bool, 1)
	c := NewWebSocketClient(41001, "indep", "/", PC_WEB, nil, srv)
	go func() { regResult <- srv.tryRegisterClient(c) }()
	select {
	case <-regResult:
		t.Fatal("tryRegisterClient completed while registry lock held")
	case <-time.After(20 * time.Millisecond):
	}
	srv.serverLock().Unlock()
	select {
	case ok := <-regResult:
		if !ok {
			t.Fatal("tryRegisterClient failed after registry unlock")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tryRegisterClient did not complete after registry unlock")
	}

	// Hold spacesMu: client registration and addr/client snapshots must still proceed.
	srv.spacesMu.Lock()
	waitDone(t, "client/addr reads with spacesMu held", func() {
		if got := srv.Addr(); got != "127.0.0.1:41001" {
			t.Errorf("Addr = %q", got)
		}
		if got := srv.SnapshotClients(); len(got) != 1 {
			t.Errorf("SnapshotClients len = %d", len(got))
		}
	})
	c2 := NewWebSocketClient(41002, "indep2", "/", PC_WEB, nil, srv)
	waitDone(t, "client registration with spacesMu held", func() {
		if !srv.tryRegisterClient(c2) {
			t.Error("tryRegisterClient failed while only spacesMu held")
		}
	})
	srv.spacesMu.Unlock()

	// Hold heartbeat index lock: spaces/addr/client snapshots must still proceed.
	srv.heartbeatIndexMu.Lock()
	waitDone(t, "space/client/addr reads with heartbeatIndexMu held", func() {
		if got := srv.SnapshotClients(); len(got) != 2 {
			t.Errorf("SnapshotClients len = %d", len(got))
		}
		if got := srv.SpaceCount(); got != 1 {
			t.Errorf("SpaceCount = %d", got)
		}
		if got := srv.Addr(); got != "127.0.0.1:41001" {
			t.Errorf("Addr = %q", got)
		}
	})
	srv.heartbeatIndexMu.Unlock()
}

// TestServerLockSplitNilMutexFallback verifies hand-built Server values with a nil
// serverMutex keep working across all split lock domains.
func TestServerLockSplitNilMutexFallback(t *testing.T) {
	cfg := covValidConfig()
	srv := &Server{
		clients: NewMap[int64, *Client](),
		spaces:  NewMap[string, *Space](),
		cfg:     cfg,
		config:  cfg.Clone(),
	}
	srv.addrMu.Lock()
	srv.addr = "127.0.0.1:41010"
	srv.addrMu.Unlock()
	if got := srv.serverLock(); got != &fallbackServerMutex {
		t.Fatalf("serverLock fallback mismatch: %p", got)
	}
	c := NewWebSocketClient(41010, "nil-mutex", "/", PC_WEB, nil, srv)
	if !srv.tryRegisterClient(c) {
		t.Fatal("tryRegisterClient failed with nil serverMutex")
	}
	sp, err := NewSpace("nil-mutex-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatalf("JoinSpace with nil serverMutex: %v", err)
	}
	if got := srv.Addr(); got != "127.0.0.1:41010" {
		t.Fatalf("Addr = %q", got)
	}
	if got := srv.SpaceCount(); got != 1 {
		t.Fatalf("SpaceCount = %d", got)
	}
	snap := srv.Snapshot()
	if snap.Addr != "127.0.0.1:41010" || len(snap.Clients) != 1 || len(snap.Spaces) != 1 {
		t.Fatalf("Snapshot = %+v", snap)
	}
	if stats := srv.Stats(); stats.Clients != 1 || stats.Spaces != 1 {
		t.Fatalf("Stats clients=%d spaces=%d", stats.Clients, stats.Spaces)
	}
	if !srv.deleteClientOwner(c.ID, c) {
		t.Fatal("deleteClientOwner failed with nil serverMutex")
	}
	if err := srv.DeleteSpace("nil-mutex-space"); err != nil {
		t.Fatalf("DeleteSpace with nil serverMutex: %v", err)
	}
}

// TestServerLockSplitConcurrentPressure stresses all split lock domains together
// (registry/space/addr/heartbeat/Stats/Snapshot) under -race and checks lock-order
// safety without deadlocks.
func TestServerLockSplitConcurrentPressure(t *testing.T) {
	fake := clock.NewFake(time.Unix(41000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	srv.addrMu.Lock()
	srv.addr = "127.0.0.1:41020"
	srv.addrMu.Unlock()

	for i := 0; i < 8; i++ {
		registerHBClient(t, srv, int64(42000+i), true)
	}

	const iterations = 40
	var wg sync.WaitGroup
	var failed atomic.Bool
	fail := func(format string, args ...any) {
		failed.Store(true)
		t.Errorf(format, args...)
	}

	// Registry writers: register/delete unique clients while readers scan Stats.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				id := int64(43000 + worker*1000 + j)
				c := NewWebSocketClient(id, "pressure", "/", PC_WEB, nil, srv)
				if !srv.tryRegisterClient(c) {
					fail("tryRegisterClient(%d) failed", id)
					return
				}
				_ = srv.GetClientWithId(id)
				if !srv.deleteClientOwner(id, c) {
					fail("deleteClientOwner(%d) failed", id)
					return
				}
			}
		}(w)
	}

	// Space writers/queries: Join/Rename/Delete concurrently with space snapshots.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				name := fmt.Sprintf("lock-split-pressure-%d-%d", worker, j)
				sp, err := NewSpace(name, nil)
				if err != nil {
					fail("NewSpace(%s): %v", name, err)
					return
				}
				if err := srv.JoinSpace(sp); err != nil {
					fail("JoinSpace(%s): %v", name, err)
					return
				}
				_ = srv.SpaceCount()
				_ = srv.SpaceNames()
				_ = srv.HasSpace(name)
				_ = srv.SnapshotSpaces()
				if err := sp.Rename(name + "-renamed"); err != nil {
					fail("Rename(%s): %v", name, err)
					return
				}
				if err := srv.DeleteSpace(name + "-renamed"); err != nil {
					fail("DeleteSpace(%s): %v", name, err)
					return
				}
			}
		}(w)
	}

	// Heartbeat scanner and index snapshot readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < iterations; j++ {
			if err := srv.CheckHeartbeat(); err != nil {
				fail("CheckHeartbeat: %v", err)
				return
			}
			idx, compat := srv.heartbeatIndexSnapshot()
			if idx == nil {
				fail("heartbeatIndexSnapshot returned nil index")
				return
			}
			_ = compat
		}
	}()

	// Addr/callback publication writers and Stats/Snapshot readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < iterations; j++ {
			srv.addrMu.Lock()
			srv.addr = fmt.Sprintf("127.0.0.1:%d", 41100+j)
			srv.addrMu.Unlock()
			srv.callbackCfgMu.Lock()
			srv.OnBinaryMessage = func(uint32, *Client, *[]byte) error { return nil }
			srv.callbackCfgMu.Unlock()
		}
	}()
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = srv.Stats()
				_ = srv.Snapshot()
				_ = srv.SnapshotClients()
				_ = srv.SnapshotSpaces()
				_ = srv.GetSpaces()
				_ = srv.Addr()
				_ = srv.GetClientStatus(42000)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent split-lock pressure deadlocked")
	}
	if failed.Load() {
		t.Fatal("concurrent split-lock pressure reported failures")
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("final CheckHeartbeat: %v", err)
	}
	if stats := srv.Stats(); stats.Spaces != 0 {
		t.Fatalf("spaces leaked after pressure: %d", stats.Spaces)
	}
}
