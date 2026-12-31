package ws

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func heartbeatBehaviorWaitCondition(timeout time.Duration, cond func() bool) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if cond() {
			return true
		}
		select {
		case <-deadline.C:
			return cond()
		default:
		}
		runtime.Gosched()
	}
}

// TestHeartbeatBehaviorShadowMismatchClosesAndRecovers verifies the observable
// shadow-mode contract: legacy scan remains authoritative and actually closes a
// due client, the mismatch is counted and triggers fallback rebuild, and health
// converges afterwards without repeating the mismatch.
func TestHeartbeatBehaviorShadowMismatchClosesAndRecovers(t *testing.T) {
	fake := clock.NewFake(time.Unix(31000, 0))
	srv := newHBIndexServer(t, "shadow", 4, 1000, 5, 5, fake)
	closedCh := make(chan int64, 2)
	srv.OnClosed = func(c *Client) error {
		closedCh <- c.ID
		return nil
	}
	c := registerHBClient(t, srv, 731, true)

	// Shift only the index deadline far into the future while keeping shard
	// accounting consistent, so the legacy scan sees due and the index does not.
	nowInfo := srv.heartbeatNow()
	idx := srv.heartbeatIdx
	sh := idx.shardFor(c.ID)
	sh.mu.Lock()
	old := sh.entries[c.ID]
	idx.removeIndexedEntryLocked(sh, old)
	idx.putIndexedEntryLocked(sh, &heartbeatEntry{
		id:          c.ID,
		token:       old.token,
		kind:        old.kind,
		authEpoch:   old.authEpoch,
		deadlineRel: nowInfo.rel + int64(100*time.Second),
	})
	sh.mu.Unlock()

	fake.Advance(6 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat: %v", err)
	}
	st := srv.Stats()
	if st.HeartbeatShadowMismatches != 1 || st.HeartbeatIndexFallbacks != 1 || st.HeartbeatIndexBlocked {
		t.Fatalf("shadow mismatch stats = %+v", st)
	}
	select {
	case id := <-closedCh:
		if id != c.ID {
			t.Fatalf("closed client id = %d, want %d", id, c.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("legacy authoritative scan did not close due client")
	}
	if !heartbeatBehaviorWaitCondition(time.Second, func() bool {
		_, ok := srv.clients.Get(c.ID)
		st := srv.Stats()
		return !ok && st.HeartbeatIndexTracked == 0 && st.HeartbeatIndexCompat == 0
	}) {
		t.Fatalf("closed client not removed from live/index state: stats=%+v", srv.Stats())
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after shadow fallback cleanup")
	}
	if st := srv.Stats(); st.HeartbeatTimeouts != 1 || st.HeartbeatCloseDispatch != 1 {
		t.Fatalf("close dispatch stats = %+v", st)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("second CheckHeartbeat: %v", err)
	}
	if st := srv.Stats(); st.HeartbeatShadowMismatches != 1 {
		t.Fatalf("shadow mismatch repeated after recovery: %+v", st)
	}
}

// TestHeartbeatBehaviorHealthCheckConcurrentChurn verifies health checks stay
// healthy and race-free while auth transitions, registry churn, and heartbeat
// scans overlap concurrently.
func TestHeartbeatBehaviorHealthCheckConcurrentChurn(t *testing.T) {
	fake := clock.NewFake(time.Unix(32000, 0))
	srv := newHBIndexServer(t, "index", 8, 1000, 60, 60, fake)
	forceHBIndexQualified(srv)

	const clientCount = 6
	clients := make([]*Client, clientCount)
	for i := range clients {
		clients[i] = registerHBClient(t, srv, int64(740+i), i%2 == 0)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				c.SetAuth(false)
				c.updateHartBeat()
				c.SetAuth(true)
				c.updateHartBeat()
			}
		}(c)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			id := int64(9000 + i)
			c := NewWebSocketClient(id, "churn", "/", PC_WEB, nil, srv)
			if !srv.tryRegisterClient(c) {
				errCh <- fmt.Errorf("churn register %d failed", id)
				return
			}
			if !srv.deleteClientOwner(id, c) {
				errCh <- fmt.Errorf("churn delete %d failed", id)
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			if err := srv.CheckHeartbeat(); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 80; i++ {
			if !srv.heartbeatHealthCheck() {
				errCh <- fmt.Errorf("health check failed during churn at iteration %d", i)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent heartbeat churn: %v", err)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("final health check failed after concurrent churn")
	}
	if srv.clients.Len() != clientCount {
		t.Fatalf("clients len = %d, want %d", srv.clients.Len(), clientCount)
	}
	if st := srv.Stats(); st.HeartbeatIndexFallbacks != 0 || st.HeartbeatIndexBlocked {
		t.Fatalf("unexpected fallback during healthy concurrent churn: %+v", st)
	}
}

// TestHeartbeatBehaviorIndexCleanupBatchesAndIDReuse verifies multi-batch
// cleanup through the public scan path and that reusing cleaned IDs after the
// scan is not affected by earlier stale batch state.
func TestHeartbeatBehaviorIndexCleanupBatchesAndIDReuse(t *testing.T) {
	fake := clock.NewFake(time.Unix(33000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)

	total := legacyCleanupBatchSize*2 + 5
	for i := 0; i < total; i++ {
		c := registerHBClient(t, srv, int64(800+i), true)
		c.rwMutex.Lock()
		testSetClientStatus(c, CLOSED)
		c.rwMutex.Unlock()
	}
	fake.Advance(6 * time.Second)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat cleanup scan: %v", err)
	}
	if srv.clients.Len() != 0 {
		t.Fatalf("clients left after multi-batch cleanup = %d", srv.clients.Len())
	}
	st := srv.Stats()
	if st.HeartbeatIndexTracked != 0 || st.HeartbeatIndexCompat != 0 || st.HeartbeatIndexBuckets != 0 {
		t.Fatalf("index gauges after cleanup = %+v", st)
	}
	if st.HeartbeatIndexFallbacks != 0 || st.HeartbeatIndexBlocked {
		t.Fatalf("cleanup triggered unexpected fallback: %+v", st)
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after multi-batch cleanup")
	}

	// Reuse some cleaned IDs; the following scan must keep these live clients.
	for i := 0; i < 10; i++ {
		registerHBClient(t, srv, int64(800+i), true)
	}
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat after ID reuse: %v", err)
	}
	if srv.clients.Len() != 10 {
		t.Fatalf("clients after ID reuse = %d, want 10", srv.clients.Len())
	}
	if !srv.heartbeatHealthCheck() {
		t.Fatal("health check failed after ID reuse")
	}
	if st := srv.Stats(); st.HeartbeatIndexFallbacks != 0 {
		t.Fatalf("ID reuse triggered unexpected fallback: %+v", st)
	}
}
