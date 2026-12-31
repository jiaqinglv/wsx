package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestHeartbeatLegacyCleanupBatches(t *testing.T) {
	srv := &Server{clients: NewMap[int64, *Client]()}
	total := legacyCleanupBatchSize*2 + 3
	targets := make([]heartbeatTarget, 0, total)
	for i := 0; i < total; i++ {
		id := int64(i + 1)
		c := &Client{ID: id}
		srv.clients.Insert(id, c)
		targets = append(targets, heartbeatTarget{id: id, client: c})
	}
	srv.applyLegacyCleanupTargets(targets)
	if srv.clients.Len() != 0 {
		t.Fatalf("cleanup left %d clients", srv.clients.Len())
	}
	// Empty target list is a no-op.
	srv.applyLegacyCleanupTargets(nil)
}

func TestHeartbeatHealthCheckHealthyCompatSnapshot(t *testing.T) {
	fake := clock.NewFake(time.Unix(21000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	compatClient := &Client{
		ID:        77,
		rwMutex:   new(sync.RWMutex),
		connState: testClientConnState(CONNECTED, false, false, ""),
	}
	srv.clients.Insert(compatClient.ID, compatClient)
	srv.heartbeatIndexMu.Lock()
	srv.heartbeatCompat = map[int64]heartbeatCompatEntry{
		compatClient.ID: {client: compatClient, token: 0},
	}
	srv.heartbeatIndexMu.Unlock()
	if !srv.heartbeatHealthCheck() {
		t.Fatal("healthy compat snapshot failed health check")
	}
}
