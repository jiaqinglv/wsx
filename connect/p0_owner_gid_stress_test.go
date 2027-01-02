package connect

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

const (
	p0ogGIDReuseIterations     = 24
	p0ogSharedStopIterations   = 12
	p0ogReentrantIterations    = 8
	p0ogRetryTimeoutIterations = 3
	p0ogStressRounds           = 10
	p0ogStressClientsPerRound  = 12
	p0ogStressQueryWorkers     = 5
	p0ogStressQueryLoops       = 36
	p0ogStressGIDPool          = 4
	p0ogStressOpsPerClient     = 6
	p0ogReentrantStopTimeout   = 2 * time.Second
	p0ogWaitBound              = 3 * time.Second
)

func p0ogModes() []string {
	return []string{CloseOwnerIndexLegacyGID, CloseOwnerIndexOwnerToken}
}

func p0ogNewServer(mode string) *WebSocketClientServer {
	return &WebSocketClientServer{
		RWMutex:             new(sync.RWMutex),
		CloseOwnerIndexMode: mode,
		CloseTimeout:        p0ogReentrantStopTimeout,
		CloseConcurrency:    8,
	}
}

func p0ogNewManualClient(s *WebSocketClientServer) *ClientConnect {
	c := connectCovManualClient()
	s.bindCloseCallback(c)
	if !s.AddClient(c) {
		panic("p0og: AddClient failed")
	}
	return c
}

func p0ogAttachOnly(s *WebSocketClientServer, c *ClientConnect) {
	s.mu.Lock()
	if s.RWMutex == nil {
		s.RWMutex = new(sync.RWMutex)
	}
	s.RWMutex.Lock()
	s.Clients = append(s.Clients, c)
	s.rebuildClientIndexLocked()
	s.noteClientRegistrySignatureLocked()
	s.RWMutex.Unlock()
	s.mu.Unlock()
}

func p0ogQuery(s *WebSocketClientServer, gid uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasClientClosingByGIDLocked(gid)
}

func p0ogWaitValue[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(p0ogWaitBound):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

func p0ogWaitClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	p0ogWaitValue(t, ch, msg)
}

func p0ogClientsLen(s *WebSocketClientServer) int {
	if s == nil {
		return 0
	}
	if s.clientsRegistryEnabled() {
		return s.rcuRegistry().len()
	}
	if s.RWMutex != nil {
		s.RWMutex.RLock()
		defer s.RWMutex.RUnlock()
	}
	n := 0
	for _, c := range s.Clients {
		if c != nil {
			n++
		}
	}
	return n
}

func p0ogLegacyIndexEntries(s *WebSocketClientServer) (byGID, byClient int) {
	s.closingGIDMu.RLock()
	defer s.closingGIDMu.RUnlock()
	for i := range s.closingGIDShards {
		shard := &s.closingGIDShards[i]
		shard.mu.Lock()
		byGID += len(shard.byGID)
		byClient += len(shard.byClient)
		shard.mu.Unlock()
	}
	return byGID, byClient
}

func p0ogOwnerTokenEntries(s *WebSocketClientServer) (byGID, byClient int) {
	if s == nil || !s.closeOwnerIndexEnabled() {
		return 0, 0
	}
	idx := s.ownerTokenIndex()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	byGID = len(idx.byGID)
	byClient = len(idx.byClient)
	return byGID, byClient
}

func p0ogAssertNoResidual(t *testing.T, s *WebSocketClientServer, phase string) {
	t.Helper()
	if n := p0ogClientsLen(s); n != 0 {
		t.Fatalf("%s: clients residual = %d, want 0", phase, n)
	}
	lg, lc := p0ogLegacyIndexEntries(s)
	if lg != 0 || lc != 0 {
		t.Fatalf("%s: legacy index residual byGID=%d byClient=%d", phase, lg, lc)
	}
	og, oc := p0ogOwnerTokenEntries(s)
	if og != 0 || oc != 0 {
		t.Fatalf("%s: owner token index residual byGID=%d byClient=%d", phase, og, oc)
	}
}

func p0ogAssertStopConverged(t *testing.T, s *WebSocketClientServer, phase string) {
	t.Helper()
	s.mu.Lock()
	stopped, stopping, shutdown := s.stopped, s.stopping, s.shutdown
	pending := len(s.pendingClients)
	doneNil := s.stopDone == nil
	s.mu.Unlock()
	if !stopped || stopping || shutdown || pending != 0 || !doneNil {
		t.Fatalf("%s: stop state stopped=%v stopping=%v shutdown=%v pending=%d stopDoneNil=%v",
			phase, stopped, stopping, shutdown, pending, doneNil)
	}
}

// TestP0OwnerGIDReuseAndTokenIsolation covers GID reuse across close/new epoch:
// an old client closing with (gid, token) and a new client reusing the same gid must
// not confuse each other; removeCandidate must only remove an exact (gid, token) entry;
// cleanup of the old client must preserve the new one and leave no stale entries.
func TestP0OwnerGIDReuseAndTokenIsolation(t *testing.T) {
	for _, mode := range p0ogModes() {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			// Deterministic candidate cleanup contract on the owner token index.
			if mode == CloseOwnerIndexOwnerToken {
				s := p0ogNewServer(mode)
				c := p0ogNewManualClient(s)
				const gid = uint64(91001)
				c.storeClosingGID(gid)
				token1 := c.closeOwnerToken.Load()
				if token1 == 0 {
					t.Fatal("storeClosingGID did not allocate owner token")
				}
				idx := s.ownerTokenIndex()
				if got := idx.candidates(gid)[c]; got != token1 {
					t.Fatalf("candidate token = %d, want %d", got, token1)
				}
				// Mismatched gid/token removals must not drop the live candidate.
				idx.removeCandidate(c, gid+1, token1)
				idx.removeCandidate(c, gid, token1+1)
				if got := idx.candidates(gid)[c]; got != token1 {
					t.Fatalf("mismatched removeCandidate dropped epoch: token=%d want %d", got, token1)
				}
				// Exact match removes the current candidate.
				idx.removeCandidate(c, gid, token1)
				if got, ok := idx.candidates(gid)[c]; ok {
					t.Fatalf("exact removeCandidate left candidate token=%d", got)
				}
				// Same client advances to a new epoch with same gid; stale token cleanup must not remove it.
				c.storeClosingGID(gid)
				token2 := c.closeOwnerToken.Load()
				if token2 == 0 || token2 == token1 {
					t.Fatalf("new epoch token = %d, want fresh non-zero different from %d", token2, token1)
				}
				idx.removeCandidate(c, gid, token1)
				if got := idx.candidates(gid)[c]; got != token2 {
					t.Fatalf("stale token removal dropped new epoch: token=%d want %d", got, token2)
				}
				c.clearClosingGID(gid)
				if cands := idx.candidates(gid); len(cands) != 0 {
					t.Fatalf("residual owner token candidates after clear: %d", len(cands))
				}
				_ = c.Close()
				p0ogAssertNoResidual(t, s, "deterministic token cleanup")
			} else {
				// Shared legacy_gid branch: candidate dropped for old client must not drop new client.
				s := p0ogNewServer(mode)
				oldClient := p0ogNewManualClient(s)
				newClient := p0ogNewManualClient(s)
				const gid = uint64(92001)
				oldClient.storeClosingGID(gid)
				newClient.storeClosingGID(gid)
				if n := shardingTestIndexCount(s, gid); n != 2 {
					t.Fatalf("shared gid indexed clients = %d, want 2", n)
				}
				s.closingGIDMu.RLock()
				s.dropClosingGIDCandidateLocked(oldClient, gid)
				s.closingGIDMu.RUnlock()
				if n := shardingTestIndexCount(s, gid); n != 1 {
					t.Fatalf("dropping old candidate left %d indexed clients, want 1", n)
				}
				if cur, ok := shardingTestByClientGID(s, newClient); !ok || cur != gid {
					t.Fatalf("new client index = %d,%v want %d,true", cur, ok, gid)
				}
				oldClient.clearClosingGID(gid)
				newClient.clearClosingGID(gid)
				_ = oldClient.Close()
				_ = newClient.Close()
				p0ogAssertNoResidual(t, s, "legacy gid share cleanup")
			}
		})
	}

	for _, mode := range p0ogModes() {
		mode := mode
		t.Run(mode+"/old-close-new-reuse", func(t *testing.T) {
			for iter := 0; iter < p0ogGIDReuseIterations; iter++ {
				s := p0ogNewServer(mode)
				oldClient := p0ogNewManualClient(s)

				entered := make(chan struct{})
				release := make(chan struct{})
				oldGIDCh := make(chan uint64, 1)
				oldTokenCh := make(chan uint64, 1)
				oldClient.SetOnClose(func(int64, string) error {
					oldGIDCh <- oldClient.closingGID.Load()
					oldTokenCh <- oldClient.closeOwnerToken.Load()
					close(entered)
					<-release
					return nil
				})

				oldCloseRes := make(chan error, 1)
				go func() { oldCloseRes <- oldClient.Close() }()
				p0ogWaitClosed(t, entered, "old client OnClose not entered")
				oldGID := p0ogWaitValue(t, oldGIDCh, "old closing gid not captured")
				oldToken := p0ogWaitValue(t, oldTokenCh, "old closing token not captured")
				if oldGID == 0 || oldToken == 0 {
					t.Fatalf("old closing identity = (%d,%d), want non-zero", oldGID, oldToken)
				}

				// New client reuses the old closing gid and receives a fresh epoch token.
				newClient := p0ogNewManualClient(s)
				newClient.storeClosingGID(oldGID)
				newToken := newClient.closeOwnerToken.Load()
				if newToken == 0 || newToken == oldToken {
					t.Fatalf("new client token = %d, old token = %d, want fresh distinct non-zero", newToken, oldToken)
				}
				if !p0ogQuery(s, oldGID) {
					t.Fatal("reused gid with active closing clients should match")
				}

				if mode == CloseOwnerIndexOwnerToken {
					// Exact token-gated removal of old epoch must preserve new client entry.
					idx := s.ownerTokenIndex()
					idx.removeCandidate(oldClient, oldGID, oldToken)
					cands := idx.candidates(oldGID)
					if _, ok := cands[oldClient]; ok {
						t.Fatal("old candidate not removed by exact (gid,token)")
					}
					if got := cands[newClient]; got != newToken {
						t.Fatalf("new candidate token = %d, want %d", got, newToken)
					}
					if len(cands) != 1 {
						t.Fatalf("candidate set len = %d, want 1 (old stale token cleanup)", len(cands))
					}
				} else {
					s.closingGIDMu.RLock()
					s.dropClosingGIDCandidateLocked(oldClient, oldGID)
					s.closingGIDMu.RUnlock()
					if n := shardingTestIndexCount(s, oldGID); n != 1 {
						t.Fatalf("legacy candidate cleanup left indexed clients = %d, want 1", n)
					}
				}

				close(release)
				if err := p0ogWaitValue(t, oldCloseRes, "old Close did not return"); err != nil {
					t.Fatalf("old Close err = %v", err)
				}
				if _, status := newClient.getConn(); status == ws.CLOSED {
					t.Fatal("new client unexpectedly marked closed by old close")
				}

				// Old close cleanup must not disturb new client's reused gid.
				if !p0ogQuery(s, oldGID) {
					t.Fatal("old close cleanup removed new client's reused gid match")
				}
				if newClient.closeOwnerToken.Load() != newToken {
					t.Fatalf("new token changed after old close: got %d want %d", newClient.closeOwnerToken.Load(), newToken)
				}
				if newClient.ownerServer.Load() != s {
					t.Fatal("new client owner lost after old close")
				}
				if mode == CloseOwnerIndexOwnerToken {
					cands := s.ownerTokenIndex().candidates(oldGID)
					if len(cands) != 1 {
						t.Fatalf("owner token candidates after old close len = %d, want 1", len(cands))
					}
					if got := cands[newClient]; got != newToken {
						t.Fatalf("owner token candidate = %d, want %d", got, newToken)
					}
				}
				if n := shardingTestIndexCount(s, oldGID); n != 1 {
					t.Fatalf("legacy index count after old close = %d, want 1", n)
				}

				newClient.clearClosingGID(oldGID)
				if p0ogQuery(s, oldGID) {
					t.Fatal("cleared reused gid still matched")
				}
				if err := newClient.Close(); err != nil {
					t.Fatalf("new Close err = %v", err)
				}
				p0ogAssertNoResidual(t, s, "old-close-new-reuse")
			}
		})
	}
}

// TestP0OwnerGIDSharedClientMultiServerReentrantStop covers one shared client across
// multiple servers: concurrent outer Stop on owner/shared servers and reentrant Stop
// from the client OnClose callback both detect the closing client and return bounded;
// an unaffected server stops normally without false positives; all servers converge
// without stale entries or client leaks.
func TestP0OwnerGIDSharedClientMultiServerReentrantStop(t *testing.T) {
	for _, mode := range p0ogModes() {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			for iter := 0; iter < p0ogSharedStopIterations; iter++ {
				owner := p0ogNewServer(mode)
				shared := p0ogNewServer(mode)
				unaffected := p0ogNewServer(mode)

				sharedClient := p0ogNewManualClient(owner)
				p0ogAttachOnly(shared, sharedClient)
				unrelated := p0ogNewManualClient(unaffected)

				entered := make(chan struct{})
				release := make(chan struct{})
				reentrant := make(chan [3]error, 1)
				closingGIDCh := make(chan uint64, 1)
				sharedClient.SetOnClose(func(int64, string) error {
					closingGIDCh <- sharedClient.closingGID.Load()
					close(entered)
					<-release
					var errs [3]error
					errs[0] = owner.Stop(context.Background())
					errs[1] = shared.Stop(context.Background())
					errs[2] = unaffected.Stop(context.Background())
					reentrant <- errs
					return nil
				})

				clientCloseRes := make(chan error, 1)
				go func() { clientCloseRes <- sharedClient.Close() }()
				p0ogWaitClosed(t, entered, "shared client OnClose not entered")
				gid := p0ogWaitValue(t, closingGIDCh, "shared closing gid not captured")

				outerOwner := make(chan error, 1)
				outerShared := make(chan error, 1)
				go func() { outerOwner <- owner.Stop(context.Background()) }()
				go func() { outerShared <- shared.Stop(context.Background()) }()
				waitFor(t, p0ogWaitBound, func() bool {
					owner.mu.Lock()
					ownerStopping := owner.stopping
					owner.mu.Unlock()
					shared.mu.Lock()
					sharedStopping := shared.stopping
					shared.mu.Unlock()
					return ownerStopping && sharedStopping
				}, "outer Stop did not enter stopping on both affected servers")

				close(release)
				if err := p0ogWaitValue(t, clientCloseRes, "shared client Close did not return"); err != nil {
					t.Fatalf("shared client Close err = %v", err)
				}
				errs := p0ogWaitValue(t, reentrant, "reentrant Stop results missing")
				if !errors.Is(errs[0], ErrStopFromClientCloseCallback) {
					t.Fatalf("owner reentrant Stop err = %v, want ErrStopFromClientCloseCallback", errs[0])
				}
				if !errors.Is(errs[1], ErrStopFromClientCloseCallback) {
					t.Fatalf("shared reentrant Stop err = %v, want ErrStopFromClientCloseCallback", errs[1])
				}
				if errs[2] != nil {
					t.Fatalf("unaffected server Stop err = %v, want nil (false positive?)", errs[2])
				}
				if err := p0ogWaitValue(t, outerOwner, "owner outer Stop did not return"); err != nil {
					t.Fatalf("owner outer Stop err = %v", err)
				}
				if err := p0ogWaitValue(t, outerShared, "shared outer Stop did not return"); err != nil {
					t.Fatalf("shared outer Stop err = %v", err)
				}

				for i, s := range []*WebSocketClientServer{owner, shared, unaffected} {
					p0ogAssertStopConverged(t, s, "shared multi-server")
					p0ogAssertNoResidual(t, s, "shared multi-server")
					s.mu.Lock()
					stopped := s.stopped
					s.mu.Unlock()
					if !stopped {
						t.Fatalf("server[%d] not stopped", i)
					}
				}
				if p0ogQuery(owner, gid) || p0ogQuery(shared, gid) || p0ogQuery(unaffected, gid) {
					t.Fatal("stale closing gid matched after all servers stopped")
				}
				if _, stale := shardingTestByClientGID(shared, sharedClient); stale {
					t.Fatal("stale shared candidate remained in secondary legacy index")
				}
				if sharedClient.ownerServer.Load() != nil || unrelated.ownerServer.Load() != nil {
					t.Fatal("client owner remained bound after stop")
				}
				if _, status := sharedClient.getConn(); status != ws.CLOSED {
					t.Fatalf("shared client status = %v, want CLOSED", status)
				}
			}
		})
	}
}

// TestP0OwnerGIDReentrantStopRetryAndLifecycle covers reentrant Stop from external
// OnClose and from the Stop close worker, plus repeated Stop retries after context
// cancellation and close timeout; lifecycle must converge with no deadlock.
func TestP0OwnerGIDReentrantStopRetryAndLifecycle(t *testing.T) {
	for _, mode := range p0ogModes() {
		mode := mode
		t.Run(mode+"/external-close", func(t *testing.T) {
			for iter := 0; iter < p0ogReentrantIterations; iter++ {
				s := p0ogNewServer(mode)
				c := p0ogNewManualClient(s)
				inner := make(chan error, 1)
				c.SetOnClose(func(int64, string) error {
					inner <- s.Stop(context.Background())
					return nil
				})
				closeRes := make(chan error, 1)
				go func() { closeRes <- c.Close() }()
				if err := p0ogWaitValue(t, closeRes, "external Close did not return"); err != nil {
					t.Fatalf("Close err = %v", err)
				}
				if err := p0ogWaitValue(t, inner, "reentrant Stop not invoked"); !errors.Is(err, ErrStopFromClientCloseCallback) {
					t.Fatalf("external OnClose reentrant Stop err = %v, want ErrStopFromClientCloseCallback", err)
				}
				s.mu.Lock()
				stopping, shutdown := s.stopping, s.shutdown
				s.mu.Unlock()
				if stopping || shutdown {
					t.Fatalf("early-return reentrant Stop mutated server state: stopping=%v shutdown=%v", stopping, shutdown)
				}
				if err := s.Stop(context.Background()); err != nil {
					t.Fatalf("retry Stop err = %v", err)
				}
				p0ogAssertStopConverged(t, s, "external reentrant Stop")
				p0ogAssertNoResidual(t, s, "external reentrant Stop")
			}
		})

		t.Run(mode+"/server-close-worker", func(t *testing.T) {
			for iter := 0; iter < p0ogReentrantIterations; iter++ {
				s := p0ogNewServer(mode)
				c := p0ogNewManualClient(s)
				inner := make(chan error, 1)
				c.SetOnClose(func(int64, string) error {
					inner <- s.Stop(context.Background())
					return nil
				})
				stopRes := make(chan error, 1)
				go func() { stopRes <- s.Stop(context.Background()) }()
				if err := p0ogWaitValue(t, stopRes, "outer Stop did not return"); err != nil {
					t.Fatalf("outer Stop err = %v", err)
				}
				if err := p0ogWaitValue(t, inner, "close-worker reentrant Stop not invoked"); err != nil {
					t.Fatalf("close-worker reentrant Stop err = %v, want nil", err)
				}
				p0ogAssertStopConverged(t, s, "server close worker reentrant Stop")
				p0ogAssertNoResidual(t, s, "server close worker reentrant Stop")
			}
		})

		t.Run(mode+"/retry-cancel", func(t *testing.T) {
			for iter := 0; iter < p0ogReentrantIterations; iter++ {
				s := p0ogNewServer(mode)
				c := p0ogNewManualClient(s)
				entered := make(chan struct{})
				release := make(chan struct{})
				var onCloseCalls atomic.Int32
				c.SetOnClose(func(int64, string) error {
					onCloseCalls.Add(1)
					close(entered)
					<-release
					return nil
				})

				stopCtx, cancel := context.WithCancel(context.Background())
				stopRes := make(chan error, 1)
				go func() { stopRes <- s.Stop(stopCtx) }()
				p0ogWaitClosed(t, entered, "OnClose not entered during stopped client close")

				// Concurrent/repeated retries with canceled contexts return bounded and leave pending state.
				cancel()
				if err := p0ogWaitValue(t, stopRes, "canceled Stop did not return"); !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled Stop err = %v, want context.Canceled", err)
				}
				for retry := 0; retry < 3; retry++ {
					rctx, rcancel := context.WithCancel(context.Background())
					rcancel()
					if err := s.Stop(rctx); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled retry #%d err = %v, want context.Canceled", retry, err)
					}
					s.mu.Lock()
					shutdown := s.shutdown
					s.mu.Unlock()
					if !shutdown {
						t.Fatalf("canceled Stop retry #%d lost shutdown/pending state", retry)
					}
				}

				close(release)
				waitFor(t, p0ogWaitBound, func() bool { return c.closeComplete() }, "client did not finish close after release")
				if err := s.Stop(context.Background()); err != nil {
					t.Fatalf("final retry Stop err = %v", err)
				}
				p0ogAssertStopConverged(t, s, "cancel retry Stop")
				p0ogAssertNoResidual(t, s, "cancel retry Stop")
				if got := onCloseCalls.Load(); got != 1 {
					t.Fatalf("OnClose calls = %d, want 1", got)
				}
				if err := s.Start(context.Background()); err != nil {
					t.Fatalf("Start after converged Stop err = %v", err)
				}
				if err := s.Stop(context.Background()); err != nil {
					t.Fatalf("Stop after restart err = %v", err)
				}
				p0ogAssertStopConverged(t, s, "restart Stop")
			}
		})

		t.Run(mode+"/retry-timeout", func(t *testing.T) {
			for iter := 0; iter < p0ogRetryTimeoutIterations; iter++ {
				s := p0ogNewServer(mode)
				s.CloseTimeout = 5 * time.Millisecond
				c := p0ogNewManualClient(s)
				entered := make(chan struct{})
				release := make(chan struct{})
				var onCloseCalls atomic.Int32
				c.SetOnClose(func(int64, string) error {
					onCloseCalls.Add(1)
					close(entered)
					<-release
					return nil
				})

				stopRes := make(chan error, 1)
				go func() { stopRes <- s.Stop(context.Background()) }()
				p0ogWaitClosed(t, entered, "OnClose not entered during timeout Stop")
				if err := p0ogWaitValue(t, stopRes, "timed-out Stop did not return"); !errors.Is(err, ws.ErrCloseTimeout) {
					t.Fatalf("timeout Stop err = %v, want ErrCloseTimeout", err)
				}
				s.mu.Lock()
				stopping, shutdown := s.stopping, s.shutdown
				s.mu.Unlock()
				if stopping || !shutdown {
					t.Fatalf("after timeout Stop state stopping=%v shutdown=%v, want false/true", stopping, shutdown)
				}
				// A second blocked timeout retry must also stay bounded and keep pending state.
				secondRes := make(chan error, 1)
				go func() { secondRes <- s.Stop(context.Background()) }()
				if err := p0ogWaitValue(t, secondRes, "second timed-out Stop did not return"); !errors.Is(err, ws.ErrCloseTimeout) {
					t.Fatalf("second timeout Stop err = %v, want ErrCloseTimeout", err)
				}

				close(release)
				waitFor(t, p0ogWaitBound, func() bool { return c.closeComplete() }, "client did not finish close after timeout release")
				if err := s.Stop(context.Background()); err != nil {
					t.Fatalf("final Stop after timeout err = %v", err)
				}
				p0ogAssertStopConverged(t, s, "timeout retry Stop")
				p0ogAssertNoResidual(t, s, "timeout retry Stop")
				if got := onCloseCalls.Load(); got != 1 {
					t.Fatalf("OnClose calls = %d, want 1", got)
				}
			}
		})
	}
}

// TestP0OwnerGIDConcurrentCloseQueryCleanup stresses concurrent client closes and
// closing-owner queries over reused GIDs on one server across repeated rounds, then
// asserts that both legacy and owner-token indexes are completely empty (no residual
// entries/map growth) and every client/owner is cleared.
func TestP0OwnerGIDConcurrentCloseQueryCleanup(t *testing.T) {
	for _, mode := range p0ogModes() {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			s := p0ogNewServer(mode)
			for round := 0; round < p0ogStressRounds; round++ {
				clients := make([]*ClientConnect, p0ogStressClientsPerRound)
				enteredCount := make(chan struct{}, p0ogStressClientsPerRound)
				release := make(chan struct{})
				closeGIDs := make(chan uint64, p0ogStressClientsPerRound)
				var entered atomic.Int32
				for i := range clients {
					c := p0ogNewManualClient(s)
					clients[i] = c
					c.SetOnClose(func(int64, string) error {
						closeGIDs <- c.closingGID.Load()
						entered.Add(1)
						enteredCount <- struct{}{}
						<-release
						return nil
					})
				}

				start := make(chan struct{})
				var queryWG sync.WaitGroup
				for w := 0; w < p0ogStressQueryWorkers; w++ {
					queryWG.Add(1)
					go func() {
						defer queryWG.Done()
						<-start
						for i := 0; i < p0ogStressQueryLoops; i++ {
							for g := 1; g <= p0ogStressGIDPool; g++ {
								_ = p0ogQuery(s, uint64(g))
							}
						}
					}()
				}

				var closeWG sync.WaitGroup
				closeErrs := make(chan error, len(clients))
				for i, c := range clients {
					i, c := i, c
					closeWG.Add(1)
					go func() {
						defer closeWG.Done()
						<-start
						for j := 0; j < p0ogStressOpsPerClient; j++ {
							gid := uint64(1 + (i+j)%p0ogStressGIDPool)
							c.storeClosingGID(gid)
							_ = p0ogQuery(s, gid)
							if j%2 == 0 {
								c.clearClosingGID(gid)
							} else {
								c.storeClosingGID(gid)
							}
						}
						// Close with a reused pool gid active so legacy/owner-token indexes
						// must survive concurrent query cleanup until the real close epoch.
						c.storeClosingGID(uint64(1 + i%p0ogStressGIDPool))
						closeErrs <- c.Close()
					}()
				}

				close(start)
				waitFor(t, p0ogWaitBound, func() bool {
					return entered.Load() == int32(len(clients))
				}, "not all concurrent closes entered OnClose")
				// Drain signals so senders cannot remain blocked.
				for i := 0; i < len(clients); i++ {
					p0ogWaitClosed(t, enteredCount, "OnClose entered signal missing")
				}
				close(release)
				closeWG.Wait()
				queryWG.Wait()
				for i := 0; i < len(clients); i++ {
					if err := p0ogWaitValue(t, closeErrs, "concurrent Close result missing"); err != nil {
						t.Fatalf("round %d concurrent Close err = %v", round, err)
					}
				}
				waitFor(t, p0ogWaitBound, func() bool { return p0ogClientsLen(s) == 0 }, "clients not removed after concurrent close")
				waitFor(t, p0ogWaitBound, func() bool {
					lg, lc := p0ogLegacyIndexEntries(s)
					og, oc := p0ogOwnerTokenEntries(s)
					return lg == 0 && lc == 0 && og == 0 && oc == 0
				}, "index entries not cleaned after concurrent close")

				for g := 1; g <= p0ogStressGIDPool; g++ {
					if p0ogQuery(s, uint64(g)) {
						t.Fatalf("round %d: stale pool gid %d matched after close", round, g)
					}
				}
				for i := 0; i < len(clients); i++ {
					gid := p0ogWaitValue(t, closeGIDs, "closing gid signal missing")
					if gid == 0 {
						t.Fatalf("round %d: OnClose observed zero closing gid", round)
					}
					if p0ogQuery(s, gid) {
						t.Fatalf("round %d: stale closed gid %d matched after close", round, gid)
					}
				}
				for i, c := range clients {
					if c.ownerServer.Load() != nil {
						t.Fatalf("round %d client[%d] owner remained bound", round, i)
					}
					if c.closingGID.Load() != 0 || c.closeOwnerToken.Load() != 0 {
						t.Fatalf("round %d client[%d] closing state residual gid=%d token=%d",
							round, i, c.closingGID.Load(), c.closeOwnerToken.Load())
					}
					if _, status := c.getConn(); status != ws.CLOSED {
						t.Fatalf("round %d client[%d] status = %v, want CLOSED", round, i, status)
					}
					if _, ok := shardingTestByClientGID(s, c); ok {
						t.Fatalf("round %d client[%d] residual legacy index entry", round, i)
					}
				}
				p0ogAssertNoResidual(t, s, "concurrent close/query round")
			}
			if err := s.Stop(context.Background()); err != nil {
				t.Fatalf("final Stop err = %v", err)
			}
			p0ogAssertStopConverged(t, s, "concurrent stress final Stop")
			p0ogAssertNoResidual(t, s, "concurrent stress final Stop")
		})
	}
}
