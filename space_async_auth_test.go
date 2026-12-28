package ws

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/broadcaststate"
)

func asyncSetAuthTimeout(srv *Server, d time.Duration) {
	h := srv.spaceBroadcastHubForUse()
	h.mu.Lock()
	h.cfg.authTimeout = d
	h.mu.Unlock()
}

func asyncReleaseOnce() (chan struct{}, func()) {
	release := make(chan struct{})
	var once sync.Once
	return release, func() { once.Do(func() { close(release) }) }
}

func TestSpaceBroadcastAuthConfigDefaultsValidateCloneAndLoad(t *testing.T) {
	cfg := &WSConfig{Addr: "auth-cfg"}
	cfg.ApplyDefaults()
	if cfg.SpaceBroadcastAuthWorkers != 4 || cfg.SpaceBroadcastAuthTimeoutSeconds != 2 {
		t.Fatalf("auth defaults mismatch: %+v", cfg)
	}
	cfg.SpaceBroadcastAuthWorkers = 8
	cfg.SpaceBroadcastAuthTimeoutSeconds = 7
	clone := cfg.Clone()
	if clone == cfg || clone.SpaceBroadcastAuthWorkers != 8 || clone.SpaceBroadcastAuthTimeoutSeconds != 7 {
		t.Fatalf("auth clone mismatch: %+v", clone)
	}
	clone.SpaceBroadcastAuthWorkers = 1
	clone.SpaceBroadcastAuthTimeoutSeconds = 1
	if cfg.SpaceBroadcastAuthWorkers != 8 || cfg.SpaceBroadcastAuthTimeoutSeconds != 7 {
		t.Fatal("auth clone mutation leaked")
	}

	valid := &WSConfig{
		Addr:                             "x",
		SpaceBroadcastAuthWorkers:        1,
		SpaceBroadcastAuthTimeoutSeconds: 1,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("auth lower boundary rejected: %v", err)
	}
	valid.SpaceBroadcastAuthWorkers = 64
	valid.SpaceBroadcastAuthTimeoutSeconds = 60
	if err := valid.Validate(); err != nil {
		t.Fatalf("auth upper boundary rejected: %v", err)
	}
	zeros := &WSConfig{Addr: "x"}
	zeros.ApplyDefaults()
	if err := zeros.Validate(); err != nil {
		t.Fatalf("auth defaults rejected: %v", err)
	}

	cases := []struct {
		name string
		code int32
		mod  func(*WSConfig)
	}{
		{"workers-high", ConfigErrorCodeSpaceBroadcastAuthWorkers, func(c *WSConfig) { c.SpaceBroadcastAuthWorkers = 65 }},
		{"workers-neg", ConfigErrorCodeSpaceBroadcastAuthWorkers, func(c *WSConfig) { c.SpaceBroadcastAuthWorkers = -1 }},
		{"timeout-high", ConfigErrorCodeSpaceBroadcastAuthTimeout, func(c *WSConfig) { c.SpaceBroadcastAuthTimeoutSeconds = 61 }},
		{"timeout-neg", ConfigErrorCodeSpaceBroadcastAuthTimeout, func(c *WSConfig) { c.SpaceBroadcastAuthTimeoutSeconds = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				c := &WSConfig{Addr: "x", SpaceBroadcastAsyncEnabled: enabled}
				tc.mod(c)
				err := c.Validate()
				if err == nil || !errors.Is(err, ErrConfigInvalid) {
					t.Fatalf("enabled=%v err=%v", enabled, err)
				}
				var werr *Error
				if !errors.As(err, &werr) || werr.Code != tc.code {
					t.Fatalf("enabled=%v code mismatch err=%v want=%d", enabled, err, tc.code)
				}
			}
		})
	}
	multi := &WSConfig{
		Addr:                             "x",
		SpaceBroadcastAuthWorkers:        100,
		SpaceBroadcastAuthTimeoutSeconds: 100,
	}
	var werr *Error
	if err := multi.Validate(); !errors.As(err, &werr) || werr.Code != ConfigErrorCodeSpaceBroadcastAuthWorkers {
		t.Fatalf("auth first-error priority mismatch: %v", err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")
	data := []byte(`{"addr":"load","space_broadcast_async_enabled":true,"space_broadcast_auth_workers":8,"space_broadcast_auth_timeout_seconds":7}`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if loaded.SpaceBroadcastAuthWorkers != 8 || loaded.SpaceBroadcastAuthTimeoutSeconds != 7 {
		t.Fatalf("LoadConfig auth fields mismatch: %+v", loaded)
	}
}

func TestSpaceBroadcastAuthDisabledDoesNotCreateExecutor(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastAsyncEnabled = false
		c.SpaceBroadcastAuthWorkers = 8
		c.SpaceBroadcastAuthTimeoutSeconds = 5
	})
	sp := asyncRegisterSpace(t, srv, "auth-disabled")
	_ = asyncJoinClient(t, srv, sp, 1)
	var calls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		calls.Add(1)
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	payload := []byte("x")
	if _, err := srv.SendAllSpaceBytesAsync(context.Background(), "auth-disabled", &payload); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("disabled auth submit err=%v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("disabled callback called %d times", calls.Load())
	}
	if srv.spaceBroadcastHubSnapshot() != nil {
		t.Fatal("disabled config must not create hub/auth executor")
	}
	stats := srv.Stats()
	if stats.SpaceBroadcastAuthActive != 0 || stats.SpaceBroadcastAuthResidual != 0 ||
		stats.SpaceBroadcastAuthTimeouts != 0 || stats.SpaceBroadcastAuthCapacityExhausted != 0 ||
		stats.SpaceBroadcastAuthRejected != 0 {
		t.Fatalf("disabled auth stats must be zero: %+v", stats)
	}
}

func TestSpaceBroadcastAuthAllowLockOutsideAndRejections(t *testing.T) {
	ctx := context.Background()

	t.Run("allow-lock-outside-enqueues", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-allow")
		c := asyncJoinClient(t, srv, sp, 1)
		var calls atomic.Int32
		var lockOK atomic.Bool
		sp.SetSpaceAuth(func(got *Client) bool {
			calls.Add(1)
			if got != c {
				return false
			}
			ok := true
			if !c.rwMutex.TryRLock() {
				ok = false
			} else {
				c.rwMutex.RUnlock()
			}
			if !sp.spaceMutex.TryRLock() {
				ok = false
			} else {
				sp.spaceMutex.RUnlock()
			}
			lockOK.Store(ok)
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		payload := []byte("auth-ok")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-allow", &payload)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Enqueued != 1 || res.Failed != 0 {
			t.Fatalf("allow res=%+v err=%v", res, err)
		}
		if calls.Load() != 1 || !lockOK.Load() {
			t.Fatalf("calls=%d lockOK=%v", calls.Load(), lockOK.Load())
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 || string(msgs[0].data) != "auth-ok" {
			t.Fatalf("allow msgs=%+v", msgs)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastAuthActive != 0 || stats.SpaceBroadcastAuthResidual != 0 ||
			stats.SpaceBroadcastAuthTimeouts != 0 || stats.SpaceBroadcastAuthCapacityExhausted != 0 ||
			stats.SpaceBroadcastAuthRejected != 0 {
			t.Fatalf("allow auth stats=%+v", stats)
		}
	})

	t.Run("deny-fail-closed", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-deny")
		c := asyncJoinClient(t, srv, sp, 1)
		sp.SetSpaceAuth(func(*Client) bool { return false })
		sp.SetRecheckAuthOnSend(true)
		payload := []byte("deny")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-deny", &payload)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Failed != 1 || res.Enqueued != 0 {
			t.Fatalf("deny res=%+v err=%v", res, err)
		}
		if len(res.Samples) != 1 || res.Samples[0].Category() != BroadcastErrorCategoryAuth ||
			!errors.Is(res.Samples[0], errSpaceBroadcastAuthDenied) {
			t.Fatalf("deny samples=%#v", res.Samples)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("deny enqueued %d", len(msgs))
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastAuthRejected != 1 || stats.SpaceBroadcastAuthActive != 0 ||
			stats.SpaceBroadcastAuthResidual != 0 {
			t.Fatalf("deny auth stats=%+v", stats)
		}
	})

	t.Run("panic-fail-closed-and-slot-reusable", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-panic")
		c := asyncJoinClient(t, srv, sp, 1)
		var deny atomic.Bool
		deny.Store(true)
		sp.SetSpaceAuth(func(*Client) bool {
			if deny.Load() {
				panic("auth boom")
			}
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		payload := []byte("panic")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-panic", &payload)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Failed != 1 || len(res.Samples) != 1 ||
			res.Samples[0].Category() != BroadcastErrorCategoryAuth ||
			!errors.Is(res.Samples[0], errSpaceBroadcastAuthPanic) {
			t.Fatalf("panic res=%+v err=%v", res, err)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastAuthRejected != 1 || stats.SpaceBroadcastAuthActive != 0 ||
			stats.SpaceBroadcastAuthResidual != 0 {
			t.Fatalf("panic auth stats=%+v", stats)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("panic enqueued %d", len(msgs))
		}
		deny.Store(false)
		sp.SetSpaceAuth(func(*Client) bool { return true })
		payload2 := []byte("after-panic")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-panic", &payload2)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := task2.Wait(ctx)
		if err != nil || res2.Enqueued != 1 {
			t.Fatalf("after panic res=%+v err=%v", res2, err)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 || string(msgs[0].data) != "after-panic" {
			t.Fatalf("after panic msgs=%+v", msgs)
		}
	})

	t.Run("require-auth-rejected-by-final-check", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-require")
		c := asyncJoinClient(t, srv, sp, 1)
		sp.SetSpaceAuth(func(*Client) bool { return true })
		sp.SetRecheckAuthOnSend(true)
		sp.SetRequireAuth(true)
		payload := []byte("req")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-require", &payload)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Failed != 1 || len(res.Samples) != 1 ||
			!errors.Is(res.Samples[0], ErrNotAuthenticated) ||
			res.Samples[0].Category() != BroadcastErrorCategoryNotAuthenticated {
			t.Fatalf("require res=%+v err=%v", res, err)
		}
		if srv.Stats().SpaceBroadcastAuthRejected != 1 {
			t.Fatalf("require auth stats=%+v", srv.Stats())
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("require enqueued %d", len(msgs))
		}
	})

	t.Run("membership-exit-in-callback-rechecked", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-exit")
		c := asyncJoinClient(t, srv, sp, 1)
		sp.SetSpaceAuth(func(got *Client) bool {
			if err := got.ExitSpace("auth-exit"); err != nil {
				return false
			}
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		payload := []byte("exit")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-exit", &payload)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Skipped != 1 || res.Enqueued != 0 {
			t.Fatalf("exit recheck res=%+v err=%v", res, err)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("exit enqueued %d", len(msgs))
		}
	})
}

func TestSpaceBroadcastAuthTimeoutLateTrueResidualAndSlotHeld(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 1
		c.SpaceBroadcastAuthWorkers = 1
	})
	asyncSetAuthTimeout(srv, 100*time.Millisecond)
	sp := asyncRegisterSpace(t, srv, "auth-timeout")
	c := asyncJoinClient(t, srv, sp, 1)
	entered := make(chan struct{})
	release, releaseFn := asyncReleaseOnce()
	defer releaseFn()
	var calls atomic.Int32
	var enteredOnce sync.Once
	sp.SetSpaceAuth(func(*Client) bool {
		n := calls.Add(1)
		if n == 1 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return true
	})
	sp.SetRecheckAuthOnSend(true)

	p1 := []byte("first")
	task1, err := srv.SendAllSpaceBytesAsync(ctx, "auth-timeout", &p1)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("auth callback did not start")
	}
	asyncWaitFor(t, "auth active not observed", func() bool {
		st := srv.Stats()
		return st.SpaceBroadcastAuthActive == 1 && st.SpaceBroadcastAuthResidual == 0
	})
	p2 := []byte("second")
	task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-timeout", &p2)
	if err != nil {
		t.Fatal(err)
	}
	res1, err1 := task1.Wait(ctx)
	if err1 != nil || res1.Failed != 1 || len(res1.Samples) != 1 ||
		res1.Samples[0].Category() != BroadcastErrorCategoryAuth ||
		!errors.Is(res1.Samples[0], errSpaceBroadcastAuthTimeout) {
		t.Fatalf("task1 timeout res=%+v err=%v", res1, err1)
	}
	st := srv.Stats()
	if st.SpaceBroadcastAuthTimeouts != 1 || st.SpaceBroadcastAuthActive != 1 ||
		st.SpaceBroadcastAuthResidual != 1 || st.SpaceBroadcastAuthRejected < 1 {
		t.Fatalf("after timeout stats=%+v", st)
	}
	if st.SpaceBroadcastAuthResidual > 1 {
		t.Fatalf("residual exceeds workers: %+v", st)
	}
	res2, err2 := task2.Wait(ctx)
	if err2 != nil || res2.Failed != 1 || len(res2.Samples) != 1 ||
		!errors.Is(res2.Samples[0], ErrSpaceBroadcastAuthCapacity) ||
		res2.Samples[0].Category() != BroadcastErrorCategoryAuth {
		t.Fatalf("task2 capacity res=%+v err=%v", res2, err2)
	}
	st = srv.Stats()
	if st.SpaceBroadcastAuthCapacityExhausted != 1 || st.SpaceBroadcastAuthRejected != 2 ||
		st.SpaceBroadcastAuthActive != 1 || st.SpaceBroadcastAuthResidual != 1 {
		t.Fatalf("after capacity stats=%+v", st)
	}
	if msgs := asyncDrainClient(c); len(msgs) != 0 {
		t.Fatalf("timeout/capacity enqueued %d", len(msgs))
	}
	releaseFn()
	asyncWaitFor(t, "residual callback did not release slot", func() bool {
		st := srv.Stats()
		return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
	})
	if msgs := asyncDrainClient(c); len(msgs) != 0 {
		t.Fatalf("late true enqueued %d", len(msgs))
	}

	p3 := []byte("third")
	task3, err := srv.SendAllSpaceBytesAsync(ctx, "auth-timeout", &p3)
	if err != nil {
		t.Fatal(err)
	}
	res3, err3 := task3.Wait(ctx)
	if err3 != nil || res3.Enqueued != 1 {
		t.Fatalf("task3 res=%+v err=%v", res3, err3)
	}
	if msgs := asyncDrainClient(c); len(msgs) != 1 || string(msgs[0].data) != "third" {
		t.Fatalf("task3 msgs=%+v", msgs)
	}
	st = srv.Stats()
	if st.SpaceBroadcastAuthTimeouts != 1 || st.SpaceBroadcastAuthCapacityExhausted != 1 ||
		st.SpaceBroadcastAuthRejected != 2 || st.SpaceBroadcastAuthActive != 0 ||
		st.SpaceBroadcastAuthResidual != 0 {
		t.Fatalf("final auth stats=%+v", st)
	}
}

func TestSpaceBroadcastAuthResidualBoundedWithMultipleSlots(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastAuthWorkers = 2
	})
	asyncSetAuthTimeout(srv, 100*time.Millisecond)
	sp := asyncRegisterSpace(t, srv, "auth-residual")
	clients := []*Client{
		asyncJoinClient(t, srv, sp, 1),
		asyncJoinClient(t, srv, sp, 2),
		asyncJoinClient(t, srv, sp, 3),
	}
	entered := make(chan struct{})
	release, releaseFn := asyncReleaseOnce()
	defer releaseFn()
	var started atomic.Int32
	var enterOnce sync.Once
	sp.SetSpaceAuth(func(*Client) bool {
		if started.Add(1) >= 2 {
			enterOnce.Do(func() { close(entered) })
		}
		<-release
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	p := []byte("residual")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-residual", &p)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("auth callbacks did not start")
	}
	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != 3 || res.Failed != 3 || res.Enqueued != 0 {
		t.Fatalf("residual res=%+v err=%v", res, err)
	}
	var capacitySamples int
	for _, sample := range res.Samples {
		if sample.Category() != BroadcastErrorCategoryAuth {
			t.Fatalf("sample category=%v", sample.Category())
		}
		if errors.Is(sample, ErrSpaceBroadcastAuthCapacity) {
			capacitySamples++
		}
	}
	if capacitySamples != 1 {
		t.Fatalf("capacity samples=%d samples=%#v", capacitySamples, res.Samples)
	}
	st := srv.Stats()
	if st.SpaceBroadcastAuthActive != 2 || st.SpaceBroadcastAuthResidual != 2 ||
		st.SpaceBroadcastAuthTimeouts != 2 || st.SpaceBroadcastAuthCapacityExhausted != 1 ||
		st.SpaceBroadcastAuthRejected != 3 {
		t.Fatalf("residual stats=%+v", st)
	}
	if st.SpaceBroadcastAuthResidual > 2 || st.SpaceBroadcastAuthActive > 2 {
		t.Fatalf("residual exceeds configured workers: %+v", st)
	}
	if started.Load() != 2 {
		t.Fatalf("callbacks started=%d", started.Load())
	}
	releaseFn()
	asyncWaitFor(t, "residual callbacks did not return", func() bool {
		st := srv.Stats()
		return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
	})
	for _, c := range clients {
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("client %d late msgs=%d", c.ID, len(msgs))
		}
	}
}

func TestSpaceBroadcastAuthPolicyVersionAndFIFO(t *testing.T) {
	ctx := context.Background()

	t.Run("set-space-auth-version-old-late-true-rejected-new-task-uses-new", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-version")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var oldCalls, newCalls atomic.Int32
		sp.SetSpaceAuth(func(*Client) bool {
			oldCalls.Add(1)
			close(entered)
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p1 := []byte("old")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "auth-version", &p1)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("old auth callback did not start")
		}
		sp.SetSpaceAuth(func(*Client) bool {
			newCalls.Add(1)
			return true
		})
		p2 := []byte("new")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-version", &p2)
		if err != nil {
			t.Fatal(err)
		}
		releaseFn()
		res1, err1 := task1.Wait(ctx)
		if err1 != nil || res1.Failed != 1 || len(res1.Samples) != 1 ||
			!errors.Is(res1.Samples[0], errSpaceBroadcastAuthPolicyChanged) ||
			res1.Samples[0].Category() != BroadcastErrorCategoryAuth {
			t.Fatalf("old task res=%+v err=%v", res1, err1)
		}
		if oldCalls.Load() != 1 || newCalls.Load() != 0 {
			t.Fatalf("old task calls old=%d new=%d", oldCalls.Load(), newCalls.Load())
		}
		res2, err2 := task2.Wait(ctx)
		if err2 != nil || res2.Enqueued != 1 {
			t.Fatalf("new task res=%+v err=%v", res2, err2)
		}
		if oldCalls.Load() != 1 || newCalls.Load() != 1 {
			t.Fatalf("new task calls old=%d new=%d", oldCalls.Load(), newCalls.Load())
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 || string(msgs[0].data) != "new" {
			t.Fatalf("version msgs=%+v", msgs)
		}
		if srv.Stats().SpaceBroadcastAuthRejected != 1 {
			t.Fatalf("version stats=%+v", srv.Stats())
		}
	})

	t.Run("same-space-same-recipient-fifo-across-auth-tasks", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-fifo")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var calls atomic.Int32
		sp.SetSpaceAuth(func(*Client) bool {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p1 := []byte("first")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "auth-fifo", &p1)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first auth callback did not start")
		}
		p2 := []byte("second")
		task2, err := srv.SendAllSpaceBytesAsync(ctx, "auth-fifo", &p2)
		if err != nil {
			t.Fatal(err)
		}
		task2.mu.Lock()
		started := task2.snapshotStarted
		task2.mu.Unlock()
		if started {
			t.Fatal("second task must wait for first auth task to settle")
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("second task enqueued before first settled: %d", len(msgs))
		}
		releaseFn()
		res1, err1 := task1.Wait(ctx)
		if err1 != nil || res1.Enqueued != 1 {
			t.Fatalf("fifo task1 res=%+v err=%v", res1, err1)
		}
		res2, err2 := task2.Wait(ctx)
		if err2 != nil || res2.Enqueued != 1 {
			t.Fatalf("fifo task2 res=%+v err=%v", res2, err2)
		}
		msgs := asyncDrainClient(c)
		if len(msgs) != 2 || string(msgs[0].data) != "first" || string(msgs[1].data) != "second" {
			t.Fatalf("fifo msgs=%+v", msgs)
		}
	})
}

func TestSpaceBroadcastAuthWaitReentrancy(t *testing.T) {
	ctx := context.Background()

	t.Run("callback-same-goroutine-wait-returns-would-block", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-wait")
		c := asyncJoinClient(t, srv, sp, 1)
		gate := make(chan struct{})
		waitFailCh := make(chan error, 1)
		var task *BroadcastTask
		sp.SetSpaceAuth(func(*Client) bool {
			<-gate
			res, err := task.Wait(ctx)
			if res != nil {
				waitFailCh <- errors.New("callback Wait returned non-nil result")
				return false
			}
			waitFailCh <- err
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("wait")
		var err error
		task, err = srv.SendAllSpaceBytesAsync(ctx, "auth-wait", &p)
		if err != nil {
			t.Fatal(err)
		}
		close(gate)
		res, err := task.Wait(ctx)
		if err != nil || res.Enqueued != 1 {
			t.Fatalf("task res=%+v err=%v", res, err)
		}
		if gotErr := <-waitFailCh; !errors.Is(gotErr, ErrWouldBlock) {
			t.Fatalf("callback Wait err=%v want ErrWouldBlock", gotErr)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 {
			t.Fatalf("wait msgs=%d", len(msgs))
		}
	})

	t.Run("residual-callback-wait-after-task-settled-returns-would-block", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 80*time.Millisecond)
		sp := asyncRegisterSpace(t, srv, "auth-wait-residual")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		gate := make(chan struct{})
		waitErrCh := make(chan error, 1)
		var task *BroadcastTask
		var enterOnce sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			enterOnce.Do(func() { close(entered) })
			<-gate
			_, err := task.Wait(ctx)
			waitErrCh <- err
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("wait-residual")
		var err error
		task, err = srv.SendAllSpaceBytesAsync(ctx, "auth-wait-residual", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		type waitOutcome struct {
			res *BroadcastResult
			err error
		}
		extCh := make(chan waitOutcome, 1)
		go func() {
			r, e := task.Wait(ctx)
			extCh <- waitOutcome{res: r, err: e}
		}()
		select {
		case got := <-extCh:
			t.Fatalf("external Wait returned too early: %+v", got)
		case <-time.After(20 * time.Millisecond):
		}
		got := <-extCh
		if got.err != nil || got.res == nil || got.res.Failed != 1 {
			t.Fatalf("external Wait res=%+v err=%v", got.res, got.err)
		}
		if got.err != nil && errors.Is(got.err, ErrWouldBlock) {
			t.Fatal("external Wait must not return ErrWouldBlock")
		}
		if srv.Stats().SpaceBroadcastAuthResidual != 1 {
			t.Fatalf("expected residual callback: %+v", srv.Stats())
		}
		close(gate)
		if gotErr := <-waitErrCh; !errors.Is(gotErr, ErrWouldBlock) {
			t.Fatalf("residual callback Wait err=%v want ErrWouldBlock", gotErr)
		}
		asyncWaitFor(t, "residual callback did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("residual wait enqueued %d", len(msgs))
		}
	})

	t.Run("child-goroutine-cannot-be-detected-and-waits-normally", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-wait-child")
		c := asyncJoinClient(t, srv, sp, 1)
		childReady := make(chan struct{})
		childResult := make(chan error, 1)
		var task *BroadcastTask
		sp.SetSpaceAuth(func(*Client) bool {
			go func() {
				close(childReady)
				_, err := task.Wait(ctx)
				childResult <- err
			}()
			<-childReady
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("child")
		var err error
		task, err = srv.SendAllSpaceBytesAsync(ctx, "auth-wait-child", &p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Enqueued != 1 {
			t.Fatalf("child task res=%+v err=%v", res, err)
		}
		if gotErr := <-childResult; gotErr != nil {
			t.Fatalf("child Wait err=%v want nil", gotErr)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 {
			t.Fatalf("child msgs=%d", len(msgs))
		}
	})
}

func TestSpaceBroadcastAuthLifecycleCancelStopDeleteAndContext(t *testing.T) {
	t.Run("cancel-auth-task", func(t *testing.T) {
		ctx := context.Background()
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-cancel")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var once sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			once.Do(func() { close(entered) })
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("cancel")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-cancel", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		task.Cancel()
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrBroadcastCanceled) || res.Canceled != 1 || res.Enqueued != 0 {
			t.Fatalf("cancel res=%+v err=%v", res, err)
		}
		st := srv.Stats()
		if st.SpaceBroadcastAuthActive != 1 || st.SpaceBroadcastAuthResidual != 1 {
			t.Fatalf("cancel stats=%+v", st)
		}
		releaseFn()
		asyncWaitFor(t, "cancel callback did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("cancel enqueued %d", len(msgs))
		}
	})

	t.Run("delete-space-does-not-wait-hung-auth", func(t *testing.T) {
		ctx := context.Background()
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-delete")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var once sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			once.Do(func() { close(entered) })
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("delete")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-delete", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		if err := srv.DeleteSpace("auth-delete"); err != nil {
			t.Fatalf("DeleteSpace: %v", err)
		}
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrSpaceDeleted) || res.Deleted != 1 || res.Enqueued != 0 {
			t.Fatalf("delete res=%+v err=%v", res, err)
		}
		if srv.Stats().SpaceBroadcastDeleted != 1 {
			t.Fatalf("delete stats=%+v", srv.Stats())
		}
		releaseFn()
		asyncWaitFor(t, "delete callback did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("delete enqueued %d", len(msgs))
		}
	})

	t.Run("stop-returns-without-waiting-hung-auth", func(t *testing.T) {
		ctx := context.Background()
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-stop")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var once sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			once.Do(func() { close(entered) })
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("stop")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-stop", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := srv.Stop(stopCtx); err != nil {
			t.Fatalf("Stop returned err=%v", err)
		}
		res, err := task.Wait(ctx)
		if !errors.Is(err, ErrServerClosed) || res.Canceled != 1 || res.Enqueued != 0 {
			t.Fatalf("stop res=%+v err=%v", res, err)
		}
		st := srv.Stats()
		if st.SpaceBroadcastAuthActive != 1 || st.SpaceBroadcastAuthResidual != 1 {
			t.Fatalf("stop stats=%+v", st)
		}
		releaseFn()
		asyncWaitFor(t, "stop callback did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("stop enqueued %d", len(msgs))
		}
	})

	t.Run("task-context-cancel-settles-auth", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-ctx")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var once sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			once.Do(func() { close(entered) })
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		taskCtx, cancel := context.WithCancel(context.Background())
		p := []byte("ctx")
		task, err := srv.SendAllSpaceBytesAsync(taskCtx, "auth-ctx", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		cancel()
		res, err := task.Wait(context.Background())
		if !errors.Is(err, context.Canceled) || res.Canceled != 1 || res.Enqueued != 0 {
			t.Fatalf("ctx cancel res=%+v err=%v", res, err)
		}
		releaseFn()
		asyncWaitFor(t, "ctx cancel callback did not exit", func() bool {
			st := srv.Stats()
			return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
		})
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("ctx cancel enqueued %d", len(msgs))
		}
	})

	t.Run("client-closed-during-auth-skipped", func(t *testing.T) {
		ctx := context.Background()
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
		asyncSetAuthTimeout(srv, 5*time.Second)
		sp := asyncRegisterSpace(t, srv, "auth-close")
		c := asyncJoinClient(t, srv, sp, 1)
		entered := make(chan struct{})
		release, releaseFn := asyncReleaseOnce()
		defer releaseFn()
		var once sync.Once
		sp.SetSpaceAuth(func(*Client) bool {
			once.Do(func() { close(entered) })
			<-release
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		p := []byte("close")
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-close", &p)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("callback did not start")
		}
		asyncSetStatus(c, CLOSED)
		releaseFn()
		res, err := task.Wait(ctx)
		if err != nil || res.Skipped != 1 || res.Enqueued != 0 {
			t.Fatalf("client closed res=%+v err=%v", res, err)
		}
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			t.Fatalf("client closed enqueued %d", len(msgs))
		}
	})
}

func TestSpaceBroadcastAuthHelperCoverage(t *testing.T) {
	var nilTask *BroadcastTask
	if nilTask.inAuthCallback(1) {
		t.Fatal("nil task inAuthCallback")
	}
	task := &BroadcastTask{}
	if task.inAuthCallback(0) {
		t.Fatal("zero gid inAuthCallback")
	}
	nilTask.registerAuthCallback(1)
	nilTask.unregisterAuthCallback(1)
	task.registerAuthCallback(0)
	task.unregisterAuthCallback(0)
	task.registerAuthCallback(7)
	task.registerAuthCallback(7)
	if !task.inAuthCallback(7) {
		t.Fatal("gid should be registered")
	}
	task.unregisterAuthCallback(7)
	if !task.inAuthCallback(7) {
		t.Fatal("nested gid registration should remain")
	}
	task.unregisterAuthCallback(7)
	if task.inAuthCallback(7) {
		t.Fatal("gid should be unregistered")
	}

	h := &spaceBroadcastHub{}
	h.submitAuthRequest(nil, nil, 0, spaceMember{})
	var nilHub *spaceBroadcastHub
	nilHub.submitAuthRequest(&BroadcastTask{}, nil, 0, spaceMember{})

	if isAsyncAuthRejection(nil) || isAsyncAuthRejection(errors.New("other")) {
		t.Fatal("non-auth error misclassified")
	}
	for _, err := range []error{
		errSpaceBroadcastAuthPolicyChanged,
		errSpaceBroadcastAuthNotBound,
		ErrNotAuthenticated,
	} {
		if !isAsyncAuthRejection(err) {
			t.Fatalf("auth error %v not detected", err)
		}
	}

	directHub := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, queueSize: 16, queueBytes: 1 << 20, maxSpaces: 8, maxErrorSamples: 64, authWorkers: 1, authTimeout: time.Second},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{AuthWorkers: 1, MaxErrorSamples: 64}),
	}
	legacyTask := newDirectTask(context.Background(), nil)
	legacyTask.maxSamples = 10
	directHub.recordAsyncSendResult(legacyTask, 1, asyncSendResult{status: asyncSendAuthUnsupported})
	if !legacyTask.authUnsupported.Load() || legacyTask.result.Failed != 1 {
		t.Fatalf("legacy auth unsupported outcome=%+v", legacyTask.result)
	}
	abortTask := newDirectTask(context.Background(), nil)
	abortTask.maxSamples = 10
	directHub.recordAsyncSendResult(abortTask, 2, asyncSendResult{status: asyncSendAborted, err: errors.New("aborted-no-flag")})
	if abortTask.result.Failed != 1 {
		t.Fatalf("aborted fallback outcome=%+v", abortTask.result)
	}
	abortFlagTask := newDirectTask(context.Background(), nil)
	abortFlagTask.maxSamples = 10
	abortFlagTask.cancelRequested.Store(true)
	directHub.recordAsyncSendResult(abortFlagTask, 3, asyncSendResult{status: asyncSendAborted})
	if abortFlagTask.result.Canceled != 1 {
		t.Fatalf("aborted flag outcome=%+v", abortFlagTask.result)
	}

	// finishAuthAborted fallback 与 completeAuth/completeBatch 组合。
	abortedTask := newDirectTask(context.Background(), nil)
	abortedTask.snapshotTaken = true
	abortedTask.result.Recipients = 1
	abortedTask.pendingAuth = 1
	abortedTask.pendingBatches = 1
	abortedReq := &broadcastAuthRequest{
		hub:    directHub,
		task:   abortedTask,
		space:  &Space{},
		member: spaceMember{id: 9},
	}
	abortedReq.mu.Lock()
	abortedReq.callbackReturned = true
	abortedReq.mu.Unlock()
	directHub.finishAuthAborted(abortedReq)
	if abortedTask.result.Canceled != 1 {
		t.Fatalf("fallback abort outcome=%+v", abortedTask.result)
	}
	directHub.completeBatch(abortedTask)
	if _, err := abortedTask.Wait(context.Background()); err != nil {
		t.Fatalf("fallback abort Wait err=%v", err)
	}

	// pendingAuth 已为 0 的 completeAuth 保护分支。
	zeroTask := newDirectTask(context.Background(), nil)
	zeroTask.pendingBatches = 1
	directHub.completeAuth(zeroTask)
	zeroTask.mu.Lock()
	if zeroTask.finishing {
		zeroTask.mu.Unlock()
		t.Fatal("pendingBatches > 0 must not finish")
	}
	zeroTask.mu.Unlock()
	directHub.completeBatch(zeroTask)

	// finishAuthResult req.space == nil 分支。
	nilSpaceTask := newDirectTask(context.Background(), nil)
	nilSpaceTask.snapshotTaken = true
	nilSpaceTask.result.Recipients = 1
	nilSpaceTask.pendingAuth = 1
	nilSpaceTask.pendingBatches = 1
	nilSpaceReq := &broadcastAuthRequest{
		hub:    directHub,
		task:   nilSpaceTask,
		member: spaceMember{id: 10},
	}
	directHub.finishAuthResult(nilSpaceReq, broadcastAuthResult{allowed: true})
	if nilSpaceTask.result.Failed != 1 || directHub.hub.Stats().AuthRejected != 1 {
		t.Fatalf("nil space auth outcome=%+v rejected=%d", nilSpaceTask.result, directHub.hub.Stats().AuthRejected)
	}
	directHub.completeBatch(nilSpaceTask)
	if _, err := nilSpaceTask.Wait(context.Background()); err != nil {
		t.Fatalf("nil space auth Wait err=%v", err)
	}

	// finishAuthResult 任务已中止分支。
	abortedResultTask := newDirectTask(context.Background(), nil)
	abortedResultTask.snapshotTaken = true
	abortedResultTask.result.Recipients = 1
	abortedResultTask.pendingAuth = 1
	abortedResultTask.pendingBatches = 1
	abortedResultTask.cancelRequested.Store(true)
	abortedResultReq := &broadcastAuthRequest{
		hub:    directHub,
		task:   abortedResultTask,
		space:  &Space{},
		member: spaceMember{id: 12},
	}
	directHub.finishAuthResult(abortedResultReq, broadcastAuthResult{allowed: true})
	if abortedResultTask.result.Canceled != 1 {
		t.Fatalf("aborted result outcome=%+v", abortedResultTask.result)
	}
	directHub.completeBatch(abortedResultTask)
	if _, err := abortedResultTask.Wait(context.Background()); !errors.Is(err, ErrBroadcastCanceled) {
		t.Fatalf("aborted result Wait err=%v", err)
	}

	// 最终锁域 helper 的 policyVersion 版本失配分支。
	srv := asyncTestServer(t, nil)
	versionSpace := asyncRegisterSpace(t, srv, "auth-version-helper")
	versionClient := asyncJoinClient(t, srv, versionSpace, 13)
	versionToken := testSpaceToken(versionSpace, versionClient.ID)
	versionSpace.SetSpaceAuth(func(*Client) bool { return true })
	versionTask := newDirectTask(context.Background(), versionSpace)
	versionTask.authBound = true
	versionTask.authVersion = 0
	if res := versionClient.sendPreparedForSpaceAsync(versionSpace, versionToken, 0, []byte("x"), false, nil, versionTask); res.status != asyncSendFailed ||
		!errors.Is(res.err, errSpaceBroadcastAuthPolicyChanged) {
		t.Fatalf("helper version status=%v err=%v", res.status, res.err)
	}

	// handleAuthCallbackResult timer 已到期分支。
	timeoutTask := newDirectTask(context.Background(), nil)
	timeoutTask.snapshotTaken = true
	timeoutTask.result.Recipients = 1
	timeoutTask.pendingAuth = 1
	timeoutTask.pendingBatches = 1
	timeoutReq := &broadcastAuthRequest{
		hub:    directHub,
		task:   timeoutTask,
		space:  &Space{},
		member: spaceMember{id: 11},
	}
	timeoutReq.mu.Lock()
	timeoutReq.callbackReturned = true
	timeoutReq.mu.Unlock()
	expired := time.NewTimer(-time.Second)
	<-expired.C
	directHub.handleAuthCallbackResult(timeoutReq, broadcastAuthResult{allowed: true}, expired)
	if timeoutTask.result.Failed != 1 || directHub.hub.Stats().AuthTimeouts != 1 {
		t.Fatalf("expired timer outcome=%+v timeouts=%d", timeoutTask.result, directHub.hub.Stats().AuthTimeouts)
	}
	directHub.completeBatch(timeoutTask)
	if _, err := timeoutTask.Wait(context.Background()); err != nil {
		t.Fatalf("expired timer Wait err=%v", err)
	}
}

func TestSpaceBroadcastAuthStopNoLeak(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 2
		c.SpaceBroadcastAuthWorkers = 4
	})
	sp := asyncRegisterSpace(t, srv, "auth-leak")
	for i := int64(1); i <= 3; i++ {
		_ = asyncJoinClient(t, srv, sp, i)
	}
	var calls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		calls.Add(1)
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	p := []byte("leak")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-leak", &p)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil || res.Enqueued != 3 {
		t.Fatalf("leak res=%+v err=%v", res, err)
	}
	stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	asyncWaitFor(t, "auth callbacks did not finish", func() bool {
		st := srv.Stats()
		return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
	})
	asyncVerifyNoLeaks(t)
}
