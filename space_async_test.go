package ws

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/goleakutil"
	"go.uber.org/goleak"
)

// ==================== helpers ====================

func asyncTestServer(t *testing.T, mutate func(*WSConfig)) *Server {
	t.Helper()
	cfg := &WSConfig{
		Addr:                       "async-test",
		SendQueueSize:              128,
		MaxQueuedBytes:             64 * 1024 * 1024,
		SpaceBroadcastAsyncEnabled: true,
	}
	if mutate != nil {
		mutate(cfg)
	}
	srv := &Server{
		cfg:         cfg,
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		OnClosed:    func(*Client) error { return nil },
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func asyncRegisterSpace(t *testing.T, srv *Server, name string) *Space {
	t.Helper()
	sp, err := NewSpace(name, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	return sp
}

func asyncJoinClient(t *testing.T, srv *Server, sp *Space, id int64) *Client {
	t.Helper()
	c := newTestAsyncClient(id, &websocket.Conn{}, srv)
	if sp != nil {
		if err := sp.Join(c); err != nil {
			t.Fatalf("join client %d: %v", id, err)
		}
	}
	return c
}

func newTestAsyncClient(id int64, conn *websocket.Conn, srv *Server) *Client {
	c := NewWebSocketClient(id, "async", "/", PC_WEB, conn, srv)
	c.OnError = func(EventError, error) {}
	// 既有空间异步广播/预算测试围绕 v1 原始帧断言；显式固定 v1。
	// 协议 v2 测试通过 setRootClientProtocol 显式覆盖。
	setRootClientProtocol(c, "v1", false)
	// 禁用写协程，便于确定性检查发送队列条目与预算。
	c.sendOnce.Do(func() {})
	return c
}

func asyncDrainClient(c *Client) []outboundMessage {
	return testSendDrain(c, true)
}

func asyncSetStatus(c *Client, status ClientStatus) {
	if c == nil || c.rwMutex == nil {
		return
	}
	c.rwMutex.Lock()
	testSetClientStatus(c, status)
	c.rwMutex.Unlock()
}

func asyncInsertRawMember(sp *Space, id int64, c *Client) {
	if sp == nil {
		return
	}
	a, name := sp.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.key(name)
	token, err := a.manager.JoinAllocated(key, id)
	if err != nil {
		return
	}
	if a.memberClients[key] == nil {
		a.memberClients[key] = make(map[int64]*Client)
	}
	a.memberClients[key][id] = c
	if c != nil {
		a.clients[c.ID] = c
		if c.spaceRefs != nil {
			c.spaceRefs.Set(name, sp)
		}
	}
	_ = token
}

func asyncWaitTaskDispatched(t *testing.T, task *BroadcastTask) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		task.mu.Lock()
		done := task.finished || (task.snapshotTaken && task.dispatchComplete)
		task.mu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("task dispatch did not complete in time")
		}
		runtime.Gosched()
	}
}

func asyncWaitTaskSnapshot(t *testing.T, task *BroadcastTask) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		task.mu.Lock()
		done := task.snapshotTaken || task.finished
		task.mu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("task snapshot did not complete in time")
		}
		runtime.Gosched()
	}
}

func asyncWaitFor(t *testing.T, msg string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		runtime.Gosched()
	}
}

func asyncPayload(v *[]byte) *[]byte { return v }

// ==================== config / disabled ====================

func TestSpaceBroadcastConfigDefaultsValidateCloneAndLoad(t *testing.T) {
	cfg := &WSConfig{Addr: "cfg"}
	cfg.ApplyDefaults()
	if cfg.SpaceBroadcastAsyncEnabled {
		t.Fatal("SpaceBroadcastAsyncEnabled default should be false")
	}
	if cfg.SpaceBroadcastWorkers != 4 || cfg.SpaceBroadcastQueueSize != 1024 ||
		cfg.SpaceBroadcastQueueBytes != 64*1024*1024 || cfg.SpaceBroadcastMaxSpaces != 64 ||
		cfg.SpaceBroadcastMaxErrorSamples != 64 {
		t.Fatalf("defaults mismatch: %+v", cfg)
	}
	cfg.SpaceBroadcastAsyncEnabled = true
	cfg.SpaceBroadcastWorkers = 8
	cfg.SpaceBroadcastQueueSize = 2048
	cfg.SpaceBroadcastQueueBytes = 1 << 20
	cfg.SpaceBroadcastMaxSpaces = 16
	cfg.SpaceBroadcastMaxErrorSamples = 32
	clone := cfg.Clone()
	if clone == cfg || clone.SpaceBroadcastWorkers != 8 || clone.SpaceBroadcastQueueSize != 2048 ||
		clone.SpaceBroadcastQueueBytes != 1<<20 || clone.SpaceBroadcastMaxSpaces != 16 ||
		clone.SpaceBroadcastMaxErrorSamples != 32 || !clone.SpaceBroadcastAsyncEnabled {
		t.Fatalf("clone mismatch: %+v", clone)
	}
	clone.SpaceBroadcastWorkers = 1
	if cfg.SpaceBroadcastWorkers != 8 {
		t.Fatal("clone mutation leaked to original")
	}

	// 0 值合法（归一默认）；边界合法。
	valid := &WSConfig{
		Addr:                          "x",
		SpaceBroadcastWorkers:         1,
		SpaceBroadcastQueueSize:       65536,
		SpaceBroadcastQueueBytes:      1024 * 1024 * 1024,
		SpaceBroadcastMaxSpaces:       1024,
		SpaceBroadcastMaxErrorSamples: 1024,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("boundary valid config rejected: %v", err)
	}
	zeros := &WSConfig{Addr: "x"}
	zeros.ApplyDefaults()
	if err := zeros.Validate(); err != nil {
		t.Fatalf("zero/default config rejected: %v", err)
	}

	cases := []struct {
		name string
		code int32
		mod  func(*WSConfig)
	}{
		{"workers", ConfigErrorCodeSpaceBroadcastWorkers, func(c *WSConfig) { c.SpaceBroadcastWorkers = 65 }},
		{"workers-neg", ConfigErrorCodeSpaceBroadcastWorkers, func(c *WSConfig) { c.SpaceBroadcastWorkers = -1 }},
		{"queue-size", ConfigErrorCodeSpaceBroadcastQueueSize, func(c *WSConfig) { c.SpaceBroadcastQueueSize = 65537 }},
		{"queue-bytes", ConfigErrorCodeSpaceBroadcastQueueBytes, func(c *WSConfig) { c.SpaceBroadcastQueueBytes = 1024*1024*1024 + 1 }},
		{"max-spaces", ConfigErrorCodeSpaceBroadcastMaxSpaces, func(c *WSConfig) { c.SpaceBroadcastMaxSpaces = 1025 }},
		{"max-samples", ConfigErrorCodeSpaceBroadcastMaxErrorSamples, func(c *WSConfig) { c.SpaceBroadcastMaxErrorSamples = 1025 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				c := &WSConfig{Addr: "x", SpaceBroadcastAsyncEnabled: enabled}
				tc.mod(c)
				err := c.Validate()
				if err == nil || !errors.Is(err, ErrConfigInvalid) {
					t.Fatalf("enabled=%v: err=%v, want ErrConfigInvalid", enabled, err)
				}
				var werr *Error
				if !errors.As(err, &werr) || werr.Code != tc.code {
					t.Fatalf("enabled=%v: code mismatch err=%v want %d", enabled, err, tc.code)
				}
			}
		})
	}
	// 首错顺序：多个非法字段返回表中靠前的错误码。
	multi := &WSConfig{
		Addr:                          "x",
		SpaceBroadcastWorkers:         100,
		SpaceBroadcastQueueSize:       999999,
		SpaceBroadcastMaxSpaces:       99999,
		SpaceBroadcastMaxErrorSamples: 99999,
	}
	var werr *Error
	if err := multi.Validate(); !errors.As(err, &werr) || werr.Code != ConfigErrorCodeSpaceBroadcastWorkers {
		t.Fatalf("first-error priority mismatch: %v", err)
	}

	// LoadConfig JSON strict 解析与默认值。
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	data := []byte(`{"addr":"load","space_broadcast_async_enabled":true,"space_broadcast_workers":8,"space_broadcast_queue_size":2048,"space_broadcast_queue_bytes":1048576,"space_broadcast_max_spaces":16,"space_broadcast_max_error_samples":32}`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !loaded.SpaceBroadcastAsyncEnabled || loaded.SpaceBroadcastWorkers != 8 ||
		loaded.SpaceBroadcastQueueSize != 2048 || loaded.SpaceBroadcastQueueBytes != 1<<20 ||
		loaded.SpaceBroadcastMaxSpaces != 16 || loaded.SpaceBroadcastMaxErrorSamples != 32 {
		t.Fatalf("LoadConfig fields mismatch: %+v", loaded)
	}
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte(`{"addr":"x","space_broadcast_workers":65}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(badPath); err == nil {
		t.Fatal("LoadConfig expected validation error")
	}
}

func TestSpaceBroadcastAsyncDisabledNoGoroutinesAndStatsZero(t *testing.T) {
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastAsyncEnabled = false })
	sp := asyncRegisterSpace(t, srv, "disabled-room")
	_ = asyncJoinClient(t, srv, sp, 1)
	ctx := context.Background()
	payload := []byte("x")
	if _, err := srv.SendAllSpaceAsync(ctx, "disabled-room", 100, map[string]int{"a": 1}); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("object disabled err=%v", err)
	}
	if _, err := srv.SendAllSpaceBytesAsync(ctx, "disabled-room", &payload); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("bytes disabled err=%v", err)
	}
	if _, err := srv.SendAllSpaceTextAsync(ctx, "disabled-room", &payload); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("text disabled err=%v", err)
	}
	if _, err := srv.SendAllSpaceAsync(ctx, "missing", 0, nil); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("missing disabled err=%v", err)
	}
	// 旧同步路径不触发异步 hub。
	if errs := srv.SendAllSpace("disabled-room", 100, map[string]int{"a": 1}); len(errs) != 0 {
		t.Fatalf("sync send errs=%v", errs)
	}
	if srv.spaceBroadcastHubSnapshot() != nil {
		t.Fatal("disabled server must not create async hub")
	}
	stats := srv.Stats()
	if stats.SpaceBroadcastQueueDepth != 0 || stats.SpaceBroadcastQueueBytes != 0 ||
		stats.SpaceBroadcastActiveSpaces != 0 || stats.SpaceBroadcastActiveTasks != 0 ||
		stats.SpaceBroadcastEnqueued != 0 || stats.SpaceBroadcastRejected != 0 ||
		stats.SpaceBroadcastQueueFull != 0 || stats.SpaceBroadcastCanceled != 0 ||
		stats.SpaceBroadcastCompleted != 0 || stats.SpaceBroadcastFailed != 0 ||
		stats.SpaceBroadcastDeleted != 0 || stats.SpaceBroadcastAuthActive != 0 ||
		stats.SpaceBroadcastAuthResidual != 0 || stats.SpaceBroadcastAuthTimeouts != 0 ||
		stats.SpaceBroadcastAuthCapacityExhausted != 0 || stats.SpaceBroadcastAuthRejected != 0 {
		t.Fatalf("disabled stats must be zero: %+v", stats)
	}
	asyncVerifyNoLeaks(t)
}

func asyncVerifyNoLeaks(t *testing.T) {
	t.Helper()
	goleakutil.VerifyNone(t,
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).purgeStaleWorkers"),
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).ticktock"),
		// 既有 Stop 通知 worker 与其他测试的生命周期由既有测试负责；本项只验证异步广播 worker 不泄漏。
		goleak.IgnoreAnyFunction("github.com/jiaqinglv/wsx.(*stopNotifier).worker"),
		// 其他测试中可能仍有受 1s CloseTimeout 约束的 Close 等待协程在 race 慢速下未退出；
		// 该协程属于既有关闭流程而非异步广播 worker，本项只验证 spaceBroadcast 生命周期。
		goleak.IgnoreAnyFunction("github.com/jiaqinglv/wsx.(*Client).waitCloseDone"),
	)
}

// ==================== submission priority / params ====================

func TestSpaceBroadcastAsyncSubmitPriority(t *testing.T) {
	ctx := context.Background()
	payload := []byte("data")

	t.Run("server-closed-first", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "closed-room")
		sp.markDeleted()
		if err := srv.Stop(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := srv.SendAllSpaceAsync(ctx, "closed-room", 0, nil); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("stopped server err=%v, want ErrServerClosed", err)
		}
	})

	t.Run("deleted-before-disabled-and-params", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastAsyncEnabled = false })
		sp := asyncRegisterSpace(t, srv, "deleted-room")
		sp.markDeleted()
		if _, err := srv.SendAllSpaceAsync(ctx, "deleted-room", 0, nil); !errors.Is(err, ErrSpaceDeleted) {
			t.Fatalf("deleted found err=%v, want ErrSpaceDeleted", err)
		}
	})
	t.Run("delete-space-removed-name", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		asyncRegisterSpace(t, srv, "gone-room")
		if err := srv.DeleteSpace("gone-room"); err != nil {
			t.Fatal(err)
		}
		_, err := srv.SendAllSpaceBytesAsync(ctx, "gone-room", &payload)
		if !errors.Is(err, ErrSpaceDeleted) || !errors.Is(err, ErrSpaceNotFound) {
			t.Fatalf("deleted removed err=%v", err)
		}
	})

	t.Run("disabled-before-params", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastAsyncEnabled = false })
		asyncRegisterSpace(t, srv, "dis-room")
		if _, err := srv.SendAllSpaceAsync(ctx, "dis-room", 0, nil); !errors.Is(err, ErrSpaceBroadcastDisabled) {
			t.Fatalf("disabled+type0 err=%v", err)
		}
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "dis-room", nil); !errors.Is(err, ErrSpaceBroadcastDisabled) {
			t.Fatalf("disabled+nil err=%v", err)
		}
	})

	t.Run("params-type-json", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		asyncRegisterSpace(t, srv, "param-room")
		if _, err := srv.SendAllSpaceAsync(ctx, "param-room", 0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("Type0 err=%v", err)
		}
		if _, err := srv.SendAllSpaceAsync(ctx, "param-room", 100, make(chan int)); err == nil {
			t.Fatal("json marshal error expected")
		}
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "param-room", nil); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("bytes nil err=%v", err)
		}
		if _, err := srv.SendAllSpaceTextAsync(ctx, "param-room", nil); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("text nil err=%v", err)
		}
		if srv.spaceBroadcastHubSnapshot() != nil {
			t.Fatal("param validation failure must not create hub")
		}
	})

	t.Run("auth-callback-invoked-and-enqueues", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "auth-room")
		c := asyncJoinClient(t, srv, sp, 1)
		var calls atomic.Int32
		sp.SetSpaceAuth(func(*Client) bool {
			calls.Add(1)
			return true
		})
		sp.SetRecheckAuthOnSend(true)
		task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-room", &payload)
		if err != nil {
			t.Fatalf("auth submit err=%v", err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Enqueued != 1 {
			t.Fatalf("auth res=%+v err=%v", res, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("SpaceAuth called %d times", calls.Load())
		}
		if msgs := asyncDrainClient(c); len(msgs) != 1 {
			t.Fatalf("enqueued msgs=%d", len(msgs))
		}
	})
}

func TestSpaceBroadcastAsyncSubmitSpaceLimitQueueFullAndBytes(t *testing.T) {
	ctx := context.Background()

	t.Run("space-limit", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastMaxSpaces = 1 })
		spA := asyncRegisterSpace(t, srv, "limit-a")
		spB := asyncRegisterSpace(t, srv, "limit-b")
		locked := asyncJoinClient(t, srv, spA, 1)
		locked.rwMutex.Lock()
		payload1 := []byte("a")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "limit-a", &payload1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task1)
		payload2 := []byte("b")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "limit-b", &payload2); !errors.Is(err, ErrSpaceBroadcastSpaceLimit) {
			t.Fatalf("space limit err=%v", err)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastActiveSpaces != 1 || stats.SpaceBroadcastActiveTasks != 1 ||
			stats.SpaceBroadcastRejected != 1 || stats.SpaceBroadcastQueueFull != 0 {
			t.Fatalf("stats after space limit: %+v", stats)
		}
		_ = spB
		locked.rwMutex.Unlock()
		res, err := task1.Wait(ctx)
		if err != nil || res.Enqueued != 1 {
			t.Fatalf("task1 res=%+v err=%v", res, err)
		}
	})

	t.Run("queue-full-priority-over-bytes", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastQueueSize = 1
			c.SpaceBroadcastQueueBytes = 1
		})
		sp := asyncRegisterSpace(t, srv, "qfull")
		locked := asyncJoinClient(t, srv, sp, 1)
		locked.rwMutex.Lock()
		p1 := []byte("x")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "qfull", &p1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task1)
		p2 := []byte("too-large")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "qfull", &p2); !errors.Is(err, ErrSpaceBroadcastQueueFull) {
			t.Fatalf("queue full priority err=%v", err)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastRejected != 1 || stats.SpaceBroadcastQueueFull != 1 ||
			stats.SpaceBroadcastQueueDepth != 1 || stats.SpaceBroadcastQueueBytes != 1 ||
			stats.SpaceBroadcastActiveTasks != 1 {
			t.Fatalf("queue full stats: %+v", stats)
		}
		locked.rwMutex.Unlock()
		if res, err := task1.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("task1 res=%+v err=%v", res, err)
		}
	})

	t.Run("single-and-cumulative-bytes", func(t *testing.T) {
		srv := asyncTestServer(t, func(c *WSConfig) {
			c.SpaceBroadcastQueueSize = 2
			c.SpaceBroadcastQueueBytes = 5
		})
		sp := asyncRegisterSpace(t, srv, "bytes-limit")
		locked := asyncJoinClient(t, srv, sp, 1)
		locked.rwMutex.Lock()
		tooBig := []byte("123456")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "bytes-limit", &tooBig); !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("single bytes err=%v", err)
		}
		stats := srv.Stats()
		if stats.SpaceBroadcastRejected != 1 || stats.SpaceBroadcastActiveTasks != 0 || stats.SpaceBroadcastQueueBytes != 0 {
			t.Fatalf("single bytes stats: %+v", stats)
		}
		p1 := []byte("1234")
		task1, err := srv.SendAllSpaceBytesAsync(ctx, "bytes-limit", &p1)
		if err != nil {
			t.Fatal(err)
		}
		asyncWaitTaskSnapshot(t, task1)
		p2 := []byte("56")
		if _, err := srv.SendAllSpaceBytesAsync(ctx, "bytes-limit", &p2); !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("cumulative bytes err=%v", err)
		}
		stats = srv.Stats()
		if stats.SpaceBroadcastActiveTasks != 1 || stats.SpaceBroadcastQueueBytes != 4 ||
			stats.SpaceBroadcastEnqueued != 1 || stats.SpaceBroadcastRejected != 2 ||
			stats.SpaceBroadcastQueueFull != 0 {
			t.Fatalf("cumulative stats: %+v", stats)
		}
		locked.rwMutex.Unlock()
		if res, err := task1.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("task1 res=%+v err=%v", res, err)
		}
		stats = srv.Stats()
		if stats.SpaceBroadcastQueueDepth != 0 || stats.SpaceBroadcastQueueBytes != 0 ||
			stats.SpaceBroadcastActiveTasks != 0 || stats.SpaceBroadcastActiveSpaces != 0 ||
			stats.SpaceBroadcastCompleted != 1 || stats.SpaceBroadcastEnqueued != 1 {
			t.Fatalf("final stats: %+v", stats)
		}
	})

	t.Run("empty-raw-payload-allowed", func(t *testing.T) {
		srv := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srv, "empty-raw")
		asyncJoinClient(t, srv, sp, 1)
		empty := []byte{}
		task, err := srv.SendAllSpaceBytesAsync(ctx, "empty-raw", &empty)
		if err != nil {
			t.Fatal(err)
		}
		res, err := task.Wait(ctx)
		if err != nil || res.Recipients != 1 || res.Enqueued != 1 {
			t.Fatalf("empty raw res=%+v err=%v", res, err)
		}
	})
}

// ==================== recipient outcomes / samples ====================

func TestSpaceBroadcastAsyncRecipientOutcomesAndSamples(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastMaxErrorSamples = 2 })
	sp := asyncRegisterSpace(t, srv, "mix")

	enq := asyncJoinClient(t, srv, sp, 1)
	closed := asyncJoinClient(t, srv, sp, 2)
	asyncSetStatus(closed, CLOSED)
	closing := asyncJoinClient(t, srv, sp, 3)
	asyncSetStatus(closing, CLOSEING)
	asyncInsertRawMember(sp, 4, &Client{ID: 4, connState: testClientConnState(CONNECTED, false, false, "")})
	asyncInsertRawMember(sp, 5, nil)
	connNil := newTestAsyncClient(6, nil, srv)
	if err := sp.Join(connNil); err != nil {
		t.Fatal(err)
	}
	sendChNil := asyncJoinClient(t, srv, sp, 7)
	sendChNil.rwMutex.Lock()
	testDisableSendQueue(sendChNil)
	sendChNil.rwMutex.Unlock()
	queueFull := asyncJoinClient(t, srv, sp, 8)
	queueFull.rwMutex.Lock()
	testSetSendQueue(queueFull, 1)
	testFillSendQueue(queueFull, 1)
	queueFull.rwMutex.Unlock()
	bytesFail := asyncJoinClient(t, srv, sp, 9)
	bytesFail.rwMutex.Lock()
	bytesFail.localBudget.SetLimit(1)
	bytesFail.rwMutex.Unlock()
	var sendQueueNilErrors atomic.Int32
	sendChNil.OnError = func(EventError, error) { sendQueueNilErrors.Add(1) }
	var queueFullErrors atomic.Int32
	queueFull.OnError = func(EventError, error) { queueFullErrors.Add(1) }

	payload := []byte("0123456789")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "mix", &payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil {
		t.Fatalf("recipient failures must not raise top-level error: %v", err)
	}
	if res.Recipients != 9 || res.Enqueued != 1 || res.Skipped != 4 || res.Failed != 4 ||
		res.Deleted != 0 || res.Canceled != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.Enqueued+res.Skipped+res.Failed+res.Deleted+res.Canceled != res.Recipients {
		t.Fatalf("counts not exclusive sum: %+v", res)
	}
	if len(res.Samples) != 2 || res.Omitted != 2 {
		t.Fatalf("samples/omitted mismatch: len=%d omitted=%d", len(res.Samples), res.Omitted)
	}
	for _, sample := range res.Samples {
		if sample == nil || sample.ClientID() == 0 {
			t.Fatalf("invalid sample %#v", sample)
		}
	}
	if sendQueueNilErrors.Load() != 0 || queueFullErrors.Load() != 0 {
		t.Fatalf("OnError must not be called: sendChNil=%d queueFull=%d", sendQueueNilErrors.Load(), queueFullErrors.Load())
	}
	if queueFull.Stats().DroppedMessages != 1 {
		t.Fatalf("queueFull droppedMessages=%d", queueFull.Stats().DroppedMessages)
	}
	if bytesFail.Stats().DroppedMessages != 1 {
		t.Fatalf("bytesFail droppedMessages=%d", bytesFail.Stats().DroppedMessages)
	}
	// sendCh==nil 不写网络、不启动 writer。
	if sendChNil.writerStarted.Load() {
		t.Fatal("sendCh==nil must not start writer/network write")
	}
	if msgs := asyncDrainClient(enq); len(msgs) != 1 || string(msgs[0].data) != "0123456789" {
		t.Fatalf("enqueue client got %d msgs", len(msgs))
	}
	stats := srv.Stats()
	if stats.SpaceBroadcastCompleted != 1 || stats.SpaceBroadcastFailed != 0 ||
		stats.SpaceBroadcastQueueDepth != 0 || stats.SpaceBroadcastQueueBytes != 0 {
		t.Fatalf("stats after mix: %+v", stats)
	}
}

func TestSpaceBroadcastAsyncRequireAuthFailuresAndSamples(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, nil)
	sp := asyncRegisterSpace(t, srv, "auth-req")
	unauth := asyncJoinClient(t, srv, sp, 1)
	auth := asyncJoinClient(t, srv, sp, 2)
	auth.rwMutex.Lock()
	testSetClientAuth(auth, true)
	auth.rwMutex.Unlock()
	sp.SetRequireAuth(true)
	payload := []byte("x")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "auth-req", &payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil {
		t.Fatalf("top-level err=%v", err)
	}
	if res.Recipients != 2 || res.Enqueued != 1 || res.Failed != 1 || res.Skipped != 0 {
		t.Fatalf("result=%+v", res)
	}
	if len(res.Samples) != 1 || res.Samples[0].ClientID() != unauth.ID ||
		!errors.Is(res.Samples[0], ErrNotAuthenticated) ||
		res.Samples[0].Category() != BroadcastErrorCategoryNotAuthenticated {
		t.Fatalf("sample=%#v", res.Samples)
	}
	_ = asyncDrainClient(auth)
}

// ==================== snapshot / FIFO / buffering ====================

func TestSpaceBroadcastAsyncSnapshotAtDispatchAndMembershipChanges(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "snap")
	a := asyncJoinClient(t, srv, sp, 1)
	b := asyncJoinClient(t, srv, sp, 2)

	a.rwMutex.Lock()
	p1 := []byte("first")
	task1, err := srv.SendAllSpaceBytesAsync(ctx, "snap", &p1)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task1)

	p2 := []byte("second")
	task2, err := srv.SendAllSpaceBytesAsync(ctx, "snap", &p2)
	if err != nil {
		t.Fatal(err)
	}
	task2.mu.Lock()
	started := task2.snapshotStarted
	task2.mu.Unlock()
	if started {
		t.Fatal("task2 must not be snapshotted while earlier task is in-flight")
	}
	// 派发点之后、task2 派发之前变更成员：加入 c，退出 b。
	c := newTestAsyncClient(3, &websocket.Conn{}, srv)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	if err := b.ExitSpace("snap"); err != nil {
		t.Fatal(err)
	}
	a.rwMutex.Unlock()

	res1, err1 := task1.Wait(ctx)
	res2, err2 := task2.Wait(ctx)
	if err1 != nil || res1.Recipients != 2 || res1.Enqueued < 1 ||
		res1.Enqueued+res1.Skipped != res1.Recipients {
		t.Fatalf("task1 res=%+v err=%v", res1, err1)
	}
	if err2 != nil || res2.Recipients != 2 || res2.Enqueued != 2 {
		t.Fatalf("task2 res=%+v err=%v", res2, err2)
	}
	aMsgs := asyncDrainClient(a)
	bMsgs := asyncDrainClient(b)
	cMsgs := asyncDrainClient(c)
	if len(aMsgs) != 2 {
		t.Fatalf("a msgs=%d", len(aMsgs))
	}
	if len(bMsgs) > 1 || (len(bMsgs) == 1 && string(bMsgs[0].data) != "first") {
		t.Fatalf("b msgs=%d", len(bMsgs))
	}
	if len(cMsgs) != 1 || string(cMsgs[0].data) != "second" {
		t.Fatalf("c msgs=%d", len(cMsgs))
	}
}

func TestSpaceBroadcastAsyncTokenAndPointerRecheck(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "token-room")
	c := asyncJoinClient(t, srv, sp, 1)
	c.rwMutex.Lock()
	payload := []byte("x")
	task, err := srv.SendAllSpaceBytesAsync(ctx, "token-room", &payload)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task)
	testSetMemberToken(sp, c.ID, testSpaceToken(sp, c.ID)+1)
	c.rwMutex.Unlock()
	res, err := task.Wait(ctx)
	if err != nil || res.Recipients != 1 || res.Skipped != 1 || res.Enqueued != 0 {
		t.Fatalf("stale token res=%+v err=%v", res, err)
	}
	if len(asyncDrainClient(c)) != 0 {
		t.Fatal("stale token recipient must not be enqueued")
	}

	// 指针替换（同 ID/同 token）也必须跳过。
	sp2 := asyncRegisterSpace(t, srv, "ptr-room")
	c2 := asyncJoinClient(t, srv, sp2, 2)
	c2.rwMutex.Lock()
	task2, err := srv.SendAllSpaceBytesAsync(ctx, "ptr-room", &payload)
	if err != nil {
		t.Fatal(err)
	}
	asyncWaitTaskDispatched(t, task2)
	replacement := &Client{ID: c2.ID, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	testSetSpaceMemberClientPointer(sp2, c2.ID, replacement)
	c2.rwMutex.Unlock()
	res2, err2 := task2.Wait(ctx)
	if err2 != nil || res2.Skipped != 1 || res2.Enqueued != 0 {
		t.Fatalf("stale pointer res=%+v err=%v", res2, err2)
	}
}

func TestSpaceBroadcastAsyncSameSpaceFIFOAndIndependentSnapshotBuffer(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 2 })
	sp := asyncRegisterSpace(t, srv, "fifo")
	c := asyncJoinClient(t, srv, sp, 1)

	sentinel := make([]spaceMember, 0, 8)
	sp.returnMemberBuf(sentinel)
	before := len(sp.memberBufs)

	p1 := []byte("one")
	p2 := []byte("two")
	p3 := []byte("three")
	t1, err := srv.SendAllSpaceBytesAsync(ctx, "fifo", &p1)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := srv.SendAllSpaceBytesAsync(ctx, "fifo", &p2)
	if err != nil {
		t.Fatal(err)
	}
	t3, err := srv.SendAllSpaceTextAsync(ctx, "fifo", &p3)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range []*BroadcastTask{t1, t2, t3} {
		if res, err := task.Wait(ctx); err != nil || res.Enqueued != 1 {
			t.Fatalf("task res=%+v err=%v", res, err)
		}
	}
	msgs := asyncDrainClient(c)
	if len(msgs) != 3 || string(msgs[0].data) != "one" || string(msgs[1].data) != "two" || string(msgs[2].data) != "three" {
		t.Fatalf("FIFO messages mismatch: %+v", msgs)
	}
	if len(sp.memberBufs) != before {
		t.Fatalf("async snapshot polluted memberBufs: before=%d after=%d", before, len(sp.memberBufs))
	}
	buf := sp.borrowMemberBuf()
	if cap(buf) != 8 {
		t.Fatalf("sentinel buffer lost, cap=%d", cap(buf))
	}
	sp.returnMemberBuf(buf)
}

// ==================== panic recovery ====================

type panicErrContext struct {
	context.Context
	calls   atomic.Int32
	panicAt int32
}

func (c *panicErrContext) Err() error {
	if n := c.calls.Add(1); n >= c.panicAt {
		panic("async context panic")
	}
	return c.Context.Err()
}

func TestSpaceBroadcastAsyncWorkerPanicRecovery(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "panic-room")
	c := asyncJoinClient(t, srv, sp, 1)
	p := []byte("x")
	panicCtx := &panicErrContext{Context: context.Background(), panicAt: 3}
	task1, err := srv.SendAllSpaceBytesAsync(panicCtx, "panic-room", &p)
	if err != nil {
		t.Fatal(err)
	}
	res1, err1 := task1.Wait(ctx)
	if err1 == nil {
		t.Fatal("panic task should converge with error")
	}
	if res1.Recipients != 1 || res1.Failed != 1 {
		t.Fatalf("panic task result=%+v", res1)
	}
	_ = asyncDrainClient(c)

	// worker 不退出，后续任务继续正常处理。
	task2, err := srv.SendAllSpaceBytesAsync(ctx, "panic-room", &p)
	if err != nil {
		t.Fatal(err)
	}
	res2, err2 := task2.Wait(ctx)
	if err2 != nil || res2.Enqueued != 1 {
		t.Fatalf("post-panic task res=%+v err=%v", res2, err2)
	}
	_ = asyncDrainClient(c)
}
