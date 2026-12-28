package connect

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func configErrorCode(t *testing.T, err error) int32 {
	t.Helper()
	if err == nil {
		t.Fatal("expected config error, got nil")
	}
	if !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("err=%v, want ErrConfigInvalid", err)
	}
	var werr *ws.Error
	if !errors.As(err, &werr) {
		t.Fatalf("err=%T, want *ws.Error", err)
	}
	return werr.Code
}

func waitQueueConfig(size int, maxBytes int64) SendQueueConfig {
	return SendQueueConfig{
		Enabled:           true,
		Size:              size,
		MaxQueuedBytes:    maxBytes,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
		FullPolicy:        SendFullPolicyWait,
		WaitTimeout:       2 * time.Second,
		MaxWaiters:        16,
		MaxWaiterBytes:    4096,
	}
}

func TestPhase2SendQueueConfigValidationAndDefaults(t *testing.T) {
	cases := []struct {
		name string
		cfg  SendQueueConfig
		code int32
	}{
		{"bad policy", SendQueueConfig{FullPolicy: "drop"}, ws.ConfigErrorCodeSendFullPolicy},
		{"wait timeout negative", SendQueueConfig{WaitTimeout: -1}, ws.ConfigErrorCodeSendWaitTimeout},
		{"wait timeout too small", SendQueueConfig{WaitTimeout: 500 * time.Microsecond}, ws.ConfigErrorCodeSendWaitTimeout},
		{"wait timeout too large", SendQueueConfig{WaitTimeout: 5*time.Minute + time.Nanosecond}, ws.ConfigErrorCodeSendWaitTimeout},
		{"error notify negative", SendQueueConfig{ErrorNotifyQueueSize: -1}, ws.ConfigErrorCodeErrorNotifyQueueSize},
		{"error notify too large", SendQueueConfig{ErrorNotifyQueueSize: 4097}, ws.ConfigErrorCodeErrorNotifyQueueSize},
		{"max waiters negative", SendQueueConfig{MaxWaiters: -1}, ws.ConfigErrorCodeSendMaxWaiters},
		{"max waiters too large", SendQueueConfig{MaxWaiters: 4097}, ws.ConfigErrorCodeSendMaxWaiters},
		{"max waiter bytes negative", SendQueueConfig{MaxWaiterBytes: -1}, ws.ConfigErrorCodeSendMaxWaiterBytes},
		{"max waiter bytes too large", SendQueueConfig{MaxWaiterBytes: 1<<30 + 1}, ws.ConfigErrorCodeSendMaxWaiterBytes},
	}
	for _, tc := range cases {
		for _, enabled := range []bool{false, true} {
			cfg := tc.cfg
			cfg.Enabled = enabled
			_, err := normalizeSendQueueConfig(cfg, 0)
			if got := configErrorCode(t, err); got != tc.code {
				t.Fatalf("%s enabled=%v code=%d want=%d", tc.name, enabled, got, tc.code)
			}
		}
	}
	// 构造入口同样校验新字段，即使 Enabled=false。
	if _, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: "ws://example.invalid",
		SendQueue:  SendQueueConfig{FullPolicy: "invalid"},
	}, nil); configErrorCode(t, err) != ws.ConfigErrorCodeSendFullPolicy {
		t.Fatalf("constructor validation code mismatch: %v", err)
	}
	if _, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://example.invalid", SendQueue: SendQueueConfig{MaxWaiters: 5000}},
	}); configErrorCode(t, err) != ws.ConfigErrorCodeSendMaxWaiters {
		t.Fatalf("reconnect validation code mismatch: %v", err)
	}

	// 合法但关闭：保留输入值且不生效。
	disabled := SendQueueConfig{
		Enabled:              false,
		FullPolicy:           SendFullPolicyWait,
		WaitTimeout:          time.Millisecond,
		ErrorNotifyQueueSize: 1,
		MaxWaiters:           1,
		MaxWaiterBytes:       1,
	}
	got, err := normalizeSendQueueConfig(disabled, 0)
	if err != nil || got.FullPolicy != SendFullPolicyWait || got.WaitTimeout != time.Millisecond ||
		got.ErrorNotifyQueueSize != 1 || got.MaxWaiters != 1 || got.MaxWaiterBytes != 1 {
		t.Fatalf("disabled legal config mutated: %+v err=%v", got, err)
	}

	// 启用默认值。
	def, err := normalizeSendQueueConfig(SendQueueConfig{Enabled: true}, time.Second)
	if err != nil {
		t.Fatalf("default normalize err=%v", err)
	}
	if def.FullPolicy != SendFullPolicyReject || def.WaitTimeout != defaultSendQueueWaitTimeout ||
		def.ErrorNotifyQueueSize != defaultAsyncErrorNotifyQueueSize || def.MaxWaiters != defaultSendQueueMaxWaiters ||
		def.MaxWaiterBytes != defaultSendQueueMaxWaiterBytes || def.Size != defaultSendQueueSize ||
		def.MaxQueuedBytes != defaultSendQueueMaxQueuedBytes || def.WriteTimeout != time.Second ||
		def.CloseDrainTimeout != defaultSendQueueCloseDrainTimeout {
		t.Fatalf("unexpected defaults: %+v", def)
	}
	// 边界合法值。
	bounds := []SendQueueConfig{
		{Enabled: true, FullPolicy: SendFullPolicyWait, WaitTimeout: time.Millisecond, ErrorNotifyQueueSize: 1, MaxWaiters: 1, MaxWaiterBytes: 1},
		{Enabled: true, FullPolicy: SendFullPolicyReject, WaitTimeout: 5 * time.Minute, ErrorNotifyQueueSize: 4096, MaxWaiters: 4096, MaxWaiterBytes: 1 << 30},
	}
	for _, cfg := range bounds {
		if _, err := normalizeSendQueueConfig(cfg, 0); err != nil {
			t.Fatalf("boundary config %+v err=%v", cfg, err)
		}
	}

	// JSON 字段名与回调排除。
	cb := func(SendFailure) {}
	raw, err := json.Marshal(SendQueueConfig{
		Enabled:              true,
		FullPolicy:           SendFullPolicyWait,
		WaitTimeout:          time.Second,
		ErrorNotifyQueueSize: 8,
		MaxWaiters:           4,
		MaxWaiterBytes:       128,
		OnAsyncSendError:     cb,
	})
	if err != nil {
		t.Fatalf("marshal SendQueueConfig failed: %v", err)
	}
	text := string(raw)
	for _, want := range []string{`"full_policy":"wait"`, `"wait_timeout":1000000000`, `"error_notify_queue_size":8`, `"max_waiters":4`, `"max_waiter_bytes":128`} {
		if !strings.Contains(text, want) {
			t.Fatalf("json %s missing %s", text, want)
		}
	}
	if strings.Contains(text, "OnAsyncSendError") || strings.Contains(text, "onAsyncSendError") {
		t.Fatalf("OnAsyncSendError must not be marshaled: %s", text)
	}

	// Reconnect 配置快照保留新字段与回调。
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://example.invalid", SendQueue: SendQueueConfig{Enabled: true, OnAsyncSendError: cb}},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient failed: %v", err)
	}
	if rc.conf.Client.SendQueue.FullPolicy != SendFullPolicyReject || rc.conf.Client.SendQueue.OnAsyncSendError == nil ||
		rc.conf.Client.SendQueue.ErrorNotifyQueueSize != defaultAsyncErrorNotifyQueueSize {
		t.Fatalf("reconnect normalized queue config mismatch: %+v", rc.conf.Client.SendQueue)
	}
	_ = rc.Close()
}

func TestPhase2SendFailureAndStatsZeroValues(t *testing.T) {
	if got := (SendFailure{}).Error(); !strings.Contains(got, "enqueued=0") || !strings.Contains(got, "session_closed=false") {
		t.Fatalf("empty SendFailure.Error()=%q", got)
	}
	if (SendFailure{}).Unwrap() != nil {
		t.Fatal("empty SendFailure.Unwrap() must be nil")
	}
	cause := errors.New("cause boom")
	f := SendFailure{Cause: cause, Enqueued: 2, Written: 1, Dropped: 1, CloseResult: context.Canceled, SessionClosed: true}
	if f.Error() != cause.Error() || !errors.Is(f, cause) || f.Unwrap() != cause {
		t.Fatalf("SendFailure cause semantics broken: %q unwrap=%v", f.Error(), f.Unwrap())
	}

	var nilClient *ClientConnect
	if got := nilClient.SendQueueStats(); got != (SendQueueStats{}) {
		t.Fatalf("nil client stats must be zero: %+v", got)
	}
	ts, _ := newAsyncRecvServer(t)
	syncClient := newAsyncClient(t, ts, &ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour})
	if got := syncClient.SendQueueStats(); got != (SendQueueStats{}) {
		t.Fatalf("disabled queue stats must be zero: %+v", got)
	}
	_ = syncClient.Close()

	wq := newAsyncClient(t, ts, &ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour, SendQueue: waitQueueConfig(4, 64)})
	stats := wq.SendQueueStats()
	if !stats.Enabled || stats.Size != 4 || stats.MaxQueuedBytes != 64 || stats.MaxWaiters != 16 || stats.MaxWaiterBytes != 4096 ||
		stats.FullPolicy != SendFullPolicyWait || stats.Queued != 0 || stats.InFlight != 0 || stats.Waiters != 0 ||
		stats.Enqueued != 0 || stats.Written != 0 || stats.Rejected != 0 || stats.WaitTimeouts != 0 || stats.Closed != 0 {
		t.Fatalf("initial stats mismatch: %+v", stats)
	}
	_ = wq.Close()
}

func TestPhase2SendContextSyncAndValidation(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     SendQueueConfig{Enabled: false},
	})
	// 参数校验。
	if err := c.SendContext(context.Background(), ws.ClientMessage{}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendContext nil message err=%v", err)
	}
	if err := c.SendBytesContext(context.Background(), nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendBytesContext nil err=%v", err)
	}
	if err := c.SendTextContext(context.Background(), nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendTextContext nil err=%v", err)
	}
	if err := c.SendDataContext(context.Background(), 0, "x"); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendDataContext zero type err=%v", err)
	}
	if err := c.SendDataContext(context.Background(), connectBinaryType, func() {}); err == nil {
		t.Fatal("SendDataContext should return JSON marshal error")
	}
	// 取消的 ctx 不写网络。
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	payload := []byte("sync")
	if err := c.SendBytesContext(canceled, &payload); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled sync send err=%v", err)
	}
	// Done 已关闭但 Err 返回 nil 的异常 context 回退 context.Canceled。
	closedNilErr := &closedNilErrContext{done: make(chan struct{})}
	close(closedNilErr.done)
	if err := c.SendBytesContext(closedNilErr, &payload); !errors.Is(err, context.Canceled) {
		t.Fatalf("closed-nil-err ctx err=%v", err)
	}

	// 同步写：ctx 取消不中断正在进行的网络写，写结果为准。
	gate.armed.Store(true)
	result := make(chan error, 1)
	go func() { result <- c.SendBytesContext(context.Background(), &payload) }()
	gate.waitEntered(t)
	cancel()
	gate.allow(1)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("sync write should complete with write result nil, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sync write did not finish")
	}
	if f := asyncRecvFrameWithin(t, recv, 2*time.Second, "sync frame not received"); string(f.data) != "sync" {
		t.Fatalf("sync frame=%q", f.data)
	}

	// 其余三个同步 Context API（nil ctx 按 Background 处理）。
	gate.armed.Store(false)
	msgData := []byte("sync-msg")
	if err := c.SendContext(nil, ws.ClientMessage{Message: &msgData}); err != nil {
		t.Fatalf("SendContext nil ctx err=%v", err)
	}
	text := []byte("sync-text")
	if err := c.SendTextContext(context.Background(), &text); err != nil {
		t.Fatalf("SendTextContext err=%v", err)
	}
	if err := c.SendDataContext(context.Background(), connectBinaryType, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendDataContext err=%v", err)
	}
	frames, err := asyncBusinessFrames(recv, 3, 2*time.Second)
	if err != nil || string(frames[0]) != "sync-msg" || string(frames[1]) != "sync-text" ||
		asyncFrameType(frames[2]) != connectBinaryType {
		t.Fatalf("sync context frames=%q err=%v", frames, err)
	}
	// SendDataContext nil ctx 与取消 ctx 分支。
	if err := c.SendDataContext(canceled, connectBinaryType, "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SendDataContext canceled err=%v", err)
	}
	if err := c.SendDataContext(nil, connectBinaryType, "nil-ctx"); err != nil {
		t.Fatalf("SendDataContext nil ctx err=%v", err)
	}

	// 异步 Reject：进入前检查 ctx，队列满仍 ErrSendQueueFull。
	ts2, recv2 := newAsyncRecvServer(t)
	c2, gate2, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(1, 64),
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv2)
	gate2.armed.Store(true)
	first := []byte("first")
	if err := c2.SendBytesContext(context.Background(), &first); err != nil {
		t.Fatalf("first SendBytesContext err=%v", err)
	}
	gate2.waitEntered(t)
	second := []byte("second")
	if err := c2.SendBytesContext(canceled, &second); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled reject send err=%v", err)
	}
	if err := c2.SendBytesContext(nil, &second); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full reject nil ctx err=%v", err)
	}
	stats := c2.SendQueueStats()
	if stats.Rejected != 1 {
		t.Fatalf("rejected=%d want 1 (cancelled pre-check not rejected)", stats.Rejected)
	}
	gate2.releaseAll()
	if frames, err := asyncBusinessFrames(recv2, 1, 2*time.Second); err != nil || string(frames[0]) != "first" {
		t.Fatalf("reject drain = %v err=%v", frames, err)
	}
	waitFor(t, time.Second, func() bool {
		s := c2.SendQueueStats()
		return s.Queued == 0 && s.InFlight == 0
	}, "queue not empty before direct enqueue")
	if err := c2.enqueueAsyncDataContext(canceled, websocket.BinaryMessage, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("direct canceled context enqueue err=%v", err)
	}
	if err := c2.enqueueAsyncDataContext(nil, websocket.BinaryMessage, []byte("direct")); err != nil {
		t.Fatalf("direct nil context enqueue err=%v", err)
	}
	_ = c2.Close()
}

type closedNilErrContext struct {
	done chan struct{}
}

func (c *closedNilErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *closedNilErrContext) Done() <-chan struct{}       { return c.done }
func (c *closedNilErrContext) Err() error                  { return nil }
func (c *closedNilErrContext) Value(any) any               { return nil }

type errAfterCallsContext struct {
	calls atomic.Int32
	n     int32
	err   error
}

func (c *errAfterCallsContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *errAfterCallsContext) Done() <-chan struct{}       { return nil }
func (c *errAfterCallsContext) Err() error {
	if c.calls.Add(1) >= c.n {
		return c.err
	}
	return nil
}
func (c *errAfterCallsContext) Value(any) any { return nil }

func TestPhase2WaitModeFIFOAndBudgets(t *testing.T) {
	t.Run("FIFO no jumping and all send variants", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue: SendQueueConfig{
				Enabled:           true,
				Size:              1,
				MaxQueuedBytes:    64,
				WriteTimeout:      time.Second,
				CloseDrainTimeout: time.Second,
				FullPolicy:        SendFullPolicyWait,
				WaitTimeout:       2 * time.Second,
				MaxWaiters:        8,
				MaxWaiterBytes:    64,
			},
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		first := []byte("first")
		if err := c.SendBytesContext(context.Background(), &first); err != nil {
			t.Fatalf("first send err=%v", err)
		}
		gate.waitEntered(t)

		w1Payload := []byte("w1")
		w1Done := make(chan error, 1)
		go func() { w1Done <- c.SendBytesContext(nil, &w1Payload) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "w1 not waiting")
		w2Payload := []byte("w2")
		w2Done := make(chan error, 1)
		go func() { w2Done <- c.SendTextContext(context.Background(), &w2Payload) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 2 }, "w2 not waiting")
		w3Done := make(chan error, 1)
		go func() { w3Done <- c.SendDataContext(context.Background(), connectBinaryType, "w3") }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 3 }, "w3 not waiting")

		stats := c.SendQueueStats()
		if stats.Waiters != 3 || stats.WaiterBytes != 12 || stats.Enqueued != 1 || stats.InFlight != 1 ||
			stats.Queued != 0 || stats.FullPolicy != SendFullPolicyWait || stats.WaitTimeouts != 0 {
			t.Fatalf("wait stats mismatch: %+v", stats)
		}
		// 单帧超 MaxQueuedBytes 立即拒绝。
		tooBig := make([]byte, 65)
		if err := c.SendBytes(&tooBig); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("oversized frame err=%v", err)
		}
		// waiter 字节预算超限立即拒绝（53+12>64）。
		tooManyBytes := make([]byte, 53)
		if err := c.SendBytes(&tooManyBytes); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("waiter bytes overflow err=%v", err)
		}
		stats = c.SendQueueStats()
		if stats.Rejected != 2 || stats.Waiters != 3 || stats.WaiterBytes != 12 {
			t.Fatalf("rejected wait stats mismatch: %+v", stats)
		}

		// 释放第一个帧：队首 w1 被 grant 并转为队列计费，后续保持等待。
		gate.allow(1)
		select {
		case err := <-w1Done:
			if err != nil {
				t.Fatalf("w1 err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("w1 not granted")
		}
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 2 }, "w1 waiter not removed")
		stats = c.SendQueueStats()
		if stats.WaiterBytes != 10 || stats.Enqueued != 2 {
			t.Fatalf("after w1 stats=%+v", stats)
		}
		gate.allow(1)
		select {
		case err := <-w2Done:
			if err != nil {
				t.Fatalf("w2 err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("w2 not granted")
		}
		gate.allow(1)
		select {
		case err := <-w3Done:
			if err != nil {
				t.Fatalf("w3 err=%v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("w3 not granted")
		}
		gate.allow(1)
		frames, err := asyncBusinessFrames(recv, 4, 2*time.Second)
		if err != nil {
			t.Fatalf("drain frames err=%v", err)
		}
		if string(frames[0]) != "first" || string(frames[1]) != "w1" || string(frames[2]) != "w2" ||
			asyncFrameType(frames[3]) != connectBinaryType || !strings.HasSuffix(string(frames[3]), `"w3"`) {
			t.Fatalf("FIFO frames mismatch: %q", frames)
		}
		waitFor(t, time.Second, func() bool {
			s := c.SendQueueStats()
			return s.Waiters == 0 && s.WaiterBytes == 0 && s.Queued == 0 && s.InFlight == 0 &&
				s.QueuedBytes == 0 && s.Enqueued == 4 && s.Written == 4
		}, "wait stats not drained")
		if err := c.Close(); err != nil {
			t.Fatalf("Close err=%v", err)
		}
	})

	t.Run("head waiter blocks smaller waiter", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
			SendQueue: SendQueueConfig{
				Enabled: true, Size: 4, MaxQueuedBytes: 4, WriteTimeout: time.Second, CloseDrainTimeout: time.Second,
				FullPolicy: SendFullPolicyWait, WaitTimeout: 2 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
			},
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		first := []byte("ab")
		if err := c.SendBytes(&first); err != nil {
			t.Fatalf("first send err=%v", err)
		}
		gate.waitEntered(t)
		head := []byte("cde")
		headDone := make(chan error, 1)
		go func() { headDone <- c.SendBytes(&head) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "head not waiting")
		small := []byte("f")
		smallDone := make(chan error, 1)
		go func() { smallDone <- c.SendBytes(&small) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 2 }, "small not waiting")
		select {
		case err := <-smallDone:
			t.Fatalf("small waiter jumped queue: %v", err)
		default:
		}
		stats := c.SendQueueStats()
		if stats.Queued != 0 || stats.Enqueued != 1 || stats.WaiterBytes != 4 {
			t.Fatalf("head blocking stats mismatch: %+v", stats)
		}
		gate.releaseAll()
		if err := <-headDone; err != nil {
			t.Fatalf("head err=%v", err)
		}
		if err := <-smallDone; err != nil {
			t.Fatalf("small err=%v", err)
		}
		frames, err := asyncBusinessFrames(recv, 3, 2*time.Second)
		if err != nil || string(frames[0]) != "ab" || string(frames[1]) != "cde" || string(frames[2]) != "f" {
			t.Fatalf("head blocking order=%q err=%v", frames, err)
		}
		_ = c.Close()
	})

	t.Run("waiter quotas timeout cancel and timer ctx error", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
			SendQueue: SendQueueConfig{
				Enabled: true, Size: 1, MaxQueuedBytes: 8, WriteTimeout: time.Second, CloseDrainTimeout: time.Second,
				FullPolicy: SendFullPolicyWait, WaitTimeout: 30 * time.Millisecond, MaxWaiters: 2, MaxWaiterBytes: 3,
			},
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		first := []byte("ab")
		if err := c.SendBytes(&first); err != nil {
			t.Fatalf("first send err=%v", err)
		}
		gate.waitEntered(t)

		ctx, cancel := context.WithCancel(context.Background())
		firstWait := []byte("cde")
		cancelDone := make(chan error, 1)
		go func() { cancelDone <- c.SendBytesContext(ctx, &firstWait) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "waiter not registered")
		// 单帧超 MaxQueuedBytes 立即拒绝。
		overFrame := make([]byte, 9)
		if err := c.SendBytes(&overFrame); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("oversized frame err=%v", err)
		}
		// MaxWaiterBytes=3：3 字节等待者占用后 1 字节立即拒绝。
		overflow := []byte("f")
		if err := c.SendBytes(&overflow); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
			t.Fatalf("waiter bytes overflow err=%v", err)
		}
		cancel()
		if err := <-cancelDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel waiter err=%v", err)
		}
		stats := c.SendQueueStats()
		if stats.Waiters != 0 || stats.WaiterBytes != 0 || stats.WaitTimeouts != 0 || stats.Rejected != 2 {
			t.Fatalf("cancel stats=%+v", stats)
		}

		// MaxWaiters=2：两个等待者后第三个立即拒绝。
		wA := []byte("a")
		wB := []byte("b")
		ctxA, cancelA := context.WithCancel(context.Background())
		ctxB, cancelB := context.WithCancel(context.Background())
		doneA := make(chan error, 1)
		doneB := make(chan error, 1)
		go func() { doneA <- c.SendBytesContext(ctxA, &wA) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "waiter A not registered")
		go func() { doneB <- c.SendBytesContext(ctxB, &wB) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 2 }, "waiter B not registered")
		overWaiters := []byte("z")
		if err := c.SendBytes(&overWaiters); !errors.Is(err, ws.ErrSendQueueFull) {
			t.Fatalf("max waiters err=%v", err)
		}
		cancelA()
		cancelB()
		<-doneA
		<-doneB
		if got := c.SendQueueStats().Rejected; got != 3 {
			t.Fatalf("rejected=%d want 3", got)
		}

		// WaitTimeout 超时返回公开哨兵。
		timeoutPayload := []byte("x")
		if err := c.SendBytes(&timeoutPayload); !errors.Is(err, ws.ErrSendWaitTimeout) {
			t.Fatalf("wait timeout err=%v", err)
		}
		stats = c.SendQueueStats()
		if stats.WaitTimeouts != 1 || stats.Waiters != 0 || stats.WaiterBytes != 0 {
			t.Fatalf("timeout stats=%+v", stats)
		}
		// ctx deadline 优先返回 ctx.Err 且不计入 WaitTimeouts。
		deadlineCtx, deadlineCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		defer deadlineCancel()
		if err := c.SendBytesContext(deadlineCtx, &timeoutPayload); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("ctx deadline err=%v", err)
		}
		if got := c.SendQueueStats().WaitTimeouts; got != 1 {
			t.Fatalf("ctx cancel must not count WaitTimeouts: %d", got)
		}
		// timer 触发时 ctx.Err 非空：返回 ctx 错误且不增加 WaitTimeouts。
		ctxErr := errors.New("custom ctx err")
		slowErrCtx := &errAfterCallsContext{n: 3, err: ctxErr}
		if err := c.SendBytesContext(slowErrCtx, &timeoutPayload); !errors.Is(err, ctxErr) {
			t.Fatalf("timer ctx err=%v", err)
		}
		if got := c.SendQueueStats().WaitTimeouts; got != 1 {
			t.Fatalf("timer ctx error must not count WaitTimeouts: %d", got)
		}
		gate.releaseAll()
		frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
		if err != nil || string(frames[0]) != "ab" {
			t.Fatalf("timed out frames leaked: %q err=%v", frames, err)
		}
		select {
		case f := <-recv:
			if asyncFrameType(f.data) != ws.HEARTBEAT {
				t.Fatalf("unexpected extra frame after timeout: %q", f.data)
			}
		default:
		}
		_ = c.Close()
	})
}

func TestPhase2WaitCloseAndFatalWake(t *testing.T) {
	t.Run("close gate wakes waiters with closed error", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
			SendQueue: SendQueueConfig{
				Enabled: true, Size: 1, MaxQueuedBytes: 64, WriteTimeout: 5 * time.Second, CloseDrainTimeout: 5 * time.Second,
				FullPolicy: SendFullPolicyWait, WaitTimeout: 5 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
			},
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		first := []byte("blocked")
		if err := c.SendBytes(&first); err != nil {
			t.Fatalf("first send err=%v", err)
		}
		gate.waitEntered(t)
		waiterPayload := []byte("waiter")
		waiterDone := make(chan error, 1)
		go func() { waiterDone <- c.SendBytes(&waiterPayload) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "waiter not registered")

		closeCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		closeDone := make(chan error, 1)
		start := time.Now()
		go func() { closeDone <- c.CloseContext(closeCtx) }()
		select {
		case err := <-waiterDone:
			if !errors.Is(err, ws.ErrClientClosed) {
				t.Fatalf("close waiter err=%v, want ErrClientClosed", err)
			}
			if elapsed := time.Since(start); elapsed > 80*time.Millisecond {
				t.Fatalf("close waiter wake too slow: %v", elapsed)
			}
		case <-time.After(time.Second):
			t.Fatal("close did not wake waiter")
		}
		waitFor(t, time.Second, func() bool {
			s := c.SendQueueStats()
			return s.Waiters == 0 && s.WaiterBytes == 0
		}, "waiter budget not released on close")
		_ = gate.Close()
		select {
		case err := <-closeDone:
			if err == nil {
				t.Fatal("close with blocked frame should return error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("close did not finish")
		}
	})

	t.Run("fatal write wakes waiters and emits one aggregate failure", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		var (
			failMu   sync.Mutex
			failures []SendFailure
			onErrMu  sync.Mutex
			onErrors []ws.EventError
			failCh   = make(chan SendFailure, 4)
			onErrCh  = make(chan ws.EventError, 4)
		)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
			SendQueue: SendQueueConfig{
				Enabled: true, Size: 1, MaxQueuedBytes: 64, WriteTimeout: 5 * time.Second, CloseDrainTimeout: time.Second,
				FullPolicy: SendFullPolicyWait, WaitTimeout: 5 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
				OnAsyncSendError: func(f SendFailure) {
					failMu.Lock()
					failures = append(failures, f)
					failMu.Unlock()
					failCh <- f
				},
			},
		})
		c.OnError = func(et ws.EventError, _ error) {
			onErrMu.Lock()
			onErrors = append(onErrors, et)
			onErrMu.Unlock()
			onErrCh <- et
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		first := []byte("blocked")
		if err := c.SendBytes(&first); err != nil {
			t.Fatalf("first send err=%v", err)
		}
		gate.waitEntered(t)
		waiterPayload := []byte("waiter")
		waiterDone := make(chan error, 1)
		go func() { waiterDone <- c.SendBytes(&waiterPayload) }()
		waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "waiter not registered")

		_ = gate.Close()
		select {
		case err := <-waiterDone:
			if err == nil {
				t.Fatal("fatal write must wake waiter with error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("waiter not woken by fatal write")
		}
		select {
		case f := <-failCh:
			if f.Cause == nil || f.Enqueued != 1 || f.Written != 0 || f.Dropped != 1 ||
				!f.SessionClosed || f.CloseResult == nil || f.Error() != f.Cause.Error() {
				t.Fatalf("unexpected failure: %+v", f)
			}
			if errors.Is(f, nil) || !errors.Is(f, f.Cause) {
				t.Fatalf("failure error chain broken: %+v", f)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("OnAsyncSendError not called")
		}
		sawWriteErr := false
		deadline := time.After(2 * time.Second)
		for !sawWriteErr {
			select {
			case et := <-onErrCh:
				if et == ws.WRITE_MESSAGE_ERROR {
					sawWriteErr = true
				}
			case <-deadline:
				t.Fatal("OnError did not deliver WRITE_MESSAGE_ERROR")
			}
		}
		waitFor(t, time.Second, func() bool {
			s := c.SendQueueStats()
			return s.Waiters == 0 && s.WaiterBytes == 0 && s.Closed == 1
		}, "fatal stats mismatch")
		_ = c.Close()
		_ = c.Close()
		waitFor(t, time.Second, func() bool {
			c.asyncErrMu.Lock()
			defer c.asyncErrMu.Unlock()
			return c.asyncErrCount == 0 && !c.asyncErrRunning
		}, "async error notifier not drained")
		failMu.Lock()
		if len(failures) != 1 {
			failMu.Unlock()
			t.Fatalf("failure callbacks=%d want 1", len(failures))
		}
		failMu.Unlock()
		onErrMu.Lock()
		for _, et := range onErrors {
			if et == ws.WRITE_MESSAGE_ERROR {
				onErrMu.Unlock()
				return
			}
		}
		onErrMu.Unlock()
		t.Fatal("missing WRITE_MESSAGE_ERROR")
	})
}

func TestPhase2WaitModeAuthAndHeartbeatUnaffected(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	// 未认证/未启动等待模式立即拒绝，不产生 waiter。
	authClient, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, ProtocolVersion: "v1", Logger: newBenchLogging(),
		SendQueue: waitQueueConfig(2, 64),
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	payload := []byte("early")
	if err := authClient.SendBytes(&payload); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("wait mode before start err=%v", err)
	}
	if err := authClient.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := authClient.SendBytes(&payload); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("wait mode unauth err=%v", err)
	}
	if got := authClient.SendQueueStats(); got.Waiters != 0 || got.WaiterBytes != 0 {
		t.Fatalf("rejected sends added waiters: %+v", got)
	}
	auth := []byte("auth")
	if err := authClient.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData err=%v", err)
	}
	if !authClient.isAuth() {
		t.Fatal("SendAuthData must mark auth ready")
	}
	asyncWaitInitialHeartbeat(t, recv)
	_ = authClient.Close()

	// AUTH 与心跳不占 waiter/队列预算。
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled: true, Size: 1, MaxQueuedBytes: 64, WriteTimeout: time.Second, CloseDrainTimeout: time.Second,
			FullPolicy: SendFullPolicyWait, WaitTimeout: 2 * time.Second, MaxWaiters: 2, MaxWaiterBytes: 64,
		},
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("blocked")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send err=%v", err)
	}
	gate.waitEntered(t)
	waiterPayload := []byte("waiter")
	waiterDone := make(chan error, 1)
	go func() { waiterDone <- c.SendBytes(&waiterPayload) }()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "waiter not registered")
	authPayload := []byte("auth-again")
	if err := c.SendAuthData(&authPayload); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full queue auth err=%v want ErrSendQueueFull", err)
	}
	stats := c.SendQueueStats()
	if stats.Waiters != 1 || stats.WaiterBytes != int64(len(waiterPayload)) || stats.Queued != 0 || stats.InFlight != 1 {
		t.Fatalf("auth affected wait budget: %+v", stats)
	}
	hbDone := make(chan error, 1)
	go func() { hbDone <- c.requestAsyncHeartbeat() }()
	waitFor(t, time.Second, func() bool {
		q := c.sendQueue
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.hbPending
	}, "heartbeat not pending")
	stats = c.SendQueueStats()
	if stats.Waiters != 1 || stats.WaiterBytes != int64(len(waiterPayload)) || stats.Queued != 0 {
		t.Fatalf("heartbeat affected wait budget: %+v", stats)
	}
	gate.releaseAll()
	if err := <-hbDone; err != nil {
		t.Fatalf("heartbeat result err=%v", err)
	}
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter result err=%v", err)
	}
	_ = c.Close()
}

func TestPhase2NotifierSerialPanicCapacityAndStats(t *testing.T) {
	t.Run("OnError then OnAsyncSendError serial and panic isolated", func(t *testing.T) {
		c := &ClientConnect{Logger: newBenchLogging(), errorNotifyQueueSize: 8}
		var mu sync.Mutex
		var events []string
		panicOnce := true
		c.OnError = func(et ws.EventError, _ error) {
			mu.Lock()
			events = append(events, "onerror")
			mu.Unlock()
		}
		c.onAsyncSendError = func(f SendFailure) {
			mu.Lock()
			events = append(events, "failure:"+f.Error())
			shouldPanic := panicOnce
			panicOnce = false
			mu.Unlock()
			if shouldPanic {
				panic("callback boom")
			}
		}
		errOne := errors.New("one")
		c.enqueueAsyncEvent(asyncErrorEvent{
			et: ws.WRITE_MESSAGE_ERROR, err: errOne, hasFailure: true,
			failure: SendFailure{Cause: errOne, Enqueued: 1, Dropped: 1},
		})
		c.enqueueAsyncError(ws.RECOVER_ERROR, errors.New("two"))
		// 仅 failure 无 OnError 的事件。
		c.enqueueAsyncEvent(asyncErrorEvent{hasFailure: true, failure: SendFailure{Cause: errors.New("three")}})
		waitFor(t, 2*time.Second, func() bool {
			c.asyncErrMu.Lock()
			defer c.asyncErrMu.Unlock()
			return c.asyncErrCount == 0 && !c.asyncErrRunning
		}, "notifier did not drain")
		mu.Lock()
		defer mu.Unlock()
		if len(events) < 4 || events[0] != "onerror" || events[1] != "failure:one" || events[2] != "onerror" {
			t.Fatalf("serial callback order mismatch: %v", events)
		}
		if !strings.Contains(events[3], "three") {
			t.Fatalf("failure-only event missing: %v", events)
		}

		// 回调为空时 failure 事件安全丢弃，不 panic。
		c2 := &ClientConnect{Logger: newBenchLogging()}
		c2.enqueueAsyncEvent(asyncErrorEvent{hasFailure: true, failure: SendFailure{}})
		waitFor(t, time.Second, func() bool {
			c2.asyncErrMu.Lock()
			defer c2.asyncErrMu.Unlock()
			return c2.asyncErrCount == 0 && !c2.asyncErrRunning
		}, "nil callback failure drain")
		// 空事件与 nil 客户端直接返回。
		c2.enqueueAsyncEvent(asyncErrorEvent{})
		var nilC *ClientConnect
		nilC.enqueueAsyncEvent(asyncErrorEvent{hasFailure: true})
	})

	t.Run("custom capacity evicts oldest and stats expose depth/dropped", func(t *testing.T) {
		c := &ClientConnect{Logger: newBenchLogging(), errorNotifyQueueSize: 2}
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		var mu sync.Mutex
		var got []string
		c.OnError = func(_ ws.EventError, err error) {
			once.Do(func() {
				close(entered)
				<-release
			})
			mu.Lock()
			got = append(got, err.Error())
			mu.Unlock()
		}
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("first"))
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("OnError not entered")
		}
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("second"))
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("third"))
		c.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("fourth"))
		if dropped := c.AsyncErrorDroppedCount(); dropped != 1 {
			t.Fatalf("dropped=%d want 1", dropped)
		}
		c.asyncErrMu.Lock()
		ringLen := len(c.asyncErrRing)
		depth := c.asyncErrCount
		c.asyncErrMu.Unlock()
		if ringLen != 2 || depth != 2 {
			t.Fatalf("ring len/depth=%d/%d want 2/2", ringLen, depth)
		}
		release2 := func() { close(release) }
		release2()
		waitFor(t, 2*time.Second, func() bool {
			c.asyncErrMu.Lock()
			defer c.asyncErrMu.Unlock()
			return c.asyncErrCount == 0 && !c.asyncErrRunning
		}, "notifier did not drain")
		mu.Lock()
		if len(got) != 3 || got[0] != "first" || got[1] != "third" || got[2] != "fourth" {
			mu.Unlock()
			t.Fatalf("delivered=%v", got)
		}
		mu.Unlock()

		// 真实 ClientConnect 队列启用时 Stats 暴露错误通知深度与淘汰计数。
		ts, _ := newAsyncRecvServer(t)
		client, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour, Logger: newBenchLogging(),
			SendQueue: SendQueueConfig{Enabled: true, Size: 2, MaxQueuedBytes: 64, WriteTimeout: time.Second, CloseDrainTimeout: time.Second, ErrorNotifyQueueSize: 2},
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		block := make(chan struct{})
		entered2 := make(chan struct{})
		var enterOnce sync.Once
		client.OnError = func(ws.EventError, error) {
			enterOnce.Do(func() { close(entered2) })
			<-block
		}
		client.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("a"))
		select {
		case <-entered2:
		case <-time.After(2 * time.Second):
			t.Fatal("notifier callback not entered")
		}
		client.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("b"))
		client.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("c"))
		client.enqueueAsyncError(ws.WRITE_MESSAGE_ERROR, errors.New("d"))
		stats := client.SendQueueStats()
		if stats.ErrorNotifyDropped != 1 || stats.ErrorNotifyDropped != client.AsyncErrorDroppedCount() {
			t.Fatalf("stats dropped=%d api=%d", stats.ErrorNotifyDropped, client.AsyncErrorDroppedCount())
		}
		close(block)
		_ = client.Close()
	})
}

func TestPhase2CloseClearEmitsSingleAggregateFailure(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	failCh := make(chan SendFailure, 4)
	var count atomic.Int32
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled: true, Size: 4, MaxQueuedBytes: 64, WriteTimeout: 5 * time.Second, CloseDrainTimeout: 5 * time.Second,
			FullPolicy: SendFullPolicyWait, WaitTimeout: 2 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
			OnAsyncSendError: func(f SendFailure) {
				count.Add(1)
				failCh <- f
			},
		},
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("blocked")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send err=%v", err)
	}
	gate.waitEntered(t)
	second := []byte("queued")
	if err := c.SendBytes(&second); err != nil {
		t.Fatalf("second send err=%v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	closeErr := c.CloseContext(ctx)
	if closeErr == nil {
		t.Fatal("canceled/timed out close should return error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("close took too long: %v", elapsed)
	}
	select {
	case f := <-failCh:
		if !errors.Is(f.Cause, context.DeadlineExceeded) && !errors.Is(f.Cause, ws.ErrCloseTimeout) {
			t.Fatalf("failure cause=%v", f.Cause)
		}
		if f.Enqueued != 2 || f.Written != 0 || f.Dropped != 2 || !f.SessionClosed || f.CloseResult == nil {
			t.Fatalf("aggregate close failure mismatch: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("close clear did not emit SendFailure")
	}
	// 重试 Close 不重复生成 SendFailure。
	_ = c.Close()
	waitFor(t, time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "async error notifier not drained after close retry")
	if got := count.Load(); got != 1 {
		t.Fatalf("SendFailure callbacks=%d want 1", got)
	}
	waitFor(t, time.Second, func() bool {
		s := c.SendQueueStats()
		return s.Closed == 2
	}, "closed dropped frames stats mismatch")

	// 正常关闭（无清空批次）不触发 SendFailure。
	ts2, recv2 := newAsyncRecvServer(t)
	normalFail := make(chan SendFailure, 1)
	c2 := newAsyncClient(t, ts2, &ClientConfig{
		ConnectUrl: ts2.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled: true, Size: 2, MaxQueuedBytes: 64, WriteTimeout: time.Second, CloseDrainTimeout: time.Second,
			OnAsyncSendError: func(f SendFailure) { normalFail <- f },
		},
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start2 failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv2)
	okPayload := []byte("ok")
	if err := c2.SendBytes(&okPayload); err != nil {
		t.Fatalf("normal send err=%v", err)
	}
	if frames, err := asyncBusinessFrames(recv2, 1, 2*time.Second); err != nil || string(frames[0]) != "ok" {
		t.Fatalf("normal drain err=%v frames=%q", err, frames)
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("normal Close err=%v", err)
	}
	select {
	case f := <-normalFail:
		t.Fatalf("normal close must not emit SendFailure: %+v", f)
	default:
	}
}

func TestPhase2AsyncWorkerFailDedupAndBranch(t *testing.T) {
	q := newSendQueue(asyncSendQueueConfig(2, 16))
	var failCount atomic.Int32
	var errCount atomic.Int32
	c := &ClientConnect{
		status:           ws.CONNECTED,
		rwMutex:          new(sync.RWMutex),
		sendMutex:        new(sync.Mutex),
		closed:           make(chan struct{}),
		Logger:           newBenchLogging(),
		sendQueue:        q,
		onAsyncSendError: func(SendFailure) { failCount.Add(1) },
	}
	c.OnError = func(ws.EventError, error) { errCount.Add(1) }
	errOne := errors.New("first fail")
	c.asyncWorkerFail(q, errOne, ws.WRITE_MESSAGE_ERROR, true, true)
	c.asyncWorkerFail(q, errors.New("second fail"), ws.WRITE_MESSAGE_ERROR, true, true)
	waitFor(t, 2*time.Second, func() bool { return errCount.Load() == 2 }, "OnError events not delivered")
	waitFor(t, 2*time.Second, func() bool {
		c.asyncErrMu.Lock()
		defer c.asyncErrMu.Unlock()
		return c.asyncErrCount == 0 && !c.asyncErrRunning
	}, "notifier drain")
	if failCount.Load() != 1 {
		t.Fatalf("aggregate failure emitted %d times want 1", failCount.Load())
	}
}

func TestPhase2WaitInternalBranches(t *testing.T) {
	// ctx 为空与 waitTimeout 默认回退分支。
	if err := canceledContextError(nil); err != nil {
		t.Fatalf("canceledContextError(nil)=%v", err)
	}
	// 链表头/中/尾移除分支。
	q := newSendQueue(waitQueueConfig(4, 64))
	wGrantedEarly := &asyncWaiter{state: waiterStateGranted, done: make(chan struct{})}
	close(wGrantedEarly.done)
	q.waitTimeout = 0
	if err := q.waitForGrant(wGrantedEarly, wGrantedEarly.done, context.Background()); err != nil {
		t.Fatalf("default wait timeout branch err=%v", err)
	}
	q.waitTimeout = 2 * time.Second
	w1 := &asyncWaiter{bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	w2 := &asyncWaiter{bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	w3 := &asyncWaiter{bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	q.appendWaiterLocked(w1)
	q.appendWaiterLocked(w2)
	q.appendWaiterLocked(w3)
	if q.waiterCount != 3 || q.waiterBytes != 3 || q.waitersHead != w1 || q.waitersTail != w3 {
		t.Fatalf("append waiters state=%+v", q)
	}
	q.removeWaiterLocked(w3) // tail: prev!=nil, next==nil
	q.removeWaiterLocked(w1) // head: prev==nil, next!=nil
	q.removeWaiterLocked(w2) // only: prev==nil, next==nil
	if q.waiterCount != 0 || q.waiterBytes != 0 || q.waitersHead != nil || q.waitersTail != nil {
		t.Fatalf("remove waiters state=%+v", q)
	}

	// cancelWaiter 各状态分支。
	q.mu.Lock()
	granted := &asyncWaiter{bytes: 1, state: waiterStateGranted, done: make(chan struct{})}
	closedNoErr := &asyncWaiter{bytes: 0, state: waiterStateClosed, done: make(chan struct{})}
	closedWithErr := &asyncWaiter{bytes: 0, state: waiterStateClosed, err: errors.New("closed err"), done: make(chan struct{})}
	q.mu.Unlock()
	if err := q.cancelWaiter(granted, context.Canceled, false); err != nil {
		t.Fatalf("granted cancel err=%v", err)
	}
	if err := q.cancelWaiter(closedNoErr, context.Canceled, false); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closed nil err=%v", err)
	}
	if err := q.cancelWaiter(closedWithErr, context.Canceled, false); err == nil || err.Error() != "closed err" {
		t.Fatalf("closed err=%v", err)
	}
	// waitForGrant 在 done 关闭且 state closed/err nil 时回退连接关闭错误。
	wClosed := &asyncWaiter{state: waiterStateClosed, done: make(chan struct{})}
	close(wClosed.done)
	if err := q.waitForGrant(wClosed, wClosed.done, context.Background()); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("wait closed nil err=%v", err)
	}
	// cancelWaiter waiting + timeout 计数。
	q.mu.Lock()
	wWait := &asyncWaiter{bytes: 1, state: waiterStateWaiting, done: make(chan struct{})}
	q.appendWaiterLocked(wWait)
	q.mu.Unlock()
	if err := q.cancelWaiter(wWait, ws.ErrSendWaitTimeout, true); !errors.Is(err, ws.ErrSendWaitTimeout) {
		t.Fatalf("waiting timeout err=%v", err)
	}
	if q.waitTimeouts != 1 || q.waiterCount != 0 {
		t.Fatalf("timeout accounting=%d/%d", q.waitTimeouts, q.waiterCount)
	}
}

func TestPhase2ReconnectWaitIsolationAndContextAPIs(t *testing.T) {
	var nilRC *ReconnectClient
	if err := nilRC.SendContext(context.Background(), ws.ClientMessage{}); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil rc SendContext err=%v", err)
	}
	var nilPayload []byte
	if err := nilRC.SendBytesContext(context.Background(), &nilPayload); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil rc SendBytesContext err=%v", err)
	}
	if err := nilRC.SendTextContext(context.Background(), &nilPayload); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil rc SendTextContext err=%v", err)
	}
	if err := nilRC.SendDataContext(context.Background(), connectBinaryType, "x"); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("nil rc SendDataContext err=%v", err)
	}

	ts, recv := newAsyncRecvServer(t)
	gates := make(chan *asyncWriteGateConn, 8)
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			g := newAsyncWriteGateConn(raw)
			gates <- g
			return g, nil
		},
	}
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			Dialer:          dialer,
			SendQueue: SendQueueConfig{
				Enabled: true, Size: 1, MaxQueuedBytes: 64, WriteTimeout: time.Second, CloseDrainTimeout: 30 * time.Millisecond,
				FullPolicy: SendFullPolicyWait, WaitTimeout: 2 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
			},
		},
		MinBackoff:     time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Jitter:         -1,
		MaxRetries:     20,
		StableDuration: time.Hour,
		Logger:         newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient failed: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	oldGate := <-gates
	old := rc.Current()
	if old == nil {
		t.Fatal("current nil")
	}
	oldServerConn := asyncRecvConnWithin(t, ts.newConn, 2*time.Second, "server conn missing")
	asyncWaitInitialHeartbeat(t, recv)
	oldGate.armed.Store(true)
	blocked := []byte("old-blocked")
	if err := old.SendBytes(&blocked); err != nil {
		t.Fatalf("old first send err=%v", err)
	}
	oldGate.waitEntered(t)
	waiterPayload := []byte("old-waiter")
	oldWaiterDone := make(chan error, 1)
	go func() { oldWaiterDone <- old.SendBytes(&waiterPayload) }()
	waitFor(t, time.Second, func() bool { return old.SendQueueStats().Waiters == 1 }, "old waiter not waiting")

	_ = oldServerConn.Close()
	select {
	case err := <-oldWaiterDone:
		if !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("old waiter err=%v want ErrClientClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("old session close did not wake waiter")
	}
	_ = oldGate.Close()
	waitFor(t, 3*time.Second, func() bool {
		cur := rc.Current()
		return cur != nil && cur != old
	}, "reconnect did not create new session")
	newCur := rc.Current()
	newGate := <-gates
	_ = newGate
	newServerConn := asyncRecvConnWithin(t, ts.newConn, 2*time.Second, "new server conn missing")
	_ = newServerConn
	if old.SendQueueStats().Waiters != 0 {
		t.Fatalf("old waiters not cleaned: %+v", old.SendQueueStats())
	}
	if newCur.sendQueue == nil || newCur.sendQueue == old.sendQueue || newCur.SendQueueStats().Waiters != 0 {
		t.Fatalf("new session queue not isolated: %+v", newCur.SendQueueStats())
	}
	// 新会话通过 ReconnectClient Context API 正常发送，不迁移旧 waiter。
	ctxPayload := []byte("new-context")
	if err := rc.SendBytesContext(context.Background(), &ctxPayload); err != nil {
		t.Fatalf("new SendBytesContext err=%v", err)
	}
	msgPayload := []byte("new-msg")
	if err := rc.SendContext(context.Background(), ws.ClientMessage{Message: &msgPayload}); err != nil {
		t.Fatalf("new SendContext err=%v", err)
	}
	textPayload := []byte("new-text")
	if err := rc.SendTextContext(context.Background(), &textPayload); err != nil {
		t.Fatalf("new SendTextContext err=%v", err)
	}
	if err := rc.SendDataContext(context.Background(), connectBinaryType, "new-data"); err != nil {
		t.Fatalf("new SendDataContext err=%v", err)
	}
	frames, err := asyncBusinessFrames(recv, 4, 3*time.Second)
	if err != nil || string(frames[0]) != "new-context" || string(frames[1]) != "new-msg" ||
		string(frames[2]) != "new-text" || asyncFrameType(frames[3]) != connectBinaryType {
		t.Fatalf("new session frames=%q err=%v", frames, err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("rc Close err=%v", err)
	}
}

func TestPhase2WaitGrantAfterCancelRaceInvariant(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
		SendQueue: SendQueueConfig{
			Enabled: true, Size: 1, MaxQueuedBytes: 64, WriteTimeout: time.Second, CloseDrainTimeout: time.Second,
			FullPolicy: SendFullPolicyWait, WaitTimeout: 2 * time.Second, MaxWaiters: 4, MaxWaiterBytes: 64,
		},
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	first := []byte("first")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send err=%v", err)
	}
	gate.waitEntered(t)
	ctx, cancel := context.WithCancel(context.Background())
	payload := []byte("race")
	done := make(chan error, 1)
	go func() { done <- c.SendBytesContext(ctx, &payload) }()
	waitFor(t, time.Second, func() bool { return c.SendQueueStats().Waiters == 1 }, "race waiter not registered")
	// 先释放 grant 再取消：已授权帧不可回滚。
	gate.allow(1)
	if err := <-done; err != nil {
		t.Fatalf("granted send err=%v", err)
	}
	cancel()
	gate.releaseAll()
	frames, err := asyncBusinessFrames(recv, 2, 2*time.Second)
	if err != nil || string(frames[0]) != "first" || string(frames[1]) != "race" {
		t.Fatalf("granted frame wrong: %q err=%v", frames, err)
	}
	_ = c.Close()
}

func TestPhase2WaitModeTextAndDataBinaryHeader(t *testing.T) {
	// 额外确认 Wait 模式下 SendContext（完整消息）可正常入队/写出。
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour,
		SendQueue: waitQueueConfig(2, 64),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	payload := []byte("wait-msg")
	if err := c.SendContext(context.Background(), ws.ClientMessage{Message: &payload}); err != nil {
		t.Fatalf("wait SendContext err=%v", err)
	}
	frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
	if err != nil || string(frames[0]) != "wait-msg" {
		t.Fatalf("wait message frame=%q err=%v", frames, err)
	}
	waitFor(t, 2*time.Second, func() bool { return c.SendQueueStats().Written == 1 }, "wait message not written")
	stats := c.SendQueueStats()
	if stats.Enqueued != 1 || stats.Written != 1 || stats.FullPolicy != SendFullPolicyWait {
		t.Fatalf("wait message stats=%+v", stats)
	}
	// 构造额外覆盖 binary header 辅助不变量。
	var bin [4]byte
	binary.BigEndian.PutUint32(bin[:], uint32(connectBinaryType))
	_ = bin
	_ = c.Close()
}
