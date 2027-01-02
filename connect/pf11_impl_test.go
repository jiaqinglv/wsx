package connect

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clock"
)

func waitSchedulerEntries(t *testing.T, s *TimerScheduler, n int) {
	t.Helper()
	waitFor(t, time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.entries) == n
	}, "scheduler entries did not reach expected count")
}

func waitSchedulerTimer(t *testing.T, s *TimerScheduler) {
	t.Helper()
	waitFor(t, time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.timer != nil
	}, "scheduler timer not armed")
}

func TestTimerSchedulerBranches(t *testing.T) {
	var nilSched *TimerScheduler
	nh := nilSched.Schedule(time.Second, func() {})
	select {
	case <-nh.Done():
	default:
		t.Fatal("nil scheduler timer should be done")
	}
	if nh.Stop() {
		t.Fatal("nil scheduler timer stop should be false")
	}
	var nilTimer *ScheduledTimer
	if nilTimer.Done() != nil {
		t.Fatal("nil timer Done should be nil")
	}
	if nilTimer.Stop() {
		t.Fatal("nil timer Stop should be false")
	}
	nilSched.Stop()
	NewTimerScheduler().Stop()

	realSched := newTimerSchedulerWithClock(nil)
	fired := make(chan struct{})
	h := realSched.Schedule(0, func() { close(fired) })
	select {
	case <-h.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("real scheduler timer did not fire")
	}
	select {
	case <-fired:
	default:
		t.Fatal("real scheduler callback not executed before Done")
	}
	if h.Stop() {
		t.Fatal("fired timer Stop should be false")
	}
	nilFn := realSched.Schedule(-time.Millisecond, nil)
	select {
	case <-nilFn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("nil fn timer did not fire")
	}
	realSched.Stop()

	stoppedSched := NewTimerScheduler()
	stoppedSched.Stop()
	afterStop := stoppedSched.Schedule(time.Millisecond, nil)
	select {
	case <-afterStop.Done():
	default:
		t.Fatal("schedule after stop should return done handle")
	}
	if afterStop.Stop() {
		t.Fatal("stop after scheduler stopped should be false")
	}

	fake := clock.NewFake(time.Unix(0, 0))
	fs := newTimerSchedulerWithClock(fake)
	events := make(chan string, 4)
	hA := fs.Schedule(10*time.Millisecond, func() { events <- "a" })
	hB := fs.Schedule(10*time.Millisecond, func() { events <- "b" })
	hC := fs.Schedule(5*time.Millisecond, func() { panic("boom") })
	waitSchedulerEntries(t, fs, 3)
	waitSchedulerTimer(t, fs)
	fake.Advance(5 * time.Millisecond)
	select {
	case <-hC.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("panic timer not fired")
	}
	waitSchedulerTimer(t, fs)
	fake.Advance(5 * time.Millisecond)
	for _, h := range []*ScheduledTimer{hA, hB} {
		select {
		case <-h.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timer not fired")
		}
	}
	if got := <-events; got != "a" {
		t.Fatalf("first event = %q", got)
	}
	if got := <-events; got != "b" {
		t.Fatalf("second event = %q", got)
	}

	hD := fs.Schedule(time.Hour, nil)
	waitSchedulerEntries(t, fs, 1)
	waitSchedulerTimer(t, fs)
	if !hD.Stop() || hD.Stop() {
		t.Fatal("pending stop idempotency failed")
	}
	select {
	case <-hD.Done():
	default:
		t.Fatal("canceled timer done should be closed")
	}
	// wake 分支：先注册远期任务使 timer 进入等待，再注册更早任务触发 wake 重排。
	hLong := fs.Schedule(time.Hour, nil)
	waitSchedulerTimer(t, fs)
	hSoon := fs.Schedule(10*time.Millisecond, nil)
	waitSchedulerEntries(t, fs, 2)
	waitFor(t, time.Second, func() bool {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		return fs.timer != nil && fs.entries[0].deadline.Equal(fake.Now().Add(10*time.Millisecond))
	}, "scheduler wake did not re-arm earlier timer")
	fake.Advance(10 * time.Millisecond)
	select {
	case <-hSoon.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("soon timer not fired")
	}
	fs.Stop()
	select {
	case <-hLong.Done():
	default:
		t.Fatal("pending timer done not closed on Stop")
	}
	if hLong.Stop() {
		t.Fatal("timer stopped by scheduler Stop should return false")
	}
}

func TestTimerSchedulerHeartbeatIntegration(t *testing.T) {
	received := make(chan []byte, 16)
	ts := newTestWSServer(t, func(_ int, data []byte) {
		select {
		case received <- append([]byte(nil), data...):
		default:
		}
	})
	fake := clock.NewFake(time.Unix(0, 0))
	sched := newTimerSchedulerWithClock(fake)
	defer sched.Stop()
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   10 * time.Millisecond,
		ProtocolVersion: "v1",
		TimerScheduler:  sched,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("initial heartbeat not received")
	}
	waitSchedulerEntries(t, sched, 1)
	waitSchedulerTimer(t, sched)
	fake.Advance(10 * time.Millisecond)
	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled heartbeat not received")
	}
	waitSchedulerEntries(t, sched, 1)
	// 关闭路径：heartbeat 正在等待下一个定时器时 closed 分支取消定时器并退出。
	_ = c.Close()
	waitSchedulerEntries(t, sched, 0)

	// done 分支：不 Start（不注册 close watch），取消 baseContext 使 heartbeat 的 done 分支退出。
	ctx, cancel := context.WithCancel(context.Background())
	ts2 := newTestWSServer(t, nil)
	c2, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
		ConnectUrl:      ts2.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		TimerScheduler:  sched,
	}, nil)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	hbDone := make(chan error, 1)
	go func() { hbDone <- c2.Heartbeat() }()
	waitSchedulerEntries(t, sched, 1)
	cancel()
	select {
	case err := <-hbDone:
		if err != nil {
			t.Fatalf("heartbeat done branch err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not exit on ctx done")
	}
	waitSchedulerEntries(t, sched, 0)
	_ = c2.Close()
}

func TestTimerSchedulerReconnectIntegration(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var dials atomic.Int32
	fake := clock.NewFake(time.Unix(0, 0))
	sched := newTimerSchedulerWithClock(fake)
	defer sched.Stop()
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			TimerScheduler:  sched,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				if dials.Add(1) == 1 {
					return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
				}
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
		},
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := <-ts.newConn
	_ = first.Close()
	waitFor(t, 2*time.Second, func() bool {
		sched.mu.Lock()
		defer sched.mu.Unlock()
		for _, e := range sched.entries {
			if e.deadline.Equal(fake.Now().Add(10 * time.Millisecond)) {
				return true
			}
		}
		return false
	}, "reconnect backoff not scheduled")
	waitSchedulerTimer(t, sched)
	fake.Advance(10 * time.Millisecond)
	waitFor(t, 2*time.Second, func() bool { return dials.Load() >= 2 }, "reconnect did not dial via scheduler")
	second := <-ts.newConn
	_ = second.Close()
	parent, cancel := context.WithCancel(context.Background())
	var dials2 atomic.Int32
	rc2, err := NewReconnectClient(parent, ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			TimerScheduler:  sched,
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				dials2.Add(1)
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
		},
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient rc2: %v", err)
	}
	if err := rc2.Start(); err != nil {
		t.Fatalf("Start rc2: %v", err)
	}
	third := <-ts.newConn
	_ = third.Close()
	waitFor(t, time.Second, func() bool {
		sched.mu.Lock()
		defer sched.mu.Unlock()
		for _, e := range sched.entries {
			if e.deadline.Equal(fake.Now().Add(time.Hour)) {
				return true
			}
		}
		return false
	}, "rc2 backoff not scheduled")
	cancel()
	select {
	case <-rc2.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("rc2 did not stop on ctx cancel")
	}
	_ = rc2.Close()
	_ = rc.Close()
}

func TestSharedWritePoolBranchesAndEngineIntegration(t *testing.T) {
	var nilPool *SharedWritePool
	if err := nilPool.Do(func() error { return nil }); !errors.Is(err, ErrSharedWritePoolClosed) {
		t.Fatalf("nil pool Do err = %v", err)
	}
	nilPool.Close()
	var nilFn func() error
	if err := NewSharedWritePool(0, 0).Do(nilFn); err != nil {
		t.Fatalf("nil fn err = %v", err)
	}

	pool := NewSharedWritePool(1, 1)
	entered := make(chan struct{})
	release := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- pool.Do(func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	second := make(chan error, 1)
	go func() { second <- pool.Do(func() error { return errors.New("second") }) }()
	waitFor(t, time.Second, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return len(pool.queue) == 1
	}, "second job not queued")
	third := make(chan error, 1)
	go func() { third <- pool.Do(func() error { return nil }) }()
	waitFor(t, time.Second, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return pool.waiting == 1
	}, "third not blocked waiting for capacity")
	closeDone := make(chan struct{})
	go func() { pool.Close(); close(closeDone) }()
	waitFor(t, time.Second, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return pool.closed
	}, "pool not marked closed")
	close(release)
	select {
	case err := <-third:
		if !errors.Is(err, ErrSharedWritePoolClosed) && err == nil {
			t.Fatalf("third err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("third blocked sender not released")
	}
	if err := <-first; err != nil {
		t.Fatalf("first err = %v", err)
	}
	if err := <-second; !errors.Is(err, ErrSharedWritePoolClosed) {
		t.Fatalf("second err = %v", err)
	}
	<-closeDone
	if err := pool.Do(func() error { return nil }); !errors.Is(err, ErrSharedWritePoolClosed) {
		t.Fatalf("closed pool Do err = %v", err)
	}
	pool.Close()

	panicPool := NewSharedWritePool(1, 1)
	if err := panicPool.Do(func() error { panic("pool boom") }); err == nil {
		t.Fatal("panic pool Do should error")
	}
	panicPool.Close()

	// 引擎集成：Server 继承 WritePool + TimerScheduler。
	received := make(chan []byte, 8)
	ts := newTestWSServer(t, func(_ int, data []byte) {
		select {
		case received <- append([]byte(nil), data...):
		default:
		}
	})
	sched := NewTimerScheduler()
	defer sched.Stop()
	enginePool := NewSharedWritePool(2, 16)
	defer enginePool.Close()
	srv := &WebSocketClientServer{
		RWMutex:        new(sync.RWMutex),
		WritePool:      enginePool,
		TimerScheduler: sched,
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("server Start: %v", err)
	}
	client, err := srv.NewClientConnect(&ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect: %v", err)
	}
	if client.writePool != enginePool || client.timerScheduler != sched {
		t.Fatal("server options not inherited by client")
	}
	if err := client.Start(); err != nil {
		t.Fatalf("client Start: %v", err)
	}
	frame := connectCovRawFrame(100, []byte("pooled"))
	if err := client.SendBytes(&frame); err != nil {
		t.Fatalf("pooled SendBytes: %v", err)
	}
	waitFor(t, time.Second, func() bool { return len(received) > 0 }, "pooled frame not received")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("server Stop: %v", err)
	}
}

func TestClientsRegistryModesAndApis(t *testing.T) {
	var nilServer *WebSocketClientServer
	if nilServer.AddClient(connectCovManualClient()) {
		t.Fatal("nil server add should be false")
	}
	if nilServer.RemoveClient(connectCovManualClient()) {
		t.Fatal("nil server remove should be false")
	}
	if nilServer.SnapshotClients() != nil {
		t.Fatal("nil server snapshot should be nil")
	}
	nilServer.ForEachClient(func(*ClientConnect) bool { return true })

	// 模式校验。
	invalid := &WebSocketClientServer{ClientsRegistryMode: "bad"}
	if err := invalid.Start(context.Background()); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid mode Start err = %v", err)
	}
	ts := newTestWSServer(t, nil)
	if _, err := invalid.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true}, nil, nil); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("invalid mode NewClientConnect err = %v", err)
	}

	// legacy API 分支。
	legacy := &WebSocketClientServer{RWMutex: new(sync.RWMutex)}
	c1 := connectCovManualClient()
	if !legacy.AddClient(c1) || legacy.AddClient(c1) {
		t.Fatal("legacy AddClient semantics failed")
	}
	if legacy.AddClient(nil) || legacy.RemoveClient(nil) {
		t.Fatal("legacy nil client semantics failed")
	}
	if snap := legacy.SnapshotClients(); len(snap) != 1 || snap[0] != c1 {
		t.Fatalf("legacy snapshot = %#v", snap)
	}
	seen := 0
	legacy.ForEachClient(func(*ClientConnect) bool { seen++; return false })
	if seen != 1 {
		t.Fatalf("legacy ForEach early seen = %d", seen)
	}
	legacy.ForEachClient(nil)
	if !legacy.RemoveClient(c1) || legacy.RemoveClient(c1) {
		t.Fatal("legacy RemoveClient semantics failed")
	}

	// rcu API 分支与权威集合。
	rcu := &WebSocketClientServer{ClientsRegistryMode: ClientsRegistryRCU, RWMutex: new(sync.RWMutex)}
	a := connectCovManualClient()
	b := connectCovManualClient()
	if !rcu.AddClient(a) || rcu.AddClient(a) {
		t.Fatal("rcu AddClient duplicate semantics failed")
	}
	if !rcu.AddClient(b) {
		t.Fatal("rcu AddClient b failed")
	}
	if len(rcu.SnapshotClients()) != 2 {
		t.Fatalf("rcu snapshot len = %d", len(rcu.SnapshotClients()))
	}
	seen = 0
	rcu.ForEachClient(func(*ClientConnect) bool { seen++; return seen < 1 })
	if seen != 1 {
		t.Fatalf("rcu ForEach early seen = %d", seen)
	}
	rcu.ForEachClient(func(*ClientConnect) bool { seen++; return true })
	if seen != 3 {
		t.Fatalf("rcu ForEach full seen = %d", seen)
	}
	if !rcu.rcuRegistry().contains(a) || rcu.rcuRegistry().contains(nil) || !rcu.clientInRegistryLocked(a) {
		t.Fatal("rcu contains/get failed")
	}
	if !rcu.hasClientsLocked() {
		t.Fatal("rcu hasClientsLocked should be true")
	}
	if !rcu.RemoveClient(a) || rcu.RemoveClient(a) {
		t.Fatal("rcu RemoveClient semantics failed")
	}
	if !rcu.RemoveClient(b) {
		t.Fatal("rcu RemoveClient b failed")
	}
	if rcu.hasClientsLocked() || len(rcu.rcuRegistry().snapshot()) != 0 {
		t.Fatal("rcu registry not emptied")
	}
	if rcu.rcuRegistry().remove(a) {
		t.Fatal("remove on empty shard should be false")
	}
	fresh := newClientRegistry()
	freshC := connectCovManualClient()
	if fresh.remove(freshC) || fresh.contains(freshC) {
		t.Fatal("fresh registry remove/contains should be false")
	}
	// 同分片多元素 copy-on-write 删除与重加。
	multi := newClientRegistry()
	cA := connectCovManualClient()
	cB := connectCovManualClient()
	for offset := 0; offset < 64 && multi.shardFor(cB) != multi.shardFor(cA); offset++ {
		cB = connectCovManualClient()
	}
	if !multi.add(cA) || !multi.add(cB) {
		t.Fatal("multi add failed")
	}
	if !multi.remove(cA) || len(multi.snapshot()) != 1 || !multi.contains(cB) {
		t.Fatal("multi remove failed")
	}
	if !multi.remove(cB) || len(multi.snapshot()) != 0 {
		t.Fatal("multi remove second failed")
	}
	// 32 个客户端保证分片碰撞并覆盖 add 的 cur!=nil 分支。
	collision := newClientRegistry()
	for i := 0; i < 32; i++ {
		if !collision.add(connectCovManualClient()) {
			t.Fatal("collision add failed")
		}
	}
	if len(collision.snapshot()) != 32 {
		t.Fatalf("collision snapshot len = %d", len(collision.snapshot()))
	}

	// rcu NewClientConnect + registry authority Stop 路径。
	rcuSrv := &WebSocketClientServer{ClientsRegistryMode: ClientsRegistryRCU, RWMutex: new(sync.RWMutex)}
	if err := rcuSrv.Start(context.Background()); err != nil {
		t.Fatalf("rcu Start: %v", err)
	}
	client, err := rcuSrv.NewClientConnect(&ClientConfig{ConnectUrl: ts.wsURL, NoAuth: true, HeartbeatTime: time.Hour}, nil, nil)
	if err != nil {
		t.Fatalf("rcu NewClientConnect: %v", err)
	}
	serverConn := <-ts.newConn
	defer serverConn.Close()
	if len(rcuSrv.SnapshotClients()) != 1 {
		t.Fatal("rcu registry did not receive new client")
	}
	rcuSrv.mu.Lock()
	if !rcuSrv.clientInRegistryLocked(client) {
		rcuSrv.mu.Unlock()
		t.Fatal("rcu clientInRegistryLocked false")
	}
	rcuSrv.mu.Unlock()
	if err := rcuSrv.Stop(context.Background()); err != nil {
		t.Fatalf("rcu Stop: %v", err)
	}
	if len(rcuSrv.SnapshotClients()) != 0 {
		t.Fatal("rcu registry not cleared after Stop")
	}

	rcuStop := &WebSocketClientServer{ClientsRegistryMode: ClientsRegistryRCU, RWMutex: new(sync.RWMutex)}
	manual := connectCovManualClient()
	if !rcuStop.AddClient(manual) {
		t.Fatal("add manual for rcu stop failed")
	}
	if err := rcuStop.Start(context.Background()); err != nil {
		t.Fatalf("rcuStop Start: %v", err)
	}
	if err := rcuStop.Stop(context.Background()); err != nil {
		t.Fatalf("rcuStop Stop: %v", err)
	}
	if len(rcuStop.SnapshotClients()) != 0 {
		t.Fatal("manual client not removed after rcu Stop")
	}
}

func TestOutboxConfigAndDisconnectedEnqueue(t *testing.T) {
	base := ReconnectConfig{Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"}}
	badSize := base
	badSize.Outbox = OutboxConfig{Size: -1}
	if _, err := NewReconnectClient(context.Background(), badSize); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("outbox bad size err = %v", err)
	}
	badBytes := base
	badBytes.Outbox = OutboxConfig{MaxBytes: -1}
	if _, err := NewReconnectClient(context.Background(), badBytes); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("outbox bad bytes err = %v", err)
	}
	badPolicy := base
	badPolicy.Outbox = OutboxConfig{FullPolicy: SendFullPolicyWait}
	if _, err := NewReconnectClient(context.Background(), badPolicy); !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("outbox bad policy err = %v", err)
	}
	disabledCfg := OutboxConfig{}
	if err := normalizeOutboxConfig(&disabledCfg); err != nil || disabledCfg.Size != 0 || disabledCfg.FullPolicy != SendFullPolicyReject {
		t.Fatalf("disabled outbox config = %+v err=%v", disabledCfg, err)
	}
	defCfg := OutboxConfig{Enabled: true}
	if err := normalizeOutboxConfig(&defCfg); err != nil || defCfg.Size != defaultOutboxSize || defCfg.MaxBytes != defaultOutboxMaxBytes {
		t.Fatalf("default outbox config = %+v err=%v", defCfg, err)
	}

	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
		Outbox: OutboxConfig{Enabled: true, Size: 3, MaxBytes: 64},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient outbox: %v", err)
	}
	if rc.OutboxLen() != 0 {
		t.Fatal("initial outbox not empty")
	}
	frame := connectCovRawFrame(100, []byte("ab"))
	if err := rc.SendBytes(&frame); err != nil {
		t.Fatalf("outbox SendBytes: %v", err)
	}
	if rc.OutboxLen() != 1 {
		t.Fatalf("outbox len = %d", rc.OutboxLen())
	}
	if err := rc.SendBytes(nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("outbox nil bytes err = %v", err)
	}
	if err := rc.SendText(nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("outbox nil text err = %v", err)
	}
	if err := rc.Send(ws.ClientMessage{}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("outbox nil message err = %v", err)
	}
	text := []byte("txt")
	if err := rc.SendText(&text); err != nil {
		t.Fatalf("outbox SendText: %v", err)
	}
	if err := rc.Send(ws.ClientMessage{Message: &frame}); err != nil {
		t.Fatalf("outbox Send: %v", err)
	}
	if err := rc.SendBytes(&frame); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("outbox full err = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := rc.SendBytesContext(ctx, &frame); !errors.Is(err, context.Canceled) {
		t.Fatalf("outbox canceled bytes err = %v", err)
	}
	if err := rc.SendTextContext(ctx, &text); !errors.Is(err, context.Canceled) {
		t.Fatalf("outbox canceled text err = %v", err)
	}
	if err := rc.SendContext(ctx, ws.ClientMessage{Message: &frame}); !errors.Is(err, context.Canceled) {
		t.Fatalf("outbox canceled send err = %v", err)
	}
	if err := rc.SendData(0, nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("outbox empty type err = %v", err)
	}
	if err := rc.SendDataContext(ctx, 100, map[string]string{"k": "v"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("outbox canceled data err = %v", err)
	}
	if err := rc.SendData(100, make(chan int)); err == nil {
		t.Fatal("outbox json error expected")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("close outbox client: %v", err)
	}
	rc.outbox.mu.Lock()
	closed := rc.outbox.closed
	rc.outbox.mu.Unlock()
	if !closed {
		t.Fatal("outbox not cleared on close")
	}
	if err := rc.outbox.enqueue(websocket.BinaryMessage, []byte("x")); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("closed outbox enqueue err = %v", err)
	}
	if (*ReconnectClient)(nil).OutboxLen() != 0 {
		t.Fatal("nil client OutboxLen should be 0")
	}

	// 字节预算与单帧超限。
	small, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
		Outbox: OutboxConfig{Enabled: true, Size: 10, MaxBytes: 8},
	})
	if err != nil {
		t.Fatalf("small outbox client: %v", err)
	}
	big := connectCovRawFrame(100, []byte("0123456789")) // 14 bytes > 8
	if err := small.SendBytes(&big); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("oversized outbox frame err = %v", err)
	}
	five := connectCovRawFrame(100, []byte("0")) // 5 bytes
	if err := small.SendBytes(&five); err != nil {
		t.Fatalf("small outbox first frame: %v", err)
	}
	if err := small.SendBytes(&five); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("outbox cumulative bytes err = %v", err)
	}
	_ = small.Close()

	// auto 协议下断线入队校验非法帧。
	autoRC, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "auto"},
		Outbox: OutboxConfig{Enabled: true, Size: 4, MaxBytes: 1024},
	})
	if err != nil {
		t.Fatalf("auto outbox client: %v", err)
	}
	bad := []byte{1, 2, 3}
	if err := autoRC.SendBytes(&bad); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("auto invalid frame err = %v", err)
	}
	// SendData 在断线时按配置协议编码并成功入队，之后停止客户端返回明确错误。
	if err := autoRC.SendData(100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("auto outbox SendData: %v", err)
	}
	if autoRC.OutboxLen() != 1 {
		t.Fatalf("auto outbox len = %d", autoRC.OutboxLen())
	}
	if err := autoRC.Close(); err != nil {
		t.Fatalf("auto outbox close: %v", err)
	}
	if err := autoRC.SendData(100, map[string]string{"k": "v"}); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("stopped reconnect SendData err = %v", err)
	}

	// flush 错误与 nil 分支。
	o := newDisconnectOutbox(OutboxConfig{Size: 2, MaxBytes: 64})
	if err := o.flush(nil); err != nil {
		t.Fatalf("nil client flush err = %v", err)
	}
	var nilOutbox *disconnectOutbox
	if err := nilOutbox.flush(&ClientConnect{}); err != nil {
		t.Fatalf("nil outbox flush err = %v", err)
	}
	if nilOutbox.pending() != 0 {
		t.Fatal("nil outbox pending should be 0")
	}
	nilOutbox.clear()
	if err := o.enqueue(websocket.BinaryMessage, []byte("data")); err != nil {
		t.Fatalf("enqueue for flush err = %v", err)
	}
	manual := connectCovManualClient()
	manual.proto.Store(newConnectProtocol("v1", false))
	if err := o.flush(manual); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("flush closed client err = %v", err)
	}
	if o.pending() != 1 {
		t.Fatal("failed flush should keep pending frame")
	}
}

func TestOutboxReconnectFlushAndErrorBranches(t *testing.T) {
	received := make(chan []byte, 16)
	ts := newTestWSServer(t, func(_ int, data []byte) {
		select {
		case received <- append([]byte(nil), data...):
		default:
		}
	})
	var dials atomic.Int32
	secondDial := make(chan struct{})
	release := make(chan struct{})
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				if dials.Add(1) == 2 {
					close(secondDial)
					select {
					case <-release:
					case <-ctx.Done():
						return nil, nil, ctx.Err()
					}
				}
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
		Jitter:     -1,
		Outbox:     OutboxConfig{Enabled: true, Size: 8, MaxBytes: 4096},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := <-ts.newConn
	waitFor(t, 2*time.Second, func() bool { return rc.IsConnected() }, "not connected after start")
	// 连接可用时 outbox 路径直接发送（覆盖 binary/text 成功分支）。
	directText := []byte("direct")
	directFrame := connectCovRawFrame(100, []byte("d"))
	if err := rc.SendText(&directText); err != nil {
		t.Fatalf("connected outbox SendText: %v", err)
	}
	if err := rc.SendBytes(&directFrame); err != nil {
		t.Fatalf("connected outbox SendBytes: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return len(received) >= 2 }, "direct outbox frames not received")
	_ = first.Close()
	select {
	case <-secondDial:
	case <-time.After(2 * time.Second):
		t.Fatal("second dial not started")
	}
	waitFor(t, time.Second, func() bool { return rc.Current() == nil }, "current not cleared after disconnect")
	frame := connectCovRawFrame(100, []byte("a"))
	if err := rc.SendBytes(&frame); err != nil {
		t.Fatalf("outbox SendBytes: %v", err)
	}
	text := []byte("b")
	if err := rc.SendText(&text); err != nil {
		t.Fatalf("outbox SendText: %v", err)
	}
	if err := rc.SendData(100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("outbox SendData: %v", err)
	}
	if rc.OutboxLen() != 3 {
		t.Fatalf("outbox pending = %d", rc.OutboxLen())
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool { return len(received) >= 5 }, "outbox frames not flushed after reconnect")
	waitFor(t, time.Second, func() bool { return rc.OutboxLen() == 0 }, "outbox not emptied after flush")
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 非断线类发送错误直接返回，不进入 outbox。
	ts2 := newTestWSServer(t, nil)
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
	session, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts2.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		Dialer:          dialer,
	}, nil)
	if err != nil {
		t.Fatalf("dial session: %v", err)
	}
	rcErr, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: ts2.wsURL, NoAuth: true, ProtocolVersion: "v1"},
		Outbox: OutboxConfig{Enabled: true, Size: 2, MaxBytes: 64},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient rcErr: %v", err)
	}
	rcErr.mu.Lock()
	rcErr.current = session
	rcErr.mu.Unlock()
	wrapper.fail.Store(true)
	if err := rcErr.SendBytes(&frame); err == nil || errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("non-disconnect send err = %v", err)
	}
	_ = session.Close()
	_ = rcErr.Close()

	// 当前会话发送返回连接已关闭映射为断线后入队（覆盖 mapped 分支）。
	rcMapped, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
		Outbox: OutboxConfig{Enabled: true, Size: 2, MaxBytes: 64},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient rcMapped: %v", err)
	}
	deadManual := connectCovManualClient()
	deadManual.proto.Store(newConnectProtocol("v1", false))
	rcMapped.mu.Lock()
	rcMapped.current = deadManual
	rcMapped.mu.Unlock()
	if err := rcMapped.SendBytes(&frame); err != nil {
		t.Fatalf("mapped disconnected SendBytes: %v", err)
	}
	if rcMapped.OutboxLen() != 1 {
		t.Fatalf("mapped outbox len = %d", rcMapped.OutboxLen())
	}

	// outbox 未启用时断线返回 ErrReconnectNotConnected。
	rcNoOutbox, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient rcNoOutbox: %v", err)
	}
	if err := rcNoOutbox.sendFrameWithOutbox(nil, websocket.TextMessage, []byte("x"), false); !errors.Is(err, ErrReconnectNotConnected) {
		t.Fatalf("no outbox send err = %v", err)
	}

	// nil ctx / 非断线客户端状态分支。
	o := newDisconnectOutbox(OutboxConfig{Size: 2, MaxBytes: 64})
	rcNilCtx, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://127.0.0.1:1", NoAuth: true, ProtocolVersion: "v1"},
		Outbox: OutboxConfig{Enabled: true, Size: 2, MaxBytes: 64},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient rcNilCtx: %v", err)
	}
	if err := rcNilCtx.sendFrameWithOutbox(nil, websocket.TextMessage, []byte("x"), false); err != nil {
		t.Fatalf("nil ctx sendFrameWithOutbox: %v", err)
	}
	if err := rcNilCtx.sendDataOutbox(nil, 100, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("nil ctx sendDataOutbox: %v", err)
	}
	rcNilCtx.mu.Lock()
	rcNilCtx.stopped = true
	rcNilCtx.mu.Unlock()
	if err := rcNilCtx.sendFrameWithOutbox(context.Background(), websocket.TextMessage, []byte("x"), false); !errors.Is(err, ErrReconnectClientClosed) {
		t.Fatalf("stopped sendFrameWithOutbox err = %v", err)
	}
	if o.pending() != 0 {
		t.Fatal("unexpected pending")
	}
}
func TestOutboxReconnectFlushFailureLogged(t *testing.T) {
	ts := newTestWSServer(t, nil)
	var dials atomic.Int32
	secondDial := make(chan struct{})
	release := make(chan struct{})
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "auto",
			dialContext: func(ctx context.Context, rawURL string) (*websocket.Conn, *http.Response, error) {
				if dials.Add(1) == 2 {
					close(secondDial)
					select {
					case <-release:
					case <-ctx.Done():
						return nil, nil, ctx.Err()
					}
				}
				return websocket.DefaultDialer.DialContext(ctx, rawURL, nil)
			},
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
		Jitter:     -1,
		Outbox:     OutboxConfig{Enabled: true, Size: 4, MaxBytes: 1024},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := <-ts.newConn
	_ = first.Close()
	select {
	case <-secondDial:
	case <-time.After(2 * time.Second):
		t.Fatal("second dial not started")
	}
	// 直接注入不合法帧绕过 enqueue 校验，使重连后 flush 返回错误并触发日志分支。
	if err := rc.outbox.enqueue(websocket.BinaryMessage, []byte{1, 2, 3}); err != nil {
		t.Fatalf("inject invalid frame: %v", err)
	}
	close(release)
	waitFor(t, 2*time.Second, func() bool { return rc.IsConnected() }, "not reconnected")
	if rc.OutboxLen() != 1 {
		t.Fatalf("failed flush should keep pending frame, len=%d", rc.OutboxLen())
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
