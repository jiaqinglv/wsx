package ws

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== 认证槽饱和 harness helpers ====================

type authProfGate struct {
	release     chan struct{}
	releaseOnce sync.Once
	entered     chan struct{}
	enteredOnce sync.Once
	expected    int32
	enteredN    atomic.Int32
}

func newAuthProfGate(expected int) *authProfGate {
	return &authProfGate{
		release:  make(chan struct{}),
		entered:  make(chan struct{}),
		expected: int32(expected),
	}
}

func (g *authProfGate) enter() {
	if g.enteredN.Add(1) >= g.expected {
		g.enteredOnce.Do(func() { close(g.entered) })
	}
}

func (g *authProfGate) wait() bool {
	g.enter()
	<-g.release
	return true
}

func (g *authProfGate) open() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func authProfInstallAuth(sp *Space, gate *atomic.Pointer[authProfGate]) {
	sp.SetSpaceAuth(func(*Client) bool {
		g := gate.Load()
		if g == nil {
			return true
		}
		return g.wait()
	})
	sp.SetRecheckAuthOnSend(true)
}

func authProfNewServer(tb testing.TB, mutate func(*WSConfig)) *Server {
	tb.Helper()
	cfg := &WSConfig{
		Addr:                       "auth-prof-test",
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
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func authProfNewSpace(tb testing.TB, srv *Server, name string) *Space {
	tb.Helper()
	sp, err := NewSpace(name, nil)
	if err != nil {
		tb.Fatalf("NewSpace(%s): %v", name, err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		tb.Fatalf("JoinSpace(%s): %v", name, err)
	}
	return sp
}

func authProfJoinClient(tb testing.TB, srv *Server, sp *Space, id int64) *Client {
	tb.Helper()
	c := newTestAsyncClient(id, &websocket.Conn{}, srv)
	if err := sp.Join(c); err != nil {
		tb.Fatalf("join client %d: %v", id, err)
	}
	return c
}

func authProfSetAuthTimeout(tb testing.TB, srv *Server, d time.Duration) {
	tb.Helper()
	h := srv.spaceBroadcastHubForUse()
	if h == nil {
		tb.Fatal("auth timeout set: hub not initialized")
	}
	h.mu.Lock()
	h.cfg.authTimeout = d
	h.mu.Unlock()
}

func authProfWaitTask(tb testing.TB, task *BroadcastTask) *BroadcastResult {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := task.Wait(ctx)
	if err != nil || res == nil {
		tb.Fatalf("task wait failed: res=%+v err=%v", res, err)
	}
	return res
}

func authProfWaitFor(tb testing.TB, msg string, fn func() bool) {
	tb.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			tb.Fatal(msg)
		}
		runtime.Gosched()
	}
}

func authProfWaitCh(tb testing.TB, msg string, ch <-chan struct{}) {
	tb.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		tb.Fatal(msg)
	}
}

func authProfCountSamples(samples []*BroadcastRecipientError, target error) (matched, authCat int) {
	for _, sample := range samples {
		if sample == nil {
			continue
		}
		if sample.Category() == BroadcastErrorCategoryAuth {
			authCat++
		}
		if errors.Is(sample, target) {
			matched++
		}
	}
	return matched, authCat
}

// authProfRoundCounts 汇总单轮饱和场景的收件人/拒绝分布，供测试断言与基准指标复用。
type authProfRoundCounts struct {
	Enqueued   int
	Failed     int
	Capacity   int
	Timeouts   int
	QueueFull  int
	AuthActive int
	Residual   int
}

type authProfSaturationEnv struct {
	srv          *Server
	workers      int
	holdSpaces   []*Space
	holdClients  []*Client
	extraSpaces  []*Space
	extraClients []*Client
	probeSpace   *Space
	gate         atomic.Pointer[authProfGate]
	payload      []byte
}

func newAuthProfSaturationEnv(tb testing.TB, workers int) *authProfSaturationEnv {
	tb.Helper()
	queueSize := 2 * workers
	spaceWorkers := 4
	if workers > spaceWorkers {
		spaceWorkers = workers
	}
	srv := authProfNewServer(tb, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = spaceWorkers
		c.SpaceBroadcastAuthWorkers = workers
		c.SpaceBroadcastQueueSize = queueSize
		c.SpaceBroadcastMaxSpaces = 64
		c.SpaceBroadcastAuthTimeoutSeconds = 5
	})
	env := &authProfSaturationEnv{
		srv:     srv,
		workers: workers,
		payload: []byte("auth-prof-saturation"),
	}
	nextID := int64(1)
	for i := 0; i < workers; i++ {
		sp := authProfNewSpace(tb, srv, fmt.Sprintf("auth-prof-hold-w%d-%d", workers, i))
		c := authProfJoinClient(tb, srv, sp, nextID)
		nextID++
		env.holdSpaces = append(env.holdSpaces, sp)
		env.holdClients = append(env.holdClients, c)
		authProfInstallAuth(sp, &env.gate)
	}
	for i := 0; i < workers; i++ {
		sp := authProfNewSpace(tb, srv, fmt.Sprintf("auth-prof-extra-w%d-%d", workers, i))
		c := authProfJoinClient(tb, srv, sp, nextID)
		nextID++
		env.extraSpaces = append(env.extraSpaces, sp)
		env.extraClients = append(env.extraClients, c)
		authProfInstallAuth(sp, &env.gate)
	}
	env.probeSpace = authProfNewSpace(tb, srv, fmt.Sprintf("auth-prof-probe-w%d", workers))
	authProfInstallAuth(env.probeSpace, &env.gate)
	return env
}

// authProfRunSaturationRound 执行一轮确定性饱和场景：
//  1. workers 个跨 Space 的任务占满全部认证槽位（回调阻塞在可控 gate）；
//  2. workers 个额外任务并发提交，因槽位耗尽立即容量拒绝；
//  3. 在同一 Space 的阻塞任务后排队 workers 个 pending 任务填满 QueueSize；
//  4. 再提交一个任务触发 ErrSpaceBroadcastQueueFull；
//  5. 释放 gate 后所有成功任务按 FIFO 收敛并入队，槽位/残留归零。
func authProfRunSaturationRound(tb testing.TB, env *authProfSaturationEnv) authProfRoundCounts {
	tb.Helper()
	workers := env.workers
	gate := newAuthProfGate(workers)
	env.gate.Store(gate)
	defer func() {
		gate.open()
		env.gate.Store(nil)
	}()

	ctx := context.Background()
	counts := authProfRoundCounts{}

	holdTasks := make([]*BroadcastTask, 0, workers)
	for _, sp := range env.holdSpaces {
		task, err := env.srv.SendAllSpaceBytesAsync(ctx, sp.GetName(), &env.payload)
		if err != nil {
			tb.Fatalf("hold submit: %v", err)
		}
		holdTasks = append(holdTasks, task)
	}
	authProfWaitCh(tb, "holding auth callbacks did not saturate slots", gate.entered)
	authProfWaitFor(tb, "auth slots not fully active", func() bool {
		return env.srv.Stats().SpaceBroadcastAuthActive == workers
	})

	for i, sp := range env.extraSpaces {
		task, err := env.srv.SendAllSpaceBytesAsync(ctx, sp.GetName(), &env.payload)
		if err != nil {
			tb.Fatalf("extra submit %d: %v", i, err)
		}
		res := authProfWaitTask(tb, task)
		if res.Recipients != 1 || res.Failed != 1 || res.Enqueued != 0 {
			tb.Fatalf("extra task %d res=%+v", i, res)
		}
		matched, authCat := authProfCountSamples(res.Samples, ErrSpaceBroadcastAuthCapacity)
		if matched != 1 || authCat != 1 {
			tb.Fatalf("extra task %d capacity samples=%#v matched=%d authCat=%d", i, res.Samples, matched, authCat)
		}
		counts.Failed++
		counts.Capacity++
	}

	pendingTasks := make([]*BroadcastTask, 0, workers)
	for i := 0; i < workers; i++ {
		task, err := env.srv.SendAllSpaceBytesAsync(ctx, env.holdSpaces[0].GetName(), &env.payload)
		if err != nil {
			tb.Fatalf("pending fill submit %d: %v", i, err)
		}
		pendingTasks = append(pendingTasks, task)
	}
	probeTask, err := env.srv.SendAllSpaceBytesAsync(ctx, env.probeSpace.GetName(), &env.payload)
	if !errors.Is(err, ErrSpaceBroadcastQueueFull) || probeTask != nil {
		tb.Fatalf("queue-full probe task=%v err=%v", probeTask, err)
	}
	counts.QueueFull++

	gate.open()

	for i, task := range holdTasks {
		res := authProfWaitTask(tb, task)
		if res.Recipients != 1 || res.Enqueued != 1 || res.Failed != 0 {
			tb.Fatalf("hold task %d res=%+v", i, res)
		}
		counts.Enqueued += res.Enqueued
	}
	for i, task := range pendingTasks {
		res := authProfWaitTask(tb, task)
		if res.Recipients != 1 || res.Enqueued != 1 || res.Failed != 0 {
			tb.Fatalf("pending task %d res=%+v", i, res)
		}
		counts.Enqueued += res.Enqueued
	}

	authProfWaitFor(tb, "auth slots did not converge after saturation round", func() bool {
		st := env.srv.Stats()
		return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
	})
	st := env.srv.Stats()
	counts.AuthActive = st.SpaceBroadcastAuthActive
	counts.Residual = st.SpaceBroadcastAuthResidual

	totalMsgs := 0
	for i, c := range env.holdClients {
		msgs := asyncDrainClient(c)
		want := 1
		if i == 0 {
			want = 1 + workers
		}
		if len(msgs) != want {
			tb.Fatalf("hold client %d msgs=%d want=%d", i, len(msgs), want)
		}
		totalMsgs += len(msgs)
	}
	for i, c := range env.extraClients {
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			tb.Fatalf("extra client %d enqueued %d", i, len(msgs))
		}
	}
	if totalMsgs != 2*workers {
		tb.Fatalf("total enqueued msgs=%d want=%d", totalMsgs, 2*workers)
	}
	env.gate.Store(nil)
	return counts
}

type authProfTimeoutEnv struct {
	srv     *Server
	workers int
	sp      *Space
	clients []*Client
	gate    atomic.Pointer[authProfGate]
	payload []byte
}

func newAuthProfTimeoutEnv(tb testing.TB, workers int, timeout time.Duration) *authProfTimeoutEnv {
	tb.Helper()
	spaceWorkers := 4
	if workers > spaceWorkers {
		spaceWorkers = workers
	}
	srv := authProfNewServer(tb, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = spaceWorkers
		c.SpaceBroadcastAuthWorkers = workers
		c.SpaceBroadcastQueueSize = 2 * workers
		c.SpaceBroadcastMaxSpaces = 64
		c.SpaceBroadcastAuthTimeoutSeconds = 5
	})
	authProfSetAuthTimeout(tb, srv, timeout)
	env := &authProfTimeoutEnv{
		srv:     srv,
		workers: workers,
		payload: []byte("auth-prof-timeout"),
	}
	env.sp = authProfNewSpace(tb, srv, fmt.Sprintf("auth-prof-timeout-w%d", workers))
	for i := 0; i < workers; i++ {
		env.clients = append(env.clients, authProfJoinClient(tb, srv, env.sp, int64(i+1)))
	}
	authProfInstallAuth(env.sp, &env.gate)
	return env
}

// authProfRunTimeoutRound 执行一轮认证超时 fail-closed：
// 槽位被慢回调占满 -> 全部超时失败 -> 残留计数等于 workers 且不超过槽位上限 ->
// 释放阻塞回调后 active/residual 归零，且超时后的晚到 allow 不入队。
func authProfRunTimeoutRound(tb testing.TB, env *authProfTimeoutEnv) authProfRoundCounts {
	tb.Helper()
	workers := env.workers
	gate := newAuthProfGate(workers)
	env.gate.Store(gate)
	defer func() {
		gate.open()
		env.gate.Store(nil)
	}()

	before := env.srv.Stats()
	ctx := context.Background()
	task, err := env.srv.SendAllSpaceBytesAsync(ctx, env.sp.GetName(), &env.payload)
	if err != nil {
		tb.Fatalf("timeout submit: %v", err)
	}
	authProfWaitCh(tb, "timeout auth callbacks did not enter", gate.entered)
	res := authProfWaitTask(tb, task)
	if res.Recipients != workers || res.Failed != workers || res.Enqueued != 0 {
		tb.Fatalf("timeout res=%+v want failed=%d", res, workers)
	}
	timeoutSamples, authCat := authProfCountSamples(res.Samples, errSpaceBroadcastAuthTimeout)
	if timeoutSamples != workers || authCat != workers {
		tb.Fatalf("timeout samples=%#v matched=%d authCat=%d", res.Samples, timeoutSamples, authCat)
	}
	afterTimeout := env.srv.Stats()
	if got := afterTimeout.SpaceBroadcastAuthTimeouts - before.SpaceBroadcastAuthTimeouts; got != uint64(workers) {
		tb.Fatalf("timeouts delta=%d want=%d stats=%+v", got, workers, afterTimeout)
	}
	if afterTimeout.SpaceBroadcastAuthActive != workers || afterTimeout.SpaceBroadcastAuthResidual != workers {
		tb.Fatalf("after timeout stats=%+v want active=%d residual=%d", afterTimeout, workers, workers)
	}
	if afterTimeout.SpaceBroadcastAuthResidual > workers {
		tb.Fatalf("residual exceeds slots: %+v", afterTimeout)
	}

	gate.open()
	authProfWaitFor(tb, "timeout residual callbacks did not release slots", func() bool {
		st := env.srv.Stats()
		return st.SpaceBroadcastAuthActive == 0 && st.SpaceBroadcastAuthResidual == 0
	})
	for i, c := range env.clients {
		if msgs := asyncDrainClient(c); len(msgs) != 0 {
			tb.Fatalf("timed-out late allow enqueued client %d msgs=%d", i, len(msgs))
		}
	}
	st := env.srv.Stats()
	env.gate.Store(nil)
	return authProfRoundCounts{
		Enqueued:   res.Enqueued,
		Failed:     res.Failed,
		Timeouts:   timeoutSamples,
		AuthActive: st.SpaceBroadcastAuthActive,
		Residual:   st.SpaceBroadcastAuthResidual,
	}
}

// authProfVerifyTimeoutProbe 在超时清理后验证槽位可复用且回调放行正常入队。
func authProfVerifyTimeoutProbe(tb testing.TB, env *authProfTimeoutEnv) {
	tb.Helper()
	ctx := context.Background()
	task, err := env.srv.SendAllSpaceBytesAsync(ctx, env.sp.GetName(), &env.payload)
	if err != nil {
		tb.Fatalf("probe submit after timeout: %v", err)
	}
	res := authProfWaitTask(tb, task)
	if res.Recipients != env.workers || res.Enqueued != env.workers || res.Failed != 0 {
		tb.Fatalf("probe after timeout res=%+v want enqueued=%d", res, env.workers)
	}
	for i, c := range env.clients {
		if msgs := asyncDrainClient(c); len(msgs) != 1 {
			tb.Fatalf("probe client %d msgs=%d want=1", i, len(msgs))
		}
	}
	st := env.srv.Stats()
	if st.SpaceBroadcastAuthActive != 0 || st.SpaceBroadcastAuthResidual != 0 {
		tb.Fatalf("probe auth stats not converged: %+v", st)
	}
}

// ==================== focused tests ====================

func TestSpaceBroadcastAuthSlotSaturationHarness(t *testing.T) {
	for _, workers := range []int{1, 4, 8} {
		workers := workers
		t.Run(fmt.Sprintf("saturation-workers=%d", workers), func(t *testing.T) {
			env := newAuthProfSaturationEnv(t, workers)
			counts := authProfRunSaturationRound(t, env)
			st := env.srv.Stats()
			if st.SpaceBroadcastAuthTimeouts != 0 ||
				st.SpaceBroadcastAuthCapacityExhausted != uint64(counts.Capacity) ||
				st.SpaceBroadcastAuthRejected != uint64(counts.Capacity) ||
				st.SpaceBroadcastQueueFull != 1 ||
				st.SpaceBroadcastAuthActive != 0 || st.SpaceBroadcastAuthResidual != 0 {
				t.Fatalf("workers=%d saturation stats=%+v counts=%+v", workers, st, counts)
			}
			t.Logf("workers=%d saturation round: enqueued=%d failed=%d capacity_rejected=%d queue_full=%d active=%d residual=%d",
				workers, counts.Enqueued, counts.Failed, counts.Capacity, counts.QueueFull,
				st.SpaceBroadcastAuthActive, st.SpaceBroadcastAuthResidual)
		})

		t.Run(fmt.Sprintf("timeout-workers=%d", workers), func(t *testing.T) {
			env := newAuthProfTimeoutEnv(t, workers, 10*time.Millisecond)
			counts := authProfRunTimeoutRound(t, env)
			if counts.Timeouts != workers || counts.Failed != workers || counts.Enqueued != 0 ||
				counts.AuthActive != 0 || counts.Residual != 0 {
				t.Fatalf("workers=%d timeout counts=%+v", workers, counts)
			}
			authProfVerifyTimeoutProbe(t, env)
			t.Logf("workers=%d timeout round: failed=%d timeouts=%d residual_after=0 slot_reusable=true",
				workers, counts.Failed, counts.Timeouts)

			stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := env.srv.Stop(stopCtx); err != nil {
				t.Fatalf("Stop after timeout harness: %v", err)
			}
			asyncVerifyNoLeaks(t)
		})
	}
}

// ==================== benchmarks ====================

func benchmarkAuthProfSaturation(b *testing.B, workers int) {
	env := newAuthProfSaturationEnv(b, workers)
	b.ReportAllocs()
	b.ResetTimer()
	var total authProfRoundCounts
	for i := 0; i < b.N; i++ {
		counts := authProfRunSaturationRound(b, env)
		total.Enqueued += counts.Enqueued
		total.Failed += counts.Failed
		total.Capacity += counts.Capacity
		total.QueueFull += counts.QueueFull
	}
	b.StopTimer()
	n := float64(b.N)
	b.ReportMetric(float64(total.Enqueued)/n, "enq/op")
	b.ReportMetric(float64(total.Failed)/n, "fail/op")
	b.ReportMetric(float64(total.Capacity)/n, "capreject/op")
	b.ReportMetric(float64(total.QueueFull)/n, "queuefull/op")
	b.Logf("workers=%d rounds=%d enqueued=%d failed=%d capacity_rejected=%d queue_full=%d",
		workers, b.N, total.Enqueued, total.Failed, total.Capacity, total.QueueFull)
}

func benchmarkAuthProfTimeout(b *testing.B, workers int) {
	env := newAuthProfTimeoutEnv(b, workers, 3*time.Millisecond)
	b.ReportAllocs()
	b.ResetTimer()
	var total authProfRoundCounts
	for i := 0; i < b.N; i++ {
		counts := authProfRunTimeoutRound(b, env)
		total.Enqueued += counts.Enqueued
		total.Failed += counts.Failed
		total.Timeouts += counts.Timeouts
	}
	b.StopTimer()
	n := float64(b.N)
	b.ReportMetric(float64(total.Enqueued)/n, "enq/op")
	b.ReportMetric(float64(total.Failed)/n, "fail/op")
	b.ReportMetric(float64(total.Timeouts)/n, "timeout/op")
	b.Logf("workers=%d rounds=%d failed=%d timeouts=%d", workers, b.N, total.Failed, total.Timeouts)
}

func BenchmarkSpaceBroadcastAuthSlotSaturation(b *testing.B) {
	for _, workers := range []int{1, 4, 8} {
		workers := workers
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			benchmarkAuthProfSaturation(b, workers)
		})
	}
}

func BenchmarkSpaceBroadcastAuthTimeoutConvergence(b *testing.B) {
	for _, workers := range []int{1, 4, 8} {
		workers := workers
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			benchmarkAuthProfTimeout(b, workers)
		})
	}
}
