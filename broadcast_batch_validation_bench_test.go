package ws

// 本文件为广播/写池批处理收益验证补充可复现基准（仅测试代码，不修改生产路径与默认值）：
//  1) BenchmarkSpaceBroadcastBatchValidationHotSpot 验证 SetSpaceBroadcastBatchSize（异步广播
//     worker 从分片队列批量取任务，默认 1）在“小空间 + 深队列”高频热点广播下的吞吐/延迟/分配，
//     并输出有效批大小（WorkerDrainedJobs/WorkerDrains）；
//  2) BenchmarkWriterPoolBatchValidationHotSpot 验证 writer_pool_batch_size（默认归一化 32）在
//     “少量热点 client + 每 client 深队列小消息”下的吞吐/写入等待/调度合并与重排队计数
//     （WriterPoolWakes/CoalescedWakes/BatchRequeues）。
//
// 基准每次迭代均校验任务结果/写入条数，不使用 sleep 等待收敛；写延迟模式仅用测试桩
// 模拟 P3 观测到的单次 socket 写耗时（约 10µs），不改变生产实现。

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const (
	bbvPayload = "broadcast-batch-validation"
	bbvTimeout = 30 * time.Second
)

// ==================== 异步广播 worker 批处理 ====================

type bbvBroadcastEnv struct {
	srv     *Server
	clients []*Client
	space   string
	members int
}

func newBBVBroadcastEnv(b *testing.B, members, workers, batchSize, burst int) *bbvBroadcastEnv {
	b.Helper()
	cfg := &WSConfig{
		Addr:                       "broadcast-batch-validation",
		SendQueueSize:              burst + 64,
		MaxQueuedBytes:             64 * 1024 * 1024,
		SpaceBroadcastAsyncEnabled: true,
		SpaceBroadcastWorkers:      workers,
		SpaceBroadcastQueueSize:    burst*2 + 16,
		SpaceBroadcastQueueBytes:   64 * 1024 * 1024,
	}
	srv := &Server{
		cfg:         cfg,
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		OnClosed:    func(*Client) error { return nil },
	}
	sp, err := NewSpace("broadcast-batch-validation-room", nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		b.Fatal(err)
	}
	clients := make([]*Client, 0, members)
	for i := 0; i < members; i++ {
		c := NewWebSocketClient(int64(i+1), fmt.Sprintf("bbv-%d", i+1), "/", PC_WEB, &websocket.Conn{}, srv)
		c.OnError = func(EventError, error) {}
		setRootClientProtocol(c, "v1", false)
		c.sendOnce.Do(func() {})
		if err := sp.Join(c); err != nil {
			b.Fatal(err)
		}
		clients = append(clients, c)
	}
	if err := srv.SetSpaceBroadcastBatchSize(batchSize); err != nil {
		b.Fatal(err)
	}
	return &bbvBroadcastEnv{srv: srv, clients: clients, space: "broadcast-batch-validation-room", members: members}
}

func (e *bbvBroadcastEnv) close(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.srv.Stop(ctx); err != nil {
		b.Errorf("stop server: %v", err)
	}
}

func bbvPercentile(samples []time.Duration, q float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	idx := int(q * float64(len(samples)-1))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return samples[idx]
}

// BenchmarkSpaceBroadcastBatchValidationHotSpot 使用单一热点空间与突发任务积压，
// 对比 SetSpaceBroadcastBatchSize=1/8/16/64 的吞吐、每任务等待、有效批大小与分配。
func BenchmarkSpaceBroadcastBatchValidationHotSpot(b *testing.B) {
	scenarios := []struct {
		name    string
		workers int
		members int
		burst   int
	}{
		{name: "workers1_members64_burst256", workers: 1, members: 64, burst: 256},
		{name: "workers8_members64_burst512", workers: 8, members: 64, burst: 512},
	}
	for _, sc := range scenarios {
		for _, batchSize := range []int{1, 8, 16, 64} {
			b.Run(fmt.Sprintf("%s/batch_%d", sc.name, batchSize), func(b *testing.B) {
				env := newBBVBroadcastEnv(b, sc.members, sc.workers, batchSize, sc.burst)
				defer env.close(b)

				payload := []byte(bbvPayload)
				ctx := context.Background()
				tasks := make([]*BroadcastTask, sc.burst)
				submitAt := make([]time.Time, sc.burst)
				latencies := make([]time.Duration, 0, sc.burst*8)

				runBurst := func() (submitDur, completeDur, drainDur time.Duration) {
					start := time.Now()
					for j := 0; j < sc.burst; j++ {
						submitAt[j] = time.Now()
						task, err := env.srv.SendAllSpaceBytesAsync(ctx, env.space, &payload)
						if err != nil {
							b.Fatalf("submit task %d: %v", j, err)
						}
						tasks[j] = task
					}
					submitDur = time.Since(start)
					timer := time.NewTimer(bbvTimeout)
					defer timer.Stop()
					// 同空间任务按提交顺序串行完成，顺序等待可记录每个任务的真实完成延迟。
					for j := 0; j < sc.burst; j++ {
						select {
						case <-tasks[j].done:
						case <-timer.C:
							b.Fatalf("task %d did not complete within %s", j, bbvTimeout)
						}
						latencies = append(latencies, time.Since(submitAt[j]))
						res, err := tasks[j].Wait(ctx)
						if err != nil {
							b.Fatalf("wait task %d: %v", j, err)
						}
						if res.Enqueued != sc.members || res.Failed != 0 || res.Skipped != 0 {
							b.Fatalf("task %d result=%+v, want enqueued=%d", j, res, sc.members)
						}
						tasks[j] = nil
					}
					completeDur = time.Since(start)
					for ci, c := range env.clients {
						msgs := asyncDrainClient(c)
						if len(msgs) != sc.burst {
							b.Fatalf("client %d drained %d messages, want %d", ci+1, len(msgs), sc.burst)
						}
					}
					drainDur = time.Since(start)
					return submitDur, completeDur, drainDur
				}

				// 预热一轮，启动 worker 并让任务/队列路径稳定。
				runBurst()
				latencies = latencies[:0]
				base := env.srv.Stats()

				b.ReportAllocs()
				b.ResetTimer()
				var submitNanos, completeNanos, drainNanos int64
				for i := 0; i < b.N; i++ {
					sd, cd, dd := runBurst()
					submitNanos += int64(sd)
					completeNanos += int64(cd)
					drainNanos += int64(dd)
				}
				b.StopTimer()

				st := env.srv.Stats()
				totalTasks := int64(b.N) * int64(sc.burst)
				totalMsgs := totalTasks * int64(sc.members)
				elapsedSec := b.Elapsed().Seconds()
				drains := st.SpaceBroadcastWorkerDrains - base.SpaceBroadcastWorkerDrains
				jobs := st.SpaceBroadcastWorkerDrainedJobs - base.SpaceBroadcastWorkerDrainedJobs
				jobsPerDrain := 0.0
				if drains > 0 {
					jobsPerDrain = float64(jobs) / float64(drains)
				}
				if totalTasks > 0 {
					b.ReportMetric(float64(totalMsgs)/elapsedSec, "msgs/s")
					b.ReportMetric(float64(totalTasks)/elapsedSec, "tasks/s")
					b.ReportMetric(jobsPerDrain, "jobs/drain")
					b.ReportMetric(float64(drains)/float64(totalTasks), "drains/task")
					b.ReportMetric(float64(submitNanos)/float64(totalTasks), "submit-ns/task")
					b.ReportMetric(float64(completeNanos)/float64(totalTasks), "complete-ns/task")
					b.ReportMetric(float64(drainNanos)/float64(totalTasks), "cycle-ns/task")
					p50 := bbvPercentile(append([]time.Duration(nil), latencies...), 0.50)
					p99 := bbvPercentile(latencies, 0.99)
					b.ReportMetric(float64(p50.Nanoseconds()), "task-p50-ns")
					b.ReportMetric(float64(p99.Nanoseconds()), "task-p99-ns")
				}
			})
		}
	}
}

// ==================== writer 池 per-client 批处理 ====================

type bbvWriteTracker struct {
	total  atomic.Int64
	target atomic.Int64
	done   chan struct{}
}

func newBBVWriteTracker() *bbvWriteTracker {
	return &bbvWriteTracker{done: make(chan struct{}, 1)}
}

func (t *bbvWriteTracker) reset() {
	t.total.Store(0)
	select {
	case <-t.done:
	default:
	}
}

func (t *bbvWriteTracker) showTarget(n int64) {
	t.target.Store(n)
}

func (t *bbvWriteTracker) noteWrite() {
	if n := t.total.Add(1); n >= t.target.Load() {
		select {
		case t.done <- struct{}{}:
		default:
		}
	}
}

type bbvPoolSinkConn struct {
	*benchWriteSinkConn
	tracker *bbvWriteTracker
	gate    atomic.Pointer[chan struct{}]
	delay   time.Duration
}

func (c *bbvPoolSinkConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	if gatePtr := c.gate.Load(); gatePtr != nil {
		<-*gatePtr
	}
	n, err := c.benchWriteSinkConn.Write(p)
	if err == nil {
		c.tracker.noteWrite()
	}
	return n, err
}

// BenchmarkWriterPoolBatchValidationHotSpot 用少量热点 client + 每 client 深队列小消息
// 对比 writer_pool_batch_size=1/8/16/32/64。fast_gated 模式用测试桩 gate 在全部入队完成后
// 放行写，保证批处理 backlog 确定性触发（隔离调度/批处理开销）；delay10us 模式模拟 P3
// 实测单次 socket 写耗时，生产者并发入队、worker 持续写出（更接近真实写速率）。
func BenchmarkWriterPoolBatchValidationHotSpot(b *testing.B) {
	const (
		clients       = 16
		msgsPerClient = 128
		totalMsgs     = clients * msgsPerClient
	)
	modes := []struct {
		name  string
		gate  bool
		delay time.Duration
	}{
		{name: "fast_gated", gate: true},
		{name: "delay10us", delay: 10 * time.Microsecond},
	}
	for _, mode := range modes {
		for _, batchSize := range []int{1, 8, 16, 32, 64} {
			b.Run(fmt.Sprintf("%s/batch_%d", mode.name, batchSize), func(b *testing.B) {
				srv := covManualServer()
				srv.config.SendQueueSize = 512
				srv.config.MaxQueuedBytes = 64 * 1024 * 1024
				srv.config.WriterPoolEnabled = true
				srv.config.WriterPoolWorkers = 4
				srv.config.WriterPoolBatchSize = batchSize
				srv.config.WriterPoolOverflowWorkers = -1 // 显式禁用溢出 worker，隔离基础池批处理
				defer func() { _ = srv.stopWriterPool(context.Background()) }()

				tracker := newBBVWriteTracker()
				type poolClient struct {
					c    *Client
					ws   *websocket.Conn
					sink *benchWriteSinkConn
					conn *bbvPoolSinkConn
				}
				arr := make([]poolClient, clients)
				for i := range arr {
					sink := newBenchWriteSinkConn()
					conn := &bbvPoolSinkConn{
						benchWriteSinkConn: sink,
						tracker:            tracker,
						delay:              mode.delay,
					}
					wsConn, _, err := websocket.NewClient(conn, &url.URL{Scheme: "ws", Host: "bbv.local", Path: "/"}, nil, 0, 0)
					if err != nil {
						b.Fatalf("websocket handshake failed: %v", err)
					}
					c := NewWebSocketClient(int64(i+1), "bbv-pool", "/", PC_WEB, wsConn, srv)
					arr[i] = poolClient{c: c, ws: wsConn, sink: sink, conn: conn}
				}
				cleanup := func() {
					for i := range arr {
						_ = arr[i].c.Close()
						_ = arr[i].ws.Close()
						_ = arr[i].sink.Close()
					}
				}
				defer cleanup()

				payload := make([]byte, 64)
				// 预热：启动池 worker 并确认所有 client 可写。
				tracker.reset()
				tracker.showTarget(int64(clients))
				for i := range arr {
					if err := arr[i].c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
						b.Fatalf("warmup enqueue failed: %v", err)
					}
				}
				select {
				case <-tracker.done:
				case <-time.After(bbvTimeout):
					b.Fatal("warmup timeout")
				}
				tracker.reset()
				base := srv.Stats()

				b.ReportAllocs()
				b.ResetTimer()
				var enqueueNanos, waitNanos int64
				for i := 0; i < b.N; i++ {
					var holdCh chan struct{}
					if mode.gate {
						holdCh = make(chan struct{})
						ptr := holdCh
						for j := range arr {
							arr[j].conn.gate.Store(&ptr)
						}
					}
					tracker.showTarget(int64(i+1) * int64(totalMsgs))
					start := time.Now()
					for j := range arr {
						for m := 0; m < msgsPerClient; m++ {
							if err := arr[j].c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
								b.Fatalf("enqueue failed client=%d msg=%d: %v", j, m, err)
							}
						}
					}
					enqDone := time.Now()
					enqueueNanos += int64(enqDone.Sub(start))
					if mode.gate {
						for j := range arr {
							arr[j].conn.gate.Store(nil)
						}
						close(holdCh)
					}
					select {
					case <-tracker.done:
					case <-time.After(bbvTimeout):
						b.Fatalf("write completion timeout for %d messages", totalMsgs)
					}
					waitNanos += int64(time.Since(enqDone))
				}
				b.StopTimer()
				total := int64(b.N) * int64(totalMsgs)
				// done 在测试桩 Write 返回前触发；等最后几次池写统计落账（计时外）。
				waitDeadline := time.Now().Add(bbvTimeout)
				for {
					st := srv.Stats()
					if int64(st.WriterPoolWrites-base.WriterPoolWrites) >= total {
						break
					}
					if time.Now().After(waitDeadline) {
						b.Fatalf("WriterPoolWrites=%d, want %d", st.WriterPoolWrites-base.WriterPoolWrites, total)
					}
					runtime.Gosched()
				}
				st := srv.Stats()
				wakes := st.WriterPoolWakes - base.WriterPoolWakes
				coalesced := st.WriterPoolCoalescedWakes - base.WriterPoolCoalescedWakes
				requeues := st.WriterPoolBatchRequeues - base.WriterPoolBatchRequeues
				if writes := st.WriterPoolWrites - base.WriterPoolWrites; writes != uint64(total) {
					b.Fatalf("WriterPoolWrites=%d, want %d", writes, total)
				}
				if st.WriterPoolWriteErrors != base.WriterPoolWriteErrors ||
					st.WriterPoolWriteTimeouts != base.WriterPoolWriteTimeouts ||
					st.WriterPoolPanics != base.WriterPoolPanics {
					b.Fatalf("writer pool errors during benchmark: %+v", st)
				}
				elapsedSec := b.Elapsed().Seconds()
				b.ReportMetric(float64(total)/elapsedSec, "msgs/s")
				b.ReportMetric(float64(totalMsgs), "msgs/op")
				b.ReportMetric(float64(wakes)/float64(total), "wakes/msg")
				b.ReportMetric(float64(coalesced)/float64(total), "coalesced/msg")
				b.ReportMetric(float64(requeues)/float64(total), "requeues/msg")
				b.ReportMetric(float64(enqueueNanos)/float64(total), "enqueue-ns/msg")
				b.ReportMetric(float64(waitNanos)/float64(total), "wait-ns/msg")
				b.ReportMetric(float64(st.WriterPoolWriteP99Nanos), "write-p99-ns")
				b.ReportMetric(float64(st.WriterPoolWaitP99Nanos), "poolwait-p99-ns")
			})
		}
	}
}
