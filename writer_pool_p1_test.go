package ws

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== P1 config / README 合同 ====================

func TestWriterPoolP1ConfigDefaultsValidateCloneAndREADME(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.WriterPoolEnabled {
		t.Fatal("writer_pool_enabled default should be false")
	}
	if cfg.WriterPoolBatchSize != 32 {
		t.Fatalf("writer_pool_batch_size default = %d, want 32", cfg.WriterPoolBatchSize)
	}
	if cfg.WriterPoolOverflowWorkers != 4 {
		t.Fatalf("writer_pool_overflow_workers default = %d, want 4", cfg.WriterPoolOverflowWorkers)
	}

	for _, batch := range []int{0, 1, 32, 1024} {
		c := &WSConfig{Addr: "x", WriterPoolBatchSize: batch}
		if err := c.Validate(); err != nil {
			t.Fatalf("writer_pool_batch_size=%d should validate: %v", batch, err)
		}
	}
	for _, batch := range []int{-1, 1025} {
		c := &WSConfig{Addr: "x", WriterPoolBatchSize: batch}
		err := c.Validate()
		if err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("writer_pool_batch_size=%d err=%v, want ErrConfigInvalid", batch, err)
		}
		var werr *Error
		if !errors.As(err, &werr) || werr.Category != ErrorCategoryConfig || werr.Code != ConfigErrorCodeWriterPoolBatchSize {
			t.Fatalf("writer_pool_batch_size=%d err=%+v, want config code %d", batch, werr, ConfigErrorCodeWriterPoolBatchSize)
		}
	}
	for _, overflow := range []int{-1, 0, 1, 4, 32} {
		c := &WSConfig{Addr: "x", WriterPoolOverflowWorkers: overflow}
		if err := c.Validate(); err != nil {
			t.Fatalf("writer_pool_overflow_workers=%d should validate: %v", overflow, err)
		}
	}
	for _, overflow := range []int{-2, 33} {
		c := &WSConfig{Addr: "x", WriterPoolOverflowWorkers: overflow}
		err := c.Validate()
		if err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("writer_pool_overflow_workers=%d err=%v, want ErrConfigInvalid", overflow, err)
		}
		var werr *Error
		if !errors.As(err, &werr) || werr.Category != ErrorCategoryConfig || werr.Code != ConfigErrorCodeWriterPoolOverflowWorkers {
			t.Fatalf("writer_pool_overflow_workers=%d err=%+v, want config code %d", overflow, werr, ConfigErrorCodeWriterPoolOverflowWorkers)
		}
	}

	orig := &WSConfig{Addr: "x", WriterPoolEnabled: true, WriterPoolWorkers: 8, WriterPoolBatchSize: 16, WriterPoolOverflowWorkers: 3}
	clone := orig.Clone()
	if !clone.WriterPoolEnabled || clone.WriterPoolWorkers != 8 || clone.WriterPoolBatchSize != 16 || clone.WriterPoolOverflowWorkers != 3 {
		t.Fatalf("Clone lost writer pool P1 config: %+v", clone)
	}
	clone.WriterPoolBatchSize = 2
	clone.WriterPoolOverflowWorkers = 0
	if orig.WriterPoolBatchSize != 16 || orig.WriterPoolOverflowWorkers != 3 {
		t.Fatalf("Clone mutation leaked into source: %+v", orig)
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	loaded, err := LoadConfig(write("wp-p1.json", `{"addr":"127.0.0.1:0","writer_pool_enabled":true,"writer_pool_batch_size":0,"writer_pool_overflow_workers":0}`))
	if err != nil || loaded.WriterPoolBatchSize != 32 || loaded.WriterPoolOverflowWorkers != 4 {
		t.Fatalf("LoadConfig writer pool P1 defaults loaded=%+v err=%v", loaded, err)
	}
	disabled, err := LoadConfig(write("wp-p1-overflow-disabled.json", `{"addr":"127.0.0.1:0","writer_pool_enabled":true,"writer_pool_overflow_workers":-1}`))
	if err != nil || disabled.WriterPoolOverflowWorkers != -1 {
		t.Fatalf("LoadConfig writer_pool_overflow_workers=-1 loaded=%+v err=%v", disabled, err)
	}
	if got := normalizeWriterPoolOverflowWorkers(disabled.WriterPoolOverflowWorkers); got != 0 {
		t.Fatalf("writer_pool_overflow_workers=-1 normalized = %d, want 0 (disabled)", got)
	}
	if _, err := LoadConfig(write("wp-p1-bad-batch.json", `{"addr":"127.0.0.1:0","writer_pool_batch_size":1025}`)); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("LoadConfig invalid batch err=%v, want ErrConfigInvalid", err)
	}
	if _, err := LoadConfig(write("wp-p1-bad-overflow.json", `{"addr":"127.0.0.1:0","writer_pool_overflow_workers":33}`)); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("LoadConfig invalid overflow err=%v, want ErrConfigInvalid", err)
	}

	doc, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(doc)
	for _, field := range []string{"writer_pool_enabled", "writer_pool_workers", "writer_pool_batch_size", "writer_pool_overflow_workers"} {
		if !strings.Contains(readme, field) {
			t.Fatalf("README missing config field %q", field)
		}
	}
	for _, field := range []string{
		"WriterPoolMode", "WriterPoolEnabled", "WriterPoolWorkers", "WriterPoolBusyWorkers",
		"WriterPoolPendingClients", "WriterPoolActiveClients", "WriterPoolOverflowWorkers",
		"WriterPoolWakes", "WriterPoolCoalescedWakes", "WriterPoolWrites", "WriterPoolWriteNanos",
		"WriterPoolWriteMaxNanos", "WriterPoolWriteP50Nanos", "WriterPoolWriteP95Nanos",
		"WriterPoolWriteP99Nanos", "WriterPoolWaitNanos", "WriterPoolWaitMaxNanos",
		"WriterPoolWaitP50Nanos", "WriterPoolWaitP95Nanos", "WriterPoolWaitP99Nanos",
		"WriterPoolWriteErrors", "WriterPoolWriteCloseErrors", "WriterPoolWriteTimeouts", "WriterPoolPanics",
		"WriterPoolDrainTimeouts", "WriterPoolForceClosed", "WriterPoolBatchRequeues",
		"WriterPoolSlowWriters",
	} {
		if !strings.Contains(readme, "`"+field+"`") {
			t.Fatalf("README missing ServerStats field `%s`", field)
		}
	}
}

// ==================== P1 helpers ====================

func assertWriterPoolStatsZero(t *testing.T, st ServerStats) {
	t.Helper()
	if st.WriterPoolMode != "" || st.WriterPoolEnabled || st.WriterPoolWorkers != 0 ||
		st.WriterPoolBusyWorkers != 0 || st.WriterPoolPendingClients != 0 ||
		st.WriterPoolActiveClients != 0 || st.WriterPoolOverflowWorkers != 0 ||
		st.WriterPoolWakes != 0 || st.WriterPoolCoalescedWakes != 0 ||
		st.WriterPoolWrites != 0 || st.WriterPoolWriteNanos != 0 ||
		st.WriterPoolWriteMaxNanos != 0 || st.WriterPoolWriteP50Nanos != 0 ||
		st.WriterPoolWriteP95Nanos != 0 || st.WriterPoolWriteP99Nanos != 0 ||
		st.WriterPoolWaitNanos != 0 || st.WriterPoolWaitMaxNanos != 0 ||
		st.WriterPoolWaitP50Nanos != 0 || st.WriterPoolWaitP95Nanos != 0 ||
		st.WriterPoolWaitP99Nanos != 0 || st.WriterPoolWriteErrors != 0 ||
		st.WriterPoolWriteCloseErrors != 0 ||
		st.WriterPoolWriteTimeouts != 0 || st.WriterPoolPanics != 0 ||
		st.WriterPoolDrainTimeouts != 0 || st.WriterPoolForceClosed != 0 ||
		st.WriterPoolBatchRequeues != 0 || st.WriterPoolSlowWriters != 0 {
		t.Fatalf("disabled writer pool stats must be all zero: %+v", st)
	}
}

type wpFairConn struct {
	*benchWriteSinkConn
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *wpFairConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		c.once.Do(func() {
			close(c.started)
			<-c.release
		})
	}
	return c.benchWriteSinkConn.Write(p)
}

type wpTimeoutErr struct{}

func (wpTimeoutErr) Error() string   { return "writer pool sink timeout" }
func (wpTimeoutErr) Timeout() bool   { return true }
func (wpTimeoutErr) Temporary() bool { return true }

type wpTimeoutConn struct{ *benchWriteSinkConn }

func (c *wpTimeoutConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		return 0, wpTimeoutErr{}
	}
	return c.benchWriteSinkConn.Write(p)
}

// wpFixedErrConn 在数据写时固定返回指定错误（握手写正常通过）。
type wpFixedErrConn struct {
	*benchWriteSinkConn
	err error
}

func (c *wpFixedErrConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		return 0, c.err
	}
	return c.benchWriteSinkConn.Write(p)
}

// wpCloseErrConn 阻塞首个数据写直到 release，随后返回 net.ErrClosed，用于模拟关闭窗口写失败。
type wpCloseErrConn struct {
	*benchWriteSinkConn
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *wpCloseErrConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		c.once.Do(func() {
			close(c.started)
			<-c.release
		})
		return 0, net.ErrClosed
	}
	return c.benchWriteSinkConn.Write(p)
}

// ==================== P1 Stats default / increments ====================

func TestWriterPoolP1StatsDisabledZero(t *testing.T) {
	srv := writerPoolTestServer(t, false, 4)
	c, sink, _ := writerPoolNewSinkClient(t, srv, 1)
	if err := c.enqueue(websocket.BinaryMessage, []byte("disabled-stats"), false); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return sink.writes.Load() == 1 }, "disabled writeLoop did not write")
	assertWriterPoolStatsZero(t, srv.Stats())
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
	assertWriterPoolStatsZero(t, srv.Stats())
}

func TestWriterPoolP1StatsBatchAndFairness(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 4
	srv.config.WriterPoolOverflowWorkers = 0

	// client A 首次写被门阻塞，worker 处于 running；期间排队 A 长队列与 B，释放后 A 达到批量上限
	// 必须让出并重新排队尾，B 先获得写入，验证长队列不会独占 worker。
	gateA := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	a, _ := writerPoolNewClientWithNetConn(t, srv, 1, gateA)
	if err := a.enqueue(websocket.BinaryMessage, []byte("a-first"), false); err != nil {
		t.Fatalf("enqueue a-first failed: %v", err)
	}
	select {
	case <-gateA.started:
	case <-time.After(2 * time.Second):
		t.Fatal("A first write did not start")
	}
	const aTotal = 11
	for i := 1; i < aTotal; i++ {
		if err := a.enqueue(websocket.BinaryMessage, []byte("a-queued"), false); err != nil {
			t.Fatalf("enqueue A %d failed: %v", i, err)
		}
	}
	bConn := &wpFairConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	var releaseB sync.Once
	releaseBCh := func() { releaseB.Do(func() { close(bConn.release) }) }
	t.Cleanup(releaseBCh)
	b, _ := writerPoolNewClientWithNetConn(t, srv, 2, bConn)
	if err := b.enqueue(websocket.BinaryMessage, []byte("b-msg"), false); err != nil {
		t.Fatalf("enqueue B failed: %v", err)
	}

	close(gateA.release)
	select {
	case <-bConn.started:
	case <-time.After(2 * time.Second):
		t.Fatal("B was starved behind A long queue")
	}
	if got := gateA.writes.Load(); got != 4 {
		t.Fatalf("A writes before B claimed worker = %d, want batch limit 4", got)
	}
	stats := srv.Stats()
	if !stats.WriterPoolEnabled || stats.WriterPoolMode != "pool" {
		t.Fatalf("writer pool stats not enabled: %+v", stats)
	}
	if stats.WriterPoolWorkers != 1 {
		t.Fatalf("WriterPoolWorkers = %d, want 1", stats.WriterPoolWorkers)
	}
	if stats.WriterPoolWakes < 2 {
		t.Fatalf("WriterPoolWakes = %d, want >=2", stats.WriterPoolWakes)
	}
	if stats.WriterPoolBatchRequeues == 0 {
		t.Fatalf("WriterPoolBatchRequeues = 0, want >0 after batch limit requeue")
	}
	if stats.WriterPoolWrites < 4 {
		t.Fatalf("WriterPoolWrites = %d, want >=4", stats.WriterPoolWrites)
	}
	if stats.WriterPoolWriteNanos == 0 || stats.WriterPoolWriteMaxNanos <= 0 {
		t.Fatalf("write timing not recorded: %+v", stats)
	}
	if stats.WriterPoolWaitMaxNanos <= 0 {
		t.Fatalf("wait timing not recorded: %+v", stats)
	}
	if stats.WriterPoolWriteP50Nanos <= 0 || stats.WriterPoolWriteP95Nanos <= 0 || stats.WriterPoolWriteP99Nanos <= 0 ||
		stats.WriterPoolWriteP50Nanos > stats.WriterPoolWriteP95Nanos || stats.WriterPoolWriteP95Nanos > stats.WriterPoolWriteP99Nanos ||
		stats.WriterPoolWriteP99Nanos > stats.WriterPoolWriteMaxNanos {
		t.Fatalf("write quantiles invalid: %+v", stats)
	}
	if stats.WriterPoolWaitP50Nanos <= 0 || stats.WriterPoolWaitP95Nanos <= 0 || stats.WriterPoolWaitP99Nanos <= 0 ||
		stats.WriterPoolWaitP50Nanos > stats.WriterPoolWaitP95Nanos || stats.WriterPoolWaitP95Nanos > stats.WriterPoolWaitP99Nanos ||
		stats.WriterPoolWaitP99Nanos > stats.WriterPoolWaitMaxNanos {
		t.Fatalf("wait quantiles invalid: %+v", stats)
	}
	if stats.WriterPoolOverflowWorkers != 0 {
		t.Fatalf("overflow disabled but WriterPoolOverflowWorkers = %d", stats.WriterPoolOverflowWorkers)
	}
	releaseBCh()
	waitForCondition(t, 3*time.Second, func() bool {
		return gateA.writes.Load() == aTotal && bConn.writes.Load() == 1
	}, "fairness drain did not finish")
	if err := a.Close(); err != nil {
		t.Fatalf("A Close failed: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("B Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, a, 2*time.Second)
	writerPoolWaitWriterDone(t, b, 2*time.Second)
}

func TestWriterPoolP1SlowConsumerOverflowBoundedAndRecovers(t *testing.T) {
	srv := writerPoolTestServer(t, true, 2)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 2

	type slowClient struct {
		c     *Client
		gate  *wpGateConn
		wsCon *websocket.Conn
	}
	slow := make([]slowClient, 0, 2)
	slowReleaseOnce := make([]sync.Once, 2)
	slowReleases := make([]func(), 2)
	for i := 0; i < 2; i++ {
		gate := &wpGateConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			started:            make(chan struct{}),
			release:            make(chan struct{}),
		}
		c, wsCon := writerPoolNewClientWithNetConn(t, srv, int64(i+1), gate)
		idx := i
		slowReleases[i] = func() { slowReleaseOnce[idx].Do(func() { close(gate.release) }) }
		t.Cleanup(slowReleases[i])
		if err := c.enqueue(websocket.BinaryMessage, []byte("slow-blocking"), false); err != nil {
			t.Fatalf("enqueue slow %d failed: %v", i, err)
		}
		slow = append(slow, slowClient{c: c, gate: gate, wsCon: wsCon})
	}
	for i := range slow {
		select {
		case <-slow[i].gate.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("slow client %d did not block base worker", i)
		}
	}

	const fastClients = 4
	type fastClient struct {
		c    *Client
		sink *benchWriteSinkConn
	}
	fast := make([]fastClient, 0, fastClients)
	for i := 0; i < fastClients; i++ {
		c, sink, _ := writerPoolNewSinkClient(t, srv, int64(100+i))
		if err := c.enqueue(websocket.BinaryMessage, []byte("fast-msg"), false); err != nil {
			t.Fatalf("enqueue fast %d failed: %v", i, err)
		}
		fast = append(fast, fastClient{c: c, sink: sink})
	}
	// fast client 必须在慢消费者仍阻塞基础 worker 时由有界溢出 worker 完成写入。
	waitForCondition(t, 3*time.Second, func() bool {
		for _, f := range fast {
			if f.sink.writes.Load() != 1 {
				return false
			}
		}
		return true
	}, "fast clients starved behind slow clients")

	// 再挂一个持有写门的 fast client，观察溢出 worker 数量在阻塞期间处于有界上限内。
	heldGate := &wpFairConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	var releaseHeldOnce sync.Once
	releaseHeld := func() { releaseHeldOnce.Do(func() { close(heldGate.release) }) }
	t.Cleanup(releaseHeld)
	held, _ := writerPoolNewClientWithNetConn(t, srv, 200, heldGate)
	if err := held.enqueue(websocket.BinaryMessage, []byte("held-fast"), false); err != nil {
		t.Fatalf("enqueue held fast failed: %v", err)
	}
	select {
	case <-heldGate.started:
	case <-time.After(3 * time.Second):
		t.Fatal("overflow worker did not serve held fast client")
	}
	stats := srv.Stats()
	if stats.WriterPoolOverflowWorkers < 1 || stats.WriterPoolOverflowWorkers > 2 {
		t.Fatalf("overflow workers = %d, want in [1,2]", stats.WriterPoolOverflowWorkers)
	}
	releaseHeld()
	waitForCondition(t, 3*time.Second, func() bool { return heldGate.writes.Load() == 1 }, "held fast client did not finish")
	// 空闲溢出 worker 必须回收，且上限内不会无界创建。
	waitForCondition(t, 3*time.Second, func() bool {
		srv.writerPoolMu.Lock()
		pool := srv.writerPool
		srv.writerPoolMu.Unlock()
		return pool != nil && pool.overflowWorkers.Load() == 0 && srv.Stats().WriterPoolOverflowWorkers == 0
	}, "overflow workers did not recycle after idle")
	if err := held.Close(); err != nil {
		t.Fatalf("held Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, held, 2*time.Second)

	for i := range slow {
		slowReleases[i]()
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for i := range slow {
			if slow[i].gate.writes.Load() != 1 {
				return false
			}
		}
		return true
	}, "slow clients did not finish after release")
	waitForCondition(t, 2*time.Second, func() bool {
		return srv.Stats().WriterPoolSlowWriters >= 2
	}, "WriterPoolSlowWriters did not record blocked slow writes")
	for i := range slow {
		if err := slow[i].c.Close(); err != nil {
			t.Fatalf("slow Close %d failed: %v", i, err)
		}
		writerPoolWaitWriterDone(t, slow[i].c, 2*time.Second)
	}
	for i := range fast {
		if err := fast[i].c.Close(); err != nil {
			t.Fatalf("fast Close %d failed: %v", i, err)
		}
		writerPoolWaitWriterDone(t, fast[i].c, 2*time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.stopWriterPool(ctx); err != nil {
		t.Fatalf("stopWriterPool failed: %v", err)
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool == nil || !pool.isStopped() || pool.overflowWorkers.Load() != 0 {
		t.Fatalf("writer pool did not converge on stop: pool=%v", pool)
	}
}

func TestWriterPoolP1SlowConsumerOverflowDisabledZero(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	srv.config.WriterPoolBatchSize = 32
	srv.config.WriterPoolOverflowWorkers = 0

	slowGate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	var releaseSlowOnce sync.Once
	releaseSlow := func() { releaseSlowOnce.Do(func() { close(slowGate.release) }) }
	t.Cleanup(releaseSlow)
	slow, _ := writerPoolNewClientWithNetConn(t, srv, 1, slowGate)
	if err := slow.enqueue(websocket.BinaryMessage, []byte("slow"), false); err != nil {
		t.Fatalf("enqueue slow failed: %v", err)
	}
	select {
	case <-slowGate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow write did not start")
	}
	fast, fastSink, _ := writerPoolNewSinkClient(t, srv, 2)
	if err := fast.enqueue(websocket.BinaryMessage, []byte("fast"), false); err != nil {
		t.Fatalf("enqueue fast failed: %v", err)
	}
	time.Sleep(250 * time.Millisecond)
	if got := fastSink.writes.Load(); got != 0 {
		t.Fatalf("overflow disabled but fast sink writes = %d", got)
	}
	if got := srv.Stats().WriterPoolOverflowWorkers; got != 0 {
		t.Fatalf("overflow disabled but WriterPoolOverflowWorkers = %d", got)
	}
	releaseSlow()
	waitForCondition(t, 3*time.Second, func() bool {
		return fastSink.writes.Load() == 1 && slowGate.writes.Load() == 1
	}, "fast client did not write after slow unblocked")
	if err := slow.Close(); err != nil {
		t.Fatalf("slow Close failed: %v", err)
	}
	if err := fast.Close(); err != nil {
		t.Fatalf("fast Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, slow, 2*time.Second)
	writerPoolWaitWriterDone(t, fast, 2*time.Second)
}

func TestWriterPoolP1StatsErrorsTimeoutsPanicsDrain(t *testing.T) {
	t.Run("write_error", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpFailConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		if err := bad.enqueue(websocket.BinaryMessage, []byte("fail"), false); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		waitForCondition(t, 2*time.Second, func() bool {
			st := srv.Stats()
			return st.WriterPoolWrites >= 1 && st.WriterPoolWriteErrors >= 1
		}, "write error stats not recorded")
		st := srv.Stats()
		if st.WriterPoolWriteTimeouts != 0 {
			t.Fatalf("non-timeout error counted as timeout: %+v", st)
		}
		if st.WriterPoolWriteCloseErrors != 0 {
			t.Fatalf("active-stage write error counted as close error: %+v", st)
		}
		_ = bad.Close()
	})

	t.Run("active_net_closed_error", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpFixedErrConn{benchWriteSinkConn: newBenchWriteSinkConn(), err: net.ErrClosed}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		if err := bad.enqueue(websocket.BinaryMessage, []byte("active-net-closed"), false); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		waitForCondition(t, 2*time.Second, func() bool {
			return srv.Stats().WriterPoolWriteErrors >= 1
		}, "active net closed error stats not recorded")
		st := srv.Stats()
		if st.WriterPoolWriteCloseErrors != 0 {
			t.Fatalf("active client net.ErrClosed suppressed as close error: %+v", st)
		}
		if st.WriterPoolWriteTimeouts != 0 {
			t.Fatalf("active net.ErrClosed counted as timeout: %+v", st)
		}
		_ = bad.Close()
	})

	t.Run("active_peer_close_errors_classified_close", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"epipe", syscall.EPIPE},
			{"econnreset", syscall.ECONNRESET},
			{"econnaborted", syscall.ECONNABORTED},
			{"close_sent", websocket.ErrCloseSent},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := writerPoolTestServer(t, true, 1)
				badConn := &wpFixedErrConn{benchWriteSinkConn: newBenchWriteSinkConn(), err: tc.err}
				bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
				if err := bad.enqueue(websocket.BinaryMessage, []byte("peer-close"), false); err != nil {
					t.Fatalf("enqueue failed: %v", err)
				}
				writerPoolWaitWriterDone(t, bad, 2*time.Second)
				waitForCondition(t, 2*time.Second, func() bool {
					st := srv.Stats()
					return st.WriterPoolWriteErrors >= 1 && st.WriterPoolWriteCloseErrors >= 1
				}, "peer close error not classified")
				st := srv.Stats()
				if active := st.WriterPoolWriteErrors - st.WriterPoolWriteCloseErrors; active != 0 {
					t.Fatalf("peer close error left active errors=%d: %+v", active, st)
				}
				if st.WriterPoolWriteTimeouts != 0 {
					t.Fatalf("peer close error counted as timeout: %+v", st)
				}
				_ = bad.Close()
			})
		}
	})

	t.Run("close_window_write_error", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		gate := &wpCloseErrConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			started:            make(chan struct{}),
			release:            make(chan struct{}),
		}
		release := wpLifecycleRelease(gate.release)
		t.Cleanup(release)
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
		if err := bad.enqueue(websocket.BinaryMessage, []byte("close-window"), false); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
		select {
		case <-gate.started:
		case <-time.After(2 * time.Second):
			t.Fatal("close-window write did not start")
		}
		closeDone := make(chan error, 1)
		go func() { closeDone <- bad.Close() }()
		select {
		case <-bad.closedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not signal closedCh")
		}
		release()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close failed: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close did not finish after close-window write failure")
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		waitForCondition(t, 2*time.Second, func() bool {
			st := srv.Stats()
			return st.WriterPoolWriteErrors >= 1 && st.WriterPoolWriteCloseErrors >= 1
		}, "close-window write error not classified")
		st := srv.Stats()
		if st.WriterPoolWriteTimeouts != 0 {
			t.Fatalf("close-window error counted as timeout: %+v", st)
		}
		if active := st.WriterPoolWriteErrors - st.WriterPoolWriteCloseErrors; active != 0 {
			t.Fatalf("close-window error left active errors=%d: %+v", active, st)
		}
	})

	t.Run("write_timeout", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpTimeoutConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		if err := bad.enqueue(websocket.BinaryMessage, []byte("timeout"), false); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		waitForCondition(t, 2*time.Second, func() bool {
			st := srv.Stats()
			return st.WriterPoolWriteErrors >= 1 && st.WriterPoolWriteTimeouts >= 1
		}, "write timeout stats not recorded")
		if st := srv.Stats(); st.WriterPoolWriteCloseErrors != 0 {
			t.Fatalf("timeout counted as close error: %+v", st)
		}
		_ = bad.Close()
	})

	t.Run("panic", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpPanicConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		if err := bad.enqueue(websocket.BinaryMessage, []byte("panic"), false); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		waitForCondition(t, 2*time.Second, func() bool {
			return srv.Stats().WriterPoolPanics >= 1
		}, "panic stats not recorded")
		_ = bad.Close()
	})

	t.Run("drain_timeout_force_closed", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		stuck := &wpStuckConn{
			benchWriteSinkConn: newBenchWriteSinkConn(),
			started:            make(chan struct{}),
			unblock:            make(chan struct{}),
		}
		c, _ := writerPoolNewClientWithNetConn(t, srv, 1, stuck)
		if err := c.enqueue(websocket.BinaryMessage, []byte("stuck"), false); err != nil {
			t.Fatalf("enqueue stuck failed: %v", err)
		}
		select {
		case <-stuck.started:
		case <-time.After(2 * time.Second):
			t.Fatal("stuck write did not start")
		}
		closeDone := make(chan error, 1)
		go func() { closeDone <- c.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close failed: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("Close hung on stuck writer")
		}
		st := srv.Stats()
		if st.WriterPoolDrainTimeouts < 1 || st.WriterPoolForceClosed < 1 {
			t.Fatalf("drain timeout/force closed stats not recorded: %+v", st)
		}
		close(stuck.unblock)
		writerPoolWaitWriterDone(t, c, 2*time.Second)
	})
}
