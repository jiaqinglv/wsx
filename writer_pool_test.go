package ws

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== config / README 合同 ====================

func TestWriterPoolConfigDefaultsValidateCloneAndREADME(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.WriterPoolEnabled {
		t.Fatal("writer_pool_enabled default should be false")
	}
	if cfg.WriterPoolWorkers != 4 {
		t.Fatalf("writer_pool_workers default = %d, want 4", cfg.WriterPoolWorkers)
	}

	valid := []int{0, 1, 4, 64}
	for _, workers := range valid {
		c := &WSConfig{Addr: "x", WriterPoolWorkers: workers}
		if err := c.Validate(); err != nil {
			t.Fatalf("writer_pool_workers=%d should validate: %v", workers, err)
		}
	}
	for _, workers := range []int{-1, 65} {
		c := &WSConfig{Addr: "x", WriterPoolWorkers: workers}
		err := c.Validate()
		if err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("writer_pool_workers=%d err=%v, want ErrConfigInvalid", workers, err)
		}
		var werr *Error
		if !errors.As(err, &werr) || werr.Category != ErrorCategoryConfig || werr.Code != ConfigErrorCodeWriterPoolWorkers {
			t.Fatalf("writer_pool_workers=%d err=%+v, want config code %d", workers, werr, ConfigErrorCodeWriterPoolWorkers)
		}
	}

	orig := &WSConfig{Addr: "x", WriterPoolEnabled: true, WriterPoolWorkers: 8}
	clone := orig.Clone()
	if !clone.WriterPoolEnabled || clone.WriterPoolWorkers != 8 {
		t.Fatalf("Clone lost writer pool config: %+v", clone)
	}
	clone.WriterPoolEnabled = false
	clone.WriterPoolWorkers = 2
	if !orig.WriterPoolEnabled || orig.WriterPoolWorkers != 8 {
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
	loaded, err := LoadConfig(write("wp.json", `{"addr":"127.0.0.1:0","writer_pool_enabled":true,"writer_pool_workers":0}`))
	if err != nil || !loaded.WriterPoolEnabled || loaded.WriterPoolWorkers != 4 {
		t.Fatalf("LoadConfig writer pool defaults loaded=%+v err=%v", loaded, err)
	}
	if _, err := LoadConfig(write("wp-bad.json", `{"addr":"127.0.0.1:0","writer_pool_workers":65}`)); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("LoadConfig invalid writer_pool_workers err=%v, want ErrConfigInvalid", err)
	}

	doc, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	for _, field := range []string{"writer_pool_enabled", "writer_pool_workers"} {
		if !strings.Contains(string(doc), field) {
			t.Fatalf("README missing %q", field)
		}
	}
}

// ==================== test helpers ====================

func writerPoolTestServer(t *testing.T, enabled bool, workers int) *Server {
	t.Helper()
	srv := covManualServer()
	srv.config.WriterPoolEnabled = enabled
	srv.config.WriterPoolWorkers = workers
	if enabled {
		if srv.config.WriterPoolBatchSize == 0 {
			srv.config.WriterPoolBatchSize = writerPoolDefaultBatchSize
		}
		if srv.config.WriterPoolOverflowWorkers == 0 {
			srv.config.WriterPoolOverflowWorkers = writerPoolDefaultOverflowWorkers
		}
	}
	t.Cleanup(func() {
		_ = srv.stopWriterPool(context.Background())
	})
	return srv
}

func writerPoolNewClientWithNetConn(tb testing.TB, srv *Server, id int64, conn net.Conn) (*Client, *websocket.Conn) {
	tb.Helper()
	wsConn, _, err := websocket.NewClient(conn, &url.URL{Scheme: "ws", Host: "wp.local", Path: "/"}, nil, 0, 0)
	if err != nil {
		tb.Fatalf("writer pool websocket handshake failed: %v", err)
	}
	c := NewWebSocketClient(id, "wp", "/", PC_WEB, wsConn, srv)
	tb.Cleanup(func() {
		_ = wsConn.Close()
		_ = conn.Close()
	})
	return c, wsConn
}

func writerPoolNewSinkClient(tb testing.TB, srv *Server, id int64) (*Client, *benchWriteSinkConn, *websocket.Conn) {
	tb.Helper()
	sink := newBenchWriteSinkConn()
	c, wsConn := writerPoolNewClientWithNetConn(tb, srv, id, sink)
	return c, sink, wsConn
}

func writerPoolWaitWriterDone(t *testing.T, c *Client, timeout time.Duration) {
	t.Helper()
	select {
	case <-c.writerDone:
	case <-time.After(timeout):
		t.Fatalf("client %d writerDone did not converge (state=%d)", c.ID, c.writerPoolState.Load())
	}
}

type wpOverlapConn struct {
	*benchWriteSinkConn
	inWrite atomic.Int32
	overlap atomic.Int32
}

func (c *wpOverlapConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) == "GET " {
		return c.benchWriteSinkConn.Write(p)
	}
	if c.inWrite.Add(1) > 1 {
		c.overlap.Add(1)
	}
	time.Sleep(20 * time.Microsecond)
	n, err := c.benchWriteSinkConn.Write(p)
	c.inWrite.Add(-1)
	return n, err
}

type wpGateConn struct {
	*benchWriteSinkConn
	blockOnce sync.Once
	started   chan struct{}
	release   chan struct{}
}

func (c *wpGateConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		c.blockOnce.Do(func() {
			close(c.started)
			<-c.release
		})
	}
	return c.benchWriteSinkConn.Write(p)
}

type wpStuckConn struct {
	*benchWriteSinkConn
	once    sync.Once
	started chan struct{}
	unblock chan struct{}
}

func (c *wpStuckConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		c.once.Do(func() {
			close(c.started)
			<-c.unblock
		})
		return len(p), nil
	}
	return c.benchWriteSinkConn.Write(p)
}

type wpPanicConn struct{ *benchWriteSinkConn }

func (c *wpPanicConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		panic("writer pool sink panic")
	}
	return c.benchWriteSinkConn.Write(p)
}

var errWriterPoolSinkWrite = errors.New("writer pool sink write failed")

type wpFailConn struct{ *benchWriteSinkConn }

func (c *wpFailConn) Write(p []byte) (int, error) {
	if len(p) > 4 && string(p[:4]) != "GET " {
		return 0, errWriterPoolSinkWrite
	}
	return c.benchWriteSinkConn.Write(p)
}

// ==================== disabled default path ====================

func TestWriterPoolDisabledDefaultPathNoScheduler(t *testing.T) {
	srv := writerPoolTestServer(t, false, 4)
	c, sink, _ := writerPoolNewSinkClient(t, srv, 1)
	if c.writerPoolMode {
		t.Fatal("default client should not enable writer pool mode")
	}
	if c.writerPoolSched.Load() != nil {
		t.Fatal("disabled path should not attach a scheduler")
	}
	if err := c.enqueue(websocket.BinaryMessage, []byte("disabled-path"), false); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return sink.writes.Load() == 1 }, "default writeLoop did not write message")

	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool != nil {
		t.Fatal("disabled path must not create writer pool object/goroutines")
	}
	if !c.writerStarted.Load() {
		t.Fatal("default writeLoop should be started")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

// ==================== enabled small scale ====================

func TestWriterPoolEnabledFIFOAndMultiClient(t *testing.T) {
	t.Run("fifo_single_client", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 4)
		peer, serverConn, cleanup := covWSPair(t)
		t.Cleanup(cleanup)
		c := NewWebSocketClient(1, "wp-fifo", "/", PC_WEB, serverConn, srv)
		const total = 32
		for i := 0; i < total; i++ {
			payload := []byte(fmt.Sprintf("msg-%03d", i))
			if err := c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
				t.Fatalf("enqueue %d failed: %v", i, err)
			}
		}
		for i := 0; i < total; i++ {
			if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			mt, data, err := peer.ReadMessage()
			if err != nil {
				t.Fatalf("read %d failed: %v", i, err)
			}
			want := fmt.Sprintf("msg-%03d", i)
			if mt != websocket.BinaryMessage || string(data) != want {
				t.Fatalf("message %d = type %d %q, want binary %q", i, mt, data, want)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, c, 2*time.Second)
		if got := writerPoolState(c.writerPoolState.Load()); got != writerPoolTerminal {
			t.Fatalf("state after close = %d, want terminal", got)
		}
	})

	t.Run("multi_client_concurrent", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 4)
		const (
			clients   = 6
			perClient = 12
		)
		type fixture struct {
			peer *websocket.Conn
			c    *Client
		}
		fixtures := make([]fixture, 0, clients)
		for i := 0; i < clients; i++ {
			peer, serverConn, cleanup := covWSPair(t)
			t.Cleanup(cleanup)
			c := NewWebSocketClient(int64(100+i), fmt.Sprintf("wp-%d", i), "/", PC_WEB, serverConn, srv)
			fixtures = append(fixtures, fixture{peer: peer, c: c})
		}
		errCh := make(chan error, clients)
		var wg sync.WaitGroup
		for i, f := range fixtures {
			wg.Add(1)
			go func(idx int, f fixture) {
				defer wg.Done()
				for j := 0; j < perClient; j++ {
					payload := []byte(fmt.Sprintf("c%d-%03d", idx, j))
					if err := f.c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
						errCh <- fmt.Errorf("client %d enqueue %d: %w", idx, j, err)
						return
					}
				}
				for j := 0; j < perClient; j++ {
					_ = f.peer.SetReadDeadline(time.Now().Add(3 * time.Second))
					_, data, err := f.peer.ReadMessage()
					if err != nil {
						errCh <- fmt.Errorf("client %d read %d: %w", idx, j, err)
						return
					}
					want := fmt.Sprintf("c%d-%03d", idx, j)
					if string(data) != want {
						errCh <- fmt.Errorf("client %d fifo got %q want %q", idx, data, want)
						return
					}
				}
			}(i, f)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatal(err)
			}
		}
		srv.writerPoolMu.Lock()
		pool := srv.writerPool
		srv.writerPoolMu.Unlock()
		if pool == nil || pool.wakeCount() == 0 {
			t.Fatalf("writer pool not used: pool=%v", pool)
		}
		for _, f := range fixtures {
			if err := f.c.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			writerPoolWaitWriterDone(t, f.c, 2*time.Second)
		}
	})
}

func TestWriterPoolSameClientNoConcurrentWriter(t *testing.T) {
	srv := writerPoolTestServer(t, true, 4)
	sink := newBenchWriteSinkConn()
	conn := &wpOverlapConn{benchWriteSinkConn: sink}
	c, _ := writerPoolNewClientWithNetConn(t, srv, 1, conn)
	// 移除 gorilla 写串行防御层，直接验证池调度自身保证同 client 单写所有权。
	c.sendMutex = nil
	const (
		producers   = 4
		perProducer = 50
	)
	total := producers * perProducer
	errCh := make(chan error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				if err := c.enqueue(websocket.BinaryMessage, []byte("same-client"), false); err != nil {
					errCh <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool { return sink.writes.Load() == int64(total) },
		fmt.Sprintf("writes=%d want %d", sink.writes.Load(), total))
	if got := conn.overlap.Load(); got != 0 {
		t.Fatalf("same client concurrent writes detected: overlap=%d", got)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

func TestWriterPoolCoalescesWakesAndCloseEmptyConverges(t *testing.T) {
	srv := writerPoolTestServer(t, true, 2)
	gate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	c, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
	if err := c.enqueue(websocket.BinaryMessage, []byte("first"), false); err != nil {
		t.Fatalf("enqueue first failed: %v", err)
	}
	select {
	case <-gate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first write did not start")
	}
	for i := 0; i < 19; i++ {
		if err := c.enqueue(websocket.BinaryMessage, []byte("burst"), false); err != nil {
			t.Fatalf("enqueue burst %d failed: %v", i, err)
		}
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool == nil {
		t.Fatal("writer pool missing")
	}
	if got := pool.wakeCount(); got != 1 {
		t.Fatalf("per-client wake count while worker busy = %d, want 1", got)
	}
	close(gate.release)
	waitForCondition(t, 2*time.Second, func() bool { return gate.writes.Load() == 20 }, "burst drain did not finish")
	// 等待 worker 回到 idle/完成尾随唤醒后，验证空队列 Close 仍能完成 drain 并收敛 writerDone。
	waitForCondition(t, 2*time.Second, func() bool {
		return writerPoolState(c.writerPoolState.Load()) == writerPoolIdle
	}, "client did not return to idle")
	if err := c.Close(); err != nil {
		t.Fatalf("Close empty queue failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
	if got := writerPoolState(c.writerPoolState.Load()); got != writerPoolTerminal {
		t.Fatalf("state after empty close = %d, want terminal", got)
	}
}

func TestWriterPoolCloseDrainsNonEmptyQueue(t *testing.T) {
	srv := writerPoolTestServer(t, true, 1)
	gate := &wpGateConn{
		benchWriteSinkConn: newBenchWriteSinkConn(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	c, _ := writerPoolNewClientWithNetConn(t, srv, 1, gate)
	if err := c.enqueue(websocket.BinaryMessage, []byte("m1"), false); err != nil {
		t.Fatalf("enqueue m1 failed: %v", err)
	}
	select {
	case <-gate.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first write did not start")
	}
	if err := c.enqueue(websocket.BinaryMessage, []byte("m2"), false); err != nil {
		t.Fatalf("enqueue m2 failed: %v", err)
	}
	if err := c.enqueue(websocket.BinaryMessage, []byte("m3"), false); err != nil {
		t.Fatalf("enqueue m3 failed: %v", err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	select {
	case <-c.closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not signal closedCh")
	}
	close(gate.release)
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not complete after releasing writer")
	}
	if got := gate.writes.Load(); got != 3 {
		t.Fatalf("drained writes = %d, want 3", got)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

func TestWriterPoolForceCloseTimeoutBounded(t *testing.T) {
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
	if err := c.enqueue(websocket.BinaryMessage, []byte("queued"), false); err != nil {
		t.Fatalf("enqueue queued failed: %v", err)
	}
	start := time.Now()
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	var closeErr error
	select {
	case closeErr = <-closeDone:
	case <-time.After(4 * time.Second):
		t.Fatal("Close hung on stuck writer")
	}
	elapsed := time.Since(start)
	if closeErr != nil {
		t.Fatalf("Close force timeout returned error: %v", closeErr)
	}
	if elapsed < 800*time.Millisecond {
		t.Fatalf("Close returned too early (%v), expected drain deadline wait", elapsed)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("Close exceeded bounded timeout: %v", elapsed)
	}
	if !c.connForceClosed.Load() {
		t.Fatal("force close flag not set")
	}
	if c.sendCh == nil || !c.sendCh.Closed() {
		t.Fatal("queue should be closed after force close cleanup")
	}
	c.inFlightMu.Lock()
	busy := c.inFlightBusy
	c.inFlightMu.Unlock()
	if busy {
		t.Fatal("in-flight budget should be settled during force close timeout path")
	}
	close(stuck.unblock)
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

func TestWriterPoolPanicAndErrorIsolation(t *testing.T) {
	t.Run("panic_isolated", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpPanicConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		reported := make(chan EventError, 4)
		bad.OnError = func(et EventError, _ error) {
			select {
			case reported <- et:
			default:
			}
		}
		if err := bad.enqueue(websocket.BinaryMessage, []byte("panic"), false); err != nil {
			t.Fatalf("enqueue panic client failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		if got := writerPoolState(bad.writerPoolState.Load()); got != writerPoolTerminal {
			t.Fatalf("panic client state = %d, want terminal", got)
		}
		select {
		case et := <-reported:
			if et != WRITE_MESSAGE_ERROR {
				t.Fatalf("panic reported event = %d, want WRITE_MESSAGE_ERROR", et)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("panic write error was not reported")
		}
		// worker 必须继续服务其他 client。
		good, goodSink, _ := writerPoolNewSinkClient(t, srv, 2)
		if err := good.enqueue(websocket.BinaryMessage, []byte("after-panic"), false); err != nil {
			t.Fatalf("enqueue good client failed: %v", err)
		}
		waitForCondition(t, 2*time.Second, func() bool { return goodSink.writes.Load() == 1 }, "worker did not survive client panic")
		if err := good.Close(); err != nil {
			t.Fatalf("good Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, good, 2*time.Second)
		_ = bad.Close()
	})

	t.Run("write_error_isolated", func(t *testing.T) {
		srv := writerPoolTestServer(t, true, 1)
		badConn := &wpFailConn{benchWriteSinkConn: newBenchWriteSinkConn()}
		bad, _ := writerPoolNewClientWithNetConn(t, srv, 1, badConn)
		reported := make(chan EventError, 4)
		bad.OnError = func(et EventError, _ error) {
			select {
			case reported <- et:
			default:
			}
		}
		if err := bad.enqueue(websocket.BinaryMessage, []byte("fail"), false); err != nil {
			t.Fatalf("enqueue fail client failed: %v", err)
		}
		writerPoolWaitWriterDone(t, bad, 2*time.Second)
		if got := writerPoolState(bad.writerPoolState.Load()); got != writerPoolTerminal {
			t.Fatalf("error client state = %d, want terminal", got)
		}
		select {
		case et := <-reported:
			if et != WRITE_MESSAGE_ERROR {
				t.Fatalf("write error reported event = %d, want WRITE_MESSAGE_ERROR", et)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("write error was not reported")
		}
		good, goodSink, _ := writerPoolNewSinkClient(t, srv, 2)
		if err := good.enqueue(websocket.BinaryMessage, []byte("after-error"), false); err != nil {
			t.Fatalf("enqueue good client failed: %v", err)
		}
		waitForCondition(t, 2*time.Second, func() bool { return goodSink.writes.Load() == 1 }, "worker did not survive client write error")
		if err := good.Close(); err != nil {
			t.Fatalf("good Close failed: %v", err)
		}
		writerPoolWaitWriterDone(t, good, 2*time.Second)
		_ = bad.Close()
	})
}

func TestWriterPoolEnqueueWorkerReleaseNoLostWake(t *testing.T) {
	srv := writerPoolTestServer(t, true, 4)
	c, sink, _ := writerPoolNewSinkClient(t, srv, 1)
	const rounds = 400
	for i := 1; i <= rounds; i++ {
		if err := c.enqueue(websocket.BinaryMessage, []byte("tick"), false); err != nil {
			t.Fatalf("enqueue round %d failed: %v", i, err)
		}
		want := int64(i)
		waitForCondition(t, 2*time.Second, func() bool { return sink.writes.Load() >= want },
			fmt.Sprintf("round %d lost wake: writes=%d want>=%d", i, sink.writes.Load(), want))
	}
	if got := sink.writes.Load(); got != rounds {
		t.Fatalf("writes = %d, want %d", got, rounds)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}

// ==================== Server Stop 生命周期 ====================

func TestWriterPoolStopJoinsPoolAfterClientsClose(t *testing.T) {
	cfg := testServerConfig()
	cfg.WriterPoolEnabled = true
	cfg.WriterPoolWorkers = 2
	clientCh := make(chan *Client, 1)
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(_ *http.Request, c *Client) error {
		select {
		case clientCh <- c:
		default:
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if srv.writerPool != nil {
		t.Fatal("writer pool should be lazily created only when pool-mode client uses it")
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	peer, _, err := dialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	var c *Client
	select {
	case c = <-clientCh:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect client not received")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return len(srv.snapshotClients()) == 1
	}, "client not registered")
	if err := c.enqueue(websocket.BinaryMessage, []byte("stop-test"), false); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		srv.writerPoolMu.Lock()
		pool := srv.writerPool
		srv.writerPoolMu.Unlock()
		return pool != nil && pool.wakeCount() > 0
	}, "writer pool not started")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	srv.writerPoolMu.Lock()
	pool := srv.writerPool
	srv.writerPoolMu.Unlock()
	if pool == nil || !pool.isStopped() {
		t.Fatalf("writer pool not stopped after Stop: pool=%v stopped=%v", pool, pool != nil && pool.isStopped())
	}
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
}

// ==================== Benchmark ====================

type wpBenchTracker struct {
	total  atomic.Int64
	target atomic.Int64
	done   chan struct{}
}

func newWPBenchTracker() *wpBenchTracker {
	return &wpBenchTracker{done: make(chan struct{}, 1)}
}

func (t *wpBenchTracker) noteWrite() {
	n := t.total.Add(1)
	if n >= t.target.Load() {
		select {
		case t.done <- struct{}{}:
		default:
		}
	}
}

type wpBenchConn struct {
	*benchWriteSinkConn
	tracker *wpBenchTracker
}

func (c *wpBenchConn) Write(p []byte) (int, error) {
	n, err := c.benchWriteSinkConn.Write(p)
	if err == nil && !(len(p) > 4 && string(p[:4]) == "GET ") {
		c.tracker.noteWrite()
	}
	return n, err
}

func benchmarkWriterPoolVsPerConnSmall(b *testing.B, clients int, poolMode bool) {
	b.Helper()
	srv := covManualServer()
	srv.config.WriterPoolEnabled = poolMode
	srv.config.WriterPoolWorkers = 4
	defer func() { _ = srv.stopWriterPool(context.Background()) }()

	tracker := newWPBenchTracker()
	type benchClient struct {
		c    *Client
		ws   *websocket.Conn
		sink *benchWriteSinkConn
	}
	arr := make([]benchClient, clients)
	for i := range arr {
		sink := newBenchWriteSinkConn()
		conn := &wpBenchConn{benchWriteSinkConn: sink, tracker: tracker}
		wsConn, _, err := websocket.NewClient(conn, &url.URL{Scheme: "ws", Host: "bench.local", Path: "/"}, nil, 0, 0)
		if err != nil {
			b.Fatalf("websocket handshake failed: %v", err)
		}
		c := NewWebSocketClient(int64(i+1), "wp-bench", "/", PC_WEB, wsConn, srv)
		arr[i] = benchClient{c: c, ws: wsConn, sink: sink}
	}
	payload := make([]byte, 64)

	// Warmup：创建调度器/启动 worker 并确认全部 client writer 就绪。
	tracker.target.Store(int64(clients))
	for i := range arr {
		if err := arr[i].c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
			b.Fatalf("warmup enqueue failed: %v", err)
		}
	}
	select {
	case <-tracker.done:
	case <-time.After(30 * time.Second):
		b.Fatal("warmup broadcast timeout")
	}
	tracker.total.Store(0)
	tracker.target.Store(0)

	var pool *writerPoolScheduler
	if poolMode {
		srv.writerPoolMu.Lock()
		pool = srv.writerPool
		srv.writerPoolMu.Unlock()
	}
	var wakesBefore uint64
	if pool != nil {
		wakesBefore = pool.wakeCount()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		expected := int64((i + 1) * clients)
		tracker.target.Store(expected)
		for j := range arr {
			if err := arr[j].c.enqueue(websocket.BinaryMessage, payload, false); err != nil {
				b.Fatalf("enqueue failed at iteration %d client %d: %v", i, j, err)
			}
		}
		<-tracker.done
	}
	b.StopTimer()

	if pool != nil {
		wakes := pool.wakeCount() - wakesBefore
		b.ReportMetric(float64(wakes)/float64(b.N), "wakes/op")
	} else {
		// 每连接 writeLoop 路径每消息至少一次唤醒，用消息数近似唤醒数。
		b.ReportMetric(float64(clients), "wakes/op")
	}
	b.ReportMetric(float64(clients), "msgs/op")

	for i := range arr {
		_ = arr[i].c.Close()
		_ = arr[i].ws.Close()
		_ = arr[i].sink.Close()
	}
}

func BenchmarkWriterPoolVsPerConnSmall(b *testing.B) {
	for _, clients := range []int{100, 1000} {
		for _, mode := range []struct {
			name string
			pool bool
		}{
			{name: "perconn", pool: false},
			{name: "pool", pool: true},
		} {
			b.Run(fmt.Sprintf("clients=%d/%s", clients, mode.name), func(b *testing.B) {
				benchmarkWriterPoolVsPerConnSmall(b, clients, mode.pool)
			})
		}
	}
}
