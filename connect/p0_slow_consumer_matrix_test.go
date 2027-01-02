package connect

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// p0scm 前缀用于连接层慢消费者/背压矩阵测试，避免与其他 P0 测试辅助冲突。

type p0scmServerConn struct {
	conn      *websocket.Conn
	frames    chan asyncRecvFrame
	closedCh  chan struct{}
	closeOnce sync.Once
}

func (c *p0scmServerConn) markClosed() {
	c.closeOnce.Do(func() { close(c.closedCh) })
}

type p0scmServer struct {
	srv     *httptest.Server
	wsURL   string
	useTLS  bool
	newConn chan *p0scmServerConn

	mu     sync.Mutex
	conns  []*websocket.Conn
	sconns []*p0scmServerConn
	wg     sync.WaitGroup
}

// newP0scmServer 启动支持多连接与 TLS/明文切换的本地 WebSocket 帧捕获服务端。
func newP0scmServer(t *testing.T, useTLS bool) *p0scmServer {
	t.Helper()
	s := &p0scmServer{
		useTLS:  useTLS,
		newConn: make(chan *p0scmServerConn, 32),
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.wg.Add(1)
		defer s.wg.Done()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		sc := &p0scmServerConn{
			conn:     conn,
			frames:   make(chan asyncRecvFrame, 4096),
			closedCh: make(chan struct{}),
		}
		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.sconns = append(s.sconns, sc)
		s.mu.Unlock()
		select {
		case s.newConn <- sc:
		default:
		}
		defer sc.markClosed()
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			sc.frames <- asyncRecvFrame{typ: messageType, data: append([]byte(nil), data...)}
		}
	})
	if useTLS {
		s.srv = httptest.NewTLSServer(handler)
		s.wsURL = "wss" + strings.TrimPrefix(s.srv.URL, "https")
	} else {
		s.srv = httptest.NewServer(handler)
		s.wsURL = "ws" + strings.TrimPrefix(s.srv.URL, "http")
	}
	t.Cleanup(func() {
		s.mu.Lock()
		conns := append([]*websocket.Conn(nil), s.conns...)
		s.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		s.srv.Close()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("p0scm server handlers did not exit")
		}
	})
	return s
}

func p0scmAcceptConn(t *testing.T, s *p0scmServer) *p0scmServerConn {
	t.Helper()
	select {
	case sc := <-s.newConn:
		return sc
	case <-time.After(2 * time.Second):
		t.Fatal("p0scm server conn not ready")
		return nil
	}
}

// p0scmGateConn 是可控写门闩 net.Conn：Armed 后每次 Write 在门闩处阻塞并通知 entered，
// 直到 allow/releaseAll 或 Close（返回 net.ErrClosed）。同时记录写/关调用次数与写 deadline。
type p0scmGateConn struct {
	net.Conn
	armed       atomic.Bool
	entered     chan struct{}
	proceed     chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
	proceedOnce sync.Once
	writeCalls  atomic.Int64
	closeCalls  atomic.Int32

	deadlineMu sync.Mutex
	deadlines  []time.Time
}

func newP0scmGateConn(conn net.Conn) *p0scmGateConn {
	return &p0scmGateConn{
		Conn:    conn,
		entered: make(chan struct{}, 256),
		proceed: make(chan struct{}, 256),
		closed:  make(chan struct{}),
	}
}

func (c *p0scmGateConn) Write(p []byte) (int, error) {
	c.writeCalls.Add(1)
	if !c.armed.Load() {
		return c.Conn.Write(p)
	}
	select {
	case c.entered <- struct{}{}:
	default:
	}
	select {
	case <-c.proceed:
		return c.Conn.Write(p)
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *p0scmGateConn) allow(n int) {
	for i := 0; i < n; i++ {
		c.proceed <- struct{}{}
	}
}

func (c *p0scmGateConn) releaseAll() {
	c.proceedOnce.Do(func() { close(c.proceed) })
}

func (c *p0scmGateConn) Close() error {
	c.closeCalls.Add(1)
	var err error
	c.closeOnce.Do(func() {
		close(c.closed)
		err = c.Conn.Close()
	})
	return err
}

func (c *p0scmGateConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.deadlineMu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *p0scmGateConn) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-c.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("p0scm worker write did not enter gate")
	}
}

func p0scmNewClient(t *testing.T, s *p0scmServer, conf ClientConfig) (*ClientConnect, *p0scmGateConn, *p0scmServerConn) {
	t.Helper()
	var gate *p0scmGateConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			gate = newP0scmGateConn(raw)
			return gate, nil
		},
	}
	if s.useTLS {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 本地 httptest TLS 证书
	}
	confCopy := conf
	if confCopy.ConnectUrl == "" {
		confCopy.ConnectUrl = s.wsURL
	}
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = newBenchLogging()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0scm dial (tls=%v): %v", s.useTLS, err)
	}
	if gate == nil {
		t.Fatal("p0scm gate not installed by dialer")
	}
	sc := p0scmAcceptConn(t, s)
	t.Cleanup(func() {
		_ = gate.Close()
		_ = c.Close()
	})
	return c, gate, sc
}

func p0scmStart(t *testing.T, c *ClientConnect, sc *p0scmServerConn) {
	t.Helper()
	if err := c.Start(); err != nil {
		t.Fatalf("p0scm Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, sc.frames)
}

func p0scmQueueConfig(size int, maxBytes int64, policy SendFullPolicy) SendQueueConfig {
	return SendQueueConfig{
		Enabled:           true,
		Size:              size,
		MaxQueuedBytes:    maxBytes,
		WriteTimeout:      5 * time.Second,
		CloseDrainTimeout: 500 * time.Millisecond,
		FullPolicy:        policy,
		WaitTimeout:       2 * time.Second,
		MaxWaiters:        8,
		MaxWaiterBytes:    64,
	}
}

// p0scmPayload 生成固定 8 字节业务 payload，便于精确断言队列/等待者字节预算。
func p0scmPayload(tag string, i int) []byte {
	s := fmt.Sprintf("%s-%03d", tag, i)
	if len(s) != 8 {
		panic(fmt.Sprintf("p0scm payload %q len=%d want 8", s, len(s)))
	}
	return []byte(s)
}

type p0scmReleases struct {
	counts []atomic.Int32
}

func newP0scmReleases(n int) *p0scmReleases {
	return &p0scmReleases{counts: make([]atomic.Int32, n)}
}

func (r *p0scmReleases) cb(i int) func() {
	return func() { r.counts[i].Add(1) }
}

func (r *p0scmReleases) assertNone(t *testing.T, label string, indexes ...int) {
	t.Helper()
	for _, i := range indexes {
		if got := r.counts[i].Load(); got != 0 {
			t.Fatalf("%s: release[%d]=%d want 0", label, i, got)
		}
	}
}

func (r *p0scmReleases) assertOne(t *testing.T, label string, indexes ...int) {
	t.Helper()
	for _, i := range indexes {
		if got := r.counts[i].Load(); got != 1 {
			t.Fatalf("%s: release[%d]=%d want 1", label, i, got)
		}
	}
}

func (r *p0scmReleases) assertAllOnce(t *testing.T, label string) {
	t.Helper()
	for i := range r.counts {
		if got := r.counts[i].Load(); got != 1 {
			t.Fatalf("%s: release[%d]=%d want 1", label, i, got)
		}
	}
}

func p0scmBudget(t *testing.T, c *ClientConnect) (queuedBytes, inFlightBytes, waiterBytes int64) {
	t.Helper()
	q := c.sendQueue
	if q == nil {
		t.Fatal("p0scm sendQueue nil")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.queuedBytes, q.inFlightBytes, q.waiterBytes
}

func p0scmCloseBounded(t *testing.T, c *ClientConnect) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("p0scm Close did not return within bound")
		return nil
	}
}

func p0scmWaitSettled(t *testing.T, c *ClientConnect) {
	t.Helper()
	if done := c.closeDoneChan(); done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("p0scm closeDone not closed within bound")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.waitContext(ctx); err != nil {
		t.Fatalf("p0scm listen goroutines did not exit within bound: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return c.asyncWorkersDoneChan() == nil
	}, "p0scm async lifecycle workers did not exit within bound")
}

func p0scmAssertQueueQuiescent(t *testing.T, c *ClientConnect) {
	t.Helper()
	q := c.sendQueue
	if q == nil {
		t.Fatal("p0scm sendQueue nil")
	}
	q.mu.Lock()
	done := q.workerDone
	leftover := q.count != 0 || q.inFlightCount != 0 || q.queuedBytes != 0 || q.inFlightBytes != 0 ||
		q.waiterCount != 0 || q.waiterBytes != 0 || q.waitersHead != nil || q.waitersTail != nil
	if !leftover {
		for i := range q.ring {
			if q.ring[i].data != nil || q.ring[i].lease != nil {
				leftover = true
				break
			}
		}
	}
	q.mu.Unlock()
	if leftover {
		t.Fatal("p0scm queue retained frames/waiters/budget after drain or close")
	}
	if done == nil {
		t.Fatal("p0scm workerDone nil")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("p0scm async worker did not exit within bound")
	}
}

// TestP0SlowConsumerRejectMatrix 覆盖 Reject 模式下慢消费者阻塞写导致队列帧数/字节预算打满：
// 拒绝返回明确哨兵错误并计数（非静默丢弃）、owned 回调恰好一次、快连接持续可用、放行后 FIFO
// 排空且预算清零、关闭有界无残留；同时覆盖明文/TLS。
func TestP0SlowConsumerRejectMatrix(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		tlsName := "plain"
		if useTLS {
			tlsName = "tls"
		}
		for _, limit := range []string{"queue_full", "byte_budget"} {
			t.Run(tlsName+"/"+limit, func(t *testing.T) {
				s := newP0scmServer(t, useTLS)
				size := 2
				maxBytes := int64(1024)
				if limit == "byte_budget" {
					size = 64
					maxBytes = 16
				}
				slowCfg := ClientConfig{
					NoAuth:        true,
					HeartbeatTime: time.Hour,
					WriteTimeout:  5 * time.Second,
					SendQueue:     p0scmQueueConfig(size, maxBytes, SendFullPolicyReject),
				}
				slowCfg.SendQueue.CloseDrainTimeout = 200 * time.Millisecond
				slow, slowGate, slowSrv := p0scmNewClient(t, s, slowCfg)
				fastCfg := ClientConfig{
					NoAuth:        true,
					HeartbeatTime: time.Hour,
					WriteTimeout:  5 * time.Second,
					SendQueue:     p0scmQueueConfig(16, 1024, SendFullPolicyReject),
				}
				fast, _, fastSrv := p0scmNewClient(t, s, fastCfg)
				p0scmStart(t, slow, slowSrv)
				p0scmStart(t, fast, fastSrv)

				// 索引：0=slow-000，1=slow-001，2=rejc-000，3..5=并发拒绝帧。
				releases := newP0scmReleases(6)
				slowGate.armed.Store(true)

				p0 := p0scmPayload("slow", 0)
				if err := slow.SendBytesOwned(p0, releases.cb(0)); err != nil {
					t.Fatalf("slow first owned send failed: %v", err)
				}
				slowGate.waitEntered(t)
				p1 := p0scmPayload("slow", 1)
				if err := slow.SendBytesOwned(p1, releases.cb(1)); err != nil {
					t.Fatalf("slow second owned send failed: %v", err)
				}
				waitFor(t, 2*time.Second, func() bool {
					st := slow.SendQueueStats()
					return st.InFlight == 1 && st.Queued == 1 && st.QueuedBytes == 8 && st.Enqueued == 2
				}, "slow reject queue did not fill")
				st := slow.SendQueueStats()
				if st.Written != 0 || st.Rejected != 0 || st.Waiters != 0 || st.WaiterBytes != 0 ||
					st.Closed != 0 || st.FullPolicy != SendFullPolicyReject {
					t.Fatalf("unexpected initial reject stats: %+v", st)
				}
				qb, ib, wb := p0scmBudget(t, slow)
				if qb+ib > maxBytes || wb != 0 {
					t.Fatalf("reject budget overrun pre-reject: queued=%d inflight=%d waiter=%d max=%d", qb, ib, wb, maxBytes)
				}
				releases.assertNone(t, "accepted frame released while writer blocked", 0, 1)

				wantErr := ws.ErrSendQueueFull
				if limit == "byte_budget" {
					wantErr = ws.ErrQueuedBytesExceeded
				}
				rej0 := p0scmPayload("rejc", 0)
				if err := slow.SendBytesOwned(rej0, releases.cb(2)); !errors.Is(err, wantErr) {
					t.Fatalf("rejected owned send err=%v want %v", err, wantErr)
				}
				releases.assertOne(t, "rejected owned callback", 2)

				var wg sync.WaitGroup
				rejErrs := make(chan error, 3)
				for k := 0; k < 3; k++ {
					idx := 3 + k
					payload := p0scmPayload("rejc", idx)
					cb := releases.cb(idx)
					wg.Add(1)
					go func() {
						defer wg.Done()
						rejErrs <- slow.SendBytesOwned(payload, cb)
					}()
				}
				wg.Wait()
				close(rejErrs)
				for err := range rejErrs {
					if !errors.Is(err, wantErr) {
						t.Fatalf("concurrent rejected send err=%v want %v", err, wantErr)
					}
				}
				releases.assertOne(t, "concurrent rejected callbacks", 3, 4, 5)
				st = slow.SendQueueStats()
				if st.InFlight != 1 || st.Queued != 1 || st.QueuedBytes != 8 ||
					st.Enqueued != 2 || st.Rejected != 4 || st.Written != 0 || st.Closed != 0 {
					t.Fatalf("slow reject stats after rejections: %+v", st)
				}

				// 慢消费者阻塞期间快连接通过共享服务端并行发送，帧完整有序到达且无拒绝。
				var fastWG sync.WaitGroup
				fastErrs := make(chan error, 2)
				for g := 0; g < 2; g++ {
					g := g
					fastWG.Add(1)
					go func() {
						defer fastWG.Done()
						for r := 0; r < 3; r++ {
							payload := []byte(fmt.Sprintf("f%03d-%03d", g, r))
							if err := fast.SendBytes(&payload); err != nil {
								fastErrs <- err
								return
							}
						}
						fastErrs <- nil
					}()
				}
				fastWG.Wait()
				close(fastErrs)
				for err := range fastErrs {
					if err != nil {
						t.Fatalf("fast client send failed while slow blocked: %v", err)
					}
				}
				fastFrames, err := asyncBusinessFrames(fastSrv.frames, 6, 3*time.Second)
				if err != nil {
					t.Fatalf("fast frames missing: %v", err)
				}
				seenFast := make(map[string]int, 6)
				for _, f := range fastFrames {
					seenFast[string(f)]++
				}
				for g := 0; g < 2; g++ {
					for r := 0; r < 3; r++ {
						want := fmt.Sprintf("f%03d-%03d", g, r)
						if seenFast[want] != 1 {
							t.Fatalf("fast frame %q count=%d want 1 (frames=%v)", want, seenFast[want], seenFast)
						}
					}
				}
				waitFor(t, 2*time.Second, func() bool {
					fs := fast.SendQueueStats()
					return fs.Written == 6 && fs.Queued == 0 && fs.InFlight == 0 &&
						fs.QueuedBytes == 0 && fs.Waiters == 0 && fs.Rejected == 0
				}, "fast client queue did not drain")
				st = slow.SendQueueStats()
				if st.InFlight != 1 || st.Queued != 1 || st.QueuedBytes != 8 ||
					st.Rejected != 4 || st.Written != 0 || st.Closed != 0 {
					t.Fatalf("slow stats changed while fast client sent: %+v", st)
				}

				// 放行写门闩：已接受帧按 FIFO 写出，拒绝帧不得出现；预算/回调恰好一次清理。
				slowGate.releaseAll()
				slowFrames, err := asyncBusinessFrames(slowSrv.frames, 2, 2*time.Second)
				if err != nil {
					t.Fatalf("slow accepted frames missing: %v", err)
				}
				if string(slowFrames[0]) != string(p0) || string(slowFrames[1]) != string(p1) {
					t.Fatalf("slow frames=%q,%q want %q,%q", slowFrames[0], slowFrames[1], p0, p1)
				}
				waitFor(t, 2*time.Second, func() bool {
					ss := slow.SendQueueStats()
					return ss.Written == 2 && ss.Queued == 0 && ss.InFlight == 0 &&
						ss.QueuedBytes == 0 && ss.Waiters == 0 && ss.WaiterBytes == 0 &&
						ss.Enqueued == 2 && ss.Rejected == 4 && ss.Closed == 0
				}, "slow reject queue/budget not drained")
				releases.assertAllOnce(t, "reject drain")

				if err := p0scmCloseBounded(t, slow); err != nil {
					t.Fatalf("slow close failed: %v", err)
				}
				if err := p0scmCloseBounded(t, fast); err != nil {
					t.Fatalf("fast close failed: %v", err)
				}
				p0scmWaitSettled(t, slow)
				p0scmWaitSettled(t, fast)
				p0scmAssertQueueQuiescent(t, slow)
				p0scmAssertQueueQuiescent(t, fast)
			})
		}
	}
}

// TestP0SlowConsumerWaitMatrix 覆盖 Wait 模式下队列满后的阻塞等待、FIFO 授权、ctx 取消、
// MaxWaiters/MaxWaiterBytes/单帧预算上限、快连接并发不受影响，以及逐帧放行后按序完成；
// 同时覆盖明文/TLS。
func TestP0SlowConsumerWaitMatrix(t *testing.T) {
	const (
		maxQueuedBytes = int64(24)
		maxWaiterBytes = int64(32)
		maxWaiters     = 3
	)
	for _, useTLS := range []bool{false, true} {
		tlsName := "plain"
		if useTLS {
			tlsName = "tls"
		}
		t.Run(tlsName, func(t *testing.T) {
			s := newP0scmServer(t, useTLS)
			slowCfg := ClientConfig{
				NoAuth:        true,
				HeartbeatTime: time.Hour,
				WriteTimeout:  5 * time.Second,
				SendQueue: SendQueueConfig{
					Enabled:           true,
					Size:              2,
					MaxQueuedBytes:    maxQueuedBytes,
					WriteTimeout:      5 * time.Second,
					CloseDrainTimeout: 500 * time.Millisecond,
					FullPolicy:        SendFullPolicyWait,
					WaitTimeout:       2 * time.Second,
					MaxWaiters:        maxWaiters,
					MaxWaiterBytes:    maxWaiterBytes,
				},
			}
			slow, slowGate, slowSrv := p0scmNewClient(t, s, slowCfg)
			fastCfg := ClientConfig{
				NoAuth:        true,
				HeartbeatTime: time.Hour,
				WriteTimeout:  5 * time.Second,
				SendQueue:     p0scmQueueConfig(16, 1024, SendFullPolicyWait),
			}
			fast, _, fastSrv := p0scmNewClient(t, s, fastCfg)
			p0scmStart(t, slow, slowSrv)
			p0scmStart(t, fast, fastSrv)

			// 索引：0=slow-000，1=slow-001，2=canc-000（取消），3=wait-000，4=wait-001，
			// 5=rejc-000（第 4 个 waiter 超限），6=25B 超大帧。
			releases := newP0scmReleases(7)
			slowGate.armed.Store(true)

			p0 := p0scmPayload("slow", 0)
			if err := slow.SendBytesOwned(p0, releases.cb(0)); err != nil {
				t.Fatalf("slow first owned send failed: %v", err)
			}
			slowGate.waitEntered(t)
			p1 := p0scmPayload("slow", 1)
			if err := slow.SendBytesOwned(p1, releases.cb(1)); err != nil {
				t.Fatalf("slow second owned send failed: %v", err)
			}
			waitFor(t, 2*time.Second, func() bool {
				st := slow.SendQueueStats()
				return st.InFlight == 1 && st.Queued == 1 && st.QueuedBytes == 8 && st.Enqueued == 2
			}, "slow wait queue did not fill")
			releases.assertNone(t, "accepted frame released while writer blocked", 0, 1)

			ctxA, cancelA := context.WithCancel(context.Background())
			defer cancelA()
			pA := p0scmPayload("canc", 0)
			doneA := make(chan error, 1)
			go func() { doneA <- slow.SendBytesOwnedContext(ctxA, pA, releases.cb(2)) }()
			waitFor(t, 2*time.Second, func() bool { return slow.SendQueueStats().Waiters == 1 }, "waiter A not registered")

			pB := p0scmPayload("wait", 0)
			doneB := make(chan error, 1)
			go func() {
				doneB <- slow.SendBytesOwnedContext(context.Background(), pB, releases.cb(3))
			}()
			waitFor(t, 2*time.Second, func() bool { return slow.SendQueueStats().Waiters == 2 }, "waiter B not registered")

			pC := p0scmPayload("wait", 1)
			doneC := make(chan error, 1)
			go func() {
				doneC <- slow.SendBytesOwnedContext(context.Background(), pC, releases.cb(4))
			}()
			waitFor(t, 2*time.Second, func() bool { return slow.SendQueueStats().Waiters == 3 }, "waiter C not registered")

			st := slow.SendQueueStats()
			if st.Waiters != 3 || st.WaiterBytes != 24 || st.Queued != 1 || st.QueuedBytes != 8 ||
				st.InFlight != 1 || st.Enqueued != 2 || st.Rejected != 0 || st.WaitTimeouts != 0 ||
				st.Written != 0 || st.Closed != 0 || st.FullPolicy != SendFullPolicyWait {
				t.Fatalf("wait mode stats mismatch: %+v", st)
			}
			qb, ib, wb := p0scmBudget(t, slow)
			if qb+ib > maxQueuedBytes || wb > maxWaiterBytes {
				t.Fatalf("wait budget overrun: queued=%d inflight=%d waiter=%d max=%d maxWaiter=%d",
					qb, ib, wb, maxQueuedBytes, maxWaiterBytes)
			}
			for name, ch := range map[string]chan error{"A": doneA, "B": doneB, "C": doneC} {
				select {
				case err := <-ch:
					t.Fatalf("waiter %s returned early: %v", name, err)
				default:
				}
			}

			// MaxWaiters 满后立即拒绝并计数。
			rejPayload := p0scmPayload("rejc", 0)
			if err := slow.SendBytesOwned(rejPayload, releases.cb(5)); !errors.Is(err, ws.ErrSendQueueFull) {
				t.Fatalf("max waiters reject err=%v want ErrSendQueueFull", err)
			}
			releases.assertOne(t, "max waiters reject callback", 5)
			// 单帧超 MaxQueuedBytes 立即拒绝（不占 waiter 预算）。
			tooBig := bytes.Repeat([]byte("x"), int(maxQueuedBytes)+1)
			if err := slow.SendBytesOwned(tooBig, releases.cb(6)); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
				t.Fatalf("oversized wait send err=%v want ErrQueuedBytesExceeded", err)
			}
			releases.assertOne(t, "oversized reject callback", 6)
			st = slow.SendQueueStats()
			if st.Waiters != 3 || st.WaiterBytes != 24 || st.QueuedBytes != 8 ||
				st.Enqueued != 2 || st.Rejected != 2 || st.WaitTimeouts != 0 || st.Written != 0 {
				t.Fatalf("stats after wait rejects mismatch: %+v", st)
			}

			// ctx 取消等待者：返回 context.Canceled，释放 waiter 名额/字节预算且不写出该帧。
			cancelA()
			select {
			case err := <-doneA:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled waiter err=%v want context.Canceled", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("cancelled waiter did not return")
			}
			waitFor(t, 2*time.Second, func() bool {
				s := slow.SendQueueStats()
				return s.Waiters == 2 && s.WaiterBytes == 16 && s.WaitTimeouts == 0
			}, "cancelled waiter budget not released")
			releases.assertOne(t, "cancelled waiter callback", 2)
			releases.assertNone(t, "cancelled frame released before close", 0, 1, 3, 4)
			for name, ch := range map[string]chan error{"B": doneB, "C": doneC} {
				select {
				case err := <-ch:
					t.Fatalf("waiter %s returned while queue still blocked: %v", name, err)
				default:
				}
			}

			// 快客户端在慢客户端阻塞+waiter 挂起期间多 goroutine 多轮发送，全部完整送达。
			var fastWG sync.WaitGroup
			fastErrs := make(chan error, 3)
			for g := 0; g < 3; g++ {
				g := g
				fastWG.Add(1)
				go func() {
					defer fastWG.Done()
					for r := 0; r < 4; r++ {
						payload := []byte(fmt.Sprintf("f%03d-%03d", g, r))
						if err := fast.SendBytes(&payload); err != nil {
							fastErrs <- err
							return
						}
					}
					fastErrs <- nil
				}()
			}
			fastWG.Wait()
			close(fastErrs)
			for err := range fastErrs {
				if err != nil {
					t.Fatalf("fast client send failed while slow waiters blocked: %v", err)
				}
			}
			fastFrames, err := asyncBusinessFrames(fastSrv.frames, 12, 3*time.Second)
			if err != nil {
				t.Fatalf("fast frames missing: %v", err)
			}
			seenFast := make(map[string]int, 12)
			for _, f := range fastFrames {
				seenFast[string(f)]++
			}
			for g := 0; g < 3; g++ {
				for r := 0; r < 4; r++ {
					want := fmt.Sprintf("f%03d-%03d", g, r)
					if seenFast[want] != 1 {
						t.Fatalf("fast frame %q count=%d want 1 (frames=%v)", want, seenFast[want], seenFast)
					}
				}
			}
			waitFor(t, 2*time.Second, func() bool {
				fs := fast.SendQueueStats()
				return fs.Written == 12 && fs.Queued == 0 && fs.InFlight == 0 &&
					fs.QueuedBytes == 0 && fs.Waiters == 0 && fs.Rejected == 0
			}, "fast client wait queue did not drain")
			st = slow.SendQueueStats()
			if st.Waiters != 2 || st.WaiterBytes != 16 || st.Queued != 1 || st.InFlight != 1 ||
				st.QueuedBytes != 8 || st.Rejected != 2 || st.Written != 0 {
				t.Fatalf("slow stats changed by fast client activity: %+v", st)
			}

			// 放行一次写：队首帧写出后 B 获得队列空位/预算授权返回 nil，C 继续等待。
			slowGate.allow(1)
			first := asyncRecvFrameWithin(t, slowSrv.frames, 2*time.Second, "slow-000 not received after allow(1)")
			if string(first.data) != string(p0) {
				t.Fatalf("first slow frame=%q want %q", first.data, p0)
			}
			select {
			case err := <-doneB:
				if err != nil {
					t.Fatalf("waiter B failed after slot freed: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("waiter B not granted after slot freed")
			}
			waitFor(t, 2*time.Second, func() bool {
				s := slow.SendQueueStats()
				return s.Waiters == 1 && s.WaiterBytes == 8 && s.Queued == 1 &&
					s.InFlight == 1 && s.QueuedBytes == 8 && s.Enqueued == 3 && s.Written == 1
			}, "B not granted into FIFO slot")
			slowGate.waitEntered(t)
			releases.assertOne(t, "first frame release after one write", 0)
			releases.assertNone(t, "queued frames released early", 1, 3, 4)

			// 释放剩余写：slow-001 -> wait-000(B) -> wait-001(C) 严格 FIFO。
			slowGate.releaseAll()
			rest, err := asyncBusinessFrames(slowSrv.frames, 3, 2*time.Second)
			if err != nil {
				t.Fatalf("remaining slow frames missing: %v", err)
			}
			wantRest := [][]byte{p1, pB, pC}
			for i := range wantRest {
				if string(rest[i]) != string(wantRest[i]) {
					t.Fatalf("slow frame %d=%q want %q", i, rest[i], wantRest[i])
				}
			}
			select {
			case err := <-doneC:
				if err != nil {
					t.Fatalf("waiter C failed: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("waiter C did not finish after drain")
			}
			waitFor(t, 2*time.Second, func() bool {
				s := slow.SendQueueStats()
				return s.Waiters == 0 && s.WaiterBytes == 0 && s.Queued == 0 && s.InFlight == 0 &&
					s.QueuedBytes == 0 && s.Enqueued == 4 && s.Written == 4 &&
					s.Rejected == 2 && s.WaitTimeouts == 0 && s.Closed == 0
			}, "slow wait queue/budget not drained")
			releases.assertAllOnce(t, "wait drain")

			if err := p0scmCloseBounded(t, slow); err != nil {
				t.Fatalf("slow close failed: %v", err)
			}
			if err := p0scmCloseBounded(t, fast); err != nil {
				t.Fatalf("fast close failed: %v", err)
			}
			p0scmWaitSettled(t, slow)
			p0scmWaitSettled(t, fast)
			p0scmAssertQueueQuiescent(t, slow)
			p0scmAssertQueueQuiescent(t, fast)
		})
	}
}

// TestP0SlowConsumerWaitTimeout 覆盖 Wait 模式等待者超时返回 ErrSendWaitTimeout、
// 预取消 ctx 立即返回且不占队列/等待预算、owned 回调恰好一次；同时覆盖明文/TLS。
func TestP0SlowConsumerWaitTimeout(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		tlsName := "plain"
		if useTLS {
			tlsName = "tls"
		}
		t.Run(tlsName, func(t *testing.T) {
			s := newP0scmServer(t, useTLS)
			cfg := ClientConfig{
				NoAuth:        true,
				HeartbeatTime: time.Hour,
				WriteTimeout:  5 * time.Second,
				SendQueue: SendQueueConfig{
					Enabled:           true,
					Size:              1,
					MaxQueuedBytes:    8,
					WriteTimeout:      5 * time.Second,
					CloseDrainTimeout: 200 * time.Millisecond,
					FullPolicy:        SendFullPolicyWait,
					WaitTimeout:       80 * time.Millisecond,
					MaxWaiters:        4,
					MaxWaiterBytes:    32,
				},
			}
			slow, gate, srv := p0scmNewClient(t, s, cfg)
			p0scmStart(t, slow, srv)

			releases := newP0scmReleases(3)
			gate.armed.Store(true)
			p0 := p0scmPayload("slow", 0)
			if err := slow.SendBytesOwned(p0, releases.cb(0)); err != nil {
				t.Fatalf("slow first owned send failed: %v", err)
			}
			gate.waitEntered(t)

			pTimeout := p0scmPayload("wait", 0)
			start := time.Now()
			done := make(chan error, 1)
			go func() {
				done <- slow.SendBytesOwnedContext(context.Background(), pTimeout, releases.cb(1))
			}()
			waitFor(t, 2*time.Second, func() bool {
				st := slow.SendQueueStats()
				return st.Waiters == 1 && st.WaiterBytes == 8
			}, "timeout waiter not registered")
			select {
			case err := <-done:
				if !errors.Is(err, ws.ErrSendWaitTimeout) {
					t.Fatalf("wait timeout err=%v want ErrSendWaitTimeout", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("wait timeout waiter did not return")
			}
			if elapsed := time.Since(start); elapsed < cfg.SendQueue.WaitTimeout || elapsed > 2*time.Second {
				t.Fatalf("wait timeout elapsed=%v want >=%v and bounded", elapsed, cfg.SendQueue.WaitTimeout)
			}
			waitFor(t, 2*time.Second, func() bool {
				st := slow.SendQueueStats()
				return st.Waiters == 0 && st.WaiterBytes == 0 && st.WaitTimeouts == 1 &&
					st.Rejected == 0 && st.Closed == 0 && st.Enqueued == 1 &&
					st.Written == 0 && st.Queued == 0 && st.QueuedBytes == 0 && st.InFlight == 1
			}, "timeout waiter budget/queue stats mismatch")
			releases.assertOne(t, "timeout waiter callback", 1)
			releases.assertNone(t, "in-flight released while blocked", 0)
			qb, ib, wb := p0scmBudget(t, slow)
			if qb+ib > cfg.SendQueue.MaxQueuedBytes || wb != 0 {
				t.Fatalf("timeout budget overrun: queued=%d inflight=%d waiter=%d", qb, ib, wb)
			}

			// 预取消 ctx：不进入等待，返回 context.Canceled 并恰好释放回调一次。
			ctxCanceled, cancel := context.WithCancel(context.Background())
			cancel()
			pCanceled := p0scmPayload("rejc", 0)
			if err := slow.SendBytesOwnedContext(ctxCanceled, pCanceled, releases.cb(2)); !errors.Is(err, context.Canceled) {
				t.Fatalf("pre-canceled send err=%v want context.Canceled", err)
			}
			releases.assertOne(t, "pre-canceled callback", 2)
			st := slow.SendQueueStats()
			if st.WaitTimeouts != 1 || st.Rejected != 0 || st.Waiters != 0 || st.WaiterBytes != 0 ||
				st.Enqueued != 1 || st.Queued != 0 || st.InFlight != 1 {
				t.Fatalf("pre-canceled send mutated queue stats: %+v", st)
			}

			gate.releaseAll()
			frame := asyncRecvFrameWithin(t, srv.frames, 2*time.Second, "slow-000 not received after release")
			if string(frame.data) != string(p0) {
				t.Fatalf("slow frame=%q want %q", frame.data, p0)
			}
			waitFor(t, 2*time.Second, func() bool {
				ss := slow.SendQueueStats()
				return ss.Written == 1 && ss.Queued == 0 && ss.InFlight == 0 && ss.QueuedBytes == 0 &&
					ss.Waiters == 0 && ss.WaiterBytes == 0 && ss.WaitTimeouts == 1 && ss.Closed == 0
			}, "timeout client queue not drained")
			releases.assertAllOnce(t, "timeout drain")

			if err := p0scmCloseBounded(t, slow); err != nil {
				t.Fatalf("slow close failed: %v", err)
			}
			p0scmWaitSettled(t, slow)
			p0scmAssertQueueQuiescent(t, slow)
		})
	}
}

// TestP0SlowConsumerCloseWhileBlocked 覆盖慢/阻塞连接关闭：关闭有界并返回 ErrCloseTimeout，
// 待发 waiter 立即以 ErrClientClosed 结束、排队/在途/等待者预算清零、owned 回调恰好一次、
// worker/listener/异步生命周期协程全部退出且底层连接关闭；同时覆盖 Reject/Wait 与明文/TLS。
func TestP0SlowConsumerCloseWhileBlocked(t *testing.T) {
	const closeDrain = 100 * time.Millisecond
	for _, useTLS := range []bool{false, true} {
		tlsName := "plain"
		if useTLS {
			tlsName = "tls"
		}
		for _, mode := range []string{"reject", "wait"} {
			t.Run(tlsName+"/"+mode, func(t *testing.T) {
				s := newP0scmServer(t, useTLS)
				cfg := ClientConfig{
					NoAuth:        true,
					HeartbeatTime: time.Hour,
					WriteTimeout:  5 * time.Second,
				}
				var ownerWaiter int
				if mode == "reject" {
					cfg.SendQueue = SendQueueConfig{
						Enabled:           true,
						Size:              3,
						MaxQueuedBytes:    32,
						WriteTimeout:      5 * time.Second,
						CloseDrainTimeout: closeDrain,
						FullPolicy:        SendFullPolicyReject,
						WaitTimeout:       2 * time.Second,
						MaxWaiters:        8,
						MaxWaiterBytes:    64,
					}
				} else {
					cfg.SendQueue = SendQueueConfig{
						Enabled:           true,
						Size:              1,
						MaxQueuedBytes:    32,
						WriteTimeout:      5 * time.Second,
						CloseDrainTimeout: closeDrain,
						FullPolicy:        SendFullPolicyWait,
						WaitTimeout:       5 * time.Second,
						MaxWaiters:        8,
						MaxWaiterBytes:    64,
					}
					ownerWaiter = 3
				}
				slow, gate, srv := p0scmNewClient(t, s, cfg)
				p0scmStart(t, slow, srv)

				// reject: 索引 0 在途、1/2 排队、3 被拒绝；wait: 索引 0 在途、1/2/3 为待授权 waiter。
				releases := newP0scmReleases(4)
				gate.armed.Store(true)
				p0 := p0scmPayload("slow", 0)
				if err := slow.SendBytesOwned(p0, releases.cb(0)); err != nil {
					t.Fatalf("slow in-flight owned send failed: %v", err)
				}
				gate.waitEntered(t)

				waiterErrs := make([]chan error, 0, ownerWaiter)
				if mode == "reject" {
					for i := 1; i <= 2; i++ {
						payload := p0scmPayload("slow", i)
						if err := slow.SendBytesOwned(payload, releases.cb(i)); err != nil {
							t.Fatalf("slow queued owned send %d failed: %v", i, err)
						}
					}
					rej := p0scmPayload("rejc", 0)
					if err := slow.SendBytesOwned(rej, releases.cb(3)); !errors.Is(err, ws.ErrSendQueueFull) {
						t.Fatalf("slow reject owned send err=%v want ErrSendQueueFull", err)
					}
					releases.assertOne(t, "rejected callback", 3)
					waitFor(t, 2*time.Second, func() bool {
						st := slow.SendQueueStats()
						return st.InFlight == 1 && st.Queued == 2 && st.QueuedBytes == 16 &&
							st.Enqueued == 3 && st.Rejected == 1
					}, "reject queue not filled before close")
					releases.assertNone(t, "accepted released before close", 0, 1, 2)
				} else {
					for i := 1; i <= 3; i++ {
						payload := p0scmPayload("wait", i-1)
						done := make(chan error, 1)
						waiterErrs = append(waiterErrs, done)
						idx := i
						go func() {
							done <- slow.SendBytesOwnedContext(context.Background(), payload, releases.cb(idx))
						}()
						waitFor(t, 2*time.Second, func() bool {
							return slow.SendQueueStats().Waiters == i
						}, fmt.Sprintf("waiter %d not registered before close", i))
					}
					st := slow.SendQueueStats()
					if st.InFlight != 1 || st.Queued != 0 || st.Waiters != 3 || st.WaiterBytes != 24 ||
						st.Enqueued != 1 || st.Rejected != 0 {
						t.Fatalf("wait queue not ready before close: %+v", st)
					}
					releases.assertNone(t, "accepted/waiters released before close", 0, 1, 2, 3)
				}

				closeStart := time.Now()
				closeDone := make(chan error, 1)
				go func() { closeDone <- slow.Close() }()

				// 未授权 waiter 必须在关门闩时立即关闭唤醒，不等排空超时/worker 退出。
				for i, ch := range waiterErrs {
					select {
					case err := <-ch:
						if !errors.Is(err, ws.ErrClientClosed) {
							t.Fatalf("waiter %d close err=%v want ErrClientClosed", i, err)
						}
					case <-time.After(2 * time.Second):
						t.Fatalf("waiter %d not closed by Close", i)
					}
				}

				select {
				case err := <-closeDone:
					if !errors.Is(err, ws.ErrCloseTimeout) {
						t.Fatalf("blocked Close err=%v want ErrCloseTimeout", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("blocked Close did not return within bound")
				}
				if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
					t.Fatalf("blocked Close exceeded bound: %v", elapsed)
				}
				waitFor(t, 2*time.Second, func() bool {
					return gate.closeCalls.Load() >= 1
				}, "blocked Close did not close underlying gated conn")
				select {
				case <-gate.closed:
				default:
					t.Fatal("gate closed channel not closed after Close")
				}
				waitFor(t, 2*time.Second, func() bool {
					select {
					case <-srv.closedCh:
						return true
					default:
						return false
					}
				}, "server side conn did not observe close")

				p0scmWaitSettled(t, slow)
				p0scmAssertQueueQuiescent(t, slow)
				releases.assertAllOnce(t, "blocked close")

				st := slow.SendQueueStats()
				if st.Queued != 0 || st.InFlight != 0 || st.QueuedBytes != 0 ||
					st.Waiters != 0 || st.WaiterBytes != 0 {
					t.Fatalf("blocked close left queue/waiter budget: %+v", st)
				}
				if mode == "reject" {
					if st.Closed != 3 || st.Written != 0 || st.Enqueued != 3 ||
						st.Rejected != 1 || st.WaitTimeouts != 0 {
						t.Fatalf("blocked reject close stats mismatch: %+v", st)
					}
				} else {
					if st.Closed != 1 || st.Written != 0 || st.Enqueued != 1 ||
						st.Rejected != 0 || st.WaitTimeouts != 0 {
						t.Fatalf("blocked wait close stats mismatch: %+v", st)
					}
				}
			})
		}
	}
}
