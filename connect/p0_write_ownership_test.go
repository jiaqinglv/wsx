package connect

import (
	"context"
	"crypto/tls"
	"encoding/binary"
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

// p0WO 前缀用于本文件的写所有权/并发检测辅助，避免与其他 p0 测试冲突。

type p0WOWriteRecord struct {
	seq  int64
	size int
}

type p0WOTracker struct {
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	concurrent  atomic.Bool
	writeCalls  atomic.Int64
	writeBytes  atomic.Int64
	failedCalls atomic.Int64

	mu      sync.Mutex
	records []p0WOWriteRecord
}

func (tr *p0WOTracker) beginWrite(size int) {
	n := tr.inFlight.Add(1)
	for {
		m := tr.maxInFlight.Load()
		if n <= m || tr.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	if n > 1 {
		tr.concurrent.Store(true)
	}
	seq := tr.writeCalls.Add(1)
	tr.mu.Lock()
	tr.records = append(tr.records, p0WOWriteRecord{seq: seq, size: size})
	tr.mu.Unlock()
}

func (tr *p0WOTracker) endWrite(n int, err error) {
	if n > 0 {
		tr.writeBytes.Add(int64(n))
	}
	if err != nil {
		tr.failedCalls.Add(1)
	}
	tr.inFlight.Add(-1)
}

func (tr *p0WOTracker) snapshotRecords() []p0WOWriteRecord {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]p0WOWriteRecord, len(tr.records))
	copy(out, tr.records)
	return out
}

// p0WOGate 可复用多阶段写闸门：Arm 后进入 Write 会停在进入点，ReleasePhase 关闭本阶段
// 并自动换新通道供下次 Arm 使用。Close 用于失败清理时解除阻塞。
type p0WOGate struct {
	mu        sync.Mutex
	armed     bool
	entered   chan struct{}
	proceed   chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newP0WOGate() *p0WOGate {
	return &p0WOGate{
		entered: make(chan struct{}, 256),
		proceed: make(chan struct{}),
		closed:  make(chan struct{}),
	}
}

func (g *p0WOGate) drainEntered() {
	for {
		select {
		case <-g.entered:
		default:
			return
		}
	}
}

func (g *p0WOGate) Arm() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.drainEntered()
	g.armed = true
	g.mu.Unlock()
}

func (g *p0WOGate) ReleasePhase() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.armed = false
	if g.proceed != nil {
		close(g.proceed)
		g.proceed = make(chan struct{})
	}
	g.mu.Unlock()
}

func (g *p0WOGate) stop() {
	if g == nil {
		return
	}
	g.closeOnce.Do(func() { close(g.closed) })
}

func (g *p0WOGate) wait() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	armed := g.armed
	ch := g.proceed
	g.mu.Unlock()
	if !armed {
		return nil
	}
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-ch:
		return nil
	case <-g.closed:
		return net.ErrClosed
	}
}

func (g *p0WOGate) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("write did not enter p0 write gate")
	}
}

type p0WOTrackedConn struct {
	net.Conn
	tracker *p0WOTracker
	gate    *p0WOGate
}

func (c *p0WOTrackedConn) Write(p []byte) (int, error) {
	c.tracker.beginWrite(len(p))
	if err := c.gate.wait(); err != nil {
		c.tracker.endWrite(0, err)
		return 0, err
	}
	n, err := c.Conn.Write(p)
	c.tracker.endWrite(n, err)
	return n, err
}

func (c *p0WOTrackedConn) Close() error {
	c.gate.stop()
	return c.Conn.Close()
}

func p0WORawFrame(payload string) []byte {
	return connectCovRawFrame(connectBinaryType, []byte(payload))
}

func p0WORawFrameType(data []byte) ws.ClientMessageType {
	if len(data) < 4 {
		return 0
	}
	if len(data) >= 8 && data[0] == 'W' && data[1] == 'S' {
		return ws.ClientMessageType(binary.BigEndian.Uint32(data[4:8]))
	}
	return ws.ClientMessageType(binary.BigEndian.Uint32(data[:4]))
}

type p0WORecordedFrame struct {
	messageType int
	data        []byte
}

type p0WORecorder struct {
	mu     sync.Mutex
	frames []p0WORecordedFrame
}

func (r *p0WORecorder) add(messageType int, data []byte) {
	cp := append([]byte(nil), data...)
	r.mu.Lock()
	r.frames = append(r.frames, p0WORecordedFrame{messageType: messageType, data: cp})
	r.mu.Unlock()
}

func (r *p0WORecorder) snapshot() []p0WORecordedFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]p0WORecordedFrame, len(r.frames))
	copy(out, r.frames)
	return out
}

func p0WOCountRawType(frames []p0WORecordedFrame, typ ws.ClientMessageType) int {
	n := 0
	for _, f := range frames {
		if f.messageType == websocket.BinaryMessage && p0WORawFrameType(f.data) == typ {
			n++
		}
	}
	return n
}

func p0WOHasPayload(frames []p0WORecordedFrame, text bool, payload string) bool {
	for _, f := range frames {
		if text {
			if f.messageType == websocket.TextMessage && string(f.data) == payload {
				return true
			}
			continue
		}
		if f.messageType == websocket.BinaryMessage && len(f.data) >= 4 && string(f.data[4:]) == payload {
			return true
		}
	}
	return false
}

func p0WORequireNoConcurrentWrite(t *testing.T, tr *p0WOTracker) {
	t.Helper()
	if tr.concurrent.Load() || tr.maxInFlight.Load() > 1 {
		t.Fatalf("concurrent net.Conn.Write detected: concurrent=%v maxInFlight=%d writes=%d",
			tr.concurrent.Load(), tr.maxInFlight.Load(), tr.writeCalls.Load())
	}
	if in := tr.inFlight.Load(); in != 0 {
		t.Fatalf("in-flight writes not drained: %d", in)
	}
	records := tr.snapshotRecords()
	if int64(len(records)) != tr.writeCalls.Load() {
		t.Fatalf("recorded write sizes=%d, write calls=%d", len(records), tr.writeCalls.Load())
	}
	seen := make(map[int64]struct{}, len(records))
	for _, rec := range records {
		if rec.size < 0 {
			t.Fatalf("negative recorded write size: %+v", rec)
		}
		if _, dup := seen[rec.seq]; dup {
			t.Fatalf("duplicate write sequence number %d", rec.seq)
		}
		seen[rec.seq] = struct{}{}
	}
	if tr.writeCalls.Load() > 0 && tr.writeBytes.Load() <= 0 {
		t.Fatalf("write bytes not counted: calls=%d bytes=%d", tr.writeCalls.Load(), tr.writeBytes.Load())
	}
}

func p0WODialTracked(t *testing.T, wsURL string, conf *ClientConfig) (*ClientConnect, *p0WOTracker, *p0WOGate) {
	t.Helper()
	tracker := &p0WOTracker{}
	gate := newP0WOGate()
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &p0WOTrackedConn{Conn: raw, tracker: tracker, gate: gate}, nil
		},
	}
	confCopy := *conf
	confCopy.ConnectUrl = wsURL
	confCopy.Dialer = dialer
	if confCopy.ConnectUrl == "" {
		t.Fatal("empty ws URL")
	}
	if confCopy.Logger == nil {
		confCopy.Logger = newBenchLogging()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("dial tracked client: %v", err)
	}
	return c, tracker, gate
}

type p0WOTLSWSServer struct {
	srv   *httptest.Server
	wsURL string
	addr  string

	mu    sync.Mutex
	conns []*websocket.Conn
	wg    sync.WaitGroup
}

func newP0WOTLSWSServer(t *testing.T, rec *p0WORecorder) *p0WOTLSWSServer {
	t.Helper()
	s := &p0WOTLSWSServer{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.wg.Add(1)
		defer s.wg.Done()
		if r.TLS == nil {
			http.Error(w, "tls required", http.StatusBadRequest)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		defer conn.Close()
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			rec.add(mt, data)
		}
	})
	s.srv = httptest.NewTLSServer(handler)
	s.wsURL = "wss" + strings.TrimPrefix(s.srv.URL, "https")
	s.addr = s.srv.Listener.Addr().String()
	t.Cleanup(func() {
		s.mu.Lock()
		for _, conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.srv.Close()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("p0 TLS websocket handlers did not exit")
		}
	})
	return s
}

func p0WOPrestartAuthControlContention(t *testing.T, c *ClientConnect, tracker *p0WOTracker, gate *p0WOGate, rec *p0WORecorder, authPayload string, waitEngine bool) {
	t.Helper()
	beforeWrites := tracker.writeCalls.Load()
	gate.Arm()
	released := false
	defer func() {
		if !released {
			gate.ReleasePhase()
		}
	}()

	errCh := make(chan error, 3)
	auth := []byte(authPayload)
	go func() { errCh <- c.SendAuthData(&auth) }()
	gate.waitEntered(t)

	start := make(chan struct{})
	invoking := make(chan struct{}, 2)
	launch := func(fn func() error) {
		go func() {
			<-start
			invoking <- struct{}{}
			errCh <- fn()
		}()
	}
	launch(func() error { return c.Ping("p0-ping-" + authPayload) })
	launch(func() error { return c.Pong("p0-pong-" + authPayload) })
	close(start)
	for i := 0; i < 2; i++ {
		select {
		case <-invoking:
		case <-time.After(2 * time.Second):
			t.Fatal("pre-start control write did not start")
		}
	}
	if waitEngine {
		waitFor(t, 2*time.Second, func() bool {
			c.engineWriteMu.Lock()
			defer c.engineWriteMu.Unlock()
			return c.engineWriteWaiters >= 2
		}, "pre-start control writes did not wait behind AUTH ownership")
	}

	gate.ReleasePhase()
	released = true

	var errs []error
	for i := 0; i < 3; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				errs = append(errs, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("pre-start auth/control write did not complete")
		}
	}
	if len(errs) > 0 {
		t.Fatalf("pre-start auth/control writes failed: %v", errs)
	}
	if delta := tracker.writeCalls.Load() - beforeWrites; delta < 3 {
		t.Fatalf("pre-start write calls delta=%d, want >=3", delta)
	}
	p0WORequireNoConcurrentWrite(t, tracker)
	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(rec.snapshot(), ws.AUTH) >= 1
	}, "server did not receive AUTH frame")
}

// p0WOSendOneHeartbeat 只执行一次心跳写，避免 Heartbeat() 在写完后等待下一个心跳周期。
// single_writer 路径复用 Heartbeat() 内部使用的单次请求；legacy 路径复用其 writeMessage 写路径。
func p0WOSendOneHeartbeat(c *ClientConnect) error {
	if c.sendQueue != nil {
		return c.requestAsyncHeartbeat()
	}
	return c.writeMessage(websocket.BinaryMessage, c.heartbeatFrame())
}

type p0WOExpected struct {
	Binary         []string
	Text           []string
	Sequence       []string
	SequenceGroups [][]string
}

func p0WORunStartedContention(
	t *testing.T,
	c *ClientConnect,
	tracker *p0WOTracker,
	gate *p0WOGate,
	tag string,
	syncCount, seqLen, ownedCount, textCount int,
	includeControl bool,
) p0WOExpected {
	t.Helper()
	exp := p0WOExpected{}
	blocker := tag + "-blocker"
	exp.Binary = append(exp.Binary, blocker)
	syncPayloads := make([]string, syncCount)
	for i := range syncPayloads {
		syncPayloads[i] = fmt.Sprintf("%s-sync-%d", tag, i)
		exp.Binary = append(exp.Binary, syncPayloads[i])
	}
	seqPayloads := make([]string, seqLen)
	for i := range seqPayloads {
		seqPayloads[i] = fmt.Sprintf("%s-seq-%d", tag, i)
		exp.Binary = append(exp.Binary, seqPayloads[i])
		exp.Sequence = append(exp.Sequence, seqPayloads[i])
	}
	ownedPayloads := make([]string, ownedCount)
	for i := range ownedPayloads {
		ownedPayloads[i] = fmt.Sprintf("%s-owned-%d", tag, i)
		exp.Binary = append(exp.Binary, ownedPayloads[i])
	}
	textPayloads := make([]string, textCount)
	for i := range textPayloads {
		textPayloads[i] = fmt.Sprintf("%s-text-%d", tag, i)
		exp.Text = append(exp.Text, textPayloads[i])
	}

	controlCount := 0
	if includeControl {
		controlCount = 3
	}
	total := 1 + 1 + syncCount + ownedCount + textCount + controlCount
	beforeWrites := tracker.writeCalls.Load()

	gate.Arm()
	released := false
	defer func() {
		if !released {
			gate.ReleasePhase()
		}
	}()

	errCh := make(chan error, total)
	blockerFrame := p0WORawFrame(blocker)
	go func() { errCh <- c.SendBytes(&blockerFrame) }()
	gate.waitEntered(t)

	start := make(chan struct{})
	ready := make(chan struct{}, total-1)
	invoking := make(chan struct{}, total-1)
	var ownedReleases atomic.Int32
	launch := func(fn func() error) {
		go func() {
			ready <- struct{}{}
			<-start
			invoking <- struct{}{}
			errCh <- fn()
		}()
	}

	for _, payload := range syncPayloads {
		payload := payload
		launch(func() error {
			frame := p0WORawFrame(payload)
			return c.SendBytes(&frame)
		})
	}
	launch(func() error {
		for _, payload := range seqPayloads {
			frame := p0WORawFrame(payload)
			if err := c.SendBytes(&frame); err != nil {
				return fmt.Errorf("sequence payload %q: %w", payload, err)
			}
		}
		return nil
	})
	for _, payload := range ownedPayloads {
		payload := payload
		launch(func() error {
			frame := p0WORawFrame(payload)
			return c.SendBytesOwned(frame, func() { ownedReleases.Add(1) })
		})
	}
	for _, payload := range textPayloads {
		payload := payload
		launch(func() error {
			return c.SendTextOwned([]byte(payload), func() { ownedReleases.Add(1) })
		})
	}
	if includeControl {
		launch(func() error { return c.Ping("p0-ping-" + tag) })
		launch(func() error { return c.Pong("p0-pong-" + tag) })
		launch(func() error { return p0WOSendOneHeartbeat(c) })
	}

	rest := total - 1
	for i := 0; i < rest; i++ {
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Fatal("contention goroutines did not become ready")
		}
	}
	close(start)
	for i := 0; i < rest; i++ {
		select {
		case <-invoking:
		case <-time.After(2 * time.Second):
			t.Fatal("contention goroutines did not invoke send APIs")
		}
	}

	if c.sendQueue != nil && c.sendQueue.unifiedWriter {
		wantQueued := syncCount + ownedCount + textCount + 2 + 1
		waitFor(t, 2*time.Second, func() bool {
			q := c.sendQueue
			q.mu.Lock()
			defer q.mu.Unlock()
			return q.count >= wantQueued && len(q.hbWaiters) >= 1
		}, "single writer operations did not queue behind blocked write")
	}
	if got := ownedReleases.Load(); got != 0 {
		t.Fatalf("owned callback fired while writes still blocked: %d", got)
	}

	gate.ReleasePhase()
	released = true

	var errs []error
	for i := 0; i < total; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				errs = append(errs, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("concurrent write operation did not complete (%d/%d received)", i, total)
		}
	}
	if len(errs) > 0 {
		t.Fatalf("concurrent write operations failed: %v", errs)
	}

	wantOwned := int32(ownedCount + textCount)
	waitFor(t, 2*time.Second, func() bool {
		return ownedReleases.Load() == wantOwned
	}, "owned callbacks did not complete exactly once")
	if got := ownedReleases.Load(); got != wantOwned {
		t.Fatalf("owned callbacks=%d, want %d", got, wantOwned)
	}

	minWrites := int64(1 + syncCount + seqLen + ownedCount + textCount + controlCount)
	if delta := tracker.writeCalls.Load() - beforeWrites; delta < minWrites {
		t.Fatalf("write calls delta=%d, want >=%d", delta, minWrites)
	}
	p0WORequireNoConcurrentWrite(t, tracker)
	return exp
}

func p0WOValidateRecorder(t *testing.T, rec *p0WORecorder, exp p0WOExpected, wantAuth bool, minHeartbeats int) {
	t.Helper()
	binarySet := make(map[string]int, len(exp.Binary))
	for _, p := range exp.Binary {
		binarySet[p]++
	}
	textSet := make(map[string]int, len(exp.Text))
	for _, p := range exp.Text {
		textSet[p]++
	}
	allPresent := func(frames []p0WORecordedFrame) bool {
		for p := range binarySet {
			if !p0WOHasPayload(frames, false, p) {
				return false
			}
		}
		for p := range textSet {
			if !p0WOHasPayload(frames, true, p) {
				return false
			}
		}
		authCount := p0WOCountRawType(frames, ws.AUTH)
		if wantAuth && authCount < 1 {
			return false
		}
		if !wantAuth && authCount != 0 {
			return false
		}
		return p0WOCountRawType(frames, ws.HEARTBEAT) >= minHeartbeats
	}
	waitFor(t, 3*time.Second, func() bool {
		return allPresent(rec.snapshot())
	}, "server did not receive all expected valid frames")

	snap := rec.snapshot()
	binaryCounts := make(map[string]int)
	textCounts := make(map[string]int)
	authCount := 0
	heartbeatCount := 0
	groups := append([][]string(nil), exp.SequenceGroups...)
	if len(exp.Sequence) > 0 {
		groups = append(groups, exp.Sequence)
	}
	type seqLocation struct{ group, index int }
	seqPos := make(map[string]seqLocation)
	for gi, group := range groups {
		for i, p := range group {
			seqPos[p] = seqLocation{group: gi, index: i}
		}
	}
	nextSeq := make([]int, len(groups))

	for i, f := range snap {
		switch f.messageType {
		case websocket.TextMessage:
			payload := string(f.data)
			if _, ok := textSet[payload]; !ok {
				t.Fatalf("unexpected text payload %q at server frame %d", payload, i)
			}
			textCounts[payload]++
		case websocket.BinaryMessage:
			if len(f.data) < 4 {
				t.Fatalf("short binary frame at server frame %d: len=%d", i, len(f.data))
			}
			typ := p0WORawFrameType(f.data)
			switch typ {
			case ws.AUTH:
				authCount++
			case ws.HEARTBEAT:
				heartbeatCount++
			case connectBinaryType:
				payload := string(f.data[4:])
				if _, ok := binarySet[payload]; !ok {
					t.Fatalf("unexpected business payload %q at server frame %d", payload, i)
				}
				binaryCounts[payload]++
				if loc, ok := seqPos[payload]; ok {
					if loc.index != nextSeq[loc.group] {
						t.Fatalf("sequence payload %q out of order: got group %d index %d, want %d",
							payload, loc.group, loc.index, nextSeq[loc.group])
					}
					nextSeq[loc.group]++
				}
			default:
				t.Fatalf("unexpected server binary frame type %v at frame %d", typ, i)
			}
		default:
			t.Fatalf("unexpected websocket message type %d at frame %d", f.messageType, i)
		}
	}
	if wantAuth {
		if authCount != 1 {
			t.Fatalf("server AUTH frames=%d, want 1", authCount)
		}
	} else if authCount != 0 {
		t.Fatalf("server AUTH frames=%d, want 0", authCount)
	}
	if heartbeatCount < minHeartbeats {
		t.Fatalf("server HEARTBEAT frames=%d, want >=%d", heartbeatCount, minHeartbeats)
	}
	for p, want := range binarySet {
		if got := binaryCounts[p]; got != want {
			t.Fatalf("server binary payload %q count=%d, want %d", p, got, want)
		}
	}
	for p, want := range textSet {
		if got := textCounts[p]; got != want {
			t.Fatalf("server text payload %q count=%d, want %d", p, got, want)
		}
	}
	for gi, group := range groups {
		if nextSeq[gi] != len(group) {
			t.Fatalf("server sequence group %d coverage=%d, want %d", gi, nextSeq[gi], len(group))
		}
	}
}

func TestP0WriteOwnershipSingleWriterConcurrentPaths(t *testing.T) {
	rec := &p0WORecorder{}
	ts := newTestWSServer(t, rec.add)
	c, tracker, gate := p0WODialTracked(t, ts.wsURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteEngineMode: WriteEngineSingleWriter,
		WriteTimeout:    5 * time.Second,
		SendQueue: SendQueueConfig{
			Size:              128,
			MaxQueuedBytes:    1 << 20,
			CloseDrainTimeout: time.Second,
		},
	})

	p0WOPrestartAuthControlContention(t, c, tracker, gate, rec, "p0-sw-auth", true)

	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(rec.snapshot(), ws.HEARTBEAT) >= 1
	}, "initial heartbeat not received by server")
	if !c.isAuth() {
		t.Fatal("client should be authenticated after pre-start AUTH")
	}

	exp := p0WORunStartedContention(t, c, tracker, gate, "sw", 8, 4, 4, 1, true)
	p0WOValidateRecorder(t, rec, exp, true, 2)

	// 连接仍可收敛继续发送（证明控制帧/数据帧未破坏复用连接）。
	probe := "p0-sw-probe"
	probeFrame := p0WORawFrame(probe)
	if err := c.SendBytes(&probeFrame); err != nil {
		t.Fatalf("probe send after contention: %v", err)
	}
	exp.Binary = append(exp.Binary, probe)
	p0WOValidateRecorder(t, rec, exp, true, 2)

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p0WORequireNoConcurrentWrite(t, tracker)
}

func TestP0WriteOwnershipLegacyDefaultConcurrentPaths(t *testing.T) {
	rec := &p0WORecorder{}
	ts := newTestWSServer(t, rec.add)
	c, tracker, gate := p0WODialTracked(t, ts.wsURL, &ClientConfig{
		HeartbeatTime:   time.Hour,
		ProtocolVersion: "v1",
		WriteTimeout:    5 * time.Second,
	})

	p0WOPrestartAuthControlContention(t, c, tracker, gate, rec, "p0-legacy-auth", false)

	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(rec.snapshot(), ws.HEARTBEAT) >= 1
	}, "initial heartbeat not received by server")
	if !c.isAuth() {
		t.Fatal("legacy client should be authenticated after pre-start AUTH")
	}

	exp := p0WORunStartedContention(t, c, tracker, gate, "legacy", 6, 4, 3, 1, true)
	p0WOValidateRecorder(t, rec, exp, true, 2)

	probe := "p0-legacy-probe"
	probeFrame := p0WORawFrame(probe)
	if err := c.SendBytes(&probeFrame); err != nil {
		t.Fatalf("legacy probe send after contention: %v", err)
	}
	exp.Binary = append(exp.Binary, probe)
	p0WOValidateRecorder(t, rec, exp, true, 2)

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p0WORequireNoConcurrentWrite(t, tracker)
}

func TestP0WriteOwnershipTLSSingleWriterConcurrentPaths(t *testing.T) {
	t.Run("tls_client_config_raw_conn", func(t *testing.T) {
		rec := &p0WORecorder{}
		s := newP0WOTLSWSServer(t, rec)
		pool, serverName := serverCertPool(t, s.srv)
		c, tracker, gate := p0WODialTracked(t, s.wsURL, &ClientConfig{
			HeartbeatTime:   time.Hour,
			NoAuth:          true,
			ProtocolVersion: "v1",
			WriteEngineMode: WriteEngineSingleWriter,
			WriteTimeout:    5 * time.Second,
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: serverName,
			},
			SendQueue: SendQueueConfig{
				Size:              128,
				MaxQueuedBytes:    1 << 20,
				CloseDrainTimeout: time.Second,
			},
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		waitFor(t, 2*time.Second, func() bool {
			return p0WOCountRawType(rec.snapshot(), ws.HEARTBEAT) >= 1
		}, "TLS initial heartbeat not received by server")

		exp := p0WORunStartedContention(t, c, tracker, gate, "tlsraw", 6, 3, 3, 1, true)
		p0WOValidateRecorder(t, rec, exp, false, 2)

		probe := "p0-tlsraw-probe"
		probeFrame := p0WORawFrame(probe)
		if err := c.SendBytes(&probeFrame); err != nil {
			t.Fatalf("TLS probe send: %v", err)
		}
		exp.Binary = append(exp.Binary, probe)
		p0WOValidateRecorder(t, rec, exp, false, 2)
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0WORequireNoConcurrentWrite(t, tracker)
	})

	t.Run("tls_outer_conn_boundary", func(t *testing.T) {
		rec := &p0WORecorder{}
		s := newP0WOTLSWSServer(t, rec)
		pool, serverName := serverCertPool(t, s.srv)
		tlsCfg := &tls.Config{RootCAs: pool, ServerName: serverName}
		rawTracker := &p0WOTracker{}
		tlsTracker := &p0WOTracker{}
		gate := newP0WOGate()
		dialer := &websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				rawWrapped := &p0WOTrackedConn{Conn: raw, tracker: rawTracker}
				tlsConn := tls.Client(rawWrapped, tlsCfg)
				if err := tlsConn.HandshakeContext(ctx); err != nil {
					_ = raw.Close()
					return nil, err
				}
				return &p0WOTrackedConn{Conn: tlsConn, tracker: tlsTracker, gate: gate}, nil
			},
		}
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:      "ws://" + s.addr + "/",
			HeartbeatTime:   time.Hour,
			NoAuth:          true,
			ProtocolVersion: "v1",
			WriteEngineMode: WriteEngineSingleWriter,
			WriteTimeout:    5 * time.Second,
			Dialer:          dialer,
			SendQueue: SendQueueConfig{
				Size:              128,
				MaxQueuedBytes:    1 << 20,
				CloseDrainTimeout: time.Second,
			},
		}, nil)
		if err != nil {
			t.Fatalf("dial outer-tracked TLS client: %v", err)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		waitFor(t, 2*time.Second, func() bool {
			return p0WOCountRawType(rec.snapshot(), ws.HEARTBEAT) >= 1
		}, "TLS outer initial heartbeat not received by server")

		exp := p0WORunStartedContention(t, c, tlsTracker, gate, "tlsouter", 6, 3, 3, 1, true)
		p0WOValidateRecorder(t, rec, exp, false, 2)

		probe := "p0-tlsouter-probe"
		probeFrame := p0WORawFrame(probe)
		if err := c.SendBytes(&probeFrame); err != nil {
			t.Fatalf("TLS outer probe send: %v", err)
		}
		exp.Binary = append(exp.Binary, probe)
		p0WOValidateRecorder(t, rec, exp, false, 2)
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		p0WORequireNoConcurrentWrite(t, tlsTracker)
		p0WORequireNoConcurrentWrite(t, rawTracker)
	})
}

func TestP0WriteOwnershipSharedWritePoolConcurrentPaths(t *testing.T) {
	rec := &p0WORecorder{}
	ts := newTestWSServer(t, rec.add)
	pool := NewSharedWritePool(2, 64)
	defer pool.Close()

	type poolClient struct {
		c       *ClientConnect
		tracker *p0WOTracker
		gate    *p0WOGate
		tag     string
	}
	clients := make([]poolClient, 2)
	for i := range clients {
		tag := fmt.Sprintf("pool%d", i)
		c, tracker, gate := p0WODialTracked(t, ts.wsURL, &ClientConfig{
			HeartbeatTime:   time.Hour,
			NoAuth:          true,
			ProtocolVersion: "v1",
			WriteEngineMode: WriteEngineSingleWriter,
			WriteTimeout:    5 * time.Second,
			WritePool:       pool,
			SendQueue: SendQueueConfig{
				Size:              128,
				MaxQueuedBytes:    1 << 20,
				CloseDrainTimeout: time.Second,
			},
		})
		if c.writePool != pool {
			t.Fatalf("client %d WritePool not applied", i)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("client %d Start: %v", i, err)
		}
		clients[i] = poolClient{c: c, tracker: tracker, gate: gate, tag: tag}
	}

	waitFor(t, 2*time.Second, func() bool {
		return p0WOCountRawType(rec.snapshot(), ws.HEARTBEAT) >= len(clients)
	}, "pool clients initial heartbeats not received")

	totalExp := p0WOExpected{}
	for _, pc := range clients {
		exp := p0WORunStartedContention(t, pc.c, pc.tracker, pc.gate, pc.tag, 5, 3, 3, 1, true)
		totalExp.Binary = append(totalExp.Binary, exp.Binary...)
		totalExp.Text = append(totalExp.Text, exp.Text...)
		totalExp.SequenceGroups = append(totalExp.SequenceGroups, exp.Sequence)
	}
	p0WOValidateRecorder(t, rec, totalExp, false, 2*len(clients))

	for _, pc := range clients {
		if err := pc.c.Close(); err != nil {
			t.Fatalf("client %s Close: %v", pc.tag, err)
		}
		p0WORequireNoConcurrentWrite(t, pc.tracker)
	}
}
