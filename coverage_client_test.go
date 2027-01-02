package ws

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func covWSPair(t *testing.T) (*websocket.Conn, *websocket.Conn, func()) {
	t.Helper()
	up := websocket.Upgrader{}
	serverCh := make(chan *websocket.Conn, 1)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverCh <- c
		<-release
	}))
	cc, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	sc := <-serverCh
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = cc.Close()
			_ = sc.Close()
			close(release)
			ts.Close()
		})
	}
	return cc, sc, cleanup
}

func covFrame(Type ClientMessageType, payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(Type))
	copy(frame[4:], payload)
	return frame
}

func covEventFrame(t *testing.T, Type ClientMessageType, name string, data []byte) []byte {
	t.Helper()
	payload, err := json.Marshal(EventMessage{EventName: name, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return covFrame(Type, payload)
}

func covNewClient(id int64, conn *websocket.Conn, srv *Server) *Client {
	return NewWebSocketClient(id, "cov", "/", PC_WEB, conn, srv)
}

func covServer() *Server {
	return &Server{
		clients:     NewMap[int64, *Client](),
		data:        NewMap[string, any](),
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		config:      &WSConfig{},
		OnClosed:    func(*Client) error { return nil },
	}
}

func TestCovNewWebSocketClientAndCallbacks(t *testing.T) {
	c := covNewClient(1, nil, nil)
	if testSendCap(c) != 256 || c.writeTimeout != 10*time.Second {
		t.Fatalf("unexpected defaults: cap=%d timeout=%v", testSendCap(c), c.writeTimeout)
	}

	// Default callbacks.
	c.OnError(DATA_SCHEMA_ERROR, errors.New("boom"))
	if err := c.OnPing(nil); err == nil {
		t.Fatal("nil ping message should error")
	}
	msg := []byte("ping")
	if err := c.OnPing(&msg); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("OnPing with nil conn err = %v", err)
	}
	if err := c.OnPong(&msg); err != nil {
		t.Fatalf("OnPong: %v", err)
	}
	if err := c.OnReConnect(&msg); err != nil {
		t.Fatalf("OnReConnect: %v", err)
	}
	if err := c.OnClose(nil); err != nil {
		t.Fatalf("OnClose: %v", err)
	}

	// OnClose error branches with/without OnError.
	c.rwMutex = nil
	if err := c.OnClose(nil); err == nil {
		t.Fatal("expected OnClose error when RWMutex nil")
	}
	c.OnError = nil
	if err := c.OnClose(nil); err == nil {
		t.Fatal("expected OnClose error when RWMutex nil and OnError nil")
	}

	// Server config options.
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{}))
	srv := &Server{
		config:  &WSConfig{SendQueueSize: 2, WriteTimeoutSeconds: 3, MaxQueuedBytes: 123},
		TimeOut: 4 * time.Second,
		logger:  logger,
	}
	c2 := covNewClient(2, nil, srv)
	if testSendCap(c2) != 2 || c2.writeTimeout != 3*time.Second || c2.TimeOut != 4*time.Second || c2.localBudget.Limit() != 123 || c2.closeDone == nil {
		t.Fatalf("unexpected server config client: cap=%d wt=%v tout=%v mqb=%d", testSendCap(c2), c2.writeTimeout, c2.TimeOut, c2.localBudget.Limit())
	}
	if c2.logger() != logger {
		t.Fatal("expected server logger")
	}

	srvNoCfg := &Server{TimeOut: 5 * time.Second}
	c3 := covNewClient(3, nil, srvNoCfg)
	if c3.TimeOut != 5*time.Second || c3.writeTimeout != 10*time.Second || c3.localBudget.Limit() != defaultMaxQueuedBytes {
		t.Fatalf("unexpected timeout with nil config: %v %v mqb=%d", c3.TimeOut, c3.writeTimeout, c3.localBudget.Limit())
	}
	zeroQueuedCfg := &Server{config: &WSConfig{MaxQueuedBytes: -1}}
	c4 := covNewClient(4, nil, zeroQueuedCfg)
	if c4.localBudget.Limit() != defaultMaxQueuedBytes {
		t.Fatalf("negative MaxQueuedBytes should use default, got %d", c4.localBudget.Limit())
	}

	var nilClient *Client
	if nilClient.logger() == nil {
		t.Fatal("nil client logger should fallback")
	}
	if (&Client{}).logger() == nil {
		t.Fatal("client without server should fallback logger")
	}
}

func TestCovClientAccessorsAndHelpers(t *testing.T) {
	var nilClient *Client
	if nilClient.GetStatus() != CLOSED || nilClient.IsAuthenticated() {
		t.Fatal("unexpected nil client accessors")
	}
	nilClient.SetAuth(true)
	nilClient.SetTimeOut(time.Second)
	nilClient.reportError(DATA_SCHEMA_ERROR, errors.New("x"))
	nilClient.reportError(DATA_SCHEMA_ERROR, nil)
	nilClient.updateHartBeat()
	if nilClient.getWriteTimeout() != time.Second {
		t.Fatal("nil client write timeout should default")
	}
	if err := nilClient.ReName("x"); err == nil {
		t.Fatal("nil client rename should error")
	}
	if err := nilClient.Ping("p"); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil ping err = %v", err)
	}
	if err := nilClient.Pong("p"); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil pong err = %v", err)
	}

	noMutex := &Client{connState: testClientConnState(NO_CONN, false, false, "old")}
	if noMutex.getStatus() != CLOSED || noMutex.isAuth() {
		t.Fatal("unexpected nil mutex accessors")
	}
	conn, status := noMutex.getConn()
	if conn != nil || status != CLOSED {
		t.Fatal("unexpected nil mutex conn")
	}
	noMutex.SetAuth(true)
	noMutex.SetTimeOut(time.Second)
	if err := noMutex.ReName("new"); err != nil || noMutex.GetName() != "new" {
		t.Fatalf("rename without mutex failed: %v", err)
	}
	noMutex.updateHartBeat()
	if noMutex.getWriteTimeout() != time.Second {
		t.Fatal("no mutex write timeout should default")
	}

	c := covNewClient(10, nil, nil)
	var gotErr EventError
	var got error
	var errCount int
	c.OnError = func(et EventError, err error) {
		gotErr, got, errCount = et, err, errCount+1
	}
	c.SetAuth(true)
	if !c.IsAuthenticated() || c.GetStatus() != CONNECTED {
		t.Fatal("auth/status mismatch")
	}
	c.SetTimeOut(2 * time.Second)
	if c.getWriteTimeout() != 10*time.Second {
		t.Fatalf("writeTimeout should take precedence, got %v", c.getWriteTimeout())
	}
	c.reportError(PING_ERROR, errors.New("e"))
	if gotErr != PING_ERROR || got == nil || errCount != 1 {
		t.Fatalf("reportError not forwarded: %v %v %d", gotErr, got, errCount)
	}
	c.OnError = nil
	c.reportError(PING_ERROR, errors.New("e2"))
	if err := c.ReName("renamed"); err != nil || c.GetName() != "renamed" {
		t.Fatalf("rename: %v", err)
	}
	before := c.GetHeartbeatTime()
	c.updateHartBeat()
	if !c.GetHeartbeatTime().After(before) && !c.GetHeartbeatTime().Equal(before) {
		t.Fatal("heartbeat time not updated")
	}

	if c.GetSpace("none") != nil {
		t.Fatal("unexpected space")
	}
	if (&Client{}).GetSpace("x") != nil {
		t.Fatal("nil space map should return nil")
	}
	if nilClient.GetSpace("x") != nil {
		t.Fatal("nil client GetSpace should return nil")
	}

	// getWriteTimeout precedence.
	for _, tc := range []struct {
		wt, tout time.Duration
		want     time.Duration
	}{
		{2 * time.Second, time.Second, 2 * time.Second},
		{0, 3 * time.Second, 3 * time.Second},
		{0, 0, time.Second},
	} {
		c := &Client{rwMutex: new(sync.RWMutex), writeTimeout: tc.wt, TimeOut: tc.tout}
		if got := c.getWriteTimeout(); got != tc.want {
			t.Fatalf("getWriteTimeout(%v,%v)=%v want %v", tc.wt, tc.tout, got, tc.want)
		}
	}

	// Ping / Pong on real connection.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	rc := covNewClient(11, cc, nil)
	if err := rc.Ping("p"); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if err := rc.Pong("p"); err != nil {
		t.Fatalf("pong: %v", err)
	}
}

func TestCovClientEnqueueAndSend(t *testing.T) {
	var b = []byte("payload")
	var nilClient *Client
	if err := nilClient.Send(ClientMessage{Message: &b}); err == nil {
		t.Fatal("nil client Send should error")
	}
	if err := nilClient.SendBytes(&b); err == nil {
		t.Fatal("nil client SendBytes should error")
	}
	if err := nilClient.SendText(&b); err == nil {
		t.Fatal("nil client SendText should error")
	}
	if err := nilClient.enqueueWithGuard(websocket.BinaryMessage, b, false, nil, 0); err == nil {
		t.Fatal("nil client sendPreparedBinary should error")
	}

	c := &Client{rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), connState: testClientConnState(CONNECTED, false, false, "")}
	if err := c.Send(ClientMessage{}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid Send err=%v", err)
	}
	if err := c.SendBytes(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid SendBytes err=%v", err)
	}
	if err := c.SendText(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid SendText err=%v", err)
	}
	if err := c.SendData(covBinaryType, map[string]int{"a": 1}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("enqueue with RWMutex should return closed, got %v", err)
	}

	// RWMutex nil and closed/conn nil branches.
	if err := (&Client{}).enqueue(websocket.BinaryMessage, b, true); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("enqueue nil mutex err=%v", err)
	}
	closed := covNewClient(2, nil, nil)
	closed.rwMutex.Lock()
	testSetClientStatus(closed, covUnknownStatus)
	closed.rwMutex.Unlock()
	if err := closed.enqueue(websocket.BinaryMessage, b, true); err == nil {
		t.Fatal("expected error for unknown status without conn")
	}

	// Marshal error in SendData.
	if err := closed.SendData(covBinaryType, make(chan int)); err == nil {
		t.Fatal("expected marshal error")
	}

	// Fallback sendCh nil path, writeTimeout both branches, copy both branches.
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	fallback := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), writeTimeout: time.Second, connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	if err := fallback.enqueue(websocket.BinaryMessage, b, true); err != nil {
		t.Fatalf("fallback enqueue: %v", err)
	}
	timeoutZero := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	if err := timeoutZero.enqueue(websocket.TextMessage, nil, false); err != nil {
		t.Fatalf("fallback no timeout: %v", err)
	}
	sc.SetReadDeadline(time.Now().Add(time.Second))
	for i := 0; i < 2; i++ {
		if _, _, err := sc.ReadMessage(); err != nil {
			t.Fatalf("read fallback message: %v", err)
		}
	}

	// Queued path: first succeeds, second returns queue full (mark sendOnce done so no writer).
	q := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	testSetSendQueue(q, 1)
	q.sendOnce.Do(func() {})
	if err := q.enqueueWithGuard(websocket.BinaryMessage, b, false, nil, 0); err != nil {
		t.Fatalf("first queue send: %v", err)
	}
	if err := q.enqueueWithGuard(websocket.BinaryMessage, b, false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("second queue send err=%v", err)
	}

	// Real queued Send/SendBytes/SendText/SendData and writer.
	qc, qs, qcleanup := covWSPair(t)
	defer qcleanup()
	cq := covNewClient(3, qc, nil)
	// 既有原始 Send/SendBytes 测试使用 v1 原始帧；显式固定 v1。
	setRootClientProtocol(cq, "v1", false)
	msg := ClientMessage{Message: &b}
	if err := cq.Send(msg); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := cq.SendBytes(&b); err != nil {
		t.Fatalf("SendBytes: %v", err)
	}
	if err := cq.SendText(&b); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if err := cq.SendData(covBinaryType, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendData: %v", err)
	}
	qs.SetReadDeadline(time.Now().Add(2 * time.Second))
	for i := 0; i < 4; i++ {
		if _, _, err := qs.ReadMessage(); err != nil {
			t.Fatalf("read queued message %d: %v", i, err)
		}
	}
	if err := cq.Close(); err != nil {
		t.Fatalf("close queued client: %v", err)
	}
}

// COLED sentinel to force non-closed/unknown status branch with nil conn.
const covUnknownStatus ClientStatus = 99

const covBinaryType ClientMessageType = 100

func TestCovClientWriteLoopAndErrors(t *testing.T) {
	// writeLoop exits on closed channel with empty queue.
	cl := &Client{closedCh: make(chan struct{})}
	testSetSendQueue(cl, 1)
	close(cl.closedCh)
	cl.writeLoop()

	// drainSendQueue returns false on write error.
	d := &Client{closedCh: make(chan struct{}), rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), writerDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}
	testSetSendQueue(d, 1)
	testSendEnqueue(d, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")})
	d.drainSendQueue()

	// writeLoop receives a message then fails writing due to nil conn.
	w := &Client{closedCh: make(chan struct{}), rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), writerDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}
	testSetSendQueue(w, 1)
	testSendEnqueue(w, outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")})
	w.writeLoop()

	// writeMessage returns false when client has nil conn / closed status.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(20, cc, nil)
	if c.writeMessage(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}) != true {
		t.Fatal("writeMessage should succeed on open conn")
	}

	closedC := covNewClient(21, nil, nil)
	if closedC.writeMessage(outboundMessage{}) {
		t.Fatal("writeMessage should fail with nil conn")
	}

	// Force WriteMessage error by closing the connection while status remains CONNECTED.
	errClient := covNewClient(22, cc, nil)
	var errCh = make(chan EventError, 1)
	errClient.OnError = func(et EventError, _ error) { errCh <- et }
	_ = cc.Close()
	if errClient.writeMessage(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")}) {
		t.Fatal("writeMessage should fail on closed conn")
	}
	select {
	case et := <-errCh:
		if et != WRITE_MESSAGE_ERROR {
			t.Fatalf("write error event = %v, want WRITE_MESSAGE_ERROR", et)
		}
	case <-time.After(time.Second):
		t.Fatal("expected write error callback")
	}
	_ = errClient.Close()
}

func TestCovClientJoinExitAndSpaces(t *testing.T) {
	var nilClient *Client
	if err := nilClient.JoinSpace(&Space{name: "s"}); err == nil {
		t.Fatal("nil client JoinSpace should error")
	}
	c := covNewClient(30, nil, nil)
	if err := c.JoinSpace(nil); err == nil {
		t.Fatal("nil space should error")
	}
	if err := c.JoinSpace(&Space{}); err == nil {
		t.Fatal("empty space name should error")
	}
	space, _ := NewSpace("room", nil)
	if err := c.JoinSpace(space); err != nil {
		t.Fatalf("JoinSpace: %v", err)
	}
	if err := c.JoinSpace(space); err == nil {
		t.Fatal("duplicate JoinSpace should error")
	}
	if c.GetSpace("room") != space {
		t.Fatal("space not attached")
	}
	closedClient := covNewClient(31, nil, nil)
	testSetClientStatus(closedClient, CLOSED)
	if err := closedClient.JoinSpace(space); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("closed JoinSpace err=%v", err)
	}
	noSpaces := &Client{rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	if err := noSpaces.JoinSpace(space); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil Spaces JoinSpace err=%v", err)
	}
	denied, _ := NewSpace("denied", func(*Client) bool { return false })
	if err := c.JoinSpace(denied); err == nil {
		t.Fatal("space auth should reject")
	}

	// ExitSpace / LockExitSpace variants.
	if err := nilClient.ExitSpace("room"); err == nil {
		t.Fatal("nil ExitSpace should error")
	}
	if err := nilClient.LockExitSpace("room"); err == nil {
		t.Fatal("nil LockExitSpace should error")
	}
	if err := (&Client{rwMutex: new(sync.RWMutex)}).ExitSpace("room"); err == nil {
		t.Fatal("missing space exit should error")
	}
	c.rwMutex.Lock()
	err := c.LockExitSpace("room")
	c.rwMutex.Unlock()
	if err != nil {
		t.Fatalf("LockExitSpace: %v", err)
	}
	if c.GetSpace("room") != nil {
		t.Fatal("space should be removed")
	}

	// Father space is independent: exiting child must not remove parent membership.
	child, _ := NewSpace("child", nil)
	father, _ := NewSpace("father", nil)
	child.SetFatherSpace(father)
	fc := covNewClient(32, nil, nil)
	if err := fc.JoinSpace(child); err != nil {
		t.Fatal(err)
	}
	testSeedSpaceMember(father, fc.ID, fc)
	testSetClientSpaceRef(fc, "father", father)
	if err := fc.ExitSpace("child"); err != nil {
		t.Fatalf("exit child: %v", err)
	}
	if _, ok := father.GetClients().Get(fc.ID); !ok {
		t.Fatal("exiting child must not remove independent father membership")
	}
	if fc.GetSpace("father") != father {
		t.Fatal("father space should remain on client")
	}
	if fc.GetSpace("child") != nil {
		t.Fatal("child space should be removed from client")
	}

	// nil Spaces exit path.
	if err := (&Client{rwMutex: new(sync.RWMutex)}).exitSpaceLocked("x"); err == nil {
		t.Fatal("nil Spaces exitSpaceLocked should error")
	}

	// Space exists in map but nil pointer.
	child2, _ := NewSpace("nilspace", nil)
	fc2 := covNewClient(33, nil, nil)
	testSetClientSpaceRef(fc2, "nilspace", nil)
	_ = child2
	if err := fc2.ExitSpace("nilspace"); err == nil {
		t.Fatal("nil space pointer exit should error")
	}

	// GetClient/Space helpers for SendAll/SendClient paths.
	sp := &Space{name: "s", spaceMutex: new(sync.RWMutex)}
	cc := covNewClient(34, nil, nil)
	testSetClientSpaceRef(cc, "s", sp)
	testSeedSpaceMember(sp, cc.ID, cc)

	if errs := nilClient.SendAllSpace("s", covBinaryType, map[string]string{"a": "b"}); len(errs) != 1 {
		t.Fatalf("nil SendAllSpace errs=%v", errs)
	}
	if errs := (&Client{}).SendAllSpace("s", covBinaryType, nil); len(errs) != 1 {
		t.Fatalf("no Spaces SendAllSpace errs=%v", errs)
	}
	if errs := cc.SendAllSpace("missing", covBinaryType, nil); len(errs) != 1 {
		t.Fatalf("missing space SendAllSpace errs=%v", errs)
	}
	if errs := cc.SendAllSpace("s", covBinaryType, nil); len(errs) != 0 {
		t.Fatalf("empty space SendAllSpace errs=%v", errs)
	}
	if errs := cc.SendAllSpaceBytes("missing", nil); len(errs) != 1 {
		t.Fatalf("missing SendAllSpaceBytes errs=%v", errs)
	}
	if errs := cc.SendAllSpaceBytes("s", nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAllSpaceBytes nil payload errs=%v", errs)
	}
	if errs := nilClient.SendAllSpaceBytes("s", nil); len(errs) != 1 {
		t.Fatalf("nil SendAllSpaceBytes errs=%v", errs)
	}
	if errs := cc.SendAllSpaceText("missing", nil); len(errs) != 1 {
		t.Fatalf("missing SendAllSpaceText errs=%v", errs)
	}
	if errs := cc.SendAllSpaceText("s", nil); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAllSpaceText nil payload errs=%v", errs)
	}
	if errs := nilClient.SendAllSpaceText("s", nil); len(errs) != 1 {
		t.Fatalf("nil SendAllSpaceText errs=%v", errs)
	}
	if err := nilClient.SendClient("s", 1, covBinaryType, nil); err == nil {
		t.Fatal("nil SendClient should error")
	}
	if err := cc.SendClient("missing", 1, covBinaryType, nil); err == nil {
		t.Fatal("missing SendClient should error")
	}
	if err := cc.SendClient("s", cc.ID, covBinaryType, nil); err == nil {
		t.Fatal("SendClient to closed client should error")
	}
}

func TestCovClientCloseVariants(t *testing.T) {
	var nilClient *Client
	if err := nilClient.Close(); err != nil {
		t.Fatal("nil Close should return nil")
	}
	if err := (&Client{}).Close(); err == nil {
		t.Fatal("nil mutex Close should error")
	}
	c := covNewClient(40, nil, nil)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// closedCh nil & Spaces nil & writerDone nil conditions.
	minimal := &Client{rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), spaceRefs: nil, connState: testClientConnState(CONNECTED, false, false, "")}
	if err := minimal.closeInternal(true); err != nil {
		t.Fatalf("minimal close: %v", err)
	}

	// Spaces containing nil entry.
	spacesClient := covNewClient(41, nil, nil)
	testSetClientSpaceRef(spacesClient, "nilspace", nil)
	testSetClientSpaceRef(spacesClient, "good", &Space{name: "good", spaceMutex: new(sync.RWMutex)})
	if err := spacesClient.Close(); err != nil {
		t.Fatal(err)
	}

	// Writer wait timeout branch.
	waitClient := &Client{rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), writerDone: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}
	waitClient.writerStarted.Store(true)
	start := time.Now()
	if err := waitClient.closeInternal(true); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("expected writer wait timeout")
	}

	// Server with clients map and OnClosed returning error.
	srv := covServer()
	closedClient := covNewClient(42, nil, srv)
	srv.clients.Insert(closedClient.ID, closedClient)
	srv.OnClosed = func(*Client) error { return errors.New("closed err") }
	if err := closedClient.closeInternal(true); err == nil || err.Error() != "closed err" {
		t.Fatalf("OnClosed business error should be returned by Close, got %v", err)
	}
	if closedClient.GetStatus() != CLOSED {
		t.Fatalf("status after OnClosed error = %v, want CLOSED", closedClient.GetStatus())
	}

	// OnClosed panic with error and non-error values.
	for _, panicVal := range []any{errors.New("panic error"), "panic string"} {
		psrv := covServer()
		psrv.OnClosed = func(*Client) error { panic(panicVal) }
		pc := covNewClient(43, nil, psrv)
		psrv.clients.Insert(pc.ID, pc)
		_ = pc.closeInternal(true)
	}

	// closedCh already closed externally: Close must not panic and must reach CLOSED.
	lockedPanic := covNewClient(44, nil, nil)
	close(lockedPanic.closedCh)
	if err := lockedPanic.closeInternal(true); err != nil {
		t.Fatalf("close with pre-closed closedCh: %v", err)
	}
	if lockedPanic.getStatus() != CLOSED {
		t.Fatalf("expected CLOSED, got %v", lockedPanic.getStatus())
	}

	// conn.Close error path: close underlying conn before Client.Close.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	connErrClient := covNewClient(45, cc, nil)
	_ = cc.Close()
	_ = connErrClient.closeInternal(true)
}

func TestCovClientListenAndReceive(t *testing.T) {
	var nilClient *Client
	nilClient.Listen()
	(&Client{}).Listen()
	(&Client{WSServer: &Server{}, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}).Listen()

	srvWg := &Server{wg: new(sync.WaitGroup), clients: NewMap[int64, *Client](), serverMutex: new(sync.RWMutex)}
	wc := &Client{WSServer: srvWg, rwMutex: new(sync.RWMutex), closedCh: make(chan struct{}), connState: testClientConnState(CLOSED, false, false, "")}
	wc.Listen()
	srvWg.wg.Wait()

	// reciveData nil / closed / nil conn exits.
	var nilRecv *Client
	nilRecv.reciveData()
	(&Client{rwMutex: new(sync.RWMutex), closedCh: make(chan struct{}), connState: testClientConnState(CLOSED, false, false, "")}).reciveData()
	(&Client{rwMutex: new(sync.RWMutex), closedCh: make(chan struct{}), connState: testClientConnState(CONNECTED, false, false, "")}).reciveData()

	// Normal receive loop + read error path.
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.OnAuth = func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil }
	c := covNewClient(50, cc, srv)
	c.SetAuth(true)
	eh := make(chan error, 1)
	c.OnError = func(_ EventError, err error) { eh <- err }
	hb := make(chan struct{}, 1)
	c.OnHeartbeat = func(*[]byte) error { hb <- struct{}{}; return nil }
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	frame := covFrame(HEARTBEAT, []byte("hb"))
	if err := sc.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hb:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat handler timeout")
	}
	_ = sc.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData did not stop")
	}
	select {
	case <-eh:
	default:
	}

	// reciveData handleMessage false path: unauthenticated non-AUTH frame.
	cc3, sc3, cleanup3 := covWSPair(t)
	defer cleanup3()
	unauthRecv := covNewClient(52, cc3, covServer())
	unauthRecv.OnError = func(EventError, error) {}
	done3 := make(chan struct{})
	go func() {
		unauthRecv.reciveData()
		close(done3)
	}()
	if err := sc3.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done3:
	case <-time.After(2 * time.Second):
		t.Fatal("reciveData unauth handleMessage timeout")
	}

	// Panic recovery with error and non-error panic values.
	for _, panicVal := range []any{errors.New("auth panic"), "auth panic string"} {
		cc2, sc2, cleanup2 := covWSPair(t)
		srv2 := covServer()
		srv2.OnAuth = func(*Client, *[]byte) error { panic(panicVal) }
		pc := covNewClient(51, cc2, srv2)
		derr := make(chan struct{})
		go func() {
			pc.reciveData()
			close(derr)
		}()
		if err := sc2.WriteMessage(websocket.BinaryMessage, covFrame(AUTH, []byte("a"))); err != nil {
			t.Fatal(err)
		}
		select {
		case <-derr:
		case <-time.After(2 * time.Second):
			t.Fatal("panic reciveData timeout")
		}
		cleanup2()
	}
}

func TestCovClientHandleMessageBinary(t *testing.T) {
	// Invalid binary frames & size limit.
	c := covNewClient(60, nil, nil)
	if c.handleMessageWithScope(websocket.BinaryMessage, []byte{}, nil, nil) {
		t.Fatal("invalid frame should stop reading and close")
	}
	c = covNewClient(601, nil, nil)
	c.WSServer = &Server{config: &WSConfig{MaxMessageSize: 4}}
	if c.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("toolong")), nil, nil) {
		t.Fatal("too large frame should stop reading and close")
	}
	// maxSize branch with server config present.
	c = covNewClient(602, nil, nil)
	c.WSServer = &Server{config: &WSConfig{MaxMessageSize: 0}}

	// Unauthenticated non-AUTH.
	unauth := covNewClient(61, nil, nil)
	if unauth.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x")), nil, nil) {
		t.Fatal("unauth non-auth should stop")
	}

	// HEARTBEAT callback nil/error/success.
	authC := covNewClient(62, nil, covServer())
	authC.SetAuth(true)
	authC.OnHeartbeat = func(*[]byte) error { return errors.New("hb") }
	if !authC.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x")), nil, nil) {
		t.Fatal("heartbeat error should continue")
	}
	authC.OnHeartbeat = nil
	authC.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x")), nil, nil)

	// AUTH with nil server/handler, error, success with conn.
	noServer := covNewClient(63, nil, nil)
	if noServer.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil) {
		t.Fatal("auth nil server should close")
	}
	srvAuth := covServer()
	srvAuth.OnAuth = func(*Client, *[]byte) error { return errors.New("auth") }
	ac := covNewClient(64, nil, srvAuth)
	ac.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), nil, nil)
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srvAuth.OnAuth = func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil }
	ac2 := covNewClient(65, cc, srvAuth)
	ac2.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte("a")), cc, nil)

	// PING/PONG/RES_CONNECT callbacks nil + error + success.
	cb := covNewClient(66, nil, covServer())
	cb.SetAuth(true)
	cb.OnPing = nil
	cb.OnPong = nil
	cb.OnReConnect = nil
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(RES_CONNECT, []byte("x")), nil, nil)
	cb.OnPing = func(*[]byte) error { return errors.New("ping") }
	cb.OnPong = func(*[]byte) error { return errors.New("pong") }
	cb.OnReConnect = func(*[]byte) error { return errors.New("reconnect") }
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(RES_CONNECT, []byte("x")), nil, nil)
	cb.OnPing = func(*[]byte) error { return nil }
	cb.OnPong = func(*[]byte) error { return nil }
	cb.OnReConnect = func(*[]byte) error { return nil }
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, []byte("x")), nil, nil)
	cb.handleMessageWithScope(websocket.BinaryMessage, covFrame(RES_CONNECT, []byte("x")), nil, nil)

	// SYS_MESSAGE branches.
	b := covNewClient(67, nil, covServer())
	b.SetAuth(true)
	b.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, []byte("{bad")), nil, nil)
	b.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, nil), nil, nil)
	// handler nil.
	b.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "evt", []byte("d")), nil, nil)
	// handler error and success.
	b.WSServer.OnSystemMessage = func(*Client, string, *[]byte) error { return errors.New("sys") }
	b.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "evt", []byte("d")), nil, nil)
	b.WSServer.OnSystemMessage = func(*Client, string, *[]byte) error { return nil }
	b.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "evt", []byte("d")), nil, nil)

	// default custom message branches (covBinaryType is handled as generic binary message).
	custom := covNewClient(68, nil, covServer())
	custom.SetAuth(true)
	custom.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(99), []byte("x")), nil, nil)
	custom.WSServer.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { return errors.New("custom") })
	custom.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(99), []byte("x")), nil, nil)
	custom.WSServer.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { return nil })
	custom.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(99), []byte("x")), nil, nil)
	var gotType uint32
	var gotData []byte
	custom.WSServer.SetOnBinaryMessage(func(mt uint32, _ *Client, data *[]byte) error {
		gotType = mt
		if data != nil {
			gotData = append([]byte(nil), (*data)...)
		}
		return nil
	})
	custom.handleMessageWithScope(websocket.BinaryMessage, covFrame(covBinaryType, []byte("raw-binary")), nil, nil)
	if gotType != uint32(covBinaryType) || string(gotData) != "raw-binary" {
		t.Fatalf("covBinaryType binary dispatch got type=%d data=%q", gotType, gotData)
	}
}

func TestCovClientHandleMessageTextAndControl(t *testing.T) {
	// Unauthenticated text closes.
	unauth := covNewClient(70, nil, nil)
	if unauth.handleMessageWithScope(websocket.TextMessage, []byte("{}"), nil, nil) {
		t.Fatal("unauth text should stop")
	}

	tc := covNewClient(71, nil, covServer())
	tc.SetAuth(true)
	tc.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil)
	tc.handleMessageWithScope(websocket.TextMessage, []byte{}, nil, nil)
	tc.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"e"}`), nil, nil)
	tc.WSServer.OnTextMessage = func(*Client, string, *[]byte) error { return errors.New("text") }
	tc.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"e"}`), nil, nil)
	tc.WSServer.OnTextMessage = func(*Client, string, *[]byte) error { return nil }
	tc.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"e"}`), nil, nil)

	// CloseMessage with OnClose nil / non-nil error / success.
	closeNil := covNewClient(72, nil, nil)
	closeNil.OnClose = nil
	if closeNil.handleMessageWithScope(websocket.CloseMessage, []byte("c"), nil, nil) {
		t.Fatal("close should stop")
	}
	closeErr := covNewClient(73, nil, nil)
	closeErr.OnClose = func(*[]byte) error { return errors.New("close") }
	if closeErr.handleMessageWithScope(websocket.CloseMessage, []byte("c"), nil, nil) {
		t.Fatal("close should stop")
	}
	closeOK := covNewClient(74, nil, nil)
	called := false
	closeOK.OnClose = func(*[]byte) error { called = true; return nil }
	if closeOK.handleMessageWithScope(websocket.CloseMessage, []byte("c"), nil, nil) || !called {
		t.Fatal("close ok path failed")
	}

	// Ping/Pong raw frames with nil/error/success handlers.
	ctrl := covNewClient(75, nil, nil)
	ctrl.OnPing = nil
	ctrl.OnPong = nil
	if !ctrl.handleMessageWithScope(websocket.PingMessage, []byte("p"), nil, nil) {
		t.Fatal("ping should continue")
	}
	if !ctrl.handleMessageWithScope(websocket.PongMessage, []byte("p"), nil, nil) {
		t.Fatal("pong should continue")
	}
	ctrl.OnPing = func(*[]byte) error { return errors.New("ping") }
	ctrl.OnPong = func(*[]byte) error { return errors.New("pong") }
	ctrl.handleMessageWithScope(websocket.PingMessage, []byte("p"), nil, nil)
	ctrl.handleMessageWithScope(websocket.PongMessage, []byte("p"), nil, nil)
	ctrl.OnPing = func(*[]byte) error { return nil }
	ctrl.OnPong = func(*[]byte) error { return nil }
	ctrl.handleMessageWithScope(websocket.PingMessage, []byte("p"), nil, nil)
	ctrl.handleMessageWithScope(websocket.PongMessage, []byte("p"), nil, nil)

	if !ctrl.handleMessageWithScope(0, nil, nil, nil) {
		t.Fatal("default message should continue")
	}
}
