package ws

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// ==================== 2.1 认证超时 ====================

func TestRound2UnauthDeadlineNotExtended(t *testing.T) {
	// 未认证阶段绝对认证截止时间不被 IdleTimeout 覆盖，也不会被重复读取续期。
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: 10, AuthTimeoutSeconds: 1}
	c := covNewClient(701, cc, srv)
	c.setAuthDeadline(time.Now().Add(120 * time.Millisecond))
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	start := time.Now()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("unauth absolute deadline not enforced")
	}
	if elapsed := time.Since(start); elapsed > 900*time.Millisecond {
		t.Fatalf("unauth deadline extended: %v", elapsed)
	}
	_ = sc.Close()
}

func TestRound2AuthSuccessAutoSetAndEmptyControlPayload(t *testing.T) {
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: 1, AuthTimeoutSeconds: 1}
	// OnAuth 返回 nil 但未显式 SetAuth(true)，框架应保证认证状态一致。
	srv.OnAuth = func(*Client, *[]byte) error { return nil }
	c := covNewClient(702, cc, srv)
	hb := make(chan struct{}, 1)
	c.OnHeartbeat = func(*[]byte) error {
		hb <- struct{}{}
		return nil
	}
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	authFrame := covFrame(AUTH, []byte(`{"id":1}`))
	if err := sc.WriteMessage(websocket.BinaryMessage, authFrame); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !c.IsAuthenticated() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !c.IsAuthenticated() {
		t.Fatal("OnAuth success should set authenticated state")
	}
	// 合法空 payload 心跳控制帧
	if err := sc.WriteMessage(websocket.BinaryMessage, covFrame(HEARTBEAT, nil)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hb:
	case <-time.After(2 * time.Second):
		t.Fatal("empty heartbeat payload not delivered")
	}
	_ = sc.Close()
	<-done
}

func TestRound2MalformedFrameReportsAndCloses(t *testing.T) {
	srv := covServer()
	srv.OnAuth = func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil }
	c := covNewClient(703, nil, srv)
	c.SetAuth(true)
	var got EventError
	c.OnError = func(et EventError, _ error) { got = et }
	if c.handleMessageWithScope(websocket.BinaryMessage, []byte{1, 2}, nil, nil) {
		t.Fatal("malformed binary frame should stop reading")
	}
	if got != DATA_SCHEMA_ERROR {
		t.Fatalf("malformed frame error event = %v, want DATA_SCHEMA_ERROR", got)
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("malformed frame client status = %v, want CLOSED", c.GetStatus())
	}

	// AUTH 失败计入错误并断开
	a := covNewClient(704, nil, srv)
	srv.OnAuth = func(*Client, *[]byte) error { return errors.New("bad auth") }
	a.OnError = func(et EventError, _ error) { got = et }
	if a.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`)), nil, nil) {
		t.Fatal("AUTH failure should stop reading")
	}
	if got != AUTH_ERROR {
		t.Fatalf("AUTH failure event = %v, want AUTH_ERROR", got)
	}
	if a.GetStatus() != CLOSED {
		t.Fatalf("AUTH failure status = %v, want CLOSED", a.GetStatus())
	}
}

func TestRound2CheckHeartbeatUnauthUsesAuthTimeout(t *testing.T) {
	mkSrv := func(authSeconds, hbSeconds int) *Server {
		return &Server{
			config:      &WSConfig{AuthTimeoutSeconds: authSeconds, HeartbeatTimeSeconds: hbSeconds},
			clients:     NewMap[int64, *Client](),
			serverMutex: new(sync.RWMutex),
			OnClosed:    func(*Client) error { return nil },
			logger:      covDiscardLogger(),
			OnError:     func(error) {},
		}
	}
	// 最近认证超时 1s，心跳超时 100s；旧未认证连接应因认证超时被关闭。
	srv := mkSrv(1, 100)
	old := covNewClient(705, nil, srv)
	testSetClientAuth(old, false)
	testSetClientConnectTime(old, time.Now().Add(-2*time.Second))
	srv.clients.Insert(old.ID, old)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool { return old.GetStatus() == CLOSED }, "old unauth client should be closed asynchronously")

	// 认证超时 5s，心跳超时 1s；未认证连接仅 2s 不应按心跳超时被关。
	srv2 := mkSrv(5, 1)
	recent := covNewClient(706, nil, srv2)
	testSetClientAuth(recent, false)
	testSetClientConnectTime(recent, time.Now().Add(-2*time.Second))
	srv2.clients.Insert(recent.ID, recent)
	if err := srv2.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
	if recent.GetStatus() == CLOSED {
		t.Fatal("unauth client closed by heartbeat timeout instead of auth timeout")
	}
}

// ==================== 2.2 Stop 收敛与资源保护 ====================

func TestRound2StopWaitsInFlightOnConnectAndKeepsResourcesOnTimeout(t *testing.T) {
	cfg := covValidConfig()
	cfg.ConnectTimeoutSeconds = 10
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(_ *http.Request, _ *Client) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	space, err := NewSpace("stop-keep", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(space); err != nil {
		t.Fatal(err)
	}
	dialDone := make(chan *websocket.Conn, 1)
	go func() {
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
		if err == nil {
			dialDone <- conn
		}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop timeout err = %v, want deadline exceeded", err)
	}
	if srv.GetSpace("stop-keep") == nil {
		t.Fatal("spaces should be retained after Stop timeout")
	}
	if task := srv.GetTask(); task != nil && task.IsClosed() {
		t.Fatal("task pool should not be closed after Stop timeout before in-flight finished")
	}
	close(release)
	select {
	case conn := <-dialDone:
		// 注册时服务器已在 stopping，连接应被拒绝/关闭
		_ = conn.Close()
	case <-time.After(2 * time.Second):
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("retry Stop: %v", err)
	}
	if srv.GetSpace("stop-keep") != nil {
		t.Fatal("spaces should be cleared after successful Stop")
	}
}

func TestRound2StopClosedWorkersConvergeOnRetry(t *testing.T) {
	// OnClosed 阻塞导致第一次 Stop 超时；重试不应因旧 worker 仍在运行而误判成功。
	block := make(chan struct{})
	var closedCount atomic.Int32
	srv := &Server{
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		logger:      covDiscardLogger(),
		OnClosed: func(*Client) error {
			<-block
			closedCount.Add(1)
			return nil
		},
	}
	for i := int64(1); i <= 20; i++ {
		c := covNewClient(i, nil, srv)
		srv.clients.Insert(i, c)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := srv.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Stop err = %v, want deadline exceeded", err)
	}
	// 此时部分 worker 仍阻塞，直接重试必须继续等待/超时而非成功。
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer retryCancel()
	if err := srv.Stop(retryCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("retry while blocked err = %v, want deadline exceeded", err)
	}
	close(block)
	deadline := time.Now().Add(2 * time.Second)
	for closedCount.Load() < 20 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if closedCount.Load() < 20 {
		t.Fatalf("closed callbacks = %d, want 20", closedCount.Load())
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("final Stop: %v", err)
	}
}

// ==================== 2.3 Client.Close 完成语义 ====================

func TestRound2CloseCompletionIncludesOnClosed(t *testing.T) {
	srv := covServer()
	started := make(chan struct{})
	release := make(chan struct{})
	var reentrantErr error
	srv.OnClosed = func(c *Client) error {
		// closeDone 此时不得提前关闭
		if c.closeDone != nil {
			select {
			case <-c.closeDone:
				t.Error("closeDone closed before OnClosed finished")
			default:
			}
		}
		// 同 goroutine 回调内重入 Close 返回 ErrCloseInProgress。
		reentrantErr = c.Close()
		close(started)
		<-release
		return nil
	}
	c := covNewClient(720, nil, srv)
	first := make(chan error, 1)
	go func() { first <- c.Close() }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("OnClosed did not start")
	}
	if !errors.Is(reentrantErr, ErrCloseInProgress) {
		t.Fatalf("reentrant Close err = %v, want ErrCloseInProgress", reentrantErr)
	}
	// 其他 goroutine 并发 Close 必须等待首次关闭（含 OnClosed）完成，不能提前返回。
	second := make(chan error, 1)
	go func() { second <- c.Close() }()
	select {
	case err := <-second:
		t.Fatalf("concurrent Close returned before OnClosed finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("first Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first Close timeout")
	}
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second Close timeout")
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not closed after Close completed")
	}
}

func TestRound2ConcurrentCloseTimeoutReturnsError(t *testing.T) {
	c := covNewClient(721, nil, nil)
	supportSetStatus(c, CLOSEING)
	start := time.Now()
	err := c.Close()
	if !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("Close err = %v, want ErrCloseTimeout", err)
	}
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("expected timeout wait")
	}
}

// ==================== 2.4 OnConnect 超时 ====================

func TestRound2OnConnectTimeoutClosesConnection(t *testing.T) {
	cfg := covValidConfig()
	cfg.ConnectTimeoutSeconds = 1
	clientCh := make(chan *Client, 1)
	release := make(chan struct{})
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(_ *http.Request, c *Client) error {
		clientCh <- c
		<-release
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(release)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Stop(ctx)
		cancel()
	}()
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var c *Client
	select {
	case c = <-clientCh:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnect did not receive client")
	}
	deadline := time.Now().Add(3 * time.Second)
	for c.GetStatus() != CLOSED && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("client status = %v, want CLOSED after OnConnect timeout", c.GetStatus())
	}
}

// ==================== 2.5 写排空与强制关闭 ====================

func TestRound2DrainDeadlineControlsWriteMessage(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(730, cc, nil)
	c.drainDeadline.Store(time.Now().Add(-time.Second).UnixNano())
	done := make(chan bool, 1)
	go func() {
		done <- c.writeMessage(outboundMessage{messageType: websocket.BinaryMessage, data: []byte("x")})
	}()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("write after drain deadline should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("write after drain deadline blocked instead of using drainDeadline")
	}
	designWaitStatus(t, c, CLOSED, 2*time.Second)
}

func TestRound2ForceClosedConnNotReportedAsCloseError(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(731, cc, nil)
	var reports atomic.Int32
	c.OnError = func(EventError, error) { reports.Add(1) }
	c.writerDone = make(chan struct{})
	// 连接已被排空超时强制关闭
	c.waitWriterDrain(time.Now().Add(-time.Second))
	if !c.connForceClosed.Load() {
		t.Fatal("connForceClosed flag not set")
	}
	if err := c.closeInternal(true); err != nil {
		t.Fatalf("close after forced drain err = %v, want nil", err)
	}
	if reports.Load() != 0 {
		t.Fatalf("forced close should not report close error, got %d", reports.Load())
	}
}

// ==================== 2.6 回调隔离与锁 ====================

func TestRound2CallbackPanicIsolation(t *testing.T) {
	srv := covServer()
	srv.OnError = func(error) { panic("server onerror panic") }
	srv.reportError(errors.New("x"))
	// Server.OnError panic 不应击穿
	srv.reportError(errors.New("y"))

	c := covNewClient(740, nil, srv)
	c.SetAuth(true)
	var got EventError
	c.OnError = func(et EventError, _ error) {
		got = et
		panic("client onerror panic")
	}
	c.OnHeartbeat = func(*[]byte) error { return errors.New("hb err") }
	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("x")), nil, nil) {
		t.Fatal("heartbeat should continue")
	}
	if got != HEARTBEAT_ERROR {
		t.Fatalf("heartbeat panic/error event = %v", got)
	}

	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { panic("binary panic") })
	c.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(99), []byte("x")), nil, nil)
	if got != CALLBACK_ERROR {
		t.Fatalf("binary callback panic event = %v", got)
	}
	srv.OnSystemMessage = func(*Client, string, *[]byte) error { panic("sys panic") }
	c.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "evt", []byte("d")), nil, nil)
	if got != CALLBACK_ERROR {
		t.Fatalf("system callback panic event = %v", got)
	}
	srv.OnTextMessage = func(*Client, string, *[]byte) error { panic("text panic") }
	c.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"evt"}`), nil, nil)
	if got != CALLBACK_ERROR {
		t.Fatalf("text callback panic event = %v", got)
	}

	// SpaceAuth panic 隔离
	panicSpace, err := NewSpace("panic-auth", func(*Client) bool { panic("space auth panic") })
	if err != nil {
		t.Fatal(err)
	}
	if err := panicSpace.Join(covNewClient(741, nil, nil)); err == nil {
		t.Fatal("SpaceAuth panic should reject join")
	}
}

func TestRound2OnErrorReentrantSendNoDeadlock(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	_ = cc.Close()
	fallback := &Client{conn: cc, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closedCh: make(chan struct{}), closeDone: make(chan struct{}), writeTimeout: time.Second, connState: testClientConnState(CONNECTED, false, (cc != nil), "")}
	done := make(chan struct{})
	payload := []byte("x")
	fallback.OnError = func(EventError, error) {
		_ = fallback.SendBytes(&payload)
		close(done)
	}
	if err := fallback.enqueue(websocket.BinaryMessage, []byte("x"), true); err == nil {
		t.Fatal("expected write error")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("OnError callback reentrant Send deadlocked")
	}
	designWaitStatus(t, fallback, CLOSED, 2*time.Second)
}

// ==================== 4.2 帧大小/空 payload ====================

func TestRound2MaxFrameSizeAndControlEmptyPayload(t *testing.T) {
	for _, size := range []int64{1, 2, 3} {
		cfg := &WSConfig{Addr: "x", MaxMessageSize: size}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("max_message_size=%d should be rejected", size)
		}
	}
	cfg4 := &WSConfig{Addr: "x", MaxMessageSize: 4}
	if err := cfg4.Validate(); err == nil {
		t.Fatal("default auto/protocol v2 frame header requires max_message_size >= 8")
	}
	cfg4V1 := &WSConfig{Addr: "x", ProtocolVersion: "v1", MaxMessageSize: 4}
	if err := cfg4V1.Validate(); err != nil {
		t.Fatalf("explicit v1 max_message_size=4 should be valid: %v", err)
	}
	frame := []byte{0, 0, 0, 2}
	if _, err := NewClientMessageWithLimit(&frame, 4); err != nil {
		t.Fatalf("frame size 4 should pass limit 4: %v", err)
	}
	if _, err := NewClientMessageWithLimit(&frame, 3); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("frame size 4 over limit 3 err = %v", err)
	}

	// 控制类型允许空 payload
	msg, err := NewSendMessage(HEARTBEAT, nil)
	if err != nil {
		t.Fatalf("empty HEARTBEAT send: %v", err)
	}
	if msg.Message == nil || len(*msg.Message) != 4 {
		t.Fatalf("empty HEARTBEAT frame = %v", msg.Message)
	}
	parsed, err := NewClientMessage(msg.Message)
	if err != nil {
		t.Fatalf("parse empty HEARTBEAT: %v", err)
	}
	if parsed.Data == nil || len(*parsed.Data) != 0 {
		t.Fatalf("empty heartbeat data = %v", parsed.Data)
	}
	if _, err := NewSendMessage(SYS_MESSAGE, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("empty SYS_MESSAGE send err = %v", err)
	}
	if _, err := NewSendMessage(HEARTBEAT, &[]byte{}); err != nil {
		t.Fatalf("empty slice HEARTBEAT send: %v", err)
	}
	if _, err := NewSendMessage(0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 send err = %v", err)
	}
	if _, err := NewSendMessageWithObject(0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 object send err = %v", err)
	}
	zeroClient := covNewClient(705, nil, covServer())
	if err := zeroClient.SendData(0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Client.SendData type 0 err = %v", err)
	}
}

// ==================== 4.3 错误模型 ====================

func TestRound2LegacyErrorIsAsAndClassification(t *testing.T) {
	ev := NewEventError(DATA_SCHEMA_ERROR, "event-info")
	if !errors.Is(ev, NewEventError(DATA_SCHEMA_ERROR, "")) {
		t.Fatal("errors.Is should match event type")
	}
	if errors.Is(ev, NewEventError(CLOSE_ERROR, "")) {
		t.Fatal("errors.Is should not match different event type")
	}
	var unified *Error
	if !errors.As(ev, &unified) || unified.Category != ErrorCategoryEvent || unified.Code != LegacyEventErrorCodeBase+int32(DATA_SCHEMA_ERROR) {
		t.Fatalf("errors.As unified event error = %+v", unified)
	}
	ce := NewClientError(CLIENT_ERROR_RED_MESSAGE, "client-info")
	unified = nil
	if !errors.As(ce, &unified) || unified.Category != ErrorCategoryClient {
		t.Fatalf("errors.As unified client error = %+v", unified)
	}
	se := NewSpaceError(SPACE_ERROR_SEND, "space-info")
	unified = nil
	if !errors.As(se, &unified) || unified.Category != ErrorCategorySpace {
		t.Fatalf("errors.As unified space error = %+v", unified)
	}
	if ev.GetCategory() != ErrorCategoryEvent || ce.GetCategory() != ErrorCategoryClient || se.GetCategory() != ErrorCategorySpace {
		t.Fatal("legacy error categories mismatch")
	}
	if NewEventError(DATA_SCHEMA_ERROR, "x").GetType() == NewClientError(CLIENT_ERROR_RED_MESSAGE, "y").GetType() &&
		int32(DATA_SCHEMA_ERROR) == int32(CLIENT_ERROR_RED_MESSAGE) {
		t.Fatal("numeric collision not fixed")
	}

	// 未知二进制类型未配置 handler 应上报而非静默丢弃
	c := covNewClient(750, nil, covServer())
	c.SetAuth(true)
	var got EventError
	c.OnError = func(et EventError, _ error) { got = et }
	c.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(88), []byte("x")), nil, nil)
	if got != UNKNOWN_MESSAGE_TYPE {
		t.Fatalf("unknown binary without handler event = %v, want UNKNOWN_MESSAGE_TYPE", got)
	}
}

// ==================== 4.4 配置快照/校验 ====================

func TestRound2ConfigSnapshotAndValidation(t *testing.T) {
	input := &WSConfig{Addr: "127.0.0.1:0", ServerID: 1, MaxMessageSize: 1024, IdleTimeout: 5}
	srv, err := NewServer(context.Background(), input, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.GetTask().ReleaseContext(context.Background())
	if input.MaxMessageSize != 1024 {
		t.Fatal("NewServer must not mutate caller config")
	}
	input.MaxMessageSize = 1
	input.IdleTimeout = 999
	if got := srv.configSnapshot().MaxMessageSize; got != 1024 {
		t.Fatalf("internal config mutated via input: %d", got)
	}
	if got := srv.configSnapshot().IdleTimeout; got != 5 {
		t.Fatalf("internal idle timeout mutated via input: %d", got)
	}
	if srv.config.MaxMessageSize != 1024 {
		t.Fatalf("public config = %d", srv.config.MaxMessageSize)
	}
	srv.config.MaxMessageSize = 999999
	if got := srv.configSnapshot().MaxMessageSize; got != 1024 {
		t.Fatalf("internal config mutated via Server.config: %d", got)
	}

	// NewServer 不应原地修改调用方零值配置
	zero := &WSConfig{Addr: "127.0.0.1:0"}
	srv2, err := NewServer(context.Background(), zero, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.GetTask().ReleaseContext(context.Background())
	if zero.MaxMessageSize != 0 || zero.IdleTimeout != 0 {
		t.Fatalf("caller config mutated: %+v", zero)
	}
	if srv2.configSnapshot().MaxMessageSize != 4*1024*1024 || srv2.configSnapshot().IdleTimeout != 60 {
		t.Fatalf("defaults not applied internally: %+v", srv2.configSnapshot())
	}

	// NewWebSocketClient 保存配置快照
	msrv := &Server{config: &WSConfig{MaxMessageSize: 100, SendQueueSize: 4, WriteTimeoutSeconds: 2, MaxQueuedBytes: 10}}
	c := NewWebSocketClient(1, "s", "/", PC_WEB, nil, msrv)
	msrv.config.MaxMessageSize = 5
	if c.maxMessageSize() != 100 {
		t.Fatalf("client config snapshot max message = %d", c.maxMessageSize())
	}

	// Clone 深拷贝 slice
	orig := &WSConfig{Addr: "x", TrustedProxies: []string{"127.0.0.1"}, EventNameWhitelist: []string{"e"}}
	cloned := orig.Clone()
	cloned.TrustedProxies[0] = "10.0.0.1"
	cloned.EventNameWhitelist[0] = "x"
	if orig.TrustedProxies[0] != "127.0.0.1" || orig.EventNameWhitelist[0] != "e" {
		t.Fatal("Clone did not copy slices")
	}

	// 校验补强
	if err := (&WSConfig{Addr: "x", IdleTimeout: -1}).Validate(); err != nil {
		t.Fatalf("idle_timeout=-1 should disable idle timeout: %v", err)
	}
	if err := (&WSConfig{Addr: "x", TLSCertFile: "cert.pem"}).Validate(); err == nil {
		t.Fatal("TLS cert without key should fail validation")
	}
	if err := (&WSConfig{Addr: "x", TrustedProxies: []string{"not-an-ip"}}).Validate(); err == nil {
		t.Fatal("invalid trusted proxy should fail validation")
	}
	if err := (&WSConfig{Addr: "x", EventNameWhitelist: []string{" "}}).Validate(); err == nil {
		t.Fatal("blank event whitelist should fail validation")
	}
	if err := (&WSConfig{Addr: "x", MaxTotalQueuedBytes: -1}).Validate(); err == nil {
		t.Fatal("negative global queue budget should fail validation")
	}
	// EnableTextCustom 已移除：严格 JSON 解码应拒绝旧配置字段。
	legacyPath := filepath.Join(t.TempDir(), "legacy.json")
	if err := os.WriteFile(legacyPath, []byte(`{"addr":"127.0.0.1:0","enable_text_custom":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(legacyPath); err == nil || !errors.Is(err, ErrConfigInvalid) || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("legacy enable_text_custom should be rejected as unknown field: %v", err)
	}
}

// ==================== 4.5 严格事件解析/白名单 ====================

func TestRound2EventMessageStrictValidation(t *testing.T) {
	srv := covServer()
	srv.config = &WSConfig{MaxMessageSize: 128, EventNameWhitelist: []string{"allowed"}}
	srv.OnAuth = func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil }
	var gotErr EventError
	var gotName string
	srv.OnTextMessage = func(_ *Client, name string, _ *[]byte) error { gotName = name; return nil }
	c := covNewClient(760, nil, srv)
	c.SetAuth(true)
	c.OnError = func(et EventError, _ error) { gotErr = et }

	c.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"allowed"}`), nil, nil)
	if gotName != "allowed" {
		t.Fatalf("valid event not delivered, name=%q err=%v", gotName, gotErr)
	}
	for _, payload := range []string{
		`{"event_name":"denied"}`,
		`{"event_name":"allowed","extra":1}`,
		`{"event_name":"allowed"} {}`,
		`{"event_name":""}`,
		`{"event_name":"bad\nname"}`,
	} {
		gotErr = 0
		c.handleMessageWithScope(websocket.TextMessage, []byte(payload), nil, nil)
		if gotErr != DATA_SCHEMA_ERROR {
			t.Fatalf("payload %q err event = %v, want DATA_SCHEMA_ERROR", payload, gotErr)
		}
	}
	// 文本帧超过 max_message_size
	long := `{"event_name":"allowed","data":"` + strings.Repeat("A", 200) + `"}`
	gotErr = 0
	c.handleMessageWithScope(websocket.TextMessage, []byte(long), nil, nil)
	if gotErr != MESSAGE_TOO_LARGE {
		t.Fatalf("oversized text err event = %v, want MESSAGE_TOO_LARGE", gotErr)
	}

	// SYS_MESSAGE 同样严格校验
	b := covNewClient(761, nil, srv)
	b.SetAuth(true)
	b.OnError = func(et EventError, _ error) { gotErr = et }
	gotErr = 0
	b.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, []byte(`{"event_name":"allowed","unknown":1}`)), nil, nil)
	if gotErr != DATA_SCHEMA_ERROR {
		t.Fatalf("sys unknown field err event = %v", gotErr)
	}
	// EventMessage Data base64 JSON 往返
	ev := EventMessage{EventName: "allowed", MessageID: "mid", Data: []byte("hello")}
	encoded := covEventFrame(t, SYS_MESSAGE, ev.EventName, ev.Data)
	if _, err := ParseEventMessage(encoded[4:]); err != nil {
		t.Fatalf("valid EventMessage parse: %v", err)
	}
}

// ==================== 4.6 TLS / TrustProxy / Transport ====================

func generateSelfSignedCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDer, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDer})
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestRound2TLSWSS(t *testing.T) {
	certFile, keyFile := generateSelfSignedCert(t)
	cfg := covValidConfig()
	cfg.TLSCertFile = certFile
	cfg.TLSKeyFile = keyFile
	connected := make(chan struct{}, 1)
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, func(*http.Request, *Client) error {
		connected <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Stop(ctx)
		cancel()
	}()
	endpoint, err := srv.Endpoint()
	if err != nil {
		t.Fatal(err)
	}
	if endpoint.Scheme != "wss" {
		t.Fatalf("endpoint scheme = %q, want wss", endpoint.Scheme)
	}
	dialer := websocket.Dialer{
		HandshakeTimeout: 2 * time.Second,
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // 测试自签证书
	}
	conn, _, err := dialer.Dial("wss://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatalf("dial wss: %v", err)
	}
	defer conn.Close()
	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("wss OnConnect not called")
	}
}

func TestRound2TrustProxyResolution(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	req.Header.Set("X-Forwarded-For", "1.2.3.4, 5.6.7.8")
	eff, realAddr := resolveRemoteAddr(req, &WSConfig{TrustProxy: true})
	if eff != "5.6.7.8" || realAddr != "127.0.0.1:12345" {
		t.Fatalf("default loopback trust: eff=%q real=%q", eff, realAddr)
	}

	// 默认回环信任下 XFF 链全部为可信代理：不得回退最左（可伪造），安全回退真实对端。
	reqAllTrusted := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	reqAllTrusted.RemoteAddr = "127.0.0.1:12345"
	reqAllTrusted.Header.Set("X-Forwarded-For", "127.0.0.2, 127.0.0.3")
	eff, realAddr = resolveRemoteAddr(reqAllTrusted, &WSConfig{TrustProxy: true})
	if eff != "127.0.0.1:12345" || realAddr != "127.0.0.1:12345" {
		t.Fatalf("default all-trusted chain should fall back to real peer: eff=%q real=%q", eff, realAddr)
	}

	// 非回环直连默认不信任 XFF
	req2 := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req2.RemoteAddr = "8.8.8.8:12345"
	req2.Header.Set("X-Forwarded-For", "1.2.3.4")
	eff, realAddr = resolveRemoteAddr(req2, &WSConfig{TrustProxy: true})
	if eff != "8.8.8.8:12345" || realAddr != "8.8.8.8:12345" {
		t.Fatalf("untrusted direct peer should keep RemoteAddr: eff=%q real=%q", eff, realAddr)
	}

	// 显式可信代理链：从右向左跳过可信代理
	req3 := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req3.RemoteAddr = "127.0.0.1:12345"
	req3.Header.Set("X-Forwarded-For", "1.2.3.4, 10.0.0.5")
	eff, _ = resolveRemoteAddr(req3, &WSConfig{TrustProxy: true, TrustedProxies: []string{"127.0.0.0/8", "10.0.0.0/8"}})
	if eff != "1.2.3.4" {
		t.Fatalf("trusted chain eff=%q, want 1.2.3.4", eff)
	}

	// 非法 IP 整条链忽略
	req4 := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req4.RemoteAddr = "127.0.0.1:12345"
	req4.Header.Set("X-Forwarded-For", "not-an-ip")
	eff, _ = resolveRemoteAddr(req4, &WSConfig{TrustProxy: true})
	if eff != "127.0.0.1:12345" {
		t.Fatalf("invalid xff should keep RemoteAddr, got %q", eff)
	}

	// Endpoint scheme 支持 TLS/反代 X-Forwarded-Proto，且仅直连可信代理生效。
	s := &Server{cfg: &WSConfig{TrustProxy: true}}
	r := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	r.RemoteAddr = "127.0.0.1:12345"
	r.Header.Set("X-Forwarded-Proto", "https")
	if s.endpointScheme(r) != "wss" {
		t.Fatal("X-Forwarded-Proto https from trusted loopback should yield wss")
	}
	spoof := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	spoof.RemoteAddr = "8.8.8.8:12345"
	spoof.Header.Set("X-Forwarded-Proto", "https")
	if got := s.endpointScheme(spoof); got != "ws" {
		t.Fatalf("untrusted direct peer X-Forwarded-Proto must be ignored, got %q", got)
	}
	multi := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	multi.RemoteAddr = "127.0.0.1:12345"
	multi.Header.Add("X-Forwarded-Proto", "http")
	multi.Header.Add("X-Forwarded-Proto", " HTTPS , ")
	if got := s.endpointScheme(multi); got != "wss" {
		t.Fatalf("multi-value X-Forwarded-Proto should yield wss, got %q", got)
	}
	rightmost := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	rightmost.RemoteAddr = "127.0.0.1:12345"
	rightmost.Header.Set("X-Forwarded-Proto", "https, http")
	if got := s.endpointScheme(rightmost); got != "ws" {
		t.Fatalf("rightmost X-Forwarded-Proto http should yield ws, got %q", got)
	}
	trustedPlain := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	trustedPlain.RemoteAddr = "127.0.0.1:12345"
	if got := s.endpointScheme(trustedPlain); got != "ws" {
		t.Fatalf("plain request should yield ws, got %q", got)
	}
	if s.endpointScheme(httptest.NewRequest(http.MethodGet, "http://example.com/", nil)) != "ws" {
		t.Fatal("plain request should yield ws")
	}
}

func TestRound2HandshakeReplyHeaderAndOperationEffective(t *testing.T) {
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	var hookOp string
	var hookHeader string
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnHandshake = func(r *http.Request, h Header) {
			h.Set("X-Handshake", "ok")
			SetOperation(r.Context(), "handshake-op")
			if tr, ok := FromServerContext(r.Context()); ok {
				if wsTr, ok := tr.(*Transport); ok {
					hookOp = wsTr.Operation()
					hookHeader = h.Get("X-Handshake")
				}
			}
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Stop(ctx)
		cancel()
	}()
	conn, resp, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	defer resp.Body.Close()
	if got := resp.Header.Get("X-Handshake"); got != "ok" {
		t.Fatalf("handshake response header = %q, want ok", got)
	}
	if hookOp != "handshake-op" || hookHeader != "ok" {
		t.Fatalf("OnHandshake transport operation/header = %q/%q", hookOp, hookHeader)
	}
}

func TestRound2TransportOperationAndReplyHeaderCarrier(t *testing.T) {
	s := &Server{cfg: &WSConfig{}}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	tr, req2 := s.ensureTransport(req)
	if tr == nil || req2 == nil || tr.Operation() == "" || tr.Endpoint() != "ws://example.com/ws" {
		t.Fatalf("ensureTransport mismatch: %+v", tr)
	}
	SetOperation(req2.Context(), "custom-op")
	if tr.Operation() != "custom-op" {
		t.Fatalf("SetOperation not persisted: %q", tr.Operation())
	}
	tr.ReplyHeader().Set("X-Test", "value")
	if tr.ReplyHeaderHTTP().Get("X-Test") != "value" {
		t.Fatal("ReplyHeader carrier did not store header")
	}
	// 复用时保留已有 Transport/操作与响应头
	tr3, req3 := s.ensureTransport(req2)
	if tr3 != tr || req3 != req2 || tr.ReplyHeader().Get("X-Test") != "value" {
		t.Fatal("ensureTransport should reuse existing transport")
	}
}

// ==================== 5.3 连接配额原子化 ====================

func TestRound2ConnectionQuotaAtomicReservation(t *testing.T) {
	s := &Server{
		cfg:         &WSConfig{MaxConnections: 5},
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
	}
	const goroutines = 30
	var ok atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.reserveConn(); err == nil {
				ok.Add(1)
			} else if !errors.Is(err, ErrConnectionLimit) {
				t.Errorf("unexpected reserve error: %v", err)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 5 {
		t.Fatalf("reserved connections = %d, want 5", ok.Load())
	}
	for i := 0; i < 5; i++ {
		s.releaseConnReservation()
	}
	if s.pendingConnectionsLocked() != 0 {
		t.Fatalf("pendingConns = %d, want 0", s.pendingConnectionsLocked())
	}
}

// ==================== 5.4 全局排队预算 ====================

func TestRound2GlobalQueuedBytesBudget(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := &Server{
		cfg:         &WSConfig{MaxTotalQueuedBytes: 20},
		serverMutex: new(sync.RWMutex),
	}
	c := NewWebSocketClient(770, "budget", "/", PC_WEB, cc, srv)
	c.sendOnce.Do(func() {})          // 阻止写协程启动，便于确定性断言全局预算
	payload := []byte("0123456789ab") // 12 bytes
	if err := c.enqueueWithGuard(websocket.BinaryMessage, payload, false, nil, 0); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if got := srv.GlobalQueuedBytes(); got != 12 {
		t.Fatalf("global queued = %d, want 12", got)
	}
	if err := c.enqueueWithGuard(websocket.BinaryMessage, []byte("012345678"), false, nil, 0); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("second send err = %v, want ErrQueuedBytesExceeded", err)
	}
	if got := srv.GlobalQueuedBytes(); got != 12 {
		t.Fatalf("global queued after reject = %d, want 12", got)
	}
	if got := c.DroppedMessageCount(); got != 1 {
		t.Fatalf("dropped count = %d, want 1", got)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if srv.GlobalQueuedBytes() != 0 || c.localBudget.Used() != 0 {
		t.Fatalf("budget not released after close: global=%d queued=%d", srv.GlobalQueuedBytes(), c.localBudget.Used())
	}
}

// ==================== 6.3 Stop 等待/释放 Task ====================

func TestRound2StopTaskReleaseHonorsContext(t *testing.T) {
	srv := &Server{
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		logger:      covDiscardLogger(),
	}
	taskPool, err := pool.New(pool.Options{Size: 1, Logger: covDiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	mustSetTask(t, srv, taskPool)
	taskStarted := make(chan struct{})
	taskRelease := make(chan struct{})
	if err := taskPool.SubmitGuarded(context.Background(), func(context.Context) {
		close(taskStarted)
		<-taskRelease
	}); err != nil {
		t.Fatal(err)
	}
	<-taskStarted
	sp, _ := NewSpace("task-space", nil)
	testAddServerSpace(srv, "task-space", sp)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.Stop(ctx); err == nil {
		t.Fatal("Stop should time out while task is running")
	}
	if srv.GetSpaces().Len() != 1 {
		t.Fatal("spaces should not be cleared on task release timeout")
	}
	close(taskRelease)
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop after task done: %v", err)
	}
	if srv.GetSpaces().Len() != 0 {
		t.Fatal("spaces not cleared after successful Stop")
	}
}
