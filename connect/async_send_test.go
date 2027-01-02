package connect

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

type asyncRecvFrame struct {
	typ  int
	data []byte
}

func newAsyncRecvServer(t *testing.T) (*testWSServer, chan asyncRecvFrame) {
	t.Helper()
	ch := make(chan asyncRecvFrame, 128)
	ts := newTestWSServer(t, func(messageType int, data []byte) {
		ch <- asyncRecvFrame{typ: messageType, data: append([]byte(nil), data...)}
	})
	return ts, ch
}

func asyncRecvFrameWithin(t *testing.T, ch <-chan asyncRecvFrame, timeout time.Duration, msg string) asyncRecvFrame {
	t.Helper()
	select {
	case f := <-ch:
		return f
	case <-time.After(timeout):
		t.Fatal(msg)
		return asyncRecvFrame{}
	}
}

func asyncWaitInitialHeartbeat(t *testing.T, ch <-chan asyncRecvFrame) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case f := <-ch:
			if asyncFrameType(f.data) == ws.HEARTBEAT {
				return
			}
		case <-deadline:
			t.Fatal("initial heartbeat not received")
		}
	}
}

func asyncBusinessFrames(ch <-chan asyncRecvFrame, want int, timeout time.Duration) ([][]byte, error) {
	var out [][]byte
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for len(out) < want {
		select {
		case f := <-ch:
			typ := asyncFrameType(f.data)
			if typ == ws.HEARTBEAT || typ == ws.AUTH {
				continue
			}
			out = append(out, f.data)
		case <-timer.C:
			return out, context.DeadlineExceeded
		}
	}
	return out, nil
}

func asyncStatus(c *ClientConnect) ws.ClientStatus {
	_, status := c.getConn()
	return status
}

func asyncFrameType(data []byte) ws.ClientMessageType {
	if len(data) >= 8 && data[0] == 'W' && data[1] == 'S' {
		return ws.ClientMessageType(binary.BigEndian.Uint32(data[4:8]))
	}
	if len(data) < 4 {
		return 0
	}
	return ws.ClientMessageType(binary.BigEndian.Uint32(data[:4]))
}

func newAsyncClient(t *testing.T, ts *testWSServer, conf *ClientConfig) *ClientConnect {
	t.Helper()
	confCopy := *conf
	if confCopy.ConnectUrl == "" {
		confCopy.ConnectUrl = ts.wsURL
	}
	if confCopy.Logger == nil {
		confCopy.Logger = newBenchLogging()
	}
	// 既有异步发送测试围绕 v1 原始帧与 v1 心跳字节断言；未显式指定协议版本时固定 v1。
	// 默认 v2/auto 行为由 protocol_v2_test.go 与端到端默认配置测试覆盖。
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	return c
}

type asyncWriteGateConn struct {
	net.Conn
	armed       atomic.Bool
	entered     chan struct{}
	proceed     chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
	closeErr    error
	proceedOnce sync.Once

	deadlineMu sync.Mutex
	deadlines  []time.Time
}

func newAsyncWriteGateConn(conn net.Conn) *asyncWriteGateConn {
	return &asyncWriteGateConn{
		Conn:    conn,
		entered: make(chan struct{}, 64),
		proceed: make(chan struct{}, 64),
		closed:  make(chan struct{}),
	}
}

func (c *asyncWriteGateConn) Write(p []byte) (int, error) {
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

func (c *asyncWriteGateConn) allow(n int) {
	for i := 0; i < n; i++ {
		c.proceed <- struct{}{}
	}
}

func (c *asyncWriteGateConn) releaseAll() {
	c.proceedOnce.Do(func() { close(c.proceed) })
}

func (c *asyncWriteGateConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.closeErr = c.Conn.Close()
	})
	return c.closeErr
}

func (c *asyncWriteGateConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.deadlineMu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *asyncWriteGateConn) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-c.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker write did not enter gate")
	}
}

func (c *asyncWriteGateConn) waitDeadlineBetween(t *testing.T, after, before time.Time) {
	t.Helper()
	waitFor(t, time.Second, func() bool {
		c.deadlineMu.Lock()
		defer c.deadlineMu.Unlock()
		for _, d := range c.deadlines {
			if d.After(after) && d.Before(before) {
				return true
			}
		}
		return false
	}, "expected drain-bounded deadline")
}

func newAsyncClientWithGate(t *testing.T, ts *testWSServer, conf *ClientConfig) (*ClientConnect, *asyncWriteGateConn, *websocket.Conn) {
	t.Helper()
	var gate *asyncWriteGateConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			gate = newAsyncWriteGateConn(raw)
			return gate, nil
		},
	}
	confCopy := *conf
	if confCopy.ConnectUrl == "" {
		confCopy.ConnectUrl = ts.wsURL
	}
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = newBenchLogging()
	}
	// 同上：既有异步发送/阶段测试围绕 v1 原始帧断言，未显式指定时固定 v1。
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	select {
	case serverConn := <-ts.newConn:
		return c, gate, serverConn
	case <-time.After(2 * time.Second):
		t.Fatal("server conn not ready")
		return nil, nil, nil
	}
}

func asyncSendQueueConfig(size int, maxBytes int64) SendQueueConfig {
	return SendQueueConfig{
		Enabled:           true,
		Size:              size,
		MaxQueuedBytes:    maxBytes,
		WriteTimeout:      time.Second,
		CloseDrainTimeout: time.Second,
	}
}

func TestAsyncSendQueueConfigValidationAndDefaults(t *testing.T) {
	badConfigs := []SendQueueConfig{
		{Enabled: true, Size: -1},
		{Enabled: true, MaxQueuedBytes: -1},
		{Enabled: true, WriteTimeout: -1},
		{Enabled: true, CloseDrainTimeout: -1},
		{Enabled: false, Size: -1},
	}
	for _, sq := range badConfigs {
		_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: "ws://example.invalid",
			SendQueue:  sq,
		}, nil)
		if !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("client config %+v err=%v, want ErrConfigInvalid", sq, err)
		}
		_, err = NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{ConnectUrl: "ws://example.invalid", SendQueue: sq},
		})
		if !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("reconnect config %+v err=%v, want ErrConfigInvalid", sq, err)
		}
	}
	if _, err := normalizeSendQueueConfig(SendQueueConfig{Enabled: true, WriteTimeout: 0}, 0); err != nil {
		t.Fatalf("normalize direct failed: %v", err)
	}
	cfg, err := normalizeSendQueueConfig(SendQueueConfig{Enabled: true, WriteTimeout: 0}, 0)
	if err != nil || cfg.WriteTimeout != defaultWriteTimeout || cfg.Size != defaultSendQueueSize || cfg.MaxQueuedBytes != defaultSendQueueMaxQueuedBytes || cfg.CloseDrainTimeout != defaultSendQueueCloseDrainTimeout {
		t.Fatalf("normalize defaults = %+v err=%v", cfg, err)
	}
	cfg, err = normalizeSendQueueConfig(SendQueueConfig{Enabled: false, Size: 3}, time.Second)
	if err != nil || cfg.Size != 3 || cfg.Enabled {
		t.Fatalf("disabled config changed: %+v err=%v", cfg, err)
	}

	ts, _ := newAsyncRecvServer(t)
	conf := &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  35 * time.Millisecond,
		SendQueue:     SendQueueConfig{Enabled: true},
	}
	c := newAsyncClient(t, ts, conf)
	if c.sendQueue == nil {
		t.Fatal("async queue not created")
	}
	c.sendQueue.mu.Lock()
	gotSize, gotMax, gotWT, gotDrain := c.sendQueue.size, c.sendQueue.maxQueuedBytes, c.sendQueue.writeTimeout, c.sendQueue.closeDrainTimeout
	c.sendQueue.mu.Unlock()
	if gotSize != defaultSendQueueSize || gotMax != defaultSendQueueMaxQueuedBytes || gotWT != 35*time.Millisecond || gotDrain != defaultSendQueueCloseDrainTimeout {
		t.Fatalf("default queue snapshot = %d/%d/%v/%v", gotSize, gotMax, gotWT, gotDrain)
	}
	// 构造快照：修改调用方配置不影响已构造队列。
	conf.SendQueue.Size = 99
	if err := c.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	customConf := &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  70 * time.Millisecond,
		SendQueue: SendQueueConfig{
			Enabled:           true,
			Size:              4,
			MaxQueuedBytes:    1024,
			CloseDrainTimeout: 80 * time.Millisecond,
		},
	}
	c2 := newAsyncClient(t, ts, customConf)
	c2.sendQueue.mu.Lock()
	gotSize, gotMax, gotWT, gotDrain = c2.sendQueue.size, c2.sendQueue.maxQueuedBytes, c2.sendQueue.writeTimeout, c2.sendQueue.closeDrainTimeout
	c2.sendQueue.mu.Unlock()
	if gotSize != 4 || gotMax != 1024 || gotWT != 70*time.Millisecond || gotDrain != 80*time.Millisecond {
		t.Fatalf("custom queue snapshot = %d/%d/%v/%v", gotSize, gotMax, gotWT, gotDrain)
	}
	_ = c2.Close()

	syncConf := &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     SendQueueConfig{Enabled: false, Size: 8, MaxQueuedBytes: 100, WriteTimeout: time.Second, CloseDrainTimeout: time.Second},
	}
	c3 := newAsyncClient(t, ts, syncConf)
	if c3.sendQueue != nil {
		t.Fatal("disabled send queue must stay nil")
	}
	payload := []byte("sync")
	if err := c3.SendBytes(&payload); err != nil {
		t.Fatalf("sync send failed: %v", err)
	}
	if err := c3.Close(); err != nil {
		t.Fatalf("sync close failed: %v", err)
	}

	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl: "ws://example.invalid",
			SendQueue:  SendQueueConfig{Enabled: true},
		},
	})
	if err != nil {
		t.Fatalf("new reconnect failed: %v", err)
	}
	if rc.conf.Client.SendQueue.Size != defaultSendQueueSize || rc.conf.Client.SendQueue.MaxQueuedBytes != defaultSendQueueMaxQueuedBytes ||
		rc.conf.Client.SendQueue.WriteTimeout != defaultWriteTimeout || rc.conf.Client.SendQueue.CloseDrainTimeout != defaultSendQueueCloseDrainTimeout {
		t.Fatalf("reconnect send queue snapshot not normalized: %+v", rc.conf.Client.SendQueue)
	}
	_ = rc.Close()
}

func TestAsyncSendQueueBeforeStartAndAuthOrder(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(8, 4096),
	})
	q := c.sendQueue
	payload := []byte("early")
	if err := c.SendBytes(&payload); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendBytes before Start err=%v, want ErrClientClosed", err)
	}
	if err := c.SendText(&payload); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendText before Start err=%v", err)
	}
	if err := c.SendData(connectBinaryType, "x"); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("SendData before Start err=%v", err)
	}
	if err := c.Send(ws.ClientMessage{Message: &payload}); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("Send before Start err=%v", err)
	}
	if err := c.Heartbeat(); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("Heartbeat before Start err=%v", err)
	}
	q.mu.Lock()
	started := q.started
	q.mu.Unlock()
	if started {
		t.Fatal("Send before Start must not auto-start worker")
	}

	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := c.SendBytes(&payload); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("unauthenticated SendBytes err=%v", err)
	}
	if err := c.SendText(&payload); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("unauthenticated SendText err=%v", err)
	}
	if err := c.SendData(connectBinaryType, "x"); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("unauthenticated SendData err=%v", err)
	}
	if err := c.Send(ws.ClientMessage{Message: &payload}); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("unauthenticated Send err=%v", err)
	}
	if err := c.Heartbeat(); !errors.Is(err, ws.ErrNotAuthenticated) {
		t.Fatalf("unauthenticated Heartbeat err=%v", err)
	}
	if c.isAuth() {
		t.Fatal("client must not be authenticated yet")
	}

	auth := []byte(`{"token":"t"}`)
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("SendAuthData after Start failed: %v", err)
	}
	auth[0] = 'X'
	if !c.isAuth() {
		t.Fatal("client should be authenticated after AUTH write success")
	}
	first := asyncRecvFrameWithin(t, recv, 2*time.Second, "auth frame not received")
	if asyncFrameType(first.data) != ws.AUTH {
		t.Fatalf("first frame type=%v, want AUTH", asyncFrameType(first.data))
	}

	b1 := []byte("bytes-original")
	if err := c.SendBytes(&b1); err != nil {
		t.Fatalf("SendBytes failed: %v", err)
	}
	b1[0] = 'X'
	txt := []byte(`{"event_name":"e","data":"aGk="}`)
	if err := c.SendText(&txt); err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	txt = []byte("mutated")
	msgData := []byte("message-original")
	msg := ws.ClientMessage{Message: &msgData}
	if err := c.Send(msg); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	msgData[0] = 'X'
	if err := c.SendData(connectBinaryType, map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendData failed: %v", err)
	}
	frames, err := asyncBusinessFrames(recv, 4, 2*time.Second)
	if err != nil {
		t.Fatalf("business frames not received: %v", err)
	}
	if string(frames[0]) != "bytes-original" || string(frames[1]) != `{"event_name":"e","data":"aGk="}` || string(frames[2]) != "message-original" {
		t.Fatalf("frame copy/order mismatch: %q %q %q", frames[0], frames[1], frames[2])
	}
	if asyncFrameType(frames[3]) != connectBinaryType {
		t.Fatalf("SendData frame type=%v", asyncFrameType(frames[3]))
	}
	if err := c.SendBytes(nil); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("SendBytes(nil) err=%v", err)
	}
	if err := c.Send(ws.ClientMessage{}); !errors.Is(err, ws.ErrInvalidMessage) {
		t.Fatalf("Send empty err=%v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestAsyncSendQueueStartAuthFailureAndDuplicateInProgress(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	rec := &connectCovErrRecorder{}
	c.OnError = rec.record
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	gate.armed.Store(true)
	auth := []byte("auth-payload")
	authDone := make(chan error, 1)
	go func() { authDone <- c.SendAuthData(&auth) }()
	gate.waitEntered(t)
	if err := c.SendAuthData(&auth); !errors.Is(err, ws.ErrAlreadyAuthenticated) {
		t.Fatalf("duplicate in-progress auth err=%v, want ErrAlreadyAuthenticated", err)
	}
	// 让阻塞中的 AUTH 写失败：致命关闭且不置 IsAuth。
	_ = gate.Close()
	select {
	case err := <-authDone:
		if err == nil {
			t.Fatal("SendAuthData should fail on write error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendAuthData did not return after write failure")
	}
	if c.isAuth() {
		t.Fatal("failed AUTH must not mark IsAuth")
	}
	waitFor(t, 2*time.Second, func() bool { return c.isClosed() }, "client should close after auth write failure")
	if err := c.Close(); err == nil {
		t.Fatal("Close should aggregate auth write failure")
	}
	waitFor(t, 2*time.Second, func() bool { return rec.has(ws.WRITE_MESSAGE_ERROR) }, "expected WRITE_MESSAGE_ERROR")
	_ = recv
}

func TestAsyncSendQueuePreStartAuthSyncSuccessAndFailure(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	auth := []byte("pre-auth")
	if err := c.SendAuthData(&auth); err != nil {
		t.Fatalf("pre-Start SendAuthData failed: %v", err)
	}
	f := asyncRecvFrameWithin(t, recv, 2*time.Second, "pre-start auth not received")
	if asyncFrameType(f.data) != ws.AUTH || !c.isAuth() {
		t.Fatalf("pre-start auth frame=%v isAuth=%v", f.data, c.isAuth())
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	payload := []byte("ok")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("SendBytes failed: %v", err)
	}
	frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
	if err != nil || string(frames[0]) != "ok" {
		t.Fatalf("business after prestart auth = %v err=%v", frames, err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	ts2, _ := newAsyncRecvServer(t)
	c2, _, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	rec := &connectCovErrRecorder{}
	c2.OnError = rec.record
	if err := c2.conn.UnderlyingConn().Close(); err != nil {
		t.Fatalf("close underlying failed: %v", err)
	}
	if err := c2.SendAuthData(&auth); err == nil {
		t.Fatal("pre-Start SendAuthData on broken conn should fail")
	}
	if c2.isAuth() {
		t.Fatal("failed pre-start auth must not mark auth")
	}
	if !c2.isClosed() {
		t.Fatal("failed pre-start auth should close session")
	}
	if err := c2.Close(); err == nil {
		t.Fatal("Close should return aggregated pre-start auth failure")
	}
	waitFor(t, 2*time.Second, func() bool { return rec.has(ws.WRITE_MESSAGE_ERROR) }, "expected WRITE_MESSAGE_ERROR")
}

func TestAsyncSendQueueQueueFullBudgetAndCopyDrain(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(2, 100),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	q := c.sendQueue

	first := []byte("first!")
	if err := c.SendBytes(&first); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	gate.waitEntered(t)
	q.mu.Lock()
	inFlightBytes := q.inFlightBytes
	inFlightCount := q.inFlightCount
	q.mu.Unlock()
	if inFlightBytes != int64(len(first)) || inFlightCount != 1 {
		t.Fatalf("in-flight accounting = %d bytes/%d frames", inFlightBytes, inFlightCount)
	}
	second := []byte("second")
	if err := c.SendBytes(&second); err != nil {
		t.Fatalf("second send failed: %v", err)
	}
	third := []byte("x")
	if err := c.SendBytes(&third); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full queue err=%v, want ErrSendQueueFull", err)
	}
	if err := c.SendBytes(&third); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("full queue repeated err=%v", err)
	}
	first[0] = 'X'
	second[0] = 'Y'
	gate.releaseAll()
	frames, err := asyncBusinessFrames(recv, 2, 2*time.Second)
	if err != nil {
		t.Fatalf("drain frames error: %v", err)
	}
	if string(frames[0]) != "first!" || string(frames[1]) != "second" {
		t.Fatalf("copied frames mismatch: %q %q", frames[0], frames[1])
	}
	waitFor(t, time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0
	}, "budget not released after drain")
	if err := c.SendBytes(&third); err != nil {
		t.Fatalf("send after budget release failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 字节预算包含在途帧且单帧超限直接拒绝。
	ts2, recv2 := newAsyncRecvServer(t)
	c2, gate2, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 10),
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start2 failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv2)
	gate2.armed.Store(true)
	a := []byte("123456")
	b := []byte("7890")
	if err := c2.SendBytes(&a); err != nil {
		t.Fatalf("send a failed: %v", err)
	}
	gate2.waitEntered(t)
	if err := c2.SendBytes(&b); err != nil {
		t.Fatalf("send b failed: %v", err)
	}
	over := []byte("z")
	if err := c2.SendBytes(&over); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("byte budget err=%v, want ErrQueuedBytesExceeded", err)
	}
	tooBig := make([]byte, 11)
	if err := c2.SendBytes(&tooBig); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("single frame over max err=%v, want ErrQueuedBytesExceeded", err)
	}
	gate2.releaseAll()
	if frames, err := asyncBusinessFrames(recv2, 2, 2*time.Second); err != nil || string(frames[0]) != "123456" || string(frames[1]) != "7890" {
		t.Fatalf("byte budget drain = %v err=%v", frames, err)
	}
	_ = c2.Close()
}

func TestAsyncSendQueueWriteFailureClearsStateAndCallbacks(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	rec := &connectCovErrRecorder{}
	var innerCloseErr error
	var innerSendErr error
	var innerMu sync.Mutex
	c.OnError = func(et ws.EventError, err error) {
		rec.record(et, err)
		innerMu.Lock()
		if innerCloseErr == nil && et == ws.WRITE_MESSAGE_ERROR {
			innerCloseErr = c.Close()
			p := []byte("cb")
			innerSendErr = c.SendBytes(&p)
		}
		innerMu.Unlock()
	}
	onCloseWorkerDone := atomic.Bool{}
	c.OnClose = func(int64, string) error {
		q := c.sendQueue
		q.mu.Lock()
		done := q.workerDone
		q.mu.Unlock()
		select {
		case <-done:
			onCloseWorkerDone.Store(true)
		default:
		}
		return nil
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	q := c.sendQueue

	firstPayload := []byte("first")
	if err := c.SendBytes(&firstPayload); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	gate.waitEntered(t)
	second := []byte("second")
	if err := c.SendBytes(&second); err != nil {
		t.Fatalf("second send failed: %v", err)
	}
	// AUTH 作为队首入队（已认证也允许屏障）并等待真实写结果；失败时需唤醒。
	auth := []byte("auth-again")
	authDone := make(chan error, 1)
	go func() { authDone <- c.SendAuthData(&auth) }()
	waitFor(t, time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.authPending && q.count >= 2
	}, "auth barrier not queued")
	hbDone := make(chan error, 1)
	go func() { hbDone <- c.requestAsyncHeartbeat() }()
	waitFor(t, time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.hbPending
	}, "heartbeat not pending")

	_ = gate.Close()
	select {
	case err := <-authDone:
		if err == nil {
			t.Fatal("queued auth waiter should fail on fatal write error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("auth waiter not woken")
	}
	select {
	case err := <-hbDone:
		if err == nil {
			t.Fatal("pending heartbeat should receive fatal error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat waiter not woken")
	}
	waitFor(t, 2*time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.fatalErr != nil && q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0 &&
			!q.hbPending && !q.authPending && len(q.hbWaiters) == 0 && len(q.inFlightHB) == 0
	}, "fatal write failure did not clear queue state")
	q.mu.Lock()
	for i := range q.ring {
		if q.ring[i].data != nil {
			q.mu.Unlock()
			t.Fatalf("ring slot %d retains data reference", i)
		}
	}
	q.mu.Unlock()
	waitFor(t, 2*time.Second, func() bool { return c.isClosed() }, "fatal write should close session")
	if err := c.Close(); err == nil {
		t.Fatal("Close should include fatal write error")
	}
	waitFor(t, 2*time.Second, func() bool { return rec.has(ws.WRITE_MESSAGE_ERROR) }, "expected WRITE_MESSAGE_ERROR")
	innerMu.Lock()
	if !errors.Is(innerCloseErr, ws.ErrCloseInProgress) {
		t.Fatalf("callback Close err=%v, want ErrCloseInProgress", innerCloseErr)
	}
	if !errors.Is(innerSendErr, ws.ErrClientClosed) {
		t.Fatalf("callback Send err=%v, want ErrClientClosed", innerSendErr)
	}
	innerMu.Unlock()
	if !onCloseWorkerDone.Load() {
		t.Fatal("OnClose must run after worker exit")
	}
}

type asyncPanicWriteConn struct {
	net.Conn
	armed atomic.Bool
}

func (c *asyncPanicWriteConn) Write(p []byte) (int, error) {
	if c.armed.Load() {
		panic("injected write panic")
	}
	return c.Conn.Write(p)
}

func TestAsyncWorkerPanicIsolatedAndSafeClose(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	var panicConn *asyncPanicWriteConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			panicConn = &asyncPanicWriteConn{Conn: raw}
			return panicConn, nil
		},
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:      ts.wsURL,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		Dialer:          dialer,
		Logger:          newBenchLogging(),
		ProtocolVersion: "v1",
		SendQueue:       asyncSendQueueConfig(4, 4096),
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	rec := &connectCovErrRecorder{}
	c.OnError = rec.record
	workerDoneBeforeClose := atomic.Bool{}
	c.OnClose = func(int64, string) error {
		q := c.sendQueue
		q.mu.Lock()
		done := q.workerDone
		q.mu.Unlock()
		select {
		case <-done:
			workerDoneBeforeClose.Store(true)
		default:
		}
		return nil
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	panicConn.armed.Store(true)
	payload := []byte("trigger-panic")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("SendBytes failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return rec.has(ws.RECOVER_ERROR) }, "worker panic not reported as RECOVER_ERROR")
	waitFor(t, 2*time.Second, func() bool { return c.isClosed() }, "panic should trigger safe close")
	if err := c.Close(); err == nil {
		t.Fatal("Close should include worker panic error")
	}
	if !workerDoneBeforeClose.Load() {
		t.Fatal("close cleanup must happen after worker exit")
	}
	q := c.sendQueue
	q.mu.Lock()
	cleared := q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0
	q.mu.Unlock()
	if !cleared {
		t.Fatal("queue state not cleared after panic")
	}
	if c.workerGID.Load() != 0 {
		t.Fatal("workerGID not reset after worker exit")
	}
}

func TestAsyncHeartbeatFullQueueInsertionCoalesceAndTimer(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(2, 100),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	q := c.sendQueue
	b1 := []byte("b1")
	b2 := []byte("b2")
	if err := c.SendBytes(&b1); err != nil {
		t.Fatalf("b1 failed: %v", err)
	}
	gate.waitEntered(t)
	if err := c.SendBytes(&b2); err != nil {
		t.Fatalf("b2 failed: %v", err)
	}
	hb1 := make(chan error, 1)
	hb2 := make(chan error, 1)
	go func() { hb1 <- c.requestAsyncHeartbeat() }()
	go func() { hb2 <- c.requestAsyncHeartbeat() }()
	waitFor(t, time.Second, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.hbPending && len(q.hbWaiters) == 2
	}, "two heartbeat waiters not coalesced")
	gate.releaseAll()
	if err := <-hb1; err != nil {
		t.Fatalf("hb1 err=%v", err)
	}
	if err := <-hb2; err != nil {
		t.Fatalf("hb2 err=%v", err)
	}
	// 精确顺序应为 b1、单次心跳、b2：心跳不占业务队列容量且在业务帧之间插入。
	firstFrame := asyncRecvFrameWithin(t, recv, 2*time.Second, "b1 not received")
	midFrame := asyncRecvFrameWithin(t, recv, 2*time.Second, "heartbeat not received")
	lastFrame := asyncRecvFrameWithin(t, recv, 2*time.Second, "b2 not received")
	if string(firstFrame.data) != "b1" || asyncFrameType(midFrame.data) != ws.HEARTBEAT || string(lastFrame.data) != "b2" {
		t.Fatalf("order mismatch: %q %v %q", firstFrame.data, asyncFrameType(midFrame.data), lastFrame.data)
	}
	_ = c.Close()

	// timer 驱动心跳循环在异步模式下也能正常请求 worker 写出。
	ts2, recv2 := newAsyncRecvServer(t)
	c2 := newAsyncClient(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		NoAuth:        true,
		HeartbeatTime: 15 * time.Millisecond,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start2 failed: %v", err)
	}
	for i := 0; i < 2; i++ {
		deadline := time.After(2 * time.Second)
		for {
			select {
			case f := <-recv2:
				if asyncFrameType(f.data) == ws.HEARTBEAT {
					goto gotHB
				}
			case <-deadline:
				t.Fatal("timer heartbeat not received")
			}
		}
	gotHB:
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("Close2 failed: %v", err)
	}
}

func TestAsyncHeartbeatWriteFailureAndCloseCancelsPending(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	rec := &connectCovErrRecorder{}
	c.OnError = rec.record
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	gate.armed.Store(true)
	hbResult := make(chan error, 1)
	go func() { hbResult <- c.Heartbeat() }()
	gate.waitEntered(t)
	_ = gate.Close()
	select {
	case err := <-hbResult:
		if err == nil {
			t.Fatal("heartbeat write failure should return error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Heartbeat did not return on write failure")
	}
	waitFor(t, 2*time.Second, func() bool { return rec.has(ws.WRITE_MESSAGE_ERROR) }, "expected WRITE_MESSAGE_ERROR")
	waitFor(t, 2*time.Second, func() bool { return c.isClosed() }, "heartbeat failure should close session")
	_ = c.Close()

	// 关闭门闩取消尚未写出的待发心跳，不阻塞关闭。
	ts2, recv2 := newAsyncRecvServer(t)
	c2, gate2, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
		ConnectUrl:    ts2.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	if err := c2.Start(); err != nil {
		t.Fatalf("Start2 failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv2)
	gate2.armed.Store(true)
	payload := []byte("hold")
	if err := c2.SendBytes(&payload); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	gate2.waitEntered(t)
	hbPending := make(chan error, 1)
	go func() { hbPending <- c2.Heartbeat() }()
	waitFor(t, time.Second, func() bool {
		q := c2.sendQueue
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.hbPending
	}, "heartbeat not pending before close")
	closeDone := make(chan error, 1)
	go func() { closeDone <- c2.Close() }()
	waitFor(t, time.Second, func() bool { return asyncStatus(c2) == ws.CLOSEING }, "close latch not set")
	select {
	case err := <-hbPending:
		if err != nil {
			t.Fatalf("pending heartbeat on close err=%v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending heartbeat not cancelled on close")
	}
	gate2.releaseAll()
	if err := <-closeDone; err != nil {
		t.Fatalf("Close2 failed: %v", err)
	}
}

func TestAsyncPingPongBypassQueueAndSendMutex(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(4, 4096),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	c.sendQueue.mu.Lock()
	c.sendMutex.Lock()
	done := make(chan error, 1)
	go func() {
		if err := c.Ping("p"); err != nil {
			done <- err
			return
		}
		done <- c.Pong("q")
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Ping/Pong failed while locks held: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Ping/Pong blocked by queue or SendMutex")
	}
	c.sendMutex.Unlock()
	c.sendQueue.mu.Unlock()
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestAsyncCloseDrainTimeoutContextAndErrors(t *testing.T) {
	t.Run("idle close nil ctx reentrant callback and retry", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		var innerErr error
		c.OnClose = func(int64, string) error {
			innerErr = c.Close()
			return nil
		}
		if err := c.CloseContext(nil); err != nil {
			t.Fatalf("CloseContext(nil) err=%v", err)
		}
		if !errors.Is(innerErr, ws.ErrCloseInProgress) {
			t.Fatalf("reentrant Close err=%v, want ErrCloseInProgress", innerErr)
		}
		if conn, status := c.getConn(); conn != nil || status != ws.CLOSED {
			t.Fatalf("closed state conn=%v status=%v", conn, status)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("retry Close err=%v", err)
		}
		if err := c.CloseContext(context.Background()); err != nil {
			t.Fatalf("third Close err=%v", err)
		}
	})

	t.Run("drain success linearized with send", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			WriteTimeout:  5 * time.Second,
			SendQueue: SendQueueConfig{
				Enabled:           true,
				Size:              4,
				MaxQueuedBytes:    4096,
				CloseDrainTimeout: time.Second,
			},
		})
		workerDoneBeforeFinish := atomic.Bool{}
		c.OnClose = func(int64, string) error {
			q := c.sendQueue
			q.mu.Lock()
			done := q.workerDone
			q.mu.Unlock()
			select {
			case <-done:
				workerDoneBeforeFinish.Store(true)
			default:
			}
			return nil
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		p1 := []byte("p1")
		p2 := []byte("p2")
		if err := c.SendBytes(&p1); err != nil {
			t.Fatalf("p1 failed: %v", err)
		}
		gate.waitEntered(t)
		if err := c.SendBytes(&p2); err != nil {
			t.Fatalf("p2 failed: %v", err)
		}
		marker := time.Now()
		closeDone := make(chan error, 1)
		go func() { closeDone <- c.Close() }()
		waitFor(t, time.Second, func() bool { return asyncStatus(c) == ws.CLOSEING }, "close latch not visible")
		if err := c.SendBytes(&p1); !errors.Is(err, ws.ErrClientClosed) {
			t.Fatalf("send after close latch err=%v", err)
		}
		// 关闭期间排空帧写 deadline 应受排空剩余预算限制。
		gate.releaseAll()
		gate.waitDeadlineBetween(t, marker, marker.Add(2*time.Second))
		if err := <-closeDone; err != nil {
			t.Fatalf("Close drain err=%v", err)
		}
		frames, err := asyncBusinessFrames(recv, 2, 2*time.Second)
		if err != nil || string(frames[0]) != "p1" || string(frames[1]) != "p2" {
			t.Fatalf("drained frames=%v err=%v", frames, err)
		}
		if !workerDoneBeforeFinish.Load() {
			t.Fatal("worker must exit before finishClose/OnClose")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("retry close err=%v", err)
		}
	})

	t.Run("drain timeout forces close without fatal poisoning", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			WriteTimeout:  5 * time.Second,
			SendQueue: SendQueueConfig{
				Enabled:           true,
				Size:              4,
				MaxQueuedBytes:    4096,
				CloseDrainTimeout: 30 * time.Millisecond,
			},
		})
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		p1 := []byte("slow")
		p2 := []byte("queued")
		if err := c.SendBytes(&p1); err != nil {
			t.Fatalf("p1 failed: %v", err)
		}
		gate.waitEntered(t)
		if err := c.SendBytes(&p2); err != nil {
			t.Fatalf("p2 failed: %v", err)
		}
		start := time.Now()
		err := c.Close()
		if !errors.Is(err, ws.ErrCloseTimeout) {
			t.Fatalf("Close err=%v, want ErrCloseTimeout", err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("Close exceeded bound: %v", time.Since(start))
		}
		q := c.sendQueue
		q.mu.Lock()
		fatalErr, drainErr := q.fatalErr, q.drainErr
		cleared := q.count == 0 && q.inFlightCount == 0 && q.queuedBytes == 0 && q.inFlightBytes == 0
		q.mu.Unlock()
		if fatalErr != nil {
			t.Fatalf("drain timeout must not poison fatalErr: %v", fatalErr)
		}
		if !errors.Is(drainErr, ws.ErrCloseTimeout) {
			t.Fatalf("drainErr=%v", drainErr)
		}
		if !cleared {
			t.Fatal("drain timeout must clear queue and release budget")
		}
		if rec.has(ws.WRITE_MESSAGE_ERROR) {
			t.Fatalf("drain timeout should not report WRITE_MESSAGE_ERROR: %v", rec.errs)
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("status=%v", status)
		}
	})

	t.Run("context cancel and deadline during drain", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			WriteTimeout:  5 * time.Second,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		gate.armed.Store(true)
		p := []byte("hold")
		if err := c.SendBytes(&p); err != nil {
			t.Fatalf("send failed: %v", err)
		}
		gate.waitEntered(t)
		ctx, cancel := context.WithCancel(context.Background())
		closeDone := make(chan error, 1)
		go func() { closeDone <- c.CloseContext(ctx) }()
		waitFor(t, time.Second, func() bool { return asyncStatus(c) == ws.CLOSEING }, "close latch not set")
		cancel()
		select {
		case err := <-closeDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("CloseContext cancel err=%v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("CloseContext did not return after cancel")
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("status=%v", status)
		}

		ts2, recv2 := newAsyncRecvServer(t)
		c2, gate2, _ := newAsyncClientWithGate(t, ts2, &ClientConfig{
			ConnectUrl:    ts2.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			WriteTimeout:  5 * time.Second,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c2.Start(); err != nil {
			t.Fatalf("Start2 failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv2)
		gate2.armed.Store(true)
		if err := c2.SendBytes(&p); err != nil {
			t.Fatalf("send2 failed: %v", err)
		}
		gate2.waitEntered(t)
		// 已取消的 ctx：门闩记录 ctx.Err，worker 立即退出并返回 ctx 错误。
		ctx2, cancel2 := context.WithCancel(context.Background())
		cancel2()
		if err := c2.CloseContext(ctx2); !errors.Is(err, context.Canceled) {
			t.Fatalf("already canceled CloseContext err=%v", err)
		}

		ts3, recv3 := newAsyncRecvServer(t)
		c3, gate3, _ := newAsyncClientWithGate(t, ts3, &ClientConfig{
			ConnectUrl:    ts3.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			WriteTimeout:  5 * time.Second,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c3.Start(); err != nil {
			t.Fatalf("Start3 failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv3)
		gate3.armed.Store(true)
		if err := c3.SendBytes(&p); err != nil {
			t.Fatalf("send3 failed: %v", err)
		}
		gate3.waitEntered(t)
		// Deadline 更早且 Err 在到达 deadline 后返回错误，验证 timer 分支按 ctx 错误处理。
		dlCtx := asyncDeadlineContext{deadline: time.Now().Add(25 * time.Millisecond)}
		err := c3.CloseContext(dlCtx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("deadline CloseContext err=%v, want DeadlineExceeded", err)
		}
	})

	t.Run("context deadline shorter than drain timeout", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		asyncWaitInitialHeartbeat(t, recv)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		if err := c.CloseContext(ctx); err != nil {
			t.Fatalf("CloseContext with future deadline err=%v", err)
		}
	})

	t.Run("close conn error and OnClose error aggregation", func(t *testing.T) {
		ts, _ := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			SendQueue:     asyncSendQueueConfig(4, 4096),
		})
		cbErr := errors.New("onclose failure")
		c.OnClose = func(int64, string) error { return cbErr }
		rec := &connectCovErrRecorder{}
		c.OnError = rec.record
		if err := c.conn.UnderlyingConn().Close(); err != nil {
			t.Fatalf("close underlying err=%v", err)
		}
		err := c.Close()
		if !errors.Is(err, cbErr) {
			t.Fatalf("Close err=%v should include OnClose error", err)
		}
		waitFor(t, 2*time.Second, func() bool { return rec.has(ws.CLOSE_ERROR) }, "expected CLOSE_ERROR")
	})
}

type asyncDeadlineContext struct {
	deadline time.Time
}

func (c asyncDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c asyncDeadlineContext) Done() <-chan struct{}       { return nil }
func (c asyncDeadlineContext) Err() error {
	if time.Now().After(c.deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
func (c asyncDeadlineContext) Value(any) any { return nil }

func TestAsyncConcurrentSendCloseStopAndReconnectIsolation(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	var server WebSocketClientServer
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	conf := &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		SendQueue:     asyncSendQueueConfig(8, 4096),
	}
	c, err := server.NewClientConnect(conf, nil, nil)
	if err != nil {
		t.Fatalf("NewClientConnect failed: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	asyncWaitInitialHeartbeat(t, recv)
	var wg sync.WaitGroup
	payload := []byte("concurrent")
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = c.SendBytes(&payload)
				_ = c.SendData(connectBinaryType, "x")
				_ = c.requestAsyncHeartbeat()
				_ = c.Ping("p")
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.Close()
		}()
	}
	wg.Wait()
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("server Stop failed: %v", err)
	}
	if _, status := c.getConn(); status != ws.CLOSED {
		t.Fatalf("client status=%v", status)
	}

	// 重连：每个会话独立队列，旧会话队列失败不进入新会话。
	ts2, recv2 := newAsyncRecvServer(t)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts2.wsURL,
			HeartbeatTime:   time.Hour,
			ProtocolVersion: "v1",
			SendQueue:       asyncSendQueueConfig(4, 4096),
		},
		AuthData:   []byte("auth-reconnect"),
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		Jitter:     -1,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient failed: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("rc Start failed: %v", err)
	}
	firstAuth := asyncRecvFrameWithin(t, recv2, 2*time.Second, "reconnect initial auth not received")
	if asyncFrameType(firstAuth.data) != ws.AUTH {
		t.Fatalf("first reconnect frame=%v want AUTH", firstAuth.data)
	}
	old := rc.Current()
	if old == nil || old.sendQueue == nil {
		t.Fatal("reconnect session missing async queue")
	}
	oldQ := old.sendQueue
	oldServerConn := <-ts2.newConn
	// 等待初始心跳后断开旧连接触发重连。
	waitFor(t, 2*time.Second, func() bool {
		select {
		case f := <-recv2:
			return asyncFrameType(f.data) == ws.HEARTBEAT
		default:
			return false
		}
	}, "initial reconnect heartbeat not received")
	_ = oldServerConn.Close()
	waitFor(t, 3*time.Second, func() bool {
		cur := rc.Current()
		return cur != nil && cur != old
	}, "reconnect did not create new session")
	cur := rc.Current()
	if cur.sendQueue == nil || cur.sendQueue == oldQ {
		t.Fatal("new session must create independent send queue")
	}
	waitFor(t, 2*time.Second, func() bool {
		oldQ.mu.Lock()
		defer oldQ.mu.Unlock()
		return oldQ.closing && (oldQ.fatalErr != nil || oldQ.count == 0)
	}, "old session queue not isolated/cleared")
	frameData := []byte("after-reconnect")
	if err := rc.SendBytes(&frameData); err != nil {
		t.Fatalf("send after reconnect failed: %v", err)
	}
	frames, err := asyncBusinessFrames(recv2, 1, 2*time.Second)
	if err != nil || string(frames[0]) != "after-reconnect" {
		t.Fatalf("new session send = %v err=%v", frames, err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("rc Close failed: %v", err)
	}
}

func TestAsyncQueueHelperBranches(t *testing.T) {
	now := time.Now()
	q := newSendQueue(asyncSendQueueConfig(2, 100))
	q.writeTimeout = time.Second
	q.drainDeadline = now.Add(50 * time.Millisecond)
	q.closing = false
	if dl, expired := q.writeDeadlineLocked(now); expired || !dl.Equal(now.Add(time.Second)) {
		t.Fatalf("normal deadline=%v expired=%v", dl, expired)
	}
	q.closing = true
	if dl, expired := q.writeDeadlineLocked(now); expired || !dl.Equal(now.Add(50*time.Millisecond)) {
		t.Fatalf("drain deadline=%v expired=%v", dl, expired)
	}
	q.drainDeadline = now.Add(-time.Second)
	if _, expired := q.writeDeadlineLocked(now); !expired {
		t.Fatal("expired drain deadline not reported")
	}
	q.closing = false
	errBoom := errors.New("boom")
	if drainFail, failErr := q.classifyWriteErrorLocked(errBoom, now); drainFail || !errors.Is(failErr, errBoom) {
		t.Fatalf("normal classify=%v/%v", failErr, drainFail)
	}
	q.closing = true
	q.drainErr = context.Canceled
	if drainFail, failErr := q.classifyWriteErrorLocked(errBoom, now); !drainFail || !errors.Is(failErr, context.Canceled) {
		t.Fatalf("canceled classify=%v/%v", failErr, drainFail)
	}
	q.drainErr = nil
	q.drainDeadline = now.Add(-time.Second)
	if drainFail, failErr := q.classifyWriteErrorLocked(errBoom, now); !drainFail || !errors.Is(failErr, ws.ErrCloseTimeout) {
		t.Fatalf("deadline classify=%v/%v", failErr, drainFail)
	}

	ch := make(chan error, 1)
	ch <- errors.New("prefill")
	signalAsyncWaiters([]chan error{nil, ch, make(chan error, 1)}, errBoom)

	if err := q.enqueueFrameLocked(asyncFrame{data: []byte("1234"), size: 4}, false); err != nil {
		t.Fatalf("enqueue data failed: %v", err)
	}
	if err := q.enqueueFrameLocked(asyncFrame{data: []byte("1234"), size: 4}, false); err != nil {
		t.Fatalf("enqueue second failed: %v", err)
	}
	if err := q.enqueueFrameLocked(asyncFrame{data: []byte("x"), size: 1}, true); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("queue full priority err=%v", err)
	}
	q2 := newSendQueue(asyncSendQueueConfig(4, 5))
	if err := q2.enqueueFrameLocked(asyncFrame{data: []byte("123456"), size: 6}, false); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("single frame limit err=%v", err)
	}
	q2.authPending = true
	q2.hbPending = true
	q2.hbWaiters = []chan error{make(chan error, 1)}
	q2.inFlightHB = []chan error{make(chan error, 1)}
	q2.inFlightKind = asyncFrameAuth
	q2.inFlightAuth = make(chan error, 1)
	q2.ring[0] = asyncFrame{kind: asyncFrameAuth, authDone: make(chan error, 1), data: []byte("a")}
	q2.ring[1] = asyncFrame{kind: asyncFrameData, data: []byte("b")}
	q2.head = 0
	q2.count = 2
	q2.queuedBytes = 2
	q2.inFlightCount = 1
	q2.inFlightBytes = 1
	waiters := q2.failLocked()
	if len(waiters) != 4 || q2.authPending || q2.hbPending || q2.count != 0 || q2.queuedBytes != 0 || q2.inFlightBytes != 0 {
		t.Fatalf("failLocked waiters=%d state=%+v", len(waiters), q2)
	}
	for i := range q2.ring {
		if q2.ring[i].data != nil {
			t.Fatalf("ring ref not cleared at %d", i)
		}
	}

	var nilClient *ClientConnect
	if err := nilClient.asyncWriteMessage(websocket.BinaryMessage, nil, now); err == nil {
		t.Fatal("nil asyncWriteMessage should fail")
	}
	manual := &ClientConnect{rwMutex: new(sync.RWMutex), status: ws.CONNECTED}
	if err := manual.asyncWriteMessage(websocket.BinaryMessage, nil, now); err == nil {
		t.Fatal("nil SendMutex should fail")
	}
	if err := (&ClientConnect{rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), status: ws.CONNECTED}).asyncWriteMessage(websocket.BinaryMessage, nil, now); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("nil conn write err=%v", err)
	}
	if err := (&ClientConnect{}).closeAsyncConn(nil); err != nil {
		t.Fatalf("closeAsyncConn(nil) err=%v", err)
	}
	if err := (&ClientConnect{}).runClose(closeState{}); err != nil {
		t.Fatalf("runClose zero err=%v", err)
	}

	// workerLoop 排空预算已耗尽分支（无网络写直接失败清理）。
	manual2 := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), closed: make(chan struct{})}
	q3 := newSendQueue(asyncSendQueueConfig(2, 16))
	q3.closing = true
	q3.drainDeadline = time.Now().Add(-time.Second)
	q3.ring[0] = asyncFrame{kind: asyncFrameData, data: []byte("x"), size: 1}
	q3.count = 1
	q3.queuedBytes = 1
	manual2.sendQueue = q3
	manual2.asyncWorkerLoop(q3)
	q3.mu.Lock()
	if !errors.Is(q3.drainErr, ws.ErrCloseTimeout) || q3.count != 0 {
		q3.mu.Unlock()
		t.Fatalf("worker expired drain state err=%v count=%d", q3.drainErr, q3.count)
	}
	q3.mu.Unlock()

	// 配置/状态拒绝分支补充。
	manualClosed := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qc := newSendQueue(asyncSendQueueConfig(2, 16))
	qc.started = true
	manualClosed.sendQueue = qc
	if err := manualClosed.enqueueAsyncData(websocket.BinaryMessage, []byte("x")); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closed status enqueue err=%v", err)
	}
	if err := manualClosed.requestAsyncHeartbeat(); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closed status heartbeat err=%v", err)
	}
	manualClosing := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qc2 := newSendQueue(asyncSendQueueConfig(2, 16))
	qc2.closing = true
	manualClosing.sendQueue = qc2
	auth := []byte("a")
	if err := manualClosing.sendAuthAsync(&auth); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closing auth err=%v", err)
	}
	if err := manualClosing.requestAsyncHeartbeat(); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closing heartbeat err=%v", err)
	}
	manualStatusClosed := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qcStatus := newSendQueue(asyncSendQueueConfig(4, 16))
	qcStatus.started = true
	manualStatusClosed.sendQueue = qcStatus
	if err := manualStatusClosed.sendAuthAsync(&auth); !errors.Is(err, ws.ErrClientClosed) {
		t.Fatalf("closed status auth err=%v", err)
	}
	manualDrain := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qcDrain := newSendQueue(asyncSendQueueConfig(2, 16))
	manualDrain.asyncWorkerFail(qcDrain, ws.ErrCloseTimeout, ws.NULL, false, false)
	if !errors.Is(qcDrain.drainErr, ws.ErrCloseTimeout) {
		t.Fatalf("drain failure not recorded: %v", qcDrain.drainErr)
	}
	manualAuth := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qc3 := newSendQueue(asyncSendQueueConfig(4, 1))
	qc3.started = true
	manualAuth.sendQueue = qc3
	authBig := []byte("1234")
	if err := manualAuth.sendAuthAsync(&authBig); !errors.Is(err, ws.ErrQueuedBytesExceeded) {
		t.Fatalf("auth frame too big err=%v", err)
	}

	// asyncCloseSession 在 worker 已退出时走非阻塞 done 分支。
	manual3 := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
	}
	q4 := newSendQueue(asyncSendQueueConfig(2, 16))
	q4.started = true
	q4.workerDone = make(chan struct{})
	close(q4.workerDone)
	manual3.sendQueue = q4
	if err := manual3.Close(); err != nil {
		t.Fatalf("manual async close after worker done err=%v", err)
	}
}

func TestAsyncSendQueueJSONAndReconnectDefaults(t *testing.T) {
	raw, err := json.Marshal(ClientConfig{SendQueue: SendQueueConfig{Enabled: true, Size: 2}})
	if err != nil {
		t.Fatalf("marshal config failed: %v", err)
	}
	if len(raw) == 0 {
		t.Fatal("empty config json")
	}
}

type asyncManualDoneContext struct {
	closed chan struct{}
}

func (c *asyncManualDoneContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *asyncManualDoneContext) Done() <-chan struct{}       { return c.closed }
func (c *asyncManualDoneContext) Err() error {
	select {
	case <-c.closed:
		return context.Canceled
	default:
		return nil
	}
}
func (c *asyncManualDoneContext) Value(any) any { return nil }

// 确定性覆盖 reconnectLoop 在终态槽位背压等待期间取消的分支（避免时序抖动导致覆盖缺口）。
func TestAsyncReconnectBackpressureCancelDeterministic(t *testing.T) {
	ctx := &asyncManualDoneContext{closed: make(chan struct{})}
	rc := &ReconnectClient{
		ctx:    ctx,
		cancel: func() {},
		conf: ReconnectConfig{
			Client:                  ClientConfig{ConnectUrl: "ws://example.invalid", NoAuth: true},
			TerminalNotifyQueueSize: 1,
			MinBackoff:              time.Millisecond,
			MaxBackoff:              time.Millisecond,
			Jitter:                  -1,
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	rc.notifyMu.Lock()
	rc.notifyTerminalInflight = 1
	rc.notifyMu.Unlock()
	closedCh := make(chan error)
	close(closedCh)
	rc.reconnectWg.Add(1)
	done := make(chan struct{})
	go func() {
		rc.reconnectLoop(closedCh)
		close(done)
	}()
	waitFor(t, 2*time.Second, func() bool {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		return rc.notifySlotWait != nil
	}, "reconnect loop did not enter terminal slot wait")
	close(ctx.closed)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect loop did not exit after cancel")
	}
	if rc.TerminalNotifyBackpressureCount() == 0 {
		t.Fatal("expected terminal backpressure to be hit")
	}
	if !rc.isStopped() {
		t.Fatal("reconnect loop should stop after cancellation")
	}
}

func asyncRecvConnWithin(t *testing.T, ch <-chan *websocket.Conn, timeout time.Duration, msg string) *websocket.Conn {
	t.Helper()
	select {
	case conn := <-ch:
		return conn
	case <-time.After(timeout):
		t.Fatal(msg)
		return nil
	}
}

func asyncRecvUntilType(t *testing.T, ch <-chan asyncRecvFrame, want ws.ClientMessageType, timeout time.Duration) asyncRecvFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case f := <-ch:
			typ := asyncFrameType(f.data)
			switch typ {
			case want:
				return f
			case ws.HEARTBEAT, ws.AUTH:
				continue
			default:
				t.Fatalf("unexpected frame type=%v before type=%v", typ, want)
			}
		case <-timer.C:
			t.Fatalf("frame type=%v not received", want)
			return asyncRecvFrame{}
		}
	}
}

func TestReconnectAsyncQueueReadyBeforeCurrentVisible(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	eventCh := make(chan string, 8)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      ts.wsURL,
			HeartbeatTime:   15 * time.Millisecond,
			ProtocolVersion: "v1",
			SendQueue:       asyncSendQueueConfig(16, 8192),
			Logger:          newBenchLogging(),
		},
		AuthData:       []byte("auth-reconnect"),
		MinBackoff:     time.Millisecond,
		MaxBackoff:     time.Millisecond,
		Jitter:         -1,
		MaxRetries:     20,
		StableDuration: time.Hour,
		Logger:         newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient failed: %v", err)
	}
	rc.On("evt", func(data *[]byte) error {
		if data != nil {
			eventCh <- string(*data)
		}
		return nil
	})
	onBinaryCh := make(chan uint32, 8)
	rc.SetOnBinaryMessage(func(messageType uint32, _ *ClientConnect, _ *[]byte) error {
		onBinaryCh <- messageType
		return nil
	})
	if err := rc.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	initialServerConn := asyncRecvConnWithin(t, ts.newConn, 2*time.Second, "initial server conn not ready")
	cur := rc.Current()
	if cur == nil || cur.sendQueue == nil {
		t.Fatal("current async client missing queue")
	}
	cur.sendQueue.mu.Lock()
	ready := cur.sendQueue.started && cur.sendQueue.workerDone != nil
	cur.sendQueue.mu.Unlock()
	if !ready {
		t.Fatal("async send worker must be started before current becomes visible")
	}
	first := asyncRecvFrameWithin(t, recv, 2*time.Second, "initial auth not received")
	if asyncFrameType(first.data) != ws.AUTH {
		t.Fatalf("initial frame type=%v want AUTH", asyncFrameType(first.data))
	}
	initPayload := []byte("initial")
	if err := rc.SendBytes(&initPayload); err != nil {
		t.Fatalf("initial rc.SendBytes failed: %v", err)
	}
	if err := cur.SendBytes(&initPayload); err != nil {
		t.Fatalf("initial current.SendBytes failed: %v", err)
	}
	if frames, err := asyncBusinessFrames(recv, 2, 2*time.Second); err != nil || string(frames[0]) != "initial" || string(frames[1]) != "initial" {
		t.Fatalf("initial sends not received: %v err=%v", frames, err)
	}

	serverConn := initialServerConn
	for round := 0; round < 3; round++ {
		old := cur
		// 并发等待 current 变化后立即发送，重复验证不存在 setCurrent->Listen 未启动窗口。
		const concurrentSenders = 2
		errCh := make(chan error, concurrentSenders)
		for i := 0; i < concurrentSenders; i++ {
			go func(idx int) {
				deadline := time.Now().Add(3 * time.Second)
				var target *ClientConnect
				for {
					n := rc.Current()
					if n != nil && n != old {
						target = n
						break
					}
					if time.Now().After(deadline) {
						errCh <- errors.New("current was not republished")
						return
					}
					runtime.Gosched()
				}
				payload := []byte(fmt.Sprintf("conc-%d-%d", round, idx))
				errCh <- target.SendBytes(&payload)
			}(i)
		}
		_ = serverConn.Close()
		waitFor(t, 3*time.Second, func() bool {
			n := rc.Current()
			return n != nil && n != old
		}, "reconnect did not republish current")
		newCur := rc.Current()
		newServerConn := asyncRecvConnWithin(t, ts.newConn, 2*time.Second, "new server conn not ready")
		// 发布 current 后立即发送（不等待 Listen/OnReconnect），不得返回 ErrReconnectNotConnected。
		immPayload := []byte(fmt.Sprintf("imm-%d", round))
		if err := rc.SendBytes(&immPayload); err != nil {
			t.Fatalf("round %d immediate rc.SendBytes err=%v (ErrReconnectNotConnected=%v)", round, err, errors.Is(err, ErrReconnectNotConnected))
		}
		if err := newCur.SendBytes(&immPayload); err != nil {
			t.Fatalf("round %d immediate current.SendBytes err=%v", round, err)
		}
		for i := 0; i < concurrentSenders; i++ {
			if err := <-errCh; err != nil {
				t.Fatalf("round %d concurrent immediate send err=%v", round, err)
			}
		}
		// 新连接首帧仍必须是 AUTH；业务帧随后到达，顺序不因提前启动 worker 而破坏。
		authFrame := asyncRecvUntilType(t, recv, ws.AUTH, 2*time.Second)
		if asyncFrameType(authFrame.data) != ws.AUTH {
			t.Fatalf("round %d missing auth", round)
		}
		// 新会话事件：即使事件在 Listen 完成前到达也应完整接收（动态代理绑定已就绪）。
		evRaw, err := json.Marshal(ws.EventMessage{EventName: "evt", Data: []byte(fmt.Sprintf("ev-%d", round))})
		if err != nil {
			t.Fatalf("marshal event failed: %v", err)
		}
		evFrame, err := ws.NewSendMessage(ws.SYS_MESSAGE, &evRaw)
		if err != nil {
			t.Fatalf("NewSendMessage failed: %v", err)
		}
		if err := newServerConn.WriteMessage(websocket.BinaryMessage, *evFrame.Message); err != nil {
			t.Fatalf("write event failed: %v", err)
		}
		select {
		case got := <-eventCh:
			if got != fmt.Sprintf("ev-%d", round) {
				t.Fatalf("round %d event=%q", round, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d event lost", round)
		}
		// 业务帧：1 条 rc + 1 条 current + concurrentSenders 条并发发送。
		wantBusiness := concurrentSenders + 2
		frames, err := asyncBusinessFrames(recv, wantBusiness, 2*time.Second)
		if err != nil {
			t.Fatalf("round %d business frames missing: %v", round, err)
		}
		gotCounts := map[string]int{}
		for _, f := range frames {
			gotCounts[string(f)]++
		}
		if gotCounts[fmt.Sprintf("imm-%d", round)] != 2 {
			t.Fatalf("round %d immediate frames=%v", round, gotCounts)
		}
		for i := 0; i < concurrentSenders; i++ {
			if gotCounts[fmt.Sprintf("conc-%d-%d", round, i)] != 1 {
				t.Fatalf("round %d concurrent frames=%v", round, gotCounts)
			}
		}
		// 异步心跳在重连后的新会话继续由 worker 正常写出。
		asyncRecvUntilType(t, recv, ws.HEARTBEAT, 2*time.Second)
		// 二进制回调在重连新会话上仍可用。
		binRaw := make([]byte, 4+2)
		binary.BigEndian.PutUint32(binRaw[:4], uint32(connectBinaryType))
		copy(binRaw[4:], "hi")
		if err := newServerConn.WriteMessage(websocket.BinaryMessage, binRaw); err != nil {
			t.Fatalf("write binary failed: %v", err)
		}
		select {
		case mt := <-onBinaryCh:
			if mt != uint32(connectBinaryType) {
				t.Fatalf("round %d binary type=%d", round, mt)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d binary callback missing", round)
		}
		cur = newCur
		serverConn = newServerConn
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("rc.Close failed: %v", err)
	}
}

func TestPrepareAsyncSendBranches(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.prepareAsyncSend()
	(&ClientConnect{}).prepareAsyncSend()

	syncClient := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	syncClient.prepareAsyncSend()

	closedStatus := &ClientConnect{status: ws.CLOSED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	qClosed := newSendQueue(asyncSendQueueConfig(2, 16))
	closedStatus.sendQueue = qClosed
	closedStatus.prepareAsyncSend()
	qClosed.mu.Lock()
	closedStarted := qClosed.started
	qClosed.mu.Unlock()
	if closedStarted {
		t.Fatal("closed status must not start async worker")
	}

	c := &ClientConnect{status: ws.CONNECTED, rwMutex: new(sync.RWMutex), closed: make(chan struct{})}
	q := newSendQueue(asyncSendQueueConfig(2, 16))
	c.sendQueue = q
	c.prepareAsyncSend()
	c.prepareAsyncSend()
	q.mu.Lock()
	started := q.started && q.workerDone != nil
	q.mu.Unlock()
	if !started {
		t.Fatal("prepareAsyncSend did not start worker")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("manual async close failed: %v", err)
	}
	c.prepareAsyncSend()
	if !q.closing {
		t.Fatal("closed session should reject prepare")
	}
}
