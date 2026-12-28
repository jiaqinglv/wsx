package connect

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestClientServerStopBoundedConcurrentAndConfig(t *testing.T) {
	if got := (&WebSocketClientServer{}).clientCloseConcurrency(); got != defaultClientCloseConcurrency {
		t.Fatalf("default close concurrency = %d, want %d", got, defaultClientCloseConcurrency)
	}
	if got := (&WebSocketClientServer{CloseConcurrency: 3}).clientCloseConcurrency(); got != 3 {
		t.Fatalf("custom close concurrency = %d, want 3", got)
	}
	if (&WebSocketClientServer{}).isCloseWorker(0) {
		t.Fatal("gid 0 must not be treated as close worker")
	}

	const clientCount = 8
	allStarted := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var started atomic.Int32
	var calls [clientCount]atomic.Int32
	clients := make([]*ClientConnect, clientCount)
	for i := range clients {
		idx := i
		clients[idx] = &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				calls[idx].Add(1)
				if started.Add(1) == clientCount {
					close(allStarted)
				}
				select {
				case <-allStarted:
					return nil
				case <-release:
					return errors.New("stop closed clients serially")
				}
			},
		}
	}
	// CloseConcurrency 大于客户端数量时按客户端数量创建 worker。
	s := &WebSocketClientServer{
		Clients:          clients,
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 100,
		CloseTimeout:     2 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("concurrent Stop failed: %v", err)
	}
	for i := range clients {
		if calls[i].Load() != 1 {
			t.Fatalf("client %d OnClose calls = %d, want 1", i, calls[i].Load())
		}
	}
	s.RWMutex.RLock()
	n := len(s.Clients)
	s.RWMutex.RUnlock()
	if n != 0 {
		t.Fatalf("Clients not cleared, len=%d", n)
	}
	s.mu.Lock()
	idxNil := s.clientIdx == nil
	s.mu.Unlock()
	if !idxNil {
		t.Fatal("client index should be cleared after Stop")
	}
}

func TestClientServerStopConcurrentTimeoutErrorsRetry(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	errQuick := errors.New("quick close error")
	errBlock1 := errors.New("blocked close error 1")
	errBlock2 := errors.New("blocked close error 2")
	var blockCalls atomic.Int32

	quickErr := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		OnClose:   func(int64, string) error { return errQuick },
	}
	okClient := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
	}
	blocked := func(err error) *ClientConnect {
		return &ClientConnect{
			status:    ws.CONNECTED,
			rwMutex:   new(sync.RWMutex),
			sendMutex: new(sync.Mutex),
			closed:    make(chan struct{}),
			OnClose: func(int64, string) error {
				blockCalls.Add(1)
				entered <- struct{}{}
				<-release
				return err
			},
		}
	}
	block1 := blocked(errBlock1)
	block2 := blocked(errBlock2)
	clients := []*ClientConnect{quickErr, okClient, block1, block2}
	s := &WebSocketClientServer{
		Clients:          clients,
		RWMutex:          new(sync.RWMutex),
		CloseConcurrency: 2,
		CloseTimeout:     30 * time.Millisecond,
	}

	firstErr := make(chan error, 1)
	go func() { firstErr <- s.Stop(context.Background()) }()
	select {
	case err := <-firstErr:
		if !errors.Is(err, ws.ErrCloseTimeout) || !errors.Is(err, errQuick) {
			t.Fatalf("first Stop err = %v, want ErrCloseTimeout and quick error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first Stop did not time out")
	}
	if blockCalls.Load() != 2 {
		t.Fatalf("blocked OnClose calls = %d, want 2", blockCalls.Load())
	}
	// 两个超时客户端保留在跟踪列表中等待后续重试。
	s.RWMutex.RLock()
	tracked := len(s.Clients)
	s.RWMutex.RUnlock()
	if tracked != 2 {
		t.Fatalf("tracked clients after timeout = %d, want 2", tracked)
	}
	close(release)
	waitFor(t, time.Second, func() bool {
		return block1.closeComplete() && block2.closeComplete()
	}, "blocked clients did not finish closing")
	retryErr := s.Stop(context.Background())
	if !errors.Is(retryErr, errQuick) || !errors.Is(retryErr, errBlock1) || !errors.Is(retryErr, errBlock2) {
		t.Fatalf("retry Stop err = %v, want all aggregated errors", retryErr)
	}
	if blockCalls.Load() != 2 {
		t.Fatalf("retry Stop re-invoked OnClose, calls = %d", blockCalls.Load())
	}
	if err := s.Stop(context.Background()); !errors.Is(err, errBlock1) || !errors.Is(err, errBlock2) {
		t.Fatalf("repeated Stop err = %v, want stored errors", err)
	}
}

func TestClientServerClientIndexRemoveBranches(t *testing.T) {
	empty := &WebSocketClientServer{clientIdx: map[*ClientConnect]int{connectCovManualClient(): 0}}
	empty.rebuildClientIndexLocked()
	if empty.clientIdx != nil {
		t.Fatal("rebuild on empty Clients should clear index")
	}

	c1 := connectCovManualClient()
	c2 := connectCovManualClient()
	c3 := connectCovManualClient()
	cMissing := connectCovManualClient()
	s := &WebSocketClientServer{
		Clients: []*ClientConnect{nil, c1, c2, c3},
		RWMutex: new(sync.RWMutex),
	}

	// 索引缺失时重建后仍找不到目标，直接返回。
	s.removeClient(cMissing)
	s.RWMutex.RLock()
	if len(s.Clients) != 4 {
		s.RWMutex.RUnlock()
		t.Fatalf("missing remove changed len=%d", len(s.Clients))
	}
	s.RWMutex.RUnlock()

	// swap-remove 中间项并同步被移动元素索引。
	s.removeClient(c1)
	s.RWMutex.RLock()
	if len(s.Clients) != 3 || s.Clients[0] != nil || s.Clients[1] != c3 || s.Clients[2] != c2 {
		s.RWMutex.RUnlock()
		t.Fatalf("after remove c1: %#v", s.Clients)
	}
	s.RWMutex.RUnlock()

	// 外部直接修改 Clients 使索引失效，removeClient 需检测并重建。
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{c2}
	s.RWMutex.Unlock()
	s.removeClient(c2)
	s.RWMutex.RLock()
	n := len(s.Clients)
	s.RWMutex.RUnlock()
	if n != 0 {
		t.Fatalf("stale index remove len=%d", n)
	}

	// 移除唯一条目后清理底层切片与索引。
	only := connectCovManualClient()
	s.RWMutex.Lock()
	s.Clients = []*ClientConnect{only}
	s.RWMutex.Unlock()
	s.removeClient(only)
	s.mu.Lock()
	clientsNil := s.Clients == nil && s.clientIdx == nil
	s.mu.Unlock()
	if !clientsNil {
		t.Fatal("last remove should clear Clients and index")
	}
}

func TestSendDataAndHeartbeatFrameEncoding(t *testing.T) {
	wsURL, cleanup := newBenchWSServer(t)
	defer cleanup()
	c := newBenchClient(t, wsURL)
	defer c.Close()

	payload := map[string]string{"hello": "world"}
	if err := c.SendData(connectBinaryType, payload); err != nil {
		t.Fatalf("SendData failed: %v", err)
	}
	heartbeat := c.heartbeatFrame()
	if err := c.writeMessage(websocket.BinaryMessage, heartbeat); err != nil {
		t.Fatalf("heartbeat frame write failed: %v", err)
	}
	// 校验固定心跳帧与 ws.NewSendMessage 生成格式一致。
	m, err := ws.NewSendMessage(ws.HEARTBEAT, &[]byte{20})
	if err != nil {
		t.Fatalf("NewSendMessage: %v", err)
	}
	if string(heartbeat) != string(*m.Message) {
		t.Fatalf("heartbeatFrame=%v, want %v", heartbeat, *m.Message)
	}
	if binary.BigEndian.Uint32(heartbeat[:4]) != uint32(ws.HEARTBEAT) || heartbeat[4] != 20 {
		t.Fatalf("unexpected heartbeat frame bytes: %v", heartbeat)
	}
}

func TestReconnectNotifyDrainMultipleAndAuthPayloadReuse(t *testing.T) {
	rc := &ReconnectClient{}
	var calls atomic.Int32
	rc.notifyMu.Lock()
	rc.pushNormalLocked(notifyItem{fn: func() { calls.Add(1) }})
	if ok, _ := rc.tryAcquireTerminalSlotLocked(); !ok {
		t.Fatal("acquire terminal slot failed")
	}
	rc.pushTerminalLocked(notifyItem{fn: func() { calls.Add(1) }})
	rc.notifyMu.Unlock()
	rc.drainNotify()
	if calls.Load() != 2 {
		t.Fatalf("drain multiple calls = %d, want 2", calls.Load())
	}
	rc.notifyMu.Lock()
	normalLen := rc.notifyNormalCount
	terminalLen := rc.notifyTerminalCount
	inflight := rc.notifyTerminalInflight
	rc.notifyMu.Unlock()
	if normalLen != 0 || terminalLen != 0 || inflight != 0 {
		t.Fatalf("notify queues not empty: normal=%d terminal=%d inflight=%d", normalLen, terminalLen, inflight)
	}

	authRC := &ReconnectClient{conf: ReconnectConfig{AuthData: []byte("auth")}}
	got, err := authRC.authPayload()
	if err != nil {
		t.Fatalf("authPayload err = %v", err)
	}
	if string(got) != "auth" {
		t.Fatalf("authPayload = %q", got)
	}
	noAuth := &ReconnectClient{}
	if got, err := noAuth.authPayload(); err != nil || got != nil {
		t.Fatalf("empty authPayload = %q, %v", got, err)
	}
}
