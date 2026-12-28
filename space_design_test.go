package ws

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func spaceDesignNewWSPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	serverCh := make(chan *websocket.Conn, 1)
	release := make(chan struct{})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverCh <- conn
		<-release
	}))

	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	clientConn, _, err := dialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if err != nil {
		close(release)
		ts.Close()
		t.Fatalf("dial websocket pair: %v", err)
	}

	var serverConn *websocket.Conn
	select {
	case serverConn = <-serverCh:
	case <-time.After(2 * time.Second):
		_ = clientConn.Close()
		close(release)
		ts.Close()
		t.Fatal("timed out waiting for server websocket connection")
	}

	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() {
			close(release)
			_ = serverConn.Close()
			_ = clientConn.Close()
			ts.Close()
		})
	})
	return clientConn, serverConn
}

func spaceDesignReadMessage(t *testing.T, conn *websocket.Conn) (int, []byte) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	mt, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read websocket message: %v", err)
	}
	return mt, data
}

func TestSpaceDesignDeletedLifecycle(t *testing.T) {
	var nilSpace *Space
	nilSpace.markDeleted()
	if nilSpace.isDeleted() {
		t.Fatal("nil space isDeleted should be false")
	}
	nilSpace.clearFatherIf(nil)
	nilSpace.deleteClientOnly(1)
	if err := nilSpace.DeleteClient(1); err != nil {
		t.Fatalf("nil space DeleteClient: %v", err)
	}

	s, err := NewSpace("lifecycle", nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.isDeleted() {
		t.Fatal("new space should not be deleted")
	}
	c := NewWebSocketClient(1, "c", "/", PC_WEB, nil, nil)
	if err := s.Join(c); err != nil {
		t.Fatalf("Join before delete: %v", err)
	}

	s.markDeleted()
	if !s.isDeleted() {
		t.Fatal("space should be deleted after markDeleted")
	}
	c2 := NewWebSocketClient(2, "c2", "/", PC_WEB, nil, nil)
	if err := s.Join(c2); err == nil {
		t.Fatal("Join on deleted space should fail")
	}
	if c2.GetSpace("lifecycle") != nil {
		t.Fatal("Join on deleted space must not write client state")
	}
	if _, ok := s.getClient(2); ok {
		t.Fatal("Join on deleted space must not write space state")
	}
}

func TestSpaceDesignJoinAuthOutsideLocksAndDuplicate(t *testing.T) {
	s, err := NewSpace("locked", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := NewWebSocketClient(10, "c", "/", PC_WEB, nil, nil)
	s.SetSpaceAuth(func(client *Client) bool {
		// 若 Join 持锁调用回调，这里会死锁
		client.rwMutex.Lock()
		client.rwMutex.Unlock()
		s.spaceMutex.RLock()
		s.spaceMutex.RUnlock()
		// 认证阶段不应写入任何状态
		if client.GetSpace(s.GetName()) != nil {
			t.Error("client state written before auth callback returns")
		}
		if _, ok := s.getClient(client.ID); ok {
			t.Error("space state written before auth callback returns")
		}
		return true
	})

	done := make(chan error, 1)
	go func() { done <- s.Join(c) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Join with callback: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Join deadlocked or held locks during SpaceAuth callback")
	}
	if c.GetSpace("locked") != s {
		t.Fatal("client space not synced after Join")
	}

	if err := s.Join(c); err == nil || err.Error() != "space already joined" {
		t.Fatalf("duplicate Join err = %v, want space already joined", err)
	}
	if s.GetClients().Len() != 1 {
		t.Fatalf("duplicate Join changed client count: %d", s.GetClients().Len())
	}
}

func TestSpaceDesignJoinRejectAuthAndRollback(t *testing.T) {
	rejected, err := NewSpace("rejected", func(*Client) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	c := NewWebSocketClient(20, "c", "/", PC_WEB, nil, nil)
	c.SetAuth(true)
	if err := rejected.Join(c); err == nil {
		t.Fatal("Join should fail when SpaceAuth rejects")
	}
	if _, ok := rejected.getClient(c.ID); ok {
		t.Fatal("rejected client must not be inserted into space")
	}
	if c.GetSpace("rejected") != nil {
		t.Fatal("rejected client must not record space")
	}

	// SpaceAuth 非空时默认要求已认证。
	requireSpace, err := NewSpace("require-auth", func(*Client) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	unauth := NewWebSocketClient(23, "unauth", "/", PC_WEB, nil, nil)
	if err := requireSpace.Join(unauth); err == nil {
		t.Fatal("Join should require authenticated client when SpaceAuth is set")
	}
	if unauth.GetSpace("require-auth") != nil {
		t.Fatal("unauthenticated client must not record space")
	}

	// 认证期间客户端关闭 -> 不得写入任何一侧
	closedDuringAuth, err := NewSpace("closed-auth", func(client *Client) bool {
		client.rwMutex.Lock()
		testSetClientStatus(client, CLOSED)
		client.rwMutex.Unlock()
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	c2 := NewWebSocketClient(21, "c2", "/", PC_WEB, nil, nil)
	c2.SetAuth(true)
	if err := closedDuringAuth.Join(c2); err == nil {
		t.Fatal("Join should fail when client closes during auth")
	}
	if _, ok := closedDuringAuth.getClient(c2.ID); ok {
		t.Fatal("closed client must not be inserted into space")
	}
	if c2.GetSpace("closed-auth") != nil {
		t.Fatal("closed client must not record space")
	}

	// 认证期间 Spaces 置空 -> 不得写入空间侧
	nilSpacesDuringAuth, err := NewSpace("nil-spaces", func(client *Client) bool {
		// 白盒：持锁直接清空私有 spaces，避免 SetSpaces 重复加锁。
		client.rwMutex.Lock()
		client.spaceRefs = nil
		client.rwMutex.Unlock()
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	c3 := NewWebSocketClient(22, "c3", "/", PC_WEB, nil, nil)
	c3.SetAuth(true)
	if err := nilSpacesDuringAuth.Join(c3); err == nil {
		t.Fatal("Join should fail when client Spaces becomes nil")
	}
	if _, ok := nilSpacesDuringAuth.getClient(c3.ID); ok {
		t.Fatal("client with nil Spaces must not be inserted into space")
	}
}

func TestSpaceDesignClearFatherIf(t *testing.T) {
	parent, err := NewSpace("parent", nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewSpace("other", nil)
	if err != nil {
		t.Fatal(err)
	}
	child, err := NewSpace("child", nil)
	if err != nil {
		t.Fatal(err)
	}
	child.SetFatherSpace(parent)

	child.clearFatherIf(other)
	if child.GetFatherSpace() != parent {
		t.Fatal("clearFatherIf with non-matching parent should keep FatherSpace")
	}
	child.clearFatherIf(parent)
	if child.GetFatherSpace() != nil {
		t.Fatal("clearFatherIf with matching parent should clear FatherSpace")
	}

	// nil 接收者与并发标记不 panic / race
	var nilChild *Space
	nilChild.clearFatherIf(parent)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			child.clearFatherIf(parent)
		}()
		go func() {
			defer wg.Done()
			_ = child.isDeleted()
			child.markDeleted()
		}()
	}
	wg.Wait()
}

func TestSpaceDesignDeleteClientConcurrentWithJoinExitClose(t *testing.T) {
	s, err := NewSpace("race-space", nil)
	if err != nil {
		t.Fatal(err)
	}

	const clientCount = 16
	clients := make([]*Client, 0, clientCount)
	var wg sync.WaitGroup
	for i := 0; i < clientCount; i++ {
		id := int64(1000 + i)
		c := NewWebSocketClient(id, "race", "/", PC_WEB, nil, nil)
		clients = append(clients, c)
		wg.Add(3)
		go func() {
			defer wg.Done()
			_ = s.Join(c)
		}()
		go func() {
			defer wg.Done()
			_ = s.DeleteClient(id)
		}()
		go func() {
			defer wg.Done()
			_ = c.Close()
		}()
	}
	wg.Wait()

	// 所有 goroutine 结束后，两侧成员关系必须一致（不存在悬挂关系）。
	for _, c := range clients {
		client, spaceHas := s.getClient(c.ID)
		clientHas := c.GetSpace("race-space") == s
		if spaceHas != clientHas {
			t.Fatalf("membership mismatch for client %d: spaceHas=%v clientHas=%v", c.ID, spaceHas, clientHas)
		}
		if spaceHas && client != c {
			t.Fatalf("space holds wrong client for id %d", c.ID)
		}
	}
}

func TestSpaceDesignDeleteClientConsistency(t *testing.T) {
	s, err := NewSpace("delete-consistency", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := NewWebSocketClient(30, "c", "/", PC_WEB, nil, nil)
	if err := s.Join(c); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteClient(c.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.getClient(c.ID); ok {
		t.Fatal("DeleteClient did not remove client from space")
	}
	if c.GetSpace("delete-consistency") != nil {
		t.Fatal("DeleteClient did not remove space from client")
	}
	// 对不存在的客户端删除应安全返回 nil。
	if err := s.DeleteClient(999999); err != nil {
		t.Fatalf("DeleteClient missing: %v", err)
	}
}

func TestSpaceDesignSendAllBroadcastSharedCopy(t *testing.T) {
	s, err := NewSpace("broadcast", nil)
	if err != nil {
		t.Fatal(err)
	}
	conn1, peer1 := spaceDesignNewWSPair(t)
	conn2, peer2 := spaceDesignNewWSPair(t)
	c1 := NewWebSocketClient(41, "c1", "/", PC_WEB, conn1, nil)
	c2 := NewWebSocketClient(42, "c2", "/", PC_WEB, conn2, nil)
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	if err := s.Join(c1); err != nil {
		t.Fatal(err)
	}
	if err := s.Join(c2); err != nil {
		t.Fatal(err)
	}

	payload := []byte("broadcast-bytes")
	if errs := s.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("SendAllBytes errs = %v", errs)
	}
	// 修改原始 payload 不应影响已排队的广播副本
	payload[0] = 'X'
	for _, peer := range []*websocket.Conn{peer1, peer2} {
		mt, data := spaceDesignReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(data) != "broadcast-bytes" {
			t.Fatalf("binary broadcast = type %d data %q", mt, data)
		}
	}

	text := []byte("broadcast-text")
	if errs := s.SendAllText(0, &text); len(errs) != 0 {
		t.Fatalf("SendAllText errs = %v", errs)
	}
	text[0] = 'X'
	for _, peer := range []*websocket.Conn{peer1, peer2} {
		mt, data := spaceDesignReadMessage(t, peer)
		if mt != websocket.TextMessage || string(data) != "broadcast-text" {
			t.Fatalf("text broadcast = type %d data %q", mt, data)
		}
	}

	errs := s.SendAllBytes(0, nil)
	if len(errs) != 1 {
		t.Fatalf("SendAllBytes nil data errs = %v, want 1", errs)
	}
	for _, e := range errs {
		if !errors.Is(e, ErrInvalidMessage) {
			t.Fatalf("SendAllBytes nil data err = %v, want ErrInvalidMessage", e)
		}
	}
	errs = s.SendAllText(0, nil)
	if len(errs) != 1 {
		t.Fatalf("SendAllText nil data errs = %v, want 1", errs)
	}
	for _, e := range errs {
		if !errors.Is(e, ErrInvalidMessage) {
			t.Fatalf("SendAllText nil data err = %v, want ErrInvalidMessage", e)
		}
	}
}

func TestSpaceDesignGetClientsWithNilEntries(t *testing.T) {
	s := &Space{
		name:       "nil-safe",
		spaceMutex: new(sync.RWMutex),
	}
	testSeedSpaceMember(s, 1, nil)
	client := &Client{ID: 2}
	testSeedSpaceMember(s, 2, client)
	if arr := s.GetClientsArray(); len(arr) != 1 || arr[0] != client {
		t.Fatalf("GetClientsArray = %v, want only non-nil client", arr)
	}
	if ids := s.GetClientsId(); len(ids) != 1 || ids[0] != 2 {
		t.Fatalf("GetClientsId = %v, want [2]", ids)
	}
}
