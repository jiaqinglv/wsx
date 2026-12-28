package ws

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	wstransport "github.com/jiaqinglv/wsx/internal/transport"
)

// ==================== test helpers ====================

// supportNewWSPair creates a real websocket client/server connection pair.
func supportNewWSPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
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
			_ = serverConn.Close()
			_ = clientConn.Close()
			close(release)
			ts.Close()
		})
	})
	return clientConn, serverConn
}

// supportNewClient creates a connected ws client bound to conn and closes it on cleanup.
func supportNewClient(t *testing.T, id int64, conn *websocket.Conn) *Client {
	t.Helper()
	c := NewWebSocketClient(id, fmt.Sprintf("support-client-%d", id), "/", PC_WEB, conn, nil)
	// 既有 support/广播测试围绕 v1 原始帧与帧头断言；显式固定 v1。
	setRootClientProtocol(c, "v1", false)
	t.Cleanup(func() {
		_ = c.Close()
	})
	return c
}

func supportSetStatus(c *Client, status ClientStatus) {
	c.rwMutex.Lock()
	testSetClientStatus(c, status)
	c.rwMutex.Unlock()
}

func supportReadMessage(t *testing.T, conn *websocket.Conn) (int, []byte) {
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

// ==================== error.go ====================

func TestSupportErrorBranches(t *testing.T) {
	msgOnly := &Error{Category: ErrorCategoryConfig, Code: 2, Message: "message only"}
	if msgOnly.Error() != "message only" {
		t.Fatalf("message-only Error() = %q", msgOnly.Error())
	}

	empty := &Error{Category: ErrorCategoryConfig, Code: 3}
	if got, want := empty.Error(), "ws error (category=config, code=3)"; got != want {
		t.Fatalf("fallback Error() = %q, want %q", got, want)
	}

	wrapped := NewError(ErrorCategoryEvent, 1, "wrap", errors.New("cause"))
	if wrapped.Error() != "wrap: cause" {
		t.Fatalf("wrapped Error() = %q", wrapped.Error())
	}

	ev := NewEventError(UNKNOWN_MESSAGE_TYPE, "event-info")
	if ev.Error() != "event-info" || ev.GetInfo() != "event-info" || ev.GetType() != int32(UNKNOWN_MESSAGE_TYPE) {
		t.Fatalf("unexpected WSEventError behavior: %+v", ev)
	}

	ce := NewClientError(CLIENT_ERROR_RED_MESSAGE, "client-info")
	if ce.Error() != "client-info" || ce.GetInfo() != "client-info" || ce.GetType() != int32(CLIENT_ERROR_RED_MESSAGE) {
		t.Fatalf("unexpected ClientError behavior: %+v", ce)
	}

	se := NewSpaceError(SPACE_ERROR_SEND, "space-info")
	if se.Error() != "space-info" || se.GetInfo() != "space-info" || se.GetType() != int32(SPACE_ERROR_SEND) {
		t.Fatalf("unexpected SpaceError behavior: %+v", se)
	}
}

// ==================== message.go ====================

func TestSupportSendMessageWithObjectMarshalError(t *testing.T) {
	msg, err := NewSendMessageWithObject(covBinaryType, make(chan int))
	if err == nil || msg != nil {
		t.Fatalf("expected marshal error for channel object, got msg=%+v err=%v", msg, err)
	}
}

// ==================== router.go ====================

func TestSupportRouterCallbackError(t *testing.T) {
	r := &BinaryRouter{}
	sentinel := errors.New("handler failed")
	r.Use(42, func(c *Client, message *[]byte) error {
		return sentinel
	})
	if err := r.Emit(42, nil, nil); !errors.Is(err, sentinel) {
		t.Fatalf("Emit callback error = %v, want sentinel", err)
	}
}

// ==================== transport.go ====================

type supportOtherTransport struct{}

func (supportOtherTransport) Kind() Kind             { return Kind("other") }
func (supportOtherTransport) Endpoint() string       { return "other://endpoint" }
func (supportOtherTransport) Operation() string      { return "other-op" }
func (supportOtherTransport) RequestHeader() Header  { return wstransport.HeaderCarrier{} }
func (supportOtherTransport) ReplyHeader() Header    { return wstransport.HeaderCarrier{} }
func (supportOtherTransport) Request() *http.Request { return nil }
func (supportOtherTransport) PathTemplate() string   { return "" }

func TestSupportTransportMethodsAndOperation(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/ws/123", nil)
	tr := newTransport(
		"ws://127.0.0.1:9000",
		"original-op",
		http.Header{"X-Req": {"req-val"}},
		http.Header{"X-Rep": {"rep-val"}},
		req,
		"/ws/{id}",
	)

	if tr.Kind() != KindWebsocket {
		t.Fatalf("Kind() = %q", tr.Kind())
	}
	if tr.Endpoint() != "ws://127.0.0.1:9000" {
		t.Fatalf("Endpoint() = %q", tr.Endpoint())
	}
	if tr.Operation() != "original-op" {
		t.Fatalf("Operation() = %q", tr.Operation())
	}
	if tr.Request() != req {
		t.Fatal("Request() mismatch")
	}
	if got := tr.RequestHeader().Get("X-Req"); got != "req-val" {
		t.Fatalf("RequestHeader() X-Req = %q", got)
	}
	if got := tr.ReplyHeader().Get("X-Rep"); got != "rep-val" {
		t.Fatalf("ReplyHeader() X-Rep = %q", got)
	}
	if tr.PathTemplate() != "/ws/{id}" {
		t.Fatalf("PathTemplate() = %q", tr.PathTemplate())
	}

	// No server transport in context.
	SetOperation(context.Background(), "ignored")
	if tr.Operation() != "original-op" {
		t.Fatalf("SetOperation changed transport without context: %q", tr.Operation())
	}

	// Context contains a different transport implementation.
	otherCtx := NewServerContext(context.Background(), supportOtherTransport{})
	SetOperation(otherCtx, "ignored-other")
	if tr.Operation() != "original-op" {
		t.Fatalf("SetOperation changed transport for other transport type: %q", tr.Operation())
	}

	// Context contains *Transport.
	trCtx := NewServerContext(context.Background(), tr)
	SetOperation(trCtx, "updated-op")
	if tr.Operation() != "updated-op" {
		t.Fatalf("SetOperation did not update operation: %q", tr.Operation())
	}
}

func TestSupportHeaderCarrier(t *testing.T) {
	var zero wstransport.HeaderCarrier
	if got := zero.Get("X-Key"); got != "" {
		t.Fatalf("nil header Get = %q", got)
	}
	zero.Set("X-Key", "v") // must be a no-op
	zero.Add("X-Key", "v") // must be a no-op
	if keys := zero.Keys(); len(keys) != 0 {
		t.Fatalf("nil header Keys = %v", keys)
	}
	if values := zero.Values("X-Key"); values != nil {
		t.Fatalf("nil header Values = %v, want nil", values)
	}

	emptyHeader := wstransport.NewHeaderCarrier(nil)
	if got := emptyHeader.Get("X-Key"); got != "" {
		t.Fatalf("empty header Get = %q", got)
	}
	emptyHeader.Set("X-Key", "one")
	emptyHeader.Add("X-Key", "two")
	if got := emptyHeader.Get("X-Key"); got != "one" {
		t.Fatalf("empty header Get after Set/Add = %q", got)
	}
	if values := emptyHeader.Values("X-Key"); len(values) != 2 || values[0] != "one" || values[1] != "two" {
		t.Fatalf("empty header Values = %v", values)
	}
	if keys := emptyHeader.Keys(); len(keys) != 1 || keys[0] != "X-Key" {
		t.Fatalf("empty header Keys = %v", keys)
	}

	populated := wstransport.NewHeaderCarrier(http.Header{
		"A": {"a1", "a2"},
		"B": {"b1"},
	})
	if got := populated.Get("A"); got != "a1" {
		t.Fatalf("populated Get = %q", got)
	}
	if values := populated.Values("A"); len(values) != 2 || values[0] != "a1" || values[1] != "a2" {
		t.Fatalf("populated Values = %v", values)
	}
	keys := populated.Keys()
	if len(keys) != 2 {
		t.Fatalf("populated Keys = %v", keys)
	}
	keySet := map[string]bool{}
	for _, k := range keys {
		keySet[k] = true
	}
	if !keySet["A"] || !keySet["B"] {
		t.Fatalf("populated Keys missing entries: %v", keys)
	}
}

// ==================== space.go ====================

func TestSupportSpaceNewAndJoinBranches(t *testing.T) {
	if s, err := NewSpace("", nil); err == nil || s != nil {
		t.Fatalf("NewSpace empty name should fail: s=%v err=%v", s, err)
	}

	okClient := supportNewClient(t, 100, nil)

	// Join nil receiver/argument validation.
	var nilSpace *Space
	if err := nilSpace.Join(okClient); err == nil {
		t.Fatal("Join nil space should fail")
	}
	joinSpace, err := NewSpace("join-only", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := joinSpace.Join(nil); err == nil {
		t.Fatal("Join nil client should fail")
	}

	// Join initializes a nil Clients map; duplicate Join rejected.
	rawSpace := &Space{name: "raw", spaceMutex: new(sync.RWMutex)}
	rawClient := supportNewClient(t, 55, nil)
	if err := rawSpace.Join(rawClient); err != nil {
		t.Fatalf("Join initialize clients: %v", err)
	}
	if _, ok := rawSpace.GetClients().Get(55); !ok {
		t.Fatal("Join did not insert client")
	}
	if _, ok := rawClient.GetSpaces().Get("raw"); !ok {
		t.Fatal("Join did not sync client space map")
	}
	if err := rawSpace.Join(rawClient); err == nil {
		t.Fatal("duplicate Join should error")
	}
	if rawSpace.GetClients().Len() != 1 {
		t.Fatalf("duplicate Join inserted extra entry: len=%d", rawSpace.GetClients().Len())
	}

	// Join nil receiver/client/closed client.
	if err := joinSpace.Join(nil); err == nil {
		t.Fatal("Join nil client should fail")
	}
	closedClient := supportNewClient(t, 101, nil)
	supportSetStatus(closedClient, CLOSED)
	if err := joinSpace.Join(closedClient); err == nil {
		t.Fatal("Join closed client should fail")
	}

	// SpaceAuth rejection.
	rejectSpace, err := NewSpace("reject", func(c *Client) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	rejectClient := supportNewClient(t, 102, nil)
	rejectClient.SetAuth(true)
	if err := rejectSpace.Join(rejectClient); err == nil {
		t.Fatal("Join should fail when SpaceAuth rejects")
	}
	if _, ok := rejectSpace.getClient(102); ok {
		t.Fatal("rejected client should not be inserted")
	}

	// Client closes during authentication -> post-join rollback.
	raceClosedSpace, err := NewSpace("race-closed", func(c *Client) bool {
		supportSetStatus(c, CLOSED)
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	raceClosedClient := supportNewClient(t, 103, nil)
	raceClosedClient.SetAuth(true)
	if err := raceClosedSpace.Join(raceClosedClient); err == nil {
		t.Fatal("Join should fail when client closes during auth")
	}
	if _, ok := raceClosedSpace.getClient(103); ok {
		t.Fatal("closed client should have been rolled back")
	}

	// Client Spaces becomes nil during authentication -> post-join rollback.
	raceSpacesSpace, err := NewSpace("race-spaces", func(c *Client) bool {
		// 白盒：持有 RWMutex 直接清空私有 spaces，避免 SetSpaces 重复加锁。
		c.rwMutex.Lock()
		c.spaceRefs = nil
		c.rwMutex.Unlock()
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	raceSpacesClient := supportNewClient(t, 104, nil)
	raceSpacesClient.SetAuth(true)
	if err := raceSpacesSpace.Join(raceSpacesClient); err == nil {
		t.Fatal("Join should fail when client Spaces becomes nil")
	}
	if _, ok := raceSpacesSpace.getClient(104); ok {
		t.Fatal("client with nil Spaces should have been rolled back")
	}

	// SpaceAuth success + duplicate join.
	authSpace, err := NewSpace("auth-ok", func(c *Client) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	authClient := supportNewClient(t, 105, nil)
	authClient.SetAuth(true)
	if err := authSpace.Join(authClient); err != nil {
		t.Fatalf("Join auth success: %v", err)
	}
	if authClient.GetSpace("auth-ok") != authSpace {
		t.Fatal("client space not synced after Join")
	}
	if err := authSpace.Join(authClient); err == nil {
		t.Fatal("duplicate Join should return error")
	}
	if authSpace.GetClients().Len() != 1 {
		t.Fatalf("duplicate Join changed client count: %d", authSpace.GetClients().Len())
	}
}

func TestSupportSpaceSnapshotDeleteNilBranches(t *testing.T) {
	var nilSpace *Space
	if got := nilSpace.snapshotClients(); got != nil {
		t.Fatalf("nil space snapshotClients = %v", got)
	}
	if got := (&Space{}).snapshotClients(); got != nil {
		t.Fatalf("nil clients snapshotClients = %v", got)
	}

	if c, ok := nilSpace.getClient(1); c != nil || ok {
		t.Fatalf("nil space getClient = %v, %v", c, ok)
	}
	if c, ok := (&Space{}).getClient(1); c != nil || ok {
		t.Fatalf("nil clients getClient = %v, %v", c, ok)
	}

	if got := nilSpace.GetClientsArray(); got != nil {
		t.Fatalf("nil space GetClientsArray = %v", got)
	}
	if got := (&Space{}).GetClientsArray(); got != nil {
		t.Fatalf("nil clients GetClientsArray = %v", got)
	}
	if c, err := nilSpace.GetClient(1); c != nil || err != nil {
		t.Fatalf("nil space GetClient = %v, %v", c, err)
	}
	if c, err := (&Space{}).GetClient(1); c != nil || err != nil {
		t.Fatalf("nil clients GetClient = %v, %v", c, err)
	}

	if err := nilSpace.DeleteClient(1); err != nil {
		t.Fatalf("nil space DeleteClient: %v", err)
	}
	if err := (&Space{}).DeleteClient(1); err != nil {
		t.Fatalf("nil clients DeleteClient: %v", err)
	}

	nilSpace.deleteClientOnly(1)
	(&Space{}).deleteClientOnly(1)
	noMutex := &Space{name: "no-mutex", spaceMutex: new(sync.RWMutex)}
	testSeedSpaceMember(noMutex, 1, &Client{ID: 1})
	noMutex.deleteClientOnly(1)
	if _, ok := noMutex.GetClients().Get(1); ok {
		t.Fatal("deleteClientOnly with nil mutex did not delete client")
	}

	empty, err := NewSpace("empty-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := empty.snapshotClients(); got == nil || len(got) != 0 {
		t.Fatalf("empty space snapshotClients = %v", got)
	}

	arrSpace, err := NewSpace("array-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	arrClient := &Client{ID: 77}
	testSeedSpaceMember(arrSpace, 77, arrClient)
	if arr := arrSpace.GetClientsArray(); len(arr) != 1 || arr[0] != arrClient {
		t.Fatalf("GetClientsArray = %v", arr)
	}
	if ids := arrSpace.GetClientsId(); len(ids) != 1 || ids[0] != 77 {
		t.Fatalf("GetClientsId = %v", ids)
	}
	if c, err := arrSpace.GetClient(77); err != nil || c != arrClient {
		t.Fatalf("GetClient existing = %v, %v", c, err)
	}
	if c, err := arrSpace.GetClient(999); err != nil || c != nil {
		t.Fatalf("GetClient missing = %v, %v", c, err)
	}

	delSpace, err := NewSpace("delete-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	delClient := &Client{
		ID:        88,
		rwMutex:   new(sync.RWMutex),
		spaceRefs: NewMap[string, *Space](),
	}
	testSetClientSpaceRef(delClient, "delete-space", delSpace)
	testSeedSpaceMember(delSpace, 88, delClient)
	if err := delSpace.DeleteClient(88); err != nil {
		t.Fatalf("DeleteClient existing: %v", err)
	}
	if _, ok := delClient.GetSpaces().Get("delete-space"); ok {
		t.Fatal("DeleteClient did not remove client-side space")
	}
	if _, ok := delSpace.GetClients().Get(88); ok {
		t.Fatal("DeleteClient did not remove space-side client")
	}
}

func TestSupportSpaceSendAllBranches(t *testing.T) {
	payload := []byte("value")

	// Empty/nil space short-circuits.
	var nilSpace *Space
	if errs := nilSpace.SendAll(1, covBinaryType, map[string]string{"a": "b"}); errs != nil {
		t.Fatalf("nil space SendAll = %v", errs)
	}
	empty, err := NewSpace("sendall-empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	if errs := empty.SendAll(1, covBinaryType, "data"); errs != nil {
		t.Fatalf("empty SendAll = %v", errs)
	}
	if errs := empty.SendAllBytes(1, &payload); errs != nil {
		t.Fatalf("empty SendAllBytes = %v", errs)
	}
	if errs := empty.SendAllText(1, &payload); errs != nil {
		t.Fatalf("empty SendAllText = %v", errs)
	}

	// JSON marshal error.
	marshalSpace, err := NewSpace("sendall-marshal", nil)
	if err != nil {
		t.Fatal(err)
	}
	testSeedSpaceMember(marshalSpace, 1, &Client{ID: 1})
	errs := marshalSpace.SendAll(99, covBinaryType, make(chan int))
	if len(errs) != 1 || errs[0] == nil {
		t.Fatalf("SendAll marshal error = %v", errs)
	}

	// NewSendMessage error via internal marshal seam returning empty payload.
	newMsgSpace, err := NewSpace("sendall-newmsg", nil)
	if err != nil {
		t.Fatal(err)
	}
	testSeedSpaceMember(newMsgSpace, 1, &Client{ID: 1})
	newMsgSpace.spaceMutex.Lock()
	newMsgSpace.jsonMarshal = func(any) ([]byte, error) { return []byte{}, nil }
	newMsgSpace.spaceMutex.Unlock()
	errs = newMsgSpace.SendAll(99, covBinaryType, "ignored")
	if len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAll NewSendMessage error = %v", errs)
	}

	// SendAll: self excluded, closed skipped, error collected, success delivered.
	clientConn, peerConn := supportNewWSPair(t)
	good := supportNewClient(t, 12, clientConn)
	sender := &Client{ID: 11}
	closedDummy := &Client{ID: 13, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	badClient := supportNewClient(t, 14, nil) // connected but no connection
	sendAllSpace, err := NewSpace("sendall-active", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cl := range []*Client{sender, good, closedDummy, badClient} {
		testSeedSpaceMember(sendAllSpace, cl.ID, cl)
	}
	errs = sendAllSpace.SendAll(11, covBinaryType, map[string]string{"k": "v"})
	if len(errs) != 1 || !errors.Is(errs[0], ErrClientClosed) {
		t.Fatalf("SendAll active errors = %v, want one ErrClientClosed", errs)
	}
	mt, data := supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage {
		t.Fatalf("SendAll message type = %d, want binary", mt)
	}
	parsed, err := NewClientMessage(&data)
	if err != nil {
		t.Fatalf("SendAll parse frame: %v", err)
	}
	if parsed.Type != covBinaryType || string(*parsed.Data) != `{"k":"v"}` {
		t.Fatalf("SendAll frame = type %d data %q", parsed.Type, *parsed.Data)
	}
}

func TestSupportSpaceSendAllBytesAndTextBranches(t *testing.T) {
	// SendAllBytes active branches.
	clientConn, peerConn := supportNewWSPair(t)
	good := supportNewClient(t, 22, clientConn)
	sender := &Client{ID: 21}
	closedDummy := &Client{ID: 23, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSEING, false, false, "")}
	badClient := supportNewClient(t, 24, nil)
	spaceBytes, err := NewSpace("sendall-bytes", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cl := range []*Client{sender, good, closedDummy, badClient} {
		testSeedSpaceMember(spaceBytes, cl.ID, cl)
	}
	payload := []byte("bytes-data")
	errs := spaceBytes.SendAllBytes(21, &payload)
	if len(errs) != 1 || !errors.Is(errs[0], ErrClientClosed) {
		t.Fatalf("SendAllBytes errs = %v", errs)
	}
	mt, data := supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage || string(data) != "bytes-data" {
		t.Fatalf("SendAllBytes frame = type %d data %q", mt, data)
	}
	errs = spaceBytes.SendAllBytes(21, nil)
	if len(errs) != 1 {
		t.Fatalf("SendAllBytes nil data errs = %v, want 1", errs)
	}
	for _, e := range errs {
		if !errors.Is(e, ErrInvalidMessage) {
			t.Fatalf("SendAllBytes nil data err = %v, want ErrInvalidMessage", e)
		}
	}

	// SendAllText active branches.
	clientConn2, peerConn2 := supportNewWSPair(t)
	goodText := supportNewClient(t, 32, clientConn2)
	senderText := &Client{ID: 31}
	closedText := &Client{ID: 33, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	badText := supportNewClient(t, 34, nil)
	spaceText, err := NewSpace("sendall-text", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cl := range []*Client{senderText, goodText, closedText, badText} {
		testSeedSpaceMember(spaceText, cl.ID, cl)
	}
	textPayload := []byte("text-data")
	errs = spaceText.SendAllText(31, &textPayload)
	if len(errs) != 1 || !errors.Is(errs[0], ErrClientClosed) {
		t.Fatalf("SendAllText errs = %v", errs)
	}
	mt, data = supportReadMessage(t, peerConn2)
	if mt != websocket.TextMessage || string(data) != "text-data" {
		t.Fatalf("SendAllText frame = type %d data %q", mt, data)
	}
	errs = spaceText.SendAllText(31, nil)
	if len(errs) != 1 {
		t.Fatalf("SendAllText nil data errs = %v, want 1", errs)
	}
	for _, e := range errs {
		if !errors.Is(e, ErrInvalidMessage) {
			t.Fatalf("SendAllText nil data err = %v, want ErrInvalidMessage", e)
		}
	}
}

func TestSupportSpaceSendPointToPoint(t *testing.T) {
	space, err := NewSpace("point", nil)
	if err != nil {
		t.Fatal(err)
	}

	// id 1: nil client entry
	testSeedSpaceMember(space, 1, nil)
	// id 2: closed
	closed := &Client{ID: 2, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	setRootClientProtocol(closed, "v1", false)
	testSeedSpaceMember(space, 2, closed)
	// id 3: closing
	closing := &Client{ID: 3, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSEING, false, false, "")}
	setRootClientProtocol(closing, "v1", false)
	testSeedSpaceMember(space, 3, closing)
	// id 4: not connected
	notConn := &Client{ID: 4, rwMutex: new(sync.RWMutex), connState: testClientConnState(NO_CONN, false, false, "")}
	setRootClientProtocol(notConn, "v1", false)
	testSeedSpaceMember(space, 4, notConn)
	// id 5: connected but no underlying connection
	nilConn := supportNewClient(t, 5, nil)
	testSeedSpaceMember(space, 5, nilConn)
	// id 6: real connection
	clientConn, peerConn := supportNewWSPair(t)
	good := supportNewClient(t, 6, clientConn)
	testSeedSpaceMember(space, 6, good)

	payload := []byte("point-data")
	clientMsg := ClientMessage{Message: &payload}
	msgBytes := []byte("prepared-message")

	var nilSpace *Space
	if err := nilSpace.Send(6, clientMsg); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("nil space Send err = %v", err)
	}
	if err := nilSpace.SendBytes(6, &payload); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("nil space SendBytes err = %v", err)
	}
	if err := nilSpace.SendText(6, &payload); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("nil space SendText err = %v", err)
	}
	if err := nilSpace.SendData(6, covBinaryType, "x"); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("nil space SendData err = %v", err)
	}

	// Space.Send all branches.
	if err := space.Send(999, clientMsg); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("Send missing err = %v", err)
	}
	if err := space.Send(1, clientMsg); err == nil || err.Error() != "client is nil " {
		t.Fatalf("Send nil client err = %v", err)
	}
	if err := space.Send(2, clientMsg); err == nil || err.Error() != "client is close" {
		t.Fatalf("Send closed err = %v", err)
	}
	if err := space.Send(3, clientMsg); err == nil || err.Error() != "client is close" {
		t.Fatalf("Send closing err = %v", err)
	}
	if err := space.Send(5, clientMsg); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Send nil conn err = %v, want ErrClientClosed", err)
	}
	if err := space.Send(6, clientMsg); err != nil {
		t.Fatalf("Send success: %v", err)
	}
	mt, data := supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage || string(data) != "point-data" {
		t.Fatalf("Send frame = type %d data %q", mt, data)
	}

	// Space.SendBytes all branches.
	if err := space.SendBytes(999, &msgBytes); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("SendBytes missing err = %v", err)
	}
	if err := space.SendBytes(1, &msgBytes); err == nil || err.Error() != "client is nil " {
		t.Fatalf("SendBytes nil client err = %v", err)
	}
	if err := space.SendBytes(2, &msgBytes); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendBytes closed err = %v", err)
	}
	if err := space.SendBytes(3, &msgBytes); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendBytes closing err = %v", err)
	}
	if err := space.SendBytes(5, &msgBytes); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("SendBytes nil conn err = %v, want ErrClientClosed", err)
	}
	if err := space.SendBytes(6, &msgBytes); err != nil {
		t.Fatalf("SendBytes success: %v", err)
	}
	mt, data = supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage || string(data) != "prepared-message" {
		t.Fatalf("SendBytes frame = type %d data %q", mt, data)
	}
	if err := space.SendBytes(6, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("SendBytes nil payload err = %v, want ErrInvalidMessage", err)
	}

	// Space.SendText all branches.
	if err := space.SendText(999, &msgBytes); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("SendText missing err = %v", err)
	}
	if err := space.SendText(1, &msgBytes); err == nil || err.Error() != "client is nil " {
		t.Fatalf("SendText nil client err = %v", err)
	}
	if err := space.SendText(2, &msgBytes); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendText closed err = %v", err)
	}
	if err := space.SendText(3, &msgBytes); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendText closing err = %v", err)
	}
	if err := space.SendText(5, &msgBytes); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("SendText nil conn err = %v, want ErrClientClosed", err)
	}
	if err := space.SendText(6, &msgBytes); err != nil {
		t.Fatalf("SendText success: %v", err)
	}
	mt, data = supportReadMessage(t, peerConn)
	if mt != websocket.TextMessage || string(data) != "prepared-message" {
		t.Fatalf("SendText frame = type %d data %q", mt, data)
	}
	if err := space.SendText(6, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("SendText nil payload err = %v, want ErrInvalidMessage", err)
	}

	// Space.SendData all branches.
	if err := space.SendData(999, covBinaryType, "x"); err == nil || err.Error() != "client is not join space" {
		t.Fatalf("SendData missing err = %v", err)
	}
	if err := space.SendData(1, covBinaryType, "x"); err == nil || err.Error() != "client is nil " {
		t.Fatalf("SendData nil client err = %v", err)
	}
	if err := space.SendData(2, covBinaryType, "x"); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendData closed err = %v", err)
	}
	if err := space.SendData(3, covBinaryType, "x"); err == nil || err.Error() != "client is close" {
		t.Fatalf("SendData closing err = %v", err)
	}
	if err := space.SendData(4, covBinaryType, "x"); err == nil || err.Error() != "client is not connected" {
		t.Fatalf("SendData not connected err = %v", err)
	}
	if err := space.SendData(5, covBinaryType, "x"); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("SendData nil conn err = %v, want ErrClientClosed", err)
	}
	if err := space.SendData(6, covBinaryType, map[string]string{"m": "v"}); err != nil {
		t.Fatalf("SendData success: %v", err)
	}
	mt, data = supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage {
		t.Fatalf("SendData message type = %d, want binary", mt)
	}
	parsed, err := NewClientMessage(&data)
	if err != nil {
		t.Fatalf("SendData parse frame: %v", err)
	}
	if parsed.Type != covBinaryType || string(*parsed.Data) != `{"m":"v"}` {
		t.Fatalf("SendData frame = type %d data %q", parsed.Type, *parsed.Data)
	}
	if err := space.SendData(6, covBinaryType, make(chan int)); err == nil {
		t.Fatal("SendData marshal error should be returned")
	}
}
