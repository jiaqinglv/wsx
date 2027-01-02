package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

func TestExtraServerHelpers(t *testing.T) {
	// checkSameOrigin nil + splitRequestHost edge cases + defaultOriginPort fallback.
	if checkSameOrigin(nil) {
		t.Fatal("nil request origin should fail")
	}
	if got := defaultOriginPort("ftp"); got != "" {
		t.Fatalf("defaultOriginPort(ftp) = %q", got)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.Host = ""
	req.Header.Set("Origin", "http://example.com")
	if checkSameOrigin(req) {
		t.Fatal("empty host should fail origin check")
	}
	req2 := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req2.Host = ":80"
	req2.Header.Set("Origin", "http://example.com")
	if checkSameOrigin(req2) {
		t.Fatal("host with empty hostname should fail origin check")
	}

	cases := []struct {
		in   string
		host string
		port string
		ok   bool
	}{
		{"", "", "", false},
		{":80", "", "", false},
		{"example.com:", "", "", false},
		{"[::1]", "::1", "", true},
		{"[bad", "", "", false},
		{"::1", "::1", "", true},
		{"[::1]:8080", "::1", "8080", true},
		{"bad:host:port", "", "", false},
		{"example.com", "example.com", "", true},
	}
	for _, tc := range cases {
		h, p, ok := splitRequestHost(tc.in)
		if h != tc.host || p != tc.port || ok != tc.ok {
			t.Fatalf("splitRequestHost(%q) = (%q,%q,%v), want (%q,%q,%v)", tc.in, h, p, ok, tc.host, tc.port, tc.ok)
		}
	}

	pw := prevalidateWriter{}
	if pw.Header() == nil {
		t.Fatal("prevalidateWriter.Header nil")
	}
	if n, err := pw.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatalf("prevalidateWriter.Write = %d,%v", n, err)
	}
	pw.WriteHeader(200)

	if st, ok, reason := prevalidateHandshake(websocket.Upgrader{}, nil); ok || st != http.StatusBadRequest || reason == nil {
		t.Fatalf("nil request prevalidate = %d,%v,%v", st, reason, ok)
	}

	// reserveConnLocked on stopping server.
	srv := covManualServer()
	atomic.StoreInt32(&srv.state, serverStateStopping)
	if _, err := srv.reserveConnLocked(true); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("reserveConnLocked stopping err = %v", err)
	}

	// acquireUpgradeSlot nil receiver and nil semaphore.
	var nilSrv *Server
	if sem, ok := nilSrv.acquireUpgradeSlot(); !ok || sem != nil {
		t.Fatalf("nil acquireUpgradeSlot = %v,%v", sem, ok)
	}
	srv2 := covManualServer()
	srv2.config = &WSConfig{MaxConcurrentUpgrades: 3}
	srv2.cfg = srv2.config
	srv2.upgradeSemOnce.Do(func() {})
	srv2.upgradeSem = nil
	if sem, ok := srv2.acquireUpgradeSlot(); !ok || sem != nil {
		t.Fatalf("nil upgradeSem acquire = %v,%v", sem, ok)
	}
}

func TestExtraCallbackControl(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.invokeOnHandshake(nil, nil); err != nil {
		t.Fatalf("nil server invokeOnHandshake = %v", err)
	}
	srvNil := &Server{}
	if err := srvNil.invokeOnHandshake(nil, nil); err != nil {
		t.Fatalf("nil OnHandshake = %v", err)
	}
	srv := &Server{OnHandshake: func(*http.Request, Header) {}}
	if err := srv.invokeOnHandshake(nil, nil); err == nil || !strings.Contains(err.Error(), "handshake transport is nil") {
		t.Fatalf("nil transport err = %v", err)
	}
	// panicking OnHandshake without callback control returns panic error.
	srv.OnHandshake = func(*http.Request, Header) { panic("boom") }
	tr := newTransport("http://example.com/", "GET /", nil, nil, nil, "/")
	if err := srv.invokeOnHandshake(nil, tr); err == nil {
		t.Fatal("panicking OnHandshake should error")
	}
	// successful OnHandshake merges ReplyHeader.
	srv.OnHandshake = func(_ *http.Request, h Header) { h.Set("X-Test", "1") }
	if err := srv.invokeOnHandshake(nil, tr); err != nil {
		t.Fatalf("OnHandshake success = %v", err)
	}
	if tr.ReplyHeaderHTTP().Get("X-Test") != "1" {
		t.Fatal("reply header not merged")
	}
}

func TestExtraClientSmallBranches(t *testing.T) {
	var nilC *Client
	nilC.enterReportCallback(1)
	nilC.leaveReportCallback(1)
	if nilC.inReportCallback(1) {
		t.Fatal("nil inReportCallback should be false")
	}
	c := &Client{}
	c.enterReportCallback(0)
	c.leaveReportCallback(0)
	if c.inReportCallback(0) {
		t.Fatal("gid 0 inReportCallback should be false")
	}
	c.enterReportCallback(12345)
	if !c.inReportCallback(12345) {
		t.Fatal("gid should be tracked")
	}
	c.leaveReportCallback(12345)
	if c.inReportCallback(12345) {
		t.Fatal("gid should be removed")
	}

	if conn, closed, to := nilC.getConnForWriteAndTimeout(); conn != nil || !closed || to != time.Second {
		t.Fatalf("nil getConnForWriteAndTimeout = %v,%v,%v", conn, closed, to)
	}
	if conn, closed, to := (&Client{}).getConnForWriteAndTimeout(); conn != nil || !closed || to != time.Second {
		t.Fatalf("nil rwMutex getConnForWriteAndTimeout = %v,%v,%v", conn, closed, to)
	}

	c.slowConsumerTripped.Store(true)
	c.resetDropState()
	if c.slowConsumerTripped.Load() {
		t.Fatal("slowConsumerTripped not reset")
	}
	c.consecutiveDrops.Store(2)
	c.resetDropState()
	if c.consecutiveDrops.Load() != 0 {
		t.Fatal("consecutiveDrops not reset")
	}

	if err := (&Client{}).sendPreparedForSpaceFinalWithLease(nil, 1, websocket.TextMessage, []byte("x"), false, false, false, nil); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("nil rwMutex non-unicast err = %v", err)
	}
	// writeQueuedMessage / writeQueuedMessageTarget coverage.
	if (&Client{}).writeQueuedMessage(outboundMessage{}) {
		t.Fatal("writeQueuedMessage without conn should fail")
	}
	blocked := &Client{}
	blocked.inFlightBusy = true
	if blocked.writeQueuedMessageTarget(outboundMessage{}, nil) {
		t.Fatal("busy writeQueuedMessageTarget should fail")
	}
	if (&Client{}).writeQueuedMessageTarget(outboundMessage{}, nil) {
		t.Fatal("writeQueuedMessageTarget without conn should fail")
	}

	// finalizeCallbackPhase nil guards.
	if err := nilC.finalizeCallbackPhase(nil, nil, false, false, nil); err != nil {
		t.Fatalf("nil finalize = %v", err)
	}
	if err := (&Client{}).finalizeCallbackPhase(nil, nil, false, false, nil); err != nil {
		t.Fatalf("nil outcome finalize = %v", err)
	}

	// completeCloseAfterResource fallback when notifier unavailable.
	srv := covManualServer()
	cc := &Client{ID: 55}
	outcome := &closeOutcome{}
	entry := &closingEntry{slotState: closingSlotAdmitted, committed: true, client: cc, outcome: outcome}
	cc.completeCloseAfterResource(false, srv, outcome, entry)
	if !entry.finalized {
		t.Fatal("completeCloseAfterResource fallback should finalize entry")
	}
}

func TestExtraStopNotify(t *testing.T) {
	// prepareStopNotifier stopped at second check (state changes under lock).
	srv := covManualServer()
	atomic.StoreInt32(&srv.state, serverStateStopped)
	if n, ok := srv.prepareStopNotifier(normalizeStopNotifyConfig(nil)); ok || n != nil {
		t.Fatalf("prepareStopNotifier stopped = %v,%v", n, ok)
	}
	// enqueueStopNotifyError stopping branch.
	srv2 := covManualServer()
	n2 := &stopNotifier{stopping: true}
	srv2.stopNotify = n2
	if srv2.enqueueStopNotifyError(&Client{ID: 1}, func(EventError, error) {}, DATA_SCHEMA_ERROR, errors.New("x"), normalizeStopNotifyConfig(nil)) {
		t.Fatal("stopping notifier should reject error")
	}
	// runTerminalTask nil guards.
	var nilN *stopNotifier
	nilN.runTerminalTask(nil)
	(&stopNotifier{}).runTerminalTask(&stopNotifyTerminalTask{})
	(&stopNotifier{}).runTerminalTask(&stopNotifyTerminalTask{client: &Client{}})
}

func TestExtraSpaceAdapterBranches(t *testing.T) {
	// unkey scoped decoding.
	a := &spaceManagerAdapter{namespace: "ns1"}
	name, ok := a.unkey("ns:3:ns1:room\x00p:9")
	if !ok || name != "room" {
		t.Fatalf("unkey = %q,%v", name, ok)
	}
	if _, ok := a.unkey("bad"); ok {
		t.Fatal("unkey bad prefix should fail")
	}

	// ensureMapsLocked on zero adapter.
	var zero spaceManagerAdapter
	zero.ensureMapsLocked()
	if zero.spaces == nil || zero.index == nil || zero.memberClients == nil {
		t.Fatal("ensureMapsLocked did not init all maps")
	}

	// ensureSpaceLocked nil space branch.
	ad := newSpaceManagerAdapter("cov")
	ad.mu.Lock()
	ad.ensureSpaceLocked(nil, "nonspace")
	ad.mu.Unlock()
	if ad.index[ad.key("nonspace")] != nil {
		t.Fatal("nil space branch should not register pointer")
	}

	// dropSpaceMapsLocked: empty name resolves from spaces; primary re-selection skips other names.
	sp := &Space{name: "dropme"}
	other := &Space{name: "other-drop"}
	ad.mu.Lock()
	ad.ensureSpaceLocked(sp, "dropme")
	ad.ensureSpaceLocked(other, "other-drop")
	ad.dropSpaceMapsLocked(sp, "", ad.key("dropme"))
	ad.mu.Unlock()
	if _, exists := ad.spaces[sp]; exists {
		t.Fatal("dropSpaceMapsLocked should delete space entry")
	}
	if _, exists := ad.index[spaceIndexNameKey("dropme")]; exists {
		t.Fatal("dropSpaceMapsLocked should delete name index")
	}

	// 同名空间主指针切换与非主删除。
	adDup := newSpaceManagerAdapter("covdup")
	spPrimary := &Space{name: "dup"}
	spSecondary := &Space{name: "dup"}
	adDup.mu.Lock()
	adDup.ensureSpaceLocked(spPrimary, "dup")
	adDup.ensureSpaceLocked(spSecondary, "dup")
	adDup.mu.Unlock()
	if got := adDup.spaceKeyLocked(spPrimary, "dup"); got != adDup.key("dup") {
		t.Fatalf("primary key = %q", got)
	}
	if got := adDup.spaceKeyLocked(spSecondary, "dup"); got == adDup.key("dup") {
		t.Fatalf("secondary key unexpectedly primary: %q", got)
	}
	adDup.mu.Lock()
	adDup.dropSpaceMapsLocked(spSecondary, "dup", adDup.spaceKeyLocked(spSecondary, "dup"))
	adDup.mu.Unlock()
	if got := adDup.primarySpaceLocked("dup"); got != spPrimary {
		t.Fatalf("primary after secondary drop = %p, want %p", got, spPrimary)
	}
	adDup.mu.Lock()
	adDup.dropSpaceMapsLocked(spPrimary, "dup", adDup.key("dup"))
	adDup.mu.Unlock()
	if got := adDup.primarySpaceLocked("dup"); got != nil {
		t.Fatalf("primary after full drop = %p", got)
	}
	// nil 主指针索引解析回退纯名称键。
	adDup.mu.Lock()
	adDup.ensureMapsLocked()
	adDup.index[spaceIndexNameKey("ghost")] = &Space{name: "ghost"}
	gotKey := adDup.lookupKeyLocked("ghost")
	adDup.mu.Unlock()
	if gotKey != adDup.key("ghost") {
		t.Fatalf("lookup ghost key = %q", gotKey)
	}

	// validateShadow nil receiver.
	var nilAd *spaceManagerAdapter
	nilAd.validateShadow(nil)

	// rename conflict via non-primary candidate, and memberClients migration.
	ad2 := newSpaceManagerAdapter("cov2")
	spOld := &Space{name: "old"}
	spCand := &Space{name: "new"}
	ad2.mu.Lock()
	ad2.ensureSpaceLocked(spOld, "old")
	ad2.ensureSpaceLocked(spCand, "new")
	// remove primary mapping to force loop branch
	delete(ad2.index, spaceIndexNameKey("new"))
	ad2.mu.Unlock()
	if err := ad2.rename(spOld, "old", "new"); !errors.Is(err, spacemanager.ErrSpaceExists) {
		t.Fatalf("rename conflict err = %v", err)
	}
	// successful rename with memberClients migration.
	ad3 := newSpaceManagerAdapter("cov3")
	spA := &Space{name: "a"}
	ad3.mu.Lock()
	ad3.ensureSpaceLocked(spA, "a")
	oldKey := ad3.key("a")
	mc := &Client{ID: 7}
	ad3.memberClients[oldKey] = map[int64]*Client{7: mc}
	ad3.mu.Unlock()
	if err := ad3.rename(spA, "a", "b"); err != nil {
		t.Fatalf("rename success = %v", err)
	}
	ad3.mu.RLock()
	if ad3.memberClients[ad3.key("b")][7] != mc {
		t.Fatal("memberClients not migrated on rename")
	}
	if ad3.index[oldKey] != nil || ad3.index[ad3.key("b")] != spA || ad3.index[spaceIndexNameKey("a")] != nil || ad3.index[spaceIndexNameKey("b")] != spA {
		t.Fatal("rename cache invalidation mismatch")
	}
	ad3.mu.RUnlock()

	// memberTarget and isCurrentMember live!=sp branch.
	ad4 := newSpaceManagerAdapter("cov4")
	spTarget := &Space{name: "same"}
	spLive := &Space{name: "same"}
	ad4.mu.Lock()
	ad4.ensureMapsLocked()
	key := ad4.spaceKeyLocked(spTarget, "same")
	ad4.index[key] = spLive
	ad4.mu.Unlock()
	if _, _, ok := ad4.memberTarget(spTarget, "same", 1); ok {
		t.Fatal("memberTarget should reject foreign live space")
	}
	if ad4.isCurrentMember(spTarget, "same", 1, &Client{}, 1) {
		t.Fatal("isCurrentMember should reject foreign live space")
	}

	// parentSpaceFor key owner and primary fallback branches.
	ad5 := newSpaceManagerAdapter("cov5")
	parentSp := &Space{name: "parent"}
	childSp := &Space{name: "child"}
	ad5.mu.Lock()
	ad5.ensureSpaceLocked(parentSp, "parent")
	ad5.ensureSpaceLocked(childSp, "child")
	ad5.mu.Unlock()
	if err := ad5.setParentChecked(childSp, "child", parentSp, "parent"); err != nil {
		t.Fatalf("setParentChecked = %v", err)
	}
	if got := ad5.parentSpaceFor(childSp, "child"); got != parentSp {
		t.Fatalf("parentSpaceFor key owner = %v", got)
	}
	keyP := ad5.key("parent")
	ad5.mu.Lock()
	delete(ad5.index, keyP)
	ad5.mu.Unlock()
	if got := ad5.parentSpaceFor(childSp, "child"); got != parentSp {
		t.Fatalf("parentSpaceFor fallback = %v", got)
	}
}

func extraValidUpgradeRequest() *http.Request {
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	return req
}

func TestExtraServerUpgradeAndStop(t *testing.T) {
	// Upgrader.Error non-nil branch on prevalidate failure.
	srvErr := covManualServer()
	called := false
	srvErr.Upgrader = &websocket.Upgrader{Error: func(http.ResponseWriter, *http.Request, int, error) { called = true }}
	reqBad := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	reqBad.Header.Set("Connection", "Upgrade")
	reqBad.Header.Set("Upgrade", "websocket")
	reqBad.Header.Set("Sec-WebSocket-Version", "12")
	rec := httptest.NewRecorder()
	srvErr.UpgradeHTTP(rec, reqBad)
	if !called {
		t.Fatal("Upgrader.Error should be invoked on invalid handshake")
	}

	// reserveConnCredential error: connection limit added via CheckOrigin after precheck.
	srvLim := covManualServer()
	cfg := covValidConfig()
	cfg.MaxConnections = 2
	srvLim.config = cfg
	srvLim.cfg = cfg
	srvLim.CheckOrigin = func(*http.Request) bool {
		srvLim.clients.Set(1, &Client{ID: 1})
		srvLim.clients.Set(2, &Client{ID: 2})
		return true
	}
	rec = httptest.NewRecorder()
	srvLim.UpgradeHTTP(rec, extraValidUpgradeRequest())
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "connection limit reached") {
		t.Fatalf("limit response = %d %q", rec.Code, rec.Body.String())
	}

	// reserveConnCredential error: server stops during prevalidate.
	srvStop := covManualServer()
	srvStop.CheckOrigin = func(*http.Request) bool {
		atomic.StoreInt32(&srvStop.state, serverStateStopping)
		return true
	}
	rec = httptest.NewRecorder()
	srvStop.UpgradeHTTP(rec, extraValidUpgradeRequest())
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "server stopped") {
		t.Fatalf("stopped response = %d %q", rec.Code, rec.Body.String())
	}

	// stopAttemptWithTask writer pool error, both with and without client close error.
	for _, withClientErr := range []bool{false, true} {
		srv := covManualServer()
		if withClientErr {
			srv.recordClientCloseError(7, errors.New("close failed"))
		}
		pool := newWriterPoolScheduler(1, 0, 0)
		pool.wg.Add(1)
		srv.writerPool = pool
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		err := srv.stopAttemptWithTask(ctx, nil)
		cancel()
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			pool.wg.Done()
			t.Fatalf("stopAttemptWithTask err = %v (clientErr=%v)", err, withClientErr)
		}
		if withClientErr && !strings.Contains(err.Error(), "close failed") {
			pool.wg.Done()
			t.Fatalf("expected joined client close error, got %v", err)
		}
		pool.wg.Done()
		waitForCondition(t, time.Second, func() bool {
			select {
			case <-pool.stopDone:
				return true
			default:
				return false
			}
		}, "writer pool stopDone did not close")
	}
}

func TestExtraClientSendFrameAndShadowSpaces(t *testing.T) {
	// Client writer pool frame path startPoolWriter + poolWriterUnavailable.
	srv := covManualServer()
	c := covNewClient(201, &websocket.Conn{}, srv)
	c.writerPoolMode = true
	frame := newFrameBudget(srv, 0, 2)
	err := c.sendPreparedForSpaceFrameWithLease(nil, 0, websocket.TextMessage, []byte("x"), false, frame, nil)
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("frame pool unavailable err = %v", err)
	}
	if c.writerPoolState.Load() != int32(writerPoolTerminal) {
		t.Fatalf("writerPoolState = %v, want terminal", c.writerPoolState.Load())
	}

	// shadow space extraction via exitAllSpacesLocked and finishCloseAfterPanicLocked.
	srvShadow := asyncTestServer(t, func(cfg *WSConfig) {
		cfg.SpaceManagerMode = "shadow"
	})
	sp := asyncRegisterSpace(t, srvShadow, "shadow-extra")
	c1 := covNewClient(202, &websocket.Conn{}, srvShadow)
	c1.OnError = func(EventError, error) {}
	if err := sp.Join(c1); err != nil {
		t.Fatalf("join c1: %v", err)
	}
	c1.rwMutex.Lock()
	exited := c1.exitAllSpacesLocked()
	c1.rwMutex.Unlock()
	if len(exited) != 1 || exited[0] != sp {
		t.Fatalf("exitAllSpacesLocked shadowSpaces = %v", exited)
	}
	c2 := covNewClient(203, &websocket.Conn{}, srvShadow)
	c2.OnError = func(EventError, error) {}
	if err := sp.Join(c2); err != nil {
		t.Fatalf("join c2: %v", err)
	}
	_, _, _, shadow := c2.finishCloseAfterPanicLocked(c2.rwMutex)
	if len(shadow) != 1 || shadow[0] != sp {
		t.Fatalf("finishCloseAfterPanicLocked shadowSpaces = %v", shadow)
	}
}

func TestExtraClientMalformedAndAsyncCloseOwner(t *testing.T) {
	// Malformed non-protocol errors (v1): ErrMessageTooLarge and generic decode error.
	for _, tc := range []struct {
		name  string
		max   int64
		frame []byte
	}{
		{"too-large", 2, []byte{0, 0, 0, 0}},
		{"generic", 1024, []byte{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverConn, clientConn := supportNewWSPair(t)
			_ = serverConn
			srv := covManualServer()
			c := covNewClient(204, clientConn, srv)
			var gotEvent EventError
			done := make(chan struct{})
			c.OnError = func(et EventError, _ error) {
				gotEvent = et
				close(done)
			}
			c.config = &WSConfig{ProtocolVersion: "v1", MaxMessageSize: tc.max}
			c.proto.Store(connProtocolForConfig(c.config))
			if c.handleMessageWithScope(websocket.BinaryMessage, tc.frame, clientConn, nil) {
				t.Fatal("malformed frame should return false")
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("OnError not invoked")
			}
			want := DATA_SCHEMA_ERROR
			if tc.name == "too-large" {
				want = MESSAGE_TOO_LARGE
			}
			if gotEvent != want {
				t.Fatalf("event = %v, want %v", gotEvent, want)
			}
		})
	}

	// runAsyncCloseOwner closed branch where submitAsyncTerminal fails -> finalize.
	srv := covManualServer()
	c := covNewClient(205, nil, srv)
	c.OnError = func(EventError, error) {}
	supportSetStatus(c, CLOSED)
	outcome := &closeOutcome{}
	entry := &closingEntry{done: make(chan struct{}), slotState: closingSlotAdmitted, committed: true, client: c, outcome: outcome}
	if err := c.runAsyncCloseOwner(normalizeStopNotifyConfig(nil), entry, outcome, time.Now().Add(time.Second), false); err != nil {
		t.Fatalf("runAsyncCloseOwner closed branch = %v", err)
	}
	select {
	case <-outcome.CloseDone():
	default:
		t.Fatal("outcome CloseDone should be closed by fallback finalize")
	}

	// runAsyncCloseOwner open branch where submitAsyncTerminal fails -> finalize.
	c2 := covNewClient(206, nil, srv)
	c2.OnError = func(EventError, error) {}
	outcome2 := &closeOutcome{}
	entry2 := &closingEntry{done: make(chan struct{}), slotState: closingSlotAdmitted, committed: true, client: c2, outcome: outcome2}
	if err := c2.runAsyncCloseOwner(normalizeStopNotifyConfig(nil), entry2, outcome2, time.Now().Add(time.Second), false); err != nil {
		t.Fatalf("runAsyncCloseOwner open branch = %v", err)
	}
	select {
	case <-outcome2.CloseDone():
	default:
		t.Fatal("outcome2 CloseDone should be closed by fallback finalize")
	}
}
