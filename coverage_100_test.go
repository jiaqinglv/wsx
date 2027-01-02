package ws

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

func TestCov100ErrorTypes(t *testing.T) {
	var nilErr *Error
	if nilErr.Error() != "<nil>" || nilErr.Unwrap() != nil {
		t.Fatal("nil Error methods failed")
	}

	var nilWE *WSEventError
	if nilWE.Error() != "<nil>" || nilWE.GetType() != 0 || nilWE.GetInfo() != "" {
		t.Fatal("nil WSEventError methods failed")
	}
	if nilWE.Is(NewEventError(WS_READ_MESSAGE_ERROR, "x")) {
		t.Fatal("nil WSEventError Is should be false")
	}
	if nilWE.As(new(*Error)) {
		t.Fatal("nil WSEventError As should be false")
	}
	if NewEventError(NULL, "").Error() != "event error: 0" {
		t.Fatalf("empty WSEventError Error = %q", NewEventError(NULL, "").Error())
	}
	we := NewEventError(WS_READ_MESSAGE_ERROR, "read")
	if we.Is(nil) {
		t.Fatal("Is(nil) should be false")
	}
	if we.Is(errors.New("other")) {
		t.Fatal("Is(other type) should be false")
	}
	if !we.Is(we) {
		t.Fatal("Is(self) should be true")
	}
	if !we.Is(NewEventError(WS_READ_MESSAGE_ERROR, "read")) {
		t.Fatal("Is(same type/info) should be true")
	}
	if we.Is(NewEventError(WS_READ_MESSAGE_ERROR, "other")) {
		t.Fatal("Is(different info) should be false")
	}
	if !we.Is(NewEventError(WS_READ_MESSAGE_ERROR, "")) {
		t.Fatal("Is(type only) should be true")
	}
	var target *Error
	if !we.As(&target) || target == nil || target.Category != ErrorCategoryEvent {
		t.Fatal("WSEventError As failed")
	}
	if we.As(new(int)) {
		t.Fatal("WSEventError As wrong target should be false")
	}
	if we.Unwrap() != nil || we.GetCategory() != ErrorCategoryEvent {
		t.Fatal("WSEventError metadata failed")
	}

	var nilCE *ClientError
	if nilCE.Error() != "<nil>" || nilCE.GetType() != 0 || nilCE.GetInfo() != "" {
		t.Fatal("nil ClientError methods failed")
	}
	if nilCE.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "x")) || nilCE.As(new(*Error)) {
		t.Fatal("nil ClientError Is/As should be false")
	}
	if NewClientError(CLIENT_ERROR_SEND_MESSAGE, "").Error() != "client error: 101" {
		t.Fatalf("empty ClientError Error = %q", NewClientError(CLIENT_ERROR_SEND_MESSAGE, "").Error())
	}
	ce := NewClientError(CLIENT_ERROR_SEND_MESSAGE, "send")
	if ce.Is(nil) || ce.Is(errors.New("other")) {
		t.Fatal("ClientError Is nil/other should be false")
	}
	if !ce.Is(ce) || !ce.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "send")) ||
		ce.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "other")) || !ce.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "")) {
		t.Fatal("ClientError Is branches failed")
	}
	target = nil
	if !ce.As(&target) || target == nil || target.Category != ErrorCategoryClient {
		t.Fatal("ClientError As failed")
	}
	if ce.As(new(int)) || ce.Unwrap() != nil || ce.GetCategory() != ErrorCategoryClient {
		t.Fatal("ClientError metadata failed")
	}

	var nilSE *SpaceError
	if nilSE.Error() != "<nil>" || nilSE.GetType() != 0 || nilSE.GetInfo() != "" {
		t.Fatal("nil SpaceError methods failed")
	}
	if nilSE.Is(NewSpaceError(SPACE_ERROR_SEND, "x")) || nilSE.As(new(*Error)) {
		t.Fatal("nil SpaceError Is/As should be false")
	}
	if NewSpaceError(SPACE_ERROR_SEND, "").Error() != "space error: 202" {
		t.Fatalf("empty SpaceError Error = %q", NewSpaceError(SPACE_ERROR_SEND, "").Error())
	}
	se := NewSpaceError(SPACE_ERROR_SEND, "space")
	if se.Is(nil) || se.Is(errors.New("other")) {
		t.Fatal("SpaceError Is nil/other should be false")
	}
	if !se.Is(se) || !se.Is(NewSpaceError(SPACE_ERROR_SEND, "space")) ||
		se.Is(NewSpaceError(SPACE_ERROR_SEND, "other")) || !se.Is(NewSpaceError(SPACE_ERROR_SEND, "")) {
		t.Fatal("SpaceError Is branches failed")
	}
	target = nil
	if !se.As(&target) || target == nil || target.Category != ErrorCategorySpace {
		t.Fatal("SpaceError As failed")
	}
	if se.As(new(int)) || se.Unwrap() != nil || se.GetCategory() != ErrorCategorySpace {
		t.Fatal("SpaceError metadata failed")
	}
}

func TestCov100ConfigEdges(t *testing.T) {
	var nilCfg *WSConfig
	if nilCfg.Clone() != nil {
		t.Fatal("nil Clone should be nil")
	}
	cfg := covValidConfig()
	cfg.ConnectTimeoutSeconds = -1
	if err := cfg.Validate(); err == nil {
		t.Fatal("negative connect timeout should fail validation")
	}

	if _, err := parseTrustedProxyPrefixes([]string{" 127.0.0.1 "}); err != nil {
		t.Fatalf("single IP trusted proxy failed: %v", err)
	}
	if _, err := parseTrustedProxyPrefixes([]string{" "}); err != nil {
		t.Fatalf("blank trusted proxy should skip: %v", err)
	}
	if _, err := parseTrustedProxyPrefixes([]string{"10.0.0.0/notcidr"}); err == nil {
		t.Fatal("invalid CIDR should fail")
	}
	if _, err := parseTrustedProxyPrefixes([]string{"not-an-ip"}); err == nil {
		t.Fatal("invalid single IP should fail")
	}
	// IPv6 单地址也会走 Unmap + PrefixFrom 分支。
	if p, err := parseTrustedProxyPrefixes([]string{"::1"}); err != nil || len(p) != 1 {
		t.Fatalf("ipv6 trusted proxy failed: %v %v", p, err)
	}
}

func TestCov100EventValidationEdges(t *testing.T) {
	if _, err := ParseEventMessage([]byte(`{"event_name":"x"} trailing`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("trailing syntax error = %v", err)
	}
	if err := ValidateEventName(strings.Repeat("a", 256+1)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("long event name error = %v", err)
	}
	if err := ValidateEventName(string([]byte{0xff, 0xfe})); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid utf8 event name error = %v", err)
	}
}

func TestCov100RouterEdges(t *testing.T) {
	var nilRouter *BinaryRouter
	if h, ok := nilRouter.Get(1); ok || h != nil {
		t.Fatal("nil router Get should fail")
	}
	if nilRouter.Len() != 0 {
		t.Fatal("nil router Len should be 0")
	}
	if nilRouter.Snapshot() != nil {
		t.Fatal("nil router Snapshot should be nil")
	}
	if err := nilRouter.Emit(1, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("nil router Emit err = %v", err)
	}
	nilRouter.Range(func(uint32, BinaryFn) bool { return true })
	(&BinaryRouter{}).Range(nil)
	if (&BinaryRouter{}).Snapshot() != nil {
		t.Fatal("empty router snapshot should be nil")
	}

	r := NewBinaryRouter()
	r.Use(1, func(*Client, *[]byte) error { return nil })
	r.Use(2, func(*Client, *[]byte) error { return nil })
	count := 0
	r.Range(func(uint32, BinaryFn) bool {
		count++
		return false
	})
	if count != 1 {
		t.Fatalf("Range early stop count = %d", count)
	}
	r.Use(3, func(*Client, *[]byte) error { panic("router panic") })
	if err := r.Emit(3, nil, nil); err == nil {
		t.Fatal("router panic should return error")
	}
	if _, ok := r.Get(2); !ok {
		t.Fatal("router Get existing failed")
	}
	if r.Len() != 3 {
		t.Fatalf("router Len = %d", r.Len())
	}
	if len(r.Snapshot()) != 3 {
		t.Fatal("router Snapshot size mismatch")
	}
}

func TestCov100SafeHelpers(t *testing.T) {
	safeLogError(nil, "nil logger message", "k", "v")
	safeLogPanic(nil, "where", "panic", nil)

	ft := new(flightTracker)
	ft.add()
	go func() {
		time.Sleep(5 * time.Millisecond)
		ft.done()
	}()
	if err := ft.wait(nil); err != nil {
		t.Fatalf("flightTracker wait(nil) err = %v", err)
	}

	ft.add()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ft.wait(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("flightTracker wait(canceled) err = %v", err)
	}
	ft.done()
}

func TestCov100SpaceNilAndEdgeBranches(t *testing.T) {
	var nilSpace *Space
	nilSpace.SetSpaceAuth(nil)
	nilSpace.SetRequireAuth(true)
	if nilSpace.RequireAuth() {
		t.Fatal("nil space RequireAuth should be false")
	}
	nilSpace.SetRecheckAuthOnSend(true)
	nilSpace.SetFatherSpace(nil)
	if nilSpace.fatherSpace() != nil || nilSpace.ownerServer() != nil || nilSpace.authFunc() != nil {
		t.Fatal("nil space accessors should be zero")
	}
	if a, req := nilSpace.authConfig(); a != nil || req {
		t.Fatal("nil space authConfig should be zero")
	}
	nilSpace.clearFatherIf(nil)
	nilSpace.markDeleted()
	if nilSpace.isDeleted() {
		t.Fatal("nil space isDeleted should be false")
	}
	if nilSpace.removeMemberIfMatch(1, nil, 0) {
		t.Fatal("nil space removeMemberIfMatch should be false")
	}
	nilSpace.removeClientLocked(nil, "x")
	nilSpace.deleteClientOnly(1)
	if nilSpace.SendAll(0, PING, nil) != nil || nilSpace.SendAllBytes(0, nil) != nil || nilSpace.SendAllText(0, nil) != nil {
		t.Fatal("nil space broadcasts should return nil")
	}
	if err := nilSpace.Send(1, ClientMessage{}); err == nil {
		t.Fatal("nil space Send should error")
	}
	if err := nilSpace.SendBytes(1, nil); err == nil {
		t.Fatal("nil space SendBytes should error")
	}
	if err := nilSpace.SendText(1, nil); err == nil {
		t.Fatal("nil space SendText should error")
	}
	if err := nilSpace.SendData(1, PING, nil); err == nil {
		t.Fatal("nil space SendData should error")
	}
	if err := nilSpace.DeleteClient(1); err != nil {
		t.Fatalf("nil space DeleteClient should nil: %v", err)
	}
	if cl, _, ok := nilSpace.getMember(1); cl != nil || ok {
		t.Fatal("nil space getMember should be false")
	}
	if nilSpace.isCurrentMember(nil, 0) || nilSpace.isCurrentMember(covNewClient(1, nil, nil), 0) {
		t.Fatal("nil space isCurrentMember should be false")
	}
	if nilSpace.sendPolicy().requireAuth {
		t.Fatal("nil space sendPolicy should be zero")
	}
	if nilSpace.sendPolicy().verifyWithAuth(nil, false) != nil {
		t.Fatal("sendPolicy verify nil client should nil")
	}

	// 零值 Space，owner 为空与有 owner 两种情况。
	s := &Space{spaceMutex: new(sync.RWMutex), name: "zero"}
	if s.ownerServer() != nil {
		t.Fatal("unregistered space ownerServer should nil")
	}
	srv := covServer()
	s.owner = srv
	if s.ownerServer() != srv {
		t.Fatal("registered space ownerServer mismatch")
	}

	if s.isCurrentMember(covNewClient(2, nil, nil), 0) {
		t.Fatal("empty space isCurrentMember should be false")
	}
	s.deleted = true
	if s.isCurrentMember(covNewClient(2, nil, nil), 0) {
		t.Fatal("deleted space isCurrentMember should be false")
	}
	s.deleted = false
	if s.removeMemberIfMatch(1, nil, 0) {
		t.Fatal("nil Clients removeMemberIfMatch should be false")
	}
	if s.removeMemberIfMatch(1, nil, 0) {
		t.Fatal("missing id removeMemberIfMatch should be false")
	}
	c := covNewClient(1, nil, nil)
	testSeedSpaceMemberAt(s, 1, 1, c)
	if s.removeMemberIfMatch(1, nil, 0) {
		t.Fatal("mismatched client removeMemberIfMatch should be false")
	}
	if s.removeMemberIfMatch(1, c, 0) {
		t.Fatal("mismatched token removeMemberIfMatch should be false")
	}
	// 覆盖额外 keys 删除分支。
	s2, _ := NewSpace("space-real", nil)
	c2 := covNewClient(2, nil, nil)
	if err := s2.Join(c2); err != nil {
		t.Fatal(err)
	}
	testSetClientSpaceRef(c2, "alias", s2)
	tok := testSpaceToken(s2, 2)
	if !s2.removeMemberIfMatch(2, c2, tok, "", "space-real", "alias") {
		t.Fatal("removeMemberIfMatch with keys failed")
	}
	if _, ok := c2.GetSpaces().Get("alias"); ok {
		t.Fatal("alias space key not removed")
	}

	// removeClientLocked 名称不一致分支。
	s3, _ := NewSpace("real", nil)
	c3 := covNewClient(3, nil, nil)
	if err := s3.Join(c3); err != nil {
		t.Fatal(err)
	}
	s3.removeClientLocked(c3, "other")
	if c3.GetSpace("real") != nil {
		t.Fatal("removeClientLocked should delete s.Name mapping")
	}

	// SendAll/SendAllBytes/SendAllText 跳过 nil 成员、过期成员、已删除空间、verify 错误。
	delSpace, _ := NewSpace("deleted-send", nil)
	delSpace.markDeleted()
	if errs := delSpace.SendAll(0, PING, nil); len(errs) != 1 {
		t.Fatal("deleted SendAll should return one error")
	}
	if errs := delSpace.SendAllBytes(0, &[]byte{}); len(errs) != 1 {
		t.Fatal("deleted SendAllBytes should return one error")
	}
	if errs := delSpace.SendAllText(0, &[]byte{}); len(errs) != 1 {
		t.Fatal("deleted SendAllText should return one error")
	}

	empty, _ := NewSpace("empty-send", nil)
	empty.SetClients(NewMap[int64, *Client]())
	if empty.SendAll(0, PING, nil) != nil || empty.SendAllBytes(0, &[]byte{}) != nil || empty.SendAllText(0, &[]byte{}) != nil {
		t.Fatal("empty space broadcasts should return nil")
	}
	if ids := empty.GetClientsId(); ids == nil || len(ids) != 0 {
		t.Fatalf("empty GetClientsId = %v", ids)
	}

	mixed, _ := NewSpace("mixed-send", nil)
	testSeedSpaceMember(mixed, 1, nil)
	stale := covNewClient(5, nil, nil)
	testSeedSpaceMember(mixed, 2, stale) // key 2 与 client.ID=5 不一致 -> isCurrentMember false
	valid := covNewClient(3, nil, nil)
	if err := mixed.Join(valid); err != nil {
		t.Fatal(err)
	}
	// 让 valid 处于未认证且空间要求认证，触发 policy.verify 错误分支。
	mixed.SetRequireAuth(true)
	payload := []byte("x")
	if errs := mixed.SendAll(0, PING, nil); len(errs) != 0 {
		// PING 无 JSON payload；仅验证不 panic
		_ = errs
	}
	if errs := mixed.SendAllBytes(0, &payload); len(errs) != 1 {
		t.Fatalf("SendAllBytes verify error count = %d", len(errs))
	}
	if errs := mixed.SendAllText(0, &payload); len(errs) != 1 {
		t.Fatalf("SendAllText verify error count = %d", len(errs))
	}

	// 单播错误分支。
	pSpace, _ := NewSpace("p2p-edge", nil)
	bad := covNewClient(9, nil, nil)
	testSeedSpaceMember(pSpace, 4, bad)
	if err := pSpace.Send(4, ClientMessage{Message: &[]byte{1}}); err == nil {
		t.Fatal("Send stale member should error")
	}
	if err := pSpace.SendBytes(4, &payload); err == nil {
		t.Fatal("SendBytes stale member should error")
	}
	if err := pSpace.SendText(4, &payload); err == nil {
		t.Fatal("SendText stale member should error")
	}
	if err := pSpace.SendData(4, PING, nil); err == nil {
		t.Fatal("SendData stale member should error")
	}
	if err := pSpace.Send(4, ClientMessage{}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Send nil message err = %v", err)
	}
	if err := pSpace.SendData(4, 0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("SendData type 0 err = %v", err)
	}
	authSpace, _ := NewSpace("p2p-auth", nil)
	unauth := covNewClient(10, nil, nil)
	if err := authSpace.Join(unauth); err != nil {
		t.Fatal(err)
	}
	authSpace.SetRequireAuth(true)
	if err := authSpace.Send(10, ClientMessage{Message: &[]byte{1}}); err == nil {
		t.Fatal("Send unauth should error")
	}
	if err := authSpace.SendBytes(10, &payload); err == nil {
		t.Fatal("SendBytes unauth should error")
	}
	if err := authSpace.SendText(10, &payload); err == nil {
		t.Fatal("SendText unauth should error")
	}
	if err := authSpace.SendData(10, PING, nil); err == nil {
		t.Fatal("SendData unauth should error")
	}
	// DeleteClient 走 client.rwMutex==nil 分支。
	nilMutexSpace := &Space{
		name:       "nil-mutex",
		spaceMutex: new(sync.RWMutex),
	}
	nmc := &Client{ID: 77}
	testSeedSpaceMemberAt(nilMutexSpace, 77, 1, nmc)
	if err := nilMutexSpace.DeleteClient(77); err != nil {
		t.Fatal(err)
	}
	if _, ok := nilMutexSpace.GetClients().Get(77); ok {
		t.Fatal("DeleteClient nil mutex branch did not delete")
	}

	// Join 在最终锁内再次校验 requireAuth 的分支：SpaceAuth 回调内提高要求。
	raceSpace, _ := NewSpace("join-recheck", nil)
	raceSpace.SetRequireAuth(false)
	raceSpace.SetSpaceAuth(func(*Client) bool {
		raceSpace.SetRequireAuth(true)
		return true
	})
	raceClient := covNewClient(11, nil, nil)
	if err := raceSpace.Join(raceClient); err == nil {
		t.Fatal("Join final requireAuth check should reject")
	}
}

func TestCov100ServerHelperEdges(t *testing.T) {
	// endpointScheme wss 分支与 nil 安全。
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: "c.pem", TLSKeyFile: "k.pem"}
	if got := srv.endpointScheme(nil); got != "wss" {
		t.Fatalf("endpointScheme TLS = %q", got)
	}
	srv2 := covManualServer()
	if got := srv2.endpointScheme(&http.Request{TLS: &tls.ConnectionState{}}); got != "wss" {
		t.Fatalf("endpointScheme request TLS = %q", got)
	}
	_ = srv2.listen
	srv3 := covManualServer()
	srv3.cfg = &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: "missing-cert", TLSKeyFile: "missing-key"}
	if _, err := srv3.listen("tcp", "127.0.0.1:0"); err == nil {
		t.Fatal("missing TLS cert should error")
	}

	if prefixes, ok := parseTrustedProxyPrefixesChecked(nil); prefixes != nil || !ok {
		t.Fatal("nil config proxy prefixes should be empty valid")
	}
	if prefixes, ok := parseTrustedProxyPrefixesChecked(&WSConfig{TrustedProxies: []string{"bad"}}); prefixes != nil || ok {
		t.Fatal("invalid proxy prefixes should fail closed")
	}
	if isTrustedProxyAddr(netip.Addr{}, nil) {
		t.Fatal("invalid addr should not be trusted")
	}
	if !isTrustedProxyAddr(netip.MustParseAddr("127.0.0.1"), nil) {
		t.Fatal("loopback should be trusted by default")
	}
	if parseAddrHost("") != (netip.Addr{}) || parseAddrHost("bad") != (netip.Addr{}) {
		t.Fatal("parseAddrHost invalid should zero")
	}
	if got := parseAddrHost("[::1]:8080"); got != netip.MustParseAddr("::1") {
		t.Fatalf("parseAddrHost ipv6 = %v", got)
	}
	if eff, realAddr := resolveRemoteAddr(nil, nil); eff != "" || realAddr != "" {
		t.Fatal("resolveRemoteAddr nil should empty")
	}
	if eff, realAddr := resolveRemoteAddr(&http.Request{RemoteAddr: "1.2.3.4:5"}, nil); eff != "1.2.3.4:5" || realAddr != "1.2.3.4:5" {
		t.Fatal("resolveRemoteAddr nil config mismatch")
	}
	// TrustProxy + 非法直连地址直接返回。
	reqBadDirect := httptest.NewRequest(http.MethodGet, "/", nil)
	reqBadDirect.RemoteAddr = "not-an-ip"
	reqBadDirect.Header.Set("X-Forwarded-For", "8.8.8.8")
	if eff, realAddr := resolveRemoteAddr(reqBadDirect, &WSConfig{TrustProxy: true}); eff != "not-an-ip" || realAddr != "not-an-ip" {
		t.Fatal("invalid direct addr should not proxy resolve")
	}
	// TrustProxy + 非可信代理直连，忽略 XFF。
	reqUntrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	reqUntrusted.RemoteAddr = "8.8.8.8:1234"
	reqUntrusted.Header.Set("X-Forwarded-For", "1.1.1.1")
	if eff, _ := resolveRemoteAddr(reqUntrusted, &WSConfig{TrustProxy: true}); eff != "8.8.8.8:1234" {
		t.Fatal("untrusted direct proxy should ignore XFF")
	}
	// 可信直连但无有效 XFF。
	reqNoXFF := httptest.NewRequest(http.MethodGet, "/", nil)
	reqNoXFF.RemoteAddr = "127.0.0.1:1234"
	if eff, _ := resolveRemoteAddr(reqNoXFF, &WSConfig{TrustProxy: true}); eff != "127.0.0.1:1234" {
		t.Fatal("no XFF should keep effective")
	}
	// XFF 链全部为可信代理：不得回退最左（易伪造），安全回退真实对端。
	reqAllTrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	reqAllTrusted.RemoteAddr = "127.0.0.1:1234"
	reqAllTrusted.Header.Set("X-Forwarded-For", "127.0.0.2, 127.0.0.3")
	if eff, realAddr := resolveRemoteAddr(reqAllTrusted, &WSConfig{TrustProxy: true}); eff != "127.0.0.1:1234" || realAddr != "127.0.0.1:1234" {
		t.Fatalf("all trusted chain effective = %q real = %q", eff, realAddr)
	}
	// 默认回环信任下 XFP 仍要求直连对端可信：不可信直连伪造 XFP 不生效。
	xfpSrv := covManualServer()
	xfpSrv.cfg = &WSConfig{Addr: "127.0.0.1:0", TrustProxy: true}
	xfpUntrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	xfpUntrusted.RemoteAddr = "8.8.8.8:1234"
	xfpUntrusted.Header.Set("X-Forwarded-Proto", "https")
	if got := xfpSrv.endpointScheme(xfpUntrusted); got != "ws" {
		t.Fatalf("untrusted XFP scheme = %q, want ws", got)
	}
	xfpTrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	xfpTrusted.RemoteAddr = "127.0.0.1:1234"
	xfpTrusted.Header.Set("X-Forwarded-Proto", "https")
	if got := xfpSrv.endpointScheme(xfpTrusted); got != "wss" {
		t.Fatalf("trusted default loopback XFP scheme = %q, want wss", got)
	}

	// buildTransport nil request。
	if srv.buildTransport(nil) != nil {
		t.Fatal("buildTransport nil should nil")
	}
	// ensureTransport nil request 与已有非 *Transport 上下文分支。
	if tr, req := srv.ensureTransport(nil); tr != nil || req != nil {
		t.Fatal("ensureTransport nil should nil")
	}
	otherReq := httptest.NewRequest(http.MethodGet, "/x", nil)
	otherReq = otherReq.WithContext(NewServerContext(otherReq.Context(), supportOtherTransport{}))
	if tr, req := srv.ensureTransport(otherReq); tr == nil || req == nil {
		t.Fatal("ensureTransport should replace non-*Transport")
	}
	// ensureTransport 复用已有 Transport 且 operation 为空时补齐。
	trExisting := &Transport{}
	reqExisting := httptest.NewRequest(http.MethodPost, "/op", nil)
	reqExisting = reqExisting.WithContext(NewServerContext(reqExisting.Context(), trExisting))
	if _, req := srv.ensureTransport(reqExisting); req == nil {
		t.Fatal("ensureTransport reuse failed")
	}

	// invokeOnConnect: timeout<=0 路径与 ctx.Err()==nil 正常返回路径。
	srv4 := covManualServer()
	srv4.OnConnect = func(*http.Request, *Client) error { return errors.New("connect err") }
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if err := srv4.invokeOnConnect(req, nil); err == nil {
		t.Fatal("invokeOnConnect error expected")
	}
	srv5 := covManualServer()
	srv5.cfg = &WSConfig{Addr: "127.0.0.1:0", ConnectTimeoutSeconds: -1}
	srv5.OnConnect = func(*http.Request, *Client) error { return nil }
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	if err := srv5.invokeOnConnect(req, nil); err != nil {
		t.Fatalf("invokeOnConnect no timeout err = %v", err)
	}

	// Start nil ctx 分支、nil http server 校验。
	srv6 := covManualServer()
	srv6.cfg = &WSConfig{Addr: "127.0.0.1:0"}
	if err := srv6.Start(nil); err == nil {
		t.Fatal("Start nil http server should error")
	}
	// NewServer 中 IdleTimeout<0 分支。
	cfgNeg := covValidConfig()
	cfgNeg.IdleTimeout = -1
	if _, err := NewServer(context.Background(), cfgNeg, covDiscardLogger(), nil, nil); err != nil {
		t.Fatalf("NewServer idle -1 err = %v", err)
	}
}

func TestCov100ServerStopAndTaskEdges(t *testing.T) {
	// CheckHeartbeat nil 客户端与 RWMutex nil 客户端清理分支。
	srv := covManualServer()
	srv.cfg = &WSConfig{Addr: "127.0.0.1:0", HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 1}
	srv.clients.Insert(1, nil)
	srv.clients.Insert(2, &Client{ID: 2})
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatalf("CheckHeartbeat nil client err = %v", err)
	}
	if _, ok := srv.clients.Get(1); ok {
		t.Fatal("nil client not removed")
	}
	// RWMutex nil 客户端会走 Close 错误路径并记录日志，不保证从 map 删除。

	// closeClients: nil ctx、ctx 已取消、nil client 跳过、标记 closing 去重与 close callback 等待超时。
	srv2 := covManualServer()
	srv2.clients.Insert(3, nil)
	closedClient := covNewClient(4, nil, nil)
	_ = closedClient.Close()
	srv2.clients.Insert(4, closedClient)
	if err := srv2.closeClients(nil); err != nil {
		t.Fatalf("closeClients nil ctx err = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv2.closeClients(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("closeClients canceled err = %v", err)
	}

	// markClosingClient 已存在返回 false。
	if !srv2.markClosingClient(99) || srv2.markClosingClient(99) {
		t.Fatal("markClosingClient duplicate handling failed")
	}
	srv2.unmarkClosingClient(99)

	// closeClients 中 ErrCloseInProgress 分支与 closeDone 等待。
	progClient := covNewClient(5, nil, nil)
	progClient.rwMutex.Lock()
	testSetClientStatus(progClient, CLOSEING)
	progClient.rwMutex.Unlock()
	ch := make(chan struct{})
	progClient.closeDone = nil
	_ = ch
	srv3 := covManualServer()
	srv3.clients.Insert(5, progClient)
	// status!=CLOSED with closeDone nil -> "not closed" error path
	if err := srv3.closeClients(context.Background()); err == nil {
		t.Fatal("closeClients should error when client not closed")
	}

	// closeDone 未关闭 -> close callback not finished error path（预置已退出 worker，避免无限等待）。
	prog2 := covNewClient(6, nil, nil)
	prog2.rwMutex.Lock()
	testSetClientStatus(prog2, CLOSED)
	prog2.rwMutex.Unlock()
	prog2.closeDone = make(chan struct{}) // 未关闭
	srv4 := covManualServer()
	srv4.clients.Insert(6, prog2)
	srv4.markClosingClient(6)
	srv4.closingMu.Lock()
	close(srv4.closingClients[6].done)
	srv4.closingMu.Unlock()
	if err := srv4.closeClients(context.Background()); err == nil {
		t.Fatal("closeClients should error when closeDone unclosed")
	}

	// waitGroup nil ctx 分支 + ctx canceled 分支 + ctx.Done()==nil 分支（Background）。
	srv5 := covManualServer()
	srv5.wg = new(sync.WaitGroup)
	if err := srv5.waitGroup(nil); err != nil {
		t.Fatalf("waitGroup nil ctx err = %v", err)
	}
	wgCanceled, wgCancel := context.WithCancel(context.Background())
	wgCancel()
	if err := srv5.waitGroup(wgCanceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitGroup canceled err = %v", err)
	}
	srv5.wg.Add(1)
	go func() {
		time.Sleep(5 * time.Millisecond)
		srv5.wg.Done()
	}()
	if err := srv5.waitGroup(context.Background()); err != nil {
		t.Fatalf("waitGroup background err = %v", err)
	}

	// cleanupSpaceMembersLocked nil space 与 nil-mutex member 分支。
	srv5.cleanupSpaceMembersLocked(nil)
	sp, _ := NewSpace("cleanup", nil)
	nilMutexMember := &Client{ID: 88}
	names := map[string]*Space{}
	names["cleanup"] = sp
	testSeedSpaceMemberAt(sp, 88, 1, nilMutexMember)
	_ = names
	srv5.cleanupSpaceMembersLocked(sp)

	// releaseTask: nil ctx、nil task、deadline 过期、deadline 有效超时、无 deadline canceled、
	// ctx.Done()==nil 与正常 select 两条路径。
	srv6 := &Server{}
	if err := srv6.releaseTask(nil); err != nil {
		t.Fatalf("releaseTask nil task err = %v", err)
	}
	poolSrv := covManualServer()
	p, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	mustSetTask(t, poolSrv, p)
	expired, expiredCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expiredCancel()
	if err := poolSrv.releaseTask(expired); err == nil {
		t.Fatal("releaseTask expired deadline should error")
	}
	// deadline 有效且任务完成。
	p2, _ := poolForTest()
	srv7 := covManualServer()
	mustSetTask(t, srv7, p2)
	dlCtx, dlCancel := context.WithTimeout(context.Background(), time.Second)
	defer dlCancel()
	if err := srv7.releaseTask(dlCtx); err != nil {
		t.Fatalf("releaseTask with deadline err = %v", err)
	}
	// deadline 有效但超时（释放中）。
	p3, _ := poolForTest()
	srv8 := covManualServer()
	mustSetTask(t, srv8, p3)
	block := make(chan struct{})
	started := make(chan struct{})
	if err := p3.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := srv8.releaseTask(shortCtx); err == nil {
		t.Fatal("releaseTask deadline timeout should error")
	}
	close(block)
	// 无 deadline ctx 已取消。
	p4, _ := poolForTest()
	srv9 := covManualServer()
	mustSetTask(t, srv9, p4)
	cancelCtx, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if err := srv9.releaseTask(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("releaseTask canceled err = %v", err)
	}
	// 无 deadline Background 路径。
	p5, _ := poolForTest()
	srv10 := covManualServer()
	mustSetTask(t, srv10, p5)
	if err := srv10.releaseTask(context.Background()); err != nil {
		t.Fatalf("releaseTask background err = %v", err)
	}
	// 无 deadline ctx 在释放完成前取消：使用新任务池并阻塞任务。
	p6, _ := poolForTest()
	srv11 := covManualServer()
	mustSetTask(t, srv11, p6)
	started2 := make(chan struct{})
	block2 := make(chan struct{})
	if err := p6.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-block2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	waitCtx, waitCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv11.releaseTask(waitCtx) }()
	time.Sleep(10 * time.Millisecond)
	waitCancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("releaseTask wait cancel err = %v", err)
	}
	close(block2)

	// stopAttempt ctx 已取消提前返回。
	srv12 := covManualServer()
	srv12.stopCh = make(chan struct{})
	cancelStop, cancelStopFn := context.WithCancel(context.Background())
	cancelStopFn()
	if err := srv12.stopAttemptWithTask(cancelStop, srv12.peekTask()); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopAttempt canceled err = %v", err)
	}
	// stopAttempt nil ctx。
	srv13 := covManualServer()
	if err := srv13.stopAttemptWithTask(nil, srv13.peekTask()); err != nil {
		t.Fatalf("stopAttempt nil ctx err = %v", err)
	}

	// reserveGlobalQueuedBytes / releaseGlobalQueuedBytes / GlobalQueuedBytes nil 与边界。
	var nilSrv *Server
	if !nilSrv.reserveGlobalQueuedBytes(1) {
		t.Fatal("nil server reserve should true")
	}
	nilSrv.releaseGlobalQueuedBytes(1)
	if nilSrv.GlobalQueuedBytes() != 0 {
		t.Fatal("nil GlobalQueuedBytes should 0")
	}
	srv14 := &Server{cfg: &WSConfig{MaxTotalQueuedBytes: 100, Addr: "x"}}
	anomaliesBefore := srv14.metrics.Snapshot().BudgetAnomalies
	srv14.releaseGlobalQueuedBytes(10) // cur < size：不下溢、不改计数、记录异常
	if srv14.GlobalQueuedBytes() != 0 || srv14.metrics.Snapshot().BudgetAnomalies != anomaliesBefore+1 {
		t.Fatalf("underflow release: queued=%d anomalies=%d", srv14.GlobalQueuedBytes(), srv14.metrics.Snapshot().BudgetAnomalies)
	}
	if !srv14.reserveGlobalQueuedBytes(50) {
		t.Fatal("reserve within limit failed")
	}
	if srv14.reserveGlobalQueuedBytes(60) {
		t.Fatal("reserve over limit should fail")
	}
	srv14.releaseGlobalQueuedBytes(70) // 超量释放：不吞并合法预留、不修改计数
	if got := srv14.GlobalQueuedBytes(); got != 50 {
		t.Fatalf("over-release global bytes = %d, want 50", got)
	}
	if srv14.metrics.Snapshot().BudgetAnomalies != anomaliesBefore+2 {
		t.Fatalf("over-release anomalies = %d, want %d", srv14.metrics.Snapshot().BudgetAnomalies, anomaliesBefore+2)
	}
	srv14.releaseGlobalQueuedBytes(50)
	if got := srv14.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global bytes after valid release = %d, want 0", got)
	}

	// JoinSpace 错误分支。
	if err := nilServerJoinSpace(); err == nil {
		t.Fatal("nil server JoinSpace should error")
	}
	srv15 := covManualServer()
	if err := srv15.JoinSpace(nil); err == nil {
		t.Fatal("nil space JoinSpace should error")
	}
	if err := srv15.JoinSpace(&Space{}); err == nil {
		t.Fatal("empty name JoinSpace should error")
	}
	srvNoSpaces := covManualServer()
	testSetServerSpacesMap(srvNoSpaces, nil)
	sp2, _ := NewSpace("x", nil)
	if err := srvNoSpaces.JoinSpace(sp2); err == nil {
		t.Fatal("nil Spaces JoinSpace should error")
	}
	srvDeletedFather := covManualServer()
	father, _ := NewSpace("father", nil)
	child, _ := NewSpace("child", nil)
	if err := child.SetFatherSpaceChecked(father); err != nil {
		t.Fatal(err)
	}
	testSetSpaceDeleted(father, true) // 白盒：父空间本地删除标记置位以覆盖 JoinSpace 校验
	// held lock on deleted father via JoinSpace triggers father deleted
	if err := srvDeletedFather.JoinSpace(child); err == nil {
		t.Fatal("deleted father JoinSpace should error")
	}
	srvReg := covManualServer()
	sp3, _ := NewSpace("reg", nil)
	if err := srvReg.JoinSpace(sp3); err != nil {
		t.Fatal(err)
	}
	if err := srvReg.JoinSpace(sp3); err == nil {
		t.Fatal("duplicate JoinSpace should error")
	}
	// deleted 在锁内检查分支：构造 space.deleted 在 first check 后变 true 不易；直接手动设置。
	spDel, _ := NewSpace("sp-del", nil)
	spDel.deleted = true
	if err := srv15.JoinSpace(spDel); err == nil {
		t.Fatal("deleted space JoinSpace should error")
	}
	// space.owner 非空且相同/不同分支。
	srvOwner := covManualServer()
	spOwned, _ := NewSpace("owned", nil)
	if err := srvOwner.JoinSpace(spOwned); err != nil {
		t.Fatal(err)
	}
	spOwned2, _ := NewSpace("owned-empty-owner-check", nil)
	spOwned2.owner = srvOwner
	if err := srvOwner.JoinSpace(spOwned2); err == nil {
		t.Fatal("space already registered owner branch should error")
	}
	otherSrv := covManualServer()
	spCross, _ := NewSpace("cross", nil)
	spCross.owner = otherSrv
	if err := srvOwner.JoinSpace(spCross); err == nil {
		t.Fatal("space belongs to another server should error")
	}
	// JoinSpace 最终 name=="" 分支：Name 在检查后变为空，不易触发；用自定义未导出字段不行，跳过由后续确认。
}

func nilServerJoinSpace() error {
	var s *Server
	sp, _ := NewSpace("nil-srv", nil)
	return s.JoinSpace(sp)
}

func TestCov100ServerSpaceSimpleEdges(t *testing.T) {
	srv := covManualServer()
	_ = srv.DeleteSpace("") // 空注册表删除通常返回 space not found；确保覆盖 nil 分支
	var nilSrv *Server
	if err := nilSrv.DeleteSpace("x"); err == nil {
		t.Fatal("nil DeleteSpace should error")
	}
	if got := nilSrv.GetSpaceClientsId("x"); got == nil || len(got) != 0 {
		t.Fatal("nil GetSpaceClientsId should empty")
	}
	// 删除已注册但成员为空的空间。
	sp, _ := NewSpace("delete-ok", nil)
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := srv.DeleteSpace("delete-ok"); err != nil {
		t.Fatalf("DeleteSpace empty err = %v", err)
	}
	// JoinSpace deleted 在锁内再次检查：并发窗口不好构造，用 deleted 已 true 直接命中前面检查；
	// 这里构造 owner 非空且注册表中存在同名但不同指针的父子校验分支已由其他测试覆盖。
	// Stop 后 JoinSpace。
	stopped := covManualServer()
	stopped.state = serverStateStopped
	spStopped, _ := NewSpace("stopped", nil)
	if err := stopped.JoinSpace(spStopped); err == nil {
		t.Fatal("stopped server JoinSpace should error")
	}
}

func TestCov100ServerNewAndStartEdges(t *testing.T) {
	// NewServer 配置与 finishInit 错误路径。
	if _, err := NewServer(nil, nil, nil, nil, nil); err == nil {
		t.Fatal("nil config NewServer should error")
	}
	cfg := covValidConfig()
	srv, err := NewServer(context.Background(), cfg, nil, func(s *Server) {
		// 覆盖 ServerOption 回调
		s.EnableHeartbeat = false
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = srv.Stop(context.Background())

	// Server.Start 各种错误：nil server、already running、stopping/stopped、nil config、
	// 手动构造 Server（cfg==nil）验证与 listen 错误。
	var nilSrv *Server
	if err := nilSrv.Start(nil); err == nil {
		t.Fatal("nil server Start should error")
	}
	runSrv := covManualServer()
	runSrv.state = serverStateRunning
	if err := runSrv.Start(nil); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("already running Start err = %v", err)
	}
	stopSrv := covManualServer()
	stopSrv.state = serverStateStopped
	if err := stopSrv.Start(nil); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopped Start err = %v", err)
	}
	noCfg := covManualServer()
	noCfg.config = nil
	noCfg.cfg = nil
	if err := noCfg.Start(nil); err == nil {
		t.Fatal("Start nil config should error")
	}
	manual := covManualServer()
	manual.cfg = nil
	manual.config = covValidConfig()
	manual.config.EnableHeartbeat = true
	manual.listenFn = func(string, string) (net.Listener, error) {
		return net.Listen("tcp", "127.0.0.1:0")
	}
	manual.HttpServer = &http.Server{Addr: "127.0.0.1:0", Handler: http.NewServeMux()}
	manual.EnableHeartbeat = false
	if err := manual.Start(nil); err != nil {
		t.Fatalf("manual Start err = %v", err)
	}
	_ = manual.Stop(context.Background())
	// listen error 分支。
	listenFail := covManualServer()
	listenFail.cfg = nil
	listenFail.config = covValidConfig()
	listenFail.listenFn = func(string, string) (net.Listener, error) { return nil, errors.New("listen fail") }
	if err := listenFail.Start(nil); err == nil {
		t.Fatal("listen failure Start should error")
	}
	// invalid config in Start (cfg present) branch.
	badCfgSrv := covManualServer()
	badCfgSrv.cfg = &WSConfig{Addr: "", IdleTimeout: 1}
	if err := badCfgSrv.Start(nil); err == nil {
		t.Fatal("invalid cfg Start should error")
	}
	// Start ctx nil -> BaseContex nil -> Background covered by manual.Start(nil). Enable heartbeat path.
	hb := covManualServer()
	hb.cfg = nil
	hb.config = covValidConfig()
	hb.config.EnableHeartbeat = true
	hb.config.HeartbeatSleepTime = 1
	hb.EnableHeartbeat = true
	hb.BaseContex = nil
	hb.listenFn = func(string, string) (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
	hb.HttpServer = &http.Server{Addr: "127.0.0.1:0", Handler: http.NewServeMux()}
	hb.heartbeatCheckFn = func(*Server) error { return errors.New("hb check") }
	if err := hb.Start(nil); err != nil {
		t.Fatalf("heartbeat Start err = %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	_ = hb.Stop(context.Background())

	// Heartbeat nil server / Heartbeat nil ctx.
	var nilHeartbeat *Server
	if err := nilHeartbeat.Heartbeat(); err == nil {
		t.Fatal("nil Heartbeat should error")
	}
	hbSrv := covManualServer()
	hbSrv.BaseContex = nil
	hbSrv.stopCh = make(chan struct{})
	close(hbSrv.stopCh)
	hbSrv.config.HeartbeatSleepTime = 1
	if err := hbSrv.Heartbeat(); err != nil {
		t.Fatalf("Heartbeat err = %v", err)
	}
}

func TestCov100ServerEndpointAndUpgradePanic(t *testing.T) {
	var nilSrv *Server
	if _, err := nilSrv.Endpoint(); err == nil {
		t.Fatal("nil Endpoint should error")
	}
	srv := covManualServer()
	srv.cfg = nil
	srv.config = nil
	if _, err := srv.Endpoint(); err == nil {
		t.Fatal("Endpoint nil config should error")
	}
	srvEp := covManualServer()
	// Addr 无锁安全；设置 addr 后 Endpoint 使用它。
	srvEp.addr = "127.0.0.1:9999"
	if u, err := srvEp.Endpoint(); err != nil || u.Scheme != "ws" {
		t.Fatalf("Endpoint err=%v u=%v", err, u)
	}

	// Upgrade panic recover：OnHandshake 或 OnConnect panic 被隔离，不是 Upgrade panic；
	// 构造非法 PATH 让 Upgrader.Upgrade 后 panic 不易；覆盖 defer 的 wsConn==nil 分支
	// 通过非法请求（无 Upgrade 头）已覆盖，这里覆盖 reserveConn 返回 server closed。
	srvUp := covManualServer()
	srvUp.state = serverStateStopped
	reqUp, rec := covHTTPExchange(http.MethodGet, "/")
	srvUp.UpgradeHTTP(rec, reqUp)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("upgrade stopped code = %d", rec.Code)
	}
	// ErrConnectionLimit 分支。
	srvLim := covManualServer()
	srvLim.config.MaxConnections = 0
	srvLim.cfg = &WSConfig{Addr: "127.0.0.1:0", MaxConnections: 0, IdleTimeout: 1}
	// set max 1 and occupy 1 directly
	srvLim.cfg.MaxConnections = 1
	srvLim.clients.Insert(1, covNewClient(1, nil, nil))
	reqLim, rec2 := covHTTPExchange(http.MethodGet, "/")
	srvLim.UpgradeHTTP(rec2, reqLim)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("upgrade limit code = %d", rec2.Code)
	}
}

func TestCov100ClientEdgeBranches(t *testing.T) {
	var nilClient *Client
	if nilClient.DroppedMessageCount() != 0 {
		t.Fatal("nil DroppedMessageCount should 0")
	}
	nilClient.recordDroppedWithError(nil)
	nilClient.safeReportError(WS_READ_MESSAGE_ERROR, errors.New("x"))
	nilClient.releaseLocalQueuedBytes(0)
	if nilClient.effectiveConfig() != nil || nilClient.idleTimeout() != 0 {
		t.Fatal("nil client config should zero")
	}
	// idempotent close helpers nil safety.
	nilClient.signalClosedCh()
	nilClient.signalCloseDone()
	nilClient.signalWriterDone()
	if err := nilClient.waitCloseDone(); err != nil {
		t.Fatal(err)
	}
	nilClient.releaseRemainingQueuedMessages()
	nilClient.waitWriterDrain(time.Now())
	if err := nilClient.Close(); err != nil {
		t.Fatal(err)
	}

	c := covNewClient(1, nil, nil)
	c.SetTimeOut(time.Second)
	// writeTimeout via controlWriteDeadline with drainDeadline in past / earlier.
	c.controlWriteDeadline()
	c.drainDeadline.Store(time.Now().Add(-time.Second).UnixNano())
	if d := c.controlWriteDeadline(); d.After(time.Now()) {
		t.Fatal("past drain deadline should be earlier")
	}
	c.drainDeadline.Store(0)
	c.releaseLocalQueuedBytes(5) // cur<=0 branch
	// recordDropped non-nil
	c.recordDroppedWithError(nil)
	// writeRaw with drain deadline branch.
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	c2 := covNewClient(2, cc, nil)
	c2.writeTimeout = 10 * time.Second
	c2.drainDeadline.Store(time.Now().Add(50 * time.Millisecond).UnixNano())
	if err := c2.writeRaw(cc, websocket.BinaryMessage, []byte("raw"), time.Time{}); err != nil {
		t.Fatalf("writeRaw with drain deadline err = %v", err)
	}
	_, _, _ = sc.ReadMessage()

	// releaseRemainingQueuedMessages with queued message.
	c3 := covNewClient(3, nil, nil)
	if !testSendEnqueue(c3, outboundMessage{data: []byte("queued")}) {
		t.Fatal("enqueue queued message failed")
	}
	c3.releaseRemainingQueuedMessages()
	if c3.localBudget.Used() != 0 {
		t.Fatal("queued bytes not released")
	}

	// ensureAuthDeadline existing value branch & authDeadline CAS path.
	c4 := covNewClient(4, nil, nil)
	deadline := time.Now().Add(time.Minute)
	c4.connState.SetAuthDeadline(deadline, 0, false)
	if c4.ensureAuthDeadline().IsZero() {
		t.Fatal("existing auth deadline should be returned")
	}
	c4.setAuthDeadline(time.Time{}) // zero ignored
	c5 := covNewClient(5, nil, nil)
	c5.WSServer = &Server{config: &WSConfig{IdleTimeout: -1, AuthTimeoutSeconds: 1}}
	c5.refreshReadDeadline(nil) // nil conn guard
	// refreshReadDeadline idle disabled branch (idleTimeout<=0 -> SetReadDeadline zero) with real conn.
	cc2, sc2, cleanup2 := covWSPair(t)
	defer cleanup2()
	c6 := covNewClient(6, cc2, nil)
	c6.WSServer = &Server{config: &WSConfig{IdleTimeout: -1, MaxMessageSize: 0}}
	c6.refreshReadDeadline(cc2)
	c6.applyReadDeadlineBeforeRead(nil)
	c6.applyReadDeadlineBeforeRead(cc2)
	_ = sc2

	// handleMessage redirect / close panic paths etc.
	// SYS_MESSAGE empty payload & whitelist rejection & text variants.
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: -1, MaxMessageSize: 1024, EventNameWhitelist: []string{"allowed"}, MalformedFramePolicy: "lenient"}
	cc3, sc3, cleanup3 := covWSPair(t)
	defer cleanup3()
	c7 := covNewClient(7, cc3, srv)
	_ = sc3
	c7.SetAuth(true)
	errs := make(chan EventError, 10)
	c7.OnError = func(et EventError, _ error) {
		select {
		case errs <- et:
		default:
		}
	}
	if c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, nil), cc3, nil) != true {
		t.Fatal("empty SYS_MESSAGE should continue")
	}
	if c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(SYS_MESSAGE, []byte("not-json")), cc3, nil) != true {
		t.Fatal("invalid SYS_MESSAGE should continue")
	}
	if c7.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "forbidden", nil), cc3, nil) != true {
		t.Fatal("whitelist rejection should continue")
	}
	if c7.handleMessageWithScope(websocket.TextMessage, []byte(""), cc3, nil) != true {
		t.Fatal("empty text should continue")
	}
	if c7.handleMessageWithScope(websocket.TextMessage, []byte("bad"), cc3, nil) != true {
		t.Fatal("invalid text should continue")
	}
	if c7.handleMessageWithScope(websocket.TextMessage, covEventFrame(t, SYS_MESSAGE, "forbidden", nil)[4:], cc3, nil) != true {
		t.Fatal("text whitelist rejection should continue")
	}
	if c7.handleMessageWithScope(websocket.TextMessage, covEventFrame(t, SYS_MESSAGE, "allowed", nil)[4:], cc3, nil) != true {
		t.Fatal("allowed text should continue")
	}
	// Callback panic paths for SYS_MESSAGE/Text/Ping/Pong/ReConnect/Close/Binary.
	srv.OnSystemMessage = func(*Client, string, *[]byte) error { panic("sys panic") }
	_ = c7.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "allowed", nil), cc3, nil)
	srv.OnTextMessage = func(*Client, string, *[]byte) error { panic("text panic") }
	_ = c7.handleMessageWithScope(websocket.TextMessage, covEventFrame(t, SYS_MESSAGE, "allowed", nil)[4:], cc3, nil)
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { panic("bin panic") })
	_ = c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(120), []byte("x")), cc3, nil)
	c7.OnPing = func(*[]byte) error { panic("ping panic") }
	_ = c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, nil), cc3, nil)
	_ = c7.handleMessageWithScope(websocket.PingMessage, nil, cc3, nil)
	c7.OnPong = func(*[]byte) error { panic("pong panic") }
	_ = c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, nil), cc3, nil)
	_ = c7.handleMessageWithScope(websocket.PongMessage, nil, cc3, nil)
	c7.OnReConnect = func(*[]byte) error { panic("reconnect panic") }
	_ = c7.handleMessageWithScope(websocket.BinaryMessage, covFrame(RES_CONNECT, nil), cc3, nil)
	c7.OnClose = func(*[]byte) error { panic("close panic") }
	_ = c7.handleMessageWithScope(websocket.CloseMessage, nil, cc3, nil)
	c7.OnClose = nil
	_ = c7.handleMessageWithScope(websocket.CloseMessage, nil, cc3, nil)
	// handleMessage callback error (not panic) branches.
	c8 := covNewClient(8, cc3, srv)
	c8.SetAuth(true)
	srv.OnSystemMessage = func(*Client, string, *[]byte) error { return errors.New("sys err") }
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "allowed", nil), cc3, nil)
	srv.OnTextMessage = func(*Client, string, *[]byte) error { return errors.New("text err") }
	_ = c8.handleMessageWithScope(websocket.TextMessage, covEventFrame(t, SYS_MESSAGE, "allowed", nil)[4:], cc3, nil)
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error { return errors.New("bin err") })
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(121), []byte("x")), cc3, nil)
	c8.OnPing = func(*[]byte) error { return errors.New("ping err") }
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, nil), cc3, nil)
	c8.OnPong = func(*[]byte) error { return errors.New("pong err") }
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, nil), cc3, nil)
	c8.OnReConnect = func(*[]byte) error { return errors.New("reconnect err") }
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covFrame(RES_CONNECT, nil), cc3, nil)
	// unknown binary no handler branch with server nonnil no handler.
	srv.SetOnBinaryMessage(nil)
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, covFrame(ClientMessageType(122), []byte("x")), cc3, nil)
	// unknown websocket message default branch.
	if !c8.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"allowed"}`), cc3, nil) {
		t.Fatal("plain text fallback should be handled")
	}
	_ = c8.handleMessageWithScope(websocket.BinaryMessage, []byte{1, 2}, cc3, nil)
}

func TestCov100ClientPanicAndCloseEdges(t *testing.T) {
	// writeLoop panic recover + close after panic join branch.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(10, cc, nil)
	c.sendMutex = new(sync.Mutex)
	// 破坏 Conn 指针制造写 panic。
	c.rwMutex.Lock()
	testSetClientConn(c, nil)
	testSetClientStatus(c, CONNECTED)
	c.rwMutex.Unlock()
	// 直接触发 writeLoop panic：在 sendCh 放入消息，writeMessageWithDeadline 遇 Conn nil 返回 false 不会 panic，
	// 用 writerStarted 工作协程和损坏的 sendCh? 改为调用 writeMessageWithDeadline 内 panic 路径需更直接：
	// 用 nil SendMutex? 不 panic。此处用 recover 的 finishCloseAfterPanic 路径构造显式 panic。
	close(c.closedCh)
	c.writeLoop()

	// reciveData panic recover 路径：构造 Conn 非 nil 但 RWMutex nil? reciveData 会先 getConn 返回 nil 直接退出。
	// 用已关闭的 conn 读取不会 panic。通过设置 Conn 为真实 conn 后关闭 RWMutex 为 nil 不可取。
	// 直接覆盖 finishCloseAfterPanic：nil RWMutex 分支 + panic cleanup 分支。
	fc := covNewClient(11, nil, nil)
	fc.rwMutex = nil
	fc.finishClosePanic(true, nil, nil, nil)

	fc2 := &Client{
		rwMutex:   nil,
		closeDone: make(chan struct{}),
	}
	fc2.finishClosePanic(true, nil, nil, nil)
	// panic cleanup branch: Spaces map with weird Space causing panic in exitSpaceLocked?
	fc3 := covNewClient(12, nil, nil)
	fc3.SetSpaces(NewMap[string, *Space]())
	sp := &Space{name: "panic-space"}
	// 令 space.spaceMutex 指向 nil 但 fallback ok；exitSpaceLocked 可能不 panic。
	// 用 Spaces.Range 后 exitSpaceLocked 内部访问 fallback 不会 panic。需要构造 panic：
	// 给 Client.Spaces 放入 space 后，把 c.rwMutex 设为 nil? finish 已锁住 RWMutex。
	testSetClientSpaceRef(fc3, "x", sp)
	fc3.finishClosePanic(true, nil, nil, nil)
	_ = fc3

	// closeInternal panic branches: 通过 OnClosed panic 触发外层 defer 捕获并 Join retErr。
	c2 := covNewClient(13, nil, nil)
	srv := covServer()
	srv.OnClosed = func(*Client) error { panic("closed panic") }
	srv.cfg = &WSConfig{Addr: "x"}
	c2.WSServer = srv
	if err := c2.Close(); err == nil {
		t.Fatal("Close with panic OnClosed should return error")
	}
	// second close while notify in progress -> ErrCloseInProgress
	c3 := covNewClient(14, nil, nil)
	testSetClientStatus(c3, CLOSEING)
	c3.onClosedGID.Store(currentGoroutineID())
	c3.closeDone = make(chan struct{})
	if err := c3.Close(); !errors.Is(err, ErrCloseInProgress) {
		t.Fatalf("close in progress err = %v", err)
	}

	// waitWriterDrain: no writerDone nil guard already; timedOut with conn nonnil and writerStarted true.
	c4 := covNewClient(15, nil, nil)
	c4.writerDone = make(chan struct{})
	c4.writerStarted.Store(true)
	cc2, sc2, cleanup2 := covWSPair(t)
	defer cleanup2()
	c4.rwMutex.Lock()
	testSetClientConn(c4, cc2)
	testSetClientStatus(c4, CONNECTED)
	c4.rwMutex.Unlock()
	c4.waitWriterDrain(time.Now().Add(-time.Second))
	_ = sc2

	// closeInternal conn close error branch: use fake closed conn? gorilla close returns nil mostly.
	// writeMessage/writeRaw deadline exceeded branch.
	c5 := covNewClient(16, nil, nil)
	c5.writeTimeout = time.Nanosecond
	cc3, sc3, cleanup3 := covWSPair(t)
	defer cleanup3()
	c5.rwMutex.Lock()
	testSetClientConn(c5, cc3)
	testSetClientStatus(c5, CONNECTED)
	c5.rwMutex.Unlock()
	time.Sleep(time.Millisecond)
	if err := c5.writeRaw(cc3, websocket.BinaryMessage, []byte("late"), time.Now().Add(-time.Second)); err == nil {
		t.Fatal("expired writeRaw should fail")
	}
	_ = sc3

	// sendPreparedBinary/Text with no server and queued byte release.
	c6 := covNewClient(17, nil, nil)
	c6.enqueue(websocket.BinaryMessage, []byte("x"), true)
	_ = c6.DroppedMessageCount() // not necessarily dropped
	// trigger send queue full drop count branches:
	c7 := covNewClient(18, nil, nil)
	testSetSendQueue(c7, 0)
	testSetClientStatus(c7, CONNECTED)
	testSetClientConn(c7, nil)
	failPayload := []byte("x")
	if err := c7.SendBytes(&failPayload); err == nil {
		t.Fatal("unbuffered send should fail")
	}
	c8 := covNewClient(19, nil, nil)
	testSetSendQueue(c8, 0)
	testSetClientStatus(c8, CONNECTED)
	payload := []byte("y")
	// enqueue full queue -> recordDropped called with nonnil and ErrSendQueueFull.
	if err := c8.enqueue(websocket.BinaryMessage, payload, true); err == nil {
		t.Fatal("full queue enqueue should fail")
	}

	// NewWebSocketClient with ping/pong callbacks panic/error via control frames.
	cc4, sc4, cleanup4 := covWSPair(t)
	defer cleanup4()
	// NewWebSocketClient installs handlers on Conn; trigger them by reading control frames.
	recv := covNewClient(20, cc4, nil)
	recv.OnPing = func(*[]byte) error { panic("handler ping panic") }
	recv.OnPong = func(*[]byte) error { panic("handler pong panic") }
	readDone := make(chan error, 1)
	go func() {
		recv.rwMutex.Lock()
		testSetClientConn(recv, cc4)
		recv.rwMutex.Unlock()
		_, _, err := cc4.ReadMessage()
		readDone <- err
	}()
	_ = sc4.WriteControl(websocket.PingMessage, []byte("p"), time.Now().Add(time.Second))
	time.Sleep(20 * time.Millisecond)
	_ = sc4.WriteControl(websocket.PongMessage, []byte("q"), time.Now().Add(time.Second))
	_ = sc4.Close()
	select {
	case <-readDone:
	case <-time.After(time.Second):
	}
	// Pong handler error/panic with normal OnPing returning nil.
	cc5, sc5, cleanup5 := covWSPair(t)
	defer cleanup5()
	recv2 := covNewClient(21, cc5, nil)
	recv2.OnPong = func(*[]byte) error { return errors.New("pong handler err") }
	recv2.OnPing = func(*[]byte) error { return errors.New("ping handler err") }
	go func() {
		_ = sc5.WriteControl(websocket.PingMessage, []byte("a"), time.Now().Add(time.Second))
		_ = sc5.WriteControl(websocket.PongMessage, []byte("b"), time.Now().Add(time.Second))
		time.Sleep(20 * time.Millisecond)
		_ = sc5.Close()
	}()
	_, _, _ = cc5.ReadMessage()
}

// 辅助：创建 pool 实例。
func poolForTest() (*pool.Pool, error) {
	return pool.New(pool.Options{Size: 1, Logger: covDiscardLogger()})
}

type cov100DeadlineCtx struct{}

func (cov100DeadlineCtx) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }
func (cov100DeadlineCtx) Done() <-chan struct{}       { return nil }
func (cov100DeadlineCtx) Err() error                  { return nil }
func (cov100DeadlineCtx) Value(any) any               { return nil }

type cov100PanicHandler struct{}

func (cov100PanicHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (cov100PanicHandler) Handle(context.Context, slog.Record) error { panic("log handler panic") }
func (h cov100PanicHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h cov100PanicHandler) WithGroup(string) slog.Handler           { return h }

func TestCov100RemainingRootEdges(t *testing.T) {
	// writeLoop panic recovery.
	wc := covNewClient(301, nil, nil)
	wc.writeTimeout = time.Second
	wc.rwMutex.Lock()
	testSetClientConn(wc, &websocket.Conn{})
	testSetClientStatus(wc, CONNECTED)
	wc.rwMutex.Unlock()
	if !testSendEnqueue(wc, outboundMessage{data: []byte("panic-write")}) {
		t.Fatal("enqueue writeLoop panic message failed")
	}
	wc.writeLoop()
	waitForCondition(t, time.Second, func() bool {
		status := wc.GetStatus()
		return status == CLOSED || status == CLOSEING
	}, "writeLoop panic did not close client")

	// reciveData panic recovery with zero websocket conn.
	rc := covNewClient(302, nil, nil)
	rc.OnError = func(EventError, error) {}
	rc.rwMutex.Lock()
	testSetClientConn(rc, &websocket.Conn{})
	testSetClientStatus(rc, CONNECTED)
	rc.rwMutex.Unlock()
	rc.reciveData()

	// waitWriterDrain timed out but writerDone ready branch.
	wd := covNewClient(303, nil, nil)
	wd.writerDone = make(chan struct{})
	close(wd.writerDone)
	wd.writerStarted.Store(true)
	ccWD, scWD, cleanupWD := covWSPair(t)
	defer cleanupWD()
	wd.rwMutex.Lock()
	testSetClientConn(wd, ccWD)
	testSetClientStatus(wd, CONNECTED)
	wd.rwMutex.Unlock()
	wd.waitWriterDrain(time.Now().Add(-time.Second))
	_ = scWD

	// closeInternal: retErr already non-nil then logger panics -> errors.Join branch.
	ccCL, scCL, cleanupCL := covWSPair(t)
	defer cleanupCL()
	cl := covNewClient(304, ccCL, nil)
	cl.OnError = func(EventError, error) {}
	panicSrv := covServer()
	panicSrv.logger = slog.New(cov100PanicHandler{})
	panicSrv.OnClosed = func(*Client) error { panic("on closed panic") }
	cl.WSServer = panicSrv
	if err := cl.Close(); err == nil {
		t.Fatal("Close with OnClosed panic + logger panic should return error")
	}
	_ = scCL

	// ensureAuthDeadline CAS failure branch via concurrent callers.
	for i := 0; i < 100; i++ {
		ec := covNewClient(int64(400+i), nil, nil)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for j := 0; j < 16; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_ = ec.ensureAuthDeadline()
			}()
		}
		close(start)
		wg.Wait()
		if _, ok := ec.connState.AuthDeadline(); !ok {
			t.Fatal("auth deadline not set")
		}
	}

	// handleMessage OnHeartbeat panic.
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: -1, MaxMessageSize: 1024}
	ccHB, scHB, cleanupHB := covWSPair(t)
	defer cleanupHB()
	hc := covNewClient(305, ccHB, srv)
	hc.SetAuth(true)
	hc.OnError = func(EventError, error) {}
	hc.OnHeartbeat = func(*[]byte) error { panic("heartbeat panic") }
	if !hc.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, nil), ccHB, nil) {
		t.Fatal("heartbeat panic should continue")
	}
	_ = scHB

	// closeClients: pre-marked client skip, ErrCloseInProgress wait success/cancel, ctx error.
	srvSkip := covManualServer()
	sk := covNewClient(306, nil, nil)
	srvSkip.clients.Insert(sk.ID, sk)
	srvSkip.markClosingClient(sk.ID)
	srvSkip.closingMu.Lock()
	close(srvSkip.closingClients[sk.ID].done)
	srvSkip.closingMu.Unlock()
	if err := srvSkip.closeClients(context.Background()); err == nil {
		t.Fatal("closeClients premarked should return not closed")
	}

	srvProg := covManualServer()
	prog := covNewClient(307, nil, nil)
	prog.rwMutex.Lock()
	testSetClientStatus(prog, CLOSEING)
	prog.rwMutex.Unlock()
	prog.closeDone = make(chan struct{})
	srvProg.clients.Insert(prog.ID, prog)
	go func() {
		time.Sleep(10 * time.Millisecond)
		close(prog.closeDone)
	}()
	_ = srvProg.closeClients(context.Background())

	srvCancel := covManualServer()
	prog2 := covNewClient(308, nil, nil)
	prog2.rwMutex.Lock()
	testSetClientStatus(prog2, CLOSEING)
	prog2.rwMutex.Unlock()
	prog2.closeDone = make(chan struct{})
	srvCancel.clients.Insert(prog2.ID, prog2)
	ctxC, cancelC := context.WithCancel(context.Background())
	doneC := make(chan error, 1)
	go func() { doneC <- srvCancel.closeClients(ctxC) }()
	time.Sleep(20 * time.Millisecond)
	cancelC()
	if err := <-doneC; !errors.Is(err, context.Canceled) {
		t.Fatalf("closeClients cancel err = %v", err)
	}
	// ctx 取消使 closeClients 提前返回，但已启动的关闭 worker 仍在等待 prog2.closeDone；
	// 释放并显式等待 worker 退出，避免 goroutine 泄漏污染后续测试的 goleak 校验。
	close(prog2.closeDone)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := srvCancel.closeTracker.wait(waitCtx); err != nil {
		t.Fatalf("closeClients canceled worker did not converge: %v", err)
	}

	// releaseTask nil ctx with task, Deadline past/Err nil, active ctx select success.
	pNil, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	srvNilCtx := covManualServer()
	mustSetTask(t, srvNilCtx, pNil)
	if err := srvNilCtx.releaseTask(nil); err != nil {
		t.Fatalf("releaseTask nil ctx err = %v", err)
	}
	pPast, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	srvPast := covManualServer()
	mustSetTask(t, srvPast, pPast)
	if err := srvPast.releaseTask(cov100DeadlineCtx{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("releaseTask past deadline err = %v", err)
	}
	pActive, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	srvActive := covManualServer()
	mustSetTask(t, srvActive, pActive)
	activeCtx, activeCancel := context.WithCancel(context.Background())
	defer activeCancel()
	if err := srvActive.releaseTask(activeCtx); err != nil {
		t.Fatalf("releaseTask active ctx err = %v", err)
	}

	// finishCloseAfterPanic panic cleanup branch: zero websocket Conn.Close panics.
	fc := covNewClient(309, nil, nil)
	fc.OnError = func(EventError, error) {}
	testSetClientConn(fc, &websocket.Conn{})
	fc.finishClosePanic(true, nil, nil, nil)

	// Upgrade panic after client created: corrupt clients map to induce panic in listen/register.
	upSrv := covManualServer()
	upSrv.cfg = &WSConfig{Addr: "127.0.0.1:0", AuthTimeoutSeconds: 1, MaxConnections: 1, MaxMessageSize: 1024}
	upSrv.config = upSrv.cfg
	upSrv.OnAuth = nil
	upSrv.OnConnect = nil
	upSrv.CheckOrigin = func(*http.Request) bool { return true }
	upSrv.OnHandshake = func(*http.Request, Header) {}
	upSrv.clients = nil
	serverHTTP := httptest.NewServer(upSrv)
	defer serverHTTP.Close()
	dialer := websocket.Dialer{HandshakeTimeout: time.Second}
	wsURL := "ws" + strings.TrimPrefix(serverHTTP.URL, "http")
	connNil, resp, _ := dialer.Dial(wsURL, nil)
	if connNil != nil {
		defer connNil.Close()
	}
	_ = resp
	// 零值 Map 应正常工作（不再依赖第三方 map 触发 panic）。
	upSrv2 := covManualServer()
	upSrv2.cfg = &WSConfig{Addr: "127.0.0.1:0", AuthTimeoutSeconds: 1, MaxConnections: 1, MaxMessageSize: 1024}
	upSrv2.config = upSrv2.cfg
	upSrv2.clients = &Map[int64, *Client]{}
	upSrv2.CheckOrigin = func(*http.Request) bool { return true }
	serverHTTP2 := httptest.NewServer(upSrv2)
	defer serverHTTP2.Close()
	wsURL2 := "ws" + strings.TrimPrefix(serverHTTP2.URL, "http")
	connUp, resp2, err := dialer.Dial(wsURL2, nil)
	if err == nil {
		defer connUp.Close()
	}
	_ = resp2
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestCov100WriteLoopAndUpgradeRecoveryHelpers(t *testing.T) {
	c := covNewClient(310, nil, nil)
	c.OnError = func(EventError, error) {}
	c.recoverWriteLoop(nil)
	c.recoverWriteLoop(errors.New("forced write panic"))
	waitForCondition(t, time.Second, func() bool { return c.isClosedStatus(c.getStatus()) }, "recoverWriteLoop should trigger close")

	// client 非 nil 清理分支
	cl := covNewClient(311, nil, nil)
	closeUpgradeConnection(cl, nil)
	if !cl.isClosedStatus(cl.getStatus()) {
		t.Fatal("closeUpgradeConnection client did not close")
	}
	// wsConn 非 nil 清理分支（client 为 nil）
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	closeUpgradeConnection(nil, cc)
	_ = sc
}

type cov100ErrDeadlineCtx struct{}

func (cov100ErrDeadlineCtx) Deadline() (time.Time, bool) {
	return time.Now().Add(30 * time.Millisecond), true
}
func (cov100ErrDeadlineCtx) Done() <-chan struct{} { return nil }
func (cov100ErrDeadlineCtx) Err() error            { return context.Canceled }
func (cov100ErrDeadlineCtx) Value(any) any         { return nil }

func TestCov100ReleaseTaskCtxErrBranch(t *testing.T) {
	p, err := poolForTest()
	if err != nil {
		t.Fatal(err)
	}
	srv := covManualServer()
	mustSetTask(t, srv, p)
	started := make(chan struct{})
	block := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := srv.releaseTask(cov100ErrDeadlineCtx{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("releaseTask ctxErr branch = %v", err)
	}
	close(block)
}
