package ws

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== Space/Map round4 ====================

func TestRound4SpaceJoinNameSnapshotAndRenameRace(t *testing.T) {
	// Rename 与 Join 并发：-race 下不得出现无锁读 Name 的竞争。
	sp, err := NewSpace("rename-race", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := covNewClient(4101, nil, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			_ = sp.Rename("rename-race")
			_ = sp.currentName()
		}
	}()
	for i := 0; i < 50; i++ {
		if err := sp.Join(c); err != nil {
			// 首次加入成功，后续重复加入错误；确保错误可匹配哨兵/重复语义。
			if !strings.Contains(err.Error(), "already joined") {
				t.Fatalf("unexpected Join err = %v", err)
			}
		}
	}
	<-done

	// 并发 Rename 改名与 Join：-race 覆盖真实 Name 写路径。
	for i := 0; i < 64; i++ {
		rs, err := NewSpace("rename-join-a-"+string(rune('A'+i%26))+string(rune('a'+i/26)), nil)
		if err != nil {
			t.Fatal(err)
		}
		rc := covNewClient(int64(4200+i), nil, nil)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_ = rs.Join(rc)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = rs.Rename("rename-join-b-" + string(rune('A'+i%26)) + string(rune('a'+i/26)))
		}()
		close(start)
		wg.Wait()
	}

	// Join 认证期间 Rename：最终锁内使用新名称写入索引。
	nameRace, err := NewSpace("rename-during-auth-old", func(*Client) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	rc := covNewClient(4299, nil, nil)
	rc.SetAuth(true)
	entered := make(chan struct{})
	releaseAuth := make(chan struct{})
	nameRace.SetSpaceAuth(func(*Client) bool {
		close(entered)
		<-releaseAuth
		return true
	})
	joinDone := make(chan error, 1)
	go func() { joinDone <- nameRace.Join(rc) }()
	<-entered
	if err := nameRace.Rename("rename-during-auth-new"); err != nil {
		t.Fatalf("rename during auth: %v", err)
	}
	close(releaseAuth)
	if err := <-joinDone; err != nil {
		t.Fatalf("Join after rename: %v", err)
	}
	if rc.GetSpace("rename-during-auth-new") != nameRace || rc.GetSpace("rename-during-auth-old") != nil {
		t.Fatal("Join should index client under renamed space name")
	}

	// 同名 Rename 对有成员空间也幂等返回 nil；改名仍拒绝。
	renamed, err := NewSpace("rename-member-same", nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := covNewClient(4102, nil, nil)
	if err := renamed.Join(cm); err != nil {
		t.Fatal(err)
	}
	if err := renamed.Rename("rename-member-same"); err != nil {
		t.Fatalf("same-name Rename with members = %v", err)
	}
	if err := renamed.Rename("rename-member-new"); err == nil {
		t.Fatal("rename with members should be rejected")
	}
}

func TestRound4SpaceJoinSentinels(t *testing.T) {
	var nilSpace *Space
	c := covNewClient(4110, nil, nil)
	if err := nilSpace.Join(c); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil space Join err = %v", err)
	}
	sp, _ := NewSpace("join-sentinels", nil)
	if err := sp.Join(nil); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil client Join err = %v", err)
	}
	if err := sp.Join(&Client{}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil mutex Join err = %v", err)
	}

	deleted, _ := NewSpace("join-deleted", nil)
	deleted.markDeleted()
	if err := deleted.Join(c); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted Join err = %v", err)
	}

	closed := covNewClient(4111, nil, nil)
	supportSetStatus(closed, CLOSED)
	if err := sp.Join(closed); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("fast closed Join err = %v", err)
	}

	authSpace, _ := NewSpace("join-unauth", func(*Client) bool { return true })
	unauth := covNewClient(4112, nil, nil)
	if err := authSpace.Join(unauth); !errors.Is(err, ErrNotAuthenticated) {
		t.Fatalf("fast unauth Join err = %v", err)
	}

	// 最终锁内路径：SpaceAuth 回调内关闭客户端。
	closedDuring, _ := NewSpace("join-closed-during", func(*Client) bool { return true })
	cd := covNewClient(4113, nil, nil)
	cd.SetAuth(true)
	closedDuring.SetRequireAuth(false)
	closedDuring.SetSpaceAuth(func(cl *Client) bool {
		supportSetStatus(cl, CLOSED)
		return true
	})
	if err := closedDuring.Join(cd); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("closed during auth Join err = %v", err)
	}

	// 最终锁内路径：SpaceAuth 回调内清空 Spaces。
	nilSpaces, _ := NewSpace("join-nil-spaces", nil)
	ns := covNewClient(4114, nil, nil)
	nilSpaces.SetSpaceAuth(func(cl *Client) bool {
		// 白盒：持锁直接清空私有 spaces，避免 SetSpaces 重复加锁。
		cl.rwMutex.Lock()
		cl.spaceRefs = nil
		cl.rwMutex.Unlock()
		return true
	})
	if err := nilSpaces.Join(ns); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil spaces during auth Join err = %v", err)
	}

	// 最终锁内路径：SpaceAuth 回调内提高认证要求。
	reAuth, _ := NewSpace("join-reauth", nil)
	ra := covNewClient(4115, nil, nil)
	reAuth.SetSpaceAuth(func(*Client) bool {
		reAuth.SetRequireAuth(true)
		return true
	})
	if err := reAuth.Join(ra); !errors.Is(err, ErrNotAuthenticated) {
		t.Fatalf("reauth during Join err = %v", err)
	}

	// 最终锁内路径：SpaceAuth 回调内删除空间。
	delDuring, _ := NewSpace("join-del-during", func(*Client) bool { return true })
	dd := covNewClient(4116, nil, nil)
	dd.SetAuth(true)
	delDuring.SetRequireAuth(false)
	delDuring.SetSpaceAuth(func(*Client) bool {
		delDuring.markDeleted()
		return true
	})
	if err := delDuring.Join(dd); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted during auth Join err = %v", err)
	}
}

func TestRound4SpaceFatherAndRenameEdges(t *testing.T) {
	// 已删除空间 SetFatherSpace 静默忽略。
	deleted, _ := NewSpace("set-father-deleted", nil)
	parent, _ := NewSpace("set-father-parent", nil)
	deleted.markDeleted()
	deleted.SetFatherSpace(parent)
	if deleted.fatherSpace() != nil {
		t.Fatal("deleted space SetFatherSpace should be ignored")
	}
	// 未注册空间只允许合法父关系（自引用/已删除父拒绝）。
	child, _ := NewSpace("set-father-child", nil)
	child.SetFatherSpace(child)
	if child.fatherSpace() != nil {
		t.Fatal("unregistered self father should be ignored")
	}
	deadParent, _ := NewSpace("set-father-dead", nil)
	deadParent.markDeleted()
	child.SetFatherSpace(deadParent)
	if child.fatherSpace() != nil {
		t.Fatal("deleted father should be ignored for unregistered child")
	}

	// validateFatherRelation nil father 与 server==nil + requireRegistered 分支。
	if err := validateFatherRelation(child, nil, nil, true); err != nil {
		t.Fatalf("nil father should be allowed: %v", err)
	}
	unregParent, _ := NewSpace("validate-unreg-parent", nil)
	if err := validateFatherRelation(child, unregParent, nil, true); err == nil || !strings.Contains(err.Error(), "not registered") {
		t.Fatalf("unregistered father err = %v", err)
	}
	ownerA := covServer()
	ownerB := covServer()
	childA, _ := NewSpace("validate-child-a", nil)
	parentB, _ := NewSpace("validate-parent-b", nil)
	childA.spaceMutex.Lock()
	childA.owner = ownerA
	childA.spaceMutex.Unlock()
	parentB.spaceMutex.Lock()
	parentB.owner = ownerB
	parentB.spaceMutex.Unlock()
	if err := validateFatherRelation(childA, parentB, nil, true); err == nil || !strings.Contains(err.Error(), "another server") {
		t.Fatalf("cross owner father err = %v", err)
	}
}

func TestRound4SpaceRelationLockRetryAndPerServerCleanup(t *testing.T) {
	// lockRelation owner 变化重试分支。
	sp, _ := NewSpace("rel-lock-retry", nil)
	srv := covServer()
	sp.spaceMutex.Lock()
	sp.owner = srv
	sp.spaceMutex.Unlock()

	adapter := srv.spaceAdapter()
	adapter.relMu.Lock()
	done := make(chan func(), 1)
	go func() { done <- sp.lockRelation() }()
	time.Sleep(30 * time.Millisecond)
	sp.spaceMutex.Lock()
	sp.owner = nil
	sp.spaceMutex.Unlock()
	adapter.relMu.Unlock()
	select {
	case unlock := <-done:
		unlock()
	case <-time.After(2 * time.Second):
		t.Fatal("lockRelation retry blocked")
	}
	// 确认未遗留未注册命名空间关系锁。
	unreg := unregisteredSpaceAdapterForShadow()
	unreg.relMu.Lock()
	unreg.relMu.Unlock()

	// DeleteSpace 成员清理移出关系锁/ServerMutex：A 清理阻塞时 B 仍可删除。
	srvA := covServer()
	srvB := covServer()
	spA, _ := NewSpace("cleanup-slow-a", nil)
	if err := srvA.JoinSpace(spA); err != nil {
		t.Fatal(err)
	}
	slow := covNewClient(4120, nil, nil)
	if err := spA.Join(slow); err != nil {
		t.Fatal(err)
	}
	spB, _ := NewSpace("cleanup-fast-b", nil)
	if err := srvB.JoinSpace(spB); err != nil {
		t.Fatal(err)
	}
	slow.rwMutex.Lock()
	doneA := make(chan error, 1)
	go func() { doneA <- srvA.DeleteSpace(spA.GetName()) }()
	waitForCondition(t, time.Second, func() bool { return spA.isDeleted() }, "space A not marked deleted")
	doneB := make(chan error, 1)
	go func() { doneB <- srvB.DeleteSpace(spB.GetName()) }()
	select {
	case err := <-doneB:
		if err != nil {
			t.Fatalf("server B DeleteSpace err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("server B DeleteSpace blocked by server A member cleanup")
	}
	slow.rwMutex.Unlock()
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("server A DeleteSpace err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server A DeleteSpace did not finish")
	}
	if _, ok := spA.getClient(slow.ID); ok {
		t.Fatal("deleted space should clean member")
	}
	if slow.GetSpace(spA.GetName()) != nil {
		t.Fatal("deleted space should clean client side mapping")
	}
}

func TestRound4SpaceBroadcastAsyncCloseAndUnicastRecheck(t *testing.T) {
	if (*Client)(nil).isClosingOrClosed() {
		t.Fatal("nil client isClosingOrClosed should be false")
	}
	async := &Client{ID: 4130, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	async.asyncCloseStarted.Store(true)
	if !async.isClosingOrClosed() {
		t.Fatal("async closing client should be treated as closing")
	}
	// 慢消费者异步关闭窗口：Status 仍 CONNECTED 但 asyncCloseStarted=true，广播静默跳过。
	sp, _ := NewSpace("async-close-broadcast", nil)
	testSeedSpaceMember(sp, async.ID, async)
	if errs := sp.SendAll(0, covBinaryType, map[string]string{"k": "v"}); len(errs) != 0 {
		t.Fatalf("async closing SendAll errs = %v", errs)
	}
	payload := []byte("x")
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("async closing SendAllBytes errs = %v", errs)
	}
	if errs := sp.SendAllText(0, &payload); len(errs) != 0 {
		t.Fatalf("async closing SendAllText errs = %v", errs)
	}
	var asyncAgg broadcastErrors
	asyncAgg.addSendError(async, ErrClientClosed)
	if errs := asyncAgg.result(false); len(errs) != 0 {
		t.Fatalf("async closing append error should skip: %v", errs)
	}

	// 单播 SpaceAuth recheck 回调内删除空间/退出成员/关闭/断开连接。
	makeUnicast := func(name string, action func(sp *Space, c *Client)) (*Space, *Client) {
		var sp *Space
		armed := false
		var err error
		sp, err = NewSpace(name, func(c *Client) bool {
			if armed {
				action(sp, c)
			}
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		sp.SetRequireAuth(false)
		sp.SetRecheckAuthOnSend(true)
		c := covNewClient(4131, nil, nil)
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
		armed = true
		return sp, c
	}
	spDel, cDel := makeUnicast("unicast-recheck-del", func(sp *Space, _ *Client) { sp.markDeleted() })
	if err := spDel.SendData(cDel.ID, covBinaryType, "x"); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("unicast deleted during auth err = %v", err)
	}
	spExit, cExit := makeUnicast("unicast-recheck-exit", func(sp *Space, c *Client) { _ = c.ExitSpace(sp.GetName()) })
	if err := spExit.SendData(cExit.ID, covBinaryType, "x"); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("unicast exit during auth err = %v", err)
	}
	spClose, cClose := makeUnicast("unicast-recheck-close", func(_ *Space, c *Client) { supportSetStatus(c, CLOSED) })
	if err := spClose.SendData(cClose.ID, covBinaryType, "x"); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("unicast closed during auth err = %v", err)
	}
	spNoConn, cNoConn := makeUnicast("unicast-recheck-noconn", func(_ *Space, c *Client) { supportSetStatus(c, NO_CONN) })
	if err := spNoConn.SendData(cNoConn.ID, covBinaryType, "x"); !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf("unicast NO_CONN during auth err = %v", err)
	}
}

func TestRound4ServerSendAllSpaceIncludesIDZero(t *testing.T) {
	srv := covServer()
	sp, _ := NewSpace("server-broadcast-id0", nil)
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	clientConn, peerConn := supportNewWSPair(t)
	c0 := supportNewClient(t, 0, clientConn)
	if err := sp.Join(c0); err != nil {
		t.Fatal(err)
	}
	errs := srv.SendAllSpace(sp.GetName(), covBinaryType, map[string]string{"k": "v"})
	if len(errs) != 0 {
		t.Fatalf("SendAllSpace ID=0 errs = %v", errs)
	}
	mt, data := supportReadMessage(t, peerConn)
	if mt != websocket.BinaryMessage {
		t.Fatalf("SendAllSpace message type = %d", mt)
	}
	parsed, err := NewClientMessage(&data)
	if err != nil {
		t.Fatalf("parse SendAllSpace frame: %v", err)
	}
	if parsed.Type != covBinaryType || string(*parsed.Data) != `{"k":"v"}` {
		t.Fatalf("SendAllSpace frame = type %d data %q", parsed.Type, *parsed.Data)
	}
	// 空间自身 SendAll(0) 仍排除 ID=0 成员。
	if errs := sp.SendAll(0, covBinaryType, map[string]string{"k": "v2"}); len(errs) != 0 {
		t.Fatalf("Space.SendAll(0) errs = %v", errs)
	}
}

// ==================== 协议/配置/错误/传输 round4 ====================

func TestRound4ConfigBoundariesAndLoadConfigErrors(t *testing.T) {
	cfg := &WSConfig{Addr: "x", GoRoutineSize: -1, GoRoutineBlockSize: 1}
	err := cfg.Validate()
	if !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("go_routine_size=-1 + block>0 err = %v", err)
	}
	var werr *Error
	if !errors.As(err, &werr) || werr.Code != ConfigErrorCodeGoRoutineBlock {
		t.Fatalf("combo error code = %+v", werr)
	}

	proxyErr := (&WSConfig{Addr: "x", TrustedProxies: []string{"bad"}}).Validate()
	if !errors.Is(proxyErr, ErrConfigInvalid) {
		t.Fatalf("trusted_proxies err should match ErrConfigInvalid: %v", proxyErr)
	}
	if !strings.Contains(proxyErr.Error(), "invalid trusted proxy") {
		t.Fatalf("trusted_proxies err lost underlying cause: %v", proxyErr)
	}
	werr = nil
	if !errors.As(proxyErr, &werr) || werr.Code != ConfigErrorCodeTrustedProxies {
		t.Fatalf("trusted_proxies error fields = %+v", werr)
	}

	prefixes, err := parseTrustedProxyPrefixes([]string{"::ffff:192.0.2.0/120"})
	if err != nil {
		t.Fatalf("mapped prefix parse: %v", err)
	}
	if len(prefixes) != 1 || prefixes[0] != netip.MustParsePrefix("192.0.2.0/24") {
		t.Fatalf("mapped prefixes = %v", prefixes)
	}
	if _, err := parseTrustedProxyPrefixes([]string{"::ffff:192.0.2.0/64"}); err == nil {
		t.Fatal("IPv4-mapped prefix shorter than /96 should be rejected")
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := dir + "/" + name
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	badCases := map[string]string{
		"bad.json":      `{`,
		"trailing.json": `{"addr":"x"}{"addr":"y"}`,
		"garbage.json":  `{"addr":"x"} garbage`,
	}
	for name, content := range badCases {
		_, lerr := LoadConfig(write(name, content))
		if !errors.Is(lerr, ErrConfigInvalid) {
			t.Fatalf("LoadConfig(%s) err = %v, want ErrConfigInvalid", name, lerr)
		}
		werr = nil
		if !errors.As(lerr, &werr) || werr.Code != ConfigErrorCodeJSON || werr.Category != ErrorCategoryConfig {
			t.Fatalf("LoadConfig(%s) error fields = %+v", name, werr)
		}
	}
}

func TestRound4ProxyFailClosedAndTLSCache(t *testing.T) {
	badCfg := &WSConfig{TrustProxy: true, TrustedProxies: []string{"bad"}}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("X-Forwarded-For", "8.8.8.8")
	if isTrustedProxyRequest(req, badCfg) {
		t.Fatal("invalid trusted_proxies config must fail closed")
	}
	if eff, realAddr := resolveRemoteAddr(req, badCfg); eff != req.RemoteAddr || realAddr != req.RemoteAddr {
		t.Fatalf("fail-closed resolve = %q/%q, want %q", eff, realAddr, req.RemoteAddr)
	}

	certFile, keyFile := generateSelfSignedCert(t)
	cfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certFile, TLSKeyFile: keyFile}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("TLS Validate: %v", err)
	}
	if err := os.Remove(certFile); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(keyFile); err != nil {
		t.Fatal(err)
	}
	srv := &Server{cfg: cfg}
	ln, err := srv.listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("cached TLS listen failed after files removed: %v", err)
	}
	_ = ln.Close()

	// 未经过 Validate 的手工配置走即时加载分支。
	cert2, key2 := generateSelfSignedCert(t)
	srv2 := &Server{cfg: &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: cert2, TLSKeyFile: key2}}
	ln2, err := srv2.listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("uncached TLS listen failed: %v", err)
	}
	_ = ln2.Close()
}

func TestRound4MessageEventErrorBoundaries(t *testing.T) {
	frame := []byte{0, 0, 0, 1, 9}
	if _, err := NewClientMessageWithLimit(&frame, -1); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("negative max err = %v", err)
	}
	for maxSize := int64(1); maxSize < 4; maxSize++ {
		_, err := NewClientMessageWithLimit(&frame, maxSize)
		if !errors.Is(err, ErrInvalidMessage) || !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("max=%d err = %v, want ErrInvalidMessage+ErrMessageTooLarge", maxSize, err)
		}
	}
	var nilCmd *[]byte
	if _, err := NewClientMessage(nilCmd); err == nil || !strings.Contains(err.Error(), "message is nil") {
		t.Fatalf("nil message err = %v", err)
	}
	short := []byte{1, 2, 3}
	if _, err := NewClientMessage(&short); err == nil || !strings.Contains(err.Error(), "shorter than 4-byte header") {
		t.Fatalf("short message err = %v", err)
	}
	if _, err := ParseEventMessage(nil); err == nil || !strings.Contains(err.Error(), "event message is empty") {
		t.Fatalf("empty event message err = %v", err)
	}
	if _, err := NewSendMessageWithObject(0, make(chan int)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 object priority err = %v", err)
	}

	// nil Space 类别修正与 LookupSpace 统一 *Error。
	var nilSpace *Space
	err := nilSpace.SendData(1, covBinaryType, "x")
	if !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil space SendData err = %v", err)
	}
	var se *SpaceError
	if !errors.As(err, &se) || se.GetCategory() != ErrorCategorySpace {
		t.Fatalf("nil space SendData category err = %#v", err)
	}
	srv := covServer()
	_, lerr := srv.LookupSpace("missing")
	var werr *Error
	if !errors.Is(lerr, ErrSpaceNotFound) || !errors.As(lerr, &werr) ||
		werr.Category != ErrorCategorySpace || werr.Code != ErrorCodeNotFound {
		t.Fatalf("LookupSpace error = %#v", lerr)
	}
}

func TestRound4TransportRefreshAndBinaryRouterBinding(t *testing.T) {
	s := &Server{cfg: &WSConfig{}}
	req1 := httptest.NewRequest(http.MethodGet, "http://example.com/a", nil)
	req1.Header.Set("X-A", "1")
	tr, reqWith := s.ensureTransport(req1)
	tr.ReplyHeader().Set("X-Rep", "keep")
	SetOperation(reqWith.Context(), "custom-op")

	req2 := httptest.NewRequest(http.MethodPost, "http://other.example/b?x=1", nil)
	req2.Header.Set("X-B", "2")
	req2 = req2.WithContext(reqWith.Context())
	tr2, req3 := s.ensureTransport(req2)
	if tr2 != tr || req3 != req2 {
		t.Fatal("ensureTransport should reuse transport/request")
	}
	if tr.Endpoint() != "ws://other.example/b" || tr.PathTemplate() != "/b" || tr.Request() != req2 {
		t.Fatalf("refreshed transport endpoint=%q path=%q", tr.Endpoint(), tr.PathTemplate())
	}
	if tr.Operation() != "custom-op" {
		t.Fatalf("operation should be preserved, got %q", tr.Operation())
	}
	if tr.RequestHeader().Get("X-B") != "2" || tr.RequestHeader().Get("X-A") != "" {
		t.Fatalf("request header not refreshed: %+v", tr.RequestHeader())
	}
	if tr.ReplyHeader().Get("X-Rep") != "keep" {
		t.Fatal("reply header should be preserved")
	}

	r := NewBinaryRouter()
	if err := r.BindServer(nil); err == nil {
		t.Fatal("BindServer(nil) should error")
	}
	running := covServer()
	atomic.StoreInt32(&running.state, serverStateRunning)
	if err := r.BindServer(running); err == nil || !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("BindServer on running server err = %v", err)
	}
	r.Use(1, func(*Client, *[]byte) error { return nil })
	knownErr := errors.New("known failure")
	r.Use(3, func(*Client, *[]byte) error { return knownErr })

	prevCalls := 0
	srv := covServer()
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		prevCalls++
		return nil
	})
	if err := r.BindServer(srv); err != nil {
		t.Fatalf("BindServer merge: %v", err)
	}
	handler := srv.currentBinaryHandler()
	if err := handler(1, nil, nil); err != nil || prevCalls != 0 {
		t.Fatalf("known route err=%v prevCalls=%d", err, prevCalls)
	}
	if err := handler(2, nil, nil); err != nil || prevCalls != 1 {
		t.Fatalf("unknown route fallback err=%v prevCalls=%d", err, prevCalls)
	}
	if err := handler(3, nil, nil); !errors.Is(err, knownErr) || prevCalls != 1 {
		t.Fatalf("known error should not fallback: err=%v prevCalls=%d", err, prevCalls)
	}

	// Emit 使用 client.WSServer logger 分支。
	c := covNewClient(4140, nil, covManualServer())
	r.Use(4, func(*Client, *[]byte) error { return nil })
	if err := r.Emit(4, c, nil); err != nil {
		t.Fatalf("Emit with server logger: %v", err)
	}

	// 并发 BindServer 与 Handle 读取无竞争（ServerMutex 保护）。
	concSrv := covServer()
	var wg sync.WaitGroup
	for i := uint32(10); i < 14; i++ {
		rr := NewBinaryRouter()
		rr.Use(i, func(*Client, *[]byte) error { return nil })
		wg.Add(1)
		go func(router *BinaryRouter) {
			defer wg.Done()
			if err := router.BindServer(concSrv); err != nil {
				t.Errorf("concurrent BindServer: %v", err)
			}
		}(rr)
	}
	wg.Wait()
	concHandler := concSrv.currentBinaryHandler()
	if concHandler == nil {
		t.Fatal("concurrent BindServer did not publish handler")
	}
	for i := uint32(10); i < 14; i++ {
		if err := concHandler(i, nil, nil); err != nil {
			t.Fatalf("merged concurrent route %d err = %v", i, err)
		}
	}
}
