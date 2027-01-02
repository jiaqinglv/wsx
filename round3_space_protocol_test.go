package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== 4.1 LockExitSpace 持锁调用 ====================

func TestRound3LockExitSpaceCallerHeldLock(t *testing.T) {
	sp, err := NewSpace("held-lock-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := covNewClient(9002, nil, nil)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		c.rwMutex.Lock()
		err := c.LockExitSpace(sp.GetName())
		c.rwMutex.Unlock()
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("LockExitSpace while holding lock: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("LockExitSpace self-deadlocked when caller holds RWMutex")
	}
	if c.GetSpace(sp.GetName()) != nil {
		t.Fatal("LockExitSpace did not remove space membership")
	}
}

// ==================== 5.3 错误模型 ====================

func TestRound3SpaceProtocolErrorModel(t *testing.T) {
	var nilErr *Error
	if nilErr.GetType() != 0 || nilErr.GetInfo() != "" {
		t.Fatal("nil *Error GetType/GetInfo should be zero")
	}
	e := NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "msg", nil)
	if e.GetType() != ErrorCodeInvalidArgument || e.GetInfo() != "msg" {
		t.Fatalf("Error GetType/GetInfo = %d/%q", e.GetType(), e.GetInfo())
	}

	cause := ErrInvalidMessage
	we := newEventErrorWithCause(DATA_SCHEMA_ERROR, "", cause)
	if we.Error() != cause.Error() || !errors.Is(we, cause) || we.Unwrap() != cause {
		t.Fatalf("WSEventError cause behavior mismatch: err=%q unwrap=%v", we.Error(), we.Unwrap())
	}
	var nilWE *WSEventError
	if nilWE.Unwrap() != nil {
		t.Fatal("nil WSEventError Unwrap should be nil")
	}
	ce := newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "", cause)
	if ce.Error() != cause.Error() || !errors.Is(ce, cause) || ce.Unwrap() != cause {
		t.Fatalf("ClientError cause behavior mismatch: err=%q unwrap=%v", ce.Error(), ce.Unwrap())
	}
	var nilCE *ClientError
	if nilCE.Unwrap() != nil {
		t.Fatal("nil ClientError Unwrap should be nil")
	}
	se := newSpaceErrorWithCause(SPACE_ERROR_SEND, "", cause)
	if se.Error() != cause.Error() || !errors.Is(se, cause) || se.Unwrap() != cause {
		t.Fatalf("SpaceError cause behavior mismatch: err=%q unwrap=%v", se.Error(), se.Unwrap())
	}
	var nilSE *SpaceError
	if nilSE.Unwrap() != nil {
		t.Fatal("nil SpaceError Unwrap should be nil")
	}
	var unified *Error
	if !errors.As(se, &unified) || unified.Cause != cause {
		t.Fatalf("SpaceError As should preserve Cause: %+v", unified)
	}
	if errors.Is(se, ErrClientClosed) {
		t.Fatal("SpaceError Is should not match unrelated sentinel")
	}
}

func TestRound3ConfigValidationAndNormalization(t *testing.T) {
	// TLS 文件存在但内容非法 -> 稳定配置错误码 + ErrConfigInvalid。
	dir := t.TempDir()
	cert := dir + "/bad-cert.pem"
	key := dir + "/bad-key.pem"
	if err := writeTempFile(cert, "not-cert"); err != nil {
		t.Fatal(err)
	}
	if err := writeTempFile(key, "not-key"); err != nil {
		t.Fatal(err)
	}
	cfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: cert, TLSKeyFile: key}
	err := cfg.Validate()
	if !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("invalid TLS Validate err = %v, want ErrConfigInvalid", err)
	}
	var werr *Error
	if !errors.As(err, &werr) || werr.Code != ConfigErrorCodeTLS || werr.Category != ErrorCategoryConfig {
		t.Fatalf("invalid TLS error fields = %+v", werr)
	}

	// ApplyDefaults 规范化 TrustedProxies / EventNameWhitelist 空白项。
	norm := &WSConfig{
		Addr:               "127.0.0.1:0",
		TrustedProxies:     []string{" 127.0.0.1 ", " ", "10.0.0.0/8"},
		EventNameWhitelist: []string{" news ", " "},
	}
	norm.ApplyDefaults()
	if len(norm.TrustedProxies) != 2 || norm.TrustedProxies[0] != "127.0.0.1" || norm.TrustedProxies[1] != "10.0.0.0/8" {
		t.Fatalf("normalized trusted proxies = %#v", norm.TrustedProxies)
	}
	if len(norm.EventNameWhitelist) != 2 || norm.EventNameWhitelist[0] != "news" || norm.EventNameWhitelist[1] != "" {
		t.Fatalf("normalized event whitelist = %#v", norm.EventNameWhitelist)
	}
	if err := norm.Validate(); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("blank whitelist after ApplyDefaults err = %v", err)
	}
	// 非法白名单错误码可区分。
	verr := (&WSConfig{Addr: "x", EventNameWhitelist: []string{" "}}).Validate()
	if !errors.As(verr, &werr) || werr.Code != ConfigErrorCodeEventNameWhitelist {
		t.Fatalf("whitelist error code = %+v", werr)
	}

	// 空切片分支（normalize 直接返回原切片）。
	empty := &WSConfig{Addr: "x"}
	empty.TrustedProxies = []string{}
	empty.EventNameWhitelist = []string{}
	empty.ApplyDefaults()
	if len(empty.TrustedProxies) != 0 || len(empty.EventNameWhitelist) != 0 {
		t.Fatal("empty slices should remain empty")
	}
	if err := (&WSConfig{Addr: "x", MaxConcurrentOnConnect: -1}).Validate(); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("negative max_concurrent_on_connect err = %v", err)
	}
	if err := (&WSConfig{Addr: "x", SlowConsumerMaxDrops: -1}).Validate(); err == nil || !errors.Is(err, ErrConfigInvalid) {
		t.Fatalf("negative slow_consumer_max_drops err = %v", err)
	}
}

func writeTempFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}

func TestRound3EventAndMessageProtocol(t *testing.T) {
	if err := ValidateEventName("ok"); err != nil {
		t.Fatalf("ValidateEventName ok: %v", err)
	}
	if err := ValidateEventName("   "); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("ValidateEventName blank err = %v", err)
	}
	if _, err := ParseEventMessage(nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("ParseEventMessage empty err = %v", err)
	}
	cfg := &WSConfig{EventNameWhitelist: []string{" news "}}
	if !eventNameAllowed(cfg, "news") || eventNameAllowed(cfg, "other") {
		t.Fatal("eventNameAllowed should trim whitelist entries")
	}

	if _, err := NewSendMessage(0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("NewSendMessage type 0 err = %v", err)
	}
	if _, err := NewSendMessageWithObject(0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("NewSendMessageWithObject type 0 err = %v", err)
	}
	c := covNewClient(9001, nil, nil)
	if err := c.SendData(0, map[string]int{"a": 1}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("Client.SendData type 0 err = %v", err)
	}
	if BL_MESSAGE != SYS_MESSAGE || LegacySYSMessage != 7 || LOG_UPLOAD != 19 {
		t.Fatal("deprecated enum aliases mismatch")
	}
}

// ==================== 4.2 父子关系校验 ====================

func TestRound3FatherSpaceValidation(t *testing.T) {
	var nilSpace *Space
	if err := nilSpace.SetFatherSpaceChecked(nil); err == nil {
		t.Fatal("nil space SetFatherSpaceChecked should error")
	}
	deleted, _ := NewSpace("deleted-child", nil)
	deleted.markDeleted()
	if err := deleted.SetFatherSpaceChecked(nil); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted space SetFatherSpaceChecked err = %v", err)
	}

	// 自引用/已删除父空间校验。
	a, _ := NewSpace("rel-a", nil)
	if err := a.SetFatherSpaceChecked(a); err == nil {
		t.Fatal("self father checked should error")
	}
	b, _ := NewSpace("rel-b", nil)
	b.markDeleted()
	if err := a.SetFatherSpaceChecked(b); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted father checked err = %v", err)
	}

	// 成环检测：b->a 后 a->b 应拒绝。
	c, _ := NewSpace("rel-c", nil)
	d, _ := NewSpace("rel-d", nil)
	if err := d.SetFatherSpaceChecked(c); err != nil {
		t.Fatalf("d->c: %v", err)
	}
	if err := c.SetFatherSpaceChecked(d); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("cycle SetFatherSpaceChecked err = %v", err)
	}

	// 已注册空间父子校验 + 跨 Server/未注册父/空 Spaces 分支。
	srv1 := covServer()
	srv2 := covServer()
	parent, _ := NewSpace("father-parent", nil)
	child, _ := NewSpace("father-child", nil)
	if err := srv1.JoinSpace(parent); err != nil {
		t.Fatal(err)
	}
	if err := srv1.JoinSpace(child); err != nil {
		t.Fatal(err)
	}
	if err := child.SetFatherSpaceChecked(parent); err != nil {
		t.Fatalf("registered child valid father: %v", err)
	}
	// 已注册空间通过 SetFatherSpace 设置非法父（已删除）应被忽略（无返回值兼容签名）。
	deadParent, _ := NewSpace("dead-parent", nil)
	deadParent.markDeleted()
	child.SetFatherSpace(parent)
	before := child.fatherSpace()
	child.SetFatherSpace(deadParent)
	if child.fatherSpace() != before {
		t.Fatal("registered SetFatherSpace invalid father should be ignored")
	}
	// 已注册空间与未注册父。
	unregParent, _ := NewSpace("unreg-parent", nil)
	if err := child.SetFatherSpaceChecked(unregParent); err == nil {
		t.Fatal("registered child with unregistered father should error")
	}
	// 跨 Server 父空间（child 注册在 srv1，parent 注册在 srv2）。
	crossParent, _ := NewSpace("cross-parent2", nil)
	if err := srv2.JoinSpace(crossParent); err != nil {
		t.Fatal(err)
	}
	if err := child.SetFatherSpaceChecked(crossParent); err == nil || !strings.Contains(err.Error(), "another server") {
		t.Fatalf("cross server father err = %v", err)
	}
	// JoinSpace 中父空间 owner 为当前 Server 但未在注册表（手动构造状态）与 Spaces nil。
	ghost := &Space{name: "ghost-parent", spaceMutex: new(sync.RWMutex)}
	ghost.owner = srv1
	ghostChild, _ := NewSpace("ghost-child", nil)
	ghostChild.SetFatherSpace(ghost)
	srvGhost := &Server{
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		cfg:         &WSConfig{Addr: "x"},
	}
	if err := srvGhost.JoinSpace(ghostChild); err == nil {
		t.Fatal("father not in registry should be rejected")
	}
	ghostChild2, _ := NewSpace("ghost-child2", nil)
	ghostChild2.SetFatherSpace(ghost)
	if err := validateFatherRelation(ghostChild2, ghost, srvGhost, true); err == nil || !strings.Contains(err.Error(), "another server") {
		t.Fatalf("ghost father validation err = %v", err)
	}
	// requireRegistered + server==nil + pOwner unregistered。
	unregOwnerChild, _ := NewSpace("unreg-owner-child", nil)
	if err := validateFatherRelation(unregOwnerChild, unregParent, nil, true); err == nil {
		t.Fatal("requireRegistered nil owner father should error")
	}
	if err := validateFatherRelation(unregOwnerChild, nil, nil, true); err != nil {
		t.Fatalf("nil father should be allowed: %v", err)
	}
	// server==nil 且 child/parent 分属不同 Server 的分支。
	regChildA, _ := NewSpace("reg-child-a", nil)
	regParentB, _ := NewSpace("reg-parent-b", nil)
	regChildA.owner = srv1
	regParentB.owner = srv2
	if err := validateFatherRelation(regChildA, regParentB, nil, true); err == nil || !strings.Contains(err.Error(), "another server") {
		t.Fatalf("server nil cross owner err = %v", err)
	}
}

func TestRound3ValidateFatherRelationSpacesNil(t *testing.T) {
	srvNoSpaces := &Server{serverMutex: new(sync.RWMutex)}
	father, _ := NewSpace("nil-spaces-father", nil)
	father.owner = srvNoSpaces
	child, _ := NewSpace("nil-spaces-child", nil)
	if err := validateFatherRelation(child, father, srvNoSpaces, true); err == nil {
		t.Fatal("server with nil Spaces should reject father")
	}
	// 注册表中同名不同指针。
	srvMismatch := covServer()
	other, _ := NewSpace("mismatch-father", nil)
	father2, _ := NewSpace("mismatch-father", nil)
	father2.owner = srvMismatch
	testAddServerSpace(srvMismatch, father2.GetName(), other)
	child2, _ := NewSpace("mismatch-child", nil)
	if err := validateFatherRelation(child2, father2, srvMismatch, true); err == nil {
		t.Fatal("father registry pointer mismatch should reject")
	}
}

// ==================== 4.3 Rename / 指针清理 ====================

func TestRound3SpaceRenameAndPointerCleanup(t *testing.T) {
	var nilSpace *Space
	if err := nilSpace.Rename("x"); err == nil {
		t.Fatal("nil space Rename should error")
	}
	unreg, _ := NewSpace("rename-orig", nil)
	if err := unreg.Rename(""); err == nil {
		t.Fatal("empty Rename should error")
	}
	if err := unreg.Rename("rename-orig"); err != nil {
		t.Fatalf("same name Rename: %v", err)
	}
	if err := unreg.Rename("rename-new"); err != nil {
		t.Fatalf("unregistered Rename: %v", err)
	}
	if unreg.GetName() != "rename-new" {
		t.Fatalf("renamed Name = %q", unreg.GetName())
	}
	deleted, _ := NewSpace("rename-deleted", nil)
	deleted.markDeleted()
	if err := deleted.Rename("x"); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("deleted Rename err = %v", err)
	}
	withMember, _ := NewSpace("rename-member", nil)
	client := covNewClient(9010, nil, nil)
	if err := withMember.Join(client); err != nil {
		t.Fatal(err)
	}
	if err := withMember.Rename("x"); err == nil || !strings.Contains(err.Error(), "members") {
		t.Fatalf("Rename with members err = %v", err)
	}

	srv := covServer()
	reg, _ := NewSpace("reg-old", nil)
	if err := srv.JoinSpace(reg); err != nil {
		t.Fatal(err)
	}
	if err := reg.Rename("reg-new"); err != nil {
		t.Fatalf("registered Rename: %v", err)
	}
	if srv.GetSpace("reg-new") != reg || srv.GetSpace("reg-old") != nil {
		t.Fatal("registered Rename did not update registry key")
	}
	other, _ := NewSpace("reg-other", nil)
	if err := srv.JoinSpace(other); err != nil {
		t.Fatal(err)
	}
	conflict, _ := NewSpace("reg-conflict", nil)
	if err := srv.JoinSpace(conflict); err != nil {
		t.Fatal(err)
	}
	if err := conflict.Rename("reg-other"); err == nil {
		t.Fatal("Rename to existing space name should fail")
	}
	// owner.Spaces == nil 分支。
	srvNilSpaces := &Server{serverMutex: new(sync.RWMutex)}
	ownedNil, _ := NewSpace("owned-nil", nil)
	ownedNil.owner = srvNilSpaces
	if err := ownedNil.Rename("owned-nil-2"); err == nil {
		t.Fatal("Rename with nil server Spaces should fail")
	}

	// 指针清理：A 改名后退出不应误删 B；别名 key 也应被清理。
	spaceA, _ := NewSpace("a", nil)
	spaceB, _ := NewSpace("b", nil)
	c2 := covNewClient(9011, nil, nil)
	if err := spaceA.Join(c2); err != nil {
		t.Fatal(err)
	}
	if err := spaceB.Join(c2); err != nil {
		t.Fatal(err)
	}
	// 白盒：持锁直接写入私有 name/spaces，模拟外部改名且不更新客户端索引的别名场景。
	spaceA.spaceMutex.Lock()
	spaceA.name = "b"
	spaceA.spaceMutex.Unlock()
	c2.rwMutex.Lock()
	c2.spaceRefs.Set("alias-a", spaceA)
	c2.rwMutex.Unlock()
	if err := c2.ExitSpace("a"); err != nil {
		t.Fatalf("ExitSpace a: %v", err)
	}
	if c2.GetSpace("b") != spaceB {
		t.Fatal("pointer cleanup deleted unrelated space B")
	}
	if c2.GetSpace("alias-a") != nil {
		t.Fatal("pointer cleanup left alias key")
	}
	var nilS *Space
	nilS.removeClientSpaceKeys(c2)
	nilS.clearFatherIfNoRel(nil)
	spaceA.removeClientSpaceKeys(nil)
	spaceA.removeClientSpaceKeys(&Client{ID: 1})
}

// ==================== 4.4 空名 Join / 4.6 nil Spaces 清理 ====================

func TestRound3SpaceJoinEmptyNameAndNilSpacesCleanup(t *testing.T) {
	var nilNameSpace *Space
	if nilNameSpace.currentName() != "" {
		t.Fatal("nil currentName should empty")
	}
	empty := &Space{spaceMutex: new(sync.RWMutex)}
	c := covNewClient(9020, nil, nil)
	if err := empty.Join(c); err == nil {
		t.Fatal("Join empty name should error")
	}
	// SpaceAuth 期间 Name 变为空，最终锁内再次拒绝。
	var mutating *Space
	mutating, _ = NewSpace("become-empty", func(_ *Client) bool {
		// 白盒：持锁直接清空私有 name，模拟认证期间空间名被内部改写。
		mutating.spaceMutex.Lock()
		mutating.name = ""
		mutating.spaceMutex.Unlock()
		return true
	})
	authClient := covNewClient(9021, nil, nil)
	authClient.SetAuth(true)
	if err := mutating.Join(authClient); err == nil {
		t.Fatal("Join name cleared during auth should error")
	}

	// Client.Close 清理值为 nil 的 Spaces 条目。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	closeClient := covNewClient(9022, cc, nil)
	testSetClientSpaceRef(closeClient, "nil-space", nil)
	if err := closeClient.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := closeClient.GetSpaces().Get("nil-space"); ok {
		t.Fatal("Close did not remove nil Spaces entry")
	}
	// panic 清理路径同样清理 nil 条目与成员版本校验。
	fc := covNewClient(9023, nil, nil)
	testSetClientSpaceRef(fc, "panic-nil", nil)
	sp, _ := NewSpace("panic-clean", nil)
	if err := sp.Join(fc); err != nil {
		t.Fatal(err)
	}
	fc.finishClosePanic(true, nil, nil, nil)
	if _, ok := fc.GetSpaces().Get("panic-nil"); ok {
		t.Fatal("finishCloseAfterPanic did not remove nil Spaces entry")
	}
	if _, ok := sp.getClient(fc.ID); ok {
		t.Fatal("finishCloseAfterPanic did not remove member")
	}
}

// ==================== 4.5 广播 TOCTOU / 4.7 发送状态 ====================

func TestRound3BroadcastTOCTOUAndErrorContract(t *testing.T) {
	// 关闭竞态错误静默跳过、连接中错误正常聚合。
	var closedAgg broadcastErrors
	closedAgg.addSendError(&Client{ID: 1, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}, ErrClientClosed)
	if errs := closedAgg.result(false); len(errs) != 0 {
		t.Fatalf("closed race error should be skipped: %v", errs)
	}
	var connAgg broadcastErrors
	connAgg.addSendError(&Client{ID: 2, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}, ErrClientClosed)
	if errs := connAgg.result(false); len(errs) != 1 {
		t.Fatalf("connected error should be aggregated: %v", errs)
	}

	makeSpace := func(name string, onAuth func(c *Client) bool) (*Space, *Client) {
		sp, err := NewSpace(name, onAuth)
		if err != nil {
			t.Fatal(err)
		}
		sp.SetRequireAuth(false)
		sp.SetRecheckAuthOnSend(true)
		cl := covNewClient(9030, nil, nil)
		if err := sp.Join(cl); err != nil {
			t.Fatal(err)
		}
		return sp, cl
	}

	// 权限回调期间成员退出：二次成员复核跳过且返回 nil。
	for _, mode := range []string{"send", "bytes", "text"} {
		sp, _ := makeSpace("exit-"+mode, func(c *Client) bool {
			_ = c.ExitSpace("exit-" + mode)
			return true
		})
		var errList []error
		switch mode {
		case "send":
			errList = sp.SendAll(0, covBinaryType, map[string]string{"k": "v"})
		case "bytes":
			payload := []byte("x")
			errList = sp.SendAllBytes(0, &payload)
		default:
			payload := []byte("x")
			errList = sp.SendAllText(0, &payload)
		}
		if len(errList) != 0 {
			t.Fatalf("member exit during verify errs = %v", errList)
		}
	}

	// 权限回调期间空间被删除：循环后复核 deleted 并返回 deleted 错误。
	for _, mode := range []string{"send", "bytes", "text"} {
		var sp *Space
		armed := false
		var err error
		sp, err = NewSpace("del-"+mode, func(*Client) bool {
			if armed {
				sp.markDeleted()
			}
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		sp.SetRequireAuth(false)
		sp.SetRecheckAuthOnSend(true)
		cl := covNewClient(9031, nil, nil)
		if err := sp.Join(cl); err != nil {
			t.Fatal(err)
		}
		armed = true
		var errList []error
		switch mode {
		case "send":
			errList = sp.SendAll(0, covBinaryType, map[string]string{"k": "v"})
		case "bytes":
			payload := []byte("x")
			errList = sp.SendAllBytes(0, &payload)
		default:
			payload := []byte("x")
			errList = sp.SendAllText(0, &payload)
		}
		if len(errList) != 1 || !errors.Is(errList[0], ErrSpaceDeleted) {
			t.Fatalf("deleted during broadcast errs = %v", errList)
		}
	}

	// 单播状态统一：NO_CONN 用 not connected，错误可用 errors.Is 匹配。
	sp2, _ := NewSpace("unicast-states", nil)
	notConn := &Client{ID: 9032, rwMutex: new(sync.RWMutex), connState: testClientConnState(NO_CONN, false, false, "")}
	closed := &Client{ID: 9033, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	setRootClientProtocol(notConn, "v1", false)
	setRootClientProtocol(closed, "v1", false)
	testSeedSpaceMember(sp2, notConn.ID, notConn)
	testSeedSpaceMember(sp2, closed.ID, closed)
	payload := []byte("x")
	if err := sp2.Send(notConn.ID, ClientMessage{Message: &payload}); !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf("Send NO_CONN err = %v", err)
	}
	if err := sp2.SendBytes(notConn.ID, &payload); !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf("SendBytes NO_CONN err = %v", err)
	}
	if err := sp2.SendText(notConn.ID, &payload); !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf("SendText NO_CONN err = %v", err)
	}
	if err := sp2.SendData(notConn.ID, covBinaryType, "x"); !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf("SendData NO_CONN err = %v", err)
	}
	if err := sp2.Send(closed.ID, ClientMessage{Message: &payload}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Send closed err = %v", err)
	}
}

func TestRound3LookupAPIsAndQueueErrors(t *testing.T) {
	var nilSpace *Space
	if _, err := nilSpace.LookupClient(1); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("nil space LookupClient err = %v", err)
	}
	sp, _ := NewSpace("lookup", nil)
	if _, err := sp.LookupClient(1); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("missing LookupClient err = %v", err)
	}
	testSeedSpaceMember(sp, 2, nil)
	if _, err := sp.LookupClient(2); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("nil-value LookupClient err = %v", err)
	}
	c := covNewClient(9, nil, nil)
	testSetSpaceMemberClientPointer(sp, 2, c)
	if got, err := sp.LookupClient(2); err != nil || got != c {
		t.Fatalf("existing LookupClient = %v, %v", got, err)
	}

	var nilSrv *Server
	if _, err := nilSrv.LookupClient(1); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("nil server LookupClient err = %v", err)
	}
	srv := covServer()
	if _, err := srv.LookupClient(1); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("missing server LookupClient err = %v", err)
	}
	srv.clients.Insert(2, nil)
	if _, err := srv.LookupClient(2); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("nil-value server LookupClient err = %v", err)
	}
	srv.clients.Insert(3, c)
	if got, err := srv.LookupClient(3); err != nil || got != c {
		t.Fatalf("existing server LookupClient = %v, %v", got, err)
	}
	if _, err := nilSrv.LookupSpace("x"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil server LookupSpace err = %v", err)
	}
	if _, err := srv.LookupSpace("missing"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("missing LookupSpace err = %v", err)
	}
	testAddServerSpace(srv, "nil-space", nil)
	if _, err := srv.LookupSpace("nil-space"); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil-value LookupSpace err = %v", err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if got, err := srv.LookupSpace(sp.GetName()); err != nil || got != sp {
		t.Fatalf("existing LookupSpace = %v, %v", got, err)
	}

	// recordDropped 阈值 err==nil 路径。
	qc := covNewClient(9040, nil, nil)
	qc.SetSlowConsumerMaxDrops(1)
	qc.recordDroppedWithError(nil)
	designWaitStatus(t, qc, CLOSED, 2*time.Second)
	var nilClient *Client
	nilClient.reportQueueDropError(nil)
	qc.reportQueueDropError(nil)
}

// ==================== Client 错误事件/队列/关闭 ====================

func TestRound3ClientErrorMappingAndCloseCleanup(t *testing.T) {
	// 队列满触发 QUEUE_FULL_ERROR 上报。
	ccQ, _, cleanupQ := covWSPair(t)
	defer cleanupQ()
	qc := covNewClient(9050, ccQ, nil)
	qc.sendOnce.Do(func() {})
	testSetSendQueue(qc, 1)
	var gotEvent EventError
	qc.OnError = func(et EventError, _ error) { gotEvent = et }
	if err := qc.enqueueWithGuard(websocket.BinaryMessage, []byte("one"), false, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := qc.enqueueWithGuard(websocket.BinaryMessage, []byte("two"), false, nil, 0); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("queue full err = %v", err)
	}
	if gotEvent != QUEUE_FULL_ERROR {
		t.Fatalf("queue full event = %v", gotEvent)
	}
	_ = qc.Close()
	cleanupQ()

	// 二进制超大帧 Map 到 MESSAGE_TOO_LARGE。
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	mc := covNewClient(9051, cc, nil)
	mc.WSServer = covServer()
	mc.WSServer.cfg = &WSConfig{MaxMessageSize: 4}
	mc.SetAuth(true)
	var tooLarge EventError
	mc.OnError = func(et EventError, _ error) { tooLarge = et }
	frame := covFrame(covBinaryType, make([]byte, 4))
	if mc.handleMessageWithScope(websocket.BinaryMessage, frame, cc, nil) {
		t.Fatal("oversize binary frame should close")
	}
	if tooLarge != MESSAGE_TOO_LARGE {
		t.Fatalf("oversize binary event = %v, want MESSAGE_TOO_LARGE", tooLarge)
	}

	// ReadLimit 读错误 Map 到 MESSAGE_TOO_LARGE。
	cc2, sc2, cleanup2 := covWSPair(t)
	defer cleanup2()
	rc := covNewClient(9052, cc2, nil)
	rc.SetAuth(true)
	evCh := make(chan EventError, 1)
	rc.OnError = func(et EventError, _ error) {
		select {
		case evCh <- et:
		default:
		}
	}
	cc2.SetReadLimit(4)
	done := make(chan struct{})
	go func() {
		rc.reciveData()
		close(done)
	}()
	if err := sc2.WriteMessage(websocket.TextMessage, []byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	select {
	case et := <-evCh:
		if et != MESSAGE_TOO_LARGE {
			t.Fatalf("read limit event = %v", et)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read limit event not reported")
	}
	<-done

	// 无系统/文本处理器时上报 UNSUPPORTED_MESSAGE_TYPE。
	uc := covNewClient(9053, nil, covServer())
	uc.SetAuth(true)
	var unsupported EventError
	uc.OnError = func(et EventError, _ error) { unsupported = et }
	if !uc.handleMessageWithScope(websocket.BinaryMessage, covEventFrame(t, SYS_MESSAGE, "evt", nil), nil, nil) {
		t.Fatal("sys without handler should continue")
	}
	if unsupported != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("sys nil handler event = %v", unsupported)
	}
	unsupported = 0
	if !uc.handleMessageWithScope(websocket.TextMessage, []byte(`{"event_name":"evt"}`), nil, nil) {
		t.Fatal("text without handler should continue")
	}
	if unsupported != UNSUPPORTED_MESSAGE_TYPE {
		t.Fatalf("text nil handler event = %v", unsupported)
	}
}

// ==================== 5.2 Config 快照 / 5.4 idle_timeout ====================

func TestRound3ServerConfigSnapshotAndIdleTimeout(t *testing.T) {
	if got := httpIdleTimeoutFromConfig(nil); got != 0 {
		t.Fatalf("nil httpIdleTimeout = %v", got)
	}
	if got := httpIdleTimeoutFromConfig(&WSConfig{IdleTimeout: -1}); got != 0 {
		t.Fatalf("idle -1 httpIdleTimeout = %v", got)
	}
	if got := httpIdleTimeoutFromConfig(&WSConfig{IdleTimeout: 0}); got != 60*time.Second {
		t.Fatalf("idle 0 httpIdleTimeout = %v", got)
	}
	if got := httpIdleTimeoutFromConfig(&WSConfig{IdleTimeout: 5}); got != 5*time.Second {
		t.Fatalf("idle 5 httpIdleTimeout = %v", got)
	}
	if got := clientTimeoutFromConfig(nil); got != 0 {
		t.Fatalf("nil clientTimeout = %v", got)
	}
	if got := clientTimeoutFromConfig(&WSConfig{IdleTimeout: -1}); got != 0 {
		t.Fatalf("idle -1 clientTimeout = %v", got)
	}
	if got := clientTimeoutFromConfig(&WSConfig{IdleTimeout: 3}); got != 3*time.Second {
		t.Fatalf("idle 3 clientTimeout = %v", got)
	}

	// NewServer IdleTimeout=-1 -> http.Server.IdleTimeout=0 且 TimeOut=0。
	cfgNeg := covValidConfig()
	cfgNeg.IdleTimeout = -1
	negSrv, err := NewServer(context.Background(), cfgNeg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer negSrv.GetTask().ReleaseContext(context.Background())
	if negSrv.HttpServer.IdleTimeout != 0 || negSrv.TimeOut != 0 {
		t.Fatalf("idle -1: http=%v timeout=%v, want 0/0", negSrv.HttpServer.IdleTimeout, negSrv.TimeOut)
	}

	// ServerOption 修改 Config 在创建完成后生效，且不影响调用方原配置。
	input := &WSConfig{Addr: "127.0.0.1:0", MaxMessageSize: 16, MaxConnections: 5, IdleTimeout: 5}
	customOrigin := func(*http.Request) bool { return false }
	srv, err := NewServer(context.Background(), input, covDiscardLogger(), func(s *Server) {
		s.config.MaxMessageSize = 2048
		s.config.MaxConnections = 7
		s.config.IdleTimeout = -1
		s.config.AllowAllOrigins = true
		s.config.DefaultAcceptAuth = true
		s.config.EnableHeartbeat = true
		s.config.MaxConcurrentOnConnect = 3
		s.config.SlowConsumerMaxDrops = 2
		s.CheckOrigin = customOrigin
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.GetTask().ReleaseContext(context.Background())
	if input.MaxMessageSize != 16 || input.IdleTimeout != 5 {
		t.Fatal("ServerOption must not mutate caller config")
	}
	snap := srv.configSnapshot()
	if snap.MaxMessageSize != 2048 || snap.MaxConnections != 7 || snap.IdleTimeout != -1 {
		t.Fatalf("ServerOption Config changes not effective: %+v", snap)
	}
	if srv.HttpServer.IdleTimeout != 0 || srv.TimeOut != 0 || !srv.EnableHeartbeat {
		t.Fatalf("derived fields not updated: http=%v timeout=%v hb=%v", srv.HttpServer.IdleTimeout, srv.TimeOut, srv.EnableHeartbeat)
	}
	if srv.MaxConcurrentOnConnect != 3 {
		t.Fatalf("MaxConcurrentOnConnect = %d, want 3", srv.MaxConcurrentOnConnect)
	}
	slowClient := covNewClient(9061, nil, srv)
	if slowClient.slowConsumerMaxDrops.Load() != 2 {
		t.Fatalf("client slowConsumerMaxDrops = %d, want 2", slowClient.slowConsumerMaxDrops.Load())
	}
	if srv.CheckOrigin == nil || srv.CheckOrigin(httptest.NewRequest(http.MethodGet, "http://x/", nil)) {
		t.Fatal("custom CheckOrigin should be preserved")
	}
	authClient := covNewClient(9060, nil, srv)
	if err := srv.OnAuth(authClient, nil); err != nil || !authClient.IsAuthenticated() {
		t.Fatalf("DefaultAcceptAuth change not effective: %v", err)
	}
	// 运行期修改 Server.config 不影响已建快照。
	srv.config.MaxMessageSize = 1
	if srv.configSnapshot().MaxMessageSize != 2048 {
		t.Fatal("runtime Config mutation affected snapshot")
	}

	// 默认 CheckOrigin 会随 AllowAllOrigins 同步更新。
	defSrv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.config.AllowAllOrigins = true
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer defSrv.GetTask().ReleaseContext(context.Background())
	if !defSrv.CheckOrigin(httptest.NewRequest(http.MethodGet, "http://evil/", nil)) {
		t.Fatal("AllowAllOrigins option change not effective")
	}
	if !isDefaultOriginChecker(nil) || isDefaultOriginChecker(customOrigin) {
		t.Fatal("isDefaultOriginChecker mismatch")
	}

	// ServerOption 产生无效配置 -> NewServer 返回错误并释放任务池。
	badSrv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.config.Addr = ""
	}, nil)
	if err == nil || badSrv != nil {
		t.Fatalf("invalid ServerOption config should fail: srv=%v err=%v", badSrv, err)
	}
	var nilSrv *Server
	if err := nilSrv.applyConfigSnapshot(); err == nil {
		t.Fatal("applyConfigSnapshot nil receiver should fail")
	}
	if err := (&Server{}).applyConfigSnapshot(); err == nil {
		t.Fatal("applyConfigSnapshot nil config should fail")
	}
	if err := (&Server{config: &WSConfig{Addr: ""}}).applyConfigSnapshot(); err == nil {
		t.Fatal("applyConfigSnapshot invalid config should fail")
	}
}

// ==================== 6.2/6.3 XFF/XFP 与 Transport ====================

func TestRound3ProxyResolutionAndTransport(t *testing.T) {
	// 显式 TrustedProxies 全可信链回退真实对端。
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("X-Forwarded-For", "127.0.0.2, 127.0.0.3")
	cfg := &WSConfig{TrustProxy: true, TrustedProxies: []string{"127.0.0.0/8"}}
	if eff, realAddr := resolveRemoteAddr(req, cfg); eff != realAddr || eff != "127.0.0.1:1234" {
		t.Fatalf("explicit all-trusted chain eff=%q real=%q", eff, realAddr)
	}

	// endpointScheme 显式 TrustedProxies 时要求直连对端可信。
	srv := &Server{cfg: &WSConfig{TrustProxy: true, TrustedProxies: []string{"127.0.0.0/8"}}}
	untrusted := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	untrusted.RemoteAddr = "8.8.8.8:1234"
	untrusted.Header.Set("X-Forwarded-Proto", "https")
	if got := srv.endpointScheme(untrusted); got != "ws" {
		t.Fatalf("untrusted proxy XFP scheme = %q, want ws", got)
	}
	trusted := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	trusted.RemoteAddr = "127.0.0.1:1234"
	trusted.Header.Set("X-Forwarded-Proto", "http, https")
	if got := srv.endpointScheme(trusted); got != "wss" {
		t.Fatalf("trusted proxy XFP scheme = %q, want wss", got)
	}
	if forwardedProto(nil) != "" || forwardedProto(http.Header{"X-Forwarded-Proto": {" "}}) != "" {
		t.Fatal("forwardedProto empty branches mismatch")
	}
	if isTrustedProxyRequest(nil, cfg) || isTrustedProxyRequest(untrusted, nil) || isTrustedProxyRequest(untrusted, &WSConfig{TrustProxy: false}) {
		t.Fatal("isTrustedProxyRequest nil/false branches mismatch")
	}
	badDirect := httptest.NewRequest(http.MethodGet, "/", nil)
	badDirect.RemoteAddr = "not-an-ip"
	if isTrustedProxyRequest(badDirect, cfg) {
		t.Fatal("invalid direct addr should not be trusted proxy")
	}

	// Transport.Request 并发安全与复用。
	tr := newTransport("", "", nil, nil, httptest.NewRequest(http.MethodGet, "/", nil), "")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				tr.SetRequest(httptest.NewRequest(http.MethodGet, "/x", nil))
				_ = tr.Request()
			}
		}()
	}
	wg.Wait()
}

// ==================== BinaryRouter 接入 ====================

func TestRound3BinaryRouterBindServer(t *testing.T) {
	r := NewBinaryRouter()
	r.Use(42, func(_ *Client, _ *[]byte) error { return nil })
	if err := r.Handler()(42, nil, nil); err != nil {
		t.Fatalf("Handler known type: %v", err)
	}
	if err := r.Handler()(99, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("Handler unknown type err = %v", err)
	}
	r.BindServer(nil)
	srv := covServer()
	r.BindServer(srv)
	handler := srv.currentBinaryHandler()
	if handler == nil {
		t.Fatal("BindServer did not publish binary handler")
	}
	if err := handler(42, nil, nil); err != nil {
		t.Fatalf("bound handler err = %v", err)
	}
}

func TestEventNameAllowedNilConfig(t *testing.T) {
	if !eventNameAllowed(nil, "news") {
		t.Fatal("nil config should allow any event name")
	}
}
