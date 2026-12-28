package ws

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type round8SentinelError struct {
	msg    string
	target error
}

func (e round8SentinelError) Error() string { return e.msg }
func (e round8SentinelError) Is(target error) bool {
	return target == e.target
}

func TestRound8BroadcastRecipientErrorStructureAndCategories(t *testing.T) {
	var nilRec *BroadcastRecipientError
	if nilRec.Error() != "<nil>" || nilRec.Unwrap() != nil ||
		nilRec.ClientID() != 0 || nilRec.Category() != BroadcastErrorCategoryOther {
		t.Fatal("nil BroadcastRecipientError accessors mismatch")
	}

	empty := NewBroadcastRecipientError(0, nil)
	if empty.Error() != "" || empty.Unwrap() != nil ||
		empty.ClientID() != 0 || empty.Category() != BroadcastErrorCategoryOther {
		t.Fatalf("nil-cause wrapper = %q/%v/%d/%q", empty.Error(), empty.Unwrap(), empty.ClientID(), empty.Category())
	}

	clientCause := newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
	spaceCause := newSpaceErrorWithCause(SPACE_ERROR_SEND, "auth verifiy error", ErrNotAuthenticated)
	cases := []struct {
		name string
		err  error
		want BroadcastErrorCategory
	}{
		{"space-deleted-sentinel", ErrSpaceDeleted, BroadcastErrorCategoryDeleted},
		{"deleted-text", errors.New("resource deleted"), BroadcastErrorCategoryDeleted},
		{"not-authenticated", newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated), BroadcastErrorCategoryNotAuthenticated},
		{"not-authenticated-sentinel-other-text", round8SentinelError{msg: "denied", target: ErrNotAuthenticated}, BroadcastErrorCategoryNotAuthenticated},
		{"auth-verify-error", spaceCause, BroadcastErrorCategoryAuth},
		{"unauthorized-text", errors.New("unauthorized access"), BroadcastErrorCategoryAuth},
		{"auth-text", errors.New("auth failed"), BroadcastErrorCategoryAuth},
		{"not-connected-sentinel", ErrClientNotConnected, BroadcastErrorCategoryClientNotConnected},
		{"not-connected-text", errors.New("endpoint not connected"), BroadcastErrorCategoryClientNotConnected},
		{"closed-sentinel", ErrClientClosed, BroadcastErrorCategoryClientClosed},
		{"closed-text", errors.New("client is closed now"), BroadcastErrorCategoryClientClosed},
		{"closed-client-error", clientCause, BroadcastErrorCategoryClientClosed},
		{"queue-full-sentinel", ErrSendQueueFull, BroadcastErrorCategoryQueueFull},
		{"queue-full-text", errors.New("send queue is full"), BroadcastErrorCategoryQueueFull},
		{"queued-bytes-sentinel", ErrQueuedBytesExceeded, BroadcastErrorCategoryQueuedBytesExceeded},
		{"queued-bytes-text", errors.New("queued bytes exceeded limit"), BroadcastErrorCategoryQueuedBytesExceeded},
		{"write-deadline", errWriteDeadlineExceeded, BroadcastErrorCategoryWrite},
		{"write-text", errors.New("write tcp broken pipe"), BroadcastErrorCategoryWrite},
		{"panic-text", errors.New("panic recovered: boom"), BroadcastErrorCategoryPanic},
		{"runtime-text", errors.New("runtime error: index out of range"), BroadcastErrorCategoryPanic},
		{"internal-text", errors.New("internal failure"), BroadcastErrorCategoryInternal},
		{"other", errors.New("something else"), BroadcastErrorCategoryOther},
	}
	for _, tc := range cases {
		rec := NewBroadcastRecipientError(42, tc.err)
		if rec.ClientID() != 42 || rec.Category() != tc.want {
			t.Fatalf("%s: id/category = %d/%q, want 42/%q", tc.name, rec.ClientID(), rec.Category(), tc.want)
		}
		if rec.Error() != tc.err.Error() || rec.Unwrap() != tc.err {
			t.Fatalf("%s: Error/Unwrap mismatch = %q/%v", tc.name, rec.Error(), rec.Unwrap())
		}
		if !errors.Is(rec, tc.err) {
			t.Fatalf("%s: errors.Is chain broken", tc.name)
		}
		var got *BroadcastRecipientError
		if !errors.As(rec, &got) || got != rec {
			t.Fatalf("%s: errors.As BroadcastRecipientError failed", tc.name)
		}
	}

	// 保留底层具体错误类型的 errors.As/Is 兼容。
	rec := NewBroadcastRecipientError(7, clientCause)
	if !errors.Is(rec, ErrClientClosed) || errors.Is(rec, ErrClientNotFound) {
		t.Fatal("wrapper sentinel Is compatibility mismatch")
	}
	var ce *ClientError
	if !errors.As(rec, &ce) || ce.GetInfo() != "client is close" || ce.GetType() != int32(CLIENT_ERROR_SEND_MESSAGE) {
		t.Fatalf("wrapper ClientError As mismatch: %#v", ce)
	}
	recSpace := NewBroadcastRecipientError(8, spaceCause)
	var se *SpaceError
	if !errors.As(recSpace, &se) || se.GetInfo() != "auth verifiy error" {
		t.Fatalf("wrapper SpaceError As mismatch: %#v", se)
	}

	if wrapRecipientError(1, nil) != nil {
		t.Fatal("wrapRecipientError nil should stay nil")
	}
	wrapped := wrapRecipientError(9, ErrQueuedBytesExceeded)
	var gotRec *BroadcastRecipientError
	if !errors.As(wrapped, &gotRec) || gotRec.ClientID() != 9 ||
		gotRec.Category() != BroadcastErrorCategoryQueuedBytesExceeded {
		t.Fatalf("wrapRecipientError = %#v", wrapped)
	}
	if err := wrapBroadcastSendError(nil, ErrClosedWrapperSentinel); err != ErrClosedWrapperSentinel {
		t.Fatalf("wrapBroadcastSendError nil client = %v", err)
	}
	bw := wrapBroadcastSendError(&Client{ID: 11}, ErrSendQueueFull)
	if !errors.As(bw, &gotRec) || gotRec.ClientID() != 11 || gotRec.Category() != BroadcastErrorCategoryQueueFull {
		t.Fatalf("wrapBroadcastSendError = %#v", bw)
	}
}

var ErrClosedWrapperSentinel = errors.New("round8 sentinel")

func TestRound8BroadcastAggregationWrappersAndLimit(t *testing.T) {
	// 未认证广播：错误聚合附带 clientID + category，且保留原错误链。
	sp, _ := NewSpace("round8-broadcast-auth", nil)
	c := spaceRound2Client(101)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	sp.SetRequireAuth(true)
	payload := []byte("x")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 1 {
		t.Fatalf("auth broadcast errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != 101 || rec.Category() != BroadcastErrorCategoryNotAuthenticated {
		t.Fatalf("auth broadcast wrapper = %#v", errs[0])
	}
	if errs[0].Error() != "client is not authenticated" || !errors.Is(errs[0], ErrNotAuthenticated) {
		t.Fatalf("auth broadcast compat = %q/%v", errs[0].Error(), errs[0])
	}
	var se *SpaceError
	if !errors.As(errs[0], &se) || se.GetInfo() != "client is not authenticated" {
		t.Fatalf("auth broadcast SpaceError As = %#v", se)
	}

	// 回调拒绝广播：category=auth。
	var rejectArmed atomic.Bool
	rejectSpace, _ := NewSpace("round8-broadcast-reject", func(*Client) bool { return !rejectArmed.Load() })
	rejectSpace.SetRequireAuth(false)
	rejectSpace.SetRecheckAuthOnSend(true)
	rejectClient := spaceRound2Client(102)
	if err := rejectSpace.Join(rejectClient); err != nil {
		t.Fatal(err)
	}
	rejectArmed.Store(true)
	errs = rejectSpace.SendAllBytes(0, &payload)
	if len(errs) != 1 || !errors.As(errs[0], &rec) ||
		rec.ClientID() != 102 || rec.Category() != BroadcastErrorCategoryAuth ||
		errs[0].Error() != "auth verifiy error" || !errors.Is(errs[0], ErrNotAuthenticated) {
		t.Fatalf("reject broadcast errs = %v", errs)
	}

	// 回调 panic：按既有文案拒绝并包装为 auth。
	var panicArmed atomic.Bool
	panicSpace, _ := NewSpace("round8-broadcast-panic", func(*Client) bool {
		if panicArmed.Load() {
			panic("boom")
		}
		return true
	})
	panicSpace.SetRequireAuth(false)
	panicSpace.SetRecheckAuthOnSend(true)
	panicClient := spaceRound2Client(103)
	if err := panicSpace.Join(panicClient); err != nil {
		t.Fatal(err)
	}
	panicArmed.Store(true)
	errs = panicSpace.SendAllBytes(0, &payload)
	if len(errs) != 1 || !errors.As(errs[0], &rec) ||
		rec.ClientID() != 103 || rec.Category() != BroadcastErrorCategoryAuth ||
		errs[0].Error() != "auth verifiy error" {
		t.Fatalf("panic broadcast errs = %v", errs)
	}

	// 队列满：category=queue_full，错误上报/释放预算在锁外完成。
	connQ, _, cleanupQ := covWSPair(t)
	defer cleanupQ()
	qc := covNewClient(104, connQ, nil)
	qc.sendOnce.Do(func() {})
	testSetSendQueue(qc, 1)
	qsp, _ := NewSpace("round8-broadcast-qfull", nil)
	if err := qsp.Join(qc); err != nil {
		t.Fatal(err)
	}
	if errs = qsp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("first queue broadcast errs = %v", errs)
	}
	errs = qsp.SendAllBytes(0, &payload)
	if len(errs) != 1 || !errors.As(errs[0], &rec) ||
		rec.ClientID() != 104 || rec.Category() != BroadcastErrorCategoryQueueFull ||
		errs[0].Error() != "send queue is full" || !errors.Is(errs[0], ErrSendQueueFull) {
		t.Fatalf("queue full broadcast errs = %v", errs)
	}
	_ = qc.Close()

	// 本地排队字节超限：category=queued_bytes_exceeded。
	connB, peerB := spaceDesignNewWSPair(t)
	bc := NewWebSocketClient(105, "round8-bytes", "/", PC_WEB, connB, nil)
	bc.localBudget.SetLimit(1)
	t.Cleanup(func() {
		_ = bc.Close()
		_ = peerB.Close()
	})
	bsp, _ := NewSpace("round8-broadcast-bytes-limit", nil)
	if err := bsp.Join(bc); err != nil {
		t.Fatal(err)
	}
	big := []byte("too-large")
	errs = bsp.SendAllBytes(0, &big)
	if len(errs) != 1 || !errors.As(errs[0], &rec) ||
		rec.ClientID() != 105 || rec.Category() != BroadcastErrorCategoryQueuedBytesExceeded ||
		errs[0].Error() != "queued bytes exceeded" || !errors.Is(errs[0], ErrQueuedBytesExceeded) {
		t.Fatalf("queued bytes broadcast errs = %v", errs)
	}

	// 关闭/异步关闭成员静默跳过，关闭竞态错误不创建样本。
	skipSpace, _ := NewSpace("round8-skip", nil)
	closed := &Client{ID: 106, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	async := &Client{ID: 107, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	async.asyncCloseStarted.Store(true)
	testSeedSpaceMemberAt(skipSpace, closed.ID, 1, closed)
	testSeedSpaceMemberAt(skipSpace, async.ID, 2, async)
	if errs = skipSpace.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("skip broadcast errs = %v", errs)
	}
	var collector broadcastErrors
	collector.addSendError(closed, ErrClientClosed)
	if len(collector.samples) != 0 || collector.omitted != 0 {
		t.Fatalf("closed race should be skipped: %+v", collector)
	}

	// 样本上限、汇总文案与 deleted 末尾顺序。
	var bounded broadcastErrors
	total := maxBroadcastErrorSamples + 3
	for i := 0; i < total; i++ {
		bounded.addSendError(&Client{ID: int64(200 + i)}, errors.New("boom"))
	}
	bounded.addSendError(closed, ErrClientClosed)
	got := bounded.result(true)
	if len(got) != maxBroadcastErrorSamples+2 {
		t.Fatalf("bounded result len = %d, want %d", len(got), maxBroadcastErrorSamples+2)
	}
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		var br *BroadcastRecipientError
		if !errors.As(got[i], &br) || br.ClientID() != int64(200+i) || br.Category() != BroadcastErrorCategoryOther {
			t.Fatalf("sample %d = %#v", i, got[i])
		}
	}
	summary := got[maxBroadcastErrorSamples]
	if summary.Error() != fmt.Sprintf("space broadcast: %d more recipient errors omitted", total-maxBroadcastErrorSamples) {
		t.Fatalf("summary = %q", summary.Error())
	}
	if errors.As(summary, &rec) {
		t.Fatalf("summary should not be recipient wrapper: %#v", summary)
	}
	last := got[maxBroadcastErrorSamples+1]
	if !errors.Is(last, ErrSpaceDeleted) || last.Error() != "space is deleted" {
		t.Fatalf("deleted tail = %v", last)
	}
	if errors.As(last, &rec) {
		t.Fatalf("deleted tail should not be recipient wrapper: %#v", last)
	}
	if len(bounded.samples) != maxBroadcastErrorSamples+2 {
		t.Fatalf("result should append in place, len=%d", len(bounded.samples))
	}

	// 实际广播超过上限：前 64 个样本均为结构化包装，末尾为原汇总文案与 deleted。
	bigSpace, _ := NewSpace("round8-actual-bounded", nil)
	for i := 0; i < total; i++ {
		cl := &Client{ID: int64(300 + i), rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
		testSeedSpaceMemberAt(bigSpace, cl.ID, uint64(i+1), cl)
	}
	actual := bigSpace.SendAllBytes(0, &payload)
	if len(actual) != maxBroadcastErrorSamples+1 {
		t.Fatalf("actual bounded len = %d", len(actual))
	}
	seenIDs := make(map[int64]bool, maxBroadcastErrorSamples)
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		var br *BroadcastRecipientError
		if !errors.As(actual[i], &br) || br.Category() != BroadcastErrorCategoryClientClosed ||
			br.ClientID() < 300 || br.ClientID() >= int64(300+total) || seenIDs[br.ClientID()] {
			t.Fatalf("actual sample %d = %#v", i, actual[i])
		}
		seenIDs[br.ClientID()] = true
	}
	if actual[len(actual)-1].Error() != fmt.Sprintf("space broadcast: %d more recipient errors omitted", total-maxBroadcastErrorSamples) {
		t.Fatalf("actual summary = %q", actual[len(actual)-1].Error())
	}
}

func TestRound8BroadcastSkipPriorityAndRecheckCallback(t *testing.T) {
	var calls atomic.Int32
	sp, _ := NewSpace("round8-recheck-priority", func(*Client) bool {
		calls.Add(1)
		return true
	})
	sp.SetRequireAuth(false)
	sp.SetRecheckAuthOnSend(true)

	closed := &Client{ID: 1, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	async := &Client{ID: 2, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	async.asyncCloseStarted.Store(true)
	nilMu := &Client{ID: 3, connState: testClientConnState(CONNECTED, false, false, "")}
	stale := &Client{ID: 4, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	valid := &Client{ID: 5, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	for _, cl := range []*Client{closed, async, nilMu, stale, valid} {
		testSeedSpaceMemberAt(sp, cl.ID, uint64(cl.ID), cl)
	}
	members := []spaceMember{
		{id: closed.ID, client: closed, token: uint64(closed.ID)},
		{id: async.ID, client: async, token: uint64(async.ID)},
		{id: nilMu.ID, client: nilMu, token: uint64(nilMu.ID)},
		{id: stale.ID, client: stale, token: uint64(stale.ID + 100)},
		{id: valid.ID, client: valid, token: uint64(valid.ID)},
	}
	errs := sp.broadcastMembers(members, false, 0, sp.sendPolicy(), false, []byte("x"))
	if calls.Load() != 1 {
		t.Fatalf("auth callback calls = %d, want 1 (closed/async/nil/stale must skip first)", calls.Load())
	}
	if len(errs) != 1 {
		t.Fatalf("recheck priority errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != valid.ID || rec.Category() != BroadcastErrorCategoryClientClosed {
		t.Fatalf("valid client err = %#v", errs[0])
	}

	// 回调期间退出/重加入/删除/关闭/异步关闭必须被最终复核拦截。
	interceptCases := []struct {
		name       string
		action     func(sp *Space, c *Client)
		wantDelet  bool
		wantErrs   bool
		wantEvents int32
	}{
		{"exit", func(sp *Space, c *Client) { _ = c.ExitSpace(sp.GetName()) }, false, false, 1},
		{"rejoin", func(sp *Space, c *Client) {
			_ = c.ExitSpace(sp.GetName())
			_ = sp.Join(c)
		}, false, false, 2},
		{"delete", func(sp *Space, c *Client) { sp.markDeleted() }, true, false, 1},
		{"close", func(_ *Space, c *Client) { supportSetStatus(c, CLOSED) }, false, false, 1},
		{"async-close", func(_ *Space, c *Client) { c.asyncCloseStarted.Store(true) }, false, false, 1},
	}
	for _, tc := range interceptCases {
		var actionSpace *Space
		var armed atomic.Bool
		var acted atomic.Bool
		var authCalls atomic.Int32
		var err error
		actionSpace, err = NewSpace("round8-intercept-"+tc.name, func(c *Client) bool {
			if armed.Load() {
				authCalls.Add(1)
				if acted.CompareAndSwap(false, true) {
					tc.action(actionSpace, c)
				}
			}
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		actionSpace.SetRequireAuth(false)
		actionSpace.SetRecheckAuthOnSend(true)
		cl := spaceRound2Client(500)
		if err := actionSpace.Join(cl); err != nil {
			t.Fatal(err)
		}
		armed.Store(true)
		errs := actionSpace.SendAllBytes(0, &[]byte{})
		if authCalls.Load() != tc.wantEvents {
			t.Fatalf("%s: auth calls = %d, want %d", tc.name, authCalls.Load(), tc.wantEvents)
		}
		if tc.wantDelet {
			if len(errs) != 1 || !errors.Is(errs[0], ErrSpaceDeleted) {
				t.Fatalf("%s: errs = %v, want ErrSpaceDeleted", tc.name, errs)
			}
			continue
		}
		if len(errs) != 0 {
			t.Fatalf("%s: errs = %v, want none", tc.name, errs)
		}
	}
}

func TestRound8CombinedSyncWriteAndLegacyHelpers(t *testing.T) {
	// 无 RecheckAuthOnSend 同步写（sendCh==nil）：锁外完成网络写入。
	conn, peer := spaceDesignNewWSPair(t)
	syncClient := NewWebSocketClient(801, "round8-sync", "/", PC_WEB, conn, nil)
	testDisableSendQueue(syncClient)
	t.Cleanup(func() {
		_ = peer.Close()
		_ = conn.Close()
	})
	sp, _ := NewSpace("round8-sync-space", nil)
	if err := sp.Join(syncClient); err != nil {
		t.Fatal(err)
	}
	payload := []byte("sync-direct")
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("sync sendCh nil broadcast errs = %v", errs)
	}
	mt, data := spaceDesignReadMessage(t, peer)
	if mt != websocket.BinaryMessage || string(data) != "sync-direct" {
		t.Fatalf("sync frame = %d/%q", mt, data)
	}

	// sendCh==nil 写失败：包装为 write 类别且不泄露锁。
	connErr, peerErr := spaceDesignNewWSPair(t)
	failClient := NewWebSocketClient(802, "round8-sync-fail", "/", PC_WEB, connErr, nil)
	testDisableSendQueue(failClient)
	failClient.drainDeadline.Store(time.Now().Add(-time.Second).UnixNano())
	failClient.OnError = func(EventError, error) {}
	t.Cleanup(func() {
		_ = peerErr.Close()
		_ = connErr.Close()
	})
	spFail, _ := NewSpace("round8-sync-fail-space", nil)
	if err := spFail.Join(failClient); err != nil {
		t.Fatal(err)
	}
	errs := spFail.SendAllBytes(0, &payload)
	if len(errs) != 1 {
		t.Fatalf("sync write fail errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != 802 ||
		rec.Category() != BroadcastErrorCategoryWrite ||
		!errors.Is(errs[0], errWriteDeadlineExceeded) ||
		errs[0].Error() != errWriteDeadlineExceeded.Error() {
		t.Fatalf("sync write fail wrapper = %#v", errs[0])
	}
	waitForCondition(t, time.Second, func() bool { return failClient.getStatus() == CLOSED }, "sync write error should trigger async close")

	// 旧路径辅助：guardSpace 非 nil 的复核/成功/关闭/同步写分支。
	legacySpace, _ := NewSpace("round8-legacy-space", nil)
	connLegacy, peerLegacy := spaceDesignNewWSPair(t)
	legacyClient := NewWebSocketClient(803, "round8-legacy", "/", PC_WEB, connLegacy, nil)
	legacyClient.sendOnce.Do(func() {})
	testSetSendQueue(legacyClient, 8)
	t.Cleanup(func() {
		_ = peerLegacy.Close()
		_ = connLegacy.Close()
	})
	if err := legacySpace.Join(legacyClient); err != nil {
		t.Fatal(err)
	}
	token := testSpaceToken(legacySpace, legacyClient.ID)
	if err := legacyClient.enqueueWithGuard(websocket.BinaryMessage, []byte("b"), false, legacySpace, token); err != nil {
		t.Fatalf("legacy binary helper = %v", err)
	}
	if err := legacyClient.enqueueWithGuard(websocket.TextMessage, []byte("t"), false, legacySpace, token); err != nil {
		t.Fatalf("legacy text helper = %v", err)
	}
	if err := legacyClient.enqueueWithGuard(websocket.BinaryMessage, []byte("b"), false, legacySpace, token+9); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("legacy binary stale = %v", err)
	}
	if err := legacyClient.enqueueWithGuard(websocket.TextMessage, []byte("t"), false, legacySpace, token+9); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("legacy text stale = %v", err)
	}
	supportSetStatus(legacyClient, CLOSED)
	if err := legacyClient.enqueueWithGuard(websocket.TextMessage, []byte("t"), false, legacySpace, token); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("legacy closed = %v", err)
	}

	// guardSpace 非 nil 且 sendCh==nil 的同步写分支。
	legacySpace2, _ := NewSpace("round8-legacy-sync-space", nil)
	connLegacySync, peerLegacySync := spaceDesignNewWSPair(t)
	legacySync := NewWebSocketClient(804, "round8-legacy-sync", "/", PC_WEB, connLegacySync, nil)
	testDisableSendQueue(legacySync)
	t.Cleanup(func() {
		_ = peerLegacySync.Close()
		_ = connLegacySync.Close()
	})
	if err := legacySpace2.Join(legacySync); err != nil {
		t.Fatal(err)
	}
	token2 := testSpaceToken(legacySpace2, legacySync.ID)
	if err := legacySync.enqueueWithGuard(websocket.BinaryMessage, []byte("legacy-sync"), false, legacySpace2, token2); err != nil {
		t.Fatalf("legacy sync helper = %v", err)
	}
	_, legacyData := spaceDesignReadMessage(t, peerLegacySync)
	if string(legacyData) != "legacy-sync" {
		t.Fatalf("legacy sync payload = %q", legacyData)
	}

	// 组合校验直接分支：stale token 与 nil 客户端/锁 helper。
	if err := legacySync.sendPreparedForSpaceCombined(legacySpace2, token2+1, 2, []byte("x"), false, true); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("combined stale = %v", err)
	}
	var nilClient *Client
	if err := nilClient.sendPreparedForSpaceCombined(legacySpace2, token2, 2, []byte("x"), false, true); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("nil client combined = %v", err)
	}
	var nilSpace *Space
	if nilSpace.isCurrentMemberSpaceLocked(&Client{ID: 1}, 0) {
		t.Fatal("nil space locked helper should false")
	}
	if legacySpace2.isCurrentMemberSpaceLocked(nil, 0) {
		t.Fatal("nil client locked helper should false")
	}
}

func TestRound8UnicastWrappers(t *testing.T) {
	sp, _ := NewSpace("round8-unicast", nil)
	closed := &Client{ID: 901, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	notConn := &Client{ID: 902, rwMutex: new(sync.RWMutex), connState: testClientConnState(NO_CONN, false, false, "")}
	setRootClientProtocol(closed, "v1", false)
	setRootClientProtocol(notConn, "v1", false)
	testSeedSpaceMemberAt(sp, closed.ID, 1, closed)
	testSeedSpaceMemberAt(sp, notConn.ID, 2, notConn)
	payload := []byte("x")
	msg := ClientMessage{Message: &payload}

	check := func(name string, err error, id int64, cat BroadcastErrorCategory, text string, target error) {
		t.Helper()
		if err == nil || err.Error() != text || !errors.Is(err, target) {
			t.Fatalf("%s: err=%v want %q/%v", name, err, text, target)
		}
		var rec *BroadcastRecipientError
		if !errors.As(err, &rec) || rec.ClientID() != id || rec.Category() != cat {
			t.Fatalf("%s: wrapper = %#v", name, err)
		}
	}
	check("Send missing", sp.Send(999, msg), 999, BroadcastErrorCategoryOther, "client is not join space", ErrClientNotFound)
	check("SendBytes closed", sp.SendBytes(closed.ID, &payload), closed.ID, BroadcastErrorCategoryClientClosed, "client is close", ErrClientClosed)
	check("SendText max", sp.SendText(closed.ID, &payload), closed.ID, BroadcastErrorCategoryClientClosed, "client is close", ErrClientClosed)
	check("SendData max", sp.SendData(closed.ID, covBinaryType, "x"), closed.ID, BroadcastErrorCategoryClientClosed, "client is close", ErrClientClosed)
	check("Send not connected", sp.Send(notConn.ID, msg), notConn.ID, BroadcastErrorCategoryClientNotConnected, "client is not connected", ErrClientNotConnected)
	check("SendBytes not connected", sp.SendBytes(notConn.ID, &payload), notConn.ID, BroadcastErrorCategoryClientNotConnected, "client is not connected", ErrClientNotConnected)
	check("SendText not connected", sp.SendText(notConn.ID, &payload), notConn.ID, BroadcastErrorCategoryClientNotConnected, "client is not connected", ErrClientNotConnected)
	check("SendData not connected", sp.SendData(notConn.ID, covBinaryType, "x"), notConn.ID, BroadcastErrorCategoryClientNotConnected, "client is not connected", ErrClientNotConnected)

	var ce *ClientError
	if err := sp.Send(closed.ID, msg); !errors.As(err, &ce) || ce.GetInfo() != "client is close" {
		t.Fatalf("unicast ClientError As = %#v", ce)
	}

	// 单播权限回调拒绝包装为 auth 类别。
	var unicastRejectArmed atomic.Bool
	sp2, _ := NewSpace("round8-unicast-auth", func(*Client) bool { return !unicastRejectArmed.Load() })
	sp2.SetRequireAuth(false)
	sp2.SetRecheckAuthOnSend(true)
	c2 := spaceRound2Client(903)
	if err := sp2.Join(c2); err != nil {
		t.Fatal(err)
	}
	unicastRejectArmed.Store(true)
	check("SendData auth reject", sp2.SendData(c2.ID, covBinaryType, "x"), c2.ID, BroadcastErrorCategoryAuth, "auth verifiy error", ErrNotAuthenticated)

	// 回调期间删除空间：deleted 类别包装保留 ErrSpaceDeleted。
	var spDel *Space
	var armed atomic.Bool
	var err error
	spDel, err = NewSpace("round8-unicast-delete", func(*Client) bool {
		if armed.Load() {
			spDel.markDeleted()
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	spDel.SetRequireAuth(false)
	spDel.SetRecheckAuthOnSend(true)
	cDel := spaceRound2Client(904)
	if err := spDel.Join(cDel); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	check("SendData delete during auth", spDel.SendData(cDel.ID, covBinaryType, "x"), cDel.ID, BroadcastErrorCategoryDeleted, "space is deleted", ErrSpaceDeleted)
}

func TestRound8CombinedBroadcastConcurrentMembership(t *testing.T) {
	sp, _ := NewSpace("round8-concurrent", nil)
	sp.SetRequireAuth(false)
	const clientCount = 8
	clients := make([]*Client, 0, clientCount)
	for i := 0; i < clientCount; i++ {
		c := spaceRound2Client(int64(1000 + i))
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	payload := []byte("concurrent-round8")
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				errs := sp.SendAllBytes(0, &payload)
				for _, err := range errs {
					var rec *BroadcastRecipientError
					if err != nil && !errors.As(err, &rec) && !errors.Is(err, ErrSpaceDeleted) &&
						!strings.Contains(err.Error(), "omitted") {
						t.Errorf("unexpected broadcast error type: %T %v", err, err)
						return
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			c := clients[i%len(clients)]
			_ = c.ExitSpace(sp.GetName())
			_ = sp.Join(c)
			_ = sp.DeleteClient(c.ID)
			_ = sp.Join(c)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			sp.SetRecheckAuthOnSend(i%2 == 0)
			sp.SetSpaceAuth(func(*Client) bool { return true })
			sp.SetSpaceAuth(nil)
			sp.SetRequireAuth(false)
		}
	}()
	wg.Wait()
}

func round8BufferClient(id int64) *Client {
	c := &Client{ID: id, conn: &websocket.Conn{}, rwMutex: new(sync.RWMutex), sendMutex: new(sync.Mutex), spaceRefs: NewMap[string, *Space](), closedCh: make(chan struct{}), closeDone: make(chan struct{}), writerDone: make(chan struct{}), writeTimeout: time.Second, OnError: func(EventError, error) {}, connState: testClientConnState(CONNECTED, false, (&websocket.Conn{} != nil), "")}
	// 既有单播/广播包装测试围绕 v1 原始帧断言；显式固定 v1。
	setRootClientProtocol(c, "v1", false)
	testSetSendQueue(c, 32)
	c.sendOnce.Do(func() {})
	return c
}

func TestRound8BroadcastRecipientWebsocketErrorCompatibility(t *testing.T) {
	// 内层实现 WebsocketError：直接断言/GetType/GetInfo/GetCategory 均委托。
	clientCause := newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
	rec := NewBroadcastRecipientError(21, clientCause)
	web, ok := any(rec).(WebsocketError)
	if !ok {
		t.Fatal("BroadcastRecipientError should satisfy WebsocketError")
	}
	if web.Error() != "client is close" || web.GetType() != int32(CLIENT_ERROR_SEND_MESSAGE) ||
		web.GetInfo() != "client is close" {
		t.Fatalf("client error delegation = %q/%d/%q", web.Error(), web.GetType(), web.GetInfo())
	}
	if rec.GetCategory() != ErrorCategoryClient {
		t.Fatalf("client error category delegation = %q", rec.GetCategory())
	}
	if !errors.As(rec, &clientCause) || !errors.Is(rec, ErrClientClosed) {
		t.Fatal("wrapper As/Is compatibility broken")
	}

	spaceCause := newSpaceErrorWithCause(SPACE_ERROR_SEND, "space is deleted", ErrSpaceDeleted)
	spaceRec := NewBroadcastRecipientError(22, spaceCause)
	if spaceRec.GetType() != int32(SPACE_ERROR_SEND) || spaceRec.GetInfo() != "space is deleted" ||
		spaceRec.GetCategory() != ErrorCategorySpace {
		t.Fatalf("space error delegation = %d/%q/%q", spaceRec.GetType(), spaceRec.GetInfo(), spaceRec.GetCategory())
	}

	eventCause := NewEventError(DATA_SCHEMA_ERROR, "event-info")
	eventRec := NewBroadcastRecipientError(23, eventCause)
	if eventRec.GetType() != int32(DATA_SCHEMA_ERROR) || eventRec.GetInfo() != "event-info" {
		t.Fatalf("event error delegation = %d/%q", eventRec.GetType(), eventRec.GetInfo())
	}

	// 内层不支持 WebsocketError/GetCategory：安全返回零值/底层原文。
	plain := NewBroadcastRecipientError(24, errors.New("plain failure"))
	plainWeb, ok := any(plain).(WebsocketError)
	if !ok {
		t.Fatal("plain wrapper should still satisfy WebsocketError")
	}
	if plainWeb.Error() != "plain failure" || plainWeb.GetType() != 0 ||
		plainWeb.GetInfo() != "plain failure" || plain.GetCategory() != "" {
		t.Fatalf("plain wrapper compatibility = %q/%d/%q/%q",
			plainWeb.Error(), plainWeb.GetType(), plainWeb.GetInfo(), plain.GetCategory())
	}

	// nil 接收者与 nil 内层安全返回。
	var nilRec *BroadcastRecipientError
	if nilRec.GetType() != 0 || nilRec.GetInfo() != "" || nilRec.GetCategory() != "" {
		t.Fatal("nil wrapper websocket methods should be zero safe")
	}
	emptyRec := NewBroadcastRecipientError(25, nil)
	if emptyRec.GetType() != 0 || emptyRec.GetInfo() != "" || emptyRec.GetCategory() != "" {
		t.Fatal("nil cause websocket methods should be zero safe")
	}
}

func TestRound8BroadcastRecheckRequireAuthFinalRecheck(t *testing.T) {
	payload := []byte("recheck-auth")

	// 回调内撤销认证：最终锁域按当前 IsAuth 复核 requireAuth 并返回未认证错误。
	var armed atomic.Bool
	sp, _ := NewSpace("round8-recheck-revoke", func(c *Client) bool {
		if armed.Load() {
			c.SetAuth(false)
		}
		return true
	})
	sp.SetRequireAuth(true)
	sp.SetRecheckAuthOnSend(true)
	c := spaceRound2Client(1201)
	c.SetAuth(true)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 1 {
		t.Fatalf("recheck revoke errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != 1201 ||
		rec.Category() != BroadcastErrorCategoryNotAuthenticated ||
		errs[0].Error() != "client is not authenticated" || !errors.Is(errs[0], ErrNotAuthenticated) {
		t.Fatalf("recheck revoke error = %#v", errs[0])
	}
	var se *SpaceError
	if !errors.As(errs[0], &se) || se.GetInfo() != "client is not authenticated" {
		t.Fatalf("recheck revoke SpaceError = %#v", se)
	}

	// 回调前已未认证：requireAuth 在回调前优先报错且不执行回调。
	var calls atomic.Int32
	sp2, _ := NewSpace("round8-recheck-preauth", func(*Client) bool {
		calls.Add(1)
		return true
	})
	sp2.SetRequireAuth(true)
	sp2.SetRecheckAuthOnSend(true)
	c2 := spaceRound2Client(1202)
	c2.SetAuth(true)
	if err := sp2.Join(c2); err != nil {
		t.Fatal(err)
	}
	c2.SetAuth(false)
	calls.Store(0)
	errs = sp2.SendAllBytes(0, &payload)
	if len(errs) != 1 || errs[0].Error() != "client is not authenticated" || !errors.Is(errs[0], ErrNotAuthenticated) {
		t.Fatalf("preauth recheck errs = %v", errs)
	}
	if calls.Load() != 0 {
		t.Fatalf("SpaceAuth callback should not run for unauthenticated client, calls=%d", calls.Load())
	}

	// 兼容旧 policy.verify 辅助（含 nil 客户端分支已有测试覆盖）。
	p := sp2.sendPolicy()
	if err := p.verifyWithAuth(c2, c2.isAuth()); err == nil || !errors.Is(err, ErrNotAuthenticated) {
		t.Fatalf("policy.verify unauthenticated err = %v", err)
	}
	c2.SetAuth(true)
	if err := p.verifyWithAuth(c2, c2.isAuth()); err != nil {
		t.Fatalf("policy.verify authenticated err = %v", err)
	}
}

func TestRound8UnicastFinalLockRejectsStaleSnapshot(t *testing.T) {
	sp, _ := NewSpace("round8-unicast-stale", nil)
	c := round8BufferClient(1301)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	client, token, err := sp.unicastTarget(c.ID)
	if err != nil || client != c {
		t.Fatalf("unicastTarget = %v/%d/%v", client, token, err)
	}
	if err := c.ExitSpace(sp.GetName()); err != nil {
		t.Fatal(err)
	}
	err = c.sendPreparedForSpaceUnicast(sp, token, websocket.BinaryMessage, []byte("stale"), false, false)
	if !errors.Is(err, ErrClientNotFound) || err.Error() != "client is not join space" {
		t.Fatalf("stale after exit err = %v", err)
	}
	if testSendLen(c) != 0 {
		t.Fatal("stale after exit should not enqueue")
	}

	// rejoin 换 token 后旧快照不得命中。
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	_, oldToken, err := sp.unicastTarget(c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ExitSpace(sp.GetName()); err != nil {
		t.Fatal(err)
	}
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	err = c.sendPreparedForSpaceUnicast(sp, oldToken, websocket.BinaryMessage, []byte("stale"), false, false)
	if !errors.Is(err, ErrClientNotFound) || err.Error() != "client is not join space" {
		t.Fatalf("stale after rejoin err = %v", err)
	}
	if testSendLen(c) != 0 {
		t.Fatal("stale after rejoin should not enqueue")
	}

	// SetAuth(false) 后旧快照在 requireAuth 下被最终锁域拒绝。
	spAuth, _ := NewSpace("round8-unicast-auth-race", nil)
	spAuth.SetRequireAuth(true)
	cAuth := round8BufferClient(1302)
	cAuth.SetAuth(true)
	if err := spAuth.Join(cAuth); err != nil {
		t.Fatal(err)
	}
	_, authToken, err := spAuth.unicastTarget(cAuth.ID)
	if err != nil {
		t.Fatal(err)
	}
	cAuth.SetAuth(false)
	err = cAuth.sendPreparedForSpaceUnicast(spAuth, authToken, websocket.BinaryMessage, []byte("unauth"), false, true)
	if !errors.Is(err, ErrNotAuthenticated) || err.Error() != "client is not authenticated" {
		t.Fatalf("stale auth snapshot err = %v", err)
	}
	if testSendLen(cAuth) != 0 {
		t.Fatal("stale auth snapshot should not enqueue")
	}

	// Space 删除后旧快照优先返回 deleted。
	_, delToken, err := sp.unicastTarget(c.ID)
	if err != nil {
		t.Fatal(err)
	}
	sp.markDeleted()
	err = c.sendPreparedForSpaceUnicast(sp, delToken, websocket.BinaryMessage, []byte("deleted"), false, false)
	if !errors.Is(err, ErrSpaceDeleted) || err.Error() != "space is deleted" {
		t.Fatalf("stale deleted snapshot err = %v", err)
	}
	if testSendLen(c) != 0 {
		t.Fatal("stale deleted snapshot should not enqueue")
	}
}

func TestRound8UnicastRecheckInterceptions(t *testing.T) {
	actions := []struct {
		name        string
		action      func(srv *Server, sp *Space, c *Client) error
		requireAuth bool
		wantText    string
		wantErr     error
		wantCat     BroadcastErrorCategory
	}{
		{
			name: "exit",
			action: func(_ *Server, sp *Space, c *Client) error {
				return c.ExitSpace(sp.GetName())
			},
			wantText: "client is not join space",
			wantErr:  ErrClientNotFound,
			wantCat:  BroadcastErrorCategoryOther,
		},
		{
			name: "rejoin",
			action: func(_ *Server, sp *Space, c *Client) error {
				if err := c.ExitSpace(sp.GetName()); err != nil {
					return err
				}
				return sp.Join(c)
			},
			wantText: "client is not join space",
			wantErr:  ErrClientNotFound,
			wantCat:  BroadcastErrorCategoryOther,
		},
		{
			name: "set-auth-false",
			action: func(_ *Server, _ *Space, c *Client) error {
				c.SetAuth(false)
				return nil
			},
			requireAuth: true,
			wantText:    "client is not authenticated",
			wantErr:     ErrNotAuthenticated,
			wantCat:     BroadcastErrorCategoryNotAuthenticated,
		},
		{
			name: "close",
			action: func(_ *Server, _ *Space, c *Client) error {
				supportSetStatus(c, CLOSED)
				return nil
			},
			wantText: "client is close",
			wantErr:  ErrClientClosed,
			wantCat:  BroadcastErrorCategoryClientClosed,
		},
		{
			name: "delete-space",
			action: func(srv *Server, sp *Space, _ *Client) error {
				return srv.DeleteSpace(sp.GetName())
			},
			wantText: "space is deleted",
			wantErr:  ErrSpaceDeleted,
			wantCat:  BroadcastErrorCategoryDeleted,
		},
	}
	modes := []string{"send", "bytes", "text", "data"}
	for _, tc := range actions {
		for _, mode := range modes {
			t.Run(tc.name+"-"+mode, func(t *testing.T) {
				var sp *Space
				var srv *Server
				var armed atomic.Bool
				var acted atomic.Bool
				var actionErr error
				var actionCalls atomic.Int32
				var err error
				sp, err = NewSpace("round8-uc-int-"+tc.name+"-"+mode, func(c *Client) bool {
					if armed.Load() {
						actionCalls.Add(1)
						if acted.CompareAndSwap(false, true) {
							actionErr = tc.action(srv, sp, c)
						}
					}
					return true
				})
				if err != nil {
					t.Fatal(err)
				}
				srv = covServer()
				if err := srv.JoinSpace(sp); err != nil {
					t.Fatal(err)
				}
				sp.SetRequireAuth(tc.requireAuth)
				sp.SetRecheckAuthOnSend(true)
				c := round8BufferClient(1401)
				if tc.requireAuth {
					c.SetAuth(true)
				}
				if err := sp.Join(c); err != nil {
					t.Fatal(err)
				}
				armed.Store(true)
				payload := []byte("x")
				switch mode {
				case "send":
					err = sp.Send(c.ID, ClientMessage{Message: &payload})
				case "bytes":
					err = sp.SendBytes(c.ID, &payload)
				case "text":
					err = sp.SendText(c.ID, &payload)
				default:
					err = sp.SendData(c.ID, covBinaryType, map[string]string{"k": "v"})
				}
				if actionErr != nil {
					t.Fatalf("action error: %v", actionErr)
				}
				if actionCalls.Load() == 0 {
					t.Fatal("SpaceAuth callback did not execute")
				}
				if err == nil || err.Error() != tc.wantText || !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %q/%v", err, tc.wantText, tc.wantErr)
				}
				var rec *BroadcastRecipientError
				if !errors.As(err, &rec) || rec.ClientID() != c.ID || rec.Category() != tc.wantCat {
					t.Fatalf("wrapper = %#v", err)
				}
				if testSendLen(c) != 0 {
					t.Fatalf("stale target received %d queued messages", testSendLen(c))
				}
			})
		}
	}
}

func TestRound8UnicastHelperEdgeCoverage(t *testing.T) {
	// unicastTarget edges: nil space, deleted space, nil clients map.
	var nilSpace *Space
	if _, _, err := nilSpace.unicastTarget(1); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil space unicastTarget err = %v", err)
	}
	delSpace, _ := NewSpace("round8-uc-target-del", nil)
	delSpace.markDeleted()
	if _, _, err := delSpace.unicastTarget(1); !errors.Is(err, ErrSpaceDeleted) || err.Error() != "space is deleted" {
		t.Fatalf("deleted space unicastTarget err = %v", err)
	}
	noClients := &Space{name: "round8-uc-noclients", spaceMutex: new(sync.RWMutex)}
	if _, _, err := noClients.unicastTarget(1); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("nil clients unicastTarget err = %v", err)
	}

	// unicastValidate edges: nil client, RWMutex nil branches, deleted/current false normal branches.
	base, _ := NewSpace("round8-uc-validate", nil)
	policy := base.sendPolicy()
	if _, err := base.unicastValidate(nil, 0, policy); !errors.Is(err, ErrClientNotFound) || err.Error() != "client is nil " {
		t.Fatalf("nil client validate err = %v", err)
	}
	nilMu := &Client{ID: 1501, connState: testClientConnState(CONNECTED, false, false, "")}
	testSeedSpaceMemberAt(base, nilMu.ID, 1, nilMu)
	if _, err := base.unicastValidate(nilMu, 1, policy); !errors.Is(err, ErrClientClosed) || err.Error() != "client is close" {
		t.Fatalf("nil mutex validate err = %v", err)
	}
	if _, err := base.unicastValidate(nilMu, 2, policy); !errors.Is(err, ErrClientNotFound) || err.Error() != "client is not join space" {
		t.Fatalf("nil mutex stale validate err = %v", err)
	}
	base.markDeleted()
	if _, err := base.unicastValidate(nilMu, 1, policy); !errors.Is(err, ErrSpaceDeleted) || err.Error() != "space is deleted" {
		t.Fatalf("nil mutex deleted validate err = %v", err)
	}

	normalSpace, _ := NewSpace("round8-uc-validate-normal", nil)
	normalClient := round8BufferClient(1502)
	if err := normalSpace.Join(normalClient); err != nil {
		t.Fatal(err)
	}
	_, tok, _ := normalSpace.unicastTarget(normalClient.ID)
	p2 := normalSpace.sendPolicy()
	if err := p2.verifyWithAuth(normalClient, normalClient.isAuth()); err != nil {
		t.Fatalf("policy.verify normal err = %v", err)
	}
	if _, err := normalSpace.unicastValidate(normalClient, tok, p2); err != nil {
		t.Fatalf("normal validate err = %v", err)
	}
	if _, err := normalSpace.unicastValidate(normalClient, tok+99, p2); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("normal stale validate err = %v", err)
	}
	normalSpace.markDeleted()
	if _, err := normalSpace.unicastValidate(normalClient, tok, p2); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("normal deleted validate err = %v", err)
	}

	// unicastPrepare target/validate error branches via recheck Send.
	recheckSpace, _ := NewSpace("round8-uc-prepare", func(*Client) bool { return true })
	recheckSpace.SetRequireAuth(false)
	recheckSpace.SetRecheckAuthOnSend(true)
	payload := []byte("x")
	if err := recheckSpace.SendBytes(999, &payload); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("recheck missing target err = %v", err)
	}
	closedClient := round8BufferClient(1503)
	if err := recheckSpace.Join(closedClient); err != nil {
		t.Fatal(err)
	}
	supportSetStatus(closedClient, CLOSED)
	if err := recheckSpace.SendBytes(closedClient.ID, &payload); !errors.Is(err, ErrClientClosed) || err.Error() != "client is close" {
		t.Fatalf("recheck closed validate err = %v", err)
	}

	// 最终锁核心 helper 的 unicast nil client / RWMutex nil / space deleted / stale 分支。
	var nilClient *Client
	finalSpace, _ := NewSpace("round8-uc-final-edges", nil)
	if err := nilClient.sendPreparedForSpaceUnicast(finalSpace, 0, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrClientNotFound) || err.Error() != "client is nil " {
		t.Fatalf("final unicast nil client err = %v", err)
	}
	if err := nilClient.sendPreparedForSpaceCombined(finalSpace, 0, websocket.BinaryMessage, payload, false, false); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("final broadcast nil client err = %v", err)
	}
	nilMuClient := &Client{ID: 1504, connState: testClientConnState(CONNECTED, false, false, "")}
	testSeedSpaceMemberAt(finalSpace, nilMuClient.ID, 1, nilMuClient)
	if err := nilMuClient.sendPreparedForSpaceUnicast(finalSpace, 1, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrClientClosed) || err.Error() != "client is close" {
		t.Fatalf("final unicast nil mutex err = %v", err)
	}
	if err := nilMuClient.sendPreparedForSpaceUnicast(finalSpace, 2, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("final unicast nil mutex stale err = %v", err)
	}
	finalSpace.markDeleted()
	if err := nilMuClient.sendPreparedForSpaceUnicast(finalSpace, 1, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("final unicast nil mutex deleted err = %v", err)
	}

	staleSpace, _ := NewSpace("round8-uc-final-stale", nil)
	staleClient := round8BufferClient(1505)
	if err := staleSpace.Join(staleClient); err != nil {
		t.Fatal(err)
	}
	_, staleTok, _ := staleSpace.unicastTarget(staleClient.ID)
	if err := staleClient.sendPreparedForSpaceUnicast(staleSpace, staleTok+1, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("final unicast stale err = %v", err)
	}
	staleSpace.markDeleted()
	if err := staleClient.sendPreparedForSpaceUnicast(staleSpace, staleTok, websocket.BinaryMessage, payload, false, false); !errors.Is(err, ErrSpaceDeleted) {
		t.Fatalf("final unicast deleted err = %v", err)
	}

	// SendData 保持先目标/状态/权限校验、再 Marshal 的错误顺序。
	orderSpace, _ := NewSpace("round8-uc-marshal-order", nil)
	orderClient := round8BufferClient(1506)
	if err := orderSpace.Join(orderClient); err != nil {
		t.Fatal(err)
	}
	if err := orderSpace.SendData(999, covBinaryType, make(chan int)); !errors.Is(err, ErrClientNotFound) {
		t.Fatalf("missing target should win over marshal error: %v", err)
	}
	if err := orderSpace.SendData(orderClient.ID, covBinaryType, make(chan int)); err == nil || errors.Is(err, ErrClientNotFound) {
		t.Fatalf("existing target marshal error = %v", err)
	}
}

type round8MarshalHook func() ([]byte, error)

func (f round8MarshalHook) MarshalJSON() ([]byte, error) { return f() }

func TestRound8UnicastSendDataMarshalInterleavings(t *testing.T) {
	cases := []struct {
		name        string
		requireAuth bool
		action      func(srv *Server, sp *Space, c *Client) error
		wantText    string
		wantErr     error
		wantCat     BroadcastErrorCategory
	}{
		{
			name: "exit",
			action: func(_ *Server, sp *Space, c *Client) error {
				return c.ExitSpace(sp.GetName())
			},
			wantText: "client is not join space",
			wantErr:  ErrClientNotFound,
			wantCat:  BroadcastErrorCategoryOther,
		},
		{
			name: "rejoin",
			action: func(_ *Server, sp *Space, c *Client) error {
				if err := c.ExitSpace(sp.GetName()); err != nil {
					return err
				}
				return sp.Join(c)
			},
			wantText: "client is not join space",
			wantErr:  ErrClientNotFound,
			wantCat:  BroadcastErrorCategoryOther,
		},
		{
			name: "set-auth-false",
			action: func(_ *Server, _ *Space, c *Client) error {
				c.SetAuth(false)
				return nil
			},
			requireAuth: true,
			wantText:    "client is not authenticated",
			wantErr:     ErrNotAuthenticated,
			wantCat:     BroadcastErrorCategoryNotAuthenticated,
		},
		{
			name: "close",
			action: func(_ *Server, _ *Space, c *Client) error {
				supportSetStatus(c, CLOSED)
				return nil
			},
			wantText: "client is close",
			wantErr:  ErrClientClosed,
			wantCat:  BroadcastErrorCategoryClientClosed,
		},
		{
			name: "delete-space",
			action: func(srv *Server, sp *Space, _ *Client) error {
				return srv.DeleteSpace(sp.GetName())
			},
			wantText: "space is deleted",
			wantErr:  ErrSpaceDeleted,
			wantCat:  BroadcastErrorCategoryDeleted,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sp, _ := NewSpace("round8-uc-marshal-"+tc.name, nil)
			srv := covServer()
			if err := srv.JoinSpace(sp); err != nil {
				t.Fatal(err)
			}
			sp.SetRequireAuth(tc.requireAuth)
			c := round8BufferClient(1601)
			if tc.requireAuth {
				c.SetAuth(true)
			}
			if err := sp.Join(c); err != nil {
				t.Fatal(err)
			}
			var actionErr error
			hook := round8MarshalHook(func() ([]byte, error) {
				actionErr = tc.action(srv, sp, c)
				return []byte(`{"k":"v"}`), nil
			})
			err := sp.SendData(c.ID, covBinaryType, hook)
			if actionErr != nil {
				t.Fatalf("action error: %v", actionErr)
			}
			if err == nil || err.Error() != tc.wantText || !errors.Is(err, tc.wantErr) {
				t.Fatalf("SendData err = %v, want %q/%v", err, tc.wantText, tc.wantErr)
			}
			var rec *BroadcastRecipientError
			if !errors.As(err, &rec) || rec.ClientID() != c.ID || rec.Category() != tc.wantCat {
				t.Fatalf("wrapper = %#v", err)
			}
			if testSendLen(c) != 0 {
				t.Fatalf("stale target received %d queued messages", testSendLen(c))
			}
		})
	}
}

func TestRound8CombinedAlwaysRechecksRequireAuth(t *testing.T) {
	sp, _ := NewSpace("round8-combined-require-auth", nil)
	sp.SetRequireAuth(true)
	c := round8BufferClient(1701)
	c.SetAuth(true)
	if err := sp.Join(c); err != nil {
		t.Fatal(err)
	}
	_, token, err := sp.unicastTarget(c.ID)
	if err != nil {
		t.Fatal(err)
	}
	c.SetAuth(false)
	payload := []byte("x")
	// 兼容旧参数即使传入 checkRequireAuth=false，最终锁域仍必须按当前 IsAuth 复核 requireAuth。
	err = c.sendPreparedForSpaceCombined(sp, token, websocket.BinaryMessage, payload, true, false)
	if !errors.Is(err, ErrNotAuthenticated) || err.Error() != "client is not authenticated" {
		t.Fatalf("combined requireAuth final check err = %v", err)
	}
	if testSendLen(c) != 0 {
		t.Fatal("unauthenticated combined send should not enqueue")
	}
}
