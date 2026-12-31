package ws

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

// sbbAssertEncodedFrame 断言真实收发帧字节与 protocol codec 规范编码逐字节一致，
// 并复核版本头、消息类型与 payload 解码结果。
func sbbAssertEncodedFrame(t *testing.T, clientID int64, got []byte, messageType int, codec protocol.Codec, wantVersion protocol.CodecVersion, typ ClientMessageType, payload []byte) {
	t.Helper()
	if messageType != websocket.BinaryMessage {
		t.Fatalf("client %d messageType = %d, want binary %d", clientID, messageType, websocket.BinaryMessage)
	}
	want, err := codec.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("client %d encode expected frame: %v", clientID, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("client %d frame bytes = %x, want %x", clientID, got, want)
	}
	detected, err := protocol.DetectCodec(got)
	if err != nil {
		t.Fatalf("client %d detect frame: %v", clientID, err)
	}
	if detected.Version() != wantVersion {
		t.Fatalf("client %d detected version = %v, want %v", clientID, detected.Version(), wantVersion)
	}
	gotType, gotPayload, err := detected.DecodeFrame(got)
	if err != nil {
		t.Fatalf("client %d decode frame: %v", clientID, err)
	}
	if gotType != typ || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("client %d decode type=%d payload=%q, want type=%d payload=%q", clientID, gotType, gotPayload, typ, payload)
	}
}

func sbbAssertMixedAuthOrder(t *testing.T, order []int64, v1 map[int64]bool, v2 map[int64]bool) {
	t.Helper()
	seenV2 := false
	gotV1, gotV2 := 0, 0
	for _, id := range order {
		switch {
		case v1[id]:
			if seenV2 {
				t.Fatalf("v1 recipient %d dispatched after v2 in mixed broadcast (order=%v)", id, order)
			}
			gotV1++
		case v2[id]:
			seenV2 = true
			gotV2++
		}
	}
	if gotV1 != len(v1) || gotV2 != len(v2) {
		t.Fatalf("mixed broadcast auth order counts = v1:%d v2:%d, want %d/%d (order=%v)", gotV1, gotV2, len(v1), len(v2), order)
	}
}

// TestSpaceBroadcastBehaviorSyncMixedFramesAndOrder 通过公开 Space.SendAll 路径验证
// v1/v2/混合客户端的真实帧字节、版本头、排除成员、连续广播的每客户端顺序，以及
// 混合分组中 v1 收件人先于 v2 收件人派发。
func TestSpaceBroadcastBehaviorSyncMixedFramesAndOrder(t *testing.T) {
	sp, err := NewSpace("sbb-sync-mixed", nil)
	if err != nil {
		t.Fatal(err)
	}
	v1a := round8BufferClient(8101)
	v1b := round8BufferClient(8102)
	v2a := round8BufferClient(8103)
	v2b := round8BufferClient(8104)
	setRootClientProtocol(v2a, "v2", false)
	setRootClientProtocol(v2b, "v2", false)
	for _, c := range []*Client{v1a, v1b, v2a, v2b} {
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}

	var orderMu sync.Mutex
	var authOrder []int64
	sp.SetRequireAuth(false)
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(c *Client) bool {
		orderMu.Lock()
		authOrder = append(authOrder, c.ID)
		orderMu.Unlock()
		return true
	})
	takeOrder := func() []int64 {
		orderMu.Lock()
		defer orderMu.Unlock()
		out := append([]int64(nil), authOrder...)
		authOrder = nil
		return out
	}

	type sbbSyncPayload struct {
		Kind string `json:"kind"`
		Seq  int    `json:"seq"`
	}
	p1 := sbbSyncPayload{Kind: "first<>&", Seq: 1}
	want1, err := json.Marshal(p1)
	if err != nil {
		t.Fatal(err)
	}
	const typ1 ClientMessageType = 101
	if errs := sp.SendAll(v1a.ID, typ1, p1); len(errs) != 0 {
		t.Fatalf("SendAll call1 errs = %v", errs)
	}
	sbbAssertMixedAuthOrder(t, takeOrder(), map[int64]bool{v1b.ID: true}, map[int64]bool{v2a.ID: true, v2b.ID: true})

	p2 := sbbSyncPayload{Kind: "second", Seq: 2}
	want2, err := json.Marshal(p2)
	if err != nil {
		t.Fatal(err)
	}
	const typ2 ClientMessageType = 102
	if errs := sp.SendAll(0, typ2, p2); len(errs) != 0 {
		t.Fatalf("SendAll call2 errs = %v", errs)
	}
	sbbAssertMixedAuthOrder(t, takeOrder(),
		map[int64]bool{v1a.ID: true, v1b.ID: true},
		map[int64]bool{v2a.ID: true, v2b.ID: true})

	// 每个成员按调用顺序收到真实帧；排除成员仅收到第二次广播。
	type sbbWantFrame struct {
		typ     ClientMessageType
		payload []byte
	}
	sbbCheckQueued := func(c *Client, codec protocol.Codec, version protocol.CodecVersion, frames ...sbbWantFrame) {
		t.Helper()
		for _, f := range frames {
			frame := seoPopFrame(t, c)
			sbbAssertEncodedFrame(t, c.ID, frame, websocket.BinaryMessage, codec, version, f.typ, f.payload)
		}
		seoNoQueued(t, c)
	}
	sbbCheckQueued(v1b, protocol.CodecV1{}, protocol.CodecVersionV1,
		sbbWantFrame{typ1, want1}, sbbWantFrame{typ2, want2})
	sbbCheckQueued(v2a, protocol.CodecV2{}, protocol.CodecVersionV2,
		sbbWantFrame{typ1, want1}, sbbWantFrame{typ2, want2})
	sbbCheckQueued(v2b, protocol.CodecV2{}, protocol.CodecVersionV2,
		sbbWantFrame{typ1, want1}, sbbWantFrame{typ2, want2})
	sbbCheckQueued(v1a, protocol.CodecV1{}, protocol.CodecVersionV1,
		sbbWantFrame{typ2, want2})
}

// TestSpaceBroadcastBehaviorSyncErrorAggregationAndClosedSkip 通过公开广播路径验证：
// 逐收件人失败按 ClientID 升序聚合、关闭成员静默跳过、成功成员仍收到真实帧且失败/关闭成员不入队。
func TestSpaceBroadcastBehaviorSyncErrorAggregationAndClosedSkip(t *testing.T) {
	sp, err := NewSpace("sbb-sync-errors", nil)
	if err != nil {
		t.Fatal(err)
	}
	okV1 := round8BufferClient(8110)
	okV2 := round8BufferClient(8111)
	setRootClientProtocol(okV2, "v2", false)
	failIDs := []int64{8003, 8001, 8002}
	fails := make(map[int64]*Client, len(failIDs))
	closed := round8BufferClient(8000)
	for _, id := range failIDs {
		c := round8BufferClient(id)
		c.rwMutex.Lock()
		c.localBudget.SetLimit(1)
		c.rwMutex.Unlock()
		fails[id] = c
	}
	all := []*Client{okV1, okV2, closed}
	for _, c := range fails {
		all = append(all, c)
	}
	for _, c := range all {
		if err := sp.Join(c); err != nil {
			t.Fatal(err)
		}
	}
	closed.rwMutex.Lock()
	testSetClientStatus(closed, CLOSED)
	closed.rwMutex.Unlock()

	type sbbErrPayload struct {
		N int `json:"n"`
	}
	payload := sbbErrPayload{N: 7}
	wantPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	const typ ClientMessageType = 110
	errs := sp.SendAll(0, typ, payload)
	if len(errs) != 3 {
		t.Fatalf("SendAll errs len = %d, want 3: %v", len(errs), errs)
	}
	wantSorted := []int64{8001, 8002, 8003}
	for i, wantID := range wantSorted {
		var rec *BroadcastRecipientError
		if !errors.As(errs[i], &rec) || rec.ClientID() != wantID {
			t.Fatalf("errs[%d] = %#v, want recipient %d", i, errs[i], wantID)
		}
		if !errors.Is(errs[i], ErrQueuedBytesExceeded) || rec.Category() != BroadcastErrorCategoryQueuedBytesExceeded {
			t.Fatalf("errs[%d] = %v category=%q, want queued bytes exceeded", i, errs[i], rec.Category())
		}
	}
	for _, c := range []*Client{okV1, okV2} {
		frame := seoPopFrame(t, c)
		codec := protocol.Codec(protocol.CodecV1{})
		version := protocol.CodecVersionV1
		if c == okV2 {
			codec = protocol.CodecV2{}
			version = protocol.CodecVersionV2
		}
		sbbAssertEncodedFrame(t, c.ID, frame, websocket.BinaryMessage, codec, version, typ, wantPayload)
		seoNoQueued(t, c)
	}
	seoNoQueued(t, closed)
	for id, c := range fails {
		seoNoQueued(t, c)
		if got := c.Stats().DroppedMessages; got != 1 {
			t.Fatalf("failed client %d dropped = %d, want 1", id, got)
		}
	}
}

// TestSpaceBroadcastBehaviorOwnedSharedFrameFailureAndRelease 验证共享帧 owned 广播在
// 部分收件人失败时仍向成功收件人交付正确字节，且 onRelease 延迟到所有成功 writer 退出后恰好一次。
func TestSpaceBroadcastBehaviorOwnedSharedFrameFailureAndRelease(t *testing.T) {
	srv := sfbServer(true, 4096, 4096)
	ok1 := sfbClient(8302, srv)
	ok2 := sfbClient(8303, srv)
	fail := sfbClient(8301, srv)
	fail.rwMutex.Lock()
	fail.localBudget.SetLimit(1)
	fail.rwMutex.Unlock()
	sp := sfbJoinSpace(t, "sbb-owned-failure", ok1, ok2, fail)
	payload := []byte("owned-shared-frame-bytes")
	var calls atomic.Int32
	released := make(chan struct{})
	errs := sp.SendAllBytesOwned(0, payload, func() {
		if calls.Add(1) == 1 {
			close(released)
		}
	})
	if len(errs) != 1 {
		t.Fatalf("SendAllBytesOwned errs = %v, want one failure", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != fail.ID || !errors.Is(errs[0], ErrQueuedBytesExceeded) {
		t.Fatalf("owned failure err = %#v, want client %d queued bytes", errs[0], fail.ID)
	}
	select {
	case <-released:
		t.Fatal("owned payload released before successful writers exited")
	default:
	}
	msgs1 := ownedDrainMsgs(ok1)
	msgs2 := ownedDrainMsgs(ok2)
	if len(msgs1) != 1 || len(msgs2) != 1 {
		t.Fatalf("owned queued msgs ok1=%d ok2=%d, want 1/1", len(msgs1), len(msgs2))
	}
	for _, got := range []outboundMessage{msgs1[0], msgs2[0]} {
		if got.messageType != websocket.BinaryMessage || !bytes.Equal(got.data, payload) {
			t.Fatalf("owned frame mt=%d data=%q, want binary %q", got.messageType, got.data, payload)
		}
		if got.frame == nil {
			t.Fatal("owned shared frame budget missing")
		}
	}
	if msgs1[0].frame != msgs2[0].frame {
		t.Fatal("owned recipients did not share the same frame budget")
	}
	ownedCompleteQueuedMsg(ok1, msgs1[0], nil)
	select {
	case <-released:
		t.Fatal("owned payload released before second writer exited")
	default:
	}
	ownedCompleteQueuedMsg(ok2, msgs2[0], nil)
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("owned onRelease not called after all writers exited")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("owned onRelease calls = %d, want 1", got)
	}
	if n := testSendLen(fail); n != 0 {
		t.Fatalf("failed owned recipient queued %d messages, want 0", n)
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("owned shared frame GlobalQueuedBytes = %d, want 0", got)
	}
	if st := srv.Stats(); st.BudgetAnomalies != 0 {
		t.Fatalf("owned shared frame budget anomalies = %d", st.BudgetAnomalies)
	}
}

// TestSpaceBroadcastBehaviorAsyncTypedMixedFramesAndAuthFIFO 在异步广播启用场景下
// 验证 typed 广播真实入队帧字节：v1/v2 分组编码、非认证与认证重检任务的每客户端 FIFO 顺序，
// 且认证路径同样为 v2 成员使用 v2 帧。
func TestSpaceBroadcastBehaviorAsyncTypedMixedFramesAndAuthFIFO(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 1
		c.SpaceBroadcastAuthWorkers = 4
		c.SpaceBroadcastAuthTimeoutSeconds = 2
	})
	sp := asyncRegisterSpace(t, srv, "sbb-async-mixed")
	v1 := asyncJoinClient(t, srv, sp, 8201)
	v2a := asyncJoinClient(t, srv, sp, 8202)
	v2b := asyncJoinClient(t, srv, sp, 8203)
	setRootClientProtocol(v2a, "v2", false)
	setRootClientProtocol(v2b, "v2", false)

	type sbbAsyncPayload struct {
		Seq  int    `json:"seq"`
		Text string `json:"text"`
	}
	p1 := sbbAsyncPayload{Seq: 1, Text: "first"}
	want1, err := json.Marshal(p1)
	if err != nil {
		t.Fatal(err)
	}
	const typ1 ClientMessageType = 201
	task1, err := srv.SendAllSpaceAsync(ctx, "sbb-async-mixed", typ1, p1)
	if err != nil {
		t.Fatal(err)
	}
	res1, err := task1.Wait(ctx)
	if err != nil || res1.Recipients != 3 || res1.Enqueued != 3 {
		t.Fatalf("task1 res=%+v err=%v", res1, err)
	}

	sp.SetRequireAuth(false)
	sp.SetRecheckAuthOnSend(true)
	sp.SetSpaceAuth(func(*Client) bool { return true })
	p2 := sbbAsyncPayload{Seq: 2, Text: "auth-second"}
	want2, err := json.Marshal(p2)
	if err != nil {
		t.Fatal(err)
	}
	const typ2 ClientMessageType = 202
	task2, err := srv.SendAllSpaceAsync(ctx, "sbb-async-mixed", typ2, p2)
	if err != nil {
		t.Fatal(err)
	}
	res2, err := task2.Wait(ctx)
	if err != nil || res2.Recipients != 3 || res2.Enqueued != 3 {
		t.Fatalf("task2 res=%+v err=%v", res2, err)
	}

	for _, tc := range []struct {
		c       *Client
		codec   protocol.Codec
		version protocol.CodecVersion
	}{
		{v1, protocol.CodecV1{}, protocol.CodecVersionV1},
		{v2a, protocol.CodecV2{}, protocol.CodecVersionV2},
		{v2b, protocol.CodecV2{}, protocol.CodecVersionV2},
	} {
		msgs := asyncDrainClient(tc.c)
		if len(msgs) != 2 {
			t.Fatalf("client %d queued msgs = %d, want 2", tc.c.ID, len(msgs))
		}
		sbbAssertEncodedFrame(t, tc.c.ID, msgs[0].data, msgs[0].messageType, tc.codec, tc.version, typ1, want1)
		sbbAssertEncodedFrame(t, tc.c.ID, msgs[1].data, msgs[1].messageType, tc.codec, tc.version, typ2, want2)
	}
}

// TestSpaceBroadcastBehaviorAsyncTypedMixedErrorPath 覆盖异步 typed 混合广播的局部失败路径：
// 失败样本按 ClientID 返回、成功 v1/v2 成员收到各自版本的精确帧。
func TestSpaceBroadcastBehaviorAsyncTypedMixedErrorPath(t *testing.T) {
	ctx := context.Background()
	srv := asyncTestServer(t, func(c *WSConfig) { c.SpaceBroadcastWorkers = 1 })
	sp := asyncRegisterSpace(t, srv, "sbb-async-error")
	okV1 := asyncJoinClient(t, srv, sp, 8211)
	okV2 := asyncJoinClient(t, srv, sp, 8212)
	full := asyncJoinClient(t, srv, sp, 8210)
	setRootClientProtocol(okV2, "v2", false)
	setRootClientProtocol(full, "v2", false)
	full.rwMutex.Lock()
	testSetSendQueue(full, 1)
	testFillSendQueue(full, 1)
	full.rwMutex.Unlock()

	type sbbAsyncErrPayload struct {
		Val string `json:"val"`
	}
	payload := sbbAsyncErrPayload{Val: "async-error-path"}
	wantPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	const typ ClientMessageType = 210
	task, err := srv.SendAllSpaceAsync(ctx, "sbb-async-error", typ, payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := task.Wait(ctx)
	if err != nil {
		t.Fatalf("recipient failure must not surface top-level error: %v", err)
	}
	if res.Recipients != 3 || res.Enqueued != 2 || res.Failed != 1 {
		t.Fatalf("result = %+v, want recipients=3 enqueued=2 failed=1", res)
	}
	if len(res.Samples) != 1 {
		t.Fatalf("samples len = %d, want 1", len(res.Samples))
	}
	if got := res.Samples[0].ClientID(); got != full.ID {
		t.Fatalf("sample clientID = %d, want %d", got, full.ID)
	}
	if !errors.Is(res.Samples[0], ErrSendQueueFull) || res.Samples[0].Category() != BroadcastErrorCategoryQueueFull {
		t.Fatalf("sample = %v category=%q, want queue full", res.Samples[0], res.Samples[0].Category())
	}
	for _, tc := range []struct {
		c       *Client
		codec   protocol.Codec
		version protocol.CodecVersion
	}{
		{okV1, protocol.CodecV1{}, protocol.CodecVersionV1},
		{okV2, protocol.CodecV2{}, protocol.CodecVersionV2},
	} {
		msgs := asyncDrainClient(tc.c)
		if len(msgs) != 1 {
			t.Fatalf("client %d queued msgs = %d, want 1", tc.c.ID, len(msgs))
		}
		sbbAssertEncodedFrame(t, tc.c.ID, msgs[0].data, msgs[0].messageType, tc.codec, tc.version, typ, wantPayload)
	}
	if msgs := asyncDrainClient(full); len(msgs) != 1 {
		t.Fatalf("failed client retained %d messages after drain, want placeholder only", len(msgs))
	}
}

// TestSpaceBroadcastBehaviorOversizeV2V1Boundary 验证 M5 边界在 (v2max, v1max] 区间的公开语义：
// 空空间无目标协议版本仍成功；全 v1 成功且帧字节精确；全 v2 报 ErrMessageTooLarge；
// 混合分组在编码 v2 帧时失败且不向任何成员入队。
func TestSpaceBroadcastBehaviorOversizeV2V1Boundary(t *testing.T) {
	v1MaxPayload := protocol.MaxFrameSize - protocol.FrameHeaderSize
	v2MaxPayload := protocol.MaxFrameSize - protocol.FrameHeaderV2Size
	payloadLen := v2MaxPayload + 1
	if payloadLen > v1MaxPayload {
		t.Fatalf("test precondition failed: v2 boundary %d > v1 max %d", payloadLen, v1MaxPayload)
	}
	payload := make([]byte, payloadLen)
	for i := range payload {
		payload[i] = 'a'
	}
	withPayload := func(sp *Space) {
		sp.spaceLock().Lock()
		sp.jsonMarshal = func(any) ([]byte, error) { return payload, nil }
		sp.spaceLock().Unlock()
	}
	const typ ClientMessageType = 120

	empty, err := NewSpace("sbb-oversize-v2v1-empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	withPayload(empty)
	if errs := empty.SendAll(0, typ, 1); errs != nil {
		t.Fatalf("empty space (v2max, v1max] payload errs = %v, want nil", errs)
	}

	spV1, err := NewSpace("sbb-oversize-v2v1-v1", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(8401)
	setRootClientProtocol(cV1, "v1", false)
	if err := spV1.Join(cV1); err != nil {
		t.Fatal(err)
	}
	withPayload(spV1)
	if errs := spV1.SendAll(0, typ, 1); len(errs) != 0 {
		t.Fatalf("all-v1 boundary errs = %v", errs)
	}
	frameV1 := seoPopFrame(t, cV1)
	sbbAssertEncodedFrame(t, cV1.ID, frameV1, websocket.BinaryMessage, protocol.CodecV1{}, protocol.CodecVersionV1, typ, payload)
	seoNoQueued(t, cV1)

	spV2, err := NewSpace("sbb-oversize-v2v1-v2", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV2 := round8BufferClient(8402)
	setRootClientProtocol(cV2, "v2", false)
	if err := spV2.Join(cV2); err != nil {
		t.Fatal(err)
	}
	withPayload(spV2)
	errs := spV2.SendAll(0, typ, 1)
	if len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("all-v2 boundary errs = %v, want ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, cV2)

	spMixed, err := NewSpace("sbb-oversize-v2v1-mixed", nil)
	if err != nil {
		t.Fatal(err)
	}
	mV1 := round8BufferClient(8403)
	mV2 := round8BufferClient(8404)
	setRootClientProtocol(mV1, "v1", false)
	setRootClientProtocol(mV2, "v2", false)
	if err := spMixed.Join(mV1); err != nil {
		t.Fatal(err)
	}
	if err := spMixed.Join(mV2); err != nil {
		t.Fatal(err)
	}
	withPayload(spMixed)
	errs = spMixed.SendAll(0, typ, 1)
	if len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("mixed boundary errs = %v, want ErrMessageTooLarge", errs)
	}
	seoNoQueued(t, mV1)
	seoNoQueued(t, mV2)
}
