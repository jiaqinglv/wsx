package ws

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

func seoPopFrame(t *testing.T, c *Client) []byte {
	t.Helper()
	msg, ok := testSendTryDequeue(c)
	if !ok {
		t.Fatalf("client %d has no queued frame", c.ID)
	}
	frame := append([]byte(nil), msg.data...)
	c.releaseMessageBudget(msg)
	return frame
}

func seoNoQueued(t *testing.T, c *Client) {
	t.Helper()
	if n := testSendLen(c); n != 0 {
		t.Fatalf("client %d queued %d frames, want 0", c.ID, n)
	}
}

func seoExpectFrame(t *testing.T, c *Client, codec protocol.Codec, typ ClientMessageType, payload []byte) {
	t.Helper()
	want, err := codec.EncodeFrame(typ, payload)
	if err != nil {
		t.Fatalf("expected frame encode: %v", err)
	}
	got := seoPopFrame(t, c)
	if string(got) != string(want) {
		t.Fatalf("client %d frame = %x, want %x", c.ID, got, want)
	}
}

func TestSpaceSendAllEncodedJSONV1V2AndSendData(t *testing.T) {
	sp, err := NewSpace("seo-mixed-json", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(9101)
	cV2 := round8BufferClient(9102)
	setRootClientProtocol(cV2, "v2", false)
	if err := sp.Join(cV1); err != nil {
		t.Fatal(err)
	}
	if err := sp.Join(cV2); err != nil {
		t.Fatal(err)
	}

	payload := map[string]string{"k": "v"}
	wantPayload := []byte(`{"k":"v"}`)
	if errs := sp.SendAll(0, 100, payload); len(errs) != 0 {
		t.Fatalf("SendAll mixed errs = %v", errs)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, 100, wantPayload)
	seoExpectFrame(t, cV2, protocol.CodecV2{}, 100, wantPayload)

	if err := sp.SendData(cV1.ID, 101, payload); err != nil {
		t.Fatalf("SendData v1: %v", err)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, 101, wantPayload)
	if err := sp.SendData(cV2.ID, 102, payload); err != nil {
		t.Fatalf("SendData v2: %v", err)
	}
	seoExpectFrame(t, cV2, protocol.CodecV2{}, 102, wantPayload)

	// 注入编码入口仍生效于广播与单播，且不改写返回字节。
	sp.spaceLock().Lock()
	sp.jsonMarshal = func(any) ([]byte, error) { return []byte(`{"custom":1}`), nil }
	sp.spaceLock().Unlock()
	if errs := sp.SendAll(0, 103, payload); len(errs) != 0 {
		t.Fatalf("SendAll injected errs = %v", errs)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, 103, []byte(`{"custom":1}`))
	seoExpectFrame(t, cV2, protocol.CodecV2{}, 103, []byte(`{"custom":1}`))
	if err := sp.SendData(cV1.ID, 104, payload); err != nil {
		t.Fatalf("SendData injected: %v", err)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, 104, []byte(`{"custom":1}`))

	// 注入编码错误保持广播单项错误与单播收件人包装错误语义。
	marshalErr := errors.New("seo marshal failure")
	sp.spaceLock().Lock()
	sp.jsonMarshal = func(any) ([]byte, error) { return nil, marshalErr }
	sp.spaceLock().Unlock()
	if errs := sp.SendAll(0, 105, payload); len(errs) != 1 || !errors.Is(errs[0], marshalErr) {
		t.Fatalf("SendAll injected error = %v", errs)
	}
	seoNoQueued(t, cV1)
	seoNoQueued(t, cV2)
	if err := sp.SendData(cV1.ID, 106, payload); !errors.Is(err, marshalErr) {
		t.Fatalf("SendData injected error = %v", err)
	}
	seoNoQueued(t, cV1)
}

func TestSpaceSendAllEncodedAllV2AndLegacyType7(t *testing.T) {
	sp, err := NewSpace("seo-all-v2", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV2 := round8BufferClient(9201)
	setRootClientProtocol(cV2, "v2", false)
	if err := sp.Join(cV2); err != nil {
		t.Fatal(err)
	}
	if errs := sp.SendAll(0, LegacySYSMessage, map[string]int{"n": 1}); len(errs) != 0 {
		t.Fatalf("SendAll all-v2 errs = %v", errs)
	}
	seoExpectFrame(t, cV2, protocol.CodecV2{}, LegacySYSMessage, []byte(`{"n":1}`))

	// v1-only 路径保持 Legacy 类型原样输出（不映射为 SYS_MESSAGE）。
	v1Space, err := NewSpace("seo-all-v1-legacy", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(9202)
	if err := v1Space.Join(cV1); err != nil {
		t.Fatal(err)
	}
	if errs := v1Space.SendAll(0, LegacySYSMessage, map[string]int{"n": 2}); len(errs) != 0 {
		t.Fatalf("SendAll v1 legacy errs = %v", errs)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, LegacySYSMessage, []byte(`{"n":2}`))
}

func TestSpaceSendAllEncodedEmptyControlPayload(t *testing.T) {
	sp, err := NewSpace("seo-empty-control", nil)
	if err != nil {
		t.Fatal(err)
	}
	cV1 := round8BufferClient(9301)
	cV2 := round8BufferClient(9302)
	setRootClientProtocol(cV2, "v2", false)
	if err := sp.Join(cV1); err != nil {
		t.Fatal(err)
	}
	if err := sp.Join(cV2); err != nil {
		t.Fatal(err)
	}
	sp.spaceLock().Lock()
	sp.jsonMarshal = func(any) ([]byte, error) { return []byte{}, nil }
	sp.spaceLock().Unlock()
	// 控制类型允许空 payload：复用 NewSendMessage 校验后仍可封帧广播。
	if errs := sp.SendAll(0, PING, "ignored"); len(errs) != 0 {
		t.Fatalf("SendAll empty control errs = %v", errs)
	}
	seoExpectFrame(t, cV1, protocol.CodecV1{}, PING, []byte{})
	seoExpectFrame(t, cV2, protocol.CodecV2{}, PING, []byte{})
	// 非控制类型空 payload 保持 ErrInvalidMessage。
	if errs := sp.SendAll(0, 100, "ignored"); len(errs) != 1 || !errors.Is(errs[0], ErrInvalidMessage) {
		t.Fatalf("SendAll empty non-control errs = %v", errs)
	}
	seoNoQueued(t, cV1)
	seoNoQueued(t, cV2)
}

func TestSpaceSendAllEncodedOversizeBranches(t *testing.T) {
	newSpace := func(t *testing.T, name string, versions ...string) (*Space, []*Client) {
		t.Helper()
		sp, err := NewSpace(name, nil)
		if err != nil {
			t.Fatal(err)
		}
		clients := make([]*Client, 0, len(versions))
		for i, version := range versions {
			c := round8BufferClient(int64(9400 + len(name) + i))
			setRootClientProtocol(c, version, false)
			if err := sp.Join(c); err != nil {
				t.Fatal(err)
			}
			clients = append(clients, c)
		}
		return sp, clients
	}
	withPayload := func(sp *Space, n int) {
		sp.spaceLock().Lock()
		sp.jsonMarshal = func(any) ([]byte, error) { return make([]byte, n), nil }
		sp.spaceLock().Unlock()
	}

	// 全 v1 超限命中 v1 SealFrame 错误。
	spV1, clientsV1 := newSpace(t, "seo-oversize-v1", "v1")
	withPayload(spV1, protocol.MaxFrameSize)
	if errs := spV1.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("v1 oversize errs = %v", errs)
	}
	seoNoQueued(t, clientsV1[0])

	// 全 v2 超限命中 v2 原位封帧错误。
	spV2, clientsV2 := newSpace(t, "seo-oversize-v2", "v2")
	withPayload(spV2, protocol.MaxFrameSize-7)
	if errs := spV2.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("v2 oversize errs = %v", errs)
	}
	seoNoQueued(t, clientsV2[0])

	// 混合分组：payload 满足 v1 上限但超过 v2 上限，命中 v2 分组编码错误且 v1 不发送。
	spMixed, clientsMixed := newSpace(t, "seo-oversize-mixed", "v1", "v2")
	withPayload(spMixed, protocol.MaxFrameSize-7)
	if errs := spMixed.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("mixed v2-boundary oversize errs = %v", errs)
	}
	seoNoQueued(t, clientsMixed[0])
	seoNoQueued(t, clientsMixed[1])

	// 混合分组：payload 超过 v1 上限，命中混合路径 v1 SealFrame 错误分支。
	spMixedBig, clientsMixedBig := newSpace(t, "seo-oversize-mixed-big", "v1", "v2")
	withPayload(spMixedBig, protocol.MaxFrameSize)
	if errs := spMixedBig.SendAll(0, 100, 1); len(errs) != 1 || !errors.Is(errs[0], ErrMessageTooLarge) {
		t.Fatalf("mixed oversize errs = %v", errs)
	}
	seoNoQueued(t, clientsMixedBig[0])
	seoNoQueued(t, clientsMixedBig[1])
}

func TestSpaceMemberBufRetentionShrinksByLen(t *testing.T) {
	sp, err := NewSpace("seo-member-buf-shrink", nil)
	if err != nil {
		t.Fatal(err)
	}
	// 容量相对 len 过大的缓冲清理后丢弃，避免成员收缩后常驻大数组。
	shrunk := make([]spaceMember, 1, 2048)
	shrunk[0] = spaceMember{id: 1, client: &Client{ID: 1}, token: 1}
	sp.returnMemberBuf(shrunk)
	if shrunk[0].client != nil {
		t.Fatal("dropped buffer retained client reference")
	}
	if buf := sp.borrowMemberBuf(); buf != nil {
		t.Fatalf("shrunk buffer should be dropped, got cap=%d", cap(buf))
	}

	// 边界内（len=0, cap=memberBufShrinkSlack）仍保留复用。
	spKeep, err := NewSpace("seo-member-buf-keep", nil)
	if err != nil {
		t.Fatal(err)
	}
	spKeep.returnMemberBuf(make([]spaceMember, 0, memberBufShrinkSlack))
	kept := spKeep.borrowMemberBuf()
	if kept == nil || cap(kept) != memberBufShrinkSlack {
		t.Fatalf("boundary buffer not retained: len=%d cap=%d", len(kept), cap(kept))
	}
}

func TestSpaceMarshalJSONNilReceiverAndHelperSnapshot(t *testing.T) {
	var nilSpace *Space
	got, err := nilSpace.marshalJSON(map[string]int{"a": 1})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"a":1}` {
		t.Fatalf("nil space marshalJSON = %q", got)
	}
	if nilSpace.jsonMarshaler() != nil {
		t.Fatal("nil space jsonMarshaler should be nil")
	}
	custom := func(any) ([]byte, error) { return []byte(`1`), nil }
	sp := &Space{}
	sp.spaceLock().Lock()
	sp.jsonMarshal = custom
	sp.spaceLock().Unlock()
	if fn := sp.jsonMarshaler(); fn == nil {
		t.Fatal("injected marshaler not returned")
	}
	buf, payload, err := sp.encodeJSONWithHeader("ignored")
	if err != nil {
		t.Fatal(err)
	}
	if len(buf) != protocol.MaxFrameHeaderSize+1 || string(payload) != "1" {
		t.Fatalf("encodeJSONWithHeader buf=%d payload=%q", len(buf), payload)
	}
	if !json.Valid(payload) {
		t.Fatalf("payload not valid JSON: %q", payload)
	}
}
