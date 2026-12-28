package ws

import (
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
)

// TestCleanupRegressionHeartbeatBucketMiddleRemoval 覆盖清理后心跳桶侵入式链表的
// 中间节点/尾节点/头节点删除与空桶堆回收路径，防止移除旧辅助后测试仅覆盖头节点删除。
func TestCleanupRegressionHeartbeatBucketMiddleRemoval(t *testing.T) {
	idx := &heartbeatIndex{
		shards: []*heartbeatShard{{
			entries: make(map[int64]*heartbeatEntry),
			buckets: make(map[int64]*heartbeatBucket),
		}},
		shardCount: 1,
	}
	sh := idx.shards[0]
	for id := int64(1); id <= 3; id++ {
		idx.putIndexedEntryLocked(sh, &heartbeatEntry{id: id, token: uint64(id), deadlineRel: 0})
	}
	if len(sh.entries) != 3 || sh.tracked != 3 || sh.bucketsN != 1 || idx.tracked.Load() != 3 || idx.buckets.Load() != 1 {
		t.Fatalf("unexpected initial bucket state entries=%d tracked=%d bucketsN=%d idxTracked=%d idxBuckets=%d",
			len(sh.entries), sh.tracked, sh.bucketsN, idx.tracked.Load(), idx.buckets.Load())
	}
	bucket := sh.entries[2].bucket
	if bucket == nil || bucket.head != sh.entries[1] || bucket.tail != sh.entries[3] {
		t.Fatal("bucket chain order not established")
	}

	// 中间节点：prev/next 均非 nil，验证双向链表链接修复。
	if !idx.removeIndexedEntryLocked(sh, sh.entries[2]) {
		t.Fatal("remove middle entry failed")
	}
	if bucket.head != sh.entries[1] || bucket.tail != sh.entries[3] {
		t.Fatal("bucket head/tail changed after middle removal")
	}
	if sh.entries[1].next != sh.entries[3] || sh.entries[3].prev != sh.entries[1] {
		t.Fatal("middle removal did not relink neighbors")
	}
	if bucket.count != 2 || sh.tracked != 2 || idx.tracked.Load() != 2 {
		t.Fatalf("counts after middle removal bucket=%d tracked=%d idxTracked=%d", bucket.count, sh.tracked, idx.tracked.Load())
	}

	// 尾节点：prev 非 nil、next 为 nil。
	if !idx.removeIndexedEntryLocked(sh, sh.entries[3]) {
		t.Fatal("remove tail entry failed")
	}
	if bucket.tail != sh.entries[1] || sh.entries[1].next != nil {
		t.Fatal("tail removal did not update links")
	}

	// 头节点：prev 为 nil，删除后桶为空并应从桶堆移除。
	if !idx.removeIndexedEntryLocked(sh, sh.entries[1]) {
		t.Fatal("remove head entry failed")
	}
	if len(sh.entries) != 0 || len(sh.buckets) != 0 || len(sh.heap) != 0 || sh.tracked != 0 || sh.bucketsN != 0 ||
		idx.tracked.Load() != 0 || idx.buckets.Load() != 0 {
		t.Fatalf("empty bucket not released entries=%d buckets=%d heap=%d tracked=%d bucketsN=%d idxTracked=%d idxBuckets=%d",
			len(sh.entries), len(sh.buckets), len(sh.heap), sh.tracked, sh.bucketsN, idx.tracked.Load(), idx.buckets.Load())
	}
}

// TestCleanupRegressionRemovedWrapperProductionPaths 验证清理旧包装后，调用方直接使用的
// 生产路径仍保持公开解析/发送/关闭/广播聚合/配置解析契约。
func TestCleanupRegressionRemovedWrapperProductionPaths(t *testing.T) {
	// 事件公开 API（原 parseEventMessage/validateEventName/maxEventNameLength 包装已移除）。
	if _, err := ParseEventMessage([]byte(`{"event_name":"news","data":"aGVsbG8="}`)); err != nil {
		t.Fatalf("ParseEventMessage valid err=%v", err)
	}
	if _, err := ParseEventMessage([]byte(`{"event_name":"news"} {}`)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("ParseEventMessage trailing err=%v", err)
	}
	if err := ValidateEventName(strings.Repeat("a", 257)); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("ValidateEventName too long err=%v", err)
	}

	// 配置代理前缀解析（原 parseTrustedProxyPrefixesFromConfig 包装已移除）。
	if prefixes, ok := parseTrustedProxyPrefixesChecked(nil); prefixes != nil || !ok {
		t.Fatal("nil trusted proxy config should be valid empty")
	}
	if prefixes, ok := parseTrustedProxyPrefixesChecked(&WSConfig{TrustedProxies: []string{"bad"}}); prefixes != nil || ok {
		t.Fatal("invalid trusted proxy config should fail closed")
	}
	if prefixes, ok := parseTrustedProxyPrefixesChecked(&WSConfig{TrustedProxies: []string{"127.0.0.1"}}); !ok || len(prefixes) != 1 {
		t.Fatalf("valid trusted proxy config prefixes=%v ok=%v", prefixes, ok)
	}

	// 客户端底层入队 guard（原 sendPreparedBinary/Text 包装已移除）。
	var nilClient *Client
	if err := nilClient.enqueueWithGuard(websocket.BinaryMessage, []byte("x"), false, nil, 0); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil client enqueue err=%v", err)
	}
	client := covNewClient(9901, nil, nil)
	testSetClientConn(client, &websocket.Conn{})
	client.sendOnce.Do(func() {})
	testSetSendQueue(client, 1)
	frame := []byte{1, 2, 3}
	if err := client.enqueueWithGuard(websocket.BinaryMessage, frame, false, nil, 0); err != nil {
		t.Fatalf("binary enqueue err=%v", err)
	}
	if msg, ok := testSendTryDequeue(client); !ok {
		t.Fatal("binary frame was not enqueued")
	} else if msg.messageType != websocket.BinaryMessage || string(msg.data) != string(frame) {
		t.Fatalf("unexpected queued binary message=%+v", msg)
	}

	// 直接消息分发（原 handleMessage 包装已移除）：nil scope 保持同样语义。
	msgClient := covNewClient(9902, nil, nil)
	msgClient.SetAuth(true)
	msgClient.OnHeartbeat = func(*[]byte) error { return nil }
	heartbeat := make([]byte, 4)
	binary.BigEndian.PutUint32(heartbeat, uint32(HEARTBEAT))
	if !msgClient.handleMessageWithScope(websocket.BinaryMessage, heartbeat, nil, nil) {
		t.Fatal("nil-scope heartbeat dispatch should continue")
	}
	bad := []byte{1, 2}
	if msgClient.handleMessageWithScope(websocket.BinaryMessage, bad, nil, nil) {
		t.Fatal("malformed frame should stop dispatch")
	}
	_ = msgClient.Close()

	// 关闭 panic 兜底入口（原 finishCloseAfterPanic/finishCloseAfterPanicNotify 已移除）。
	panicClient := covNewClient(9903, nil, nil)
	panicClient.finishClosePanic(true, nil, nil, nil)
	panicClient.finishClosePanic(true, nil, nil, nil) // 幂等重复调用
	if panicClient.getStatus() != CLOSED {
		t.Fatalf("finishClosePanic status=%v want CLOSED", panicClient.getStatus())
	}
	select {
	case <-panicClient.closeDone:
	default:
		t.Fatal("finishClosePanic did not close closeDone")
	}

	// 空间发送权限与广播错误聚合（原 verify/appendBroadcastSendError 包装已移除）。
	policy := spaceSendPolicy{requireAuth: true}
	if err := policy.verifyWithAuth(client, false); !errors.Is(err, ErrNotAuthenticated) {
		t.Fatalf("requireAuth verify err=%v", err)
	}
	if err := policy.verifyWithAuth(client, true); err != nil {
		t.Fatalf("authenticated verify err=%v", err)
	}
	agg := broadcastErrors{}
	closed := &Client{ID: 1, rwMutex: new(sync.RWMutex), connState: testClientConnState(CLOSED, false, false, "")}
	connected := &Client{ID: 2, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
	agg.addSendError(closed, ErrClientClosed)
	agg.addSendError(connected, ErrSendQueueFull)
	errs := agg.result(true)
	if len(errs) != 2 {
		t.Fatalf("broadcast aggregation len=%d errs=%v", len(errs), errs)
	}
	var recipient *BroadcastRecipientError
	if !errors.As(errs[0], &recipient) || recipient.ClientID() != connected.ID {
		t.Fatalf("first aggregated error=%v", errs[0])
	}
	if !errors.Is(errs[1], ErrSpaceDeleted) {
		t.Fatalf("trailing deleted error=%v", errs[1])
	}
}
