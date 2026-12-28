package ws

import (
	"testing"

	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// testSendRecvCh 返回发送队列的只读接收端，供 select 消费。
func testSendRecvCh(c *Client) <-chan outboundMessage {
	return c.sendCh.Recv()
}

// testSendRecv 阻塞接收一条队列消息（不释放预算）。
func testSendRecv(c *Client) outboundMessage {
	return <-c.sendCh.Recv()
}

// testSendTryDequeue 非阻塞出队一条消息（不释放预算）。
func testSendTryDequeue(c *Client) (outboundMessage, bool) {
	return c.sendCh.TryDequeue()
}

// testSendEnqueue 非阻塞入队一条消息。
func testSendEnqueue(c *Client, msg outboundMessage) bool {
	return c.sendCh.TryEnqueue(msg)
}

// testSendLen 返回发送队列当前长度快照。
func testSendLen(c *Client) int {
	return c.sendCh.Len()
}

// testSendCap 返回发送队列容量。
func testSendCap(c *Client) int {
	return c.sendCh.Cap()
}

// testSendDrain 排空发送队列并保持队列开启；release 为 true 时逐条释放消息预算。
// 未启用队列（nil）时返回 nil。
func testSendDrain(c *Client, release bool) []outboundMessage {
	if c == nil || !c.sendCh.Enabled() {
		return nil
	}
	msgs := c.sendCh.Drain()
	if release {
		for _, msg := range msgs {
			c.releaseMessageBudget(msg)
		}
	}
	return msgs
}

// testSetSendQueue 将客户端发送队列设置为指定容量的启用队列。
// capacity 为 0 表示无缓冲队列（仍为启用状态）。
func testSetSendQueue(c *Client, capacity int) {
	c.sendCh = clientstate.NewOutboxQueue[outboundMessage](capacity)
}

// testDisableSendQueue 禁用发送队列（sendCh==nil），保持同步直写语义。
func testDisableSendQueue(c *Client) {
	c.sendCh = nil
}

// testFillSendQueue 向队列非阻塞放入 n 条占位消息，用于构造满队列场景。
func testFillSendQueue(c *Client, n int) {
	for i := 0; i < n; i++ {
		if !testSendEnqueue(c, outboundMessage{}) {
			panic("testFillSendQueue: send queue is full")
		}
	}
}

// testCloseSendQueue 幂等关闭发送队列并在锁外释放首次关闭时丢弃的待处理消息预算/租约。
// 未启用队列时为 no-op。
func testCloseSendQueue(c *Client) {
	if c == nil || !c.sendCh.Enabled() {
		return
	}
	for _, msg := range c.sendCh.CloseAndDrain() {
		c.releaseMessageBudget(msg)
		abortMessageLease(msg.lease)
	}
}

// testSetSendEnqueueHook 注入仅测试使用的入队 hook（传 nil 恢复队列正常入队）。
// 用于覆盖入队路径 panic 恢复分支。
func testSetSendEnqueueHook(c *Client, hook func(outboundMessage) bool) {
	c.sendEnqueueHook = hook
}

func TestClientSendQueueCloseSemantics(t *testing.T) {
	// 队列入队/排空/关闭后拒绝入队且不再接收。
	c := covNewClient(9500, nil, nil)
	testSetSendQueue(c, 2)
	if !testSendEnqueue(c, outboundMessage{data: []byte("queued")}) {
		t.Fatal("enqueue before close failed")
	}
	if got := testSendLen(c); got != 1 {
		t.Fatalf("Len before drain = %d, want 1", got)
	}
	if msgs := testSendDrain(c, true); len(msgs) != 1 || string(msgs[0].data) != "queued" {
		t.Fatalf("drain before close = %+v", msgs)
	}
	testFillSendQueue(c, 1)
	testCloseSendQueue(c)
	if testSendLen(c) != 0 {
		t.Fatalf("Len after close = %d, want 0", testSendLen(c))
	}
	if testSendEnqueue(c, outboundMessage{}) {
		t.Fatal("closed queue should reject enqueue")
	}
	if _, ok := testSendTryDequeue(c); ok {
		t.Fatal("closed queue should reject dequeue")
	}

	// 写循环观察到队列关闭（Recv ok=false）应立即退出，不空转零值消息。
	wc := covNewClient(9501, nil, nil)
	testSetSendQueue(wc, 1)
	testCloseSendQueue(wc)
	wc.writeLoop()
	select {
	case <-wc.writerDone:
	default:
		t.Fatal("writeLoop did not exit on closed send queue")
	}

	// 生产关闭清理使用 CloseAndDrain：释放剩余消息并关闭队列。
	rc := covNewClient(9502, nil, nil)
	testSetSendQueue(rc, 1)
	if !testSendEnqueue(rc, outboundMessage{data: []byte("remaining")}) {
		t.Fatal("enqueue remaining failed")
	}
	rc.releaseRemainingQueuedMessages()
	if testSendEnqueue(rc, outboundMessage{}) {
		t.Fatal("releaseRemainingQueuedMessages should close queue")
	}
}
