package ws

import (
	"context"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCloneClientConfigIsolatesSlicesWithoutTLSClone(t *testing.T) {
	if cloneClientConfig(nil) != nil {
		t.Fatal("nil config clone must be nil")
	}
	cfg := &WSConfig{
		TrustedProxies:     []string{"127.0.0.1"},
		EventNameWhitelist: []string{"allowed"},
	}
	cfg.SetConfigGeneration(42)
	cp := cloneClientConfig(cfg)
	if cp == nil || cp == cfg {
		t.Fatal("clone must return a distinct config snapshot")
	}
	if cp.ConfigGeneration() != 42 {
		t.Fatalf("clone generation = %d, want 42", cp.ConfigGeneration())
	}
	if len(cp.TrustedProxies) != 1 || cp.TrustedProxies[0] != "127.0.0.1" ||
		len(cp.EventNameWhitelist) != 1 || cp.EventNameWhitelist[0] != "allowed" {
		t.Fatalf("clone slice values = %+v / %+v", cp.TrustedProxies, cp.EventNameWhitelist)
	}
	cfg.TrustedProxies[0] = "10.0.0.1"
	cfg.EventNameWhitelist[0] = "changed"
	if cp.TrustedProxies[0] != "127.0.0.1" || cp.EventNameWhitelist[0] != "allowed" {
		t.Fatal("clone must copy slice backing arrays")
	}
	bare := cloneClientConfig(&WSConfig{})
	if bare == nil || bare.TrustedProxies != nil || bare.EventNameWhitelist != nil {
		t.Fatalf("bare clone = %+v", bare)
	}
}

func TestCallbackOnBinaryStartSnapshotAndManualFallback(t *testing.T) {
	cfg := covValidConfig()
	cfg.IdleTimeout = -1
	var firstCalls, secondCalls int
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
			firstCalls++
			return nil
		})
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	c := covNewClient(9910, nil, srv)
	c.SetAuth(true)
	frame := covFrame(ClientMessageType(123), []byte("hi"))
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message with start handler should continue")
	}
	if firstCalls != 1 || secondCalls != 0 {
		t.Fatalf("start handler calls = (%d,%d), want (1,0)", firstCalls, secondCalls)
	}

	// 启动后通过 SetOnBinaryMessage 替换处理器应立即生效（M1 运行期更新语义）。
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		secondCalls++
		return nil
	})
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message after handler replacement should continue")
	}
	if firstCalls != 1 || secondCalls != 1 {
		t.Fatalf("replaced handler calls = (%d,%d), want (1,1)", firstCalls, secondCalls)
	}

	// 启动后设为 nil：不再调用旧 handler，按无处理器路径继续（UNKNOWN_MESSAGE_TYPE）。
	srv.SetOnBinaryMessage(nil)
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message after disabling handler should continue")
	}
	if firstCalls != 1 || secondCalls != 1 {
		t.Fatalf("disabled handler calls = (%d,%d), want (1,1)", firstCalls, secondCalls)
	}

	// 启动时 handler 为 nil，启动后从 nil 设为非 nil 应立即生效。
	cfgNil := covValidConfig()
	cfgNil.IdleTimeout = -1
	nilStart, err := NewServer(context.Background(), cfgNil, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := nilStart.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = nilStart.Stop(ctx)
	})
	nc := covNewClient(9911, nil, nilStart)
	nc.SetAuth(true)
	if !nc.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message with nil start handler should continue")
	}
	var lateCalls int
	nilStart.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		lateCalls++
		return nil
	})
	if !nc.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message after setting handler from nil should continue")
	}
	if lateCalls != 1 {
		t.Fatalf("handler set after start calls = %d, want 1", lateCalls)
	}

	// 未启动的手工 Server 同样通过原子快照获取当前回调（含运行期替换）。
	var manualFirst, manualSecond int
	manual := covServer()
	manual.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		manualFirst++
		return nil
	})
	mc := covNewClient(9912, nil, manual)
	mc.SetAuth(true)
	if !mc.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message with manual server should continue")
	}
	manual.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		manualSecond++
		return nil
	})
	if !mc.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message with manual replacement should continue")
	}
	if manualFirst != 1 || manualSecond != 1 {
		t.Fatalf("manual handler calls = (%d,%d), want (1,1)", manualFirst, manualSecond)
	}

	// Stop 后通过 Setter 更新处理器不依赖任何启动快照，后续手工分发读取最新快照。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("Stop server: %v", err)
	}
	var stopUpdateCalls int
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		stopUpdateCalls++
		return nil
	})
	if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
		t.Fatal("binary message after Stop and handler update should continue")
	}
	if stopUpdateCalls != 1 {
		t.Fatalf("post-Stop updated handler calls = %d, want 1", stopUpdateCalls)
	}
}

func TestStopNotifyTerminalRingWrapGrowAndDepth(t *testing.T) {
	n := &stopNotifier{}
	if n.terminalQueueDepthLocked() != 0 || n.popTerminalLocked() != nil {
		t.Fatal("empty terminal ring should have zero depth and nil pop")
	}
	mk := func(tag string) *stopNotifyTerminalTask {
		return &stopNotifyTerminalTask{client: &Client{ID: int64(len(tag))}}
	}
	t1, t2, t3 := mk("a"), mk("b"), mk("c")

	// 空 -> 1 -> 扩容到 2 -> 出队制造 head 前移 -> 尾下标回绕。
	n.appendTerminalLocked(t1)
	if n.terminalQueueDepthLocked() != 1 {
		t.Fatalf("depth after first append = %d", n.terminalQueueDepthLocked())
	}
	n.appendTerminalLocked(t2)
	if len(n.terminalQueue) != 2 || n.terminalCount != 2 || n.terminalHead != 0 {
		t.Fatalf("after grow: len=%d head=%d count=%d", len(n.terminalQueue), n.terminalHead, n.terminalCount)
	}
	if got := n.popTerminalLocked(); got != t1 {
		t.Fatalf("pop first = %v, want t1", got)
	}
	n.appendTerminalLocked(t3)
	if got := n.terminalAtLocked(1); got != t3 {
		t.Fatalf("wrapped tail = %v, want t3", got)
	}
	// 出队直到 head 回绕到 0 并清空复位。
	if got := n.popTerminalLocked(); got != t2 {
		t.Fatalf("pop wrapped head = %v, want t2", got)
	}
	if got := n.popTerminalLocked(); got != t3 {
		t.Fatalf("pop last = %v, want t3", got)
	}
	if n.terminalQueue != nil || n.terminalHead != 0 || n.terminalCount != 0 {
		t.Fatalf("drained ring not reset: len=%d head=%d count=%d", len(n.terminalQueue), n.terminalHead, n.terminalCount)
	}
	if n.popTerminalLocked() != nil {
		t.Fatal("pop on drained ring should return nil")
	}

	// head 非 0 且满容量时扩容需按环形顺序复制（覆盖 terminalAtLocked 回绕分支）。
	t4, t5, t6 := mk("d"), mk("e"), mk("f")
	n.appendTerminalLocked(t4)
	n.appendTerminalLocked(t5)
	if got := n.popTerminalLocked(); got != t4 {
		t.Fatalf("grow setup pop = %v, want t4", got)
	}
	n.appendTerminalLocked(t6) // head=1, count=2, len=2
	n.appendTerminalLocked(t1) // full -> grow to 4, copy wrapped order [t5, t6]
	if len(n.terminalQueue) != 4 || n.terminalHead != 0 || n.terminalCount != 3 {
		t.Fatalf("after wrapped grow: len=%d head=%d count=%d", len(n.terminalQueue), n.terminalHead, n.terminalCount)
	}
	for i, want := range []*stopNotifyTerminalTask{t5, t6, t1} {
		if got := n.terminalAtLocked(i); got != want {
			t.Fatalf("ring order[%d] = %v, want %v", i, got, want)
		}
	}
	for n.terminalCount > 0 {
		_ = n.popTerminalLocked()
	}
	if n.terminalQueue != nil || n.terminalHead != 0 {
		t.Fatalf("second drain not reset: len=%d head=%d", len(n.terminalQueue), n.terminalHead)
	}
}
