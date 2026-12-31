package connect

import (
	"context"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func gateDeadlineSnapshot(gate *asyncWriteGateConn) []time.Time {
	gate.deadlineMu.Lock()
	defer gate.deadlineMu.Unlock()
	return append([]time.Time(nil), gate.deadlines...)
}

func gateDeadlineReset(gate *asyncWriteGateConn) {
	gate.deadlineMu.Lock()
	gate.deadlines = gate.deadlines[:0]
	gate.deadlineMu.Unlock()
}

// gorillaWriteDeadline 读取 gorilla websocket.Conn 内部 writeDeadline 字段：
// gorilla 的 Conn.SetWriteDeadline 只更新该字段（真正下发 net.Conn 发生在 WriteMessage/WriteControl），
// 因此仅拦截 net.Conn.SetWriteDeadline 无法区分“写前刷新 / 写后清空”两种实现。测试通过反射读取
// 该内部字段，直接验证协议状态：写后仍保留本次 deadline，而不是被清空为零值。
func gorillaWriteDeadline(t *testing.T, conn *websocket.Conn) time.Time {
	t.Helper()
	field, ok := reflect.TypeOf(websocket.Conn{}).FieldByName("writeDeadline")
	if !ok {
		t.Fatal("gorilla websocket.Conn has no writeDeadline field")
	}
	return *(*time.Time)(unsafe.Add(unsafe.Pointer(conn), field.Offset))
}

func TestPF03WriteMessageDeadlineRefreshWithoutClear(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  0, // <=0 归一化为默认写超时
	})
	defer c.Close()

	gateDeadlineReset(gate)
	start := time.Now()
	payload := []byte("sync-deadline")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("first SendBytes failed: %v", err)
	}
	first := gateDeadlineSnapshot(gate)
	if len(first) != 1 {
		t.Fatalf("first write deadline calls = %d, want 1", len(first))
	}
	if first[0].IsZero() {
		t.Fatal("first write did not set a non-zero deadline")
	}
	if first[0].Before(start) || first[0].After(start.Add(defaultWriteTimeout+time.Second)) {
		t.Fatalf("first deadline %v not bounded by default write timeout", first[0])
	}
	conn, _ := c.getConn()
	if got := gorillaWriteDeadline(t, conn); got.IsZero() {
		t.Fatal("gorilla writeDeadline was cleared to zero after write (post-write zero clear regression)")
	} else if !got.Equal(first[0]) {
		t.Fatalf("gorilla writeDeadline = %v, want retained %v", got, first[0])
	}

	// 刷新验证：两次写使用不同 deadline（第二次不早于第一次）且写后均未被清空。
	time.Sleep(time.Millisecond)
	secondStart := time.Now()
	if err := c.SendText(&payload); err != nil {
		t.Fatalf("second SendText failed: %v", err)
	}
	all := gateDeadlineSnapshot(gate)
	if len(all) != 2 {
		t.Fatalf("two writes deadline calls = %d, want 2", len(all))
	}
	if all[1].IsZero() || !all[1].After(all[0]) || all[1].Before(secondStart) {
		t.Fatalf("second deadline %v was not refreshed after first %v", all[1], all[0])
	}
	if got := gorillaWriteDeadline(t, conn); !got.Equal(all[1]) {
		t.Fatalf("gorilla writeDeadline after second write = %v, want %v", got, all[1])
	}
}

func TestPF03AsyncWriteMessageDeadlineWithoutClear(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, gate, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  2 * time.Second,
	})
	defer c.Close()

	gateDeadlineReset(gate)
	deadline := time.Now().Add(3 * time.Second)
	if err := c.asyncWriteMessage(websocket.BinaryMessage, []byte("async-deadline"), deadline); err != nil {
		t.Fatalf("asyncWriteMessage failed: %v", err)
	}
	got := gateDeadlineSnapshot(gate)
	if len(got) != 1 {
		t.Fatalf("async write deadline calls = %d, want 1", len(got))
	}
	if !got[0].Equal(deadline) {
		t.Fatalf("async deadline = %v, want %v", got[0], deadline)
	}
	conn, _ := c.getConn()
	if wd := gorillaWriteDeadline(t, conn); !wd.Equal(deadline) {
		t.Fatalf("gorilla writeDeadline = %v, want retained async deadline %v", wd, deadline)
	}
}

// 行为级回归：短 WriteTimeout 到期后，第二次普通写会刷新 deadline 并成功，Ping 使用独立控制帧
// deadline 也成功；写成功后 deadline 仍保留本次值而非清空。
func TestPF03ShortWriteTimeoutRefreshBehavior(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, _, _ := newAsyncClientWithGate(t, ts, &ClientConfig{
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		WriteTimeout:  30 * time.Millisecond,
	})
	defer c.Close()

	payload := []byte("short-deadline")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatalf("first SendBytes failed: %v", err)
	}
	time.Sleep(60 * time.Millisecond) // 超过上次写 deadline
	if err := c.SendText(&payload); err != nil {
		t.Fatalf("second SendText after deadline expiration failed: %v", err)
	}
	if err := c.Ping("p"); err != nil {
		t.Fatalf("Ping after deadline expiration failed: %v", err)
	}
	conn, _ := c.getConn()
	if wd := gorillaWriteDeadline(t, conn); wd.IsZero() {
		t.Fatal("gorilla writeDeadline should remain set after successful writes")
	}
}

func TestPF11SharedDefaultCallbacks(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	if c.OnAuth == nil || c.OnHeartbeat == nil || c.OnPong == nil || c.OnReConnect == nil || c.OnClose == nil || c.OnError == nil || c.OnPing == nil {
		t.Fatal("default callbacks must all be non-nil")
	}
	if err := c.OnAuth(nil); err != nil {
		t.Fatalf("default OnAuth err = %v", err)
	}
	if err := c.OnHeartbeat(nil); err != nil {
		t.Fatalf("default OnHeartbeat err = %v", err)
	}
	if err := c.OnPong(nil); err != nil {
		t.Fatalf("default OnPong err = %v", err)
	}
	if err := c.OnReConnect(nil); err != nil {
		t.Fatalf("default OnReConnect err = %v", err)
	}
	if err := c.OnClose(c.GetID(), c.GetName()); err != nil {
		t.Fatalf("default OnClose err = %v", err)
	}
	if err := c.OnPing(nil); err == nil {
		t.Fatal("default OnPing(nil) should return error")
	}
}

func TestPF11ProtocolStateReuse(t *testing.T) {
	if newConnectProtocol("v1", false).state.Load() != connectV1ProtocolState {
		t.Fatal("v1 protocol should reuse shared locked state")
	}
	if newConnectProtocol("v1", true).state.Load() != connectV1ProtocolState {
		t.Fatal("v1 mapLegacy protocol should reuse shared locked state")
	}
	if newConnectProtocol("v2", false).state.Load() != connectV2ProtocolState {
		t.Fatal("v2 protocol should reuse shared locked state")
	}
	auto := newConnectProtocol("auto", false)
	if auto.state.Load() != connectAutoUnlockedState {
		t.Fatal("auto protocol should start from shared unlocked state")
	}
	if _, err := auto.encodeFrame(ws.HEARTBEAT, []byte{20}); err != nil {
		t.Fatalf("auto encodeFrame failed: %v", err)
	}
	if auto.state.Load() != connectV2ProtocolState {
		t.Fatal("auto outbound lock should reuse shared v2 locked state")
	}
	autoV1 := newConnectProtocol("auto", false)
	autoV1.lockAutoInbound(protocol.CodecV1{})
	if autoV1.state.Load() != connectV1ProtocolState {
		t.Fatal("auto inbound v1 lock should reuse shared v1 locked state")
	}
	autoV2 := newConnectProtocol("auto", false)
	autoV2.lockAutoInbound(protocol.CodecV2{})
	if autoV2.state.Load() != connectV2ProtocolState {
		t.Fatal("auto inbound v2 lock should reuse shared v2 locked state")
	}
	if lockedProtocolStateForCodec(protocol.CodecV1{}) != connectV1ProtocolState ||
		lockedProtocolStateForCodec(protocol.CodecV2{}) != connectV2ProtocolState {
		t.Fatal("lockedProtocolStateForCodec returned wrong shared state")
	}
}
