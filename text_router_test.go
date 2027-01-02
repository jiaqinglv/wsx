package ws

import (
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
)

// TestBinaryRouterHandleAlias 验证 Handle 与 Use 语义一致（注册/查询/移除/nil 接收者）。
func TestBinaryRouterHandleAlias(t *testing.T) {
	var nilRouter *BinaryRouter
	nilRouter.Handle(1, func(*Client, *[]byte) error { return nil })

	r := NewBinaryRouter()
	r.Handle(7, func(*Client, *[]byte) error { return nil })
	if _, ok := r.Get(7); !ok {
		t.Fatal("Handle did not register binary type")
	}
	if r.Len() != 1 {
		t.Fatalf("Len = %d, want 1", r.Len())
	}
	r.Handle(7, nil)
	if _, ok := r.Get(7); ok {
		t.Fatal("Handle(nil) did not remove binary type")
	}
}

// TestTextRouterNilAndZeroSafety 覆盖 nil/零值 TextRouter 的只读与注册安全。
func TestTextRouterNilAndZeroSafety(t *testing.T) {
	var nilRouter *TextRouter
	nilRouter.Use("x", func(*Client, string, *[]byte) error { return nil })
	nilRouter.Handle("x", func(*Client, string, *[]byte) error { return nil })
	if _, ok := nilRouter.Get("x"); ok {
		t.Fatal("nil Get should be false")
	}
	if nilRouter.Len() != 0 {
		t.Fatalf("nil Len = %d, want 0", nilRouter.Len())
	}
	if nilRouter.Snapshot() != nil {
		t.Fatal("nil Snapshot should be nil")
	}
	nilRouter.Range(func(string, TextFn) bool { return true })
	nilRouter.Range(nil)
	if err := nilRouter.Emit("x", nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("nil Emit err = %v, want ErrEventNotFound", err)
	}
	if err := nilRouter.Handler()(nil, "x", nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("nil Handler err = %v, want ErrEventNotFound", err)
	}
	if err := nilRouter.BindServer(nil); err == nil {
		t.Fatal("nil BindServer should error")
	}

	// 零值在首次 Handle 前不应惰性建表；首次 Handle 后再惰性初始化。
	var zero TextRouter
	if _, ok := zero.Get("x"); ok {
		t.Fatal("zero Get should be false")
	}
	if zero.Len() != 0 {
		t.Fatalf("zero Len = %d, want 0", zero.Len())
	}
	if zero.Snapshot() != nil {
		t.Fatal("zero Snapshot should be nil")
	}
	zero.Range(func(string, TextFn) bool { return true })
	zero.Range(nil)
	if err := zero.Emit("x", nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("zero Emit err = %v, want ErrEventNotFound", err)
	}
	zero.Use("x", nil) // nil event + nil table
	zero.Handle("news", func(*Client, string, *[]byte) error { return nil })
	if got := zero.Len(); got != 1 {
		t.Fatalf("zero Len after Handle = %d, want 1", got)
	}
	zero.Use("news", nil)
	if got := zero.Len(); got != 0 {
		t.Fatalf("zero Len after removal = %d, want 0", got)
	}
}

// TestTextRouterEmitCallbackErrorAndPanic 覆盖回调错误、panic 隔离、logger 分支。
func TestTextRouterEmitCallbackErrorAndPanic(t *testing.T) {
	knownErr := errors.New("text route failure")
	r := NewTextRouter()
	r.Handle("err", func(*Client, string, *[]byte) error { return knownErr })
	r.Handle("panic", func(*Client, string, *[]byte) error { panic("text panic") })
	r.Handle("ok", func(*Client, string, *[]byte) error { return nil })

	// nil client => slog.Default logger 分支
	if err := r.Emit("err", nil, nil); !errors.Is(err, knownErr) {
		t.Fatalf("Emit err = %v, want knownErr", err)
	}
	if err := r.Emit("panic", nil, nil); err == nil {
		t.Fatal("Emit panic handler returned nil")
	}
	if err := r.Emit("ok", nil, nil); err != nil {
		t.Fatalf("Emit ok err = %v", err)
	}
	if err := r.Emit("missing", nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("Emit missing err = %v, want ErrEventNotFound", err)
	}

	// c != nil && c.WSServer != nil => server logger 分支
	client := covNewClient(1, nil, covServer())
	if err := r.Emit("ok", client, nil); err != nil {
		t.Fatalf("Emit ok with client err = %v", err)
	}
	// c != nil && c.WSServer == nil => default logger 分支
	if err := r.Emit("ok", &Client{}, nil); err != nil {
		t.Fatalf("Emit ok without server err = %v", err)
	}

	if err := r.Handler()(nil, "ok", nil); err != nil {
		t.Fatalf("Handler known err = %v", err)
	}
	if err := r.Handler()(nil, "missing", nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("Handler missing err = %v, want ErrEventNotFound", err)
	}

	// Snapshot/Range 只读遍历与提前结束。
	seen := 0
	r.Range(func(string, TextFn) bool {
		seen++
		return seen < 2
	})
	if seen != 2 {
		t.Fatalf("Range early stop seen = %d, want 2", seen)
	}
	if snap := r.Snapshot(); len(snap) != 3 {
		t.Fatalf("Snapshot len = %d, want 3", len(snap))
	}
}

// TestTextRouterBindServerLifecycleMerge 覆盖 BindServer 的 nil/生命周期/合并/运行期更新。
func TestTextRouterBindServerLifecycleMerge(t *testing.T) {
	var fallbackCalls, routeCalls, updatedCalls int
	srv := covServer()
	srv.OnTextMessage = func(*Client, string, *[]byte) error {
		fallbackCalls++
		return nil
	}
	r := NewTextRouter()
	r.Handle("route", func(*Client, string, *[]byte) error {
		routeCalls++
		return nil
	})
	if err := r.BindServer(srv); err != nil {
		t.Fatalf("BindServer with previous handler: %v", err)
	}
	if err := srv.OnTextMessage(nil, "route", nil); err != nil || routeCalls != 1 || fallbackCalls != 0 {
		t.Fatalf("bound route err=%v route=%d fallback=%d", err, routeCalls, fallbackCalls)
	}
	if err := srv.OnTextMessage(nil, "fallback", nil); err != nil || fallbackCalls != 1 {
		t.Fatalf("fallback err=%v calls=%d", err, fallbackCalls)
	}
	// 绑定后运行期更新路由表。
	r.Handle("route", func(*Client, string, *[]byte) error {
		updatedCalls++
		return nil
	})
	if err := srv.OnTextMessage(nil, "route", nil); err != nil || updatedCalls != 1 || routeCalls != 1 {
		t.Fatalf("updated route err=%v updated=%d old=%d", err, updatedCalls, routeCalls)
	}
	r.Handle("route", nil)
	if err := srv.OnTextMessage(nil, "route", nil); err != nil {
		t.Fatalf("removed route fallback err = %v", err)
	}
	if fallbackCalls != 2 {
		t.Fatalf("removed route fallback calls = %d, want 2", fallbackCalls)
	}

	// nil / 非 Created 状态拒绝。
	if err := r.BindServer(nil); err == nil {
		t.Fatal("BindServer(nil) should error")
	}
	srvStarted := covServer()
	atomic.StoreInt32(&srvStarted.state, serverStateRunning)
	if err := r.BindServer(srvStarted); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("BindServer non-created err = %v, want ErrServerAlreadyStarted", err)
	}

	// 原 OnTextMessage 为 nil 时绑定为唯一处理器。
	srvNoPrev := covServer()
	var noPrevCalls int
	rNoPrev := NewTextRouter()
	rNoPrev.Handle("only", func(*Client, string, *[]byte) error {
		noPrevCalls++
		return nil
	})
	if err := rNoPrev.BindServer(srvNoPrev); err != nil {
		t.Fatalf("BindServer without previous: %v", err)
	}
	if err := srvNoPrev.OnTextMessage(nil, "only", nil); err != nil || noPrevCalls != 1 {
		t.Fatalf("only route err=%v calls=%d", err, noPrevCalls)
	}
	if err := srvNoPrev.OnTextMessage(nil, "missing", nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("missing route without previous err = %v, want ErrEventNotFound", err)
	}

	// 端到端文本帧分发：srv.OnTextMessage 由 TextRouter 处理。
	srvDispatch := covServer()
	var dispatchCalls int
	rDispatch := NewTextRouter()
	rDispatch.Handle("news", func(*Client, string, *[]byte) error {
		dispatchCalls++
		return nil
	})
	if err := rDispatch.BindServer(srvDispatch); err != nil {
		t.Fatalf("BindServer dispatch: %v", err)
	}
	client := covNewClient(2, nil, srvDispatch)
	client.SetAuth(true)
	payload, _ := json.Marshal(EventMessage{EventName: "news", Data: []byte("hello")})
	if !client.handleMessageWithScope(websocket.TextMessage, payload, nil, nil) {
		t.Fatal("text dispatch stopped unexpectedly")
	}
	if dispatchCalls != 1 {
		t.Fatalf("dispatch calls = %d, want 1", dispatchCalls)
	}
}

// TestBinaryRouterMerge 覆盖 BinaryRouter 合并的 nil/空源/覆盖/保留策略。
func TestBinaryRouterMerge(t *testing.T) {
	var nilDst *BinaryRouter
	nilDst.Merge(nil, true)
	nilDst.Merge(NewBinaryRouter(), false)

	var zeroSrc BinaryRouter
	zeroSrc.Handle(1, func(*Client, *[]byte) error { return nil })
	var zeroDst BinaryRouter
	zeroDst.Merge(&zeroSrc, false)
	if _, ok := zeroDst.Get(1); !ok {
		t.Fatal("zero-value Merge did not initialize destination")
	}

	existingCalls, incomingCalls := 0, 0
	src := NewBinaryRouter()
	src.Handle(1, func(*Client, *[]byte) error { incomingCalls++; return nil })
	src.Handle(2, func(*Client, *[]byte) error { return nil })
	dst := NewBinaryRouter()
	dst.Handle(1, func(*Client, *[]byte) error { existingCalls++; return nil })
	dst.Merge(src, false)
	if _, ok := dst.Get(2); !ok {
		t.Fatal("Merge did not add non-conflicting route")
	}
	if existingCalls != 0 || incomingCalls != 0 {
		t.Fatalf("duplicate overwrite=false should not call handlers: existing=%d incoming=%d", existingCalls, incomingCalls)
	}
	// 调用保留的处理器验证是旧处理器。
	if h, _ := dst.Get(1); h != nil {
		_ = h(nil, nil)
	}
	if existingCalls != 1 || incomingCalls != 0 {
		t.Fatalf("Merge overwrite=false kept wrong handler: existing=%d incoming=%d", existingCalls, incomingCalls)
	}

	dst2 := NewBinaryRouter()
	dst2.Handle(1, func(*Client, *[]byte) error { return nil })
	dst2.Merge(src, true)
	if h, _ := dst2.Get(1); h != nil {
		_ = h(nil, nil)
	}
	if incomingCalls != 1 {
		t.Fatalf("Merge overwrite=true incoming calls = %d, want 1", incomingCalls)
	}
	if _, ok := dst2.Get(1); !ok {
		t.Fatal("Merge overwrite=true removed route")
	}
}

// TestTextRouterMerge 覆盖 TextRouter 合并的 nil/空源/覆盖/保留策略。
func TestTextRouterMerge(t *testing.T) {
	var nilDst *TextRouter
	nilDst.Merge(nil, true)
	nilDst.Merge(NewTextRouter(), false)

	var zeroSrc TextRouter
	zeroSrc.Handle("news", func(*Client, string, *[]byte) error { return nil })
	var zeroDst TextRouter
	zeroDst.Merge(&zeroSrc, false)
	if _, ok := zeroDst.Get("news"); !ok {
		t.Fatal("zero-value text Merge did not initialize destination")
	}

	incoming := 0
	src := NewTextRouter()
	src.Handle("news", func(*Client, string, *[]byte) error { incoming++; return nil })
	src.Handle("chat", func(*Client, string, *[]byte) error { return nil })
	existing := 0
	dst := NewTextRouter()
	dst.Handle("news", func(*Client, string, *[]byte) error { existing++; return nil })
	dst.Merge(src, false)
	if _, ok := dst.Get("chat"); !ok {
		t.Fatal("text Merge did not add non-conflicting event")
	}
	if h, _ := dst.Get("news"); h != nil {
		_ = h(nil, "news", nil)
	}
	if existing != 1 || incoming != 0 {
		t.Fatalf("text Merge overwrite=false kept wrong handler: existing=%d incoming=%d", existing, incoming)
	}
	dst.Merge(src, true)
	if h, _ := dst.Get("news"); h != nil {
		_ = h(nil, "news", nil)
	}
	if incoming != 1 {
		t.Fatalf("text Merge overwrite=true incoming = %d, want 1", incoming)
	}
}

// TestMessageRouterHandleMergeAndBind 覆盖 MessageRouter 的链式注册、合并和绑定。
func TestMessageRouterHandleMergeAndBind(t *testing.T) {
	var nilM *MessageRouter
	if nilM.HandleBinary(1, func(*Client, *[]byte) error { return nil }) != nil {
		t.Fatal("nil MessageRouter HandleBinary should return nil")
	}
	if nilM.HandleText("news", func(*Client, string, *[]byte) error { return nil }) != nil {
		t.Fatal("nil MessageRouter HandleText should return nil")
	}
	nilM.Merge(&MessageRouter{}, false)
	if err := nilM.BindServer(covServer()); err == nil {
		t.Fatal("nil MessageRouter BindServer should error")
	}
	if err := nilM.BindServer(nil); err == nil {
		t.Fatal("nil MessageRouter BindServer(nil) should error")
	}

	m := &MessageRouter{}
	var binaryCalls, textCalls int
	chain := m.HandleBinary(1, func(*Client, *[]byte) error { binaryCalls++; return nil }).
		HandleText("news", func(*Client, string, *[]byte) error { textCalls++; return nil })
	if chain != m || m.Binary == nil || m.Text == nil {
		t.Fatal("MessageRouter chained registration did not initialize routers")
	}
	if m.Binary.Len() != 1 || m.Text.Len() != 1 {
		t.Fatalf("len after Handle = %d/%d, want 1/1", m.Binary.Len(), m.Text.Len())
	}

	// Merge from nil / empty other and from other with both route kinds.
	m.Merge(nil, true)
	m.Merge(&MessageRouter{}, false)
	other := NewMessageRouter()
	other.HandleBinary(2, func(*Client, *[]byte) error { return nil })
	other.HandleText("chat", func(*Client, string, *[]byte) error { return nil })
	// 合并到零值 MessageRouter 时惰性创建两侧路由器。
	zeroMerge := &MessageRouter{}
	zeroMerge.Merge(other, true)
	if zeroMerge.Binary == nil || zeroMerge.Text == nil {
		t.Fatal("zero MessageRouter Merge did not initialize both routers")
	}
	m.Merge(other, true)
	if _, ok := m.Binary.Get(2); !ok {
		t.Fatal("MessageRouter Merge did not merge binary routes")
	}
	if _, ok := m.Text.Get("chat"); !ok {
		t.Fatal("MessageRouter Merge did not merge text routes")
	}

	// 零值 MessageRouter 只设置一侧时也能绑定；另一侧为 nil。
	onlyText := &MessageRouter{Text: NewTextRouter()}
	onlyText.HandleText("only", func(*Client, string, *[]byte) error { textCalls++; return nil })
	if err := onlyText.BindServer(nil); err == nil {
		t.Fatal("MessageRouter BindServer nil server should error")
	}
	onlyTextSrv := covServer()
	if err := onlyText.BindServer(onlyTextSrv); err != nil {
		t.Fatalf("MessageRouter text-only BindServer: %v", err)
	}
	if err := onlyTextSrv.OnTextMessage(nil, "only", nil); err != nil || textCalls != 1 {
		t.Fatalf("text-only bind err=%v calls=%d", err, textCalls)
	}

	// 非创建态：Binary/Text 任一绑定返回错误（覆盖两处 error 分支）。
	started := covServer()
	atomic.StoreInt32(&started.state, serverStateRunning)
	if err := m.BindServer(started); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("MessageRouter both BindServer non-created err = %v, want ErrServerAlreadyStarted", err)
	}
	onlyTextStarted := covServer()
	atomic.StoreInt32(&onlyTextStarted.state, serverStateRunning)
	if err := onlyText.BindServer(onlyTextStarted); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("MessageRouter text-only BindServer non-created err = %v, want ErrServerAlreadyStarted", err)
	}

	// 两侧均 nil -> no-op bind。
	if err := (&MessageRouter{}).BindServer(covServer()); err != nil {
		t.Fatalf("empty MessageRouter BindServer err = %v", err)
	}

	// 正常绑定：二进制 + 文本都可用。
	srv := covServer()
	if err := m.BindServer(srv); err != nil {
		t.Fatalf("MessageRouter BindServer: %v", err)
	}
	if err := srv.currentBinaryHandler()(1, nil, nil); err != nil || binaryCalls != 1 {
		t.Fatalf("binary dispatch err=%v calls=%d", err, binaryCalls)
	}
	if err := srv.OnTextMessage(nil, "news", nil); err != nil || textCalls != 2 {
		t.Fatalf("text dispatch err=%v calls=%d", err, textCalls)
	}
}
