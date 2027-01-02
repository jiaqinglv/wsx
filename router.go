// router.go 实现 BinaryRouter 路由分发：处理器表由 internal/router.Table 提供，
// Emit/Handler/BindServer 负责回调隔离与 Server 二进制处理器快照合并。

package ws

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/router"
)

// BinaryFn 是二进制消息处理函数。
type BinaryFn func(c *Client, message *[]byte) error

// BinaryRouter 二进制消息类型路由。
// 事件表私有化并通过 Use/Get/Range/Snapshot/Len 受控访问，避免外部直接修改 map
// 与内部锁产生并发竞争。注意：当前 BinaryRouter 为可选辅助组件，Server 的二进制
// 消息分发通过 Server.SetOnBinaryMessage/BindServer 发布的原子处理器快照完成；
// 绑定后路由表仍可通过 Use 在运行期更新（读取路由表快照，无需重新发布处理器）。
type BinaryRouter struct {
	initOnce   sync.Once
	tableReady atomic.Bool
	table      *router.Table[uint32, BinaryFn]
}

// NewBinaryRouter 创建带初始化事件表的路由器。
func NewBinaryRouter() *BinaryRouter {
	r := &BinaryRouter{table: router.NewTable[uint32, BinaryFn]()}
	r.tableReady.Store(true)
	return r
}

// ensureTable 返回已初始化的内部事件表；零值 BinaryRouter 并发 Use/Get 安全。
func (r *BinaryRouter) ensureTable() *router.Table[uint32, BinaryFn] {
	r.initOnce.Do(func() {
		if r.table == nil {
			r.table = router.NewTable[uint32, BinaryFn]()
		}
		r.tableReady.Store(true)
	})
	return r.table
}

// currentTable 仅返回已初始化的表，不为零值对象惰性建表（nil 安全）。
func (r *BinaryRouter) currentTable() *router.Table[uint32, BinaryFn] {
	if !r.tableReady.Load() {
		return nil
	}
	return r.ensureTable()
}

// Use 添加事件到消息路由；event 为 nil 时移除该类型处理器，nil 接收者安全。
func (r *BinaryRouter) Use(mType uint32, event BinaryFn) {
	if r == nil {
		return
	}
	if event == nil {
		if table := r.currentTable(); table != nil {
			table.Del(mType)
		}
		return
	}
	r.ensureTable().Set(mType, event)
}

// Handle 是 Use 的别名：按二进制消息类型注册处理器，event 为 nil 时移除。
// 与 Use 语义完全一致，便于调用方使用 Handle/Route 风格命名；不引入 URL path 路由。
func (r *BinaryRouter) Handle(mType uint32, event BinaryFn) {
	r.Use(mType, event)
}

// Merge 将 other 的二进制路由合并到 r。overwrite 为 true 时 other 覆盖同类型
// 已有处理器，false 时保留 r 原有处理器；nil 接收者/other 安全，other 为空也不改变 r。
// 合并按当前快照完成，运行期并发 Use 与 Merge 的最终结果遵循后写入者优先。
func (r *BinaryRouter) Merge(other *BinaryRouter, overwrite bool) {
	if r == nil || other == nil {
		return
	}
	for mType, event := range other.Snapshot() {
		if _, exists := r.Get(mType); exists && !overwrite {
			continue
		}
		r.Handle(mType, event)
	}
}

// Get 获取指定类型的处理器副本。
func (r *BinaryRouter) Get(mType uint32) (BinaryFn, bool) {
	if r == nil {
		return nil, false
	}
	table := r.currentTable()
	if table == nil {
		return nil, false
	}
	event, ok := table.Get(mType)
	return event, ok && event != nil
}

// Len 返回已注册处理器数量。
func (r *BinaryRouter) Len() int {
	if r == nil {
		return 0
	}
	table := r.currentTable()
	if table == nil {
		return 0
	}
	return table.Len()
}

// Snapshot 返回事件表的浅拷贝快照，调用方可安全遍历。
func (r *BinaryRouter) Snapshot() map[uint32]BinaryFn {
	if r == nil {
		return nil
	}
	table := r.currentTable()
	if table == nil {
		return nil
	}
	return table.Snapshot()
}

// Range 按只读快照遍历处理器；fn 返回 false 时提前结束。
func (r *BinaryRouter) Range(fn func(uint32, BinaryFn) bool) {
	if r == nil || fn == nil {
		return
	}
	for mType, event := range r.Snapshot() {
		if !fn(mType, event) {
			return
		}
	}
}

// Emit 触发二进制消息类型路由；nil 接收者/未知类型返回包装了 ErrEventNotFound 的错误。
func (r *BinaryRouter) Emit(mType uint32, c *Client, message *[]byte) error {
	if r == nil {
		return fmt.Errorf("%w: binary router is nil", ErrEventNotFound)
	}
	event, ok := r.Get(mType)
	if !ok {
		return fmt.Errorf("%w: binary message handler %d not found", ErrEventNotFound, mType)
	}
	logger := slog.Default()
	if c != nil && c.WSServer != nil {
		logger = c.WSServer.loggerOrDefault()
	}
	cbErr, panicErr := runUserCallbackErr(logger, "BinaryRouter handler", func() error {
		return event(c, message)
	})
	if panicErr != nil {
		return panicErr
	}
	return cbErr
}

// Events 已私有化；如需只读访问请使用 Snapshot 或 Range。
// 旧版 BinaryRouter.Events 公开 map 的迁移方式：读写分别改用 Use/Get/Snapshot/Range。

// Handler 返回可用于 Server.SetOnBinaryMessage 的路由处理器；未注册类型返回
// 包装 ErrEventNotFound 的错误。
func (r *BinaryRouter) Handler() func(messageType uint32, client *Client, message *[]byte) error {
	return func(messageType uint32, client *Client, message *[]byte) error {
		return r.Emit(messageType, client, message)
	}
}

// BindServer 将路由器接入 Server 的二进制消息分发流程。
// 必须在 Server 启动前调用；运行期调用返回状态错误。绑定后可通过 Use 在运行期
// 更新路由表（路由闭包读取表快照，无需改 Server 处理器字段）。
// 若 Server 已通过 SetOnBinaryMessage 发布处理器，则合并：优先匹配本路由器已注册
// 类型，未注册类型（ErrEventNotFound）时回退调用原有处理器，避免静默覆盖。
func (r *BinaryRouter) BindServer(s *Server) error {
	if s == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	handler := r.Handler()
	// 与 Start 的状态迁移通过 serverLock 互斥；处理器发布使用原子快照，无回调配置锁。
	lock := s.serverLock()
	lock.Lock()
	defer lock.Unlock()
	if atomic.LoadInt32(&s.state) != serverStateCreated {
		return NewError(ErrorCategoryServer, ErrorCodeState, "binary router must be bound before server start", ErrServerAlreadyStarted)
	}
	if prev := s.currentBinaryHandler(); prev != nil {
		s.publishBinaryHandler(func(messageType uint32, client *Client, message *[]byte) error {
			err := handler(messageType, client, message)
			if errors.Is(err, ErrEventNotFound) {
				return prev(messageType, client, message)
			}
			return err
		})
		return nil
	}
	s.publishBinaryHandler(handler)
	return nil
}

// TextFn 是文本 EventMessage 事件处理函数；message 为解析后的 EventMessage.Data。
type TextFn func(c *Client, eventName string, message *[]byte) error

// TextRouter 文本 EventMessage 按 event_name 路由。
// 与 BinaryRouter 类似：表由内部 router.Table 保护，Use/Handle 可在绑定后运行期更新；
// 与 Server.OnTextMessage 绑定；Server.OnEventMessage 优先级更高（设置后不会再调用
// OnTextMessage，因此 TextRouter 不生效）。默认不自动接入 Server。
type TextRouter struct {
	initOnce   sync.Once
	tableReady atomic.Bool
	table      *router.Table[string, TextFn]
}

// NewTextRouter 创建带初始化事件表的文本事件路由器。
func NewTextRouter() *TextRouter {
	r := &TextRouter{table: router.NewTable[string, TextFn]()}
	r.tableReady.Store(true)
	return r
}

// ensureTable 返回已初始化的内部事件表；零值 TextRouter 并发 Handle/Get 安全。
func (r *TextRouter) ensureTable() *router.Table[string, TextFn] {
	r.initOnce.Do(func() {
		if r.table == nil {
			r.table = router.NewTable[string, TextFn]()
		}
		r.tableReady.Store(true)
	})
	return r.table
}

// currentTable 仅返回已初始化的表，不为零值对象惰性建表（nil 安全）。
func (r *TextRouter) currentTable() *router.Table[string, TextFn] {
	if !r.tableReady.Load() {
		return nil
	}
	return r.ensureTable()
}

// Use 添加文本事件处理器；event 为 nil 时移除该事件名，nil 接收者安全。
func (r *TextRouter) Use(eventName string, event TextFn) {
	if r == nil {
		return
	}
	if event == nil {
		if table := r.currentTable(); table != nil {
			table.Del(eventName)
		}
		return
	}
	r.ensureTable().Set(eventName, event)
}

// Handle 是 Use 的别名：按文本 EventMessage 的 event_name 注册处理器。
func (r *TextRouter) Handle(eventName string, event TextFn) {
	r.Use(eventName, event)
}

// Merge 将 other 的文本事件路由合并到 r。overwrite 为 true 时 other 覆盖同事件名
// 已有处理器，false 时保留 r 原有处理器；nil 接收者/other 安全，other 为空也不改变 r。
func (r *TextRouter) Merge(other *TextRouter, overwrite bool) {
	if r == nil || other == nil {
		return
	}
	for eventName, event := range other.Snapshot() {
		if _, exists := r.Get(eventName); exists && !overwrite {
			continue
		}
		r.Handle(eventName, event)
	}
}

// Get 获取指定事件名的处理器副本。
func (r *TextRouter) Get(eventName string) (TextFn, bool) {
	if r == nil {
		return nil, false
	}
	table := r.currentTable()
	if table == nil {
		return nil, false
	}
	event, ok := table.Get(eventName)
	return event, ok && event != nil
}

// Len 返回已注册文本事件处理器数量。
func (r *TextRouter) Len() int {
	if r == nil {
		return 0
	}
	table := r.currentTable()
	if table == nil {
		return 0
	}
	return table.Len()
}

// Snapshot 返回事件表的浅拷贝快照，调用方可安全遍历。
func (r *TextRouter) Snapshot() map[string]TextFn {
	if r == nil {
		return nil
	}
	table := r.currentTable()
	if table == nil {
		return nil
	}
	return table.Snapshot()
}

// Range 按只读快照遍历处理器；fn 返回 false 时提前结束。
func (r *TextRouter) Range(fn func(string, TextFn) bool) {
	if r == nil || fn == nil {
		return
	}
	for eventName, event := range r.Snapshot() {
		if !fn(eventName, event) {
			return
		}
	}
}

// Emit 触发文本事件路由；nil 接收者/未知事件名返回包装了 ErrEventNotFound 的错误。
func (r *TextRouter) Emit(eventName string, c *Client, message *[]byte) error {
	if r == nil {
		return fmt.Errorf("%w: text router is nil", ErrEventNotFound)
	}
	event, ok := r.Get(eventName)
	if !ok {
		return fmt.Errorf("%w: text message handler %q not found", ErrEventNotFound, eventName)
	}
	logger := slog.Default()
	if c != nil && c.WSServer != nil {
		logger = c.WSServer.loggerOrDefault()
	}
	cbErr, panicErr := runUserCallbackErr(logger, "TextRouter handler", func() error {
		return event(c, eventName, message)
	})
	if panicErr != nil {
		return panicErr
	}
	return cbErr
}

// Handler 返回可用于 Server.OnTextMessage 的处理函数；未注册事件返回
// 包装 ErrEventNotFound 的错误。
func (r *TextRouter) Handler() func(client *Client, eventName string, message *[]byte) error {
	return func(client *Client, eventName string, message *[]byte) error {
		return r.Emit(eventName, client, message)
	}
}

// BindServer 将文本路由器接入 Server.OnTextMessage。
// 必须在 Server 启动前调用；运行期调用返回状态错误。若已有 OnTextMessage，
// 则优先本路由器已注册事件，未注册事件（ErrEventNotFound）回退原有处理器；
// 绑定后可通过 Use/Handle 在运行期更新路由表。Server.OnEventMessage 设置后
// 优先于 OnTextMessage，此时 TextRouter 不会被分发。
func (r *TextRouter) BindServer(s *Server) error {
	if s == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	handler := r.Handler()
	lock := s.serverLock()
	lock.Lock()
	defer lock.Unlock()
	if atomic.LoadInt32(&s.state) != serverStateCreated {
		return NewError(ErrorCategoryServer, ErrorCodeState, "text router must be bound before server start", ErrServerAlreadyStarted)
	}
	if prev := s.OnTextMessage; prev != nil {
		s.OnTextMessage = func(client *Client, eventName string, message *[]byte) error {
			err := handler(client, eventName, message)
			if errors.Is(err, ErrEventNotFound) {
				return prev(client, eventName, message)
			}
			return err
		}
		return nil
	}
	s.OnTextMessage = handler
	return nil
}

// MessageRouter 统一管理 BinaryRouter 与 TextRouter；二者底层仍分别接入
// Server.SetOnBinaryMessage 与 Server.OnTextMessage，不改变帧类型分发语义。
// 零值可用；字段可单独替换/置空。
type MessageRouter struct {
	// Binary 处理 WebSocket BinaryMessage 的自定义消息类型；nil 表示不注册二进制路由。
	Binary *BinaryRouter
	// Text 处理 WebSocket TextMessage 的 EventMessage event_name；nil 表示不注册文本路由。
	Text *TextRouter
}

// NewMessageRouter 创建包含空 BinaryRouter/TextRouter 的统一路由器。
func NewMessageRouter() *MessageRouter {
	return &MessageRouter{Binary: NewBinaryRouter(), Text: NewTextRouter()}
}

// HandleBinary 注册二进制消息类型并返回自身以支持链式调用；nil 接收者返回 nil。
func (m *MessageRouter) HandleBinary(mType uint32, event BinaryFn) *MessageRouter {
	if m == nil {
		return nil
	}
	if m.Binary == nil {
		m.Binary = NewBinaryRouter()
	}
	m.Binary.Handle(mType, event)
	return m
}

// HandleText 注册文本 EventMessage 事件名并返回自身以支持链式调用；nil 接收者返回 nil。
func (m *MessageRouter) HandleText(eventName string, event TextFn) *MessageRouter {
	if m == nil {
		return nil
	}
	if m.Text == nil {
		m.Text = NewTextRouter()
	}
	m.Text.Handle(eventName, event)
	return m
}

// Merge 将 other 的二进制/文本路由合并到 m；nil 接收者/other 安全。
// overwrite 同时作用于 BinaryRouter 与 TextRouter 的同 key 冲突。
func (m *MessageRouter) Merge(other *MessageRouter, overwrite bool) {
	if m == nil || other == nil {
		return
	}
	if other.Binary != nil {
		if m.Binary == nil {
			m.Binary = NewBinaryRouter()
		}
		m.Binary.Merge(other.Binary, overwrite)
	}
	if other.Text != nil {
		if m.Text == nil {
			m.Text = NewTextRouter()
		}
		m.Text.Merge(other.Text, overwrite)
	}
}

// BindServer 将非 nil 的 Binary/Text 路由器绑定到 Server；必须在 Server.Start 前调用。
// 任一路由器绑定失败（nil server/非创建态）会返回对应错误；调用方应避免在部分成功后
// 继续使用同一 Server，或重建 Server 后重新绑定。nil 接收者返回参数错误。
func (m *MessageRouter) BindServer(s *Server) error {
	if m == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "message router is nil", nil)
	}
	if s == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	if m.Binary == nil && m.Text == nil {
		return nil
	}
	if m.Binary != nil {
		if err := m.Binary.BindServer(s); err != nil {
			return err
		}
	}
	if m.Text != nil {
		if err := m.Text.BindServer(s); err != nil {
			return err
		}
	}
	return nil
}
