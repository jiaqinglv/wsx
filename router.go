// router.go 实现 BinaryRouter 路由分发：处理器表由 internal/router.Table 提供，
// Emit/Handler/BindServer 负责回调隔离与 Server.OnBinaryMessage 合并。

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
// 消息分发仍使用 Server.OnBinaryMessage；需通过 BindServer 在 Server 启动前接入
// （运行期调用返回状态错误，且会合并而非覆盖已有的 OnBinaryMessage 处理器）。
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

// Handler 返回可直接赋给 Server.OnBinaryMessage 的路由处理器。
// 未注册类型返回包装 ErrEventNotFound 的错误。
func (r *BinaryRouter) Handler() func(messageType uint32, client *Client, message *[]byte) error {
	return func(messageType uint32, client *Client, message *[]byte) error {
		return r.Emit(messageType, client, message)
	}
}

// BindServer 将路由器接入 Server.OnBinaryMessage 分发流程。
// 必须在 Server 启动前调用；运行期调用返回状态错误以避免与读循环/用户回调并发写产生数据竞争。
// 若 Server 已存在 OnBinaryMessage 处理器，则合并：优先匹配本路由器已注册类型，
// 未注册类型（ErrEventNotFound）时回退调用原有处理器，避免静默覆盖。
func (r *BinaryRouter) BindServer(s *Server) error {
	if s == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	handler := r.Handler()
	// 锁序 serverLock -> callbackCfgMu（与 Start 的 serverLock 状态迁移互斥，保持 callbackCfgMu 叶子锁）。
	lock := s.serverLock()
	lock.Lock()
	defer lock.Unlock()
	s.callbackCfgMu.Lock()
	defer s.callbackCfgMu.Unlock()
	if atomic.LoadInt32(&s.state) != serverStateCreated {
		return NewError(ErrorCategoryServer, ErrorCodeState, "binary router must be bound before server start", ErrServerAlreadyStarted)
	}
	if prev := s.OnBinaryMessage; prev != nil {
		s.OnBinaryMessage = func(messageType uint32, client *Client, message *[]byte) error {
			err := handler(messageType, client, message)
			if errors.Is(err, ErrEventNotFound) {
				return prev(messageType, client, message)
			}
			return err
		}
		return nil
	}
	s.OnBinaryMessage = handler
	return nil
}
