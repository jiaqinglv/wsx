package connect

import (
	"time"

	"github.com/jiaqinglv/wsx"
)

// ClientConnectSnapshot 是 ClientConnect 身份与状态的只读值快照。
// 所有字段均为值拷贝，不包含 Conn、锁、通道或回调等指针/句柄；
// 不暴露原始连接 URL（rawURL 可能包含 token 或 userinfo）或上下文。
// 读取时若 rwMutex 非 nil 则在读锁内一次性复制可变字段；nil 锁时直接读取以兼容零值/手工客户端。
// trace 字段为会话内不可变值。
type ClientConnectSnapshot struct {
	// ID 客户端唯一 ID。
	ID int64
	// Name 客户端名称。
	Name string
	// Type 客户端类型。
	Type ws.ClientType
	// Status 连接状态。
	Status ws.ClientStatus
	// IsAuth 是否已认证或已就绪（无认证模式）。
	IsAuth bool
	// HasConn 是否持有活跃连接。
	HasConn bool
	// ConnectTime 连接建立时间。
	ConnectTime time.Time
	// HeartbeatTime 最近心跳时间。
	HeartbeatTime time.Time
	// HeartbeatTimeStamp 心跳发送间隔。
	HeartbeatTimeStamp time.Duration
	// TraceID 链路追踪 Trace ID。
	TraceID string
	// SpanID 链路追踪 Span ID。
	SpanID string
	// TraceFlags 链路追踪标志位。
	TraceFlags byte
}

// Snapshot 返回客户端状态快照；nil 接收者返回 Status=ws.CLOSED 的零值快照。
// rwMutex 非 nil 时在 RLock 内复制可变字段，nil 时直接读取当前字段。
func (c *ClientConnect) Snapshot() ClientConnectSnapshot {
	if c == nil {
		return ClientConnectSnapshot{Status: ws.CLOSED}
	}
	var snap ClientConnectSnapshot
	readState := func() {
		snap.ID = c.id
		snap.Name = c.name
		snap.Type = c.clientType
		snap.Status = c.status
		snap.IsAuth = c.authReady
		snap.HasConn = c.conn != nil
		snap.ConnectTime = c.connectTime
		snap.HeartbeatTime = c.heartbeatTime
		snap.HeartbeatTimeStamp = c.heartbeatTimeStamp
		snap.TraceID = c.traceID
		snap.SpanID = c.spanID
		snap.TraceFlags = c.traceFlags
	}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		readState()
		c.rwMutex.RUnlock()
	} else {
		readState()
	}
	return snap
}

// GetName 返回客户端名称快照；nil 接收者返回 ""。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetName() string {
	if c == nil {
		return ""
	}
	if c.rwMutex == nil {
		return c.name
	}
	c.rwMutex.RLock()
	name := c.name
	c.rwMutex.RUnlock()
	return name
}

// SetName 线程安全地更新客户端名称；nil 接收者为空操作。
// rwMutex 为 nil 的手工/零值客户端直接更新字段以保持兼容。
func (c *ClientConnect) SetName(name string) {
	if c == nil {
		return
	}
	if c.rwMutex == nil {
		c.name = name
		return
	}
	c.rwMutex.Lock()
	c.name = name
	c.rwMutex.Unlock()
}

// GetStatus 返回客户端状态；nil 接收者返回 ws.CLOSED。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetStatus() ws.ClientStatus {
	if c == nil {
		return ws.CLOSED
	}
	if c.rwMutex == nil {
		return c.status
	}
	c.rwMutex.RLock()
	status := c.status
	c.rwMutex.RUnlock()
	return status
}

// SetStatus 线程安全地更新客户端状态快照；nil 接收者为空操作。
// 仅用于受控状态迁移/兼容；正常生命周期状态由 Start/Close 等内部控制方法维护。
func (c *ClientConnect) SetStatus(status ws.ClientStatus) {
	if c == nil {
		return
	}
	if c.rwMutex == nil {
		c.status = status
		return
	}
	c.rwMutex.Lock()
	c.status = status
	c.rwMutex.Unlock()
}

// IsAuthenticated 返回客户端是否已认证或就绪；nil 接收者返回 false。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) IsAuthenticated() bool {
	if c == nil {
		return false
	}
	if c.rwMutex == nil {
		return c.authReady
	}
	c.rwMutex.RLock()
	auth := c.authReady
	c.rwMutex.RUnlock()
	return auth
}

// GetID 返回客户端连接 ID（不可变字段）；nil 接收者返回 0。
func (c *ClientConnect) GetID() int64 {
	if c == nil {
		return 0
	}
	if c.rwMutex == nil {
		return c.id
	}
	c.rwMutex.RLock()
	id := c.id
	c.rwMutex.RUnlock()
	return id
}

// GetType 返回客户端类型快照；nil 接收者返回零值。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetType() ws.ClientType {
	if c == nil {
		return 0
	}
	if c.rwMutex == nil {
		return c.clientType
	}
	c.rwMutex.RLock()
	clientType := c.clientType
	c.rwMutex.RUnlock()
	return clientType
}

// GetConnectTime 返回连接建立时间快照；nil 接收者返回零值。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetConnectTime() time.Time {
	if c == nil {
		return time.Time{}
	}
	if c.rwMutex == nil {
		return c.connectTime
	}
	c.rwMutex.RLock()
	connected := c.connectTime
	c.rwMutex.RUnlock()
	return connected
}

// GetHeartbeatTime 返回最近一次心跳时间快照；nil 接收者返回零值。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetHeartbeatTime() time.Time {
	if c == nil {
		return time.Time{}
	}
	if c.rwMutex == nil {
		return c.heartbeatTime
	}
	c.rwMutex.RLock()
	heartbeat := c.heartbeatTime
	c.rwMutex.RUnlock()
	return heartbeat
}

// SetHeartbeatTime 线程安全地更新最近心跳时间；nil 接收者为空操作。
// 正常心跳路径由内部 updateHeartbeat 维护，此方法用于受控状态迁移/测试。
func (c *ClientConnect) SetHeartbeatTime(t time.Time) {
	if c == nil {
		return
	}
	if c.rwMutex == nil {
		c.heartbeatTime = t
		return
	}
	c.rwMutex.Lock()
	c.heartbeatTime = t
	c.rwMutex.Unlock()
}

// GetHeartbeatTimeStamp 返回发送心跳时间间隔快照；nil 接收者返回零值。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) GetHeartbeatTimeStamp() time.Duration {
	if c == nil {
		return 0
	}
	if c.rwMutex == nil {
		return c.heartbeatTimeStamp
	}
	c.rwMutex.RLock()
	stamp := c.heartbeatTimeStamp
	c.rwMutex.RUnlock()
	return stamp
}

// IsConnected 判断客户端当前是否处于已连接状态；nil 接收者返回 false。
// rwMutex 非 nil 时在读锁内读取，nil 时直接读取以兼容零值/手工客户端。
func (c *ClientConnect) IsConnected() bool {
	return c.GetStatus() == ws.CONNECTED
}

// 回调配置访问器：公开回调字段保留用于启动前配置兼容；SetOn* 提供并发安全的运行期更新。
// 内部统一通过下列 getter 在 callbackMu 下读取函数指针，且回调均在锁外执行。

// SetOnAuth 并发安全地设置认证事件回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnAuth(handler func(authData *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnAuth = handler
	c.callbackMu.Unlock()
}

// SetOnHeartbeat 并发安全地设置心跳事件回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnHeartbeat(handler func(heartBeatData *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnHeartbeat = handler
	c.callbackMu.Unlock()
}

// SetOnError 并发安全地设置错误回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnError(handler func(err ws.EventError, em error)) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnError = handler
	c.callbackMu.Unlock()
}

// SetOnPing 并发安全地设置 Ping 回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnPing(handler func(message *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnPing = handler
	c.callbackMu.Unlock()
}

// SetOnPong 并发安全地设置 Pong 回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnPong(handler func(message *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnPong = handler
	c.callbackMu.Unlock()
}

// SetOnReConnect 并发安全地设置 RES_CONNECT 回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnReConnect(handler func(message *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnReConnect = handler
	c.callbackMu.Unlock()
}

// SetOnClose 并发安全地设置关闭回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnClose(handler func(id int64, name string) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnClose = handler
	c.callbackMu.Unlock()
}

// SetOnBinaryMessage 并发安全地设置二进制消息回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnBinaryMessage(handler func(messageType uint32, client *ClientConnect, message *[]byte) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnBinaryMessage = handler
	c.callbackMu.Unlock()
}

// SetOnEventMessage 并发安全地设置完整事件消息回调；nil 接收者为空操作。
func (c *ClientConnect) SetOnEventMessage(handler func(message *ws.EventMessage) error) {
	if c == nil {
		return
	}
	c.callbackMu.Lock()
	c.OnEventMessage = handler
	c.callbackMu.Unlock()
}

// onAuthHandler 并发安全地读取 OnAuth 回调副本。
func (c *ClientConnect) onAuthHandler() func(*[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnAuth
	c.callbackMu.RUnlock()
	return handler
}

// onHeartbeatHandler 并发安全地读取 OnHeartbeat 回调副本。
func (c *ClientConnect) onHeartbeatHandler() func(*[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnHeartbeat
	c.callbackMu.RUnlock()
	return handler
}

// onErrorHandler 并发安全地读取 OnError 回调副本。
func (c *ClientConnect) onErrorHandler() func(ws.EventError, error) {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnError
	c.callbackMu.RUnlock()
	return handler
}

// onPingHandler 并发安全地读取 OnPing 回调副本。
func (c *ClientConnect) onPingHandler() func(*[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnPing
	c.callbackMu.RUnlock()
	return handler
}

// onPongHandler 并发安全地读取 OnPong 回调副本。
func (c *ClientConnect) onPongHandler() func(*[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnPong
	c.callbackMu.RUnlock()
	return handler
}

// onReConnectHandler 并发安全地读取 OnReConnect 回调副本。
func (c *ClientConnect) onReConnectHandler() func(*[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnReConnect
	c.callbackMu.RUnlock()
	return handler
}

// onCloseHandler 并发安全地读取 OnClose 回调副本。
func (c *ClientConnect) onCloseHandler() func(int64, string) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnClose
	c.callbackMu.RUnlock()
	return handler
}

// onBinaryMessageHandler 并发安全地读取 OnBinaryMessage 回调副本。
func (c *ClientConnect) onBinaryMessageHandler() func(uint32, *ClientConnect, *[]byte) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnBinaryMessage
	c.callbackMu.RUnlock()
	return handler
}

// onEventMessageHandler 并发安全地读取 OnEventMessage 回调副本。
func (c *ClientConnect) onEventMessageHandler() func(*ws.EventMessage) error {
	if c == nil {
		return nil
	}
	c.callbackMu.RLock()
	handler := c.OnEventMessage
	c.callbackMu.RUnlock()
	return handler
}
