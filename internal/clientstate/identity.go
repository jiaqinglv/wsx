package clientstate

import (
	"time"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

// IdentityFields 是客户端不可变身份字段的值快照集合。
// 不包含 *Client/*Server/*websocket.Conn/配置指针等根包依赖。
type IdentityFields struct {
	// ID 客户端唯一 ID。
	ID int64
	// Type 客户端类型。
	Type protocol.ClientType
	// Path 连接路由路径。
	Path string
	// RemoteAddr 规范化后的远端地址。
	RemoteAddr string
	// RealRemoteAddr 原始真实对端地址。
	RealRemoteAddr string
	// ConnectTime 连接建立时间。
	ConnectTime time.Time
	// TraceID 链路追踪 Trace ID。
	TraceID string
	// SpanID 链路追踪 Span ID。
	SpanID string
	// TraceFlags 链路追踪标志位。
	TraceFlags byte
}

// Identity 是客户端不可变身份的纯只读容器：构造后字段不可修改，
// 读取无需加锁，并发安全，不启动 goroutine、不触发回调。
// nil 接收者与零值均安全（返回零值字段）；首次构造后可按值/指针并发共享。
type Identity struct {
	fields IdentityFields
}

// NewIdentity 创建不可变身份容器，保存 fields 的值拷贝。
func NewIdentity(fields IdentityFields) *Identity {
	return &Identity{fields: fields}
}

// Snapshot 返回身份字段的值拷贝；nil 接收者返回零值集合。
func (i *Identity) Snapshot() IdentityFields {
	if i == nil {
		return IdentityFields{}
	}
	return i.fields
}

// ID 返回客户端连接 ID；nil 返回 0。
func (i *Identity) ID() int64 {
	if i == nil {
		return 0
	}
	return i.fields.ID
}

// Type 返回客户端类型；nil 返回零值。
func (i *Identity) Type() protocol.ClientType {
	if i == nil {
		return 0
	}
	return i.fields.Type
}

// Path 返回路由路径；nil 返回空串。
func (i *Identity) Path() string {
	if i == nil {
		return ""
	}
	return i.fields.Path
}

// RemoteAddr 返回有效对端地址；nil 返回空串。
func (i *Identity) RemoteAddr() string {
	if i == nil {
		return ""
	}
	return i.fields.RemoteAddr
}

// RealRemoteAddr 返回原始对端地址；nil 返回空串。
func (i *Identity) RealRemoteAddr() string {
	if i == nil {
		return ""
	}
	return i.fields.RealRemoteAddr
}

// ConnectTime 返回连接建立时间快照；nil 返回零值时间。
func (i *Identity) ConnectTime() time.Time {
	if i == nil {
		return time.Time{}
	}
	return i.fields.ConnectTime
}

// TraceID 返回入站 traceparent trace-id；nil 返回空串。
func (i *Identity) TraceID() string {
	if i == nil {
		return ""
	}
	return i.fields.TraceID
}

// SpanID 返回入站 traceparent parent-id；nil 返回空串。
func (i *Identity) SpanID() string {
	if i == nil {
		return ""
	}
	return i.fields.SpanID
}

// TraceFlags 返回入站 traceparent flags；nil 返回 0。
func (i *Identity) TraceFlags() byte {
	if i == nil {
		return 0
	}
	return i.fields.TraceFlags
}
