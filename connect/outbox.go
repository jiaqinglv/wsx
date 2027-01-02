package connect

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

const (
	defaultOutboxSize     = 64
	defaultOutboxMaxBytes = 1 << 20
)

// OutboxConfig 是 ReconnectClient 断线期有界内存 outbox 的显式 opt-in 配置（默认关闭）。
// 核心 connect 默认保持“断线不补发、错误明确返回”的确定语义；本 outbox 仅做有界内存缓冲，
// 不提供持久化/去重/幂等键语义，重连后按 FIFO 重放，属于至少一次语义，调用方需自行幂等。
// 当前安全子集仅支持 Send/SendBytes/SendText/Context 与 SendData/Context（帧在断线时按配置协议编码），
// Owned 发送（所有权移交）不进入 outbox。
type OutboxConfig struct {
	// Enabled 是否启用断线 outbox；默认 false。
	Enabled bool
	// Size 最大缓存帧数；0 使用默认 64。
	Size int
	// MaxBytes 最大缓存字节数；0 使用默认 1MiB。
	MaxBytes int64
	// FullPolicy 满时策略；空或 "reject" 默认拒绝并返回明确错误（当前仅支持 reject）。
	FullPolicy SendFullPolicy
}

func normalizeOutboxConfig(cfg *OutboxConfig) error {
	if cfg.Size < 0 {
		return configError(ws.ConfigErrorCodeSendQueueSize, fmt.Sprintf("outbox.size must not be negative, got %d", cfg.Size))
	}
	if cfg.MaxBytes < 0 {
		return configError(ws.ConfigErrorCodeMaxQueuedBytes, fmt.Sprintf("outbox.max_bytes must not be negative, got %d", cfg.MaxBytes))
	}
	switch cfg.FullPolicy {
	case "", SendFullPolicyReject:
		cfg.FullPolicy = SendFullPolicyReject
	default:
		return configError(ws.ConfigErrorCodeSendFullPolicy, fmt.Sprintf("outbox.full_policy must be \"reject\", got %q", cfg.FullPolicy))
	}
	if !cfg.Enabled {
		return nil
	}
	if cfg.Size == 0 {
		cfg.Size = defaultOutboxSize
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = defaultOutboxMaxBytes
	}
	return nil
}

type outboxFrame struct {
	messageType int
	data        []byte
}

// disconnectOutbox 是 ReconnectClient 断线期有界内存 FIFO；所有数据独立拷贝，满即拒绝。
type disconnectOutbox struct {
	mu       sync.Mutex
	size     int
	maxBytes int64
	frames   []outboxFrame
	bytes    int64
	closed   bool
}

func newDisconnectOutbox(cfg OutboxConfig) *disconnectOutbox {
	return &disconnectOutbox{size: cfg.Size, maxBytes: cfg.MaxBytes}
}

func (o *disconnectOutbox) enqueue(messageType int, data []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return ErrReconnectClientClosed
	}
	size := int64(len(data))
	if size > o.maxBytes || o.bytes+size > o.maxBytes {
		return ws.ErrQueuedBytesExceeded
	}
	if len(o.frames) >= o.size {
		return ws.ErrSendQueueFull
	}
	frame := make([]byte, len(data))
	copy(frame, data)
	o.frames = append(o.frames, outboxFrame{messageType: messageType, data: frame})
	o.bytes += size
	return nil
}

func (o *disconnectOutbox) flush(client *ClientConnect) error {
	if o == nil || client == nil {
		return nil
	}
	for {
		o.mu.Lock()
		if o.closed || len(o.frames) == 0 {
			o.mu.Unlock()
			return nil
		}
		frame := o.frames[0]
		o.mu.Unlock()
		payload := frame.data
		var err error
		if frame.messageType == websocket.BinaryMessage {
			err = client.SendBytesContext(context.Background(), &payload)
		} else {
			err = client.SendTextContext(context.Background(), &payload)
		}
		if err != nil {
			return mapReconnectSendError(err)
		}
		o.mu.Lock()
		if len(o.frames) > 0 {
			o.frames[0] = outboxFrame{}
			o.frames = o.frames[1:]
			if len(o.frames) == 0 {
				o.frames = nil
			}
			o.bytes -= int64(len(frame.data))
		}
		o.mu.Unlock()
	}
}

func (o *disconnectOutbox) clear() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.closed = true
	o.frames = nil
	o.bytes = 0
	o.mu.Unlock()
}

func (o *disconnectOutbox) pending() int {
	if o == nil {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.frames)
}

func (c *ReconnectClient) outboxEnabled() bool {
	return c != nil && c.outbox != nil
}

func (c *ReconnectClient) validateOutboxFrame(data []byte) error {
	proto := connectProtocolForConfig(c.conf.Client.ProtocolVersion, c.conf.Client.MapLegacyType7ToSYS)
	return proto.validateOutboundFrame(data)
}

// sendFrameWithOutbox 在有当前会话时直接发送；断线（或发送时发现会话已断）时落入有界 outbox。
func (c *ReconnectClient) sendFrameWithOutbox(ctx context.Context, messageType int, data []byte, validate bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	if validate && messageType == websocket.BinaryMessage {
		if err := c.validateOutboxFrame(data); err != nil {
			return err
		}
	}
	current, err := c.conn()
	if err == nil {
		payload := data
		var sendErr error
		if messageType == websocket.BinaryMessage {
			sendErr = current.SendBytesContext(ctx, &payload)
		} else {
			sendErr = current.SendTextContext(ctx, &payload)
		}
		if sendErr == nil {
			return nil
		}
		mapped := mapReconnectSendError(sendErr)
		if !errors.Is(mapped, ErrReconnectNotConnected) {
			return mapped
		}
		err = mapped
	}
	if !errors.Is(err, ErrReconnectNotConnected) {
		return err
	}
	if o := c.outbox; o != nil {
		return o.enqueue(messageType, data)
	}
	return err
}

func (c *ReconnectClient) sendDataOutbox(ctx context.Context, Type ws.ClientMessageType, data any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		return err
	}
	if Type == 0 {
		return fmt.Errorf("%w: message type is empty", ws.ErrInvalidMessage)
	}
	proto := connectProtocolForConfig(c.conf.Client.ProtocolVersion, c.conf.Client.MapLegacyType7ToSYS)
	frame, err := proto.encodeJSONFrame(Type, data)
	if err != nil {
		return err
	}
	return c.sendFrameWithOutbox(ctx, websocket.BinaryMessage, frame, false)
}

// OutboxLen 返回断线 outbox 当前待发送帧数；未启用或 nil 返回 0。
func (c *ReconnectClient) OutboxLen() int {
	if c == nil {
		return 0
	}
	return c.outbox.pending()
}
func (c *ReconnectClient) outboxSendMessage(ctx context.Context, m ws.ClientMessage) error {
	if m.Message == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	return c.sendFrameWithOutbox(ctx, websocket.BinaryMessage, *m.Message, true)
}

func (c *ReconnectClient) outboxSendBytes(ctx context.Context, messageType int, m *[]byte) error {
	if m == nil {
		return ws.NewError(ws.ErrorCategoryMessage, ws.ErrorCodeInvalidArgument, "message is nil", ws.ErrInvalidMessage)
	}
	return c.sendFrameWithOutbox(ctx, messageType, *m, true)
}
