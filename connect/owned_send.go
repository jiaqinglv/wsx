package connect

import (
	"context"
	"errors"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// abortConnectLease 立即中止并释放未被 writer 接管的租约（nil 安全）。
// in-flight 时 ForceAbort 仅记录中止请求且拒绝 Release，由 writer 退出路径延迟归还。
func abortConnectLease(lease *clientstate.PayloadLease) {
	if lease == nil {
		return
	}
	lease.ForceAbort()
	lease.Release()
}

// abortOwnedCallbackConnect 让独立 onRelease 回调恰好执行一次（panic 隔离）。
func abortOwnedCallbackConnect(onRelease func()) {
	if onRelease == nil {
		return
	}
	lease := clientstate.NewPayloadLease(onRelease)
	abortConnectLease(lease)
}

// sendOwned 共享 connect 所有权移交发送实现：
//   - 同步模式：Enqueue -> StartWrite -> writeMessage -> WriteDone(err) -> Release，
//     释放回调在 SendMutex 释放后执行；写失败同样恰好释放一次。
//   - SendQueue 异步模式：将租约移交队列/等待者/单写 worker，由 writer 写完/失败或队列
//     丢弃/关闭/超时取消路径恰好释放一次；writer 未退出前不会释放（禁止 UAF/提前复用）。
//   - 入队/校验错误由调用方 abortConnectLease 释放；取消等待路径由队列在锁外释放。
func (c *ClientConnect) sendOwnedContext(ctx context.Context, messageType int, data []byte, onRelease func()) error {
	lease := clientstate.NewPayloadLease(onRelease)
	if c == nil {
		abortConnectLease(lease)
		return errors.New("client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := canceledContextError(ctx); err != nil {
		abortConnectLease(lease)
		return err
	}
	if messageType == websocket.BinaryMessage {
		if err := c.protocolState().validateOutboundFrame(data); err != nil {
			abortConnectLease(lease)
			return err
		}
	}
	if c.sendQueue != nil {
		lease.Enqueue()
		if c.sendQueue.syncWait {
			if err := c.submitSingleWriterSync(ctx, messageType, data, lease); err != nil {
				abortConnectLease(lease)
				return err
			}
			return nil
		}
		if err := c.enqueueAsyncDataOwnedContext(ctx, messageType, data, lease); err != nil {
			abortConnectLease(lease)
			return err
		}
		return nil
	}
	if err := c.checkDataAuthGate(); err != nil {
		abortConnectLease(lease)
		return err
	}
	lease.Enqueue()
	lease.StartWrite()
	err := c.writeMessage(messageType, data)
	lease.WriteDone(err)
	lease.Release()
	return err
}

// SendBytesOwned 以 opt-in 所有权移交语义发送二进制帧。
//
// 契约：
//   - 调用成功后 data 所有权移交给客户端：在 onRelease 被调用前调用方不得修改、复用或
//     释放 data 底层内存；onRelease 可为 nil。
//   - onRelease 恰好调用一次（同步写完成/失败、SendQueue 入队后 writer 写完/写失败/队列
//     满/字节超限/关闭丢弃/等待超时或 ctx 取消均触发），且总在发送锁与队列锁外执行
//     （panic 隔离）。
//   - SendQueue 异步模式下返回 nil 仅表示已被队列接受（或同步等待已授权入队），不代表已写出；
//     Close/强关发生在 writer 持有 payload 期间时，释放延迟到 writer 退出后。
//   - 同步默认模式在本调用返回前完成写入与 onRelease。
//   - 启用 SendQueue 但未 Start/未认证/连接关闭时返回与 SendBytes 一致的错误并释放回调。
func (c *ClientConnect) SendBytesOwned(data []byte, onRelease func()) error {
	return c.sendOwnedContext(context.Background(), websocket.BinaryMessage, data, onRelease)
}

// SendTextOwned 以 opt-in 所有权移交语义发送文本帧；契约与 SendBytesOwned 完全一致。
func (c *ClientConnect) SendTextOwned(data []byte, onRelease func()) error {
	return c.sendOwnedContext(context.Background(), websocket.TextMessage, data, onRelease)
}

// SendBytesOwnedContext 发送二进制帧并支持 context 取消（同步模式仅在写入前检查 ctx，
// 不中断网络写；SendQueue 模式在入队前与 Wait 等待期间遵守 ctx 取消并释放回调）。
// 所有权契约与 SendBytesOwned 相同。
func (c *ClientConnect) SendBytesOwnedContext(ctx context.Context, data []byte, onRelease func()) error {
	return c.sendOwnedContext(ctx, websocket.BinaryMessage, data, onRelease)
}

// SendTextOwnedContext 发送文本帧并支持 context 取消；契约与 SendBytesOwnedContext 相同。
func (c *ClientConnect) SendTextOwnedContext(ctx context.Context, data []byte, onRelease func()) error {
	return c.sendOwnedContext(ctx, websocket.TextMessage, data, onRelease)
}

// SendBytesOwned 通过当前会话以所有权移交语义发送二进制帧。
// 当前无可连接会话时立即释放回调一次并返回重连错误；会话内发送错误已由底层释放。
func (c *ReconnectClient) SendBytesOwned(data []byte, onRelease func()) error {
	current, err := c.conn()
	if err != nil {
		abortOwnedCallbackConnect(onRelease)
		return err
	}
	return mapReconnectSendError(current.SendBytesOwned(data, onRelease))
}

// SendTextOwned 通过当前会话以所有权移交语义发送文本帧；契约同上。
func (c *ReconnectClient) SendTextOwned(data []byte, onRelease func()) error {
	current, err := c.conn()
	if err != nil {
		abortOwnedCallbackConnect(onRelease)
		return err
	}
	return mapReconnectSendError(current.SendTextOwned(data, onRelease))
}

// SendBytesOwnedContext 通过当前会话发送二进制帧并支持 context 取消。
func (c *ReconnectClient) SendBytesOwnedContext(ctx context.Context, data []byte, onRelease func()) error {
	current, err := c.conn()
	if err != nil {
		abortOwnedCallbackConnect(onRelease)
		return err
	}
	return mapReconnectSendError(current.SendBytesOwnedContext(ctx, data, onRelease))
}

// SendTextOwnedContext 通过当前会话发送文本帧并支持 context 取消。
func (c *ReconnectClient) SendTextOwnedContext(ctx context.Context, data []byte, onRelease func()) error {
	current, err := c.conn()
	if err != nil {
		abortOwnedCallbackConnect(onRelease)
		return err
	}
	return mapReconnectSendError(current.SendTextOwnedContext(ctx, data, onRelease))
}
