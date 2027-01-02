package protocol

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
)

// BufferPool 是内部池化路径使用的最小缓冲池接口；*framepool.Pool 满足该接口。
// 使用接口而非直接导入 internal/framepool，避免 protocol <- clientstate <-
// framepool 的测试依赖形成导入环。
type BufferPool interface {
	Acquire(size int) []byte
	Put(buf []byte) bool
}

// PooledBuffer 是内部 opt-in 帧池化缓冲的独占租约。
//
// 所有权契约：Bytes 返回的切片仅在 Release 成功返回前由调用方独占；调用方必须
// 确保所有读写在 Release 之前完成，不得保存切片或跨 goroutine 在 Release 后使用。
// Release 通过原子状态保证恰好执行一次 Put：重复调用（包括并发重复调用）返回
// false 且不会二次归还，避免同一底层数组被池复用后出现 ABA/UAF。当传入的池为
// nil、零值禁用或缓冲超过池上限时自动回退到独立分配，Release 不再归还池。
type PooledBuffer struct {
	pool     BufferPool
	buf      []byte
	released atomic.Bool
}

// Bytes 返回当前租约的缓冲；Release 之后返回 nil，防止误用已归还池的切片。
func (b *PooledBuffer) Bytes() []byte {
	if b == nil || b.released.Load() {
		return nil
	}
	return b.buf
}

// Release 结束租约并尝试把缓冲归还池。首次调用返回 Put 是否被池接受；nil、
// 重复调用或回退分配返回 false。
func (b *PooledBuffer) Release() bool {
	if b == nil || !b.released.CompareAndSwap(false, true) {
		return false
	}
	if b.pool == nil {
		return false
	}
	return b.pool.Put(b.buf)
}

// acquireBuffer 从 pool 获取长度为 n 的缓冲；池为 nil、禁用或超限时回退到
// 新分配，保证池化路径始终可回退且不改变错误语义。返回的 owner 非 nil 表示
// buf 来自池，Release 时需要 Put。
func acquireBuffer(pool BufferPool, n int) (buf []byte, owner BufferPool) {
	if n == 0 {
		return []byte{}, nil
	}
	if pool != nil {
		if acquired := pool.Acquire(n); acquired != nil {
			return acquired, pool
		}
	}
	return make([]byte, n), nil
}

// EncodeFramePooled 按 codec 线格式把帧编码进 pool 提供的缓冲并返回独占租约。
// 与对应 EncodeFrame 的校验顺序、错误值和输出字节完全一致；pool 为 nil 或无法
// 提供足够缓冲时自动回退到独立分配。调用方在发送/读取完成后必须调用 Release。
func EncodeFramePooled(pool BufferPool, codec Codec, msgType ClientMessageType, payload []byte) (*PooledBuffer, error) {
	switch codec.(type) {
	case CodecV1:
		if msgType == 0 {
			return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
		}
		if len(payload) > MaxFrameSize-FrameHeaderSize {
			return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderSize+len(payload), MaxFrameSize)
		}
		buf, owner := acquireBuffer(pool, FrameHeaderSize+len(payload))
		binary.BigEndian.PutUint32(buf[:FrameHeaderSize], uint32(msgType))
		copy(buf[FrameHeaderSize:], payload)
		return &PooledBuffer{pool: owner, buf: buf}, nil
	case CodecV2:
		if msgType == 0 {
			return nil, fmt.Errorf("%w: message type is empty", ErrInvalidMessage)
		}
		if len(payload) > MaxFrameSize-FrameHeaderV2Size {
			return nil, fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, FrameHeaderV2Size+len(payload), MaxFrameSize)
		}
		buf, owner := acquireBuffer(pool, FrameHeaderV2Size+len(payload))
		buf[0] = v2Magic0
		buf[1] = v2Magic1
		buf[2] = v2Version
		buf[3] = v2FlagMask
		binary.BigEndian.PutUint32(buf[4:FrameHeaderV2Size], uint32(msgType))
		copy(buf[FrameHeaderV2Size:], payload)
		return &PooledBuffer{pool: owner, buf: buf}, nil
	default:
		frame, err := codec.EncodeFrame(msgType, payload)
		if err != nil {
			return nil, err
		}
		buf, owner := acquireBuffer(pool, len(frame))
		copy(buf, frame)
		return &PooledBuffer{pool: owner, buf: buf}, nil
	}
}

// DecodeFramePooled 解析 frame 并把 payload 一次性复制进 pool 提供的独立缓冲。
// 解析阶段使用只读 view 避免中间拷贝；返回的 PooledBuffer 拥有独立于 frame 的
// payload（空 payload 返回非 nil 空切片），跨队列/回调/协程边界可安全持有到
// Release。错误语义与对应 codec.DecodeFrame 完全一致。
func DecodeFramePooled(pool BufferPool, codec Codec, frame []byte) (ClientMessageType, *PooledBuffer, error) {
	var (
		msgType ClientMessageType
		view    []byte
		err     error
	)
	switch codec.(type) {
	case CodecV1:
		msgType, view, err = CodecV1{}.DecodeFrameView(frame)
	case CodecV2:
		msgType, view, err = CodecV2{}.DecodeFrameView(frame)
	default:
		var payload []byte
		msgType, payload, err = codec.DecodeFrame(frame)
		if err != nil {
			return 0, nil, err
		}
		return msgType, &PooledBuffer{buf: payload}, nil
	}
	if err != nil {
		return 0, nil, err
	}
	buf, owner := acquireBuffer(pool, len(view))
	copy(buf, view)
	return msgType, &PooledBuffer{pool: owner, buf: buf}, nil
}
