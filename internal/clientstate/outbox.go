package clientstate

// Outbox 是客户端发送队列的纯 channel 封装。
// 零值（nil channel）表示未启用队列：调用方走同步直写或拒绝异步路径；
// NewOutbox(0) 返回非 nil 的无缓冲队列，Enabled() 为 true。
type Outbox[M any] chan M

// NewOutbox 创建容量为 capacity 的队列；capacity 必须 >= 0，
// 负数保持 make 的 panic 行为（生产路径不会传入负数）。
func NewOutbox[M any](capacity int) Outbox[M] {
	return Outbox[M](make(chan M, capacity))
}

// Enabled 报告队列是否已启用；零值 Outbox 返回 false。
func (o Outbox[M]) Enabled() bool { return o != nil }

// Recv 返回用于 select 的接收端；零值返回 nil，使其在 select 中保持禁用。
func (o Outbox[M]) Recv() <-chan M { return o }

// Len 返回当前队列长度快照（并发下仅作观测，不作为准入依据）。
func (o Outbox[M]) Len() int { return len(o) }

// Cap 返回队列容量；零值返回 0。
func (o Outbox[M]) Cap() int { return cap(o) }

// TryEnqueue 非阻塞入队。nil 或队列满返回 false；
// 在已关闭的 channel 上发送保持 panic（与现有 select 发送语义一致），不得 recover。
func (o Outbox[M]) TryEnqueue(msg M) bool {
	select {
	case o <- msg:
		return true
	default:
		return false
	}
}

// TryDequeue 非阻塞出队。nil、空队列或已关闭 channel 返回零值与 false。
func (o Outbox[M]) TryDequeue() (msg M, ok bool) {
	select {
	case msg, ok = <-o:
		return msg, ok
	default:
		return msg, false
	}
}
