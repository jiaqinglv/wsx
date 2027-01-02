package ws

// binaryHandlerState 是不可变的 OnBinaryMessage 处理器快照。
// 通过 SetOnBinaryMessage/BindServer 原子发布后，消息热路径仅做一次原子读取，
// 无需任何回调配置锁；nil 快照表示当前未配置处理器。
type binaryHandlerState struct {
	fn func(messageType uint32, client *Client, message *[]byte) error
}

// SetOnBinaryMessage 原子发布二进制消息处理器，可在 Server 启动后调用。
//
// 这是设置/更新二进制消息处理器的唯一路径（BinaryRouter.BindServer 同样通过该快照发布）。
// 热路径直接调用当前原子快照中的处理器。传 nil 表示清除处理器，按无处理器语义上报
// UNKNOWN_MESSAGE_TYPE；启动后运行期替换或清除立即生效（M1 语义）。
func (s *Server) SetOnBinaryMessage(handler func(messageType uint32, client *Client, message *[]byte) error) {
	if s == nil {
		return
	}
	s.publishBinaryHandler(handler)
}

// publishBinaryHandler 原子更新处理器快照；并发安全且无需调用方持锁。
func (s *Server) publishBinaryHandler(handler func(messageType uint32, client *Client, message *[]byte) error) {
	if s == nil {
		return
	}
	if handler == nil {
		s.binaryHandler.Store(nil)
		return
	}
	s.binaryHandler.Store(&binaryHandlerState{fn: handler})
}

// currentBinaryHandler 返回当前生效的二进制处理器（无锁原子快照读取）。
func (s *Server) currentBinaryHandler() func(messageType uint32, client *Client, message *[]byte) error {
	if s == nil {
		return nil
	}
	if snapshot := s.binaryHandler.Load(); snapshot != nil {
		return snapshot.fn
	}
	return nil
}
