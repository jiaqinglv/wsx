package clientstate

import "sync"

// CloseResult 保存首个关闭流程的聚合错误，供并发/后续 Close 共享；零值可用。
type CloseResult struct {
	mu       sync.Mutex
	recorded bool
	err      error
}

// SetFirst 仅在尚未记录结果时写入 err（保持首个关闭结果，包括首个 nil）。
func (r *CloseResult) SetFirst(err error) {
	r.mu.Lock()
	if !r.recorded {
		r.recorded = true
		r.err = err
	}
	r.mu.Unlock()
}

// Get 返回已记录的首个关闭错误。
func (r *CloseResult) Get() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}
