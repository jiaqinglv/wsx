package connect

import (
	"errors"
	"sync"
)

// ErrSharedWritePoolClosed 表示共享写池已关闭或不可用。
var ErrSharedWritePoolClosed = errors.New("shared write pool is closed")

type sharedWriteJob struct {
	fn   func() error
	done chan error
}

// SharedWritePool 是 Server 级可选的共享写执行池：固定 worker 数 + 有界队列，
// 每个连接仍由自身单写引擎串行提交（一次仅一个在途写），跨连接共享执行 worker。
// 默认不启用；慢连接可能占用 worker（opt-in 取舍），需配合写超时与关闭语义使用。
type SharedWritePool struct {
	mu        sync.Mutex
	cond      *sync.Cond
	workers   int
	capacity  int
	queue     []sharedWriteJob
	closed    bool
	waiting   int
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewSharedWritePool 创建共享写池；workers<=0 默认 4，queueSize<=0 默认 256。
func NewSharedWritePool(workers, queueSize int) *SharedWritePool {
	if workers <= 0 {
		workers = 4
	}
	if queueSize <= 0 {
		queueSize = 256
	}
	p := &SharedWritePool{workers: workers, capacity: queueSize}
	p.cond = sync.NewCond(&p.mu)
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.runWorker()
	}
	return p
}

// Do 提交一次写操作并等待其执行结果；池满时等待空位，关闭/队列积压时返回明确错误。
func (p *SharedWritePool) Do(fn func() error) error {
	if p == nil {
		return ErrSharedWritePoolClosed
	}
	if fn == nil {
		return nil
	}
	p.mu.Lock()
	for len(p.queue) >= p.capacity && !p.closed {
		p.waiting++
		p.cond.Wait()
		p.waiting--
	}
	if p.closed {
		p.mu.Unlock()
		return ErrSharedWritePoolClosed
	}
	job := sharedWriteJob{fn: fn, done: make(chan error, 1)}
	p.queue = append(p.queue, job)
	p.cond.Broadcast()
	p.mu.Unlock()
	return <-job.done
}

func (p *SharedWritePool) runWorker() {
	defer p.wg.Done()
	for {
		p.mu.Lock()
		for len(p.queue) == 0 && !p.closed {
			p.cond.Wait()
		}
		if len(p.queue) == 0 && p.closed {
			p.mu.Unlock()
			return
		}
		job := p.queue[0]
		p.queue[0] = sharedWriteJob{}
		p.queue = p.queue[1:]
		drop := p.closed
		p.cond.Broadcast()
		p.mu.Unlock()
		if drop {
			job.done <- ErrSharedWritePoolClosed
			continue
		}
		job.done <- runSharedWriteJob(job.fn)
	}
}

func runSharedWriteJob(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicToError(r)
		}
	}()
	return fn()
}

// Close 关闭写池：拒绝新提交、以 ErrSharedWritePoolClosed 结算排队/阻塞任务并等待 worker 退出；幂等。
func (p *SharedWritePool) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.cond.Broadcast()
		p.mu.Unlock()
		p.wg.Wait()
	})
}
