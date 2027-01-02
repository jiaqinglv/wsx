package connect

import (
	"container/heap"
	"sync"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

// TimerScheduler 是每 Server/Manager 可选的集中定时调度器（最小堆 + 单 goroutine），
// 默认不启用（各连接保持既有每连接定时器语义）。同一 deadline 的多个任务合并唤醒，
// 回调在调度锁外执行并做 panic 隔离；支持注入 clock.Clock 进行确定性测试。
type TimerScheduler struct {
	clk      clock.Clock
	mu       sync.Mutex
	entries  scheduledEntryHeap
	seq      uint64
	timer    clock.Timer
	stopped  bool
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

type scheduledEntry struct {
	deadline time.Time
	seq      uint64
	fn       func()
	timer    *ScheduledTimer
	index    int
	canceled bool
	fired    bool
}

type scheduledEntryHeap []*scheduledEntry

func (h scheduledEntryHeap) Len() int { return len(h) }
func (h scheduledEntryHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].seq < h[j].seq
	}
	return h[i].deadline.Before(h[j].deadline)
}
func (h scheduledEntryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *scheduledEntryHeap) Push(x any) {
	e := x.(*scheduledEntry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *scheduledEntryHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

// ScheduledTimer 是一次调度任务的句柄；Done 在任务触发或被取消/停机时关闭，Stop 幂等。
type ScheduledTimer struct {
	sched *TimerScheduler
	entry *scheduledEntry
	done  chan struct{}
}

// Done 返回任务触发/取消通知通道。
func (t *ScheduledTimer) Done() <-chan struct{} {
	if t == nil || t.done == nil {
		return nil
	}
	return t.done
}

// Stop 尝试取消尚未触发的任务；已触发/已取消/调度器已停止时返回 false。
func (t *ScheduledTimer) Stop() bool {
	if t == nil || t.sched == nil {
		return false
	}
	return t.sched.cancel(t)
}

// NewTimerScheduler 使用真实时钟创建集中调度器。
func NewTimerScheduler() *TimerScheduler {
	return newTimerSchedulerWithClock(clock.Real{})
}

// newTimerSchedulerWithClock 使用注入时钟创建调度器（测试可用 Fake 实现确定性验证）。
func newTimerSchedulerWithClock(clk clock.Clock) *TimerScheduler {
	if clk == nil {
		clk = clock.Real{}
	}
	s := &TimerScheduler{
		clk:  clk,
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go s.run()
	return s
}

// Schedule 注册延迟 d 后执行的回调；d<=0 立即到期。返回可取消句柄。
func (s *TimerScheduler) Schedule(d time.Duration, fn func()) *ScheduledTimer {
	if d < 0 {
		d = 0
	}
	t := &ScheduledTimer{sched: s, done: make(chan struct{})}
	if s == nil {
		close(t.done)
		return t
	}
	s.mu.Lock()
	e := &scheduledEntry{deadline: s.clk.Now().Add(d), seq: s.seq, fn: fn, timer: t, index: -1}
	s.seq++
	t.entry = e
	if s.stopped {
		e.canceled = true
		close(t.done)
		s.mu.Unlock()
		return t
	}
	heap.Push(&s.entries, e)
	s.signalWakeLocked()
	s.mu.Unlock()
	return t
}

func (s *TimerScheduler) signalWakeLocked() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *TimerScheduler) cancel(t *ScheduledTimer) bool {
	s.mu.Lock()
	e := t.entry
	if e == nil || e.canceled || e.fired || s.stopped {
		s.mu.Unlock()
		return false
	}
	e.canceled = true
	if e.index >= 0 {
		heap.Remove(&s.entries, e.index)
	}
	close(t.done)
	s.mu.Unlock()
	s.signalWakeLocked()
	return true
}

func (s *TimerScheduler) stopTimerLocked() {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

// Stop 取消所有未触发任务并等待调度协程退出；可重复调用。
func (s *TimerScheduler) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopped = true
		for _, e := range s.entries {
			if !e.canceled && !e.fired {
				e.canceled = true
				close(e.timer.done)
			}
		}
		s.entries = nil
		s.stopTimerLocked()
		s.mu.Unlock()
		close(s.stop)
		<-s.done
	})
}

func (s *TimerScheduler) run() {
	defer close(s.done)
	for {
		s.mu.Lock()
		if len(s.entries) == 0 {
			s.stopTimerLocked()
			s.mu.Unlock()
			select {
			case <-s.wake:
				continue
			case <-s.stop:
				return
			}
		}
		e := s.entries[0]
		wait := e.deadline.Sub(s.clk.Now())
		if wait <= 0 {
			heap.Pop(&s.entries)
			e.fired = true
			fn := e.fn
			s.mu.Unlock()
			if fn != nil {
				runScheduledCallback(fn)
			}
			close(e.timer.done)
			continue
		}
		if s.timer == nil {
			s.timer = s.clk.NewTimer(wait)
		}
		timerC := s.timer.C()
		s.mu.Unlock()
		select {
		case <-timerC:
			s.mu.Lock()
			s.timer = nil
			s.mu.Unlock()
		case <-s.wake:
			s.mu.Lock()
			s.stopTimerLocked()
			s.mu.Unlock()
		case <-s.stop:
			s.mu.Lock()
			s.stopTimerLocked()
			s.mu.Unlock()
			return
		}
	}
}

func runScheduledCallback(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}
