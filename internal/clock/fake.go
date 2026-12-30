package clock

import (
	"sync"
	"time"
)

// Fake is a deterministic, concurrency-safe Clock for tests. Time only moves
// when Advance is called; timers, tickers, and AfterFunc callbacks fire during
// Advance in deadline order with creation/reset order as a deterministic
// tie-breaker. The zero value is ready to use and starts at time.Time{}.
//
// Fake spawns no goroutines. AfterFunc callbacks run synchronously during
// Advance, after Fake's internal lock has been released, so callbacks may call
// back into the Fake (including Advance and Stop) without deadlocking.
// Advance never moves fake time backwards: tasks with deadlines in the past
// (for example negative durations, or a reentrant Advance that moved time past
// an outer Advance's target) fire immediately without changing Now backwards.
type Fake struct {
	mu    sync.Mutex
	now   time.Time
	seq   uint64
	tasks map[*fakeTask]struct{}
}

var (
	_ Clock  = (*Fake)(nil)
	_ Timer  = (*fakeTimer)(nil)
	_ Ticker = (*fakeTicker)(nil)
)

// taskKind 标识假时钟任务类型（定时器/周期 ticker）。
type taskKind uint8

const (
	taskTimer taskKind = iota
	taskTicker
	taskAfterFunc
)

// fakeTask 是假时钟调度队列中的任务。
type fakeTask struct {
	clock    *Fake
	deadline time.Time
	seq      uint64
	kind     taskKind
	interval time.Duration
	ch       chan time.Time
	fn       func()
}

// NewFake returns a Fake clock starting at start. If start is zero, the clock
// starts at time.Time{}.
func NewFake(start time.Time) *Fake {
	return &Fake{now: start}
}

// Now returns the current fake time.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Since returns the duration elapsed on the fake clock since t.
func (f *Fake) Since(t time.Time) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now.Sub(t)
}

// NewTimer creates a timer that becomes due after d. Timers with d <= 0 are
// due immediately and fire on the next Advance call (including Advance(0));
// the channel receives their nominal deadline (now+d).
func (f *Fake) NewTimer(d time.Duration) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	task := f.addTaskLocked(taskTimer, d, 0, nil)
	return &fakeTimer{task: task}
}

// NewTicker creates a ticker that becomes due after d. Tickers with d > 0 tick
// repeatedly at interval d on Advance, delivering each tick's deadline. A
// non-positive interval is treated like NewTimer's d <= 0: the ticker is due
// at its nominal creation deadline (now+d) and fires exactly once on the next
// Advance call (including Advance(0)), after which it becomes inactive. This
// differs from Real.NewTicker, which panics for d <= 0.
func (f *Fake) NewTicker(d time.Duration) Ticker {
	f.mu.Lock()
	defer f.mu.Unlock()
	task := f.addTaskLocked(taskTicker, d, d, nil)
	return &fakeTicker{task: task}
}

// AfterFunc schedules f to run on the next Advance that reaches the deadline
// now+d. Durations d <= 0 are due immediately and run on the next Advance call
// (including Advance(0)). Callbacks run synchronously inside Advance, in
// deadline/creation order, outside Fake's lock. The returned StopFunc reports
// whether it removed the pending callback; it is idempotent and returns false
// once the callback has been claimed by Advance or already stopped.
func (f *Fake) AfterFunc(d time.Duration, fn func()) StopFunc {
	f.mu.Lock()
	task := f.addTaskLocked(taskAfterFunc, d, 0, fn)
	f.mu.Unlock()
	return func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		if _, active := f.tasks[task]; !active {
			return false
		}
		delete(f.tasks, task)
		return true
	}
}

// addTaskLocked 在锁内注册新假时钟任务。
func (f *Fake) addTaskLocked(kind taskKind, d, interval time.Duration, fn func()) *fakeTask {
	if f.tasks == nil {
		f.tasks = make(map[*fakeTask]struct{})
	}
	f.seq++
	task := &fakeTask{
		clock:    f,
		deadline: f.now.Add(d),
		seq:      f.seq,
		kind:     kind,
		interval: interval,
		fn:       fn,
	}
	if kind != taskAfterFunc {
		task.ch = make(chan time.Time, 1)
	}
	f.tasks[task] = struct{}{}
	return task
}

// Advance moves the clock forward by d, firing every timer, ticker tick, and
// AfterFunc callback whose deadline is reached in chronological order. Each
// timer/ticker firing receives its deadline as the channel value. Advance
// panics when d is negative.
//
// Ticker ticks with d > 0 reschedule themselves at deadline+interval and
// retain their original creation sequence for tie-breaking. Timer Reset
// assigns a fresh sequence, as does AfterFunc creation. AfterFunc callbacks
// are invoked after releasing the internal lock; a callback that calls
// Advance re-enters safely and may fire additional tasks before returning.
func (f *Fake) Advance(d time.Duration) {
	if d < 0 {
		panic("clock: Fake.Advance negative duration")
	}
	f.mu.Lock()
	target := f.now.Add(d)
	for {
		next := f.nextDueLocked(target)
		if next == nil {
			if target.After(f.now) {
				f.now = target
			}
			f.mu.Unlock()
			return
		}
		if next.deadline.After(f.now) {
			f.now = next.deadline
		}
		var callback func()
		switch next.kind {
		case taskTimer:
			delete(f.tasks, next)
			deliver(next.ch, next.deadline)
		case taskTicker:
			deliver(next.ch, next.deadline)
			if next.interval <= 0 {
				delete(f.tasks, next)
			} else {
				next.deadline = next.deadline.Add(next.interval)
			}
		case taskAfterFunc:
			delete(f.tasks, next)
			callback = next.fn
		}
		f.mu.Unlock()
		if callback != nil {
			callback()
		}
		f.mu.Lock()
	}
}

// nextDueLocked 返回目标时间前最早到期的任务。
func (f *Fake) nextDueLocked(target time.Time) *fakeTask {
	var next *fakeTask
	for task := range f.tasks {
		if task.deadline.After(target) {
			continue
		}
		if next == nil || task.deadline.Before(next.deadline) ||
			(task.deadline.Equal(next.deadline) && task.seq < next.seq) {
			next = task
		}
	}
	return next
}

// deliver 非阻塞投递时间事件，丢弃过期旧值。
func deliver(ch chan time.Time, at time.Time) {
	select {
	case <-ch:
	default:
	}
	ch <- at
}

// fakeTimer 是假时钟 Timer 实例。
type fakeTimer struct {
	task *fakeTask
}

// C 返回虚拟计时器的到期 channel。
func (t *fakeTimer) C() <-chan time.Time { return t.task.ch }

// Stop 停止虚拟计时器并返回是否之前处于活动状态。
func (t *fakeTimer) Stop() bool {
	c := t.task.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, active := c.tasks[t.task]; !active {
		return false
	}
	delete(c.tasks, t.task)
	return true
}

// Reset 重置虚拟计时器到期时间。
func (t *fakeTimer) Reset(d time.Duration) bool {
	c := t.task.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	_, active := c.tasks[t.task]
	c.seq++
	t.task.seq = c.seq
	t.task.deadline = c.now.Add(d)
	c.tasks[t.task] = struct{}{}
	return active
}

// fakeTicker 是假时钟 Ticker 实例。
type fakeTicker struct {
	task *fakeTask
}

// C 返回虚拟周期性触发器的 tick channel。
func (t *fakeTicker) C() <-chan time.Time { return t.task.ch }

// Stop 停止虚拟周期性触发器；重复调用是幂等的。
func (t *fakeTicker) Stop() {
	c := t.task.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.tasks, t.task)
}
