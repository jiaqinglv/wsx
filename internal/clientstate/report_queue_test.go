package clientstate

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

func waitClosed(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for %s", desc)
	}
}

func waitWorkerIdle(t *testing.T, q *ReportQueue[int]) {
	t.Helper()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		q.mu.Lock()
		active := q.workerActive
		q.mu.Unlock()
		if !active {
			return
		}
		select {
		case <-timer.C:
			t.Fatal("worker did not become idle")
		default:
			runtime.Gosched()
		}
	}
}

func TestReportQueueFIFOAndExecute(t *testing.T) {
	// 零值队列使用默认容量且默认执行器直接调用 handler。
	var zero ReportQueue[int]
	zeroTask, ok, evicted := zero.Enqueue(func(int, error) {}, 1, nil, false)
	if !ok || zeroTask == nil || evicted != nil {
		t.Fatalf("zero queue enqueue = %v,%v,%v", zeroTask, ok, evicted)
	}
	if zero.Len() != 1 {
		t.Fatalf("zero queue len = %d", zero.Len())
	}
	waitClosed(t, zeroTask.Done, "zero queue task done")
	zero.Stop()
	waitWorkerIdle(t, &zero)

	var mu sync.Mutex
	var order []int
	execute := func(handler func(int, error), event int, err error) {
		mu.Lock()
		order = append(order, event)
		mu.Unlock()
		handler(event, err)
	}
	q := NewReportQueue[int](4, execute)
	tasks := make([]*ReportTask[int], 0, 3)
	for i := 0; i < 3; i++ {
		handler := func(event int, err error) {
			if err != nil {
				t.Errorf("unexpected err %v", err)
			}
		}
		task, enqueued, evicted := q.Enqueue(handler, i+1, nil, false)
		if !enqueued || task == nil || evicted != nil {
			t.Fatalf("enqueue %d = %v,%v,%v", i, task, enqueued, evicted)
		}
		tasks = append(tasks, task)
	}
	for _, task := range tasks {
		waitClosed(t, task.Done, "task done")
	}
	mu.Lock()
	if len(order) != 3 || order[0] != 1 || order[1] != 2 || order[2] != 3 {
		t.Fatalf("order = %v, want [1 2 3]", order)
	}
	mu.Unlock()
	if q.Len() != 0 {
		t.Fatalf("len after drain = %d", q.Len())
	}
	q.Stop()
	waitWorkerIdle(t, q)
}

func TestReportQueueLimitDropAndCriticalEvict(t *testing.T) {
	// limit <= 0 回退默认值（与零值队列一致）。
	def := NewReportQueue[int](0, func(func(int, error), int, error) {})
	if def.limit != DefaultReportQueueLimit {
		t.Fatalf("limit fallback = %d, want %d", def.limit, DefaultReportQueueLimit)
	}
	def.Stop()

	started := make(chan struct{})
	var once sync.Once
	gate := make(chan struct{})
	q := NewReportQueue[int](2, func(handler func(int, error), event int, err error) {
		once.Do(func() { close(started) })
		<-gate
		handler(event, err)
	})
	h := func(int, error) {}

	// 第一个任务占住 worker，随后两条等待填满队列（limit=2）。
	tA, ok, _ := q.Enqueue(h, 1, nil, false)
	if !ok {
		t.Fatal("first enqueue failed")
	}
	waitClosed(t, started, "worker started")
	tB, ok, _ := q.Enqueue(h, 2, nil, false)
	if !ok {
		t.Fatal("second enqueue failed")
	}
	tC, ok, _ := q.Enqueue(h, 3, nil, true)
	if !ok {
		t.Fatal("critical enqueue failed")
	}
	if q.Len() != 2 {
		t.Fatalf("queue len = %d, want 2", q.Len())
	}
	// 队列满：非关键新任务直接丢弃。
	if _, ok, ev := q.Enqueue(h, 4, nil, false); ok || ev != nil {
		t.Fatal("non-critical on full queue should be dropped")
	}
	// 队列满：关键任务挤出第一条非关键任务（事件 2）。
	tE, ok, evicted := q.Enqueue(h, 5, nil, true)
	if !ok || tE == nil {
		t.Fatal("critical evict enqueue should succeed")
	}
	if evicted != tB || evicted.Event != 2 {
		t.Fatalf("evicted = %+v, want task B (event 2)", evicted)
	}
	select {
	case <-evicted.Done:
		t.Fatal("queue must not close evicted task Done")
	default:
	}
	// 此时队列均为关键事件（3、5）：再入队关键事件应被丢弃。
	if _, ok, ev := q.Enqueue(h, 6, nil, true); ok || ev != nil {
		t.Fatal("critical on all-critical full queue should be dropped")
	}
	if q.Len() != 2 {
		t.Fatalf("queue len = %d, want 2", q.Len())
	}
	close(gate)
	waitClosed(t, tA.Done, "task A done")
	waitClosed(t, tC.Done, "task C done")
	waitClosed(t, tE.Done, "task E done")
	q.Stop()
	waitWorkerIdle(t, q)
}

func TestReportQueueStopDrainAndRestart(t *testing.T) {
	var mu sync.Mutex
	var calls []int
	handler := func(event int, err error) {
		mu.Lock()
		calls = append(calls, event)
		mu.Unlock()
	}
	exec := func(f func(int, error), event int, err error) { f(event, err) }

	// Stop 后再 Enqueue 重启一次性 worker。
	early := NewReportQueue[int](4, exec)
	early.Stop()
	tLate, ok, _ := early.Enqueue(handler, 10, nil, false)
	if !ok {
		t.Fatal("late enqueue after early Stop failed")
	}
	waitClosed(t, tLate.Done, "early stopped late task done")
	waitWorkerIdle(t, early)

	// worker 执行中且队列仍有待处理任务时 Stop：先排空再退出，不阻塞 Stop。
	started := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	q := NewReportQueue[int](4, func(f func(int, error), event int, err error) {
		once.Do(func() { close(started) })
		<-gate
		f(event, err)
	})
	t1, ok, _ := q.Enqueue(handler, 1, nil, false)
	if !ok {
		t.Fatal("enqueue task1 failed")
	}
	waitClosed(t, started, "worker started")
	t2, ok, _ := q.Enqueue(handler, 2, nil, false)
	if !ok {
		t.Fatal("enqueue task2 failed")
	}
	q.Stop()
	close(gate)
	waitClosed(t, t1.Done, "task1 done")
	waitClosed(t, t2.Done, "task2 done")
	waitWorkerIdle(t, q)

	mu.Lock()
	if len(calls) != 3 || calls[0] != 10 || calls[1] != 1 || calls[2] != 2 {
		t.Fatalf("calls = %v, want [10 1 2]", calls)
	}
	mu.Unlock()
}

func TestReportQueueStopIdleAndMultipleWake(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	q := NewReportQueue[int](8, func(handler func(int, error), event int, err error) {
		once.Do(func() { close(started) })
		<-gate
		handler(event, err)
	})
	// 连续入队覆盖 wake channel 已存在（非阻塞发送 default 分支）。
	t1, _, _ := q.Enqueue(func(int, error) {}, 1, nil, false)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	t2, ok, _ := q.Enqueue(func(int, error) {}, 2, nil, false)
	if !ok {
		t.Fatal("second enqueue failed")
	}
	close(gate)
	waitClosed(t, t1.Done, "t1 done")
	waitClosed(t, t2.Done, "t2 done")
	// 空闲后 Stop 唤醒等待中的 worker 并退出。
	q.Stop()
	waitWorkerIdle(t, q)
}

func TestReportQueueRecoversHandlerAndExecutePanic(t *testing.T) {
	// 零值队列默认执行器：handler panic 后 Done 关闭且后续任务继续执行。
	var zero ReportQueue[int]
	t1, ok, _ := zero.Enqueue(func(int, error) { panic("handler panic") }, 1, nil, false)
	if !ok {
		t.Fatal("panic handler enqueue failed")
	}
	waitClosed(t, t1.Done, "zero panic task done")
	var ran sync.WaitGroup
	ran.Add(1)
	t2, ok, _ := zero.Enqueue(func(event int, err error) {
		if event != 2 || err != nil {
			t.Errorf("unexpected event=%d err=%v", event, err)
		}
		ran.Done()
	}, 2, nil, false)
	if !ok {
		t.Fatal("followup enqueue failed")
	}
	waitClosed(t, t2.Done, "followup task done")
	ran.Wait()
	zero.Stop()
	waitWorkerIdle(t, &zero)

	// 自定义 Execute panic 同样兜底。
	execPanic := NewReportQueue[int](2, func(func(int, error), int, error) {
		panic("execute panic")
	})
	t3, ok, _ := execPanic.Enqueue(func(int, error) {}, 3, nil, false)
	if !ok {
		t.Fatal("execute panic enqueue failed")
	}
	waitClosed(t, t3.Done, "execute panic task done")
	t4, ok, _ := execPanic.Enqueue(func(int, error) {}, 4, nil, false)
	if !ok {
		t.Fatal("execute followup enqueue failed")
	}
	waitClosed(t, t4.Done, "execute followup task done")
	execPanic.Stop()
	waitWorkerIdle(t, execPanic)
}
