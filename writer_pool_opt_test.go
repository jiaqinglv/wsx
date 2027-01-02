package ws

import (
	"testing"
	"time"
)

// TestWriterPoolOptOverflowCheckBranches 直接覆盖事件驱动溢出判定的各分支：
// 未启用/通知通道满、无 pending、基础 worker 未全忙、无任务时间戳、未到软时间片、
// 到达软时间片、已达溢出上限与 stopping。
func TestWriterPoolOptOverflowCheckBranches(t *testing.T) {
	var nilSched *writerPoolScheduler
	nilSched.signalOverflowCheck()

	disabled := newWriterPoolScheduler(2, writerPoolDefaultBatchSize, 0)
	disabled.signalOverflowCheck()

	sched := newWriterPoolScheduler(2, writerPoolDefaultBatchSize, 1)
	sched.signalOverflowCheck()
	sched.signalOverflowCheck()
	if got := len(sched.overflowCh); got != 1 {
		t.Fatalf("overflowCh len = %d, want 1 after coalesced notifications", got)
	}

	c := &Client{ID: 1}
	if !sched.submit(writerPoolToken{client: c, epoch: 1}) {
		t.Fatal("submit rejected")
	}
	if delay, spawn := sched.overflowCheck(); delay != 0 || spawn {
		t.Fatalf("overflowCheck with no busy base = (%v,%v), want (0,false)", delay, spawn)
	}
	sched.baseBusy.Store(1)
	if delay, spawn := sched.overflowCheck(); delay != 0 || spawn {
		t.Fatalf("overflowCheck with partial base busy = (%v,%v), want (0,false)", delay, spawn)
	}
	sched.baseBusy.Store(2)
	if delay, spawn := sched.overflowCheck(); delay != 0 || spawn {
		t.Fatalf("overflowCheck without taskStart = (%v,%v), want (0,false)", delay, spawn)
	}

	now := time.Now()
	sched.taskStart[0].Store(now.Add(time.Hour).UnixNano())
	sched.taskStart[1].Store(now.Add(2 * time.Hour).UnixNano())
	delay, spawn := sched.overflowCheck()
	if spawn || delay < 30*time.Minute || delay > 90*time.Minute {
		t.Fatalf("overflowCheck before soft slice = (%v,%v), want positive delay near 1h", delay, spawn)
	}

	sched.taskStart[0].Store(time.Now().Add(-(writerPoolSoftSlice + time.Second)).UnixNano())
	delay, spawn = sched.overflowCheck()
	if delay != 0 || !spawn {
		t.Fatalf("overflowCheck after soft slice = (%v,%v), want (0,true)", delay, spawn)
	}

	sched.overflowWorkers.Store(1)
	if delay, spawn := sched.overflowCheck(); delay != 0 || spawn {
		t.Fatalf("overflowCheck at cap = (%v,%v), want (0,false)", delay, spawn)
	}
	sched.overflowWorkers.Store(0)
	sched.stopping.Store(true)
	if delay, spawn := sched.overflowCheck(); delay != 0 || spawn {
		t.Fatalf("overflowCheck while stopping = (%v,%v), want (0,false)", delay, spawn)
	}

	// 并发停止/额度竞争时 spawnOverflowWorker 的锁内守卫必须拒绝且不启动 worker。
	sched.spawnOverflowWorker()
	sched.stopping.Store(false)
	sched.overflowWorkers.Store(1)
	sched.spawnOverflowWorker()
	if got := sched.overflowWorkers.Load(); got != 1 {
		t.Fatalf("guarded spawnOverflowWorker changed overflowWorkers to %d", got)
	}
}

// TestWriterPoolOptShardWakeCoalescingAndPopRemaining 直接验证分片 ready 队列从空到非空
// 才唤醒、剩余 token 弹出后补发唤醒、epoch 合并与陈旧 token 清理语义。
func TestWriterPoolOptShardWakeCoalescingAndPopRemaining(t *testing.T) {
	sched := newWriterPoolScheduler(1, writerPoolDefaultBatchSize, 0)
	if got := len(sched.shards); got != 1 {
		t.Fatalf("shards = %d, want 1", got)
	}
	c1 := &Client{ID: 1}
	c2 := &Client{ID: 2}
	if !sched.submit(writerPoolToken{client: c1, epoch: 1}) {
		t.Fatal("submit c1 rejected")
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("wake len after first submit = %d, want 1", got)
	}
	if !sched.submit(writerPoolToken{client: c2, epoch: 1}) {
		t.Fatal("submit c2 rejected")
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("wake len after non-empty submit = %d, want 1", got)
	}
	<-sched.shards[0].wake

	// 更新已有 client 的 epoch：合并追加但分片非空不再补发唤醒。
	if !sched.submit(writerPoolToken{client: c1, epoch: 2}) {
		t.Fatal("submit c1 epoch2 rejected")
	}
	if got := len(sched.shards[0].wake); got != 0 {
		t.Fatalf("wake len after coalesced epoch = %d, want 0", got)
	}
	if got := sched.coalesced.Load(); got != 1 {
		t.Fatalf("coalesced = %d, want 1", got)
	}

	token, ok := sched.nextTokenFor(0, false)
	if !ok || token.client != c2 || token.epoch != 1 {
		t.Fatalf("first pop = (%+v,%v), want c2 epoch1", token, ok)
	}
	if got := len(sched.shards[0].wake); got != 1 {
		t.Fatalf("wake len after pop with remaining token = %d, want 1", got)
	}
	<-sched.shards[0].wake

	token, ok = sched.nextTokenFor(0, false)
	if !ok || token.client != c1 || token.epoch != 2 {
		t.Fatalf("second pop = (%+v,%v), want c1 epoch2", token, ok)
	}
	if got := len(sched.shards[0].wake); got != 0 {
		t.Fatalf("wake len after final pop = %d, want 0", got)
	}

	// 旧 epoch 提交被合并接受但不追加 token/唤醒。
	if !sched.submit(writerPoolToken{client: c1, epoch: 5}) {
		t.Fatal("submit c1 epoch5 rejected")
	}
	<-sched.shards[0].wake
	if !sched.submit(writerPoolToken{client: c1, epoch: 4}) {
		t.Fatal("stale epoch submit should be accepted as coalesced")
	}
	if got := len(sched.shards[0].wake); got != 0 {
		t.Fatalf("wake len after stale epoch = %d, want 0", got)
	}
	token, ok = sched.nextTokenFor(0, false)
	if !ok || token.epoch != 5 {
		t.Fatalf("pop after stale epoch = (%+v,%v), want epoch5", token, ok)
	}
}
