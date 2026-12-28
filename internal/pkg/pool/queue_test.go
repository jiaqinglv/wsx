package pool

import "testing"

// retryQueueLenLocked 返回重试等待队列节点数（调用方需持有 p.mu）。
func retryQueueLenLocked(p *Pool) int {
	n := 0
	for w := p.retryHead; w != nil; w = w.next {
		n++
	}
	return n
}

// admitQueueLenLocked 返回准入等待队列节点数（调用方需持有 p.mu）。
func admitQueueLenLocked(p *Pool) int {
	n := 0
	for w := p.admitHead; w != nil; w = w.next {
		n++
	}
	return n
}

func TestWaiterQueuesFIFOAndO1Removal(t *testing.T) {
	p := &Pool{}

	// admit: 队首/队中/队尾移除、pop 剩余与最后一个节点、重复移除安全。
	a1, a2, a3 := newAdmitWaiter(), newAdmitWaiter(), newAdmitWaiter()
	p.mu.Lock()
	p.enqueueAdmitLocked(a1)
	p.enqueueAdmitLocked(a2)
	p.enqueueAdmitLocked(a3)
	p.waiting = 3
	p.removeAdmitLocked(a1)
	p.removeAdmitLocked(a3)
	p.removeAdmitLocked(a3) // 重复移除不重复扣减等待计数
	if p.waiting != 1 || admitQueueLenLocked(p) != 1 || p.admitHead != a2 || p.admitTail != a2 || a2.prev != nil || a2.next != nil {
		t.Fatalf("admit queue after removals: waiting=%d len=%d head=%v tail=%v", p.waiting, admitQueueLenLocked(p), p.admitHead, p.admitTail)
	}
	if a1.state != waiterCanceled || a3.state != waiterCanceled || a2.state != waiterQueued {
		t.Fatalf("admit states after removals: %v/%v/%v", a1.state, a3.state, a2.state)
	}
	w := p.popAdmitHeadLocked()
	if w != a2 || p.admitHead != nil || p.admitTail != nil || a2.prev != nil || a2.next != nil {
		t.Fatalf("admit pop last failed: head=%v tail=%v", p.admitHead, p.admitTail)
	}
	// 再次入队两个，pop 队首后保留剩余节点并更新 prev。
	a4, a5 := newAdmitWaiter(), newAdmitWaiter()
	p.enqueueAdmitLocked(a4)
	p.enqueueAdmitLocked(a5)
	if got := p.popAdmitHeadLocked(); got != a4 || p.admitHead != a5 || a5.prev != nil || p.admitTail != a5 {
		t.Fatalf("admit pop with remaining failed: got=%v head=%v tail=%v", got, p.admitHead, p.admitTail)
	}
	p.removeAdmitLocked(a5)
	if p.waiting != 0 {
		t.Fatalf("waiting = %d after removing a5, want 0", p.waiting)
	}
	p.mu.Unlock()

	// retry: 三节点入队、移除中间与队首/队尾、重复移除安全。
	r1, r2, r3 := newRetryWaiter(), newRetryWaiter(), newRetryWaiter()
	p.mu.Lock()
	for _, rw := range []*retryWaiter{r1, r2, r3} {
		p.enqueueRetryLocked(rw)
	}
	p.retryWaiting = 3
	p.dequeueRetryLocked(r2)
	if p.retryWaiting != 2 || retryQueueLenLocked(p) != 2 || r1.next != r3 || r3.prev != r1 || r2.state != waiterCanceled {
		t.Fatalf("retry middle removal failed: waiting=%d len=%d state=%v", p.retryWaiting, retryQueueLenLocked(p), r2.state)
	}
	p.dequeueRetryLocked(r1)
	p.dequeueRetryLocked(r3)
	p.dequeueRetryLocked(r3)
	if p.retryWaiting != 0 || p.retryHead != nil || p.retryTail != nil {
		t.Fatalf("retry cleanup failed: waiting=%d head=%v tail=%v", p.retryWaiting, p.retryHead, p.retryTail)
	}
	// wakeRetryOne 空队列安全返回。
	p.wakeRetryOneLocked()
	// 单节点入队后 wakeRetryOne 走最后一个节点分支。
	r4 := newRetryWaiter()
	p.enqueueRetryLocked(r4)
	p.retryWaiting = 1
	p.wakeRetryOneLocked()
	if p.retryWaiting != 0 || p.retryHead != nil || p.retryTail != nil || r4.state != waiterGranted {
		t.Fatalf("retry single wake failed: waiting=%d head=%v tail=%v state=%v", p.retryWaiting, p.retryHead, p.retryTail, r4.state)
	}
	select {
	case <-r4.ch:
	default:
		t.Fatal("wakeRetryOne did not close single waiter channel")
	}
	// wakeRetryOne 多节点时只唤醒队首并保留其余等待者。
	r5, r6 := newRetryWaiter(), newRetryWaiter()
	p.enqueueRetryLocked(r5)
	p.enqueueRetryLocked(r6)
	p.retryWaiting = 2
	p.wakeRetryOneLocked()
	if p.retryWaiting != 1 || p.retryHead != r6 || p.retryTail != r6 || p.retryHead.prev != nil || p.retryHead.next != nil {
		t.Fatalf("wakeRetryOne multi failed: waiting=%d head=%v tail=%v", p.retryWaiting, p.retryHead, p.retryTail)
	}
	if r5.state != waiterGranted || r6.state != waiterQueued {
		t.Fatalf("retry states = %v/%v, want granted/queued", r5.state, r6.state)
	}
	select {
	case <-r5.ch:
	default:
		t.Fatal("wakeRetryOne did not wake the first waiter")
	}
	select {
	case <-r6.ch:
		t.Fatal("wakeRetryOne woke non-head waiter")
	default:
	}
	p.dequeueRetryLocked(r6)
	p.mu.Unlock()
}
