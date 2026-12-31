package ws

import (
	"errors"
	"sync"
	"testing"
)

func newRingTestTask(client *Client, event EventError) *stopNotifyErrorTask {
	return &stopNotifyErrorTask{
		client:  client,
		handler: func(EventError, error) {},
		event:   event,
		err:     errors.New("ring-test"),
	}
}

func newRingTestNotifier(srv *Server, queueSize int) *stopNotifier {
	n := &stopNotifier{
		server:           srv,
		queueSize:        queueSize,
		errorQueueSize:   queueSize,
		activeErrClients: make(map[*Client]int),
		slotWake:         make(chan struct{}),
	}
	n.cond = sync.NewCond(&n.mu)
	if srv != nil {
		srv.stopNotifyMu.Lock()
		srv.stopNotify = n
		srv.stopNotifyMu.Unlock()
	}
	return n
}

func TestStopNotifyErrorRingWrapCompactAndPick(t *testing.T) {
	n := newRingTestNotifier(nil, 8)
	c1 := &Client{ID: 1}
	c2 := &Client{ID: 2}
	c3 := &Client{ID: 3}
	c4 := &Client{ID: 4}
	c5 := &Client{ID: 5}
	c6 := &Client{ID: 6}
	c7 := &Client{ID: 7}

	// 空队列 normalize/pick。
	n.normalizeErrorRingLocked()
	if idx := n.pickErrorLocked(); idx != -1 {
		t.Fatalf("empty pick = %d, want -1", idx)
	}

	// 连续追加触发 1->2->4 扩容。
	for _, c := range []*Client{c1, c2, c3, c4} {
		n.appendErrorLocked(newRingTestTask(c, PING_ERROR))
	}
	if len(n.errorQueue) != 4 || n.errorSpan != 4 || n.errorLive != 4 {
		t.Fatalf("after 4 appends: len=%d span=%d live=%d", len(n.errorQueue), n.errorSpan, n.errorLive)
	}

	// 内部淘汰制造 nil 槽，追加时 span==cap 但有空洞 -> 原容量压缩。
	if task := n.removeErrorAtLocked(1); task.client != c2 {
		t.Fatalf("removed idx1 = %v, want c2", task.client)
	}
	n.appendErrorLocked(newRingTestTask(c5, PING_ERROR))
	if n.errorLive != 4 || n.errorSpan != 4 || n.errorHead != 0 {
		t.Fatalf("after compact append: head=%d span=%d live=%d", n.errorHead, n.errorSpan, n.errorLive)
	}
	gotOrder := []*Client{
		n.errorAtLocked(0).client, n.errorAtLocked(1).client,
		n.errorAtLocked(2).client, n.errorAtLocked(3).client,
	}
	wantOrder := []*Client{c1, c3, c4, c5}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("compact order[%d] = %d, want %d", i, gotOrder[i].ID, wantOrder[i].ID)
		}
	}

	// 全部客户端在派发中时 pick 返回 -1；跳过 nil 槽与活跃客户端。
	n.activeErrClients[c1] = 1
	n.activeErrClients[c3] = 1
	n.activeErrClients[c4] = 1
	n.activeErrClients[c5] = 1
	if idx := n.pickErrorLocked(); idx != -1 {
		t.Fatalf("all-active pick = %d, want -1", idx)
	}
	delete(n.activeErrClients, c4)
	n.removeErrorAtLocked(1) // c3 -> nil 槽
	// 当前 [c1(active), nil, c4(eligible), c5(active)]，跳过 active/nil 选 idx 2。
	if idx := n.pickErrorLocked(); idx != 2 {
		t.Fatalf("pick with hole/active = %d, want 2", idx)
	}

	// 清空队首并跨越环尾，覆盖 head 回绕与 trim 跳过 nil。
	for n.errorLive > 0 {
		n.removeErrorAtLocked(0)
	}
	if n.errorQueue != nil || n.errorHead != 0 || n.errorSpan != 0 || n.errorLive != 0 {
		t.Fatalf("drained ring not reset: len=%d head=%d span=%d live=%d",
			len(n.errorQueue), n.errorHead, n.errorSpan, n.errorLive)
	}

	// 满容量（无空洞）追加触发真正扩容。
	for _, c := range []*Client{c1, c2, c3, c4} {
		n.appendErrorLocked(newRingTestTask(c, PING_ERROR))
	}
	n.appendErrorLocked(newRingTestTask(c5, PING_ERROR))
	if len(n.errorQueue) != 8 || n.errorSpan != 5 || n.errorLive != 5 {
		t.Fatalf("after grow append: len=%d span=%d live=%d", len(n.errorQueue), n.errorSpan, n.errorLive)
	}
	for n.errorLive > 0 {
		n.removeErrorAtLocked(0)
	}

	// 尾下标回绕：head 前移后追加写到环头，再删除队首触发 head 回绕。
	for _, c := range []*Client{c1, c2, c3, c4} {
		n.appendErrorLocked(newRingTestTask(c, PING_ERROR))
	}
	n.removeErrorAtLocked(0) // head = 1
	n.removeErrorAtLocked(0) // head = 2
	n.appendErrorLocked(newRingTestTask(c5, PING_ERROR))
	n.appendErrorLocked(newRingTestTask(c6, PING_ERROR))
	if got := n.errorAtLocked(2).client; got != c5 {
		t.Fatalf("wrapped tail task = %d, want c5", got.ID)
	}
	if got := n.errorAtLocked(3).client; got != c6 {
		t.Fatalf("wrapped second tail task = %d, want c6", got.ID)
	}
	n.appendErrorLocked(newRingTestTask(c7, PING_ERROR))
	if got := n.errorAtLocked(4).client; got != c7 {
		t.Fatalf("post-grow tail task = %d, want c7", got.ID)
	}
	for n.errorLive > 0 {
		n.removeErrorAtLocked(0)
	}
	// 外部直接置 nil 后 normalize 复位元数据。
	n.errorQueue = nil
	n.errorHead = 3
	n.errorSpan = 2
	n.errorLive = 1
	n.normalizeErrorRingLocked()
	if n.errorHead != 0 || n.errorSpan != 0 || n.errorLive != 0 {
		t.Fatalf("normalize did not reset meta: head=%d span=%d live=%d", n.errorHead, n.errorSpan, n.errorLive)
	}
}

func TestStopNotifyErrorQueueEvictionRing(t *testing.T) {
	srv := covManualServer()
	n := newRingTestNotifier(srv, 3)
	cfg := normalizeStopNotifyConfig(nil)
	h := func(EventError, error) {}
	c1 := &Client{ID: 1}
	c2 := &Client{ID: 2}
	c3 := &Client{ID: 3}
	c4 := &Client{ID: 4}
	c5 := &Client{ID: 5}
	c6 := &Client{ID: 6}

	// 非关键满队列直接丢弃。
	if !srv.enqueueStopNotifyError(c1, h, PING_ERROR, errors.New("a"), cfg) ||
		!srv.enqueueStopNotifyError(c2, h, PING_ERROR, errors.New("b"), cfg) ||
		!srv.enqueueStopNotifyError(c3, h, PING_ERROR, errors.New("c"), cfg) {
		t.Fatal("initial enqueue failed")
	}
	if !srv.enqueueStopNotifyError(c1, h, PING_ERROR, errors.New("drop"), cfg) {
		t.Fatal("full non-critical enqueue should report handled")
	}
	if st := srv.stopNotifyDropped.Load(); st != 1 {
		t.Fatalf("dropped after full non-critical = %d, want 1", st)
	}

	// 关键错误淘汰首个非关键任务（队首）并保留 FIFO 顺序。
	if !srv.enqueueStopNotifyError(c4, h, CLOSE_ERROR, errors.New("crit1"), cfg) {
		t.Fatal("critical enqueue failed")
	}
	n.mu.Lock()
	if n.errorLive != 3 {
		n.mu.Unlock()
		t.Fatalf("live after critical evict queue full = %d, want 3", n.errorLive)
	}
	var order []EventError
	for i := 0; i < n.errorSpan; i++ {
		if task := n.errorAtLocked(i); task != nil {
			order = append(order, task.event)
		}
	}
	n.mu.Unlock()
	want := []EventError{PING_ERROR, PING_ERROR, CLOSE_ERROR}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order after critical evict[%d] = %v, want %v", i, order[i], want[i])
		}
	}

	// 清空环后重建，覆盖淘汰扫描跳过 nil 槽且 dropIdx>0 的路径。
	n.mu.Lock()
	n.errorQueue = nil
	n.normalizeErrorRingLocked()
	n.mu.Unlock()
	if !srv.enqueueStopNotifyError(c1, h, CLOSE_ERROR, errors.New("critA"), cfg) ||
		!srv.enqueueStopNotifyError(c2, h, PING_ERROR, errors.New("nonB"), cfg) ||
		!srv.enqueueStopNotifyError(c3, h, CLOSE_ERROR, errors.New("critC"), cfg) {
		t.Fatal("rebuild enqueue failed")
	}
	n.mu.Lock()
	n.removeErrorAtLocked(1) // 制造内部 nil 槽
	n.mu.Unlock()
	if !srv.enqueueStopNotifyError(c4, h, PING_ERROR, errors.New("nonD"), cfg) {
		t.Fatal("append non-critical failed")
	}
	if !srv.enqueueStopNotifyError(c5, h, CLOSE_ERROR, errors.New("critE"), cfg) {
		t.Fatal("critical evict internal failed")
	}
	n.mu.Lock()
	var kinds []EventError
	for i := 0; i < n.errorSpan; i++ {
		if task := n.errorAtLocked(i); task != nil {
			kinds = append(kinds, task.event)
		}
	}
	live := n.errorLive
	n.mu.Unlock()
	wantKinds := []EventError{CLOSE_ERROR, CLOSE_ERROR, CLOSE_ERROR}
	if live != 3 || len(kinds) != 3 {
		t.Fatalf("live/kinds after internal evict = %d/%v", live, kinds)
	}
	for i := range wantKinds {
		if kinds[i] != wantKinds[i] {
			t.Fatalf("critical order[%d] = %v, want %v", i, kinds[i], wantKinds[i])
		}
	}

	// 全关键满队列：新关键错误被丢弃并计数。
	droppedBefore := srv.stopNotifyDropped.Load()
	if !srv.enqueueStopNotifyError(c6, h, CLOSE_ERROR, errors.New("critF"), cfg) {
		t.Fatal("all-critical enqueue should report handled")
	}
	if got := srv.stopNotifyDropped.Load() - droppedBefore; got != 1 {
		t.Fatalf("all-critical drop delta = %d, want 1", got)
	}
}
