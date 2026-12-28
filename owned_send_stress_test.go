package ws

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestOwnedSendFramePoolBoundedNoEarlyReuse(t *testing.T) {
	pool, err := NewFramePool(FramePoolConfig{
		MaxBuffers:     2,
		MaxBufferBytes: 64,
		MaxTotalBytes:  64,
		ClearOnPut:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	buf := pool.Acquire(16)
	copy(buf, "pool-payload")
	bufPtr := &buf[0]

	c1 := sfbClient(201, nil)
	c2 := sfbClient(202, nil)
	sp := sfbJoinSpace(t, "owned-pool-bc", c1, c2)
	released := make(chan struct{})
	var calls atomic.Int32
	errs := sp.SendAllBytesOwned(0, buf, func() {
		calls.Add(1)
		pool.Put(buf)
		close(released)
	})
	if len(errs) != 0 {
		t.Fatalf("broadcast errs=%v", errs)
	}
	// 仍有 writer 持有 payload：池不得复用/保留该缓冲。
	probe := pool.Acquire(16)
	if &probe[0] == bufPtr {
		t.Fatal("pool reused buffer while writers still own it")
	}
	if st := pool.Stats(); st.Reuse != 0 || st.Put != 0 || st.Release != 0 {
		t.Fatalf("pool stats before writer exit=%+v", st)
	}
	msgs1 := ownedDrainMsgs(c1)
	msgs2 := ownedDrainMsgs(c2)
	if len(msgs1) != 1 || len(msgs2) != 1 {
		t.Fatalf("msgs c1=%d c2=%d", len(msgs1), len(msgs2))
	}
	ownedCompleteQueuedMsg(c1, msgs1[0], nil)
	if calls.Load() != 0 {
		t.Fatal("released before second writer completed")
	}
	ownedCompleteQueuedMsg(c2, msgs2[0], errors.New("write failed"))
	waitForCondition(t, 2*time.Second, func() bool { return calls.Load() == 1 }, "pool release callback not called")
	select {
	case <-released:
	default:
		t.Fatal("pool release channel not closed")
	}
	if st := pool.Stats(); st.Put != 1 || st.Release != 1 || st.CurrentBuffers != 1 {
		t.Fatalf("pool stats after release=%+v", st)
	}
	reused := pool.Acquire(16)
	if &reused[0] != bufPtr {
		t.Fatal("expected buffer reuse after release callback Put")
	}
	for i, b := range reused {
		if b != 0 {
			t.Fatalf("cleared buffer byte %d = %d", i, b)
		}
	}
	if !pool.Put(reused) || !pool.Put(probe) {
		t.Fatal("Put reused/probe buffer rejected")
	}

	// 队列满失败路径在返回前释放并归还池。
	full := covNewClient(203, &websocket.Conn{}, nil)
	setRootClientProtocol(full, "v1", false)
	full.sendOnce.Do(func() {})
	testSetSendQueue(full, 1)
	testFillSendQueue(full, 1)
	fullSP := sfbJoinSpace(t, "owned-pool-full", full)
	pool2, err := NewFramePool(FramePoolConfig{MaxBuffers: 1, MaxBufferBytes: 64, MaxTotalBytes: 64, ClearOnPut: true})
	if err != nil {
		t.Fatal(err)
	}
	failBuf := pool2.Acquire(8)
	failPtr := &failBuf[0]
	var failCalls atomic.Int32
	if err := fullSP.SendBytesOwned(full.ID, failBuf, func() {
		failCalls.Add(1)
		pool2.Put(failBuf)
	}); !errors.Is(err, ErrSendQueueFull) || failCalls.Load() != 1 {
		t.Fatalf("queue full err=%v calls=%d", err, failCalls.Load())
	}
	if _, ok := testSendTryDequeue(full); !ok {
		t.Fatal("expected queued placeholder message")
	}
	if st := pool2.Stats(); st.Release != 1 || st.CurrentBuffers != 1 {
		t.Fatalf("failed send pool stats=%+v", st)
	}
	back := pool2.Acquire(8)
	if &back[0] != failPtr {
		t.Fatal("failed send buffer not returned to pool")
	}
	pool2.Put(back)
}

func TestOwnedSendStressRace(t *testing.T) {
	c1 := sfbClient(211, nil)
	c2 := sfbClient(212, nil)
	sp := sfbJoinSpace(t, "owned-stress", c1, c2)

	const broadcasts = 48
	const unicasts = 48
	total := int32(broadcasts + unicasts)
	var released atomic.Int32
	var releaseWG sync.WaitGroup
	releaseWG.Add(int(total))

	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drain := func(c *Client) {
		defer drainWG.Done()
		complete := func(msg outboundMessage) {
			if msg.lease == nil {
				c.releaseMessageBudget(msg)
				return
			}
			ownedCompleteQueuedMsg(c, msg, nil)
		}
		for {
			select {
			case msg := <-testSendRecvCh(c):
				complete(msg)
			case <-stopDrain:
				for {
					msg, ok := testSendTryDequeue(c)
					if !ok {
						return
					}
					complete(msg)
				}
			}
		}
	}
	drainWG.Add(2)
	go drain(c1)
	go drain(c2)

	var sendWG sync.WaitGroup
	errCh := make(chan error, broadcasts+unicasts)
	for i := 0; i < broadcasts; i++ {
		sendWG.Add(1)
		go func(i int) {
			defer sendWG.Done()
			payload := []byte(fmt.Sprintf("stress-bc-%03d", i))
			errs := sp.SendAllBytesOwned(0, payload, func() {
				released.Add(1)
				releaseWG.Done()
			})
			if len(errs) != 0 {
				errCh <- fmt.Errorf("broadcast %d errs: %v", i, errs)
			}
		}(i)
	}
	for i := 0; i < unicasts; i++ {
		sendWG.Add(1)
		go func(i int) {
			defer sendWG.Done()
			payload := []byte(fmt.Sprintf("stress-uni-%03d", i))
			if err := sp.SendBytesOwned(c1.ID, payload, func() {
				released.Add(1)
				releaseWG.Done()
			}); err != nil {
				errCh <- fmt.Errorf("unicast %d: %w", i, err)
			}
		}(i)
	}
	sendWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, func() bool { return released.Load() == total }, "stress releases not all called")
	close(stopDrain)
	drainWG.Wait()
	if got := released.Load(); got != total {
		t.Fatalf("released=%d, want %d", got, total)
	}
	for _, c := range []*Client{c1, c2} {
		if msgs := ownedDrainMsgs(c); len(msgs) != 0 {
			t.Fatalf("client %d residual msgs=%d", c.ID, len(msgs))
		}
		if got := c.localBudget.Used(); got != 0 {
			t.Fatalf("client %d local budget leaked=%d", c.ID, got)
		}
	}
}

func BenchmarkSpaceSendAllOwnedBytes(b *testing.B) {
	s := newSpacePerfBench(100, CLOSED)
	payload := []byte("bench-owned-payload")
	release := func() {}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if errs := s.SendAllBytesOwned(0, payload, release); len(errs) != 0 {
			b.Fatalf("owned broadcast errs = %v", errs)
		}
	}
}
