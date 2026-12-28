package ws

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestSpaceBroadcastAsyncCrossSpaceAuthDoesNotBlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv := asyncTestServer(t, func(c *WSConfig) {
		c.SpaceBroadcastWorkers = 2
		c.SpaceBroadcastAuthWorkers = 2
	})
	asyncSetAuthTimeout(srv, 5*time.Second)

	spA := asyncRegisterSpace(t, srv, "cross-space-a")
	spB := asyncRegisterSpace(t, srv, "cross-space-b")
	cA := asyncJoinClient(t, srv, spA, 1)
	cB := asyncJoinClient(t, srv, spB, 2)

	entered := make(chan struct{})
	release, releaseFn := asyncReleaseOnce()
	defer releaseFn()
	var once sync.Once
	spA.SetSpaceAuth(func(*Client) bool {
		once.Do(func() { close(entered) })
		<-release
		return true
	})
	spA.SetRecheckAuthOnSend(true)

	payloadA := []byte("a")
	taskA, err := srv.SendAllSpaceBytesAsync(ctx, "cross-space-a", &payloadA)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("space A auth callback did not start")
	}

	// Space B 无认证：在 Space A 认证阻塞期间应独立完成并入队，不承诺跨 Space 顺序。
	payloadB := []byte("b")
	taskB, err := srv.SendAllSpaceBytesAsync(ctx, "cross-space-b", &payloadB)
	if err != nil {
		t.Fatal(err)
	}
	resB, errB := taskB.Wait(ctx)
	if errB != nil || resB.Enqueued != 1 {
		t.Fatalf("space B task res=%+v err=%v", resB, errB)
	}
	if msgs := asyncDrainClient(cB); len(msgs) != 1 || string(msgs[0].data) != "b" {
		t.Fatalf("space B msgs = %+v", msgs)
	}
	if msgs := asyncDrainClient(cA); len(msgs) != 0 {
		t.Fatalf("space A enqueued while auth blocked: %d", len(msgs))
	}

	releaseFn()
	resA, errA := taskA.Wait(ctx)
	if errA != nil || resA.Enqueued != 1 {
		t.Fatalf("space A task res=%+v err=%v", resA, errA)
	}
	if msgs := asyncDrainClient(cA); len(msgs) != 1 || string(msgs[0].data) != "a" {
		t.Fatalf("space A msgs = %+v", msgs)
	}
}
