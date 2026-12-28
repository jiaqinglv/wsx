package connect

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

func TestConnectOwnedFramePoolSyncAndAsync(t *testing.T) {
	t.Run("sync", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
		})
		defer c.Close()
		pool, err := ws.NewFramePool(ws.FramePoolConfig{
			MaxBuffers:     1,
			MaxBufferBytes: 64,
			MaxTotalBytes:  64,
			ClearOnPut:     true,
		})
		if err != nil {
			t.Fatal(err)
		}
		buf := pool.Acquire(len("conn-pool-sync"))
		copy(buf, "conn-pool-sync")
		ptr := &buf[0]
		var calls atomic.Int32
		if err := c.SendBytesOwned(buf, func() {
			calls.Add(1)
			pool.Put(buf)
		}); err != nil {
			t.Fatalf("sync pooled owned: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("sync pooled calls=%d", calls.Load())
		}
		f := asyncRecvFrameWithin(t, recv, 2*time.Second, "sync pooled frame not received")
		if string(f.data) != "conn-pool-sync" {
			t.Fatalf("sync pooled data=%q", f.data)
		}
		if st := pool.Stats(); st.Release != 1 || st.CurrentBuffers != 1 {
			t.Fatalf("sync pool stats=%+v", st)
		}
		reused := pool.Acquire(len("conn-pool-sync"))
		if &reused[0] != ptr {
			t.Fatal("sync pool did not reuse released buffer")
		}
		for i, b := range reused {
			if b != 0 {
				t.Fatalf("sync cleared byte %d=%d", i, b)
			}
		}
		pool.Put(reused)
	})

	t.Run("async", func(t *testing.T) {
		ts, recv := newAsyncRecvServer(t)
		c := newAsyncClient(t, ts, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			NoAuth:        true,
			SendQueue:     asyncSendQueueConfig(8, 4096),
		})
		if err := c.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer c.Close()
		asyncWaitInitialHeartbeat(t, recv)
		pool, err := ws.NewFramePool(ws.FramePoolConfig{
			MaxBuffers:     1,
			MaxBufferBytes: 64,
			MaxTotalBytes:  64,
			ClearOnPut:     true,
		})
		if err != nil {
			t.Fatal(err)
		}
		buf := pool.Acquire(len("conn-pool-async"))
		copy(buf, "conn-pool-async")
		ptr := &buf[0]
		released := make(chan struct{})
		var calls atomic.Int32
		if err := c.SendBytesOwned(buf, func() {
			calls.Add(1)
			pool.Put(buf)
			close(released)
		}); err != nil {
			t.Fatalf("async pooled owned: %v", err)
		}
		frames, err := asyncBusinessFrames(recv, 1, 2*time.Second)
		if err != nil || string(frames[0]) != "conn-pool-async" {
			t.Fatalf("async pooled frames=%q err=%v", frames, err)
		}
		connectOwnedWaitCallback(t, released, "async pooled release not called")
		if calls.Load() != 1 {
			t.Fatalf("async pooled calls=%d", calls.Load())
		}
		if st := pool.Stats(); st.Release != 1 || st.CurrentBuffers != 1 {
			t.Fatalf("async pool stats=%+v", st)
		}
		reused := pool.Acquire(len("conn-pool-async"))
		if &reused[0] != ptr {
			t.Fatal("async pool did not reuse released buffer")
		}
		pool.Put(reused)
	})
}

func TestConnectOwnedAsyncStressRace(t *testing.T) {
	ts, recv := newAsyncRecvServer(t)
	c := newAsyncClient(t, ts, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		HeartbeatTime: time.Hour,
		NoAuth:        true,
		SendQueue:     asyncSendQueueConfig(128, 1<<20),
	})
	if err := c.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	asyncWaitInitialHeartbeat(t, recv)

	const n = 64
	var released atomic.Int32
	done := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload := []byte(fmt.Sprintf("conn-stress-%03d", i))
			if err := c.SendBytesOwned(payload, func() {
				if released.Add(1) == n {
					close(done)
				}
			}); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("stress send: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("stress callbacks=%d, want %d", released.Load(), n)
	}
	if got := released.Load(); got != n {
		t.Fatalf("released=%d, want %d", got, n)
	}
	frames, err := asyncBusinessFrames(recv, n, 5*time.Second)
	if err != nil || len(frames) != n {
		t.Fatalf("stress frames=%d err=%v", len(frames), err)
	}
}

func BenchmarkClientConnectSendBytesOwned(b *testing.B) {
	wsURL, cleanup := newBenchWSServer(b)
	defer cleanup()
	c := newBenchClient(b, wsURL)
	defer c.Close()
	payload := []byte("payload-0123456789")
	release := func() {}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.SendBytesOwned(payload, release); err != nil {
			b.Fatalf("SendBytesOwned failed: %v", err)
		}
	}
}
