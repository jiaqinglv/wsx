package pool

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func assertNoLockSampleMetrics(t *testing.T, st Stats) {
	t.Helper()
	if st.LockAcquireCount != 0 || st.LockWaitCount != 0 ||
		st.LockWaitNanos != 0 || st.LockWaitMaxNanos != 0 {
		t.Fatalf("lock sample metrics should be zero when disabled: %+v", st)
	}
}

func TestPoolLockSampleDisabledZeroStatsAndNoClockCalls(t *testing.T) {
	base := clock.NewFake(time.Unix(1100, 0).UTC())
	cc := &countingClock{Clock: base}
	p, err := New(Options{Size: 1, Clock: cc, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		p.lock()
		p.unlock()
	}
	if cc.nowCalls.Load() != 0 || cc.sinceCalls.Load() != 0 {
		t.Fatalf("disabled lock sampling called clock: now=%d since=%d", cc.nowCalls.Load(), cc.sinceCalls.Load())
	}
	assertNoLockSampleMetrics(t, p.Stats())

	// Real submit path also keeps lock sample fields at zero by default.
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatal(err)
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
	assertNoLockSampleMetrics(t, p.Stats())

	// Disabled lock path must not allocate.
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		p2.lock()
		p2.unlock()
	}); allocs != 0 {
		t.Fatalf("disabled p.lock/p.unlock allocs = %v, want 0", allocs)
	}
	p2.ReleaseContext(context.Background())

	// ShardedPool aggregation also keeps lock sample fields at zero by default.
	sp, err := NewShardedPool(Options{Size: 1, Logger: discardLogger()}, 2)
	if err != nil {
		t.Fatal(err)
	}
	ss := sp.Stats()
	if ss.LockAcquireCount != 0 || ss.LockWaitCount != 0 ||
		ss.LockWaitNanos != 0 || ss.LockWaitMaxNanos != 0 {
		t.Fatalf("sharded disabled lock sample metrics should be zero: %+v", ss)
	}
	sp.ReleaseContext(context.Background())
}

func TestPoolLockSampleEnabledUncontended(t *testing.T) {
	base := clock.NewFake(time.Unix(1200, 0).UTC())
	cc := &countingClock{Clock: base}
	p, err := New(Options{
		Size:              1,
		LockSampleEnabled: true,
		Clock:             cc,
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		p.lock()
		p.unlock()
	}
	if got := p.lockAcquireCount.Load(); got != 4 {
		t.Fatalf("LockAcquireCount = %d, want 4", got)
	}
	// Uncontended TryLock success must not consult the clock.
	if cc.nowCalls.Load() != 0 || cc.sinceCalls.Load() != 0 {
		t.Fatalf("uncontended sampling called clock: now=%d since=%d", cc.nowCalls.Load(), cc.sinceCalls.Load())
	}
	st := p.Stats()
	if st.LockAcquireCount != 5 || st.LockWaitCount != 0 ||
		st.LockWaitNanos != 0 || st.LockWaitMaxNanos != 0 {
		t.Fatalf("uncontended lock sample stats = %+v", st)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		p.lock()
		p.unlock()
	}); allocs != 0 {
		t.Fatalf("enabled uncontended p.lock/p.unlock allocs = %v, want 0", allocs)
	}
	p.ReleaseContext(context.Background())
}

// gateNowClock 在每次 Now 调用时先读取底层时钟并通知测试，然后阻塞到测试
// 放行后才返回已读取的时间，从而以假时钟确定性构造锁竞争等待窗口。
type gateNowClock struct {
	clock.Clock
	entered chan struct{}
	release chan struct{}
}

func newGateNowClock(base clock.Clock) *gateNowClock {
	return &gateNowClock{
		Clock:   base,
		entered: make(chan struct{}, 1),
		release: make(chan struct{}, 1),
	}
}

func (c *gateNowClock) Now() time.Time {
	t := c.Clock.Now()
	c.entered <- struct{}{}
	<-c.release
	return t
}

func TestPoolLockSampleContentionDeterministicWithFakeClock(t *testing.T) {
	fake := clock.NewFake(time.Unix(1300, 0).UTC())
	gc := newGateNowClock(fake)
	p, err := New(Options{
		Size:              1,
		LockSampleEnabled: true,
		Clock:             gc,
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseContext(context.Background())

	contend := func(advance time.Duration) {
		t.Helper()
		p.mu.Lock()
		done := make(chan struct{})
		go func() {
			p.lock()
			close(done)
			p.unlock()
		}()
		select {
		case <-gc.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("contended lock did not reach clock probe")
		}
		fake.Advance(advance)
		p.mu.Unlock()
		gc.release <- struct{}{}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("contended lock did not complete")
		}
	}

	// First contention: 7ms, becomes max.
	contend(7 * time.Millisecond)
	st := p.Stats()
	if st.LockAcquireCount != 2 || st.LockWaitCount != 1 ||
		st.LockWaitNanos != uint64(7*time.Millisecond) ||
		st.LockWaitMaxNanos != uint64(7*time.Millisecond) {
		t.Fatalf("first contention stats = %+v", st)
	}

	// Second contention: 2ms, must not replace max.
	contend(2 * time.Millisecond)
	st = p.Stats()
	if st.LockAcquireCount != 4 || st.LockWaitCount != 2 ||
		st.LockWaitNanos != uint64(9*time.Millisecond) ||
		st.LockWaitMaxNanos != uint64(7*time.Millisecond) {
		t.Fatalf("second contention stats = %+v", st)
	}

	// Third contention: 9ms, becomes new max.
	contend(9 * time.Millisecond)
	st = p.Stats()
	if st.LockAcquireCount != 6 || st.LockWaitCount != 3 ||
		st.LockWaitNanos != uint64(18*time.Millisecond) ||
		st.LockWaitMaxNanos != uint64(9*time.Millisecond) {
		t.Fatalf("third contention stats = %+v", st)
	}
}

func TestPoolLockSampleNegativeElapsedClampedAndSaturation(t *testing.T) {
	fake := clock.NewFake(time.Unix(1400, 0).UTC())
	p, err := New(Options{
		Size:              1,
		LockSampleEnabled: true,
		Clock:             negativeSinceClock{Clock: fake},
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	p.recordLockWait(time.Time{})
	st := p.Stats()
	if st.LockWaitCount != 1 || st.LockWaitNanos != 0 || st.LockWaitMaxNanos != 0 {
		t.Fatalf("negative elapsed clamp stats = %+v", st)
	}

	// Saturating record path: near-max values must clamp instead of wrapping.
	p2, err := New(Options{
		Size:              1,
		LockSampleEnabled: true,
		Clock:             fake,
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	p2.lockWaitCount.Store(math.MaxUint64 - 1)
	p2.lockWaitNanos.Store(math.MaxUint64 - 1)
	p2.lockWaitMaxNanos.Store(math.MaxUint64)
	start := fake.Now()
	fake.Advance(5 * time.Millisecond)
	p2.recordLockWait(start)
	p2.recordLockWait(start)
	s2 := p2.Stats()
	if s2.LockWaitCount != math.MaxUint64 ||
		s2.LockWaitNanos != math.MaxUint64 ||
		s2.LockWaitMaxNanos != math.MaxUint64 {
		t.Fatalf("saturated wait stats = %+v", s2)
	}

	// Saturating acquire count path.
	p2.lockAcquireCount.Store(math.MaxUint64)
	p2.lock()
	p2.unlock()
	if got := p2.lockAcquireCount.Load(); got != math.MaxUint64 {
		t.Fatalf("saturated acquire count = %d, want MaxUint64", got)
	}
	p.ReleaseContext(context.Background())
	p2.ReleaseContext(context.Background())
}

func TestSaturatingAddUint64Helpers(t *testing.T) {
	var v atomic.Uint64
	saturatingAddUint64(&v, 2)
	saturatingAddUint64(&v, 3)
	if got := v.Load(); got != 5 {
		t.Fatalf("saturatingAddUint64 normal = %d, want 5", got)
	}
	v.Store(math.MaxUint64 - 2)
	saturatingAddUint64(&v, 5)
	if got := v.Load(); got != math.MaxUint64 {
		t.Fatalf("saturatingAddUint64 overflow = %d, want MaxUint64", got)
	}
	saturatingAddUint64(&v, 1)
	if got := v.Load(); got != math.MaxUint64 {
		t.Fatalf("saturatingAddUint64 saturated = %d, want MaxUint64", got)
	}

	if got := saturatingAddUint64Value(1, 2); got != 3 {
		t.Fatalf("saturatingAddUint64Value normal = %d, want 3", got)
	}
	if got := saturatingAddUint64Value(math.MaxUint64-1, 5); got != math.MaxUint64 {
		t.Fatalf("saturatingAddUint64Value overflow = %d, want MaxUint64", got)
	}
	if got := saturatingAddUint64Value(math.MaxUint64, 0); got != math.MaxUint64 {
		t.Fatalf("saturatingAddUint64Value max = %d, want MaxUint64", got)
	}
}

func TestPoolLockSampleConcurrent(t *testing.T) {
	p, err := New(Options{
		Size:              8,
		LockSampleEnabled: true,
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 8
	const iterations = 100
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if j%10 == 0 {
					_ = p.Stats()
				}
				if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
					t.Errorf("Submit error: %v", err)
					return
				}
				p.lock()
				p.unlock()
			}
		}()
	}
	wg.Wait()
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
	st := p.Stats()
	if st.LockAcquireCount == 0 {
		t.Fatal("LockAcquireCount should be non-zero")
	}
	if st.LockWaitCount > st.LockAcquireCount {
		t.Fatalf("LockWaitCount=%d exceeds LockAcquireCount=%d", st.LockWaitCount, st.LockAcquireCount)
	}
	if st.LockWaitNanos < st.LockWaitMaxNanos {
		t.Fatalf("LockWaitNanos=%d smaller than LockWaitMaxNanos=%d", st.LockWaitNanos, st.LockWaitMaxNanos)
	}
	if st.LockWaitCount == 0 && (st.LockWaitNanos != 0 || st.LockWaitMaxNanos != 0) {
		t.Fatalf("wait timing non-zero without contention: %+v", st)
	}
}

func TestPoolLockSampleRunAndGuardedPaths(t *testing.T) {
	p, err := New(Options{
		Size:              2,
		LockSampleEnabled: true,
		Logger:            discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.RunGuarded(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatal(err)
	}
	st := p.Stats()
	if st.LockAcquireCount == 0 {
		t.Fatal("sampled paths did not record lock acquisitions")
	}
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestShardedPoolLockSampleAggregationAndSaturation(t *testing.T) {
	sp, err := NewShardedPool(Options{
		Size:              2,
		LockSampleEnabled: true,
		Logger:            discardLogger(),
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	before := sp.Stats()
	sp.shards[0].lock()
	sp.shards[0].unlock()
	sp.shards[1].lock()
	sp.shards[1].unlock()
	sp.shards[1].lock()
	sp.shards[1].unlock()
	after := sp.Stats()
	if got := after.LockAcquireCount - before.LockAcquireCount; got < 3 {
		t.Fatalf("sharded acquire delta = %d, want at least 3", got)
	}
	if after.LockWaitCount != before.LockWaitCount ||
		after.LockWaitNanos != before.LockWaitNanos ||
		after.LockWaitMaxNanos != before.LockWaitMaxNanos {
		t.Fatalf("unexpected sharded wait aggregation: before=%+v after=%+v", before, after)
	}
	sp.ReleaseContext(context.Background())

	// Saturation and max selection across shards (sampling disabled to avoid
	// Stats' own lock acquisitions mutating injected boundary values).
	sp2, err := NewShardedPool(Options{Size: 1, Logger: discardLogger()}, 4)
	if err != nil {
		t.Fatal(err)
	}
	s0, s1, s2 := sp2.shards[0], sp2.shards[1], sp2.shards[2]
	s0.lockAcquireCount.Store(math.MaxUint64 - 1)
	s1.lockAcquireCount.Store(5)
	s2.lockAcquireCount.Store(1)
	s0.lockWaitCount.Store(math.MaxUint64 - 2)
	s1.lockWaitCount.Store(10)
	s0.lockWaitNanos.Store(math.MaxUint64 - 3)
	s1.lockWaitNanos.Store(4)
	s0.lockWaitMaxNanos.Store(100)
	s1.lockWaitMaxNanos.Store(200)
	s2.lockWaitMaxNanos.Store(50)
	ss := sp2.Stats()
	if ss.LockAcquireCount != math.MaxUint64 ||
		ss.LockWaitCount != math.MaxUint64 ||
		ss.LockWaitNanos != math.MaxUint64 ||
		ss.LockWaitMaxNanos != 200 {
		t.Fatalf("sharded lock aggregation saturation = %+v", ss)
	}
	sp2.ReleaseContext(context.Background())
}

func BenchmarkPoolLockSample(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			p, err := New(Options{
				Size:              1,
				LockSampleEnabled: enabled,
				Logger:            discardLogger(),
			})
			if err != nil {
				b.Fatal(err)
			}
			defer p.ReleaseContext(context.Background())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p.lock()
				p.unlock()
			}
		})
	}
}
