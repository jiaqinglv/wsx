package ws

import (
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWriterPoolHistogramBucketsMonotonicAndOverflow(t *testing.T) {
	values := []uint64{
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 31, 32, 33,
		1 << 10, 1<<10 + 1, 1<<20 + 12345, 1<<30 - 1, 1 << 30, 1 << 39,
		1<<40 - 1, 1 << 40, 1<<40 + 7, 1 << 50, ^uint64(0),
	}
	prev := -1
	for _, v := range values {
		idx := writerPoolHistogramIndex(v)
		if idx < 0 || idx >= writerPoolHistSlots {
			t.Fatalf("index(%d) = %d out of range", v, idx)
		}
		if idx < prev {
			t.Fatalf("index not monotonic at %d: %d < %d", v, idx, prev)
		}
		prev = idx
		if v < writerPoolHistExactBuckets && idx != int(v) {
			t.Fatalf("exact bucket index(%d) = %d, want %d", v, idx, v)
		}
		if v >= 1<<40 && idx != writerPoolHistOverflow {
			t.Fatalf("overflow index(%d) = %d, want %d", v, idx, writerPoolHistOverflow)
		}
		if v < 1<<40 && idx == writerPoolHistOverflow {
			t.Fatalf("unexpected overflow for %d", v)
		}
	}
}

func TestWriterPoolHistogramQuantileApproximation(t *testing.T) {
	values := []uint64{
		0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 100, 1000, 1 << 20, 1<<30 + 12345,
		1<<40 - 1, 1 << 40, 1<<40 + 12345, 1 << 50,
	}
	for _, v := range values {
		var h writerPoolLatencyHistogram
		h.record(v)
		p50, p95, p99 := h.quantiles(v)
		if p50 != p95 || p95 != p99 {
			t.Fatalf("single-sample quantiles differ for %d: p50=%d p95=%d p99=%d", v, p50, p95, p99)
		}
		got := uint64(p50)
		tol := v / 8
		if tol < 1 {
			tol = 1
		}
		var diff uint64
		if got > v {
			diff = got - v
		} else {
			diff = v - got
		}
		if diff > tol {
			t.Fatalf("quantile approximation for %d = %d, diff %d > tolerance %d", v, got, diff, tol)
		}
	}

	var dist writerPoolLatencyHistogram
	for v := uint64(1); v <= 1000; v++ {
		dist.record(v)
	}
	p50, p95, p99 := dist.quantiles(1000)
	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatalf("distribution quantiles zero: p50=%d p95=%d p99=%d", p50, p95, p99)
	}
	if !(p50 <= p95 && p95 <= p99 && p99 <= 1000) {
		t.Fatalf("quantiles not monotonic/bounded: p50=%d p95=%d p99=%d", p50, p95, p99)
	}
	for _, tc := range []struct {
		name string
		got  int64
		want int64
	}{
		{"p50", p50, 500},
		{"p95", p95, 950},
		{"p99", p99, 990},
	} {
		tol := tc.want / 8
		if tol < 1 {
			tol = 1
		}
		diff := tc.got - tc.want
		if diff < 0 {
			diff = -diff
		}
		if diff > tol {
			t.Fatalf("%s = %d, want %d +/- %d", tc.name, tc.got, tc.want, tol)
		}
	}
}

func TestWriterPoolHistogramZeroSamples(t *testing.T) {
	var h writerPoolLatencyHistogram
	p50, p95, p99 := h.quantiles(0)
	if p50 != 0 || p95 != 0 || p99 != 0 {
		t.Fatalf("zero-sample quantiles = %d/%d/%d, want 0/0/0", p50, p95, p99)
	}

	sched := newWriterPoolScheduler(1)
	st := sched.snapshot()
	if st.writeP50Nanos != 0 || st.writeP95Nanos != 0 || st.writeP99Nanos != 0 ||
		st.waitP50Nanos != 0 || st.waitP95Nanos != 0 || st.waitP99Nanos != 0 {
		t.Fatalf("new scheduler quantiles not zero: %+v", st)
	}
}

func TestWriterPoolHistogramConcurrentRecordAndSnapshot(t *testing.T) {
	sched := newWriterPoolScheduler(2)
	const workers = 8
	const iterations = 2000
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				sched.recordWrite(time.Duration(base*1000+j) * time.Nanosecond)
				sched.recordWait(int64((base+1)*100 + j))
				if j%64 == 0 {
					st := sched.snapshot()
					if st.writeP50Nanos < 0 || st.writeP95Nanos < st.writeP50Nanos || st.writeP99Nanos < st.writeP95Nanos {
						t.Errorf("invalid write quantiles: %+v", st)
					}
					if st.waitP50Nanos < 0 || st.waitP95Nanos < st.waitP50Nanos || st.waitP99Nanos < st.waitP95Nanos {
						t.Errorf("invalid wait quantiles: %+v", st)
					}
				}
			}
		}(i)
	}
	wg.Wait()
	st := sched.snapshot()
	if st.writes != workers*iterations {
		t.Fatalf("writes = %d, want %d", st.writes, workers*iterations)
	}
	if st.writeP50Nanos <= 0 || st.writeP95Nanos <= 0 || st.writeP99Nanos <= 0 {
		t.Fatalf("write quantiles not recorded: %+v", st)
	}
	if st.waitP50Nanos <= 0 || st.waitP95Nanos <= 0 || st.waitP99Nanos <= 0 {
		t.Fatalf("wait quantiles not recorded: %+v", st)
	}
	if st.writeP99Nanos > st.writeMaxNanos || st.waitP99Nanos > st.waitMaxNanos {
		t.Fatalf("quantile exceeds max: %+v", st)
	}
}

func TestWriterPoolStatsQuantilesLiveServer(t *testing.T) {
	srv := writerPoolTestServer(t, true, 2)
	before := srv.Stats()
	if before.WriterPoolWriteP50Nanos != 0 || before.WriterPoolWriteP95Nanos != 0 || before.WriterPoolWriteP99Nanos != 0 ||
		before.WriterPoolWaitP50Nanos != 0 || before.WriterPoolWaitP95Nanos != 0 || before.WriterPoolWaitP99Nanos != 0 {
		t.Fatalf("quantile stats before pool activity = %+v, want zero", before)
	}

	c, sink, _ := writerPoolNewSinkClient(t, srv, 1)
	const messages = 16
	for i := 0; i < messages; i++ {
		if err := c.enqueue(websocket.BinaryMessage, []byte("quantile-stats"), false); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return sink.writes.Load() == messages
	}, "pool path did not write all messages")
	waitForCondition(t, 2*time.Second, func() bool {
		return srv.Stats().WriterPoolWrites >= messages
	}, "pool write stats not recorded")

	st := srv.Stats()
	if st.WriterPoolWriteP50Nanos <= 0 || st.WriterPoolWriteP95Nanos <= 0 || st.WriterPoolWriteP99Nanos <= 0 {
		t.Fatalf("live server write quantiles not recorded: %+v", st)
	}
	if st.WriterPoolWriteP50Nanos > st.WriterPoolWriteP95Nanos ||
		st.WriterPoolWriteP95Nanos > st.WriterPoolWriteP99Nanos ||
		st.WriterPoolWriteP99Nanos > st.WriterPoolWriteMaxNanos {
		t.Fatalf("live server write quantiles invalid: %+v", st)
	}
	if st.WriterPoolWaitP99Nanos > st.WriterPoolWaitMaxNanos {
		t.Fatalf("live server wait quantiles exceed max: %+v", st)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	writerPoolWaitWriterDone(t, c, 2*time.Second)
}
