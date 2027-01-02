package logsample

import (
	"context"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

type benchFixedClock struct {
	clock.Real
}

func (benchFixedClock) Now() time.Time { return time.Unix(1700000000, 0) }

type noopHandler struct{}

func (noopHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (noopHandler) Handle(context.Context, slog.Record) error { return nil }
func (h noopHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h noopHandler) WithGroup(string) slog.Handler           { return h }

func TestPF10HotPathNoAlloc(t *testing.T) {
	h := New(noopHandler{}, Config{
		First:      1,
		Thereafter: math.MaxInt / 2,
		Period:     time.Hour,
		Clock:      benchFixedClock{},
	})
	ctx := context.Background()
	noisy := rec(slog.LevelInfo, "steady-state-message")
	if err := h.Handle(ctx, noisy); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		_ = h.Handle(ctx, noisy)
	}); allocs != 0 {
		t.Fatalf("steady-state Handle allocs = %v, want 0", allocs)
	}
	kept := rec(slog.LevelInfo, "kept", KeepAttr())
	if allocs := testing.AllocsPerRun(1000, func() {
		_ = h.Handle(ctx, kept)
	}); allocs != 0 {
		t.Fatalf("KeepAttr Handle allocs = %v, want 0", allocs)
	}
	errRec := rec(slog.LevelError, "error")
	if allocs := testing.AllocsPerRun(1000, func() {
		_ = h.Handle(ctx, errRec)
	}); allocs != 0 {
		t.Fatalf("error Handle allocs = %v, want 0", allocs)
	}
}

func TestPF10ShardedConcurrentPerKeyQuota(t *testing.T) {
	capture := &captureHandler{}
	h := New(capture, Config{
		First:      1,
		Thereafter: 0,
		Period:     time.Hour,
		Clock:      benchFixedClock{},
		MaxKeys:    64,
	})
	ctx := context.Background()
	const keyCount = 16
	const workers = 24
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := 0; i < keyCount; i++ {
				msg := "key-" + strconv.Itoa((i+worker)%keyCount)
				if err := h.Handle(ctx, rec(slog.LevelInfo, msg)); err != nil {
					return
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	if got := capture.count(); got != keyCount {
		t.Fatalf("forwarded = %d, want exactly one per key (%d)", got, keyCount)
	}
	entries := h.(*handler).state.entries
	if len(entries) != keyCount {
		t.Fatalf("entries = %d, want %d", len(entries), keyCount)
	}
}

func BenchmarkSampleHandleSteadyState(b *testing.B) {
	h := New(noopHandler{}, Config{
		First:      1,
		Thereafter: math.MaxInt / 2,
		Period:     time.Hour,
		Clock:      benchFixedClock{},
	})
	ctx := context.Background()
	r := rec(slog.LevelInfo, "steady-state-message")
	if err := h.Handle(ctx, r); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.Handle(ctx, r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSampleHandleParallelShards(b *testing.B) {
	const keyCount = 64
	h := New(noopHandler{}, Config{
		First:      1,
		Thereafter: math.MaxInt / 2,
		Period:     time.Hour,
		Clock:      benchFixedClock{},
		MaxKeys:    128,
	})
	ctx := context.Background()
	records := make([]slog.Record, keyCount)
	for i := range records {
		records[i] = rec(slog.LevelInfo, "worker-"+strconv.Itoa(i))
		if err := h.Handle(ctx, records[i]); err != nil {
			b.Fatal(err)
		}
	}
	var nextID atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := int(nextID.Add(1)-1) % keyCount
		for pb.Next() {
			id++
			if id == keyCount {
				id = 0
			}
			if err := h.Handle(ctx, records[id]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
