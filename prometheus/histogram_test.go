package prometheus

import (
	"bytes"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestNewHistogramValidation(t *testing.T) {
	for _, name := range []string{"", "1abc", "bad-name", "bad name", "a.b"} {
		if _, err := NewHistogram(name, "help", nil); err == nil {
			t.Errorf("NewHistogram(%q) accepted invalid name", name)
		}
	}
	if _, err := NewHistogram("valid_name:1", "help", []float64{1}); err != nil {
		t.Fatalf("valid name rejected: %v", err)
	}
	for _, bounds := range [][]float64{
		{math.NaN()},
		{math.Inf(1)},
		{math.Inf(-1)},
		{1, 1},
		{0.5, 1, 0.5},
	} {
		if _, err := NewHistogram("h", "help", bounds); err == nil {
			t.Errorf("NewHistogram accepted invalid bounds %v", bounds)
		}
	}
}

func TestHistogramBoundsCopiedAndSorted(t *testing.T) {
	in := []float64{2, 1}
	h, err := NewHistogram("h", "help", in)
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	in[0] = 99
	in[1] = 99
	h.Observe(1.5)
	text := h.Text()
	for _, line := range []string{
		`h_bucket{le="1"} 0`,
		`h_bucket{le="2"} 1`,
		`h_bucket{le="+Inf"} 1`,
		`h_sum 1.5`,
		`h_count 1`,
	} {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, text)
		}
	}
}

func TestHistogramTextContractAndBoundaries(t *testing.T) {
	h, err := NewHistogram("test_hist", "Test histogram.", []float64{1, 2, 4})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	for _, v := range []float64{-1, 0, 1, 1.5, 2, 3, 4, 5} {
		h.Observe(v)
	}
	want := "# HELP test_hist Test histogram.\n" +
		"# TYPE test_hist histogram\n" +
		"test_hist_bucket{le=\"1\"} 3\n" +
		"test_hist_bucket{le=\"2\"} 5\n" +
		"test_hist_bucket{le=\"4\"} 7\n" +
		"test_hist_bucket{le=\"+Inf\"} 8\n" +
		"test_hist_sum 15.5\n" +
		"test_hist_count 8\n"
	if got := h.Text(); got != want {
		t.Fatalf("Text mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
	if got := h.Text(); got != want {
		t.Fatal("Text is not deterministic")
	}
	var buf bytes.Buffer
	if err := h.WriteText(&buf); err != nil {
		t.Fatalf("WriteText error: %v", err)
	}
	if buf.String() != want {
		t.Fatal("WriteText differs from Text")
	}
}

func TestHistogramDecimalBoundsAndEmptyBuckets(t *testing.T) {
	dec, err := NewHistogram("lat", "Latency.", []float64{0.5, 1.25})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	dec.Observe(0.25)
	dec.Observe(0.5)
	dec.Observe(1.25)
	dec.Observe(2)
	want := "# HELP lat Latency.\n" +
		"# TYPE lat histogram\n" +
		"lat_bucket{le=\"0.5\"} 2\n" +
		"lat_bucket{le=\"1.25\"} 3\n" +
		"lat_bucket{le=\"+Inf\"} 4\n" +
		"lat_sum 4\n" +
		"lat_count 4\n"
	if got := dec.Text(); got != want {
		t.Fatalf("decimal Text mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}

	empty, err := NewHistogram("empty", "No finite buckets.", nil)
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	empty.Observe(-5)
	empty.Observe(5)
	wantEmpty := "# HELP empty No finite buckets.\n" +
		"# TYPE empty histogram\n" +
		"empty_bucket{le=\"+Inf\"} 2\n" +
		"empty_sum 0\n" +
		"empty_count 2\n"
	if got := empty.Text(); got != wantEmpty {
		t.Fatalf("empty Text mismatch:\ngot:\n%s\nwant:\n%s", got, wantEmpty)
	}
}

func TestHistogramNanInfAndOverflow(t *testing.T) {
	h, err := NewHistogram("nan", "NaN ignored.", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	h.Observe(math.NaN())
	if got := h.Text(); !strings.Contains(got, "nan_count 0\n") || !strings.Contains(got, "nan_sum 0\n") {
		t.Fatalf("NaN observation changed state:\n%s", got)
	}

	pos, err := NewHistogram("pos", "Positive Inf.", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	pos.Observe(math.Inf(1))
	if got := pos.Text(); !strings.Contains(got, "pos_bucket{le=\"1\"} 0\n") ||
		!strings.Contains(got, "pos_bucket{le=\"+Inf\"} 1\n") ||
		!strings.Contains(got, "pos_sum +Inf\n") ||
		!strings.Contains(got, "pos_count 1\n") {
		t.Fatalf("+Inf observation mismatch:\n%s", got)
	}

	neg, err := NewHistogram("neg", "Negative Inf.", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	neg.Observe(math.Inf(-1))
	if got := neg.Text(); !strings.Contains(got, "neg_bucket{le=\"1\"} 1\n") ||
		!strings.Contains(got, "neg_bucket{le=\"+Inf\"} 1\n") ||
		!strings.Contains(got, "neg_sum -Inf\n") ||
		!strings.Contains(got, "neg_count 1\n") {
		t.Fatalf("-Inf observation mismatch:\n%s", got)
	}

	overflow, err := NewHistogram("overflow", "Sum overflow.", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	overflow.Observe(math.MaxFloat64)
	overflow.Observe(math.MaxFloat64)
	if got := overflow.Text(); !strings.Contains(got, "overflow_sum +Inf\n") ||
		!strings.Contains(got, "overflow_count 2\n") ||
		!strings.Contains(got, "overflow_bucket{le=\"+Inf\"} 2\n") {
		t.Fatalf("sum overflow mismatch:\n%s", got)
	}
}

func TestHistogramHelpEscaping(t *testing.T) {
	h, err := NewHistogram("esc", "line1\\line2\nline3", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	wantFirst := "# HELP esc line1\\\\line2\\nline3\n"
	if got := h.Text(); !strings.HasPrefix(got, wantFirst) {
		t.Fatalf("help escaping mismatch:\ngot prefix: %q\nwant: %q", got, wantFirst)
	}
}

func TestHistogramWriteTextErrors(t *testing.T) {
	h, err := NewHistogram("h", "help", []float64{1})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	sentinel := errors.New("boom")
	if err := h.WriteText(errWriter{err: sentinel}); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	if err := h.WriteText(shortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write err = %v, want io.ErrShortWrite", err)
	}
}

func TestHistogramConcurrentObserveAndExport(t *testing.T) {
	h, err := NewHistogram("conc", "Concurrent histogram.", []float64{0.5, 2})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	const (
		workers    = 8
		iterations = 1000
	)
	var observers sync.WaitGroup
	for w := 0; w < workers; w++ {
		observers.Add(1)
		go func() {
			defer observers.Done()
			for i := 0; i < iterations; i++ {
				h.Observe(1)
			}
		}()
	}
	done := make(chan struct{})
	var exporter sync.WaitGroup
	exporter.Add(1)
	go func() {
		defer exporter.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			text := h.Text()
			if !strings.HasSuffix(text, "\n") {
				t.Errorf("concurrent Text missing trailing newline")
				return
			}
			if err := h.WriteText(io.Discard); err != nil {
				t.Errorf("concurrent WriteText: %v", err)
				return
			}
		}
	}()
	observers.Wait()
	close(done)
	exporter.Wait()

	total := uint64(workers * iterations)
	totalStr := strconv.FormatUint(total, 10)
	if got := h.count.Load(); got != total {
		t.Fatalf("count = %d, want %d", got, total)
	}
	if got := h.bucketCounts[0].Load(); got != 0 {
		t.Fatalf("first bucket = %d, want 0", got)
	}
	if got := h.bucketCounts[1].Load(); got != total {
		t.Fatalf("second bucket = %d, want %d", got, total)
	}
	text := h.Text()
	if !strings.Contains(text, "conc_bucket{le=\"0.5\"} 0\n") ||
		!strings.Contains(text, "conc_bucket{le=\"2\"} "+totalStr+"\n") ||
		!strings.Contains(text, "conc_bucket{le=\"+Inf\"} "+totalStr+"\n") ||
		!strings.Contains(text, "conc_sum "+totalStr+"\n") ||
		!strings.Contains(text, "conc_count "+totalStr+"\n") {
		t.Fatalf("concurrent final text mismatch:\n%s", text)
	}
}

func TestHistogramObserveAllocs(t *testing.T) {
	h, err := NewHistogram("alloc", "Allocation check.", []float64{1, 2})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	if allocs := testing.AllocsPerRun(100, func() { h.Observe(1.5) }); allocs != 0 {
		t.Fatalf("Observe allocs = %v, want 0", allocs)
	}
}

func BenchmarkHistogramObserve(b *testing.B) {
	h, err := NewHistogram("bench", "Histogram observe benchmark.", []float64{0.5, 1, 2, 5, 10})
	if err != nil {
		b.Fatalf("NewHistogram error: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Observe(float64(i%20) / 2)
	}
}

func BenchmarkHistogramObserveParallel(b *testing.B) {
	h, err := NewHistogram("bench_parallel", "Histogram parallel observe benchmark.", []float64{0.5, 1, 2, 5, 10})
	if err != nil {
		b.Fatalf("NewHistogram error: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			h.Observe(float64(i%20) / 2)
			i++
		}
	})
}
