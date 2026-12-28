package prometheus

import (
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestHistogramConcurrentSnapshotInvariants(t *testing.T) {
	h, err := NewHistogram("snap", "Snapshot invariants.", []float64{1, 2, 4})
	if err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	const workers = 4
	const iterations = 5000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				h.Observe(1)
			}
		}()
	}
	done := make(chan struct{})
	var exportErr error
	var mu sync.Mutex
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
			if err := checkHistogramSnapshot(text); err != nil {
				mu.Lock()
				if exportErr == nil {
					exportErr = err
				}
				mu.Unlock()
				return
			}
		}
	}()
	wg.Wait()
	close(done)
	exporter.Wait()
	if exportErr != nil {
		t.Fatalf("inconsistent snapshot: %v", exportErr)
	}
}

func checkHistogramSnapshot(text string) error {
	var prev uint64
	var inf, count uint64
	var sum float64
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		if !strings.HasPrefix(line, "snap_") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		name, value := fields[0], fields[1]
		switch {
		case strings.HasPrefix(name, "snap_bucket"):
			v, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return err
			}
			if strings.Contains(name, `le="+Inf"`) {
				inf = v
				if v < prev {
					return &snapshotError{"+Inf bucket smaller than cumulative finite bucket"}
				}
			} else {
				if v < prev {
					return &snapshotError{"bucket counts not cumulative"}
				}
				prev = v
			}
		case name == "snap_count":
			v, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return err
			}
			count = v
		case name == "snap_sum":
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return err
			}
			sum = v
		}
	}
	if prev > inf {
		return &snapshotError{"finite cumulative bucket exceeds +Inf"}
	}
	if inf != count {
		return &snapshotError{"+Inf bucket differs from _count"}
	}
	if sum != float64(count) {
		return &snapshotError{"_sum differs from observations of 1"}
	}
	return nil
}

type snapshotError struct{ msg string }

func (e *snapshotError) Error() string { return e.msg }
