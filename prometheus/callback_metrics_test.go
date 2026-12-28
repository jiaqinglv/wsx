package prometheus

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/jiaqinglv/wsx"
)

func TestCallbackMetricsOptIn(t *testing.T) {
	stats := ws.ServerStats{
		CallbackActive:   3,
		CallbackResidual: 4,
		CallbackTimeouts: 5,
		CallbackAcquired: 6,
		CallbackRejected: 7,
	}

	defaultText := MetricsText(stats)
	rec := httptest.NewRecorder()
	Handler(fakeSource{stats: stats}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Body.String() != defaultText {
		t.Fatal("Handler output differs from MetricsText")
	}
	for _, forbidden := range []string{
		"ws_server_callback_active",
		"ws_server_callback_residual",
		"ws_server_callback_timeouts_total",
		"ws_server_callback_acquired_total",
		"ws_server_callback_rejected_total",
	} {
		if strings.Contains(defaultText, forbidden) {
			t.Fatalf("default output must not contain %q:\n%s", forbidden, defaultText)
		}
	}

	text := CallbackMetricsText(stats)
	values, types := parseMetrics(t, text)
	want := map[string]string{
		"ws_server_callback_active":         "3",
		"ws_server_callback_residual":       "4",
		"ws_server_callback_timeouts_total": "5",
		"ws_server_callback_acquired_total": "6",
		"ws_server_callback_rejected_total": "7",
	}
	if len(values) != len(want) {
		t.Fatalf("got %d metrics, want %d:\n%s", len(values), len(want), text)
	}
	for name, w := range want {
		if got := values[name]; got != w {
			t.Errorf("%s = %q, want %q", name, got, w)
		}
	}
	if types["ws_server_callback_active"] != "gauge" ||
		types["ws_server_callback_residual"] != "gauge" ||
		types["ws_server_callback_timeouts_total"] != "counter" ||
		types["ws_server_callback_acquired_total"] != "counter" ||
		types["ws_server_callback_rejected_total"] != "counter" {
		t.Errorf("unexpected metric types: %v", types)
	}

	if a, b := CallbackMetricsText(stats), CallbackMetricsText(stats); a != b {
		t.Fatal("CallbackMetricsText output is not deterministic")
	}
	var buf bytes.Buffer
	if err := WriteCallbackMetrics(&buf, stats); err != nil {
		t.Fatalf("WriteCallbackMetrics error: %v", err)
	}
	if buf.String() != text {
		t.Fatal("WriteCallbackMetrics differs from CallbackMetricsText")
	}
}

func TestCallbackMetricsZeroStats(t *testing.T) {
	text := CallbackMetricsText(ws.ServerStats{})
	values, _ := parseMetrics(t, text)
	if len(values) != len(callbackMetrics) {
		t.Fatalf("got %d metrics, want %d", len(values), len(callbackMetrics))
	}
	for name, v := range values {
		if v != "0" {
			t.Errorf("%s = %q, want 0", name, v)
		}
	}
}

func TestWriteCallbackMetricsWriterErrors(t *testing.T) {
	sentinel := errors.New("callback write failed")
	if err := WriteCallbackMetrics(errWriter{err: sentinel}, ws.ServerStats{}); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	if err := WriteCallbackMetrics(shortWriter{}, ws.ServerStats{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write err = %v, want io.ErrShortWrite", err)
	}
}

func TestCallbackMetricsConcurrentWriteAndHandler(t *testing.T) {
	stats := ws.ServerStats{
		Clients:          1,
		CallbackActive:   2,
		CallbackResidual: 3,
		CallbackTimeouts: 4,
		CallbackAcquired: 5,
		CallbackRejected: 6,
	}
	src := fakeSource{stats: stats}
	wantCallback := CallbackMetricsText(stats)
	wantDefault := MetricsText(stats)

	const workers = 8
	const iterations = 100
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				var buf bytes.Buffer
				if err := WriteCallbackMetrics(&buf, stats); err != nil {
					errCh <- err
					return
				} else if buf.String() != wantCallback {
					errCh <- errors.New("WriteCallbackMetrics text mismatch")
					return
				}
				if CallbackMetricsText(stats) != wantCallback {
					errCh <- errors.New("callback text mismatch")
					return
				}
				if id%2 == 0 {
					rec := httptest.NewRecorder()
					Handler(src).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
					if rec.Body.String() != wantDefault {
						errCh <- errors.New("handler output changed")
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent callback metrics error: %v", err)
		}
	}
}
