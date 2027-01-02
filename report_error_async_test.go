package ws

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestClientErrorReportAsyncServerQueueOrderAndDrain(t *testing.T) {
	srv := covManualServer()
	cfg := covValidConfig()
	cfg.StopNotifyMode = "sync"
	cfg.ClientErrorReportMode = "async"
	cfg.StopNotifyWorkers = 1
	cfg.StopNotifyErrorQueueSize = 8
	cfg.StopNotifyTimeoutSeconds = 1
	srv.config = cfg
	srv.cfg = nil
	c := covNewClient(9501, nil, srv)

	blockStarted := make(chan struct{})
	blockRelease := make(chan struct{})
	drainStarted := make(chan struct{})
	drainRelease := make(chan struct{})
	var mu sync.Mutex
	var got []string
	c.OnError = func(_ EventError, err error) {
		switch err.Error() {
		case "block":
			close(blockStarted)
			<-blockRelease
		case "drain-block":
			close(drainStarted)
			<-drainRelease
		}
		mu.Lock()
		got = append(got, err.Error())
		mu.Unlock()
	}

	done := make(chan struct{})
	go func() {
		c.reportError(PING_ERROR, errors.New("block"))
		close(done)
	}()
	select {
	case <-blockStarted:
	case <-time.After(time.Second):
		t.Fatal("async OnError did not start")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reportError blocked on slow OnError in async mode")
	}
	enqueueDone := make(chan struct{})
	go func() {
		c.reportError(PING_ERROR, errors.New("second"))
		c.reportError(CLOSE_ERROR, errors.New("critical"))
		close(enqueueDone)
	}()
	select {
	case <-enqueueDone:
	case <-time.After(time.Second):
		t.Fatal("async reportError enqueue blocked")
	}
	close(blockRelease)
	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 3
	}, "async server error queue did not deliver ordered errors")
	mu.Lock()
	if got[0] != "block" || got[1] != "second" || got[2] != "critical" {
		t.Fatalf("async error order = %v, want [block second critical]", got)
	}
	mu.Unlock()

	// Queued async errors are drained by shutdownStopNotifier before it returns.
	c.reportError(PING_ERROR, errors.New("drain-block"))
	select {
	case <-drainStarted:
	case <-time.After(time.Second):
		t.Fatal("drain-block error did not start")
	}
	c.reportError(PING_ERROR, errors.New("drain-after"))
	shutdownDone := make(chan struct{})
	go func() {
		srv.shutdownStopNotifier(time.Now().Add(2 * time.Second))
		close(shutdownDone)
	}()
	close(drainRelease)
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdownStopNotifier did not drain async error queue")
	}
	mu.Lock()
	tail := append([]string(nil), got[3:]...)
	mu.Unlock()
	if len(tail) != 2 || tail[0] != "drain-block" || tail[1] != "drain-after" {
		t.Fatalf("drained errors = %v, want [drain-block drain-after]", tail)
	}

	// Notifier stopped: async report falls back to client queue without blocking.
	lateDone := make(chan struct{})
	go func() {
		c.reportError(PING_ERROR, errors.New("late"))
		close(lateDone)
	}()
	select {
	case <-lateDone:
	case <-time.After(time.Second):
		t.Fatal("async reportError fallback blocked after notifier stop")
	}
	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 6 && got[5] == "late"
	}, "late async error not delivered via client queue fallback")
	c.stopErrorReporter()
}

func TestClientErrorReportAsyncServerNilFallback(t *testing.T) {
	c := covNewClient(9502, nil, nil)
	c.config = &WSConfig{ClientErrorReportMode: "async"}
	started := make(chan struct{})
	release := make(chan struct{})
	delivered := make(chan string, 1)
	c.OnError = func(_ EventError, err error) {
		close(started)
		<-release
		delivered <- err.Error()
	}
	done := make(chan struct{})
	go func() {
		c.reportError(PING_ERROR, errors.New("queued"))
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("async OnError did not start")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reportError blocked without server in async mode")
	}
	close(release)
	select {
	case got := <-delivered:
		if got != "queued" {
			t.Fatalf("delivered = %q, want queued", got)
		}
	case <-time.After(time.Second):
		t.Fatal("fallback client queue did not deliver error")
	}
	c.stopErrorReporter()
}

func TestClientErrorReportStopAsyncFallbackNoWait(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
	})
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, _ := srv.prepareStopNotifier(cfg)
	srv.shutdownStopNotifier(time.Time{})
	<-notify.exitCh

	c := covNewClient(9503, nil, srv)
	done := make(chan struct{})
	delivered := make(chan struct{})
	c.OnError = func(EventError, error) { close(delivered) }
	go func() {
		c.reportError(PING_ERROR, errors.New("late after stop"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reportError blocked on stopped async notifier fallback")
	}
	select {
	case <-delivered:
	case <-time.After(time.Second):
		t.Fatal("stopped notifier fallback did not deliver error")
	}
	c.stopErrorReporter()
}
