package ws

import (
	"errors"
	"testing"
	"time"
)

func TestReportErrorWaitTimeoutConfigAndBehavior(t *testing.T) {
	var nilClient *Client
	if got := nilClient.errorReportWaitTimeout(); got != clientErrorReportWaitTimeout {
		t.Fatalf("nil client wait timeout = %v, want %v", got, clientErrorReportWaitTimeout)
	}
	zero := &Client{}
	if got := zero.errorReportWaitTimeout(); got != clientErrorReportWaitTimeout {
		t.Fatalf("zero client wait timeout = %v, want %v", got, clientErrorReportWaitTimeout)
	}

	srv := covManualServer()
	srv.config = &WSConfig{Addr: "127.0.0.1:0"}
	defaultClient := NewWebSocketClient(9101, "wait-default", "/", PC_WEB, nil, srv)
	if defaultClient.reportErrorWaitTimeout != clientErrorReportWaitTimeout ||
		defaultClient.errorReportWaitTimeout() != 500*time.Millisecond {
		t.Fatalf("default client wait timeout = %v, want 500ms", defaultClient.errorReportWaitTimeout())
	}

	srv.config = &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: 40}
	customClient := NewWebSocketClient(9102, "wait-custom", "/", PC_WEB, nil, srv)
	if customClient.reportErrorWaitTimeout != 40*time.Millisecond ||
		customClient.errorReportWaitTimeout() != 40*time.Millisecond {
		t.Fatalf("custom client wait timeout = %v, want 40ms", customClient.errorReportWaitTimeout())
	}

	started := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	customClient.OnError = func(EventError, error) {
		close(started)
		<-release
		close(exited)
	}
	done := make(chan struct{})
	start := time.Now()
	go func() {
		customClient.reportError(PING_ERROR, errors.New("blocked"))
		close(done)
	}()
	<-started
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reportError did not honor configured wait timeout")
	}
	elapsed := time.Since(start)
	if elapsed < 20*time.Millisecond || elapsed > 400*time.Millisecond {
		t.Fatalf("reportError wait = %v, want custom ~40ms (clearly below default 500ms)", elapsed)
	}
	if customClient.Stats().ReportTimeouts != 1 {
		t.Fatalf("ReportTimeouts = %d, want 1", customClient.Stats().ReportTimeouts)
	}
	close(release)
	<-exited
	customClient.stopErrorReporter()
}

func TestClientErrorReportWaitConfigErrorAliasContract(t *testing.T) {
	if ConfigErrorCodeClientErrorReportWait != 1054 {
		t.Fatalf("ConfigErrorCodeClientErrorReportWait = %d, want 1054", ConfigErrorCodeClientErrorReportWait)
	}
	for _, ms := range []int{-1, 60001} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", ClientErrorReportWaitTimeoutMs: ms}
		err := cfg.Validate()
		var werr *Error
		if err == nil || !errors.Is(err, ErrConfigInvalid) || !errors.As(err, &werr) ||
			werr.Code != ConfigErrorCodeClientErrorReportWait || werr.Category != ErrorCategoryConfig {
			t.Fatalf("client_error_report_wait_timeout_ms=%d err=%+v want code %d", ms, werr, ConfigErrorCodeClientErrorReportWait)
		}
	}
}
