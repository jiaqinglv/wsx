package apierror

import (
	"errors"
	"fmt"
	"testing"
)

func TestF2ErrorGetCategory(t *testing.T) {
	var nilErr *Error
	if nilErr.GetCategory() != "" {
		t.Fatalf("nil *Error category=%q", nilErr.GetCategory())
	}
	e := NewError(ErrorCategoryConfig, ConfigErrorCodeMaxMessageSize, "msg", ErrConfigInvalid)
	if e.GetCategory() != ErrorCategoryConfig {
		t.Fatalf("category=%q", e.GetCategory())
	}
	wrapped := fmt.Errorf("outer: %w", e)
	rec := NewBroadcastRecipientError(7, wrapped)
	if rec.GetCategory() != ErrorCategoryConfig {
		t.Fatalf("recipient category=%q", rec.GetCategory())
	}
}

func TestF2ClassifyBroadcastErrorSentinelPrecedence(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want BroadcastErrorCategory
	}{
		{"queue-sentinel-with-auth-text", fmt.Errorf("unauthorized: %w", ErrSendQueueFull), BroadcastErrorCategoryQueueFull},
		{"closed-sentinel-with-write-text", fmt.Errorf("write failed: %w", ErrClientClosed), BroadcastErrorCategoryClientClosed},
		{"deleted-sentinel-with-auth-text", fmt.Errorf("auth error: %w", ErrSpaceDeleted), BroadcastErrorCategoryDeleted},
		{"canceled-sentinel-with-write-text", fmt.Errorf("write: %w", ErrBroadcastCanceled), BroadcastErrorCategoryCanceled},
	}
	for _, tc := range cases {
		if got := ClassifyBroadcastError(tc.err); got != tc.want {
			t.Errorf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
	if errors.Is(fmt.Errorf("write failed: %w", ErrClientClosed), ErrClientClosed) != true {
		t.Fatal("sanity errors.Is failed")
	}
}

func TestConfigErrorCodeClientErrorReportWaitContract(t *testing.T) {
	if ConfigErrorCodeClientErrorReportWait != 1054 {
		t.Fatalf("ConfigErrorCodeClientErrorReportWait = %d, want 1054", ConfigErrorCodeClientErrorReportWait)
	}
	e := NewError(ErrorCategoryConfig, ConfigErrorCodeClientErrorReportWait, "client_error_report_wait_timeout_ms must not be negative", ErrConfigInvalid)
	if e.Code != 1054 || e.Category != ErrorCategoryConfig || !errors.Is(e, ErrConfigInvalid) {
		t.Fatalf("error contract mismatch: %+v", e)
	}
	var got *Error
	if !errors.As(fmt.Errorf("wrap: %w", e), &got) || got.Code != 1054 || got.Category != ErrorCategoryConfig {
		t.Fatalf("errors.As mismatch: %+v", got)
	}
}
