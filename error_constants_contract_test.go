package ws

import (
	"errors"
	"testing"
)

// TestErrorConstantsContract locks public error constant values, category aliases,
// and errors.Is/errors.As semantics for the v1 compatibility surface.
func TestErrorConstantsContract(t *testing.T) {
	events := []struct {
		name string
		got  EventError
		want EventError
	}{
		{"NULL", NULL, 0},
		{"WS_READ_MESSAGE_ERROR", WS_READ_MESSAGE_ERROR, 1},
		{"UNKNOWN_MESSAGE_TYPE", UNKNOWN_MESSAGE_TYPE, 2},
		{"DATA_SCHEMA_ERROR", DATA_SCHEMA_ERROR, 3},
		{"UNSUPPORTED_MESSAGE_TYPE", UNSUPPORTED_MESSAGE_TYPE, 4},
		{"CONNECT_INFO_ERROR", CONNECT_INFO_ERROR, 5},
		{"CLOSE_ERROR", CLOSE_ERROR, 6},
		{"RECOVER_ERROR", RECOVER_ERROR, 7},
		{"PING_ERROR", PING_ERROR, 8},
		{"WRITE_MESSAGE_ERROR", WRITE_MESSAGE_ERROR, 9},
		{"AUTH_ERROR", AUTH_ERROR, 10},
		{"HEARTBEAT_ERROR", HEARTBEAT_ERROR, 11},
		{"CALLBACK_ERROR", CALLBACK_ERROR, 12},
		{"QUEUE_FULL_ERROR", QUEUE_FULL_ERROR, 13},
		{"MESSAGE_TOO_LARGE", MESSAGE_TOO_LARGE, 14},
	}
	for _, tc := range events {
		if tc.got != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, tc.got, tc.want)
		}
	}
	if CLIENT_ERROR_RED_MESSAGE != 100 || CLIENT_ERROR_SEND_MESSAGE != 101 {
		t.Fatalf("client constants = %d,%d, want 100,101", CLIENT_ERROR_RED_MESSAGE, CLIENT_ERROR_SEND_MESSAGE)
	}
	if SPACE_ERROR_UNKNOWN != 200 || SPACE_ERROR_JOIN != 201 ||
		SPACE_ERROR_SEND != 202 || SPACE_ERROR_EXIT != 203 {
		t.Fatalf("space constants = %d,%d,%d,%d, want 200..203",
			SPACE_ERROR_UNKNOWN, SPACE_ERROR_JOIN, SPACE_ERROR_SEND, SPACE_ERROR_EXIT)
	}
	if ErrorCodeInvalidArgument != 1 || ErrorCodeNotFound != 2 ||
		ErrorCodeClosed != 3 || ErrorCodeConflict != 4 || ErrorCodeLimit != 5 || ErrorCodeState != 6 {
		t.Fatalf("error codes drifted: %d,%d,%d,%d,%d,%d",
			ErrorCodeInvalidArgument, ErrorCodeNotFound, ErrorCodeClosed,
			ErrorCodeConflict, ErrorCodeLimit, ErrorCodeState)
	}
	if ErrorCodeClosed == ErrorCodeConflict || ErrorCodeConflict == ErrorCodeLimit {
		t.Fatal("closed/conflict/limit codes must stay distinct")
	}

	aliases := []struct {
		name      string
		alias     BroadcastErrorCategory
		canonical BroadcastErrorCategory
		want      string
	}{
		{"Unauthorized", BroadcastErrorCategoryUnauthorized, BroadcastErrorCategoryAuth, "auth"},
		{"Closed", BroadcastErrorCategoryClosed, BroadcastErrorCategoryClientClosed, "client_closed"},
		{"NotConnected", BroadcastErrorCategoryNotConnected, BroadcastErrorCategoryClientNotConnected, "client_not_connected"},
		{"WriteError", BroadcastErrorCategoryWriteError, BroadcastErrorCategoryWrite, "write"},
		{"SpaceDeleted", BroadcastErrorCategorySpaceDeleted, BroadcastErrorCategoryDeleted, "deleted"},
	}
	for _, tc := range aliases {
		if tc.alias != tc.canonical || string(tc.canonical) != tc.want {
			t.Errorf("%s alias=%q canonical=%q want=%q", tc.name, tc.alias, tc.canonical, tc.want)
		}
	}
	classified := []struct {
		name string
		err  error
		want BroadcastErrorCategory
	}{
		{"auth", errors.New("unauthorized"), BroadcastErrorCategoryUnauthorized},
		{"closed", ErrClientClosed, BroadcastErrorCategoryClosed},
		{"not-connected", ErrClientNotConnected, BroadcastErrorCategoryNotConnected},
		{"write", errors.New("write failed"), BroadcastErrorCategoryWriteError},
		{"deleted", ErrSpaceDeleted, BroadcastErrorCategorySpaceDeleted},
	}
	for _, tc := range classified {
		rec := NewBroadcastRecipientError(7, tc.err)
		if rec.Category() != tc.want {
			t.Errorf("%s recipient category = %q, want %q", tc.name, rec.Category(), tc.want)
		}
		if !errors.Is(rec, tc.err) {
			t.Errorf("%s recipient should unwrap to original error", tc.name)
		}
	}
}

// TestLegacyErrorIsAsAndSpaceConflictContract locks v1 errors.Is/As behavior for
// deprecated/placeholder constants and the production ErrSpaceConflict sentinel.
func TestLegacyErrorIsAsAndSpaceConflictContract(t *testing.T) {
	ce := NewClientError(CLIENT_ERROR_RED_MESSAGE, "read failed")
	if ce.GetType() != 100 || ce.GetInfo() != "read failed" || ce.GetCategory() != ErrorCategoryClient {
		t.Fatalf("client error mismatch: %+v", ce)
	}
	if !errors.Is(ce, NewClientError(CLIENT_ERROR_RED_MESSAGE, "")) ||
		errors.Is(ce, NewClientError(CLIENT_ERROR_SEND_MESSAGE, "")) {
		t.Fatal("client error type matching drifted")
	}
	var unified *Error
	if !errors.As(ce, &unified) || unified.Category != ErrorCategoryClient ||
		unified.Code != LegacyClientErrorCodeBase+int32(CLIENT_ERROR_RED_MESSAGE) {
		t.Fatalf("client unified errors.As mismatch: %+v", unified)
	}

	ev := NewEventError(CONNECT_INFO_ERROR, "connect info")
	if ev.GetType() != 5 || !errors.Is(ev, NewEventError(CONNECT_INFO_ERROR, "")) ||
		errors.Is(ev, NewEventError(CLOSE_ERROR, "")) {
		t.Fatalf("CONNECT_INFO_ERROR compatibility mismatch: %+v", ev)
	}
	unified = nil
	if !errors.As(ev, &unified) || unified.Category != ErrorCategoryEvent ||
		unified.Code != LegacyEventErrorCodeBase+int32(CONNECT_INFO_ERROR) {
		t.Fatalf("event unified errors.As mismatch: %+v", unified)
	}

	codeErr := NewError(ErrorCategorySpace, ErrorCodeConflict, "space conflict", ErrSpaceConflict)
	if codeErr.Code != 4 || !errors.Is(codeErr, ErrSpaceConflict) || codeErr.Error() != "space conflict: space conflict" {
		t.Fatalf("ErrorCodeConflict semantics mismatch: %+v", codeErr)
	}

	se := newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space already exists", ErrSpaceConflict)
	if !errors.Is(se, ErrSpaceConflict) || errors.Is(se, ErrSpaceNotFound) {
		t.Fatalf("ErrSpaceConflict errors.Is mismatch: %v", se)
	}
	var gotSpace *SpaceError
	if !errors.As(se, &gotSpace) || gotSpace.Type != SPACE_ERROR_JOIN ||
		gotSpace.GetCategory() != ErrorCategorySpace || gotSpace.GetInfo() != "space already exists" {
		t.Fatalf("ErrSpaceConflict errors.As mismatch: %+v", gotSpace)
	}
	unified = nil
	if !errors.As(se, &unified) || unified.Category != ErrorCategorySpace ||
		unified.Code != LegacySpaceErrorCodeBase+int32(SPACE_ERROR_JOIN) ||
		unified.Unwrap() != ErrSpaceConflict || !errors.Is(unified, ErrSpaceConflict) {
		t.Fatalf("space conflict unified errors.As mismatch: %+v", unified)
	}
	if se.As(new(int)) {
		t.Fatal("unexpected As conversion result")
	}
}
