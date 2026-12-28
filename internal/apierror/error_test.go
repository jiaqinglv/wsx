package apierror

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type testWebErr struct {
	typ  int32
	info string
}

func (e testWebErr) Error() string   { return e.info }
func (e testWebErr) GetType() int32  { return e.typ }
func (e testWebErr) GetInfo() string { return e.info }

type testCatErr struct{ testWebErr }

type authWrap struct{ msg string }

func (w authWrap) Error() string      { return w.msg }
func (authWrap) Is(target error) bool { return target == ErrNotAuthenticated }

func (e testCatErr) GetCategory() ErrorCategory { return ErrorCategoryEvent }

func TestErrorType(t *testing.T) {
	var nilErr *Error
	if nilErr.Error() != "<nil>" || nilErr.Unwrap() != nil || nilErr.GetType() != 0 || nilErr.GetInfo() != "" {
		t.Fatal("nil *Error methods mismatch")
	}
	cause := errors.New("cause")
	if got := NewError(ErrorCategoryConfig, 7, "msg", cause).Error(); got != "msg: cause" {
		t.Fatalf("Error both = %q", got)
	}
	if got := NewError(ErrorCategoryConfig, 7, "msg", nil).Error(); got != "msg" {
		t.Fatalf("Error msg = %q", got)
	}
	if got := NewError(ErrorCategoryConfig, 7, "", cause).Error(); got != "cause" {
		t.Fatalf("Error cause = %q", got)
	}
	if got := NewError(ErrorCategoryConfig, 7, "", nil).Error(); got == "" {
		t.Fatal("Error empty should format category/code")
	}
	e := NewError(ErrorCategoryMessage, 8, "m", cause)
	if e.Unwrap() != cause || e.GetType() != 8 || e.GetInfo() != "m" {
		t.Fatalf("Error accessors mismatch: %+v", e)
	}
}

func TestEventErrorBranches(t *testing.T) {
	var nilWE *WSEventError
	if nilWE.Error() != "<nil>" || nilWE.GetType() != 0 || nilWE.GetInfo() != "" || nilWE.Unwrap() != nil ||
		nilWE.Is(NewEventError(NULL, "x")) || nilWE.Is(nil) || nilWE.As(new(*Error)) || nilWE.Is(errors.New("x")) {
		t.Fatal("nil WSEventError methods mismatch")
	}
	if NewEventError(DATA_SCHEMA_ERROR, "").Error() != fmt.Sprintf("event error: %d", DATA_SCHEMA_ERROR) {
		t.Fatal("empty event error string mismatch")
	}
	cause := errors.New("cause")
	we := NewEventErrorWithCause(DATA_SCHEMA_ERROR, "", cause)
	if we.Error() != "cause" || we.Unwrap() != cause || we.GetCategory() != ErrorCategoryEvent {
		t.Fatalf("event cause mismatch err=%q unwrap=%v cat=%v", we.Error(), we.Unwrap(), we.GetCategory())
	}
	we2 := NewEventError(DATA_SCHEMA_ERROR, "info")
	if we2.Error() != "info" || we2.GetType() != int32(DATA_SCHEMA_ERROR) || we2.GetInfo() != "info" {
		t.Fatalf("event info mismatch: %+v", we2)
	}
	if !we2.Is(we2) || !we2.Is(NewEventError(DATA_SCHEMA_ERROR, "info")) ||
		we2.Is(NewEventError(DATA_SCHEMA_ERROR, "other")) || !we2.Is(NewEventError(DATA_SCHEMA_ERROR, "")) {
		t.Fatal("event Is branches failed")
	}
	if !we2.Is(cause) && !we.Is(cause) {
		t.Fatal("cause Is should match via unwrap")
	}
	if !we.Is(cause) || we2.Is(cause) {
		t.Fatal("event Is cause forwarding failed")
	}
	var unified *Error
	if !we2.As(&unified) || unified.Category != ErrorCategoryEvent || unified.Code != LegacyEventErrorCodeBase+int32(DATA_SCHEMA_ERROR) {
		t.Fatalf("event As mismatch: %+v", unified)
	}
	if we2.As(new(int)) {
		t.Fatal("event As wrong target should be false")
	}
}

func TestClientErrorBranches(t *testing.T) {
	var nilCE *ClientError
	if nilCE.Error() != "<nil>" || nilCE.GetType() != 0 || nilCE.GetInfo() != "" || nilCE.Unwrap() != nil ||
		nilCE.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "x")) || nilCE.Is(nil) || nilCE.As(new(*Error)) || nilCE.Is(errors.New("x")) {
		t.Fatal("nil ClientError methods mismatch")
	}
	if NewClientError(CLIENT_ERROR_SEND_MESSAGE, "").Error() != fmt.Sprintf("client error: %d", CLIENT_ERROR_SEND_MESSAGE) {
		t.Fatal("empty client error string mismatch")
	}
	cause := errors.New("cause")
	ce := NewClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "", cause)
	if ce.Error() != "cause" || ce.Unwrap() != cause || ce.GetCategory() != ErrorCategoryClient {
		t.Fatalf("client cause mismatch err=%q unwrap=%v cat=%v", ce.Error(), ce.Unwrap(), ce.GetCategory())
	}
	ce2 := NewClientError(CLIENT_ERROR_SEND_MESSAGE, "info")
	if ce2.Error() != "info" || ce2.GetType() != int32(CLIENT_ERROR_SEND_MESSAGE) || ce2.GetInfo() != "info" {
		t.Fatalf("client info mismatch: %+v", ce2)
	}
	if !ce2.Is(ce2) || !ce2.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "info")) ||
		ce2.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "other")) || !ce2.Is(NewClientError(CLIENT_ERROR_SEND_MESSAGE, "")) {
		t.Fatal("client Is branches failed")
	}
	if !ce.Is(cause) || ce2.Is(cause) {
		t.Fatal("client Is cause forwarding failed")
	}
	var unified *Error
	if !ce2.As(&unified) || unified.Category != ErrorCategoryClient || unified.Code != LegacyClientErrorCodeBase+int32(CLIENT_ERROR_SEND_MESSAGE) {
		t.Fatalf("client As mismatch: %+v", unified)
	}
	if ce2.As(new(int)) {
		t.Fatal("client As wrong target should be false")
	}
}

func TestSpaceErrorBranches(t *testing.T) {
	var nilSE *SpaceError
	if nilSE.Error() != "<nil>" || nilSE.GetType() != 0 || nilSE.GetInfo() != "" || nilSE.Unwrap() != nil ||
		nilSE.Is(NewSpaceError(SPACE_ERROR_SEND, "x")) || nilSE.Is(nil) || nilSE.As(new(*Error)) || nilSE.Is(errors.New("x")) {
		t.Fatal("nil SpaceError methods mismatch")
	}
	if NewSpaceError(SPACE_ERROR_SEND, "").Error() != fmt.Sprintf("space error: %d", SPACE_ERROR_SEND) {
		t.Fatal("empty space error string mismatch")
	}
	cause := errors.New("cause")
	se := NewSpaceErrorWithCause(SPACE_ERROR_SEND, "", cause)
	if se.Error() != "cause" || se.Unwrap() != cause || se.GetCategory() != ErrorCategorySpace {
		t.Fatalf("space cause mismatch err=%q unwrap=%v cat=%v", se.Error(), se.Unwrap(), se.GetCategory())
	}
	se2 := NewSpaceError(SPACE_ERROR_SEND, "info")
	if se2.Error() != "info" || se2.GetType() != int32(SPACE_ERROR_SEND) || se2.GetInfo() != "info" {
		t.Fatalf("space info mismatch: %+v", se2)
	}
	if !se2.Is(se2) || !se2.Is(NewSpaceError(SPACE_ERROR_SEND, "info")) ||
		se2.Is(NewSpaceError(SPACE_ERROR_SEND, "other")) || !se2.Is(NewSpaceError(SPACE_ERROR_SEND, "")) {
		t.Fatal("space Is branches failed")
	}
	if !se.Is(cause) || se2.Is(cause) {
		t.Fatal("space Is cause forwarding failed")
	}
	var unified *Error
	if !se2.As(&unified) || unified.Category != ErrorCategorySpace || unified.Code != LegacySpaceErrorCodeBase+int32(SPACE_ERROR_SEND) {
		t.Fatalf("space As mismatch: %+v", unified)
	}
	if se2.As(new(int)) {
		t.Fatal("space As wrong target should be false")
	}
}

func TestBroadcastErrors(t *testing.T) {
	var nilRec *BroadcastRecipientError
	if nilRec.Error() != "<nil>" || nilRec.Unwrap() != nil || nilRec.ClientID() != 0 ||
		nilRec.Category() != BroadcastErrorCategoryOther || nilRec.GetType() != 0 || nilRec.GetInfo() != "" || nilRec.GetCategory() != "" {
		t.Fatal("nil BroadcastRecipientError methods mismatch")
	}
	e := &BroadcastRecipientError{}
	if e.Error() != "" {
		t.Fatal("empty BroadcastRecipientError Error should be empty")
	}
	cases := []struct {
		name string
		err  error
		want BroadcastErrorCategory
	}{
		{"nil", nil, BroadcastErrorCategoryOther},
		{"deleted-sentinel", ErrSpaceDeleted, BroadcastErrorCategoryDeleted},
		{"deleted-text", errors.New("space deleted"), BroadcastErrorCategoryDeleted},
		{"canceled-sentinel", ErrBroadcastCanceled, BroadcastErrorCategoryCanceled},
		{"ctx-canceled", context.Canceled, BroadcastErrorCategoryCanceled},
		{"ctx-deadline", context.DeadlineExceeded, BroadcastErrorCategoryCanceled},
		{"not-auth-text", errors.New("not authenticated"), BroadcastErrorCategoryNotAuthenticated},
		{"not-auth-sentinel-auth-text", authWrap{msg: "auth failure"}, BroadcastErrorCategoryAuth},
		{"not-auth-sentinel-no-text", authWrap{msg: "x"}, BroadcastErrorCategoryNotAuthenticated},
		{"not-auth-sentinel", ErrNotAuthenticated, BroadcastErrorCategoryNotAuthenticated},
		{"auth-text", errors.New("unauthorized"), BroadcastErrorCategoryAuth},
		{"not-connected-sentinel", ErrClientNotConnected, BroadcastErrorCategoryClientNotConnected},
		{"not-connected-text", errors.New("not connected"), BroadcastErrorCategoryClientNotConnected},
		{"closed-sentinel", ErrClientClosed, BroadcastErrorCategoryClientClosed},
		{"closed-text", errors.New("client is closed"), BroadcastErrorCategoryClientClosed},
		{"queue-sentinel", ErrSendQueueFull, BroadcastErrorCategoryQueueFull},
		{"queue-text", errors.New("queue full"), BroadcastErrorCategoryQueueFull},
		{"bytes-sentinel", ErrQueuedBytesExceeded, BroadcastErrorCategoryQueuedBytesExceeded},
		{"bytes-text", errors.New("queued bytes exceeded"), BroadcastErrorCategoryQueuedBytesExceeded},
		{"write-sentinel", ErrWriteDeadlineExceeded, BroadcastErrorCategoryWrite},
		{"write-text", errors.New("write failed"), BroadcastErrorCategoryWrite},
		{"panic", errors.New("panic occurred"), BroadcastErrorCategoryPanic},
		{"internal", errors.New("internal failure"), BroadcastErrorCategoryInternal},
		{"other", errors.New("unknown"), BroadcastErrorCategoryOther},
	}
	for _, tc := range cases {
		if got := ClassifyBroadcastError(tc.err); got != tc.want {
			t.Errorf("%s: class=%q want %q", tc.name, got, tc.want)
		}
	}
	inner := testWebErr{typ: 5, info: "inner"}
	rec := NewBroadcastRecipientError(9, inner)
	if rec.Error() != "inner" || rec.Unwrap() != error(inner) || rec.ClientID() != 9 || rec.Category() != BroadcastErrorCategoryOther || rec.GetType() != 5 || rec.GetInfo() != "inner" || rec.GetCategory() != "" {
		t.Fatalf("recipient delegation mismatch: %+v", rec)
	}
	recCat := NewBroadcastRecipientError(10, testCatErr{inner})
	if recCat.GetCategory() != ErrorCategoryEvent {
		t.Fatalf("recipient category delegation = %q", recCat.GetCategory())
	}
	plainErr := errors.New("plain")
	recPlain := NewBroadcastRecipientError(11, plainErr)
	if recPlain.GetType() != 0 || recPlain.GetInfo() != "plain" || recPlain.GetCategory() != "" || !strings.Contains(recPlain.Error(), "plain") {
		t.Fatalf("recipient plain error mismatch: %+v", recPlain)
	}
	if WrapRecipientError(1, nil) != nil {
		t.Fatal("WrapRecipientError nil should be nil")
	}
	if err := WrapRecipientError(1, ErrSendQueueFull); err == nil {
		t.Fatal("WrapRecipientError nonnil should wrap")
	}
	if !errors.Is(NewBroadcastRecipientError(1, ErrSendQueueFull), ErrSendQueueFull) {
		t.Fatal("BroadcastRecipientError should unwrap to inner sentinel")
	}
}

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
			t.Errorf("%s = %d, want %d (iota order must not change)", tc.name, tc.got, tc.want)
		}
	}
	if CLIENT_ERROR_RED_MESSAGE != 100 || CLIENT_ERROR_SEND_MESSAGE != 101 {
		t.Fatalf("client error constants = %d,%d, want 100,101", CLIENT_ERROR_RED_MESSAGE, CLIENT_ERROR_SEND_MESSAGE)
	}
	if SPACE_ERROR_UNKNOWN != 200 || SPACE_ERROR_JOIN != 201 || SPACE_ERROR_SEND != 202 || SPACE_ERROR_EXIT != 203 {
		t.Fatalf("space error constants = %d,%d,%d,%d, want 200..203",
			SPACE_ERROR_UNKNOWN, SPACE_ERROR_JOIN, SPACE_ERROR_SEND, SPACE_ERROR_EXIT)
	}
	if int32(CONNECT_INFO_ERROR) == int32(CLIENT_ERROR_RED_MESSAGE) ||
		int32(WRITE_MESSAGE_ERROR) == int32(CLIENT_ERROR_RED_MESSAGE) {
		t.Fatal("event/space/client numeric spaces must stay isolated")
	}
	codes := []struct {
		name string
		got  int32
		want int32
	}{
		{"ErrorCodeInvalidArgument", ErrorCodeInvalidArgument, 1},
		{"ErrorCodeNotFound", ErrorCodeNotFound, 2},
		{"ErrorCodeClosed", ErrorCodeClosed, 3},
		{"ErrorCodeConflict", ErrorCodeConflict, 4},
		{"ErrorCodeLimit", ErrorCodeLimit, 5},
		{"ErrorCodeState", ErrorCodeState, 6},
	}
	for _, tc := range codes {
		if tc.got != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, tc.got, tc.want)
		}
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
	classify := []struct {
		name string
		err  error
		want BroadcastErrorCategory
	}{
		{"auth", authWrap{msg: "auth failure"}, BroadcastErrorCategoryUnauthorized},
		{"closed", ErrClientClosed, BroadcastErrorCategoryClosed},
		{"not-connected", ErrClientNotConnected, BroadcastErrorCategoryNotConnected},
		{"write", ErrWriteDeadlineExceeded, BroadcastErrorCategoryWriteError},
		{"deleted", ErrSpaceDeleted, BroadcastErrorCategorySpaceDeleted},
	}
	for _, tc := range classify {
		if got := ClassifyBroadcastError(tc.err); got != tc.want {
			t.Errorf("%s classification = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestLegacyErrorIsAsAndSpaceConflictContract(t *testing.T) {
	cause := errors.New("read failure")
	ce := NewClientErrorWithCause(CLIENT_ERROR_RED_MESSAGE, "read failed", cause)
	if ce.GetType() != 100 || !errors.Is(ce, cause) || !errors.Is(ce, NewClientError(CLIENT_ERROR_RED_MESSAGE, "")) {
		t.Fatalf("client red-message compatibility mismatch: %+v", ce)
	}
	if errors.Is(ce, NewClientError(CLIENT_ERROR_SEND_MESSAGE, "")) {
		t.Fatal("different ClientErrorType must not match")
	}
	var gotClient *ClientError
	if !errors.As(ce, &gotClient) || gotClient.GetType() != 100 || gotClient.GetCategory() != ErrorCategoryClient {
		t.Fatalf("client errors.As mismatch: %+v", gotClient)
	}
	var unified *Error
	if !errors.As(ce, &unified) || unified.Category != ErrorCategoryClient ||
		unified.Code != LegacyClientErrorCodeBase+int32(CLIENT_ERROR_RED_MESSAGE) || !errors.Is(unified, cause) {
		t.Fatalf("client unified errors.As mismatch: %+v", unified)
	}

	ev := NewEventError(CONNECT_INFO_ERROR, "connect info")
	if ev.GetType() != 5 || ev.GetInfo() != "connect info" || !errors.Is(ev, NewEventError(CONNECT_INFO_ERROR, "")) {
		t.Fatalf("connect info compatibility mismatch: %+v", ev)
	}
	unified = nil
	if !errors.As(ev, &unified) || unified.Category != ErrorCategoryEvent ||
		unified.Code != LegacyEventErrorCodeBase+int32(CONNECT_INFO_ERROR) {
		t.Fatalf("connect info unified errors.As mismatch: %+v", unified)
	}

	if ErrSpaceConflict.Error() != "space conflict" {
		t.Fatalf("ErrSpaceConflict text = %q", ErrSpaceConflict.Error())
	}
	if !errors.Is(ErrSpaceConflict, ErrSpaceConflict) || errors.Is(ErrSpaceConflict, ErrSpaceNotFound) ||
		errors.Is(ErrSpaceConflict, ErrSpaceDeleted) {
		t.Fatal("ErrSpaceConflict sentinel identity mismatch")
	}
	se := NewSpaceErrorWithCause(SPACE_ERROR_JOIN, "space already exists", ErrSpaceConflict)
	if !errors.Is(se, ErrSpaceConflict) || errors.Is(se, ErrSpaceNotFound) {
		t.Fatalf("space conflict errors.Is mismatch: %v", se)
	}
	var gotSpace *SpaceError
	if !errors.As(se, &gotSpace) || gotSpace.Type != SPACE_ERROR_JOIN ||
		gotSpace.GetCategory() != ErrorCategorySpace || gotSpace.GetInfo() != "space already exists" {
		t.Fatalf("space conflict errors.As mismatch: %+v", gotSpace)
	}
	unified = nil
	if !errors.As(se, &unified) || unified.Category != ErrorCategorySpace ||
		unified.Code != LegacySpaceErrorCodeBase+int32(SPACE_ERROR_JOIN) || unified.Unwrap() != ErrSpaceConflict ||
		!errors.Is(unified, ErrSpaceConflict) {
		t.Fatalf("space conflict unified errors.As mismatch: %+v", unified)
	}
	if NewSpaceError(SPACE_ERROR_SEND, "other").Is(NewSpaceError(SPACE_ERROR_JOIN, "")) {
		t.Fatal("different SpaceErrorType must not match")
	}
}
