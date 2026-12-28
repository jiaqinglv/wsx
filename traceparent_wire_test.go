package ws

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type traceObserved struct {
	client  *Client
	traceID string
	spanID  string
	flags   byte
	snap    ClientSnapshot
}

const (
	testTraceparentA = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	testTraceID      = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpanID       = "00f067aa0ba902b7"
)

func newTraceWireServer(onConnect func(*Client)) *Server {
	srv := covManualServer()
	srv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv.CheckOrigin = func(*http.Request) bool { return true }
	srv.OnConnect = func(_ *http.Request, c *Client) error {
		if onConnect != nil {
			onConnect(c)
		}
		return nil
	}
	return srv
}

func waitTraceObserved(t *testing.T, ch <-chan traceObserved) traceObserved {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnConnect")
		return traceObserved{}
	}
}

func assertZeroTrace(t *testing.T, got traceObserved, name string) {
	t.Helper()
	if got.traceID != "" || got.spanID != "" || got.flags != 0 {
		t.Fatalf("%s: OnConnect trace = (%q,%q,%d), want zero", name, got.traceID, got.spanID, got.flags)
	}
	if got.snap.TraceID != "" || got.snap.SpanID != "" || got.snap.TraceFlags != 0 {
		t.Fatalf("%s: snapshot trace = (%q,%q,%d), want zero", name, got.snap.TraceID, got.snap.SpanID, got.snap.TraceFlags)
	}
	if got.client.TraceID() != "" || got.client.SpanID() != "" || got.client.TraceFlags() != 0 {
		t.Fatalf("%s: stored client trace = (%q,%q,%d), want zero", name, got.client.TraceID(), got.client.SpanID(), got.client.TraceFlags())
	}
}

func dialTraceWebSocket(t *testing.T, wsURL string, headers http.Header) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	conn, resp, err := dialer.Dial(wsURL, headers)
	if err != nil {
		t.Fatalf("dial %s: %v", wsURL, err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	return conn
}

func checkObservedTrace(t *testing.T, got traceObserved, wantTraceID, wantSpanID string, wantFlags byte) {
	t.Helper()
	if got.traceID != wantTraceID || got.spanID != wantSpanID || got.flags != wantFlags {
		t.Fatalf("OnConnect trace = (%q,%q,%d), want (%q,%q,%d)", got.traceID, got.spanID, got.flags, wantTraceID, wantSpanID, wantFlags)
	}
	if got.snap.TraceID != wantTraceID || got.snap.SpanID != wantSpanID || got.snap.TraceFlags != wantFlags {
		t.Fatalf("snapshot trace = (%q,%q,%d), want (%q,%q,%d)", got.snap.TraceID, got.snap.SpanID, got.snap.TraceFlags, wantTraceID, wantSpanID, wantFlags)
	}
	if got.client.TraceID() != wantTraceID || got.client.SpanID() != wantSpanID || got.client.TraceFlags() != wantFlags {
		t.Fatalf("client accessor trace = (%q,%q,%d), want (%q,%q,%d)", got.client.TraceID(), got.client.SpanID(), got.client.TraceFlags(), wantTraceID, wantSpanID, wantFlags)
	}
}

func TestTraceparentUpgradeHTTPAndServeHTTP(t *testing.T) {
	ch := make(chan traceObserved, 4)
	srv := newTraceWireServer(func(c *Client) {
		ch <- traceObserved{client: c, traceID: c.TraceID(), spanID: c.SpanID(), flags: c.TraceFlags(), snap: c.Snapshot()}
	})

	// UpgradeHTTP path.
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn := dialTraceWebSocket(t, wsURL, http.Header{"Traceparent": {testTraceparentA}})
	got := waitTraceObserved(t, ch)
	checkObservedTrace(t, got, testTraceID, testSpanID, 0x01)
	_ = conn.Close()
	ts.Close()

	// ServeHTTP path with different flags.
	const serveTraceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-09"
	ch2 := make(chan traceObserved, 1)
	srv2 := newTraceWireServer(func(c *Client) {
		ch2 <- traceObserved{client: c, traceID: c.TraceID(), spanID: c.SpanID(), flags: c.TraceFlags(), snap: c.Snapshot()}
	})
	ts2 := httptest.NewServer(srv2)
	wsURL2 := "ws" + strings.TrimPrefix(ts2.URL, "http") + "/"
	conn2 := dialTraceWebSocket(t, wsURL2, http.Header{"Traceparent": {serveTraceparent}})
	got2 := waitTraceObserved(t, ch2)
	checkObservedTrace(t, got2, "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331", 0x09)
	_ = conn2.Close()
	ts2.Close()
}

func TestTraceparentServeHTTPHandler(t *testing.T) {
	ch := make(chan traceObserved, 1)
	srv := newTraceWireServer(func(c *Client) {
		ch <- traceObserved{client: c, traceID: c.TraceID(), spanID: c.SpanID(), flags: c.TraceFlags(), snap: c.Snapshot()}
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/"
	conn := dialTraceWebSocket(t, wsURL, http.Header{"Traceparent": {testTraceparentA}})
	defer conn.Close()
	got := waitTraceObserved(t, ch)
	checkObservedTrace(t, got, testTraceID, testSpanID, 0x01)
}

func TestTraceparentInvalidOrMissingIgnored(t *testing.T) {
	cases := []struct {
		name    string
		headers http.Header
	}{
		{name: "missing", headers: nil},
		{name: "invalid format", headers: http.Header{"Traceparent": {"garbage"}}},
		{name: "all zero trace id", headers: http.Header{"Traceparent": {"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}}},
		{name: "all zero parent id", headers: http.Header{"Traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"}}},
		{name: "uppercase hex", headers: http.Header{"Traceparent": {"00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01"}}},
		{name: "unsupported version", headers: http.Header{"Traceparent": {"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}},
	}

	ch := make(chan traceObserved, len(cases))
	srv := newTraceWireServer(func(c *Client) {
		ch <- traceObserved{client: c, traceID: c.TraceID(), spanID: c.SpanID(), flags: c.TraceFlags(), snap: c.Snapshot()}
	})
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

	for _, tc := range cases {
		conn := dialTraceWebSocket(t, wsURL, tc.headers)
		got := waitTraceObserved(t, ch)
		assertZeroTrace(t, got, tc.name)
		_ = conn.Close()
	}
}

func TestTraceAccessorsNilAndDirectClient(t *testing.T) {
	var nilClient *Client
	if nilClient.TraceID() != "" || nilClient.SpanID() != "" || nilClient.TraceFlags() != 0 {
		t.Fatalf("nil Client trace accessors not zero")
	}
	nilSnap := nilClient.Snapshot()
	if nilSnap.TraceID != "" || nilSnap.SpanID != "" || nilSnap.TraceFlags != 0 {
		t.Fatalf("nil Client snapshot trace not zero: %+v", nilSnap)
	}

	direct := NewWebSocketClient(101, "direct", "/", PC_WEB, nil, nil)
	if direct.TraceID() != "" || direct.SpanID() != "" || direct.TraceFlags() != 0 {
		t.Fatalf("direct Client trace = (%q,%q,%d), want zero", direct.TraceID(), direct.SpanID(), direct.TraceFlags())
	}
	snap := direct.Snapshot()
	if snap.TraceID != "" || snap.SpanID != "" || snap.TraceFlags != 0 {
		t.Fatalf("direct Client snapshot trace not zero: %+v", snap)
	}
}
