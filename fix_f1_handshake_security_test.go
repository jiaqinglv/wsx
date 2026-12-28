package ws

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
)

func fixF1DiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
}

func fixF1ValidHandshake(req *http.Request) *http.Request {
	req.Method = http.MethodGet
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	return req
}

func TestF1InvalidHandshakeDoesNotReserveOrCallOnHandshake(t *testing.T) {
	var onHandshake, checkOrigin atomic.Int32
	cfg := &WSConfig{Addr: "127.0.0.1:0", MaxConnections: 1}
	srv, err := NewServer(context.Background(), cfg, fixF1DiscardLogger(), func(s *Server) {
		s.CheckOrigin = func(r *http.Request) bool {
			checkOrigin.Add(1)
			return checkSameOrigin(r)
		}
		s.OnHandshake = func(*http.Request, Header) { onHandshake.Add(1) }
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		mod  func(*http.Request)
		want int
	}{
		{"bad-connection", func(r *http.Request) { r.Header.Set("Connection", "keep-alive") }, http.StatusBadRequest},
		{"bad-method", func(r *http.Request) { r.Method = http.MethodPost }, http.StatusMethodNotAllowed},
		{"bad-version", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "12") }, http.StatusBadRequest},
		{"bad-key", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Key", "short") }, http.StatusBadRequest},
		{"cross-origin", func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }, http.StatusForbidden},
		{"null-origin", func(r *http.Request) { r.Header.Set("Origin", "null") }, http.StatusForbidden},
		{"missing-upgrade", func(r *http.Request) { r.Header.Del("Upgrade") }, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := fixF1ValidHandshake(httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil))
			tc.mod(req)
			rec := httptest.NewRecorder()
			srv.UpgradeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("code = %d, want %d", rec.Code, tc.want)
			}
		})
	}
	if onHandshake.Load() != 0 {
		t.Fatalf("OnHandshake called %d times for invalid requests", onHandshake.Load())
	}
	if srv.registry != nil && srv.registry.Pending() != 0 {
		t.Fatalf("invalid requests leaked reservations: pending=%d", srv.registry.Pending())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := srv.inFlight.wait(ctx); err != nil {
		t.Fatalf("invalid requests leaked inFlight: %v", err)
	}
}

func TestF1OnHandshakePanicFailsClosed(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "default"
		if enabled {
			name = "callbackcontrol"
		}
		t.Run(name, func(t *testing.T) {
			cfg := &WSConfig{
				Addr:                   "127.0.0.1:0",
				CallbackControlEnabled: enabled,
				CallbackTimeoutSeconds: 1,
				CallbackMaxConcurrency: 2,
			}
			srv, err := NewServer(context.Background(), cfg, fixF1DiscardLogger(), func(s *Server) {
				s.OnHandshake = func(*http.Request, Header) { panic("auth boom token=secret-panic") }
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
			defer ts.Close()

			conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
			if conn != nil {
				_ = conn.Close()
			}
			if err == nil {
				t.Fatal("panic OnHandshake must not upgrade")
			}
			if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("panic response = %#v, want 503", resp)
			}
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			if enabled {
				st := srv.Stats()
				if st.CallbackActive != 0 || st.CallbackResidual != 0 {
					t.Fatalf("callback stats after panic = %+v", st)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = srv.Stop(ctx)
			cancel()
		})
	}
}

func TestF1OnHandshakeTimeoutDiscardsIsolatedHeaderAndRequest(t *testing.T) {
	srv := &Server{
		cfg: &WSConfig{
			CallbackControlEnabled: true,
			CallbackTimeoutSeconds: 1,
			CallbackMaxConcurrency: 2,
		},
		logger: fixF1DiscardLogger(),
	}
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var cbCtx context.Context
	srv.OnHandshake = func(r *http.Request, h Header) {
		cbCtx = r.Context()
		close(started)
		<-release
		h.Set("X-Late", "leak")
		if tr, ok := FromServerContext(r.Context()); ok {
			SetOperation(r.Context(), "late-op")
			_ = tr
		}
		r.Header.Set("X-Mutated", "leak")
		close(done)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	req.Header.Set("X-Orig", "keep")
	tr := newTransport("ws://example.com/ws", "GET /ws", req.Header.Clone(), nil, req, "/ws")

	errCh := make(chan error, 1)
	go func() { errCh <- srv.invokeOnHandshake(req, tr) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("OnHandshake did not start")
	}
	var invokeErr error
	select {
	case invokeErr = <-errCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnHandshake timeout did not return")
	}
	if invokeErr == nil || !(errors.Is(invokeErr, callbackcontrol.ErrTimeout) || errors.Is(invokeErr, context.DeadlineExceeded)) {
		t.Fatalf("invokeOnHandshake err = %v, want timeout", invokeErr)
	}
	if cbCtx == nil || cbCtx.Err() == nil {
		t.Fatal("timed-out callback context must be canceled")
	}
	if tr.Operation() != "GET /ws" || tr.ReplyHeaderHTTP().Get("X-Late") != "" || req.Header.Get("X-Mutated") != "" {
		t.Fatalf("timed-out callback mutated shared objects: op=%q hdr=%q req=%q",
			tr.Operation(), tr.ReplyHeaderHTTP().Get("X-Late"), req.Header.Get("X-Mutated"))
	}
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("residual callback did not exit")
	}
	if tr.Operation() != "GET /ws" || tr.ReplyHeaderHTTP().Get("X-Late") != "" || req.Header.Get("X-Mutated") != "" {
		t.Fatalf("late callback result merged after timeout: op=%q hdr=%q req=%q",
			tr.Operation(), tr.ReplyHeaderHTTP().Get("X-Late"), req.Header.Get("X-Mutated"))
	}
	waitForCondition(t, 2*time.Second, func() bool {
		st := srv.Stats()
		return st.CallbackResidual == 0 && st.CallbackActive == 0
	}, "timed-out callback did not drain")
}

func TestF1CheckSameOriginStrict(t *testing.T) {
	cases := []struct {
		name   string
		host   string
		origin string
		want   bool
	}{
		{"no-origin", "example.com", "", true},
		{"same-http", "example.com", "http://example.com", true},
		{"same-case", "Example.COM", "HTTP://Example.COM", true},
		{"https-default-port", "example.com", "https://example.com:443", true},
		{"https-explicit-default", "example.com:443", "https://example.com", true},
		{"http-default-port", "example.com:80", "http://example.com", true},
		{"ws-default-port", "example.com:80", "ws://example.com", true},
		{"wss-default-port", "example.com:443", "wss://example.com:443", true},
		{"mismatch-port", "example.com:8080", "http://example.com:8081", false},
		{"nondefault-origin-no-req-port", "example.com", "http://example.com:8080", false},
		{"null-origin", "example.com", "null", false},
		{"null-origin-case", "example.com", "NuLl", false},
		{"empty-host", "", "http://example.com", false},
		{"origin-empty-host", "example.com", "http://", false},
		{"bad-scheme", "example.com", "ftp://example.com", false},
		{"userinfo", "example.com", "http://user@example.com", false},
		{"origin-path", "example.com", "http://example.com/path", false},
		{"origin-query", "example.com", "http://example.com?x=1", false},
		{"host-mismatch-rebinding", "example.com", "http://evil.example.com", false},
		{"invalid-origin", "example.com", "://bad", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "http://placeholder/", nil)
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if got := checkSameOrigin(req); got != tc.want {
				t.Fatalf("checkSameOrigin(host=%q origin=%q) = %v, want %v", tc.host, tc.origin, got, tc.want)
			}
		})
	}
}

func TestF1ReplyHeaderReservedFiltering(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	srv, err := NewServer(context.Background(), cfg, fixF1DiscardLogger(), func(s *Server) {
		s.OnHandshake = func(_ *http.Request, h Header) {
			h.Set("X-Ok", "ok")
			h.Set("Sec-WebSocket-Accept", "evil-accept")
			h.Set("Upgrade", "h2c")
			h.Set("Connection", "close")
			h.Set("Sec-WebSocket-Protocol", "evil-proto")
			h.Set("Sec-WebSocket-Extensions", "permessage-deflate")
			h.Set("Bad Header", "bad")
			h.Set("X-Ctl", "a\r\nb")
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	defer resp.Body.Close()
	if got := resp.Header.Get("X-Ok"); got != "ok" {
		t.Fatalf("X-Ok = %q, want ok", got)
	}
	if strings.Contains(resp.Header.Get("Sec-WebSocket-Accept"), "evil") {
		t.Fatalf("reserved Sec-WebSocket-Accept overwritten: %q", resp.Header.Get("Sec-WebSocket-Accept"))
	}
	if got := resp.Header.Get("Upgrade"); !strings.EqualFold(got, "websocket") {
		t.Fatalf("Upgrade = %q, want websocket", got)
	}
	if got := resp.Header.Get("Connection"); strings.Contains(strings.ToLower(got), "close") {
		t.Fatalf("Connection = %q, must not be overridden", got)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got == "evil-proto" {
		t.Fatalf("Sec-WebSocket-Protocol not filtered: %q", got)
	}
	if got := resp.Header.Get("Sec-WebSocket-Extensions"); got != "" {
		t.Fatalf("Sec-WebSocket-Extensions not filtered: %q", got)
	}
	if got := resp.Header.Get("Bad Header"); got != "" {
		t.Fatalf("invalid header name not filtered: %q", got)
	}
	if got := resp.Header.Get("X-Ctl"); strings.ContainsAny(got, "\r\n") {
		t.Fatalf("control chars not filtered: %q", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = srv.Stop(ctx)
	cancel()
}

func TestF1HealthSecurityHeaders(t *testing.T) {
	srv := &Server{state: serverStateRunning}
	rec := httptest.NewRecorder()
	srv.HealthHandler()(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("health code = %d", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if strings.Contains(rec.Body.String(), "token") || strings.Contains(rec.Body.String(), "secret") {
		t.Fatalf("health body leaked sensitive fields: %q", rec.Body.String())
	}
}

func TestF1SafeLogRedactionAndTruncation(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	secretErr := errors.New("connect wss://user:superpass@example.com/api/secretpath?token=querysecret Authorization: Bearer bearer-secret-123")
	safeLogError(logger, "failed token=msgsecret", "error", secretErr, "raw", "Authorization: Bearer raw-header-secret")
	out := buf.String()
	for _, secret := range []string{"superpass", "secretpath", "querysecret", "bearer-secret-123", "raw-header-secret", "msgsecret"} {
		if strings.Contains(out, secret) {
			t.Fatalf("log leaked %q: %q", secret, out)
		}
	}
	if !strings.Contains(out, "REDACTED") {
		t.Fatalf("log missing redaction marker: %q", out)
	}

	buf.Reset()
	longErr := errors.New(strings.Repeat("x", 5000) + " token=tailsecret")
	safeLogError(logger, "long error", "error", longErr)
	if strings.Contains(buf.String(), "tailsecret") {
		t.Fatalf("truncated log leaked tail secret: %q", buf.String())
	}
	if len(buf.String()) > 4096 {
		t.Fatalf("long error log not truncated/bounded, len=%d", len(buf.String()))
	}

	buf.Reset()
	safeLogPanic(logger, "Server.OnHandshake", "Bearer panic-secret-token", []byte("line1\nline2 token=stacksecret\n"+strings.Repeat("frame\n", 200)))
	out = buf.String()
	for _, secret := range []string{"panic-secret-token", "stacksecret"} {
		if strings.Contains(out, secret) {
			t.Fatalf("panic log leaked %q: %q", secret, out)
		}
	}
	if len(out) > 8192 {
		t.Fatalf("panic log stack not bounded, len=%d", len(out))
	}

	if err := panicToError(errors.New("token=panicerrsecret")); err == nil || strings.Contains(err.Error(), "panicerrsecret") {
		t.Fatalf("panicToError not redacted: %v", err)
	}
}
