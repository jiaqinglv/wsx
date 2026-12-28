package connect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

const (
	outboundTraceparentA = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	outboundTraceID      = "4bf92f3577b34da6a3ce929d0e0e4736"
	outboundSpanID       = "00f067aa0ba902b7"
	outboundTraceflags   = byte(0x01)

	outboundTraceparentB = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-09"
	outboundTraceIDB     = "0af7651916cd43dd8448eb211c80319c"
	outboundSpanIDB      = "b7ad6b7169203331"
	outboundTraceflagsB  = byte(0x09)
)

func assertTraceparentConfigError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected config error, got nil")
	}
	if !errors.Is(err, ws.ErrConfigInvalid) {
		t.Fatalf("err=%v, want wrap %v", err, ws.ErrConfigInvalid)
	}
	var wsErr *ws.Error
	if !errors.As(err, &wsErr) {
		t.Fatalf("err=%T, want *ws.Error", err)
	}
	if wsErr.Category != ws.ErrorCategoryConfig || wsErr.Code != ws.ErrorCodeInvalidArgument {
		t.Fatalf("ws.Error category=%v code=%v, want config/invalid_argument", wsErr.Category, wsErr.Code)
	}
	if !errors.Is(wsErr, ws.ErrConfigInvalid) {
		t.Fatalf("ws.Error cause=%v, want wrap %v", wsErr.Cause, ws.ErrConfigInvalid)
	}
	if errors.Unwrap(wsErr) != ws.ErrConfigInvalid {
		t.Fatalf("ws.Error unwrap=%v, want %v", errors.Unwrap(wsErr), ws.ErrConfigInvalid)
	}
	if !strings.Contains(err.Error(), "traceparent is invalid") {
		t.Fatalf("err=%v, want traceparent invalid message", err)
	}
}

func assertClientTrace(t *testing.T, c *ClientConnect, wantTraceID, wantSpanID string, wantFlags byte) {
	t.Helper()
	if got := c.TraceID(); got != wantTraceID {
		t.Fatalf("TraceID()=%q, want %q", got, wantTraceID)
	}
	if got := c.SpanID(); got != wantSpanID {
		t.Fatalf("SpanID()=%q, want %q", got, wantSpanID)
	}
	if got := c.TraceFlags(); got != wantFlags {
		t.Fatalf("TraceFlags()=%d, want %d", got, wantFlags)
	}
}

func TestTraceparentClientValidation(t *testing.T) {
	invalid := []string{
		"bad",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
	}
	for _, raw := range invalid {
		t.Run("NewWebSocketClientWithContext rejects "+raw, func(t *testing.T) {
			dialed := false
			c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
				ConnectUrl:  "ws://example.invalid/socket",
				Traceparent: raw,
				RequireTLS:  false,
				dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
					dialed = true
					return nil, nil, errors.New("must not dial")
				},
			}, nil)
			if c != nil {
				t.Fatal("client returned for invalid traceparent")
			}
			assertTraceparentConfigError(t, err)
			if dialed {
				t.Fatal("invalid traceparent must be rejected before dial")
			}
		})
	}

	t.Run("valid accepted and exposed", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    s.url,
			Traceparent:   outboundTraceparentA,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Logger:        newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("valid traceparent rejected: %v", err)
		}
		defer c.Close()
		header := s.waitHeader(t)
		if got := header.Get("Traceparent"); got != outboundTraceparentA {
			t.Fatalf("server Traceparent=%q, want %q", got, outboundTraceparentA)
		}
		assertClientTrace(t, c, outboundTraceID, outboundSpanID, outboundTraceflags)
	})

	t.Run("NewReconnectClient rejects", func(t *testing.T) {
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:  "ws://example.invalid/socket",
				Traceparent: "not-a-traceparent",
			},
		})
		if rc != nil {
			t.Fatal("reconnect client returned for invalid traceparent")
		}
		assertTraceparentConfigError(t, err)
	})

	t.Run("NewReconnectClient accepts and preserves", func(t *testing.T) {
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl:  "ws://example.invalid/socket",
				Traceparent: outboundTraceparentA,
				NoAuth:      true,
			},
		})
		if err != nil {
			t.Fatalf("valid reconnect traceparent rejected: %v", err)
		}
		defer rc.Close()
		if rc.conf.Client.Traceparent != outboundTraceparentA {
			t.Fatalf("normalized Traceparent=%q, want %q", rc.conf.Client.Traceparent, outboundTraceparentA)
		}
	})

	t.Run("NewClientConnect rejects", func(t *testing.T) {
		s := &WebSocketClientServer{}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = s.Stop(context.Background()) }()
		c, err := s.NewClientConnect(&ClientConfig{
			ConnectUrl:  "ws://example.invalid/socket",
			Traceparent: "00-invalid",
		}, nil, nil)
		if c != nil {
			t.Fatal("NewClientConnect returned client for invalid traceparent")
		}
		assertTraceparentConfigError(t, err)
	})
}

func TestTraceparentJSONTag(t *testing.T) {
	raw, err := json.Marshal(ClientConfig{Traceparent: outboundTraceparentA})
	if err != nil {
		t.Fatalf("marshal ClientConfig: %v", err)
	}
	want := `"traceparent":"` + outboundTraceparentA + `"`
	if !strings.Contains(string(raw), want) {
		t.Fatalf("JSON missing %s: %s", want, raw)
	}
	rawDefault, err := json.Marshal(ClientConfig{})
	if err != nil {
		t.Fatalf("marshal default ClientConfig: %v", err)
	}
	if strings.Contains(string(rawDefault), "traceparent") {
		t.Fatalf("default JSON should omit traceparent: %s", rawDefault)
	}
	var decoded ClientConfig
	if err := json.Unmarshal([]byte(`{"traceparent":"`+outboundTraceparentA+`"}`), &decoded); err != nil {
		t.Fatalf("unmarshal ClientConfig: %v", err)
	}
	if decoded.Traceparent != outboundTraceparentA {
		t.Fatalf("decoded Traceparent=%q, want %q", decoded.Traceparent, outboundTraceparentA)
	}
}

func TestTraceparentHeaderPrecedenceAndPreservation(t *testing.T) {
	t.Run("explicit overrides HandshakeHeader", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		userHeader := http.Header{
			"Traceparent": {outboundTraceparentB},
			"traceparent": {"lower-case-old"},
			"X-Custom":    {"keep"},
		}
		conf := &ClientConfig{
			ConnectUrl:      s.url,
			HandshakeHeader: userHeader,
			Traceparent:     outboundTraceparentA,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			Logger:          newBenchLogging(),
		}
		c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer c.Close()
		header := s.waitHeader(t)
		values := header.Values("Traceparent")
		if len(values) != 1 || values[0] != outboundTraceparentA {
			t.Fatalf("server Traceparent values=%v, want [%s]", values, outboundTraceparentA)
		}
		if got := header.Get("X-Custom"); got != "keep" {
			t.Fatalf("X-Custom=%q, want keep", got)
		}
		// 调用方原始头不被修改。
		if got := userHeader.Get("Traceparent"); got != outboundTraceparentB {
			t.Fatalf("caller header Traceparent=%q, want %q", got, outboundTraceparentB)
		}
		assertClientTrace(t, c, outboundTraceID, outboundSpanID, outboundTraceflags)
	})

	t.Run("HandshakeHeader Traceparent preserved when field empty", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		userHeader := http.Header{"Traceparent": {outboundTraceparentB}}
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:      s.url,
			HandshakeHeader: userHeader,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			Logger:          newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer c.Close()
		header := s.waitHeader(t)
		if got := header.Get("Traceparent"); got != outboundTraceparentB {
			t.Fatalf("server Traceparent=%q, want %q", got, outboundTraceparentB)
		}
		if got := userHeader.Get("Traceparent"); got != outboundTraceparentB {
			t.Fatalf("caller header Traceparent=%q, want %q", got, outboundTraceparentB)
		}
		assertClientTrace(t, c, outboundTraceIDB, outboundSpanIDB, outboundTraceflagsB)
	})

	t.Run("invalid HandshakeHeader Traceparent does not break dial", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:      s.url,
			HandshakeHeader: http.Header{"Traceparent": {"invalid-header-value"}, "X-Keep": {"1"}},
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			Logger:          newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("invalid user Traceparent must not break dial: %v", err)
		}
		defer c.Close()
		header := s.waitHeader(t)
		if got := header.Get("Traceparent"); got != "invalid-header-value" {
			t.Fatalf("server Traceparent=%q, want invalid-header-value", got)
		}
		if got := header.Get("X-Keep"); got != "1" {
			t.Fatalf("X-Keep=%q, want 1", got)
		}
		assertClientTrace(t, c, "", "", 0)
	})

	t.Run("absent traceparent empty accessors", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    s.url,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Logger:        newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer c.Close()
		header := s.waitHeader(t)
		if got := header.Get("Traceparent"); got != "" {
			t.Fatalf("server Traceparent=%q, want empty", got)
		}
		assertClientTrace(t, c, "", "", 0)
	})
}

func TestTraceparentAccessorsNilAndZero(t *testing.T) {
	var nilClient *ClientConnect
	assertClientTrace(t, nilClient, "", "", 0)
	assertClientTrace(t, &ClientConnect{}, "", "", 0)

	// 静态构造且带字段的会话也可读取（不可变字段）。
	manual := &ClientConnect{traceID: "tid", spanID: "sid", traceFlags: 0x07}
	assertClientTrace(t, manual, "tid", "sid", 0x07)
}

func TestTraceparentHelpers(t *testing.T) {
	if err := validateTraceparent(nil); err != nil {
		t.Fatalf("validateTraceparent(nil)=%v, want nil", err)
	}
	if err := validateTraceparent(&ClientConfig{}); err != nil {
		t.Fatalf("validateTraceparent(empty)=%v, want nil", err)
	}
	if _, ok := effectiveTraceparent(nil); ok {
		t.Fatal("effectiveTraceparent(nil) should be false")
	}
	if tc, ok := effectiveTraceparent(&ClientConfig{}); ok || tc.TraceIDString() != "00000000000000000000000000000000" {
		t.Fatalf("effectiveTraceparent(empty)=(%v,%v), want zero,false", tc, ok)
	}
	if _, ok := effectiveTraceparent(&ClientConfig{Traceparent: "invalid"}); ok {
		t.Fatal("effectiveTraceparent(invalid explicit) should be false")
	}
	if _, ok := effectiveTraceparent(&ClientConfig{HandshakeHeader: http.Header{"Traceparent": {"invalid"}}}); ok {
		t.Fatal("effectiveTraceparent(invalid header) should be false")
	}
	if got := applyTraceparentHeader(nil, ""); got != nil {
		t.Fatalf("applyTraceparentHeader(nil, empty)=%v, want nil", got)
	}
	header := http.Header{"Traceparent": {"old"}, "X-A": {"1"}}
	got := applyTraceparentHeader(header, outboundTraceparentA)
	if got.Get("Traceparent") != outboundTraceparentA || got.Get("X-A") != "1" {
		t.Fatalf("applyTraceparentHeader result=%v", got)
	}
	if err := validateTraceparent(&ClientConfig{Traceparent: outboundTraceparentA}); err != nil {
		t.Fatalf("validateTraceparent(valid)=%v, want nil", err)
	}
	if _, ok := effectiveTraceparent(&ClientConfig{Traceparent: outboundTraceparentA}); !ok {
		t.Fatal("effectiveTraceparent(valid explicit) should be true")
	}
}

func TestTraceparentReconnectPropagationAndAccessors(t *testing.T) {
	s := newCaptureWSServer(t, false, false)
	reconnected := make(chan struct{}, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      s.url,
			HandshakeHeader: http.Header{"Traceparent": {outboundTraceparentB}},
			Traceparent:     outboundTraceparentA,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			Logger:          newBenchLogging(),
		},
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
		Jitter:     -1,
		OnReconnect: func(attempt int) {
			select {
			case reconnected <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if rc.conf.Client.Traceparent != outboundTraceparentA {
		t.Fatalf("normalized Traceparent=%q, want %q", rc.conf.Client.Traceparent, outboundTraceparentA)
	}
	if err := rc.Start(); err != nil {
		rc.Close()
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()

	firstHeader := s.waitHeader(t)
	if got := firstHeader.Get("Traceparent"); got != outboundTraceparentA {
		t.Fatalf("first handshake Traceparent=%q, want %q", got, outboundTraceparentA)
	}
	first := rc.Current()
	if first == nil {
		t.Fatal("first session not current")
	}
	assertClientTrace(t, first, outboundTraceID, outboundSpanID, outboundTraceflags)

	var readerErr atomic.Value
	var stopReaders atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopReaders.Load() {
				cur := rc.Current()
				if cur == nil {
					continue
				}
				if cur.TraceID() != outboundTraceID || cur.SpanID() != outboundSpanID || cur.TraceFlags() != outboundTraceflags {
					readerErr.Store("accessor mismatch during reconnect")
					return
				}
			}
		}()
	}

	if err := first.Close(); err != nil {
		t.Fatalf("close first session: %v", err)
	}
	secondHeader := s.waitHeader(t)
	if got := secondHeader.Get("Traceparent"); got != outboundTraceparentA {
		t.Fatalf("second handshake Traceparent=%q, want %q", got, outboundTraceparentA)
	}
	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconnected session")
	}
	second := rc.Current()
	if second == nil || second == first {
		t.Fatal("reconnected session is not current")
	}
	assertClientTrace(t, second, outboundTraceID, outboundSpanID, outboundTraceflags)

	stopReaders.Store(true)
	wg.Wait()
	if v := readerErr.Load(); v != nil {
		t.Fatalf("concurrent reader: %v", v)
	}
}

func TestTraceparentAccessorsConcurrent(t *testing.T) {
	s := newCaptureWSServer(t, false, false)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:    s.url,
		Traceparent:   outboundTraceparentA,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	s.waitHeader(t)

	const goroutines = 16
	const iterations = 500
	var wg sync.WaitGroup
	errCh := make(chan string, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if c.TraceID() != outboundTraceID || c.SpanID() != outboundSpanID || c.TraceFlags() != outboundTraceflags {
					select {
					case errCh <- "concurrent accessor mismatch":
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
	_ = c.Close()
}
