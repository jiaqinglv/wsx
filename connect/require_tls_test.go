package connect

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func assertRequireTLSConfigError(t *testing.T, err error) {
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
}

func TestRequireTLSClientValidation(t *testing.T) {
	t.Run("ws rejected", func(t *testing.T) {
		dialed := false
		_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: "ws://example.invalid/socket",
			RequireTLS: true,
			dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
				dialed = true
				return nil, nil, errors.New("must not dial")
			},
		}, nil)
		assertRequireTLSConfigError(t, err)
		if dialed {
			t.Fatal("RequireTLS ws rejection must happen before dial")
		}
	})

	t.Run("non-wss schemes rejected", func(t *testing.T) {
		for _, raw := range []string{"http://example.invalid/socket", ""} {
			_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
				ConnectUrl: raw,
				RequireTLS: true,
				dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
					return nil, nil, errors.New("must not dial")
				},
			}, nil)
			assertRequireTLSConfigError(t, err)
		}
	})

	t.Run("default false allows ws", func(t *testing.T) {
		s := newCaptureWSServer(t, false, false)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    s.url,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Logger:        newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("default RequireTLS=false should allow ws: %v", err)
		}
		defer c.Close()
		s.waitHeader(t)
	})

	t.Run("wss accepted", func(t *testing.T) {
		s := newCaptureWSServer(t, true, false)
		pool, serverName := serverCertPool(t, s.srv)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: s.url,
			RequireTLS: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: serverName,
			},
			NoAuth:        true,
			HeartbeatTime: time.Hour,
			Logger:        newBenchLogging(),
		}, nil)
		if err != nil {
			t.Fatalf("RequireTLS=true should allow wss: %v", err)
		}
		defer c.Close()
		s.waitHeader(t)
	})

	t.Run("invalid url rejected as config error", func(t *testing.T) {
		dialed := false
		_, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl: "://bad",
			RequireTLS: true,
			dialContext: func(context.Context, string) (*websocket.Conn, *http.Response, error) {
				dialed = true
				return nil, nil, errors.New("must not dial")
			},
		}, nil)
		assertRequireTLSConfigError(t, err)
		if dialed {
			t.Fatal("invalid URL with RequireTLS must be rejected before dial")
		}
	})

	t.Run("NewClientConnect ws rejected", func(t *testing.T) {
		s := &WebSocketClientServer{}
		s.Start(context.Background())
		defer func() { _ = s.Stop(context.Background()) }()
		c, err := s.NewClientConnect(&ClientConfig{
			ConnectUrl: "ws://example.invalid/socket",
			RequireTLS: true,
		}, nil, nil)
		if c != nil {
			t.Fatal("NewClientConnect returned client for rejected ws URL")
		}
		assertRequireTLSConfigError(t, err)
	})
}

func TestRequireTLSReconnectValidation(t *testing.T) {
	t.Run("ws rejected", func(t *testing.T) {
		_, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: "ws://example.invalid/socket",
				RequireTLS: true,
			},
		})
		assertRequireTLSConfigError(t, err)
	})

	t.Run("invalid url keeps existing errors precedence", func(t *testing.T) {
		_, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{ConnectUrl: "://bad", RequireTLS: true},
		})
		assertRequireTLSConfigError(t, err)
		if !strings.Contains(err.Error(), "reconnect client connect url is invalid") {
			t.Fatalf("err=%v, want existing invalid URL error", err)
		}
		_, err = NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{ConnectUrl: "http://example.invalid/socket", RequireTLS: true},
		})
		assertRequireTLSConfigError(t, err)
		if !strings.Contains(err.Error(), "must use ws/wss scheme with host") {
			t.Fatalf("err=%v, want existing scheme/host error", err)
		}
	})

	t.Run("wss accepted and preserved", func(t *testing.T) {
		s := newCaptureWSServer(t, true, false)
		pool, serverName := serverCertPool(t, s.srv)
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client: ClientConfig{
				ConnectUrl: s.url,
				RequireTLS: true,
				TLSClientConfig: &tls.Config{
					RootCAs:    pool,
					ServerName: serverName,
				},
				NoAuth:        true,
				HeartbeatTime: time.Hour,
				Logger:        newBenchLogging(),
			},
		})
		if err != nil {
			t.Fatalf("NewReconnectClient wss failed: %v", err)
		}
		if !rc.conf.Client.RequireTLS {
			t.Fatal("reconnect normalization did not preserve RequireTLS")
		}
		if err := rc.Start(); err != nil {
			t.Fatalf("ReconnectClient Start with wss failed: %v", err)
		}
		defer rc.Close()
		s.waitHeader(t)
	})
}

func TestRequireTLSJSONTag(t *testing.T) {
	raw, err := json.Marshal(ClientConfig{RequireTLS: true})
	if err != nil {
		t.Fatalf("marshal ClientConfig: %v", err)
	}
	if !strings.Contains(string(raw), `"require_tls":true`) {
		t.Fatalf("JSON missing require_tls=true: %s", raw)
	}
	rawDefault, err := json.Marshal(ClientConfig{})
	if err != nil {
		t.Fatalf("marshal default ClientConfig: %v", err)
	}
	if strings.Contains(string(rawDefault), "require_tls") {
		t.Fatalf("default JSON should omit require_tls: %s", rawDefault)
	}
	var decoded ClientConfig
	if err := json.Unmarshal([]byte(`{"require_tls":true}`), &decoded); err != nil {
		t.Fatalf("unmarshal ClientConfig: %v", err)
	}
	if !decoded.RequireTLS {
		t.Fatal("RequireTLS not decoded from require_tls")
	}
}
