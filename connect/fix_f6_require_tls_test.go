package connect

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestF6RequireTLSRejectsSecurityBypasses(t *testing.T) {
	cases := []struct {
		name string
		cfg  *ClientConfig
	}{
		{
			name: "insecure skip verify tls config",
			cfg: &ClientConfig{
				ConnectUrl:      "wss://example.invalid/socket",
				RequireTLS:      true,
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
		{
			name: "insecure skip verify dialer config",
			cfg: &ClientConfig{
				ConnectUrl: "wss://example.invalid/socket",
				RequireTLS: true,
				Dialer:     &websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
			},
		},
		{
			name: "custom verify peer certificate",
			cfg: &ClientConfig{
				ConnectUrl: "wss://example.invalid/socket",
				RequireTLS: true,
				TLSClientConfig: &tls.Config{
					VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error { return nil },
				},
			},
		},
		{
			name: "custom verify connection",
			cfg: &ClientConfig{
				ConnectUrl: "wss://example.invalid/socket",
				RequireTLS: true,
				TLSClientConfig: &tls.Config{
					VerifyConnection: func(tls.ConnectionState) error { return nil },
				},
			},
		},
		{
			name: "min version tls10",
			cfg: &ClientConfig{
				ConnectUrl:      "wss://example.invalid/socket",
				RequireTLS:      true,
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS10},
			},
		},
		{
			name: "min version tls11",
			cfg: &ClientConfig{
				ConnectUrl:      "wss://example.invalid/socket",
				RequireTLS:      true,
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS11},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dialed := false
			tc.cfg.dialContext = func(context.Context, string) (*websocket.Conn, *http.Response, error) {
				dialed = true
				return nil, nil, errors.New("must not dial")
			}
			_, err := NewWebSocketClientWithContext(context.Background(), tc.cfg, nil)
			assertRequireTLSConfigError(t, err)
			if dialed {
				t.Fatal("RequireTLS rejection must happen before dial")
			}
		})
	}
}

func TestF6RequireTLSExplicitSecureConfigOverridesDialer(t *testing.T) {
	conf := &ClientConfig{
		ConnectUrl: "wss://example.invalid/socket",
		RequireTLS: true,
		Dialer: &websocket.Dialer{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		TLSClientConfig: &tls.Config{ServerName: "example.invalid", MinVersion: tls.VersionTLS12},
	}
	if err := validateRequireTLS(conf); err != nil {
		t.Fatalf("explicit secure TLS config should win: %v", err)
	}
	if conf.Dialer.TLSClientConfig == nil || !conf.Dialer.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("validation must not mutate caller config")
	}
}

func TestF6RequireTLSInvalidURLIsConfigInvalid(t *testing.T) {
	for _, raw := range []string{"://bad", "wss://example.invalid/%zz"} {
		err := validateRequireTLS(&ClientConfig{ConnectUrl: raw, RequireTLS: true})
		if err == nil {
			t.Fatalf("url=%q: expected error", raw)
		}
		if !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("url=%q err=%v, want ErrConfigInvalid", raw, err)
		}
		var wsErr *ws.Error
		if !errors.As(err, &wsErr) || wsErr.Category != ws.ErrorCategoryConfig || wsErr.Code != ws.ErrorCodeInvalidArgument {
			t.Fatalf("url=%q err=%+v, want config/invalid_argument", raw, err)
		}
	}
}

func TestF6RequireTLSFalseKeepsExistingTLSBehavior(t *testing.T) {
	conf := &ClientConfig{
		ConnectUrl:      "ws://example.invalid/socket",
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	if err := validateRequireTLS(conf); err != nil {
		t.Fatalf("RequireTLS=false should not change TLS behavior: %v", err)
	}
}
