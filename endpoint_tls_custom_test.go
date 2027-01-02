package ws

import (
	"context"
	"crypto/tls"
	"net/http"
	"testing"
)

func TestServerEndpointCustomTLSConfig(t *testing.T) {
	// 无 TLS 时仍返回 ws://。
	plain := covManualServer()
	if plain.isTLSConfigured() {
		t.Fatal("plain server should not report TLS configured")
	}
	ep, err := plain.Endpoint()
	if err != nil {
		t.Fatalf("plain Endpoint err = %v", err)
	}
	if ep.Scheme != "ws" || ep.String() != "ws://"+plain.configSnapshot().Addr {
		t.Fatalf("plain Endpoint = %q, want ws://%s", ep.String(), plain.configSnapshot().Addr)
	}

	// 自定义 TLS 配置（SetTLSConfig）应纳入 TLS 判断并使 Endpoint 返回 wss://。
	secure := covManualServer()
	if err := secure.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}); err != nil {
		t.Fatalf("SetTLSConfig err = %v", err)
	}
	if !secure.isTLSConfigured() {
		t.Fatal("custom TLS server should report TLS configured")
	}
	ep, err = secure.Endpoint()
	if err != nil {
		t.Fatalf("custom TLS Endpoint err = %v", err)
	}
	if ep.Scheme != "wss" || ep.String() != "wss://"+secure.configSnapshot().Addr {
		t.Fatalf("custom TLS Endpoint = %q, want wss://%s", ep.String(), secure.configSnapshot().Addr)
	}
	if u, err := secure.EndpointForRequest(&http.Request{Host: "example.com"}); err != nil || u.String() != "wss://example.com" {
		t.Fatalf("custom TLS EndpointForRequest = %v, err=%v", u, err)
	}

	// 清除自定义 TLS 配置后回退为无 TLS。
	if err := secure.SetTLSConfig(nil); err != nil {
		t.Fatalf("clear SetTLSConfig err = %v", err)
	}
	if secure.isTLSConfigured() {
		t.Fatal("cleared custom TLS server should not report TLS configured")
	}

	// nil Server 安全。
	var nilSrv *Server
	if nilSrv.isTLSConfigured() {
		t.Fatal("nil server should not report TLS configured")
	}

	// 通过 NewServer 构造的 Server 同样生效。
	srv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:19090"}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewServer err = %v", err)
	}
	if err := srv.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}); err != nil {
		t.Fatalf("NewServer SetTLSConfig err = %v", err)
	}
	ep, err = srv.Endpoint()
	if err != nil || ep.String() != "wss://127.0.0.1:19090" {
		t.Fatalf("NewServer custom TLS Endpoint = %v, err=%v", ep, err)
	}
}
