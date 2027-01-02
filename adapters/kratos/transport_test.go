package kratosadapter

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

// 不引入 Kratos 依赖，使用本地结构接口断言 Kratos transport.Server / transport.Endpointer 兼容性。
var _ interface {
	Start(context.Context) error
	Stop(context.Context) error
} = (*MountedServer)(nil)

var _ interface {
	Start(context.Context) error
	Stop(context.Context) error
	Endpoint() (*url.URL, error)
} = (*StandaloneServer)(nil)

func TestMountedServerNilSafety(t *testing.T) {
	var nilMounted *MountedServer
	if err := nilMounted.Start(context.Background()); err == nil {
		t.Fatal("nil receiver Start should error")
	}
	if err := nilMounted.Stop(context.Background()); err != nil {
		t.Fatalf("nil receiver Stop err = %v, want nil", err)
	}

	wrappedNil := NewMountedServer(nil)
	if err := wrappedNil.Start(context.Background()); err == nil {
		t.Fatal("nil srv Start should error")
	}
	if err := wrappedNil.Stop(context.Background()); err != nil {
		t.Fatalf("nil srv Stop err = %v, want nil", err)
	}
}

func TestMountedServerStartStopNoListen(t *testing.T) {
	srv := newTestServer(t)
	m := NewMountedServer(srv)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("MountedServer.Start err = %v", err)
	}
	if got := srv.Addr(); got != "" {
		t.Fatalf("handler-only Addr() = %q, want empty", got)
	}
	if err := m.Start(context.Background()); !errors.Is(err, ws.ErrServerAlreadyStarted) {
		t.Fatalf("repeat MountedServer.Start err = %v, want ErrServerAlreadyStarted", err)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("MountedServer.Stop err = %v", err)
	}
}

func TestMountedServerDoesNotBindOccupiedAddr(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srv, err := ws.NewServer(context.Background(), &ws.WSConfig{Addr: ln.Addr().String()}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := NewMountedServer(srv)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("MountedServer.Start with occupied addr err = %v", err)
	}
	if got := srv.Addr(); got != "" {
		t.Fatalf("handler-only Addr() = %q, want empty", got)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("MountedServer.Stop err = %v", err)
	}
}

func TestMountedServerNoEndpoint(t *testing.T) {
	m := NewMountedServer(nil)
	if _, ok := any(m).(interface{ Endpoint() (*url.URL, error) }); ok {
		t.Fatal("MountedServer must not implement Endpointer")
	}
}

func TestStandaloneServerNilSafety(t *testing.T) {
	var nilStandalone *StandaloneServer
	if err := nilStandalone.Start(context.Background()); err == nil {
		t.Fatal("nil receiver Start should error")
	}
	if err := nilStandalone.Stop(context.Background()); err != nil {
		t.Fatalf("nil receiver Stop err = %v, want nil", err)
	}
	if _, err := nilStandalone.Endpoint(); err == nil {
		t.Fatal("nil receiver Endpoint should error")
	}

	wrappedNil := NewStandaloneServer(nil)
	if err := wrappedNil.Start(context.Background()); err == nil {
		t.Fatal("nil srv Start should error")
	}
	if err := wrappedNil.Stop(context.Background()); err != nil {
		t.Fatalf("nil srv Stop err = %v, want nil", err)
	}
	if _, err := wrappedNil.Endpoint(); err == nil {
		t.Fatal("nil srv Endpoint should error")
	}
}

func TestStandaloneServerStartStop(t *testing.T) {
	srv := newTestServer(t)
	s := NewStandaloneServer(srv)
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("StandaloneServer.Start err = %v", err)
	}
	if srv.Addr() == "" {
		t.Fatal("StandaloneServer.Start should bind a listener")
	}
	ep, err := s.Endpoint()
	if err != nil || ep.Scheme != "ws" || ep.Host != srv.Addr() {
		t.Fatalf("started Endpoint = %v, err=%v, Addr=%q", ep, err, srv.Addr())
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("StandaloneServer.Stop err = %v", err)
	}
}

func TestStandaloneServerEndpoint(t *testing.T) {
	// 未 Start 即可返回配置地址（ws://）。
	srv, err := ws.NewServer(context.Background(), &ws.WSConfig{Addr: "127.0.0.1:18081"}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewStandaloneServer(srv).Endpoint()
	if err != nil {
		t.Fatalf("Endpoint err = %v", err)
	}
	if ep.String() != "ws://127.0.0.1:18081" {
		t.Fatalf("Endpoint = %q, want ws://127.0.0.1:18081", ep.String())
	}
	if ep.Scheme != "ws" || ep.Host != "127.0.0.1:18081" {
		t.Fatalf("Endpoint scheme=%q host=%q", ep.Scheme, ep.Host)
	}

	// nil 配置返回错误。
	if _, err := NewStandaloneServer(&ws.Server{}).Endpoint(); err == nil {
		t.Fatal("Endpoint with nil config should error")
	}

	// 配置 TLS 证书/私钥时任返回 wss://。
	certFile, keyFile := writeSelfSignedCert(t)
	tlsSrv, err := ws.NewServer(context.Background(), &ws.WSConfig{
		Addr:        "127.0.0.1:18082",
		TLSCertFile: certFile,
		TLSKeyFile:  keyFile,
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ep, err = NewStandaloneServer(tlsSrv).Endpoint()
	if err != nil {
		t.Fatalf("TLS Endpoint err = %v", err)
	}
	if ep.String() != "wss://127.0.0.1:18082" {
		t.Fatalf("TLS Endpoint = %q, want wss://127.0.0.1:18082", ep.String())
	}
	if ep.Scheme != "wss" || ep.Host != "127.0.0.1:18082" {
		t.Fatalf("TLS Endpoint scheme=%q host=%q", ep.Scheme, ep.Host)
	}

	// 自定义 SetTLSConfig 也返回 wss://。
	customSrv, err := ws.NewServer(context.Background(), &ws.WSConfig{Addr: "127.0.0.1:18083"}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := customSrv.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}); err != nil {
		t.Fatalf("SetTLSConfig err = %v", err)
	}
	ep, err = NewStandaloneServer(customSrv).Endpoint()
	if err != nil {
		t.Fatalf("custom TLS Endpoint err = %v", err)
	}
	if ep.String() != "wss://127.0.0.1:18083" || ep.Scheme != "wss" || ep.Host != "127.0.0.1:18083" {
		t.Fatalf("custom TLS Endpoint = %q scheme=%q host=%q", ep.String(), ep.Scheme, ep.Host)
	}
}

func writeSelfSignedCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "wsx-kratos-adapter-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}
