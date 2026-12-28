package connect

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type captureWSServer struct {
	srv       *httptest.Server
	url       string
	headers   chan http.Header
	peerCerts chan int
}

func newCaptureWSServer(t *testing.T, useTLS, requireClientCert bool) *captureWSServer {
	t.Helper()
	s := &captureWSServer{
		headers:   make(chan http.Header, 64),
		peerCerts: make(chan int, 64),
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case s.headers <- r.Header.Clone():
		default:
		}
		peers := 0
		if r.TLS != nil {
			peers = len(r.TLS.PeerCertificates)
		}
		select {
		case s.peerCerts <- peers:
		default:
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})
	switch {
	case !useTLS:
		s.srv = httptest.NewServer(handler)
	case requireClientCert:
		srv := httptest.NewUnstartedServer(handler)
		srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
		srv.StartTLS()
		s.srv = srv
	default:
		s.srv = httptest.NewTLSServer(handler)
	}
	if useTLS {
		s.url = "wss" + strings.TrimPrefix(s.srv.URL, "https")
	} else {
		s.url = "ws" + strings.TrimPrefix(s.srv.URL, "http")
	}
	t.Cleanup(s.srv.Close)
	return s
}

func (s *captureWSServer) waitHeader(t *testing.T) http.Header {
	t.Helper()
	select {
	case h := <-s.headers:
		return h
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for handshake headers")
		return nil
	}
}

func (s *captureWSServer) waitPeerCertCount(t *testing.T) int {
	t.Helper()
	select {
	case n := <-s.peerCerts:
		return n
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for peer certificate count")
		return 0
	}
}

func serverCertPool(t *testing.T, srv *httptest.Server) (*x509.CertPool, string) {
	t.Helper()
	cert := srv.Certificate()
	if cert == nil {
		t.Fatal("TLS test server certificate is nil")
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	name := cert.Subject.CommonName
	if len(cert.DNSNames) > 0 {
		name = cert.DNSNames[0]
	}
	return pool, name
}

func newSelfSignedClientCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "connect-test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create client certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestClientConfigHandshakeHeader(t *testing.T) {
	s := newCaptureWSServer(t, false, false)
	header := http.Header{
		"X-Auth-Token": {"token-1"},
		"X-Trace":      {"a", "b"},
	}
	conf := &ClientConfig{
		ConnectUrl:      s.url,
		HandshakeHeader: header,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		Logger:          newBenchLogging(),
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial with handshake headers: %v", err)
	}
	defer c.Close()

	got := s.waitHeader(t)
	if got.Get("X-Auth-Token") != "token-1" {
		t.Fatalf("X-Auth-Token = %q, want token-1", got.Get("X-Auth-Token"))
	}
	if vals := got.Values("X-Trace"); len(vals) != 2 || vals[0] != "a" || vals[1] != "b" {
		t.Fatalf("X-Trace = %#v, want [a b]", vals)
	}
	if conf.HandshakeHeader.Get("X-Auth-Token") != "token-1" {
		t.Fatal("dialer mutated caller HandshakeHeader")
	}

	// Caller mutation after dial must not affect the connected client config/copy.
	header.Set("X-Auth-Token", "mutated")
	header.Set("X-Injected", "1")
	cloned := cloneHandshakeHeader(header)
	if cloned.Get("X-Auth-Token") != "mutated" || cloned.Get("X-Injected") != "1" {
		t.Fatal("cloneHandshakeHeader did not copy current values")
	}
	header.Set("X-Auth-Token", "later")
	if cloned.Get("X-Auth-Token") != "mutated" {
		t.Fatal("cloneHandshakeHeader is not an independent copy")
	}
	if cloneHandshakeHeader(nil) != nil {
		t.Fatal("cloneHandshakeHeader(nil) should be nil")
	}
	if cloneHandshakeHeader(http.Header{}) != nil {
		t.Fatal("cloneHandshakeHeader(empty) should be nil")
	}

	data, err := json.Marshal(ClientConfig{
		HandshakeHeader: http.Header{"X-Secret": {"json-hidden"}},
		TLSClientConfig: &tls.Config{ServerName: "json-hidden"},
	})
	if err != nil {
		t.Fatalf("marshal ClientConfig: %v", err)
	}
	if strings.Contains(string(data), "json-hidden") || strings.Contains(string(data), "X-Secret") {
		t.Fatalf("new ClientConfig fields leaked into JSON: %s", data)
	}
}

func TestClientConfigTLSRootCAsAndServerName(t *testing.T) {
	s := newCaptureWSServer(t, true, false)
	pool, serverName := serverCertPool(t, s.srv)
	conf := &ClientConfig{
		ConnectUrl: s.url,
		TLSClientConfig: &tls.Config{
			RootCAs:    pool,
			ServerName: serverName,
		},
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial with TLSClientConfig: %v", err)
	}
	defer c.Close()
	s.waitHeader(t)

	// An empty root pool must fail, proving the explicit TLS config is applied.
	badConf := &ClientConfig{
		ConnectUrl: s.url,
		TLSClientConfig: &tls.Config{
			RootCAs:    x509.NewCertPool(),
			ServerName: serverName,
		},
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), badConf, nil); err == nil {
		t.Fatal("dial with empty RootCAs should fail")
	}
}

func TestClientConfigTLSClientCertificate(t *testing.T) {
	s := newCaptureWSServer(t, true, true)
	pool, serverName := serverCertPool(t, s.srv)
	clientCert := newSelfSignedClientCert(t)
	conf := &ClientConfig{
		ConnectUrl: s.url,
		TLSClientConfig: &tls.Config{
			RootCAs:      pool,
			ServerName:   serverName,
			Certificates: []tls.Certificate{clientCert},
		},
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial with client certificate: %v", err)
	}
	defer c.Close()
	if got := s.waitPeerCertCount(t); got != 1 {
		t.Fatalf("server saw %d client certificates, want 1", got)
	}
}

func TestClientConfigTLSConfigPrecedenceAndNoMutation(t *testing.T) {
	s := newCaptureWSServer(t, true, false)
	pool, serverName := serverCertPool(t, s.srv)

	dialerTLS := &tls.Config{InsecureSkipVerify: true, ServerName: "dialer.invalid"}
	explicitTLS := &tls.Config{RootCAs: pool, ServerName: serverName}
	dialer := &websocket.Dialer{
		TLSClientConfig: dialerTLS,
		Subprotocols:    []string{"chat"},
	}
	conf := &ClientConfig{
		ConnectUrl:      s.url,
		Dialer:          dialer,
		HandshakeHeader: http.Header{"X-Precedence": {"explicit"}},
		TLSClientConfig: explicitTLS,
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		Logger:          newBenchLogging(),
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial with precedence config: %v", err)
	}
	defer c.Close()
	got := s.waitHeader(t)
	if got.Get("Sec-Websocket-Protocol") != "chat" {
		t.Fatalf("Sec-Websocket-Protocol = %q, want chat", got.Get("Sec-Websocket-Protocol"))
	}
	if dialer.TLSClientConfig != dialerTLS || dialerTLS.ServerName != "dialer.invalid" || !dialerTLS.InsecureSkipVerify {
		t.Fatal("caller-provided Dialer.TLSClientConfig was mutated")
	}
	if conf.Dialer != dialer {
		t.Fatal("caller-provided Dialer pointer was replaced")
	}
	if explicitTLS.ServerName != serverName || explicitTLS.RootCAs != pool {
		t.Fatal("caller-provided TLSClientConfig was mutated")
	}
	if len(dialer.Subprotocols) != 1 || dialer.Subprotocols[0] != "chat" {
		t.Fatalf("Dialer.Subprotocols mutated: %#v", dialer.Subprotocols)
	}

	// Explicit ClientConfig.TLSClientConfig wins even when it is invalid while the
	// dialer's TLS config would succeed.
	dialerGood := &websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	badExplicit := &ClientConfig{
		ConnectUrl: s.url,
		Dialer:     dialerGood,
		TLSClientConfig: &tls.Config{
			RootCAs:    x509.NewCertPool(),
			ServerName: serverName,
		},
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}
	if _, err := NewWebSocketClientWithContext(context.Background(), badExplicit, nil); err == nil {
		t.Fatal("explicit invalid TLSClientConfig should override dialer TLS config and fail")
	}
	if dialerGood.TLSClientConfig == nil || !dialerGood.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("dialerGood TLS config was mutated")
	}
}

func TestClientConfigDialerTLSConfigOnly(t *testing.T) {
	s := newCaptureWSServer(t, true, false)
	pool, serverName := serverCertPool(t, s.srv)
	dialerTLS := &tls.Config{RootCAs: pool, ServerName: serverName}
	dialer := &websocket.Dialer{TLSClientConfig: dialerTLS}
	conf := &ClientConfig{
		ConnectUrl:    s.url,
		Dialer:        dialer,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
		Logger:        newBenchLogging(),
	}
	c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
	if err != nil {
		t.Fatalf("dial with dialer TLS config: %v", err)
	}
	defer c.Close()
	s.waitHeader(t)
	if dialer.TLSClientConfig != dialerTLS || dialerTLS.ServerName != serverName || dialerTLS.RootCAs != pool {
		t.Fatal("dialer TLS config was mutated")
	}
}

func TestCloneDialerForConfigCopiesMutableFields(t *testing.T) {
	clientCert := tls.Certificate{Certificate: [][]byte{{1, 2, 3}}}
	origDialerTLS := &tls.Config{ServerName: "dialer.example"}
	dialer := &websocket.Dialer{
		TLSClientConfig: origDialerTLS,
		Subprotocols:    []string{"chat"},
	}
	explicitTLS := &tls.Config{
		ServerName:   "explicit.example",
		Certificates: []tls.Certificate{clientCert},
	}
	conf := &ClientConfig{
		Dialer:          dialer,
		HandshakeHeader: http.Header{"X-Test": {"1"}},
		TLSClientConfig: explicitTLS,
	}
	cloned := cloneDialerForConfig(conf)
	if cloned == dialer {
		t.Fatal("cloneDialerForConfig returned caller dialer pointer")
	}
	if cloned.TLSClientConfig == explicitTLS {
		t.Fatal("cloneDialerForConfig did not clone explicit TLS config")
	}
	if cloned.TLSClientConfig.ServerName != "explicit.example" {
		t.Fatalf("cloned ServerName = %q", cloned.TLSClientConfig.ServerName)
	}
	if len(cloned.TLSClientConfig.Certificates) != 1 {
		t.Fatalf("cloned Certificates len = %d, want 1", len(cloned.TLSClientConfig.Certificates))
	}
	if &cloned.TLSClientConfig.Certificates[0] == &explicitTLS.Certificates[0] {
		t.Fatal("Certificates slice was not copied")
	}
	if &cloned.Subprotocols[0] == &dialer.Subprotocols[0] {
		t.Fatal("Subprotocols slice was not copied")
	}
	if origDialerTLS.ServerName != "dialer.example" {
		t.Fatal("caller dialer TLS config mutated")
	}

	dialerOnly := cloneDialerForConfig(&ClientConfig{Dialer: &websocket.Dialer{TLSClientConfig: origDialerTLS}})
	if dialerOnly.TLSClientConfig == origDialerTLS || dialerOnly.TLSClientConfig.ServerName != "dialer.example" {
		t.Fatal("dialer-only TLS config was not cloned")
	}

	// nil config falls back to a fresh copy of websocket.DefaultDialer.
	defaults := cloneDialerForConfig(nil)
	if defaults == websocket.DefaultDialer {
		t.Fatal("nil config returned global DefaultDialer pointer")
	}
	if websocket.DefaultDialer.TLSClientConfig != nil {
		t.Fatal("websocket.DefaultDialer was mutated")
	}
}

func TestClientConfigConcurrentDialsShareConfigSafely(t *testing.T) {
	s := newCaptureWSServer(t, true, false)
	pool, serverName := serverCertPool(t, s.srv)
	conf := &ClientConfig{
		ConnectUrl:      s.url,
		HandshakeHeader: http.Header{"X-Concurrent": {"v"}},
		Dialer: &websocket.Dialer{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			Subprotocols:    []string{"p"},
		},
		TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: serverName},
		NoAuth:          true,
		HeartbeatTime:   time.Hour,
		Logger:          newBenchLogging(),
	}
	const n = 8
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := NewWebSocketClientWithContext(context.Background(), conf, nil)
			if err != nil {
				errCh <- err
				return
			}
			_ = c.Close()
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent dial failed: %v", err)
	}
	for i := 0; i < n; i++ {
		got := s.waitHeader(t)
		if got.Get("X-Concurrent") != "v" {
			t.Fatalf("handshake %d X-Concurrent = %q, want v", i, got.Get("X-Concurrent"))
		}
	}
}

func TestReconnectConfigCopiesHandshakeHeaderAndTLSConfig(t *testing.T) {
	s := newCaptureWSServer(t, false, false)
	header := http.Header{"X-Auth-Token": {"orig"}}
	tlsCfg := &tls.Config{ServerName: "orig.example"}
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ConnectUrl:      s.url,
			HandshakeHeader: header,
			TLSClientConfig: tlsCfg,
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			Logger:          newBenchLogging(),
		},
		MinBackoff: time.Second,
		MaxBackoff: time.Second,
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if rc.conf.Client.HandshakeHeader.Get("X-Auth-Token") != "orig" {
		t.Fatal("reconnect config did not retain handshake header")
	}
	if rc.conf.Client.TLSClientConfig == tlsCfg || rc.conf.Client.TLSClientConfig.ServerName != "orig.example" {
		t.Fatal("reconnect config did not clone TLS config")
	}

	header.Set("X-Auth-Token", "mutated")
	header.Set("X-Injected", "1")
	tlsCfg.ServerName = "mutated.example"
	if rc.conf.Client.HandshakeHeader.Get("X-Auth-Token") != "orig" ||
		rc.conf.Client.HandshakeHeader.Get("X-Injected") != "" {
		t.Fatal("caller mutation altered reconnect handshake header copy")
	}
	if rc.conf.Client.TLSClientConfig.ServerName != "orig.example" {
		t.Fatal("caller mutation altered reconnect TLS config copy")
	}

	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer rc.Close()
	got := s.waitHeader(t)
	if got.Get("X-Auth-Token") != "orig" || got.Get("X-Injected") != "" {
		t.Fatalf("reconnect handshake received mutated header: %v", got)
	}
}
