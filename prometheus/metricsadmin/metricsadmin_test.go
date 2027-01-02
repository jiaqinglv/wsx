package metricsadmin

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
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

type fakeSource struct{ stats ws.ServerStats }

func (f fakeSource) Stats() ws.ServerStats { return f.stats }

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func writeECKey(t *testing.T, path string, key *ecdsa.PrivateKey) {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, path, "EC PRIVATE KEY", der)
}

type certFiles struct {
	caFile     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
	caPEM      []byte
}

func makeCerts(t *testing.T) certFiles {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "metricsadmin-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.crt")
	writePEM(t, caFile, "CERTIFICATE", caDER)
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}

	issue := func(serial int64, cn string, dns []string, ips []net.IP, usage x509.ExtKeyUsage) (certPath, keyPath string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			DNSNames:     dns,
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		suffix := "server"
		if usage == x509.ExtKeyUsageClientAuth {
			suffix = "client"
		}
		certPath = filepath.Join(dir, suffix+".crt")
		keyPath = filepath.Join(dir, suffix+".key")
		writePEM(t, certPath, "CERTIFICATE", der)
		writeECKey(t, keyPath, key)
		return certPath, keyPath
	}
	serverCert, serverKey := issue(2, "metrics.internal", []string{"metrics.internal", "localhost"}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth)
	clientCert, clientKey := issue(3, "prometheus", nil, nil, x509.ExtKeyUsageClientAuth)
	return certFiles{
		caFile:     caFile,
		serverCert: serverCert,
		serverKey:  serverKey,
		clientCert: clientCert,
		clientKey:  clientKey,
		caPEM:      caPEM,
	}
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadConfig(t *testing.T) {
	if _, err := LoadConfig(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing config should fail")
	}
	if _, err := LoadConfig(writeFile(t, "bad.json", "{")); err == nil {
		t.Fatal("invalid json should fail")
	}
	if _, err := LoadConfig(writeFile(t, "unknown.json", `{"enabled":true,"unknown":1}`)); err == nil {
		t.Fatal("unknown field should fail")
	}
	if _, err := LoadConfig(writeFile(t, "trailing.json", `{"enabled":true} {}`)); err == nil {
		t.Fatal("trailing data should fail")
	}
	cfg, err := LoadConfig(writeFile(t, "default.json", `{"enabled":true,"addr":"127.0.0.1:0"}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Path != "/metrics" {
		t.Fatalf("default path = %q, want /metrics", cfg.Path)
	}
	cfg, err = LoadConfig(writeFile(t, "custom.json", `{"enabled":true,"addr":"127.0.0.1:0","path":"/custom"}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Path != "/custom" {
		t.Fatalf("custom path = %q", cfg.Path)
	}
	cfg, err = LoadConfig(writeFile(t, "switches.json", `{"enabled":true,"addr":"127.0.0.1:0","writer_pool_metrics":false,"broadcast_metrics":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IncludeWriterPoolMetrics() || !cfg.IncludeBroadcastMetrics() || cfg.IncludeCallbackMetrics() {
		t.Fatalf("switch parse writer=%v broadcast=%v callback=%v", cfg.IncludeWriterPoolMetrics(), cfg.IncludeBroadcastMetrics(), cfg.IncludeCallbackMetrics())
	}
	cfg, err = LoadConfig(writeFile(t, "callback.json", `{"enabled":true,"addr":"127.0.0.1:0","callback_metrics":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.IncludeCallbackMetrics() {
		t.Fatal("callback_metrics true should enable")
	}
	cfg, err = LoadConfig(writeFile(t, "callback-false.json", `{"enabled":true,"addr":"127.0.0.1:0","callback_metrics":false}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IncludeCallbackMetrics() {
		t.Fatal("callback_metrics false should disable")
	}
}

func TestIncludeWriterPoolMetrics(t *testing.T) {
	if !(*Config)(nil).IncludeWriterPoolMetrics() {
		t.Fatal("nil config should default to include writer pool metrics")
	}
	if !(&Config{}).IncludeWriterPoolMetrics() {
		t.Fatal("unset option should include writer pool metrics")
	}
	yes, no := true, false
	if !(&Config{WriterPoolMetrics: &yes}).IncludeWriterPoolMetrics() {
		t.Fatal("explicit true should include")
	}
	if (&Config{WriterPoolMetrics: &no}).IncludeWriterPoolMetrics() {
		t.Fatal("explicit false should exclude")
	}
}

func TestIncludeBroadcastMetrics(t *testing.T) {
	if !((*Config)(nil).IncludeBroadcastMetrics()) {
		t.Fatal("nil config should default to include broadcast metrics")
	}
	if !(&Config{}).IncludeBroadcastMetrics() {
		t.Fatal("unset option should include broadcast metrics")
	}
	yes, no := true, false
	if !(&Config{BroadcastMetrics: &yes}).IncludeBroadcastMetrics() {
		t.Fatal("explicit true should include")
	}
	if (&Config{BroadcastMetrics: &no}).IncludeBroadcastMetrics() {
		t.Fatal("explicit false should exclude")
	}
}

func TestIncludeCallbackMetrics(t *testing.T) {
	if (*Config)(nil).IncludeCallbackMetrics() {
		t.Fatal("nil config should default to exclude callback metrics")
	}
	if (&Config{}).IncludeCallbackMetrics() {
		t.Fatal("unset option should exclude callback metrics")
	}
	yes, no := true, false
	if !(&Config{CallbackMetrics: &yes}).IncludeCallbackMetrics() {
		t.Fatal("explicit true should include")
	}
	if (&Config{CallbackMetrics: &no}).IncludeCallbackMetrics() {
		t.Fatal("explicit false should exclude")
	}
}

func TestStartDisabledAndValidationErrors(t *testing.T) {
	if srv, err := Start(nil, nil); srv != nil || err != nil {
		t.Fatalf("Start(nil) = %v, %v; want nil,nil", srv, err)
	}
	if srv, err := Start(&Config{Enabled: false}, nil); srv != nil || err != nil {
		t.Fatalf("Start(disabled) = %v, %v; want nil,nil", srv, err)
	}

	certs := makeCerts(t)
	t.Setenv("METRICSADMIN_TEST_PASSWORD", "")
	cases := []struct {
		name string
		cfg  *Config
		want string
	}{
		{name: "empty addr", cfg: &Config{Enabled: true}, want: "addr is empty"},
		{name: "bad path", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "metrics"}, want: "path must start with /"},
		{name: "cert without key", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert}, want: "requires both tls_cert_file and tls_key_file"},
		{name: "key without cert", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSKeyFile: certs.serverKey}, want: "requires both tls_cert_file and tls_key_file"},
		{name: "mtls without ca", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert, TLSKeyFile: certs.serverKey, RequireMTLS: true}, want: "require_mtls requires client_ca_file"},
		{name: "basic auth without tls", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", BasicAuthUser: "u"}, want: "basic auth requires tls_cert_file/tls_key_file"},
		{name: "basic auth no env name", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert, TLSKeyFile: certs.serverKey, BasicAuthUser: "u"}, want: "basic_auth_password_env is empty"},
		{name: "basic auth env empty", cfg: &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert, TLSKeyFile: certs.serverKey, BasicAuthUser: "u", BasicAuthPassEnv: "METRICSADMIN_TEST_PASSWORD"}, want: "password env METRICSADMIN_TEST_PASSWORD is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Start(tc.cfg, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want contains %q", err, tc.want)
			}
		})
	}

	// 无效监听地址
	if _, err := Start(&Config{Enabled: true, Addr: "bad-address", Path: "/metrics"}, nil); err == nil {
		t.Fatal("invalid listen address should fail")
	}
	// 无法加载服务器证书
	if _, err := Start(&Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.caFile, TLSKeyFile: certs.serverKey}, nil); err == nil {
		t.Fatal("invalid server certificate should fail")
	}
	// client CA 文件不存在
	if _, err := Start(&Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert, TLSKeyFile: certs.serverKey, ClientCAFile: filepath.Join(t.TempDir(), "missing.ca"), RequireMTLS: true}, nil); err == nil {
		t.Fatal("missing client CA should fail")
	}
	// client CA 非 PEM
	badCA := writeFile(t, "bad-ca.crt", "not a pem")
	if _, err := Start(&Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", TLSCertFile: certs.serverCert, TLSKeyFile: certs.serverKey, ClientCAFile: badCA, RequireMTLS: true}, nil); err == nil {
		t.Fatal("invalid client CA PEM should fail")
	}
}

func TestPlainHTTPHandlerAndLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// nil server helpers
	var nilSrv *Server
	if nilSrv.Addr() != "" {
		t.Fatal("nil server Addr should be empty")
	}
	if nilSrv.Err() != nil {
		t.Fatal("nil server Err should be nil")
	}
	if err := nilSrv.Shutdown(ctx); err != nil {
		t.Fatalf("nil server Shutdown err = %v", err)
	}

	no := false
	cfg := &Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics", WriterPoolMetrics: &no, BroadcastMetrics: &no, CallbackMetrics: &no}
	srv, err := Start(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(ctx) }()
	base := "http://" + srv.Addr()
	resp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "ws_server_clients 0") ||
		strings.Contains(string(body), "ws_server_writer_pool_workers") ||
		strings.Contains(string(body), "ws_server_space_broadcast_sync_calls_total") ||
		strings.Contains(string(body), "ws_server_callback_") {
		t.Fatalf("GET plain status=%d containsWriterPool=%v containsBroadcast=%v containsCallback=%v", resp.StatusCode,
			strings.Contains(string(body), "ws_server_writer_pool_workers"),
			strings.Contains(string(body), "ws_server_space_broadcast_sync_calls_total"),
			strings.Contains(string(body), "ws_server_callback_"))
	}
	// HEAD 无 body 且 Content-Length 与 GET 一致
	headReq, _ := http.NewRequest(http.MethodHead, base+"/metrics", nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatal(err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 || headResp.Header.Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("HEAD status=%d body=%q ct=%q", headResp.StatusCode, string(headBody), headResp.Header.Get("Content-Type"))
	}
	if headResp.Header.Get("Content-Length") == "" {
		t.Fatal("HEAD missing Content-Length")
	}
	// 非 GET/HEAD -> 405 + Allow
	postResp, err := http.Post(base+"/metrics", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed || postResp.Header.Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST status=%d allow=%q", postResp.StatusCode, postResp.Header.Get("Allow"))
	}
	// 其他路径 404
	nf, err := http.Get(base + "/other")
	if err != nil {
		t.Fatal(err)
	}
	_ = nf.Body.Close()
	if nf.StatusCode != http.StatusNotFound {
		t.Fatalf("other path status=%d", nf.StatusCode)
	}

	// 自定义 path + 显式开启 writer pool 指标 + fake source
	yes := true
	source := fakeSource{stats: ws.ServerStats{Clients: 3, WriterPoolEnabled: true, WriterPoolWorkers: 4}}
	srv2, err := Start(&Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/custom", WriterPoolMetrics: &yes}, source)
	if err != nil {
		t.Fatal(err)
	}
	resp2, err := http.Get("http://" + srv2.Addr() + "/custom")
	if err != nil {
		t.Fatal(err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(body2), "ws_server_clients 3") || !strings.Contains(string(body2), "ws_server_writer_pool_workers 4") {
		t.Fatalf("custom path status=%d body=%q", resp2.StatusCode, string(body2))
	}
	if err := srv2.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// 关闭底层 listener 触发 Serve 非 ErrServerClosed 错误通道
	srv3, err := Start(&Config{Enabled: true, Addr: "127.0.0.1:0", Path: "/metrics"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv3.lis.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-srv3.Err():
		if err == nil {
			t.Fatal("serve error should be non-nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting serve error")
	}
}

func tlsHTTPClient(t *testing.T, caPEM []byte, clientCert, clientKey string) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append test CA failed")
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
	if clientCert != "" {
		cert, err := tls.LoadX509KeyPair(clientCert, clientKey)
		if err != nil {
			t.Fatal(err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}, Timeout: 5 * time.Second}
}

func TestDefaultMergedMetricsOutput(t *testing.T) {
	handler := buildHandler(&Config{Path: "/metrics"}, fakeSource{stats: ws.ServerStats{
		Clients:                        1,
		WriterPoolWorkers:              4,
		SpaceBroadcastSyncCalls:        7,
		SpaceBroadcastQueueWaitNanos:   11,
		SpaceBroadcastWorkerQueueDepth: 2,
	}})
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"ws_server_clients 1\n",
		"ws_server_writer_pool_workers 4\n",
		"ws_server_space_broadcast_sync_calls_total 7\n",
		"ws_server_space_broadcast_queue_wait_nanoseconds_total 11\n",
		"ws_server_space_broadcast_worker_queue_depth 2\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %q", want)
		}
	}
	if strings.Contains(body, "ws_server_callback_") {
		t.Fatal("default output should not include callback metrics")
	}
	if !strings.HasSuffix(body, "\n") {
		t.Fatal("merged metrics should end with newline")
	}
	seen := make(map[string]bool)
	for _, line := range strings.Split(body, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name := strings.Fields(line)[0]
		if seen[name] {
			t.Fatalf("duplicate metric %q", name)
		}
		seen[name] = true
	}

	// 显式关闭广播指标但保留 WriterPool 指标
	no := false
	handler = buildHandler(&Config{Path: "/metrics", BroadcastMetrics: &no}, fakeSource{stats: ws.ServerStats{Clients: 1, WriterPoolWorkers: 4}})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body = rec.Body.String()
	if !strings.Contains(body, "ws_server_writer_pool_workers 4\n") ||
		strings.Contains(body, "ws_server_space_broadcast_sync_calls_total") ||
		strings.Contains(body, "ws_server_callback_") {
		t.Fatalf("broadcast-disabled body = %q", body)
	}

	// 显式开启回调指标
	yes := true
	handler = buildHandler(&Config{Path: "/metrics", CallbackMetrics: &yes}, fakeSource{stats: ws.ServerStats{
		Clients:          1,
		CallbackActive:   3,
		CallbackResidual: 2,
		CallbackTimeouts: 5,
		CallbackAcquired: 9,
		CallbackRejected: 4,
	}})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body = rec.Body.String()
	for _, want := range []string{
		"ws_server_callback_active 3\n",
		"ws_server_callback_residual 2\n",
		"ws_server_callback_timeouts_total 5\n",
		"ws_server_callback_acquired_total 9\n",
		"ws_server_callback_rejected_total 4\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("callback-enabled body missing %q", want)
		}
	}

	// 显式关闭回调指标
	no = false
	handler = buildHandler(&Config{Path: "/metrics", CallbackMetrics: &no}, fakeSource{stats: ws.ServerStats{Clients: 1, CallbackActive: 3}})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body = rec.Body.String()
	if strings.Contains(body, "ws_server_callback_") {
		t.Fatalf("callback-disabled body = %q", body)
	}
}

func TestTLSBasicAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	certs := makeCerts(t)
	t.Setenv("METRICSADMIN_TEST_PASSWORD", "test-secret")
	srv, err := Start(&Config{
		Enabled:          true,
		Addr:             "127.0.0.1:0",
		Path:             "/metrics",
		TLSCertFile:      certs.serverCert,
		TLSKeyFile:       certs.serverKey,
		BasicAuthUser:    "prometheus",
		BasicAuthPassEnv: "METRICSADMIN_TEST_PASSWORD",
	}, fakeSource{stats: ws.ServerStats{Clients: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(ctx) }()
	client := tlsHTTPClient(t, certs.caPEM, "", "")
	url := "https://" + srv.Addr() + "/metrics"

	// 无 Basic Auth
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("WWW-Authenticate") == "" {
		t.Fatalf("no auth status=%d www=%q", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
	// 错误密码
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.SetBasicAuth("prometheus", "wrong")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong password status=%d", resp.StatusCode)
	}
	// 错误用户名
	req, _ = http.NewRequest(http.MethodGet, url, nil)
	req.SetBasicAuth("other", "test-secret")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong user status=%d", resp.StatusCode)
	}
	// 正确认证
	req, _ = http.NewRequest(http.MethodGet, url, nil)
	req.SetBasicAuth("prometheus", "test-secret")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "ws_server_clients 1") {
		t.Fatalf("valid auth status=%d body=%q", resp.StatusCode, string(body))
	}
}

func TestMTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	certs := makeCerts(t)
	t.Setenv("METRICSADMIN_TEST_PASSWORD", "test-secret")
	srv, err := Start(&Config{
		Enabled:          true,
		Addr:             "127.0.0.1:0",
		Path:             "/metrics",
		TLSCertFile:      certs.serverCert,
		TLSKeyFile:       certs.serverKey,
		ClientCAFile:     certs.caFile,
		RequireMTLS:      true,
		BasicAuthUser:    "prometheus",
		BasicAuthPassEnv: "METRICSADMIN_TEST_PASSWORD",
	}, fakeSource{stats: ws.ServerStats{Clients: 2}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(ctx) }()
	url := "https://" + srv.Addr() + "/metrics"

	// 无客户端证书：TLS 握手失败
	clientNoCert := tlsHTTPClient(t, certs.caPEM, "", "")
	if resp, err := clientNoCert.Get(url); err == nil {
		_ = resp.Body.Close()
		t.Fatal("request without client certificate should fail TLS handshake")
	}

	// 有效客户端证书 + 正确 Basic Auth
	clientMTLS := tlsHTTPClient(t, certs.caPEM, certs.clientCert, certs.clientKey)
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.SetBasicAuth("prometheus", "test-secret")
	resp, err := clientMTLS.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "ws_server_clients 2") ||
		!strings.Contains(string(body), "ws_server_writer_pool_workers") {
		t.Fatalf("mTLS valid request status=%d body=%q", resp.StatusCode, string(body))
	}

	// 有客户端证书但 Basic Auth 缺失/错误
	badReq, _ := http.NewRequest(http.MethodGet, url, nil)
	resp, err = clientMTLS.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("mTLS without basic auth status=%d", resp.StatusCode)
	}
}

func TestTLSClientCAOptional(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	certs := makeCerts(t)
	// ClientCAFile 配置但 RequireMTLS=false：允许无客户端证书（VerifyClientCertIfGiven）
	srv, err := Start(&Config{
		Enabled:      true,
		Addr:         "127.0.0.1:0",
		Path:         "/metrics",
		TLSCertFile:  certs.serverCert,
		TLSKeyFile:   certs.serverKey,
		ClientCAFile: certs.caFile,
		RequireMTLS:  false,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(ctx) }()
	client := tlsHTTPClient(t, certs.caPEM, "", "")
	resp, err := client.Get("https://" + srv.Addr() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("optional client cert status=%d", resp.StatusCode)
	}
}

func TestServeDropsErrorWhenChannelFull(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("previous serve error")
	errCh := make(chan error, 1)
	errCh <- sentinel
	s := &Server{
		http:  &http.Server{Handler: http.NewServeMux()},
		lis:   lis,
		errCh: errCh,
	}
	done := make(chan struct{})
	go func() {
		s.serve()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("serve blocked on full error channel")
	}
	if got := <-errCh; !errors.Is(got, sentinel) {
		t.Fatalf("buffered error = %v, want %v", got, sentinel)
	}
}
