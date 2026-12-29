package main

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
	"os"
	"path/filepath"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

type mtlsTestPKI struct {
	caCert     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func writeTestPEM(t *testing.T, dir, name, blockType string, der []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeECKeyPEM(t *testing.T, dir, name string, key *ecdsa.PrivateKey) string {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return writeTestPEM(t, dir, name, "EC PRIVATE KEY", der)
}

func newMTLSTestPKI(t *testing.T) *mtlsTestPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "wsx-loadtest-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "wsx-mtls.test"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost", "wsx-mtls.test"},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTmpl, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "wsx-loadtest-client"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTmpl, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}

	return &mtlsTestPKI{
		caCert:     writeTestPEM(t, dir, "ca.pem", "CERTIFICATE", caDER),
		serverCert: writeTestPEM(t, dir, "server.pem", "CERTIFICATE", serverDER),
		serverKey:  writeECKeyPEM(t, dir, "server.key", serverKey),
		clientCert: writeTestPEM(t, dir, "client.pem", "CERTIFICATE", clientDER),
		clientKey:  writeECKeyPEM(t, dir, "client.key", clientKey),
	}
}

func TestMTLSFlagParsingAndValidation(t *testing.T) {
	pki := newMTLSTestPKI(t)

	cfg, err := parseConfig([]string{
		"-role", "client",
		"-profile", "performance",
		"-server-url", "wss://127.0.0.1:18443/",
		"-mode", "ramp", "-stages", "1", "-hold", "1s",
		"-client-ca", pki.caCert,
		"-client-cert", pki.clientCert,
		"-client-key", pki.clientKey,
		"-server-name", "wsx-mtls.test",
	})
	if err != nil {
		t.Fatalf("parse client mTLS flags: %v", err)
	}
	if cfg.clientCAFile != pki.caCert || cfg.clientCertFile != pki.clientCert ||
		cfg.clientKeyFile != pki.clientKey || cfg.serverName != "wsx-mtls.test" || cfg.mtls {
		t.Fatalf("unexpected parsed client config: %+v", cfg)
	}

	cfg, err = parseConfig([]string{
		"-role", "server",
		"-profile", "performance",
		"-mtls", "-client-ca", pki.caCert,
		"-cert", pki.serverCert, "-key", pki.serverKey,
	})
	if err != nil {
		t.Fatalf("parse server mtls flags: %v", err)
	}
	if !cfg.mtls || cfg.clientCAFile != pki.caCert {
		t.Fatalf("unexpected parsed server config: %+v", cfg)
	}

	cfg, err = parseConfig([]string{
		"-role", "all",
		"-profile", "performance",
		"-mode", "ramp", "-stages", "1", "-hold", "1s",
		"-mtls", "-client-ca", pki.caCert,
		"-client-cert", pki.clientCert, "-client-key", pki.clientKey,
		"-server-name", "wsx-mtls.test",
		"-cert", pki.serverCert, "-key", pki.serverKey,
	})
	if err != nil {
		t.Fatalf("parse all mtls flags: %v", err)
	}
	if !cfg.mtls || cfg.clientCertFile == "" || cfg.serverName != "wsx-mtls.test" {
		t.Fatalf("unexpected parsed all config: %+v", cfg)
	}

	base := []string{"-profile", "performance", "-mode", "load"}
	baseClient := []string{"-role", "client", "-profile", "performance", "-server-url", "wss://127.0.0.1:18443/", "-mode", "load"}
	invalid := []struct {
		name string
		args []string
	}{
		{"client-cert only", append(append([]string(nil), baseClient...), "-client-cert", pki.clientCert)},
		{"client-key only", append(append([]string(nil), baseClient...), "-client-key", pki.clientKey)},
		{"client cert on server", append(append([]string(nil), base...), "-role", "server", "-client-cert", pki.clientCert, "-client-key", pki.clientKey)},
		{"server-name on server", append(append([]string(nil), base...), "-role", "server", "-server-name", "wsx-mtls.test")},
		{"blank server-name", append(append([]string(nil), baseClient...), "-server-name", "   ")},
		{"blank client-ca", append(append([]string(nil), baseClient...), "-client-ca", "   ")},
		{"mtls on client", append(append([]string(nil), baseClient...), "-mtls", "-client-ca", pki.caCert)},
		{"mtls missing client-ca", append(append([]string(nil), base...), "-role", "server", "-mtls")},
		{"mtls all missing client identity", append(append([]string(nil), base...), "-role", "all", "-mtls", "-client-ca", pki.caCert)},
		{"server client-ca without mtls", append(append([]string(nil), base...), "-role", "server", "-client-ca", pki.caCert)},
	}
	for _, tc := range invalid {
		if _, err := parseConfig(tc.args); err == nil {
			t.Errorf("%s: expected parse error", tc.name)
		}
	}
}

func TestBuildClientTLSConfigWithMTLSFlags(t *testing.T) {
	pki := newMTLSTestPKI(t)
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.pem")
	badPEM := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(badPEM, []byte("not pem"), 0o644); err != nil {
		t.Fatal(err)
	}

	if cfg, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, false, &config{serverName: "wsx-mtls.test"}); err != nil || cfg != nil {
		t.Fatalf("non-TLS config = %v,%v", cfg, err)
	}
	// cfg == nil keeps the legacy RootCAs source behavior.
	if cfg, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, nil); err != nil || cfg == nil || cfg.RootCAs == nil || cfg.ServerName != "" {
		t.Fatalf("legacy TLS config = %+v,%v", cfg, err)
	}
	// -client-ca overrides RootCAs; the server cert path is not read.
	cfg, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: missing}, true, &config{
		clientCAFile:   pki.caCert,
		clientCertFile: pki.clientCert,
		clientKeyFile:  pki.clientKey,
		serverName:     "wsx-mtls.test",
	})
	if err != nil {
		t.Fatalf("mTLS client TLS config: %v", err)
	}
	if cfg.RootCAs == nil || cfg.ServerName != "wsx-mtls.test" || len(cfg.Certificates) != 1 || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("unexpected TLS config: %+v", cfg)
	}
	// Fallback to wsCfg cert when -client-ca is unset while still setting SNI.
	if cfg, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{serverName: "wsx-mtls.test"}); err != nil || cfg == nil || cfg.ServerName != "wsx-mtls.test" || len(cfg.Certificates) != 0 {
		t.Fatalf("fallback TLS config = %+v,%v", cfg, err)
	}
	if _, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{clientCAFile: missing}); err == nil {
		t.Fatal("missing client-ca should fail")
	}
	if _, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{clientCAFile: badPEM}); err == nil {
		t.Fatal("invalid client-ca PEM should fail")
	}
	if _, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{
		clientCAFile:   pki.caCert,
		clientCertFile: missing,
		clientKeyFile:  pki.clientKey,
	}); err == nil {
		t.Fatal("missing client cert/key should fail")
	}
}

func TestBuildServerMTLSConfig(t *testing.T) {
	pki := newMTLSTestPKI(t)
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.pem")
	badPEM := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(badPEM, []byte("not pem"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := buildServerMTLSConfig(missing, pki.serverKey, pki.caCert); err == nil {
		t.Fatal("missing server cert should fail")
	}
	if _, err := buildServerMTLSConfig(pki.serverCert, pki.serverKey, missing); err == nil {
		t.Fatal("missing client CA should fail")
	}
	if _, err := buildServerMTLSConfig(pki.serverCert, pki.serverKey, badPEM); err == nil {
		t.Fatal("invalid client CA PEM should fail")
	}
	cfg, err := buildServerMTLSConfig(pki.serverCert, pki.serverKey, pki.caCert)
	if err != nil {
		t.Fatalf("build server mTLS config: %v", err)
	}
	if len(cfg.Certificates) != 1 || cfg.ClientCAs == nil || cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("unexpected server TLS config: %+v", cfg)
	}
}

func TestSetupEnvWithServerTLSConfigAndError(t *testing.T) {
	pki := newMTLSTestPKI(t)
	srvTLS, err := buildServerMTLSConfig(pki.serverCert, pki.serverKey, pki.caCert)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	addr := freeTCPAddr(t)
	e, err := setupEnvWithServerTLS(ctx, &ws.WSConfig{
		Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto",
	}, "wss://"+addr+"/", true, nil, srvTLS, nil, testLoadLogger(), "server")
	if err != nil {
		t.Fatalf("setupEnvWithServerTLS: %v", err)
	}
	stopEnvServer(e)

	oldSet := setTLSConfigFn
	setTLSConfigFn = func(*ws.Server, *tls.Config) error { return errors.New("set tls boom") }
	defer func() { setTLSConfigFn = oldSet }()
	addr2 := freeTCPAddr(t)
	if _, err := setupEnvWithServerTLS(ctx, &ws.WSConfig{
		Addr: addr2, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto",
	}, "wss://"+addr2+"/", true, nil, srvTLS, nil, testLoadLogger(), "server"); err == nil {
		t.Fatal("SetTLSConfig error should propagate")
	}
}

func TestRunMTLSFlagErrorBranches(t *testing.T) {
	pki := newMTLSTestPKI(t)
	ctx := context.Background()
	dir := t.TempDir()
	minCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:0"}`)
	perfCfg := "../../example/config.performance.json"
	missing := filepath.Join(dir, "missing.pem")

	// -mtls without TLS cert/key.
	if code := run(ctx, []string{
		"-role", "server", "-profile", "performance", "-config", perfCfg,
		"-listen", freeTCPAddr(t), "-mtls", "-client-ca", pki.caCert, "-server-duration", "10ms",
	}); code != 2 {
		t.Fatalf("mtls missing server cert/key code=%d", code)
	}

	clientBase := []string{
		"-role", "client", "-profile", "performance", "-config", minCfg,
		"-server-url", "ws://127.0.0.1:1/", "-mode", "load",
		"-clients", "1", "-duration", "1ms", "-rate", "1",
	}
	if code := run(ctx, append(append([]string(nil), clientBase...), "-server-name", "wsx-mtls.test")); code != 2 {
		t.Fatalf("non-TLS server-name code=%d", code)
	}
	if code := run(ctx, append(append([]string(nil), clientBase...), "-client-cert", pki.clientCert, "-client-key", pki.clientKey)); code != 2 {
		t.Fatalf("non-TLS client cert/key code=%d", code)
	}
	if code := run(ctx, append(append([]string(nil), clientBase...), "-client-ca", pki.caCert)); code != 2 {
		t.Fatalf("non-TLS client-ca code=%d", code)
	}

	// buildServerMTLSConfig error path in run.
	if code := run(ctx, []string{
		"-role", "server", "-profile", "performance", "-config", perfCfg,
		"-listen", freeTCPAddr(t), "-cert", pki.serverCert, "-key", pki.serverKey,
		"-mtls", "-client-ca", missing, "-server-duration", "10ms",
	}); code != 1 {
		t.Fatalf("run server mtls bad client-ca code=%d", code)
	}

	// Client TLS identity load error path in run.
	if code := run(ctx, []string{
		"-role", "client", "-profile", "performance", "-config", perfCfg,
		"-server-url", "wss://127.0.0.1:1/", "-mode", "load",
		"-clients", "1", "-duration", "1ms", "-rate", "1",
		"-client-ca", pki.caCert, "-client-cert", missing, "-client-key", missing,
	}); code != 1 {
		t.Fatalf("run client missing cert code=%d", code)
	}
}

func TestMTLSAndSNIHandshakeEnforcement(t *testing.T) {
	pki := newMTLSTestPKI(t)
	rogue := newMTLSTestPKI(t)
	ctx := context.Background()
	addr := freeTCPAddr(t)
	srvTLS, err := buildServerMTLSConfig(pki.serverCert, pki.serverKey, pki.caCert)
	if err != nil {
		t.Fatal(err)
	}
	srvEnv, err := setupEnvWithServerTLS(ctx, &ws.WSConfig{
		Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto",
	}, "wss://"+addr+"/", true, nil, srvTLS, nil, testLoadLogger(), "server")
	if err != nil {
		t.Fatalf("setup mTLS server: %v", err)
	}
	defer stopEnvServer(srvEnv)

	newClientEnv := func(tlsCfg *tls.Config) *env {
		return setupClientEnv(ctx, &ws.WSConfig{
			HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto",
		}, "wss://"+addr+"/", true, tlsCfg, nil, testLoadLogger())
	}

	validTLS, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{
		clientCAFile:   pki.caCert,
		clientCertFile: pki.clientCert,
		clientKeyFile:  pki.clientKey,
		serverName:     "wsx-mtls.test",
	})
	if err != nil {
		t.Fatal(err)
	}
	cli := newClientEnv(validTLS)
	c, err := cli.dialClient(ctx, 1001, false)
	if err != nil {
		t.Fatalf("mTLS+SNI dial failed: %v", err)
	}
	if timedOut := cli.waitAuth(1, time.Second); timedOut {
		_ = c.Close()
		t.Fatal("mTLS+SNI client auth timed out")
	}
	_ = c.Close()

	// No client certificate must be rejected by the mTLS server.
	noCertTLS, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{
		clientCAFile: pki.caCert,
		serverName:   "wsx-mtls.test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c2, err := newClientEnv(noCertTLS).dialClient(ctx, 1002, false); err == nil {
		_ = c2.Close()
		t.Fatal("client without certificate should be rejected")
	}

	// Client certificate signed by an untrusted CA must be rejected.
	rogueTLS, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{
		clientCAFile:   pki.caCert,
		clientCertFile: rogue.clientCert,
		clientKeyFile:  rogue.clientKey,
		serverName:     "wsx-mtls.test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c3, err := newClientEnv(rogueTLS).dialClient(ctx, 1003, false); err == nil {
		_ = c3.Close()
		t.Fatal("client certificate from untrusted CA should be rejected")
	}

	// Without -server-name the IP host fails verification because the server
	// certificate only carries DNS SANs (localhost, wsx-mtls.test).
	noSNITLS, err := buildClientTLSConfigWithFlags(&ws.WSConfig{TLSCertFile: pki.serverCert}, true, &config{
		clientCAFile:   pki.caCert,
		clientCertFile: pki.clientCert,
		clientKeyFile:  pki.clientKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	if c4, err := newClientEnv(noSNITLS).dialClient(ctx, 1004, false); err == nil {
		_ = c4.Close()
		t.Fatal("client without SNI override should fail hostname verification")
	}
}

func TestRunMTLSServerAndClientEndToEnd(t *testing.T) {
	pki := newMTLSTestPKI(t)
	dir := t.TempDir()
	minCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:0","max_connections":100,"heartbeat_time_seconds":30,"auth_timeout_seconds":5}`)
	addr := freeTCPAddr(t)

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan int, 1)
	go func() {
		serverDone <- run(serverCtx, []string{
			"-role", "server", "-profile", "performance", "-config", minCfg,
			"-listen", addr, "-cert", pki.serverCert, "-key", pki.serverKey,
			"-mtls", "-client-ca", pki.caCert,
			"-stats-interval", "0", "-broadcast-interval", "30ms",
			"-out", filepath.Join(dir, "server.json"),
		})
	}()

	ready := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !ready {
		select {
		case code := <-serverDone:
			cancelServer()
			t.Fatalf("mTLS server exited early code=%d", code)
		default:
		}
		conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			ready = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !ready {
		cancelServer()
		<-serverDone
		t.Fatal("mTLS server did not listen in time")
	}

	clientCode := run(context.Background(), []string{
		"-role", "client", "-profile", "performance", "-config", minCfg,
		"-server-url", "wss://" + addr + "/",
		"-client-ca", pki.caCert, "-client-cert", pki.clientCert, "-client-key", pki.clientKey,
		"-server-name", "wsx-mtls.test",
		"-mode", "load", "-clients", "4", "-duration", "300ms", "-rate", "50",
		"-broadcast-interval", "30ms", "-out", filepath.Join(dir, "client.json"),
	})
	cancelServer()
	select {
	case code := <-serverDone:
		if code != 0 {
			t.Fatalf("mTLS server run code=%d", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("mTLS server did not stop")
	}
	if clientCode != 0 {
		t.Fatalf("mTLS client run code=%d", clientCode)
	}
}

func TestBuildServerMTLSConfigDynamicCertificateReload(t *testing.T) {
	pki := newMTLSTestPKI(t)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	certData, err := os.ReadFile(pki.serverCert)
	if err != nil {
		t.Fatal(err)
	}
	keyData, err := os.ReadFile(pki.serverKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, certData, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyData, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := buildServerMTLSConfig(certPath, keyPath, pki.caCert)
	if err != nil {
		t.Fatalf("build server mTLS config: %v", err)
	}
	if cfg.GetCertificate == nil {
		t.Fatal("mTLS config should provide dynamic GetCertificate for file reload")
	}
	got, err := cfg.GetCertificate(&tls.ClientHelloInfo{ServerName: "wsx-mtls.test"})
	if err != nil || got == nil || len(got.Certificate) == 0 {
		t.Fatalf("GetCertificate initial load = %v, %v", got, err)
	}
	// 文件缺失时新连接握手取得证书应返回错误（旧连接不受影响由 TLS 层保证）。
	if err := os.Remove(keyPath); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{ServerName: "wsx-mtls.test"}); err == nil {
		t.Fatal("GetCertificate should fail after key file removed")
	}
}
