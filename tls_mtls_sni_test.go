package ws

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func mtlsSNINewCA(t *testing.T, cn string, serial int64) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-2 * time.Hour),
		NotAfter:              time.Now().Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func mtlsSNILeafCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, serial int64, dnsNames []string, ips []net.IP, usages []x509.ExtKeyUsage, notBefore, notAfter time.Time) (tls.Certificate, []byte, []byte) {
	t.Helper()
	if notBefore.IsZero() {
		notBefore = time.Now().Add(-time.Hour)
	}
	if notAfter.IsZero() {
		notAfter = time.Now().Add(time.Hour)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, certPEM, keyPEM
}

func mtlsSNIPool(certs ...*x509.Certificate) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, cert := range certs {
		pool.AddCert(cert)
	}
	return pool
}

func mtlsSNIDial(addr string, cfg *tls.Config) (*tls.Conn, error) {
	if cfg == nil {
		cfg = &tls.Config{}
	}
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	raw, err := dialer.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, cfg.Clone())
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := conn.Handshake(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func mtlsSNIMustDial(t *testing.T, addr string, cfg *tls.Config) (*tls.Conn, *x509.Certificate) {
	t.Helper()
	conn, err := mtlsSNIDial(addr, cfg)
	if err != nil {
		t.Fatalf("TLS dial %s failed: %v", addr, err)
	}
	certs := conn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		_ = conn.Close()
		t.Fatal("TLS dial returned no peer certificate")
	}
	return conn, certs[0]
}

// mtlsSNIExpectFailure 处理 TLS 1.3 下客户端可能在收到服务端 client-cert alert 前
// 完成本地 Handshake 的情况：握手成功时再通过读写探测确认连接被拒绝。
func mtlsSNIExpectFailure(t *testing.T, addr string, cfg *tls.Config) error {
	t.Helper()
	conn, err := mtlsSNIDial(addr, cfg)
	if err == nil {
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, writeErr := conn.Write([]byte("GET / HTTP/1.1\r\nHost: probe\r\nConnection: close\r\n\r\n")); writeErr != nil {
			err = writeErr
		} else {
			buf := make([]byte, 64)
			if _, readErr := conn.Read(buf); readErr != nil {
				err = readErr
			} else {
				t.Fatal("expected TLS rejection but connection returned data")
			}
		}
	}
	if err == nil {
		t.Fatal("expected TLS handshake failure")
	}
	if strings.Contains(err.Error(), "tls required") {
		t.Fatalf("TLS auth/handshake failure misclassified as plaintext RequireTLS: %v", err)
	}
	return err
}

func mtlsSNINewServer(t *testing.T, cfg *WSConfig, custom *tls.Config, clk clock.Clock) *Server {
	t.Helper()
	if cfg.ServerID == 0 {
		cfg.ServerID = 1
	}
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:0"
	}
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.HttpServer.ErrorLog = log.New(io.Discard, "", 0)
	if clk != nil {
		srv.clock = clk
	}
	if custom != nil {
		if err := srv.SetTLSConfig(custom); err != nil {
			t.Fatalf("SetTLSConfig: %v", err)
		}
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return srv
}

func mtlsSNIStartServer(t *testing.T, cfg *WSConfig, custom *tls.Config) *Server {
	t.Helper()
	srv := mtlsSNINewServer(t, cfg, custom, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func mtlsSNIWaitCondition(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", msg)
		}
		time.Sleep(time.Millisecond)
	}
}

func mtlsSNIAssertConnAlive(t *testing.T, conn *tls.Conn) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: keepalive\r\n\r\n")); err != nil {
		t.Fatalf("existing TLS connection write failed: %v", err)
	}
	buf := make([]byte, 128)
	n, err := conn.Read(buf)
	if err != nil || n == 0 {
		t.Fatalf("existing TLS connection read failed: n=%d err=%v", n, err)
	}
	_ = conn.SetDeadline(time.Time{})
}

func mtlsSNIHTTPDo(t *testing.T, client *http.Client, target string, headers map[string]string) (int, string, error) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, string(body), nil
}

func mtlsSNIExpectHTTPAuthFailure(t *testing.T, addr string, cfg *tls.Config) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   cfg,
	}}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		if strings.Contains(err.Error(), "tls required") {
			t.Fatalf("mTLS auth failure misclassified as plaintext RequireTLS: %v", err)
		}
		return
	}
	defer resp.Body.Close()
	bodyBytes, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusForbidden && strings.Contains(string(bodyBytes), "tls required") {
		t.Fatalf("mTLS auth failure misclassified as plaintext RequireTLS: code=%d body=%q", resp.StatusCode, bodyBytes)
	}
	t.Fatalf("expected mTLS auth failure, got code=%d body=%q", resp.StatusCode, bodyBytes)
}

func TestCustomTLSConfigSNISelectionAndPriority(t *testing.T) {
	ca, caKey := mtlsSNINewCA(t, "sni-ca", 1)
	certA, _, _ := mtlsSNILeafCert(t, ca, caKey, "sni-a", 2, []string{"a.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	certB, _, _ := mtlsSNILeafCert(t, ca, caKey, "sni-b", 3, []string{"b.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	filePEM, fileKeyPEM := genReloadTestCert(t, "file-cert", 4)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, filePEM, fileKeyPEM, time.Unix(600, 0))

	// 标准库 Certificates 多证书 SNI 选择：匹配项返回对应证书；
	// 未知 SNI 与空 ServerName 按 Go 标准语义回退到首个兼容证书。
	srvBuiltin := mtlsSNIStartServer(t, &WSConfig{}, &tls.Config{Certificates: []tls.Certificate{certA, certB}})
	for _, tc := range []struct {
		serverName string
		wantCN     string
	}{
		{"a.example", "sni-a"},
		{"b.example", "sni-b"},
		{"unknown.example", "sni-a"},
		{"", "sni-a"},
	} {
		conn, peer := mtlsSNIMustDial(t, srvBuiltin.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: tc.serverName})
		if peer.Subject.CommonName != tc.wantCN {
			_ = conn.Close()
			t.Fatalf("builtin Certificates SNI=%q CN=%q want %q", tc.serverName, peer.Subject.CommonName, tc.wantCN)
		}
		_ = conn.Close()
	}

	// GetCertificate 按 ClientHelloInfo.ServerName 动态选证书；未知 SNI 明确拒绝。
	var mu sync.Mutex
	var seen []string
	getCert := func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		mu.Lock()
		seen = append(seen, hello.ServerName)
		mu.Unlock()
		switch hello.ServerName {
		case "a.example":
			return &certA, nil
		case "b.example":
			return &certB, nil
		case "":
			return &certA, nil
		default:
			return nil, fmt.Errorf("unknown sni %q", hello.ServerName)
		}
	}
	custom := &tls.Config{
		GetCertificate:     getCert,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil },
	}
	srvCustom := mtlsSNIStartServer(t, &WSConfig{
		TLSCertFile:              certPath,
		TLSKeyFile:               keyPath,
		TLSReloadIntervalSeconds: 1,
	}, custom)
	if got := srvCustom.tlsReloadWatchers.Load(); got != 0 {
		t.Fatalf("custom TLS config watcher count=%d want 0", got)
	}
	for _, tc := range []struct {
		serverName string
		wantCN     string
	}{
		{"a.example", "sni-a"},
		{"b.example", "sni-b"},
		{"", "sni-a"},
	} {
		conn, peer := mtlsSNIMustDial(t, srvCustom.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: tc.serverName})
		if peer.Subject.CommonName != tc.wantCN {
			_ = conn.Close()
			t.Fatalf("GetCertificate SNI=%q CN=%q want %q", tc.serverName, peer.Subject.CommonName, tc.wantCN)
		}
		_ = conn.Close()
	}
	_ = mtlsSNIExpectFailure(t, srvCustom.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: "unknown.example"})
	mu.Lock()
	gotSeen := append([]string(nil), seen...)
	mu.Unlock()
	for _, want := range []string{"a.example", "b.example", "", "unknown.example"} {
		found := false
		for _, s := range gotSeen {
			if s == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("GetCertificate did not observe ServerName %q in %v", want, gotSeen)
		}
	}

	// 文件模式下自定义 TLS 配置优先：ReloadTLSCert 安全拒绝且不覆盖回调或证书。
	fileC, fileKeyC := genReloadTestCert(t, "file-cert-c", 5)
	writeReloadTestFiles(t, certPath, keyPath, fileC, fileKeyC, time.Unix(601, 0))
	err := srvCustom.ReloadTLSCert()
	if err == nil {
		t.Fatal("ReloadTLSCert should conflict with custom TLS config")
	}
	var werr *Error
	if !errors.As(err, &werr) || werr.Category != ErrorCategoryServer || werr.Code != ErrorCodeConflict {
		t.Fatalf("ReloadTLSCert conflict err=%+v", err)
	}
	if srvCustom.tlsCertSlot.Load() != nil {
		t.Fatal("custom TLS config should not populate file certificate slot")
	}
	stored := srvCustom.customTLSConfig()
	if stored == nil || stored.GetCertificate == nil || stored.GetConfigForClient == nil {
		t.Fatalf("custom TLS callbacks lost after reload conflict: %+v", stored)
	}
	conn, peer := mtlsSNIMustDial(t, srvCustom.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: "a.example"})
	if peer.Subject.CommonName != "sni-a" {
		_ = conn.Close()
		t.Fatalf("custom cert after reload conflict CN=%q", peer.Subject.CommonName)
	}
	_ = conn.Close()
}

func TestSetTLSConfigDeepCopyIsolation(t *testing.T) {
	ca, caKey := mtlsSNINewCA(t, "deep-ca", 10)
	serverCert, _, _ := mtlsSNILeafCert(t, ca, caKey, "deep-server", 11, []string{"deep.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	serverCert.OCSPStaple = []byte{7, 8}
	serverCert.SignedCertificateTimestamps = [][]byte{{9, 10}}
	callerCert := cloneServerTLSCertificate(serverCert)
	otherCA, _ := mtlsSNINewCA(t, "deep-other-ca", 12)
	noLeafCert := tls.Certificate{
		Certificate:                 [][]byte{{1, 2, 3}},
		OCSPStaple:                  []byte{4, 5},
		SignedCertificateTimestamps: [][]byte{{6}},
	}

	caller := &tls.Config{
		ClientAuth:         tls.RequireAndVerifyClientCert,
		ClientCAs:          mtlsSNIPool(ca),
		RootCAs:            mtlsSNIPool(ca),
		Certificates:       []tls.Certificate{callerCert, noLeafCert},
		NextProtos:         []string{"ws", "http/1.1"},
		CipherSuites:       []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
		CurvePreferences:   []tls.CurveID{tls.X25519, tls.CurveP256},
		NameToCertificate:  map[string]*tls.Certificate{"deep.example": &callerCert, "nil.example": nil},
		GetCertificate:     func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &serverCert, nil },
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil },
		VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error {
			return nil
		},
		VerifyConnection: func(tls.ConnectionState) error { return nil },
	}
	srv, err := NewServer(context.Background(), &WSConfig{Addr: "127.0.0.1:0"}, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.SetTLSConfig(caller); err != nil {
		t.Fatal(err)
	}

	savedDER := append([]byte(nil), callerCert.Certificate[0]...)
	savedRaw := append([]byte(nil), callerCert.Leaf.Raw...)
	savedCN := callerCert.Leaf.Subject.CommonName
	savedDNS := append([]string(nil), callerCert.Leaf.DNSNames...)

	// 修改调用方配置的所有可变字段/切片/证书池/映射与回调字段。
	caller.Certificates[0].Certificate[0][0] ^= 0xff
	caller.Certificates[0].OCSPStaple[0] ^= 0xff
	caller.Certificates[0].SignedCertificateTimestamps[0][0] ^= 0xff
	caller.Certificates[0].Leaf.Raw[0] ^= 0xff
	caller.Certificates[0].Leaf.DNSNames[0] = "mutated.example"
	caller.Certificates[0] = tls.Certificate{}
	caller.Certificates = append(caller.Certificates, tls.Certificate{})
	caller.MinVersion = tls.VersionTLS13
	caller.ClientAuth = tls.NoClientCert
	caller.NextProtos[0] = "mutated"
	caller.CipherSuites[0] = 0
	caller.CurvePreferences[0] = tls.CurveP256
	caller.NameToCertificate["deep.example"] = nil
	caller.NameToCertificate["new.example"] = &noLeafCert
	caller.GetCertificate = nil
	caller.GetConfigForClient = nil
	caller.VerifyPeerCertificate = nil
	caller.VerifyConnection = nil
	caller.ClientCAs.AddCert(otherCA)
	caller.RootCAs.AddCert(otherCA)
	caller.ClientCAs = nil
	caller.RootCAs = nil

	stored := srv.customTLSConfig()
	if stored == nil {
		t.Fatal("stored custom TLS config is nil")
	}
	if stored.MinVersion != tls.VersionTLS12 {
		t.Fatalf("stored MinVersion=%x want TLS1.2 default", stored.MinVersion)
	}
	if stored.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("stored ClientAuth=%d", stored.ClientAuth)
	}
	if stored.ClientCAs == nil || len(stored.ClientCAs.Subjects()) != 1 {
		t.Fatal("stored ClientCAs leaked caller pool mutation")
	}
	if stored.RootCAs == nil || len(stored.RootCAs.Subjects()) != 1 {
		t.Fatal("stored RootCAs leaked caller pool mutation")
	}
	if len(stored.Certificates) != 2 {
		t.Fatalf("stored Certificates len=%d want 2", len(stored.Certificates))
	}
	if !bytes.Equal(stored.Certificates[0].Certificate[0], savedDER) {
		t.Fatal("stored certificate DER leaked caller mutation")
	}
	if stored.Certificates[0].OCSPStaple[0] != 7 || stored.Certificates[0].SignedCertificateTimestamps[0][0] != 9 {
		t.Fatal("stored certificate metadata leaked caller mutation")
	}
	if stored.Certificates[0].Leaf == nil || !bytes.Equal(stored.Certificates[0].Leaf.Raw, savedRaw) ||
		stored.Certificates[0].Leaf.Subject.CommonName != savedCN || len(stored.Certificates[0].Leaf.DNSNames) == 0 ||
		stored.Certificates[0].Leaf.DNSNames[0] != savedDNS[0] {
		t.Fatal("stored Leaf leaked caller mutation")
	}
	if stored.Certificates[1].Leaf != nil || stored.Certificates[1].Certificate[0][0] != 1 {
		t.Fatal("certificate without Leaf not cloned correctly")
	}
	if len(stored.NextProtos) != 2 || stored.NextProtos[0] != "ws" {
		t.Fatalf("stored NextProtos=%v", stored.NextProtos)
	}
	if len(stored.CipherSuites) != 1 || stored.CipherSuites[0] != tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 {
		t.Fatalf("stored CipherSuites=%v", stored.CipherSuites)
	}
	if len(stored.CurvePreferences) != 2 || stored.CurvePreferences[0] != tls.X25519 {
		t.Fatalf("stored CurvePreferences=%v", stored.CurvePreferences)
	}
	if stored.NameToCertificate == nil || stored.NameToCertificate["deep.example"] == nil ||
		stored.NameToCertificate["deep.example"].Leaf.Subject.CommonName != savedCN {
		t.Fatalf("stored NameToCertificate leaked caller mutation: %+v", stored.NameToCertificate)
	}
	if _, ok := stored.NameToCertificate["nil.example"]; !ok {
		t.Fatal("stored NameToCertificate lost nil entry")
	}
	if _, ok := stored.NameToCertificate["new.example"]; ok {
		t.Fatal("stored NameToCertificate gained caller entry")
	}
	if stored.GetCertificate == nil || stored.GetConfigForClient == nil ||
		stored.VerifyPeerCertificate == nil || stored.VerifyConnection == nil {
		t.Fatal("stored custom TLS callbacks were cleared")
	}
	gotCert, err := stored.GetCertificate(&tls.ClientHelloInfo{ServerName: "deep.example"})
	if err != nil || gotCert == nil || gotCert.Leaf == nil || gotCert.Leaf.Subject.CommonName != "deep-server" {
		t.Fatalf("stored GetCertificate callback changed: cert=%v err=%v", gotCert, err)
	}
}

func TestCustomTLSConfigMTLSVerification(t *testing.T) {
	serverCA, serverCAKey := mtlsSNINewCA(t, "mtls-server-ca", 20)
	clientCA, clientCAKey := mtlsSNINewCA(t, "mtls-client-ca", 21)
	wrongCA, wrongCAKey := mtlsSNINewCA(t, "mtls-wrong-ca", 22)
	serverCert, _, _ := mtlsSNILeafCert(t, serverCA, serverCAKey, "mtls-server", 23, []string{"server.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	goodClient, _, _ := mtlsSNILeafCert(t, clientCA, clientCAKey, "mtls-client-good", 24, nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, time.Time{}, time.Time{})
	wrongClient, _, _ := mtlsSNILeafCert(t, wrongCA, wrongCAKey, "mtls-client-wrong", 25, nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, time.Time{}, time.Time{})

	serverTLS := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    mtlsSNIPool(clientCA),
		Certificates: []tls.Certificate{serverCert},
	}
	srv := mtlsSNIStartServer(t, &WSConfig{}, serverTLS)
	clientBase := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    mtlsSNIPool(serverCA),
		ServerName: "server.example",
	}

	// 正确客户端证书：验证服务端链并成功握手。
	goodCfg := clientBase.Clone()
	goodCfg.Certificates = []tls.Certificate{goodClient}
	conn, peer := mtlsSNIMustDial(t, srv.Addr(), goodCfg)
	state := conn.ConnectionState()
	if peer.Subject.CommonName != "mtls-server" || len(state.VerifiedChains) == 0 {
		_ = conn.Close()
		t.Fatalf("mTLS good handshake peer=%q verifiedChains=%d", peer.Subject.CommonName, len(state.VerifiedChains))
	}
	_ = conn.Close()

	// 无客户端证书：RequireAndVerifyClientCert 拒绝。
	noCertCfg := clientBase.Clone()
	_ = mtlsSNIExpectFailure(t, srv.Addr(), noCertCfg)

	// 错误 CA 签发的客户端证书：服务端 ClientCAs 校验拒绝。
	wrongCfg := clientBase.Clone()
	wrongCfg.Certificates = []tls.Certificate{wrongClient}
	_ = mtlsSNIExpectFailure(t, srv.Addr(), wrongCfg)
}

func TestRequireTLSWithTLSMTLSAndTrustedProxy(t *testing.T) {
	serverCA, serverCAKey := mtlsSNINewCA(t, "req-server-ca", 30)
	clientCA, clientCAKey := mtlsSNINewCA(t, "req-client-ca", 31)
	serverCert, _, _ := mtlsSNILeafCert(t, serverCA, serverCAKey, "req-server", 32, []string{"server.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	goodClient, _, _ := mtlsSNILeafCert(t, clientCA, clientCAKey, "req-client-good", 33, nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, time.Time{}, time.Time{})
	serverPool := mtlsSNIPool(serverCA)
	clientPool := mtlsSNIPool(clientCA)
	plainClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}

	// 明文请求（未启用 TrustProxy）：XFP 被忽略，一律拒绝。
	srvPlain := mtlsSNIStartServer(t, &WSConfig{RequireTLS: true}, nil)
	code, body, err := mtlsSNIHTTPDo(t, plainClient, "http://"+srvPlain.Addr()+"/", nil)
	if err != nil || code != http.StatusForbidden || body != "tls required" {
		t.Fatalf("RequireTLS plain request code=%d body=%q err=%v", code, body, err)
	}
	code, body, err = mtlsSNIHTTPDo(t, plainClient, "http://"+srvPlain.Addr()+"/", map[string]string{"X-Forwarded-Proto": "https"})
	if err != nil || code != http.StatusForbidden || body != "tls required" {
		t.Fatalf("RequireTLS untrusted XFP code=%d body=%q err=%v", code, body, err)
	}

	// TrustProxy 默认信任回环代理：最右非空 XFP=https 满足 RequireTLS（随后缺 Upgrade 返回 400）。
	srvProxy := mtlsSNIStartServer(t, &WSConfig{RequireTLS: true, TrustProxy: true}, nil)
	for _, tc := range []struct {
		xfp      string
		wantCode int
		wantBody string
	}{
		{"", http.StatusForbidden, "tls required"},
		{"http", http.StatusForbidden, "tls required"},
		{"https", http.StatusBadRequest, ""},
		{"HTTPS", http.StatusBadRequest, ""},
		{"http, https", http.StatusBadRequest, ""},
		{"https, http", http.StatusForbidden, "tls required"},
	} {
		headers := map[string]string{}
		if tc.xfp != "" {
			headers["X-Forwarded-Proto"] = tc.xfp
		}
		code, body, err = mtlsSNIHTTPDo(t, plainClient, "http://"+srvProxy.Addr()+"/", headers)
		if err != nil || code != tc.wantCode || body != tc.wantBody {
			t.Fatalf("RequireTLS proxy XFP=%q code=%d body=%q err=%v want=%d/%q", tc.xfp, code, body, err, tc.wantCode, tc.wantBody)
		}
	}

	// 显式 TrustedProxies 排除回环：来自回环的伪造 XFP=https 不生效。
	srvUntrusted := mtlsSNIStartServer(t, &WSConfig{
		RequireTLS:     true,
		TrustProxy:     true,
		TrustedProxies: []string{"10.0.0.0/8"},
	}, nil)
	code, body, err = mtlsSNIHTTPDo(t, plainClient, "http://"+srvUntrusted.Addr()+"/", map[string]string{"X-Forwarded-Proto": "https"})
	if err != nil || code != http.StatusForbidden || body != "tls required" {
		t.Fatalf("RequireTLS excluded proxy code=%d body=%q err=%v", code, body, err)
	}

	// TLS 直连满足 RequireTLS：缺少 Upgrade 返回 400 而非 403 tls required；明文到 TLS 端口被拒绝。
	srvTLS := mtlsSNIStartServer(t, &WSConfig{RequireTLS: true}, &tls.Config{Certificates: []tls.Certificate{serverCert}})
	tlsHTTPClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   &tls.Config{RootCAs: serverPool, ServerName: "server.example"},
	}}
	code, body, err = mtlsSNIHTTPDo(t, tlsHTTPClient, "https://"+srvTLS.Addr()+"/", nil)
	if err != nil || code != http.StatusBadRequest || body != "" {
		t.Fatalf("RequireTLS direct TLS code=%d body=%q err=%v", code, body, err)
	}
	code, body, err = mtlsSNIHTTPDo(t, plainClient, "http://"+srvTLS.Addr()+"/", nil)
	if err == nil && (code != http.StatusBadRequest || strings.Contains(body, "tls required")) {
		t.Fatalf("RequireTLS plaintext to TLS listener should fail at TLS layer, code=%d body=%q", code, body)
	}

	// mTLS + RequireTLS：客户端认证失败保持 TLS 层失败，不误判为明文（不返回 403 tls required）。
	srvMTLS := mtlsSNIStartServer(t, &WSConfig{RequireTLS: true}, &tls.Config{
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientPool,
		Certificates: []tls.Certificate{serverCert},
	})
	mtlsHTTPClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs:      serverPool,
			ServerName:   "server.example",
			Certificates: []tls.Certificate{goodClient},
		},
	}}
	code, body, err = mtlsSNIHTTPDo(t, mtlsHTTPClient, "https://"+srvMTLS.Addr()+"/", nil)
	if err != nil || code != http.StatusBadRequest || body != "" {
		t.Fatalf("RequireTLS mTLS good client code=%d body=%q err=%v", code, body, err)
	}
	wrongClientCA, wrongClientCAKey := mtlsSNINewCA(t, "req-wrong-client-ca", 34)
	wrongClientCert, _, _ := mtlsSNILeafCert(t, wrongClientCA, wrongClientCAKey, "req-client-wrong", 35, nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, time.Time{}, time.Time{})
	mtlsSNIExpectHTTPAuthFailure(t, srvMTLS.Addr(), &tls.Config{
		RootCAs:    serverPool,
		ServerName: "server.example",
	})
	mtlsSNIExpectHTTPAuthFailure(t, srvMTLS.Addr(), &tls.Config{
		RootCAs:      serverPool,
		ServerName:   "server.example",
		Certificates: []tls.Certificate{wrongClientCert},
	})
}

func TestReloadTLSCertFileModeAndCustomMTLSSNIPriority(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	certA, keyA := genReloadTestCert(t, "poll-a", 40)
	certB, keyB := genReloadTestCert(t, "poll-b-longer", 41)
	certC, keyC := genReloadTestCert(t, "poll-c-very-longer", 42)
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(700, 0))

	fake := clock.NewFake(time.Unix(3000, 0))
	srvFile := mtlsSNINewServer(t, &WSConfig{
		TLSCertFile:              certPath,
		TLSKeyFile:               keyPath,
		TLSReloadIntervalSeconds: 1,
	}, nil, fake)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srvFile.Stop(ctx)
	})
	mtlsSNIWaitCondition(t, func() bool { return srvFile.tlsReloadWatchers.Load() == 1 }, "file watcher start")
	oldConnA, peerA := mtlsSNIMustDial(t, srvFile.Addr(), &tls.Config{InsecureSkipVerify: true})
	if peerA.Subject.CommonName != "poll-a" {
		_ = oldConnA.Close()
		t.Fatalf("initial file cert CN=%q", peerA.Subject.CommonName)
	}

	// 轮询热更新：新连接用新证书，旧连接保持可用。
	writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(701, 0))
	fake.Advance(time.Second)
	mtlsSNIWaitCondition(t, func() bool {
		return srvFile.tlsReloadTicks.Load() >= 1 && srvFile.tlsReloadAttempts.Load() >= 1
	}, "watcher reload")
	newConnB, peerB := mtlsSNIMustDial(t, srvFile.Addr(), &tls.Config{InsecureSkipVerify: true})
	if peerB.Subject.CommonName != "poll-b-longer" {
		_ = newConnB.Close()
		t.Fatalf("polling reloaded cert CN=%q", peerB.Subject.CommonName)
	}
	mtlsSNIAssertConnAlive(t, oldConnA)
	_ = oldConnA.Close()
	_ = newConnB.Close()

	// 手动 ReloadTLSCert：再次切换新连接证书，旧连接不断。
	oldConnB, _ := mtlsSNIMustDial(t, srvFile.Addr(), &tls.Config{InsecureSkipVerify: true})
	writeReloadTestFiles(t, certPath, keyPath, certC, keyC, time.Unix(702, 0))
	if err := srvFile.ReloadTLSCert(); err != nil {
		t.Fatalf("manual reload: %v", err)
	}
	newConnC, peerC := mtlsSNIMustDial(t, srvFile.Addr(), &tls.Config{InsecureSkipVerify: true})
	if peerC.Subject.CommonName != "poll-c-very-longer" {
		_ = newConnC.Close()
		t.Fatalf("manual reloaded cert CN=%q", peerC.Subject.CommonName)
	}
	mtlsSNIAssertConnAlive(t, oldConnB)
	_ = oldConnB.Close()
	_ = newConnC.Close()

	// 自定义 mTLS + SNI 配置与文件模式并存：自定义配置优先，watcher 不启动，
	// 手动 ReloadTLSCert 拒绝且不覆盖回调/证书，文件证书变化不影响自定义握手。
	serverCA, serverCAKey := mtlsSNINewCA(t, "prio-server-ca", 43)
	clientCA, clientCAKey := mtlsSNINewCA(t, "prio-client-ca", 44)
	sniA, _, _ := mtlsSNILeafCert(t, serverCA, serverCAKey, "prio-sni-a", 45, []string{"a.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	sniB, _, _ := mtlsSNILeafCert(t, serverCA, serverCAKey, "prio-sni-b", 46, []string{"b.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	goodClient, _, _ := mtlsSNILeafCert(t, clientCA, clientCAKey, "prio-client", 47, nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, time.Time{}, time.Time{})
	custom := &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  mtlsSNIPool(clientCA),
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			switch hello.ServerName {
			case "a.example":
				return &sniA, nil
			case "b.example":
				return &sniB, nil
			default:
				return nil, fmt.Errorf("unknown sni %q", hello.ServerName)
			}
		},
	}
	srvCustom := mtlsSNIStartServer(t, &WSConfig{
		TLSCertFile:              certPath,
		TLSKeyFile:               keyPath,
		TLSReloadIntervalSeconds: 1,
	}, custom)
	if got := srvCustom.tlsReloadWatchers.Load(); got != 0 {
		t.Fatalf("custom mTLS/SNI watcher count=%d want 0", got)
	}
	if srvCustom.tlsCertSlot.Load() != nil {
		t.Fatal("custom mTLS/SNI config should bypass file certificate slot")
	}
	clientBase := &tls.Config{
		RootCAs:      mtlsSNIPool(serverCA),
		ServerName:   "a.example",
		Certificates: []tls.Certificate{goodClient},
	}
	oldCustom, peerCustom := mtlsSNIMustDial(t, srvCustom.Addr(), clientBase)
	if peerCustom.Subject.CommonName != "prio-sni-a" {
		_ = oldCustom.Close()
		t.Fatalf("custom SNI a CN=%q", peerCustom.Subject.CommonName)
	}
	clientB := clientBase.Clone()
	clientB.ServerName = "b.example"
	connB, peerB := mtlsSNIMustDial(t, srvCustom.Addr(), clientB)
	if peerB.Subject.CommonName != "prio-sni-b" {
		_ = connB.Close()
		t.Fatalf("custom SNI b CN=%q", peerB.Subject.CommonName)
	}
	_ = connB.Close()

	// 自定义配置下无客户端证书/未知 SNI 仍被拒绝。
	_ = mtlsSNIExpectFailure(t, srvCustom.Addr(), &tls.Config{RootCAs: mtlsSNIPool(serverCA), ServerName: "a.example"})
	_ = mtlsSNIExpectFailure(t, srvCustom.Addr(), &tls.Config{
		InsecureSkipVerify: true,
		ServerName:         "unknown.example",
		Certificates:       []tls.Certificate{goodClient},
	})

	// 文件证书变化 + 手动 reload：冲突拒绝，不覆盖自定义 SNI/mTLS，旧连接保持可用。
	certD, keyD := genReloadTestCert(t, "poll-d-conflict", 48)
	writeReloadTestFiles(t, certPath, keyPath, certD, keyD, time.Unix(703, 0))
	err := srvCustom.ReloadTLSCert()
	if err == nil {
		t.Fatal("ReloadTLSCert should reject custom mTLS/SNI config")
	}
	var werr *Error
	if !errors.As(err, &werr) || werr.Category != ErrorCategoryServer || werr.Code != ErrorCodeConflict {
		t.Fatalf("custom ReloadTLSCert err=%+v", err)
	}
	afterConflict, peerAfter := mtlsSNIMustDial(t, srvCustom.Addr(), clientBase)
	if peerAfter.Subject.CommonName != "prio-sni-a" {
		_ = afterConflict.Close()
		t.Fatalf("custom SNI after conflict CN=%q", peerAfter.Subject.CommonName)
	}
	mtlsSNIAssertConnAlive(t, oldCustom)
	_ = oldCustom.Close()
	_ = afterConflict.Close()
	stored := srvCustom.customTLSConfig()
	if stored == nil || stored.ClientAuth != tls.RequireAndVerifyClientCert || stored.ClientCAs == nil || stored.GetCertificate == nil {
		t.Fatalf("custom mTLS/SNI config mutated after reload conflict: %+v", stored)
	}
}

func TestTLSHandshakeCertificateAndSNIEdgeCases(t *testing.T) {
	ca, caKey := mtlsSNINewCA(t, "edge-ca", 50)
	otherCA, otherCAKey := mtlsSNINewCA(t, "edge-other-ca", 51)
	expiredCert, _, _ := mtlsSNILeafCert(t, ca, caKey, "edge-expired", 52, []string{"expired.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour))
	goodCert, _, _ := mtlsSNILeafCert(t, ca, caKey, "edge-good", 53, []string{"good.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	otherCert, _, _ := mtlsSNILeafCert(t, ca, caKey, "edge-other", 54, []string{"other.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})
	wrongCACert, _, _ := mtlsSNILeafCert(t, otherCA, otherCAKey, "edge-wrongca", 55, []string{"good.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})

	// 过期证书：严格校验证书链失败（Expired），跳过校验时按标准语义仍可完成握手。
	srvExpired := mtlsSNIStartServer(t, &WSConfig{}, &tls.Config{Certificates: []tls.Certificate{expiredCert}})
	_, err := mtlsSNIDial(srvExpired.Addr(), &tls.Config{RootCAs: mtlsSNIPool(ca), ServerName: "expired.example"})
	if err == nil {
		t.Fatal("expired server certificate should fail verification")
	}
	var cie x509.CertificateInvalidError
	if !errors.As(err, &cie) || cie.Reason != x509.Expired {
		t.Fatalf("expired certificate error=%v", err)
	}
	conn, peer := mtlsSNIMustDial(t, srvExpired.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: "expired.example"})
	if peer.Subject.CommonName != "edge-expired" {
		_ = conn.Close()
		t.Fatalf("expired cert insecure CN=%q", peer.Subject.CommonName)
	}
	_ = conn.Close()

	// 非受信 CA 证书：严格校验失败（UnknownAuthority），跳过校验时握手成功。
	srvWrongCA := mtlsSNIStartServer(t, &WSConfig{}, &tls.Config{Certificates: []tls.Certificate{wrongCACert}})
	_, err = mtlsSNIDial(srvWrongCA.Addr(), &tls.Config{RootCAs: mtlsSNIPool(ca), ServerName: "good.example"})
	if err == nil {
		t.Fatal("wrong CA server certificate should fail verification")
	}
	var uae x509.UnknownAuthorityError
	if !errors.As(err, &uae) {
		t.Fatalf("wrong CA certificate error=%v", err)
	}
	conn, peer = mtlsSNIMustDial(t, srvWrongCA.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: "good.example"})
	if peer.Subject.CommonName != "edge-wrongca" {
		_ = conn.Close()
		t.Fatalf("wrong CA insecure CN=%q", peer.Subject.CommonName)
	}
	_ = conn.Close()

	// SNI 不匹配：客户端严格校验主机名失败；跳过校验时服务端标准语义回退到首个兼容证书。
	srvMulti := mtlsSNIStartServer(t, &WSConfig{}, &tls.Config{Certificates: []tls.Certificate{goodCert, otherCert}})
	conn, peer = mtlsSNIMustDial(t, srvMulti.Addr(), &tls.Config{InsecureSkipVerify: true, ServerName: "missing.example"})
	if peer.Subject.CommonName != "edge-good" {
		_ = conn.Close()
		t.Fatalf("unknown SNI fallback CN=%q want first cert", peer.Subject.CommonName)
	}
	_ = conn.Close()
	_, err = mtlsSNIDial(srvMulti.Addr(), &tls.Config{RootCAs: mtlsSNIPool(ca), ServerName: "missing.example"})
	if err == nil {
		t.Fatal("SNI/hostname mismatch should fail verification")
	}
	var he x509.HostnameError
	if !errors.As(err, &he) {
		t.Fatalf("hostname mismatch error=%v", err)
	}

	// 空 ServerName + 多证书：标准语义回退首个兼容证书。
	conn, peer = mtlsSNIMustDial(t, srvMulti.Addr(), &tls.Config{InsecureSkipVerify: true})
	if peer.Subject.CommonName != "edge-good" {
		_ = conn.Close()
		t.Fatalf("empty SNI fallback CN=%q want first cert", peer.Subject.CommonName)
	}
	_ = conn.Close()

	// 空 ServerName + GetCertificate：回调观察到空值并可按业务拒绝握手。
	var seenEmpty bool
	var mu sync.Mutex
	srvCB := mtlsSNIStartServer(t, &WSConfig{}, &tls.Config{
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if hello.ServerName == "" {
				mu.Lock()
				seenEmpty = true
				mu.Unlock()
				return nil, errors.New("empty server name rejected")
			}
			return &goodCert, nil
		},
	})
	_ = mtlsSNIExpectFailure(t, srvCB.Addr(), &tls.Config{InsecureSkipVerify: true})
	mu.Lock()
	gotEmpty := seenEmpty
	mu.Unlock()
	if !gotEmpty {
		t.Fatal("GetCertificate did not observe empty ServerName")
	}
}

func TestSetTLSConfigConcurrentStartNoRace(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	fileCert, fileKey := genReloadTestCert(t, "race-file", 60)
	writeReloadTestFiles(t, certPath, keyPath, fileCert, fileKey, time.Unix(800, 0))
	ca, caKey := mtlsSNINewCA(t, "race-ca", 61)
	customCert, _, _ := mtlsSNILeafCert(t, ca, caKey, "race-custom", 62, []string{"race.example"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, time.Time{}, time.Time{})

	for i := 0; i < 6; i++ {
		srv, err := NewServer(context.Background(), &WSConfig{
			ServerID:    1,
			Addr:        "127.0.0.1:0",
			TLSCertFile: certPath,
			TLSKeyFile:  keyPath,
		}, covDiscardLogger(), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		custom := &tls.Config{Certificates: []tls.Certificate{customCert}}
		gate := make(chan struct{})
		var wg sync.WaitGroup
		var setErr, startErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-gate
			setErr = srv.SetTLSConfig(custom)
		}()
		go func() {
			defer wg.Done()
			<-gate
			startErr = srv.Start(context.Background())
		}()
		close(gate)
		wg.Wait()
		if startErr != nil {
			t.Fatalf("iteration %d Start: %v", i, startErr)
		}
		if setErr != nil {
			var werr *Error
			if !errors.As(setErr, &werr) || werr.Code != ErrorCodeState {
				_ = srv.Stop(context.Background())
				t.Fatalf("iteration %d SetTLSConfig err=%+v", i, setErr)
			}
		}
		conn, peer := mtlsSNIMustDial(t, srv.Addr(), &tls.Config{InsecureSkipVerify: true})
		wantCN := "race-file"
		if setErr == nil {
			wantCN = "race-custom"
		}
		if peer.Subject.CommonName != wantCN {
			_ = conn.Close()
			_ = srv.Stop(context.Background())
			t.Fatalf("iteration %d setErr=%v cert CN=%q want %q", i, setErr, peer.Subject.CommonName, wantCN)
		}
		_ = conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := srv.Stop(ctx); err != nil {
			cancel()
			t.Fatalf("iteration %d Stop: %v", i, err)
		}
		cancel()
	}
}
