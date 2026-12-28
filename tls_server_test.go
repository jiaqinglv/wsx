package ws

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
)

func TestServerSetTLSConfigAndCustomListen(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.SetTLSConfig(nil); err == nil {
		t.Fatal("nil Server SetTLSConfig should error")
	}

	srv := &Server{}
	if cfg := srv.customTLSConfig(); cfg != nil {
		t.Fatalf("unset custom TLS config = %v", cfg)
	}
	var nilCfgSrv *Server
	if cfg := nilCfgSrv.customTLSConfig(); cfg != nil {
		t.Fatal("nil Server customTLSConfig should be nil")
	}

	// 默认 MinVersion 提升到 TLS 1.2，并深拷贝 Certificates。
	caller := &tls.Config{Certificates: []tls.Certificate{{
		Certificate:                 [][]byte{{1, 2, 3}},
		OCSPStaple:                  []byte{4, 5},
		SignedCertificateTimestamps: [][]byte{{6, 7}},
		Leaf:                        &x509.Certificate{Raw: []byte{8}},
	}}}
	if err := srv.SetTLSConfig(caller); err != nil {
		t.Fatal(err)
	}
	got := srv.customTLSConfig()
	if got == nil || got.MinVersion != tls.VersionTLS12 {
		t.Fatalf("stored TLS config = %+v", got)
	}
	caller.Certificates[0].Certificate[0][0] = 9
	caller.Certificates[0].OCSPStaple[0] = 9
	caller.Certificates[0].SignedCertificateTimestamps[0][0] = 9
	caller.Certificates[0].Leaf.Raw[0] = 9
	again := srv.customTLSConfig()
	if again.Certificates[0].Certificate[0][0] != 1 || again.Certificates[0].OCSPStaple[0] != 4 ||
		again.Certificates[0].SignedCertificateTimestamps[0][0] != 6 || again.Certificates[0].Leaf.Raw[0] != 8 {
		t.Fatalf("SetTLSConfig did not isolate Certificates: %+v", again.Certificates)
	}
	// 返回副本独立，修改不影响已保存配置。
	again.MinVersion = tls.VersionTLS13
	if srv.customTLSConfig().MinVersion != tls.VersionTLS12 {
		t.Fatal("customTLSConfig clone leaked mutation")
	}

	// 显式 MinVersion 保留。
	explicit := &tls.Config{MinVersion: tls.VersionTLS13}
	if err := srv.SetTLSConfig(explicit); err != nil {
		t.Fatal(err)
	}
	if got := srv.customTLSConfig(); got.MinVersion != tls.VersionTLS13 {
		t.Fatalf("explicit MinVersion = %x", got.MinVersion)
	}

	// nil 清除自定义配置。
	if err := srv.SetTLSConfig(nil); err != nil {
		t.Fatal(err)
	}
	if srv.customTLSConfig() != nil {
		t.Fatal("SetTLSConfig(nil) should clear custom config")
	}

	// 非 Created 状态拒绝设置。
	atomic.StoreInt32(&srv.state, serverStateRunning)
	if err := srv.SetTLSConfig(&tls.Config{}); err == nil {
		t.Fatal("SetTLSConfig on running server should error")
	}
	atomic.StoreInt32(&srv.state, serverStateCreated)

	// listen 优先使用自定义 tls.Config。
	listenCfg := &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, nil }}
	if err := srv.SetTLSConfig(listenCfg); err != nil {
		t.Fatal(err)
	}
	ln, err := srv.listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen with custom TLS config: %v", err)
	}
	_ = ln.Close()
}

func TestServerRequestSatisfiesTLS(t *testing.T) {
	var nilSrv *Server
	if nilSrv.requestSatisfiesTLS(nil) {
		t.Fatal("nil request should not satisfy TLS")
	}
	tlsReq := httptest.NewRequest(http.MethodGet, "https://example.com/", nil)
	tlsReq.TLS = &tls.ConnectionState{}
	if !nilSrv.requestSatisfiesTLS(tlsReq) {
		t.Fatal("direct TLS request should satisfy RequireTLS")
	}

	plain := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	if nilSrv.requestSatisfiesTLS(plain) {
		t.Fatal("plain request on nil server should fail")
	}
	noProxy := &Server{cfg: &WSConfig{}}
	if noProxy.requestSatisfiesTLS(plain) {
		t.Fatal("plain request without TrustProxy should fail")
	}

	proxyCfg := &WSConfig{TrustProxy: true}
	proxySrv := &Server{cfg: proxyCfg}
	plain.RemoteAddr = "127.0.0.1:12345"
	if proxySrv.requestSatisfiesTLS(plain) {
		t.Fatal("trusted proxy without XFP should fail")
	}
	plain.Header.Set("X-Forwarded-Proto", "http")
	if proxySrv.requestSatisfiesTLS(plain) {
		t.Fatal("trusted proxy with XFP http should fail")
	}
	plain.Header.Set("X-Forwarded-Proto", "http, https")
	if !proxySrv.requestSatisfiesTLS(plain) {
		t.Fatal("trusted proxy with XFP https should satisfy TLS")
	}
	untrusted := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	untrusted.RemoteAddr = "10.0.0.9:12345"
	untrusted.Header.Set("X-Forwarded-Proto", "https")
	if proxySrv.requestSatisfiesTLS(untrusted) {
		t.Fatal("untrusted proxy XFP https should fail")
	}
}

func TestServerRequireTLSRejectsPlaintextUpgrade(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0", RequireTLS: true}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv := &Server{
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		cfg:         cfg,
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.Header.Set("Upgrade", "websocket")
	rec := httptest.NewRecorder()
	srv.UpgradeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || rec.Body.String() != "tls required" {
		t.Fatalf("RequireTLS reject response code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 满足 TLS 后继续正常流程（无 Upgrade 头返回 400）。
	tlsReq := httptest.NewRequest(http.MethodGet, "https://example.com/", nil)
	tlsReq.TLS = &tls.ConnectionState{}
	rec = httptest.NewRecorder()
	srv.UpgradeHTTP(rec, tlsReq)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("RequireTLS satisfied then missing upgrade code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestMalformedFramePolicies(t *testing.T) {
	// strict：首帧即断开。
	strictSrv := covServer()
	strictSrv.cfg = &WSConfig{MaxMessageSize: 1024, MalformedFramePolicy: "strict"}
	strictSrv.config = strictSrv.cfg
	strict := covNewClient(501, nil, strictSrv)
	strict.SetAuth(true)
	if strict.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil) {
		t.Fatal("strict policy should stop on first malformed frame")
	}
	if strict.GetStatus() != CLOSED || strict.Stats().MalformedFrames != 1 {
		t.Fatalf("strict client status=%v malformed=%d", strict.GetStatus(), strict.Stats().MalformedFrames)
	}

	// lenient：超过默认阈值仍继续。
	lenientSrv := covServer()
	lenientSrv.cfg = &WSConfig{MaxMessageSize: 1024, MalformedFramePolicy: "lenient"}
	lenientSrv.config = lenientSrv.cfg
	lenient := covNewClient(502, nil, lenientSrv)
	lenient.SetAuth(true)
	for i := 0; i < defaultMaxMalformedFrames+2; i++ {
		if !lenient.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil) {
			t.Fatalf("lenient policy stopped at frame %d", i)
		}
	}
	if lenient.GetStatus() == CLOSED {
		t.Fatal("lenient policy should not close on malformed frames")
	}

	// 显式 default 保留旧阈值 16 兼容行为。
	compatSrv := covServer()
	compatSrv.cfg = &WSConfig{MaxMessageSize: 1024, MalformedFramePolicy: "default"}
	compatSrv.config = compatSrv.cfg
	compat := covNewClient(504, nil, compatSrv)
	compat.SetAuth(true)
	for i := 0; i < defaultMaxMalformedFrames-1; i++ {
		if !compat.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil) {
			t.Fatalf("explicit default policy stopped before threshold at frame %d", i)
		}
	}
	if compat.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil) {
		t.Fatal("explicit default policy should close at threshold")
	}
	if compat.GetStatus() != CLOSED {
		t.Fatalf("explicit default policy status=%v, want CLOSED", compat.GetStatus())
	}

	// 无配置（effectiveConfig 为 nil）为 v2 默认严格策略：首帧畸形断开。
	noCfg := covNewClient(503, nil, nil)
	noCfg.SetAuth(true)
	if noCfg.handleMessageWithScope(websocket.TextMessage, []byte("{bad"), nil, nil) {
		t.Fatal("default policy should stop on first malformed frame")
	}
	if noCfg.GetStatus() != CLOSED {
		t.Fatalf("default policy status=%v, want CLOSED", noCfg.GetStatus())
	}
}
