package ws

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
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func genReloadTestCert(t *testing.T, cn string, serial int64) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func writeReloadTestFiles(t *testing.T, certPath, keyPath string, certPEM, keyPEM []byte, mod time.Time) {
	t.Helper()
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if !mod.IsZero() {
		if err := os.Chtimes(certPath, mod, mod); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(keyPath, mod, mod); err != nil {
			t.Fatal(err)
		}
	}
}

func waitTLSReloadCondition(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", msg)
		}
		time.Sleep(time.Millisecond)
	}
}

func newReloadTLSTestServer(t *testing.T, certPath, keyPath string, interval int, clk clock.Clock) *Server {
	t.Helper()
	cfg := &WSConfig{
		ServerID:                 1,
		Addr:                     "127.0.0.1:0",
		TLSCertFile:              certPath,
		TLSKeyFile:               keyPath,
		TLSReloadIntervalSeconds: interval,
	}
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if clk != nil {
		srv.clock = clk
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func dialReloadTestServer(addr string) (*tls.Conn, string, error) {
	conn, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12})
	if err != nil {
		return nil, "", err
	}
	certs := conn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		_ = conn.Close()
		return nil, "", errors.New("no peer certificate")
	}
	return conn, certs[0].Subject.CommonName, nil
}

func mustDialReloadTestServer(t *testing.T, addr string) (*tls.Conn, string) {
	t.Helper()
	conn, cn, err := dialReloadTestServer(addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return conn, cn
}

func TestTLSReloadSlotHelpersAndDefaultOff(t *testing.T) {
	// nil/空 Server 与未配置场景的错误路径。
	var nilSrv *Server
	if err := nilSrv.ReloadTLSCert(); err == nil {
		t.Fatal("nil Server ReloadTLSCert should error")
	}
	if err := (&Server{}).ReloadTLSCert(); err == nil {
		t.Fatal("nil config ReloadTLSCert should error")
	}
	if err := (&Server{cfg: &WSConfig{}}).ReloadTLSCert(); err == nil {
		t.Fatal("missing cert/key ReloadTLSCert should error")
	}

	// 证书槽空时握手回调返回明确错误；加载后可返回证书。
	empty := &Server{}
	if _, err := empty.serverCertificate(nil); !errors.Is(err, errServerTLSCertNotLoaded) {
		t.Fatalf("empty slot cert err=%v", err)
	}
	certA, keyA := genReloadTestCert(t, "cert-a", 1)
	certB, keyB := genReloadTestCert(t, "cert-b-longer", 2)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(100, 0))

	// tlsCertFileSignature 正常与两个 stat 错误分支。
	if _, err := tlsCertFileSignature(certPath, keyPath); err != nil {
		t.Fatalf("signature success: %v", err)
	}
	if _, err := tlsCertFileSignature(filepath.Join(dir, "missing-cert.pem"), keyPath); err == nil {
		t.Fatal("missing cert signature should error")
	}
	if _, err := tlsCertFileSignature(certPath, filepath.Join(dir, "missing-key.pem")); err == nil {
		t.Fatal("missing key signature should error")
	}

	// fileTLSConfig：未缓存时直接加载、槽已有证书复用、Validate 缓存复用。
	badCertPath := filepath.Join(dir, "bad-cert.pem")
	badKeyPath := filepath.Join(dir, "bad-key.pem")
	if err := os.WriteFile(badCertPath, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badKeyPath, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (&Server{}).fileTLSConfig(&WSConfig{TLSCertFile: badCertPath, TLSKeyFile: badKeyPath}); err == nil {
		t.Fatal("fileTLSConfig bad files should error")
	}
	rawCfg := &WSConfig{TLSCertFile: certPath, TLSKeyFile: keyPath}
	rawSrv := &Server{}
	tlsCfg, err := rawSrv.fileTLSConfig(rawCfg)
	if err != nil || tlsCfg == nil || tlsCfg.MinVersion != tls.VersionTLS12 || tlsCfg.GetCertificate == nil {
		t.Fatalf("fileTLSConfig raw = %+v err=%v", tlsCfg, err)
	}
	if got, err := rawSrv.serverCertificate(nil); err != nil || got == nil {
		t.Fatalf("serverCertificate loaded = %v err=%v", got, err)
	}
	if _, err := rawSrv.fileTLSConfig(rawCfg); err != nil {
		t.Fatalf("fileTLSConfig reuse slot: %v", err)
	}
	cachedCfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certPath, TLSKeyFile: keyPath}
	if err := cachedCfg.Validate(); err != nil {
		t.Fatalf("Validate cached cfg: %v", err)
	}
	cachedSrv := &Server{}
	if _, err := cachedSrv.fileTLSConfig(cachedCfg); err != nil {
		t.Fatalf("fileTLSConfig cached: %v", err)
	}

	// shouldWatchTLSCert 条件矩阵：默认关闭/缺文件/自定义配置均 false，文件+正间隔为 true。
	if (&Server{}).shouldWatchTLSCert(nil) {
		t.Fatal("nil cfg should not watch")
	}
	if (&Server{}).shouldWatchTLSCert(&WSConfig{TLSReloadIntervalSeconds: 1}) {
		t.Fatal("missing files should not watch")
	}
	if (&Server{}).shouldWatchTLSCert(&WSConfig{TLSCertFile: certPath, TLSKeyFile: keyPath}) {
		t.Fatal("zero interval should not watch")
	}
	watchCfg := &WSConfig{TLSCertFile: certPath, TLSKeyFile: keyPath, TLSReloadIntervalSeconds: 1}
	if !(&Server{}).shouldWatchTLSCert(watchCfg) {
		t.Fatal("file mode with interval should watch")
	}
	customSrv := &Server{}
	if err := customSrv.SetTLSConfig(&tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, nil }}); err != nil {
		t.Fatal(err)
	}
	if customSrv.shouldWatchTLSCert(watchCfg) {
		t.Fatal("custom tls config should disable watcher")
	}
	if err := customSrv.ReloadTLSCert(); err == nil {
		t.Fatal("custom tls config ReloadTLSCert should conflict")
	} else {
		var werr *Error
		if !errors.As(err, &werr) || werr.Code != ErrorCodeConflict || werr.Category != ErrorCategoryServer {
			t.Fatalf("custom conflict err=%+v", err)
		}
	}

	// 默认 interval=0：服务器启动不创建 watcher goroutine。
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(100, 0))
	defaultSrv := newReloadTLSTestServer(t, certPath, keyPath, 0, nil)
	if got := defaultSrv.tlsReloadWatchers.Load(); got != 0 {
		t.Fatalf("default off watcher count = %d, want 0", got)
	}
	conn, cn := mustDialReloadTestServer(t, defaultSrv.Addr())
	if cn != "cert-a" {
		t.Fatalf("initial cert CN=%q", cn)
	}
	writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(101, 0))
	if err := defaultSrv.ReloadTLSCert(); err != nil {
		t.Fatalf("manual reload: %v", err)
	}
	connB, cn := mustDialReloadTestServer(t, defaultSrv.Addr())
	if cn != "cert-b-longer" {
		t.Fatalf("reloaded cert CN=%q", cn)
	}
	_ = connB.Close()
	// 已有连接在重载后仍可继续收发数据。
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: test\r\n\r\n")); err != nil {
		t.Fatalf("old conn write after reload: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 64)
	n, readErr := conn.Read(buf)
	if readErr != nil || n == 0 {
		t.Fatalf("old conn read after reload n=%d err=%v", n, readErr)
	}
	_ = conn.Close()
}

func TestReloadTLSCertManualFailureDuplicateAndRace(t *testing.T) {
	certA, keyA := genReloadTestCert(t, "cert-a", 1)
	certB, keyB := genReloadTestCert(t, "cert-b-longer", 2)
	certC, keyC := genReloadTestCert(t, "cert-c-very-longer", 3)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(200, 0))

	srv := newReloadTLSTestServer(t, certPath, keyPath, 0, nil)

	// 重复手动重载成功且证书保持可用。
	if err := srv.ReloadTLSCert(); err != nil {
		t.Fatalf("duplicate reload: %v", err)
	}
	if err := srv.ReloadTLSCert(); err != nil {
		t.Fatalf("second duplicate reload: %v", err)
	}

	// 坏 PEM 保留旧证书并累计失败计数。
	writeReloadTestFiles(t, certPath, keyPath, []byte("bad-cert"), []byte("bad-key"), time.Unix(201, 0))
	if err := srv.ReloadTLSCert(); err == nil {
		t.Fatal("reload bad PEM should error")
	}
	if got := srv.tlsReloadFailures.Load(); got != 1 {
		t.Fatalf("failure count=%d want 1", got)
	}
	conn, cn := mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-a" {
		t.Fatalf("cert after failed reload CN=%q want cert-a", cn)
	}
	_ = conn.Close()

	// 恢复有效文件后重载成功并切换到新证书。
	writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(202, 0))
	if err := srv.ReloadTLSCert(); err != nil {
		t.Fatalf("reload recover: %v", err)
	}
	conn, cn = mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-b-longer" {
		t.Fatalf("cert after recover CN=%q", cn)
	}
	_ = conn.Close()

	// 并发握手与交替重载竞态（-race 覆盖原子证书槽并发发布/读取）。
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				conn, _, err := dialReloadTestServer(srv.Addr())
				if err != nil {
					errCh <- err
					return
				}
				_ = conn.Close()
			}
		}()
	}
	for i := 0; i < 4; i++ {
		if i%2 == 0 {
			writeReloadTestFiles(t, certPath, keyPath, certC, keyC, time.Unix(int64(300+i), 0))
		} else {
			writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(int64(300+i), 0))
		}
		if err := srv.ReloadTLSCert(); err != nil {
			t.Errorf("concurrent reload %d: %v", i, err)
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent handshake failed: %v", err)
	}
	if srv.tlsReloadAttempts.Load() < 5 {
		t.Fatalf("reload attempts=%d want >=5", srv.tlsReloadAttempts.Load())
	}
}

func TestTLSCertWatcherPollsAndStopsCleanly(t *testing.T) {
	certA, keyA := genReloadTestCert(t, "cert-a", 1)
	certB, keyB := genReloadTestCert(t, "cert-b-longer", 2)
	certC, keyC := genReloadTestCert(t, "cert-c-very-longer", 3)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(400, 0))

	fake := clock.NewFake(time.Unix(1000, 0))
	srv := newReloadTLSTestServer(t, certPath, keyPath, 1, fake)
	waitTLSReloadCondition(t, func() bool { return srv.tlsReloadWatchers.Load() == 1 }, "watcher start")
	slotBefore := srv.tlsCertSlot.Load()

	// 文件未变化：tick 推进但不重复加载。
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool { return srv.tlsReloadTicks.Load() == 1 }, "first tick")
	if srv.tlsReloadAttempts.Load() != 0 || srv.tlsReloadFailures.Load() != 0 {
		t.Fatalf("unchanged tick attempts=%d failures=%d", srv.tlsReloadAttempts.Load(), srv.tlsReloadFailures.Load())
	}
	if srv.tlsCertSlot.Load() != slotBefore {
		t.Fatal("unchanged tick should keep the same certificate pointer")
	}

	// 文件变化：重载并让新连接使用新证书。
	writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(401, 0))
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool {
		return srv.tlsReloadTicks.Load() == 2 && srv.tlsReloadAttempts.Load() == 1
	}, "reload tick")
	conn, cn := mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-b-longer" {
		t.Fatalf("watcher reloaded CN=%q", cn)
	}
	_ = conn.Close()

	// 坏 PEM：保留旧证书、累计失败，且同一坏文件不再重复加载。
	writeReloadTestFiles(t, certPath, keyPath, []byte("bad-cert"), []byte("bad-key"), time.Unix(402, 0))
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool {
		return srv.tlsReloadTicks.Load() == 3 && srv.tlsReloadFailures.Load() == 1
	}, "bad cert tick")
	conn, cn = mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-b-longer" {
		t.Fatalf("bad cert tick CN=%q want cert-b-longer", cn)
	}
	_ = conn.Close()
	attemptsAfterBad := srv.tlsReloadAttempts.Load()
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool { return srv.tlsReloadTicks.Load() == 4 }, "unchanged bad tick")
	if srv.tlsReloadAttempts.Load() != attemptsAfterBad || srv.tlsReloadFailures.Load() != 1 {
		t.Fatalf("unchanged bad files reloaded attempts=%d failures=%d", srv.tlsReloadAttempts.Load(), srv.tlsReloadFailures.Load())
	}

	// 恢复有效文件：继续热更新。
	writeReloadTestFiles(t, certPath, keyPath, certC, keyC, time.Unix(403, 0))
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool {
		return srv.tlsReloadTicks.Load() == 5 && srv.tlsReloadAttempts.Load() == attemptsAfterBad+1
	}, "recover tick")
	conn, cn = mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-c-very-longer" {
		t.Fatalf("recover tick CN=%q", cn)
	}
	_ = conn.Close()

	// 文件读取/stat 失败：保留旧证书并记录失败。
	if err := os.Remove(certPath); err != nil {
		t.Fatal(err)
	}
	fake.Advance(time.Second)
	waitTLSReloadCondition(t, func() bool {
		return srv.tlsReloadTicks.Load() == 6 && srv.tlsReloadFailures.Load() == 2
	}, "stat failure tick")
	conn, cn = mustDialReloadTestServer(t, srv.Addr())
	if cn != "cert-c-very-longer" {
		t.Fatalf("stat failure tick CN=%q", cn)
	}
	_ = conn.Close()

	// Stop 关闭 stopCh 后 watcher 退出并被 wg 等待，无 goroutine 泄漏。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := srv.tlsReloadWatchers.Load(); got != 0 {
		t.Fatalf("watcher count after Stop = %d, want 0", got)
	}
}

func TestCustomTLSConfigMTLSAndSNIPreserved(t *testing.T) {
	certA, keyA := genReloadTestCert(t, "cert-a", 1)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(500, 0))

	parsed, err := x509.ParseCertificate(mustPEMBlock(t, certA))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	getCert := func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, nil }
	getCfg := func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil }
	custom := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ClientAuth:         tls.RequireAndVerifyClientCert,
		ClientCAs:          pool,
		GetCertificate:     getCert,
		GetConfigForClient: getCfg,
	}
	cfg := &WSConfig{
		ServerID:                 1,
		Addr:                     "127.0.0.1:0",
		TLSCertFile:              certPath,
		TLSKeyFile:               keyPath,
		TLSReloadIntervalSeconds: 1,
	}
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.SetTLSConfig(custom); err != nil {
		t.Fatal(err)
	}
	// 自定义配置深拷贝保留 mTLS/SNI 回调与字段，不被证书槽覆盖。
	got := srv.customTLSConfig()
	if got == nil || got.MinVersion != tls.VersionTLS13 || got.ClientAuth != tls.RequireAndVerifyClientCert ||
		got.ClientCAs == nil || got.GetCertificate == nil || got.GetConfigForClient == nil {
		t.Fatalf("custom TLS config not preserved: %+v", got)
	}
	if got.GetCertificate == nil || got.GetConfigForClient == nil {
		t.Fatal("custom callbacks overwritten")
	}
	if err := srv.ReloadTLSCert(); err == nil {
		t.Fatal("ReloadTLSCert should refuse custom TLS config callbacks")
	}
	// 自定义配置优先监听，不因 interval>0 启动 watcher。
	ln, err := srv.listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen custom TLS: %v", err)
	}
	_ = ln.Close()
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start custom TLS: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()
	if got := srv.tlsReloadWatchers.Load(); got != 0 {
		t.Fatalf("custom TLS watcher count = %d, want 0", got)
	}
	// 清除自定义配置后回退证书文件模式，可正常重载。
	clearSrv := &Server{cfg: &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certPath, TLSKeyFile: keyPath}}
	if err := clearSrv.SetTLSConfig(custom); err != nil {
		t.Fatal(err)
	}
	if err := clearSrv.SetTLSConfig(nil); err != nil {
		t.Fatal(err)
	}
	if err := clearSrv.ReloadTLSCert(); err != nil {
		t.Fatalf("reload after clearing custom config: %v", err)
	}
}

func mustPEMBlock(t *testing.T, data []byte) []byte {
	t.Helper()
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatal("invalid PEM")
	}
	return block.Bytes
}

func TestTLSReloadKeepsRequireTLSSemantics(t *testing.T) {
	cfg := &WSConfig{Addr: "127.0.0.1:0", RequireTLS: true}
	cfg.ApplyDefaults()
	srv := &Server{cfg: cfg}
	plain := &http.Request{TLS: nil}
	if srv.requestSatisfiesTLS(plain) {
		t.Fatal("plain request must still fail RequireTLS")
	}
	if cfg.TLSReloadIntervalSeconds != 0 {
		t.Fatalf("default TLSReloadIntervalSeconds=%d want 0", cfg.TLSReloadIntervalSeconds)
	}
}
