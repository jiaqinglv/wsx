package ws

// 本文件为 B22 默认化评审补充最小可复现基准（仅测试代码，不修改生产路径与默认值）。
// 目标：为 Stop 通知、CallbackControl、LogSample、TLS reload/握手槽读取、心跳
// legacy/shadow/index 扫描提供本地短采样证据；所有默认保持关闭/opt-in。

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clock"
)

// BenchmarkStopNotifyClose compares Client.Close sync (default) vs async opt-in.
// 每次迭代包含 Client 构造与注册，用于相对比较，不代表纯通知器吞吐。
func BenchmarkStopNotifyClose(b *testing.B) {
	for _, mode := range []string{"sync", "async"} {
		b.Run(mode, func(b *testing.B) {
			srv := covManualServer()
			cfg := covValidConfig()
			if mode == "async" {
				cfg.StopNotifyMode = "async"
				cfg.StopNotifyWorkers = 4
				cfg.StopNotifyQueueSize = 1024
				cfg.StopNotifyErrorQueueSize = 256
				cfg.StopNotifyTimeoutSeconds = 5
				srv.config = cfg
				srv.cfg = nil
			}
			srv.OnClosed = func(*Client) error { return nil }
			b.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Stop(ctx)
			})
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c := covNewClient(int64(i+1), nil, srv)
				srv.clients.Insert(c.ID, c)
				_ = c.Close()
			}
		})
	}
}

// BenchmarkCallbackControlInbound measures inbound SYS event callback dispatch with
// callback control disabled (default) vs enabled (Sequencer+Controller opt-in).
func BenchmarkCallbackControlInbound(b *testing.B) {
	payload, err := json.Marshal(EventMessage{EventName: "evt", Data: []byte("d")})
	if err != nil {
		b.Fatal(err)
	}
	frame := covFrame(SYS_MESSAGE, payload)
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			srv := covManualServer()
			srv.cfg = &WSConfig{
				CallbackControlEnabled: enabled,
				CallbackTimeoutSeconds: 10,
				CallbackMaxConcurrency: 64,
			}
			srv.OnEventMessage = func(*Client, *EventMessage) error { return nil }
			c := covNewClient(1, nil, srv)
			c.SetAuth(true)
			b.Cleanup(func() {
				c.closeCallbackSequencer()
				srv.closeCallbackController()
			})
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !c.handleMessageWithScope(websocket.BinaryMessage, frame, nil, nil) {
					b.Fatal("message handling stopped unexpectedly")
				}
			}
		})
	}
}

// BenchmarkLogSampleInfo compares default unwrapped logger vs opt-in logsample wrapper.
// enabled_drop 命中采样丢弃路径；enabled_keep 使用 Error 级别验证永不丢弃路径。
func BenchmarkLogSampleInfo(b *testing.B) {
	base := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
	enabledCfg := &WSConfig{
		LogSampleEnabled:       true,
		LogSampleFirst:         1,
		LogSampleThereafter:    0,
		LogSamplePeriodSeconds: 1,
		LogSampleMaxKeys:       1024,
	}
	cases := []struct {
		name   string
		logger *slog.Logger
		level  slog.Level
	}{
		{"disabled", wrapServerLogger(base, serverLogSampleConfig(&WSConfig{})), slog.LevelInfo},
		{"enabled_drop", wrapServerLogger(base, serverLogSampleConfig(enabledCfg)), slog.LevelInfo},
		{"enabled_keep", wrapServerLogger(base, serverLogSampleConfig(enabledCfg)), slog.LevelError},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tc.logger.Log(context.Background(), tc.level, "sample-message", "k", "v")
			}
		})
	}
}

func benchTLSReloadCert(tb testing.TB) ([]byte, []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "bench-cert"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		tb.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		tb.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// BenchmarkTLSReloadPaths measures handshake certificate slot read and reload paths.
func BenchmarkTLSReloadPaths(b *testing.B) {
	b.Run("serverCertificate_slot", func(b *testing.B) {
		srv := &Server{}
		srv.tlsCertSlot.Store(&tls.Certificate{})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if cert, err := srv.serverCertificate(nil); err != nil || cert == nil {
				b.Fatalf("serverCertificate: cert=%v err=%v", cert, err)
			}
		}
	})

	b.Run("reload_unchanged", func(b *testing.B) {
		certPEM, keyPEM := benchTLSReloadCert(b)
		dir := b.TempDir()
		certPath := filepath.Join(dir, "cert.pem")
		keyPath := filepath.Join(dir, "key.pem")
		if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
			b.Fatal(err)
		}
		srv := &Server{config: &WSConfig{TLSCertFile: certPath, TLSKeyFile: keyPath}}
		if err := srv.reloadTLSCert(false); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := srv.reloadTLSCert(false); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("reload_force", func(b *testing.B) {
		certPEM, keyPEM := benchTLSReloadCert(b)
		dir := b.TempDir()
		certPath := filepath.Join(dir, "cert.pem")
		keyPath := filepath.Join(dir, "key.pem")
		if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
			b.Fatal(err)
		}
		srv := &Server{config: &WSConfig{TLSCertFile: certPath, TLSKeyFile: keyPath}}
		if err := srv.reloadTLSCert(true); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := srv.reloadTLSCert(true); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchHeartbeatScanServer(b *testing.B, mode string, shards, n int) *Server {
	b.Helper()
	fake := clock.NewFake(time.Unix(10000, 0))
	srv := covManualServer()
	cfg := &WSConfig{
		Addr:                 "x",
		HeartbeatScanMode:    mode,
		HeartbeatScanShards:  shards,
		HeartbeatSleepTime:   1000,
		HeartbeatTimeSeconds: 5,
		AuthTimeoutSeconds:   5,
		MaxConnections:       n + 16,
	}
	cfg.ApplyDefaults()
	srv.cfg = cfg
	srv.config = cfg.Clone()
	srv.clock = fake
	srv.initHeartbeatRuntimeState()
	if mode == "index" {
		hbCfg := deriveHeartbeatConfig(cfg)
		srv.heartbeatStateMu.Lock()
		srv.indexBlocked = false
		srv.shadowQualified = true
		srv.shadowQualFingerprint = hbCfg.fp
		srv.shadowQualFingerprintSet = true
		srv.shadowObsWindow = shadowObsWindowState{}
		srv.heartbeatStateMu.Unlock()
	}
	for i := 0; i < n; i++ {
		c := NewWebSocketClient(int64(i+1), "hb", "/", PC_WEB, nil, srv)
		c.SetAuth(true)
		if !srv.tryRegisterClient(c) {
			b.Fatalf("tryRegisterClient(%d) failed", i+1)
		}
	}
	return srv
}

// BenchmarkHeartbeatScanModes compares legacy (default) vs shadow vs qualified index
// on the same 1000-client steady-state set (no due clients, fake clock fixed).
func BenchmarkHeartbeatScanModes(b *testing.B) {
	const n = 1000
	for _, mode := range []string{"legacy", "shadow", "index"} {
		b.Run(mode, func(b *testing.B) {
			srv := benchHeartbeatScanServer(b, mode, 4, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := srv.CheckHeartbeat(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
