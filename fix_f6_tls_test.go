package ws

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"path/filepath"
	"testing"
	"time"
)

func TestF6SetTLSConfigEnforcesMinTLS12(t *testing.T) {
	cases := []struct {
		name string
		in   uint16
		want uint16
	}{
		{"zero", 0, tls.VersionTLS12},
		{"tls10", tls.VersionTLS10, tls.VersionTLS12},
		{"tls11", tls.VersionTLS11, tls.VersionTLS12},
		{"tls12", tls.VersionTLS12, tls.VersionTLS12},
		{"tls13", tls.VersionTLS13, tls.VersionTLS13},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &Server{}
			if err := srv.SetTLSConfig(&tls.Config{MinVersion: tc.in}); err != nil {
				t.Fatalf("SetTLSConfig: %v", err)
			}
			if got := srv.customTLSConfig(); got == nil || got.MinVersion != tc.want {
				t.Fatalf("stored MinVersion=%x want %x", got.MinVersion, tc.want)
			}
		})
	}
}

func TestF6LeafFallbackDeepCopy(t *testing.T) {
	ext := pkix.Extension{Value: []byte{4, 5}}
	leaf := &x509.Certificate{
		Raw:         []byte{8, 9},
		DNSNames:    []string{"leaf.example"},
		IPAddresses: nil,
		Extensions:  []pkix.Extension{ext},
		ExtraExtensions: []pkix.Extension{
			{Value: []byte{7}},
		},
	}
	caller := &tls.Config{Certificates: []tls.Certificate{{
		Certificate:                 [][]byte{{1, 2}},
		OCSPStaple:                  []byte{3},
		SignedCertificateTimestamps: [][]byte{{4}},
		Leaf:                        leaf,
	}}}
	srv := &Server{}
	if err := srv.SetTLSConfig(caller); err != nil {
		t.Fatalf("SetTLSConfig: %v", err)
	}
	// 修改调用方 Leaf 的可变字段与底层切片。
	leaf.Raw[0] = 0xff
	leaf.DNSNames[0] = "mutated.example"
	leaf.Extensions[0].Value[0] = 0xff
	leaf.ExtraExtensions[0].Value[0] = 0xff

	got := srv.customTLSConfig()
	stored := got.Certificates[0].Leaf
	if stored == nil || stored == leaf {
		t.Fatal("stored Leaf is nil or aliases caller")
	}
	if stored.Raw[0] != 8 || stored.DNSNames[0] != "leaf.example" ||
		stored.Extensions[0].Value[0] != 4 || stored.ExtraExtensions[0].Value[0] != 7 {
		t.Fatalf("stored Leaf leaked caller mutation: %+v", stored)
	}
}

func TestF6FileTLSConfigCachedCertSignatureUsesLoadedContent(t *testing.T) {
	certA, keyA := genReloadTestCert(t, "cached-a", 100)
	certB, keyB := genReloadTestCert(t, "cached-b-longer", 101)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, time.Unix(900, 0))

	cfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certPath, TLSKeyFile: keyPath}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	// Validate 缓存 cert-a 后、Start 前磁盘证书已被替换为 cert-b（mtime 相同）。
	writeReloadTestFiles(t, certPath, keyPath, certB, keyB, time.Unix(900, 0))

	srv := &Server{cfg: cfg}
	tlsCfg, err := srv.fileTLSConfig(cfg)
	if err != nil || tlsCfg == nil {
		t.Fatalf("fileTLSConfig: cfg=%v err=%v", tlsCfg, err)
	}
	slot := srv.tlsCertSlot.Load()
	if slot == nil || len(slot.Certificate) == 0 {
		t.Fatal("slot cert not loaded from cache")
	}
	parsedA, err := x509.ParseCertificate(slot.Certificate[0])
	if err != nil || parsedA.Subject.CommonName != "cached-a" {
		t.Fatalf("initial cached cert CN=%v err=%v", parsedA, err)
	}
	// Start 不应把校验后的磁盘 cert-b 签名记为已加载证书签名；下一次非强制重载必须加载 cert-b。
	if err := srv.reloadTLSCert(false); err != nil {
		t.Fatalf("reloadTLSCert(false): %v", err)
	}
	slot = srv.tlsCertSlot.Load()
	parsedB, err := x509.ParseCertificate(slot.Certificate[0])
	if err != nil || parsedB.Subject.CommonName != "cached-b-longer" {
		t.Fatalf("reloaded cert CN=%v err=%v want cached-b-longer", parsedB, err)
	}
}

func TestF6ReloadBadSameSizeMtimeRecoveryUsesContentHash(t *testing.T) {
	certA, keyA := genReloadTestCert(t, "same-meta-a", 200)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	mod := time.Unix(910, 0)
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, mod)

	cfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certPath, TLSKeyFile: keyPath}
	srv := &Server{cfg: cfg}
	if _, err := srv.fileTLSConfig(cfg); err != nil {
		t.Fatalf("fileTLSConfig: %v", err)
	}
	// 破坏证书内容但保持文件长度与 mtime 不变，触发重载失败。
	corrupt := append([]byte(nil), certA...)
	idx := bytes.IndexByte(corrupt, '\n')
	if idx < 0 || idx+2 >= len(corrupt) {
		t.Fatal("unexpected cert PEM layout")
	}
	corrupt[idx+2] = '!'
	if len(corrupt) != len(certA) {
		t.Fatal("corrupt cert changed length")
	}
	writeReloadTestFiles(t, certPath, keyPath, corrupt, keyA, mod)
	if err := srv.reloadTLSCert(false); err == nil {
		t.Fatal("reload with corrupt PEM should fail")
	}
	// 恢复原有效证书（与坏文件 size/mtime 完全相同），内容哈希不同必须允许重试成功。
	writeReloadTestFiles(t, certPath, keyPath, certA, keyA, mod)
	if err := srv.reloadTLSCert(false); err != nil {
		t.Fatalf("reload after same size/mtime recovery: %v", err)
	}
	slot := srv.tlsCertSlot.Load()
	if slot == nil || len(slot.Certificate) == 0 {
		t.Fatal("slot cert missing after recovery")
	}
	parsed, err := x509.ParseCertificate(slot.Certificate[0])
	if err != nil || parsed.Subject.CommonName != "same-meta-a" {
		t.Fatalf("recovered cert CN=%v err=%v", parsed, err)
	}
}
