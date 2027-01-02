package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/apierror"
)

func TestCloneDefaultsAndAccessors(t *testing.T) {
	var nilCfg *WSConfig
	if nilCfg.Clone() != nil || nilCfg.ConfigGeneration() != 0 || nilCfg.TLSCert() != nil {
		t.Fatal("nil config accessors mismatch")
	}
	nilCfg.SetConfigGeneration(1)
	nilCfg.ApplyDefaults()

	orig := &WSConfig{
		TrustedProxies:     []string{"a"},
		EventNameWhitelist: []string{"b"},
	}
	clone := orig.Clone()
	if len(clone.TrustedProxies) != 1 || len(clone.EventNameWhitelist) != 1 {
		t.Fatal("clone slices mismatch")
	}
	clone.TrustedProxies[0] = "changed"
	if orig.TrustedProxies[0] != "a" {
		t.Fatal("clone should deep copy slices")
	}
	if (&WSConfig{}).Clone() == nil {
		t.Fatal("clone should copy nil slices safely")
	}

	zero := &WSConfig{}
	zero.ApplyDefaults()
	if zero.MaxMessageSize == 0 || zero.SendQueueSize == 0 || zero.WriteTimeoutSeconds == 0 ||
		zero.HeartbeatSleepTime == 0 || zero.HeartbeatTimeSeconds == 0 || zero.AuthTimeoutSeconds == 0 ||
		zero.ConnectTimeoutSeconds == 0 || zero.IdleTimeout == 0 || zero.MaxConnections == 0 ||
		zero.MaxQueuedBytes == 0 || zero.HeartbeatScanShards == 0 || zero.StopNotifyMode != "sync" ||
		zero.StopNotifyWorkers == 0 || zero.StopNotifyQueueSize == 0 || zero.StopNotifyErrorQueueSize == 0 ||
		zero.StopNotifyTimeoutSeconds == 0 || zero.SpaceBroadcastWorkers == 0 || zero.SpaceBroadcastQueueSize == 0 ||
		zero.SpaceBroadcastQueueBytes == 0 || zero.SpaceBroadcastMaxSpaces == 0 ||
		zero.SpaceBroadcastMaxErrorSamples == 0 || zero.SpaceBroadcastAuthWorkers == 0 ||
		zero.SpaceBroadcastAuthTimeoutSeconds == 0 || zero.LogSampleFirst != 1 ||
		zero.LogSamplePeriodSeconds != 1 || zero.LogSampleMaxKeys != 1024 ||
		zero.LogSampleEnabled || zero.LogSampleThereafter != 0 ||
		zero.CallbackControlEnabled || zero.CallbackTimeoutSeconds != 10 || zero.CallbackMaxConcurrency != 64 ||
		zero.ProtocolVersion != "auto" || zero.MapLegacyType7ToSYS || zero.SpaceManagerMode != "manager" ||
		zero.MalformedFramePolicy != "strict" || zero.UnauthControlFramePolicy != "" {
		t.Fatalf("ApplyDefaults did not fill defaults: %+v", zero)
	}

	sampled := &WSConfig{
		LogSampleEnabled:       true,
		LogSampleFirst:         2,
		LogSampleThereafter:    3,
		LogSamplePeriodSeconds: 5,
		LogSampleMaxKeys:       7,
		CallbackControlEnabled: true,
		CallbackTimeoutSeconds: 3,
		CallbackMaxConcurrency: 8,
	}
	sampledClone := sampled.Clone()
	if !sampledClone.LogSampleEnabled || sampledClone.LogSampleFirst != 2 ||
		sampledClone.LogSampleThereafter != 3 || sampledClone.LogSamplePeriodSeconds != 5 ||
		sampledClone.LogSampleMaxKeys != 7 ||
		!sampledClone.CallbackControlEnabled || sampledClone.CallbackTimeoutSeconds != 3 ||
		sampledClone.CallbackMaxConcurrency != 8 {
		t.Fatalf("Clone lost log sampling config: %+v", sampledClone)
	}
	sampledClone.LogSampleEnabled = false
	sampledClone.LogSampleFirst = 9
	sampledClone.CallbackControlEnabled = false
	sampledClone.CallbackTimeoutSeconds = 9
	if !sampled.LogSampleEnabled || sampled.LogSampleFirst != 2 ||
		!sampled.CallbackControlEnabled || sampled.CallbackTimeoutSeconds != 3 {
		t.Fatalf("Clone mutation leaked into source: %+v", sampled)
	}

	normalized := &WSConfig{
		TrustedProxies:     []string{" 127.0.0.1 ", " ", "10.0.0.0/8"},
		EventNameWhitelist: []string{" news ", " "},
	}
	normalized.ApplyDefaults()
	if len(normalized.TrustedProxies) != 2 || normalized.TrustedProxies[0] != "127.0.0.1" {
		t.Fatalf("TrustedProxies normalized = %#v", normalized.TrustedProxies)
	}
	if len(normalized.EventNameWhitelist) != 2 || normalized.EventNameWhitelist[0] != "news" || normalized.EventNameWhitelist[1] != "" {
		t.Fatalf("EventNameWhitelist normalized = %#v", normalized.EventNameWhitelist)
	}
	empty := &WSConfig{TrustedProxies: []string{}, EventNameWhitelist: []string{}}
	empty.ApplyDefaults()
	if len(empty.TrustedProxies) != 0 || len(empty.EventNameWhitelist) != 0 {
		t.Fatal("empty slices should remain empty")
	}

	zero.SetConfigGeneration(77)
	if zero.ConfigGeneration() != 77 || zero.TLSCert() != nil {
		t.Fatal("config generation/TLS accessors mismatch")
	}
	zero.SetConfigGeneration(0)
}

func TestValidateBranches(t *testing.T) {
	if err := (&WSConfig{}).Validate(); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatal("empty addr should fail validation")
	}
	var nilCfg *WSConfig
	if err := nilCfg.Validate(); err == nil {
		t.Fatal("nil config validation should fail")
	}

	cases := []struct {
		name string
		cfg  *WSConfig
		code int32
	}{
		{"nil", nil, apierror.ConfigErrorCodeNil},
		{"addr", &WSConfig{}, apierror.ConfigErrorCodeAddr},
		{"server-id", &WSConfig{Addr: "x", ServerID: 1024}, apierror.ConfigErrorCodeServerID},
		{"goroutine-size", &WSConfig{Addr: "x", GoRoutineSize: -2}, apierror.ConfigErrorCodeGoRoutineSize},
		{"goroutine-block", &WSConfig{Addr: "x", GoRoutineBlockSize: -1}, apierror.ConfigErrorCodeGoRoutineBlock},
		{"goroutine-combo", &WSConfig{Addr: "x", GoRoutineSize: -1, GoRoutineBlockSize: 1}, apierror.ConfigErrorCodeGoRoutineBlock},
		{"max-message-negative", &WSConfig{Addr: "x", MaxMessageSize: -1}, apierror.ConfigErrorCodeMaxMessageSize},
		{"max-message-small", &WSConfig{Addr: "x", MaxMessageSize: 3}, apierror.ConfigErrorCodeMaxMessageSize},
		{"send-queue", &WSConfig{Addr: "x", SendQueueSize: -1}, apierror.ConfigErrorCodeSendQueueSize},
		{"write-timeout", &WSConfig{Addr: "x", WriteTimeoutSeconds: -1}, apierror.ConfigErrorCodeWriteTimeout},
		{"idle-timeout", &WSConfig{Addr: "x", IdleTimeout: -2}, apierror.ConfigErrorCodeIdleTimeout},
		{"heartbeat-sleep", &WSConfig{Addr: "x", HeartbeatSleepTime: -1}, apierror.ConfigErrorCodeHeartbeatSleep},
		{"heartbeat-time", &WSConfig{Addr: "x", HeartbeatTimeSeconds: -1}, apierror.ConfigErrorCodeHeartbeatTime},
		{"scan-mode", &WSConfig{Addr: "x", HeartbeatScanMode: "bad"}, apierror.ConfigErrorCodeHeartbeatScanMode},
		{"scan-shards", &WSConfig{Addr: "x", HeartbeatScanShards: 3}, apierror.ConfigErrorCodeHeartbeatScanShards},
		{"auth-timeout", &WSConfig{Addr: "x", AuthTimeoutSeconds: -1}, apierror.ConfigErrorCodeAuthTimeout},
		{"connect-timeout", &WSConfig{Addr: "x", ConnectTimeoutSeconds: -1}, apierror.ConfigErrorCodeConnectTimeout},
		{"max-connections", &WSConfig{Addr: "x", MaxConnections: -1}, apierror.ConfigErrorCodeMaxConnections},
		{"max-queued", &WSConfig{Addr: "x", MaxQueuedBytes: -1}, apierror.ConfigErrorCodeMaxQueuedBytes},
		{"max-total-queued", &WSConfig{Addr: "x", MaxTotalQueuedBytes: -1}, apierror.ConfigErrorCodeMaxTotalQueued},
		{"on-connect", &WSConfig{Addr: "x", MaxConcurrentOnConnect: -1}, apierror.ConfigErrorCodeOnConnectLimit},
		{"callback-timeout-negative", &WSConfig{Addr: "x", CallbackTimeoutSeconds: -1}, apierror.ConfigErrorCodeConnectTimeout},
		{"callback-timeout-large", &WSConfig{Addr: "x", CallbackTimeoutSeconds: 301}, apierror.ConfigErrorCodeConnectTimeout},
		{"callback-concurrency-negative", &WSConfig{Addr: "x", CallbackMaxConcurrency: -1}, apierror.ConfigErrorCodeOnConnectLimit},
		{"callback-concurrency-large", &WSConfig{Addr: "x", CallbackMaxConcurrency: 1025}, apierror.ConfigErrorCodeOnConnectLimit},
		{"slow-drops", &WSConfig{Addr: "x", SlowConsumerMaxDrops: -1}, apierror.ConfigErrorCodeSlowConsumerDrops},
		{"space-manager-mode", &WSConfig{Addr: "x", SpaceManagerMode: "bad"}, apierror.ConfigErrorCodeSpaceManagerMode},
		{"stop-mode", &WSConfig{Addr: "x", StopNotifyMode: "bad"}, apierror.ConfigErrorCodeStopNotifyMode},
		{"malformed-policy", &WSConfig{Addr: "x", MalformedFramePolicy: "bad"}, apierror.ConfigErrorCodeMalformedFramePolicy},
		{"unauth-control-policy", &WSConfig{Addr: "x", UnauthControlFramePolicy: "bad"}, ConfigErrorCodeUnauthControlFramePolicy},
		{"protocol-version", &WSConfig{Addr: "x", ProtocolVersion: "v3"}, ConfigErrorCodeProtocolVersion},
		{"protocol-v2-max-small", &WSConfig{Addr: "x", ProtocolVersion: "v2", MaxMessageSize: 7}, apierror.ConfigErrorCodeMaxMessageSize},
		{"clients-shards", &WSConfig{Addr: "x", ServerClientsShards: 3}, apierror.ConfigErrorCodeServerClientsShards},
		{"stop-workers", &WSConfig{Addr: "x", StopNotifyWorkers: 65}, apierror.ConfigErrorCodeStopNotifyWorkers},
		{"stop-queue", &WSConfig{Addr: "x", StopNotifyQueueSize: 65537}, apierror.ConfigErrorCodeStopNotifyQueueSize},
		{"stop-error-queue", &WSConfig{Addr: "x", StopNotifyErrorQueueSize: 4097}, apierror.ConfigErrorCodeStopNotifyErrorQueueSize},
		{"stop-timeout", &WSConfig{Addr: "x", StopNotifyTimeoutSeconds: 301}, apierror.ConfigErrorCodeStopNotifyTimeout},
		{"broadcast-workers", &WSConfig{Addr: "x", SpaceBroadcastWorkers: 65}, apierror.ConfigErrorCodeSpaceBroadcastWorkers},
		{"broadcast-queue", &WSConfig{Addr: "x", SpaceBroadcastQueueSize: 65537}, apierror.ConfigErrorCodeSpaceBroadcastQueueSize},
		{"broadcast-bytes", &WSConfig{Addr: "x", SpaceBroadcastQueueBytes: 1024*1024*1024 + 1}, apierror.ConfigErrorCodeSpaceBroadcastQueueBytes},
		{"broadcast-spaces", &WSConfig{Addr: "x", SpaceBroadcastMaxSpaces: 1025}, apierror.ConfigErrorCodeSpaceBroadcastMaxSpaces},
		{"broadcast-samples", &WSConfig{Addr: "x", SpaceBroadcastMaxErrorSamples: 1025}, apierror.ConfigErrorCodeSpaceBroadcastMaxErrorSamples},
		{"broadcast-auth-workers", &WSConfig{Addr: "x", SpaceBroadcastAuthWorkers: 65}, apierror.ConfigErrorCodeSpaceBroadcastAuthWorkers},
		{"broadcast-auth-timeout", &WSConfig{Addr: "x", SpaceBroadcastAuthTimeoutSeconds: 61}, apierror.ConfigErrorCodeSpaceBroadcastAuthTimeout},
		{"log-sample-first", &WSConfig{Addr: "x", LogSampleFirst: -1}, apierror.ConfigErrorCodeLogSampleFirst},
		{"log-sample-thereafter", &WSConfig{Addr: "x", LogSampleThereafter: -1}, apierror.ConfigErrorCodeLogSampleThereafter},
		{"log-sample-period", &WSConfig{Addr: "x", LogSamplePeriodSeconds: -1}, apierror.ConfigErrorCodeLogSamplePeriod},
		{"log-sample-max-keys", &WSConfig{Addr: "x", LogSampleMaxKeys: -1}, apierror.ConfigErrorCodeLogSampleMaxKeys},
		{"tls-only-cert", &WSConfig{Addr: "x", TLSCertFile: "cert.pem"}, apierror.ConfigErrorCodeTLS},
		{"trusted-proxies", &WSConfig{Addr: "x", TrustedProxies: []string{"bad"}}, apierror.ConfigErrorCodeTrustedProxies},
		{"whitelist-blank", &WSConfig{Addr: "x", EventNameWhitelist: []string{" "}}, apierror.ConfigErrorCodeEventNameWhitelist},
	}
	for _, tc := range cases {
		err := tc.cfg.Validate()
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
			t.Errorf("%s: err=%v want ErrConfigInvalid", tc.name, err)
			continue
		}
		var werr *apierror.Error
		if !errors.As(err, &werr) || werr.Code != tc.code || werr.Category != apierror.ErrorCategoryConfig {
			t.Errorf("%s: err=%+v want code %d", tc.name, werr, tc.code)
		}
	}

	// Invalid TLS files coverage.
	dir := t.TempDir()
	certPath := filepath.Join(dir, "bad-cert.pem")
	keyPath := filepath.Join(dir, "bad-key.pem")
	if err := os.WriteFile(certPath, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (&WSConfig{Addr: "x", TLSCertFile: certPath, TLSKeyFile: keyPath}).Validate(); err == nil {
		t.Fatal("invalid TLS files should fail")
	}

	// Valid boundaries and TLS cache success.
	valid := &WSConfig{
		Addr:                             "127.0.0.1:0",
		ServerID:                         1023,
		GoRoutineSize:                    -1,
		GoRoutineBlockSize:               0,
		IdleTimeout:                      -1,
		HeartbeatScanMode:                "index",
		HeartbeatScanShards:              256,
		MaxMessageSize:                   4,
		UnauthControlFramePolicy:         "allow_ping_pong",
		ProtocolVersion:                  "v1",
		MapLegacyType7ToSYS:              true,
		SpaceManagerMode:                 "shadow",
		StopNotifyMode:                   "async",
		StopNotifyWorkers:                64,
		StopNotifyQueueSize:              65536,
		StopNotifyErrorQueueSize:         4096,
		StopNotifyTimeoutSeconds:         300,
		SpaceBroadcastWorkers:            64,
		SpaceBroadcastQueueSize:          65536,
		SpaceBroadcastQueueBytes:         1024 * 1024 * 1024,
		SpaceBroadcastMaxSpaces:          1024,
		SpaceBroadcastMaxErrorSamples:    1024,
		SpaceBroadcastAuthWorkers:        64,
		SpaceBroadcastAuthTimeoutSeconds: 60,
		LogSampleEnabled:                 true,
		LogSampleFirst:                   5,
		LogSampleThereafter:              5,
		LogSamplePeriodSeconds:           10,
		LogSampleMaxKeys:                 128,
		CallbackControlEnabled:           true,
		CallbackTimeoutSeconds:           300,
		CallbackMaxConcurrency:           1024,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid boundaries err=%v", err)
	}
	for _, mode := range []string{"", "off", "shadow", "manager"} {
		if err := (&WSConfig{Addr: "x", SpaceManagerMode: mode}).Validate(); err != nil {
			t.Fatalf("space_manager_mode %q invalid: %v", mode, err)
		}
	}
	if valid.TLSCert() != nil {
		t.Fatal("no TLS cert expected")
	}
	certFile, keyFile := genCert(t)
	tlsCfg := &WSConfig{Addr: "x", TLSCertFile: certFile, TLSKeyFile: keyFile}
	if err := tlsCfg.Validate(); err != nil || tlsCfg.TLSCert() == nil {
		t.Fatalf("TLS validate cert=%v err=%v", tlsCfg.TLSCert(), err)
	}
}

func genCert(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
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
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestParseTrustedProxyPrefixesAndLoadConfig(t *testing.T) {
	prefixes, err := ParseTrustedProxyPrefixes([]string{" ", "127.0.0.1", "10.0.0.0/8", "::1", "::ffff:192.0.2.0/120"})
	if err != nil {
		t.Fatalf("parse prefixes err=%v", err)
	}
	if len(prefixes) != 4 || prefixes[0] != netip.MustParsePrefix("127.0.0.1/32") || prefixes[2] != netip.MustParsePrefix("::1/128") {
		t.Fatalf("prefixes=%v", prefixes)
	}
	if _, err := ParseTrustedProxyPrefixes([]string{"::ffff:192.0.2.0/64"}); err == nil {
		t.Fatal("IPv4-mapped CIDR with bits < 96 should fail")
	}
	if _, err := ParseTrustedProxyPrefixes([]string{"10.0.0.0/notcidr"}); err == nil {
		t.Fatal("invalid CIDR should fail")
	}
	if _, err := ParseTrustedProxyPrefixes([]string{"not-an-ip"}); err == nil {
		t.Fatal("invalid IP should fail")
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if _, err := LoadConfig(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing config should fail")
	}
	for name, content := range map[string]string{
		"bad.json":      `{`,
		"trailing.json": `{"addr":"x"}{"addr":"y"}`,
		"garbage.json":  `{"addr":"x"} garbage`,
		"invalid.json":  `{}`,
	} {
		_, err := LoadConfig(write(name, content))
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
			t.Fatalf("LoadConfig(%s) err=%v", name, err)
		}
	}
	_, legacyErr := LoadConfig(write("legacy.json", `{"addr":"127.0.0.1:0","enable_text_custom":true}`))
	if legacyErr == nil || !errors.Is(legacyErr, apierror.ErrConfigInvalid) || !strings.Contains(legacyErr.Error(), "unknown field") {
		t.Fatalf("LoadConfig legacy enable_text_custom err=%v, want unknown field rejection", legacyErr)
	}
	loaded, err := LoadConfig(write("ok.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || loaded.Addr == "" || loaded.IdleTimeout == 0 {
		t.Fatalf("LoadConfig valid loaded=%+v err=%v", loaded, err)
	}
	if loaded.LogSampleEnabled || loaded.LogSampleFirst != 1 || loaded.LogSampleThereafter != 0 ||
		loaded.LogSamplePeriodSeconds != 1 || loaded.LogSampleMaxKeys != 1024 {
		t.Fatalf("LoadConfig log sampling defaults = %+v", loaded)
	}
	if loaded.CallbackControlEnabled || loaded.CallbackTimeoutSeconds != 10 || loaded.CallbackMaxConcurrency != 64 {
		t.Fatalf("LoadConfig callback control defaults = %+v", loaded)
	}
	if loaded.ProtocolVersion != "auto" || loaded.MapLegacyType7ToSYS || loaded.MalformedFramePolicy != "strict" {
		t.Fatalf("LoadConfig protocol/malformed defaults = %+v", loaded)
	}
	callbackCfg, err := LoadConfig(write("callback.json", `{"addr":"127.0.0.1:0","callback_control_enabled":true,"callback_timeout_seconds":3,"callback_max_concurrency":8}`))
	if err != nil || !callbackCfg.CallbackControlEnabled || callbackCfg.CallbackTimeoutSeconds != 3 ||
		callbackCfg.CallbackMaxConcurrency != 8 {
		t.Fatalf("LoadConfig callback control loaded=%+v err=%v", callbackCfg, err)
	}
	if _, err := LoadConfig(write("callback-bad.json", `{"addr":"127.0.0.1:0","callback_timeout_seconds":301}`)); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("LoadConfig invalid callback timeout err=%v, want ErrConfigInvalid", err)
	}
	sampled, err := LoadConfig(write("logsample.json", `{"addr":"127.0.0.1:0","log_sample_enabled":true,"log_sample_first":2,"log_sample_thereafter":3,"log_sample_period_seconds":5,"log_sample_max_keys":64}`))
	if err != nil || !sampled.LogSampleEnabled || sampled.LogSampleFirst != 2 ||
		sampled.LogSampleThereafter != 3 || sampled.LogSamplePeriodSeconds != 5 ||
		sampled.LogSampleMaxKeys != 64 {
		t.Fatalf("LoadConfig log sampling loaded=%+v err=%v", sampled, err)
	}
	if _, err := LoadConfig(write("logsample-bad.json", `{"addr":"127.0.0.1:0","log_sample_first":-1}`)); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("LoadConfig negative log sampling err=%v, want ErrConfigInvalid", err)
	}
}

func TestCloneTLSCertDeepCopy(t *testing.T) {
	certFile, keyFile := genCert(t)
	loaded, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatalf("load key pair: %v", err)
	}
	leaf, err := x509.ParseCertificate(loaded.Certificate[0])
	if err != nil {
		t.Fatalf("parse leaf: %v", err)
	}
	loaded.Leaf = leaf
	loaded.OCSPStaple = []byte{1, 2}
	loaded.SignedCertificateTimestamps = [][]byte{{3, 4}}

	cfg := &WSConfig{tlsCert: &loaded}
	clone := cfg.Clone()
	if clone.TLSCert() == cfg.TLSCert() {
		t.Fatal("Clone must create a new TLS certificate object")
	}
	cloneCert := clone.TLSCert()
	if len(cloneCert.Certificate) != len(loaded.Certificate) ||
		len(cloneCert.OCSPStaple) != 2 || len(cloneCert.SignedCertificateTimestamps) != 1 ||
		cloneCert.Leaf == loaded.Leaf {
		t.Fatalf("clone cert shape mismatch: %+v", cloneCert)
	}
	cloneCert.Certificate[0][0] ^= 0xff
	cloneCert.OCSPStaple[0] = 9
	cloneCert.SignedCertificateTimestamps[0][0] = 9
	cloneCert.Leaf.Subject.CommonName = "mutated"
	cloneCert.Leaf.Raw[0] ^= 0xff
	if loaded.Certificate[0][0] == cloneCert.Certificate[0][0] ||
		loaded.OCSPStaple[0] != 1 ||
		loaded.SignedCertificateTimestamps[0][0] != 3 ||
		loaded.Leaf.Subject.CommonName == "mutated" ||
		loaded.Leaf.Raw[0] == cloneCert.Leaf.Raw[0] {
		t.Fatal("mutating cloned TLS cert leaked into source")
	}

	// Leaf.Raw 非法：parse 失败时回退结构体拷贝。
	badLeaf := &tls.Certificate{Leaf: &x509.Certificate{Raw: []byte{1, 2, 3}, Subject: pkix.Name{CommonName: "bad"}}}
	badCfg := &WSConfig{tlsCert: badLeaf}
	badClone := badCfg.Clone()
	if badClone.TLSCert().Leaf == badLeaf.Leaf || badClone.TLSCert().Leaf.Subject.CommonName != "bad" {
		t.Fatalf("bad leaf clone = %+v", badClone.TLSCert().Leaf)
	}
	badClone.TLSCert().Leaf.Subject.CommonName = "changed"
	if badLeaf.Leaf.Subject.CommonName != "bad" {
		t.Fatal("bad leaf clone mutation leaked")
	}

	// Leaf.Raw 为空：直接浅拷贝 Leaf。
	emptyLeaf := &tls.Certificate{Leaf: &x509.Certificate{Subject: pkix.Name{CommonName: "empty"}}}
	emptyClone := (&WSConfig{tlsCert: emptyLeaf}).Clone()
	if emptyClone.TLSCert().Leaf == emptyLeaf.Leaf || emptyClone.TLSCert().Leaf.Subject.CommonName != "empty" {
		t.Fatalf("empty leaf clone = %+v", emptyClone.TLSCert().Leaf)
	}

	// 可选切片与 Leaf 为 nil。
	bare := &tls.Certificate{}
	bareClone := (&WSConfig{tlsCert: bare}).Clone()
	if bareClone.TLSCert() == bare || bareClone.TLSCert().Certificate != nil || bareClone.TLSCert().Leaf != nil {
		t.Fatalf("bare cert clone = %+v", bareClone.TLSCert())
	}
}

func TestMalformedFramePolicyValidation(t *testing.T) {
	for _, policy := range []string{"", "default", "strict", "lenient"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", MalformedFramePolicy: policy}
		cfg.ApplyDefaults()
		want := policy
		if want == "" {
			want = "strict"
		}
		if cfg.MalformedFramePolicy != want {
			t.Fatalf("ApplyDefaults malformed_frame_policy %q -> %q, want %q", policy, cfg.MalformedFramePolicy, want)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("policy %q should validate: %v", policy, err)
		}
	}
	// 显式兼容策略与严格默认在 Clone/JSON 透传中保持。
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	compat, err := LoadConfig(write("malformed-default.json", `{"addr":"127.0.0.1:0","malformed_frame_policy":"default"}`))
	if err != nil || compat.MalformedFramePolicy != "default" {
		t.Fatalf("LoadConfig malformed default = %+v err=%v", compat, err)
	}
	lenientClone := (&WSConfig{MalformedFramePolicy: "lenient"}).Clone()
	if lenientClone.MalformedFramePolicy != "lenient" {
		t.Fatalf("Clone malformed policy = %q", lenientClone.MalformedFramePolicy)
	}
	strictDefault, err := LoadConfig(write("malformed-defaulted.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || strictDefault.MalformedFramePolicy != "strict" {
		t.Fatalf("LoadConfig malformed defaulted = %+v err=%v", strictDefault, err)
	}
}

func TestUnauthControlFramePolicyConfig(t *testing.T) {
	for _, policy := range []string{"", "reject", "allow_ping_pong"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", UnauthControlFramePolicy: policy}
		cfg.ApplyDefaults()
		if cfg.UnauthControlFramePolicy != policy {
			t.Fatalf("ApplyDefaults rewrote unauth_control_frame_policy %q to %q", policy, cfg.UnauthControlFramePolicy)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("unauth_control_frame_policy %q should validate: %v", policy, err)
		}
	}
	defaultCfg := &WSConfig{Addr: "127.0.0.1:0"}
	defaultCfg.ApplyDefaults()
	if defaultCfg.UnauthControlFramePolicy != "" {
		t.Fatalf("default unauth_control_frame_policy = %q, want empty (strict reject)", defaultCfg.UnauthControlFramePolicy)
	}
	for _, bad := range []string{"allow", "ALLOW_PING_PONG", " allow_ping_pong", "reject_all"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", UnauthControlFramePolicy: bad}
		err := cfg.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
			werr.Code != ConfigErrorCodeUnauthControlFramePolicy || werr.Category != apierror.ErrorCategoryConfig {
			t.Fatalf("unauth_control_frame_policy %q err=%+v want code %d", bad, werr, ConfigErrorCodeUnauthControlFramePolicy)
		}
	}
	if ConfigErrorCodeUnauthControlFramePolicy != 1045 {
		t.Fatalf("ConfigErrorCodeUnauthControlFramePolicy = %d, want 1045", ConfigErrorCodeUnauthControlFramePolicy)
	}

	orig := &WSConfig{Addr: "x", UnauthControlFramePolicy: "allow_ping_pong"}
	clone := orig.Clone()
	if clone.UnauthControlFramePolicy != "allow_ping_pong" {
		t.Fatalf("Clone lost unauth_control_frame_policy: %+v", clone)
	}
	clone.UnauthControlFramePolicy = "reject"
	if orig.UnauthControlFramePolicy != "allow_ping_pong" {
		t.Fatalf("Clone mutation leaked into source: %+v", orig)
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	loaded, err := LoadConfig(write("unauth-allow.json", `{"addr":"127.0.0.1:0","unauth_control_frame_policy":"allow_ping_pong"}`))
	if err != nil || loaded.UnauthControlFramePolicy != "allow_ping_pong" {
		t.Fatalf("LoadConfig allow loaded=%+v err=%v", loaded, err)
	}
	loadedReject, err := LoadConfig(write("unauth-reject.json", `{"addr":"127.0.0.1:0","unauth_control_frame_policy":"reject"}`))
	if err != nil || loadedReject.UnauthControlFramePolicy != "reject" {
		t.Fatalf("LoadConfig reject loaded=%+v err=%v", loadedReject, err)
	}
	loadedDefault, err := LoadConfig(write("unauth-default.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || loadedDefault.UnauthControlFramePolicy != "" {
		t.Fatalf("LoadConfig default loaded=%+v err=%v", loadedDefault, err)
	}
	_, badErr := LoadConfig(write("unauth-bad.json", `{"addr":"127.0.0.1:0","unauth_control_frame_policy":"bad"}`))
	var werr *apierror.Error
	if badErr == nil || !errors.Is(badErr, apierror.ErrConfigInvalid) || !errors.As(badErr, &werr) ||
		werr.Code != ConfigErrorCodeUnauthControlFramePolicy {
		t.Fatalf("LoadConfig invalid unauth policy err=%+v want code %d", werr, ConfigErrorCodeUnauthControlFramePolicy)
	}
}

func TestServerClientsShardsValidation(t *testing.T) {
	for _, shards := range []int{0, 1, 2, 8, 64} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", ServerClientsShards: shards}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("shards %d should validate: %v", shards, err)
		}
	}
}

func TestProtocolVersionAndLegacyType7Config(t *testing.T) {
	for _, version := range []string{"", "v1", "v2", "auto"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: version, MaxMessageSize: 8}
		cfg.ApplyDefaults()
		want := version
		if want == "" {
			want = "auto"
		}
		if cfg.ProtocolVersion != want {
			t.Fatalf("ApplyDefaults protocol_version %q -> %q, want %q", version, cfg.ProtocolVersion, want)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("protocol_version %q should validate: %v", version, err)
		}
	}
	// 空值默认归一化为 auto（v2 默认协商优先 v2），MapLegacyType7ToSYS 默认 false。
	compat := &WSConfig{Addr: "127.0.0.1:0"}
	compat.ApplyDefaults()
	if compat.ProtocolVersion != "auto" || compat.MapLegacyType7ToSYS {
		t.Fatalf("compat defaults = %+v", compat)
	}
	if err := compat.Validate(); err != nil {
		t.Fatalf("compat config should validate: %v", err)
	}
	// 显式 v1 回退可在 ApplyDefaults/Clone/JSON 中保持。
	v1Cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "v1"}
	v1Cfg.ApplyDefaults()
	if v1Cfg.ProtocolVersion != "v1" || v1Cfg.Clone().ProtocolVersion != "v1" {
		t.Fatalf("explicit v1 fallback not preserved: %+v", v1Cfg)
	}
	v2DefaultMax := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "v2"}
	v2DefaultMax.ApplyDefaults()
	if err := v2DefaultMax.Validate(); err != nil {
		t.Fatalf("v2 with default max_message_size should validate: %v", err)
	}
	// v1 允许 4 字节帧头上限；""/auto/v2 均要求正数上限 >= 8（8 字节帧头）。
	if err := (&WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "v1", MaxMessageSize: 4}).Validate(); err != nil {
		t.Fatalf("protocol_version v1 with max_message_size 4 should validate: %v", err)
	}
	for _, version := range []string{"", "auto", "v2"} {
		for _, size := range []int64{4, 5, 6, 7} {
			cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: version, MaxMessageSize: size}
			err := cfg.Validate()
			var werr *apierror.Error
			if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
				werr.Code != apierror.ConfigErrorCodeMaxMessageSize || werr.Category != apierror.ErrorCategoryConfig {
				t.Fatalf("protocol_version %q max_message_size %d err=%+v want max_message_size code", version, size, werr)
			}
		}
	}
	for _, bad := range []string{"v3", "V1", " v1", "legacy"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: bad}
		err := cfg.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
			werr.Code != ConfigErrorCodeProtocolVersion || werr.Category != apierror.ErrorCategoryConfig {
			t.Fatalf("protocol_version %q err=%+v want code %d", bad, werr, ConfigErrorCodeProtocolVersion)
		}
	}

	// Clone 深拷贝标量字段（修改副本不影响原配置）。
	orig := &WSConfig{Addr: "x", ProtocolVersion: "v2", MapLegacyType7ToSYS: true, MaxMessageSize: 8}
	clone := orig.Clone()
	if clone.ProtocolVersion != "v2" || !clone.MapLegacyType7ToSYS {
		t.Fatalf("Clone lost protocol config: %+v", clone)
	}
	clone.ProtocolVersion = "auto"
	clone.MapLegacyType7ToSYS = false
	if orig.ProtocolVersion != "v2" || !orig.MapLegacyType7ToSYS {
		t.Fatalf("Clone mutation leaked into source: %+v", orig)
	}

	// LoadConfig 严格 JSON：合法加载、非法值校验失败、未知字段拒绝。
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	defaultLoaded, err := LoadConfig(write("protocol-default.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || defaultLoaded.ProtocolVersion != "auto" || defaultLoaded.MapLegacyType7ToSYS || defaultLoaded.MalformedFramePolicy != "strict" {
		t.Fatalf("LoadConfig default protocol = %+v err=%v", defaultLoaded, err)
	}
	loaded, err := LoadConfig(write("protocol.json", `{"addr":"127.0.0.1:0","protocol_version":"v2","max_message_size":8,"map_legacy_type7_to_sys":true}`))
	if err != nil || loaded.ProtocolVersion != "v2" || loaded.MaxMessageSize != 8 || !loaded.MapLegacyType7ToSYS {
		t.Fatalf("LoadConfig protocol loaded=%+v err=%v", loaded, err)
	}
	loadedV1, err := LoadConfig(write("protocol-v1.json", `{"addr":"127.0.0.1:0","protocol_version":"v1","map_legacy_type7_to_sys":true}`))
	if err != nil || loadedV1.ProtocolVersion != "v1" || !loadedV1.MapLegacyType7ToSYS || loadedV1.MaxMessageSize == 0 {
		t.Fatalf("LoadConfig v1 loaded=%+v err=%v", loadedV1, err)
	}
	_, badErr := LoadConfig(write("protocol-bad.json", `{"addr":"127.0.0.1:0","protocol_version":"v3"}`))
	var werr *apierror.Error
	if badErr == nil || !errors.Is(badErr, apierror.ErrConfigInvalid) || !errors.As(badErr, &werr) || werr.Code != ConfigErrorCodeProtocolVersion {
		t.Fatalf("LoadConfig invalid protocol err=%+v want code %d", werr, ConfigErrorCodeProtocolVersion)
	}
	_, smallErr := LoadConfig(write("protocol-v2-small.json", `{"addr":"127.0.0.1:0","protocol_version":"v2","max_message_size":7}`))
	werr = nil
	if smallErr == nil || !errors.Is(smallErr, apierror.ErrConfigInvalid) || !errors.As(smallErr, &werr) || werr.Code != apierror.ConfigErrorCodeMaxMessageSize {
		t.Fatalf("LoadConfig v2 small max err=%+v", smallErr)
	}
	_, unknownErr := LoadConfig(write("protocol-unknown.json", `{"addr":"127.0.0.1:0","protocol_version":"v2","unknown_field":true}`))
	if unknownErr == nil || !errors.Is(unknownErr, apierror.ErrConfigInvalid) || !strings.Contains(unknownErr.Error(), "unknown field") {
		t.Fatalf("LoadConfig unknown field err=%v, want unknown field rejection", unknownErr)
	}
}

func TestTLSReloadIntervalConfig(t *testing.T) {
	// 默认关闭：ApplyDefaults 保持 0；Clone 保留标量字段。
	zero := &WSConfig{}
	zero.ApplyDefaults()
	if zero.TLSReloadIntervalSeconds != 0 {
		t.Fatalf("default tls_reload_interval_seconds = %d, want 0", zero.TLSReloadIntervalSeconds)
	}
	orig := &WSConfig{Addr: "127.0.0.1:0", TLSReloadIntervalSeconds: 5}
	clone := orig.Clone()
	if clone.TLSReloadIntervalSeconds != 5 {
		t.Fatalf("Clone lost tls_reload_interval_seconds: %+v", clone)
	}
	clone.TLSReloadIntervalSeconds = 9
	if orig.TLSReloadIntervalSeconds != 5 {
		t.Fatalf("Clone mutation leaked: %+v", orig)
	}

	// 负数校验失败，沿用 TLS 错误码。
	neg := &WSConfig{Addr: "x", TLSReloadIntervalSeconds: -1}
	err := neg.Validate()
	var werr *apierror.Error
	if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
		werr.Code != apierror.ConfigErrorCodeTLS || werr.Category != apierror.ErrorCategoryConfig {
		t.Fatalf("negative tls_reload_interval_seconds err=%+v want TLS config code", werr)
	}

	// LoadConfig 严格 JSON 解析正数并校验证书文件；零值默认关闭。
	certFile, keyFile := genCert(t)
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	jsonCfg := `{"addr":"127.0.0.1:0","tls_cert_file":"` + certFile + `","tls_key_file":"` + keyFile + `","tls_reload_interval_seconds":7}`
	loaded, err := LoadConfig(write("tls-reload.json", jsonCfg))
	if err != nil || loaded.TLSReloadIntervalSeconds != 7 {
		t.Fatalf("LoadConfig tls reload loaded=%+v err=%v", loaded, err)
	}
	off, err := LoadConfig(write("tls-reload-off.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || off.TLSReloadIntervalSeconds != 0 {
		t.Fatalf("LoadConfig tls reload default loaded=%+v err=%v", off, err)
	}
	if _, err := LoadConfig(write("tls-reload-bad.json", `{"addr":"127.0.0.1:0","tls_reload_interval_seconds":-2}`)); err == nil ||
		!errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("LoadConfig negative tls reload err=%v, want ErrConfigInvalid", err)
	}
}

func TestDefaultizationCompatDefaultsAndExplicitFallbacks(t *testing.T) {
	// 默认归一化：heartbeat index、shared single-charge 开启、server clients 16 分片。
	zero := &WSConfig{Addr: "127.0.0.1:0"}
	zero.ApplyDefaults()
	if zero.HeartbeatScanMode != "index" || !zero.SharedPayloadSingleCharge ||
		zero.SharedPayloadLegacyBilling || zero.ServerClientsShards != 16 {
		t.Fatalf("defaultization mismatch: %+v", zero)
	}
	if err := zero.Validate(); err != nil {
		t.Fatalf("defaultized config should validate: %v", err)
	}
	// 显式 legacy/shadow 心跳模式仍可用。
	for _, mode := range []string{"legacy", "shadow"} {
		cfg := &WSConfig{Addr: "127.0.0.1:0", HeartbeatScanMode: mode}
		cfg.ApplyDefaults()
		if cfg.HeartbeatScanMode != mode {
			t.Fatalf("explicit heartbeat mode %q rewritten to %q", mode, cfg.HeartbeatScanMode)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("heartbeat mode %q validate: %v", mode, err)
		}
	}
	// Go 显式回退：legacy billing 优先关闭单次计费；显式 1 单分片保持。
	legacy := &WSConfig{Addr: "127.0.0.1:0", SharedPayloadSingleCharge: true, SharedPayloadLegacyBilling: true, ServerClientsShards: 1}
	legacy.ApplyDefaults()
	if legacy.SharedPayloadSingleCharge || !legacy.SharedPayloadLegacyBilling || legacy.ServerClientsShards != 1 {
		t.Fatalf("legacy fallback mismatch: %+v", legacy)
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	// JSON 未配置 -> 新默认。
	defaulted, err := LoadConfig(write("pf-default.json", `{"addr":"127.0.0.1:0"}`))
	if err != nil || defaulted.HeartbeatScanMode != "index" || !defaulted.SharedPayloadSingleCharge ||
		defaulted.ServerClientsShards != 16 {
		t.Fatalf("LoadConfig defaultized = %+v err=%v", defaulted, err)
	}
	// JSON 显式 false/0 兼容回退，Clone/再次 ApplyDefaults 保持。
	explicit, err := LoadConfig(write("pf-explicit.json",
		`{"addr":"127.0.0.1:0","shared_payload_single_charge":false,"server_clients_shards":0,"heartbeat_scan_mode":"legacy"}`))
	if err != nil || explicit.SharedPayloadSingleCharge || explicit.ServerClientsShards != 0 ||
		explicit.HeartbeatScanMode != "legacy" {
		t.Fatalf("LoadConfig explicit fallback = %+v err=%v", explicit, err)
	}
	cloned := explicit.Clone()
	cloned.ApplyDefaults()
	if cloned.SharedPayloadSingleCharge || cloned.ServerClientsShards != 0 {
		t.Fatalf("Clone lost explicit fallback flags: %+v", cloned)
	}
	// JSON 显式 true/1 保持。
	enabled, err := LoadConfig(write("pf-enabled.json",
		`{"addr":"127.0.0.1:0","shared_payload_single_charge":true,"server_clients_shards":1}`))
	if err != nil || !enabled.SharedPayloadSingleCharge || enabled.ServerClientsShards != 1 {
		t.Fatalf("LoadConfig explicit enabled = %+v err=%v", enabled, err)
	}
	// legacy billing 字段经 JSON 透传并强制旧逻辑。
	legacyJSON, err := LoadConfig(write("pf-legacy.json",
		`{"addr":"127.0.0.1:0","shared_payload_legacy_billing":true}`))
	if err != nil || legacyJSON.SharedPayloadSingleCharge || !legacyJSON.SharedPayloadLegacyBilling {
		t.Fatalf("LoadConfig legacy billing = %+v err=%v", legacyJSON, err)
	}

	// UnmarshalJSON 分支：nil 接收者、非对象、未知字段。
	var nilCfg *WSConfig
	if err := nilCfg.UnmarshalJSON([]byte(`{}`)); err == nil {
		t.Fatal("nil receiver UnmarshalJSON should fail")
	}
	var bad WSConfig
	if err := json.Unmarshal([]byte(`[]`), &bad); err == nil {
		t.Fatal("array JSON should fail")
	}
	if err := json.Unmarshal([]byte(`{"addr":"x","unknown":true}`), &bad); err == nil {
		t.Fatal("unknown field should fail")
	}
}
