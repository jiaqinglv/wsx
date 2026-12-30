// tls_server.go 提供服务端自定义 tls.Config 与 opt-in RequireTLS 校验：
// 自定义 tls.Config 仅允许在服务器启动前设置，优先于证书文件配置；
// RequireTLS 默认关闭，保持严格 wss 默认不变（属范围外边界的显式 opt-in 能力）。

package ws

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// SetTLSConfig 设置自定义服务端 tls.Config（仅允许在服务器启动前/状态为 Created 时调用）。
// cfg 为 nil 表示清除自定义配置并回退到 tls_cert_file/tls_key_file 配置。
// 设置时深拷贝 cfg（Certificates/CA 池/切片/映射与 Leaf 独立），若 MinVersion 低于
// TLS 1.2（含 0 默认值）统一提升到 TLS 1.2，避免弱版本配置生效；
// 后续修改调用方 cfg 不影响已设置配置。自定义配置优先于 tls_cert_file/tls_key_file。
// 返回 nil 表示成功；nil Server 返回参数错误；非 Created 状态返回状态错误。
func (ws *Server) SetTLSConfig(cfg *tls.Config) error {
	if ws == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	// 与 Start 共享 startMu，关闭“检查 Created 后、listen 读取 tlsConfig 前”的竞态窗口。
	ws.startMu.Lock()
	defer ws.startMu.Unlock()
	if atomic.LoadInt32(&ws.state) != serverStateCreated {
		return NewError(ErrorCategoryServer, ErrorCodeState, "tls config must be set before server start", ErrServerAlreadyStarted)
	}
	if cfg == nil {
		ws.tlsConfigMu.Lock()
		ws.tlsConfig = nil
		ws.tlsConfigMu.Unlock()
		return nil
	}
	cloned := cfg.Clone()
	if cfg.Certificates != nil {
		cloned.Certificates = make([]tls.Certificate, len(cfg.Certificates))
		for i := range cfg.Certificates {
			cloned.Certificates[i] = cloneServerTLSCertificate(cfg.Certificates[i])
		}
	}
	if cfg.NameToCertificate != nil {
		cloned.NameToCertificate = make(map[string]*tls.Certificate, len(cfg.NameToCertificate))
		for name, cert := range cfg.NameToCertificate {
			if cert == nil {
				cloned.NameToCertificate[name] = nil
				continue
			}
			clonedCert := cloneServerTLSCertificate(*cert)
			cloned.NameToCertificate[name] = &clonedCert
		}
	}
	if cfg.ClientCAs != nil {
		cloned.ClientCAs = cfg.ClientCAs.Clone()
	}
	if cfg.RootCAs != nil {
		cloned.RootCAs = cfg.RootCAs.Clone()
	}
	cloned.NextProtos = append([]string(nil), cfg.NextProtos...)
	cloned.CipherSuites = append([]uint16(nil), cfg.CipherSuites...)
	cloned.CurvePreferences = append([]tls.CurveID(nil), cfg.CurvePreferences...)
	cloned.EncryptedClientHelloConfigList = append([]byte(nil), cfg.EncryptedClientHelloConfigList...)
	if cloned.MinVersion < tls.VersionTLS12 {
		cloned.MinVersion = tls.VersionTLS12
	}
	ws.tlsConfigMu.Lock()
	ws.tlsConfig = cloned
	ws.tlsConfigMu.Unlock()
	return nil
}

// cloneServerTLSCertificate 深拷贝证书字节切片（Certificate/OCSP/SCT），
// 避免调用方后续修改污染已保存的服务端 TLS 配置。
func cloneServerTLSCertificate(in tls.Certificate) tls.Certificate {
	out := in
	out.Certificate = make([][]byte, len(in.Certificate))
	for i := range in.Certificate {
		out.Certificate[i] = append([]byte(nil), in.Certificate[i]...)
	}
	out.OCSPStaple = append([]byte(nil), in.OCSPStaple...)
	out.SignedCertificateTimestamps = make([][]byte, len(in.SignedCertificateTimestamps))
	for i := range in.SignedCertificateTimestamps {
		out.SignedCertificateTimestamps[i] = append([]byte(nil), in.SignedCertificateTimestamps[i]...)
	}
	if in.Leaf != nil {
		raw := append([]byte(nil), in.Leaf.Raw...)
		if len(raw) > 0 {
			if parsed, err := x509.ParseCertificate(raw); err == nil {
				out.Leaf = parsed
				return out
			}
		}
		out.Leaf = cloneX509CertificateFallback(in.Leaf)
	}
	return out
}

// cloneX509CertificateFallback 在 Leaf.Raw 为空或无法重新解析时深拷贝可变切片字段，
// 避免调用方后续修改污染已保存配置。
func cloneX509CertificateFallback(in *x509.Certificate) *x509.Certificate {
	if in == nil {
		return nil
	}
	// 先浅拷贝结构体，再对其中所有切片/映射/指针字段逐项深拷贝，确保副本与原证书无别名。
	out := *in
	cloneBytes := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		return append([]byte(nil), b...)
	}
	cloneStrings := func(s []string) []string {
		if s == nil {
			return nil
		}
		return append([]string(nil), s...)
	}
	cloneExtensions := func(exts []pkix.Extension) []pkix.Extension {
		if exts == nil {
			return nil
		}
		res := make([]pkix.Extension, len(exts))
		for i, ext := range exts {
			res[i] = ext
			res[i].Value = cloneBytes(ext.Value)
		}
		return res
	}
	cloneOIDs := func(oids []asn1.ObjectIdentifier) []asn1.ObjectIdentifier {
		if oids == nil {
			return nil
		}
		res := make([]asn1.ObjectIdentifier, len(oids))
		for i, oid := range oids {
			res[i] = append(asn1.ObjectIdentifier(nil), oid...)
		}
		return res
	}
	cloneName := func(n pkix.Name) pkix.Name {
		if n.Names != nil {
			n.Names = append([]pkix.AttributeTypeAndValue(nil), n.Names...)
		}
		if n.ExtraNames != nil {
			n.ExtraNames = append([]pkix.AttributeTypeAndValue(nil), n.ExtraNames...)
		}
		return n
	}
	out.Raw = cloneBytes(in.Raw)
	out.RawTBSCertificate = cloneBytes(in.RawTBSCertificate)
	out.RawSubjectPublicKeyInfo = cloneBytes(in.RawSubjectPublicKeyInfo)
	out.RawSubject = cloneBytes(in.RawSubject)
	out.RawIssuer = cloneBytes(in.RawIssuer)
	out.Signature = cloneBytes(in.Signature)
	if in.SerialNumber != nil {
		out.SerialNumber = new(big.Int).Set(in.SerialNumber)
	}
	out.Issuer = cloneName(in.Issuer)
	out.Subject = cloneName(in.Subject)
	out.Extensions = cloneExtensions(in.Extensions)
	out.ExtraExtensions = cloneExtensions(in.ExtraExtensions)
	out.UnhandledCriticalExtensions = cloneOIDs(in.UnhandledCriticalExtensions)
	if in.ExtKeyUsage != nil {
		out.ExtKeyUsage = append([]x509.ExtKeyUsage(nil), in.ExtKeyUsage...)
	}
	out.UnknownExtKeyUsage = cloneOIDs(in.UnknownExtKeyUsage)
	out.SubjectKeyId = cloneBytes(in.SubjectKeyId)
	out.AuthorityKeyId = cloneBytes(in.AuthorityKeyId)
	out.OCSPServer = cloneStrings(in.OCSPServer)
	out.IssuingCertificateURL = cloneStrings(in.IssuingCertificateURL)
	out.DNSNames = cloneStrings(in.DNSNames)
	out.EmailAddresses = cloneStrings(in.EmailAddresses)
	if in.IPAddresses != nil {
		out.IPAddresses = make([]net.IP, len(in.IPAddresses))
		for i := range in.IPAddresses {
			out.IPAddresses[i] = cloneBytes(in.IPAddresses[i])
		}
	}
	if in.URIs != nil {
		out.URIs = make([]*url.URL, len(in.URIs))
		for i, u := range in.URIs {
			if u != nil {
				out.URIs[i] = new(url.URL)
				*out.URIs[i] = *u
			}
		}
	}
	out.PermittedDNSDomains = cloneStrings(in.PermittedDNSDomains)
	out.ExcludedDNSDomains = cloneStrings(in.ExcludedDNSDomains)
	if in.PermittedIPRanges != nil {
		out.PermittedIPRanges = make([]*net.IPNet, len(in.PermittedIPRanges))
		for i, n := range in.PermittedIPRanges {
			if n != nil {
				cp := *n
				cp.IP = cloneBytes(n.IP)
				cp.Mask = cloneBytes(n.Mask)
				out.PermittedIPRanges[i] = &cp
			}
		}
	}
	if in.ExcludedIPRanges != nil {
		out.ExcludedIPRanges = make([]*net.IPNet, len(in.ExcludedIPRanges))
		for i, n := range in.ExcludedIPRanges {
			if n != nil {
				cp := *n
				cp.IP = cloneBytes(n.IP)
				cp.Mask = cloneBytes(n.Mask)
				out.ExcludedIPRanges[i] = &cp
			}
		}
	}
	out.PermittedEmailAddresses = cloneStrings(in.PermittedEmailAddresses)
	out.ExcludedEmailAddresses = cloneStrings(in.ExcludedEmailAddresses)
	out.PermittedURIDomains = cloneStrings(in.PermittedURIDomains)
	out.ExcludedURIDomains = cloneStrings(in.ExcludedURIDomains)
	out.CRLDistributionPoints = cloneStrings(in.CRLDistributionPoints)
	out.PolicyIdentifiers = cloneOIDs(in.PolicyIdentifiers)
	if in.Policies != nil {
		out.Policies = append([]x509.OID(nil), in.Policies...)
	}
	// PublicKey 为接口值，需要按具体密钥类型复制大整数/字节切片避免共享可变底层。
	switch pub := in.PublicKey.(type) {
	case *rsa.PublicKey:
		if pub != nil {
			cp := *pub
			if pub.N != nil {
				cp.N = new(big.Int).Set(pub.N)
			}
			out.PublicKey = &cp
		}
	case *ecdsa.PublicKey:
		if pub != nil {
			cp := *pub
			if pub.X != nil {
				cp.X = new(big.Int).Set(pub.X)
			}
			if pub.Y != nil {
				cp.Y = new(big.Int).Set(pub.Y)
			}
			out.PublicKey = &cp
		}
	case ed25519.PublicKey:
		out.PublicKey = ed25519.PublicKey(cloneBytes(pub))
	}
	return &out
}

// customTLSConfig 返回自定义 TLS 配置的独立副本；未设置或 nil Server 返回 nil。
func (ws *Server) customTLSConfig() *tls.Config {
	if ws == nil {
		return nil
	}
	ws.tlsConfigMu.Lock()
	cfg := ws.tlsConfig
	ws.tlsConfigMu.Unlock()
	if cfg == nil {
		return nil
	}
	return cfg.Clone()
}

// requestSatisfiesTLS 判断升级请求是否满足 RequireTLS：
// 直连 r.TLS 非 nil 视为满足；或 TrustProxy 开启且直连对端为可信代理时，
// X-Forwarded-Proto 最右非空值为 https 视为满足；其余情况返回 false。
func (ws *Server) requestSatisfiesTLS(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	cfg := ws.configSnapshot()
	if cfg == nil || !cfg.TrustProxy {
		return false
	}
	if !isTrustedProxyRequest(r, cfg) {
		return false
	}
	return strings.EqualFold(forwardedProto(r.Header), "https")
}

// errServerTLSCertNotLoaded 表示文件模式 TLS 监听在证书槽为空时收到握手请求。
var errServerTLSCertNotLoaded = errors.New("tls certificate not loaded")

// tlsFileSignature 记录证书/私钥文件的大小、修改时间与内容哈希，
// 用于 watcher 跳过未变化文件，并避免同 size/mtime 内容替换漏检。
type tlsFileSignature struct {
	certSize int64
	certMod  time.Time
	keySize  int64
	keyMod   time.Time
	certHash [sha256.Size]byte
	keyHash  [sha256.Size]byte
}

// readTLSCertFiles 读取证书与私钥文件原文并计算内容签名；任一读取/stat 失败返回错误。
func readTLSCertFiles(certFile, keyFile string) (certPEM, keyPEM []byte, sig tlsFileSignature, err error) {
	certInfo, err := os.Stat(certFile)
	if err != nil {
		return nil, nil, tlsFileSignature{}, err
	}
	keyInfo, err := os.Stat(keyFile)
	if err != nil {
		return nil, nil, tlsFileSignature{}, err
	}
	certPEM, err = os.ReadFile(certFile)
	if err != nil {
		return nil, nil, tlsFileSignature{}, err
	}
	keyPEM, err = os.ReadFile(keyFile)
	if err != nil {
		return nil, nil, tlsFileSignature{}, err
	}
	return certPEM, keyPEM, tlsFileSignature{
		certSize: certInfo.Size(),
		certMod:  certInfo.ModTime(),
		keySize:  keyInfo.Size(),
		keyMod:   keyInfo.ModTime(),
		certHash: sha256.Sum256(certPEM),
		keyHash:  sha256.Sum256(keyPEM),
	}, nil
}

// tlsCertFileSignature 读取证书与私钥文件元数据与内容哈希；任一读取失败返回错误。
func tlsCertFileSignature(certFile, keyFile string) (tlsFileSignature, error) {
	_, _, sig, err := readTLSCertFiles(certFile, keyFile)
	return sig, err
}

// tlsCertificateContentSignature 根据已加载证书内容（DER 链与规范化私钥）生成内容签名，
// 用于复用缓存证书但磁盘文件已变化/不可读时记录真实已加载内容，确保与磁盘签名不相等。
func tlsCertificateContentSignature(cert *tls.Certificate) tlsFileSignature {
	if cert == nil {
		return tlsFileSignature{}
	}
	h := sha256.New()
	for _, raw := range cert.Certificate {
		_, _ = h.Write(raw)
	}
	var certHash, keyHash [sha256.Size]byte
	copy(certHash[:], h.Sum(nil))
	var keyLen int
	if keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey); err == nil {
		keyLen = len(keyDER)
		keyHash = sha256.Sum256(keyDER)
	}
	var certLen int64
	for _, raw := range cert.Certificate {
		certLen += int64(len(raw))
	}
	return tlsFileSignature{
		certSize: certLen,
		certHash: certHash,
		keySize:  int64(keyLen),
		keyHash:  keyHash,
	}
}

// certFileMatchesCertificate 判断证书文件 PEM 链与已加载证书的 DER 链是否一致。
func certFileMatchesCertificate(certPEM []byte, cert *tls.Certificate) bool {
	if cert == nil || len(cert.Certificate) == 0 {
		return false
	}
	var ders [][]byte
	rest := certPEM
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type == "CERTIFICATE" {
			ders = append(ders, block.Bytes)
		}
	}
	if len(ders) != len(cert.Certificate) {
		return false
	}
	for i := range ders {
		if !bytes.Equal(ders[i], cert.Certificate[i]) {
			return false
		}
	}
	return true
}

// serverCertificate 在 TLS 握手时为每个新连接读取当前原子证书槽。
// 证书槽以 atomic.Pointer 发布，读取无需 tlsReloadMu；写路径仍由该锁串行化。
// 已有连接握手完成后不复用该回调，因此热更新不会中断既有连接。
func (ws *Server) serverCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert := ws.tlsCertSlot.Load()
	if cert != nil {
		return cert, nil
	}
	return nil, errServerTLSCertNotLoaded
}

// fileTLSConfig 构造证书文件模式的监听 tls.Config：证书由原子槽动态提供，
// 初始证书优先复用 Validate 缓存（避免重复读盘/TOCTOU），否则从文件加载。
// 证书槽检查与写入同持 tlsReloadMu，避免与并发 ReloadTLSCert 互相覆盖；
// 复用缓存证书时仅在磁盘文件内容仍与缓存证书一致时记录内容签名，否则留空
// 让 watcher/下一次重载加载新证书，避免把校验后的磁盘签名误记为已加载证书签名。
func (ws *Server) fileTLSConfig(cfg *WSConfig) (*tls.Config, error) {
	ws.tlsReloadMu.Lock()
	if ws.tlsCertSlot.Load() == nil {
		if cached := cfg.TLSCert(); cached != nil {
			cert := cloneServerTLSCertificate(*cached)
			ws.tlsCertSlot.Store(&cert)
			certPEM, keyPEM, sig, err := readTLSCertFiles(cfg.TLSCertFile, cfg.TLSKeyFile)
			if err == nil && certFileMatchesCertificate(certPEM, cached) {
				if _, keyErr := tls.X509KeyPair(certPEM, keyPEM); keyErr == nil {
					ws.tlsReloadSig = sig
					ws.tlsReloadSigSet = true
				} else {
					ws.tlsReloadSig = tlsCertificateContentSignature(cached)
					ws.tlsReloadSigSet = true
				}
			} else {
				ws.tlsReloadSig = tlsCertificateContentSignature(cached)
				ws.tlsReloadSigSet = true
			}
		} else {
			certPEM, keyPEM, sig, err := readTLSCertFiles(cfg.TLSCertFile, cfg.TLSKeyFile)
			if err != nil {
				ws.tlsReloadMu.Unlock()
				return nil, err
			}
			loaded, err := tls.X509KeyPair(certPEM, keyPEM)
			if err != nil {
				ws.tlsReloadMu.Unlock()
				return nil, err
			}
			cert := cloneServerTLSCertificate(loaded)
			ws.tlsCertSlot.Store(&cert)
			ws.tlsReloadSig = sig
			ws.tlsReloadSigSet = true
		}
	}
	ws.tlsReloadMu.Unlock()
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: ws.serverCertificate,
	}, nil
}

// shouldWatchTLSCert 判断是否启动证书文件轮询 watcher：
// 仅 interval>0、配置了证书/私钥文件且未设置自定义 tls.Config 时启动。
func (ws *Server) shouldWatchTLSCert(cfg *WSConfig) bool {
	return cfg != nil && cfg.TLSReloadIntervalSeconds > 0 &&
		cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" &&
		ws.customTLSConfig() == nil
}

// tlsReloadError 累计证书重载失败次数并原样返回错误。
func (ws *Server) tlsReloadError(err error) error {
	ws.tlsReloadFailures.Add(1)
	return err
}

// ReloadTLSCert 从配置的 tls_cert_file/tls_key_file 重新加载证书并原子替换文件模式监听证书槽。
// 成功后新连接立即使用新证书，已有连接不中断；加载/校验失败时保留旧证书并返回错误。
// 设置自定义 tls.Config 时因其优先于证书文件（且可能提供 GetCertificate/GetConfigForClient），
// 本方法安全拒绝并返回 ErrorCategoryServer/ErrorCodeConflict，不覆盖用户回调。
func (ws *Server) ReloadTLSCert() error {
	if ws == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	return ws.reloadTLSCert(true)
}

// reloadTLSCert 在 tlsReloadMu 下执行重载。force=false 时先比对文件内容签名，
// 未变化则不重复加载；加载失败保留旧证书并累计失败计数。
// 失败时记录实际读到的坏文件内容签名（含内容哈希），同一内容不重复刷错；
// 恢复为内容不同的有效证书（即使 size/mtime 相同）后可再次重试成功。
func (ws *Server) reloadTLSCert(force bool) error {
	ws.tlsReloadMu.Lock()
	defer ws.tlsReloadMu.Unlock()
	if ws.customTLSConfig() != nil {
		return ws.tlsReloadError(NewError(ErrorCategoryServer, ErrorCodeConflict,
			"tls certificate reload conflicts with custom tls.Config (GetCertificate/GetConfigForClient or certificates take precedence)", nil))
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return ws.tlsReloadError(NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid))
	}
	if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
		return ws.tlsReloadError(NewError(ErrorCategoryServer, ErrorCodeState, "tls_cert_file/tls_key_file are not configured", nil))
	}
	certPEM, keyPEM, sig, readErr := readTLSCertFiles(cfg.TLSCertFile, cfg.TLSKeyFile)
	if readErr != nil {
		return ws.tlsReloadError(NewError(ErrorCategoryConfig, ConfigErrorCodeTLS, "stat tls certificate files failed", readErr))
	}
	if !force && ws.tlsReloadSigSet && sig == ws.tlsReloadSig {
		return nil
	}
	ws.tlsReloadAttempts.Add(1)
	loaded, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		// 记录坏文件的内容签名（含哈希），避免内容未变时每个 tick 重复加载/刷错误；
		// 恢复后的有效证书内容哈希不同，仍会触发重试。
		ws.tlsReloadSig = sig
		ws.tlsReloadSigSet = true
		return ws.tlsReloadError(NewError(ErrorCategoryConfig, ConfigErrorCodeTLS, "reload tls certificate failed", err))
	}
	cert := cloneServerTLSCertificate(loaded)
	ws.tlsCertSlot.Store(&cert)
	ws.tlsReloadSig = sig
	ws.tlsReloadSigSet = true
	return nil
}

// watchTLSCert 在后台按 interval 轮询证书文件变化并调用 reloadTLSCert(false)；
// 挂在 stopCh 与 Server.wg 上，Stop 关闭 stopCh 后返回并由 WaitGroup 等待退出。
func (ws *Server) watchTLSCert(interval time.Duration) {
	ticker := ws.serverClock().NewTicker(interval)
	defer ticker.Stop()
	ws.tlsReloadWatchers.Add(1)
	defer ws.tlsReloadWatchers.Add(-1)
	for {
		select {
		case <-ws.stopCh:
			return
		case <-ticker.C():
		}
		if err := ws.reloadTLSCert(false); err != nil {
			safeLogError(ws.loggerOrDefault(), "reload tls certificate failed", "error", err)
		}
		ws.tlsReloadTicks.Add(1)
	}
}
