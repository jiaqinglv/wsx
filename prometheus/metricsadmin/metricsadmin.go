// Package metricsadmin 提供应用侧独立内部 /metrics HTTP 服务的可选实现：
// 配置化监听地址/路径、默认指标与 WriterPool/SpaceManagerShadow opt-in 指标、
// 广播阶段耗时 opt-in 指标合并输出，并支持服务端 TLS/mTLS 与 HTTP Basic
// Auth 保护。它不自动启动、不注册到 ws.Server 或 Kratos 路由，调用方需显式
// LoadConfig/Start，并在退出时 Shutdown。
package metricsadmin

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/prometheus"
)

// Config 是 /metrics 独立内部监听配置。密码不写入配置文件，仅通过环境变量名指定。
type Config struct {
	// Enabled 是否启用独立 /metrics 服务。
	Enabled bool `json:"enabled"`
	// Addr 监听地址。
	Addr string `json:"addr"`
	// Path 指标输出路径；空值默认 "/metrics"。
	Path string `json:"path"`
	// TLSCertFile 服务端 TLS 证书文件。
	TLSCertFile string `json:"tls_cert_file"`
	// TLSKeyFile 服务端 TLS 私钥文件。
	TLSKeyFile string `json:"tls_key_file"`
	// ClientCAFile 客户端 CA 文件（RequireMTLS 时用于校验客户端证书）。
	ClientCAFile string `json:"client_ca_file"`
	// RequireMTLS 是否要求双向 TLS 认证。
	RequireMTLS bool `json:"require_mtls"`
	// BasicAuthUser HTTP Basic Auth 用户名。
	BasicAuthUser string `json:"basic_auth_user"`
	// BasicAuthPassEnv 保存 Basic Auth 密码的环境变量名（密码不落配置文件）。
	BasicAuthPassEnv string `json:"basic_auth_password_env"`
	// WriterPoolMetrics 是否附加 WriterPool/SpaceManagerShadow 指标；nil 默认开启。
	WriterPoolMetrics *bool `json:"writer_pool_metrics,omitempty"`
	// BroadcastMetrics 是否附加广播阶段耗时/队列指标；nil 默认开启。
	BroadcastMetrics *bool `json:"broadcast_metrics,omitempty"`
	// CallbackMetrics 是否附加回调观测指标；nil 默认关闭，需显式开启。
	CallbackMetrics *bool `json:"callback_metrics,omitempty"`
}

// LoadConfig 严格加载 JSON 配置（拒绝未知字段与尾随数据）；path 为配置文件路径，
// cfg.Path 为空时默认 "/metrics"。
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("metricsadmin: trailing data")
	}
	if cfg.Path == "" {
		cfg.Path = "/metrics"
	}
	return &cfg, nil
}

// IncludeWriterPoolMetrics 返回是否追加 WriterPool/SpaceManagerShadow opt-in 指标；
// 未显式配置时默认开启。
func (c *Config) IncludeWriterPoolMetrics() bool {
	return c == nil || c.WriterPoolMetrics == nil || *c.WriterPoolMetrics
}

// IncludeBroadcastMetrics 返回是否追加广播阶段耗时/队列 opt-in 指标；
// 未显式配置时默认开启。
func (c *Config) IncludeBroadcastMetrics() bool {
	return c == nil || c.BroadcastMetrics == nil || *c.BroadcastMetrics
}

// IncludeCallbackMetrics 返回是否追加回调观测 opt-in 指标；未显式配置时默认关闭。
func (c *Config) IncludeCallbackMetrics() bool {
	return c != nil && c.CallbackMetrics != nil && *c.CallbackMetrics
}

// validate 校验 metricsadmin 配置字段与 TLS/认证组合。
func (c *Config) validate() error {
	if c.Addr == "" {
		return errors.New("metricsadmin: addr is empty")
	}
	if !strings.HasPrefix(c.Path, "/") {
		return errors.New("metricsadmin: path must start with /")
	}
	tlsConfigured := c.TLSCertFile != "" || c.TLSKeyFile != "" || c.ClientCAFile != "" || c.RequireMTLS
	if tlsConfigured {
		if c.TLSCertFile == "" || c.TLSKeyFile == "" {
			return errors.New("metricsadmin: TLS/mTLS requires both tls_cert_file and tls_key_file")
		}
		if c.RequireMTLS && c.ClientCAFile == "" {
			return errors.New("metricsadmin: require_mtls requires client_ca_file")
		}
	}
	if c.BasicAuthUser != "" {
		if c.TLSCertFile == "" {
			return errors.New("metricsadmin: basic auth requires tls_cert_file/tls_key_file")
		}
		if c.BasicAuthPassEnv == "" {
			return errors.New("metricsadmin: basic_auth_password_env is empty")
		}
		if os.Getenv(c.BasicAuthPassEnv) == "" {
			return fmt.Errorf("metricsadmin: basic auth password env %s is empty", c.BasicAuthPassEnv)
		}
	}
	return nil
}

// Server 封装已启动的内部 metrics HTTP 服务。
type Server struct {
	http  *http.Server
	lis   net.Listener
	errCh chan error
}

// Start 启动独立内部 metrics 服务并立即返回；cfg 为 nil 或 Enabled=false 时返回 (nil, nil)。
// 监听端口同步绑定，绑定/证书/Basic Auth 配置错误会直接返回 error。
func Start(cfg *Config, source prometheus.StatsSource) (*Server, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	tlsCfg, err := buildTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	handler := buildHandler(cfg, source)
	lis, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		lis = tls.NewListener(lis, tlsCfg)
	}
	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	s := &Server{http: httpSrv, lis: lis, errCh: make(chan error, 1)}
	go s.serve()
	return s, nil
}

// buildTLSConfig 根据配置构建服务端 TLS/mTLS 配置。
func buildTLSConfig(cfg *Config) (*tls.Config, error) {
	if cfg.TLSCertFile == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		return nil, fmt.Errorf("metricsadmin: load server certificate: %w", err)
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if cfg.ClientCAFile != "" {
		caPEM, err := os.ReadFile(cfg.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("metricsadmin: read client CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("metricsadmin: parse client CA PEM failed")
		}
		tlsCfg.ClientCAs = pool
		if cfg.RequireMTLS {
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	}
	return tlsCfg, nil
}

// buildHandler 构建带可选 Basic Auth 保护的 /metrics HTTP handler。
func buildHandler(cfg *Config, source prometheus.StatsSource) http.Handler {
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var stats ws.ServerStats
		if source != nil {
			stats = source.Stats()
		}
		body := prometheus.MetricsText(stats)
		if cfg.IncludeWriterPoolMetrics() {
			body += prometheus.WriterPoolMetricsText(stats)
		}
		if cfg.IncludeBroadcastMetrics() {
			body += prometheus.BroadcastMetricsText(stats)
		}
		if cfg.IncludeCallbackMetrics() {
			body += prometheus.CallbackMetricsText(stats)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, body)
		}
	})

	handler := metricsHandler
	if cfg.BasicAuthUser != "" {
		user := cfg.BasicAuthUser
		pass := os.Getenv(cfg.BasicAuthPassEnv)
		next := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			u, p, ok := r.BasicAuth()
			userOK := subtle.ConstantTimeCompare([]byte(u), []byte(user)) == 1
			passOK := subtle.ConstantTimeCompare([]byte(p), []byte(pass)) == 1
			if !ok || !userOK || !passOK {
				w.Header().Set("WWW-Authenticate", `Basic realm="wsx-metrics", charset="UTF-8"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	mux := http.NewServeMux()
	mux.Handle(cfg.Path, handler)
	return mux
}

// serve 启动内部 HTTP 服务并在非正常关闭时记录错误。
func (s *Server) serve() {
	err := s.http.Serve(s.lis)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		select {
		case s.errCh <- err:
		default:
		}
	}
}

// Addr 返回实际监听地址（含 TLS 包装后的底层地址）；nil 安全返回空字符串。
func (s *Server) Addr() string {
	if s == nil || s.lis == nil {
		return ""
	}
	return s.lis.Addr().String()
}

// Shutdown 优雅关闭内部 metrics 服务；nil 安全。
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.http == nil {
		return nil
	}
	return s.http.Shutdown(ctx)
}

// Err 返回运行期 Serve 异步错误（缓冲 1）；nil 安全返回 nil。
func (s *Server) Err() <-chan error {
	if s == nil {
		return nil
	}
	return s.errCh
}
