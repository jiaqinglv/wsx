// Command loadtest 是可复用的配置压测/连接爬坡工具。
//
// 用法（仓库根目录）：
//
//	go run ./scripts/loadtest -profile performance -config example/config.performance.json \
//	  -mode load -clients 16 -duration 10s -rate 10000 -broadcast-interval 1s
//
//	go run ./scripts/loadtest -profile security -config example/config.security.json \
//	  -cert /tmp/cert.pem -key /tmp/key.pem -mode ramp \
//	  -stages 100,300,1000 -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 16
//
// 当前驱动端与服务端位于同一进程（同一 Go runtime）：goroutine/Heap/RSS/CPU 为两端合计值，
// 属于服务端单机资源的保守上界，不是 server-only 指标。独立 server/client 进程可作为后续扩展。
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/url"
	"os"
	"os/signal"
	"reflect"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

const (
	roomName       = "ramp-room"
	tokenValue     = "demo-token"
	echoType       = ws.ClientMessageType(100)
	broadcastType  = ws.ClientMessageType(101)
	authAckType    = ws.ClientMessageType(102)
	echoPayloadLen = 64
)

var errInvalidArgs = errors.New("invalid args")

var (
	startLoadClientFn = func(c *connect.ClientConnect) error { return c.Start() }
	sendAuthDataFn    = func(c *connect.ClientConnect, data *[]byte) error { return c.SendAuthData(data) }
	sendClientFn      = func(s *ws.Server, space string, id int64, typ ws.ClientMessageType, data any) error {
		return s.SendClient(space, id, typ, data)
	}
	sendAllSpaceFn = func(s *ws.Server, space string, typ ws.ClientMessageType, data any) []error {
		return s.SendAllSpace(space, typ, data)
	}
	sendAllSpaceAsyncFn = func(s *ws.Server, ctx context.Context, space string, typ ws.ClientMessageType, data any) (*ws.BroadcastTask, error) {
		return s.SendAllSpaceAsync(ctx, space, typ, data)
	}
	waitBroadcastTaskFn = func(t *ws.BroadcastTask, ctx context.Context) (*ws.BroadcastResult, error) {
		return t.Wait(ctx)
	}
	stopServerFn   = func(s *ws.Server, ctx context.Context) error { return s.Stop(ctx) }
	joinRoomFn     = func(s *ws.Server, room *ws.Space) error { return s.JoinSpace(room) }
	setTLSConfigFn = func(s *ws.Server, cfg *tls.Config) error { return s.SetTLSConfig(cfg) }
)

// config 是压测工具的完整运行配置。
type config struct {
	profile                string
	configPath             string
	role                   string
	listen                 string
	serverURL              string
	serverDuration         time.Duration
	statsInterval          time.Duration
	mode                   string
	clients                int
	duration               time.Duration
	rate                   int64
	stages                 []int
	stagesRaw              string
	hold                   time.Duration
	broadcastInterval      time.Duration
	broadcastSettleTimeout time.Duration
	sendInterval           time.Duration
	rampWorkers            int
	dialRate               int
	staggerEcho            bool
	sourceIPs              []net.IP
	sourceIPsRaw           string
	maxGoroutines          int
	cpuProfile             string
	outPath                string
	certFile               string
	keyFile                string
	clientCertFile         string
	clientKeyFile          string
	clientCAFile           string
	serverName             string
	mtls                   bool
	writeModel             string
	writeWorkers           int
	echoPayloadSize        int
	broadcastPayloadSize   int
	slowEchoPayloadSize    int
	slowConsumerRatio      float64
	slowConsumerMode       string
	slowConsumerDelay      time.Duration
}

// parseSourceIPs 解析源 IP 列表配置。
func parseSourceIPs(raw string) ([]net.IP, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	ips := make([]net.IP, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, fmt.Errorf("%w: source-ips contains empty token", errInvalidArgs)
		}
		ip := net.ParseIP(token)
		if ip == nil {
			return nil, fmt.Errorf("%w: invalid source-ips entry %q", errInvalidArgs, token)
		}
		ips = append(ips, ip)
	}
	return ips, nil
}

// validateProfile 校验压测 profile 名称。
func validateProfile(profile string) error {
	switch profile {
	case "security", "performance":
		return nil
	default:
		return fmt.Errorf("%w: profile must be security or performance, got %q", errInvalidArgs, profile)
	}
}

// validateRole 校验角色配置（server/client）。
func validateRole(role string) error {
	switch role {
	case "all", "server", "client":
		return nil
	default:
		return fmt.Errorf("%w: role must be all, server or client, got %q", errInvalidArgs, role)
	}
}

// validateServerURL 校验目标 WebSocket 服务地址。
func validateServerURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
		return fmt.Errorf("%w: server-url must be a ws:// or wss:// URL with host, got %q", errInvalidArgs, raw)
	}
	return nil
}

// resolveConfigPath 解析配置文件路径。
func resolveConfigPath(profile, configured string) (string, error) {
	if err := validateProfile(profile); err != nil {
		return "", err
	}
	if configured != "" {
		return configured, nil
	}
	if profile == "security" {
		return "example/config.security.json", nil
	}
	return "example/config.performance.json", nil
}

// applyWritePoolOverrides 将 CLI 写池参数覆盖到配置。
func applyWritePoolOverrides(cfg *config, wsCfg *ws.WSConfig) {
	if wsCfg == nil || cfg == nil {
		return
	}
	switch cfg.writeModel {
	case "pool":
		wsCfg.WriterPoolEnabled = true
	case "perconn":
		wsCfg.WriterPoolEnabled = false
	}
	if cfg.writeWorkers > 0 {
		wsCfg.WriterPoolWorkers = cfg.writeWorkers
	}
}

// effectiveWriteModel 返回生效的写入模型模式。
func effectiveWriteModel(wsCfg *ws.WSConfig) string {
	if wsCfg != nil && wsCfg.WriterPoolEnabled {
		return "pool"
	}
	return "perconn"
}

// writePoolConfigFields 输出写池配置字段。
func writePoolConfigFields(wsCfg *ws.WSConfig) string {
	workers := 0
	if wsCfg != nil {
		workers = wsCfg.WriterPoolWorkers
	}
	return fmt.Sprintf("write_model=%s write_pool_workers=%d", effectiveWriteModel(wsCfg), workers)
}

// validateMode 校验运行模式。
func validateMode(mode string) error {
	switch mode {
	case "load", "ramp":
		return nil
	default:
		return fmt.Errorf("%w: mode must be load or ramp, got %q", errInvalidArgs, mode)
	}
}

// validateWriteModel 校验写入模型取值。
func validateWriteModel(model string) error {
	switch model {
	case "", "perconn", "pool":
		return nil
	default:
		return fmt.Errorf("%w: write-model must be empty, perconn or pool, got %q", errInvalidArgs, model)
	}
}

const maxPayloadSize = 1 << 20

// bcastReceiptRingSize 为广播按序号收件计数环大小；单档 hold/duration 内广播轮数必须小于该值。
const bcastReceiptRingSize = 4096

// validatePayloadSize 校验负载大小范围。
func validatePayloadSize(name string, size int) error {
	if size < 0 || size > maxPayloadSize {
		return fmt.Errorf("%w: %s must be in [0,%d], got %d", errInvalidArgs, name, maxPayloadSize, size)
	}
	return nil
}

// validateSlowConsumerMode 校验慢消费者模式取值。
func validateSlowConsumerMode(mode string) error {
	switch mode {
	case "none", "stall", "slow":
		return nil
	default:
		return fmt.Errorf("%w: slow-consumer-mode must be none, stall or slow, got %q", errInvalidArgs, mode)
	}
}

// validateSlowConsumer 校验慢消费者相关配置组合。
func validateSlowConsumer(role string, mode string, ratio float64, delay time.Duration) error {
	if err := validateSlowConsumerMode(mode); err != nil {
		return err
	}
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return fmt.Errorf("%w: slow-consumer-ratio must be in [0,1], got %v", errInvalidArgs, ratio)
	}
	if role == "server" && (mode != "none" || ratio != 0) {
		return fmt.Errorf("%w: -slow-consumer-mode/-slow-consumer-ratio are only valid with -role all or client", errInvalidArgs)
	}
	if mode == "none" && ratio != 0 {
		return fmt.Errorf("%w: slow-consumer-ratio requires slow-consumer-mode stall or slow", errInvalidArgs)
	}
	if mode != "none" && (ratio <= 0 || ratio >= 1) {
		return fmt.Errorf("%w: slow-consumer-ratio must be in (0,1) (at least one fast client required) when slow-consumer-mode is %q", errInvalidArgs, mode)
	}
	if mode == "slow" && delay <= 0 {
		return fmt.Errorf("%w: slow-consumer-delay must be positive with slow-consumer-mode slow", errInvalidArgs)
	}
	return nil
}

// validateSlowConsumerCoverage 使用真实向上取整分配规则校验每个目标连接数下至少保留 1 个
// 快速客户端，避免慢比例较高时全量连接被划为慢队列导致快速门禁空通过。
func validateSlowConsumerCoverage(mode string, clients int, stages []int, slowMode string, ratio float64) error {
	if slowMode == "none" || ratio <= 0 {
		return nil
	}
	targets := stages
	if mode == "load" {
		targets = []int{clients}
	}
	for _, total := range targets {
		if total <= 0 {
			continue
		}
		if slowConsumerCount(total, ratio) >= total {
			return fmt.Errorf("%w: slow-consumer-ratio %v assigns all %d clients as slow; at least one fast client required", errInvalidArgs, ratio, total)
		}
	}
	return nil
}

// slowConsumerCount 返回 total 个连接中按 ratio 划分的慢消费者数量（向上取整，
// ratio > 0 时至少 1 个；与 isSlowClientIndex 的成员判定一致）。
func slowConsumerCount(total int, ratio float64) int {
	if total <= 0 || ratio <= 0 {
		return 0
	}
	if ratio >= 1 {
		return total
	}
	n := int(math.Ceil(float64(total) * ratio))
	if n < 0 {
		n = 0
	}
	return n
}

// isSlowClientIndex 按与连接序号无关的确定性规则判定第 index 个客户端是否属于慢消费者队列，
// 使 ramp 跨档位新增连接时既有连接的队列归属保持不变。
func isSlowClientIndex(index int, ratio float64) bool {
	if index < 0 || ratio <= 0 {
		return false
	}
	if ratio >= 1 {
		return true
	}
	return math.Ceil(float64(index+1)*ratio) > math.Ceil(float64(index)*ratio)
}

// parseStages 解析分阶段压测参数。
func parseStages(raw string) ([]int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("%w: stages is empty", errInvalidArgs)
	}
	parts := strings.Split(raw, ",")
	stages := make([]int, 0, len(parts))
	prev := 0
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, fmt.Errorf("%w: stages contains empty token", errInvalidArgs)
		}
		n, err := strconv.Atoi(token)
		if err != nil {
			return nil, fmt.Errorf("%w: stages token %q is not an integer", errInvalidArgs, token)
		}
		if n <= 0 {
			return nil, fmt.Errorf("%w: stage %d must be positive", errInvalidArgs, n)
		}
		if n <= prev {
			return nil, fmt.Errorf("%w: stages must be strictly increasing, got %d after %d", errInvalidArgs, n, prev)
		}
		prev = n
		stages = append(stages, n)
	}
	return stages, nil
}

// validateMTLSFlags 校验 mTLS 相关命令行参数组合。
func validateMTLSFlags(cfg *config) error {
	if (cfg.clientCertFile == "") != (cfg.clientKeyFile == "") {
		return fmt.Errorf("%w: -client-cert and -client-key must be provided together", errInvalidArgs)
	}
	if (cfg.clientCertFile != "" || cfg.clientKeyFile != "") && cfg.role == "server" {
		return fmt.Errorf("%w: -client-cert/-client-key are only valid with -role all or client", errInvalidArgs)
	}
	if cfg.serverName != "" {
		if cfg.role == "server" {
			return fmt.Errorf("%w: -server-name is only valid with -role all or client", errInvalidArgs)
		}
		if strings.TrimSpace(cfg.serverName) == "" {
			return fmt.Errorf("%w: -server-name must not be blank", errInvalidArgs)
		}
	}
	if cfg.clientCAFile != "" && strings.TrimSpace(cfg.clientCAFile) == "" {
		return fmt.Errorf("%w: -client-ca must not be blank", errInvalidArgs)
	}
	if cfg.mtls {
		if cfg.role == "client" {
			return fmt.Errorf("%w: -mtls is only valid with -role all or server", errInvalidArgs)
		}
		if cfg.clientCAFile == "" {
			return fmt.Errorf("%w: -mtls requires -client-ca for server ClientCAs", errInvalidArgs)
		}
		if cfg.role == "all" && (cfg.clientCertFile == "" || cfg.clientKeyFile == "") {
			return fmt.Errorf("%w: -mtls with -role all requires -client-cert and -client-key for driver identity", errInvalidArgs)
		}
	} else if cfg.role == "server" && cfg.clientCAFile != "" {
		return fmt.Errorf("%w: -client-ca with -role server requires -mtls", errInvalidArgs)
	}
	return nil
}

// parseConfig 解析命令行参数并生成压测配置。
func parseConfig(args []string) (*config, error) {
	fs := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	profile := fs.String("profile", "performance", "配置档位: security|performance")
	configPath := fs.String("config", "", "配置 JSON 路径；为空时按 profile 选择 example/config.*.json")
	role := fs.String("role", "all", "运行角色: all|server|client")
	listen := fs.String("listen", "", "server/all 角色监听地址覆盖（如 127.0.0.1:18080）")
	serverURL := fs.String("server-url", "", "client 角色连接的服务端 URL（如 ws://127.0.0.1:18080/）")
	serverDuration := fs.Duration("server-duration", 0, "server 角色最长运行时长；0 表示运行直到收到信号")
	statsInterval := fs.Duration("stats-interval", time.Second, "server 角色周期资源/统计快照间隔；0 表示仅结束时输出")
	mode := fs.String("mode", "load", "运行模式: load|ramp")
	clients := fs.Int("clients", 16, "load 模式客户端数")
	duration := fs.Duration("duration", 10*time.Second, "load 模式压测时长")
	rate := fs.Int64("rate", 10000, "load 模式总目标发送速率 (msg/s)")
	stagesRaw := fs.String("stages", "100,300,1000,2000,5000", "ramp 模式累计档位 (逗号分隔)")
	hold := fs.Duration("hold", 8*time.Second, "ramp 模式每档保持时长")
	broadcastInterval := fs.Duration("broadcast-interval", time.Second, "服务端空间广播间隔")
	broadcastSettleTimeout := fs.Duration("broadcast-settle-timeout", 10*time.Second, "独立进程 client ramp 每档 hold 前广播收敛超时（等待一轮所有 fast 客户端收齐后重置窗口）")
	sendInterval := fs.Duration("send-interval", 2*time.Second, "ramp 模式每客户端 echo 发送间隔")
	rampWorkers := fs.Int("ramp-workers", 64, "并发拨号 worker 数（load/ramp 通用）")
	dialRate := fs.Int("dial-rate", 0, "client/all 拨号建立速率上限 (connections/second，正整数；0 表示不限速)")
	staggerEcho := fs.Bool("stagger-echo", true, "load/ramp echo 起始相位按客户端均匀错开（避免全量同步突发；false 保持旧同步行为）")
	sourceIPsRaw := fs.String("source-ips", "", "client/all 拨号本地源 IP 列表（逗号分隔，按连接轮询；空表示系统默认）")
	maxGoroutines := fs.Int("max-goroutines", 150000, "ramp 模式 goroutine 峰值停止阈值（client 分进程高连接档位可调大）")
	cpuProfile := fs.String("cpuprofile", "", "可选 CPU profile 输出路径")
	outPath := fs.String("out", "", "可选汇总输出路径；.json 后缀写 JSON，其余写文本")
	certFile := fs.String("cert", "", "security 档位运行期注入的 TLS 证书路径")
	keyFile := fs.String("key", "", "security 档位运行期注入的 TLS 私钥路径")
	clientCertFile := fs.String("client-cert", "", "客户端 mTLS 证书路径（client/all；需与 -client-key 成对）")
	clientKeyFile := fs.String("client-key", "", "客户端 mTLS 私钥路径（client/all；需与 -client-cert 成对）")
	clientCAFile := fs.String("client-ca", "", "CA 证书路径（client/all 用作校验服务端的 RootCAs；server 配合 -mtls 用作校验客户端证书的 ClientCAs）")
	serverName := fs.String("server-name", "", "客户端 TLS SNI/ServerName 覆写（client/all；仅 wss 生效）")
	mtls := fs.Bool("mtls", false, "服务端启用 mTLS：要求并校验客户端证书（server/all；需 -client-ca 与 TLS 证书/私钥）")
	writeModel := fs.String("write-model", "", "writer 写入模型覆盖: 空=不覆盖配置|perconn|pool（server/all 生效；client 仅用于输出/配置一致性）")
	writeWorkers := fs.Int("write-workers", 0, "writer 池 worker 数覆盖: 0=不覆盖配置|1..64（server/all 生效；client 仅用于输出/配置一致性）")
	echoPayloadSize := fs.Int("echo-payload-size", echoPayloadLen, "echo 消息体目标字节数（0 表示仅基础 JSON，默认 64）")
	broadcastPayloadSize := fs.Int("broadcast-payload-size", echoPayloadLen, "广播消息体目标字节数（0 表示仅基础 JSON，默认 64）")
	slowEchoPayloadSize := fs.Int("slow-echo-payload-size", 0, "慢消费者 echo 消息体目标字节数；0 表示沿用 -echo-payload-size")
	slowConsumerRatio := fs.Float64("slow-consumer-ratio", 0, "慢消费者连接占比 [0,1]（如 0.1 表示 10%）；0 表示关闭（默认）")
	slowConsumerMode := fs.String("slow-consumer-mode", "none", "慢消费者模拟模式: none|stall|slow（默认 none 关闭）")
	slowConsumerDelay := fs.Duration("slow-consumer-delay", 100*time.Millisecond, "slow 模式下每条下行消息处理延迟；stall 忽略")
	if err := fs.Parse(args); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidArgs, err)
	}
	if fs.NArg() != 0 {
		return nil, fmt.Errorf("%w: unexpected arguments: %v", errInvalidArgs, fs.Args())
	}
	cfg := &config{
		profile:                *profile,
		configPath:             *configPath,
		role:                   *role,
		listen:                 *listen,
		serverURL:              *serverURL,
		serverDuration:         *serverDuration,
		statsInterval:          *statsInterval,
		mode:                   *mode,
		clients:                *clients,
		duration:               *duration,
		rate:                   *rate,
		stagesRaw:              *stagesRaw,
		hold:                   *hold,
		broadcastInterval:      *broadcastInterval,
		broadcastSettleTimeout: *broadcastSettleTimeout,
		sendInterval:           *sendInterval,
		rampWorkers:            *rampWorkers,
		dialRate:               *dialRate,
		staggerEcho:            *staggerEcho,
		sourceIPsRaw:           *sourceIPsRaw,
		maxGoroutines:          *maxGoroutines,
		cpuProfile:             *cpuProfile,
		outPath:                *outPath,
		certFile:               *certFile,
		keyFile:                *keyFile,
		clientCertFile:         *clientCertFile,
		clientKeyFile:          *clientKeyFile,
		clientCAFile:           *clientCAFile,
		serverName:             *serverName,
		mtls:                   *mtls,
		writeModel:             *writeModel,
		writeWorkers:           *writeWorkers,
		echoPayloadSize:        *echoPayloadSize,
		broadcastPayloadSize:   *broadcastPayloadSize,
		slowEchoPayloadSize:    *slowEchoPayloadSize,
		slowConsumerRatio:      *slowConsumerRatio,
		slowConsumerMode:       *slowConsumerMode,
		slowConsumerDelay:      *slowConsumerDelay,
	}
	if err := validateProfile(cfg.profile); err != nil {
		return nil, err
	}
	if err := validateRole(cfg.role); err != nil {
		return nil, err
	}
	if err := validateMode(cfg.mode); err != nil {
		return nil, err
	}
	if err := validateWriteModel(cfg.writeModel); err != nil {
		return nil, err
	}
	if err := validateSlowConsumer(cfg.role, cfg.slowConsumerMode, cfg.slowConsumerRatio, cfg.slowConsumerDelay); err != nil {
		return nil, err
	}
	if cfg.writeWorkers < 0 || cfg.writeWorkers > 64 {
		return nil, fmt.Errorf("%w: write-workers must be 0 or in [1,64], got %d", errInvalidArgs, cfg.writeWorkers)
	}
	if err := validatePayloadSize("echo-payload-size", cfg.echoPayloadSize); err != nil {
		return nil, err
	}
	if err := validatePayloadSize("broadcast-payload-size", cfg.broadcastPayloadSize); err != nil {
		return nil, err
	}
	if err := validatePayloadSize("slow-echo-payload-size", cfg.slowEchoPayloadSize); err != nil {
		return nil, err
	}
	if cfg.role != "client" && cfg.serverURL != "" {
		return nil, fmt.Errorf("%w: -server-url is only valid with -role client", errInvalidArgs)
	}
	if cfg.role == "client" && cfg.listen != "" {
		return nil, fmt.Errorf("%w: -listen is not valid with -role client", errInvalidArgs)
	}
	if cfg.role == "server" && cfg.sourceIPsRaw != "" {
		return nil, fmt.Errorf("%w: -source-ips is only valid with -role all or client", errInvalidArgs)
	}
	if cfg.dialRate < 0 {
		return nil, fmt.Errorf("%w: dial-rate must not be negative", errInvalidArgs)
	}
	if cfg.role == "server" && cfg.dialRate != 0 {
		return nil, fmt.Errorf("%w: -dial-rate is only valid with -role all or client", errInvalidArgs)
	}
	sourceIPs, err := parseSourceIPs(cfg.sourceIPsRaw)
	if err != nil {
		return nil, err
	}
	cfg.sourceIPs = sourceIPs
	if cfg.maxGoroutines <= 0 {
		return nil, fmt.Errorf("%w: max-goroutines must be positive", errInvalidArgs)
	}
	if cfg.serverURL != "" {
		if err := validateServerURL(cfg.serverURL); err != nil {
			return nil, err
		}
	}
	if cfg.listen != "" {
		if _, _, err := net.SplitHostPort(cfg.listen); err != nil {
			return nil, fmt.Errorf("%w: invalid -listen %q: %v", errInvalidArgs, cfg.listen, err)
		}
	}
	if cfg.serverDuration < 0 {
		return nil, fmt.Errorf("%w: server-duration must not be negative", errInvalidArgs)
	}
	if cfg.statsInterval < 0 {
		return nil, fmt.Errorf("%w: stats-interval must not be negative", errInvalidArgs)
	}
	path, _ := resolveConfigPath(cfg.profile, cfg.configPath)
	cfg.configPath = path
	if cfg.broadcastInterval <= 0 {
		return nil, fmt.Errorf("%w: broadcast-interval must be positive", errInvalidArgs)
	}
	if cfg.broadcastSettleTimeout <= 0 {
		return nil, fmt.Errorf("%w: broadcast-settle-timeout must be positive", errInvalidArgs)
	}
	if cfg.rampWorkers <= 0 {
		return nil, fmt.Errorf("%w: ramp-workers must be positive", errInvalidArgs)
	}
	if (cfg.certFile == "") != (cfg.keyFile == "") {
		return nil, fmt.Errorf("%w: -cert and -key must be provided together", errInvalidArgs)
	}
	if err := validateMTLSFlags(cfg); err != nil {
		return nil, err
	}
	if cfg.role != "server" {
		switch cfg.mode {
		case "load":
			if cfg.clients <= 0 {
				return nil, fmt.Errorf("%w: clients must be positive", errInvalidArgs)
			}
			if cfg.duration <= 0 {
				return nil, fmt.Errorf("%w: duration must be positive", errInvalidArgs)
			}
			if cfg.rate <= 0 {
				return nil, fmt.Errorf("%w: rate must be positive", errInvalidArgs)
			}
		case "ramp":
			stages, err := parseStages(cfg.stagesRaw)
			if err != nil {
				return nil, err
			}
			cfg.stages = stages
			if cfg.hold <= 0 {
				return nil, fmt.Errorf("%w: hold must be positive", errInvalidArgs)
			}
			if cfg.sendInterval <= 0 {
				return nil, fmt.Errorf("%w: send-interval must be positive", errInvalidArgs)
			}
		}
		if err := validateSlowConsumerCoverage(cfg.mode, cfg.clients, cfg.stages, cfg.slowConsumerMode, cfg.slowConsumerRatio); err != nil {
			return nil, err
		}
		window := cfg.hold
		if cfg.mode == "load" {
			window = cfg.duration
		}
		if cfg.broadcastInterval > 0 && window > 0 {
			if rounds := int64(window / cfg.broadcastInterval); rounds >= bcastReceiptRingSize-1 {
				return nil, fmt.Errorf("%w: broadcast rounds per window (%d) exceed receipt ring capacity (%d); increase broadcast-interval or shorten window", errInvalidArgs, rounds, bcastReceiptRingSize-1)
			}
		}
	}
	return cfg, nil
}

// dialTarget 是单个拨号目标地址。
func dialTarget(addr string, useTLS bool) (string, string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", "", fmt.Errorf("invalid config addr %q: %w", addr, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
		host = "127.0.0.1"
	}
	target := net.JoinHostPort(host, port)
	scheme := "ws"
	if useTLS {
		scheme = "wss"
	}
	return target, scheme + "://" + target + "/", nil
}

// resolveClientTarget 解析客户端连接目标。
func resolveClientTarget(serverURL, addr string, useTLS bool) (targetAddr, connURL, authMode string, err error) {
	if serverURL != "" {
		u, err := url.Parse(serverURL)
		if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
			return "", "", "", fmt.Errorf("%w: server-url must be a ws:// or wss:// URL with host, got %q", errInvalidArgs, serverURL)
		}
		authMode = "ws"
		if u.Scheme == "wss" {
			authMode = "wss"
		}
		return u.Host, serverURL, authMode, nil
	}
	target, rawURL, err := dialTarget(addr, useTLS)
	if err != nil {
		return "", "", "", err
	}
	authMode = "ws"
	if useTLS {
		authMode = "wss"
	}
	return target, rawURL, authMode, nil
}

// echoPayload 生成回显模式负载。
type echoPayload struct {
	ID  int64  `json:"id"`
	Seq uint64 `json:"seq"`
	TS  int64  `json:"ts"`
	Pad string `json:"pad"`
}

// makeEchoPayload 构造指定大小的回显负载字节切片。
func makeEchoPayload(id int64, seq uint64) []byte {
	return makeEchoPayloadWithSize(id, seq, echoPayloadLen)
}

// makeEchoPayloadWithSize 生成目标大小为 size 字节的 echo JSON；size<=0 或不足基础 JSON
// 长度时返回基础 JSON（不截断）。
func makeEchoPayloadWithSize(id int64, seq uint64, size int) []byte {
	ts := time.Now().UnixNano()
	base := fmt.Sprintf(`{"id":%d,"seq":%d,"ts":%d,"pad":""}`, id, seq, ts)
	if size <= 0 {
		return []byte(base)
	}
	pad := size - len(base)
	if pad < 0 {
		pad = 0
	}
	return []byte(fmt.Sprintf(`{"id":%d,"seq":%d,"ts":%d,"pad":"%s"}`, id, seq, ts, strings.Repeat("p", pad)))
}

// broadcastPayload 构造广播模式负载。
type broadcastPayload struct {
	Kind string `json:"kind"`
	Seq  uint64 `json:"seq"`
	TS   int64  `json:"ts"`
	Pad  string `json:"pad,omitempty"`
}

// makeBroadcastPayload 生成目标大小为 size 字节的广播 payload；size<=0 或不足基础 JSON
// 长度时不附加 pad 字段。
func makeBroadcastPayload(seq uint64, ts int64, size int) broadcastPayload {
	p := broadcastPayload{Kind: "broadcast", Seq: seq, TS: ts}
	if size <= 0 {
		return p
	}
	probe := broadcastPayload{Kind: "broadcast", Seq: seq, TS: ts, Pad: "x"}
	raw, _ := json.Marshal(probe)
	overhead := len(raw) - 1
	if pad := size - overhead; pad > 0 {
		p.Pad = strings.Repeat("p", pad)
	}
	return p
}

// counters 是压测流量计数器集合。
type counters struct {
	echoSent    atomic.Uint64
	echoRecv    atomic.Uint64
	sendErrors  atomic.Uint64
	parseErrors atomic.Uint64
	bcastRecv   atomic.Uint64
	recvBytes   atomic.Uint64
	// slow 队列独立计数，不计入 fast 队列的完整率/错误门禁。
	slowEchoSent       atomic.Uint64
	slowEchoRecv       atomic.Uint64
	slowSendErrors     atomic.Uint64
	slowBcastRecv      atomic.Uint64
	slowRecvBytes      atomic.Uint64
	slowParseErrors    atomic.Uint64
	bcastAttempts      atomic.Uint64
	bcastSubmitted     atomic.Uint64
	bcastErrors        atomic.Uint64
	bcastExpected      atomic.Uint64
	serverAuthOK       atomic.Uint64
	serverAuthErr      atomic.Uint64
	serverEchoErr      atomic.Uint64
	authAck            atomic.Uint64
	callbackErrors     atomic.Uint64
	authSendErrors     atomic.Uint64
	connectErrors      atomic.Uint64
	bcastSeq           atomic.Uint64
	bcastMaxEver       atomic.Uint64
	bcastBase          atomic.Uint64
	bcastMinWin        atomic.Uint64
	bcastMaxWin        atomic.Uint64
	bcastCutoff        atomic.Uint64
	bcastFrozen        atomic.Bool
	bcastObserveActive atomic.Int64
	// bcastReceipts 为广播序号收件计数环（seq<<32 | count）；每槽只记录一个序号，
	// bcastReceiptRingSize 槽远大于单档 hold 内广播轮数（支持约 68 分钟 1s 广播），用于剔除跨档起始/结束的半轮边界。
	bcastReceipts [bcastReceiptRingSize]atomic.Uint64
	nextClientID  atomic.Int64
}

// trafficSnapshot 是流量计数器的只读快照。
type trafficSnapshot struct {
	echoSent        uint64
	echoRecv        uint64
	sendErrors      uint64
	parseErrors     uint64
	bcastRecv       uint64
	recvBytes       uint64
	slowEchoSent    uint64
	slowEchoRecv    uint64
	slowSendErrors  uint64
	slowBcastRecv   uint64
	slowRecvBytes   uint64
	slowParseErrors uint64
	bcastAttempts   uint64
	bcastSubmitted  uint64
	bcastErrors     uint64
	bcastExpected   uint64
}

// resetTraffic 重置全局流量计数器。
func (c *counters) resetTraffic() {
	c.echoSent.Store(0)
	c.echoRecv.Store(0)
	c.sendErrors.Store(0)
	c.parseErrors.Store(0)
	c.bcastRecv.Store(0)
	c.recvBytes.Store(0)
	c.slowEchoSent.Store(0)
	c.slowEchoRecv.Store(0)
	c.slowSendErrors.Store(0)
	c.slowBcastRecv.Store(0)
	c.slowRecvBytes.Store(0)
	c.slowParseErrors.Store(0)
	c.bcastAttempts.Store(0)
	c.bcastSubmitted.Store(0)
	c.bcastErrors.Store(0)
	c.bcastExpected.Store(0)
}

// snapshotTraffic 获取全局流量计数器快照。
func (c *counters) snapshotTraffic() trafficSnapshot {
	return trafficSnapshot{
		echoSent:        c.echoSent.Load(),
		echoRecv:        c.echoRecv.Load(),
		sendErrors:      c.sendErrors.Load(),
		parseErrors:     c.parseErrors.Load(),
		bcastRecv:       c.bcastRecv.Load(),
		recvBytes:       c.recvBytes.Load(),
		slowEchoSent:    c.slowEchoSent.Load(),
		slowEchoRecv:    c.slowEchoRecv.Load(),
		slowSendErrors:  c.slowSendErrors.Load(),
		slowBcastRecv:   c.slowBcastRecv.Load(),
		slowRecvBytes:   c.slowRecvBytes.Load(),
		slowParseErrors: c.slowParseErrors.Load(),
		bcastAttempts:   c.bcastAttempts.Load(),
		bcastSubmitted:  c.bcastSubmitted.Load(),
		bcastErrors:     c.bcastErrors.Load(),
		bcastExpected:   c.bcastExpected.Load(),
	}
}

// beginBroadcastWindow 开启广播观测窗口。
func (c *counters) beginBroadcastWindow() {
	maxEver := c.bcastMaxEver.Load()
	base := uint64(0)
	if maxEver > 0 {
		base = maxEver + 1
	}
	c.bcastBase.Store(base)
	c.bcastMinWin.Store(0)
	c.bcastMaxWin.Store(0)
	c.bcastCutoff.Store(0)
	c.bcastFrozen.Store(false)
}

// resetBroadcastWindow 重置广播窗口观测状态。
func (c *counters) resetBroadcastWindow() {
	c.bcastBase.Store(0)
	c.bcastMinWin.Store(0)
	c.bcastMaxWin.Store(0)
	c.bcastCutoff.Store(0)
	c.bcastFrozen.Store(false)
}

// startBroadcastSettle 进入独立进程 ramp 档位前的广播收敛期：解除上一档冻结，
// 以当前已观察到的最大序号作为基准，只接受并记录其后的新广播收件数。
// 返回的 startMax 之后出现的序号均为收敛开始后观察到的候选轮次。
func (c *counters) startBroadcastSettle() uint64 {
	startMax := c.bcastMaxEver.Load()
	c.bcastBase.Store(startMax)
	c.bcastMinWin.Store(0)
	c.bcastMaxWin.Store(0)
	c.bcastCutoff.Store(0)
	c.bcastFrozen.Store(false)
	return startMax
}

// broadcastSettleCandidate 返回 startMax 之后收件数达到 fast 的最小完整轮次序号；
// 未出现完整轮时返回 0。候选判定不依赖 min/max 窗口（避免与并发 observe 清除交错），
// 仅扫描收件环容量内最近的序号，避免长时间运行/槽位复用后匹配到旧序号。
func (c *counters) broadcastSettleCandidate(startMax, fast uint64) uint64 {
	if fast == 0 {
		return 0
	}
	maxEver := c.bcastMaxEver.Load()
	if maxEver <= startMax {
		return 0
	}
	minSeq := startMax + 1
	if maxEver-minSeq >= uint64(bcastReceiptRingSize) {
		minSeq = maxEver - uint64(bcastReceiptRingSize) + 1
	}
	for seq := minSeq; seq <= maxEver; seq++ {
		if c.broadcastReceiptCount(seq) >= fast {
			return seq
		}
	}
	return 0
}

// beginBroadcastWindowAfter 在广播收敛完成后开启测量窗口：以已确认完整的轮次序号
// 为基准，忽略该轮及更早轮次（seq <= base），并清空窗口范围与冻结状态。
func (c *counters) beginBroadcastWindowAfter(base uint64) {
	c.bcastBase.Store(base)
	c.bcastMinWin.Store(0)
	c.bcastMaxWin.Store(0)
	c.bcastCutoff.Store(0)
	c.bcastFrozen.Store(false)
}

// freezeBroadcastCutoff 冻结本档 hold 结束时的最大广播序号，之后到达的更新序号
// （独立进程模式下服务端广播继续运行）不计入本档接收/延迟；0 表示不限制。
func (c *counters) freezeBroadcastCutoff() uint64 {
	// 先置冻结标记，等待所有已进入 observe 的回调完成后再读取 maxWin 作为 cutoff：
	// 冻结后新回调在 observe 入口即被拒绝，已进入回调的 maxWin 更新会先完成并被计入 cutoff，
	// 避免 cutoff/observe 竞态导致窗口统计与原始收件计数不一致。
	c.bcastFrozen.Store(true)
	for c.bcastObserveActive.Load() != 0 {
		runtime.Gosched()
	}
	cutoff := c.bcastMaxWin.Load()
	c.bcastCutoff.Store(cutoff)
	return cutoff
}

// acceptBroadcastSeq 判断序号是否仍在已冻结的档位窗口内；冻结后仅接受 <= cutoff
// （cutoff==0 表示冻结时尚未收到任何广播，全部拒绝），冻结前返回 true。
func (c *counters) acceptBroadcastSeq(seq uint64) bool {
	if seq == 0 {
		return true
	}
	if c.bcastFrozen.Load() {
		return seq <= c.bcastCutoff.Load()
	}
	return true
}

// observeBroadcastSeq 记录观测到的广播序号。
func (c *counters) observeBroadcastSeq(seq uint64) bool {
	if seq == 0 {
		return true
	}
	c.bcastObserveActive.Add(1)
	defer c.bcastObserveActive.Add(-1)
	if c.bcastFrozen.Load() && seq > c.bcastCutoff.Load() {
		return false
	}
	for {
		cur := c.bcastMaxEver.Load()
		if seq <= cur || c.bcastMaxEver.CompareAndSwap(cur, seq) {
			break
		}
	}
	if seq <= c.bcastBase.Load() {
		return false
	}
	for {
		cur := c.bcastMinWin.Load()
		if (cur != 0 && cur <= seq) || c.bcastMinWin.CompareAndSwap(cur, seq) {
			break
		}
	}
	for {
		cur := c.bcastMaxWin.Load()
		if seq <= cur || c.bcastMaxWin.CompareAndSwap(cur, seq) {
			break
		}
	}
	return true
}

// recordBroadcastReceipt 原子累加指定广播序号的收件客户端数；seq 超过 32 位时忽略
// （压测生命周期内广播序号远小于 2^32）。槽位按 seq%bcastReceiptRingSize 复用，旧槽序号更大时忽略迟到旧帧；窗口轮数由校验保证不环绕。
func (c *counters) recordBroadcastReceipt(seq uint64) {
	if seq == 0 || seq >= uint64(1)<<32 {
		return
	}
	slot := &c.bcastReceipts[seq%uint64(len(c.bcastReceipts))]
	key := seq << 32
	for {
		old := slot.Load()
		oldSeq := old >> 32
		if oldSeq != seq {
			if oldSeq > seq {
				return
			}
			if slot.CompareAndSwap(old, key|1) {
				return
			}
		} else {
			cnt := old & 0xffffffff
			if cnt == 0xffffffff {
				return
			}
			if slot.CompareAndSwap(old, old+1) {
				return
			}
		}
	}
}

// broadcastReceiptCount 返回广播窗口内收到的广播数量。
func (c *counters) broadcastReceiptCount(seq uint64) uint64 {
	if seq == 0 || seq >= uint64(1)<<32 {
		return 0
	}
	old := c.bcastReceipts[seq%uint64(len(c.bcastReceipts))].Load()
	if old>>32 != seq {
		return 0
	}
	return old & 0xffffffff
}

// broadcastWindowRange 返回当前有效窗口 [min,max]；已冻结窗口将 max 钳制到 cutoff，
// 避免 cutoff 竞态下冻结后才更新 maxWin 的新序号进入统计。
func (c *counters) broadcastWindowRange() (minSeq, maxSeq uint64) {
	maxSeq = c.bcastMaxWin.Load()
	if c.bcastFrozen.Load() {
		if cutoff := c.bcastCutoff.Load(); maxSeq > cutoff {
			maxSeq = cutoff
		}
	}
	minSeq = c.bcastMinWin.Load()
	if minSeq == 0 || maxSeq == 0 || maxSeq < minSeq {
		return 0, 0
	}
	return minSeq, maxSeq
}

// broadcastWindowStart 定位统计起始序号：仅跳过紧邻窗口基准（base+1/base+2）的起始半轮
// （爬坡期残留广播可能只覆盖部分连接）；超出该边界仍未收齐的轮次立即作为起始轮计入，
// 避免真实丢包被误当作边界半轮剔除。返回 0 表示所有轮次都在边界半轮容差内未收齐。
// 独立进程 ramp 已通过 hold 前的广播收敛将基准推进到所有 fast 客户端收齐的完整轮之后，
// 这里的相邻边界容差仅作为收敛后仍可能出现的在途边界帧的防御性兜底。
func (c *counters) broadcastWindowStart(fast, minSeq, maxSeq uint64) (uint64, bool) {
	limit := c.bcastBase.Load() + 2
	for seq := minSeq; seq <= maxSeq; seq++ {
		if c.broadcastReceiptCount(seq) >= fast {
			return seq, true
		}
		if seq <= limit {
			continue
		}
		return seq, false
	}
	return 0, false
}

// broadcastWindowStats 依据每轮收件计数计算有效窗口：忽略起始边界半轮后从首个
// 收齐/不可跳过轮开始统计；后续任一未收齐轮次仍会拉低完整率并触发门禁。
func (c *counters) broadcastWindowStats(fast uint64) (recv, expected uint64) {
	return c.broadcastWindowStatsMinRounds(fast, 0)
}

// broadcastWindowStatsMinRounds 与 broadcastWindowStats 相同，但额外以窗口时长内
// 至少应到达的广播轮数 minRounds 作为期望下限：当所有 fast 客户端都未收到尾部
// 若干轮广播时，仅靠已观察到的最大序号会低估 expected 而掩盖广播饥饿；minRounds
// 由调用方按 hold/load 窗口与 broadcast_interval 计算（0 表示不启用该下限）。
func (c *counters) broadcastWindowStatsMinRounds(fast, minRounds uint64) (recv, expected uint64) {
	if fast == 0 {
		return 0, 0
	}
	minSeq, maxSeq := c.broadcastWindowRange()
	if minSeq == 0 {
		if minRounds > 0 {
			return 0, fast * minRounds
		}
		return 0, 0
	}
	start, _ := c.broadcastWindowStart(fast, minSeq, maxSeq)
	if start == 0 {
		start = minSeq
	}
	for seq := start; seq <= maxSeq; seq++ {
		cnt := c.broadcastReceiptCount(seq)
		if cnt > fast {
			cnt = fast
		}
		recv += cnt
	}
	rounds := maxSeq - start + 1
	if minRounds > rounds {
		rounds = minRounds
	}
	expected = fast * rounds
	return recv, expected
}

// broadcastWindowDrained 判断从统计起始轮起至冻结窗口末尾的每轮是否均已收齐。
func (c *counters) broadcastWindowDrained(fast uint64) bool {
	if fast == 0 {
		return true
	}
	minSeq, maxSeq := c.broadcastWindowRange()
	if minSeq == 0 {
		return false
	}
	start, complete := c.broadcastWindowStart(fast, minSeq, maxSeq)
	if start == 0 || !complete {
		return false
	}
	for seq := start; seq <= maxSeq; seq++ {
		if c.broadcastReceiptCount(seq) < fast {
			return false
		}
	}
	return true
}

// broadcastRounds 返回广播轮次计数。
func (c *counters) broadcastRounds() uint64 {
	minSeq, maxSeq := c.broadcastWindowRange()
	if minSeq == 0 {
		return 0
	}
	return maxSeq - minSeq + 1
}

// latencyStore 使用有界分片直方图统计延迟，避免长稳测试按样本数线性增长内存。
// 1s 以内按 10µs 桶精确；超过 1s 按 100ms 桶（最多 600 个，覆盖到约 61s），
// 超出范围的值归入最后一个溢出桶；max 单独精确记录。分位值为桶下界近似值
// （低延迟误差 <10µs，超过 1s 的尾部误差 <100ms），足以用于负载/回归观测。
//
// 并发模型：固定 latencyStoreShards 个分片，每个分片独立加锁；add 通过原子
// 计数轮询选择分片以降低高并发采样时的锁争用（driver 侧多个回调/worker 分摊），
// percentiles/summary/reset 按固定顺序锁全部分片后再合并/清空，保持与旧版
// 单锁直方图相同的聚合统计语义与 JSON 输出字段。内存仍为常数上界：每分片
// 按需懒分配 exact+overflow 桶（约 0.8MB），8 分片满配约 6.4MB/store；相对旧
// 版单桶内存增加是固定常量，不随样本数增长。
// 兼容性说明：桶边界、分位 rank 计算、溢出钳制与 max 记录规则均与旧实现一致，
// 因此同一组样本的分位/摘要结果（在桶精度内）与历史报告可直接对比。
const (
	latencyExactBucketUS    = 10
	latencyExactMaxUS       = 1_000_000 // 1s
	latencyExactBuckets     = latencyExactMaxUS/latencyExactBucketUS + 1
	latencyOverflowBucketUS = 100_000 // 100ms
	latencyOverflowBuckets  = 600     // 1s..61s
	latencyStoreShards      = 8
)

// latencyShard 是单个分片的直方图状态。
type latencyShard struct {
	mu       sync.Mutex
	exact    []uint64
	overflow []uint64
	calls    uint64
	maxUS    int64
}

// latencyStore 是并发安全的延迟样本存储。
type latencyStore struct {
	shards [latencyStoreShards]latencyShard
	next   atomic.Uint64
}

// add 记录一项观测/样本。
func (l *latencyStore) add(d time.Duration) {
	if d < 0 {
		return
	}
	us := d.Microseconds()
	drop := l.next.Add(1) - 1
	sh := &l.shards[drop%latencyStoreShards]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if us <= latencyExactMaxUS {
		if sh.exact == nil {
			sh.exact = make([]uint64, latencyExactBuckets)
		}
		sh.exact[int(us/latencyExactBucketUS)]++
	} else {
		if sh.overflow == nil {
			sh.overflow = make([]uint64, latencyOverflowBuckets)
		}
		idx := int((us - latencyExactMaxUS) / latencyOverflowBucketUS)
		if idx >= len(sh.overflow) {
			idx = len(sh.overflow) - 1
		}
		sh.overflow[idx]++
	}
	sh.calls++
	if us > sh.maxUS {
		sh.maxUS = us
	}
}

// reset 重置当前对象状态；锁全部分片保证与并发 summary/percentiles 的原子视图。
func (l *latencyStore) reset() {
	for i := range l.shards {
		l.shards[i].mu.Lock()
	}
	for i := range l.shards {
		sh := &l.shards[i]
		clear(sh.exact)
		clear(sh.overflow)
		sh.calls = 0
		sh.maxUS = 0
	}
	for i := range l.shards {
		l.shards[i].mu.Unlock()
	}
	l.next.Store(0)
}

// snapshot 在全部 分片锁保护下合并直方图计数；返回值与旧版单锁实现聚合结果一致。
func (l *latencyStore) snapshot() (calls uint64, maxUS int64, exact, overflow []uint64) {
	for i := range l.shards {
		l.shards[i].mu.Lock()
	}
	defer func() {
		for i := range l.shards {
			l.shards[i].mu.Unlock()
		}
	}()
	hasExact := false
	hasOverflow := false
	for i := range l.shards {
		sh := &l.shards[i]
		calls += sh.calls
		if sh.maxUS > maxUS {
			maxUS = sh.maxUS
		}
		if sh.exact != nil {
			hasExact = true
		}
		if sh.overflow != nil {
			hasOverflow = true
		}
	}
	if hasExact {
		exact = make([]uint64, latencyExactBuckets)
		for i := range l.shards {
			for j, count := range l.shards[i].exact {
				exact[j] += count
			}
		}
	}
	if hasOverflow {
		overflow = make([]uint64, latencyOverflowBuckets)
		for i := range l.shards {
			for j, count := range l.shards[i].overflow {
				overflow[j] += count
			}
		}
	}
	return calls, maxUS, exact, overflow
}

// percentiles 计算当前延迟分位数。
func (l *latencyStore) percentiles() (int64, int64, int64) {
	s := l.summary()
	return s.p50US, s.p95US, s.p99US
}

// percentileFromHistogram 从合并后的直方图累计计数定位分位桶。
func percentileFromHistogram(calls uint64, maxUS int64, exact, overflow []uint64, p int) int64 {
	if calls == 0 {
		return 0
	}
	rank := uint64((int64(p)*int64(calls) + 99) / 100)
	if rank < 1 {
		rank = 1
	}
	if rank > calls {
		rank = calls
	}
	rank--
	var cum uint64
	for i, count := range exact {
		cum += count
		if cum > rank {
			return int64(i) * latencyExactBucketUS
		}
	}
	for i, count := range overflow {
		cum += count
		if cum > rank {
			return int64(latencyExactMaxUS + i*latencyOverflowBucketUS)
		}
	}
	// 理论上不可达（calls 与桶计数一致）；返回精确 max 作为兜底。
	return maxUS
}

// latencySummary 返回延迟统计摘要。
type latencySummary struct {
	calls int64
	p50US int64
	p95US int64
	p99US int64
	maxUS int64
}

// summary 返回统计摘要。
func (l *latencyStore) summary() latencySummary {
	calls, maxUS, exact, overflow := l.snapshot()
	s := latencySummary{calls: int64(calls), maxUS: maxUS}
	if calls == 0 {
		return s
	}
	s.p50US = percentileFromHistogram(calls, maxUS, exact, overflow, 50)
	s.p95US = percentileFromHistogram(calls, maxUS, exact, overflow, 95)
	s.p99US = percentileFromHistogram(calls, maxUS, exact, overflow, 99)
	return s
}

// percentileIndex 计算分位点在有序样本中的索引。
func percentileIndex(n, p int) int {
	idx := (p*n + 99) / 100
	if idx < 1 {
		idx = 1
	}
	if idx > n {
		idx = n
	}
	return idx - 1
}

// percentile 返回指定分位数延迟。
func percentile(vals []int64, p int) int64 {
	if len(vals) == 0 {
		return 0
	}
	sorted := append([]int64(nil), vals...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[percentileIndex(len(sorted), p)]
}

// pct 返回百分位数。
func pct(recv, expected uint64) float64 {
	if expected == 0 {
		return 100
	}
	v := float64(recv) * 100 / float64(expected)
	if v > 100 {
		return 100
	}
	return v
}

// memSnapshot 是进程内存指标快照。
type memSnapshot struct {
	heapKB     uint64
	totalAlloc uint64
	numGC      uint32
}

// readMem 读取当前内存指标。
func readMem() memSnapshot {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return memSnapshot{heapKB: m.HeapAlloc / 1024, totalAlloc: m.TotalAlloc, numGC: m.NumGC}
}

var (
	procStatmPath = "/proc/self/statm"
	procStatPath  = "/proc/self/stat"
	procFDsPath   = "/proc/self/fd"
)

// readRSSKB 读取进程 RSS（KB）。
func readRSSKB() uint64 {
	data, err := os.ReadFile(procStatmPath)
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * uint64(os.Getpagesize()) / 1024
}

// readFDs 读取进程打开的文件描述符数。
func readFDs() int {
	entries, err := os.ReadDir(procFDsPath)
	if err != nil {
		return 0
	}
	return len(entries)
}

// readCPUTicks 读取进程 CPU 时间片计数。
func readCPUTicks() (uint64, bool) {
	data, err := os.ReadFile(procStatPath)
	if err != nil {
		return 0, false
	}
	text := string(data)
	idx := strings.LastIndexByte(text, ')')
	if idx < 0 || idx+2 >= len(text) {
		return 0, false
	}
	fields := strings.Fields(text[idx+2:])
	// fields[0] 是 state（原 stat 第 3 字段）；utime=第 14、stime=第 15 字段。
	if len(fields) < 13 {
		return 0, false
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return utime + stime, true
}

// cpuCores 返回可用 CPU 核数。
func cpuCores(startTicks uint64, startOK bool, startTime time.Time) float64 {
	elapsed := time.Since(startTime).Seconds()
	if !startOK || elapsed <= 0 {
		return 0
	}
	endTicks, ok := readCPUTicks()
	if !ok || endTicks < startTicks {
		return 0
	}
	return float64(endTicks-startTicks) / 100 / elapsed
}

// resourceTracker 采集运行时内存/CPU/连接资源样本。
type resourceTracker struct {
	mu         sync.Mutex
	gorPeak    uint64
	heapPeakKB uint64
	rssPeakKB  uint64
	stop       chan struct{}
	done       chan struct{}
	started    bool
}

// reset 重置当前对象状态。
func (t *resourceTracker) reset() {
	mem := readMem()
	g := uint64(runtime.NumGoroutine())
	rss := readRSSKB()
	t.mu.Lock()
	t.gorPeak = g
	t.heapPeakKB = mem.heapKB
	t.rssPeakKB = rss
	t.mu.Unlock()
}

// sample 采集一次资源快照。
func (t *resourceTracker) sample() {
	g := uint64(runtime.NumGoroutine())
	heap := readMem().heapKB
	rss := readRSSKB()
	t.mu.Lock()
	if g > t.gorPeak {
		t.gorPeak = g
	}
	if heap > t.heapPeakKB {
		t.heapPeakKB = heap
	}
	if rss > t.rssPeakKB {
		t.rssPeakKB = rss
	}
	t.mu.Unlock()
}

// start 启动后台采样。
func (t *resourceTracker) start() {
	if t.started {
		return
	}
	t.stop = make(chan struct{})
	t.done = make(chan struct{})
	t.started = true
	go func() {
		defer close(t.done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-t.stop:
				return
			case <-ticker.C:
				t.sample()
			}
		}
	}()
}

// snapshot 返回当前状态快照。
func (t *resourceTracker) snapshot() (uint64, uint64, uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.gorPeak, t.heapPeakKB, t.rssPeakKB
}

// shutdown 清理并停止当前组件。
func (t *resourceTracker) shutdown() {
	if !t.started {
		return
	}
	close(t.stop)
	<-t.done
	t.started = false
}

// env 是压测运行环境依赖集合。
type env struct {
	ctx                  context.Context
	cfg                  *ws.WSConfig
	role                 string
	srv                  *ws.Server
	room                 *ws.Space
	connURL              string
	useTLS               bool
	tlsConf              *tls.Config
	sourceIPs            []net.IP
	dialRate             int
	logger               *slog.Logger
	ctr                  *counters
	lat                  *latencyStore
	bcastLat             *latencyStore
	serverBcastLat       *latencyStore
	connected            atomic.Int64
	heartbeat            time.Duration
	echoPayloadSize      int
	broadcastPayloadSize int
	slowEchoPayloadSize  int
	slowMode             string
	slowRatio            float64
	slowDelay            time.Duration
	slowGate             *slowConsumerGate
	slowClients          sync.Map
	slowAuthed           sync.Map
	slowConnected        atomic.Int64
}

// slowConsumerGate 控制 stall 模式下慢消费者读回调的阻塞/放行；pause 可重复调用，
// release 后后续 wait 立即返回，直到再次 pause。
type slowConsumerGate struct {
	mu sync.Mutex
	ch chan struct{}
}

// pause 暂停当前组件/消费者。
func (g *slowConsumerGate) pause() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.ch == nil {
		g.ch = make(chan struct{})
	}
	g.mu.Unlock()
}

// release 释放当前资源。
func (g *slowConsumerGate) release() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.ch != nil {
		close(g.ch)
		g.ch = nil
	}
	g.mu.Unlock()
}

// wait 等待操作完成。
func (g *slowConsumerGate) wait(ctx context.Context) {
	if g == nil {
		return
	}
	for {
		g.mu.Lock()
		ch := g.ch
		g.mu.Unlock()
		if ch == nil {
			return
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

// pauseSlowConsumers 暂停模拟慢消费者。
func (e *env) pauseSlowConsumers() {
	if e.slowMode == "stall" {
		e.slowGate.pause()
	}
}

// releaseSlowConsumers 恢复慢消费者。
func (e *env) releaseSlowConsumers() {
	if e.slowGate != nil {
		e.slowGate.release()
	}
}

// applySlowConsumerConfig 将慢消费者配置写入服务端配置。
func (e *env) applySlowConsumerConfig(cfg *config) {
	if cfg == nil {
		return
	}
	e.slowMode = cfg.slowConsumerMode
	e.slowRatio = cfg.slowConsumerRatio
	e.slowDelay = cfg.slowConsumerDelay
}

// applyPayloadConfig 将负载配置写入服务端配置。
func (e *env) applyPayloadConfig(cfg *config) {
	if cfg == nil {
		return
	}
	e.echoPayloadSize = cfg.echoPayloadSize
	e.broadcastPayloadSize = cfg.broadcastPayloadSize
	e.slowEchoPayloadSize = cfg.slowEchoPayloadSize
}

// isSlowClient 判断客户端是否为慢消费者模拟对象。
func (e *env) isSlowClient(c *connect.ClientConnect) bool {
	if c == nil || e.slowMode == "none" {
		return false
	}
	_, ok := e.slowClients.Load(c)
	return ok
}

// fastConnectedCount 返回参与完整率/广播期望统计的 fast 队列连接数。
func (e *env) fastConnectedCount(connected int) int {
	slow := int(e.slowConnected.Load())
	if slow <= 0 {
		return connected
	}
	if slow >= connected {
		return 0
	}
	return connected - slow
}

// resetTraffic 重置全局流量计数器。
func (e *env) resetTraffic() {
	e.resetTrafficStores()
	if e.role == "client" {
		e.ctr.beginBroadcastWindow()
	} else {
		e.ctr.resetBroadcastWindow()
	}
}

// resetTrafficAfterBroadcastSettle 在广播收敛完成后清空流量/延迟计数，
// 并以收敛确认的完整轮次序号为窗口基准（忽略该轮及更早轮次）。
func (e *env) resetTrafficAfterBroadcastSettle(base uint64) {
	e.resetTrafficStores()
	if e.role == "client" {
		e.ctr.beginBroadcastWindowAfter(base)
	} else {
		e.ctr.resetBroadcastWindow()
	}
}

// resetTrafficStores 重置延迟与计数器存储。
func (e *env) resetTrafficStores() {
	e.ctr.resetTraffic()
	e.lat.reset()
	if e.bcastLat != nil {
		e.bcastLat.reset()
	}
	if e.serverBcastLat != nil {
		e.serverBcastLat.reset()
	}
}

const broadcastSettlePollInterval = 10 * time.Millisecond

// waitBroadcastSettle 等待独立进程 client 角色在 hold 开始前收敛到一轮所有 fast 客户端
// 均收到的广播（仅统计 fast 队列，慢消费者不记录收件），返回该完整轮序号作为窗口基准；
// 超时或上下文取消返回 false。非 client 角色（all/server 本地广播路径）直接返回成功。
func (e *env) waitBroadcastSettle(fast int, timeout time.Duration) (uint64, bool) {
	if e.role != "client" || e.ctr == nil || fast <= 0 {
		return 0, true
	}
	if timeout <= 0 {
		return 0, false
	}
	startMax := e.ctr.startBroadcastSettle()
	deadline := time.Now().Add(timeout)
	for {
		if seq := e.ctr.broadcastSettleCandidate(startMax, uint64(fast)); seq > 0 {
			return seq, true
		}
		if !time.Now().Before(deadline) {
			return 0, false
		}
		select {
		case <-e.ctx.Done():
			return 0, false
		case <-time.After(broadcastSettlePollInterval):
		}
	}
}

// waitBroadcastDrain 等待广播队列排空。
func (e *env) waitBroadcastDrain(fast uint64, timeout time.Duration) {
	if fast == 0 || e.ctr == nil {
		return
	}
	drainDeadline := time.Now().Add(timeout)
	for !e.ctr.broadcastWindowDrained(fast) && time.Now().Before(drainDeadline) {
		time.Sleep(5 * time.Millisecond)
	}
}

// finalizeTrafficSnapshot 生成最终流量快照。
func (e *env) finalizeTrafficSnapshot(snap *trafficSnapshot, connected int, window, broadcastInterval time.Duration) {
	if e.role != "client" || connected <= 0 {
		return
	}
	fast := e.fastConnectedCount(connected)
	var minRounds uint64
	if window > 0 && broadcastInterval > 0 {
		if rounds := uint64(window / broadcastInterval); rounds > 0 {
			// 任意长度 window 的周期广播至少到达 floor(window/interval)-1 轮
			// （边界相位可能少一轮，保留一轮容差避免误报）。
			minRounds = rounds - 1
		}
	}
	if rounds := e.ctr.broadcastRounds(); (rounds > 0 || minRounds > 0) && fast > 0 {
		snap.bcastRecv, snap.bcastExpected = e.ctr.broadcastWindowStatsMinRounds(uint64(fast), minRounds)
	}
}

// authOKCount 返回认证成功客户端数。
func (e *env) authOKCount() uint64 {
	if e.role == "client" {
		return e.ctr.authAck.Load()
	}
	return e.ctr.serverAuthOK.Load()
}

// onBinaryMessage 处理客户端收到的二进制消息并更新统计。
func (e *env) onBinaryMessage(messageType uint32, _ *connect.ClientConnect, message *[]byte) error {
	if message == nil {
		return nil
	}
	switch ws.ClientMessageType(messageType) {
	case echoType:
		var p echoPayload
		if err := json.Unmarshal(*message, &p); err != nil {
			e.ctr.parseErrors.Add(1)
			return nil
		}
		if p.TS > 0 && e.lat != nil {
			e.lat.add(time.Duration(time.Now().UnixNano() - p.TS))
		}
		e.ctr.echoRecv.Add(1)
		e.ctr.recvBytes.Add(uint64(len(*message)))
	case broadcastType:
		var p broadcastPayload
		parsed := json.Unmarshal(*message, &p) == nil
		if e.role == "client" && parsed && p.Seq > 0 {
			if !e.ctr.acceptBroadcastSeq(p.Seq) {
				return nil
			}
			if !e.ctr.observeBroadcastSeq(p.Seq) {
				return nil
			}
			e.ctr.recordBroadcastReceipt(p.Seq)
		}
		e.ctr.bcastRecv.Add(1)
		e.ctr.recvBytes.Add(uint64(len(*message)))
		if parsed && p.TS > 0 && e.bcastLat != nil {
			e.bcastLat.add(time.Duration(time.Now().UnixNano() - p.TS))
		}
	case authAckType:
		e.ctr.authAck.Add(1)
	}
	return nil
}

// onSlowBinaryMessage 模拟慢消费者：在回调内阻塞/延迟（回调运行在客户端读循环中，
// 从而停止从 socket 读取并向上游服务端写路径施加真实 TCP 背压），并只记录到 slow 队列计数。
func (e *env) onSlowBinaryMessage(messageType uint32, conn *connect.ClientConnect, message *[]byte) error {
	if message == nil {
		return nil
	}
	switch ws.ClientMessageType(messageType) {
	case authAckType:
		if conn != nil {
			e.slowAuthed.Store(conn, struct{}{})
		}
		e.ctr.authAck.Add(1)
		return nil
	case echoType, broadcastType:
		// client 角色下认证确认可能晚于首条广播到达；放行认证确认前不阻塞读循环。
		if e.role == "client" && conn != nil {
			if _, ok := e.slowAuthed.Load(conn); !ok {
				return nil
			}
		}
		e.slowGate.wait(e.ctx)
		if e.ctx.Err() != nil {
			return nil
		}
		if e.slowMode == "slow" && e.slowDelay > 0 {
			timer := time.NewTimer(e.slowDelay)
			select {
			case <-timer.C:
			case <-e.ctx.Done():
				timer.Stop()
				return nil
			}
		}
		switch ws.ClientMessageType(messageType) {
		case echoType:
			var p echoPayload
			if err := json.Unmarshal(*message, &p); err != nil {
				e.ctr.slowParseErrors.Add(1)
				return nil
			}
			e.ctr.slowEchoRecv.Add(1)
			e.ctr.slowRecvBytes.Add(uint64(len(*message)))
		case broadcastType:
			e.ctr.slowBcastRecv.Add(1)
			e.ctr.slowRecvBytes.Add(uint64(len(*message)))
		}
	}
	return nil
}

// onServerBinaryMessage 处理服务端收到的二进制消息（echo 类型回显）。
func (e *env) onServerBinaryMessage(messageType uint32, client *ws.Client, message *[]byte) error {
	if client == nil || message == nil || ws.ClientMessageType(messageType) != echoType {
		return nil
	}
	payload := json.RawMessage(append([]byte(nil), (*message)...))
	if err := sendClientFn(e.srv, roomName, client.ID, echoType, payload); err != nil {
		e.ctr.serverEchoErr.Add(1)
	}
	return nil
}

// dialClient 创建一个压测客户端连接。
func (e *env) dialClient(ctx context.Context, id int64, slow bool) (*connect.ClientConnect, error) {
	conf := &connect.ClientConfig{
		ID:              id,
		Name:            "loadtest-client",
		ConnectUrl:      e.connURL,
		HeartbeatTime:   e.heartbeat,
		WriteTimeout:    10 * time.Second,
		ConnectTimeout:  10 * time.Second,
		ProtocolVersion: e.cfg.ProtocolVersion,
		TLSClientConfig: e.tlsConf,
		RequireTLS:      e.useTLS,
		Logger:          e.logger,
	}
	if len(e.sourceIPs) > 0 {
		localIP := e.sourceIPs[int(id)%len(e.sourceIPs)]
		conf.Dialer = &websocket.Dialer{
			HandshakeTimeout: 10 * time.Second,
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				d := &net.Dialer{Timeout: 10 * time.Second, LocalAddr: &net.TCPAddr{IP: localIP}}
				return d.DialContext(ctx, network, addr)
			},
		}
	}
	c, err := connect.NewWebSocketClientWithContext(ctx, conf, nil)
	if err != nil {
		return nil, err
	}
	if slow {
		c.SetOnBinaryMessage(e.onSlowBinaryMessage)
	} else {
		c.SetOnBinaryMessage(e.onBinaryMessage)
	}
	c.SetOnError(func(_ ws.EventError, _ error) {
		e.ctr.callbackErrors.Add(1)
	})
	if err := startLoadClientFn(c); err != nil {
		_ = c.Close()
		return nil, err
	}
	authData, _ := json.Marshal(ws.ClientAuthMessage{
		ClientType: ws.PC_WEB,
		ID:         c.GetID(),
		Timestamp:  time.Now().Unix(),
		Token:      tokenValue,
	})
	if err := sendAuthDataFn(c, &authData); err != nil {
		e.ctr.authSendErrors.Add(1)
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// observeServerBroadcast 观测服务端广播回显并记录延迟。
func (e *env) observeServerBroadcast(start time.Time) {
	if e.serverBcastLat == nil {
		return
	}
	e.serverBcastLat.add(time.Since(start))
}

// serverBroadcastSummary 汇总服务端广播观测结果。
func (e *env) serverBroadcastSummary() latencySummary {
	if e.serverBcastLat == nil {
		return latencySummary{}
	}
	return e.serverBcastLat.summary()
}

// broadcastOnce 执行一次广播。
func (e *env) broadcastOnce() {
	e.ctr.bcastAttempts.Add(1)
	seq := e.ctr.bcastSeq.Add(1)
	payload := makeBroadcastPayload(seq, time.Now().UnixNano(), e.broadcastPayloadSize)
	connected := uint64(e.connected.Load())
	if e.role == "server" && e.srv != nil {
		connected = uint64(e.srv.Stats().Clients)
	}
	if slow := uint64(e.slowConnected.Load()); slow > 0 {
		if connected >= slow {
			connected -= slow
		} else {
			connected = 0
		}
	}
	if e.cfg.SpaceBroadcastAsyncEnabled {
		start := time.Now()
		task, err := sendAllSpaceAsyncFn(e.srv, e.ctx, roomName, broadcastType, payload)
		if err != nil {
			e.observeServerBroadcast(start)
			e.ctr.bcastErrors.Add(1)
			return
		}
		e.ctr.bcastSubmitted.Add(1)
		e.ctr.bcastExpected.Add(connected)
		waitCtx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
		res, err := waitBroadcastTaskFn(task, waitCtx)
		cancel()
		e.observeServerBroadcast(start)
		if err != nil {
			e.ctr.bcastErrors.Add(1)
			return
		}
		if res != nil && res.Failed > 0 {
			e.ctr.bcastErrors.Add(uint64(res.Failed))
		}
		return
	}
	start := time.Now()
	errs := sendAllSpaceFn(e.srv, roomName, broadcastType, payload)
	e.observeServerBroadcast(start)
	if len(errs) > 0 {
		e.ctr.bcastErrors.Add(uint64(len(errs)))
		return
	}
	e.ctr.bcastSubmitted.Add(1)
	e.ctr.bcastExpected.Add(connected)
}

// broadcastLoop 按间隔循环执行广播。
func (e *env) broadcastLoop(stop <-chan struct{}, wg *sync.WaitGroup, interval time.Duration) {
	defer wg.Done()
	e.broadcastOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			e.broadcastOnce()
		}
	}
}

// echoPhase 计算客户端均匀错开的发送相位，避免所有客户端在同一 tick 同步突发。
// 相位落在 [0, interval) 内，并在 phase 时发送首条后按 interval 周期发送。
func echoPhase(index, total int, interval time.Duration) time.Duration {
	if total <= 0 || interval <= 0 {
		return 0
	}
	if index < 0 {
		index = 0
	}
	if index >= total {
		index = total - 1
	}
	return time.Duration(int64(interval) * int64(index) / int64(total))
}

// sendEcho 发送回显消息并记录延迟。
func (e *env) sendEcho(c *connect.ClientConnect, id int64, seq *uint64, slow bool) {
	*seq++
	size := e.echoPayloadSize
	if slow && e.slowEchoPayloadSize > 0 {
		size = e.slowEchoPayloadSize
	}
	payload := makeEchoPayloadWithSize(id, *seq, size)
	if err := c.SendData(echoType, json.RawMessage(payload)); err != nil {
		if slow {
			e.ctr.slowSendErrors.Add(1)
		} else {
			e.ctr.sendErrors.Add(1)
		}
		return
	}
	if slow {
		e.ctr.slowEchoSent.Add(1)
	} else {
		e.ctr.echoSent.Add(1)
	}
}

// echoLoop 循环发送回显消息。
func (e *env) echoLoop(c *connect.ClientConnect, id int64, interval time.Duration, phase time.Duration, immediate bool, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	slow := e.isSlowClient(c)
	var seq uint64
	if immediate {
		if phase > 0 {
			timer := time.NewTimer(phase)
			select {
			case <-stop:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		e.sendEcho(c, id, &seq, slow)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			e.sendEcho(c, id, &seq, slow)
		}
	}
}

// dialRateLimiter 限制拨号速率的令牌桶限流器。
type dialRateLimiter struct {
	interval time.Duration
	mu       sync.Mutex
	next     time.Time
}

// dialRateInterval 返回拨号限流间隔。
func dialRateInterval(ratePerSec int) time.Duration {
	if ratePerSec <= 0 {
		return 0
	}
	interval := time.Second / time.Duration(ratePerSec)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	return interval
}

// newDialRateLimiter 创建拨号速率限制器。
func newDialRateLimiter(ratePerSec int) *dialRateLimiter {
	return &dialRateLimiter{interval: dialRateInterval(ratePerSec)}
}

// wait 为下一次连接建立预留时间槽并等待至该时间槽；首个连接立即返回，后续按间隔节拍。
// 等待过程响应 ctx 取消，避免长时间阻塞。
func (l *dialRateLimiter) wait(ctx context.Context) error {
	if l == nil || l.interval <= 0 {
		return ctx.Err()
	}
	l.mu.Lock()
	now := time.Now()
	slot := l.next
	if slot.IsZero() || slot.Before(now) {
		slot = now
	}
	l.next = slot.Add(l.interval)
	l.mu.Unlock()

	delay := time.Until(slot)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// dialMany 按配置批量拨号建立客户端连接。
func (e *env) dialMany(startID int64, count, workers int, existing []*connect.ClientConnect) ([]*connect.ClientConnect, int) {
	if count <= 0 {
		return append([]*connect.ClientConnect(nil), existing...), 0
	}
	if workers > count {
		workers = count
	}
	if workers < 1 {
		workers = 1
	}
	slots := make([]*connect.ClientConnect, count)
	jobs := make(chan int, count)
	for i := 0; i < count; i++ {
		jobs <- i
	}
	close(jobs)
	var limiter *dialRateLimiter
	if e.dialRate > 0 {
		limiter = newDialRateLimiter(e.dialRate)
	}
	var failed atomic.Int64
	baseIndex := len(existing)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if e.ctx.Err() != nil {
					failed.Add(1)
					continue
				}
				if err := limiter.wait(e.ctx); err != nil {
					failed.Add(1)
					continue
				}
				slow := e.slowMode != "none" && isSlowClientIndex(baseIndex+idx, e.slowRatio)
				c, err := e.dialClient(e.ctx, startID+int64(idx), slow)
				if err != nil {
					failed.Add(1)
					continue
				}
				if slow {
					e.slowClients.Store(c, struct{}{})
					e.slowConnected.Add(1)
				}
				slots[idx] = c
			}
		}()
	}
	wg.Wait()
	out := append([]*connect.ClientConnect(nil), existing...)
	for _, c := range slots {
		if c != nil {
			out = append(out, c)
		}
	}
	nFailed := int(failed.Load())
	e.ctr.connectErrors.Add(uint64(nFailed))
	return out, nFailed
}

// waitAuth 等待客户端认证完成。
func (e *env) waitAuth(expected int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if e.authOKCount() >= uint64(expected) {
			return false
		}
		if time.Now().After(deadline) {
			return true
		}
		select {
		case <-e.ctx.Done():
			return true
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// closeClients 关闭全部压测客户端。
func closeClients(clients []*connect.ClientConnect, workers int) time.Duration {
	if len(clients) == 0 {
		return 0
	}
	if workers <= 0 {
		workers = 1
	}
	if workers > len(clients) {
		workers = len(clients)
	}
	start := time.Now()
	jobs := make(chan *connect.ClientConnect, len(clients))
	for _, c := range clients {
		jobs <- c
	}
	close(jobs)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				_ = c.Close()
			}
		}()
	}
	wg.Wait()
	return time.Since(start)
}

// setupClientEnv 初始化客户端压测环境。
func setupClientEnv(ctx context.Context, cfg *ws.WSConfig, connURL string, useTLS bool, tlsConf *tls.Config, sourceIPs []net.IP, logger *slog.Logger) *env {
	ctr := &counters{}
	e := &env{
		ctx:                  ctx,
		cfg:                  cfg,
		role:                 "client",
		connURL:              connURL,
		useTLS:               useTLS,
		tlsConf:              tlsConf,
		sourceIPs:            sourceIPs,
		logger:               logger,
		ctr:                  ctr,
		lat:                  &latencyStore{},
		bcastLat:             &latencyStore{},
		slowGate:             &slowConsumerGate{},
		echoPayloadSize:      echoPayloadLen,
		broadcastPayloadSize: echoPayloadLen,
	}
	ctr.nextClientID.Store(1001)
	hb := time.Duration(cfg.HeartbeatTimeSeconds) * time.Second / 2
	if hb < time.Second {
		hb = time.Second
	}
	e.heartbeat = hb
	return e
}

// setupEnv 初始化服务端压测环境。
func setupEnv(ctx context.Context, cfg *ws.WSConfig, connURL string, useTLS bool, tlsConf *tls.Config, sourceIPs []net.IP, logger *slog.Logger, role string) (*env, error) {
	return setupEnvWithServerTLS(ctx, cfg, connURL, useTLS, tlsConf, nil, sourceIPs, logger, role)
}

// setupEnvWithServerTLS 初始化带 TLS 的服务端压测环境。
func setupEnvWithServerTLS(ctx context.Context, cfg *ws.WSConfig, connURL string, useTLS bool, tlsConf *tls.Config, serverTLSConf *tls.Config, sourceIPs []net.IP, logger *slog.Logger, role string) (*env, error) {
	ctr := &counters{}
	e := &env{
		ctx:                  ctx,
		cfg:                  cfg,
		role:                 role,
		connURL:              connURL,
		useTLS:               useTLS,
		tlsConf:              tlsConf,
		sourceIPs:            sourceIPs,
		logger:               logger,
		ctr:                  ctr,
		lat:                  &latencyStore{},
		bcastLat:             &latencyStore{},
		serverBcastLat:       &latencyStore{},
		slowGate:             &slowConsumerGate{},
		echoPayloadSize:      echoPayloadLen,
		broadcastPayloadSize: echoPayloadLen,
	}
	ctr.nextClientID.Store(1001)
	hb := time.Duration(cfg.HeartbeatTimeSeconds) * time.Second / 2
	if hb < time.Second {
		hb = time.Second
	}
	e.heartbeat = hb
	room, _ := ws.NewSpace(roomName, func(c *ws.Client) bool {
		return c.IsAuthenticated()
	})
	e.room = room
	var srv *ws.Server
	srv, err := ws.NewServer(ctx, cfg, logger, func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, authData *[]byte) error {
			if authData == nil {
				ctr.serverAuthErr.Add(1)
				return errors.New("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*authData)
			if err != nil {
				ctr.serverAuthErr.Add(1)
				return err
			}
			if auth.Token != tokenValue {
				ctr.serverAuthErr.Add(1)
				return errors.New("invalid token")
			}
			c.SetAuth(true)
			if err := c.JoinSpace(room); err != nil {
				ctr.serverAuthErr.Add(1)
				return err
			}
			if role == "server" {
				if err := sendClientFn(srv, roomName, c.ID, authAckType, map[string]any{"ok": true}); err != nil {
					ctr.serverAuthErr.Add(1)
					return err
				}
			}
			ctr.serverAuthOK.Add(1)
			return nil
		}
		s.SetOnBinaryMessage(e.onServerBinaryMessage)
	}, nil)
	if err != nil {
		return nil, err
	}
	e.srv = srv
	if serverTLSConf != nil {
		if err := setTLSConfigFn(srv, serverTLSConf); err != nil {
			return nil, err
		}
	}
	if err := joinRoomFn(srv, room); err != nil {
		return nil, err
	}
	if err := srv.Start(ctx); err != nil {
		return nil, err
	}
	return e, nil
}

// selectedStats 筛选指定的压测统计项。
type selectedStats struct {
	Clients                             int    `json:"Clients"`
	Spaces                              int    `json:"Spaces"`
	GlobalQueuedBytes                   int64  `json:"GlobalQueuedBytes"`
	HeartbeatScans                      uint64 `json:"HeartbeatScans"`
	StopRemainingClients                int    `json:"StopRemainingClients"`
	BudgetAnomalies                     uint64 `json:"BudgetAnomalies"`
	ForceSettledEntries                 uint64 `json:"ForceSettledEntries"`
	HeartbeatIndexRearms                uint64 `json:"HeartbeatIndexRearms"`
	HeartbeatIndexTracked               int    `json:"HeartbeatIndexTracked"`
	HeartbeatShadowChecks               uint64 `json:"HeartbeatShadowChecks"`
	HeartbeatShadowMismatches           uint64 `json:"HeartbeatShadowMismatches"`
	StopNotifyMode                      string `json:"StopNotifyMode"`
	StopNotifyWorkers                   int    `json:"StopNotifyWorkers"`
	StopNotifyDropped                   uint64 `json:"StopNotifyDropped"`
	SpaceBroadcastQueueFull             uint64 `json:"SpaceBroadcastQueueFull"`
	SpaceBroadcastCompleted             uint64 `json:"SpaceBroadcastCompleted"`
	SpaceBroadcastFailed                uint64 `json:"SpaceBroadcastFailed"`
	SpaceBroadcastSyncCalls             uint64 `json:"SpaceBroadcastSyncCalls"`
	SpaceBroadcastSyncNanos             uint64 `json:"SpaceBroadcastSyncNanos"`
	SpaceBroadcastSyncMaxNanos          int64  `json:"SpaceBroadcastSyncMaxNanos"`
	SpaceBroadcastSyncSnapshotNanos     uint64 `json:"SpaceBroadcastSyncSnapshotNanos"`
	SpaceBroadcastSyncSnapshotMaxNanos  int64  `json:"SpaceBroadcastSyncSnapshotMaxNanos"`
	SpaceBroadcastSyncFanoutNanos       uint64 `json:"SpaceBroadcastSyncFanoutNanos"`
	SpaceBroadcastSyncFanoutMaxNanos    int64  `json:"SpaceBroadcastSyncFanoutMaxNanos"`
	SpaceBroadcastQueueWaitNanos        uint64 `json:"SpaceBroadcastQueueWaitNanos"`
	SpaceBroadcastQueueWaitMaxNanos     int64  `json:"SpaceBroadcastQueueWaitMaxNanos"`
	SpaceBroadcastFanoutNanos           uint64 `json:"SpaceBroadcastFanoutNanos"`
	SpaceBroadcastFanoutMaxNanos        int64  `json:"SpaceBroadcastFanoutMaxNanos"`
	SpaceBroadcastBatches               uint64 `json:"SpaceBroadcastBatches"`
	SpaceBroadcastWorkerDrains          uint64 `json:"SpaceBroadcastWorkerDrains"`
	SpaceBroadcastWorkerDrainedJobs     uint64 `json:"SpaceBroadcastWorkerDrainedJobs"`
	SpaceBroadcastBatchSize             int    `json:"SpaceBroadcastBatchSize"`
	SpaceBroadcastActiveTasks           int    `json:"SpaceBroadcastActiveTasks"`
	SpaceBroadcastQueueDepth            int    `json:"SpaceBroadcastQueueDepth"`
	SpaceBroadcastQueueBytes            int64  `json:"SpaceBroadcastQueueBytes"`
	SpaceBroadcastEnqueued              uint64 `json:"SpaceBroadcastEnqueued"`
	SpaceBroadcastAuthActive            int    `json:"SpaceBroadcastAuthActive"`
	SpaceBroadcastAuthResidual          int    `json:"SpaceBroadcastAuthResidual"`
	SpaceBroadcastAuthTimeouts          uint64 `json:"SpaceBroadcastAuthTimeouts"`
	SpaceBroadcastAuthCapacityExhausted uint64 `json:"SpaceBroadcastAuthCapacityExhausted"`
	SpaceBroadcastAuthRejected          uint64 `json:"SpaceBroadcastAuthRejected"`
	SpaceManagerShadowMismatches        uint64 `json:"SpaceManagerShadowMismatches"`
	WriterPoolMode                      string `json:"WriterPoolMode"`
	WriterPoolEnabled                   bool   `json:"WriterPoolEnabled"`
	WriterPoolWorkers                   int    `json:"WriterPoolWorkers"`
	WriterPoolBusyWorkers               int    `json:"WriterPoolBusyWorkers"`
	WriterPoolPendingClients            int    `json:"WriterPoolPendingClients"`
	WriterPoolActiveClients             int    `json:"WriterPoolActiveClients"`
	WriterPoolOverflowWorkers           int    `json:"WriterPoolOverflowWorkers"`
	WriterPoolWakes                     uint64 `json:"WriterPoolWakes"`
	WriterPoolCoalescedWakes            uint64 `json:"WriterPoolCoalescedWakes"`
	WriterPoolWrites                    uint64 `json:"WriterPoolWrites"`
	WriterPoolWriteNanos                uint64 `json:"WriterPoolWriteNanos"`
	WriterPoolWriteMaxNanos             int64  `json:"WriterPoolWriteMaxNanos"`
	WriterPoolWriteP50Nanos             int64  `json:"WriterPoolWriteP50Nanos"`
	WriterPoolWriteP95Nanos             int64  `json:"WriterPoolWriteP95Nanos"`
	WriterPoolWriteP99Nanos             int64  `json:"WriterPoolWriteP99Nanos"`
	WriterPoolWriteErrors               uint64 `json:"WriterPoolWriteErrors"`
	WriterPoolWriteCloseErrors          uint64 `json:"WriterPoolWriteCloseErrors"`
	WriterPoolWriteTimeouts             uint64 `json:"WriterPoolWriteTimeouts"`
	WriterPoolWaitNanos                 uint64 `json:"WriterPoolWaitNanos"`
	WriterPoolWaitMaxNanos              int64  `json:"WriterPoolWaitMaxNanos"`
	WriterPoolWaitP50Nanos              int64  `json:"WriterPoolWaitP50Nanos"`
	WriterPoolWaitP95Nanos              int64  `json:"WriterPoolWaitP95Nanos"`
	WriterPoolWaitP99Nanos              int64  `json:"WriterPoolWaitP99Nanos"`
	WriterPoolBatchRequeues             uint64 `json:"WriterPoolBatchRequeues"`
	WriterPoolDrainTimeouts             uint64 `json:"WriterPoolDrainTimeouts"`
	WriterPoolForceClosed               uint64 `json:"WriterPoolForceClosed"`
	WriterPoolPanics                    uint64 `json:"WriterPoolPanics"`
	WriterPoolSlowWriters               uint64 `json:"WriterPoolSlowWriters"`
}

// writerPoolStatField 读取 ServerStats 中的 writer 池统计字段。
// 兼容平铺字段（WriterPoolWrites）与嵌套结构（WriterPool.Writes）；根包
// ServerStats 已暴露 WriterPool* 字段，字段缺失或类型不符时由调用方回退零值。
func writerPoolStatField(st any, name string) (reflect.Value, bool) {
	v := reflect.ValueOf(st)
	if nested := v.FieldByName("WriterPool"); nested.IsValid() && nested.Kind() == reflect.Struct {
		if f := nested.FieldByName(name); f.IsValid() {
			return f, true
		}
	}
	if f := v.FieldByName("WriterPool" + name); f.IsValid() {
		return f, true
	}
	return reflect.Value{}, false
}

// writerPoolStringStat 提取字符串类型 WriterPool 指标。
func writerPoolStringStat(st any, name string) string {
	v, ok := writerPoolStatField(st, name)
	if !ok || v.Kind() != reflect.String {
		return ""
	}
	return v.String()
}

// writerPoolBoolStat 提取 bool 类型 WriterPool 指标。
func writerPoolBoolStat(st any, name string) bool {
	v, ok := writerPoolStatField(st, name)
	if !ok || v.Kind() != reflect.Bool {
		return false
	}
	return v.Bool()
}

// writerPoolUintStat 提取 uint64 类型 WriterPool 指标。
func writerPoolUintStat(st any, name string) uint64 {
	v, ok := writerPoolStatField(st, name)
	if !ok {
		return 0
	}
	switch v.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if v.Int() < 0 {
			return 0
		}
		return uint64(v.Int())
	default:
		return 0
	}
}

// writerPoolIntStat 提取 int 类型 WriterPool 指标。
func writerPoolIntStat(st any, name string) int {
	v, ok := writerPoolStatField(st, name)
	if !ok {
		return 0
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return int(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int(v.Uint())
	default:
		return 0
	}
}

// writerPoolInt64Stat 提取 int64 类型 WriterPool 指标。
func writerPoolInt64Stat(st any, name string) int64 {
	v, ok := writerPoolStatField(st, name)
	if !ok {
		return 0
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int64(v.Uint())
	default:
		return 0
	}
}

// selectStats 从服务端指标中选择需要输出的项。
func selectStats(st ws.ServerStats) selectedStats {
	return selectedStats{
		Clients:                             st.Clients,
		Spaces:                              st.Spaces,
		GlobalQueuedBytes:                   st.GlobalQueuedBytes,
		HeartbeatScans:                      st.HeartbeatScans,
		StopRemainingClients:                st.StopRemainingClients,
		BudgetAnomalies:                     st.BudgetAnomalies,
		ForceSettledEntries:                 st.ForceSettledEntries,
		HeartbeatIndexRearms:                st.HeartbeatIndexRearms,
		HeartbeatIndexTracked:               st.HeartbeatIndexTracked,
		HeartbeatShadowChecks:               st.HeartbeatShadowChecks,
		HeartbeatShadowMismatches:           st.HeartbeatShadowMismatches,
		StopNotifyMode:                      st.StopNotifyMode,
		StopNotifyWorkers:                   st.StopNotifyWorkers,
		StopNotifyDropped:                   st.StopNotifyDropped,
		SpaceBroadcastQueueFull:             st.SpaceBroadcastQueueFull,
		SpaceBroadcastCompleted:             st.SpaceBroadcastCompleted,
		SpaceBroadcastFailed:                st.SpaceBroadcastFailed,
		SpaceBroadcastSyncCalls:             st.SpaceBroadcastSyncCalls,
		SpaceBroadcastSyncNanos:             st.SpaceBroadcastSyncNanos,
		SpaceBroadcastSyncMaxNanos:          st.SpaceBroadcastSyncMaxNanos,
		SpaceBroadcastSyncSnapshotNanos:     st.SpaceBroadcastSyncSnapshotNanos,
		SpaceBroadcastSyncSnapshotMaxNanos:  st.SpaceBroadcastSyncSnapshotMaxNanos,
		SpaceBroadcastSyncFanoutNanos:       st.SpaceBroadcastSyncFanoutNanos,
		SpaceBroadcastSyncFanoutMaxNanos:    st.SpaceBroadcastSyncFanoutMaxNanos,
		SpaceBroadcastQueueWaitNanos:        st.SpaceBroadcastQueueWaitNanos,
		SpaceBroadcastQueueWaitMaxNanos:     st.SpaceBroadcastQueueWaitMaxNanos,
		SpaceBroadcastFanoutNanos:           st.SpaceBroadcastFanoutNanos,
		SpaceBroadcastFanoutMaxNanos:        st.SpaceBroadcastFanoutMaxNanos,
		SpaceBroadcastBatches:               st.SpaceBroadcastBatches,
		SpaceBroadcastWorkerDrains:          st.SpaceBroadcastWorkerDrains,
		SpaceBroadcastWorkerDrainedJobs:     st.SpaceBroadcastWorkerDrainedJobs,
		SpaceBroadcastBatchSize:             st.SpaceBroadcastBatchSize,
		SpaceBroadcastActiveTasks:           st.SpaceBroadcastActiveTasks,
		SpaceBroadcastQueueDepth:            st.SpaceBroadcastQueueDepth,
		SpaceBroadcastQueueBytes:            st.SpaceBroadcastQueueBytes,
		SpaceBroadcastEnqueued:              st.SpaceBroadcastEnqueued,
		SpaceBroadcastAuthActive:            st.SpaceBroadcastAuthActive,
		SpaceBroadcastAuthResidual:          st.SpaceBroadcastAuthResidual,
		SpaceBroadcastAuthTimeouts:          st.SpaceBroadcastAuthTimeouts,
		SpaceBroadcastAuthCapacityExhausted: st.SpaceBroadcastAuthCapacityExhausted,
		SpaceBroadcastAuthRejected:          st.SpaceBroadcastAuthRejected,
		SpaceManagerShadowMismatches:        st.SpaceManagerShadowMismatches,
		WriterPoolMode:                      writerPoolStringStat(st, "Mode"),
		WriterPoolEnabled:                   writerPoolBoolStat(st, "Enabled"),
		WriterPoolWorkers:                   writerPoolIntStat(st, "Workers"),
		WriterPoolBusyWorkers:               writerPoolIntStat(st, "BusyWorkers"),
		WriterPoolPendingClients:            writerPoolIntStat(st, "PendingClients"),
		WriterPoolActiveClients:             writerPoolIntStat(st, "ActiveClients"),
		WriterPoolOverflowWorkers:           writerPoolIntStat(st, "OverflowWorkers"),
		WriterPoolWakes:                     writerPoolUintStat(st, "Wakes"),
		WriterPoolCoalescedWakes:            writerPoolUintStat(st, "CoalescedWakes"),
		WriterPoolWrites:                    writerPoolUintStat(st, "Writes"),
		WriterPoolWriteNanos:                writerPoolUintStat(st, "WriteNanos"),
		WriterPoolWriteMaxNanos:             writerPoolInt64Stat(st, "WriteMaxNanos"),
		WriterPoolWriteP50Nanos:             writerPoolInt64Stat(st, "WriteP50Nanos"),
		WriterPoolWriteP95Nanos:             writerPoolInt64Stat(st, "WriteP95Nanos"),
		WriterPoolWriteP99Nanos:             writerPoolInt64Stat(st, "WriteP99Nanos"),
		WriterPoolWriteErrors:               writerPoolUintStat(st, "WriteErrors"),
		WriterPoolWriteCloseErrors:          writerPoolUintStat(st, "WriteCloseErrors"),
		WriterPoolWriteTimeouts:             writerPoolUintStat(st, "WriteTimeouts"),
		WriterPoolWaitNanos:                 writerPoolUintStat(st, "WaitNanos"),
		WriterPoolWaitMaxNanos:              writerPoolInt64Stat(st, "WaitMaxNanos"),
		WriterPoolWaitP50Nanos:              writerPoolInt64Stat(st, "WaitP50Nanos"),
		WriterPoolWaitP95Nanos:              writerPoolInt64Stat(st, "WaitP95Nanos"),
		WriterPoolWaitP99Nanos:              writerPoolInt64Stat(st, "WaitP99Nanos"),
		WriterPoolBatchRequeues:             writerPoolUintStat(st, "BatchRequeues"),
		WriterPoolDrainTimeouts:             writerPoolUintStat(st, "DrainTimeouts"),
		WriterPoolForceClosed:               writerPoolUintStat(st, "ForceClosed"),
		WriterPoolPanics:                    writerPoolUintStat(st, "Panics"),
		WriterPoolSlowWriters:               writerPoolUintStat(st, "SlowWriters"),
	}
}

// lines 是 JSON 报告行集合的辅助类型。
func (s selectedStats) lines() []string {
	return []string{
		fmt.Sprintf("Clients:%d", s.Clients),
		fmt.Sprintf("Spaces:%d", s.Spaces),
		fmt.Sprintf("GlobalQueuedBytes:%d", s.GlobalQueuedBytes),
		fmt.Sprintf("HeartbeatScans:%d", s.HeartbeatScans),
		fmt.Sprintf("StopRemainingClients:%d", s.StopRemainingClients),
		fmt.Sprintf("BudgetAnomalies:%d", s.BudgetAnomalies),
		fmt.Sprintf("ForceSettledEntries:%d", s.ForceSettledEntries),
		fmt.Sprintf("HeartbeatIndexRearms:%d", s.HeartbeatIndexRearms),
		fmt.Sprintf("HeartbeatIndexTracked:%d", s.HeartbeatIndexTracked),
		fmt.Sprintf("HeartbeatShadowChecks:%d", s.HeartbeatShadowChecks),
		fmt.Sprintf("HeartbeatShadowMismatches:%d", s.HeartbeatShadowMismatches),
		fmt.Sprintf("StopNotifyMode:%s", s.StopNotifyMode),
		fmt.Sprintf("StopNotifyWorkers:%d", s.StopNotifyWorkers),
		fmt.Sprintf("StopNotifyDropped:%d", s.StopNotifyDropped),
		fmt.Sprintf("SpaceBroadcastQueueFull:%d", s.SpaceBroadcastQueueFull),
		fmt.Sprintf("SpaceBroadcastCompleted:%d", s.SpaceBroadcastCompleted),
		fmt.Sprintf("SpaceBroadcastFailed:%d", s.SpaceBroadcastFailed),
		fmt.Sprintf("SpaceBroadcastSyncCalls:%d", s.SpaceBroadcastSyncCalls),
		fmt.Sprintf("SpaceBroadcastSyncNanos:%d", s.SpaceBroadcastSyncNanos),
		fmt.Sprintf("SpaceBroadcastSyncMaxNanos:%d", s.SpaceBroadcastSyncMaxNanos),
		fmt.Sprintf("SpaceBroadcastSyncSnapshotNanos:%d", s.SpaceBroadcastSyncSnapshotNanos),
		fmt.Sprintf("SpaceBroadcastSyncSnapshotMaxNanos:%d", s.SpaceBroadcastSyncSnapshotMaxNanos),
		fmt.Sprintf("SpaceBroadcastSyncFanoutNanos:%d", s.SpaceBroadcastSyncFanoutNanos),
		fmt.Sprintf("SpaceBroadcastSyncFanoutMaxNanos:%d", s.SpaceBroadcastSyncFanoutMaxNanos),
		fmt.Sprintf("SpaceBroadcastQueueWaitNanos:%d", s.SpaceBroadcastQueueWaitNanos),
		fmt.Sprintf("SpaceBroadcastQueueWaitMaxNanos:%d", s.SpaceBroadcastQueueWaitMaxNanos),
		fmt.Sprintf("SpaceBroadcastFanoutNanos:%d", s.SpaceBroadcastFanoutNanos),
		fmt.Sprintf("SpaceBroadcastFanoutMaxNanos:%d", s.SpaceBroadcastFanoutMaxNanos),
		fmt.Sprintf("SpaceBroadcastBatches:%d", s.SpaceBroadcastBatches),
		fmt.Sprintf("SpaceBroadcastWorkerDrains:%d", s.SpaceBroadcastWorkerDrains),
		fmt.Sprintf("SpaceBroadcastWorkerDrainedJobs:%d", s.SpaceBroadcastWorkerDrainedJobs),
		fmt.Sprintf("SpaceBroadcastBatchSize:%d", s.SpaceBroadcastBatchSize),
		fmt.Sprintf("SpaceBroadcastActiveTasks:%d", s.SpaceBroadcastActiveTasks),
		fmt.Sprintf("SpaceBroadcastQueueDepth:%d", s.SpaceBroadcastQueueDepth),
		fmt.Sprintf("SpaceBroadcastQueueBytes:%d", s.SpaceBroadcastQueueBytes),
		fmt.Sprintf("SpaceBroadcastEnqueued:%d", s.SpaceBroadcastEnqueued),
		fmt.Sprintf("SpaceBroadcastAuthActive:%d", s.SpaceBroadcastAuthActive),
		fmt.Sprintf("SpaceBroadcastAuthResidual:%d", s.SpaceBroadcastAuthResidual),
		fmt.Sprintf("SpaceBroadcastAuthTimeouts:%d", s.SpaceBroadcastAuthTimeouts),
		fmt.Sprintf("SpaceBroadcastAuthCapacityExhausted:%d", s.SpaceBroadcastAuthCapacityExhausted),
		fmt.Sprintf("SpaceBroadcastAuthRejected:%d", s.SpaceBroadcastAuthRejected),
		fmt.Sprintf("SpaceManagerShadowMismatches:%d", s.SpaceManagerShadowMismatches),
		fmt.Sprintf("WriterPoolMode:%s", s.WriterPoolMode),
		fmt.Sprintf("WriterPoolEnabled:%t", s.WriterPoolEnabled),
		fmt.Sprintf("WriterPoolWorkers:%d", s.WriterPoolWorkers),
		fmt.Sprintf("WriterPoolBusyWorkers:%d", s.WriterPoolBusyWorkers),
		fmt.Sprintf("WriterPoolPendingClients:%d", s.WriterPoolPendingClients),
		fmt.Sprintf("WriterPoolActiveClients:%d", s.WriterPoolActiveClients),
		fmt.Sprintf("WriterPoolOverflowWorkers:%d", s.WriterPoolOverflowWorkers),
		fmt.Sprintf("WriterPoolWakes:%d", s.WriterPoolWakes),
		fmt.Sprintf("WriterPoolCoalescedWakes:%d", s.WriterPoolCoalescedWakes),
		fmt.Sprintf("WriterPoolWrites:%d", s.WriterPoolWrites),
		fmt.Sprintf("WriterPoolWriteNanos:%d", s.WriterPoolWriteNanos),
		fmt.Sprintf("WriterPoolWriteMaxNanos:%d", s.WriterPoolWriteMaxNanos),
		fmt.Sprintf("WriterPoolWriteP50Nanos:%d", s.WriterPoolWriteP50Nanos),
		fmt.Sprintf("WriterPoolWriteP95Nanos:%d", s.WriterPoolWriteP95Nanos),
		fmt.Sprintf("WriterPoolWriteP99Nanos:%d", s.WriterPoolWriteP99Nanos),
		fmt.Sprintf("WriterPoolWriteErrors:%d", s.WriterPoolWriteErrors),
		fmt.Sprintf("WriterPoolWriteCloseErrors:%d", s.WriterPoolWriteCloseErrors),
		fmt.Sprintf("WriterPoolWriteTimeouts:%d", s.WriterPoolWriteTimeouts),
		fmt.Sprintf("WriterPoolWaitNanos:%d", s.WriterPoolWaitNanos),
		fmt.Sprintf("WriterPoolWaitMaxNanos:%d", s.WriterPoolWaitMaxNanos),
		fmt.Sprintf("WriterPoolWaitP50Nanos:%d", s.WriterPoolWaitP50Nanos),
		fmt.Sprintf("WriterPoolWaitP95Nanos:%d", s.WriterPoolWaitP95Nanos),
		fmt.Sprintf("WriterPoolWaitP99Nanos:%d", s.WriterPoolWaitP99Nanos),
		fmt.Sprintf("WriterPoolBatchRequeues:%d", s.WriterPoolBatchRequeues),
		fmt.Sprintf("WriterPoolDrainTimeouts:%d", s.WriterPoolDrainTimeouts),
		fmt.Sprintf("WriterPoolForceClosed:%d", s.WriterPoolForceClosed),
		fmt.Sprintf("WriterPoolPanics:%d", s.WriterPoolPanics),
		fmt.Sprintf("WriterPoolSlowWriters:%d", s.WriterPoolSlowWriters),
	}
}

// resourceSummary 汇总资源采样结果。
type resourceSummary struct {
	GoroutinesBefore int     `json:"goroutines_before,omitempty"`
	GoroutinesPeak   int     `json:"goroutines_peak"`
	GoroutinesAfter  int     `json:"goroutines_after"`
	HeapBeforeKB     uint64  `json:"heap_before_kb,omitempty"`
	HeapPeakKB       uint64  `json:"heap_peak_kb"`
	HeapAfterKB      uint64  `json:"heap_after_kb"`
	RSSKB            uint64  `json:"rss_kb,omitempty"`
	RSSPeakKB        uint64  `json:"rss_peak_kb,omitempty"`
	FDs              int     `json:"fds,omitempty"`
	CPUCores         float64 `json:"cpu_cores,omitempty"`
	GCDelta          uint32  `json:"gc_delta,omitempty"`
	TotalAllocKB     uint64  `json:"total_alloc_kb,omitempty"`
	NumGC            uint32  `json:"num_gc,omitempty"`
}

// cohortSummary 汇总单个客户端分组的统计。
type cohortSummary struct {
	Clients    int    `json:"clients"`
	EchoSent   uint64 `json:"echo_sent"`
	EchoRecv   uint64 `json:"echo_recv"`
	SendErrors uint64 `json:"send_errors"`
	BcastRecv  uint64 `json:"bcast_recv"`
	RecvBytes  uint64 `json:"recv_bytes"`
}

// cohortsSummary 生成各分组的汇总。
type cohortsSummary struct {
	Mode  string        `json:"mode"`
	Ratio float64       `json:"ratio"`
	Fast  cohortSummary `json:"fast"`
	Slow  cohortSummary `json:"slow"`
}

// buildCohortsSummary 按客户端分组构建汇总数据。
func buildCohortsSummary(mode string, ratio float64, snap trafficSnapshot, fastClients, slowClients int) *cohortsSummary {
	if mode == "" || mode == "none" {
		return nil
	}
	if fastClients < 0 {
		fastClients = 0
	}
	if slowClients < 0 {
		slowClients = 0
	}
	return &cohortsSummary{
		Mode:  mode,
		Ratio: ratio,
		Fast: cohortSummary{
			Clients:    fastClients,
			EchoSent:   snap.echoSent,
			EchoRecv:   snap.echoRecv,
			SendErrors: snap.sendErrors,
			BcastRecv:  snap.bcastRecv,
			RecvBytes:  snap.recvBytes,
		},
		Slow: cohortSummary{
			Clients:    slowClients,
			EchoSent:   snap.slowEchoSent,
			EchoRecv:   snap.slowEchoRecv,
			SendErrors: snap.slowSendErrors,
			BcastRecv:  snap.slowBcastRecv,
			RecvBytes:  snap.slowRecvBytes,
		},
	}
}

// slowClientCount 返回慢消费者客户端数量。
func (e *env) slowClientCount(connected int) int {
	slow := int(e.slowConnected.Load())
	if slow < 0 {
		return 0
	}
	if slow > connected {
		return connected
	}
	return slow
}

// loadSummary 汇总压测负载结果。
type loadSummary struct {
	Role               string          `json:"role"`
	Profile            string          `json:"profile"`
	Config             string          `json:"config"`
	Addr               string          `json:"addr"`
	Clients            int             `json:"clients"`
	Duration           string          `json:"duration"`
	AuthMode           string          `json:"auth_mode"`
	Connected          int             `json:"connected"`
	AuthOK             uint64          `json:"auth_ok"`
	ConnectErrors      int             `json:"connect_errors"`
	AuthErrors         uint64          `json:"auth_errors"`
	AuthDurationMS     int64           `json:"auth_duration_ms"`
	RateTarget         int64           `json:"rate_target"`
	Sent               uint64          `json:"sent"`
	SendErrors         uint64          `json:"send_errors"`
	Recv               uint64          `json:"recv"`
	ExpectedRecv       uint64          `json:"expected_recv"`
	CompletenessPct    float64         `json:"completeness_pct"`
	RecvBytes          uint64          `json:"recv_bytes"`
	BroadcastErrors    uint64          `json:"broadcast_errors"`
	RecvErrors         uint64          `json:"recv_errors"`
	LoadDurationMS     int64           `json:"load_duration_ms"`
	SendMsgPerSec      float64         `json:"send_msg_per_sec"`
	DeliveredMsgPerSec float64         `json:"delivered_msg_per_sec"`
	EchoSent           uint64          `json:"echo_sent"`
	EchoRecv           uint64          `json:"echo_recv"`
	EchoP50US          int64           `json:"echo_p50_us"`
	EchoP95US          int64           `json:"echo_p95_us"`
	EchoP99US          int64           `json:"echo_p99_us"`
	BroadcastRecv      uint64          `json:"broadcast_recv"`
	BroadcastP50US     int64           `json:"broadcast_p50_us"`
	BroadcastP95US     int64           `json:"broadcast_p95_us"`
	BroadcastP99US     int64           `json:"broadcast_p99_us"`
	BroadcastAttempts  uint64          `json:"broadcast_attempts"`
	BroadcastSubmitted uint64          `json:"broadcast_submitted"`
	BroadcastExpected  uint64          `json:"broadcast_expected"`
	CloseMS            int64           `json:"close_ms"`
	ServerStopMS       int64           `json:"server_stop_ms"`
	StopErr            string          `json:"stop_err"`
	CallbackErrors     uint64          `json:"callback_errors"`
	ServerEchoErrors   uint64          `json:"server_echo_errors"`
	ServerBcastCalls   int64           `json:"server_bcast_calls"`
	ServerBcastP50US   int64           `json:"server_bcast_p50_us"`
	ServerBcastP95US   int64           `json:"server_bcast_p95_us"`
	ServerBcastP99US   int64           `json:"server_bcast_p99_us"`
	ServerBcastMaxUS   int64           `json:"server_bcast_max_us"`
	Resources          resourceSummary `json:"resources"`
	ServerStats        *selectedStats  `json:"server_stats,omitempty"`
	Cohorts            *cohortsSummary `json:"cohorts,omitempty"`
}

// stageSummary 汇总单个阶段的结果。
type stageSummary struct {
	Role             string          `json:"role"`
	Profile          string          `json:"profile"`
	Target           int             `json:"target"`
	Connected        int             `json:"connected"`
	RampErrors       int             `json:"ramp_errors"`
	AuthOK           uint64          `json:"auth_ok"`
	AuthErrors       uint64          `json:"auth_errors"`
	RampMS           int64           `json:"ramp_ms"`
	AuthMS           int64           `json:"auth_ms"`
	HoldMS           int64           `json:"hold_ms"`
	Status           string          `json:"status"`
	Reason           string          `json:"reason,omitempty"`
	EchoSent         uint64          `json:"echo_sent"`
	EchoRecv         uint64          `json:"echo_recv"`
	EchoCompletePct  float64         `json:"echo_complete_pct"`
	EchoErrs         uint64          `json:"echo_errs"`
	ParseErrs        uint64          `json:"parse_errs"`
	EchoP50US        int64           `json:"echo_p50_us"`
	EchoP95US        int64           `json:"echo_p95_us"`
	EchoP99US        int64           `json:"echo_p99_us"`
	BcastP50US       int64           `json:"bcast_p50_us"`
	BcastP95US       int64           `json:"bcast_p95_us"`
	BcastP99US       int64           `json:"bcast_p99_us"`
	BcastAttempts    uint64          `json:"bcast_attempts"`
	BcastSubmitted   uint64          `json:"bcast_submitted"`
	BcastErrors      uint64          `json:"bcast_errors"`
	BcastRecv        uint64          `json:"bcast_recv"`
	BcastExpected    uint64          `json:"bcast_expected"`
	BcastCompletePct float64         `json:"bcast_complete_pct"`
	ServerBcastCalls int64           `json:"server_bcast_calls"`
	ServerBcastP50US int64           `json:"server_bcast_p50_us"`
	ServerBcastP95US int64           `json:"server_bcast_p95_us"`
	ServerBcastP99US int64           `json:"server_bcast_p99_us"`
	ServerBcastMaxUS int64           `json:"server_bcast_max_us"`
	Resources        resourceSummary `json:"resources"`
	ServerStats      *selectedStats  `json:"server_stats,omitempty"`
	Cohorts          *cohortsSummary `json:"cohorts,omitempty"`
}

// finalSummary 生成最终压测摘要。
type finalSummary struct {
	Role            string `json:"role"`
	Profile         string `json:"profile"`
	ClientsTotal    int    `json:"clients_total"`
	ConnectErrors   int    `json:"connect_errors"`
	AuthSendErrors  uint64 `json:"auth_send_errors"`
	CallbackErrors  uint64 `json:"callback_errors"`
	CloseMS         int64  `json:"close_ms"`
	StopMS          int64  `json:"stop_ms"`
	StopErr         string `json:"stop_err"`
	GoroutinesBase  int    `json:"goroutines_base"`
	GoroutinesAfter int    `json:"goroutines_after"`
	HeapAfterKB     uint64 `json:"heap_after_kb"`
	RSSKB           uint64 `json:"rss_kb"`
	FDs             int    `json:"fds"`
	StopReason      string `json:"stop_reason"`
	ServerClients   int    `json:"server_clients"`
	ServerSpaces    int    `json:"server_spaces"`
}

// runtimeSample 是单次运行时资源采样。
type runtimeSample struct {
	Goroutines int     `json:"goroutines"`
	HeapKB     uint64  `json:"heap_kb"`
	RSSKB      uint64  `json:"rss_kb"`
	FDs        int     `json:"fds"`
	CPUCores   float64 `json:"cpu_cores"`
}

// serverSnapshot 是服务端指标快照。
type serverSnapshot struct {
	UptimeMS                     int64         `json:"uptime_ms"`
	Runtime                      runtimeSample `json:"runtime"`
	ServerStats                  selectedStats `json:"server_stats"`
	AuthOK                       uint64        `json:"auth_ok"`
	AuthErrors                   uint64        `json:"auth_errors"`
	ServerEchoErrors             uint64        `json:"server_echo_errors"`
	CallbackErrors               uint64        `json:"callback_errors"`
	BroadcastAttempts            uint64        `json:"broadcast_attempts"`
	BroadcastSubmitted           uint64        `json:"broadcast_submitted"`
	BroadcastErrors              uint64        `json:"broadcast_errors"`
	BroadcastExpected            uint64        `json:"broadcast_expected"`
	ServerBcastCalls             int64         `json:"server_bcast_calls"`
	ServerBcastP50US             int64         `json:"server_bcast_p50_us"`
	ServerBcastP95US             int64         `json:"server_bcast_p95_us"`
	ServerBcastP99US             int64         `json:"server_bcast_p99_us"`
	ServerBcastMaxUS             int64         `json:"server_bcast_max_us"`
	ServerWriterWrites           uint64        `json:"server_writer_writes"`
	ServerWriterWriteNanos       uint64        `json:"server_writer_write_nanos"`
	ServerWriterWriteMaxNanos    int64         `json:"server_writer_write_max_nanos"`
	ServerWriterWriteP50Nanos    int64         `json:"server_writer_write_p50_nanos"`
	ServerWriterWriteP95Nanos    int64         `json:"server_writer_write_p95_nanos"`
	ServerWriterWriteP99Nanos    int64         `json:"server_writer_write_p99_nanos"`
	ServerWriterWaitNanos        uint64        `json:"server_writer_wait_nanos"`
	ServerWriterWaitMaxNanos     int64         `json:"server_writer_wait_max_nanos"`
	ServerWriterWaitP50Nanos     int64         `json:"server_writer_wait_p50_nanos"`
	ServerWriterWaitP95Nanos     int64         `json:"server_writer_wait_p95_nanos"`
	ServerWriterWaitP99Nanos     int64         `json:"server_writer_wait_p99_nanos"`
	ServerWriterWriteErrors      uint64        `json:"server_writer_write_errors"`
	ServerWriterWriteCloseErrors uint64        `json:"server_writer_write_close_errors"`
	ServerWriterWriteTimeouts    uint64        `json:"server_writer_write_timeouts"`
	ServerWriterOverflowWorkers  int           `json:"server_writer_overflow_workers"`
	ServerWriterPendingClients   int           `json:"server_writer_pending_clients"`
}

// line 生成一条 JSON 报告行。
func (s serverSnapshot) line() string {
	return fmt.Sprintf("SERVER_SNAPSHOT role=server uptime_ms=%d goroutines=%d heap_kb=%d rss_kb=%d fds=%d cpu_cores=%.2f server_clients=%d server_spaces=%d global_queued_bytes=%d auth_ok=%d auth_errors=%d bcast_attempts=%d bcast_submitted=%d bcast_errors=%d space_bcast_queue_full=%d space_bcast_completed=%d space_bcast_failed=%d heartbeat_scans=%d heartbeat_shadow_mismatches=%d space_shadow_mismatches=%d server_bcast_calls=%d server_bcast_p50_us=%d server_bcast_p95_us=%d server_bcast_p99_us=%d server_bcast_max_us=%d server_writer_writes=%d server_writer_write_nanos=%d server_writer_write_max_nanos=%d server_writer_write_p50_nanos=%d server_writer_write_p95_nanos=%d server_writer_write_p99_nanos=%d server_writer_wait_nanos=%d server_writer_wait_max_nanos=%d server_writer_wait_p50_nanos=%d server_writer_wait_p95_nanos=%d server_writer_wait_p99_nanos=%d server_writer_write_errors=%d server_writer_write_close_errors=%d server_writer_write_timeouts=%d server_writer_overflow_workers=%d server_writer_pending_clients=%d",
		s.UptimeMS, s.Runtime.Goroutines, s.Runtime.HeapKB, s.Runtime.RSSKB, s.Runtime.FDs, s.Runtime.CPUCores,
		s.ServerStats.Clients, s.ServerStats.Spaces, s.ServerStats.GlobalQueuedBytes,
		s.AuthOK, s.AuthErrors, s.BroadcastAttempts, s.BroadcastSubmitted, s.BroadcastErrors,
		s.ServerStats.SpaceBroadcastQueueFull, s.ServerStats.SpaceBroadcastCompleted, s.ServerStats.SpaceBroadcastFailed,
		s.ServerStats.HeartbeatScans, s.ServerStats.HeartbeatShadowMismatches, s.ServerStats.SpaceManagerShadowMismatches,
		s.ServerBcastCalls, s.ServerBcastP50US, s.ServerBcastP95US, s.ServerBcastP99US, s.ServerBcastMaxUS,
		s.ServerWriterWrites, s.ServerWriterWriteNanos, s.ServerWriterWriteMaxNanos,
		s.ServerWriterWriteP50Nanos, s.ServerWriterWriteP95Nanos, s.ServerWriterWriteP99Nanos,
		s.ServerWriterWaitNanos, s.ServerWriterWaitMaxNanos,
		s.ServerWriterWaitP50Nanos, s.ServerWriterWaitP95Nanos, s.ServerWriterWaitP99Nanos,
		s.ServerWriterWriteErrors, s.ServerWriterWriteCloseErrors, s.ServerWriterWriteTimeouts,
		s.ServerWriterOverflowWorkers, s.ServerWriterPendingClients)
}

// serverSummary 生成服务端侧运行摘要。
type serverSummary struct {
	Role                         string           `json:"role"`
	Profile                      string           `json:"profile"`
	Config                       string           `json:"config"`
	Addr                         string           `json:"addr"`
	AuthMode                     string           `json:"auth_mode"`
	WriteModel                   string           `json:"write_model"`
	WritePoolWorkers             int              `json:"write_pool_workers"`
	BroadcastInterval            string           `json:"broadcast_interval"`
	StatsInterval                string           `json:"stats_interval"`
	DurationMS                   int64            `json:"duration_ms"`
	StopReason                   string           `json:"stop_reason"`
	AuthOK                       uint64           `json:"auth_ok"`
	AuthErrors                   uint64           `json:"auth_errors"`
	ServerEchoErrors             uint64           `json:"server_echo_errors"`
	CallbackErrors               uint64           `json:"callback_errors"`
	BroadcastAttempts            uint64           `json:"broadcast_attempts"`
	BroadcastSubmitted           uint64           `json:"broadcast_submitted"`
	BroadcastErrors              uint64           `json:"broadcast_errors"`
	BroadcastExpected            uint64           `json:"broadcast_expected"`
	ServerBcastCalls             int64            `json:"server_bcast_calls"`
	ServerBcastP50US             int64            `json:"server_bcast_p50_us"`
	ServerBcastP95US             int64            `json:"server_bcast_p95_us"`
	ServerBcastP99US             int64            `json:"server_bcast_p99_us"`
	ServerBcastMaxUS             int64            `json:"server_bcast_max_us"`
	ServerWriterWrites           uint64           `json:"server_writer_writes"`
	ServerWriterWriteNanos       uint64           `json:"server_writer_write_nanos"`
	ServerWriterWriteMaxNanos    int64            `json:"server_writer_write_max_nanos"`
	ServerWriterWriteP50Nanos    int64            `json:"server_writer_write_p50_nanos"`
	ServerWriterWriteP95Nanos    int64            `json:"server_writer_write_p95_nanos"`
	ServerWriterWriteP99Nanos    int64            `json:"server_writer_write_p99_nanos"`
	ServerWriterWaitNanos        uint64           `json:"server_writer_wait_nanos"`
	ServerWriterWaitMaxNanos     int64            `json:"server_writer_wait_max_nanos"`
	ServerWriterWaitP50Nanos     int64            `json:"server_writer_wait_p50_nanos"`
	ServerWriterWaitP95Nanos     int64            `json:"server_writer_wait_p95_nanos"`
	ServerWriterWaitP99Nanos     int64            `json:"server_writer_wait_p99_nanos"`
	ServerWriterWriteErrors      uint64           `json:"server_writer_write_errors"`
	ServerWriterWriteCloseErrors uint64           `json:"server_writer_write_close_errors"`
	ServerWriterWriteTimeouts    uint64           `json:"server_writer_write_timeouts"`
	ServerWriterOverflowWorkers  int              `json:"server_writer_overflow_workers"`
	ServerWriterPendingClients   int              `json:"server_writer_pending_clients"`
	StopMS                       int64            `json:"stop_ms"`
	StopErr                      string           `json:"stop_err"`
	Resources                    resourceSummary  `json:"resources"`
	ServerStats                  selectedStats    `json:"server_stats"`
	Snapshots                    []serverSnapshot `json:"snapshots,omitempty"`
}

// jsonReport 汇总并输出压测 JSON 报告。
type jsonReport struct {
	Mode     string         `json:"mode"`
	Role     string         `json:"role"`
	Profile  string         `json:"profile"`
	Config   string         `json:"config"`
	Addr     string         `json:"addr"`
	AuthMode string         `json:"auth_mode"`
	Load     *loadSummary   `json:"load,omitempty"`
	Stages   []stageSummary `json:"stages,omitempty"`
	Final    *finalSummary  `json:"final,omitempty"`
	Server   *serverSummary `json:"server,omitempty"`
}

// reporter 周期性输出压测进度报告。
type reporter struct {
	lines   []string
	out     string
	printed int
}

// add 记录一项观测/样本。
func (r *reporter) add(line string) {
	r.lines = append(r.lines, line)
}

// addLive 记录在线连接数采样。
func (r *reporter) addLive(line string) {
	fmt.Println(line)
	r.lines = append(r.lines, line)
	r.printed = len(r.lines)
}

// flush 刷新并写出报告。
func (r *reporter) flush() error {
	if r.printed < len(r.lines) {
		fmt.Println(strings.Join(r.lines[r.printed:], "\n"))
		r.printed = len(r.lines)
	}
	if r.out == "" {
		return nil
	}
	return os.WriteFile(r.out, []byte(strings.Join(r.lines, "\n")+"\n"), 0o644)
}

var marshalIndentJSON = json.MarshalIndent

// writeJSONReport 写出 JSON 报告文件。
func writeJSONReport(path string, rep jsonReport) error {
	if path == "" || !strings.HasSuffix(strings.ToLower(path), ".json") {
		return nil
	}
	data, err := marshalIndentJSON(rep, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

var exitProcess = os.Exit

// main 是压测工具入口。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := run(ctx, os.Args[1:]); code != 0 {
		exitProcess(code)
	}
}

// startCPUProfile 启动 CPU profile 采集。
func startCPUProfile(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create cpuprofile: %w", err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("start cpuprofile: %w", err)
	}
	return func() {
		pprof.StopCPUProfile()
		_ = f.Close()
	}, nil
}

// buildClientTLSConfig 构建客户端 TLS 配置。
func buildClientTLSConfig(wsCfg *ws.WSConfig, useTLS bool) (*tls.Config, error) {
	return buildClientTLSConfigWithFlags(wsCfg, useTLS, nil)
}

// buildClientTLSConfigWithFlags 构造客户端 TLS 配置：
//   - 兼容原有行为：未指定 -client-ca 时以 wsCfg.TLSCertFile（-cert 或配置 tls_cert_file）作 RootCAs；
//   - -client-ca 指定时优先作为 RootCAs 校验服务端；
//   - -server-name 覆写 SNI/ServerName；
//   - -client-cert/-client-key 作为 mTLS 客户端身份证书。
func buildClientTLSConfigWithFlags(wsCfg *ws.WSConfig, useTLS bool, cfg *config) (*tls.Config, error) {
	if !useTLS {
		return nil, nil
	}
	rootFile := wsCfg.TLSCertFile
	var clientCert, clientKey, serverName string
	if cfg != nil {
		if cfg.clientCAFile != "" {
			rootFile = cfg.clientCAFile
		}
		clientCert = cfg.clientCertFile
		clientKey = cfg.clientKeyFile
		serverName = cfg.serverName
	}
	pemBytes, err := os.ReadFile(rootFile)
	if err != nil {
		return nil, fmt.Errorf("read cert: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("failed to parse TLS cert PEM")
	}
	tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, ServerName: serverName}
	if clientCert != "" {
		cert, err := tls.LoadX509KeyPair(clientCert, clientKey)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

// buildServerMTLSConfig 为服务端构造启用客户端证书校验的 tls.Config（通过 Server.SetTLSConfig 应用）。
// 证书/私钥沿用与库文件 TLS 配置一致的文件加载方式（tls.LoadX509KeyPair），
// ClientCAs 使用 -client-ca 并要求并校验客户端证书（RequireAndVerifyClientCert）。
func buildServerMTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server cert/key: %w", err)
	}
	pemBytes, err := os.ReadFile(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("read client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("failed to parse client CA PEM")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
		// 自定义 tls.Config 优先于库内文件证书 watcher（设置自定义配置时
		// shouldWatchTLSCert 为 false、ReloadTLSCert 按约定返回冲突），因此
		// mTLS 模式下通过 GetCertificate 每次握手按文件重新加载证书，支持
		// 证书文件原子替换后的新连接热更新；已有连接不受影响。
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			loaded, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return nil, fmt.Errorf("reload server cert/key: %w", err)
			}
			return &loaded, nil
		},
	}, nil
}

// run 按配置执行压测流程。
func run(ctx context.Context, args []string) int {
	cfg, err := parseConfig(args)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
		return 2
	}
	wsCfg, err := ws.LoadConfig(cfg.configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: load config: %v\n", err)
		return 1
	}
	applyWritePoolOverrides(cfg, wsCfg)
	if cfg.profile == "security" {
		if cfg.certFile != "" && cfg.keyFile != "" {
			// 运行期注入，不修改原配置文件。
			wsCfg.TLSCertFile = cfg.certFile
			wsCfg.TLSKeyFile = cfg.keyFile
		} else if wsCfg.TLSCertFile == "" || wsCfg.TLSKeyFile == "" {
			fmt.Fprintln(os.Stderr, "loadtest: security profile requires -cert and -key (or tls_cert_file/tls_key_file in config)")
			return 2
		}
	} else if cfg.certFile != "" && cfg.keyFile != "" {
		wsCfg.TLSCertFile = cfg.certFile
		wsCfg.TLSKeyFile = cfg.keyFile
	}
	if cfg.mtls && (wsCfg.TLSCertFile == "" || wsCfg.TLSKeyFile == "") {
		fmt.Fprintln(os.Stderr, "loadtest: -mtls requires TLS cert/key (-cert/-key or tls_cert_file/tls_key_file in config)")
		return 2
	}
	var (
		targetAddr string
		connURL    string
		authMode   string
		useTLS     bool
	)
	if cfg.role == "client" {
		serverTLS := wsCfg.TLSCertFile != "" && wsCfg.TLSKeyFile != ""
		targetAddr, connURL, authMode, err = resolveClientTarget(cfg.serverURL, wsCfg.Addr, serverTLS)
		if err != nil {
			fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
			return 2
		}
		useTLS = authMode == "wss"
		if wsCfg.RequireTLS && !useTLS {
			fmt.Fprintln(os.Stderr, "loadtest: require_tls=true but target URL is not wss")
			return 2
		}
		if useTLS && (wsCfg.TLSCertFile == "" || wsCfg.TLSKeyFile == "") && cfg.clientCAFile == "" {
			fmt.Fprintln(os.Stderr, "loadtest: wss target requires -cert and -key (or tls_cert_file/tls_key_file in config) or -client-ca for RootCAs")
			return 2
		}
	} else {
		useTLS = wsCfg.TLSCertFile != "" && wsCfg.TLSKeyFile != ""
		if wsCfg.RequireTLS && !useTLS {
			fmt.Fprintln(os.Stderr, "loadtest: require_tls=true but no cert/key configured")
			return 2
		}
		if cfg.listen != "" {
			wsCfg.Addr = cfg.listen
		}
		targetAddr, connURL, err = dialTarget(wsCfg.Addr, useTLS)
		if err != nil {
			fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
			return 2
		}
		authMode = "ws"
		if useTLS {
			authMode = "wss"
		}
	}
	if !useTLS {
		switch {
		case cfg.serverName != "":
			fmt.Fprintln(os.Stderr, "loadtest: -server-name requires a wss/TLS target")
			return 2
		case cfg.clientCertFile != "" || cfg.clientKeyFile != "":
			fmt.Fprintln(os.Stderr, "loadtest: -client-cert/-client-key require a wss/TLS target")
			return 2
		case cfg.clientCAFile != "":
			fmt.Fprintln(os.Stderr, "loadtest: -client-ca requires a wss/TLS target")
			return 2
		}
	}
	var serverTLSConf *tls.Config
	if cfg.mtls {
		serverTLSConf, err = buildServerMTLSConfig(wsCfg.TLSCertFile, wsCfg.TLSKeyFile, cfg.clientCAFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
			return 1
		}
	}
	tlsConf, err := buildClientTLSConfigWithFlags(wsCfg, useTLS, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
		return 1
	}
	stopProfile, err := startCPUProfile(cfg.cpuProfile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: %v\n", err)
		return 1
	}
	defer stopProfile()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if cfg.role == "client" {
		e := setupClientEnv(ctx, wsCfg, connURL, useTLS, tlsConf, cfg.sourceIPs, logger)
		e.dialRate = cfg.dialRate
		e.applySlowConsumerConfig(cfg)
		e.applyPayloadConfig(cfg)
		if cfg.mode == "load" {
			return runLoad(ctx, cfg, e, targetAddr, authMode)
		}
		return runRamp(ctx, cfg, e, targetAddr, authMode)
	}
	e, err := setupEnvWithServerTLS(ctx, wsCfg, connURL, useTLS, tlsConf, serverTLSConf, cfg.sourceIPs, logger, cfg.role)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: setup server: %v\n", err)
		return 1
	}
	e.dialRate = cfg.dialRate
	e.applySlowConsumerConfig(cfg)
	e.applyPayloadConfig(cfg)
	if cfg.role == "server" {
		return runServer(ctx, cfg, e, targetAddr, authMode)
	}
	if cfg.mode == "load" {
		return runLoad(ctx, cfg, e, targetAddr, authMode)
	}
	return runRamp(ctx, cfg, e, targetAddr, authMode)
}

// runLoad 执行压测负载并输出结果。
func runLoad(ctx context.Context, cfg *config, e *env, addr, authMode string) int {
	r := &reporter{out: cfg.outPath}
	goroutinesBefore := runtime.NumGoroutine()
	memBefore := readMem()
	tracker := &resourceTracker{}
	tracker.reset()
	tracker.start()

	dialStart := time.Now()
	startID := e.ctr.nextClientID.Add(int64(cfg.clients)) - int64(cfg.clients)
	clients, dialErrs := e.dialMany(startID, cfg.clients, cfg.rampWorkers, nil)
	e.connected.Store(int64(len(clients)))
	authTimeout := 20 * time.Second
	if e.cfg.AuthTimeoutSeconds > 10 {
		authTimeout = time.Duration(e.cfg.AuthTimeoutSeconds+10) * time.Second
	}
	authTimedOut := e.waitAuth(len(clients), authTimeout)
	authDuration := time.Since(dialStart)
	authOK := e.authOKCount()
	authErrs := e.ctr.serverAuthErr.Load()

	e.pauseSlowConsumers()
	e.resetTraffic()
	trafficStart := time.Now()
	cpuStartTicks, cpuOK := readCPUTicks()
	cpuStart := time.Now()
	echoStop := make(chan struct{})
	var echoWG sync.WaitGroup
	if len(clients) > 0 {
		interval := time.Duration(float64(time.Second) * float64(len(clients)) / float64(cfg.rate))
		if interval < time.Microsecond {
			interval = time.Microsecond
		}
		for i, c := range clients {
			phase := time.Duration(0)
			if cfg.staggerEcho {
				phase = echoPhase(i, len(clients), interval)
			}
			echoWG.Add(1)
			go e.echoLoop(c, int64(i+1), interval, phase, cfg.staggerEcho, echoStop, &echoWG)
		}
	}
	bcastStop := make(chan struct{})
	var bcastWG sync.WaitGroup
	if e.srv != nil {
		bcastWG.Add(1)
		go e.broadcastLoop(bcastStop, &bcastWG, cfg.broadcastInterval)
	}
	timer := time.NewTimer(cfg.duration)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	loadDuration := time.Since(trafficStart)
	if e.role == "client" {
		e.ctr.freezeBroadcastCutoff()
	}
	if e.srv != nil {
		close(bcastStop)
		bcastWG.Wait()
	}
	close(echoStop)
	echoWG.Wait()
	if e.role == "client" && len(clients) > 0 {
		fast := uint64(e.fastConnectedCount(len(clients)))
		if rounds := e.ctr.broadcastRounds(); rounds > 0 && fast > 0 {
			e.waitBroadcastDrain(fast, 5*time.Second)
		}
	}
	time.Sleep(50 * time.Millisecond) // 等待在途回显/广播写出
	cpu := cpuCores(cpuStartTicks, cpuOK, cpuStart)
	snap := e.ctr.snapshotTraffic()
	e.finalizeTrafficSnapshot(&snap, len(clients), loadDuration, cfg.broadcastInterval)
	echoP50, echoP95, echoP99 := e.lat.percentiles()
	bcastP50, bcastP95, bcastP99 := e.bcastLat.percentiles()
	serverBcast := e.serverBroadcastSummary()
	gorPeak, heapPeakKB, rssPeakKB := tracker.snapshot()
	tracker.shutdown()

	slowClients := e.slowClientCount(len(clients))
	fastClients := len(clients) - slowClients
	cohorts := buildCohortsSummary(e.slowMode, e.slowRatio, snap, fastClients, slowClients)
	e.releaseSlowConsumers()
	closeDur := closeClients(clients, cfg.rampWorkers)
	var (
		stopDur time.Duration
		stopErr error
	)
	if e.srv != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		stopStart := time.Now()
		stopErr = stopServerFn(e.srv, stopCtx)
		stopDur = time.Since(stopStart)
		cancel()
	}
	runtime.GC()
	goroutinesAfter := runtime.NumGoroutine()
	memAfter := readMem()
	totalAllocKB := uint64(0)
	if memAfter.totalAlloc >= memBefore.totalAlloc {
		totalAllocKB = (memAfter.totalAlloc - memBefore.totalAlloc) / 1024
	}
	gcDelta := uint32(0)
	if memAfter.numGC >= memBefore.numGC {
		gcDelta = memAfter.numGC - memBefore.numGC
	}
	recv := snap.echoRecv + snap.bcastRecv
	expected := snap.echoSent + snap.bcastExpected
	complete := pct(recv, expected)
	secs := math.Max(loadDuration.Seconds(), 0.001)
	var (
		stats       selectedStats
		serverStats *selectedStats
	)
	if e.srv != nil {
		stats = selectStats(e.srv.Stats())
		st := stats
		serverStats = &st
	}
	loadDurMS := loadDuration.Milliseconds()
	summary := &loadSummary{
		Role:               cfg.role,
		Profile:            cfg.profile,
		Config:             cfg.configPath,
		Addr:               addr,
		Clients:            cfg.clients,
		Duration:           cfg.duration.String(),
		AuthMode:           authMode,
		Connected:          len(clients),
		AuthOK:             authOK,
		ConnectErrors:      dialErrs,
		AuthErrors:         authErrs,
		AuthDurationMS:     authDuration.Milliseconds(),
		RateTarget:         cfg.rate,
		Sent:               snap.echoSent,
		SendErrors:         snap.sendErrors,
		Recv:               recv,
		ExpectedRecv:       expected,
		CompletenessPct:    complete,
		RecvBytes:          snap.recvBytes,
		BroadcastErrors:    snap.bcastErrors,
		RecvErrors:         snap.parseErrors,
		LoadDurationMS:     loadDurMS,
		SendMsgPerSec:      float64(snap.echoSent) / secs,
		DeliveredMsgPerSec: float64(recv) / secs,
		EchoSent:           snap.echoSent,
		EchoRecv:           snap.echoRecv,
		EchoP50US:          echoP50,
		EchoP95US:          echoP95,
		EchoP99US:          echoP99,
		BroadcastRecv:      snap.bcastRecv,
		BroadcastP50US:     bcastP50,
		BroadcastP95US:     bcastP95,
		BroadcastP99US:     bcastP99,
		BroadcastAttempts:  snap.bcastAttempts,
		BroadcastSubmitted: snap.bcastSubmitted,
		BroadcastExpected:  snap.bcastExpected,
		CloseMS:            closeDur.Milliseconds(),
		ServerStopMS:       stopDur.Milliseconds(),
		StopErr:            fmt.Sprint(stopErr),
		CallbackErrors:     e.ctr.callbackErrors.Load(),
		ServerEchoErrors:   e.ctr.serverEchoErr.Load(),
		ServerBcastCalls:   serverBcast.calls,
		ServerBcastP50US:   serverBcast.p50US,
		ServerBcastP95US:   serverBcast.p95US,
		ServerBcastP99US:   serverBcast.p99US,
		ServerBcastMaxUS:   serverBcast.maxUS,
		Resources: resourceSummary{
			GoroutinesBefore: goroutinesBefore,
			GoroutinesPeak:   int(gorPeak),
			GoroutinesAfter:  goroutinesAfter,
			HeapBeforeKB:     memBefore.heapKB,
			HeapPeakKB:       heapPeakKB,
			HeapAfterKB:      memAfter.heapKB,
			RSSKB:            readRSSKB(),
			RSSPeakKB:        rssPeakKB,
			FDs:              readFDs(),
			CPUCores:         cpu,
			TotalAllocKB:     totalAllocKB,
			NumGC:            gcDelta,
		},
		ServerStats: serverStats,
		Cohorts:     cohorts,
	}
	r.add(fmt.Sprintf("RESULT role=%s profile=%s config=%s addr=%s clients=%d duration=%s auth_mode=%s", cfg.role, cfg.profile, cfg.configPath, addr, cfg.clients, cfg.duration, authMode))
	r.add(fmt.Sprintf("AUTH connected=%d auth_ok=%d connect_errors=%d auth_errors=%d auth_duration_ms=%d", len(clients), authOK, dialErrs, authErrs, authDuration.Milliseconds()))
	r.add(fmt.Sprintf("LOAD rate_target=%d sent=%d send_errors=%d recv=%d expected_recv=%d completeness_pct=%.2f recv_bytes=%d broadcast_errors=%d recv_errors=%d load_duration_ms=%d send_msg_per_sec=%.0f delivered_msg_per_sec=%.0f", cfg.rate, snap.echoSent, snap.sendErrors, recv, expected, complete, snap.recvBytes, snap.bcastErrors, snap.parseErrors, loadDurMS, summary.SendMsgPerSec, summary.DeliveredMsgPerSec))
	r.add(fmt.Sprintf("LATENCY echo_p50_us=%d echo_p95_us=%d echo_p99_us=%d broadcast_p50_us=%d broadcast_p95_us=%d broadcast_p99_us=%d server_bcast_calls=%d server_bcast_p50_us=%d server_bcast_p95_us=%d server_bcast_p99_us=%d server_bcast_max_us=%d", echoP50, echoP95, echoP99, bcastP50, bcastP95, bcastP99, serverBcast.calls, serverBcast.p50US, serverBcast.p95US, serverBcast.p99US, serverBcast.maxUS))
	r.add(fmt.Sprintf("RESOURCES goroutines_before=%d goroutines_peak=%d goroutines_after=%d heap_before_kb=%d heap_peak_kb=%d heap_after_kb=%d rss_kb=%d rss_peak_kb=%d fds=%d cpu_cores=%.2f total_alloc_kb=%d num_gc=%d", goroutinesBefore, gorPeak, goroutinesAfter, memBefore.heapKB, heapPeakKB, memAfter.heapKB, summary.Resources.RSSKB, rssPeakKB, summary.Resources.FDs, cpu, totalAllocKB, gcDelta))
	r.add(fmt.Sprintf("STOP close_ms=%d server_stop_ms=%d stop_err=%v", closeDur.Milliseconds(), stopDur.Milliseconds(), stopErr))
	if cohorts != nil {
		r.add(fmt.Sprintf("COHORT role=%s profile=%s slow_mode=%s slow_ratio=%.4f fast_clients=%d slow_clients=%d fast_echo_sent=%d fast_echo_recv=%d fast_bcast_recv=%d slow_echo_sent=%d slow_echo_recv=%d slow_bcast_recv=%d slow_send_errors=%d", cfg.role, cfg.profile, cohorts.Mode, cohorts.Ratio, cohorts.Fast.Clients, cohorts.Slow.Clients, cohorts.Fast.EchoSent, cohorts.Fast.EchoRecv, cohorts.Fast.BcastRecv, cohorts.Slow.EchoSent, cohorts.Slow.EchoRecv, cohorts.Slow.BcastRecv, cohorts.Slow.SendErrors))
	}
	if serverStats != nil {
		r.add("# ServerStats selected:")
		r.lines = append(r.lines, stats.lines()...)
	}
	if err := r.flush(); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write output: %v\n", err)
		return 1
	}
	if err := writeJSONReport(cfg.outPath, jsonReport{Mode: cfg.mode, Role: cfg.role, Profile: cfg.profile, Config: cfg.configPath, Addr: addr, AuthMode: authMode, Load: summary}); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write json: %v\n", err)
		return 1
	}
	broadcastMissing := fastClients > 0 && snap.bcastExpected == 0
	if dialErrs > 0 || authTimedOut || authOK < uint64(len(clients)) || snap.sendErrors > 0 ||
		snap.bcastErrors > 0 || broadcastMissing || complete < 95 || stopErr != nil {
		return 1
	}
	return 0
}

// evaluateStageStatus 评估阶段是否满足通过阈值。
func evaluateStageStatus(cfg *config, authIncomplete, settleOK bool, newCount, dialErrs int, snap trafficSnapshot, fastClients int, echoComplete, bcastComplete float64, rssPeakKB, gorPeak uint64) (string, string) {
	if authIncomplete {
		return "aborted", "connect_or_auth"
	}
	if !settleOK {
		return "fail", "broadcast_settle_timeout"
	}
	if newCount > 0 && dialErrs*100 > newCount {
		return "fail", "ramp_errors"
	}
	if snap.echoSent > 0 && snap.sendErrors*100 > snap.echoSent*5 {
		return "fail", "echo_errors"
	}
	if snap.echoSent > 0 && echoComplete < 95 {
		return "fail", "echo_completeness"
	}
	if snap.bcastExpected > 0 && bcastComplete < 95 {
		return "fail", "broadcast_completeness"
	}
	if fastClients > 0 && snap.bcastExpected == 0 {
		return "fail", "broadcast_missing"
	}
	if snap.bcastErrors > 0 && cfg.slowConsumerMode == "none" {
		return "fail", "broadcast_errors"
	}
	if rssPeakKB > 12*1024*1024 {
		return "aborted", "rss_limit"
	}
	if gorPeak > uint64(cfg.maxGoroutines) {
		return "aborted", "goroutine_limit"
	}
	return "pass", ""
}

// runRamp 执行递增/分阶段压测。
func runRamp(ctx context.Context, cfg *config, e *env, addr, authMode string) int {
	r := &reporter{out: cfg.outPath}
	goroutinesBase := runtime.NumGoroutine()
	tracker := &resourceTracker{}
	var allClients []*connect.ClientConnect
	totalDialErrors := 0
	var stages []stageSummary
	stopReason := ""
	failed := false

	r.add(fmt.Sprintf("RAMP_START role=%s profile=%s config=%s addr=%s scheme=%s stages=%s hold=%s echo_interval=%s broadcast_interval=%s %s", cfg.role, cfg.profile, cfg.configPath, addr, authMode, cfg.stagesRaw, cfg.hold, cfg.sendInterval, cfg.broadcastInterval, writePoolConfigFields(e.cfg)))
	r.add(fmt.Sprintf("CONFIG max_connections=%d heartbeat_scan_mode=%s heartbeat_time_seconds=%d async_broadcast=%t shared_single_charge=%t server_clients_shards=%d callback_control=%t require_tls=%t %s", e.cfg.MaxConnections, e.cfg.HeartbeatScanMode, e.cfg.HeartbeatTimeSeconds, e.cfg.SpaceBroadcastAsyncEnabled, e.cfg.SharedPayloadSingleCharge, e.cfg.ServerClientsShards, e.cfg.CallbackControlEnabled, e.cfg.RequireTLS, writePoolConfigFields(e.cfg)))

	e.pauseSlowConsumers()
	tracker.start()
	for _, target := range cfg.stages {
		stageStart := time.Now()
		tracker.reset()
		baseMem := readMem()
		baseAuthErr := e.ctr.serverAuthErr.Load()
		newCount := target - len(allClients)
		if newCount < 0 {
			newCount = 0
		}
		startID := e.ctr.nextClientID.Add(int64(newCount)) - int64(newCount)
		var dialErrs int
		allClients, dialErrs = e.dialMany(startID, newCount, cfg.rampWorkers, allClients)
		rampMS := time.Since(stageStart).Milliseconds()
		e.connected.Store(int64(len(allClients)))
		totalDialErrors += dialErrs
		authTimeout := 20 * time.Second
		if e.cfg.AuthTimeoutSeconds > 10 {
			authTimeout = time.Duration(e.cfg.AuthTimeoutSeconds+10) * time.Second
		}
		authTimedOut := e.waitAuth(len(allClients), authTimeout)
		authMS := time.Since(stageStart).Milliseconds()
		authOK := e.authOKCount()
		authErrs := e.ctr.serverAuthErr.Load() - baseAuthErr
		authIncomplete := authTimedOut || authOK < uint64(len(allClients))

		var snap trafficSnapshot
		var echoP50, echoP95, echoP99 int64
		var bcastP50, bcastP95, bcastP99 int64
		var serverBcast latencySummary
		holdMS := int64(0)
		var cpu float64
		settleOK := true
		if !authIncomplete {
			if e.role == "client" {
				fast := e.fastConnectedCount(len(allClients))
				if fast > 0 {
					var settleBase uint64
					settleBase, settleOK = e.waitBroadcastSettle(fast, cfg.broadcastSettleTimeout)
					if settleOK {
						e.resetTrafficAfterBroadcastSettle(settleBase)
					}
				} else {
					e.resetTraffic()
				}
			} else {
				e.resetTraffic()
			}
		}
		if !authIncomplete && settleOK {
			// 每档重新启动全部在线客户端的 echo loop，hold 结束即停止发送并等待在途回显，
			// 避免跨档计时器相位与跨进程尾延迟污染本档完整性统计。
			stageEchoStop := make(chan struct{})
			var stageEchoWG sync.WaitGroup
			for i := 0; i < len(allClients); i++ {
				c := allClients[i]
				id := int64(i + 1)
				phase := time.Duration(0)
				if cfg.staggerEcho {
					phase = echoPhase(i, len(allClients), cfg.sendInterval)
				}
				stageEchoWG.Add(1)
				go e.echoLoop(c, id, cfg.sendInterval, phase, cfg.staggerEcho, stageEchoStop, &stageEchoWG)
			}
			cpuStartTicks, cpuOK := readCPUTicks()
			cpuStart := time.Now()
			holdStart := time.Now()
			bcastStop := make(chan struct{})
			var bcastWG sync.WaitGroup
			if e.srv != nil {
				bcastWG.Add(1)
				go e.broadcastLoop(bcastStop, &bcastWG, cfg.broadcastInterval)
			}
			holdTimer := time.NewTimer(cfg.hold)
			select {
			case <-holdTimer.C:
			case <-ctx.Done():
			}
			holdTimer.Stop()
			holdElapsed := time.Since(holdStart)
			holdMS = holdElapsed.Milliseconds()
			if e.srv != nil {
				close(bcastStop)
				bcastWG.Wait()
			}
			// 计时窗口结束：独立进程模式下冻结广播序号窗口，避免 hold 之后的新广播混入。
			if e.role == "client" {
				e.ctr.freezeBroadcastCutoff()
			}
			// 停止本档 echo 发送后等待全部在途回显完成（跨进程/高连接尾延迟可达百 ms）。
			close(stageEchoStop)
			stageEchoWG.Wait()
			sentAtHoldEnd := e.ctr.echoSent.Load()
			if sentAtHoldEnd > 0 {
				drainDeadline := time.Now().Add(5 * time.Second)
				for e.ctr.echoRecv.Load() < sentAtHoldEnd && time.Now().Before(drainDeadline) {
					time.Sleep(5 * time.Millisecond)
				}
			}
			// 与回显对称：等待 hold 结束前已发出但仍在途的广播写入完成，避免尾延迟截断误判丢包。
			if e.role == "client" && len(allClients) > 0 {
				fast := uint64(e.fastConnectedCount(len(allClients)))
				if rounds := e.ctr.broadcastRounds(); rounds > 0 && fast > 0 {
					e.waitBroadcastDrain(fast, 5*time.Second)
				}
			}
			time.Sleep(50 * time.Millisecond)
			cpu = cpuCores(cpuStartTicks, cpuOK, cpuStart)
			snap = e.ctr.snapshotTraffic()
			e.finalizeTrafficSnapshot(&snap, len(allClients), holdElapsed, cfg.broadcastInterval)
			echoP50, echoP95, echoP99 = e.lat.percentiles()
			bcastP50, bcastP95, bcastP99 = e.bcastLat.percentiles()
			serverBcast = e.serverBroadcastSummary()
		} else {
			snap = trafficSnapshot{}
		}
		gorPeak, heapPeakKB, rssPeakKB := tracker.snapshot()
		memNow := readMem()
		gcDelta := uint32(0)
		if memNow.numGC >= baseMem.numGC {
			gcDelta = memNow.numGC - baseMem.numGC
		}
		var (
			stats       selectedStats
			serverStats *selectedStats
		)
		if e.srv != nil {
			stats = selectStats(e.srv.Stats())
			st := stats
			serverStats = &st
		}
		echoComplete := pct(snap.echoRecv, snap.echoSent)
		bcastComplete := pct(snap.bcastRecv, snap.bcastExpected)
		slowClients := e.slowClientCount(len(allClients))
		fastClients := len(allClients) - slowClients
		cohorts := buildCohortsSummary(e.slowMode, e.slowRatio, snap, fastClients, slowClients)
		status, reason := evaluateStageStatus(cfg, authIncomplete, settleOK, newCount, dialErrs, snap, fastClients, echoComplete, bcastComplete, rssPeakKB, gorPeak)
		ss := stageSummary{
			Role:             cfg.role,
			Profile:          cfg.profile,
			Target:           target,
			Connected:        len(allClients),
			RampErrors:       dialErrs,
			AuthOK:           authOK,
			AuthErrors:       authErrs,
			RampMS:           rampMS,
			AuthMS:           authMS,
			HoldMS:           holdMS,
			Status:           status,
			Reason:           reason,
			EchoSent:         snap.echoSent,
			EchoRecv:         snap.echoRecv,
			EchoCompletePct:  echoComplete,
			EchoErrs:         snap.sendErrors,
			ParseErrs:        snap.parseErrors,
			EchoP50US:        echoP50,
			EchoP95US:        echoP95,
			EchoP99US:        echoP99,
			BcastP50US:       bcastP50,
			BcastP95US:       bcastP95,
			BcastP99US:       bcastP99,
			BcastAttempts:    snap.bcastAttempts,
			BcastSubmitted:   snap.bcastSubmitted,
			BcastErrors:      snap.bcastErrors,
			BcastRecv:        snap.bcastRecv,
			BcastExpected:    snap.bcastExpected,
			BcastCompletePct: bcastComplete,
			ServerBcastCalls: serverBcast.calls,
			ServerBcastP50US: serverBcast.p50US,
			ServerBcastP95US: serverBcast.p95US,
			ServerBcastP99US: serverBcast.p99US,
			ServerBcastMaxUS: serverBcast.maxUS,
			Resources: resourceSummary{
				GoroutinesPeak:  int(gorPeak),
				GoroutinesAfter: runtime.NumGoroutine(),
				HeapPeakKB:      heapPeakKB,
				HeapAfterKB:     memNow.heapKB,
				RSSKB:           readRSSKB(),
				RSSPeakKB:       rssPeakKB,
				FDs:             readFDs(),
				CPUCores:        cpu,
				GCDelta:         gcDelta,
			},
			ServerStats: serverStats,
			Cohorts:     cohorts,
		}
		stages = append(stages, ss)
		r.add(fmt.Sprintf("STAGE role=%s profile=%s target=%d connected=%d ramp_errors=%d auth_ok=%d auth_errors=%d ramp_ms=%d auth_ms=%d hold_ms=%d status=%s reason=%s", cfg.role, cfg.profile, target, len(allClients), dialErrs, authOK, authErrs, rampMS, authMS, holdMS, status, reason))
		r.add(fmt.Sprintf("STAGE_LOAD role=%s profile=%s target=%d connected=%d echo_sent=%d echo_recv=%d echo_complete_pct=%.2f echo_errs=%d parse_errs=%d echo_p50_us=%d echo_p95_us=%d echo_p99_us=%d bcast_p50_us=%d bcast_p95_us=%d bcast_p99_us=%d bcast_attempts=%d bcast_submitted=%d bcast_errors=%d bcast_recv=%d bcast_expected=%d bcast_complete_pct=%.2f server_bcast_calls=%d server_bcast_p50_us=%d server_bcast_p95_us=%d server_bcast_p99_us=%d server_bcast_max_us=%d", cfg.role, cfg.profile, target, len(allClients), snap.echoSent, snap.echoRecv, echoComplete, snap.sendErrors, snap.parseErrors, echoP50, echoP95, echoP99, bcastP50, bcastP95, bcastP99, snap.bcastAttempts, snap.bcastSubmitted, snap.bcastErrors, snap.bcastRecv, snap.bcastExpected, bcastComplete, serverBcast.calls, serverBcast.p50US, serverBcast.p95US, serverBcast.p99US, serverBcast.maxUS))
		if cohorts != nil {
			r.add(fmt.Sprintf("STAGE_COHORT role=%s profile=%s target=%d slow_mode=%s slow_ratio=%.4f fast_clients=%d slow_clients=%d fast_echo_sent=%d fast_echo_recv=%d fast_bcast_recv=%d slow_echo_sent=%d slow_echo_recv=%d slow_bcast_recv=%d slow_send_errors=%d", cfg.role, cfg.profile, target, cohorts.Mode, cohorts.Ratio, cohorts.Fast.Clients, cohorts.Slow.Clients, cohorts.Fast.EchoSent, cohorts.Fast.EchoRecv, cohorts.Fast.BcastRecv, cohorts.Slow.EchoSent, cohorts.Slow.EchoRecv, cohorts.Slow.BcastRecv, cohorts.Slow.SendErrors))
		}
		stageRes := fmt.Sprintf("STAGE_RES role=%s profile=%s target=%d connected=%d goroutines_after=%d goroutines_peak=%d heap_after_kb=%d heap_peak_kb=%d rss_kb=%d rss_peak_kb=%d fds=%d cpu_cores=%.2f gc_delta=%d", cfg.role, cfg.profile, target, len(allClients), runtime.NumGoroutine(), gorPeak, memNow.heapKB, heapPeakKB, readRSSKB(), rssPeakKB, readFDs(), cpu, gcDelta)
		if e.srv != nil {
			stageRes += fmt.Sprintf(" server_clients=%d server_spaces=%d global_queued_bytes=%d budget_anomalies=%d force_settled=%d space_bcast_queue_full=%d space_bcast_completed=%d space_bcast_failed=%d heartbeat_scans=%d heartbeat_index_tracked=%d heartbeat_shadow_checks=%d heartbeat_shadow_mismatches=%d stop_notify_dropped=%d space_shadow_mismatches=%d", stats.Clients, stats.Spaces, stats.GlobalQueuedBytes, stats.BudgetAnomalies, stats.ForceSettledEntries, stats.SpaceBroadcastQueueFull, stats.SpaceBroadcastCompleted, stats.SpaceBroadcastFailed, stats.HeartbeatScans, stats.HeartbeatIndexTracked, stats.HeartbeatShadowChecks, stats.HeartbeatShadowMismatches, stats.StopNotifyDropped, stats.SpaceManagerShadowMismatches)
		}
		r.add(stageRes)
		if reason != "" {
			r.add(fmt.Sprintf("STAGE_REASON role=%s profile=%s target=%d reason=%s", cfg.role, cfg.profile, target, reason))
		}
		if status != "pass" {
			stopReason = reason
			failed = true
			break
		}
	}
	tracker.shutdown()

	e.releaseSlowConsumers()
	closeDur := closeClients(allClients, cfg.rampWorkers)
	var (
		stopDur time.Duration
		stopErr error
	)
	if e.srv != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		stopStart := time.Now()
		stopErr = stopServerFn(e.srv, stopCtx)
		stopDur = time.Since(stopStart)
		cancel()
	}
	runtime.GC()
	memAfter := readMem()
	stats := selectedStats{}
	if e.srv != nil {
		stats = selectStats(e.srv.Stats())
	}
	final := &finalSummary{
		Role:            cfg.role,
		Profile:         cfg.profile,
		ClientsTotal:    len(allClients),
		ConnectErrors:   totalDialErrors,
		AuthSendErrors:  e.ctr.authSendErrors.Load(),
		CallbackErrors:  e.ctr.callbackErrors.Load(),
		CloseMS:         closeDur.Milliseconds(),
		StopMS:          stopDur.Milliseconds(),
		StopErr:         fmt.Sprint(stopErr),
		GoroutinesBase:  goroutinesBase,
		GoroutinesAfter: runtime.NumGoroutine(),
		HeapAfterKB:     memAfter.heapKB,
		RSSKB:           readRSSKB(),
		FDs:             readFDs(),
		StopReason:      stopReason,
		ServerClients:   stats.Clients,
		ServerSpaces:    stats.Spaces,
	}
	finalLine := fmt.Sprintf("FINAL role=%s profile=%s clients_total=%d connect_errors=%d auth_send_errors=%d callback_errors=%d close_ms=%d stop_ms=%d stop_err=%v goroutines_base=%d goroutines_after=%d heap_after_kb=%d rss_kb=%d fds=%d stop_reason=%q", cfg.role, cfg.profile, len(allClients), totalDialErrors, e.ctr.authSendErrors.Load(), e.ctr.callbackErrors.Load(), closeDur.Milliseconds(), stopDur.Milliseconds(), stopErr, goroutinesBase, final.GoroutinesAfter, memAfter.heapKB, final.RSSKB, final.FDs, stopReason)
	if e.srv != nil {
		finalLine += fmt.Sprintf(" server_clients=%d server_spaces=%d", stats.Clients, stats.Spaces)
	}
	r.add(finalLine)
	if err := r.flush(); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write output: %v\n", err)
		return 1
	}
	if err := writeJSONReport(cfg.outPath, jsonReport{Mode: cfg.mode, Role: cfg.role, Profile: cfg.profile, Config: cfg.configPath, Addr: addr, AuthMode: authMode, Stages: stages, Final: final}); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write json: %v\n", err)
		return 1
	}
	if failed || stopErr != nil {
		return 1
	}
	return 0
}

// collectServerSnapshot 采集服务端指标快照。
func collectServerSnapshot(e *env, start time.Time, cpuStartTicks uint64, cpuOK bool) serverSnapshot {
	mem := readMem()
	bcast := e.serverBroadcastSummary()
	stats := selectStats(e.srv.Stats())
	return serverSnapshot{
		UptimeMS: time.Since(start).Milliseconds(),
		Runtime: runtimeSample{
			Goroutines: runtime.NumGoroutine(),
			HeapKB:     mem.heapKB,
			RSSKB:      readRSSKB(),
			FDs:        readFDs(),
			CPUCores:   cpuCores(cpuStartTicks, cpuOK, start),
		},
		ServerStats:                  stats,
		AuthOK:                       e.ctr.serverAuthOK.Load(),
		AuthErrors:                   e.ctr.serverAuthErr.Load(),
		ServerEchoErrors:             e.ctr.serverEchoErr.Load(),
		CallbackErrors:               e.ctr.callbackErrors.Load(),
		BroadcastAttempts:            e.ctr.bcastAttempts.Load(),
		BroadcastSubmitted:           e.ctr.bcastSubmitted.Load(),
		BroadcastErrors:              e.ctr.bcastErrors.Load(),
		BroadcastExpected:            e.ctr.bcastExpected.Load(),
		ServerBcastCalls:             bcast.calls,
		ServerBcastP50US:             bcast.p50US,
		ServerBcastP95US:             bcast.p95US,
		ServerBcastP99US:             bcast.p99US,
		ServerBcastMaxUS:             bcast.maxUS,
		ServerWriterWrites:           stats.WriterPoolWrites,
		ServerWriterWriteNanos:       stats.WriterPoolWriteNanos,
		ServerWriterWriteMaxNanos:    stats.WriterPoolWriteMaxNanos,
		ServerWriterWriteP50Nanos:    stats.WriterPoolWriteP50Nanos,
		ServerWriterWriteP95Nanos:    stats.WriterPoolWriteP95Nanos,
		ServerWriterWriteP99Nanos:    stats.WriterPoolWriteP99Nanos,
		ServerWriterWaitNanos:        stats.WriterPoolWaitNanos,
		ServerWriterWaitMaxNanos:     stats.WriterPoolWaitMaxNanos,
		ServerWriterWaitP50Nanos:     stats.WriterPoolWaitP50Nanos,
		ServerWriterWaitP95Nanos:     stats.WriterPoolWaitP95Nanos,
		ServerWriterWaitP99Nanos:     stats.WriterPoolWaitP99Nanos,
		ServerWriterWriteErrors:      stats.WriterPoolWriteErrors,
		ServerWriterWriteCloseErrors: stats.WriterPoolWriteCloseErrors,
		ServerWriterWriteTimeouts:    stats.WriterPoolWriteTimeouts,
		ServerWriterOverflowWorkers:  stats.WriterPoolOverflowWorkers,
		ServerWriterPendingClients:   stats.WriterPoolPendingClients,
	}
}

// runServer 运行压测服务端角色。
func runServer(ctx context.Context, cfg *config, e *env, addr, authMode string) int {
	r := &reporter{out: cfg.outPath}
	goroutinesBefore := runtime.NumGoroutine()
	memBefore := readMem()
	tracker := &resourceTracker{}
	tracker.reset()
	tracker.start()
	start := time.Now()
	startTicks, startOK := readCPUTicks()

	r.addLive(fmt.Sprintf("SERVER_START role=server profile=%s config=%s addr=%s auth_mode=%s broadcast_interval=%s stats_interval=%s", cfg.profile, cfg.configPath, addr, authMode, cfg.broadcastInterval, cfg.statsInterval))
	r.addLive(fmt.Sprintf("SERVER_CONFIG role=server max_connections=%d heartbeat_scan_mode=%s heartbeat_time_seconds=%d async_broadcast=%t shared_single_charge=%t server_clients_shards=%d callback_control=%t require_tls=%t %s", e.cfg.MaxConnections, e.cfg.HeartbeatScanMode, e.cfg.HeartbeatTimeSeconds, e.cfg.SpaceBroadcastAsyncEnabled, e.cfg.SharedPayloadSingleCharge, e.cfg.ServerClientsShards, e.cfg.CallbackControlEnabled, e.cfg.RequireTLS, writePoolConfigFields(e.cfg)))

	bcastStop := make(chan struct{})
	var bcastWG sync.WaitGroup
	bcastWG.Add(1)
	go e.broadcastLoop(bcastStop, &bcastWG, cfg.broadcastInterval)

	var tickCh <-chan time.Time
	if cfg.statsInterval > 0 {
		ticker := time.NewTicker(cfg.statsInterval)
		defer ticker.Stop()
		tickCh = ticker.C
	}
	var deadlineCh <-chan time.Time
	if cfg.serverDuration > 0 {
		deadlineTimer := time.NewTimer(cfg.serverDuration)
		defer deadlineTimer.Stop()
		deadlineCh = deadlineTimer.C
	}
	var snapshots []serverSnapshot
	stopReason := "signal"
loop:
	for {
		select {
		case <-ctx.Done():
			stopReason = "signal"
			break loop
		case <-deadlineCh:
			stopReason = "duration"
			break loop
		case <-tickCh:
			snap := collectServerSnapshot(e, start, startTicks, startOK)
			snapshots = append(snapshots, snap)
			r.addLive(snap.line())
		}
	}
	close(bcastStop)
	bcastWG.Wait()
	snapshots = append(snapshots, collectServerSnapshot(e, start, startTicks, startOK))

	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	stopStart := time.Now()
	stopErr := stopServerFn(e.srv, stopCtx)
	stopDur := time.Since(stopStart)
	cancel()
	tracker.shutdown()
	gorPeak, heapPeakKB, rssPeakKB := tracker.snapshot()
	runtime.GC()
	goroutinesAfter := runtime.NumGoroutine()
	memAfter := readMem()
	totalAllocKB := uint64(0)
	if memAfter.totalAlloc >= memBefore.totalAlloc {
		totalAllocKB = (memAfter.totalAlloc - memBefore.totalAlloc) / 1024
	}
	gcDelta := uint32(0)
	if memAfter.numGC >= memBefore.numGC {
		gcDelta = memAfter.numGC - memBefore.numGC
	}
	cpu := cpuCores(startTicks, startOK, start)
	stats := selectStats(e.srv.Stats())
	serverBcast := e.serverBroadcastSummary()
	resources := resourceSummary{
		GoroutinesBefore: goroutinesBefore,
		GoroutinesPeak:   int(gorPeak),
		GoroutinesAfter:  goroutinesAfter,
		HeapBeforeKB:     memBefore.heapKB,
		HeapPeakKB:       heapPeakKB,
		HeapAfterKB:      memAfter.heapKB,
		RSSKB:            readRSSKB(),
		RSSPeakKB:        rssPeakKB,
		FDs:              readFDs(),
		CPUCores:         cpu,
		GCDelta:          gcDelta,
		TotalAllocKB:     totalAllocKB,
		NumGC:            gcDelta,
	}
	summary := &serverSummary{
		Role:                         "server",
		Profile:                      cfg.profile,
		Config:                       cfg.configPath,
		Addr:                         addr,
		AuthMode:                     authMode,
		WriteModel:                   effectiveWriteModel(e.cfg),
		WritePoolWorkers:             e.cfg.WriterPoolWorkers,
		BroadcastInterval:            cfg.broadcastInterval.String(),
		StatsInterval:                cfg.statsInterval.String(),
		DurationMS:                   time.Since(start).Milliseconds(),
		StopReason:                   stopReason,
		AuthOK:                       e.ctr.serverAuthOK.Load(),
		AuthErrors:                   e.ctr.serverAuthErr.Load(),
		ServerEchoErrors:             e.ctr.serverEchoErr.Load(),
		CallbackErrors:               e.ctr.callbackErrors.Load(),
		BroadcastAttempts:            e.ctr.bcastAttempts.Load(),
		BroadcastSubmitted:           e.ctr.bcastSubmitted.Load(),
		BroadcastErrors:              e.ctr.bcastErrors.Load(),
		BroadcastExpected:            e.ctr.bcastExpected.Load(),
		ServerBcastCalls:             serverBcast.calls,
		ServerBcastP50US:             serverBcast.p50US,
		ServerBcastP95US:             serverBcast.p95US,
		ServerBcastP99US:             serverBcast.p99US,
		ServerBcastMaxUS:             serverBcast.maxUS,
		ServerWriterWrites:           stats.WriterPoolWrites,
		ServerWriterWriteNanos:       stats.WriterPoolWriteNanos,
		ServerWriterWriteMaxNanos:    stats.WriterPoolWriteMaxNanos,
		ServerWriterWriteP50Nanos:    stats.WriterPoolWriteP50Nanos,
		ServerWriterWriteP95Nanos:    stats.WriterPoolWriteP95Nanos,
		ServerWriterWriteP99Nanos:    stats.WriterPoolWriteP99Nanos,
		ServerWriterWaitNanos:        stats.WriterPoolWaitNanos,
		ServerWriterWaitMaxNanos:     stats.WriterPoolWaitMaxNanos,
		ServerWriterWaitP50Nanos:     stats.WriterPoolWaitP50Nanos,
		ServerWriterWaitP95Nanos:     stats.WriterPoolWaitP95Nanos,
		ServerWriterWaitP99Nanos:     stats.WriterPoolWaitP99Nanos,
		ServerWriterWriteErrors:      stats.WriterPoolWriteErrors,
		ServerWriterWriteCloseErrors: stats.WriterPoolWriteCloseErrors,
		ServerWriterWriteTimeouts:    stats.WriterPoolWriteTimeouts,
		ServerWriterOverflowWorkers:  stats.WriterPoolOverflowWorkers,
		ServerWriterPendingClients:   stats.WriterPoolPendingClients,
		StopMS:                       stopDur.Milliseconds(),
		StopErr:                      fmt.Sprint(stopErr),
		Resources:                    resources,
		ServerStats:                  stats,
		Snapshots:                    snapshots,
	}
	r.add(fmt.Sprintf("SERVER_FINAL role=server profile=%s config=%s addr=%s auth_mode=%s duration_ms=%d stop_reason=%s auth_ok=%d auth_errors=%d server_echo_errors=%d callback_errors=%d bcast_attempts=%d bcast_submitted=%d bcast_errors=%d bcast_expected=%d goroutines_before=%d goroutines_peak=%d goroutines_after=%d heap_before_kb=%d heap_peak_kb=%d heap_after_kb=%d rss_kb=%d rss_peak_kb=%d fds=%d cpu_cores=%.2f gc_delta=%d total_alloc_kb=%d stop_ms=%d stop_err=%v server_bcast_calls=%d server_bcast_p50_us=%d server_bcast_p95_us=%d server_bcast_p99_us=%d server_bcast_max_us=%d server_writer_writes=%d server_writer_write_nanos=%d server_writer_write_max_nanos=%d server_writer_write_p50_nanos=%d server_writer_write_p95_nanos=%d server_writer_write_p99_nanos=%d server_writer_wait_nanos=%d server_writer_wait_max_nanos=%d server_writer_wait_p50_nanos=%d server_writer_wait_p95_nanos=%d server_writer_wait_p99_nanos=%d server_writer_write_errors=%d server_writer_write_close_errors=%d server_writer_write_timeouts=%d server_writer_overflow_workers=%d server_writer_pending_clients=%d write_model=%s write_pool_workers=%d",
		cfg.profile, cfg.configPath, addr, authMode, summary.DurationMS, stopReason,
		summary.AuthOK, summary.AuthErrors, summary.ServerEchoErrors, summary.CallbackErrors,
		summary.BroadcastAttempts, summary.BroadcastSubmitted, summary.BroadcastErrors, summary.BroadcastExpected,
		goroutinesBefore, gorPeak, goroutinesAfter, memBefore.heapKB, heapPeakKB, memAfter.heapKB,
		resources.RSSKB, rssPeakKB, resources.FDs, cpu, gcDelta, totalAllocKB, stopDur.Milliseconds(), stopErr,
		summary.ServerBcastCalls, summary.ServerBcastP50US, summary.ServerBcastP95US, summary.ServerBcastP99US, summary.ServerBcastMaxUS,
		summary.ServerWriterWrites, summary.ServerWriterWriteNanos, summary.ServerWriterWriteMaxNanos,
		summary.ServerWriterWriteP50Nanos, summary.ServerWriterWriteP95Nanos, summary.ServerWriterWriteP99Nanos,
		summary.ServerWriterWaitNanos, summary.ServerWriterWaitMaxNanos,
		summary.ServerWriterWaitP50Nanos, summary.ServerWriterWaitP95Nanos, summary.ServerWriterWaitP99Nanos,
		summary.ServerWriterWriteErrors, summary.ServerWriterWriteCloseErrors, summary.ServerWriterWriteTimeouts,
		summary.ServerWriterOverflowWorkers, summary.ServerWriterPendingClients, summary.WriteModel, summary.WritePoolWorkers))
	r.add("# ServerStats selected:")
	r.lines = append(r.lines, stats.lines()...)
	if err := r.flush(); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write output: %v\n", err)
		return 1
	}
	if err := writeJSONReport(cfg.outPath, jsonReport{Mode: cfg.mode, Role: "server", Profile: cfg.profile, Config: cfg.configPath, Addr: addr, AuthMode: authMode, Server: summary}); err != nil {
		fmt.Fprintf(os.Stderr, "loadtest: write json: %v\n", err)
		return 1
	}
	if stopErr != nil {
		return 1
	}
	return 0
}
