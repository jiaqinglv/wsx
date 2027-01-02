// Package config 管理 WSConfig 的默认值、严格校验、TLS 证书缓存与 JSON 加载。
// 根包通过类型别名保留公开 WSConfig 与 LoadConfig API。
package config

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jiaqinglv/wsx/internal/apierror"
	"github.com/jiaqinglv/wsx/internal/protocol"
	"io"
	"math"
	"net/netip"
	"os"
	"strings"
	"time"
)

// ConfigErrorCodeProtocolVersion 为 protocol_version 非法取值对应的稳定错误码，
// 由 internal/apierror 统一维护并在此保留兼容别名。
const ConfigErrorCodeProtocolVersion = apierror.ConfigErrorCodeProtocolVersion

// ConfigErrorCodeUnauthControlFramePolicy 为 unauth_control_frame_policy 非法取值对应的稳定错误码。
const ConfigErrorCodeUnauthControlFramePolicy = apierror.ConfigErrorCodeUnauthControlFramePolicy

// ConfigErrorCodeClientErrorReportWait 为 client_error_report_wait_timeout_ms 非法取值的稳定错误码，
// 由 internal/apierror 统一维护并在此保留兼容别名。
const ConfigErrorCodeClientErrorReportWait = apierror.ConfigErrorCodeClientErrorReportWait

// ConfigErrorCodeClientErrorReportMode 为 client_error_report_mode 非法取值错误码
// （复用模式校验稳定码 apierror.ConfigErrorCodeStopNotifyMode）。
const ConfigErrorCodeClientErrorReportMode = apierror.ConfigErrorCodeStopNotifyMode

// 配置错误码稳定别名（space_manager_mode / log_sample_* / writer_pool_*）。
const (
	ConfigErrorCodeSpaceManagerMode          = apierror.ConfigErrorCodeSpaceManagerMode
	ConfigErrorCodeLogSampleFirst            = apierror.ConfigErrorCodeLogSampleFirst
	ConfigErrorCodeLogSampleThereafter       = apierror.ConfigErrorCodeLogSampleThereafter
	ConfigErrorCodeLogSamplePeriod           = apierror.ConfigErrorCodeLogSamplePeriod
	ConfigErrorCodeLogSampleMaxKeys          = apierror.ConfigErrorCodeLogSampleMaxKeys
	ConfigErrorCodeWriterPoolWorkers         = apierror.ConfigErrorCodeWriterPoolWorkers
	ConfigErrorCodeWriterPoolBatchSize       = apierror.ConfigErrorCodeWriterPoolBatchSize
	ConfigErrorCodeWriterPoolOverflowWorkers = apierror.ConfigErrorCodeWriterPoolOverflowWorkers
)

// 协议/帧大小配置共享边界（根包 WSConfig 与 connect ClientConfig 共用）。
const (
	// DefaultMaxMessageSize 是 max_message_size 为 0/未配置时的默认 4MB 整帧上限。
	DefaultMaxMessageSize = 4 * 1024 * 1024
	// MinMessageFrameSize 是最小合法整帧长度（v1 4 字节类型头）。
	MinMessageFrameSize = 4
	// MinV2MessageFrameSize 是 auto/v2 最小合法整帧长度（8 字节帧头）。
	MinV2MessageFrameSize = 8
)

// ProtocolConfigOptions 控制根包与 connect 共享协议配置校验的兼容边界。
type ProtocolConfigOptions struct {
	// AllowNonPositiveMaxMessageSize 为 true 时 <=0 按默认 4MB 处理（connect 客户端契约）；
	// false 时负数非法、0 表示后续 ApplyDefaults 填充默认值（根包服务端契约）。
	AllowNonPositiveMaxMessageSize bool
}

// ValidateProtocolConfig 校验协议版本与 max_message_size 边界，供根包与 connect 复用：
// 错误码稳定为 ConfigErrorCodeProtocolVersion / ConfigErrorCodeMaxMessageSize，
// 且均包装 ErrConfigInvalid；两端文案统一。
func ValidateProtocolConfig(protocolVersion string, maxMessageSize int64, opts ProtocolConfigOptions) error {
	if maxMessageSize < 0 {
		if !opts.AllowNonPositiveMaxMessageSize {
			return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxMessageSize,
				"max_message_size (max message size) must not be negative", apierror.ErrConfigInvalid)
		}
		maxMessageSize = DefaultMaxMessageSize
	} else if opts.AllowNonPositiveMaxMessageSize && maxMessageSize == 0 {
		maxMessageSize = DefaultMaxMessageSize
	}
	if maxMessageSize > 0 && maxMessageSize < MinMessageFrameSize {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxMessageSize,
			"max_message_size (max message size) must be at least 4 bytes (frame header)", apierror.ErrConfigInvalid)
	}
	if maxMessageSize > int64(protocol.MaxFrameSize) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxMessageSize,
			fmt.Sprintf("max_message_size (max message size) must not exceed %d bytes (codec frame limit)", protocol.MaxFrameSize), apierror.ErrConfigInvalid)
	}
	if protocolVersion != "" && protocolVersion != "v1" && protocolVersion != "v2" && protocolVersion != "auto" {
		// 空值在 ApplyDefaults 后归一化为 "auto"；仍接受未调用 ApplyDefaults 的空值以保持手动构造兼容。
		return apierror.NewError(apierror.ErrorCategoryConfig, ConfigErrorCodeProtocolVersion,
			`protocol_version must be one of "", "v1", "v2", "auto"`, apierror.ErrConfigInvalid)
	}
	if protocolVersion != "v1" && maxMessageSize > 0 && maxMessageSize < MinV2MessageFrameSize {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxMessageSize,
			"max_message_size (max message size) must be at least 8 bytes for protocol_version auto/v2 (frame header)", apierror.ErrConfigInvalid)
	}
	return nil
}

// 秒/毫秒配置转换为 time.Duration 前的上界，防止乘法溢出为负。
const (
	maxConfigDurationSeconds      = int64(math.MaxInt64 / int64(time.Second))
	maxConfigDurationMilliseconds = int64(math.MaxInt64 / int64(time.Millisecond))
)

// WSConfig 是 WebSocket 服务端配置。
//
// 0/-1 语义表：
//   - IdleTimeout: 0 使用安全默认 60s；-1 显式禁用（同时 http.Server.IdleTimeout=0）；
//     >0 使用指定秒数。
//   - GoRoutineSize: 0 使用任务池默认值；-1 表示不限。
//   - MaxMessageSize: 0 使用默认 4MB（整帧含 4 字节类型头）；正数必须 >=4。
//   - MaxTotalQueuedBytes: 0 表示不启用全局排队字节预算。
//   - 其他超时/限额字段: 0 使用默认值，负数校验失败。
//   - TrustedProxies 空白项会被忽略并去除首尾空白；非法项校验失败。
//   - EventNameWhitelist 项会去除首尾空白，但空白事件名校验失败。
//   - GoRoutineSize=-1（不限）时 GoRoutineBlockSize 必须为 0（不允许 PreAlloc 阻塞队列）。
//   - Validate 在 TLS cert/key 配置有效时缓存解析后的证书，Start/listen 复用缓存避免重复读盘；
//     若校验后磁盘文件被替换/删除，已通过 Validate 的服务仍使用缓存证书（TOCTOU 收敛）。
type WSConfig struct {
	ServerID             int    `json:"id"`                     // 服务ID，取值 [0,1023]（Snowflake Node 范围）
	Addr                 string `json:"addr"`                   // 地址
	GoRoutineSize        int    `json:"go_routine_size"`        // GoRoutine池大小，-1 表示不限
	GoRoutineBlockSize   int    `json:"go_routine_block_size"`  // GoRoutine阻塞队列大小
	IdleTimeout          int    `json:"idle_timeout"`           // 空闲连接多长时间断开；0 默认 60 秒，-1 表示禁用
	HeartbeatSleepTime   int    `json:"heartbeat_sleep_time"`   // 心跳检测时间间隔
	HeartbeatTimeSeconds int    `json:"heartbeat_time_seconds"` // 心跳时间
	EnableHeartbeat      bool   `json:"enable_heartbeat"`       // 是否启用心跳
	// HeartbeatScanMode 心跳扫描模式："" 经 ApplyDefaults 归一化为默认 "index"
	// （分桶时间轮索引）；显式 "legacy"（O(n) 单飞全表扫描）与 "shadow"（影子比对）仍可用。
	HeartbeatScanMode string `json:"heartbeat_scan_mode"`
	// HeartbeatScanShards 心跳索引分片数：0 默认 64，合法值仅为 2 的幂 1..256。
	HeartbeatScanShards int      `json:"heartbeat_scan_shards"`
	MaxMessageSize      int64    `json:"max_message_size"`      // 单帧最大字节数（完整帧，含 4 字节类型头），默认 4MB；0 默认，正数必须 >=4
	AllowAllOrigins     bool     `json:"allow_all_origins"`     // 是否允许所有来源
	TrustProxy          bool     `json:"trust_proxy"`           // 是否信任 X-Forwarded-For
	TrustedProxies      []string `json:"trusted_proxies"`       // 可信反向代理 IP/CIDR 列表；TrustProxy 开启且为空时仅信任回环代理
	SendQueueSize       int      `json:"send_queue_size"`       // 每连接发送队列长度，默认 256
	WriteTimeoutSeconds int      `json:"write_timeout_seconds"` // 写超时秒数，默认 10
	// ClientErrorReportWaitTimeoutMs 为同步错误上报等待 OnError 回调完成的超时（毫秒）；
	// 0 默认 500，合法范围 0 或 1..60000，负数/过大校验失败。
	ClientErrorReportWaitTimeoutMs int `json:"client_error_report_wait_timeout_ms"`
	// ClientErrorReportMode 为客户端错误上报模式：""/"sync"（默认）在客户端有界
	// 队列等待 OnError 完成（受 ClientErrorReportWaitTimeoutMs 限制）；"async" 复用
	// 服务端有界异步错误队列（stop_notify_mode=async 时同一队列；否则按需懒创建
	// 通知器并在 Server.Stop 成功时排空），server 不可用时回退客户端有界队列不等待。
	// 显式回退/关闭异步模式设为 "sync" 或省略。
	ClientErrorReportMode string `json:"client_error_report_mode"`
	// DefaultAcceptAuth 为 true 时允许未配置 OnAuth 的连接通过认证；默认 false（拒绝）。
	DefaultAcceptAuth     bool  `json:"default_accept_auth"`     // 默认是否接受认证
	AuthTimeoutSeconds    int   `json:"auth_timeout_seconds"`    // 认证超时秒数，默认 10
	ConnectTimeoutSeconds int   `json:"connect_timeout_seconds"` // OnConnect 回调超时秒数，默认 10
	MaxConnections        int   `json:"max_connections"`         // 最大连接数，默认 10000
	MaxQueuedBytes        int64 `json:"max_queued_bytes"`        // 每连接排队字节上限，默认 64MB
	// MaxTotalQueuedBytes 为全局排队字节预算；0 表示不启用全局上限（兼容旧行为）。
	MaxTotalQueuedBytes int64 `json:"max_total_queued_bytes"`
	// SharedPayloadSingleCharge 为 true 时，空间共享广播帧对全局排队预算仅计一次
	// 物理帧字节（len(frame)）；每连接本地 MaxQueuedBytes 仍按逻辑收件字节计费。
	// v2 默认开启（ApplyDefaults 将未显式配置归一化为 true）；构造快照不可热切换。
	// 兼容回退：JSON 显式 shared_payload_single_charge=false 保留旧逻辑计费；
	// Go 构造可使用 SharedPayloadLegacyBilling=true。共享单次计费仅在
	// MaxTotalQueuedBytes>0 且存在多收件人共享帧时改变实际预算口径。
	SharedPayloadSingleCharge bool `json:"shared_payload_single_charge"`
	// SharedPayloadLegacyBilling 为 true 时显式回退旧逻辑收件字节计费
	// （关闭共享帧单次计费）；优先于 SharedPayloadSingleCharge。默认 false。
	SharedPayloadLegacyBilling bool `json:"shared_payload_legacy_billing"`
	// TLS 配置（可选）；同时提供 cert/key 时启用 wss，默认保持明文 ws。
	TLSCertFile string `json:"tls_cert_file"`
	// TLSKeyFile TLS 私钥文件路径；与 TLSCertFile 同时配置时启用 wss。
	TLSKeyFile string `json:"tls_key_file"`
	// TLSReloadIntervalSeconds 为证书文件轮询热更新间隔（秒）opt-in：0（默认）关闭，
	// 不创建 watcher/不启动后台 goroutine；正数仅在证书文件模式且未设置自定义
	// tls.Config 时启动 watcher；负数校验失败。
	TLSReloadIntervalSeconds int `json:"tls_reload_interval_seconds"`
	// RequireTLS 为 true 时服务端拒绝未通过 TLS 的升级请求（直连 r.TLS 或受信代理
	// X-Forwarded-Proto: https 视为满足）；默认 false 保持兼容，不改变严格 wss 默认。
	RequireTLS bool `json:"require_tls"`
	// MalformedFramePolicy 畸形事件帧处理策略：v2 默认严格（"" 经 ApplyDefaults 归一化为
	// "strict"，首帧畸形断开连接）；显式 "default" 保留旧阈值 16 兼容；"lenient" 仅上报
	// 不因阈值断开。
	MalformedFramePolicy string `json:"malformed_frame_policy"`
	// UnauthControlFramePolicy 未认证阶段控制帧处理策略：""/"reject" 默认（严格保持
	// 仅 AUTH 二进制帧放行，其它二进制帧关闭连接）；"allow_ping_pong" opt-in（允许
	// 未认证 PING/PONG 应用层控制帧通过，触发 OnPing/OnPong 并刷新心跳/读超时，但不
	// 延长绝对认证截止时间；HEARTBEAT 等其它非 AUTH 帧仍拒绝并关闭）。
	UnauthControlFramePolicy string `json:"unauth_control_frame_policy"`
	// ProtocolVersion 协议版本：v2 默认协商优先 v2（"" 经 ApplyDefaults 归一化为 "auto"；
	// 服务端 auto 首帧嗅探兼容 v1/v2，出站先发先锁按 v2 默认）；"v1" 显式回退保持 v1
	// 黄金帧/自定义类型兼容；"v2" 固定 v2 帧头（8 字节）；其他值校验失败。
	ProtocolVersion string `json:"protocol_version"`
	// MapLegacyType7ToSYS 为 true 时仅在 v1 解码将旧类型 7 映射为 SYS_MESSAGE；
	// 默认 false，v2 默认协商/固定 v2 下不生效（不改变旧类型 7 迁移语义）。
	MapLegacyType7ToSYS bool `json:"map_legacy_type7_to_sys"`
	// ServerClientsShards 为 Server.clients 内部分片数：未配置时经 ApplyDefaults
	// 默认 16（2 的幂 1..64）。显式 1 或 JSON 显式 0 可回退单分片；显式 0 与
	// 未配置在 Go 零值中不可区分，Go 侧回退请用 1。
	ServerClientsShards int `json:"server_clients_shards"`
	// EventNameWhitelist 非空时，SYS_MESSAGE/Text 事件名必须在白名单中。
	EventNameWhitelist []string `json:"event_name_whitelist"`
	// MaxConcurrentOnConnect 为 OnConnect 回调最大并发数；0 使用服务端默认值（64）。
	MaxConcurrentOnConnect int `json:"max_concurrent_on_connect"`
	// OnConnectCombinedQuota 为 true 时将 OnConnect/OnAuth 回调的 active 与 residual
	// 合并为同一配额（总上限 MaxConcurrentOnConnect），超时残留回调退出前继续占用配额；
	// 默认开启（ApplyDefaults/未显式配置归一化为 true）。显式关闭：JSON 设
	// on_connect_combined_quota=false，或 Go 构造设置 OnConnectCombinedQuotaLegacy=true。
	OnConnectCombinedQuota bool `json:"on_connect_combined_quota"`
	// OnConnectCombinedQuotaLegacy 为 true 时显式回退旧策略：OnConnect/OnAuth 的
	// active 与 residual 分别检查（有效准入上限约 2*limit）；优先于 OnConnectCombinedQuota。
	OnConnectCombinedQuotaLegacy bool `json:"on_connect_combined_quota_legacy"`
	// MaxConcurrentUpgrades 为同时进入升级/未注册流程（握手预校验通过后到注册完成前）
	// 的最大请求数；0（默认）表示不限制，opt-in 正数合法范围 1..4096。
	MaxConcurrentUpgrades int `json:"max_concurrent_upgrades"`
	// CallbackControlEnabled 是否启用 OnHandshake/入站消息回调的超时与有界并发控制；
	// 默认 false（不创建 Controller/Sequencer，保持既有同步行为）。
	CallbackControlEnabled bool `json:"callback_control_enabled"`
	// CallbackTimeoutSeconds 为启用回调控制后的单次回调超时秒数；0 默认 10，合法范围 1..300。
	CallbackTimeoutSeconds int `json:"callback_timeout_seconds"`
	// CallbackMaxConcurrency 为启用回调控制后的共享最大并发数；0 默认 64，合法范围 1..1024。
	CallbackMaxConcurrency int `json:"callback_max_concurrency"`
	// SlowConsumerMaxDrops 为慢消费者连续丢弃消息阈值；达到后异步关闭连接，0 表示禁用自动隔离。
	SlowConsumerMaxDrops int `json:"slow_consumer_max_drops"`
	// StopNotifyMode 为 Stop/Close 回调通知模式：""/"sync" 默认同步；"async" 启用有界异步通知与终端槽预准入。
	StopNotifyMode string `json:"stop_notify_mode"`
	// StopNotifyWorkers 为异步通知 worker 数；0 默认 4，合法范围 1..64。
	StopNotifyWorkers int `json:"stop_notify_workers"`
	// StopNotifyQueueSize 为终端通知队列/终端槽容量；0 默认 1024，合法范围 1..65536。
	StopNotifyQueueSize int `json:"stop_notify_queue_size"`
	// StopNotifyErrorQueueSize 为异步错误通知队列容量；0 默认 256，合法范围 1..4096。
	StopNotifyErrorQueueSize int `json:"stop_notify_error_queue_size"`
	// StopNotifyTimeoutSeconds 为异步模式下单次客户端关闭流程的终端回调等待预算；0 默认 5 秒，合法范围 1..300。
	StopNotifyTimeoutSeconds int `json:"stop_notify_timeout_seconds"`
	// SpaceManagerMode 空间管理适配层诊断模式：""/"manager" 均以 spacemanager.Manager 为
	// 单一权威数据源（v2 默认；ApplyDefaults 将空值规范化为 "manager"）；"shadow"/"off"
	// 仅作为迁移诊断/兼容标签，仍不得绕过 Manager 改写成员状态。
	SpaceManagerMode string `json:"space_manager_mode"`
	// SpaceBroadcastAsyncEnabled 是否启用空间异步广播；默认 false，不创建 worker/队列。
	SpaceBroadcastAsyncEnabled bool `json:"space_broadcast_async_enabled"`
	// SpaceBroadcastWorkers 为空间异步广播固定 worker/分片数；0 默认 4，合法范围 1..64。
	SpaceBroadcastWorkers int `json:"space_broadcast_workers"`
	// SpaceBroadcastQueueSize 为空间异步广播最大活动任务数；0 默认 1024，合法范围 1..65536。
	SpaceBroadcastQueueSize int `json:"space_broadcast_queue_size"`
	// SpaceBroadcastQueueBytes 为空间异步广播任务 payload 字节上限；0 默认 64MiB，合法范围 1..1GiB。
	SpaceBroadcastQueueBytes int64 `json:"space_broadcast_queue_bytes"`
	// SpaceBroadcastMaxSpaces 为空间异步广播最大活动空间 coordinator 数；0 默认 64，合法范围 1..1024。
	SpaceBroadcastMaxSpaces int `json:"space_broadcast_max_spaces"`
	// SpaceBroadcastMaxErrorSamples 为异步广播结果错误样本上限；0 默认 64，合法范围 1..1024。
	SpaceBroadcastMaxErrorSamples int `json:"space_broadcast_max_error_samples"`
	// SpaceBroadcastAuthWorkers 为 7b 异步广播认证执行器固定槽位数；0 默认 4，合法范围 1..64。
	SpaceBroadcastAuthWorkers int `json:"space_broadcast_auth_workers"`
	// SpaceBroadcastAuthTimeoutSeconds 为 7b 异步广播单次认证回调超时秒数；0 默认 2 秒，合法范围 1..60。
	SpaceBroadcastAuthTimeoutSeconds int `json:"space_broadcast_auth_timeout_seconds"`
	// LogSampleEnabled 是否为根包/connect 默认日志启用采样包装；默认 false（关闭时零额外包装）。
	LogSampleEnabled bool `json:"log_sample_enabled"`
	// LogSampleFirst 为每个采样窗口内每个键首次放行条数；0 默认 1，负数校验失败。
	LogSampleFirst int `json:"log_sample_first"`
	// LogSampleThereafter 为首次配额用尽后同一采样窗口内额外放行条数；0 默认 0，负数校验失败。
	LogSampleThereafter int `json:"log_sample_thereafter"`
	// LogSamplePeriodSeconds 为采样窗口秒数；0 默认 1，负数校验失败。
	LogSamplePeriodSeconds int `json:"log_sample_period_seconds"`
	// LogSampleMaxKeys 为采样状态最大键数；0 默认 1024，负数校验失败。
	LogSampleMaxKeys int `json:"log_sample_max_keys"`
	// WriterPoolEnabled 是否启用 Server 级 writer 池 opt-in；默认 false，
	// 关闭时保持每连接 writeLoop、不创建调度器/worker goroutine。
	WriterPoolEnabled bool `json:"writer_pool_enabled"`
	// WriterPoolWorkers 为 writer 池固定 worker 数；0 默认 4，合法范围 0 或 1..64。
	WriterPoolWorkers int `json:"writer_pool_workers"`
	// WriterPoolBatchSize 为每 client 单次 worker 最多消费消息数；0 默认 32，合法范围 0 或 1..1024。
	WriterPoolBatchSize int `json:"writer_pool_batch_size"`
	// WriterPoolOverflowWorkers 为慢消费者溢出 worker 上限；0 默认 4，-1 显式禁用溢出，合法范围 -1 或 1..32。
	WriterPoolOverflowWorkers int `json:"writer_pool_overflow_workers"`

	// tlsCert 缓存 Validate 成功解析的证书，仅供服务端监听复用（不序列化）。
	tlsCert *tls.Certificate
	// configGeneration 标识构造快照所属配置代次（仅包内使用，不序列化）。
	// 由 Server.applyConfigSnapshot 或手工 Server 的配置指针生成，Client 克隆快照时保留。
	configGeneration uint64
	// sharedPayloadSingleChargeSet / serverClientsShardsSet 记录 JSON 显式字段存在性，
	// 用于区分 bool false / int 0 与“未配置”；Clone 通过结构体值拷贝保留。
	sharedPayloadSingleChargeSet bool
	serverClientsShardsSet       bool
	onConnectCombinedQuotaSet    bool
}

// Clone 返回配置的深拷贝，调用方可安全修改副本而不影响原配置。
// 复制切片字段与 TLS 证书缓存（Certificate/OCSPStaple/SCT/Leaf 独立副本；
// PrivateKey 接口按原值共享，密钥对象视为不可变）。
func (c *WSConfig) Clone() *WSConfig {
	if c == nil {
		return nil
	}
	cp := *c
	if c.TrustedProxies != nil {
		cp.TrustedProxies = append([]string(nil), c.TrustedProxies...)
	}
	if c.EventNameWhitelist != nil {
		cp.EventNameWhitelist = append([]string(nil), c.EventNameWhitelist...)
	}
	if c.tlsCert != nil {
		cp.tlsCert = cloneTLSCert(c.tlsCert)
	}
	return &cp
}

// OnConnectCombinedQuotaEnabled 返回 OnConnect/OnAuth 合并配额策略是否生效：
// 默认开启；显式关闭（JSON on_connect_combined_quota=false 或 Go 侧
// OnConnectCombinedQuotaLegacy=true）时返回 false。nil 配置返回 false。
func (c *WSConfig) OnConnectCombinedQuotaEnabled() bool {
	if c == nil {
		return false
	}
	if c.OnConnectCombinedQuotaLegacy {
		return false
	}
	if c.onConnectCombinedQuotaSet {
		return c.OnConnectCombinedQuota
	}
	return true
}

// UnmarshalJSON 严格解析配置 JSON（拒绝未知字段），并记录显式字段存在性，
// 使显式 false/0 可与未配置零值区分，避免默认化覆盖兼容回退值。
func (c *WSConfig) UnmarshalJSON(data []byte) error {
	if c == nil {
		return errors.New("config: UnmarshalJSON on nil receiver")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	type plain WSConfig
	var p plain
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return err
	}
	if _, ok := fields["shared_payload_single_charge"]; ok {
		p.sharedPayloadSingleChargeSet = true
	}
	if _, ok := fields["server_clients_shards"]; ok {
		p.serverClientsShardsSet = true
	}
	if _, ok := fields["on_connect_combined_quota"]; ok {
		p.onConnectCombinedQuotaSet = true
	}
	*c = WSConfig(p)
	return nil
}

// cloneTLSCert 克隆缓存的 TLS 证书字节切片与 Leaf，避免副本修改污染原快照。
func cloneTLSCert(cert *tls.Certificate) *tls.Certificate {
	cp := *cert
	if cert.Certificate != nil {
		cp.Certificate = make([][]byte, len(cert.Certificate))
		for i, raw := range cert.Certificate {
			cp.Certificate[i] = append([]byte(nil), raw...)
		}
	}
	if cert.OCSPStaple != nil {
		cp.OCSPStaple = append([]byte(nil), cert.OCSPStaple...)
	}
	if cert.SignedCertificateTimestamps != nil {
		cp.SignedCertificateTimestamps = make([][]byte, len(cert.SignedCertificateTimestamps))
		for i, raw := range cert.SignedCertificateTimestamps {
			cp.SignedCertificateTimestamps[i] = append([]byte(nil), raw...)
		}
	}
	if cert.Leaf != nil {
		if len(cert.Leaf.Raw) > 0 {
			rawCopy := append([]byte(nil), cert.Leaf.Raw...)
			if parsed, err := x509.ParseCertificate(rawCopy); err == nil {
				cp.Leaf = parsed
			} else {
				leafCopy := *cert.Leaf
				cp.Leaf = &leafCopy
			}
		} else {
			leafCopy := *cert.Leaf
			cp.Leaf = &leafCopy
		}
	}
	return &cp
}

// ConfigGeneration 返回配置快照代次（内部使用）。
func (c *WSConfig) ConfigGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.configGeneration
}

// SetConfigGeneration 设置配置快照代次（内部使用）。
func (c *WSConfig) SetConfigGeneration(gen uint64) {
	if c == nil {
		return
	}
	c.configGeneration = gen
}

// TLSCert 返回 Validate 缓存的 TLS 证书。
func (c *WSConfig) TLSCert() *tls.Certificate {
	if c == nil {
		return nil
	}
	return c.tlsCert
}

// normalizeTrustedProxies 去除可信代理列表项首尾空白并忽略空白项。
func normalizeTrustedProxies(entries []string) []string {
	if len(entries) == 0 {
		return entries
	}
	normalized := make([]string, 0, len(entries))
	for _, raw := range entries {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

// normalizeEventNameWhitelist 去除事件白名单项首尾空白（保留空白项以便 Validate 拒绝）。
func normalizeEventNameWhitelist(entries []string) []string {
	if len(entries) == 0 {
		return entries
	}
	normalized := make([]string, len(entries))
	for i, raw := range entries {
		normalized[i] = strings.TrimSpace(raw)
	}
	return normalized
}

// ApplyDefaults 为未配置的字段填充默认值，nil 安全。
// 注意：该方法直接修改接收者本身（原地生效），不会返回新配置；如需避免修改调用方配置，
// 请先 Clone 后再调用。零值语义：IdleTimeout=0 使用默认 60s（-1 显式禁用），
// MaxTotalQueuedBytes=0 表示不启用全局预算，其余超时/限额字段 0 使用默认值。
func (c *WSConfig) ApplyDefaults() {
	if c == nil {
		return
	}
	c.TrustedProxies = normalizeTrustedProxies(c.TrustedProxies)
	c.EventNameWhitelist = normalizeEventNameWhitelist(c.EventNameWhitelist)
	if c.MaxMessageSize == 0 {
		c.MaxMessageSize = 4 * 1024 * 1024
	}
	if c.SendQueueSize == 0 {
		c.SendQueueSize = 256
	}
	if c.WriteTimeoutSeconds == 0 {
		c.WriteTimeoutSeconds = 10
	}
	if c.ClientErrorReportWaitTimeoutMs == 0 {
		c.ClientErrorReportWaitTimeoutMs = 500
	}
	if c.ClientErrorReportMode == "" {
		c.ClientErrorReportMode = "sync"
	}
	if c.HeartbeatSleepTime == 0 {
		c.HeartbeatSleepTime = 1000
	}
	if c.HeartbeatTimeSeconds == 0 {
		c.HeartbeatTimeSeconds = 5
	}
	if c.AuthTimeoutSeconds == 0 {
		c.AuthTimeoutSeconds = 10
	}
	if c.ConnectTimeoutSeconds == 0 {
		c.ConnectTimeoutSeconds = 10
	}
	if c.CallbackTimeoutSeconds == 0 {
		c.CallbackTimeoutSeconds = 10
	}
	if c.CallbackMaxConcurrency == 0 {
		c.CallbackMaxConcurrency = 64
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = 60
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = 10000
	}
	if c.MaxQueuedBytes == 0 {
		c.MaxQueuedBytes = 64 * 1024 * 1024
	}
	if c.HeartbeatScanMode == "" {
		c.HeartbeatScanMode = "index"
	}
	if c.HeartbeatScanShards == 0 {
		c.HeartbeatScanShards = 64
	}
	if c.SharedPayloadLegacyBilling {
		c.SharedPayloadSingleCharge = false
	} else if !c.sharedPayloadSingleChargeSet {
		c.SharedPayloadSingleCharge = true
	}
	if c.OnConnectCombinedQuotaLegacy {
		c.OnConnectCombinedQuota = false
	} else if !c.onConnectCombinedQuotaSet {
		c.OnConnectCombinedQuota = true
	}
	if c.ServerClientsShards == 0 && !c.serverClientsShardsSet {
		c.ServerClientsShards = 16
	}
	if c.SpaceManagerMode == "" {
		c.SpaceManagerMode = "manager"
	}
	if c.ProtocolVersion == "" {
		c.ProtocolVersion = "auto"
	}
	if c.MalformedFramePolicy == "" {
		c.MalformedFramePolicy = "strict"
	}
	if c.StopNotifyMode == "" {
		c.StopNotifyMode = "sync"
	}
	if c.StopNotifyWorkers == 0 {
		c.StopNotifyWorkers = 4
	}
	if c.StopNotifyQueueSize == 0 {
		c.StopNotifyQueueSize = 1024
	}
	if c.StopNotifyErrorQueueSize == 0 {
		c.StopNotifyErrorQueueSize = 256
	}
	if c.StopNotifyTimeoutSeconds == 0 {
		c.StopNotifyTimeoutSeconds = 5
	}
	if c.SpaceBroadcastWorkers == 0 {
		c.SpaceBroadcastWorkers = 4
	}
	if c.SpaceBroadcastQueueSize == 0 {
		c.SpaceBroadcastQueueSize = 1024
	}
	if c.SpaceBroadcastQueueBytes == 0 {
		c.SpaceBroadcastQueueBytes = 64 * 1024 * 1024
	}
	if c.SpaceBroadcastMaxSpaces == 0 {
		c.SpaceBroadcastMaxSpaces = 64
	}
	if c.SpaceBroadcastMaxErrorSamples == 0 {
		c.SpaceBroadcastMaxErrorSamples = 64
	}
	if c.SpaceBroadcastAuthWorkers == 0 {
		c.SpaceBroadcastAuthWorkers = 4
	}
	if c.SpaceBroadcastAuthTimeoutSeconds == 0 {
		c.SpaceBroadcastAuthTimeoutSeconds = 2
	}
	if c.LogSampleFirst == 0 {
		c.LogSampleFirst = 1
	}
	if c.LogSamplePeriodSeconds == 0 {
		c.LogSamplePeriodSeconds = 1
	}
	if c.LogSampleMaxKeys == 0 {
		c.LogSampleMaxKeys = 1024
	}
	if c.WriterPoolWorkers == 0 {
		c.WriterPoolWorkers = 4
	}
	if c.WriterPoolBatchSize == 0 {
		c.WriterPoolBatchSize = 32
	}
	if c.WriterPoolOverflowWorkers == 0 {
		c.WriterPoolOverflowWorkers = 4
	}
}

// Validate 校验配置，nil 返回错误。
// 所有错误均为 *Error（category=config），使用稳定 apierror.ConfigErrorCode* 区分失败原因，
// 且 errors.Is(err, apierror.ErrConfigInvalid) 为 true。
func (c *WSConfig) Validate() error {
	if c == nil {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeNil, "config is nil", apierror.ErrConfigInvalid)
	}
	if c.Addr == "" {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeAddr, "config addr is empty", apierror.ErrConfigInvalid)
	}
	if c.ServerID < 0 || c.ServerID > 1023 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeServerID, "id must be in range [0,1023]", apierror.ErrConfigInvalid)
	}
	if c.GoRoutineSize < -1 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeGoRoutineSize, "go_routine_size must be greater than or equal to -1", apierror.ErrConfigInvalid)
	}
	if c.GoRoutineBlockSize < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeGoRoutineBlock, "go_routine_block_size must not be negative", apierror.ErrConfigInvalid)
	}
	if c.GoRoutineSize == -1 && c.GoRoutineBlockSize > 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeGoRoutineBlock, "go_routine_block_size must be 0 when go_routine_size is -1", apierror.ErrConfigInvalid)
	}
	if err := ValidateProtocolConfig(c.ProtocolVersion, c.MaxMessageSize, ProtocolConfigOptions{}); err != nil {
		return err
	}
	if c.SendQueueSize < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSendQueueSize, "send_queue_size must not be negative", apierror.ErrConfigInvalid)
	}
	if c.WriteTimeoutSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeWriteTimeout, "write_timeout_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.WriteTimeoutSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeWriteTimeout, "write_timeout_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.ClientErrorReportWaitTimeoutMs < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, ConfigErrorCodeClientErrorReportWait, "client_error_report_wait_timeout_ms must not be negative", apierror.ErrConfigInvalid)
	}
	if c.ClientErrorReportWaitTimeoutMs > 60000 {
		return apierror.NewError(apierror.ErrorCategoryConfig, ConfigErrorCodeClientErrorReportWait, "client_error_report_wait_timeout_ms must be 0 (default 500) or in [1,60000]", apierror.ErrConfigInvalid)
	}
	if c.ClientErrorReportMode != "" && c.ClientErrorReportMode != "sync" && c.ClientErrorReportMode != "async" {
		return apierror.NewError(apierror.ErrorCategoryConfig, ConfigErrorCodeClientErrorReportMode, `client_error_report_mode must be "sync" or "async"`, apierror.ErrConfigInvalid)
	}
	if c.IdleTimeout < -1 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeIdleTimeout, "idle_timeout must be -1 (disabled) or greater than or equal to 0", apierror.ErrConfigInvalid)
	}
	if int64(c.IdleTimeout) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeIdleTimeout, "idle_timeout exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.HeartbeatSleepTime < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatSleep, "heartbeat_sleep_time must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.HeartbeatSleepTime) > maxConfigDurationMilliseconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatSleep, "heartbeat_sleep_time exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.HeartbeatTimeSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatTime, "heartbeat_time_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.HeartbeatTimeSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatTime, "heartbeat_time_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.HeartbeatScanMode != "" && c.HeartbeatScanMode != "legacy" && c.HeartbeatScanMode != "shadow" && c.HeartbeatScanMode != "index" {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatScanMode, "heartbeat_scan_mode must be one of legacy, shadow, index", apierror.ErrConfigInvalid)
	}
	if c.HeartbeatScanShards != 0 && (c.HeartbeatScanShards < 1 || c.HeartbeatScanShards > 256 || c.HeartbeatScanShards&(c.HeartbeatScanShards-1) != 0) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeHeartbeatScanShards, "heartbeat_scan_shards must be 0 or a power of two in [1,256]", apierror.ErrConfigInvalid)
	}
	if c.AuthTimeoutSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeAuthTimeout, "auth_timeout_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.AuthTimeoutSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeAuthTimeout, "auth_timeout_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.ConnectTimeoutSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeConnectTimeout, "connect_timeout_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.ConnectTimeoutSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeConnectTimeout, "connect_timeout_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.MaxConnections < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxConnections, "max_connections must not be negative", apierror.ErrConfigInvalid)
	}
	if c.MaxQueuedBytes < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxQueuedBytes, "max_queued_bytes must not be negative", apierror.ErrConfigInvalid)
	}
	if c.MaxTotalQueuedBytes < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMaxTotalQueued, "max_total_queued_bytes must not be negative", apierror.ErrConfigInvalid)
	}
	if c.MaxConcurrentOnConnect < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeOnConnectLimit, "max_concurrent_on_connect must not be negative", apierror.ErrConfigInvalid)
	}
	if c.MaxConcurrentUpgrades < 0 || c.MaxConcurrentUpgrades > 4096 {
		// 复用并发准入稳定错误码；0 表示不限制，正数合法范围 1..4096。
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeOnConnectLimit, "max_concurrent_upgrades must be 0 (unlimited) or in [1,4096]", apierror.ErrConfigInvalid)
	}
	if c.CallbackTimeoutSeconds != 0 && (c.CallbackTimeoutSeconds < 1 || c.CallbackTimeoutSeconds > 300) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeConnectTimeout, "callback_timeout_seconds must be in [1,300]", apierror.ErrConfigInvalid)
	}
	if c.CallbackMaxConcurrency != 0 && (c.CallbackMaxConcurrency < 1 || c.CallbackMaxConcurrency > 1024) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeOnConnectLimit, "callback_max_concurrency must be in [1,1024]", apierror.ErrConfigInvalid)
	}
	if c.SlowConsumerMaxDrops < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSlowConsumerDrops, "slow_consumer_max_drops must not be negative", apierror.ErrConfigInvalid)
	}
	if c.SpaceManagerMode != "" && c.SpaceManagerMode != "off" && c.SpaceManagerMode != "shadow" && c.SpaceManagerMode != "manager" {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceManagerMode, `space_manager_mode must be one of "", "off", "shadow", "manager" (default "manager")`, apierror.ErrConfigInvalid)
	}
	if c.StopNotifyMode != "" && c.StopNotifyMode != "sync" && c.StopNotifyMode != "async" {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeStopNotifyMode, `stop_notify_mode must be "sync" or "async"`, apierror.ErrConfigInvalid)
	}
	if c.MalformedFramePolicy != "" && c.MalformedFramePolicy != "default" && c.MalformedFramePolicy != "strict" && c.MalformedFramePolicy != "lenient" {
		// 空值在 ApplyDefaults 后归一化为 "strict"；仍接受未调用 ApplyDefaults 的空值以保持手动构造兼容。
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeMalformedFramePolicy, `malformed_frame_policy must be one of "", "default", "strict", "lenient"`, apierror.ErrConfigInvalid)
	}
	if c.UnauthControlFramePolicy != "" && c.UnauthControlFramePolicy != "reject" && c.UnauthControlFramePolicy != "allow_ping_pong" {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeUnauthControlFramePolicy, `unauth_control_frame_policy must be one of "", "reject", "allow_ping_pong"`, apierror.ErrConfigInvalid)
	}
	if c.ServerClientsShards != 0 && (c.ServerClientsShards < 1 || c.ServerClientsShards > 64 || c.ServerClientsShards&(c.ServerClientsShards-1) != 0) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeServerClientsShards, "server_clients_shards must be 0 or a power of two in [1,64]", apierror.ErrConfigInvalid)
	}
	if c.StopNotifyWorkers != 0 && (c.StopNotifyWorkers < 1 || c.StopNotifyWorkers > 64) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeStopNotifyWorkers, "stop_notify_workers must be in [1,64]", apierror.ErrConfigInvalid)
	}
	if c.StopNotifyQueueSize != 0 && (c.StopNotifyQueueSize < 1 || c.StopNotifyQueueSize > 65536) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeStopNotifyQueueSize, "stop_notify_queue_size must be in [1,65536]", apierror.ErrConfigInvalid)
	}
	if c.StopNotifyErrorQueueSize != 0 && (c.StopNotifyErrorQueueSize < 1 || c.StopNotifyErrorQueueSize > 4096) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeStopNotifyErrorQueueSize, "stop_notify_error_queue_size must be in [1,4096]", apierror.ErrConfigInvalid)
	}
	if c.StopNotifyTimeoutSeconds != 0 && (c.StopNotifyTimeoutSeconds < 1 || c.StopNotifyTimeoutSeconds > 300) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeStopNotifyTimeout, "stop_notify_timeout_seconds must be in [1,300]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastWorkers != 0 && (c.SpaceBroadcastWorkers < 1 || c.SpaceBroadcastWorkers > 64) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastWorkers, "space_broadcast_workers must be in [1,64]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastQueueSize != 0 && (c.SpaceBroadcastQueueSize < 1 || c.SpaceBroadcastQueueSize > 65536) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastQueueSize, "space_broadcast_queue_size must be in [1,65536]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastQueueBytes != 0 && (c.SpaceBroadcastQueueBytes < 1 || c.SpaceBroadcastQueueBytes > 1024*1024*1024) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastQueueBytes, "space_broadcast_queue_bytes must be in [1,1073741824]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastMaxSpaces != 0 && (c.SpaceBroadcastMaxSpaces < 1 || c.SpaceBroadcastMaxSpaces > 1024) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastMaxSpaces, "space_broadcast_max_spaces must be in [1,1024]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastMaxErrorSamples != 0 && (c.SpaceBroadcastMaxErrorSamples < 1 || c.SpaceBroadcastMaxErrorSamples > 1024) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastMaxErrorSamples, "space_broadcast_max_error_samples must be in [1,1024]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastAuthWorkers != 0 && (c.SpaceBroadcastAuthWorkers < 1 || c.SpaceBroadcastAuthWorkers > 64) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastAuthWorkers, "space_broadcast_auth_workers must be in [1,64]", apierror.ErrConfigInvalid)
	}
	if c.SpaceBroadcastAuthTimeoutSeconds != 0 && (c.SpaceBroadcastAuthTimeoutSeconds < 1 || c.SpaceBroadcastAuthTimeoutSeconds > 60) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeSpaceBroadcastAuthTimeout, "space_broadcast_auth_timeout_seconds must be in [1,60]", apierror.ErrConfigInvalid)
	}
	if c.LogSampleFirst < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeLogSampleFirst, "log_sample_first must not be negative", apierror.ErrConfigInvalid)
	}
	if c.LogSampleThereafter < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeLogSampleThereafter, "log_sample_thereafter must not be negative", apierror.ErrConfigInvalid)
	}
	if c.LogSamplePeriodSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeLogSamplePeriod, "log_sample_period_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.LogSamplePeriodSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeLogSamplePeriod, "log_sample_period_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if c.LogSampleMaxKeys < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeLogSampleMaxKeys, "log_sample_max_keys must not be negative", apierror.ErrConfigInvalid)
	}
	if c.WriterPoolWorkers != 0 && (c.WriterPoolWorkers < 1 || c.WriterPoolWorkers > 64) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeWriterPoolWorkers, "writer_pool_workers must be in [1,64]", apierror.ErrConfigInvalid)
	}
	if c.WriterPoolBatchSize != 0 && (c.WriterPoolBatchSize < 1 || c.WriterPoolBatchSize > 1024) {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeWriterPoolBatchSize, "writer_pool_batch_size must be in [1,1024]", apierror.ErrConfigInvalid)
	}
	if c.WriterPoolOverflowWorkers < -1 || c.WriterPoolOverflowWorkers > 32 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeWriterPoolOverflowWorkers, "writer_pool_overflow_workers must be -1 (disabled), 0 (default 4) or in [1,32]", apierror.ErrConfigInvalid)
	}
	if c.TLSReloadIntervalSeconds < 0 {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeTLS, "tls_reload_interval_seconds must not be negative", apierror.ErrConfigInvalid)
	}
	if int64(c.TLSReloadIntervalSeconds) > maxConfigDurationSeconds {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeTLS, "tls_reload_interval_seconds exceeds supported duration range", apierror.ErrConfigInvalid)
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeTLS, "tls_cert_file and tls_key_file must be configured together", apierror.ErrConfigInvalid)
	}
	if c.TLSCertFile != "" && c.TLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(c.TLSCertFile, c.TLSKeyFile)
		if err != nil {
			return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeTLS, fmt.Sprintf("tls_cert_file/tls_key_file invalid: %v", err), apierror.ErrConfigInvalid)
		}
		c.tlsCert = &cert
	} else {
		c.tlsCert = nil
	}
	if len(c.TrustedProxies) > 0 {
		if _, err := ParseTrustedProxyPrefixes(c.TrustedProxies); err != nil {
			return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeTrustedProxies, "trusted_proxies is invalid", errors.Join(apierror.ErrConfigInvalid, err))
		}
	}
	for _, name := range c.EventNameWhitelist {
		if strings.TrimSpace(name) == "" {
			return apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeEventNameWhitelist, "event_name_whitelist contains empty event name", apierror.ErrConfigInvalid)
		}
	}
	return nil
}

// ParseTrustedProxyPrefixes 解析可信代理 IP/CIDR 列表。
// 空白项被忽略（与 normalizeTrustedProxies 保持一致），非法项返回错误。
func ParseTrustedProxyPrefixes(entries []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(entries))
	for _, raw := range entries {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, "/") {
			prefix, err := netip.ParsePrefix(entry)
			if err != nil {
				return nil, fmt.Errorf("invalid trusted proxy %q: %w", entry, err)
			}
			if prefix.Addr().Is4In6() {
				if prefix.Bits() < 96 {
					return nil, fmt.Errorf("invalid trusted proxy %q: IPv4-mapped prefix bits %d must be at least 96", entry, prefix.Bits())
				}
				bits := prefix.Bits() - 96
				prefix = netip.PrefixFrom(prefix.Addr().Unmap(), bits)
			}
			prefixes = append(prefixes, prefix.Masked())
			continue
		}
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted proxy %q: %w", entry, err)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}

// LoadConfig 加载配置，严格解析 JSON（拒绝未知字段与多余内容）。
// 文件读取错误保留底层错误；JSON 解析/尾随内容错误包装为 category=config 的 *Error，
// Code=apierror.ConfigErrorCodeJSON，同时满足 errors.Is(err, apierror.ErrConfigInvalid)。
func LoadConfig(name string) (*WSConfig, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, err
	}
	config := new(WSConfig)
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(config); err != nil {
		return nil, apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeJSON, "invalid config json", errors.Join(apierror.ErrConfigInvalid, err))
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeJSON, "invalid config json", errors.Join(apierror.ErrConfigInvalid, errors.New("unexpected trailing JSON data")))
		}
		return nil, apierror.NewError(apierror.ErrorCategoryConfig, apierror.ConfigErrorCodeJSON, "invalid config json", errors.Join(apierror.ErrConfigInvalid, err))
	}
	config.ApplyDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return config, nil
}
