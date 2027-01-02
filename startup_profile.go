package ws

import (
	"strconv"
	"strings"
)

// startupPerformanceProfile 描述启动时生效的性能形态诊断快照。
// 仅包含配置派生字段，不读取锁内运行态，也不包含任何凭据/TLS 路径等敏感信息。
type startupPerformanceProfile struct {
	HeartbeatScanMode            string
	ServerClientsShards          int
	EffectiveServerClientsShards int
	SpaceBroadcastAsyncEnabled   bool
	SharedPayloadSingleCharge    bool
	WriterPoolEnabled            bool
	WriterPoolWorkers            int
	CallbackControlEnabled       bool
	LogSampleEnabled             bool
	StopNotifyMode               string
	Profile                      string
	ProfileDiff                  string
}

// startupPerformanceProfile 基于当前配置快照计算启动性能形态摘要；
// 空值按运行时语义归一化（heartbeat_scan_mode -> index，stop_notify_mode -> sync）。
func (ws *Server) startupPerformanceProfile() startupPerformanceProfile {
	cfg := ws.configSnapshot()
	effectiveShards := 1
	if cfg.ServerClientsShards > 1 {
		effectiveShards = cfg.ServerClientsShards
	}
	p := startupPerformanceProfile{
		HeartbeatScanMode:            deriveHeartbeatConfig(cfg).mode,
		ServerClientsShards:          cfg.ServerClientsShards,
		EffectiveServerClientsShards: effectiveShards,
		SpaceBroadcastAsyncEnabled:   cfg.SpaceBroadcastAsyncEnabled,
		SharedPayloadSingleCharge:    cfg.SharedPayloadSingleCharge,
		WriterPoolEnabled:            cfg.WriterPoolEnabled,
		WriterPoolWorkers:            normalizeWriterPoolWorkers(cfg.WriterPoolWorkers),
		CallbackControlEnabled:       cfg.CallbackControlEnabled,
		LogSampleEnabled:             cfg.LogSampleEnabled,
		StopNotifyMode:               normalizeStopNotifyConfig(cfg).mode,
	}
	p.ProfileDiff = p.diffString()
	if p.ProfileDiff == "" {
		p.Profile = "default"
		p.ProfileDiff = "none"
	} else {
		p.Profile = "custom"
	}
	return p
}

// diffString 按固定字段顺序输出与默认性能形态不一致的生效项列表。
func (p startupPerformanceProfile) diffString() string {
	var diffs []string
	add := func(nonDefault bool, key, value string) {
		if nonDefault {
			diffs = append(diffs, key+"="+value)
		}
	}
	add(p.CallbackControlEnabled, "callback_control_enabled", strconv.FormatBool(p.CallbackControlEnabled))
	add(p.HeartbeatScanMode != "index", "heartbeat_scan_mode", p.HeartbeatScanMode)
	add(p.LogSampleEnabled, "log_sample_enabled", strconv.FormatBool(p.LogSampleEnabled))
	add(p.EffectiveServerClientsShards != 16, "server_clients_shards", strconv.Itoa(p.EffectiveServerClientsShards))
	add(!p.SharedPayloadSingleCharge, "shared_payload_single_charge", strconv.FormatBool(p.SharedPayloadSingleCharge))
	add(p.SpaceBroadcastAsyncEnabled, "space_broadcast_async_enabled", strconv.FormatBool(p.SpaceBroadcastAsyncEnabled))
	add(p.StopNotifyMode != "sync", "stop_notify_mode", p.StopNotifyMode)
	add(p.WriterPoolEnabled, "writer_pool_enabled", strconv.FormatBool(p.WriterPoolEnabled))
	add(p.WriterPoolWorkers != 4, "writer_pool_workers", strconv.Itoa(p.WriterPoolWorkers))
	return strings.Join(diffs, ",")
}

// logArgs 返回结构化 slog key/value 参数，字段顺序与名称保持稳定可解析。
func (p startupPerformanceProfile) logArgs() []any {
	return []any{
		"heartbeat_scan_mode", p.HeartbeatScanMode,
		"server_clients_shards", p.ServerClientsShards,
		"server_clients_shards_effective", p.EffectiveServerClientsShards,
		"space_broadcast_async_enabled", p.SpaceBroadcastAsyncEnabled,
		"shared_payload_single_charge", p.SharedPayloadSingleCharge,
		"writer_pool_enabled", p.WriterPoolEnabled,
		"writer_pool_workers", p.WriterPoolWorkers,
		"callback_control_enabled", p.CallbackControlEnabled,
		"log_sample_enabled", p.LogSampleEnabled,
		"stop_notify_mode", p.StopNotifyMode,
		"profile", p.Profile,
		"profile_diff", p.ProfileDiff,
	}
}
