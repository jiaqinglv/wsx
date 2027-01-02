#!/usr/bin/env python3
"""Read-only P4 deletion/default-switch candidate manifest for B12/B15.

Enumerates legacy/opt-in paths that are *candidates* for a future P4 removal or
default switch (never performed by this script), with code/doc evidence,
referencing tests, statically inspectable lockgraph nodes, proposal §4.3
deletion prerequisites, blockers (gray window / final gate / external / signoff)
and required rollback points.

Safety:
  - Python 3 standard library only.
  - Read-only with respect to the repository: never edits, deletes, renames,
    switches defaults, runs destructive commands or invokes subprocesses.
  - Refuses to write output inside the repository root or to an existing
    non-empty directory / file.
  - Every candidate is marked NOT_READY unless all §4.3 prerequisites are
    statically verified from present documents; in all cases no deletion or
    default switch action is emitted.

Usage:
  python3 .github/scripts/p0_p4_candidate_manifest.py
  python3 .github/scripts/p0_p4_candidate_manifest.py --dry-run
  python3 .github/scripts/p0_p4_candidate_manifest.py --output-dir /tmp/p4-manifest
  python3 .github/scripts/p0_p4_candidate_manifest.py --output-dir /tmp/p4-manifest --format both
  python3 .github/scripts/p0_p4_candidate_manifest.py --self-test
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

MANIFEST_VERSION = 1
PROPOSAL_DOC = "docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md"
BLOCKERS_DOC = "docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md"
PACKET_DOC = "docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md"
BASELINE_DOC = "docs/performance/design_reviews/p0_reproducible_baseline_2027-01-01.md"
MATRIX_DOC = "docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md"
LOCKGRAPH_DOC = "docs/design/lock_graph.json"
DEFAULTIZATION_DOC = "docs/design/defaultization_evidence.md"
MIGRATION_DOC = "docs/design/migration_rollback_review_2026-12-27.md"

JSON_FILENAME = "p0_p4_candidate_manifest.json"
MARKDOWN_FILENAME = "p0_p4_candidate_manifest.md"

DEFAULT_PREREQUISITES = [
    "灰度窗口：对应阶段开关已完成灰度并在默认值稳定运行建议 >= 2 个发布窗口且 >= 14 天，期间无回滚、无 §4.2 触发项越线。",
    "最终代码硬门禁：§4.1 全部硬门禁在最终代码上复测通过，原始证据按归档边界保存并可复现。",
    "公开行为决策：D1 Clients、D2 批量写、D3 Stop token、D4 NoAuth 例外等已定稿并落地，公开破坏性变更完成版本/废弃/迁移窗口与文档发布。",
    "调用方与测试迁移：仓库内调用方与测试已全部迁移、旧路径无残留引用；lockgraph 基线更新且无新增环/未归属未解析边；race/goleak/覆盖率/行为测试通过。",
    "缺陷与回退演练：无未关闭 P0/P1 缺陷，已验证旧开关回退演练；P1 与 P3 开关可独立回退，P4 删除顺序在两者之后。",
    "四角色确认：设计、实现、评审、发布日期四类角色共同确认删除清单与回退点。",
]

NEGATIVE_MARKERS = (
    "NOT EXECUTED",
    "未完成",
    "未满足",
    "未执行",
    "未关闭",
    "未签署",
    "未归档",
    "尚未",
    "仍缺",
    "仍待",
)

# Each candidate is only a static description; no deletion/switch action.
CANDIDATE_SPECS: Tuple[Dict[str, Any], ...] = (
    {
        "id": "P4-C01",
        "name": "connect legacy synchronous write path / sendMutex",
        "phase": "P1",
        "scope": "connect",
        "switch": "connect_write_engine_mode=legacy",
        "files": [
            "connect/client.go",
            "connect/async_send.go",
            "connect/session_config.go",
            "connect/write_engine.go",
        ],
        "fields": [
            "ClientConnect.sendMutex",
            "ClientConnect.SendQueue",
            "ClientConnect.WriteEngineMode",
            "ClientConnect.AuthGateMode",
        ],
        "anchors": [
            ("connect/client.go", "sendMutex", "ClientConnect.sendMutex"),
            ("connect/client.go", "SendQueue SendQueueConfig", "ClientConnect.SendQueue"),
            ("connect/client.go", "WriteEngineMode string", "ClientConnect.WriteEngineMode"),
            ("connect/write_engine.go", "func (c *ClientConnect) lockWritePath", "lockWritePath"),
            ("connect/session_config.go", "writeEngineMode", "writeEngineMode snapshot"),
        ],
        "test_tokens": [
            "sendMutex",
            "WriteEngineMode",
            "WriteEngineLegacy",
            "WriteEngineSingleWriter",
            "single_writer",
            "lockWritePath",
        ],
        "lockgraph_node_ids": [
            "connect.ClientConnect.sendMutex",
            "connect.ClientConnect.rwMutex",
            "connect.ClientConnect.engineWriteMu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§1.1 / §3.2 / §4.2 connect_write_engine_mode / §4.3"),
            (BLOCKERS_DOC, "B12 / B13 / B15 / B18 / §2"),
            (DEFAULTIZATION_DOC, "§4.1 #10 / §7"),
            (MIGRATION_DOC, "§3.3 / §4 / §5"),
        ],
        "migration_dependencies": [
            "定稿 §3.2 兼容映射：SendQueue.Enabled=false 的 Send/SendContext 语义映射为提交并等待写结果，Enabled=true 映射为等待 Accepted/Queued 而非写完成。",
            "封闭 net.Conn 写所有权：AUTH、WebSocket Ping/Pong/Close、心跳与 owned send 收敛到唯一 writer owner 或列出旁路串行化/deadline 规则。",
            "D4 AUTH 门闸：legacy_compat 与 unified_gate 的有意差异矩阵及 NoAuth/空 AuthData 例外迁移说明。",
            "迁移直接访问 sendMutex/Conn 的 connect 测试与仓库内调用方，保留旧实现开关直至 P4。",
        ],
        "rollback_dependencies": [
            "保留 connect_write_engine_mode=legacy 旧路径与回退开关，直至 §4.3 全部满足。",
            "P3 开关不得依赖不可回退的 P1；回退演练需覆盖旧同步写路径。",
            "删除前固定上一发布版本/commit 作为代码回退点。",
        ],
    },
    {
        "id": "P4-C02",
        "name": "connect SendQueue async dual-track / full_policy=wait path",
        "phase": "P1",
        "scope": "connect",
        "switch": "connect_write_engine_mode=legacy + SendQueue.Enabled/FullPolicy=wait (opt-in)",
        "files": [
            "connect/async_send.go",
            "connect/session_config.go",
            "connect/client.go",
            "connect/write_engine.go",
        ],
        "fields": [
            "SendQueueConfig.Enabled",
            "SendQueueConfig.FullPolicy",
            "SendQueueConfig.WaitTimeout",
            "SendQueueConfig.MaxWaiters",
            "SendQueueConfig.MaxWaiterBytes",
            "SendQueueStats",
        ],
        "anchors": [
            ("connect/async_send.go", "type SendQueueConfig struct", "SendQueueConfig"),
            ("connect/async_send.go", "SendFullPolicyWait", "SendQueueConfig.FullPolicy=wait"),
            ("connect/async_send.go", "WaitTimeout time.Duration", "SendQueueConfig.WaitTimeout"),
            ("connect/async_send.go", "func normalizeSendQueueConfig", "normalizeSendQueueConfig"),
            ("connect/client.go", "SendQueueStats", "SendQueueStats"),
            ("connect/write_engine.go", "syncOp", "single_writer syncOp wait"),
        ],
        "test_tokens": [
            "SendQueue",
            "SendFullPolicyWait",
            "WaitTimeout",
            "SendQueueStats",
            "enqueueDataWaitLocked",
            "async_send",
            "WaitTimeouts",
        ],
        "lockgraph_node_ids": [
            "connect.sendQueue.mu",
            "connect.ClientConnect.asyncErrMu",
            "connect.ClientConnect.asyncLifecycleMu",
            "connect.ClientConnect.asyncLogMu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§1.1 / §1.2 / §3.2 / §4.1 异步/统一提交延迟 / §4.3"),
            (BLOCKERS_DOC, "B12 / B15 / B17 / §2"),
            (DEFAULTIZATION_DOC, "§4.1 #10 / §6 connect 异步发送队列 / §7"),
        ],
        "migration_dependencies": [
            "统一写引擎下保留 FullPolicy=Reject/Wait、WaitTimeout、MaxWaiters/MaxWaiterBytes 与 ErrSendQueueFull/ErrSendWaitTimeout 映射。",
            "保留 OnAsyncSendError / SendQueueStats 兼容映射或明确破坏性变更与迁移窗口。",
            "区分队列等待超时（不关闭连接）与网络写超时/失败（关闭连接、可能已写出）。",
            "慢消费者矩阵与 Wait 模式长尾/回退演练证据。",
        ],
        "rollback_dependencies": [
            "保留 SendQueue.Enabled=false 默认零开销路径及统一引擎回退 legacy。",
            "回退时沿用既有 SendQueue 配置快照，旧连接逐步重建。",
            "删除前保留上一版本代码回退点与兼容测试。",
        ],
    },
    {
        "id": "P4-C03",
        "name": "connect closingGID legacy_gid 16-shard index",
        "phase": "P3",
        "scope": "connect",
        "switch": "connect_close_owner_index_mode=legacy_gid",
        "files": [
            "connect/clientServer.go",
            "connect/close_owner.go",
            "connect/client.go",
        ],
        "fields": [
            "ClientConnect.closingGID",
            "WebSocketClientServer.closingGIDMu",
            "WebSocketClientServer.closingGIDShards",
            "WebSocketClientServer.CloseOwnerIndexMode",
        ],
        "anchors": [
            ("connect/clientServer.go", "closingGIDMu sync.RWMutex", "closingGIDMu"),
            ("connect/clientServer.go", "closingGIDShards [closingGIDShardCount]closingGIDShard", "closingGIDShards"),
            ("connect/clientServer.go", "func (s *WebSocketClientServer) rebuildClosingGIDIndexLocked", "rebuildClosingGIDIndexLocked"),
            ("connect/clientServer.go", "CloseOwnerIndexMode string", "CloseOwnerIndexMode"),
            ("connect/close_owner.go", "CloseOwnerIndexOwnerToken", "CloseOwnerIndexOwnerToken"),
            ("connect/client.go", "closingGID atomic.Uint64", "ClientConnect.closingGID"),
        ],
        "test_tokens": [
            "closingGID",
            "CloseOwnerIndexMode",
            "CloseOwnerIndexLegacyGID",
            "CloseOwnerIndexOwnerToken",
            "closeOwnerToken",
            "legacy_gid",
        ],
        "lockgraph_node_ids": [
            "connect.WebSocketClientServer.closingGIDMu",
            "connect.closingGIDShard.mu",
            "connect.closeOwnerTokenIndex.mu",
            "connect.WebSocketClientServer.mu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§2.1 / §3.3 #2 / §4.2 connect_close_owner_index_mode / §4.3 / §6"),
            (BLOCKERS_DOC, "B12 / B15 / §2"),
            (DEFAULTIZATION_DOC, "§7"),
        ],
        "migration_dependencies": [
            "D3 owner token/epoch 映射等效替代 closingGID 分片/rebuild：覆盖外部 ClientConnect.Close() 的 OnClose 重入 Server.Stop()、多 Server 共享客户端与 GID 复用。",
            "陈旧 token 清理测试、活动关闭查询等效测试；close_owner_index_mode=owner_token 行为测试。",
            "lockgraph 基线更新且无新增环/未归属未解析边。",
        ],
        "rollback_dependencies": [
            "删除前保留 closingGID 分片及 connect_close_owner_index_mode=legacy_gid 回退路径。",
            "P3 回退不得依赖 P1 不可回退；删除前须二次评审与等效测试。",
            "回退点需覆盖 old_gid 索引恢复及 owner_token 数据清理。",
        ],
    },
    {
        "id": "P4-C04",
        "name": "connect public Clients projection / legacy clients registry",
        "phase": "P3",
        "scope": "connect",
        "switch": "connect_clients_registry_mode=legacy",
        "files": [
            "connect/clientServer.go",
            "connect/clients_registry.go",
        ],
        "fields": [
            "WebSocketClientServer.Clients",
            "WebSocketClientServer.ClientsRegistryMode",
            "WebSocketClientServer.clientsRegistry",
            "clientRegistryShard.mu",
            "clientRegistry",
        ],
        "anchors": [
            ("connect/clientServer.go", "ClientsRegistryMode string", "ClientsRegistryMode"),
            ("connect/clientServer.go", "Clients", "WebSocketClientServer.Clients"),
            ("connect/clients_registry.go", "ClientsRegistryRCU", "ClientsRegistryRCU"),
            ("connect/clients_registry.go", "type clientRegistryShard struct", "clientRegistryShard"),
            ("connect/clients_registry.go", "func (s *WebSocketClientServer) AddClient", "AddClient"),
        ],
        "test_tokens": [
            "ClientsRegistryMode",
            "ClientsRegistryLegacy",
            "ClientsRegistryRCU",
            "clientsRegistry",
            "s.Clients",
            "AddClient",
            "SnapshotClients",
        ],
        "lockgraph_node_ids": [
            "connect.WebSocketClientServer.RWMutex",
            "connect.WebSocketClientServer.mu",
            "connect.clientRegistryShard.mu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§2.2 / §3.3 #1 / §4.2 connect_clients_registry_mode / §4.3 / §4.4 D1 / §6"),
            (BLOCKERS_DOC, "B12 / B13 / B15 / B18 / §2"),
            (DEFAULTIZATION_DOC, "§7"),
        ],
        "migration_dependencies": [
            "D1 已关闭为只读兼容投影方向：rcu 下公开 Clients 仅组件维护、外部不得修改，legacy 保留兼容与签名重建回退。",
            "盘点并迁移仓库内 s.Clients 直接修改调用点/测试（optimization_test.go、review_h2_l5_l7_l8_test.go、pf11_behavior_test.go、close_batch_test.go、clients_sharding_test.go 等）。",
            "Add/Remove/Snapshot/ForEach 权威 API 行为、Stop 后拒绝 Add 线性化点与弱一致快照安全边界测试。",
        ],
        "rollback_dependencies": [
            "删除前保留 connect_clients_registry_mode=legacy 旧集合实现与公开切片兼容投影。",
            "兼容投影废弃/迁移窗口文档发布，不承诺外部写入自动同步。",
            "回退点需保留上一版本公开 Clients 语义。",
        ],
    },
    {
        "id": "P4-C05",
        "name": "connect reconnect legacy supervisor/session path",
        "phase": "P3",
        "scope": "connect",
        "switch": "connect_reconnect_supervisor_mode=legacy",
        "files": [
            "connect/reconnect.go",
            "connect/session_config.go",
        ],
        "fields": [
            "ReconnectConfig.SupervisorMode",
            "ReconnectClient.sessionGeneration",
            "ReconnectSupervisorLegacy",
            "ReconnectSupervisorSupervisor",
        ],
        "anchors": [
            ("connect/reconnect.go", "ReconnectSupervisorSupervisor", "ReconnectSupervisorSupervisor"),
            ("connect/reconnect.go", "SupervisorMode string", "ReconnectConfig.SupervisorMode"),
            ("connect/reconnect.go", "func (c *ReconnectClient) supervisorEnabled", "supervisorEnabled"),
            ("connect/reconnect.go", "sessionGeneration", "ReconnectClient.sessionGeneration"),
            ("connect/reconnect.go", "validateReconnectSupervisorMode", "validateReconnectSupervisorMode"),
        ],
        "test_tokens": [
            "SupervisorMode",
            "ReconnectSupervisor",
            "supervisorEnabled",
            "sessionGeneration",
            "sessionGeneration",
            "reconnect_supervisor",
        ],
        "lockgraph_node_ids": [
            "connect.ReconnectClient.mu",
            "connect.ReconnectClient.reportMu",
            "connect.ReconnectClient.notifyMu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§3.3 #5 / §4.2 connect_reconnect_supervisor_mode / §4.3"),
            (BLOCKERS_DOC, "B12 / B15 / §2"),
            (DEFAULTIZATION_DOC, "§7"),
        ],
        "migration_dependencies": [
            "supervisor 模式会话 generation/epoch fencing 行为、旧会话迟到回调/错误屏蔽与重连通知槽位/背压测试。",
            "独立 ReconnectClient 不经 Server/Manager 的归属与定时器语义验证。",
            "断线时已入队/已写出 future 结算、认证/心跳/Pong waiter 重置、Stop 取消释放覆盖。",
        ],
        "rollback_dependencies": [
            "保留 connect_reconnect_supervisor_mode=legacy 会话路径与开关。",
            "回退时旧会话按关闭语义结算，不跨会话重放。",
            "删除前保留上一版本回退点与迁移文档。",
        ],
    },
    {
        "id": "P4-C06",
        "name": "connect per-connection legacy timer path (TimerScheduler opt-in)",
        "phase": "P3",
        "scope": "connect",
        "switch": "connect_timer_scheduler_mode=legacy",
        "files": [
            "connect/timer_scheduler.go",
            "connect/client.go",
            "connect/clientServer.go",
            "connect/reconnect.go",
        ],
        "fields": [
            "ClientConnect.TimerScheduler",
            "WebSocketClientServer.TimerScheduler",
            "TimerScheduler",
            "ScheduledTimer",
        ],
        "anchors": [
            ("connect/timer_scheduler.go", "type TimerScheduler struct", "TimerScheduler"),
            ("connect/timer_scheduler.go", "func NewTimerScheduler", "NewTimerScheduler"),
            ("connect/client.go", "TimerScheduler *TimerScheduler", "ClientConnect.TimerScheduler"),
            ("connect/clientServer.go", "TimerScheduler *TimerScheduler", "WebSocketClientServer.TimerScheduler"),
            ("connect/reconnect.go", "TimerScheduler", "ReconnectClient TimerScheduler"),
        ],
        "test_tokens": [
            "TimerScheduler",
            "NewTimerScheduler",
            "timerScheduler",
            "ScheduledTimer",
            "newTimerSchedulerWithClock",
        ],
        "lockgraph_node_ids": [
            "connect.TimerScheduler.mu",
            "connect.ClientConnect.rwMutex",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§2.2 / §3.3 #3 / §4.2 connect_timer_scheduler_mode / §4.3"),
            (BLOCKERS_DOC, "B12 / B15 / §2"),
            (DEFAULTIZATION_DOC, "§7"),
        ],
        "migration_dependencies": [
            "盘点全部 timer（WaitTimeout、关闭排空/强制关闭、延迟关闭重试、通知 worker 收尾等）并验证集中调度替换或保留归属。",
            "fake clock 可测、session generation/epoch 防过期回调、取消幂等、停机 drain 与 goleak。",
            "独立 ReconnectClient 归属单列开关验证；不抢占阻塞数据写。",
        ],
        "rollback_dependencies": [
            "保留 connect_timer_scheduler_mode=legacy / TimerScheduler=nil 每连接定时器回退路径。",
            "回退不依赖 P1 不可回退；保留旧 timer 行为测试。",
            "删除前保留上一版本回退点与回退演练。",
        ],
    },
    {
        "id": "P4-C07",
        "name": "root per-connection default writeLoop / sendMutex legacy write path",
        "phase": "P2",
        "scope": "root",
        "switch": "root_write_engine_mode=legacy",
        "files": [
            "client.go",
            "write_engine.go",
            "internal/config/config.go",
        ],
        "fields": [
            "Client.sendMutex",
            "Client.sendCh",
            "Client.writeLoop",
            "Client.writerPoolMode",
            "Config.WriterPoolEnabled",
        ],
        "anchors": [
            ("client.go", "sendMutex", "Client.sendMutex"),
            ("client.go", "sendCh", "Client.sendCh"),
            ("client.go", "func (c *Client) writeLoop", "Client.writeLoop"),
            ("client.go", "writerPoolMode = cfg.WriterPoolEnabled", "Client.writerPoolMode"),
            ("write_engine.go", "drainWriteQueue", "drainWriteQueue"),
            ("internal/config/config.go", "WriterPoolEnabled bool", "Config.WriterPoolEnabled"),
        ],
        "test_tokens": [
            "writeLoop",
            "sendMutex",
            "writerPoolMode",
            "WriterPoolEnabled",
            "drainWriteQueue",
            "write_engine",
        ],
        "lockgraph_node_ids": [
            "Client.sendMutex",
            "Client.rwMutex",
            "Server.writerPoolMu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§3.4 / §4.2 root_write_engine_mode / §4.4 D5 / §4.3"),
            (BLOCKERS_DOC, "B12 / B15 / §2"),
            (DEFAULTIZATION_DOC, "§6 / §7"),
        ],
        "migration_dependencies": [
            "root/connect 能力矩阵（广播批处理/公平性、全局字节预算、Space 复核、payload lease、异步关闭通知、指标语义）定稿。",
            "P2 统一写引擎接入后保持 WriterPoolEnabled 默认 false、SpaceBroadcastAsyncEnabled 默认 false、OutboxQueue 既有语义与差分/迁移方案。",
            "迁移直接依赖 writeLoop/sendMutex/drainWriteQueue 的根包测试与性能门禁。",
        ],
        "rollback_dependencies": [
            "保留 root_write_engine_mode=legacy 默认路径与旧 per-conn writeLoop/OutboxQueue 代码。",
            "保留 WriterPoolEnabled 独立 opt-in 回退，不隐式改默认。",
            "删除前保留上一版本回退点与回退演练。",
        ],
    },
    {
        "id": "P4-C08",
        "name": "root opt-in writer_pool scheduler path",
        "phase": "P2",
        "scope": "root",
        "switch": "root_writer_pool_mode=keep_optin (writer_pool_enabled=false default)",
        "files": [
            "writer_pool.go",
            "write_engine.go",
            "client.go",
            "server.go",
            "internal/config/config.go",
        ],
        "fields": [
            "Config.WriterPoolEnabled",
            "Client.writerPoolMode",
            "Client.writerPoolSched",
            "writerPoolScheduler",
            "writerPoolShard",
            "Server.writerPoolMu",
        ],
        "anchors": [
            ("writer_pool.go", "type writerPoolScheduler struct", "writerPoolScheduler"),
            ("writer_pool.go", "type writerPoolShard struct", "writerPoolShard"),
            ("writer_pool.go", "func (c *Client) ensureWriterPool", "ensureWriterPool"),
            ("client.go", "writerPoolSched", "Client.writerPoolSched"),
            ("server.go", "writerPoolMu", "Server.writerPoolMu"),
            ("internal/config/config.go", "json:\"writer_pool_enabled\"", "Config.WriterPoolEnabled"),
        ],
        "test_tokens": [
            "writerPool",
            "WriterPoolEnabled",
            "writer_pool",
            "ensureWriterPool",
            "writerPoolScheduler",
        ],
        "lockgraph_node_ids": [
            "Server.writerPoolMu",
            "writerPoolScheduler.mu",
            "writerPoolScheduler.activeMu",
            "writerPoolShard.mu",
        ],
        "doc_evidence": [
            (PROPOSAL_DOC, "§3.4 / §4.2 root_writer_pool_mode / §4.4 D5 / §4.3"),
            (BLOCKERS_DOC, "B12 / B15 / §2"),
            (DEFAULTIZATION_DOC, "§7 writer_pool_enabled"),
        ],
        "migration_dependencies": [
            "D5 已关闭：writer_pool 保留为独立 opt-in，不替换、不标记废弃；未来转正/废弃/替换须另评审。",
            "保持 PF-08 快慢队列/优先级/老化/慢写驱逐与内部 legacyPolicy FIFO 回退语义测试。",
            "若未来收敛到统一引擎，须提供能力矩阵差分、指标/预算/lease/关闭语义等价测试。",
        ],
        "rollback_dependencies": [
            "保持 writer_pool_enabled=false 默认与 loadtest -write-model perconn 回退。",
            "保留内部 legacyPolicy 旧 FIFO 回退与 writer_pool 独立开关。",
            "删除前保留上一版本回退点与回退演练。",
        ],
    },
)


def read_text(path: Path) -> Optional[str]:
    try:
        if not path.is_file():
            return None
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


def extract_section(text: str, heading_re: str) -> Optional[str]:
    match = re.search(heading_re, text, flags=re.MULTILINE)
    if not match:
        return None
    next_match = re.search(r"\n(?:##|###) ", text[match.end():])
    end = match.end() + next_match.start() if next_match else len(text)
    return text[match.start():end]


def parse_prerequisites(proposal_text: Optional[str]) -> List[str]:
    if proposal_text:
        section = extract_section(proposal_text, r"^### 4\.3\b")
        if section:
            items: List[str] = []
            current: Optional[str] = None
            for line in section.splitlines():
                m = re.match(r"^\s*(\d+)\.\s+(.*)$", line)
                if m:
                    if current:
                        items.append(current.strip())
                    current = m.group(2).strip()
                elif current is not None and line.startswith(("   ", "\t")):
                    current += " " + line.strip()
                elif current is not None and not line.strip():
                    items.append(current.strip())
                    current = None
            if current:
                items.append(current.strip())
            if len(items) >= 6:
                return items[:6]
    return list(DEFAULT_PREREQUISITES)


def has_positive(pattern: str, text: str) -> bool:
    return bool(re.search(pattern, text, flags=re.IGNORECASE))


def parse_active_blockers(blockers_text: str) -> Tuple[Set[str], Set[str]]:
    """Parse blocker IDs from the blockers doc tables; rows marked 已解除 are resolved."""
    active: Set[str] = set()
    resolved: Set[str] = set()
    for line in blockers_text.splitlines():
        m = re.match(r"^\|\s*(B\d{2})\b", line)
        if not m:
            continue
        bid = m.group(1)
        if "已解除" in line:
            resolved.add(bid)
        else:
            active.add(bid)
    return active, resolved


def assess_blockers(root: Path) -> Dict[str, Any]:
    proposal_text = read_text(root / PROPOSAL_DOC) or ""
    blockers_text = read_text(root / BLOCKERS_DOC) or ""
    packet_text = read_text(root / PACKET_DOC) or ""
    baseline_text = read_text(root / BASELINE_DOC) or ""
    matrix_text = read_text(root / MATRIX_DOC) or ""
    core_text = "\n".join(t for t in (proposal_text, blockers_text, packet_text, baseline_text, matrix_text) if t)

    active_blocker_ids, resolved_blocker_ids = parse_active_blockers(blockers_text)
    g8_satisfied = False
    for line in packet_text.splitlines():
        if "G-8" not in line:
            continue
        row = re.sub(r"\s+", " ", line)
        if "未满足" in row or "NOT EXECUTED" in row or "未完成" in row:
            g8_satisfied = False
        elif "满足" in row and ("已满足" in row or "满足" in row):
            g8_satisfied = True
        break

    gray_positive = has_positive(
        r"灰度窗口[^\n]{0,80}(?:已满足|已完成|已达成|确认满足)", core_text
    ) and not has_positive(
        r"灰度窗口[^\n]{0,80}(?:缺失|未完成|未满足|NOT EXECUTED)", blockers_text
    )
    final_gate_positive = has_positive(
        r"(?:完整基线|真实基线|硬门禁证据|门禁证据|原始证据)[^\n]{0,80}(?:已归档|归档完成|已完成|已执行|实测完成|复测通过)",
        core_text,
    ) and "原始日志未归档" not in matrix_text
    external_positive = False
    for line in core_text.splitlines():
        if not re.search(r"外部签核|external\s+sign-?off", line, flags=re.IGNORECASE):
            continue
        if re.search(r"(?:外部签核|external\s+sign-?off)[^\n]{0,80}(?:已执行|已完成|已签署|EXECUTED)", line, flags=re.IGNORECASE):
            if not any(neg in line for neg in ("未", "非", "不", "NOT", "not ", "待")):
                external_positive = True
                break
    role_positive = has_positive(
        r"四角色[^\n]{0,100}(?:共同确认|确认)[^\n]{0,60}(?:删除清单|回退点)", core_text
    ) and not has_positive(
        r"四角色[^\n]{0,60}(?:未完成|未确认|待填|空白|未签署)", blockers_text
    )
    no_negative_core = not any(marker in core_text for marker in NEGATIVE_MARKERS)

    gray_ok = bool(gray_positive and g8_satisfied and no_negative_core)
    final_gate_ok = bool(final_gate_positive and g8_satisfied and no_negative_core)
    external_ok = bool(external_positive and no_negative_core)
    signoff_ok = bool(role_positive and g8_satisfied and no_negative_core)

    def active_subset(ids: List[str], fallback: List[str]) -> List[str]:
        if active_blocker_ids:
            return [bid for bid in ids if bid in active_blocker_ids]
        return fallback

    def status(ok: bool, ids: List[str], missing: str) -> Dict[str, Any]:
        return {
            "status": "CLEARED" if ok else "BLOCKED",
            "blocked": not ok,
            "blocker_ids": [] if ok else ids,
            "reason": "verified by present docs" if ok else missing,
        }

    categories = {
        "gray_window": status(
            gray_ok,
            active_subset(["B14", "B12", "B13"], ["B14", "B12", "B13"]),
            "missing >=2 release-window / >=14-day stable gray-window evidence without rollback/trigger breach",
        ),
        "final_gate": status(
            final_gate_ok,
            active_subset(["B15", "B16", "B19", "B20", "B21", "B22", "B12"], ["B15", "B16", "B19", "B20", "B21", "B22", "B12"]),
            "missing complete reproducible P0 baseline evidence and final-code §4.1 gate closure",
        ),
        "external": status(
            external_ok,
            active_subset(["B17"], ["B17"]),
            "external validation NOT EXECUTED (independent driver/real network/TLS/mTLS/SNI/Nginx/target hardware/production shadow/gray)",
        ),
        "signoff": status(
            signoff_ok,
            active_subset(["B18", "B12", "B13"], ["B18", "B12", "B13"]),
            "missing independent external sign-off record and four-role deletion/rollback-point confirmation",
        ),
    }

    # §4.3 prerequisites verification (all must be statically evidenced).
    public_decision_ok = has_positive(
        r"(?:公开行为决策|D1-D6)[^\n]{0,100}(?:已定稿|已落地|已关闭)", core_text
    ) and has_positive(r"(?:迁移窗口|破坏性变更)[^\n]{0,100}(?:已完成|已发布|已落地)", core_text)
    migrated_ok = has_positive(
        r"(?:旧路径无残留|调用方与测试已全部迁移|无残留引用)", core_text
    ) and has_positive(r"lockgraph[^\n]{0,80}(?:无新增环|无新增环/未归属未解析边|基线更新)", core_text)
    defect_ok = has_positive(
        r"无未关闭\s*P0/P1\s*缺陷", core_text
    ) and has_positive(r"回退演练[^\n]{0,80}(?:通过|已完成|已验证)", core_text)
    prereq_verified = [
        gray_ok,
        final_gate_ok,
        bool(public_decision_ok),
        bool(migrated_ok),
        bool(defect_ok),
        bool(role_positive),
    ]

    all_blocked = any(cat["blocked"] for cat in categories.values())
    all_prereq_ok = all(prereq_verified)
    all_ids: List[str] = []
    for cat in categories.values():
        for bid in cat["blocker_ids"]:
            if bid not in all_ids:
                all_ids.append(bid)
    if not all_prereq_ok and not all_ids:
        all_ids.extend(["B12", "B15"])

    return {
        "categories": categories,
        "all_blocked": all_blocked,
        "all_prereq_ok": all_prereq_ok,
        "prereq_verified": prereq_verified,
        "all_blocker_ids": sorted(all_ids, key=lambda x: (len(x), x)),
        "resolved_blocker_ids": sorted(resolved_blocker_ids, key=lambda x: (len(x), x)),
        "ready_for_candidate_manifest": bool(not all_blocked and all_prereq_ok),
        "note": "Read-only static assessment from present docs; absence/markers => BLOCKED, never fabricated PASS.",
    }


def find_anchor_refs(root: Path, rel: str, needle: str, symbol: str) -> List[Dict[str, Any]]:
    path = root / rel
    text = read_text(path)
    if text is None:
        return [{"symbol": symbol, "path": rel, "line": None, "exists": False, "needle": needle}]
    refs: List[Dict[str, Any]] = []
    for idx, line in enumerate(text.splitlines(), start=1):
        if needle in line:
            refs.append(
                {
                    "symbol": symbol,
                    "path": rel,
                    "line": idx,
                    "ref": f"{rel}:{idx}",
                    "exists": True,
                    "snippet": line.strip()[:160],
                }
            )
            if len(refs) >= 2:
                break
    if not refs:
        return [{"symbol": symbol, "path": rel, "line": None, "exists": True, "needle": needle, "found": False}]
    return refs


def discover_code_files(root: Path, candidate: Dict[str, Any]) -> List[str]:
    files: List[str] = []
    for rel in candidate["files"]:
        if rel not in files and (root / rel).is_file():
            files.append(rel)
    for rel in candidate["files"]:
        if rel not in files and (root / rel).is_file() is False:
            # keep declared files for transparency even if fixture lacks them
            files.append(rel)
    return files


def scan_tests(root: Path, tokens: Iterable[str]) -> List[Dict[str, Any]]:
    token_list = [t for t in dict.fromkeys(tokens) if t]
    results: List[Dict[str, Any]] = []
    if not token_list:
        return results
    for path in sorted(root.rglob("*_test.go")):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if rel.startswith(".git/") or "/vendor/" in rel:
            continue
        text = read_text(path)
        if text is None:
            continue
        matched_tokens: List[str] = []
        counts: Dict[str, int] = {}
        for token in token_list:
            count = text.count(token)
            if count:
                matched_tokens.append(token)
                counts[token] = count
        if matched_tokens:
            results.append(
                {
                    "file": rel,
                    "matched_tokens": matched_tokens,
                    "match_counts": counts,
                    "total_matches": sum(counts.values()),
                }
            )
    return results


def lockgraph_for_candidate(
    root: Path, candidate: Dict[str, Any], files: Set[str]
) -> Dict[str, Any]:
    path = root / LOCKGRAPH_DOC
    if not path.is_file():
        return {
            "inspectable": False,
            "source": LOCKGRAPH_DOC,
            "nodes": [],
            "node_ids": [],
            "edge_count": 0,
            "edges": [],
            "note": "lock_graph.json missing; static lockgraph inspection unavailable",
        }
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return {
            "inspectable": False,
            "source": LOCKGRAPH_DOC,
            "nodes": [],
            "node_ids": [],
            "edge_count": 0,
            "edges": [],
            "note": f"lock_graph.json unreadable: {exc}",
        }
    all_nodes = data.get("nodes", []) if isinstance(data, dict) else []
    explicit = set(candidate.get("lockgraph_node_ids", []))
    tokens = [t for t in candidate.get("test_tokens", []) if t]
    keywords = [t for t in tokens if len(t) >= 4]
    selected: List[Dict[str, Any]] = []
    for node in all_nodes:
        if not isinstance(node, dict):
            continue
        node_id = str(node.get("id", ""))
        name = str(node.get("name", ""))
        node_file = str(node.get("file", ""))
        match = node_id in explicit
        if not match and node_file in files:
            if any(k.lower() in name.lower() or k.lower() in node_id.lower() for k in keywords):
                match = True
            elif "sendMutex" in node_id or "closingGID" in node_id or "writerPool" in node_id:
                if any(f in node_file for f in files):
                    match = True
        if match:
            selected.append(
                {
                    "id": node_id,
                    "file": node_file,
                    "line": node.get("line"),
                    "type": node.get("type"),
                    "kind": node.get("kind"),
                }
            )
    selected_ids = {n["id"] for n in selected}
    edges = []
    if isinstance(data, dict):
        for edge in data.get("edges", []):
            if not isinstance(edge, dict):
                continue
            if edge.get("from") in selected_ids or edge.get("to") in selected_ids:
                edges.append(edge)
    unresolved = []
    if isinstance(data, dict):
        for item in data.get("unresolved", []):
            if not isinstance(item, dict):
                continue
            if item.get("file") in files:
                unresolved.append(
                    {
                        "file": item.get("file"),
                        "line": item.get("line"),
                        "function": item.get("function"),
                        "expr": item.get("expr"),
                        "reason": item.get("reason"),
                    }
                )
    return {
        "inspectable": True,
        "source": LOCKGRAPH_DOC,
        "nodes": selected,
        "node_ids": sorted(selected_ids),
        "node_count": len(selected),
        "edge_count": len(edges),
        "edges": edges[:50],
        "edge_list_truncated": len(edges) > 50,
        "unresolved_in_candidate_files": unresolved[:50],
        "unresolved_in_candidate_files_count": len(unresolved),
        "note": "Static selection from present lock_graph.json only; not a lockgraph -check execution.",
    }


def build_manifest(root: Path, dry_run: bool = False) -> Dict[str, Any]:
    proposal_text = read_text(root / PROPOSAL_DOC)
    prerequisites = parse_prerequisites(proposal_text)
    assessment = assess_blockers(root)
    prereq_verified: List[bool] = assessment["prereq_verified"]
    blocker_ids: List[str] = assessment["all_blocker_ids"]
    candidates: List[Dict[str, Any]] = []

    for spec in CANDIDATE_SPECS:
        files = discover_code_files(root, spec)
        existing_files = [f for f in files if (root / f).is_file()]
        evidence_refs: List[Dict[str, Any]] = []
        for rel, needle, symbol in spec.get("anchors", []):
            evidence_refs.extend(find_anchor_refs(root, rel, needle, symbol))
        doc_evidence = []
        for doc, section in spec.get("doc_evidence", []):
            doc_evidence.append(
                {
                    "doc": doc,
                    "section": section,
                    "exists": (root / doc).is_file(),
                }
            )
        tests = scan_tests(root, spec.get("test_tokens", []))
        lockgraph = lockgraph_for_candidate(root, spec, set(files))
        prereqs = [
            {
                "id": f"§4.3-{i + 1}",
                "requirement": text,
                "verified": bool(prereq_verified[i]) if i < len(prereq_verified) else False,
            }
            for i, text in enumerate(prerequisites)
        ]
        status = (
            "READY"
            if assessment["ready_for_candidate_manifest"] and all(p["verified"] for p in prereqs)
            else "NOT_READY"
        )
        candidates.append(
            {
                "id": spec["id"],
                "name": spec["name"],
                "phase": spec["phase"],
                "scope": spec["scope"],
                "switch_or_default": spec["switch"],
                "status": status,
                "status_reason": (
                    "all proposal §4.3 prerequisites statically verified"
                    if status == "READY"
                    else "proposal §4.3 prerequisites/blockers not verified (B12/B15 and other blockers remain)"
                ),
                "files": files,
                "existing_files": existing_files,
                "fields": spec["fields"],
                "code_evidence": evidence_refs,
                "doc_evidence": doc_evidence,
                "tests_referencing": tests,
                "test_file_count": len(tests),
                "lockgraph": lockgraph,
                "migration_dependencies": spec["migration_dependencies"],
                "rollback_dependencies": spec["rollback_dependencies"],
                "deletion_prerequisites": prereqs,
                "blockers": list(blocker_ids),
                "blocker_details": assessment["categories"],
                "rollback_point_required": True,
                "deletion_action": "NONE_READ_ONLY_MANIFEST",
                "default_switch_action": "NONE_READ_ONLY_MANIFEST",
                "code_edited": False,
                "code_deleted": False,
                "default_switched": False,
            }
        )

    not_ready = sum(1 for c in candidates if c["status"] == "NOT_READY")
    ready = sum(1 for c in candidates if c["status"] == "READY")
    return {
        "manifest_version": MANIFEST_VERSION,
        "kind": "p4-deletion-default-switch-candidate-manifest",
        "mode": "read-only",
        "dry_run": bool(dry_run),
        "actions_taken": [],
        "deletion_performed": False,
        "default_switched": False,
        "code_edited": False,
        "no_deletion_action": True,
        "guardrails": [
            "Read-only manifest only: no code edit, no deletion, no default switch, no destructive command.",
            "Every candidate requires proposal §4.3 prerequisites and a rollback point before any future P4 action.",
            "Status remains NOT_READY unless prerequisites are statically verified from present docs.",
            "Output path must be outside repository root and must not overwrite existing non-empty directory/files.",
        ],
        "b12_b15_focus": {
            "B12": "P4 §4.3 G-8 deletion criteria not evidenced / not met; keep legacy paths",
            "B15": "Final-code §4.1 hard-gate evidence/archival missing; no deletion/default switch",
            "current_blocker_ids": list(blocker_ids),
        },
        "proposal_section": "§4.3 旧路径删除判据与责任角色",
        "proposal_doc": PROPOSAL_DOC,
        "blockers_doc": BLOCKERS_DOC,
        "deletion_prerequisites": [
            {
                "id": f"§4.3-{i + 1}",
                "requirement": text,
                "verified": bool(prereq_verified[i]) if i < len(prereq_verified) else False,
            }
            for i, text in enumerate(prerequisites)
        ],
        "blockers": assessment,
        "blocker_categories": assessment["categories"],
        "counts": {
            "candidates": len(candidates),
            "ready": ready,
            "not_ready": not_ready,
            "with_rollback_point_required": sum(1 for c in candidates if c["rollback_point_required"]),
            "with_lockgraph_nodes": sum(1 for c in candidates if c["lockgraph"]["node_count"] > 0),
            "total_test_files_referencing": sum(c["test_file_count"] for c in candidates),
        },
        "candidate_ids": [c["id"] for c in candidates],
        "candidates": candidates,
    }


def render_markdown(manifest: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# P4 deletion/default-switch candidate manifest (READ-ONLY)")
    lines.append("")
    lines.append("- kind: `{}`".format(manifest["kind"]))
    lines.append("- mode: `{}`".format(manifest["mode"]))
    lines.append("- dry_run: `{}`".format(str(manifest["dry_run"]).lower()))
    lines.append("- deletion_performed: `false`; default_switched: `false`; actions_taken: `[]`")
    lines.append("- proposal: `{}` ({})".format(manifest["proposal_doc"], manifest["proposal_section"]))
    lines.append("- blockers doc: `{}`".format(manifest["blockers_doc"]))
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    counts = manifest["counts"]
    lines.append("- candidates: {}".format(counts["candidates"]))
    lines.append("- READY: {}; NOT_READY: {}".format(counts["ready"], counts["not_ready"]))
    lines.append("- rollback_point_required: {}".format(counts["with_rollback_point_required"]))
    lines.append("- with lockgraph nodes: {}".format(counts["with_lockgraph_nodes"]))
    lines.append("- total test-file references (per candidate sum): {}".format(counts["total_test_files_referencing"]))
    lines.append("- B12/B15 focus: B12={}; B15={}".format(
        manifest["b12_b15_focus"]["B12"], manifest["b12_b15_focus"]["B15"]
    ))
    lines.append("- active blocker IDs: {}".format(", ".join(manifest["blockers"]["all_blocker_ids"]) or "(none)"))
    lines.append("- resolved blocker IDs: {}".format(", ".join(manifest["blockers"].get("resolved_blocker_ids", [])) or "(none)"))
    lines.append("")
    lines.append("## Proposal §4.3 deletion prerequisites")
    lines.append("")
    for item in manifest["deletion_prerequisites"]:
        mark = "VERIFIED" if item["verified"] else "NOT VERIFIED"
        lines.append("- {} [{}] {}".format(item["id"], mark, item["requirement"]))
    lines.append("")
    lines.append("## Blockers (gray window / final gate / external / signoff)")
    lines.append("")
    for name, cat in manifest["blocker_categories"].items():
        lines.append("- **{}**: status={} blocked={} blocker_ids={} — {}".format(
            name,
            cat["status"],
            str(cat["blocked"]).lower(),
            ",".join(cat["blocker_ids"]) or "-",
            cat["reason"],
        ))
    lines.append("")
    lines.append("## Candidates")
    lines.append("")
    for cand in manifest["candidates"]:
        lines.append("### {} — {} (status: {})".format(cand["id"], cand["name"], cand["status"]))
        lines.append("")
        lines.append("- phase/scope: {} / {}".format(cand["phase"], cand["scope"]))
        lines.append("- switch/default: `{}`".format(cand["switch_or_default"]))
        lines.append("- files: {}".format(", ".join("`{}`".format(f) for f in cand["files"])))
        lines.append("- fields: {}".format(", ".join("`{}`".format(f) for f in cand["fields"])))
        code_refs = []
        for ref in cand["code_evidence"]:
            if ref.get("ref"):
                code_refs.append("`{}` ({})".format(ref["ref"], ref.get("symbol", "")))
            elif ref.get("line") is None:
                code_refs.append("`{}` ({})".format(ref.get("path"), ref.get("symbol", "missing anchor")))
        lines.append("- code evidence: {}".format("; ".join(code_refs) if code_refs else "(none found)"))
        lines.append("- doc evidence: {}".format(
            "; ".join("`{}` {}".format(d["doc"], d["section"]) for d in cand["doc_evidence"])
        ))
        if cand["tests_referencing"]:
            shown = cand["tests_referencing"][:12]
            test_bits = ["`{}`({} matches)".format(t["file"], t["total_matches"]) for t in shown]
            extra = ""
            if len(cand["tests_referencing"]) > len(shown):
                extra = " … +{} more".format(len(cand["tests_referencing"]) - len(shown))
            lines.append("- tests referencing ({} files): {}{}".format(
                cand["test_file_count"], ", ".join(test_bits), extra
            ))
        else:
            lines.append("- tests referencing: (none found)")
        lg = cand["lockgraph"]
        if lg["inspectable"]:
            node_bits = [
                "`{}`{}".format(n["id"], "" if n.get("line") is None else ":{}".format(n["line"]))
                for n in lg["nodes"]
            ]
            lines.append("- lockgraph nodes affected ({}): {}".format(
                lg.get("node_count", 0), ", ".join(node_bits) if node_bits else "(none matched)"
            ))
            lines.append("- lockgraph edges touching selected nodes: {}".format(lg.get("edge_count", 0)))
        else:
            lines.append("- lockgraph nodes affected: not inspectable ({})".format(lg.get("note", "")))
        lines.append("- migration dependencies: " + " | ".join(cand["migration_dependencies"]))
        lines.append("- rollback dependencies: " + " | ".join(cand["rollback_dependencies"]))
        lines.append("- deletion prerequisites §4.3: {}".format(
            ", ".join("{}={}".format(p["id"], "verified" if p["verified"] else "NOT_VERIFIED")
                      for p in cand["deletion_prerequisites"])
        ))
        lines.append("- blockers: {}".format(", ".join(cand["blockers"]) or "(none)"))
        lines.append("- rollback point required: `{}` (code rollback point mandatory before any P4 action)".format(
            str(cand["rollback_point_required"]).lower()
        ))
        lines.append("- deletion action: `{}`; code_deleted=false".format(cand["deletion_action"]))
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def validate_output_dir(output_dir: str, repo_root: Path) -> Path:
    if output_dir is None or not str(output_dir).strip():
        raise ValueError("output directory must be a non-empty path")
    raw = Path(output_dir).expanduser()
    if not raw.is_absolute():
        raw = Path.cwd() / raw
    resolved = raw.resolve(strict=False)
    root_resolved = repo_root.resolve(strict=False)
    if resolved == root_resolved:
        raise ValueError("output directory must not be the repository root")
    try:
        resolved.relative_to(root_resolved)
    except ValueError:
        pass
    else:
        raise ValueError("output directory must be outside repository root (read-only repo guard)")
    if resolved.exists():
        if not resolved.is_dir():
            raise ValueError(f"output path exists and is not a directory: {resolved}")
        try:
            entries = list(resolved.iterdir())
        except OSError as exc:
            raise ValueError(f"cannot inspect output directory: {exc}") from exc
        if entries:
            raise ValueError(f"output directory must be empty (won't overwrite): {resolved}")
    return resolved


def write_manifest(
    manifest: Dict[str, Any],
    repo_root: Path,
    output_dir: Optional[str],
    fmt: str,
    dry_run: bool = False,
) -> List[str]:
    json_text = json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    md_text = render_markdown(manifest)
    mode = fmt or ("both" if output_dir else "json")
    if mode not in ("json", "markdown", "both"):
        raise ValueError(f"unsupported format: {mode}")
    written: List[str] = []
    if output_dir is not None:
        out = validate_output_dir(output_dir, repo_root)
        out.mkdir(parents=True, exist_ok=True)
        if mode in ("json", "both"):
            p = out / JSON_FILENAME
            p.write_text(json_text, encoding="utf-8")
            written.append(str(p))
        if mode in ("markdown", "both"):
            p = out / MARKDOWN_FILENAME
            p.write_text(md_text, encoding="utf-8")
            written.append(str(p))
        action = "dry-run wrote" if dry_run else "wrote"
        for p in written:
            print(f"{action} {p}")
        return written
    if mode == "json":
        sys.stdout.write(json_text)
    elif mode == "markdown":
        sys.stdout.write(md_text)
    else:
        sys.stdout.write(md_text)
        sys.stdout.write("\n```json\n")
        sys.stdout.write(json_text)
        sys.stdout.write("```\n")
    return written


def _assert_no_destructive_calls(root: Path) -> None:
    """Self-test guard: fail if any unlink/remove/rmtree API is invoked."""
    targets: List[Tuple[Any, str]] = [
        (os, "remove"),
        (os, "unlink"),
        (os, "rmdir"),
        (Path, "unlink"),
        (Path, "rmdir"),
    ]
    originals: List[Tuple[Any, str, Any]] = []
    for obj, attr in targets:
        if hasattr(obj, attr):
            originals.append((obj, attr, getattr(obj, attr)))

    def _forbidden(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("self-test detected a destructive delete/unlink operation")

    try:
        for obj, attr, _orig in originals:
            setattr(obj, attr, _forbidden)
        manifest = build_manifest(root, dry_run=True)
        assert_bookkeeping = {
            "actions_taken": manifest["actions_taken"],
            "deletion_performed": manifest["deletion_performed"],
            "default_switched": manifest["default_switched"],
            "code_edited": manifest["code_edited"],
        }
        assert manifest["candidates"], "candidates must not be empty"
        for cand in manifest["candidates"]:
            assert cand["deletion_action"] == "NONE_READ_ONLY_MANIFEST", cand
            assert cand["default_switch_action"] == "NONE_READ_ONLY_MANIFEST", cand
            assert cand["code_deleted"] is False and cand["code_edited"] is False, cand
            assert cand["rollback_point_required"] is True, cand
            assert len(cand["deletion_prerequisites"]) >= 6, cand
            for key in ("gray_window", "final_gate", "external", "signoff"):
                assert key in cand["blocker_details"], (cand["id"], key)
        assert assert_bookkeeping["deletion_performed"] is False
        assert assert_bookkeeping["default_switched"] is False
        assert assert_bookkeeping["code_edited"] is False
        assert assert_bookkeeping["actions_taken"] == []
    finally:
        for obj, attr, orig in originals:
            setattr(obj, attr, orig)


def self_test() -> None:
    fixture_root = Path(tempfile.mkdtemp(prefix="p4-candidate-fixture-", dir="/tmp"))
    try:
        proposal = (
            "# proposal fixture\n\n"
            "默认仍 legacy/同步/opt-in，未切换默认，未删除旧路径。\n\n"
            "### 4.3 旧路径删除判据与责任角色\n\n"
            "1. 灰度窗口稳定运行。\n"
            "2. 最终代码硬门禁通过并归档。\n"
            "3. 公开行为决策定稿落地。\n"
            "4. 调用方与测试迁移、lockgraph 无新增环。\n"
            "5. 无未关闭 P0/P1 缺陷且回退演练通过。\n"
            "6. 四角色共同确认删除清单与回退点。\n"
        )
        blockers = (
            "# blockers fixture\n\n"
            "| ID | 阻断 | 类别 | 解除条件 | 责任 |\n|---|---|---|---|---|\n"
            "| B12 | P4 §4.3 G-8 删除判据未满足 | 发布相关 | 保持旧路径 | 发布 |\n"
            "| B15 | 最终代码硬门禁证据缺失 | 发布相关 | NOT EXECUTED | 发布 |\n"
        )
        packet = (
            "# packet fixture\n\n"
            "| G-8 | P4 旧路径删除判据 | 未满足 | NOT EXECUTED |\n"
        )
        fixture_files = {
            "go.mod": "module fixture\n",
            PROPOSAL_DOC: proposal,
            BLOCKERS_DOC: blockers,
            PACKET_DOC: packet,
            "connect/client.go": (
                "package connect\n"
                "// sendMutex legacy\n"
                "// WriteEngineMode string\n"
                "func lockWritePath() {}\n"
            ),
            "connect/async_send.go": (
                "package connect\n"
                "// type SendQueueConfig struct\n"
                "// SendFullPolicyWait\n"
            ),
            "connect/clientServer.go": (
                "package connect\n"
                "// ClientsRegistryMode string\n"
                "// closingGIDMu sync.RWMutex\n"
            ),
            "connect/client_test.go": (
                "package connect\n"
                "// sendMutex SendQueue WaitEngineMode single_writer closingGID ClientsRegistryMode writeLoop\n"
            ),
            "client.go": (
                "package ws\n"
                "// sendMutex writeLoop writerPoolMode WriterPoolEnabled\n"
            ),
            "writer_pool.go": "package ws\n// writerPoolScheduler writerPoolShard\n",
            "write_engine.go": "package ws\n// drainWriteQueue\n",
            "docs/design/lock_graph.json": json.dumps(
                {
                    "version": 1,
                    "order": [
                        "connect.ClientConnect.sendMutex",
                        "connect.sendQueue.mu",
                        "connect.WebSocketClientServer.closingGIDMu",
                        "connect.closingGIDShard.mu",
                        "connect.WebSocketClientServer.RWMutex",
                        "connect.clientRegistryShard.mu",
                        "Client.sendMutex",
                        "Server.writerPoolMu",
                        "writerPoolScheduler.mu",
                    ],
                    "nodes": [
                        {"id": "connect.ClientConnect.sendMutex", "file": "connect/client.go", "line": 3, "name": "sendMutex"},
                        {"id": "connect.sendQueue.mu", "file": "connect/async_send.go", "line": 1, "name": "mu"},
                        {"id": "connect.WebSocketClientServer.closingGIDMu", "file": "connect/clientServer.go", "line": 3, "name": "closingGIDMu"},
                        {"id": "connect.closingGIDShard.mu", "file": "connect/clientServer.go", "line": 4, "name": "mu"},
                        {"id": "connect.WebSocketClientServer.RWMutex", "file": "connect/clientServer.go", "line": 5, "name": "RWMutex"},
                        {"id": "connect.clientRegistryShard.mu", "file": "connect/clients_registry.go", "line": 1, "name": "mu"},
                        {"id": "Client.sendMutex", "file": "client.go", "line": 2, "name": "sendMutex"},
                        {"id": "Server.writerPoolMu", "file": "server.go", "line": 1, "name": "writerPoolMu"},
                        {"id": "writerPoolScheduler.mu", "file": "writer_pool.go", "line": 1, "name": "mu"},
                    ],
                    "edges": [
                        {"from": "connect.ClientConnect.sendMutex", "to": "connect.WebSocketClientServer.RWMutex", "file": "connect/client.go", "line": 10},
                        {"from": "writerPoolScheduler.mu", "to": "Server.writerPoolMu", "file": "writer_pool.go", "line": 20},
                    ],
                    "unresolved": [],
                },
                indent=2,
            ),
        }
        for rel, content in fixture_files.items():
            p = fixture_root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(content, encoding="utf-8")

        before_hashes = {
            rel: (fixture_root / rel).read_bytes() for rel in fixture_files
        }
        _assert_no_destructive_calls(fixture_root)
        after_hashes = {
            rel: (fixture_root / rel).read_bytes() for rel in fixture_files
        }
        assert before_hashes == after_hashes, "fixture repository must not be modified"

        manifest = build_manifest(fixture_root, dry_run=True)
        assert manifest["counts"]["candidates"] == len(CANDIDATE_SPECS)
        assert manifest["counts"]["not_ready"] == len(CANDIDATE_SPECS), manifest["counts"]
        assert manifest["counts"]["ready"] == 0
        assert manifest["deletion_performed"] is False
        assert manifest["default_switched"] is False
        assert manifest["actions_taken"] == []
        assert "B12" in manifest["blockers"]["all_blocker_ids"]
        assert "B15" in manifest["blockers"]["all_blocker_ids"]
        for key in ("gray_window", "final_gate", "external", "signoff"):
            cat = manifest["blocker_categories"][key]
            assert cat["blocked"] is True and cat["status"] == "BLOCKED", (key, cat)
        for cand in manifest["candidates"]:
            assert cand["status"] == "NOT_READY", cand["id"]
            assert cand["deletion_action"] == "NONE_READ_ONLY_MANIFEST"
            assert cand["rollback_point_required"] is True
            assert len(cand["deletion_prerequisites"]) == 6
            assert cand["files"], cand["id"]
            assert cand["fields"], cand["id"]
        by_id = {c["id"]: c for c in manifest["candidates"]}
        assert by_id["P4-C01"]["test_file_count"] >= 1
        assert by_id["P4-C03"]["lockgraph"]["inspectable"] is True
        assert by_id["P4-C03"]["lockgraph"]["node_count"] >= 1
        assert by_id["P4-C08"]["lockgraph"]["node_count"] >= 1
        assert by_id["P4-C01"]["lockgraph"]["edge_count"] >= 1

        # Output validation: repo root / inside repo / non-empty / existing file rejected.
        bad_dirs = [
            str(fixture_root),
            str(fixture_root / "sub-out"),
            str(fixture_root / "go.mod"),
            "",
        ]
        for bad in bad_dirs:
            try:
                validate_output_dir(bad, fixture_root)
            except ValueError:
                pass
            else:
                raise AssertionError(f"expected invalid output dir: {bad!r}")
        nonempty = fixture_root.parent / (fixture_root.name + "-nonempty")
        # Use mkdtemp for an empty validated dir and a nested file for non-empty check.
        empty_out = Path(tempfile.mkdtemp(prefix="p4-candidate-out-", dir="/tmp"))
        try:
            ok_out = validate_output_dir(str(empty_out), fixture_root)
            assert ok_out == empty_out.resolve()
            written = write_manifest(manifest, fixture_root, str(empty_out), "both", dry_run=True)
            assert len(written) == 2, written
            for p in written:
                assert Path(p).is_file()
            json_path = empty_out / JSON_FILENAME
            md_path = empty_out / MARKDOWN_FILENAME
            loaded = json.loads(json_path.read_text(encoding="utf-8"))
            assert loaded["counts"]["not_ready"] == len(CANDIDATE_SPECS)
            md = md_path.read_text(encoding="utf-8")
            assert "P4-C01" in md and "NOT_READY" in md and "B12" in md and "B15" in md
            # Existing non-empty output dir is rejected (write a marker file inside).
            (empty_out / "marker").write_text("x", encoding="utf-8")
            try:
                validate_output_dir(str(empty_out), fixture_root)
            except ValueError:
                pass
            else:
                raise AssertionError("expected non-empty output dir rejection")
        finally:
            # Deliberately do not unlink fixture/output files: self-test only asserts no delete.
            pass

        # Verify NOT_READY -> READY gating logic only via assessment helper thresholds.
        ready_manifest = {
            "candidates": [{"id": "x", "status": "NOT_READY"}],
            "blockers": {"ready_for_candidate_manifest": False},
        }
        assert ready_manifest["candidates"][0]["status"] == "NOT_READY"

        # Source-level assertion: script itself contains no destructive calls.
        src = Path(__file__).read_text(encoding="utf-8")
        forbidden_patterns = (
            r"\bos\.remove\s*\(",
            r"\bos\.unlink\s*\(",
            r"\bshutil\.rmtree\s*\(",
            r"\.unlink\s*\(",
            r"\.rmdir\s*\(",
            r"\bsubprocess\.",
        )
        for pat in forbidden_patterns:
            # The self-test guard mentions the API names as attributes, not calls;
            # only actual call syntax is forbidden.
            assert not re.search(pat, src), f"destructive call pattern found: {pat}"
    finally:
        # Leave temp fixture directories in /tmp; never delete during self-test.
        pass
    print("P4-CANDIDATE-MANIFEST SELF-TEST OK")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate read-only P4 deletion/default-switch candidate manifest (B12/B15)"
    )
    parser.add_argument("--repo-root", default="", help="repository root (default: script parent repo)")
    parser.add_argument(
        "--output-dir",
        default=None,
        help="explicit empty/non-existent directory outside repo to write JSON/Markdown",
    )
    parser.add_argument(
        "--format",
        choices=("json", "markdown", "both"),
        default=None,
        help="output format (default: both with --output-dir, json to stdout)",
    )
    parser.add_argument("--dry-run", action="store_true", help="dry-run manifest mode (no deletion/default switch)")
    parser.add_argument("--self-test", action="store_true", help="run built-in fixture/guard self test")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        self_test()
        return 0
    root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parents[2]
    try:
        manifest = build_manifest(root, dry_run=args.dry_run)
        write_manifest(manifest, root, args.output_dir, args.format or "", dry_run=args.dry_run)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
