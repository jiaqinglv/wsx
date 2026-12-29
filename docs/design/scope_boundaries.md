> **2026-12-29 评估口径**：以下四项（服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）属于业务层/网关职责，**不属生产前缺口，已关闭**，不作为发布缺口跟踪。

# 项目范围边界记录

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：范围外仍为四项：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单；均未纳入 B16–B23 实现与默认化。框架当前已具备的能力（默认认证拒绝、`AUTH=1`/`OnAuth`、`ReconnectClient`、TLS 1.2+/opt-in `RequireTLS`、可信代理解析、默认同源 Origin 校验、`max_connections`、TLS 热更新 opt-in）保持不变；v2 主线 API/默认变更见 [`v2_breaking_changes.md`](v2_breaking_changes.md)。

本文记录**不属于框架待实现项**的能力，避免与“未实施方案/后置优化项”混淆。说明：2026-12-22 的解冻决策覆盖 `../performance/remaining_plans_status.md` §4 原冻结/暂缓/主版本项及追加解冻的公开零拷贝/帧池（见 [`unfrozen_plans_replan.md`](unfrozen_plans_replan.md)）；本文范围外项不随该次解冻自动纳入实施。

## 服务端 AUTH ACK / 会话恢复

- **归类**：使用方/客户端业务实现范围；不是框架未实施缺陷，不列入 Map/Pool 分片等后续实施清单。
- **框架提供的能力**：
  - `OnAuth` 认证回调与 `AUTH=1` 消息类型；
  - `ReconnectClient` 的重新建连、重新发送认证数据与事件重新绑定；
  - `RES_CONNECT=5` 消息常量与 `OnReConnect` 回调入口（仅回调，不承载会话恢复状态机）。
- **使用方负责的部分**：
  - 服务端认证结果的 ACK/DENY 数据结构与状态机（如实现，复用 `AUTH=1`，不新增消息类型）；
  - 服务端分配的 ID/UUID、认证/会话状态的持久化与恢复；
  - 空间成员关系、订阅关系、服务端数据、未发送/失败消息的恢复；
  - 重连后何时视为“认证已被服务端接受”的业务判定。
- **相关文档**：`docs/design/design_refactor_plan.md` 第 14 节、`README.md` 的会话恢复边界说明。
- **测试/实现边界**：现有测试只验证连接、认证回调、重连建连与消息收发，不要求框架自动发送 AUTH ACK 或执行会话恢复。

> 结论：该项从“仍未实施/延后”清单移除；如需 ACK/会话恢复能力，由使用方在业务层实现并自行定义 payload/状态。

## 每 IP 限流、严格 TLS 默认与来源白名单

- **归类**：部署/网关或业务层边界，不作为框架近期待实现缺陷；框架已有 TLS/wss 监听、可信代理解析、默认同源 Origin 校验（`allow_all_origins=false`；无 `Origin` 头的非浏览器客户端默认放行）与默认认证拒绝。
- **框架提供的能力**：`tls_cert_file`/`tls_key_file`（TLS 1.2+）、`trust_proxy`（默认 `false`）/`trusted_proxies` 与 `resolveRemoteAddr`（XFF 仅信任可信代理、解析失败 fail-closed；显式 `trust_proxy=true` 且列表为空时默认仅信任回环）、自定义 `CheckOrigin`（优先于 `Server.CheckOrigin`，仅默认 Upgrader 未显式设置 `CheckOrigin` 时回退 `Server.CheckOrigin`）、`max_connections` 全局连接上限。
- **使用方/网关负责的部分**：每 IP 连接/握手/认证限流、WAF/防火墙、强制 `wss` 部署策略、`Origin` 白名单业务策略。
- **若未来纳入库内**：需 opt-in 配置字段（默认关闭不改变行为）、新错误码、可信代理链下 IP 归并/过期清理与 100% 覆盖测试，并同步 README 配置表与契约测试；当前不列入近期待办。
