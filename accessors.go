package ws

import (
	"net"
	"strings"
	"time"

	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/traceparent"
)

// remoteIP 从原始地址字段提取规范化 IP 字符串；空值/非法返回 ""。
// 支持裸 IPv4/IPv6（含方括号）与 host:port / [IPv6]:port；IPv4-mapped IPv6 归一化为 IPv4。
func remoteIP(remoteAddr string) string {
	if remoteAddr == "" {
		return ""
	}
	host := remoteAddr
	if strings.HasPrefix(remoteAddr, "[") && strings.HasSuffix(remoteAddr, "]") {
		host = remoteAddr[1 : len(remoteAddr)-1]
	} else if h, _, err := net.SplitHostPort(remoteAddr); err == nil {
		host = h
	}
	if host == "" || strings.ContainsAny(host, "[]") {
		return ""
	}
	ip := parseAddrHost(host)
	if !ip.IsValid() {
		return ""
	}
	return ip.String()
}

// isValidPortString 判断端口文本是否为 0-65535 的十进制数字串（不接受空值/符号/前导空白）。
func isValidPortString(port string) bool {
	if port == "" {
		return false
	}
	value := 0
	for i := 0; i < len(port); i++ {
		ch := port[i]
		if ch < '0' || ch > '9' {
			return false
		}
		value = value*10 + int(ch-'0')
		if value > 65535 {
			return false
		}
	}
	return true
}

// parseRemoteHostPort 从 host:port 形式的地址中提取规范化 IP 字符串与端口。
// 裸 IP、缺少端口、端口非法或 IP 非法均返回 ok=false。
func parseRemoteHostPort(remoteAddr string) (string, string, bool) {
	host, port, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return "", "", false
	}
	ip := parseAddrHost(host)
	if !ip.IsValid() || !isValidPortString(port) {
		return "", "", false
	}
	return ip.String(), port, true
}

// RemoteIP 返回有效地址字段 RemoteAddr 中解析出的规范化 IP 字符串。
// 支持裸 IPv4/IPv6（含方括号）以及 host:port / [IPv6]:port；IPv4-mapped IPv6 归一化为 IPv4。
// 不修改旧字段 RemoteAddr 的原始值与格式；nil Client、空值或非法地址返回 ""。
func (c *Client) RemoteIP() string {
	if c == nil {
		return ""
	}
	return remoteIP(c.identityFields().RemoteAddr)
}

// RealRemoteIP 返回真实对端地址字段 RealRemoteAddr 中解析出的规范化 IP 字符串。
// 支持裸 IPv4/IPv6（含方括号）以及 host:port / [IPv6]:port；IPv4-mapped IPv6 归一化为 IPv4。
// 不修改旧字段 RealRemoteAddr 的原始值与格式；nil Client、空值或非法地址返回 ""。
func (c *Client) RealRemoteIP() string {
	if c == nil {
		return ""
	}
	return remoteIP(c.identityFields().RealRemoteAddr)
}

// RemotePort 返回有效地址字段 RemoteAddr 中解析出的端口字符串。
// 仅当 RemoteAddr 为合法 host:port / [IPv6]:port 且 IP、端口均有效时返回端口；
// 裸 IP、缺少端口、非法地址或 nil Client 返回 ""。
func (c *Client) RemotePort() string {
	if c == nil {
		return ""
	}
	_, port, ok := parseRemoteHostPort(c.identityFields().RemoteAddr)
	if !ok {
		return ""
	}
	return port
}

// RealRemotePort 返回真实对端地址字段 RealRemoteAddr 中解析出的端口字符串。
// 仅当 RealRemoteAddr 为合法 host:port / [IPv6]:port 且 IP、端口均有效时返回端口；
// 裸 IP、缺少端口、非法地址或 nil Client 返回 ""。
func (c *Client) RealRemotePort() string {
	if c == nil {
		return ""
	}
	_, port, ok := parseRemoteHostPort(c.identityFields().RealRemoteAddr)
	if !ok {
		return ""
	}
	return port
}

// RemoteHostPort 返回有效地址字段 RemoteAddr 的规范化 net.JoinHostPort(ip, port) 文本。
// 仅当 RemoteAddr 同时包含可解析 IP 与合法端口时返回结果（IPv4-mapped IPv6 归一化为 IPv4，
// IPv6 结果带方括号）；裸 IP、无端口、非法地址或 nil Client 返回 ""。
// 与旧字段差异：旧 RemoteAddr 命中可信代理 XFF 时可能是纯 IP、未命中时保留 ip:port，
// 本方法不推断端口也不回退真实对端，因此纯 IP 场景返回 ""；旧字段值/格式保持不变。
func (c *Client) RemoteHostPort() string {
	if c == nil {
		return ""
	}
	ip, port, ok := parseRemoteHostPort(c.identityFields().RemoteAddr)
	if !ok {
		return ""
	}
	return net.JoinHostPort(ip, port)
}

// MemberSnapshot 是空间成员表的只读快照项。
// Token 为空间内成员关系版本（不透明，仅用于诊断/一致性校验，不作为授权凭据）。
type MemberSnapshot struct {
	// ClientID 成员客户端唯一 ID。
	ClientID int64
	// Client 成员客户端只读引用（客户端可能已离开空间，仅表示快照解析结果）。
	Client *Client
	// Token 空间内成员关系版本（不透明，仅用于诊断/一致性校验，不作为授权凭据）。
	Token uint64
}

// SnapshotMembers 在 SpaceMutex 读锁内通过 Manager 原子快照成员/版本并解析客户端指针；
// 不获取任何 Client 锁，因此不返回客户端可变字段的一致性视图。
// nil Space 或 nil clients 返回 nil；非 nil 空表返回非 nil 空切片。
func (s *Space) SnapshotMembers() []MemberSnapshot {
	members := s.snapshotMembers()
	if members == nil {
		return nil
	}
	out := make([]MemberSnapshot, len(members))
	for i, member := range members {
		out[i] = MemberSnapshot{ClientID: member.id, Client: member.client, Token: member.token}
	}
	return out
}

// SnapshotClients 返回空间内非 nil 客户端指针快照（语义等价于 GetClientsArray）。
func (s *Space) SnapshotClients() []*Client {
	return s.snapshotClients()
}

// snapshotSpaceValues 从空间注册表快照非 nil 空间值；nil 表返回 nil。
func snapshotSpaceValues(spaces *Map[string, *Space]) []*Space {
	if spaces == nil {
		return nil
	}
	out := make([]*Space, 0)
	spaces.Range(func(_ string, space *Space) bool {
		if space != nil {
			out = append(out, space)
		}
		return true
	})
	return out
}

// SnapshotSpaces 返回 Server.spaces 注册表的只读快照（过滤 nil 空间值）。
// nil Server 或 nil 注册表返回 nil；非 nil 空注册表返回非 nil 空切片。
func (ws *Server) SnapshotSpaces() []*Space {
	if ws == nil {
		return nil
	}
	ws.spacesMu.RLock()
	out := snapshotSpaceValues(ws.spaces)
	ws.spacesMu.RUnlock()
	return out
}

// SnapshotSpaces 返回当前客户端空间反向投影的只读快照（过滤 nil 值）。
// RWMutex 非 nil 时在 Client.rwMutex.RLock 下读取与快照；nil 时直接读取以兼容零值/手工客户端。
func (c *Client) SnapshotSpaces() []*Space {
	if c == nil {
		return nil
	}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		out := snapshotSpaceValues(c.spaceRefs)
		c.rwMutex.RUnlock()
		return out
	}
	return snapshotSpaceValues(c.spaceRefs)
}

// GetName 返回客户端名称快照；nil Client 返回 ""。
// RWMutex 非 nil 时在 Client.rwMutex.RLock 下读取，nil 时直接读取以兼容零值/手工 Client。
func (c *Client) GetName() string {
	if c == nil {
		return ""
	}
	return c.connState.Name()
}

// GetPath 返回客户端路由路径快照；nil Client 返回 ""。
// RWMutex 非 nil 时在 Client.rwMutex.RLock 下读取，nil 时直接读取以兼容零值/手工 Client。
func (c *Client) GetPath() string {
	if c == nil {
		return ""
	}
	return c.identityFields().Path
}

// GetRealRemoteAddr 返回真实对端地址字段 RealRemoteAddr 的原始值快照（不规范化格式）；
// nil Client 返回 ""。RWMutex 非 nil 时在 Client.rwMutex.RLock 下读取，
// nil 时直接读取以兼容零值/手工 Client。
func (c *Client) GetRealRemoteAddr() string {
	if c == nil {
		return ""
	}
	return c.identityFields().RealRemoteAddr
}

// ClientSnapshot 是客户端身份/状态的只读快照；不包含 *websocket.Conn，
// 避免裸露连接句柄或鼓励对已关闭/已替换连接的操作。
// HeartbeatTime 单独通过 HeartbeatTimeRWMutex 读取，与 Status/IsAuth 不保证跨字段同一原子瞬间。
type ClientSnapshot struct {
	// ID 客户端唯一 ID。
	ID int64
	// Name 客户端名称。
	Name string
	// RemoteAddr 规范化后的远端地址。
	RemoteAddr string
	// RealRemoteAddr 未经规范化（不信任代理头修正前）的真实对端地址。
	RealRemoteAddr string
	// Type 客户端类型。
	Type ClientType
	// Path 客户端连接路由路径。
	Path string
	// Status 连接状态。
	Status ClientStatus
	// IsAuth 客户端是否已认证。
	IsAuth bool
	// HasConn 是否仍然持有活跃连接。
	HasConn bool
	// ConnectTime 连接建立时间。
	ConnectTime time.Time
	// HeartbeatTime 最近心跳时间。
	HeartbeatTime time.Time
	// WSServer 客户端所属服务端。
	WSServer *Server
	// TraceID 链路追踪 Trace ID。
	TraceID string
	// SpanID 链路追踪 Span ID。
	SpanID string
	// TraceFlags 链路追踪标志位。
	TraceFlags byte
}

// Snapshot 返回客户端状态快照；nil Client 返回 Status=CLOSED 的零值快照。
// 身份字段来自不可变 Identity owner，连接/认证/心跳/名称来自 ConnState owner。
func (c *Client) Snapshot() ClientSnapshot {
	if c == nil {
		return ClientSnapshot{Status: CLOSED}
	}
	id := c.identityFields()
	cs := c.connState.Snapshot()
	status := clientStatusFromConn(cs.Status)
	return ClientSnapshot{
		ID:             id.ID,
		Name:           cs.Name,
		RemoteAddr:     id.RemoteAddr,
		RealRemoteAddr: id.RealRemoteAddr,
		Type:           id.Type,
		Path:           id.Path,
		Status:         status,
		IsAuth:         cs.IsAuth,
		HasConn:        cs.HasConn,
		ConnectTime:    id.ConnectTime,
		HeartbeatTime:  cs.HeartbeatTime,
		WSServer:       c.WSServer,
		TraceID:        id.TraceID,
		SpanID:         id.SpanID,
		TraceFlags:     id.TraceFlags,
	}
}

// GetConfig 返回当前生效配置的独立深拷贝（Clone）；调用方修改副本不影响 Server。
// 来源优先内部不可变快照 ws.cfg，手工构造 Server 回退到 ws.Config；nil Server 或未配置返回 nil。
// 不提供运行期热更新：运行期修改 Server.Config 仍不影响内部活动快照。
func (ws *Server) GetConfig() *WSConfig {
	if ws == nil {
		return nil
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return nil
	}
	return cfg.Clone()
}

// setInboundTraceparent 解析入站 upgrade 请求的 traceparent 头并写入不可变 Identity owner。
// 缺失、格式非法或不支持的版本均静默忽略（保持零值），不影响升级结果。
// trace 上下文当前仅来自入站 upgrade 请求；出站传播留待后续。
func (c *Client) setInboundTraceparent(header string) {
	if c == nil || header == "" {
		return
	}
	tc, err := traceparent.Parse(header)
	if err != nil {
		return
	}
	c.setIdentityFields(func(f *clientstate.IdentityFields) {
		f.TraceID = tc.TraceIDString()
		f.SpanID = tc.ParentIDString()
		f.TraceFlags = tc.Flags
	})
}

// setIdentityLocation 在连接升级阶段写入对端地址/路由路径并同步 Identity owner 与兼容投影。
func (c *Client) setIdentityLocation(addr, realAddr, path string) {
	if c == nil {
		return
	}
	c.RemoteAddr = addr
	c.RealRemoteAddr = realAddr
	c.Path = path
	c.setIdentityFields(func(f *clientstate.IdentityFields) {
		f.RemoteAddr = addr
		f.RealRemoteAddr = realAddr
		f.Path = path
	})
}

// GetID 返回客户端连接 ID 快照（Identity owner）；nil 返回 0。
func (c *Client) GetID() int64 {
	if c == nil {
		return 0
	}
	return c.identityFields().ID
}

// TraceID 返回入站 upgrade 请求 traceparent 的 32 字符小写 trace-id；无有效上下文或 nil Client 返回 ""。
// trace 上下文当前仅来自入站 upgrade 请求；出站传播留待后续。
func (c *Client) TraceID() string {
	if c == nil {
		return ""
	}
	return c.identityFields().TraceID
}

// SpanID 返回入站 upgrade 请求 traceparent 的 16 字符小写 parent-id；无有效上下文或 nil Client 返回 ""。
// trace 上下文当前仅来自入站 upgrade 请求；出站传播留待后续。
func (c *Client) SpanID() string {
	if c == nil {
		return ""
	}
	return c.identityFields().SpanID
}

// TraceFlags 返回入站 upgrade 请求 traceparent 的不透明 flags 字节；无有效上下文或 nil Client 返回 0。
// trace 上下文当前仅来自入站 upgrade 请求；出站传播留待后续。
func (c *Client) TraceFlags() byte {
	if c == nil {
		return 0
	}
	return c.identityFields().TraceFlags
}
