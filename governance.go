// governance.go 提供公共可变字段/锁与 live *Map 的兼容治理层：
// 新增只读访问器与安全快照，不改变既有字段、锁与 GetClients/GetSpaces live 指针契约。
// v2 主线将按 docs/design/v2_breaking_changes.md 私有化这些字段与锁；
// 本文件的方法在 v1 兼容轨道与 v2 迁移期保持可用。

package ws

import (
	"sort"
	"time"
)

// GetHeartbeatTime 返回客户端最近一次心跳时间快照（ConnState owner）；nil 接收者返回零值。
func (c *Client) GetHeartbeatTime() time.Time {
	if c == nil {
		return time.Time{}
	}
	return c.connState.HeartbeatTime()
}

// GetConnectTime 返回客户端连接建立时间快照（Identity owner）；nil 接收者返回零值。
func (c *Client) GetConnectTime() time.Time {
	if c == nil {
		return time.Time{}
	}
	return c.identityFields().ConnectTime
}

// GetType 返回客户端类型快照（Identity owner）；nil 接收者返回零值。
func (c *Client) GetType() ClientType {
	if c == nil {
		return 0
	}
	return c.identityFields().Type
}

// GetRemoteAddr 返回客户端有效对端地址快照（Identity owner，不修改旧字段格式）；nil 接收者返回 ""。
func (c *Client) GetRemoteAddr() string {
	if c == nil {
		return ""
	}
	return c.identityFields().RemoteAddr
}

// RecheckAuthOnSend 返回发送前是否重新执行 SpaceAuth 回调；nil 空间返回 false。
func (s *Space) RecheckAuthOnSend() bool {
	if s == nil {
		return false
	}
	mu := s.spaceLock()
	mu.RLock()
	recheck := s.recheckAuthOnSend
	mu.RUnlock()
	return recheck
}

// MemberCount 返回空间当前成员数量快照（权威在 Manager）；nil/零值空间返回 0。
func (s *Space) MemberCount() int {
	if s == nil {
		return 0
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted || s.name == "" {
		return 0
	}
	return adapterForOwner(s.owner).memberCount(s.name)
}

// HasClient 判断指定客户端 ID 当前是否为空间成员（权威在 Manager，仅用于只读观测）；
// nil 空间、已删除空间或客户端不存在返回 false。
func (s *Space) HasClient(id int64) bool {
	if s == nil {
		return false
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted || s.name == "" {
		return false
	}
	_, _, ok := adapterForOwner(s.owner).memberTarget(s, s.name, id)
	return ok
}

// SpaceNames 返回 Server 已注册空间名称的只读有序快照（字典序升序）。
// nil Server 或 nil 注册表返回 nil；非 nil 空注册表返回非 nil 空切片。
// 与 GetAllSpaceName 不同，本方法返回排序后的稳定结果，便于日志/诊断/契约测试。
func (ws *Server) SpaceNames() []string {
	if ws == nil {
		return nil
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return nil
	}
	names := make([]string, 0, spaces.Len())
	spaces.Range(func(name string, _ *Space) bool {
		names = append(names, name)
		return true
	})
	ws.spacesMu.RUnlock()
	sort.Strings(names)
	return names
}

// SpaceCount 返回 Server 已注册空间数量快照；nil Server 或 nil 注册表返回 0。
func (ws *Server) SpaceCount() int {
	if ws == nil {
		return 0
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	count := 0
	if spaces != nil {
		count = spaces.Len()
	}
	ws.spacesMu.RUnlock()
	return count
}

// HasSpace 判断指定名称的空间是否已注册到 Server；nil Server 返回 false。
func (ws *Server) HasSpace(name string) bool {
	if ws == nil {
		return false
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return false
	}
	_, ok := spaces.Get(name)
	ws.spacesMu.RUnlock()
	return ok
}

// ActiveCallbacks 返回当前 Server 上活跃的用户回调计数（无锁原子读，嵌套回调按进入次数计数）。
// nil Server 返回 0。该计数仅用于观测/诊断，精确回调身份判断仍基于 goroutineSet GID 语义。
func (ws *Server) ActiveCallbacks() int64 {
	if ws == nil {
		return 0
	}
	return ws.callbackGoroutines.count()
}

// MembershipShadowMismatches 返回该空间成员版本 shadow 预检失配累计次数（观测用，nil 安全）。
// 该计数仅在 RecheckAuthOnSend 回调路径捕获快照版本并与最终复核版本比对时递增，
// 不改变发送决策（最终仍以成员 token 精确复核为准）。
func (s *Space) MembershipShadowMismatches() uint64 {
	if s == nil {
		return 0
	}
	return s.shadowMismatches.Load()
}
