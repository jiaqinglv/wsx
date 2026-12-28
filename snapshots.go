package ws

import (
	"sort"
	"sync/atomic"
)

// SpaceSnapshot 是 Space 的只读一致快照：
//   - SpaceKey/Version/Members 对齐 internal/spacemanager.SpaceSnapshot 与 Member 的公开信息
//     （Members 复用 MemberSnapshot 并附带只读 Client 引用；按 ClientID 升序排序）；
//   - ParentName 对齐 internal/spacemanager.ParentLink 的父空间键（无父空间或未设置时为空）。
//
// 其余字段反映空间当前公开只读状态；不包含 live *Map 或锁。nil Space 返回零值快照。
type SpaceSnapshot struct {
	SpaceKey          string
	Version           uint64
	Members           []MemberSnapshot
	ParentName        string
	Deleted           bool
	Owner             *Server
	RequireAuth       bool
	RecheckAuthOnSend bool
}

// Snapshot 返回空间的只读快照；nil Space 返回零值。
// 在 SpaceMutex 读锁内采集名称/策略/owner/删除标记，并通过 Manager 原子获取成员/版本与
// 父空间名称；不获取 Client 锁，因此不返回客户端可变字段的一致性视图。
func (s *Space) Snapshot() SpaceSnapshot {
	if s == nil {
		return SpaceSnapshot{}
	}
	mu := s.spaceLock()
	mu.RLock()
	snap := SpaceSnapshot{
		SpaceKey:          s.name,
		Deleted:           s.deleted,
		Owner:             s.owner,
		RequireAuth:       s.requireAuth,
		RecheckAuthOnSend: s.recheckAuthOnSend,
	}
	if s.deleted {
		snap.Version = s.deletedVersion
		mu.RUnlock()
		return snap
	}
	if s.name == "" {
		mu.RUnlock()
		return snap
	}
	adapter := adapterForOwner(s.owner)
	members, version := adapter.snapshotMembersFor(s, s.name, nil)
	snap.Version = version
	if pname, ok := adapter.parentName(s.name); ok {
		snap.ParentName = pname
	}
	mu.RUnlock()
	if len(members) > 0 {
		out := make([]MemberSnapshot, 0, len(members))
		for _, member := range members {
			out = append(out, MemberSnapshot{ClientID: member.id, Client: member.client, Token: member.token})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ClientID < out[j].ClientID })
		snap.Members = out
	}
	return snap
}

// IsDeleted 返回空间是否已标记删除；nil Space 返回 false。
func (s *Space) IsDeleted() bool {
	return s.isDeleted()
}

// GetOwner 返回空间所属 Server（未注册时为 nil）；nil Space 返回 nil。
func (s *Space) GetOwner() *Server {
	return s.ownerServer()
}

// MemberVersion 返回成员/删除单调版本快照（权威在 Manager）；nil/零值 Space 返回 0。
func (s *Space) MemberVersion() uint64 {
	if s == nil {
		return 0
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted {
		return s.deletedVersion
	}
	if s.name == "" {
		return 0
	}
	return adapterForOwner(s.owner).memberVersion(s.name)
}

// ServerSnapshot 是 Server 身份与注册表内容的只读快照。
// Clients/Spaces 为各自 Map 的独立切片副本并过滤 nil 条目；Map 为 nil 时对应字段为 nil，
// 非 nil 空 Map 返回非 nil 空切片。客户端/空间元素本身仍为只读引用。
type ServerSnapshot struct {
	ID      string
	Addr    string
	State   int32
	Clients []*Client
	Spaces  []*Space
}

// snapshotClientValues 返回 clients 注册表的只读切片快照（过滤 nil 值，语义对齐 snapshotClients）。
func snapshotClientValues(clients *Map[int64, *Client]) []*Client {
	if clients == nil {
		return nil
	}
	out := make([]*Client, 0)
	clients.Range(func(_ int64, client *Client) bool {
		if client != nil {
			out = append(out, client)
		}
		return true
	})
	return out
}

// SnapshotClients 返回 Server.clients 注册表的只读快照（过滤 nil 条目，语义等价内部
// snapshotClients）；nil Server 或 nil clients 返回 nil，非 nil 空注册表返回非 nil 空切片。
// 在 ServerMutex 读锁下读取注册表指针并快照，遵守 ServerMutex -> Map 锁序。
func (ws *Server) SnapshotClients() []*Client {
	if ws == nil {
		return nil
	}
	lock := ws.serverLock()
	lock.RLock()
	out := snapshotClientValues(ws.clients)
	lock.RUnlock()
	return out
}

// Snapshot 返回 Server 身份与注册表内容的只读快照；nil Server 返回零值。
// 按 serverMutex -> spacesMu -> addrMu 固定锁序读取 ID/addr/state/clients/spaces，不获取 Client/Space 锁。
func (ws *Server) Snapshot() ServerSnapshot {
	if ws == nil {
		return ServerSnapshot{}
	}
	lock := ws.serverLock()
	lock.RLock()
	ws.spacesMu.RLock()
	ws.addrMu.RLock()
	snap := ServerSnapshot{
		ID:      ws.ID,
		Addr:    ws.addr,
		State:   atomic.LoadInt32(&ws.state),
		Clients: snapshotClientValues(ws.clients),
		Spaces:  snapshotSpaceValues(ws.spaces),
	}
	ws.addrMu.RUnlock()
	ws.spacesMu.RUnlock()
	lock.RUnlock()
	return snap
}

// GetID 返回服务器 ID 快照；nil Server 返回 ""。
func (ws *Server) GetID() string {
	if ws == nil {
		return ""
	}
	return ws.ID
}
