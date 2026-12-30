package spacemanager

import (
	"sort"
	"strconv"
)

// UnregisteredNamespace 是未注册（无 Server 归属）空间在状态快照与比对时使用的保留命名空间标识。
// 它只作为快照标签参与比对，不参与 Manager 内部空间键校验。
const UnregisteredNamespace = "<unregistered>"

// ScopedSpaceKey 将命名空间与空间键编码为确定性、命名空间内单射的 Manager 键。
// 需要让同一个 Manager 承载多个命名空间（例如多个 Server 与未注册空间命名空间）时，
// 调用方应先通过本函数生成键，再传给现有 Manager 方法。这样同名空间在不同命名空间下
// 拥有独立的成员、token 上界、成员版本与删除墓碑，删除/重建不会跨命名空间串扰。
// 本函数为纯函数，不访问任何全局状态。
func ScopedSpaceKey(namespace, spaceKey string) string {
	return "ns:" + strconv.Itoa(len(namespace)) + ":" + namespace + ":" + spaceKey
}

// Tombstone 是已删除空间的墓碑快照：记录空间键与删除后的最终单调版本。
type Tombstone struct {
	SpaceKey string // 空间键
	Version  uint64 // 删除后保留的最终成员/删除版本
}

// ClientMemberships 是单个客户端的反向成员关系快照（按 SpaceKey 升序）。
type ClientMemberships struct {
	ClientID int64             // 客户端 ID
	Spaces   []SpaceMembership // 该客户端加入的空间及成员 token，按 SpaceKey 升序
}

// StateSnapshot 是一个命名空间内成员关系、反向关系、父子关系、版本与墓碑的确定性快照。
// 所有切片均为独立副本且按约定顺序排序；空集合与 nil 等价。
// 比较过程只读取这些纯数据，不持有 Manager 锁，也不执行任何回调。
type StateSnapshot struct {
	Namespace  string              // 命名空间标签（未注册空间使用 UnregisteredNamespace）
	Spaces     []SpaceSnapshot     // 按 SpaceKey 升序
	Reverse    []ClientMemberships // 按 ClientID 升序，Spaces 按 SpaceKey 升序
	Parents    []ParentLink        // 按 Child 升序
	Tombstones []Tombstone         // 按 SpaceKey 升序
}

// JoinMany 在单个写锁事务内原子地把一批成员加入指定空间。
// 参数/输入重复（同批重复 ClientID）校验失败不修改任何状态；空间不存在时会隐式登记。
// 任意目标成员已存在返回 ErrMemberExists 且不修改任何状态；空输入为幂等 no-op。
// 成功时同步维护反向索引与 token 上界，并只递增一次空间成员版本。
func (m *Manager) JoinMany(spaceKey string, members []Member) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return ErrInvalidSpace
	}
	if len(members) == 0 {
		return nil
	}
	desired := make(map[int64]uint64, len(members))
	for _, member := range members {
		if member.ClientID <= 0 {
			return ErrInvalidClient
		}
		if _, dup := desired[member.ClientID]; dup {
			return ErrMemberExists
		}
		desired[member.ClientID] = member.Token
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	current, ok := m.spaces[spaceKey]
	if ok {
		for clientID := range desired {
			if _, exists := current[clientID]; exists {
				return ErrMemberExists
			}
		}
	} else {
		if _, tomb := m.memberVersion[spaceKey]; tomb {
			return ErrSpaceDeleted
		}
		current = make(map[int64]uint64, len(desired))
		m.spaces[spaceKey] = current
	}
	for clientID, token := range desired {
		current[clientID] = token
		reverse := m.clientSpaces[clientID]
		if reverse == nil {
			reverse = make(map[string]uint64)
			m.clientSpaces[clientID] = reverse
		}
		reverse[spaceKey] = token
		m.noteTokenLocked(spaceKey, token)
	}
	m.bumpVersionLocked(spaceKey)
	return nil
}

// ExitMany 在单个写锁事务内原子地从空间移除一批客户端。
// 非法键/客户端 ID 或输入重复（ErrMemberExists）在修改前返回错误；空间未知或客户端非成员
// 幂等忽略。返回实际移除的成员（按 ClientID 升序，无移除返回 nil）；仅在实际有移除时
// 递增空间版本一次。空空间保持已知状态。
func (m *Manager) ExitMany(spaceKey string, clientIDs []int64) ([]Member, error) {
	if m == nil {
		return nil, ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return nil, ErrInvalidSpace
	}
	if len(clientIDs) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{}, len(clientIDs))
	for _, clientID := range clientIDs {
		if clientID <= 0 {
			return nil, ErrInvalidClient
		}
		if _, dup := seen[clientID]; dup {
			return nil, ErrMemberExists
		}
		seen[clientID] = struct{}{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	members := m.spaces[spaceKey]
	if len(members) == 0 {
		return nil, nil
	}
	var removed []Member
	for _, clientID := range clientIDs {
		token, ok := members[clientID]
		if !ok {
			continue
		}
		delete(members, clientID)
		reverse := m.clientSpaces[clientID]
		delete(reverse, spaceKey)
		if len(reverse) == 0 {
			delete(m.clientSpaces, clientID)
		}
		removed = append(removed, Member{ClientID: clientID, Token: token})
	}
	if len(removed) == 0 {
		return nil, nil
	}
	m.bumpVersionLocked(spaceKey)
	sort.Slice(removed, func(i, j int) bool { return removed[i].ClientID < removed[j].ClientID })
	return removed, nil
}

// RemoveMembersIfMatch 批量执行成员版本 token 比较并删除（CAS）。
// 校验与重复语义同 ExitMany；仅删除当前 token 与输入完全相等的成员，缺失/不匹配项忽略。
// 返回实际移除的成员（按 ClientID 升序，无移除返回 nil）；仅实际有移除时递增版本一次。
func (m *Manager) RemoveMembersIfMatch(spaceKey string, members []Member) ([]Member, error) {
	if m == nil {
		return nil, ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return nil, ErrInvalidSpace
	}
	if len(members) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{}, len(members))
	for _, member := range members {
		if member.ClientID <= 0 {
			return nil, ErrInvalidClient
		}
		if _, dup := seen[member.ClientID]; dup {
			return nil, ErrMemberExists
		}
		seen[member.ClientID] = struct{}{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.spaces[spaceKey]
	if len(current) == 0 {
		return nil, nil
	}
	var removed []Member
	for _, member := range members {
		token, ok := current[member.ClientID]
		if !ok || token != member.Token {
			continue
		}
		delete(current, member.ClientID)
		reverse := m.clientSpaces[member.ClientID]
		delete(reverse, spaceKey)
		if len(reverse) == 0 {
			delete(m.clientSpaces, member.ClientID)
		}
		removed = append(removed, Member{ClientID: member.ClientID, Token: token})
	}
	if len(removed) == 0 {
		return nil, nil
	}
	m.bumpVersionLocked(spaceKey)
	sort.Slice(removed, func(i, j int) bool { return removed[i].ClientID < removed[j].ClientID })
	return removed, nil
}

// CompareAndSwapMemberToken 在成员当前 token 与 oldToken 相等时原子更新为 newToken（CAS）。
// 参数非法、空间/成员不存在或 token 不匹配返回 false 且不修改状态。
// oldToken 与 newToken 相同时若成员存在返回 true 且为幂等 no-op（不递增版本）。
// 更新时同步正向成员表、反向索引与 token 上界，并递增一次空间版本。
func (m *Manager) CompareAndSwapMemberToken(spaceKey string, clientID int64, oldToken, newToken uint64) bool {
	if m == nil || !validSpaceKey(spaceKey) || clientID <= 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	members := m.spaces[spaceKey]
	current, ok := members[clientID]
	if !ok || current != oldToken {
		return false
	}
	if current == newToken {
		return true
	}
	members[clientID] = newToken
	reverse := m.clientSpaces[clientID]
	reverse[spaceKey] = newToken
	m.noteTokenLocked(spaceKey, newToken)
	m.bumpVersionLocked(spaceKey)
	return true
}

// Tombstone 返回指定空间键的删除墓碑版本。
// 空间仍存活、键非法、nil Manager 或不存在墓碑时返回 (0, false)。
func (m *Manager) Tombstone(spaceKey string) (uint64, bool) {
	if m == nil || !validSpaceKey(spaceKey) {
		return 0, false
	}
	m.mu.RLock()
	if _, live := m.spaces[spaceKey]; live {
		m.mu.RUnlock()
		return 0, false
	}
	version, ok := m.memberVersion[spaceKey]
	m.mu.RUnlock()
	return version, ok
}

// SnapshotTombstones 返回全部已删除空间的墓碑快照，按 SpaceKey 升序排序；无墓碑或 nil Manager 返回 nil。
func (m *Manager) SnapshotTombstones() []Tombstone {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	out := snapshotTombstonesLocked(m)
	m.mu.RUnlock()
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SpaceKey < out[j].SpaceKey })
	return out
}

// ClearTombstone 显式清除指定已删除空间键的墓碑版本与 token 上界。
// 空间仍存活、键非法、nil Manager 或不存在墓碑时返回 false 且不修改状态。
// 清除后该键重新创建时成员版本与自动分配 token 均从 0/1 重新开始。
func (m *Manager) ClearTombstone(spaceKey string) bool {
	if m == nil || !validSpaceKey(spaceKey) {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, live := m.spaces[spaceKey]; live {
		return false
	}
	if _, ok := m.memberVersion[spaceKey]; !ok {
		return false
	}
	delete(m.memberVersion, spaceKey)
	delete(m.memberSeq, spaceKey)
	return true
}

// SnapshotClients 返回全部客户端反向成员关系快照，按 ClientID 升序、每客户端 Spaces 按 SpaceKey 升序。
// 无任何关系或 nil Manager 时返回 nil；返回切片与内部状态无别名。
func (m *Manager) SnapshotClients() []ClientMemberships {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	out := snapshotReverseLocked(m)
	m.mu.RUnlock()
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ClientID < out[j].ClientID })
	for i := range out {
		sort.Slice(out[i].Spaces, func(a, b int) bool { return out[i].Spaces[a].SpaceKey < out[i].Spaces[b].SpaceKey })
	}
	return out
}

// SnapshotState 在单个读锁事务内原子捕获指定命名空间标签下的完整确定性状态快照。
// 返回的切片均为独立副本；空集合与 nil 等价；nil Manager 返回仅含 Namespace 标签的空快照。
// 快照可在锁外安全地交给 CompareStates 等纯比较函数。
func (m *Manager) SnapshotState(namespace string) StateSnapshot {
	snap := StateSnapshot{Namespace: namespace}
	if m == nil {
		return snap
	}
	m.mu.RLock()
	spaces := make([]SpaceSnapshot, 0, len(m.spaces))
	for spaceKey, members := range m.spaces {
		entry := SpaceSnapshot{SpaceKey: spaceKey, Version: m.memberVersion[spaceKey]}
		if len(members) > 0 {
			entry.Members = make([]Member, 0, len(members))
			for clientID, token := range members {
				entry.Members = append(entry.Members, Member{ClientID: clientID, Token: token})
			}
		}
		spaces = append(spaces, entry)
	}
	reverse := snapshotReverseLocked(m)
	parents := snapshotParentsLocked(m)
	tombstones := snapshotTombstonesLocked(m)
	m.mu.RUnlock()

	if len(spaces) == 0 {
		spaces = nil
	}
	sort.Slice(spaces, func(i, j int) bool { return spaces[i].SpaceKey < spaces[j].SpaceKey })
	for i := range spaces {
		sort.Slice(spaces[i].Members, func(a, b int) bool {
			return spaces[i].Members[a].ClientID < spaces[i].Members[b].ClientID
		})
	}
	if len(reverse) == 0 {
		reverse = nil
	}
	sort.Slice(reverse, func(i, j int) bool { return reverse[i].ClientID < reverse[j].ClientID })
	for i := range reverse {
		sort.Slice(reverse[i].Spaces, func(a, b int) bool {
			return reverse[i].Spaces[a].SpaceKey < reverse[i].Spaces[b].SpaceKey
		})
	}
	if len(parents) == 0 {
		parents = nil
	}
	sort.Slice(parents, func(i, j int) bool { return parents[i].Child < parents[j].Child })
	if len(tombstones) == 0 {
		tombstones = nil
	}
	sort.Slice(tombstones, func(i, j int) bool { return tombstones[i].SpaceKey < tombstones[j].SpaceKey })
	snap.Spaces = spaces
	snap.Reverse = reverse
	snap.Parents = parents
	snap.Tombstones = tombstones
	return snap
}

// snapshotReverseLocked 在持锁状态下生成客户端反向空间视图快照。
func snapshotReverseLocked(m *Manager) []ClientMemberships {
	if len(m.clientSpaces) == 0 {
		return nil
	}
	out := make([]ClientMemberships, 0, len(m.clientSpaces))
	for clientID, spaces := range m.clientSpaces {
		if len(spaces) == 0 {
			continue
		}
		entry := ClientMemberships{ClientID: clientID, Spaces: make([]SpaceMembership, 0, len(spaces))}
		for spaceKey, token := range spaces {
			entry.Spaces = append(entry.Spaces, SpaceMembership{SpaceKey: spaceKey, Token: token})
		}
		out = append(out, entry)
	}
	return out
}

// snapshotParentsLocked 在持锁状态下生成父链快照。
func snapshotParentsLocked(m *Manager) []ParentLink {
	if len(m.parents) == 0 {
		return nil
	}
	out := make([]ParentLink, 0, len(m.parents))
	for child, parent := range m.parents {
		out = append(out, ParentLink{Child: child, Parent: parent})
	}
	return out
}

// snapshotTombstonesLocked 在持锁状态下生成墓碑快照。
func snapshotTombstonesLocked(m *Manager) []Tombstone {
	if len(m.memberVersion) == 0 {
		return nil
	}
	var out []Tombstone
	for spaceKey, version := range m.memberVersion {
		if _, live := m.spaces[spaceKey]; live {
			continue
		}
		out = append(out, Tombstone{SpaceKey: spaceKey, Version: version})
	}
	return out
}
