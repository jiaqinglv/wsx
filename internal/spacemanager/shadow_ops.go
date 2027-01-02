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
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	ensureShardLocked(shard)
	current, ok := shard.spaces[spaceKey]
	if ok {
		for clientID := range desired {
			if _, exists := current[clientID]; exists {
				return ErrMemberExists
			}
		}
	} else {
		if _, tomb := shard.memberVersion[spaceKey]; tomb {
			return ErrSpaceDeleted
		}
		current = make(map[int64]uint64, len(desired))
		shard.spaces[spaceKey] = current
	}
	for clientID, token := range desired {
		current[clientID] = token
		reverse := m.clientSpaces[clientID]
		if reverse == nil {
			reverse = make(map[string]uint64)
			m.clientSpaces[clientID] = reverse
		}
		reverse[spaceKey] = token
		m.noteTokenLocked(shard, spaceKey, token)
	}
	m.bumpVersionLocked(shard, spaceKey)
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
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	members := shard.spaces[spaceKey]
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
	m.bumpVersionLocked(shard, spaceKey)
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
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	current := shard.spaces[spaceKey]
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
	m.bumpVersionLocked(shard, spaceKey)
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
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	members := shard.spaces[spaceKey]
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
	m.noteTokenLocked(shard, spaceKey, newToken)
	m.bumpVersionLocked(shard, spaceKey)
	return true
}

// Tombstone 返回指定空间键的删除墓碑版本。
// 空间仍存活、键非法、nil Manager 或不存在墓碑时返回 (0, false)。
func (m *Manager) Tombstone(spaceKey string) (uint64, bool) {
	if m == nil || !validSpaceKey(spaceKey) {
		return 0, false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	if _, live := shard.spaces[spaceKey]; live {
		shard.mu.RUnlock()
		return 0, false
	}
	version, ok := shard.memberVersion[spaceKey]
	shard.mu.RUnlock()
	return version, ok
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
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, live := shard.spaces[spaceKey]; live {
		return false
	}
	if _, ok := shard.memberVersion[spaceKey]; !ok {
		return false
	}
	delete(shard.memberVersion, spaceKey)
	delete(shard.memberSeq, spaceKey)
	return true
}
