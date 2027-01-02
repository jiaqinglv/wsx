package spacemanager

import "sort"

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

// SnapshotTombstones 返回全部已删除空间的墓碑快照，按 SpaceKey 升序排序；无墓碑或 nil Manager 返回 nil。
func (m *Manager) SnapshotTombstones() []Tombstone {
	if m == nil {
		return nil
	}
	m.rlockAllShards()
	out := snapshotTombstonesLocked(m)
	m.runlockAllShards()
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SpaceKey < out[j].SpaceKey })
	return out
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
	m.rlockAllShards()
	total := 0
	for i := range m.shards {
		total += len(m.shards[i].spaces)
	}
	spaces := make([]SpaceSnapshot, 0, total)
	for i := range m.shards {
		shard := &m.shards[i]
		for spaceKey, members := range shard.spaces {
			entry := SpaceSnapshot{SpaceKey: spaceKey, Version: shard.memberVersion[spaceKey]}
			if len(members) > 0 {
				entry.Members = make([]Member, 0, len(members))
				for clientID, token := range members {
					entry.Members = append(entry.Members, Member{ClientID: clientID, Token: token})
				}
			}
			spaces = append(spaces, entry)
		}
	}
	reverse := snapshotReverseLocked(m)
	parents := snapshotParentsLocked(m)
	tombstones := snapshotTombstonesLocked(m)
	m.runlockAllShards()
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

// snapshotTombstonesLocked 在持有全部分片读锁时生成墓碑快照。
func snapshotTombstonesLocked(m *Manager) []Tombstone {
	var out []Tombstone
	for i := range m.shards {
		shard := &m.shards[i]
		for spaceKey, version := range shard.memberVersion {
			if _, live := shard.spaces[spaceKey]; live {
				continue
			}
			out = append(out, Tombstone{SpaceKey: spaceKey, Version: version})
		}
	}
	return out
}
