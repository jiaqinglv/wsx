// Package spacemanager 提供与根包 ws 解耦的 Space 成员关系与父子空间数据模型。
//
// 本包只使用纯字符串空间键、int64 客户端 ID、uint64 成员版本 token 与父空间键，
// 不依赖根包类型，也不执行任何回调；所有状态由 Manager 内部单把读写锁保护，
// 供后续根包适配器组合使用。
//
// 空间生命周期约定：
//   - 空间通过 CreateSpace 显式登记，或在 Join 时隐式登记；
//   - Exit/RemoveClient/RemoveMemberIfMatch 移除成员后，空空间仍保持“已知”状态，
//     直到显式调用 DeleteSpace；
//   - SetParent 要求子空间与父空间均已登记（已知），避免悬挂的父子引用；
//   - 所有变更方法在内部锁内原子维护正向成员表、客户端反向空间索引以及父子索引。
package spacemanager

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// 错误哨兵值。调用方应使用 errors.Is 判定错误类别。
var (
	// ErrNilManager 表示在 nil *Manager 上执行操作。
	ErrNilManager = errors.New("spacemanager: nil manager")
	// ErrInvalidSpace 表示空间键为空或仅包含空白字符。
	ErrInvalidSpace = errors.New("spacemanager: invalid space key")
	// ErrInvalidClient 表示客户端 ID 非正数。
	ErrInvalidClient = errors.New("spacemanager: invalid client id")
	// ErrSpaceNotFound 表示目标空间尚未登记或已被删除。
	ErrSpaceNotFound = errors.New("spacemanager: space not found")
	// ErrSpaceDeleted 表示目标空间键存在删除墓碑，隐式登记被阻断。
	ErrSpaceDeleted = errors.New("spacemanager: space deleted")
	// ErrSpaceExists 表示目标空间键已存在（创建或重命名冲突）。
	ErrSpaceExists = errors.New("spacemanager: space already exists")
	// ErrMemberExists 表示客户端已经是该空间的成员（重复加入）。
	ErrMemberExists = errors.New("spacemanager: member already exists")
	// ErrSelfParent 表示试图把空间自身设为父空间。
	ErrSelfParent = errors.New("spacemanager: space cannot be its own parent")
	// ErrParentCycle 表示设置父子关系会形成环。
	ErrParentCycle = errors.New("spacemanager: parent cycle detected")
	// ErrSpaceNotEmpty 表示要求空空间的操作遇到了仍包含成员的空间。
	ErrSpaceNotEmpty = errors.New("spacemanager: space has members")
	// ErrInconsistent 表示 Manager 内部成员/父子/反向索引不变量被破坏。
	ErrInconsistent = errors.New("spacemanager: inconsistent state")
)

// Member 是成员关系快照，包含客户端 ID 与其成员版本 token。
type Member struct {
	ClientID int64  // 客户端 ID（必须为正数）
	Token    uint64 // 成员版本 token（不透明值，允许为 0）
}

// ParentLink 是一条子空间到父空间的父子关系快照。
type ParentLink struct {
	Child  string // 子空间键
	Parent string // 父空间键
}

// SpaceMembership 是一条客户端到空间的成员关系快照（含成员 token）。
type SpaceMembership struct {
	SpaceKey string // 空间键
	Token    uint64 // 成员 token（不透明值，允许为 0）
}

// SpaceSnapshot 是单个空间的确定性成员快照，包含空间键、成员版本与排序后的成员。
type SpaceSnapshot struct {
	SpaceKey string   // 空间键
	Version  uint64   // 成员/删除单调版本（用于快照一致性复核）
	Members  []Member // 按 ClientID 升序排序；空空间为 nil
}

// managerShardCount 是成员表分片数量；空间键按 FNV-1a 哈希固定路由到唯一分片。
const managerShardCount = 32

// spaceShard 承载一组空间键的正向成员表、token 上界与成员/删除版本。
// 锁序：Manager.mu（跨空间协调）先于分片锁；多分片按索引升序加锁，分片锁内禁止回调。
type spaceShard struct {
	mu            sync.RWMutex
	spaces        map[string]map[int64]uint64 // 空间键 -> (客户端 ID -> 成员 token)
	memberSeq     map[string]uint64           // 空间键 -> 已分配/已观测成员 token 上界
	memberVersion map[string]uint64           // 空间键 -> 成员/删除单调版本（删除后保留）
}

// Manager 是并发安全的 Space 成员关系与父子空间管理器。
// Manager 的零值可直接使用，也可通过 New 创建。
type Manager struct {
	mu           sync.RWMutex
	shards       [managerShardCount]spaceShard  // 按空间键哈希分片的成员/token/版本表
	clientSpaces map[int64]map[string]uint64    // 客户端 ID -> (空间键 -> 成员 token)
	parents      map[string]string              // 子空间键 -> 父空间键
	children     map[string]map[string]struct{} // 父空间键 -> 子空间键集合
}

// New 创建一个已初始化内部映射的 Manager。
// 零值 Manager 同样可用；分片映射在首次写入对应分片时惰性初始化。
func New() *Manager {
	return &Manager{
		clientSpaces: make(map[int64]map[string]uint64),
		parents:      make(map[string]string),
		children:     make(map[string]map[string]struct{}),
	}
}

// shardIndex 用 FNV-1a 计算空间键所属分片索引（确定性、无分配）。
func shardIndex(spaceKey string) int {
	h := uint32(2166136261)
	for i := 0; i < len(spaceKey); i++ {
		h ^= uint32(spaceKey[i])
		h *= 16777619
	}
	return int(h % managerShardCount)
}

// shardFor 返回空间键对应的分片指针。
func (m *Manager) shardFor(spaceKey string) *spaceShard {
	return &m.shards[shardIndex(spaceKey)]
}

// lockAllShards 按分片索引升序获取全部分片写锁（固定锁序，避免死锁）。
func (m *Manager) lockAllShards() {
	for i := 0; i < managerShardCount; i++ {
		m.shards[i].mu.Lock()
	}
}

// unlockAllShards 按分片索引降序释放全部分片写锁。
func (m *Manager) unlockAllShards() {
	for i := managerShardCount - 1; i >= 0; i-- {
		m.shards[i].mu.Unlock()
	}
}

// rlockAllShards 按分片索引升序获取全部分片读锁（固定锁序，避免死锁）。
func (m *Manager) rlockAllShards() {
	for i := 0; i < managerShardCount; i++ {
		m.shards[i].mu.RLock()
	}
}

// runlockAllShards 按分片索引降序释放全部分片读锁。
func (m *Manager) runlockAllShards() {
	for i := managerShardCount - 1; i >= 0; i-- {
		m.shards[i].mu.RUnlock()
	}
}

// ensureShardLocked 在持有分片写锁时惰性初始化该分片映射。
func ensureShardLocked(shard *spaceShard) {
	if shard.spaces == nil {
		shard.spaces = make(map[string]map[int64]uint64)
	}
	if shard.memberSeq == nil {
		shard.memberSeq = make(map[string]uint64)
	}
	if shard.memberVersion == nil {
		shard.memberVersion = make(map[string]uint64)
	}
}

// validSpaceKey 判断空间键是否为非空且非纯空白字符串。
func validSpaceKey(key string) bool {
	return strings.TrimSpace(key) != ""
}

// ensureLocked 在持有写锁时惰性初始化零值 Manager 的跨空间映射。
func (m *Manager) ensureLocked() {
	if m.clientSpaces == nil {
		m.clientSpaces = make(map[int64]map[string]uint64)
	}
	if m.parents == nil {
		m.parents = make(map[string]string)
	}
	if m.children == nil {
		m.children = make(map[string]map[string]struct{})
	}
}

// spaceKnownLocked 在持有 Manager.mu 写锁（全部写入已互斥）时检查空间是否存活。
func (m *Manager) spaceKnownLocked(spaceKey string) bool {
	_, ok := m.shardFor(spaceKey).spaces[spaceKey]
	return ok
}

// noteTokenLocked 在持有分片写锁时记录空间已使用的最大 token，避免自动分配复用旧 token。
func (m *Manager) noteTokenLocked(shard *spaceShard, spaceKey string, token uint64) {
	if token > shard.memberSeq[spaceKey] {
		shard.memberSeq[spaceKey] = token
	}
}

// nextTokenLocked 在持有分片写锁时为空间分配严格递增的新成员 token（从 1 开始）。
func (m *Manager) nextTokenLocked(shard *spaceShard, spaceKey string) uint64 {
	shard.memberSeq[spaceKey]++
	return shard.memberSeq[spaceKey]
}

// bumpVersionLocked 在持有分片写锁时递增空间的成员/删除单调版本。
func (m *Manager) bumpVersionLocked(shard *spaceShard, spaceKey string) {
	shard.memberVersion[spaceKey]++
}

// moveSpaceMetaLocked 在重命名时迁移 token 上界与成员版本，并覆盖目标键的历史元数据。
func (m *Manager) moveSpaceMetaLocked(oldShard, newShard *spaceShard, oldKey, newKey string) {
	seq, hasSeq := oldShard.memberSeq[oldKey]
	version, hasVersion := oldShard.memberVersion[oldKey]
	delete(oldShard.memberSeq, oldKey)
	delete(oldShard.memberVersion, oldKey)
	if hasSeq && seq != 0 {
		newShard.memberSeq[newKey] = seq
	} else {
		delete(newShard.memberSeq, newKey)
	}
	if hasVersion && version != 0 {
		newShard.memberVersion[newKey] = version
	} else {
		delete(newShard.memberVersion, newKey)
	}
}

// CreateSpace 登记一个空空间。
// 空间键不能为空或纯空白；若空间已登记（包括 Join 隐式登记）则返回 ErrSpaceExists。
func (m *Manager) CreateSpace(spaceKey string) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return ErrInvalidSpace
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	ensureShardLocked(shard)
	if _, ok := shard.spaces[spaceKey]; ok {
		return ErrSpaceExists
	}
	// 显式创建新代空间：覆盖同键历史墓碑与 token 上界，避免新代沿用旧代版本。
	delete(shard.memberVersion, spaceKey)
	delete(shard.memberSeq, spaceKey)
	shard.spaces[spaceKey] = make(map[int64]uint64)
	return nil
}

// EnsureSpace 确保空间已登记为存活空间并返回 nil。
// 空间已存活时为幂等 no-op；不存在时创建空空间；若存在删除墓碑则清除墓碑与 token 上界，
// 以显式新代重新开始（显式注册路径使用，隐式 Join 不会自动清除墓碑）。
func (m *Manager) EnsureSpace(spaceKey string) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return ErrInvalidSpace
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	ensureShardLocked(shard)
	if _, ok := shard.spaces[spaceKey]; ok {
		return nil
	}
	delete(shard.memberVersion, spaceKey)
	delete(shard.memberSeq, spaceKey)
	shard.spaces[spaceKey] = make(map[int64]uint64)
	return nil
}

// Join 将客户端加入空间。
// 空间不存在时会隐式登记；客户端 ID 必须为正数，token 为不透明版本值（可为 0，
// 不同客户端之间不要求全局唯一）。同一客户端重复加入同一空间（无论 token 是否相同）
// 返回 ErrMemberExists。成功时同时维护正向成员表与客户端反向空间索引。
func (m *Manager) Join(spaceKey string, clientID int64, token uint64) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return ErrInvalidSpace
	}
	if clientID <= 0 {
		return ErrInvalidClient
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	ensureShardLocked(shard)
	members, ok := shard.spaces[spaceKey]
	if !ok {
		if _, tomb := shard.memberVersion[spaceKey]; tomb {
			return ErrSpaceDeleted
		}
		members = make(map[int64]uint64)
		shard.spaces[spaceKey] = members
	}
	if _, exists := members[clientID]; exists {
		return ErrMemberExists
	}
	members[clientID] = token
	reverse := m.clientSpaces[clientID]
	if reverse == nil {
		reverse = make(map[string]uint64)
		m.clientSpaces[clientID] = reverse
	}
	reverse[spaceKey] = token
	m.noteTokenLocked(shard, spaceKey, token)
	m.bumpVersionLocked(shard, spaceKey)
	return nil
}

// JoinAllocated 将客户端加入空间并由 Manager 原子分配单调递增的成员 token（从 1 开始）。
// 空间不存在时隐式登记；校验与重复加入语义同 Join（重复成员返回 ErrMemberExists）。
// 显式 Join 传入的 token 会抬高该空间后续自动分配的上界，避免复用历史 token。
func (m *Manager) JoinAllocated(spaceKey string, clientID int64) (uint64, error) {
	if m == nil {
		return 0, ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return 0, ErrInvalidSpace
	}
	if clientID <= 0 {
		return 0, ErrInvalidClient
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	ensureShardLocked(shard)
	members, ok := shard.spaces[spaceKey]
	if !ok {
		if _, tomb := shard.memberVersion[spaceKey]; tomb {
			return 0, ErrSpaceDeleted
		}
		members = make(map[int64]uint64)
		shard.spaces[spaceKey] = members
	}
	if _, exists := members[clientID]; exists {
		return 0, ErrMemberExists
	}
	token := m.nextTokenLocked(shard, spaceKey)
	members[clientID] = token
	reverse := m.clientSpaces[clientID]
	if reverse == nil {
		reverse = make(map[string]uint64)
		m.clientSpaces[clientID] = reverse
	}
	reverse[spaceKey] = token
	m.bumpVersionLocked(shard, spaceKey)
	return token, nil
}

// Exit 从空间移除客户端。
// 参数非法时返回错误；空间未知或客户端不是成员时幂等返回 (false, nil)；
// 实际移除成员返回 (true, nil)。最后一个成员退出后空间仍保持已知状态。
func (m *Manager) Exit(spaceKey string, clientID int64) (bool, error) {
	if m == nil {
		return false, ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return false, ErrInvalidSpace
	}
	if clientID <= 0 {
		return false, ErrInvalidClient
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	members, ok := shard.spaces[spaceKey]
	if !ok {
		return false, nil
	}
	if _, ok := members[clientID]; !ok {
		return false, nil
	}
	delete(members, clientID)
	reverse := m.clientSpaces[clientID]
	delete(reverse, spaceKey)
	if len(reverse) == 0 {
		delete(m.clientSpaces, clientID)
	}
	m.bumpVersionLocked(shard, spaceKey)
	return true, nil
}

// RemoveMemberIfMatch 执行成员版本 token 的比较并删除（CAS）。
// 仅当空间存在、客户端是该空间成员且当前 token 与参数 token 完全相等时移除成员并返回 true；
// 参数非法、空间/成员不存在或 token 不匹配均返回 false 且不修改任何状态。
// 移除后若客户端不再属于任何空间，会同步清理其反向索引；空空间保留。
func (m *Manager) RemoveMemberIfMatch(spaceKey string, clientID int64, token uint64) bool {
	if m == nil || !validSpaceKey(spaceKey) || clientID <= 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	members := shard.spaces[spaceKey]
	if members == nil {
		return false
	}
	current, ok := members[clientID]
	if !ok || current != token {
		return false
	}
	delete(members, clientID)
	reverse := m.clientSpaces[clientID]
	delete(reverse, spaceKey)
	if len(reverse) == 0 {
		delete(m.clientSpaces, clientID)
	}
	m.bumpVersionLocked(shard, spaceKey)
	return true
}

// RemoveClient 从所有已加入的空间移除指定客户端，并返回移除的成员关系数量。
// 客户端 ID 非正数或 nil Manager 返回 0。空空间保持已知状态，不会被删除。
func (m *Manager) RemoveClient(clientID int64) int {
	if m == nil || clientID <= 0 {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	spaces := m.clientSpaces[clientID]
	if len(spaces) == 0 {
		return 0
	}
	m.lockAllShards()
	defer m.unlockAllShards()
	removed := len(spaces)
	for spaceKey := range spaces {
		shard := m.shardFor(spaceKey)
		delete(shard.spaces[spaceKey], clientID)
		m.bumpVersionLocked(shard, spaceKey)
	}
	delete(m.clientSpaces, clientID)
	return removed
}

// DeleteSpace 删除已登记的 Space。
// 空间键非法返回 ErrInvalidSpace；空间未知返回 ErrSpaceNotFound。
// 删除时原子执行：移除全部成员的成员关系并更新客户端反向索引；解除该空间作为子空间的
// 父链接（若存在父空间，同时从父空间的子列表中移除）；清除该空间作为父空间的所有
// 子链接（子空间本身保留为已知空间且变为无父空间）。删除不会递归删除子空间。
func (m *Manager) DeleteSpace(spaceKey string) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return ErrInvalidSpace
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	members, ok := shard.spaces[spaceKey]
	if !ok {
		return ErrSpaceNotFound
	}
	for clientID := range members {
		reverse := m.clientSpaces[clientID]
		delete(reverse, spaceKey)
		if len(reverse) == 0 {
			delete(m.clientSpaces, clientID)
		}
	}
	delete(shard.spaces, spaceKey)
	if parent, ok := m.parents[spaceKey]; ok {
		delete(m.parents, spaceKey)
		siblings := m.children[parent]
		delete(siblings, spaceKey)
		if len(siblings) == 0 {
			delete(m.children, parent)
		}
	}
	if kids, ok := m.children[spaceKey]; ok {
		for child := range kids {
			delete(m.parents, child)
		}
		delete(m.children, spaceKey)
	}
	m.bumpVersionLocked(shard, spaceKey)
	return nil
}

// RenameSpace 将已存在的空间从 oldKey 重命名为 newKey。
// 新旧空间键必须非空且非纯空白（否则 ErrInvalidSpace）；oldKey 不存在返回
// ErrSpaceNotFound；oldKey 与 newKey 相同且空间存在时幂等返回 nil；
// newKey 已被其他空间占用则返回 ErrSpaceExists。
// 重命名在当前写锁内原子更新成员表、客户端反向空间索引、该空间自身的父链接
// 以及指向该空间的子链接，成员 token 与父子关系保持不变。
func (m *Manager) RenameSpace(oldKey, newKey string) error {
	return m.renameSpace(oldKey, newKey, false)
}

// RenameSpaceIfEmpty 与 RenameSpace 语义一致，但要求空间为空（存在成员时返回
// ErrSpaceNotEmpty）；同名重命名在任意成员状态下仍幂等返回 nil。用于需要保持根包
// “有成员空间拒绝改名”契约的原子适配路径。
func (m *Manager) RenameSpaceIfEmpty(oldKey, newKey string) error {
	return m.renameSpace(oldKey, newKey, true)
}

// renameSpace 在写锁内原子重命名空间；requireEmpty 控制是否拒绝含成员的空间。
func (m *Manager) renameSpace(oldKey, newKey string, requireEmpty bool) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(oldKey) || !validSpaceKey(newKey) {
		return ErrInvalidSpace
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	m.lockAllShards()
	defer m.unlockAllShards()
	oldShard := m.shardFor(oldKey)
	members, ok := oldShard.spaces[oldKey]
	if !ok {
		return ErrSpaceNotFound
	}
	if oldKey == newKey {
		return nil
	}
	if requireEmpty && len(members) > 0 {
		return ErrSpaceNotEmpty
	}
	newShard := m.shardFor(newKey)
	ensureShardLocked(oldShard)
	ensureShardLocked(newShard)
	if _, ok := newShard.spaces[newKey]; ok {
		return ErrSpaceExists
	}
	delete(oldShard.spaces, oldKey)
	newShard.spaces[newKey] = members
	for clientID, token := range members {
		reverse := m.clientSpaces[clientID]
		delete(reverse, oldKey)
		reverse[newKey] = token
	}
	if parent, ok := m.parents[oldKey]; ok {
		delete(m.parents, oldKey)
		m.parents[newKey] = parent
		siblings := m.children[parent]
		delete(siblings, oldKey)
		siblings[newKey] = struct{}{}
	}
	if kids, ok := m.children[oldKey]; ok {
		delete(m.children, oldKey)
		m.children[newKey] = kids
		for child := range kids {
			m.parents[child] = newKey
		}
	}
	m.moveSpaceMetaLocked(oldShard, newShard, oldKey, newKey)
	return nil
}

// SetParent 设置 child 的父空间为 parent。
// 契约要求 child 与 parent 都必须是已登记的已知空间（可通过 CreateSpace 或 Join 登记），
// 否则返回 ErrSpaceNotFound。校验顺序为：非空键、自父拒绝（ErrSelfParent）、
// 空间存在性、同父幂等（返回 nil）、环检测（ErrParentCycle）。
// 环检测沿 parent 的祖先链上溯，若遇到 child 则拒绝；检测通过后才替换旧的父链接。
// 替换父空间时同步维护旧父与新父的子空间集合。
func (m *Manager) SetParent(child, parent string) error {
	if m == nil {
		return ErrNilManager
	}
	if !validSpaceKey(child) || !validSpaceKey(parent) {
		return ErrInvalidSpace
	}
	if child == parent {
		return ErrSelfParent
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	if !m.spaceKnownLocked(child) {
		return ErrSpaceNotFound
	}
	if !m.spaceKnownLocked(parent) {
		return ErrSpaceNotFound
	}
	if current, ok := m.parents[child]; ok && current == parent {
		return nil
	}
	for cur := parent; ; {
		if cur == child {
			return ErrParentCycle
		}
		next, ok := m.parents[cur]
		if !ok {
			break
		}
		cur = next
	}
	if oldParent, ok := m.parents[child]; ok {
		siblings := m.children[oldParent]
		delete(siblings, child)
		if len(siblings) == 0 {
			delete(m.children, oldParent)
		}
	}
	m.parents[child] = parent
	kids := m.children[parent]
	if kids == nil {
		kids = make(map[string]struct{})
		m.children[parent] = kids
	}
	kids[child] = struct{}{}
	return nil
}

// ClearParent 清除 child 的父空间链接。
// child 参数非法返回错误；child 当前没有父空间（包括 child 未登记）时幂等返回
// (false, nil)；实际清除了父链接返回 (true, nil)。
// 清除时同步从旧父空间的子空间集合移除 child。
func (m *Manager) ClearParent(child string) (bool, error) {
	if m == nil {
		return false, ErrNilManager
	}
	if !validSpaceKey(child) {
		return false, ErrInvalidSpace
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.parents[child]
	if !ok {
		return false, nil
	}
	delete(m.parents, child)
	siblings := m.children[parent]
	delete(siblings, child)
	if len(siblings) == 0 {
		delete(m.children, parent)
	}
	return true, nil
}

// Parent 返回 child 当前的父空间键；无父空间、参数非法或 nil Manager 时返回 ("", false)。
func (m *Manager) Parent(child string) (string, bool) {
	if m == nil || !validSpaceKey(child) {
		return "", false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	parent, ok := m.parents[child]
	return parent, ok
}

// Children 返回 parent 的全部直接子空间键，按字典序升序排序的新切片（与内部状态无别名）；
// 无子空间、参数非法或 nil Manager 时返回 nil。
func (m *Manager) Children(parent string) []string {
	if m == nil || !validSpaceKey(parent) {
		return nil
	}
	m.mu.RLock()
	kids := m.children[parent]
	if len(kids) == 0 {
		m.mu.RUnlock()
		return nil
	}
	out := make([]string, 0, len(kids))
	for child := range kids {
		out = append(out, child)
	}
	m.mu.RUnlock()
	sort.Strings(out)
	return out
}

// SnapshotParents 返回全部父子关系的独立快照，按 Child 字典序升序排序。
// 无任何父子关系或 nil Manager 时返回 nil；修改返回切片不会影响 Manager。
func (m *Manager) SnapshotParents() []ParentLink {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	if len(m.parents) == 0 {
		m.mu.RUnlock()
		return nil
	}
	out := make([]ParentLink, 0, len(m.parents))
	for child, parent := range m.parents {
		out = append(out, ParentLink{Child: child, Parent: parent})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Child < out[j].Child })
	return out
}

// SnapshotMembers 返回指定空间的成员快照，按 ClientID 升序排序。
// 返回的是独立切片副本（修改切片或元素不影响 Manager）；空间不存在、成员为空、
// 参数非法或 nil Manager 时返回 nil。
func (m *Manager) SnapshotMembers(spaceKey string) []Member {
	if m == nil || !validSpaceKey(spaceKey) {
		return nil
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	members := shard.spaces[spaceKey]
	if len(members) == 0 {
		shard.mu.RUnlock()
		return nil
	}
	out := make([]Member, 0, len(members))
	for clientID, token := range members {
		out = append(out, Member{ClientID: clientID, Token: token})
	}
	shard.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ClientID < out[j].ClientID })
	return out
}

// WalkSpaceMembers 在 Manager 读锁内无排序地遍历指定空间的全部成员，并返回空间成员版本。
// 这是供内部广播热路径使用的低分配接口：不分配中间切片、不排序（遍历顺序不确定）。
// 空间不存在、空间键非法或 nil Manager 时返回 (0, false)；空空间返回 (version, true)
// 且不调用 fn。fn 为 nil 时仅读取版本。
//
// 安全约定：fn 在 Manager 读锁与调用方可能持有的锁内同步执行，必须只做只读映射或写入
// 调用方自备切片，禁止阻塞、再次获取其他锁、调用根包回调或修改 Manager 状态；
// 返回 false 可提前终止遍历，但不影响返回的版本与 ok 语义。
func (m *Manager) WalkSpaceMembers(spaceKey string, fn func(clientID int64, token uint64) bool) (uint64, bool) {
	if m == nil || !validSpaceKey(spaceKey) {
		return 0, false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	members, ok := shard.spaces[spaceKey]
	if !ok {
		shard.mu.RUnlock()
		return 0, false
	}
	version := shard.memberVersion[spaceKey]
	if fn != nil {
		for clientID, token := range members {
			if !fn(clientID, token) {
				break
			}
		}
	}
	shard.mu.RUnlock()
	return version, true
}

// SpacesOf 返回客户端当前加入的全部空间键，按字典序升序排序的新切片（无别名）。
// 客户端 ID 非正数、未加入任何空间或 nil Manager 时返回 nil。
func (m *Manager) SpacesOf(clientID int64) []string {
	if m == nil || clientID <= 0 {
		return nil
	}
	m.mu.RLock()
	spaces := m.clientSpaces[clientID]
	if len(spaces) == 0 {
		m.mu.RUnlock()
		return nil
	}
	out := make([]string, 0, len(spaces))
	for spaceKey := range spaces {
		out = append(out, spaceKey)
	}
	m.mu.RUnlock()
	sort.Strings(out)
	return out
}

// HasSpace 判断空间是否已登记；参数非法或 nil Manager 返回 false。
func (m *Manager) HasSpace(spaceKey string) bool {
	if m == nil || !validSpaceKey(spaceKey) {
		return false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	_, ok := shard.spaces[spaceKey]
	shard.mu.RUnlock()
	return ok
}

// HasMember 判断客户端是否为指定空间的成员；参数非法或 nil Manager 返回 false。
func (m *Manager) HasMember(spaceKey string, clientID int64) bool {
	if m == nil || !validSpaceKey(spaceKey) || clientID <= 0 {
		return false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	_, ok := shard.spaces[spaceKey][clientID]
	shard.mu.RUnlock()
	return ok
}

// MemberToken 返回客户端在指定空间中的成员版本 token。
// 空间/成员不存在、参数非法或 nil Manager 时返回 (0, false)。
func (m *Manager) MemberToken(spaceKey string, clientID int64) (uint64, bool) {
	if m == nil || !validSpaceKey(spaceKey) || clientID <= 0 {
		return 0, false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	token, ok := shard.spaces[spaceKey][clientID]
	shard.mu.RUnlock()
	return token, ok
}

// Len 返回指定空间的成员数量；空间不存在、参数非法或 nil Manager 返回 0。
func (m *Manager) Len(spaceKey string) int {
	if m == nil || !validSpaceKey(spaceKey) {
		return 0
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	n := len(shard.spaces[spaceKey])
	shard.mu.RUnlock()
	return n
}

// MemberVersion 返回空间当前的成员/删除单调版本（每次成功成员变更或删除空间递增）。
// 已删除空间保留其最后版本以便调用方识别变化；未知空间、参数非法或 nil Manager 返回 0。
func (m *Manager) MemberVersion(spaceKey string) uint64 {
	if m == nil || !validSpaceKey(spaceKey) {
		return 0
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	version := shard.memberVersion[spaceKey]
	shard.mu.RUnlock()
	return version
}

// SpaceNames 返回全部已登记空间键，按字典序升序排序的新切片（与内部状态无别名）。
// 无任何空间、nil Manager 或空结果时返回 nil。
func (m *Manager) SpaceNames() []string {
	if m == nil {
		return nil
	}
	m.rlockAllShards()
	total := 0
	for i := range m.shards {
		total += len(m.shards[i].spaces)
	}
	if total == 0 {
		m.runlockAllShards()
		return nil
	}
	out := make([]string, 0, total)
	for i := range m.shards {
		for spaceKey := range m.shards[i].spaces {
			out = append(out, spaceKey)
		}
	}
	m.runlockAllShards()
	sort.Strings(out)
	return out
}

// MembershipsOf 返回客户端当前全部成员关系（含空间键与 token），按 SpaceKey 升序排序。
// 返回独立切片；无成员关系、参数非法或 nil Manager 时返回 nil。
func (m *Manager) MembershipsOf(clientID int64) []SpaceMembership {
	if m == nil || clientID <= 0 {
		return nil
	}
	m.mu.RLock()
	spaces := m.clientSpaces[clientID]
	if len(spaces) == 0 {
		m.mu.RUnlock()
		return nil
	}
	out := make([]SpaceMembership, 0, len(spaces))
	for spaceKey, token := range spaces {
		out = append(out, SpaceMembership{SpaceKey: spaceKey, Token: token})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].SpaceKey < out[j].SpaceKey })
	return out
}

// SnapshotSpace 原子返回指定空间的成员快照与成员版本。
// 空间不存在、参数非法或 nil Manager 返回 (zero, false)；空空间返回 Members 为 nil 与
// 当前 Version。返回的 Members 为按 ClientID 升序排序的独立副本。
func (m *Manager) SnapshotSpace(spaceKey string) (SpaceSnapshot, bool) {
	if m == nil || !validSpaceKey(spaceKey) {
		return SpaceSnapshot{}, false
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	members, ok := shard.spaces[spaceKey]
	if !ok {
		shard.mu.RUnlock()
		return SpaceSnapshot{}, false
	}
	snap := SpaceSnapshot{SpaceKey: spaceKey, Version: shard.memberVersion[spaceKey]}

	if len(members) > 0 {
		snap.Members = make([]Member, 0, len(members))
		for clientID, token := range members {
			snap.Members = append(snap.Members, Member{ClientID: clientID, Token: token})
		}
	}
	shard.mu.RUnlock()
	if len(snap.Members) > 0 {
		sort.Slice(snap.Members, func(i, j int) bool { return snap.Members[i].ClientID < snap.Members[j].ClientID })
	}
	return snap, true
}

// SnapshotSpaces 返回全部已登记空间的确定性快照，按 SpaceKey 升序排序，
// 每个空间的 Members 按 ClientID 升序排序且与内部状态无别名。
// 无任何空间或 nil Manager 时返回 nil。
func (m *Manager) SnapshotSpaces() []SpaceSnapshot {
	if m == nil {
		return nil
	}
	m.rlockAllShards()
	total := 0
	for i := range m.shards {
		total += len(m.shards[i].spaces)
	}
	if total == 0 {
		m.runlockAllShards()
		return nil
	}
	out := make([]SpaceSnapshot, 0, total)
	for i := range m.shards {
		shard := &m.shards[i]
		for spaceKey, members := range shard.spaces {
			snap := SpaceSnapshot{SpaceKey: spaceKey, Version: shard.memberVersion[spaceKey]}
			if len(members) > 0 {
				snap.Members = make([]Member, 0, len(members))
				for clientID, token := range members {
					snap.Members = append(snap.Members, Member{ClientID: clientID, Token: token})
				}
			}
			out = append(out, snap)
		}
	}
	m.runlockAllShards()
	sort.Slice(out, func(i, j int) bool { return out[i].SpaceKey < out[j].SpaceKey })
	for i := range out {
		sort.Slice(out[i].Members, func(a, b int) bool { return out[i].Members[a].ClientID < out[i].Members[b].ClientID })
	}
	return out
}

// ReplaceMembers 在单个写锁事务内原子替换指定空间的全部成员（空间必须已登记）。
// 所有输入先完整校验（客户端 ID 必须为正、重复 ClientID 返回 ErrMemberExists），
// 任一校验失败不修改任何状态。返回被移除的旧成员（按 ClientID 升序，无移除返回 nil）；
// 同一客户端 token 变化只更新 token 不视为移除。成员集合与 token 均未变化时幂等 no-op
// 且不递增版本。空输入等价于清空成员并保留已知空间。执行时同步维护客户端反向索引。
func (m *Manager) ReplaceMembers(spaceKey string, members []Member) ([]Member, error) {
	if m == nil {
		return nil, ErrNilManager
	}
	if !validSpaceKey(spaceKey) {
		return nil, ErrInvalidSpace
	}
	desired := make(map[int64]uint64, len(members))
	for _, member := range members {
		if member.ClientID <= 0 {
			return nil, ErrInvalidClient
		}
		if _, dup := desired[member.ClientID]; dup {
			return nil, ErrMemberExists
		}
		desired[member.ClientID] = member.Token
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	shard := m.shardFor(spaceKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	current, ok := shard.spaces[spaceKey]
	if !ok {
		return nil, ErrSpaceNotFound
	}
	changed := len(current) != len(desired)
	var removed []Member
	for clientID, oldToken := range current {
		newToken, exists := desired[clientID]
		if !exists {
			removed = append(removed, Member{ClientID: clientID, Token: oldToken})
			changed = true
			continue
		}
		if newToken != oldToken {
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	for clientID := range current {
		if _, exists := desired[clientID]; exists {
			continue
		}
		reverse := m.clientSpaces[clientID]
		delete(reverse, spaceKey)
		if len(reverse) == 0 {
			delete(m.clientSpaces, clientID)
		}
	}
	for clientID, token := range desired {
		oldToken, existed := current[clientID]
		if existed && oldToken == token {
			continue
		}
		reverse := m.clientSpaces[clientID]
		if reverse == nil {
			reverse = make(map[string]uint64)
			m.clientSpaces[clientID] = reverse
		}
		reverse[spaceKey] = token
		m.noteTokenLocked(shard, spaceKey, token)
	}
	shard.spaces[spaceKey] = desired
	m.bumpVersionLocked(shard, spaceKey)
	if len(removed) == 0 {
		return nil, nil
	}
	sort.Slice(removed, func(i, j int) bool { return removed[i].ClientID < removed[j].ClientID })
	return removed, nil
}

// ReplaceClientSpaces 在单个写锁事务内原子替换指定客户端加入的全部空间成员关系。
// 所有目标空间必须已登记（否则 ErrSpaceNotFound 且不修改任何状态），重复 SpaceKey 返回
// ErrMemberExists，非法键/客户端返回 ErrInvalidSpace/ErrInvalidClient。返回被移除的
// 空间键（字典序升序，无移除返回 nil）；token 变化只更新不视为移除。关系未变化时幂等
// no-op 且不递增版本；空输入等价于从全部空间退出该客户端。同步维护正向成员表与版本。
func (m *Manager) ReplaceClientSpaces(clientID int64, memberships []SpaceMembership) ([]string, error) {
	if m == nil {
		return nil, ErrNilManager
	}
	if clientID <= 0 {
		return nil, ErrInvalidClient
	}
	desired := make(map[string]uint64, len(memberships))
	for _, membership := range memberships {
		if !validSpaceKey(membership.SpaceKey) {
			return nil, ErrInvalidSpace
		}
		if _, dup := desired[membership.SpaceKey]; dup {
			return nil, ErrMemberExists
		}
		desired[membership.SpaceKey] = membership.Token
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureLocked()
	m.lockAllShards()
	defer m.unlockAllShards()
	for spaceKey := range desired {
		if _, ok := m.shardFor(spaceKey).spaces[spaceKey]; !ok {
			return nil, ErrSpaceNotFound
		}
	}
	current := m.clientSpaces[clientID]
	changed := len(current) != len(desired)
	if !changed {
		for spaceKey, token := range desired {
			currentToken, exists := current[spaceKey]
			if !exists || currentToken != token {
				changed = true
				break
			}
		}
	}
	if !changed {
		return nil, nil
	}
	var removed []string
	for spaceKey := range current {
		if _, keep := desired[spaceKey]; keep {
			continue
		}
		removed = append(removed, spaceKey)
	}
	reverse := current
	if reverse == nil && len(desired) > 0 {
		reverse = make(map[string]uint64)
		m.clientSpaces[clientID] = reverse
	}
	for _, spaceKey := range removed {
		shard := m.shardFor(spaceKey)
		delete(shard.spaces[spaceKey], clientID)
		delete(reverse, spaceKey)
		m.bumpVersionLocked(shard, spaceKey)
	}
	for spaceKey, token := range desired {
		oldToken, existed := current[spaceKey]
		if existed && oldToken == token {
			continue
		}
		shard := m.shardFor(spaceKey)
		shard.spaces[spaceKey][clientID] = token
		reverse[spaceKey] = token
		m.noteTokenLocked(shard, spaceKey, token)
		m.bumpVersionLocked(shard, spaceKey)
	}
	if len(reverse) == 0 {
		delete(m.clientSpaces, clientID)
	} else {
		m.clientSpaces[clientID] = reverse
	}
	if len(removed) == 0 {
		return nil, nil
	}
	sort.Strings(removed)
	return removed, nil
}

// Validate 校验 Manager 内部成员正向表、客户端反向索引、父子双向索引及无环不变量。
// nil Manager 返回 ErrNilManager；一致（含未初始化的零值 Manager）返回 nil；
// 不一致时返回以 ErrInconsistent 包装的确定性错误（按排序后的键/客户端 ID 报告）。
func (m *Manager) Validate() error {
	if m == nil {
		return ErrNilManager
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	m.rlockAllShards()
	defer m.runlockAllShards()
	if err := m.validateMembersLocked(); err != nil {
		return err
	}
	return m.validateParentsLocked()
}

// CheckMembers 在单次分片读锁内原子核对一批成员关系，逐项返回 ClientID 与 Token 是否仍匹配。
// 参数非法、nil Manager、空输入或空间不存在时返回长度等于 members 的全 false 切片；
// 本方法不修改任何状态，也不执行回调，供广播批量复核预检使用（最终发送仍需精确锁内复核）。
func (m *Manager) CheckMembers(spaceKey string, members []Member) []bool {
	current := make([]bool, len(members))
	if m == nil || !validSpaceKey(spaceKey) || len(members) == 0 {
		return current
	}
	shard := m.shardFor(spaceKey)
	shard.mu.RLock()
	spaceMembers := shard.spaces[spaceKey]
	if spaceMembers != nil {
		for i, member := range members {
			token, ok := spaceMembers[member.ClientID]
			current[i] = ok && token == member.Token
		}
	}
	shard.mu.RUnlock()
	return current
}

// validateMembersLocked 在持有 Manager.mu 与全部分片读锁时校验成员索引与反向索引一致。
func (m *Manager) validateMembersLocked() error {
	type shardSpace struct {
		spaceKey string
		shard    *spaceShard
	}
	var spaceRefs []shardSpace
	for i := range m.shards {
		shard := &m.shards[i]
		for spaceKey := range shard.spaces {
			spaceRefs = append(spaceRefs, shardSpace{spaceKey: spaceKey, shard: shard})
		}
	}
	sort.Slice(spaceRefs, func(i, j int) bool { return spaceRefs[i].spaceKey < spaceRefs[j].spaceKey })
	for _, ref := range spaceRefs {
		spaceKey := ref.spaceKey
		shard := ref.shard
		if !validSpaceKey(spaceKey) {
			return fmt.Errorf("%w: invalid space key %q", ErrInconsistent, spaceKey)
		}
		members := shard.spaces[spaceKey]
		if members == nil {
			return fmt.Errorf("%w: space %q has nil members map", ErrInconsistent, spaceKey)
		}
		ids := sortedClientIDs(members)
		for _, clientID := range ids {
			if clientID <= 0 {
				return fmt.Errorf("%w: space %q has invalid client %d", ErrInconsistent, spaceKey, clientID)
			}
			token := members[clientID]
			if token > shard.memberSeq[spaceKey] {
				return fmt.Errorf("%w: space %q client %d token %d exceeds seq %d", ErrInconsistent, spaceKey, clientID, token, shard.memberSeq[spaceKey])
			}
			reverse := m.clientSpaces[clientID]
			if reverse == nil {
				return fmt.Errorf("%w: client %d missing reverse index for space %q", ErrInconsistent, clientID, spaceKey)
			}
			reverseToken, ok := reverse[spaceKey]
			if !ok || reverseToken != token {
				return fmt.Errorf("%w: client %d space %q reverse token mismatch", ErrInconsistent, clientID, spaceKey)
			}
		}
	}
	for _, clientID := range sortedClientSpaceIDs(m.clientSpaces) {
		if clientID <= 0 {
			return fmt.Errorf("%w: invalid client %d in reverse index", ErrInconsistent, clientID)
		}
		spaces := m.clientSpaces[clientID]
		if len(spaces) == 0 {
			return fmt.Errorf("%w: client %d has empty reverse index", ErrInconsistent, clientID)
		}
		for _, spaceKey := range sortedStringKeys(spaces) {
			members, ok := m.shardFor(spaceKey).spaces[spaceKey]
			if !ok {
				return fmt.Errorf("%w: client %d reverse references unknown space %q", ErrInconsistent, clientID, spaceKey)
			}
			reverseToken := spaces[spaceKey]
			forwardToken, ok := members[clientID]
			if !ok || forwardToken != reverseToken {
				return fmt.Errorf("%w: client %d space %q forward token mismatch", ErrInconsistent, clientID, spaceKey)
			}
		}
	}
	return nil
}

// validateParentsLocked 在持锁状态下校验父链索引合法且无环。
func (m *Manager) validateParentsLocked() error {
	childKeys := sortedStringKeys(m.parents)
	for _, child := range childKeys {
		if !validSpaceKey(child) {
			return fmt.Errorf("%w: invalid parent child key %q", ErrInconsistent, child)
		}
		parent := m.parents[child]
		if !m.spaceKnownLocked(child) {
			return fmt.Errorf("%w: parent link child %q is not a known space", ErrInconsistent, child)
		}
		if !m.spaceKnownLocked(parent) {
			return fmt.Errorf("%w: parent link parent %q is not a known space", ErrInconsistent, parent)
		}
		if child == parent {
			return fmt.Errorf("%w: space %q is its own parent", ErrInconsistent, child)
		}
		kids := m.children[parent]
		if _, ok := kids[child]; !ok {
			return fmt.Errorf("%w: parent link %q -> %q missing in children index", ErrInconsistent, child, parent)
		}
	}
	parentKeys := sortedChildrenKeys(m.children)
	for _, parent := range parentKeys {
		kids := m.children[parent]
		if len(kids) == 0 {
			return fmt.Errorf("%w: parent %q has empty children set", ErrInconsistent, parent)
		}
		if !m.spaceKnownLocked(parent) {
			return fmt.Errorf("%w: children index parent %q is not a known space", ErrInconsistent, parent)
		}
		for _, child := range sortedStringSetKeys(kids) {
			got, ok := m.parents[child]
			if !ok || got != parent {
				return fmt.Errorf("%w: children link %q -> %q missing parent link", ErrInconsistent, child, parent)
			}
		}
	}
	for _, start := range childKeys {
		seen := make(map[string]struct{})
		for cur := start; ; {
			if _, dup := seen[cur]; dup {
				return fmt.Errorf("%w: parent cycle detected at %q", ErrInconsistent, cur)
			}
			seen[cur] = struct{}{}
			next, ok := m.parents[cur]
			if !ok {
				break
			}
			cur = next
		}
	}
	return nil
}

// sortedStringKeys 返回 map 的有序 key 列表。
func sortedStringKeys[V any](m map[string]V) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// sortedStringSetKeys 返回集合 map 的有序 key 列表。
func sortedStringSetKeys(m map[string]struct{}) []string {
	return sortedStringKeys(m)
}

// sortedClientIDs 返回客户端 ID map 的有序 key 列表。
func sortedClientIDs(m map[int64]uint64) []int64 {
	if len(m) == 0 {
		return nil
	}
	out := make([]int64, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// sortedClientSpaceIDs 返回嵌套客户端空间 map 的有序 key 列表。
func sortedClientSpaceIDs(m map[int64]map[string]uint64) []int64 {
	if len(m) == 0 {
		return nil
	}
	out := make([]int64, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// sortedChildrenKeys 返回子空间集合 map 的有序 key 列表。
func sortedChildrenKeys(m map[string]map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
