package ws

// 本文件实现 Space 成员关系、父子空间约束与同步单播/广播发送：
// 成员表由 SpaceMutex 保护，客户端空间索引由 Client.rwMutex 保护；
// 发送前通过成员版本 token 与最终锁域复核避免陈旧成员/已删除空间误发。

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/protocol"
	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

// SpaceAuth 是空间准入/发送前权限校验回调（在无锁状态下执行并隔离 panic）。
type SpaceAuth func(c *Client) bool

// lockRelation 获取并锁定空间关系锁：已注册空间使用所属 Server 适配器的命名空间关系锁，
// 未注册空间使用全局未注册适配器的命名空间关系锁；若锁定期间 owner 发生变化则重试。
// 返回解锁函数。
func (s *Space) lockRelation() func() {
	for {
		owner := s.ownerServer()
		a := adapterForOwner(owner)
		a.relMu.Lock()
		if s.ownerServer() == owner {
			return a.relMu.Unlock
		}
		a.relMu.Unlock()
	}
}

// spaceHooks 汇总 Space 的实例级编码钩子（测试注入/自定义 JSON 编码）。
// 字段名保持兼容既有白盒测试赋值；生产经 jsonMarshaler 访问器加锁读取。
type spaceHooks struct {
	jsonMarshal func(any) ([]byte, error) // 可选实例级 JSON 编码入口，由 SpaceMutex 保护
}

// Space 表示一个逻辑分组/房间。
// 空间成员/成员 token/成员版本/父子关系由所属命名空间 spaceManagerAdapter 的
// spacemanager.Manager 权威持有；Space 自身仅保存名称、权限策略、生命周期与 owner 投影
// （由 SpaceMutex 保护）。读取请使用访问器/快照，成员变更请使用 Join/Exit/DeleteClient 等 API。
type Space struct {
	name              string        // name 命名空间（由 SpaceMutex 保护）；修改名称请使用 Rename/SetName，读取请使用 GetName。
	spaceAuth         SpaceAuth     // spaceAuth 空间权限认证回调（由 SpaceMutex 保护）。
	spaceMutex        *sync.RWMutex // 空间 锁
	deleted           bool          // 是否已删除（由 SpaceMutex 保护）；删除墓碑权威在 Manager
	deletedVersion    uint64        // 删除后最终成员/删除版本快照（由 SpaceMutex 保护）
	requireAuth       bool          // 加入时是否要求客户端已认证（由 SpaceMutex 保护）
	recheckAuthOnSend bool          // 发送前是否重新执行 SpaceAuth（由 SpaceMutex 保护）
	policyVersion     atomic.Uint64 // policyVersion 在 SetSpaceAuth 成功替换策略时递增；异步认证任务绑定派发时的版本。
	owner             *Server       // 所属 Server（由 SpaceMutex 保护）
	shadowMismatches  atomic.Uint64 // shadow 预检失配计数（观测用，不改变发送行为）
	memberBufMu       sync.Mutex    // 广播快照复用缓冲（仅用于顺序/并发安全借还，不参与成员关系语义）。 每空间保留少量槽位以支持并发广播复用，限制保留数量避免长期占用大内存。
	memberBufs        [][]spaceMember
	spaceHooks        // 实例级编码钩子（匿名嵌入分组；生产访问器读取）
}

// fallbackSpaceMutex 用于零值 Space（SpaceMutex == nil）的并发保护，
// 避免惰性创建 SpaceMutex 时引入新的数据竞争。
var fallbackSpaceMutex sync.RWMutex

// spaceLock 返回空间锁，SpaceMutex 为 nil 时返回全局兜底锁。
func (s *Space) spaceLock() *sync.RWMutex {
	if s != nil && s.spaceMutex != nil {
		return s.spaceMutex
	}
	return &fallbackSpaceMutex
}

// NewSpace 新建空间。
// auth 非空时默认要求客户端已认证（c.IsAuthenticated()）并通过 auth 校验；
// auth 为 nil 表示显式开放空间（不要求认证）。可通过 SetRequireAuth 调整策略。
func NewSpace(name string, auth SpaceAuth) (*Space, error) {
	if strings.TrimSpace(name) == "" {
		return nil, NewSpaceError(SPACE_ERROR_UNKNOWN, "space name is empty")
	}
	s := &Space{
		name:        name,
		spaceAuth:   auth,
		spaceMutex:  new(sync.RWMutex),
		requireAuth: auth != nil,
	}

	return s, nil
}

// GetName 返回空间名称的安全快照；nil 安全。
func (s *Space) GetName() string {
	if s == nil {
		return ""
	}
	mu := s.spaceLock()
	mu.RLock()
	name := s.name
	mu.RUnlock()
	return name
}

// SetName 修改空间名称，语义与 Rename 完全一致（nil/空名/已删除/存在成员等校验均委托 Rename）。
func (s *Space) SetName(name string) error {
	return s.Rename(name)
}

// GetClients 返回空间当前成员表的独立只读快照 Map（与内部状态无别名）；nil/零值空间返回 nil。
// v2 起不再返回 live 指针：修改返回 Map 不会影响空间成员关系；成员关系请通过
// Join/Exit/DeleteClient/Client.JoinSpace/Client.ExitSpace 维护。
func (s *Space) GetClients() *Map[int64, *Client] {
	if s == nil {
		return nil
	}
	name := s.currentName()
	if name == "" {
		return nil
	}
	members := s.snapshotMembers()
	out := NewMap[int64, *Client]()
	for _, member := range members {
		out.Set(member.id, member.client)
	}
	return out
}

// SetClients 已收紧为空操作兼容 shim：空间成员关系由 spacemanager.Manager 单一数据源持有，
// 不再允许通过替换 Map 指针绕过成员不变量。
//
// Deprecated: 请使用 Join/Exit/DeleteClient 维护成员关系。
func (s *Space) SetClients(clients *Map[int64, *Client]) {
	_ = clients
}

// GetSpaceAuth 返回空间权限认证回调快照；nil 安全。
func (s *Space) GetSpaceAuth() SpaceAuth {
	if s == nil {
		return nil
	}
	mu := s.spaceLock()
	mu.RLock()
	auth := s.spaceAuth
	mu.RUnlock()
	return auth
}

// GetFatherSpace 返回当前父空间引用（经由 Manager 父子关系与指针解析）；nil 安全。
func (s *Space) GetFatherSpace() *Space {
	if s == nil {
		return nil
	}
	a, name := s.spaceShadowAdapterAndName()
	if a == nil || name == "" {
		return nil
	}
	return a.parentSpaceFor(s, name)
}

// SetSpaceAuth 设置空间权限认证回调（并发安全）。
func (s *Space) SetSpaceAuth(auth SpaceAuth) {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	s.spaceAuth = auth
	s.policyVersion.Add(1)
	mu.Unlock()
}

// SetRequireAuth 设置加入时是否要求客户端已认证。
// 关闭仅影响 IsAuthenticated 前置检查，若设置了 SpaceAuth 仍会执行回调。
func (s *Space) SetRequireAuth(require bool) {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	s.requireAuth = require
	mu.Unlock()
}

// RequireAuth 返回加入时是否要求客户端已认证。
func (s *Space) RequireAuth() bool {
	if s == nil {
		return false
	}
	mu := s.spaceLock()
	mu.RLock()
	require := s.requireAuth
	mu.RUnlock()
	return require
}

// SetRecheckAuthOnSend 设置发送前是否重新执行 SpaceAuth 回调。
// 开启后广播/单播前会在锁外复核成员权限；默认仅加入时校验权限。
func (s *Space) SetRecheckAuthOnSend(recheck bool) {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	s.recheckAuthOnSend = recheck
	mu.Unlock()
}

// SetFatherSpace 并发安全地设置父空间引用（安全兼容 shim，委托 SetFatherSpaceChecked）。
//
// Deprecated: 无返回值的旧签名会静默忽略非法父子关系；新代码请使用 SetFatherSpaceChecked。
// v2 起父子关系由 spacemanager.Manager 权威持有，该入口不再绕过校验写入。
func (s *Space) SetFatherSpace(parent *Space) {
	if s == nil {
		return
	}
	adapter, _ := s.setFatherSpaceInternal(parent, false)
	if adapter != nil {
		adapter.validateShadow(nil)
	}
}

// SetFatherSpaceChecked 并发安全地设置父空间并返回校验错误。
// 校验自引用、父空间已删除、成环；若当前空间已注册则父空间必须注册在同一 Server。
func (s *Space) SetFatherSpaceChecked(parent *Space) error {
	if s == nil {
		return NewSpaceError(SPACE_ERROR_UNKNOWN, "space is nil")
	}
	adapter, err := s.setFatherSpaceInternal(parent, true)
	if err == nil && adapter != nil {
		adapter.validateShadow(nil)
	}
	return err
}

// lockFatherRelations 按稳定顺序锁定子空间与父空间所属适配器的关系锁，
// 避免跨适配器设置父子关系时父名快照与并发 Rename 竞争。父空间为 nil 时等价 lockRelation。
func (s *Space) lockFatherRelations(parent *Space) func() {
	if parent == nil {
		return s.lockRelation()
	}
	for {
		childOwner := s.ownerServer()
		parentOwner := parent.ownerServer()
		childAdapter := adapterForOwner(childOwner)
		parentAdapter := adapterForOwner(parentOwner)
		if childAdapter == parentAdapter {
			childAdapter.relMu.Lock()
			if s.ownerServer() == childOwner && parent.ownerServer() == parentOwner {
				return childAdapter.relMu.Unlock
			}
			childAdapter.relMu.Unlock()
			continue
		}
		first, second := childAdapter, parentAdapter
		if first.namespace > second.namespace {
			first, second = second, first
		}
		first.relMu.Lock()
		second.relMu.Lock()
		if s.ownerServer() == childOwner && parent.ownerServer() == parentOwner {
			return func() {
				second.relMu.Unlock()
				first.relMu.Unlock()
			}
		}
		second.relMu.Unlock()
		first.relMu.Unlock()
	}
}

// setFatherSpaceInternal 在命名空间关系锁/ServerMutex/SpaceMutex 内校验并通过 Manager 设置父空间，
// 返回需在锁外比对的适配器。
func (s *Space) setFatherSpaceInternal(parent *Space, checked bool) (*spaceManagerAdapter, error) {
	unlock := s.lockFatherRelations(parent)
	defer unlock()
	mu := s.spaceLock()
	mu.RLock()
	owner := s.owner
	name := s.name
	mu.RUnlock()
	if err := validateFatherRelation(s, parent, owner, owner != nil); err != nil {
		if checked {
			return nil, err
		}
		return nil, nil
	}
	parentName := ""
	if parent != nil {
		parentName = parent.currentName()
		if strings.TrimSpace(parentName) == "" {
			if checked {
				return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "father space is not registered on server", ErrSpaceNotFound)
			}
			return nil, nil
		}
		if parent != s && parentName == name {
			if checked {
				return nil, mapSpaceManagerError(SPACE_ERROR_JOIN, spacemanager.ErrSelfParent)
			}
			return nil, nil
		}
	}
	mu.Lock()
	if s.deleted {
		mu.Unlock()
		if checked {
			return nil, newSpaceErrorWithCause(SPACE_ERROR_UNKNOWN, "space is deleted", ErrSpaceDeleted)
		}
		return nil, nil
	}
	adapter := adapterForOwner(s.owner)
	var err error
	if parent == nil {
		adapter.clearParentFor(s, name)
	} else {
		err = adapter.setParentChecked(s, name, parent, parentName)
	}
	mu.Unlock()
	if err != nil {
		if checked {
			return nil, mapSpaceManagerError(SPACE_ERROR_JOIN, err)
		}
		return nil, nil
	}
	return adapter, nil
}

// mapSpaceManagerError 将 spacemanager 哨兵错误映射为根包 *SpaceError。
func mapSpaceManagerError(code SpaceErrorType, err error) error {
	switch {
	case errors.Is(err, spacemanager.ErrSelfParent):
		return NewSpaceError(code, "space cannot be its own father")
	case errors.Is(err, spacemanager.ErrParentCycle):
		return NewSpaceError(code, "father space cycle detected")
	case errors.Is(err, spacemanager.ErrSpaceDeleted):
		return newSpaceErrorWithCause(code, "father space is deleted", ErrSpaceDeleted)
	case errors.Is(err, spacemanager.ErrSpaceNotFound):
		return NewSpaceError(code, "father space is not registered on server")
	case errors.Is(err, spacemanager.ErrInvalidSpace):
		return newSpaceErrorWithCause(code, "space is deleted", ErrSpaceDeleted)
	case errors.Is(err, spacemanager.ErrMemberExists):
		return NewSpaceError(code, "space already joined")
	default:
		return NewSpaceError(code, err.Error())
	}
}

// validateFatherRelation 校验 child->parent 父子关系（调用方必须持有对应空间关系锁）。
// server 非 nil 时要求 parent 注册在该 Server 且属于同一 Server；requireRegistered 为 true
// 时要求 parent 已注册（owner 非 nil）。禁止自引用、已删除父空间、跨 Server 与成环。
func validateFatherRelation(child, parent *Space, server *Server, requireRegistered bool) error {
	var serverSpaces *Map[string, *Space]
	if server != nil {
		server.spacesMu.RLock()
		serverSpaces = server.spaces
		server.spacesMu.RUnlock()
	}
	return validateFatherRelationWithSpaces(child, parent, server, requireRegistered, serverSpaces)
}

// validateFatherRelationWithSpaces 使用调用方已安全捕获的 server 空间注册表执行校验。
func validateFatherRelationWithSpaces(child, parent *Space, server *Server, requireRegistered bool, serverSpaces *Map[string, *Space]) error {
	if parent == nil {
		return nil
	}
	if parent == child {
		return NewSpaceError(SPACE_ERROR_JOIN, "space cannot be its own father")
	}
	pMu := parent.spaceLock()
	pMu.RLock()
	pDeleted := parent.deleted
	pOwner := parent.owner
	pName := parent.name
	pMu.RUnlock()
	if pDeleted {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "father space is deleted", ErrSpaceDeleted)
	}
	if server != nil {
		if pOwner != nil && pOwner != server {
			return NewSpaceError(SPACE_ERROR_JOIN, "father space belongs to another server")
		}
		if requireRegistered {
			if pOwner != server || serverSpaces == nil {
				return NewSpaceError(SPACE_ERROR_JOIN, "father space is not registered on server")
			}
			if registered, ok := serverSpaces.Get(pName); !ok || registered != parent {
				return NewSpaceError(SPACE_ERROR_JOIN, "father space is not registered on server")
			}
		}
	} else if requireRegistered {
		if pOwner == nil {
			return NewSpaceError(SPACE_ERROR_JOIN, "father space is not registered on server")
		}
		cOwner := child.ownerServer()
		if cOwner != nil && pOwner != cOwner {
			return NewSpaceError(SPACE_ERROR_JOIN, "father space belongs to another server")
		}
	}
	// 环检测：沿父链遍历，若回到 child 或已访问节点则成环。
	visited := map[*Space]bool{child: true}
	for cur := parent; cur != nil; cur = cur.fatherSpace() {
		if visited[cur] {
			return NewSpaceError(SPACE_ERROR_JOIN, "father space cycle detected")
		}
		visited[cur] = true
	}
	return nil
}

// Rename 事务性修改空间名称。同名重命名在任意成员状态下都是幂等 no-op（直接返回 nil）；
// 改名时若空间存在成员则拒绝，避免需重建所有客户端索引；已注册空间会同步更新 Server
// 注册表 key，未注册空间仅更新 Name。
func (s *Space) Rename(newName string) error {
	if s == nil {
		return NewSpaceError(SPACE_ERROR_UNKNOWN, "space is nil")
	}
	if strings.TrimSpace(newName) == "" {
		return NewSpaceError(SPACE_ERROR_UNKNOWN, "space name is empty")
	}
	adapter, err := s.renameInternal(newName)
	if err == nil && adapter != nil {
		adapter.validateShadow(nil)
	}
	return err
}

// renameInternal 在命名空间关系锁/spacesMu/SpaceMutex 内通过 Manager 完成重命名。
func (s *Space) renameInternal(newName string) (*spaceManagerAdapter, error) {
	unlock := s.lockRelation()
	defer unlock()
	owner := s.ownerServer()
	if owner != nil {
		owner.spacesMu.Lock()
		defer owner.spacesMu.Unlock()
	}
	mu := s.spaceLock()
	mu.Lock()
	defer mu.Unlock()
	if s.deleted {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_UNKNOWN, "space is deleted", ErrSpaceDeleted)
	}
	oldName := s.name
	if oldName == newName {
		return nil, nil
	}
	adapter := adapterForOwner(s.owner)
	if owner != nil && s.owner == owner {
		ownerSpaces := owner.spaces
		if ownerSpaces == nil {
			return nil, NewSpaceError(SPACE_ERROR_UNKNOWN, "server spaces is nil")
		}
		if existing, ok := ownerSpaces.Get(newName); ok && existing != s {
			return nil, NewSpaceError(SPACE_ERROR_UNKNOWN, "space already exists")
		}
	}
	if err := adapter.rename(s, oldName, newName); err != nil {
		msg := "space already exists"
		if errors.Is(err, spacemanager.ErrSpaceNotEmpty) {
			msg = "space has members"
		}
		return nil, NewSpaceError(SPACE_ERROR_UNKNOWN, msg)
	}
	if owner != nil && s.owner == owner {
		ownerSpaces := owner.spaces
		if ownerSpaces != nil {
			ownerSpaces.Del(oldName)
			ownerSpaces.Set(newName, s)
		}
	}
	s.name = newName
	return adapter, nil
}

// fatherSpace 并发安全读取父空间引用。
func (s *Space) fatherSpace() *Space {
	if s == nil {
		return nil
	}
	return s.GetFatherSpace()
}

// currentName 并发安全读取空间名称（nil 安全）。
func (s *Space) currentName() string {
	if s == nil {
		return ""
	}
	return s.GetName()
}

// ownerServer 返回空间所属 Server（未注册时为 nil）。
func (s *Space) ownerServer() *Server {
	if s == nil {
		return nil
	}
	mu := s.spaceLock()
	mu.RLock()
	owner := s.owner
	mu.RUnlock()
	return owner
}

// markDeleted 标记空间已删除（nil 安全），同时释放所属 Server 与父引用。
// 通过 Manager.DeleteSpace 原子移除成员、清理子空间父链接并生成删除墓碑（幂等）。
func (s *Space) markDeleted() {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	defer mu.Unlock()
	if s.deleted {
		return
	}
	owner := s.owner
	name := s.name
	version := s.deletedVersion
	if name != "" {
		adapter := adapterForOwner(owner)
		if v, err := adapter.deleteSpace(s, name); err == nil {
			version = v
		}
	}
	s.deleted = true
	s.deletedVersion = version
	s.owner = nil
}

// isDeleted 并发安全读取空间删除标记（nil 安全）。
func (s *Space) isDeleted() bool {
	if s == nil {
		return false
	}
	mu := s.spaceLock()
	mu.RLock()
	deleted := s.deleted
	mu.RUnlock()
	return deleted
}

// clearFatherIf 在 SpaceMutex 保护下清除父空间引用（仅当父空间匹配时）。
func (s *Space) clearFatherIf(parent *Space) {
	if s == nil {
		return
	}
	unlock := s.lockRelation()
	defer unlock()
	s.clearFatherIfNoRel(parent)
}

// clearFatherIfNoRel 清除父空间引用（调用方必须已持有对应空间关系锁）。
func (s *Space) clearFatherIfNoRel(parent *Space) {
	if s == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	defer mu.Unlock()
	if s.deleted || s.name == "" {
		return
	}
	adapter := adapterForOwner(s.owner)
	current := adapter.parentSpaceFor(s, s.name)
	if current == parent {
		adapter.clearParentFor(s, s.name)
	}
}

// authFunc 读取空间认证回调。
func (s *Space) authFunc() SpaceAuth {
	if s == nil {
		return nil
	}
	mu := s.spaceLock()
	mu.RLock()
	auth := s.spaceAuth
	mu.RUnlock()
	return auth
}

// authConfig 一次性读取认证回调与加入认证策略。
func (s *Space) authConfig() (SpaceAuth, bool) {
	if s == nil {
		return nil, false
	}
	mu := s.spaceLock()
	mu.RLock()
	auth := s.spaceAuth
	require := s.requireAuth
	mu.RUnlock()
	return auth, require
}

// Join 客户端加入空间中。
// SpaceAuth 回调在任何锁之外调用并隔离 panic；权威成员关系在 Manager 原子写入并在
// 同一临界区同步反向指针投影，锁顺序固定为 Client.rwMutex -> Space.spaceMutex -> adapter.mu -> Manager。
func (s *Space) Join(c *Client) error {
	if s == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space is nil", ErrSpaceNotFound)
	}
	if c == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is nil", ErrClientClosed)
	}
	if c.rwMutex == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is closed", ErrClientClosed)
	}
	if s.isDeleted() {
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space is deleted", ErrSpaceDeleted)
	}
	// 通过锁读取名称快照，避免与 Rename 并发读写竞争；最终插入时会在锁内重新读取校验。
	nameSnapshot := s.currentName()
	if strings.TrimSpace(nameSnapshot) == "" {
		return NewSpaceError(SPACE_ERROR_JOIN, "space name is empty")
	}
	auth, requireAuth := s.authConfig()

	// 认证前先做一次快速状态/重复检查，避免重复 Join 反复触发 SpaceAuth。
	c.rwMutex.RLock()
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		c.rwMutex.RUnlock()
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is closed", ErrClientClosed)
	}
	if requireAuth && !c.connState.IsAuth() {
		c.rwMutex.RUnlock()
		return newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is not authenticated", ErrNotAuthenticated)
	}
	if c.spaceRefs != nil {
		if _, exists := c.spaceRefs.Get(nameSnapshot); exists {
			c.rwMutex.RUnlock()
			return NewSpaceError(SPACE_ERROR_JOIN, "space already joined")
		}
	}
	c.rwMutex.RUnlock()

	// SpaceAuth 必须在任何锁之外调用，并隔离用户回调 panic
	if auth != nil {
		allowed, panicErr := runUserCallbackBool(nil, "Space.SpaceAuth", func() bool { return auth(c) })
		if panicErr != nil || !allowed {
			return NewSpaceError(SPACE_ERROR_JOIN, "auth verifiy error")
		}
	}

	adapter, err := s.joinMembershipLocked(c)
	if err == nil && adapter != nil {
		adapter.validateShadow(nil)
	}
	return err
}

// joinMembershipLocked 在 Client.rwMutex -> SpaceMutex 锁域内通过 Manager 原子完成加入。
func (s *Space) joinMembershipLocked(c *Client) (*spaceManagerAdapter, error) {
	// 统一锁顺序：Client.rwMutex -> Space.spaceMutex -> adapter.mu -> Manager
	c.rwMutex.Lock()
	defer c.rwMutex.Unlock()

	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is closed", ErrClientClosed)
	}
	if c.spaceRefs == nil {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is closed", ErrClientClosed)
	}

	spaceMu := s.spaceLock()
	spaceMu.Lock()
	defer spaceMu.Unlock()

	if s.deleted {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space is deleted", ErrSpaceDeleted)
	}
	if s.requireAuth && !c.connState.IsAuth() {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "client is not authenticated", ErrNotAuthenticated)
	}
	name := s.name
	if strings.TrimSpace(name) == "" {
		return nil, NewSpaceError(SPACE_ERROR_JOIN, "space name is empty")
	}
	if _, exists := c.spaceRefs.Get(name); exists {
		return nil, NewSpaceError(SPACE_ERROR_JOIN, "space already joined")
	}
	adapter := adapterForOwner(s.owner)
	if _, err := adapter.joinAllocated(s, name, c); err != nil {
		return nil, mapSpaceManagerError(SPACE_ERROR_JOIN, err)
	}
	return adapter, nil
}

// removeClientSpaceKeys 删除客户端反向指针投影中所有指向该空间指针的 key（包括别名遗留 key）。
// 反向指针投影非权威成员关系，仅用于 Client.GetSpace/GetSpaces 指针解析。
func (s *Space) removeClientSpaceKeys(c *Client) {
	if s == nil || c == nil || c.spaceRefs == nil {
		return
	}
	removeClientSpaceRefs(c, s, "")
}

// spaceMember 是空间成员快照项，携带成员关系版本用于发送前复核。
type spaceMember struct {
	id      int64
	client  *Client
	token   uint64
	version uint64
}

// snapshotMembers 获取空间成员快照（含 nil 客户端条目，供删除清理使用）。
func (s *Space) snapshotMembers() []spaceMember {
	// 公开快照/访问器保持原有按 ClientID 升序的确定性行为；广播热路径直接使用
	// snapshotMembersInto/适配器无排序遍历，不经过此排序。
	members := s.snapshotMembersInto(nil)
	sort.Slice(members, func(i, j int) bool { return members[i].id < members[j].id })
	return members
}

// snapshotMembersInto 在 SpaceMutex 读锁内通过 Manager 原子成员/版本快照并解析客户端指针，
// 将结果写入 dst（复用其容量）；返回切片由调用方独占。
func (s *Space) snapshotMembersInto(dst []spaceMember) []spaceMember {
	out, _ := s.snapshotMembersPolicyInto(dst)
	return out
}

// snapshotMembersPolicyInto 在单次 SpaceMutex 读锁内同时完成成员快照与发送权限策略快照，
// 避免广播热路径对同一空间锁重复加读锁；返回切片由调用方独占。
func (s *Space) snapshotMembersPolicyInto(dst []spaceMember) ([]spaceMember, spaceSendPolicy) {
	if s == nil {
		clear(dst)
		return dst[:0], spaceSendPolicy{}
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted || s.name == "" {
		clear(dst)
		return dst[:0], spaceSendPolicy{}
	}
	policy := spaceSendPolicy{
		requireAuth: s.requireAuth,
		recheck:     s.recheckAuthOnSend,
		auth:        s.spaceAuth,
		version:     s.policyVersion.Load(),
	}
	adapter := adapterForOwner(s.owner)
	out, _ := adapter.snapshotMembersFor(s, s.name, dst)
	if out == nil && len(out) == 0 {
		return make([]spaceMember, 0), policy
	}
	return out, policy
}

// snapshotClients 获取空间内客户端快照（过滤 nil 条目）。
func (s *Space) snapshotClients() []*Client {
	members := s.snapshotMembers()
	if members == nil {
		return nil
	}
	clients := make([]*Client, 0, len(members))
	for _, member := range members {
		if member.client != nil {
			clients = append(clients, member.client)
		}
	}
	return clients
}

// getClient 获取空间内指定客户端。
func (s *Space) getClient(id int64) (*Client, bool) {
	if s == nil {
		return nil, false
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted || s.name == "" {
		return nil, false
	}
	adapter := adapterForOwner(s.owner)
	client, _, ok := adapter.memberTarget(s, s.name, id)
	if !ok {
		return nil, false
	}
	return client, true
}

// getMember 获取成员客户端及其成员关系版本。
func (s *Space) getMember(id int64) (*Client, uint64, bool) {
	if s == nil {
		return nil, 0, false
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	if s.deleted || s.name == "" {
		return nil, 0, false
	}
	adapter := adapterForOwner(s.owner)
	return adapter.memberTarget(s, s.name, id)
}

// isCurrentMemberSpaceLocked 在调用方已持有 SpaceMutex 读锁（或写锁）时精确复核成员关系：
// 空间未删除、Manager 成员存在、指针与成员版本 token 一致。
func (s *Space) isCurrentMemberSpaceLocked(client *Client, token uint64) bool {
	if s == nil || client == nil {
		return false
	}
	if s.deleted || s.name == "" {
		return false
	}
	adapter := adapterForOwner(s.owner)
	return adapter.isCurrentMember(s, s.name, client.ID, client, token)
}

// isCurrentMember 校验成员快照是否仍然有效（未被退出/删除/重加入替换）。
func (s *Space) isCurrentMember(client *Client, token uint64) bool {
	if s == nil || client == nil {
		return false
	}
	mu := s.spaceLock()
	mu.RLock()
	defer mu.RUnlock()
	return s.isCurrentMemberSpaceLocked(client, token)
}

// deleteMemberSpaceLocked 在已持 SpaceMutex 写锁时通过 Manager 删除空间侧成员条目，
// 可选校验成员 token 与客户端指针身份。
func (s *Space) deleteMemberSpaceLocked(id int64, client *Client, token uint64, checkToken bool) bool {
	if s == nil || s.deleted || s.name == "" {
		return false
	}
	adapter := adapterForOwner(s.owner)
	removed, _ := adapter.removeMemberFor(s, s.name, id, client, token, checkToken)
	return removed
}

// removeMemberIfMatch 按成员版本/身份原子删除成员关系（内部获取 SpaceMutex）。
// keys 参数为兼容旧调用保留；客户端侧清理始终按“指向该 Space 指针的所有 key”执行。
func (s *Space) removeMemberIfMatch(id int64, client *Client, token uint64, keys ...string) bool {
	if s == nil {
		return false
	}
	mu := s.spaceLock()
	mu.Lock()
	removed := s.deleteMemberSpaceLocked(id, client, token, true)
	if removed {
		s.removeClientSpaceKeys(client)
	}
	mu.Unlock()
	_ = keys
	return removed
}

// removeMember 按固定锁序 Client.rwMutex -> SpaceMutex 删除成员并清理客户端 key。
// 调用方不得持有 client.rwMutex；client nil 或 RWMutex nil 时兼容直接删除。
func (s *Space) removeMember(id int64, client *Client, token uint64, keys ...string) bool {
	if client != nil && client.rwMutex != nil {
		client.rwMutex.Lock()
		defer client.rwMutex.Unlock()
	}
	return s.removeMemberIfMatch(id, client, token, keys...)
}

// removeClientLocked 从空间与客户端两侧移除指定客户端。
// 调用方必须持有 Client.rwMutex；锁顺序为 Client.rwMutex -> Space.spaceMutex。
// 即使空间侧不匹配也仍清理客户端反向指针投影指向该空间的 key。
func (s *Space) removeClientLocked(c *Client, spaceName string) {
	if s == nil || c == nil {
		return
	}
	mu := s.spaceLock()
	mu.Lock()
	_ = s.deleteMemberSpaceLocked(c.ID, c, 0, false)
	mu.Unlock()
	_ = spaceName
	s.removeClientSpaceKeys(c)
}

// deleteClientOnly 仅从空间侧移除成员（不操作客户端反向指针投影）。
func (s *Space) deleteClientOnly(id int64) {
	if s == nil {
		return
	}
	spaceMu := s.spaceLock()
	spaceMu.Lock()
	if !s.deleted && s.name != "" {
		adapter := adapterForOwner(s.owner)
		adapter.deleteClientOnly(s.name, id)
	}
	spaceMu.Unlock()
	s.validateShadow()
}

// spaceSendPolicy 是发送权限策略快照，广播时只读取一次锁。
type spaceSendPolicy struct {
	requireAuth bool
	recheck     bool
	auth        SpaceAuth
	version     uint64
}

// 读取空间发送权限策略快照（requireAuth/recheck/auth/policyVersion）。
func (s *Space) sendPolicy() spaceSendPolicy {
	if s == nil {
		return spaceSendPolicy{}
	}
	mu := s.spaceLock()
	mu.RLock()
	policy := spaceSendPolicy{
		requireAuth: s.requireAuth,
		recheck:     s.recheckAuthOnSend,
		auth:        s.spaceAuth,
		version:     s.policyVersion.Load(),
	}
	mu.RUnlock()
	return policy
}

// verifyWithAuth 使用调用方已快照的认证状态校验权限，避免重复获取客户端锁；
// recheck 开启时仍在锁外重新执行 SpaceAuth。
func (p spaceSendPolicy) verifyWithAuth(c *Client, auth bool) error {
	if p.requireAuth && !auth {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated)
	}
	if p.recheck && p.auth != nil {
		allowed, panicErr := runUserCallbackBool(nil, "Space.SpaceAuth", func() bool { return p.auth(c) })
		if panicErr != nil || !allowed {
			return newSpaceErrorWithCause(SPACE_ERROR_SEND, "auth verifiy error", ErrNotAuthenticated)
		}
	}
	return nil
}

// jsonMarshaler 读取实例级 JSON 编码入口快照（未注入时返回 nil）。
func (s *Space) jsonMarshaler() func(any) ([]byte, error) {
	if s == nil {
		return nil
	}
	mu := s.spaceLock()
	mu.RLock()
	fn := s.spaceHooks.jsonMarshal
	mu.RUnlock()
	return fn
}

// marshalJSON 使用实例级编码入口（未注入时回退标准库 json.Marshal）。
func (s *Space) marshalJSON(v any) ([]byte, error) {
	if fn := s.jsonMarshaler(); fn != nil {
		return fn(v)
	}
	return json.Marshal(v)
}

// encodeJSONWithHeader 先将 v 编码到预留 protocol.MaxFrameHeaderSize 字节帧头的缓冲，
// 供后续按协议版本原位 SealFrame；未注入 jsonMarshal 时走 AppendJSON 避免临时
// payload 与二次拷贝，注入入口保持自定义编码/测试语义。返回 buf 与 payload 均共享
// 同一底层数组，payload 为 buf[MaxFrameHeaderSize:]。
func (s *Space) encodeJSONWithHeader(v any) (buf, payload []byte, err error) {
	if fn := s.jsonMarshaler(); fn != nil {
		encoded, err := fn(v)
		if err != nil {
			return nil, nil, err
		}
		buf = make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+len(encoded))
		buf = append(buf, encoded...)
		return buf, buf[protocol.MaxFrameHeaderSize:], nil
	}
	buf = make([]byte, protocol.MaxFrameHeaderSize, protocol.MaxFrameHeaderSize+32)
	buf, err = protocol.AppendJSON(buf, v)
	if err != nil {
		return nil, nil, err
	}
	return buf, buf[protocol.MaxFrameHeaderSize:], nil
}

// 构造统一的“空间已删除”发送错误。
func spaceDeletedSendError() error {
	return newSpaceErrorWithCause(SPACE_ERROR_SEND, "space is deleted", ErrSpaceDeleted)
}

// errSpaceMemberNotCurrent 表示发送前复核发现成员已退出/重加入/空间已删除，广播应静默跳过该成员。
var errSpaceMemberNotCurrent = errors.New("space member is not current")

// maxBroadcastErrorSamples 限制单次广播返回的错误样本数，避免大失败集按成员线性累积/分配；
// 超出部分以一条汇总错误给出省略数量。契约变化需同步 README/Space.SendAll 文档。
const maxBroadcastErrorSamples = 64

// initialBroadcastErrorSamplesCap 限制错误样本初始容量，避免单条错误按 append 默认从 1 递增多次扩容。
const initialBroadcastErrorSamplesCap = 8

// broadcastErrors 收集广播样本错误并限制样本上限。
type broadcastErrors struct {
	samples     []error
	sampleCount int
	omitted     int
}

// addSendError 聚合单成员错误：关闭/异步关闭竞态保持静默跳过；上限外仅计数不创建包装对象。
func (e *broadcastErrors) addSendError(client *Client, err error) {
	if shouldSkipBroadcastSendError(client, err) {
		return
	}
	if e.sampleCount >= maxBroadcastErrorSamples {
		e.omitted++
		return
	}
	if e.samples == nil {
		e.samples = make([]error, 0, initialBroadcastErrorSamplesCap)
	}
	e.samples = append(e.samples, wrapBroadcastSendError(client, err))
	e.sampleCount++
}

// sortByClientID 仅在错误路径对样本按 ClientID 升序稳定排序，保持与有序成员遍历一致的确定性顺序；
// 正常无错路径不进入排序。
func (e *broadcastErrors) sortByClientID() {
	for i := 1; i < e.sampleCount; i++ {
		s := e.samples[i]
		id := broadcastErrorClientID(s)
		j := i - 1
		for j >= 0 && broadcastErrorClientID(e.samples[j]) > id {
			e.samples[j+1] = e.samples[j]
			j--
		}
		e.samples[j+1] = s
	}
}

// broadcastErrorClientID 提取结构化收件人错误中的 ClientID；非收件人错误按 0 处理。
func broadcastErrorClientID(err error) int64 {
	if idErr, ok := err.(interface{ ClientID() int64 }); ok {
		return idErr.ClientID()
	}
	return 0
}

// 返回聚合后的广播错误切片：按需追加省略数量汇总项与空间删除尾项。
func (e *broadcastErrors) result(deleted bool) []error {
	if e.sampleCount > 1 {
		e.sortByClientID()
	}
	if e.omitted > 0 {
		e.samples = append(e.samples, fmt.Errorf("space broadcast: %d more recipient errors omitted", e.omitted))
	}
	if deleted {
		e.samples = append(e.samples, spaceDeletedSendError())
	}
	return e.samples
}

// sortBroadcastRecipientErrorsByClientID 对异步广播错误样本按 ClientID 升序稳定排序（仅错误路径调用）。
func sortBroadcastRecipientErrorsByClientID(samples []*BroadcastRecipientError) {
	for i := 1; i < len(samples); i++ {
		s := samples[i]
		if s == nil {
			continue
		}
		j := i - 1
		for j >= 0 && samples[j] != nil && samples[j].ClientID() > s.ClientID() {
			samples[j+1] = samples[j]
			j--
		}
		samples[j+1] = s
	}
}

// 仅当目标客户端处于关闭/关闭中且错误为 ErrClientClosed 时，广播错误静默跳过。
func shouldSkipBroadcastSendError(client *Client, err error) bool {
	return errors.Is(err, ErrClientClosed) && client != nil && client.isClosingOrClosed()
}

// broadcastObservations 持有同步广播的阶段耗时/扇出延迟原子计数（有界常量内存、
// 无锁竞争，仅普通计数与单调最大值更新）；异步广播同类观测由 broadcaststate.Hub 持有。
type broadcastObservations struct {
	syncCalls            atomic.Uint64
	syncNanos            atomic.Uint64
	syncMaxNanos         atomic.Int64
	syncSnapshotNanos    atomic.Uint64
	syncSnapshotMaxNanos atomic.Int64
	syncFanoutNanos      atomic.Uint64
	syncFanoutMaxNanos   atomic.Int64
}

// updateObservationMax 以 CAS 更新观测最大原子值。
func updateObservationMax(dst *atomic.Int64, v int64) {
	if v <= 0 {
		return
	}
	for {
		old := dst.Load()
		if v <= old || dst.CompareAndSwap(old, v) {
			return
		}
	}
}

// recordSync 记录一次同步广播调用、成员快照耗时与扇出耗时。
func (o *broadcastObservations) recordSync(snapshot, fanout time.Duration) {
	if o == nil {
		return
	}
	snapNs, fanoutNs := int64(0), int64(0)
	if snapshot > 0 {
		snapNs = int64(snapshot)
	}
	if fanout > 0 {
		fanoutNs = int64(fanout)
	}
	o.syncCalls.Add(1)
	total := snapNs + fanoutNs
	o.syncNanos.Add(uint64(total))
	updateObservationMax(&o.syncMaxNanos, total)
	o.syncSnapshotNanos.Add(uint64(snapNs))
	updateObservationMax(&o.syncSnapshotMaxNanos, snapNs)
	o.syncFanoutNanos.Add(uint64(fanoutNs))
	updateObservationMax(&o.syncFanoutMaxNanos, fanoutNs)
}

// maxMemberBufs 限制每个空间缓存的成员快照缓冲数量；并发广播超过该数量时
// 调用方自行分配，避免空间长期保留无界容量。
const maxMemberBufs = 4

// maxMemberBufCap 限制单个缓存成员快照缓冲的容量；超过上限的缓冲清理后丢弃，
// 避免空间长期占用超大数组。
const maxMemberBufCap = 16384

// memberBufShrinkSlack 归还时容量超过 2*len+slack 视为成员数已明显收缩，
// 清理后丢弃以释放常驻内存（保留稳定成员规模下的常规增长余量）。
const memberBufShrinkSlack = 64

// borrowMemberBuf 借出空间复用快照缓冲；无可用槽位时返回 nil 由调用方自行分配。
func (s *Space) borrowMemberBuf() []spaceMember {
	s.memberBufMu.Lock()
	n := len(s.memberBufs)
	if n == 0 {
		s.memberBufMu.Unlock()
		return nil
	}
	buf := s.memberBufs[n-1]
	s.memberBufs[n-1] = nil
	s.memberBufs = s.memberBufs[:n-1]
	s.memberBufMu.Unlock()
	return buf
}

// returnMemberBuf 清理完整可见容量（含容量尾部旧引用）后归还复用缓冲；
// 超过单缓冲容量上限、槽位上限或容量相对当前 len 明显过大时清理后丢弃，
// 避免池中保留客户端指针或高并发/成员收缩后的超大数组。
func (s *Space) returnMemberBuf(buf []spaceMember) {
	if buf == nil {
		return
	}
	clear(buf[:cap(buf)])
	if cap(buf) > maxMemberBufCap || cap(buf) > 2*len(buf)+memberBufShrinkSlack {
		return
	}
	s.memberBufMu.Lock()
	if len(s.memberBufs) < maxMemberBufs {
		s.memberBufs = append(s.memberBufs, buf[:0])
	}
	s.memberBufMu.Unlock()
}

// memberStateBatch 保存一次批量成员复核结果及其空间键/观测版本；
// 逐成员回调前以 Manager 会员版本复核批次是否失效，失效时回退精确 memberStateFor 路径。
type memberStateBatch struct {
	adapter  *spaceManagerAdapter
	key      string
	version  uint64
	current  []bool
	mismatch bool
}

// stale 判断批次观测后目标空间成员版本是否已变化（退出/加入/删除/迁移均推进版本）。
func (b memberStateBatch) stale() bool {
	return b.adapter != nil && b.adapter.manager.MemberVersion(b.key) != b.version
}

// batchMemberStates 批量复核回调广播快照成员的当前性：在单次 SpaceMutex 读锁内解析
// 空间名称/删除标记，并通过适配器一次批量校验全部成员的版本 shadow、token 与客户端指针。
// 结果仅作为逐成员回调前预检；最终入队仍在 Client.rwMutex -> SpaceMutex 锁域内精确复核，
// 保持隔离快照与最终线性化点，避免已退出/重加入/删除成员被误发。
func (s *Space) batchMemberStates(members []spaceMember) memberStateBatch {
	if s == nil {
		return memberStateBatch{}
	}
	mu := s.spaceLock()
	mu.RLock()
	if s.deleted || s.name == "" {
		mu.RUnlock()
		return memberStateBatch{current: make([]bool, len(members))}
	}
	adapter := adapterForOwner(s.owner)
	current, mismatch, key, observed := adapter.memberStatesFor(s, s.name, members, false)
	mu.RUnlock()
	return memberStateBatch{adapter: adapter, key: key, version: observed, current: current, mismatch: mismatch}
}

// broadcastMemberStateWithBatch 读取关闭/认证状态并消费批量成员复核结果；
// 锁域保持 Client.rwMutex 内读取关闭/认证状态，避免逐成员再进入 SpaceMutex/adapter/Manager 锁链。
func (s *Space) broadcastMemberStateWithBatch(c *Client, idx int, batch memberStateBatch) (closing, auth, current bool) {
	if c.asyncCloseStarted.Load() {
		return true, false, false
	}
	if c.rwMutex == nil {
		return true, false, false
	}
	c.rwMutex.RLock()
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		c.rwMutex.RUnlock()
		return true, false, false
	}
	auth = c.connState.IsAuth()
	if batch.mismatch {
		s.shadowMismatches.Add(1)
	}
	current = batch.current[idx]
	c.rwMutex.RUnlock()
	return false, auth, current
}

// broadcastMemberState 读取关闭/认证状态，并对未关闭成员在同一客户端锁域内复核成员关系版本；
// 关闭/异步关闭成员优先静默跳过，避免无意义的 SpaceMutex/Clients 锁开销；
// 锁序保持 Client.rwMutex -> SpaceMutex -> Clients.mu。
func (s *Space) broadcastMemberState(c *Client, token uint64, version uint64) (closing, auth, current bool) {
	if c.asyncCloseStarted.Load() {
		return true, false, false
	}
	if c.rwMutex == nil {
		return true, false, false
	}
	c.rwMutex.RLock()
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		c.rwMutex.RUnlock()
		return true, false, false
	}
	auth = c.connState.IsAuth()
	mu := s.spaceLock()
	mu.RLock()
	if s.name != "" {
		var mismatch bool
		current, mismatch = adapterForOwner(s.owner).memberStateFor(s, s.name, c.ID, c, token, version, s.deleted)
		if mismatch {
			s.shadowMismatches.Add(1)
		}
	}
	mu.RUnlock()
	c.rwMutex.RUnlock()
	return false, auth, current
}

// recordMemberVersionShadowLocked 在调用方已持有 SpaceMutex 读锁（或写锁）时，
// 比对成员快照版本与 Manager 当前版本；仅累加观测计数，不改变发送/成员语义。
func (s *Space) recordMemberVersionShadowLocked(version uint64) {
	if s.name == "" {
		return
	}
	if adapterForOwner(s.owner).memberVersion(s.name) != version {
		s.shadowMismatches.Add(1)
	}
}

// checkMemberVersionShadow 为异步广播成员派发提供与同步重检路径一致的只读版本 shadow 比对：
// 与 broadcastMemberState 一样跳过异步关闭/已关闭/无客户端锁成员，再在同一空间锁读域内
// 比对快照版本与当前 Manager 版本并仅累加失配计数，不改变最终精确 token 复核与发送决策。
func (s *Space) checkMemberVersionShadow(c *Client, version uint64) {
	if s == nil || c == nil || c.rwMutex == nil || c.asyncCloseStarted.Load() {
		return
	}
	if c.isClosedStatus(clientStatusFromConn(c.connState.Status())) {
		return
	}
	mu := s.spaceLock()
	mu.RLock()
	s.recordMemberVersionShadowLocked(version)
	mu.RUnlock()
}

// SendAll 发送给空间内的所有人（排除 id 对应客户端）。
// 契约：参数校验（无效类型/JSON 编码失败/编码后帧超限）在成员快照前返回单项错误，
// 空空间与非空空间对超限 payload 返回同类 ErrMessageTooLarge；已删除/关闭/异步关闭中的成员静默跳过；
// 逐收件人发送错误按成员聚合返回（最多保留 maxBroadcastErrorSamples 个样本，超出以汇总错误表示）；
// nil 空间返回 nil；已删除空间返回错误。
func (s *Space) SendAll(id int64, Type ClientMessageType, data any) []error {
	return s.sendAll(id, true, Type, data)
}

// sendAll 内部广播实现；excludeID 为 false 时不排除任何成员（供 Server.SendAllSpace 使用，
// 避免 ID=0 成员被误跳过）。
func (s *Space) sendAll(id int64, excludeID bool, Type ClientMessageType, data any) []error {
	if s == nil {
		return nil
	}
	if s.isDeleted() {
		return []error{spaceDeletedSendError()}
	}
	if Type == 0 {
		return []error{ErrInvalidMessage}
	}
	frameBuf, payload, err := s.encodeJSONWithHeader(data)
	if err != nil {
		return []error{err}
	}
	if len(payload) == 0 {
		// 复用 NewSendMessage 校验语义：控制类型允许空 payload，其余返回 ErrInvalidMessage。
		if _, err := NewSendMessage(Type, &payload); err != nil {
			return []error{err}
		}
	}
	// 帧大小前置校验（M5）：超过受支持协议中较宽松 v1 帧上限的 payload 对任何目标成员
	// 都非法，在成员快照前统一返回 ErrMessageTooLarge，避免空空间提前返回 nil 与非空空间
	// 报错语义不一致。v1/v2 payload 上限相差 4 字节帧头：落在 (v2max, v1max] 区间的
	// payload 对 v1 成员仍合法，保持原有有效 payload 语义，由非空空间在 broadcastEncoded
	// 中按成员协议精确校验；空空间无目标协议版本，对该合法区间仍返回 nil。
	// 注：全 v1 广播经 SealFrame 强制 MaxFrameSize 校验，相对历史无上限路径属有意收紧。
	if len(payload) > protocol.MaxFrameSize-protocol.FrameHeaderSize {
		return []error{fmt.Errorf("%w: frame size %d exceeds limit %d", ErrMessageTooLarge, protocol.FrameHeaderSize+len(payload), protocol.MaxFrameSize)}
	}
	owner := s.ownerServer()
	var snapStart time.Time
	if owner != nil {
		snapStart = time.Now()
	}
	buf := s.borrowMemberBuf()
	members, policy := s.snapshotMembersPolicyInto(buf)
	defer func() { s.returnMemberBuf(members) }()
	var snapshotDur time.Duration
	if owner != nil {
		snapshotDur = time.Since(snapStart)
	}
	if len(members) == 0 {
		if owner != nil {
			owner.broadcastObs.recordSync(snapshotDur, 0)
		}
		return nil
	}
	// 按成员连接锁定的协议版本分组编码，避免向不同版本成员共享不匹配物理帧。
	var fanStart time.Time
	if owner != nil {
		fanStart = time.Now()
	}
	errs := s.broadcastEncoded(members, excludeID, id, policy, Type, frameBuf)
	if owner != nil {
		owner.broadcastObs.recordSync(snapshotDur, time.Since(fanStart))
	}
	return errs
}

// broadcastEncoded 按成员连接协议版本分组封帧并广播已编码 JSON payload。
// frameBuf 已预留 MaxFrameHeaderSize 字节帧头；全 v1 成员原位封 v1 帧保持既有共享帧路径；
// 全 v2 成员原位封 v2 帧避免额外拷贝；混合成员先原位封 v1 帧再从其 payload 编码 v2 帧
// （保持 v2 超限错误先于任何成员发送），两分组共享各自帧。
// 大小校验按分组协议执行：v1 帧上限 MaxFrameSize-FrameHeaderSize，v2 上限
// MaxFrameSize-FrameHeaderV2Size；超限返回 ErrMessageTooLarge 且不向任何成员发送。
// 全 v1 路径经 SealFrame 新增 MaxFrameSize 强制校验，相比历史无上限路径为有意收紧；
// 超过 v1 上限的普遍超限 payload 已在 sendAll 成员快照前拦截。
func (s *Space) broadcastEncoded(members []spaceMember, excludeID bool, exclude int64, policy spaceSendPolicy, typ ClientMessageType, frameBuf []byte) []error {
	v2Count := 0
	for _, m := range members {
		if m.client != nil && m.client.protocolState().outboundVersion() == protocol.CodecVersionV2 {
			v2Count++
		}
	}
	if v2Count == 0 {
		v1Frame, err := protocol.SealFrame(frameBuf, protocol.MaxFrameHeaderSize, protocol.CodecV1{}, typ)
		if err != nil {
			return []error{err}
		}
		return s.broadcastMembers(members, excludeID, exclude, policy, false, v1Frame)
	}
	if v2Count == len(members) {
		// 全 v2 无需分组切片，直接原位封 v2 帧并广播。
		v2Frame, err := protocol.SealFrame(frameBuf, protocol.MaxFrameHeaderSize, protocol.CodecV2{}, typ)
		if err != nil {
			return []error{err}
		}
		return s.broadcastMembers(members, excludeID, exclude, policy, false, v2Frame)
	}
	// 混合协议成员：单次分配分组切片并按原相对顺序分为 v1 前缀与 v2 后缀。
	ordered := make([]spaceMember, len(members))
	v1Count := len(members) - v2Count
	v1Idx, v2Idx := 0, v1Count
	for _, m := range members {
		if m.client != nil && m.client.protocolState().outboundVersion() == protocol.CodecVersionV2 {
			ordered[v2Idx] = m
			v2Idx++
		} else {
			ordered[v1Idx] = m
			v1Idx++
		}
	}
	v1Members := ordered[:v1Count]
	v2Members := ordered[v1Count:]
	var errs broadcastErrors
	v1Frame, err := protocol.SealFrame(frameBuf, protocol.MaxFrameHeaderSize, protocol.CodecV1{}, typ)
	if err != nil {
		return []error{err}
	}
	v2Frame, err := protocol.CodecV2{}.EncodeFrame(typ, v1Frame[protocol.FrameHeaderSize:])
	if err != nil {
		return []error{err}
	}
	s.broadcastMembersInto(&errs, v1Members, excludeID, exclude, policy, false, v1Frame, nil)
	s.broadcastMembersInto(&errs, v2Members, excludeID, exclude, policy, false, v2Frame, nil)
	return errs.result(s.isDeleted())
}

// broadcastMembers 在成员快照上执行共享帧广播；发送前复核与入队合并在客户端锁内完成，
// 权限回调前后仍按成员关系版本过滤退出/重加入/删除的成员。
func (s *Space) broadcastMembers(members []spaceMember, excludeID bool, exclude int64, policy spaceSendPolicy, text bool, data []byte) []error {
	return s.broadcastMembersOwned(members, excludeID, exclude, policy, text, data, nil)
}

// broadcastMembersOwned 是 broadcastMembers 的可选所有权移交版本：onRelease 非 nil 时使用
// 共享 payload 引用计数 owner，为每个实际发送收件人创建租约；所有 writer 退出/丢弃/关闭
// 且广播收件人处理完成后 onRelease 恰好调用一次（panic 隔离）。默认路径 onRelease=nil 不变。
func (s *Space) broadcastMembersOwned(members []spaceMember, excludeID bool, exclude int64, policy spaceSendPolicy, text bool, data []byte, onRelease func()) []error {
	var errs broadcastErrors
	s.broadcastMembersInto(&errs, members, excludeID, exclude, policy, text, data, onRelease)
	return errs.result(s.isDeleted())
}

// broadcastMembersInto 将一次共享帧广播结果追加到 errs，供分组编码复用同一错误聚合口径。
func (s *Space) broadcastMembersInto(errs *broadcastErrors, members []spaceMember, excludeID bool, exclude int64, policy spaceSendPolicy, text bool, data []byte, onRelease func()) {
	var owner *sharedPayloadOwner
	if onRelease != nil {
		owner = newSharedPayloadOwner(onRelease)
		defer owner.releaseBase()
	}
	frame := s.newSharedFrameBudget(members, excludeID, exclude, len(data))
	if frame != nil {
		// 广播协调者持有基准引用直到所有入队决策结束（含 panic 路径）。
		defer frame.releaseBase()
	}
	messageType := websocket.BinaryMessage
	if text {
		messageType = websocket.TextMessage
	}
	recheckAuth := policy.recheck && policy.auth != nil
	var batch memberStateBatch
	if recheckAuth {
		batch = s.batchMemberStates(members)
	}
	sendTo := func(client *Client, token uint64) error {
		if owner == nil {
			if frame != nil {
				return client.sendPreparedForSpaceFrame(s, token, messageType, data, policy.requireAuth, frame)
			}
			if text {
				return client.sendPreparedTextForSpaceCombined(s, token, data, policy.requireAuth, true)
			}
			return client.sendPreparedBinaryForSpaceCombined(s, token, data, policy.requireAuth, true)
		}
		return callOwnedPayload(owner, func(lease *clientstate.PayloadLease) error {
			if frame != nil {
				return client.sendPreparedForSpaceFrameWithLease(s, token, messageType, data, policy.requireAuth, frame, lease)
			}
			return client.sendPreparedForSpaceFinalWithLease(s, token, messageType, data, false, policy.requireAuth, false, lease)
		})
	}
	// 首次遇到最终复核失效成员后复用已关闭状态快检：关闭不可逆，已关闭/关闭中成员
	// 在最终锁域内同样会被静默跳过（errSpaceMemberNotCurrent），可省去逐收件人重复加锁
	// 与 owned 路径的租约分配。活跃成员路径保持零额外检查，避免热路径回归。
	skipClosedFast := false
	for idx, member := range members {
		client := member.client
		if client == nil {
			continue
		}
		// 不应该发给自己
		if excludeID && client.ID == exclude {
			continue
		}
		// 无客户端锁或已触发异步关闭：最终复核必定跳过，前置跳过与既有判定一致。
		if client.rwMutex == nil || client.asyncCloseStarted.Load() {
			continue
		}
		if skipClosedFast && client.isClosedStatus(clientStatusFromConn(client.connState.Status())) {
			continue
		}
		var err error
		if recheckAuth {
			// 回调路径：锁外执行一次 SpaceAuth 后无条件进入最终精确复核入队。
			// 快照后退出/被删除/重加入/关闭的成员在回调前即静默跳过。
			var closing, auth, current bool
			if batch.stale() {
				closing, auth, current = s.broadcastMemberState(client, member.token, member.version)
			} else {
				closing, auth, current = s.broadcastMemberStateWithBatch(client, idx, batch)
			}
			if closing || !current {
				continue
			}
			if err = policy.verifyWithAuth(client, auth); err != nil {
				errs.addSendError(client, err)
				continue
			}
			err = sendTo(client, member.token)
		} else {
			// 无回调路径：单次 Client.rwMutex -> SpaceMutex 锁域内完成状态/成员/权限复核与入队。
			err = sendTo(client, member.token)
		}
		if err != nil {
			// 最终复核发现成员退出/重加入/空间删除/关闭跳过时静默跳过。
			if errors.Is(err, errSpaceMemberNotCurrent) {
				skipClosedFast = true
				continue
			}
			errs.addSendError(client, err)
		}
	}
}

// newSharedFrameBudget 在构造 frameBudget 前判定共享帧物理单次计费资格：
// opt-in 开启 + 同非 nil Server owner + 同配置代次 + N>1 + 走 sendCh 入队 + 全局预算启用。
// 任一条件不满足（含混合 owner/不同配置/nil owner/sendCh==nil）整场回退逐条逻辑计费，不分配。
func (s *Space) newSharedFrameBudget(members []spaceMember, excludeID bool, exclude int64, payloadLen int) *frameBudget {
	if payloadLen <= 0 {
		return nil
	}
	count := 0
	var owner *Server
	var ownerGen uint64
	for _, member := range members {
		client := member.client
		if client == nil {
			continue
		}
		if excludeID && client.ID == exclude {
			continue
		}
		count++
		clientOwner := client.WSServer
		if clientOwner == nil {
			return nil
		}
		cfg := client.config
		if cfg == nil || !cfg.SharedPayloadSingleCharge {
			return nil
		}
		gen := cfg.ConfigGeneration()
		if gen == 0 {
			return nil
		}
		if owner == nil {
			owner = clientOwner
			ownerGen = clientOwner.configGeneration()
			ownerCfg := clientOwner.configSnapshot()
			if ownerCfg == nil || !ownerCfg.SharedPayloadSingleCharge || ownerCfg.MaxTotalQueuedBytes <= 0 {
				return nil
			}
			if gen != ownerGen {
				return nil
			}
		} else if clientOwner != owner || gen != ownerGen {
			return nil
		}
		if !client.sendCh.Enabled() {
			return nil
		}
	}
	if owner == nil || count <= 1 {
		return nil
	}
	return newFrameBudget(owner, ownerGen, count)
}

// SendAllBytes 发送给空间内的所有人。
// 契约：nil payload 前置校验返回单项 ErrInvalidMessage；关闭成员静默跳过；
// 共享 payload 只读副本仅复制一次，所有客户端复用且不得在发送期间修改；
// 错误聚合上限与 SendAll 一致（前 maxBroadcastErrorSamples 个样本 + 汇总错误）。
func (s *Space) SendAllBytes(id int64, data *[]byte) []error {
	if s == nil {
		return nil
	}
	if s.isDeleted() {
		return []error{spaceDeletedSendError()}
	}
	if data == nil {
		return []error{ErrInvalidMessage}
	}
	owner := s.ownerServer()
	var snapStart time.Time
	if owner != nil {
		snapStart = time.Now()
	}
	buf := s.borrowMemberBuf()
	members, policy := s.snapshotMembersPolicyInto(buf)
	defer func() { s.returnMemberBuf(members) }()
	var snapshotDur time.Duration
	if owner != nil {
		snapshotDur = time.Since(snapStart)
	}
	if len(members) == 0 {
		if owner != nil {
			owner.broadcastObs.recordSync(snapshotDur, 0)
		}
		return nil
	}

	// payload 仅复制一次，所有客户端共享只读副本（本地/全局排队预算仍按逻辑收件字节计费）
	var dataCopy []byte
	if len(*data) > 0 {
		dataCopy = append([]byte(nil), (*data)...)
	}
	var fanStart time.Time
	if owner != nil {
		fanStart = time.Now()
	}
	errs := s.broadcastMembers(members, true, id, policy, false, dataCopy)
	if owner != nil {
		owner.broadcastObs.recordSync(snapshotDur, time.Since(fanStart))
	}
	return errs
}

// SendAllText 发送给空间内的所有人。
// 契约与 SendAllBytes 一致；共享文本 payload 只读副本仅复制一次。
func (s *Space) SendAllText(id int64, data *[]byte) []error {
	if s == nil {
		return nil
	}
	if s.isDeleted() {
		return []error{spaceDeletedSendError()}
	}
	if data == nil {
		return []error{ErrInvalidMessage}
	}
	owner := s.ownerServer()
	var snapStart time.Time
	if owner != nil {
		snapStart = time.Now()
	}
	buf := s.borrowMemberBuf()
	members, policy := s.snapshotMembersPolicyInto(buf)
	defer func() { s.returnMemberBuf(members) }()
	var snapshotDur time.Duration
	if owner != nil {
		snapshotDur = time.Since(snapStart)
	}
	if len(members) == 0 {
		if owner != nil {
			owner.broadcastObs.recordSync(snapshotDur, 0)
		}
		return nil
	}

	// payload 仅复制一次，所有客户端共享只读副本（本地/全局排队预算仍按逻辑收件字节计费）
	var dataCopy []byte
	if len(*data) > 0 {
		dataCopy = append([]byte(nil), (*data)...)
	}
	var fanStart time.Time
	if owner != nil {
		fanStart = time.Now()
	}
	errs := s.broadcastMembers(members, true, id, policy, true, dataCopy)
	if owner != nil {
		owner.broadcastObs.recordSync(snapshotDur, time.Since(fanStart))
	}
	return errs
}

// unicastTarget 在空间锁内通过 Manager 解析单播目标并校验空间未删除、成员存在/指针与版本有效；
// 空间已删除优先返回 ErrSpaceDeleted，避免删除竞态下误报 not-found。
func (s *Space) unicastTarget(id int64) (*Client, uint64, error) {
	if s == nil {
		return nil, 0, newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	mu := s.spaceLock()
	mu.RLock()
	if s.deleted {
		mu.RUnlock()
		return nil, 0, spaceDeletedSendError()
	}
	name := s.name
	if name == "" {
		mu.RUnlock()
		return nil, 0, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
	}
	adapter := adapterForOwner(s.owner)
	client, token, ok := adapter.memberTarget(s, name, id)
	mu.RUnlock()
	if !ok {
		return nil, 0, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
	}
	if client == nil {
		return nil, 0, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil ", ErrClientNotFound)
	}
	return client, token, nil
}

// unicastValidate 在 Client.RLock -> SpaceMutex.RLock 锁域内复核单播前置状态与 requireAuth；
// 返回认证快照供后续锁外 SpaceAuth 回调使用，不执行回调、预算或入队。
func (s *Space) unicastValidate(client *Client, token uint64, policy spaceSendPolicy) (bool, error) {
	if client == nil {
		return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil ", ErrClientNotFound)
	}
	if client.rwMutex == nil {
		mu := s.spaceLock()
		mu.RLock()
		deleted := s.deleted
		current := s.isCurrentMemberSpaceLocked(client, token)
		mu.RUnlock()
		if deleted {
			return false, spaceDeletedSendError()
		}
		if !current {
			return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
		}
		return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
	}
	client.rwMutex.RLock()
	status := clientStatusFromConn(client.connState.Status())
	auth := client.connState.IsAuth()
	mu := s.spaceLock()
	mu.RLock()
	deleted := s.deleted
	current := s.isCurrentMemberSpaceLocked(client, token)
	mu.RUnlock()
	client.rwMutex.RUnlock()
	if deleted {
		return false, spaceDeletedSendError()
	}
	if !current {
		return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not join space", ErrClientNotFound)
	}
	switch status {
	case CONNECTED:
	case CLOSED, CLOSEING:
		return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is close", ErrClientClosed)
	default:
		return false, newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is not connected", ErrClientNotConnected)
	}
	if policy.requireAuth && !auth {
		return false, newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not authenticated", ErrNotAuthenticated)
	}
	return auth, nil
}

// unicastPrepare 用于需要锁外 SpaceAuth 回调的单播路径：解析目标并前置校验后在锁外执行一次回调，
// 最终由 sendPreparedForSpaceFinal 在统一锁域内无条件精确复核（含当前 IsAuth/requireAuth）并入队。
func (s *Space) unicastPrepare(id int64, policy spaceSendPolicy) (*Client, uint64, error) {
	client, token, err := s.unicastTarget(id)
	if err != nil {
		return nil, 0, err
	}
	auth, err := s.unicastValidate(client, token, policy)
	if err != nil {
		return nil, 0, err
	}
	if err := policy.verifyWithAuth(client, auth); err != nil {
		return nil, 0, err
	}
	return client, token, nil
}

// sendUnicastValidated 复用统一最终锁域完成单播精确复核与入队。
func (s *Space) sendUnicastValidated(id int64, messageType int, data []byte, copyData bool) error {
	policy := s.sendPolicy()
	var (
		client *Client
		token  uint64
		err    error
	)
	if policy.recheck && policy.auth != nil {
		client, token, err = s.unicastPrepare(id, policy)
	} else {
		client, token, err = s.unicastTarget(id)
	}
	if err != nil {
		return wrapRecipientError(id, err)
	}
	if messageType == websocket.BinaryMessage {
		if err := client.protocolState().validateOutboundFrame(data); err != nil {
			return wrapRecipientError(id, err)
		}
	}
	if err := client.sendPreparedForSpaceUnicast(s, token, messageType, data, copyData, policy.requireAuth); err != nil {
		return wrapRecipientError(id, err)
	}
	return nil
}

// Send 发送给客户端 id-客户端ID m-客户端消息
// 单播契约：不存在/已关闭/已删除空间/未连接返回错误（与广播静默跳过关闭成员不同）。
func (s *Space) Send(id int64, m ClientMessage) error {
	if s == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	if s.isDeleted() {
		return spaceDeletedSendError()
	}
	if m.Message == nil {
		return ErrInvalidMessage
	}
	return s.sendUnicastValidated(id, websocket.BinaryMessage, *m.Message, true)
}

// SendAllBytesOwned 以 opt-in 所有权移交语义广播二进制消息给空间内成员（排除 id）。
//
// 契约：
//   - data 所有权在调用后即移交给 Space：onRelease 被调用前调用方不得修改、复用或释放
//     data 底层内存；onRelease 可为 nil。
//   - 所有实际收件人共享同一只读 payload；每个收件人的 writer 在写入完成/失败/丢弃/关闭
//     后释放其租约，onRelease 在所有收件人 writer 退出且广播处理完成后恰好调用一次
//     （panic 隔离、锁外执行）；校验错误/空间删除/无成员时也恰好调用一次。
//   - 任一收件人队列满/预算不足/关闭跳过不会提前释放仍被其他 writer 使用的 payload。
//   - nil Space 返回 nil 并释放回调；已删除空间返回空间删除错误并释放回调。
func (s *Space) SendAllBytesOwned(id int64, data []byte, onRelease func()) []error {
	return s.sendAllOwned(id, true, websocket.BinaryMessage, data, onRelease)
}

// SendAllTextOwned 以 opt-in 所有权移交语义广播文本消息给空间内成员（排除 id）。
// 契约与 SendAllBytesOwned 完全一致。
func (s *Space) SendAllTextOwned(id int64, data []byte, onRelease func()) []error {
	return s.sendAllOwned(id, true, websocket.TextMessage, data, onRelease)
}

// sendAllOwned 向空间成员发送转移所有权的 payload 并收集失败样本。
func (s *Space) sendAllOwned(id int64, excludeID bool, messageType int, data []byte, onRelease func()) []error {
	if s == nil {
		abortOwnedCallback(onRelease)
		return nil
	}
	if s.isDeleted() {
		abortOwnedCallback(onRelease)
		return []error{spaceDeletedSendError()}
	}
	owner := s.ownerServer()
	var snapStart time.Time
	if owner != nil {
		snapStart = time.Now()
	}
	buf := s.borrowMemberBuf()
	members, policy := s.snapshotMembersPolicyInto(buf)
	defer func() { s.returnMemberBuf(members) }()
	var snapshotDur time.Duration
	if owner != nil {
		snapshotDur = time.Since(snapStart)
	}
	if len(members) == 0 {
		if owner != nil {
			owner.broadcastObs.recordSync(snapshotDur, 0)
		}
		abortOwnedCallback(onRelease)
		return nil
	}
	var fanStart time.Time
	if owner != nil {
		fanStart = time.Now()
	}
	errs := s.broadcastMembersOwned(members, excludeID, id, policy, messageType == websocket.TextMessage, data, onRelease)
	if owner != nil {
		owner.broadcastObs.recordSync(snapshotDur, time.Since(fanStart))
	}
	return errs
}

// SendBytes 发送给客户端 id-客户端ID m-客户端消息。
func (s *Space) SendBytes(id int64, data *[]byte) error {
	if s == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	if s.isDeleted() {
		return spaceDeletedSendError()
	}
	if data == nil {
		return ErrInvalidMessage
	}
	return s.sendUnicastValidated(id, websocket.BinaryMessage, *data, true)
}

// SendBytesOwned 以 opt-in 所有权移交语义向空间内指定客户端单播二进制消息。
//
// 契约：
//   - data 所有权在调用后移交给目标客户端：onRelease 被调用前不得修改/复用/释放 data。
//   - onRelease 恰好调用一次（同步写完成、队列 writer 完成/失败、队列满/预算超限/关闭/
//     空间删除/目标不存在/权限或校验错误均触发），且总在客户端/空间锁外执行（panic 隔离）。
//   - 队列路径下 Close/强关发生在 writer 仍持有 payload 期间时，释放延迟到 writer 退出后。
//   - 同步直写模式下在本调用返回前完成写入与 onRelease。
func (s *Space) SendBytesOwned(id int64, data []byte, onRelease func()) error {
	return s.sendUnicastOwned(id, websocket.BinaryMessage, data, onRelease)
}

// SendTextOwned 以 opt-in 所有权移交语义向空间内指定客户端单播文本消息；
// 契约与 SendBytesOwned 完全一致。
func (s *Space) SendTextOwned(id int64, data []byte, onRelease func()) error {
	return s.sendUnicastOwned(id, websocket.TextMessage, data, onRelease)
}

// sendUnicastOwned 向指定成员单播转移所有权的 payload。
func (s *Space) sendUnicastOwned(id int64, messageType int, data []byte, onRelease func()) error {
	lease := clientstate.NewPayloadLease(onRelease)
	if s == nil {
		abortMessageLease(lease)
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	if s.isDeleted() {
		abortMessageLease(lease)
		return spaceDeletedSendError()
	}
	policy := s.sendPolicy()
	var (
		client *Client
		token  uint64
		err    error
	)
	if policy.recheck && policy.auth != nil {
		client, token, err = s.unicastPrepare(id, policy)
	} else {
		client, token, err = s.unicastTarget(id)
	}
	if err != nil {
		abortMessageLease(lease)
		return wrapRecipientError(id, err)
	}
	if messageType == websocket.BinaryMessage {
		if err := client.protocolState().validateOutboundFrame(data); err != nil {
			abortMessageLease(lease)
			return wrapRecipientError(id, err)
		}
	}
	if err := client.sendPreparedForSpaceUnicastOwned(s, token, messageType, data, policy.requireAuth, lease); err != nil {
		// helper 返回错误时已中止租约；重复中止为幂等 no-op。
		abortMessageLease(lease)
		return wrapRecipientError(id, err)
	}
	return nil
}

// SendText 发送给客户端 id-客户端ID m-客户端消息。
func (s *Space) SendText(id int64, data *[]byte) error {
	if s == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	if s.isDeleted() {
		return spaceDeletedSendError()
	}
	if data == nil {
		return ErrInvalidMessage
	}
	return s.sendUnicastValidated(id, websocket.TextMessage, *data, true)
}

// SendData 发送给客户端 id-客户端ID m-客户端消息。
func (s *Space) SendData(id int64, Type ClientMessageType, data any) error {
	if s == nil {
		return newSpaceErrorWithCause(SPACE_ERROR_SEND, "client is not join space", ErrSpaceNotFound)
	}
	if s.isDeleted() {
		return spaceDeletedSendError()
	}
	if Type == 0 {
		return ErrInvalidMessage
	}
	policy := s.sendPolicy()
	var (
		client *Client
		token  uint64
		err    error
	)
	if policy.recheck && policy.auth != nil {
		client, token, err = s.unicastPrepare(id, policy)
		if err == nil {
			// 保持既有编码前顺序：回调后仅复核 deleted/成员/状态；requireAuth 当前态由最终锁域复核。
			postPolicy := policy
			postPolicy.requireAuth = false
			_, err = s.unicastValidate(client, token, postPolicy)
		}
	} else {
		client, token, err = s.unicastTarget(id)
		if err == nil {
			_, err = s.unicastValidate(client, token, policy)
		}
	}
	if err != nil {
		return wrapRecipientError(id, err)
	}
	// 保持原单播编码顺序：先完成目标/状态/权限前置校验，再执行 JSON 编码与单次封帧。
	frameBuf, _, err := s.encodeJSONWithHeader(data)
	if err != nil {
		return wrapRecipientError(id, err)
	}
	st := client.protocolState().lockedState()
	frame, err := protocol.SealFrame(frameBuf, protocol.MaxFrameHeaderSize, st.codec, Type)
	if err != nil {
		return wrapRecipientError(id, err)
	}
	if err := client.sendPreparedForSpaceUnicast(s, token, websocket.BinaryMessage, frame, false, policy.requireAuth); err != nil {
		return wrapRecipientError(id, err)
	}
	return nil
}

// GetClient 获取客户端 id-客户端ID。
// 兼容旧契约：客户端不存在或空间为 nil 时返回 (nil, nil)，不返回 not-found 错误。
func (s *Space) GetClient(id int64) (*Client, error) {
	client, _ := s.getClient(id)
	if client != nil {
		return client, nil
	}
	return nil, nil
}

// LookupClient 获取客户端 id-客户端ID；不存在时返回包装 ErrClientNotFound 的错误。
// 旧 GetClient 保持 (nil,nil) 兼容契约，新代码建议使用 LookupClient。
func (s *Space) LookupClient(id int64) (*Client, error) {
	client, ok := s.getClient(id)
	if !ok || client == nil {
		return nil, NewError(ErrorCategoryClient, ErrorCodeNotFound, "client not found", ErrClientNotFound)
	}
	return client, nil
}

// GetClientsArray 获取空间内的所有客户端。
func (s *Space) GetClientsArray() []*Client {
	return s.snapshotClients()
}

// GetClientsId 获取空间内的所有客户端的ID。
func (s *Space) GetClientsId() []int64 { //nolint:revive // 保持公开方法名 GetClientsId 兼容
	members := s.snapshotMembers()
	if len(members) == 0 {
		return make([]int64, 0)
	}
	ids := make([]int64, 0, len(members))
	for _, member := range members {
		if member.client != nil {
			ids = append(ids, member.client.ID)
		}
	}

	return ids
}

// DeleteClient 将客户端踢出空间。
// 通过成员关系版本/身份校验确保快照后并发退出并重加入的新成员不会被旧删除误删。
// 锁顺序固定为 Client.rwMutex -> Space.spaceMutex。
func (s *Space) DeleteClient(id int64) error {
	if s == nil {
		return nil
	}
	if s.deleteClientNoValidate(id) {
		s.validateShadow()
	}
	return nil
}

// deleteClientNoValidate 执行 DeleteClient 的锁内删除但不立即比对；由调用方在释放外层锁后比对。
func (s *Space) deleteClientNoValidate(id int64) bool {
	if s == nil {
		return false
	}
	// 快照客户端指针与成员关系版本
	client, token, exists := s.getMember(id)
	if !exists {
		return false
	}
	return s.removeMember(id, client, token)
}
