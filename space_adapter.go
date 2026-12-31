// space_adapter.go 实现 B20 S2 空间单一数据源适配层：
// internal/spacemanager.Manager 是空间成员、token、成员版本、删除墓碑、父子关系与
// 客户端成员关系的唯一权威数据源；本适配器为每个命名空间（Server 实例或未注册命名空间）
// 持有独立 Manager，并仅维护指针解析表（*Space / *Client）与只读反向投影（Client.spaceRefs），
// 指针解析表不构成成员关系权威，所有成员/版本/墓碑/父子读写均经由 Manager API 完成。
//
// 锁序约定：命名空间关系锁 relMu -> ServerMutex -> Client.rwMutex -> SpaceMutex ->
// adapter.mu -> Manager.mu；Manager 锁为叶锁，禁止在 Manager 锁内调用根包锁/回调/发送。
// 所有快照、回调、预算释放均在释放根包锁与 Manager 锁后完成。

package ws

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

// spaceManagerMode 是空间管理适配层的诊断模式。
// 无论配置为何值，成员关系权威均在 spacemanager.Manager；off/shadow 仅保留诊断/统计兼容。
type spaceManagerMode uint8

const (
	spaceManagerModeOff spaceManagerMode = iota
	spaceManagerModeShadow
	spaceManagerModeManager
)

// parseSpaceManagerMode 将配置字符串规范化为诊断模式；""/"manager"/未知值均按 manager 处理。
func parseSpaceManagerMode(raw string) spaceManagerMode {
	switch raw {
	case "off":
		return spaceManagerModeOff
	case "shadow":
		return spaceManagerModeShadow
	default:
		return spaceManagerModeManager
	}
}

// String 返回稳定模式名（用于 Stats/诊断输出）。
func (m spaceManagerMode) String() string {
	switch m {
	case spaceManagerModeShadow:
		return "shadow"
	case spaceManagerModeManager:
		return "manager"
	default:
		return "off"
	}
}

var (
	unregisteredSpaceAdapterMu sync.Mutex
	unregisteredSpaceAdapterPt atomic.Pointer[spaceManagerAdapter]
	spaceManagerShadowServers  atomic.Int32
)

// spaceManagerAdapter 承载单个命名空间的权威 Manager、指针解析表与诊断统计。
// 所有 Manager 调用均为叶锁操作；比对/快照校验只在释放业务锁后执行。
type spaceManagerAdapter struct {
	namespace string
	manager   *spacemanager.Manager
	owner     *Server

	// relMu 串行化本命名空间的空间关系事务（SetFather/ClearFather/Rename/JoinSpace/DeleteSpace），
	// 替代旧包级 spaceRelationMu；锁序为 relMu -> ServerMutex -> SpaceMutex -> mu -> Manager。
	relMu sync.Mutex

	mu            sync.RWMutex
	spaceSeq      uint64
	spaces        map[*Space]uint64
	spaceKeys     map[*Space]string
	spaceNames    map[*Space]string
	byName        map[string]*Space
	byKey         map[string]*Space
	clients       map[int64]*Client
	memberClients map[string]map[int64]*Client

	checks     atomic.Uint64
	mismatches atomic.Uint64

	// modeCache 固化最近一次解析的 space_manager_mode；键为配置快照指针与
	// 原始字符串（覆盖配置替换与同一配置对象原地修改两类动态变化），
	// 命中时避免重复解析/分支匹配且无需额外加锁。
	modeCache atomic.Pointer[spaceModeSnapshot]
}

// spaceModeSnapshot 是 spaceManagerMode 解析结果的不可变快照。
type spaceModeSnapshot struct {
	cfg  *WSConfig
	raw  string
	mode spaceManagerMode
}

// specialClientIDBase 为非正客户端 ID（如测试/历史路径的 ID=0）提供与 Manager 正数约束隔离的内部编码基址。
// 真实客户端 ID 来自雪花/自增正数，不会落入保留高位区间；解码后对外始终返回原始 ID。
const specialClientIDBase int64 = 1 << 62

// encodeManagerClientID 将根包客户端 ID 编码为 Manager 要求的正数键（正数原样返回）。
func encodeManagerClientID(id int64) int64 {
	if id > 0 {
		return id
	}
	return specialClientIDBase + (-id)
}

// decodeManagerClientID 将 Manager 内部客户端 ID 还原为根包原始 ID。
func decodeManagerClientID(id int64) int64 {
	if id >= specialClientIDBase {
		return -(id - specialClientIDBase)
	}
	return id
}

// ensurePositiveSpaceKey 兼容入口...

// newSpaceManagerAdapter 创建带独立 Manager 的命名空间适配器。
func newSpaceManagerAdapter(namespace string) *spaceManagerAdapter {
	return &spaceManagerAdapter{
		namespace:     namespace,
		manager:       spacemanager.New(),
		spaces:        make(map[*Space]uint64),
		spaceKeys:     make(map[*Space]string),
		spaceNames:    make(map[*Space]string),
		byName:        make(map[string]*Space),
		byKey:         make(map[string]*Space),
		clients:       make(map[int64]*Client),
		memberClients: make(map[string]map[int64]*Client),
	}
}

// ensureMapsLocked 在持有 adapter.mu 写锁时惰性初始化内部指针表。
func (a *spaceManagerAdapter) ensureMapsLocked() {
	if a.spaces == nil {
		a.spaces = make(map[*Space]uint64)
	}
	if a.spaceKeys == nil {
		a.spaceKeys = make(map[*Space]string)
	}
	if a.spaceNames == nil {
		a.spaceNames = make(map[*Space]string)
	}
	if a.byName == nil {
		a.byName = make(map[string]*Space)
	}
	if a.byKey == nil {
		a.byKey = make(map[string]*Space)
	}
	if a.clients == nil {
		a.clients = make(map[int64]*Client)
	}
	if a.memberClients == nil {
		a.memberClients = make(map[string]map[int64]*Client)
	}
}

// serverNamespace 返回按 Server 指针身份隔离的稳定命名空间标识。
func serverNamespace(ws *Server) string {
	return fmt.Sprintf("server:%p", ws)
}

// unregisteredSpaceAdapterForShadow 返回未注册空间命名空间适配器（懒创建并复用）。
// 名称保留用于兼容历史诊断调用；S2 起未注册空间同样以 Manager 为权威，始终返回适配器。
func unregisteredSpaceAdapterForShadow() *spaceManagerAdapter {
	if a := unregisteredSpaceAdapterPt.Load(); a != nil {
		return a
	}
	unregisteredSpaceAdapterMu.Lock()
	a := unregisteredSpaceAdapterPt.Load()
	if a == nil {
		a = newSpaceManagerAdapter(spacemanager.UnregisteredNamespace)
		unregisteredSpaceAdapterPt.Store(a)
	}
	unregisteredSpaceAdapterMu.Unlock()
	return a
}

// spaceManagerMode 返回 Server 当前生效的诊断模式；nil/未配置默认 manager。
// 适配器存在时使用其原子模式缓存；缓存按配置快照指针与原始字符串失效，
// 覆盖配置替换、手工 Server 配置切换以及同一配置对象原地修改。
func (ws *Server) spaceManagerMode() spaceManagerMode {
	if ws == nil {
		return spaceManagerModeOff
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return spaceManagerModeManager
	}
	if a := ws.spaceMgr.Load(); a != nil {
		return a.cachedMode(cfg)
	}
	return parseSpaceManagerMode(cfg.SpaceManagerMode)
}

// cachedMode 返回 cfg 对应的诊断模式，命中模式缓存时不做字符串解析。
// 单次读取 cfg.SpaceManagerMode 后用于比较/解析/存储快照，避免多次读取在配置
// 原地修改时拼出“旧解析结果 + 新 raw”的陈旧缓存。配置指针替换与写入后的顺序
// 读取均会正确失效；不支持同一 *WSConfig 的并发原地写（无同步 string 读写本身
// 即数据竞态，调用方需先替换配置或保证外部串行化）。
func (a *spaceManagerAdapter) cachedMode(cfg *WSConfig) spaceManagerMode {
	if cfg == nil {
		return spaceManagerModeManager
	}
	raw := cfg.SpaceManagerMode
	if a == nil {
		return parseSpaceManagerMode(raw)
	}
	if snap := a.modeCache.Load(); snap != nil && snap.cfg == cfg && snap.raw == raw {
		return snap.mode
	}
	mode := parseSpaceManagerMode(raw)
	a.modeCache.Store(&spaceModeSnapshot{cfg: cfg, raw: raw, mode: mode})
	return mode
}

// spaceAdapter 返回 Server 实例级适配器；任何模式下 Manager 均为权威，首次使用时懒创建。
func (ws *Server) spaceAdapter() *spaceManagerAdapter {
	if ws == nil {
		return nil
	}
	if a := ws.spaceMgr.Load(); a != nil {
		return a
	}
	ws.spaceMgrCreateMu.Lock()
	a := ws.spaceMgr.Load()
	if a == nil {
		a = newSpaceManagerAdapter(serverNamespace(ws))
		a.owner = ws
		ws.spaceMgr.Store(a)
		spaceManagerShadowServers.Add(1)
	}
	ws.spaceMgrCreateMu.Unlock()
	return a
}

// adapterForOwner 返回指定 owner 对应的适配器；owner 为 nil 使用未注册命名空间。
func adapterForOwner(owner *Server) *spaceManagerAdapter {
	if owner != nil {
		return owner.spaceAdapter()
	}
	return unregisteredSpaceAdapterForShadow()
}

// spaceAdapterLocked 在调用方已持有 SpaceMutex 时解析当前空间适配器与名称。
func (s *Space) spaceShadowAdapterLocked() (*spaceManagerAdapter, string) {
	if s == nil {
		return nil, ""
	}
	return adapterForOwner(s.owner), s.name
}

// spaceOwnerAndName 在锁外一次性快照空间所属 Server 与名称。
func (s *Space) spaceOwnerAndName() (*Server, string) {
	if s == nil {
		return nil, ""
	}
	mu := s.spaceLock()
	mu.RLock()
	owner := s.owner
	name := s.name
	mu.RUnlock()
	return owner, name
}

// spaceShadowAdapterAndName 在锁外解析空间适配器与名称快照。
func (s *Space) spaceShadowAdapterAndName() (*spaceManagerAdapter, string) {
	owner, name := s.spaceOwnerAndName()
	if s == nil {
		return nil, ""
	}
	return adapterForOwner(owner), name
}

// spaceAdapterFor 返回空间当前所属适配器（nil 安全）。
func (s *Space) spaceAdapterFor() *spaceManagerAdapter {
	a, _ := s.spaceShadowAdapterAndName()
	return a
}

// shadowEnabled 判断空间是否需要影子诊断（仅 shadow 诊断模式返回 true）。
// 未注册空间没有所属 Server 配置，不启用影子诊断，避免默认 manager/off 模式全量 Validate。
func (s *Space) shadowEnabled() bool {
	if s == nil {
		return false
	}
	owner, name := s.spaceOwnerAndName()
	if owner == nil || name == "" || owner.spaceManagerMode() != spaceManagerModeShadow {
		return false
	}
	// owner 非空时适配器始终可解析；保留创建/加载调用以维持首次使用即初始化的语义。
	return adapterForOwner(owner) != nil
}

// validateShadow 在锁外执行一次 Manager 不变量校验（仅 shadow 诊断模式累计统计）。
// 单次读取空间 owner/name 后完成模式判断与适配器解析，避免重复获取空间锁与重复解析模式。
func (s *Space) validateShadow() {
	if s == nil {
		return
	}
	owner, name := s.spaceOwnerAndName()
	if owner == nil || name == "" || owner.spaceManagerMode() != spaceManagerModeShadow {
		return
	}
	if a := adapterForOwner(owner); a != nil {
		a.validateShadow(nil)
	}
}

// validateSpaceShadowExited 在客户端锁释放后对逐个退出空间执行影子比对。
func validateSpaceShadowExited(spaces []*Space) {
	for _, space := range spaces {
		space.validateShadow()
	}
}

// key 将空间键编码为当前命名空间的 Manager 作用域键。
func (a *spaceManagerAdapter) key(name string) string {
	return spacemanager.ScopedSpaceKey(a.namespace, name)
}

// pointerKey 为同名未注册空间指针生成独立的 Manager 键，避免其成员/墓碑互相覆盖。
func (a *spaceManagerAdapter) pointerKey(name string, sp *Space) string {
	return a.key(name) + "\x00p:" + fmt.Sprintf("%p", sp)
}

// spaceKeyLocked 返回空间对应的 Manager 键：同一命名空间内的首个同名空间保留
// 兼容的纯名称键，其余同名不同指针使用独立指针键；sp 为 nil 时按主指针解析。
// 调用方必须持有 adapter.mu（读或写锁）；本方法只读映射，不修改状态。
func (a *spaceManagerAdapter) spaceKeyLocked(sp *Space, name string) string {
	if sp != nil {
		if k := a.spaceKeys[sp]; k != "" {
			return k
		}
		if primary := a.byName[name]; primary == nil || primary == sp {
			return a.key(name)
		}
		return a.pointerKey(name, sp)
	}
	if primary := a.byName[name]; primary != nil {
		if k := a.spaceKeys[primary]; k != "" {
			return k
		}
	}
	return a.key(name)
}

// lookupKeyLocked 解析仅按名称调用的兼容路径对应的 Manager 键。
func (a *spaceManagerAdapter) lookupKeyLocked(name string) string {
	return a.spaceKeyLocked(nil, name)
}

// unkey 将当前命名空间的作用域键解码为原始空间键；非本命名空间返回 ("", false)。
func (a *spaceManagerAdapter) unkey(scoped string) (string, bool) {
	prefix := "ns:" + strconv.Itoa(len(a.namespace)) + ":" + a.namespace + ":"
	if !strings.HasPrefix(scoped, prefix) {
		return "", false
	}
	name := scoped[len(prefix):]
	if idx := strings.Index(name, "\x00p:"); idx >= 0 {
		name = name[:idx]
	}
	return name, true
}

// trackSpace 登记已知空间指针（含已删除空间），仅用于指针身份解析。
func (a *spaceManagerAdapter) trackSpace(sp *Space) {
	if sp == nil {
		return
	}
	a.mu.Lock()
	a.ensureMapsLocked()
	if _, ok := a.spaces[sp]; !ok {
		a.spaceSeq++
		a.spaces[sp] = a.spaceSeq
	}
	a.mu.Unlock()
}

// bindClient 记录命名空间内客户端 ID 与当前指针映射。
func (a *spaceManagerAdapter) bindClient(id int64, c *Client) {
	if c == nil {
		return
	}
	a.mu.Lock()
	a.ensureMapsLocked()
	a.clients[id] = c
	a.mu.Unlock()
}

// resolveClient 返回命名空间内最近绑定的客户端指针。
func (a *spaceManagerAdapter) resolveClient(id int64) (*Client, bool) {
	a.mu.RLock()
	c, ok := a.clients[id]
	a.mu.RUnlock()
	return c, ok
}

// removeClientSpaceRefsLocked 清理客户端反向指针投影中指向指定空间的条目（含别名 key）。
// 仅清理指针投影，不影响 Manager 权威成员关系；调用方需持有 adapter.mu 写锁。
func removeClientSpaceRefs(client *Client, sp *Space, name string) {
	if client == nil || client.spaceRefs == nil {
		return
	}
	if sp == nil {
		if name != "" {
			client.spaceRefs.Del(name)
		}
		return
	}
	var keys []string
	client.spaceRefs.Range(func(key string, value *Space) bool {
		if value == sp {
			keys = append(keys, key)
		}
		return true
	})
	for _, key := range keys {
		client.spaceRefs.Del(key)
	}
}

// ensureSpaceLocked 在持有 adapter.mu 写锁时确保空间在 Manager 中存活并登记指针解析。
// 同名未注册 Space 指针按独立指针键隔离，不再重置/清空另一空间成员。
func (a *spaceManagerAdapter) ensureSpaceLocked(sp *Space, name string) {
	a.ensureMapsLocked()
	var key string
	if sp != nil {
		key = a.spaceKeyLocked(sp, name)
		if _, ok := a.spaces[sp]; !ok {
			a.spaceSeq++
			a.spaces[sp] = a.spaceSeq
		}
		a.spaceKeys[sp] = key
		a.spaceNames[sp] = name
		// 名称兼容路径解析到最近使用的同名空间指针；旧指针仍以独立键保留自身状态。
		a.byName[name] = sp
		a.byKey[key] = sp
	} else {
		key = a.key(name)
	}
	_ = a.manager.EnsureSpace(key)
}

// dropSpaceMapsLocked 清理空间指针解析表（不删除 Manager 墓碑/权威状态），
// 并在主指针被移除时为同名存活空间选择新的主指针。
func (a *spaceManagerAdapter) dropSpaceMapsLocked(sp *Space, name, key string) {
	if name == "" && sp != nil {
		name = a.spaceNames[sp]
	}
	delete(a.byKey, key)
	delete(a.memberClients, key)
	if sp != nil {
		delete(a.spaces, sp)
		delete(a.spaceKeys, sp)
		delete(a.spaceNames, sp)
	}
	if a.byName[name] == sp {
		delete(a.byName, name)
		var best *Space
		var bestSeq uint64
		for cand, seq := range a.spaces {
			if a.spaceNames[cand] != name {
				continue
			}
			if best == nil || seq > bestSeq {
				best = cand
				bestSeq = seq
			}
		}
		if best != nil {
			a.byName[name] = best
		}
	}
}

// dropClientPointerLocked 在客户端已无任何 Manager 成员关系时清理强引用指针表。
func (a *spaceManagerAdapter) dropClientPointerLocked(id int64) {
	if a == nil {
		return
	}
	if a.manager != nil && len(a.manager.MembershipsOf(encodeManagerClientID(id))) != 0 {
		return
	}
	delete(a.clients, id)
}

// ensureSpace 确保空间在 Manager 中存在并登记；显式墓碑由 EnsureSpace 清理以开启新代。
func (a *spaceManagerAdapter) ensureSpace(sp *Space, name string) {
	a.mu.Lock()
	a.ensureSpaceLocked(sp, name)
	a.mu.Unlock()
}

// detachSpaceForRegister 在未注册命名空间注册迁移时原子移除同名空间原型并返回其成员/指针，
// 不强留删除墓碑（同名空间即将迁移到 Server 命名空间的新代）。
func (a *spaceManagerAdapter) detachSpaceForRegister(sp *Space, name string) ([]spacemanager.Member, map[int64]*Client) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.spaceKeyLocked(sp, name)
	if a.byKey[key] != sp {
		return nil, nil
	}
	snap, ok := a.manager.SnapshotSpace(key)
	var members []spacemanager.Member
	if ok {
		members = make([]spacemanager.Member, 0, len(snap.Members))
		for _, member := range snap.Members {
			members = append(members, spacemanager.Member{ClientID: decodeManagerClientID(member.ClientID), Token: member.Token})
		}
	}
	clients := make(map[int64]*Client, len(a.memberClients[key]))
	for id, c := range a.memberClients[key] {
		clients[id] = c
	}
	_ = a.manager.DeleteSpace(key)
	a.manager.ClearTombstone(key)
	a.dropSpaceMapsLocked(sp, name, key)
	for id := range clients {
		a.dropClientPointerLocked(id)
	}
	return members, clients
}

// registerSpaceWithMembers 显式登记空间并迁移旧成员（同 token）与客户端指针投影。
func (a *spaceManagerAdapter) registerSpaceWithMembers(sp *Space, name string, members []spacemanager.Member, clients map[int64]*Client) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.spaceKeyLocked(sp, name)
	if len(members) == 0 {
		return
	}
	encoded := make([]spacemanager.Member, 0, len(members))
	for _, member := range members {
		encoded = append(encoded, spacemanager.Member{ClientID: encodeManagerClientID(member.ClientID), Token: member.Token})
	}
	_ = a.manager.JoinMany(key, encoded)
	mc := make(map[int64]*Client, len(members))
	for _, member := range members {
		client := clients[member.ClientID]
		mc[member.ClientID] = client
		if client != nil {
			a.clients[client.ID] = client
			if client.spaceRefs != nil {
				client.spaceRefs.Set(name, sp)
			}
		}
	}
	a.memberClients[key] = mc
}

// addMemberPointerLocked 绑定 (spaceKey, id) -> client 指针并更新客户端反向投影。
func addMemberPointerLocked(a *spaceManagerAdapter, key, name string, id int64, sp *Space, client *Client, token uint64) {
	if a.memberClients[key] == nil {
		a.memberClients[key] = make(map[int64]*Client)
	}
	a.memberClients[key][id] = client
	if client != nil {
		a.clients[id] = client
		if client.spaceRefs != nil {
			client.spaceRefs.Set(name, sp)
		}
	}
	_ = token
}

// joinAllocated 通过 Manager 原子分配单调 token 并加入空间，同时更新指针投影。
func (a *spaceManagerAdapter) joinAllocated(sp *Space, name string, c *Client) (uint64, error) {
	if c == nil {
		return 0, spacemanager.ErrInvalidClient
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.spaceKeyLocked(sp, name)
	token, err := a.manager.JoinAllocated(key, encodeManagerClientID(c.ID))
	if err != nil {
		return 0, err
	}
	addMemberPointerLocked(a, key, name, c.ID, sp, c, token)
	return token, nil
}

// join 兼容/测试辅助：按显式 token 加入空间（保持历史签名）。
func (a *spaceManagerAdapter) join(sp *Space, name string, c *Client, token uint64) {
	if c == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.spaceKeyLocked(sp, name)
	if err := a.manager.Join(key, encodeManagerClientID(c.ID), token); err == nil {
		addMemberPointerLocked(a, key, name, c.ID, sp, c, token)
	}
}

// seedMember 测试/内部辅助：按指定 id/token/客户端指针注入成员（绕过认证，仅白盒使用）。
func (a *spaceManagerAdapter) seedMember(sp *Space, name string, id int64, token uint64, c *Client, bindClientRef bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.spaceKeyLocked(sp, name)
	if err := a.manager.Join(key, encodeManagerClientID(id), token); err != nil {
		return
	}
	if a.memberClients[key] == nil {
		a.memberClients[key] = make(map[int64]*Client)
	}
	a.memberClients[key][id] = c
	if c != nil {
		a.clients[c.ID] = c
		if bindClientRef && c.spaceRefs != nil {
			c.spaceRefs.Set(name, sp)
		}
	}
}

// removeMemberFor 执行带指针身份与可选 token CAS 的成员移除，返回 (removed, currentToken)。
func (a *spaceManagerAdapter) removeMemberFor(sp *Space, name string, id int64, c *Client, token uint64, checkToken bool) (bool, uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.spaceKeyLocked(sp, name)
	encoded := encodeManagerClientID(id)
	current, ok := a.manager.MemberToken(key, encoded)
	if !ok {
		return false, 0
	}
	pc, exists := a.memberClients[key][id]
	if c != nil {
		if !exists || pc != c {
			return false, current
		}
	} else if !exists || pc != nil {
		return false, current
	}
	if checkToken && current != token {
		return false, current
	}
	a.manager.RemoveMemberIfMatch(key, encoded, current)
	delete(a.memberClients[key], id)
	if len(a.memberClients[key]) == 0 {
		delete(a.memberClients, key)
	}
	if pc != nil {
		removeClientSpaceRefs(pc, sp, name)
	}
	a.dropClientPointerLocked(id)
	return true, current
}

// removeMember 兼容旧签名：按存在性/CAS 移除成员（不校验客户端指针）。
func (a *spaceManagerAdapter) removeMember(id int64, name string, token uint64, checkToken bool) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.lookupKeyLocked(name)
	encoded := encodeManagerClientID(id)
	current, ok := a.manager.MemberToken(key, encoded)
	if !ok {
		return false
	}
	if checkToken && current != token {
		return false
	}
	a.manager.RemoveMemberIfMatch(key, encoded, current)
	if pc, exists := a.memberClients[key][id]; exists {
		if pc != nil {
			removeClientSpaceRefs(pc, nil, name)
		}
		delete(a.memberClients[key], id)
		if len(a.memberClients[key]) == 0 {
			delete(a.memberClients, key)
		}
	}
	a.dropClientPointerLocked(id)
	return true
}

// deleteClient 是 DeleteClient 语义别名（按 token CAS/存在性移除成员）。
func (a *spaceManagerAdapter) deleteClient(id int64, name string, token uint64, checkToken bool) bool {
	return a.removeMember(id, name, token, checkToken)
}

// deleteClientOnly 仅移除空间侧成员关系与指针，不清理客户端反向指针投影。
func (a *spaceManagerAdapter) deleteClientOnly(name string, id int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.lookupKeyLocked(name)
	encoded := encodeManagerClientID(id)
	current, ok := a.manager.MemberToken(key, encoded)
	if !ok {
		return false
	}
	a.manager.RemoveMemberIfMatch(key, encoded, current)
	delete(a.memberClients[key], id)
	if len(a.memberClients[key]) == 0 {
		delete(a.memberClients, key)
	}
	a.dropClientPointerLocked(id)
	return true
}

// removeClient 从命名空间全部空间移除客户端（关闭/清理适配），同步清理指针投影。
func (a *spaceManagerAdapter) removeClient(id int64) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	encoded := encodeManagerClientID(id)
	memberships := a.manager.MembershipsOf(encoded)
	client := a.clients[id]
	if len(memberships) == 0 {
		delete(a.clients, id)
		return 0
	}
	removed := a.manager.RemoveClient(encoded)
	for _, membership := range memberships {
		key := membership.SpaceKey
		name, _ := a.unkey(key)
		if pc, exists := a.memberClients[key][id]; exists && pc != nil {
			removeClientSpaceRefs(pc, nil, name)
		} else if client != nil {
			removeClientSpaceRefs(client, nil, name)
		}
		delete(a.memberClients[key], id)
		if len(a.memberClients[key]) == 0 {
			delete(a.memberClients, key)
		}
	}
	delete(a.clients, id)
	a.dropClientPointerLocked(id)
	return removed
}

// closeClient 镜像客户端关闭：移除其在命名空间内的全部空间成员关系。
func (a *spaceManagerAdapter) closeClient(id int64) int {
	return a.removeClient(id)
}

// setParentChecked 通过 Manager 设置父子关系；parent 为 nil 时等价 ClearParent。
func (a *spaceManagerAdapter) setParentChecked(child *Space, childName string, parent *Space, parentName string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(child, childName)
	childKey := a.spaceKeyLocked(child, childName)
	if parent == nil {
		_, err := a.manager.ClearParent(childKey)
		return err
	}
	a.ensureSpaceLocked(parent, parentName)
	return a.manager.SetParent(childKey, a.spaceKeyLocked(parent, parentName))
}

// setParent 兼容旧签名：设置父子关系；parent 为 nil 时等价 ClearParent。
func (a *spaceManagerAdapter) setParent(child *Space, childName string, parent *Space, parentName string) {
	_ = a.setParentChecked(child, childName, parent, parentName)
}

// clearParent 清除父链接并返回是否实际清除。
func (a *spaceManagerAdapter) clearParent(childName string) bool {
	return a.clearParentFor(nil, childName)
}

// clearParentFor 清除指定空间指针的父链接并返回是否实际清除。
func (a *spaceManagerAdapter) clearParentFor(child *Space, childName string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	cleared, _ := a.manager.ClearParent(a.spaceKeyLocked(child, childName))
	return cleared
}

// parentName 返回 childName 当前父空间原始名称；无父空间/未知返回 ("", false)。
func (a *spaceManagerAdapter) parentName(childName string) (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	scoped, ok := a.manager.Parent(a.lookupKeyLocked(childName))
	if !ok {
		return "", false
	}
	return a.unkey(scoped)
}

// parentSpace 返回 childName 当前父空间指针；无父空间返回 nil。
func (a *spaceManagerAdapter) parentSpace(childName string) *Space {
	return a.parentSpaceFor(nil, childName)
}

// parentSpaceFor 返回指定子空间指针的父空间指针；无父空间返回 nil。
func (a *spaceManagerAdapter) parentSpaceFor(child *Space, childName string) *Space {
	a.mu.RLock()
	defer a.mu.RUnlock()
	scoped, ok := a.manager.Parent(a.spaceKeyLocked(child, childName))
	if !ok {
		return nil
	}
	name, _ := a.unkey(scoped)
	if parentSp := a.byKey[scoped]; parentSp != nil {
		return parentSp
	}
	return a.byName[name]
}

// rename 通过 Manager 原子重命名空空间并更新指针解析表。
func (a *spaceManagerAdapter) rename(sp *Space, oldName, newName string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, oldName)
	oldKey := a.spaceKeyLocked(sp, oldName)
	if existing := a.byName[newName]; existing != nil && existing != sp {
		return spacemanager.ErrSpaceExists
	}
	// 同名未注册空间允许并存（各自指针键），但重命名到已存在的名字仍按冲突拒绝。
	for cand := range a.spaces {
		if cand == sp || a.spaceNames[cand] != newName {
			continue
		}
		return spacemanager.ErrSpaceExists
	}
	newKey := a.key(newName)
	if err := a.manager.RenameSpaceIfEmpty(oldKey, newKey); err != nil {
		return err
	}
	delete(a.byKey, oldKey)
	a.byKey[newKey] = sp
	if mc, ok := a.memberClients[oldKey]; ok {
		delete(a.memberClients, oldKey)
		a.memberClients[newKey] = mc
	}
	a.spaceKeys[sp] = newKey
	a.spaceNames[sp] = newName
	if a.byName[oldName] == sp {
		delete(a.byName, oldName)
	}
	if a.byName[newName] == nil || a.byName[newName] == sp {
		a.byName[newName] = sp
	}
	return nil
}

// deleteSpace 通过 Manager 删除空间（清理成员/父子关系并保留删除墓碑），返回删除后的版本。
func (a *spaceManagerAdapter) deleteSpace(sp *Space, name string) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensureSpaceLocked(sp, name)
	key := a.spaceKeyLocked(sp, name)
	snap, _ := a.manager.SnapshotSpace(key)
	removedClients := make([]int64, 0, len(snap.Members))
	for _, member := range snap.Members {
		rawID := decodeManagerClientID(member.ClientID)
		if pc, exists := a.memberClients[key][rawID]; exists && pc != nil {
			removeClientSpaceRefs(pc, sp, name)
		}
		removedClients = append(removedClients, rawID)
	}
	_ = a.manager.DeleteSpace(key)
	version := a.manager.MemberVersion(key)
	a.dropSpaceMapsLocked(sp, name, key)
	for _, id := range removedClients {
		a.dropClientPointerLocked(id)
	}
	return version, nil
}

// compareAndSwapToken 通过 Manager 原子更新成员 token。
func (a *spaceManagerAdapter) compareAndSwapToken(name string, id int64, oldToken, newToken uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.manager.CompareAndSwapMemberToken(a.lookupKeyLocked(name), encodeManagerClientID(id), oldToken, newToken)
}

// setMemberToken 测试/辅助：将成员 token 原子替换为指定值（通过 ReplaceMembers 保持不变量）。
func (a *spaceManagerAdapter) setMemberToken(name string, id int64, token uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.lookupKeyLocked(name)
	snap, ok := a.manager.SnapshotSpace(key)
	if !ok {
		return false
	}
	found := false
	members := make([]spacemanager.Member, 0, len(snap.Members))
	for _, m := range snap.Members {
		if decodeManagerClientID(m.ClientID) == id {
			m.Token = token
			found = true
		}
		members = append(members, m)
	}
	if !found {
		return false
	}
	_, err := a.manager.ReplaceMembers(key, members)
	return err == nil
}

// memberVersion 返回 Manager 中空间当前的成员/删除版本。
func (a *spaceManagerAdapter) memberVersion(name string) uint64 {
	a.mu.RLock()
	key := a.lookupKeyLocked(name)
	a.mu.RUnlock()
	return a.manager.MemberVersion(key)
}

// memberCount 返回 Manager 中空间当前成员数。
func (a *spaceManagerAdapter) memberCount(name string) int {
	a.mu.RLock()
	key := a.lookupKeyLocked(name)
	a.mu.RUnlock()
	return a.manager.Len(key)
}

// tombstone 返回 Manager 中空间的删除墓碑版本。
func (a *spaceManagerAdapter) tombstone(name string) (uint64, bool) {
	a.mu.RLock()
	key := a.lookupKeyLocked(name)
	a.mu.RUnlock()
	return a.manager.Tombstone(key)
}

// snapshotMembers 返回 Manager 中空间的纯数据成员快照（排序由 Manager 保证）。
func (a *spaceManagerAdapter) snapshotMembers(name string) []spacemanager.Member {
	a.mu.RLock()
	key := a.lookupKeyLocked(name)
	a.mu.RUnlock()
	members := a.manager.SnapshotMembers(key)
	for i := range members {
		members[i].ClientID = decodeManagerClientID(members[i].ClientID)
	}
	return members
}

// snapshotMembersFor 返回带客户端指针与空间版本的成员快照，填充到 dst 复用切片。
// 内部广播热路径使用 Manager 无排序遍历直接填充，不产生中间 []Member 也不排序；
// 遍历顺序不确定，需要确定性顺序的公开快照请使用 Manager.SnapshotSpace/SnapshotMembers
// 或在调用方排序（如 Space.Snapshot）。空间不存在/参数非法时清空 dst 并返回 0 版本。
func (a *spaceManagerAdapter) snapshotMembersFor(sp *Space, name string, dst []spaceMember) ([]spaceMember, uint64) {
	a.mu.RLock()
	key := a.spaceKeyLocked(sp, name)
	memberClients := a.memberClients[key]
	old := dst
	out := old[:0]
	version, ok := a.manager.WalkSpaceMembers(key, func(clientID int64, token uint64) bool {
		rawID := decodeManagerClientID(clientID)
		// nil map 读取返回 nil，与显式判空等价且减少每成员分支。
		client := memberClients[rawID]
		out = append(out, spaceMember{
			id:     rawID,
			client: client,
			token:  token,
		})
		return true
	})
	a.mu.RUnlock()
	if !ok {
		clear(old)
		return old[:0], 0
	}
	// 仅清理旧可见范围中不再被覆盖的尾部（或 append 扩容后分离的旧底层数组），
	// 避免稳定成员规模下每次写入前整段清零；复用缓冲的容量尾部保持原清空不变量。
	if len(out) < len(old) {
		clear(out[len(out):len(old)])
	} else if len(old) > 0 && &out[0] != &old[0] {
		clear(old)
	}
	for i := range out {
		out[i].version = version
	}
	return out, version
}

// memberTarget 返回成员客户端指针与 token；校验 Manager 成员关系与指针身份一致。
func (a *spaceManagerAdapter) memberTarget(sp *Space, name string, id int64) (*Client, uint64, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	key := a.spaceKeyLocked(sp, name)
	if live := a.byKey[key]; live != nil && sp != nil && live != sp {
		return nil, 0, false
	}
	token, ok := a.manager.MemberToken(key, encodeManagerClientID(id))
	if !ok {
		return nil, 0, false
	}
	pc := a.memberClients[key][id]
	return pc, token, true
}

// memberPointer 返回空间内指定 id 的客户端指针（不校验 Manager；用于快照过滤）。
func (a *spaceManagerAdapter) memberPointer(name string, id int64) (*Client, bool) {
	a.mu.RLock()
	pc, ok := a.memberClients[a.lookupKeyLocked(name)][id]
	a.mu.RUnlock()
	return pc, ok
}

// isCurrentMemberLocked 校验 Manager 成员关系、token 与客户端指针是否一致；
// 调用方必须持有 adapter.mu 读锁（或写锁）。
func (a *spaceManagerAdapter) isCurrentMemberLocked(sp *Space, name string, id int64, client *Client, token uint64) bool {
	key := a.spaceKeyLocked(sp, name)
	if live := a.byKey[key]; live != nil && sp != nil && live != sp {
		return false
	}
	current, ok := a.manager.MemberToken(key, encodeManagerClientID(id))
	if !ok || current != token {
		return false
	}
	if client == nil {
		return false
	}
	pc, exists := a.memberClients[key][id]
	return exists && pc == client
}

// isCurrentMember 校验 Manager 成员关系、token 与客户端指针是否一致。
func (a *spaceManagerAdapter) isCurrentMember(sp *Space, name string, id int64, client *Client, token uint64) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.isCurrentMemberLocked(sp, name, id, client, token)
}

// memberStateFor 在单次 adapter.mu 读锁内完成成员版本 shadow 比对与精确成员复核，
// 使版本观测与 token/指针复核在同一命名空间锁域内保持一致（锁外调用方已持 SpaceMutex）。
// 返回 current 与 mismatch（name 非空且快照 version 与当前 Manager 版本不一致）。
func (a *spaceManagerAdapter) memberStateFor(sp *Space, name string, id int64, client *Client, token, version uint64, deleted bool) (current, mismatch bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if name == "" {
		return false, false
	}
	key := a.spaceKeyLocked(sp, name)
	shadowKey := key
	if sp == nil || a.byName[name] != sp {
		shadowKey = a.lookupKeyLocked(name)
	}
	if a.manager.MemberVersion(shadowKey) != version {
		mismatch = true
	}
	if deleted || client == nil {
		return false, mismatch
	}
	return a.isCurrentMemberLocked(sp, name, id, client, token), mismatch
}

// snapshotState 返回当前命名空间的 Manager 确定性状态快照。
func (a *spaceManagerAdapter) snapshotState() spacemanager.StateSnapshot {
	return a.manager.SnapshotState(a.namespace)
}

// validateManager 校验 Manager 内部成员/反向/父子/无环不变量。
func (a *spaceManagerAdapter) validateManager() error {
	return a.manager.Validate()
}

// validateShadow 在锁外校验 Manager 内部不变量并累计检查/失配统计。
// 差异只做计数，不改变成员关系，也不在内部输出日志/回调。
func (a *spaceManagerAdapter) validateShadow(lockedClient *Client) {
	_ = lockedClient
	if a == nil {
		return
	}
	if a.owner != nil && a.owner.spaceManagerMode() != spaceManagerModeShadow {
		return
	}
	a.checks.Add(1)
	if a.manager == nil || a.manager.Validate() != nil {
		a.mismatches.Add(1)
	}
}

// clientSpacePointers 返回客户端反向指针投影中的空间指针集合；nil 安全。
func (a *spaceManagerAdapter) clientSpacePointers(c *Client, lockedClient *Client) []*Space {
	if c == nil || c.spaceRefs == nil {
		return nil
	}
	_ = lockedClient
	out := make([]*Space, 0, c.spaceRefs.Len())
	c.spaceRefs.Range(func(_ string, sp *Space) bool {
		if sp != nil {
			out = append(out, sp)
		}
		return true
	})
	return out
}

// sortedSpaceKeys 返回 Manager 中全部存活命名空间键（排序由 Manager 保证）。
func (a *spaceManagerAdapter) sortedSpaceKeys() []string {
	return a.manager.SpaceNames()
}

// sortedClientIDs 仅用于内部确定性遍历。
func sortedAdapterClientIDs(in map[int64]*Client) []int64 {
	if len(in) == 0 {
		return nil
	}
	out := make([]int64, 0, len(in))
	for id := range in {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
