package connect

import (
	"fmt"
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx"
)

const (
	// ClientsRegistryLegacy 保持公开 Clients 切片 + 既有惰性索引兼容路径（默认）。
	ClientsRegistryLegacy = "legacy"
	// ClientsRegistryRCU 启用内部权威分片 RCU 集合；公开 Clients 仅作兼容只读投影。
	ClientsRegistryRCU        = "rcu"
	clientsRegistryShardCount = 16
)

// validateClientsRegistryMode 校验客户端集合实现模式；空值与 legacy 等价。
func validateClientsRegistryMode(mode string) error {
	switch mode {
	case "", ClientsRegistryLegacy, ClientsRegistryRCU:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("clients_registry_mode must be \"legacy\" or \"rcu\", got %q", mode))
	}
}

// clientShardState 是单分片不可变快照：items 保持加入顺序，set 提供 O(1) 成员查询。
type clientShardState struct {
	items []*ClientConnect
	set   map[*ClientConnect]struct{}
}

// clientRegistryShard 单分片锁仅保护写路径 copy-on-write 发布。
type clientRegistryShard struct {
	mu   sync.Mutex
	snap atomic.Pointer[clientShardState]
}

// clientRegistry 是 Server 内部权威客户端集合：Add/Remove 按客户端指针分片线性化，
// 读路径无锁加载每分片不可变快照（弱一致，允许观察到并发操作前的旧快照但不会漏掉已发布成员）。
type clientRegistry struct {
	seed   maphash.Seed
	shards [clientsRegistryShardCount]clientRegistryShard
}

func newClientRegistry() *clientRegistry {
	return &clientRegistry{seed: maphash.MakeSeed()}
}

func (r *clientRegistry) shardFor(c *ClientConnect) *clientRegistryShard {
	return &r.shards[maphash.Comparable(r.seed, c)&(clientsRegistryShardCount-1)]
}

func (r *clientRegistry) add(c *ClientConnect) bool {
	sh := r.shardFor(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cur := sh.snap.Load()
	if cur != nil {
		if _, ok := cur.set[c]; ok {
			return false
		}
	}
	items := make([]*ClientConnect, 0, len(curItems(cur))+1)
	items = append(items, curItems(cur)...)
	items = append(items, c)
	set := make(map[*ClientConnect]struct{}, len(items))
	for _, item := range items {
		set[item] = struct{}{}
	}
	sh.snap.Store(&clientShardState{items: items, set: set})
	return true
}

func curItems(st *clientShardState) []*ClientConnect {
	if st == nil {
		return nil
	}
	return st.items
}

func (r *clientRegistry) remove(c *ClientConnect) bool {
	sh := r.shardFor(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cur := sh.snap.Load()
	if cur == nil {
		return false
	}
	if _, ok := cur.set[c]; !ok {
		return false
	}
	items := make([]*ClientConnect, 0, len(cur.items)-1)
	for _, item := range cur.items {
		if item != c {
			items = append(items, item)
		}
	}
	set := make(map[*ClientConnect]struct{}, len(items))
	for _, item := range items {
		set[item] = struct{}{}
	}
	sh.snap.Store(&clientShardState{items: items, set: set})
	return true
}

func (r *clientRegistry) contains(c *ClientConnect) bool {
	if c == nil {
		return false
	}
	st := r.shardFor(c).snap.Load()
	if st == nil {
		return false
	}
	_, ok := st.set[c]
	return ok
}

func (r *clientRegistry) snapshot() []*ClientConnect {
	var out []*ClientConnect
	for i := range r.shards {
		st := r.shards[i].snap.Load()
		if st == nil {
			continue
		}
		out = append(out, st.items...)
	}
	return out
}

func (r *clientRegistry) len() int {
	n := 0
	for i := range r.shards {
		if st := r.shards[i].snap.Load(); st != nil {
			n += len(st.items)
		}
	}
	return n
}

func (r *clientRegistry) forEach(fn func(*ClientConnect) bool) {
	for i := range r.shards {
		st := r.shards[i].snap.Load()
		if st == nil {
			continue
		}
		for _, c := range st.items {
			if !fn(c) {
				return
			}
		}
	}
}

// clientsRegistryEnabled 返回当前 Server 是否启用内部权威 RCU 集合。
func (s *WebSocketClientServer) clientsRegistryEnabled() bool {
	return s != nil && s.ClientsRegistryMode == ClientsRegistryRCU
}

func (s *WebSocketClientServer) rcuRegistry() *clientRegistry {
	s.clientsRegistryOnce.Do(func() {
		s.clientsRegistry = newClientRegistry()
	})
	return s.clientsRegistry
}

// AddClient 通过权威集合 API 添加客户端；rcu 模式内部权威集合与公开只读投影同步，
// legacy 模式直接更新公开 Clients/索引。已存在或参数无效返回 false。
func (s *WebSocketClientServer) AddClient(client *ClientConnect) bool {
	if s == nil || client == nil {
		return false
	}
	rcuEnabled := s.clientsRegistryEnabled()
	if rcuEnabled {
		if !s.rcuRegistry().add(client) {
			return false
		}
	}
	s.mu.Lock()
	if s.RWMutex != nil {
		s.RWMutex.Lock()
	}
	found := false
	for _, cur := range s.Clients {
		if cur == client {
			found = true
			break
		}
	}
	if !found {
		s.Clients = append(s.Clients, client)
		s.rebuildClientIndexLocked()
		s.noteClientRegistrySignatureLocked()
	}
	if s.RWMutex != nil {
		s.RWMutex.Unlock()
	}
	s.mu.Unlock()
	if !rcuEnabled {
		s.claimClientOwner(client)
		return !found
	}
	// rcu 模式下内部权威集合是成员判定来源：即便公开只读投影被外部提前塞入同一客户端，
	// 只要权威集合新增成功仍返回 true（投影中已存在则不重复追加）。
	return true
}

// RemoveClient 通过权威集合 API 移除客户端并返回其先前是否存在。
func (s *WebSocketClientServer) RemoveClient(client *ClientConnect) bool {
	if s == nil || client == nil {
		return false
	}
	existed := false
	if s.clientsRegistryEnabled() {
		existed = s.rcuRegistry().remove(client)
	} else {
		if s.RWMutex != nil {
			s.RWMutex.RLock()
		}
		for _, cur := range s.Clients {
			if cur == client {
				existed = true
				break
			}
		}
		if s.RWMutex != nil {
			s.RWMutex.RUnlock()
		}
	}
	s.removeClient(client)
	return existed
}

// SnapshotClients 返回当前客户端一致性快照副本（rcu 模式读内部权威集合，legacy 清理投影后复制）。
func (s *WebSocketClientServer) SnapshotClients() []*ClientConnect {
	if s == nil {
		return nil
	}
	if s.clientsRegistryEnabled() {
		return s.rcuRegistry().snapshot()
	}
	return s.snapshotClients()
}

// ForEachClient 遍历当前客户端快照，fn 返回 false 时提前终止；nil 安全。
func (s *WebSocketClientServer) ForEachClient(fn func(*ClientConnect) bool) {
	if s == nil || fn == nil {
		return
	}
	if s.clientsRegistryEnabled() {
		s.rcuRegistry().forEach(fn)
		return
	}
	for _, client := range s.snapshotClients() {
		if !fn(client) {
			return
		}
	}
}
