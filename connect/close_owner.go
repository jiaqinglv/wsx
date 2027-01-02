package connect

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx"
)

const (
	// CloseOwnerIndexLegacyGID 保持既有 closingGID 分片索引（默认）。
	CloseOwnerIndexLegacyGID = "legacy_gid"
	// CloseOwnerIndexOwnerToken 启用活动关闭 owner token/epoch 索引（opt-in）：
	// 每次关闭登记唯一 epoch token，查询按 goroutine 标识 + token 校验并清理陈旧候选。
	CloseOwnerIndexOwnerToken = "owner_token"
)

var closeOwnerTokenSeq atomic.Uint64

// validateCloseOwnerIndexMode 校验关闭 owner 索引模式；空值与 legacy_gid 等价。
func validateCloseOwnerIndexMode(mode string) error {
	switch mode {
	case "", CloseOwnerIndexLegacyGID, CloseOwnerIndexOwnerToken:
		return nil
	default:
		return configError(ws.ErrorCodeInvalidArgument, fmt.Sprintf("close_owner_index_mode must be \"\", %q or %q, got %q", CloseOwnerIndexLegacyGID, CloseOwnerIndexOwnerToken, mode))
	}
}

// closeOwnerIndexEnabled 返回当前 Server 是否启用 owner token/epoch 索引。
func (s *WebSocketClientServer) closeOwnerIndexEnabled() bool {
	return s != nil && s.CloseOwnerIndexMode == CloseOwnerIndexOwnerToken
}

// closeOwnerEntry 记录某客户端当前活动关闭登记的 GID 与唯一 epoch token。
type closeOwnerEntry struct {
	gid   uint64
	token uint64
}

// closeOwnerTokenIndex 是 Server 内的活动关闭 owner token/epoch 映射：
// byGID 加速按 goroutine 查询，byClient 保证同步/清理时 O(1) 摘除旧条目。
type closeOwnerTokenIndex struct {
	mu       sync.Mutex
	byGID    map[uint64]map[*ClientConnect]uint64
	byClient map[*ClientConnect]closeOwnerEntry
}

func newCloseOwnerTokenIndex() *closeOwnerTokenIndex {
	return &closeOwnerTokenIndex{
		byGID:    make(map[uint64]map[*ClientConnect]uint64),
		byClient: make(map[*ClientConnect]closeOwnerEntry),
	}
}

func (s *WebSocketClientServer) ownerTokenIndex() *closeOwnerTokenIndex {
	s.closeOwnerIndexOnce.Do(func() {
		s.closeOwnerIndex = newCloseOwnerTokenIndex()
	})
	return s.closeOwnerIndex
}

// removeClientLocked 从索引摘除客户端旧条目并清理空 GID 集合。
func (idx *closeOwnerTokenIndex) removeClientLocked(client *ClientConnect) {
	entry, ok := idx.byClient[client]
	if !ok {
		return
	}
	delete(idx.byClient, client)
	if set := idx.byGID[entry.gid]; set != nil {
		delete(set, client)
		if len(set) == 0 {
			delete(idx.byGID, entry.gid)
		}
	}
}

// sync 以客户端当前 owner/gid/token 刷新索引：先摘除旧条目，仅当归属匹配且 token 非零时登记。
func (idx *closeOwnerTokenIndex) sync(s *WebSocketClientServer, client *ClientConnect) {
	if idx == nil || client == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.removeClientLocked(client)
	if s == nil || client.ownerServer.Load() != s {
		return
	}
	gid := client.closingGID.Load()
	token := client.closeOwnerToken.Load()
	if gid == 0 || token == 0 {
		return
	}
	set := idx.byGID[gid]
	if set == nil {
		set = make(map[*ClientConnect]uint64)
		idx.byGID[gid] = set
	}
	set[client] = token
	idx.byClient[client] = closeOwnerEntry{gid: gid, token: token}
}

// removeClient 摘除客户端活动关闭条目（不依赖 owner 归属）。
func (idx *closeOwnerTokenIndex) removeClient(client *ClientConnect) {
	if idx == nil || client == nil {
		return
	}
	idx.mu.Lock()
	idx.removeClientLocked(client)
	idx.mu.Unlock()
}

// removeCandidate 仅当当前登记与候选 (gid, token) 完全一致时摘除，避免误删并发新 epoch。
func (idx *closeOwnerTokenIndex) removeCandidate(client *ClientConnect, gid, token uint64) {
	if idx == nil || client == nil {
		return
	}
	idx.mu.Lock()
	entry, ok := idx.byClient[client]
	if ok && entry.gid == gid && entry.token == token {
		idx.removeClientLocked(client)
	}
	idx.mu.Unlock()
}

// candidates 复制当前 gid 下的候选快照，查询校验在索引锁外执行。
func (idx *closeOwnerTokenIndex) candidates(gid uint64) map[*ClientConnect]uint64 {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	set := idx.byGID[gid]
	if len(set) == 0 {
		return nil
	}
	out := make(map[*ClientConnect]uint64, len(set))
	for client, token := range set {
		out[client] = token
	}
	return out
}

// hasClientClosingByOwnerTokenLocked 在 owner_token 模式下查询当前 goroutine 是否正在关闭
// 已跟踪客户端：校验 token/epoch 一致与注册表成员身份，清理陈旧候选并回退扫描公开 Clients。
func (s *WebSocketClientServer) hasClientClosingByOwnerTokenLocked(gid uint64) bool {
	idx := s.ownerTokenIndex()
	found := false
	for client, token := range idx.candidates(gid) {
		if client != nil && client.closingGID.Load() == gid && client.closeOwnerToken.Load() == token {
			if s.clientInRegistryLocked(client) {
				s.claimClientOwner(client)
				found = true
				continue
			}
			idx.removeCandidate(client, gid, token)
			if client.ownerServer.Load() == s {
				client.ownerServer.CompareAndSwap(s, nil)
			}
			continue
		}
		idx.removeCandidate(client, gid, token)
	}
	if found {
		return true
	}
	for _, client := range s.Clients {
		if client == nil || client.closingGID.Load() != gid || client.closeOwnerToken.Load() == 0 {
			continue
		}
		s.claimClientOwner(client)
		idx.sync(s, client)
		return true
	}
	return false
}
