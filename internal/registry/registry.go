// Package registry 提供纯 ID/token/epoch/quota 客户端注册表基础结构，
// 不依赖根包类型、不触发回调，供后续 Server 集成使用。
package registry

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"time"
)

const (
	// DefaultMaxCapacity 表示不限制容量（仅受平台计数范围限制）。
	DefaultMaxCapacity = 0

	// TokenNamespaceBit 区分自动生成 token 与调用方显式提供的低位 token。
	// 自动生成的 token 始终带有该位，因此不会与显式提供的低位 token 冲突。
	TokenNamespaceBit uint64 = 1 << 63

	// MaxID 是支持的最大客户端 ID；ID 必须为正数且不超过 MaxID。
	MaxID int64 = 1<<63 - 1

	// MaxReservations 是未决预留配额的上限，防止计数溢出。
	MaxReservations = int(^uint(0)>>1) / 2
)

var (
	// ErrInvalidCapacity 表示请求的容量为负数或超过 MaxReservations（容量 0 表示无限制）。
	ErrInvalidCapacity = errors.New("registry: invalid capacity")
	// ErrInvalidID 表示客户端 ID 不在 [1, MaxID] 范围内。
	ErrInvalidID = errors.New("registry: invalid client ID")
	// ErrDuplicateID 表示注册的 ID 已存在。
	ErrDuplicateID = errors.New("registry: duplicate client ID")
	// ErrCapacityExceeded 表示注册条目已达到容量上限。
	ErrCapacityExceeded = errors.New("registry: capacity exceeded")
	// ErrNoQuota 表示没有可用的预留配额（达到上限、容量已满或超出计数范围）。
	ErrNoQuota = errors.New("registry: no reservation quota available")
	// ErrReservationNotFound 表示预留不存在或已被消费/释放。
	ErrReservationNotFound = errors.New("registry: reservation not found")
	// ErrEntryNotFound 表示指定 ID 的客户端不存在。
	ErrEntryNotFound = errors.New("registry: entry not found")
	// ErrTokenMismatch 表示删除时的期望 token 与当前所有者不匹配。
	ErrTokenMismatch = errors.New("registry: owner token mismatch")
	// ErrTokenExhausted 表示 token 已耗尽或与现有所有者 token 冲突。
	ErrTokenExhausted = errors.New("registry: token exhausted")
	// ErrAdmissionClosed 表示准入已关闭，新的预留与注册被拒绝。
	ErrAdmissionClosed = errors.New("registry: admission closed")
	// ErrOwnerMismatch 表示删除时的期望 owner 标签与当前所有者不匹配。
	ErrOwnerMismatch = errors.New("registry: owner mismatch")
)

// Entry 是注册表中的最小客户端条目，不包含根包类型。
type Entry struct {
	// ID 客户端 ID。
	ID int64
	// Token 注册令牌。
	Token uint64
	// RegisteredAt 注册时间。
	RegisteredAt time.Time
	// Owner 是调用方提供的不透明身份标签（如会话 owner 标识），用于
	// CompareAndDelete 的 CAS 删除；0 表示未设置。
	Owner uint64
}

// State 是注册表在单个锁区间内获取的完整只读快照。
type State struct {
	// Epoch 注册表代次。
	Epoch uint64
	// AdmissionClosed 是否已关闭准入。
	AdmissionClosed bool
	// Entries 当前已注册条目快照。
	Entries []Entry
	// Pending 尚未绑定客户端的预留快照。
	Pending []Reservation
}

// Reservation 表示已预占但尚未绑定客户端的配额凭证，由 Reserve 返回。
type Reservation struct {
	// Seq 预留序号。
	Seq uint64
}

// Registry 是并发安全的纯客户端注册表，不持有回调。
//
// 必须通过 New 创建。nil *Registry 的所有方法安全且不修改状态：
// 查询类返回零值/false，修改类返回对应错误。
type Registry struct {
	// 锁域固定顺序：mu -> tokensMu -> resMu；任何路径不得反向获取。
	// mu 保护 entries/maxCapacity/epoch/closed，并作为所有写事务的最外层锁；
	// tokensMu 保护 tokens/nextToken；resMu 保护 reservations/nextResSeq。
	// 只读快路径可仅持单个内层读锁（TokenInUse/TokenSequence/Pending）。
	mu       sync.RWMutex
	tokensMu sync.RWMutex
	resMu    sync.RWMutex

	maxCapacity int
	nextToken   uint64 // 已分配的自动 token 序号（低位），受 tokensMu 保护
	nextResSeq  uint64 // 已创建的最大预留序号，受 resMu 保护
	epoch       uint64
	closed      bool

	entries      map[int64]Entry     // 受 mu 保护
	tokens       map[uint64]int64    // token -> 占用条目的 ID（受 tokensMu 保护）
	reservations map[uint64]struct{} // 以 Reservation.Seq 为键（受 resMu 保护）
}

// New 创建注册表。maxCapacity == 0 表示无限制；负数或超过
// MaxReservations 返回 ErrInvalidCapacity。
func New(maxCapacity int) (*Registry, error) {
	if err := validateCapacity(maxCapacity); err != nil {
		return nil, err
	}
	return &Registry{
		maxCapacity:  maxCapacity,
		entries:      make(map[int64]Entry),
		tokens:       make(map[uint64]int64),
		reservations: make(map[uint64]struct{}),
	}, nil
}

// validateCapacity 校验注册表容量上限合法性。
func validateCapacity(capacity int) error {
	if capacity < 0 || capacity > MaxReservations {
		return ErrInvalidCapacity
	}
	return nil
}

// validID 报告客户端 ID 是否为正数。
func validID(id int64) bool {
	return id > 0
}

// Reserve 预占一个客户端配额，返回可用于 RegisterReserved 的预留凭证。
// 成功预留后 Pending 增加、可用注册配额减少；调用方必须通过
// RegisterReserved 或 ReleaseReservation 消费/归还，避免配额泄漏。
func (r *Registry) Reserve() (Reservation, error) {
	if r == nil {
		return Reservation{}, ErrNoQuota
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resMu.Lock()
	defer r.resMu.Unlock()
	r.ensureEntriesLocked()
	r.ensureReservationsLocked()

	if r.closed {
		return Reservation{}, ErrAdmissionClosed
	}
	if r.nextResSeq >= uint64(MaxReservations)-1 {
		return Reservation{}, ErrNoQuota
	}
	if r.maxCapacity > 0 && len(r.entries)+len(r.reservations) >= r.maxCapacity {
		return Reservation{}, ErrNoQuota
	}
	r.nextResSeq++
	r.reservations[r.nextResSeq] = struct{}{}
	r.epoch++
	return Reservation{Seq: r.nextResSeq}, nil
}

// ReleaseReservation 归还尚未消费的预留；不存在或已消费的预留返回 false。
func (r *Registry) ReleaseReservation(res Reservation) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resMu.Lock()
	defer r.resMu.Unlock()
	if _, ok := r.reservations[res.Seq]; !ok {
		return false
	}
	delete(r.reservations, res.Seq)
	r.epoch++
	return true
}

// ensureTokenIndexLocked 确保 token 索引已初始化；调用方必须持 tokensMu 写锁，
// 且持 mu（读或写）锁以稳定 entries。对零值或手工构造的 Registry，
// 索引缺失时从 entries 重建，避免陈旧/缺失索引。
func (r *Registry) ensureTokenIndexLocked() {
	if r.tokens != nil {
		return
	}
	r.tokens = make(map[uint64]int64, len(r.entries))
	for id, e := range r.entries {
		r.tokens[e.Token] = id
	}
}

// ensureEntriesLocked 确保条目 map 已初始化；调用方必须持 mu 写锁。
func (r *Registry) ensureEntriesLocked() {
	if r.entries == nil {
		r.entries = make(map[int64]Entry)
	}
}

// ensureReservationsLocked 确保预留 map 已初始化；调用方必须持 resMu 写锁。
func (r *Registry) ensureReservationsLocked() {
	if r.reservations == nil {
		r.reservations = make(map[uint64]struct{})
	}
}

// nextAutoTokenLocked 生成下一个自动 token；序列耗尽时返回 0, false。
func (r *Registry) nextAutoTokenLocked() (uint64, bool) {
	if r.nextToken >= TokenNamespaceBit-1 {
		return 0, false
	}
	r.nextToken++
	return r.nextToken | TokenNamespaceBit, true
}

// tokenInUseLocked 在锁内检查 token 是否已占用；调用方必须持 mu（读或写）
// 锁与 tokensMu 写锁。
func (r *Registry) tokenInUseLocked(token uint64) bool {
	r.ensureTokenIndexLocked()
	_, ok := r.tokens[token]
	return ok
}

// Register 注册客户端。token 为 0 时自动分配带 TokenNamespaceBit 的单调 token；
// 传入非零 token 时将其作为所有者标识。ID 必须唯一且非零，且所有非零 token
// 在注册表中必须唯一，否则返回 ErrTokenExhausted。
func (r *Registry) Register(id int64, token uint64) (uint64, error) {
	return r.register(id, token, 0)
}

// RegisterOwned 与 Register 相同，同时写入不透明的 owner 身份标签，
// 供后续 CompareAndDelete 按 owner 做 CAS 删除。
func (r *Registry) RegisterOwned(id int64, token, owner uint64) (uint64, error) {
	return r.register(id, token, owner)
}

// register 校验参数并注册客户端，返回分配后的 token。
func (r *Registry) register(id int64, token, owner uint64) (uint64, error) {
	if r == nil || !validID(id) {
		return 0, ErrInvalidID
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	return r.registerLocked(id, token, owner, now)
}

// registerLocked 在锁内执行注册并维护 token 索引；调用方持 mu 与 tokensMu
// 写锁，并同步持有 mu 写锁以稳定只读 len(reservations) 的容量检查。
func (r *Registry) registerLocked(id int64, token, owner uint64, now time.Time) (uint64, error) {
	r.ensureEntriesLocked()
	r.ensureTokenIndexLocked()
	if r.closed {
		return 0, ErrAdmissionClosed
	}
	if _, exists := r.entries[id]; exists {
		return 0, ErrDuplicateID
	}
	if r.maxCapacity > 0 && len(r.entries)+len(r.reservations) >= r.maxCapacity {
		return 0, ErrCapacityExceeded
	}
	resolved := token
	if resolved == 0 {
		auto, ok := r.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	if _, inUse := r.tokens[resolved]; inUse {
		return 0, ErrTokenExhausted
	}
	r.entries[id] = Entry{ID: id, Token: resolved, RegisteredAt: now, Owner: owner}
	r.tokens[resolved] = id
	r.epoch++
	return resolved, nil
}

// RegisterReserved 使用预留凭证原子地完成注册：预留必须有效、ID 必须唯一、
// 条目数不得超过容量上限（与预留共同计算配额）。成功后预留被消费；
// 失败时预留保持不变，调用方可重试或 ReleaseReservation。
func (r *Registry) RegisterReserved(id int64, token uint64, res Reservation) (uint64, error) {
	return r.registerReserved(id, token, 0, res)
}

// RegisterReservedOwned 与 RegisterReserved 相同，同时写入不透明的 owner 标签。
func (r *Registry) RegisterReservedOwned(id int64, token, owner uint64, res Reservation) (uint64, error) {
	return r.registerReserved(id, token, owner, res)
}

// registerReserved 使用预留凭证注册客户端并消费预留。
func (r *Registry) registerReserved(id int64, token, owner uint64, res Reservation) (uint64, error) {
	if r == nil || !validID(id) {
		return 0, ErrInvalidID
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	r.resMu.Lock()
	defer r.resMu.Unlock()
	r.ensureEntriesLocked()
	r.ensureTokenIndexLocked()
	r.ensureReservationsLocked()

	if r.closed {
		return 0, ErrAdmissionClosed
	}
	if _, ok := r.reservations[res.Seq]; !ok {
		return 0, ErrReservationNotFound
	}
	if r.maxCapacity > 0 && len(r.entries)+len(r.reservations)-1 >= r.maxCapacity {
		return 0, ErrCapacityExceeded
	}
	if _, exists := r.entries[id]; exists {
		return 0, ErrDuplicateID
	}
	resolved := token
	if resolved == 0 {
		auto, ok := r.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	if _, inUse := r.tokens[resolved]; inUse {
		return 0, ErrTokenExhausted
	}
	delete(r.reservations, res.Seq)
	r.entries[id] = Entry{ID: id, Token: resolved, RegisteredAt: now, Owner: owner}
	r.tokens[resolved] = id
	r.epoch++
	return resolved, nil
}

// Remove 原子地按期望 token 删除条目。ID 不存在返回 ErrEntryNotFound，
// token 不匹配返回 ErrTokenMismatch，成功删除返回 true, nil。
// 不存在的 ID 或复位后的旧 token 不会误删新注册的同名条目（无 ABA）。
func (r *Registry) Remove(id int64, expectedToken uint64) (bool, error) {
	if r == nil || !validID(id) {
		return false, ErrInvalidID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return false, ErrEntryNotFound
	}
	if e.Token != expectedToken {
		return false, ErrTokenMismatch
	}
	r.ensureTokenIndexLocked()
	delete(r.entries, id)
	if owner, exists := r.tokens[e.Token]; exists && owner == id {
		delete(r.tokens, e.Token)
	}
	r.epoch++
	return true, nil
}

// CompareAndDelete 按 owner 身份标签原子删除条目（CAS）。
// ID 不存在返回 ErrEntryNotFound，owner 不匹配返回 ErrOwnerMismatch。
// 与 Remove 一样不受准入关闭影响，供关闭后清理既有条目。
func (r *Registry) CompareAndDelete(id int64, expectedOwner uint64) (bool, error) {
	if r == nil || !validID(id) {
		return false, ErrInvalidID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return false, ErrEntryNotFound
	}
	if e.Owner != expectedOwner {
		return false, ErrOwnerMismatch
	}
	r.ensureTokenIndexLocked()
	delete(r.entries, id)
	if owner, exists := r.tokens[e.Token]; exists && owner == id {
		delete(r.tokens, e.Token)
	}
	r.epoch++
	return true, nil
}

// CompareRemove 是 CompareAndDelete 的别名。
func (r *Registry) CompareRemove(id int64, expectedOwner uint64) (bool, error) {
	return r.CompareAndDelete(id, expectedOwner)
}

// CloseAdmission 关闭准入：后续 Reserve/Register/RegisterReserved 被拒绝并返回
// ErrAdmissionClosed，已有预留与条目保留，仍可通过 ReleaseReservation、
// RegisterReserved（重开后）或删除方法清理。仅在状态变化时返回 true 并递增 Epoch。
func (r *Registry) CloseAdmission() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.closed = true
	r.epoch++
	return true
}

// Reopen 重新打开准入；仅在状态变化时返回 true 并递增 Epoch。
func (r *Registry) Reopen() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		return false
	}
	r.closed = false
	r.epoch++
	return true
}

// AdmissionClosed 返回准入是否已关闭。
func (r *Registry) AdmissionClosed() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.closed
}

// Lookup 返回指定 ID 的条目副本；不存在或 ID 非法返回 false。
func (r *Registry) Lookup(id int64) (Entry, bool) {
	if r == nil || !validID(id) {
		return Entry{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.entries[id]
	return e, ok
}

// Len 返回当前已注册条目数量。
func (r *Registry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.entries)
}

// Pending 返回当前未消费的预留数量。
func (r *Registry) Pending() int {
	if r == nil {
		return 0
	}
	r.resMu.RLock()
	defer r.resMu.RUnlock()
	return len(r.reservations)
}

// Capacity 返回配置的容量上限；0 表示无限制。
func (r *Registry) Capacity() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.maxCapacity
}

// SetMax 动态调整容量上限。0 表示无限制，负数或过大返回 ErrInvalidCapacity。
// 调小容量不会驱逐已有条目或取消预留，仅限制后续注册与预留；若当前占用已超限，
// 则新注册/预留被拒绝直到占用下降。容量实际变化时递增 Epoch。
func (r *Registry) SetMax(maxCapacity int) error {
	if err := validateCapacity(maxCapacity); err != nil {
		return err
	}
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.maxCapacity != maxCapacity {
		r.maxCapacity = maxCapacity
		r.epoch++
	}
	return nil
}

// Epoch 返回结构版本号：每次成功预留/注册/删除/释放预留/消费预留或容量变更时递增。
func (r *Registry) Epoch() uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.epoch
}

// Snapshot 返回按 ID 升序排列的确定性条目副本；空表返回非 nil 空切片。
func (r *Registry) Snapshot() []Entry {
	if r == nil {
		return []Entry{}
	}
	r.mu.RLock()
	out := r.copyEntriesLocked()
	r.mu.RUnlock()
	sortEntries(out)
	return out
}

// copyEntriesLocked 在锁内复制条目（未排序），排序留给锁外完成以减少持锁时间。
func (r *Registry) copyEntriesLocked() []Entry {
	out := make([]Entry, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e)
	}
	return out
}

// sortEntries 按 ID 升序排序条目快照。
func sortEntries(out []Entry) {
	slices.SortFunc(out, func(a, b Entry) int { return cmp.Compare(a.ID, b.ID) })
}

// snapshotEntriesLocked 在锁内生成条目排序快照（供需要确定性顺序的锁内重建使用）。
func (r *Registry) snapshotEntriesLocked() []Entry {
	out := r.copyEntriesLocked()
	sortEntries(out)
	return out
}

// SnapshotState 在同一锁区间内返回 Epoch、准入状态、条目和未决预留的
// 确定性快照，供根包重建/诊断使用。
func (r *Registry) SnapshotState() State {
	if r == nil {
		return State{Entries: []Entry{}, Pending: []Reservation{}}
	}
	r.mu.RLock()
	r.resMu.RLock()
	epoch := r.epoch
	closed := r.closed
	entries := r.copyEntriesLocked()
	pending := make([]Reservation, 0, len(r.reservations))
	for seq := range r.reservations {
		pending = append(pending, Reservation{Seq: seq})
	}
	r.resMu.RUnlock()
	r.mu.RUnlock()
	sortEntries(entries)
	slices.SortFunc(pending, func(a, b Reservation) int { return cmp.Compare(a.Seq, b.Seq) })
	return State{
		Epoch:           epoch,
		AdmissionClosed: closed,
		Entries:         entries,
		Pending:         pending,
	}
}

// TokenInUse 报告给定非零 token 是否已被条目占用；用于受信任调用方查询
// token 唯一性与重建前校验。token 为 0 或 nil 注册表返回 false。
// 常规路径只持读锁并发查询；仅当索引尚未初始化（零值/手工构造 Registry）时
// 升级为排他锁惰性重建索引。
func (r *Registry) TokenInUse(token uint64) bool {
	if r == nil || token == 0 {
		return false
	}
	r.tokensMu.RLock()
	if r.tokens != nil {
		_, inUse := r.tokens[token]
		r.tokensMu.RUnlock()
		return inUse
	}
	r.tokensMu.RUnlock()
	r.mu.RLock()
	defer r.mu.RUnlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	return r.tokenInUseLocked(token)
}

// RotateToken 以 expectedToken 做 CAS，为指定条目重新分配 token：
// newToken 为 0 时分配新的自动 token，非零时要求不与其它条目冲突。
// 返回最终 token；不受准入关闭影响。成功后 token 变化时递增 Epoch。
func (r *Registry) RotateToken(id int64, expectedToken, newToken uint64) (uint64, error) {
	if r == nil || !validID(id) {
		return 0, ErrInvalidID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	r.ensureEntriesLocked()
	r.ensureTokenIndexLocked()
	e, ok := r.entries[id]
	if !ok {
		return 0, ErrEntryNotFound
	}
	if e.Token != expectedToken {
		return 0, ErrTokenMismatch
	}
	resolved := newToken
	if resolved == 0 {
		auto, ok := r.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	if ownerID, exists := r.tokens[resolved]; exists && ownerID != id {
		return 0, ErrTokenExhausted
	}
	if resolved == e.Token {
		return resolved, nil
	}
	e.Token = resolved
	r.entries[id] = e
	delete(r.tokens, expectedToken)
	r.tokens[resolved] = id
	r.epoch++
	return resolved, nil
}

// RebuildTokens 为所有条目原子地重新分配新的自动 token（保留 TokenNamespaceBit
// 语义与唯一性）。任一条目分配失败时不修改状态并返回 ErrTokenExhausted；
// 成功时递增一次 Epoch 并返回被重建的条目数。
func (r *Registry) RebuildTokens() (int, error) {
	if r == nil {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	return r.rebuildTokensLocked(false)
}

// RebuildTokensOrReset 先尝试 RebuildTokens 连续分配；若自动序列已接近耗尽导致
// ErrTokenExhausted，则从序列起点重置并重新分配全部条目的自动 token（溢出恢复）。
// 成功时递增一次 Epoch 并返回被重建的条目数。
func (r *Registry) RebuildTokensOrReset() (int, error) {
	if r == nil {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokensMu.Lock()
	defer r.tokensMu.Unlock()
	n, err := r.rebuildTokensLocked(false)
	if err == nil {
		return n, nil
	}
	return r.rebuildTokensLocked(true)
}

// rebuildTokensLocked 在锁内重建 token 索引并检测冲突。
func (r *Registry) rebuildTokensLocked(reset bool) (int, error) {
	if len(r.entries) == 0 {
		if r.tokens != nil {
			clear(r.tokens)
		}
		if reset && r.nextToken != 0 {
			r.nextToken = 0
			r.epoch++
		}
		return 0, nil
	}
	ordered := r.snapshotEntriesLocked()
	next := r.nextToken
	if reset {
		next = 0
	}
	tokens := make([]uint64, len(ordered))
	for i := range ordered {
		if next >= TokenNamespaceBit-1 {
			return 0, ErrTokenExhausted
		}
		next++
		tokens[i] = next | TokenNamespaceBit
	}
	index := make(map[uint64]int64, len(ordered))
	for i := range ordered {
		ordered[i].Token = tokens[i]
		r.entries[ordered[i].ID] = ordered[i]
		index[tokens[i]] = ordered[i].ID
	}
	r.tokens = index
	r.nextToken = next
	r.epoch++
	return len(ordered), nil
}

// TokenSequence 返回当前已分配的自动 token 序号（低位，只读观测/兼容投影）。
func (r *Registry) TokenSequence() uint64 {
	if r == nil {
		return 0
	}
	r.tokensMu.RLock()
	defer r.tokensMu.RUnlock()
	return r.nextToken
}
