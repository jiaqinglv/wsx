package clientstate

import (
	"sync"
	"sync/atomic"
	"time"
)

// ConnStatus 是连接生命周期状态（单向迁移：NoConn -> Connected -> Closing -> Closed）。
// 数值独立于根包公开 ClientStatus，由根包适配层显式映射；零值表示尚未连接（ConnNoConn）。
type ConnStatus int32

const (
	// ConnNoConn 表示尚未建立/未连接（也是零值）。
	ConnNoConn ConnStatus = iota
	// ConnConnected 表示已连接。
	ConnConnected
	// ConnClosing 表示正在关闭。
	ConnClosing
	// ConnClosed 表示已关闭（不可逆，且连接存在标志被清除）。
	ConnClosed
)

// IsClosed 报告状态是否为关闭中或已关闭（对应根包 isClosedStatus 语义）。
func (s ConnStatus) IsClosed() bool {
	return s == ConnClosing || s == ConnClosed
}

// ConnSnapshot 是连接/认证/心跳状态与投影的只读值快照。
// 状态/认证/名称/连接存在标志与心跳时间分属两个叶子锁，快照按顺序分别读取，
// 与根包 ClientSnapshot 的分组读取语义一致（跨字段不保证同一原子瞬间）。
type ConnSnapshot struct {
	// Name 客户端名称。
	Name string
	// Status 连接状态。
	Status ConnStatus
	// IsAuth 是否已认证。
	IsAuth bool
	// HasConn 是否持有连接。
	HasConn bool
	// HeartbeatTime 最近心跳时间。
	HeartbeatTime time.Time
	// LastSeenUnixNano 最近活跃 Unix 纳秒时间。
	LastSeenUnixNano int64
	// LastSeenMonoRel 最近活跃单调相对时间。
	LastSeenMonoRel int64
	// ConnectMonoRel 连接建立单调相对时间。
	ConnectMonoRel int64
	// AuthEpoch 认证代次。
	AuthEpoch uint64
	// RegistrationToken 注册令牌。
	RegistrationToken uint64
	// AuthDeadline 认证截止时间。
	AuthDeadline time.Time
	// HasAuthDeadline 是否设置认证截止时间。
	HasAuthDeadline bool
	// AuthDeadlineMonoRel 认证截止单调相对时间。
	AuthDeadlineMonoRel int64
	// AuthDeadlineMonoSet 认证截止单调时间是否已设置。
	AuthDeadlineMonoSet bool
}

// ConnState 是客户端连接生命周期、认证、心跳与只读投影的纯并发安全容器。
//
// 设计约束：
//   - 不持有根包 *Client/*Server/*websocket.Conn，不触发回调，不启动 goroutine。
//   - 零值可用：状态为 ConnNoConn、未认证、心跳时间为零值；nil 接收者读取返回
//     与根包 nil Client 访问器一致的安全默认值（Status/HasConn 语义见各方法注释）。
//   - 两把内部锁均为叶子锁且从不同时持有；投影计数器使用原子操作；首次使用后不得复制。
//   - 关闭不可逆：ConnClosed 后拒绝回退状态、SetConn 与 auth=true 写入。
type ConnState struct {
	mu      sync.RWMutex
	status  ConnStatus
	isAuth  bool
	name    string
	hasConn bool
	hbMu    sync.RWMutex
	hbtime  time.Time

	lastSeenUnixNano  atomic.Int64
	lastSeenMonoRel   atomic.Int64
	connectMonoRel    atomic.Int64
	authEpoch         atomic.Uint64
	registrationToken atomic.Uint64
	// authDeadline 以单个不可变快照原子发布 deadline/monoRel/monoSet，
	// 避免分步写入导致并发读者观察到错配组合。
	authDeadline atomic.Pointer[authDeadlineState]
}

// authDeadlineState 是认证截止时间与单调投影的不可变快照。
type authDeadlineState struct {
	deadline time.Time
	monoRel  int64
	monoSet  bool
}

// NewConnState 创建指定初始状态、名称与连接存在标志的连接状态容器。
func NewConnState(status ConnStatus, name string, hasConn bool) *ConnState {
	return &ConnState{status: status, name: name, hasConn: hasConn}
}

// Status 返回状态快照；nil 接收者返回 ConnClosed（与根包 nil Client GetStatus 一致）。
func (s *ConnState) Status() ConnStatus {
	if s == nil {
		return ConnClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status
}

// IsClosingOrClosed 报告当前是否处于关闭中或已关闭；nil 接收者返回 false。
func (s *ConnState) IsClosingOrClosed() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status.IsClosed()
}

// HasConn 报告当前是否持有有效连接句柄；nil 接收者返回 false。
func (s *ConnState) HasConn() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hasConn
}

// SetConn 设置连接存在标志；关闭中/已关闭时拒绝写入并返回 false，其余返回 true。
// nil 接收者返回 false。
func (s *ConnState) SetConn(present bool) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status.IsClosed() {
		return false
	}
	s.hasConn = present
	return true
}

// SetStatus 单向推进状态；非法值、回退、重复或已关闭后迁移返回 false，
// 成功迁移返回 true；迁移到 ConnClosed 时同时清除连接存在标志。
func (s *ConnState) SetStatus(next ConnStatus) bool {
	if s == nil || next < ConnNoConn || next > ConnClosed {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == ConnClosed || next < s.status || next == s.status {
		return false
	}
	s.status = next
	if next == ConnClosed {
		s.hasConn = false
	}
	return true
}

// ForceStatus 仅用于迁移期兼容投影/测试注入：直接写入状态，不校验单向迁移且不修改连接存在标志。
// 生产状态迁移必须使用 SetStatus/MarkClosing/MarkClosed。nil 接收者返回 false。
func (s *ConnState) ForceStatus(next ConnStatus) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	s.status = next
	s.mu.Unlock()
	return true
}

// MarkClosing 将状态推进到 ConnClosing（已为 Closing/Closed 时返回 false）。
func (s *ConnState) MarkClosing() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == ConnClosing || s.status == ConnClosed {
		return false
	}
	s.status = ConnClosing
	return true
}

// MarkClosed 将状态推进到 ConnClosed 并清除连接存在标志；首次关闭返回 true，
// 已关闭返回 false（同时确保连接存在标志为 false）。nil 返回 false。
func (s *ConnState) MarkClosed() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == ConnClosed {
		s.hasConn = false
		return false
	}
	s.status = ConnClosed
	s.hasConn = false
	return true
}

// Name 返回客户端展示名快照；nil 返回空串。
func (s *ConnState) Name() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.name
}

// SetName 更新客户端展示名；nil 接收者返回 false，其余返回 true。
func (s *ConnState) SetName(name string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	s.name = name
	s.mu.Unlock()
	return true
}

// IsAuth 报告是否已认证；nil 返回 false。
func (s *ConnState) IsAuth() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isAuth
}

// AuthEpoch 返回认证状态代次（每次成功 SetAuth/SetAuthAt 递增）；nil 返回 0。
func (s *ConnState) AuthEpoch() uint64 {
	if s == nil {
		return 0
	}
	return s.authEpoch.Load()
}

// SetAuth 更新认证状态并递增认证代次：auth=true 在关闭中/已关闭时被拒绝，auth=false 始终允许。
// 仅校验关闭状态，不校验认证截止时间（需要截止时间语义请用 SetAuthAt）。
func (s *ConnState) SetAuth(auth bool) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if auth && s.status.IsClosed() {
		return false
	}
	s.isAuth = auth
	s.authEpoch.Add(1)
	return true
}

// SetAuthAt 按根包 SetAuth 语义更新认证状态：auth=true 时拒绝已关闭连接或已超过
// 认证截止时间的提交；auth=false 始终允许。成功时递增认证代次并返回 true。
func (s *ConnState) SetAuthAt(auth bool, now time.Time, nowMonoRel int64, hasMono bool) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if auth && s.status.IsClosed() {
		return false
	}
	if auth && s.authDeadlineExceeded(now, nowMonoRel, hasMono) {
		return false
	}
	s.isAuth = auth
	s.authEpoch.Add(1)
	return true
}

// SetAuthDeadline 设置绝对认证截止时间并可选写入单调投影；零值时间忽略并返回 false。
// hasMono=false 时清除已有单调投影标记；deadline/monoRel/monoSet 以单次快照原子发布。
func (s *ConnState) SetAuthDeadline(deadline time.Time, monoRel int64, hasMono bool) bool {
	if s == nil || deadline.IsZero() {
		return false
	}
	st := &authDeadlineState{deadline: deadline}
	if hasMono {
		st.monoRel = monoRel
		st.monoSet = true
	}
	s.authDeadline.Store(st)
	return true
}

// EnsureAuthDeadline 首次调用时以 CAS 固定认证截止时间（后续调用返回已固定值，
// 不续期、不覆盖单调投影），与根包 ensureAuthDeadline 语义一致。
// nil 接收者或零值 deadline 返回零值时间。
func (s *ConnState) EnsureAuthDeadline(deadline time.Time, monoRel int64, hasMono bool) time.Time {
	if s == nil || deadline.IsZero() {
		return time.Time{}
	}
	for {
		cur := s.authDeadline.Load()
		if cur != nil && !cur.deadline.IsZero() {
			return cur.deadline
		}
		next := &authDeadlineState{deadline: deadline}
		if hasMono {
			next.monoRel = monoRel
			next.monoSet = true
		} else if cur != nil {
			next.monoRel = cur.monoRel
			next.monoSet = cur.monoSet
		}
		if s.authDeadline.CompareAndSwap(cur, next) {
			return deadline
		}
	}
}

// AuthDeadline 返回已设置的认证截止时间与是否存在；nil 返回零值/false。
func (s *ConnState) AuthDeadline() (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	st := s.authDeadline.Load()
	if st == nil || st.deadline.IsZero() {
		return time.Time{}, false
	}
	return st.deadline, true
}

// AuthDeadlineMonoRel 返回认证截止时间单调相对投影与是否已设置；nil 返回 0/false。
func (s *ConnState) AuthDeadlineMonoRel() (int64, bool) {
	if s == nil {
		return 0, false
	}
	st := s.authDeadline.Load()
	if st == nil || !st.monoSet {
		return 0, false
	}
	return st.monoRel, true
}

// SetAuthDeadlineMono 设置认证截止时间单调投影（hasMono=false 时不写入 set 标记）。
func (s *ConnState) SetAuthDeadlineMono(monoRel int64, hasMono bool) {
	if s == nil || !hasMono {
		return
	}
	for {
		cur := s.authDeadline.Load()
		next := &authDeadlineState{monoRel: monoRel, monoSet: true}
		if cur != nil {
			*next = *cur
			next.monoRel = monoRel
			next.monoSet = true
		}
		if s.authDeadline.CompareAndSwap(cur, next) {
			return
		}
	}
}

// authDeadlineExceeded 按根包语义判断截止是否到达：优先使用固定单调投影，
// 否则回退到绝对时间比较；未设置截止或 nil 接收者返回 false。
func (s *ConnState) authDeadlineExceeded(now time.Time, nowMonoRel int64, hasMono bool) bool {
	if s == nil {
		return false
	}
	st := s.authDeadline.Load()
	if hasMono && st != nil && st.monoSet {
		return nowMonoRel >= st.monoRel
	}
	if st == nil || st.deadline.IsZero() {
		return false
	}
	return !now.Before(st.deadline)
}

// AuthDeadlineExceeded 报告在给定当前时间/单调投影下是否已到达认证截止时间；
// nil 接收者、未设置截止或尚未到达均返回 false。
func (s *ConnState) AuthDeadlineExceeded(now time.Time, nowMonoRel int64, hasMono bool) bool {
	return s.authDeadlineExceeded(now, nowMonoRel, hasMono)
}

// UpdateLastSeen 以同一时间源更新最近活动 UnixNano 与可选单调投影（不修改心跳兼容时间）。
// nil 接收者忽略。
func (s *ConnState) UpdateLastSeen(now time.Time, monoRel int64, hasMono bool) {
	if s == nil {
		return
	}
	s.lastSeenUnixNano.Store(now.UnixNano())
	if hasMono {
		s.lastSeenMonoRel.Store(monoRel)
	}
}

// SetLastSeenUnixNano 直接设置最近活动 UnixNano 投影（用于兼容投影迁移/测试注入）。
// nil 接收者忽略。
func (s *ConnState) SetLastSeenUnixNano(unixNano int64) {
	if s == nil {
		return
	}
	s.lastSeenUnixNano.Store(unixNano)
}

// SetLastSeenMonoRel 直接设置最近活动单调相对投影；nil 接收者忽略。
func (s *ConnState) SetLastSeenMonoRel(rel int64) {
	if s == nil {
		return
	}
	s.lastSeenMonoRel.Store(rel)
}

// UpdateHeartbeat 以同一时间源更新心跳兼容时间、最近活动 UnixNano 与可选单调投影。
// nil 接收者忽略。
func (s *ConnState) UpdateHeartbeat(now time.Time, monoRel int64, hasMono bool) {
	if s == nil {
		return
	}
	s.UpdateLastSeen(now, monoRel, hasMono)
	s.hbMu.Lock()
	s.hbtime = now
	s.hbMu.Unlock()
}

// SetHeartbeatTime 仅设置心跳兼容时间（不修改最近活动投影）；nil 忽略。
func (s *ConnState) SetHeartbeatTime(now time.Time) {
	if s == nil {
		return
	}
	s.hbMu.Lock()
	s.hbtime = now
	s.hbMu.Unlock()
}

// HeartbeatTime 返回最近心跳时间快照（兼容 GetHeartbeatTime）；nil 返回零值时间。
func (s *ConnState) HeartbeatTime() time.Time {
	if s == nil {
		return time.Time{}
	}
	s.hbMu.RLock()
	defer s.hbMu.RUnlock()
	return s.hbtime
}

// LastSeenUnixNano 返回最近活动 UnixNano 投影快照；nil 返回 0。
func (s *ConnState) LastSeenUnixNano() int64 {
	if s == nil {
		return 0
	}
	return s.lastSeenUnixNano.Load()
}

// LastSeenMonoRel 返回最近活动相对固定 origin 的单调纳秒投影快照；nil 返回 0。
func (s *ConnState) LastSeenMonoRel() int64 {
	if s == nil {
		return 0
	}
	return s.lastSeenMonoRel.Load()
}

// SetConnectMonoRel 设置连接时间相对固定 origin 的单调纳秒投影；nil 忽略。
func (s *ConnState) SetConnectMonoRel(rel int64) {
	if s == nil {
		return
	}
	s.connectMonoRel.Store(rel)
}

// ConnectMonoRel 返回连接时间单调纳秒投影快照；nil 返回 0。
func (s *ConnState) ConnectMonoRel() int64 {
	if s == nil {
		return 0
	}
	return s.connectMonoRel.Load()
}

// SetRegistrationToken 设置注册表 owner 世代 token（0 表示兼容/手工客户端）；nil 忽略。
func (s *ConnState) SetRegistrationToken(token uint64) {
	if s == nil {
		return
	}
	s.registrationToken.Store(token)
}

// RegistrationToken 返回注册表 owner 世代 token 快照；nil 返回 0。
func (s *ConnState) RegistrationToken() uint64 {
	if s == nil {
		return 0
	}
	return s.registrationToken.Load()
}

// Snapshot 返回连接/认证/心跳状态与投影的只读值快照；nil 接收者返回
// Status=ConnClosed 的零值快照（与根包 nil Client Snapshot 语义一致）。
func (s *ConnState) Snapshot() ConnSnapshot {
	if s == nil {
		return ConnSnapshot{Status: ConnClosed}
	}
	var snap ConnSnapshot
	s.mu.RLock()
	snap.Name = s.name
	snap.Status = s.status
	snap.IsAuth = s.isAuth
	snap.HasConn = s.hasConn
	s.mu.RUnlock()
	s.hbMu.RLock()
	snap.HeartbeatTime = s.hbtime
	s.hbMu.RUnlock()
	snap.LastSeenUnixNano = s.lastSeenUnixNano.Load()
	snap.LastSeenMonoRel = s.lastSeenMonoRel.Load()
	snap.ConnectMonoRel = s.connectMonoRel.Load()
	snap.AuthEpoch = s.authEpoch.Load()
	snap.RegistrationToken = s.registrationToken.Load()
	if st := s.authDeadline.Load(); st != nil {
		if !st.deadline.IsZero() {
			snap.AuthDeadline = st.deadline
			snap.HasAuthDeadline = true
		}
		snap.AuthDeadlineMonoRel = st.monoRel
		snap.AuthDeadlineMonoSet = st.monoSet
		if !st.monoSet {
			snap.AuthDeadlineMonoRel = 0
		}
	}
	return snap
}
