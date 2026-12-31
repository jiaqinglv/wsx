package connect

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// ErrStopFromClientCloseCallback 表示在外部 ClientConnect.Close 触发的用户关闭回调内
// 重入调用 WebSocketClientServer.Stop，已直接返回避免等待自身 closeDone 死锁。
var ErrStopFromClientCloseCallback = errors.New("client server stop called from client close callback")

const (
	defaultClientCloseTimeout     = 10 * time.Second
	defaultClientCloseConcurrency = 16
)

// WebSocketClientServer Websocket客户端服务器。
type WebSocketClientServer struct {
	EndpointPath string           // 注册到注册中心的终端地址
	Clients      []*ClientConnect // 客户端
	RWMutex      *sync.RWMutex    // 读写锁
	// Task 已废弃兼容字段：当前实现不使用任务池，调用方负责 Release。
	Task   *pool.Pool   // 任务池
	Logger *slog.Logger // 可选日志器；nil 使用 slog.Default()
	// CloseTimeout 单客户端关闭等待上限，<=0 使用默认 10s；超时后保留客户端供后续 Stop 重试收敛。
	CloseTimeout time.Duration
	// CloseConcurrency Stop 关闭客户端的最大并发数，<=0 使用默认 16。
	CloseConcurrency int

	mu             sync.Mutex                  // 生命周期与初始化锁，锁顺序：mu -> RWMutex
	stopped        bool                        // Stop 是否已完成（无在途客户端）
	stopping       bool                        // 是否有 Stop 正在执行
	shutdown       bool                        // 是否处于未完成的停止流程（超时后保留以便重试）
	stopDone       chan struct{}               // 当前停止流程完成通知
	stopErr        error                       // 最终停止聚合错误（仅成功后固化）
	stopErrs       error                       // 跨重试累计的单客户端关闭错误
	pendingClients []*ClientConnect            // 已超时但尚未完成关闭的客户端（等待收集聚合错误）
	ctx            context.Context             // 启动上下文
	clientIdx      map[*ClientConnect]int      // Clients 指针索引（受 mu/RWMutex 保护，惰性重建兼容公开字段被直接修改）
	pendingSet     map[*ClientConnect]struct{} // pendingClients 集合索引（受 mu 保护，去重 O(1)）
	pendingSetLen  int                         // 构建 pendingSet 时的 pendingClients 长度（惰性校验/重建）
	// closeWorkerMu 保护 closeWorkers 与关闭 GID 索引。
	closeWorkerMu      sync.Mutex
	closeWorkers       map[uint64]struct{}                    // 正在执行 Stop 客户端关闭回调的 goroutine ID 集合（防回调内 Stop 自等待）
	closingGIDMu       sync.Mutex                             // 保护 closingGIDIndex/closingGIDByClient（独立于 mu，避免客户端关闭路径反向取锁）
	closingGIDIndex    map[uint64]map[*ClientConnect]struct{} // GID -> 正在执行关闭清理的客户端集合
	closingGIDByClient map[*ClientConnect]uint64              // 客户端 -> 已登记 GID（增量更新与清理 O(1)）
	registryLen        int                                    // 最近一次索引构建/更新时 Clients 的长度（检测公开字段直接修改）
	registryCap        int                                    // 最近一次索引构建/更新时 Clients 的容量
	registryFirst      *ClientConnect                         // 最近一次索引更新时 Clients 首元素
	registryLast       *ClientConnect                         // 最近一次索引更新时 Clients 尾元素
}

// closeTimeoutOrDefault 返回生效的关闭等待超时。
func (s *WebSocketClientServer) closeTimeoutOrDefault() time.Duration {
	if s != nil && s.CloseTimeout > 0 {
		return s.CloseTimeout
	}
	return defaultClientCloseTimeout
}

// logger 返回服务端日志器；nil 时回退 slog.Default()。
func (s *WebSocketClientServer) logger() *slog.Logger {
	if s != nil && s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

// Kind 通信协议。
func (s *WebSocketClientServer) Kind() ws.Kind {
	return ws.KindWebsocket
}

// Start 开始服务 ctx 上下文。
// 停止流程执行中或 Stop 超时仍有未关闭客户端时拒绝启动；Start 可显式重启已完成 Stop 的服务。
func (s *WebSocketClientServer) Start(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.shutdown {
		return ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeState, "client server is stopping", ws.ErrServerClosed)
	}
	s.ctx = ctx
	s.stopped = false
	s.stopErr = nil
	s.stopErrs = nil
	s.pendingClients = nil
	s.pendingSet = nil
	s.pendingSetLen = 0
	return nil
}

// closeClientWithContext 在 ctx 约束内关闭单个客户端。
func closeClientWithContext(ctx context.Context, client *ClientConnect) error {
	return closeClientWithContextLogger(ctx, client, client.logger())
}

// closeClientWithContextLogger 使用显式 logger 关闭客户端。
func closeClientWithContextLogger(ctx context.Context, client *ClientConnect, logger *slog.Logger) error {
	return closeClientWithContextInternal(ctx, client, logger, nil, defaultClientCloseTimeout)
}

// closeClientWithContextInternal 在 ctx 与超时约束内关闭客户端；owner 负责启动唯一关闭协程，
// 后续调用只等待同一 closeDone，不会重复启动关闭协程。返回关闭完成后的聚合错误或等待错误。
func closeClientWithContextInternal(
	ctx context.Context,
	client *ClientConnect,
	logger *slog.Logger,
	ownerRun func(run func()),
	timeout time.Duration,
) error {
	if client == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if logger == nil {
		logger = slog.Default()
	}
	owner, st := client.beginCloseContext(ctx)
	if owner {
		run := func() {
			_ = client.runCloseContext(ctx, st)
		}
		if ownerRun != nil {
			go ownerRun(run)
		} else {
			go run()
		}
	}
	if err := waitCloseDone(ctx, client.closeDoneChan(), timeout); err != nil {
		// 若关闭已在超时/取消同时完成，以关闭结果为准而非覆盖为等待错误。
		if !client.closeComplete() {
			return err
		}
	}
	if err := client.closeResult(); err != nil {
		safeLogError(logger, "close client failed", "error", err)
		return err
	}
	return nil
}

// Stop 停止服务 ctx 上下文。
// 在客户端真正关闭并退出监听前保留 Clients 快照；ctx 超时或单客户端关闭超时返回等待错误且
// 后续 Stop 可继续关闭剩余客户端；跨重试累计单客户端关闭错误并在收敛后聚合返回。
func (s *WebSocketClientServer) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if err := s.collectPendingLocked(); err != nil {
			s.stopErrs = errors.Join(s.stopErrs, err)
		}
		gid := currentGoroutineID()
		if s.stopping && gid != 0 && s.isCloseWorker(gid) {
			s.mu.Unlock()
			return nil
		}
		// 在等待 stopDone 之前检测当前 goroutine 是否正处于某个客户端的 OnClose 回调中：
		// Stop#1 可能正在等待该客户端 closeDone（依赖 OnClose 返回），重入等待会自锁至超时。
		if gid != 0 && s.hasClientClosingByGIDLocked(gid) {
			s.mu.Unlock()
			return ErrStopFromClientCloseCallback
		}
		if s.stopping {
			waitCh := s.stopDone
			s.mu.Unlock()
			if waitCh == nil {
				return nil
			}
			select {
			case <-waitCh:
				// 重新检查状态：若前一次 Stop 超时，则继续关闭剩余客户端。
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if s.stopped && !s.shutdown {
			err := s.stopErr
			s.mu.Unlock()
			return err
		}
		s.stopping = true
		s.shutdown = true
		stopDone := make(chan struct{})
		s.stopDone = stopDone
		s.mu.Unlock()

		completedErrs, attemptErr := s.closeTrackedClients(ctx)

		s.mu.Lock()
		if err := s.collectPendingLocked(); err != nil {
			completedErrs = append(completedErrs, err)
		}
		s.recordPendingLocked()
		for _, cerr := range completedErrs {
			if cerr != nil {
				s.stopErrs = errors.Join(s.stopErrs, cerr)
			}
		}
		remaining := s.hasClientsLocked()
		if !remaining {
			// remaining==false 时以关闭成功为准，不被 ctx/等待超时覆盖成功状态。
			s.stopped = true
			s.shutdown = false
			s.stopping = false
			s.stopErr = s.stopErrs
			if s.stopDone == stopDone {
				s.stopDone = nil
				close(stopDone)
			}
			err := s.stopErr
			s.mu.Unlock()
			return err
		}
		s.stopping = false
		s.stopErr = nil
		if s.stopDone == stopDone {
			s.stopDone = nil
			close(stopDone)
		}
		err := errors.Join(s.stopErrs, attemptErr)
		s.mu.Unlock()
		return err
	}
}

// isCloseWorker 返回指定 goroutine 是否正在执行 Stop 启动的客户端关闭流程。
func (s *WebSocketClientServer) isCloseWorker(gid uint64) bool {
	if gid == 0 {
		return false
	}
	s.closeWorkerMu.Lock()
	defer s.closeWorkerMu.Unlock()
	_, ok := s.closeWorkers[gid]
	return ok
}

// markCloseWorker 登记当前关闭 worker goroutine，返回其 goroutine ID。
func (s *WebSocketClientServer) markCloseWorker() uint64 {
	gid := currentGoroutineID()
	s.closeWorkerMu.Lock()
	if s.closeWorkers == nil {
		s.closeWorkers = make(map[uint64]struct{})
	}
	s.closeWorkers[gid] = struct{}{}
	s.closeWorkerMu.Unlock()
	return gid
}

// unmarkCloseWorker 注销关闭 worker goroutine。
func (s *WebSocketClientServer) unmarkCloseWorker(gid uint64) {
	s.closeWorkerMu.Lock()
	delete(s.closeWorkers, gid)
	s.closeWorkerMu.Unlock()
}

// storeClosingGID 更新关闭 GID 并同步所属客户端服务器的 GID 索引。
func (c *ClientConnect) storeClosingGID(gid uint64) {
	c.closingGID.Store(gid)
	if srv := c.ownerServer.Load(); srv != nil {
		srv.syncClientClosingGID(c)
	}
}

// clearClosingGID 在 GID 仍匹配时清除关闭 GID 并同步服务器 GID 索引，避免 GID 复用残留。
func (c *ClientConnect) clearClosingGID(gid uint64) {
	if c.closingGID.CompareAndSwap(gid, 0) {
		if srv := c.ownerServer.Load(); srv != nil {
			srv.syncClientClosingGID(c)
		}
	}
}

// claimClientOwner 在客户端尚未归属其他 Server 时绑定 owner 为当前 Server。
// 同一客户端被手工加入多个 Server 时保留既有归属，不抢占其他 Server 的索引记录。
func (s *WebSocketClientServer) claimClientOwner(client *ClientConnect) bool {
	if s == nil || client == nil {
		return false
	}
	if client.ownerServer.Load() == s {
		return true
	}
	return client.ownerServer.CompareAndSwap(nil, s)
}

// indexClosingGIDLocked 将客户端以 gid 登记到本 Server 的 GID 索引；调用方需持有 closingGIDMu。
func (s *WebSocketClientServer) indexClosingGIDLocked(client *ClientConnect, gid uint64) {
	if client == nil || gid == 0 {
		return
	}
	if s.closingGIDIndex == nil {
		s.closingGIDIndex = make(map[uint64]map[*ClientConnect]struct{})
	}
	set := s.closingGIDIndex[gid]
	if set == nil {
		set = make(map[*ClientConnect]struct{})
		s.closingGIDIndex[gid] = set
	}
	set[client] = struct{}{}
	if s.closingGIDByClient == nil {
		s.closingGIDByClient = make(map[*ClientConnect]uint64)
	}
	s.closingGIDByClient[client] = gid
}

// syncClientClosingGID 以客户端当前 closingGID 为准增量刷新服务器 GID 索引。
func (s *WebSocketClientServer) syncClientClosingGID(client *ClientConnect) {
	if s == nil || client == nil {
		return
	}
	s.closingGIDMu.Lock()
	defer s.closingGIDMu.Unlock()
	// 客户端可能已被移除/解绑：确保从索引删除且不再回加。
	s.removeClosingGIDIndexLocked(client)
	if client.ownerServer.Load() != s {
		return
	}
	gid := client.closingGID.Load()
	if gid == 0 {
		return
	}
	s.indexClosingGIDLocked(client, gid)
}

// removeClosingGIDIndexLocked 从 GID 索引移除客户端；调用方需持有 closingGIDMu。
func (s *WebSocketClientServer) removeClosingGIDIndexLocked(client *ClientConnect) {
	gid, ok := s.closingGIDByClient[client]
	if !ok {
		return
	}
	delete(s.closingGIDByClient, client)
	set := s.closingGIDIndex[gid]
	delete(set, client)
	if len(set) == 0 {
		delete(s.closingGIDIndex, gid)
	}
}

// rebuildClosingGIDIndexLocked 依据当前 Clients 重建 GID 索引；调用方需持有 closingGIDMu。
// 同时校正空归属客户端的 owner（不抢占其他 Server 归属），保证后续增量更新命中本 Server。
func (s *WebSocketClientServer) rebuildClosingGIDIndexLocked() {
	idx := make(map[uint64]map[*ClientConnect]struct{})
	byClient := make(map[*ClientConnect]uint64)
	for _, client := range s.Clients {
		if client == nil {
			continue
		}
		gid := client.closingGID.Load()
		if gid == 0 {
			continue
		}
		s.claimClientOwner(client)
		set := idx[gid]
		if set == nil {
			set = make(map[*ClientConnect]struct{})
			idx[gid] = set
		}
		set[client] = struct{}{}
		byClient[client] = gid
	}
	if len(idx) == 0 {
		s.closingGIDIndex = nil
		s.closingGIDByClient = nil
		return
	}
	s.closingGIDIndex = idx
	s.closingGIDByClient = byClient
}

// noteClientRegistrySignatureLocked 记录当前 Clients 切片签名用于检测外部直接修改。
func (s *WebSocketClientServer) noteClientRegistrySignatureLocked() {
	n := len(s.Clients)
	s.registryLen = n
	s.registryCap = cap(s.Clients)
	if n == 0 {
		s.registryFirst = nil
		s.registryLast = nil
		return
	}
	s.registryFirst = s.Clients[0]
	s.registryLast = s.Clients[n-1]
}

// clientRegistryChangedLocked 返回公开 Clients 字段是否相对上次索引更新发生变化；
// 仅在公开切片被外部直接替换/增删（长度、容量或首尾指针变化）时触发惰性重建。
func (s *WebSocketClientServer) clientRegistryChangedLocked() bool {
	n := len(s.Clients)
	if n != s.registryLen || cap(s.Clients) != s.registryCap {
		return true
	}
	if n == 0 {
		return s.registryFirst != nil || s.registryLast != nil
	}
	return s.Clients[0] != s.registryFirst || s.Clients[n-1] != s.registryLast
}

// clientInRegistryLocked 返回客户端是否仍在当前公开 Clients 列表中；调用方需持有 RWMutex 读锁或写锁。
func (s *WebSocketClientServer) clientInRegistryLocked(client *ClientConnect) bool {
	if client == nil {
		return false
	}
	for _, cur := range s.Clients {
		if cur == client {
			return true
		}
	}
	return false
}

// dropClosingGIDCandidateLocked 从指定 gid 索引移除失效候选，避免陈旧/错配条目残留。
// 调用方需持有 closingGIDMu。
func (s *WebSocketClientServer) dropClosingGIDCandidateLocked(client *ClientConnect, gid uint64) {
	if client == nil {
		return
	}
	if indexed, ok := s.closingGIDByClient[client]; ok && indexed == gid {
		s.removeClosingGIDIndexLocked(client)
		return
	}
	if set := s.closingGIDIndex[gid]; set != nil {
		delete(set, client)
		if len(set) == 0 {
			delete(s.closingGIDIndex, gid)
		}
	}
}

// hasClientClosingByGIDLocked 返回当前 goroutine 是否正在执行某个已跟踪客户端的关闭回调。
// 调用方需持有 s.mu；索引作为加速结构，命中时校验候选仍属于当前 Clients 且 GID 一致，
// 未命中/签名变化/owner 缺失（公开 Clients 被直接修改）时回退扫描当前 Clients 保持旧语义。
func (s *WebSocketClientServer) hasClientClosingByGIDLocked(gid uint64) bool {
	if s == nil || gid == 0 {
		return false
	}
	if s.RWMutex != nil {
		s.RWMutex.RLock()
		defer s.RWMutex.RUnlock()
	}
	s.closingGIDMu.Lock()
	defer s.closingGIDMu.Unlock()
	if s.clientRegistryChangedLocked() {
		s.rebuildClientIndexLocked()
		s.rebuildClosingGIDIndexLocked()
		s.noteClientRegistrySignatureLocked()
	}
	for client := range s.closingGIDIndex[gid] {
		if client != nil && client.closingGID.Load() == gid && s.clientInRegistryLocked(client) {
			// 命中有效成员：校正空 owner（不抢占其他 Server），后续增量更新可继续生效。
			s.claimClientOwner(client)
			return true
		}
		if client != nil && client.closingGID.Load() == gid {
			// 外部已从 Clients 移除但 owner 仍指向本 Server：清理索引与归属，避免假阳性。
			s.dropClosingGIDCandidateLocked(client, gid)
			if client.ownerServer.Load() == s {
				client.ownerServer.CompareAndSwap(s, nil)
			}
			continue
		}
		s.dropClosingGIDCandidateLocked(client, gid)
	}
	// 索引未命中或候选全部失效：回退扫描当前 Clients 保证兼容语义。
	for _, client := range s.Clients {
		if client == nil || client.closingGID.Load() != gid {
			continue
		}
		s.claimClientOwner(client)
		s.indexClosingGIDLocked(client, gid)
		return true
	}
	return false
}

// ensurePendingSetLocked 返回与 pendingClients 长度一致的集合索引；必要时按切片重建。
// 调用方需持有 s.mu。
func (s *WebSocketClientServer) ensurePendingSetLocked() map[*ClientConnect]struct{} {
	if s.pendingSet != nil && s.pendingSetLen == len(s.pendingClients) {
		return s.pendingSet
	}
	n := len(s.pendingClients)
	if n == 0 {
		s.pendingSet = nil
		s.pendingSetLen = 0
		return nil
	}
	set := make(map[*ClientConnect]struct{}, n)
	for _, pending := range s.pendingClients {
		if pending != nil {
			set[pending] = struct{}{}
		}
	}
	s.pendingSet = set
	s.pendingSetLen = n
	return set
}

// recordPendingLocked 记录尚未完成关闭的已跟踪客户端，供后续重试收集其关闭错误。
// 调用方需持有 s.mu。
func (s *WebSocketClientServer) recordPendingLocked() {
	if s.RWMutex != nil {
		s.RWMutex.RLock()
		defer s.RWMutex.RUnlock()
	}
	set := s.ensurePendingSetLocked()
	for _, client := range s.Clients {
		if client == nil || client.closeComplete() {
			continue
		}
		if _, found := set[client]; found {
			continue
		}
		s.pendingClients = append(s.pendingClients, client)
		if set == nil {
			set = make(map[*ClientConnect]struct{})
			s.pendingSet = set
		}
		set[client] = struct{}{}
		s.pendingSetLen = len(s.pendingClients)
	}
}

// collectPendingLocked 收集已完成的 pending 客户端关闭错误并移出 pending 列表。
// 调用方需持有 s.mu。
func (s *WebSocketClientServer) collectPendingLocked() error {
	if len(s.pendingClients) == 0 {
		return nil
	}
	var errs error
	kept := s.pendingClients[:0]
	for _, client := range s.pendingClients {
		if client == nil {
			continue
		}
		if !client.closeComplete() {
			kept = append(kept, client)
			continue
		}
		if err := client.closeResult(); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	for i := len(kept); i < len(s.pendingClients); i++ {
		s.pendingClients[i] = nil
	}
	if len(kept) == 0 {
		s.pendingClients = nil
		s.pendingSet = nil
		s.pendingSetLen = 0
		return errs
	}
	s.pendingClients = kept
	set := make(map[*ClientConnect]struct{}, len(kept))
	for _, client := range kept {
		set[client] = struct{}{}
	}
	s.pendingSet = set
	s.pendingSetLen = len(kept)
	return errs
}

// hasClientsLocked 在持有 s.mu 时检查是否仍有非 nil 客户端；内部按锁顺序获取 RWMutex。
func (s *WebSocketClientServer) hasClientsLocked() bool {
	rw := s.RWMutex
	if rw != nil {
		rw.RLock()
		defer rw.RUnlock()
	}
	for _, client := range s.Clients {
		if client != nil {
			return true
		}
	}
	return false
}

// closeTrackedClients 关闭并等待当前跟踪的客户端，期间保留未完成的客户端快照。
// 每批客户端按 CloseConcurrency 有界并发关闭，等待所有批内工作协程退出后返回，
// 避免遗留工作协程；未完成关闭的客户端保留在 Clients 中供后续 Stop 重试。
func (s *WebSocketClientServer) closeTrackedClients(ctx context.Context) ([]error, error) {
	var completedErrs []error
	for {
		if err := ctx.Err(); err != nil {
			return completedErrs, err
		}
		clients := s.snapshotClients()
		if len(clients) == 0 {
			return completedErrs, nil
		}
		errs, waitErr := s.closeClientBatch(ctx, clients)
		completedErrs = append(completedErrs, errs...)
		if waitErr != nil {
			return completedErrs, waitErr
		}
	}
}

// trackedCloseOutcome 汇总批量关闭的等待错误与客户端错误。
type trackedCloseOutcome struct {
	waitErr error
	errs    []error
}

// clientCloseConcurrency 返回 Stop 关闭客户端的最大并发数。
func (s *WebSocketClientServer) clientCloseConcurrency() int {
	if s.CloseConcurrency > 0 {
		return s.CloseConcurrency
	}
	return defaultClientCloseConcurrency
}

// closeClientBatch 以有界并发关闭一批客户端，按输入顺序聚合等待错误与关闭错误。
// feeder 与 worker 均响应 ctx 取消并保证退出：worker 提前退出时 feeder 不会阻塞在 jobs 发送上，
// 每个客户端的关闭 panic 被隔离并计入对应 outcome.waitErr，不影响其他 worker/feeder。
func (s *WebSocketClientServer) closeClientBatch(ctx context.Context, clients []*ClientConnect) ([]error, error) {
	if len(clients) == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	outcomes := make([]trackedCloseOutcome, len(clients))
	workers := s.clientCloseConcurrency()
	if workers > len(clients) {
		workers = len(clients)
	}
	jobs := make(chan int)
	ctxDone := safeContextDone(ctx)
	workersDone := make(chan struct{})
	var wg sync.WaitGroup
	var active = int32(workers)
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			defer func() {
				if atomic.AddInt32(&active, -1) == 0 {
					close(workersDone)
				}
			}()
			for {
				if safeContextErr(ctx) != nil {
					return
				}
				i, ok := <-jobs
				if !ok {
					return
				}
				outcomes[i] = s.closeOneTrackedClientIsolated(ctx, clients[i])
			}
		}()
	}
feed:
	for i := range clients {
		select {
		case jobs <- i:
			continue
		case <-ctxDone:
		case <-workersDone:
		}
		break feed
	}
	close(jobs)
	wg.Wait()

	var waitErr error
	var errs []error
	for _, outcome := range outcomes {
		errs = append(errs, outcome.errs...)
		if outcome.waitErr != nil {
			waitErr = errors.Join(waitErr, outcome.waitErr)
		}
	}
	return errs, waitErr
}

// closeOneTrackedClientIsolated 隔离单个客户端关闭流程中的 panic，将其转换为 waitErr，
// 保证 worker 可继续处理后续客户端且不丢失错误。
func (s *WebSocketClientServer) closeOneTrackedClientIsolated(ctx context.Context, client *ClientConnect) (outcome trackedCloseOutcome) {
	defer func() {
		if r := recover(); r != nil {
			perr := panicToError(r)
			safeLogPanic(s.logger(), "WebSocketClientServer.closeClientBatch", r, debug.Stack())
			outcome.waitErr = errors.Join(outcome.waitErr, perr)
		}
	}()
	return s.closeOneTrackedClient(ctx, client)
}

// closeOneTrackedClient 关闭单个客户端、等待监听协程退出并移除跟踪项。
func (s *WebSocketClientServer) closeOneTrackedClient(ctx context.Context, client *ClientConnect) trackedCloseOutcome {
	var outcome trackedCloseOutcome
	cerr := s.closeClientWithContext(ctx, client)
	if cerr != nil {
		if !client.closeComplete() {
			outcome.waitErr = cerr
			return outcome
		}
		if actual := client.closeResult(); actual != nil {
			outcome.errs = append(outcome.errs, actual)
			safeLogError(s.logger(), "close client failed", "error", actual)
		}
	}
	if err := client.waitContext(ctx); err != nil {
		outcome.waitErr = err
		return outcome
	}
	s.removeClient(client)
	return outcome
}

// closeClientWithContext 在服务端上下文内关闭单个客户端。
func (s *WebSocketClientServer) closeClientWithContext(ctx context.Context, client *ClientConnect) error {
	return closeClientWithContextInternal(ctx, client, s.logger(), func(run func()) {
		gid := s.markCloseWorker()
		defer s.unmarkCloseWorker(gid)
		run()
	}, s.closeTimeoutOrDefault())
}

// closeComplete 返回关闭完成通道是否已关闭（或客户端已处于终态且无通道）。
func (c *ClientConnect) closeComplete() bool {
	if c == nil {
		return true
	}
	done := c.closeDoneChan()
	if done != nil {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
	if c.rwMutex != nil {
		c.rwMutex.RLock()
		status := c.status
		c.rwMutex.RUnlock()
		return status == ws.CLOSED
	}
	return true
}

// snapshotClients 返回当前客户端快照，并清理 nil 占位项。
func (s *WebSocketClientServer) snapshotClients() []*ClientConnect {
	s.mu.Lock()
	defer s.mu.Unlock()
	rw := s.RWMutex
	if rw != nil {
		rw.Lock()
		defer rw.Unlock()
	}
	registryChanged := s.clientRegistryChangedLocked()
	if registryChanged {
		s.rebuildClientIndexLocked()
		s.closingGIDMu.Lock()
		s.rebuildClosingGIDIndexLocked()
		s.closingGIDMu.Unlock()
	}
	if len(s.Clients) == 0 {
		s.noteClientRegistrySignatureLocked()
		return nil
	}
	kept := s.Clients[:0]
	hadNil := false
	for _, client := range s.Clients {
		if client != nil {
			kept = append(kept, client)
		} else {
			hadNil = true
		}
	}
	for i := len(kept); i < len(s.Clients); i++ {
		s.Clients[i] = nil
	}
	if len(kept) == 0 {
		s.Clients = nil
		s.clientIdx = nil
		s.noteClientRegistrySignatureLocked()
		return nil
	}
	s.Clients = kept
	if hadNil {
		s.rebuildClientIndexLocked()
	}
	s.noteClientRegistrySignatureLocked()
	clients := make([]*ClientConnect, len(kept))
	copy(clients, kept)
	return clients
}

// rebuildClientIndexLocked 依据当前 Clients 重建指针索引；调用方需持有 s.mu。
func (s *WebSocketClientServer) rebuildClientIndexLocked() {
	if len(s.Clients) == 0 {
		s.clientIdx = nil
		return
	}
	idx := make(map[*ClientConnect]int, len(s.Clients))
	for i, client := range s.Clients {
		if client != nil {
			idx[client] = i
		}
	}
	s.clientIdx = idx
}

// Endpoint 用于实现注册到注册中心的终端地址，如果不实现这个方法则不会注册到注册中心。
func (s *WebSocketClientServer) Endpoint() (*url.URL, error) {
	if s == nil {
		return nil, errors.New("client server is nil")
	}
	return url.Parse(s.EndpointPath)
}

// removeClient 按指针从客户端列表移除客户端；优先使用内部索引 O(1) 定位，
// 若公开 Clients 被外部直接修改导致索引失效则按需重建以保持兼容。
func (s *WebSocketClientServer) removeClient(client *ClientConnect) {
	if s == nil || client == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rw := s.RWMutex
	if rw != nil {
		rw.Lock()
		defer rw.Unlock()
	}
	// 仅解绑归属于本 Server 的 owner，避免同一客户端被多个 Server 共享时破坏其他 Server 索引；
	// 并清理本 Server 的 GID 索引，后续即使重建索引也不会回加已移除客户端。
	if client.ownerServer.Load() == s {
		client.ownerServer.CompareAndSwap(s, nil)
	}
	s.closingGIDMu.Lock()
	s.removeClosingGIDIndexLocked(client)
	s.closingGIDMu.Unlock()
	registryChanged := s.clientRegistryChangedLocked()
	if registryChanged {
		s.rebuildClientIndexLocked()
	}
	if len(s.Clients) == 0 {
		if registryChanged {
			s.closingGIDMu.Lock()
			s.rebuildClosingGIDIndexLocked()
			s.closingGIDMu.Unlock()
			s.noteClientRegistrySignatureLocked()
		}
		return
	}
	idx, ok := s.clientIdx[client]
	if !ok || idx >= len(s.Clients) || s.Clients[idx] != client {
		s.rebuildClientIndexLocked()
		idx, ok = s.clientIdx[client]
		if !ok {
			if registryChanged {
				s.closingGIDMu.Lock()
				s.rebuildClosingGIDIndexLocked()
				s.closingGIDMu.Unlock()
				s.noteClientRegistrySignatureLocked()
			}
			return
		}
	}
	last := len(s.Clients) - 1
	if idx != last {
		moved := s.Clients[last]
		s.Clients[idx] = moved
		if moved != nil {
			s.clientIdx[moved] = idx
		}
	}
	s.Clients[last] = nil
	s.Clients = s.Clients[:last]
	delete(s.clientIdx, client)
	if last == 0 {
		s.Clients = nil
		s.clientIdx = nil
	}
	if registryChanged {
		s.closingGIDMu.Lock()
		s.rebuildClosingGIDIndexLocked()
		s.closingGIDMu.Unlock()
	}
	s.noteClientRegistrySignatureLocked()
}

// validateNewClientState 校验待登记客户端未停止且上下文未取消/连接未关闭。
func validateNewClientState(ctx context.Context, client *ClientConnect) error {
	return validateNewClientStateErr(safeContextErr(ctx), client)
}

// validateNewClientStateErr 使用锁外捕获的 ctx 错误校验客户端状态，避免持锁调用 ctx 方法。
func validateNewClientStateErr(ctxErr error, client *ClientConnect) error {
	if ctxErr != nil {
		return ctxErr
	}
	if client == nil {
		return ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeInvalidArgument, "client is nil", ws.ErrClientClosed)
	}
	if _, status := client.getConn(); client.isClosedStatus(status) {
		return errConnectionClosed
	}
	return nil
}

// NewClientConnect 创建客户端连接（发送认证/绑定内部关闭钩子并登记），
// 不自动启动监听；调用方可在设置回调/事件后调用 Start/Listen。
func (s *WebSocketClientServer) NewClientConnect(
	conf *ClientConfig,
	authData *[]byte,
	task *pool.Pool,
) (*ClientConnect, error) {
	if s == nil {
		return nil, ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeInvalidArgument, "client server is nil", ws.ErrClientClosed)
	}
	if conf == nil {
		return nil, configError(ws.ConfigErrorCodeNil, "config is nil")
	}

	s.mu.Lock()
	if s.stopped || s.stopping || s.shutdown {
		s.mu.Unlock()
		return nil, ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeState, "client server is stopped", ws.ErrClientClosed)
	}
	ctx := s.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if s.RWMutex == nil {
		s.RWMutex = new(sync.RWMutex)
	}
	clientConf := *conf
	if clientConf.Logger == nil && s.Logger != nil {
		clientConf.Logger = s.Logger
	}
	s.mu.Unlock()

	// 新建ws连接（网络操作在锁外执行）
	clientConnect, err := NewWebSocketClientWithContext(
		ctx,
		&clientConf,
		task,
	)
	if err != nil {
		return nil, err
	}
	// 在发送认证/登记前绑定内部关闭钩子，避免任何提前关闭路径留下僵尸客户端。
	s.bindCloseCallback(clientConnect)

	// 发送认证信息；NoAuth=true 优先于 authData（不发送 AUTH 帧，构造时已就绪）；
	// nil/空 authData 按无认证模式就绪，不发送空 AUTH 帧。
	if !clientConf.NoAuth {
		if err := clientConnect.SendAuthData(authData); err != nil {
			_ = clientConnect.Close()
			return nil, err
		}
	}

	// 锁外捕获上下文 Done 通道与错误，避免在持有 s.mu 时调用 ctx 方法。
	ctxDone := safeContextDone(ctx)
	ctxErr := safeContextErr(ctx)
	// 在锁内检查停止状态、上下文与客户端状态并加入列表，避免与 Stop/ctx 取消并发泄漏。
	s.mu.Lock()
	if s.stopped || s.stopping || s.shutdown {
		s.mu.Unlock()
		_ = clientConnect.Close()
		return nil, ws.NewError(ws.ErrorCategoryClient, ws.ErrorCodeState, "client server is stopped", ws.ErrClientClosed)
	}
	// 锁内只对锁外捕获的 done 做非阻塞检查；若 ctx 在等锁期间取消，解锁后再读取 ctx.Err。
	canceled := ctxErr != nil || contextDoneClosed(ctxDone)
	var stateErr error
	if !canceled {
		stateErr = validateNewClientStateErr(nil, clientConnect)
	}
	if canceled || stateErr != nil {
		s.mu.Unlock()
		if canceled {
			stateErr = resolveCanceledContextErr(ctx, ctxErr)
		}
		_ = clientConnect.Close()
		return nil, stateErr
	}
	s.RWMutex.Lock()
	if s.clientRegistryChangedLocked() {
		s.rebuildClientIndexLocked()
		s.closingGIDMu.Lock()
		s.rebuildClosingGIDIndexLocked()
		s.closingGIDMu.Unlock()
	}
	if s.clientIdx == nil {
		s.clientIdx = make(map[*ClientConnect]int, len(s.Clients)+1)
	}
	s.Clients = append(s.Clients, clientConnect)
	s.clientIdx[clientConnect] = len(s.Clients) - 1
	s.noteClientRegistrySignatureLocked()
	s.RWMutex.Unlock()
	s.mu.Unlock()

	return clientConnect, nil
}

// bindCloseCallback 设置内部关闭钩子，关闭完成后移除客户端；不覆盖用户 OnClose 回调。
func (s *WebSocketClientServer) bindCloseCallback(clientConnect *ClientConnect) {
	if s == nil || clientConnect == nil {
		return
	}
	// 新客户端通常无 owner；若已被其他 Server 绑定则不抢占归属，本 Server 仍可通过 Clients 扫描兼容。
	clientConnect.ownerServer.CompareAndSwap(nil, s)
	hook := func() {
		s.removeClient(clientConnect)
	}
	if clientConnect.rwMutex != nil {
		clientConnect.rwMutex.Lock()
		clientConnect.onCloseHook = hook
		clientConnect.rwMutex.Unlock()
		return
	}
	clientConnect.onCloseHook = hook
}
