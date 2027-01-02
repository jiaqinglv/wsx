package ws

// 本文件实现 Server 生命周期、连接升级与注册表协调：Start/Stop 状态机、
// 客户端/空间注册、传输握手、回调并发控制及 Stop 阶段清理。状态归属与锁序见
// docs/design/state_ownership_refactor_plan.md。

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/jiaqinglv/wsx/internal/logsample"
	"github.com/jiaqinglv/wsx/internal/pkg/idgen"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
	"github.com/jiaqinglv/wsx/internal/protocol"
	internalregistry "github.com/jiaqinglv/wsx/internal/registry"
	"github.com/jiaqinglv/wsx/internal/serverstate"
)

const (
	serverStateCreated  int32 = int32(serverstate.StateCreated)
	serverStateRunning  int32 = int32(serverstate.StateRunning)
	serverStateStopping int32 = int32(serverstate.StateStopping)
	serverStateStopped  int32 = int32(serverstate.StateStopped)
)

// fallbackServerMutex 用于手工构造且 ServerMutex 为 nil 的 Server 的并发保护。
var fallbackServerMutex sync.RWMutex

const (
	defaultOnConnectConcurrency       = 64
	defaultServerStopTimeout          = 30 * time.Second
	defaultStopClientCloseConcurrency = 16
	maxStopClientCloseConcurrency     = 64
)

// ErrStopFromCallback 表示在用户回调中重入调用了 Server.Stop，已直接返回避免自等待。
var ErrStopFromCallback = errors.New("server stop called from callback")

// ErrOnConnectConcurrency 表示 OnConnect 并发达到上限。
// 注意：OnConnect 在 HTTP Upgrade 成功（101）之后、非握手阶段执行；该错误会记录日志并
// 关闭已升级的连接，而不会作为 HTTP 握手错误返回给客户端。
var ErrOnConnectConcurrency = errors.New("on connect concurrency limit reached")

// stopClientError 包装停机阶段单客户端关闭聚合错误，表示清理已完成但仍需向调用方返回业务错误。
type stopClientError struct {
	err error
}

// closingClientState 描述 Stop 关闭 worker 的状态：已标记未启动为 queued，worker 开始执行关闭后为 running。
type closingClientState uint8

const (
	closingClientQueued closingClientState = iota
	closingClientRunning
)

// Stop 阶段索引（用于跨重试持久化记录已完成阶段）。
const (
	stopStagePrecheck       = serverstate.StagePrecheck
	stopStageHeartbeat      = serverstate.StageHeartbeat
	stopStageWaitInFlight   = serverstate.StageWaitInFlight
	stopStageCloseClients   = serverstate.StageCloseClients
	stopStageHTTPShutdown   = serverstate.StageHTTPShutdown
	stopStageWaitGroup      = serverstate.StageWaitGroup
	stopStageReleaseTask    = serverstate.StageReleaseTask
	stopStageDrainCallbacks = serverstate.StageDrainCallbacks
	stopStageClearSpaces    = serverstate.StageClearSpaces
	stopStageCount          = serverstate.StageCount
)

// closingSlotState 描述客户端终端回调槽位预准入状态。
type closingSlotState uint8

const (
	closingSlotNone closingSlotState = iota
	closingSlotAdmitted
)

// closingEntry 记录单个客户端的 Stop 关闭 worker 状态与终端槽位所有权；
// 仅在 worker 真正退出/回调 finalize 完成后删除并关闭 done。
type closingEntry struct {
	done      chan struct{}
	state     closingClientState
	startedAt time.Time

	client        *Client
	outcome       *closeOutcome
	slotState     closingSlotState
	admitAttempt  uint64
	committed     bool
	workerDone    bool
	hasStopWorker bool
	finalized     bool
	firstErr      error
	submitted     bool
}

// Error 返回 stopClientError 包装的底层错误文本。
func (e *stopClientError) Error() string { return e.err.Error() }

// Unwrap 返回 stopClientError 包装的底层错误，保留 errors.Is/As 链。
func (e *stopClientError) Unwrap() error { return e.err }

// serverHooks 汇总 Server 的构造/测试可注入钩子（仅测试或实例级替换使用）。
// 生产代码通过统一访问器读取；热路径不在结构体上散落多个可选注入字段。
// 零值表示使用生产默认实现；字段保持原名称以兼容既有白盒测试赋值。
type serverHooks struct {
	clock                    clock.Clock                                // 实例级注入时钟，nil 使用真实时钟
	listenFn                 func(string, string) (net.Listener, error) // 可注入监听函数，nil 使用 net.Listen
	heartbeatCheckFn         func(*Server) error                        // 可注入心跳检查函数，nil 使用 CheckHeartbeat
	nextClientIDFn           func() (int64, error)                      // 可注入客户端 ID 生成函数
	newClientUUIDFn          func() (string, error)                     // 可注入客户端 UUID 生成函数
	newSnowflakeFn           func(int64) (*idgen.Snowflake, error)      // 可注入雪花生成器构造
	newPoolFn                func(pool.Options) (*pool.Pool, error)     // 可注入任务池构造
	frameBudgetReserveHook   func(int64) (bool, bool)                   // 测试故障注入；nil 使用正常全局预算预留
	heartbeatScanTimingFn    func() time.Time                           // 测试可注入扫描计时函数
	heartbeatRebuildFailHook func() bool                                // 测试故障注入：索引重建失败
	logNow                   func() time.Time                           // 限频日志时间注入（nil 回退真实时间）
}

// serverStopCompat 仅承接旧白盒测试直接注入的 Stop 投影兼容回退；
// 生产 Stop 只读写 serverstate.StopState，不再写入这些字段（避免双写漂移）。
type serverStopCompat struct {
	running bool
	done    <-chan struct{}
	err     error
}

// Server WebSocket 服务器。
// 字段按职责混合存放公开兼容字段与内部状态：公开回调和配置字段由调用方在启动前设置；
// 注册表/生命周期/心跳/Stop 通知/异步广播等私有字段由各自锁保护（详见各字段注释与
// docs/design/state_ownership_refactor_plan.md 的状态归属规划）。
type Server struct {
	EnableHeartbeat bool                                                          // 是否启用心跳监听
	TimeOut         time.Duration                                                 // 超时时间
	ID              string                                                        // 服务器ID uuid格式保证唯一
	BaseContex      context.Context                                               // 上下文
	HttpServer      *http.Server                                                  //nolint:revive // http.Server；保持公开字段名 HttpServer 兼容
	id              *idgen.Snowflake                                              // 雪花数生成
	clients         *Map[int64, *Client]                                          // 客户端 key可变
	data            *Map[string, any]                                             // 服务器端数据
	OnAuth          func(c *Client, authData *[]byte) error                       // 认证事件
	OnClosed        func(c *Client) error                                         // 关闭事件
	OnSystemMessage func(client *Client, eventName string, message *[]byte) error // 自定义系统消息
	OnTextMessage   func(client *Client, eventName string, message *[]byte) error // 自定义文本消息
	// OnEventMessage 完整事件消息回调（含 MessageID/EventName/Data）。
	// 非 nil 时，通过校验的 SYS_MESSAGE 与 TextMessage 事件将统一交给该回调，
	// 且不再触发对应的旧 OnSystemMessage/OnTextMessage 回调（新回调优先替换旧回调）；
	// 为 nil 时保持旧回调与未配置处理器时的 UNSUPPORTED_MESSAGE_TYPE 行为不变。
	OnEventMessage            func(client *Client, message *EventMessage) error
	config                    *WSConfig                                  // websocket 服务器配置对外副本（私有化；读取请用 GetConfig）
	Upgrader                  *websocket.Upgrader                        // websocket 升级
	CheckOrigin               func(r *http.Request) bool                 // 跨域检查
	OnConnect                 OnConnectHandle                            // 连接事件
	OnError                   OnErrorHandle                              // 错误信息
	MaxConcurrentOnConnect    int                                        // OnConnect 最大并发回调数，<=0 使用默认值（需在连接前设置）
	StopTimeout               time.Duration                              // Stop 在 ctx 无截止时间时的默认超时，<=0 使用内置默认
	StopClientConcurrency     int                                        // Stop 关闭客户端并发数，<=0 使用默认值
	StopAdaptiveConcurrency   bool                                       // 未显式配置 StopClientConcurrency 时按 GOMAXPROCS 自适应关闭并发度（默认 false）
	OnHandshake               func(r *http.Request, header Header)       // 握手前回调，可设置 ReplyHeader/Operation
	serverMutex               *sync.RWMutex                              // 客户端/注册表域锁（兼容 serverLock()；nil 使用 fallbackServerMutex）
	spaces                    *Map[string, *Space]                       // 空间注册表（spacesMu 保护）
	spacesMu                  sync.RWMutex                               // 保护 spaces 注册表（锁序：serverMutex -> spacesMu -> Space.spaceMutex）
	addrMu                    sync.RWMutex                               // 保护 addr（锁序：serverMutex -> addrMu）
	heartbeatIndexMu          sync.RWMutex                               // 心跳索引发布/重排协调锁（锁序：serverMutex -> heartbeatIndexMu -> heartbeatCompatMu -> heartbeatShard.mu / Client.rwMutex）
	heartbeatCompatMu         sync.RWMutex                               // compat 不可变快照独立发布锁（锁序：serverMutex -> heartbeatCompatMu；heartbeatIndexMu -> heartbeatCompatMu）
	heartbeatPublished        atomic.Pointer[heartbeatPublishedState]    // 索引+兼容集合同一代次原子发布快照
	heartbeatBuildJournal     *heartbeatBuildJournal                     // 心跳索引构建期间的 SetAuth 重排日志（heartbeatIndexMu 保护）
	binaryHandler             atomic.Pointer[binaryHandlerState]         // SetOnBinaryMessage/BindServer 发布的不可变处理器快照
	task                      *pool.Pool                                 // 当前任务池-接受消息,事件监听（taskMu 保护，首次使用时惰性创建）
	taskMu                    sync.Mutex                                 // 保护 task/taskExplicit/任务池租约登记与 Stop 冻结切点
	taskExplicit              bool                                       // SetTaskChecked 显式设置或清空后禁用惰性创建（taskMu 保护）
	taskLease                 *taskLease                                 // 当前任务池租约（taskMu 保护）
	taskLeases                []*taskLease                               // 已登记的全部任务池租约（含 retired 代际，taskMu 保护）
	taskLeaseByPool           map[*pool.Pool]*taskLease                  // 已登记租约按池 O(1) 索引（taskMu 保护）
	taskGen                   uint64                                     // 任务池租约代际序号（taskMu 保护）
	taskFrozen                bool                                       // Stop 冻结切点是否已建立（taskMu 保护）
	taskFrozenLeases          []*taskLease                               // Stop 冻结切点内的租约快照（taskMu 保护）
	taskCreateMu              sync.Mutex                                 // 串行化惰性任务池创建（锁序：taskCreateMu -> startMu -> taskMu）
	stopCh                    chan struct{}                              // 停止心跳任务
	stopOnce                  sync.Once                                  // 停止信号只触发一次
	stopCompat                serverStopCompat                           // 旧测试注入的 Stop 兼容回退（生产不写入）
	logger                    *slog.Logger                               // 服务器日志器（配置生效后为采样包装结果）
	loggerPtr                 atomic.Pointer[slog.Logger]                // 并发安全发布已配置日志器（优先于 logger 读取）
	loggerMu                  sync.Mutex                                 // 串行化日志采样包装一次性应用
	logSampleApplied          bool                                       // 日志采样包装是否已应用（仅构造/启动配置链写入）
	wg                        *sync.WaitGroup                            // 后台 goroutine 等待
	state                     int32                                      // 生命周期状态（唯一原子存储，lifecycle 经 lc() 绑定只读/迁移）
	handlerOnly               atomic.Bool                                // 是否经 StartHandlerOnly 成功启动（无监听端点）
	lifecycle                 serverstate.Lifecycle                      // 生命周期状态机（绑定 state；不复制状态）
	stopState                 serverstate.StopState                      // Stop 调度/尝试结果/阶段进度单一 owner
	metrics                   serverstate.Metrics                        // 全局预算/共享帧/强关结算/Stop 统计单一原子容器
	startMu                   sync.Mutex                                 // 启停互斥
	addr                      string                                     // 实际监听地址
	serverHooks                                                          // 构造/测试可注入钩子（匿名嵌入分组；生产经访问器读取）
	wgWaitOnce                sync.Once                                  // 等待 wg 的 goroutine 只启动一次
	wgWaitDone                chan struct{}                              // wg 排空通知
	cfg                       *WSConfig                                  // 内部不可变配置快照
	legacyPendingConns        int                                        // 无 registry 的遗留/手工 Server 回退计数（有 registry 时权威为 registry.Pending，生产不双写）
	inFlight                  flightTracker                              // Upgrade/OnConnect 在途任务
	closeTracker              flightTracker                              // Stop 启动的关闭 worker 跟踪
	closingMu                 sync.Mutex                                 // 保护 closingClients
	closingClients            map[int64]*closingEntry                    // 正在关闭中的客户端 ID -> 关闭 worker 状态
	closedErrMu               sync.Mutex                                 // 保护 closedClientErrs
	closedClientErrs          map[int64]error                            // 各客户端关闭聚合错误（跨 Stop 重试保留）
	cfgGenMu                  sync.Mutex                                 // 保护手工构造配置的配置代次缓存
	manualCfgPtr              *WSConfig                                  // 手工 Server 配置指针（代次缓存键）
	manualCfgGen              uint64                                     // 手工 Server 配置代次
	callbackGoroutines        goroutineSet                               // 当前执行服务器用户回调的 goroutine 集合
	heartbeatScanMu           sync.Mutex                                 // 保护 heartbeatBuf 复用快照
	heartbeatBuf              []mapEntry[int64, *Client]                 // 心跳扫描复用快照缓冲
	heartbeatScans            atomic.Uint64                              // 最近心跳扫描计数
	heartbeatTimeouts         atomic.Uint64                              // 心跳/认证超时触发计数
	heartbeatScanNanos        atomic.Int64                               // 最近一次心跳扫描耗时（纳秒）
	heartbeatCloseDispatch    atomic.Uint64                              // 心跳超时异步关闭投递计数
	heartbeatClockBound       clock.Clock                                // 最近绑定的时钟实例（检测测试注入替换）
	heartbeatStateMu          sync.Mutex                                 // 保护心跳配置/状态机/时间基准
	monoOrigin                time.Time                                  // 构造时捕获的固定单调时间基准
	monoOriginSet             bool                                       // monoOrigin 是否已初始化
	heartbeatActiveCfg        heartbeatRuntimeConfig                     // 当前生效配置快照
	heartbeatActiveCfgSet     bool                                       // 配置快照是否已初始化
	heartbeatConfigGen        uint64                                     // 最近处理的配置代次
	indexBlocked              bool                                       // index fallback 粘滞 legacy 标记
	shadowQualified           bool                                       // shadow 观察窗口合格标记
	shadowQualFingerprint     heartbeatFingerprint                       // 合格窗口对应的配置指纹
	shadowQualFingerprintSet  bool                                       // 指纹是否已记录
	shadowObsWindow           shadowObsWindowState                       // shadow 观察窗口状态
	lastObservedRel           int64                                      // 最近观察到的单调相对时间
	lastObservedSet           bool                                       // lastObservedRel 是否已初始化
	heartbeatIdx              *heartbeatIndex                            // 分桶时间轮索引（ServerMutex 保护）
	heartbeatCompat           map[int64]heartbeatCompatEntry             // 兼容客户端集合（ServerMutex 保护）
	heartbeatEpoch            atomic.Uint64                              // 索引桶 epoch（重建/回退递增）
	registry                  *internalregistry.Registry                 // 客户端注册表单一 owner（ServerMutex 保护字段指针；锁序 ServerMutex -> registry.mu）
	connReservations          []internalregistry.Reservation             // 兼容无凭证 reserveConn/releaseConnReservation 的预留队列（ServerMutex 保护）
	legacyRegistryEpoch       atomic.Uint64                              // 无 registry 遗留/手工路径的变更代数；有 registry 时权威为 registry.Epoch()
	heartbeatIndexDue         atomic.Uint64                              // 索引到期命中计数
	heartbeatIndexRearms      atomic.Uint64                              // 索引重排计数
	heartbeatIndexRebuilds    atomic.Uint64                              // 索引重建计数
	heartbeatIndexFallbacks   atomic.Uint64                              // 索引回退计数
	heartbeatIndexStale       atomic.Uint64                              // 陈旧索引条目丢弃计数
	heartbeatShadowChecks     atomic.Uint64                              // shadow 比对次数
	heartbeatShadowMismatches atomic.Uint64                              // shadow 失配次数
	heartbeatLegacyBaseline   float64                                    // legacy 扫描耗时 EWMA 基线（纳秒）
	heartbeatLegacySamples    int                                        // legacy 基线样本数
	heartbeatIndexSlowStreak  int                                        // 连续慢 index 扫描计数
	heartbeatLastCalibRel     int64                                      // 最近一次只读校准扫描相对时间
	heartbeatCalibSet         bool                                       // 是否已执行过校准
	heartbeatFallbackLogNano  atomic.Int64                               // 限频回退日志上次输出时间（UnixNano）
	heartbeatRearmMu          sync.Mutex                                 // 保护延迟重排队列
	heartbeatRearmPending     map[int64]heartbeatRearmRequest            // 有界 SetAuth 重排队列（id -> 请求）
	stopNotifyMu              sync.Mutex                                 // 保护 stopNotify 惰性创建
	stopNotify                *stopNotifier                              // 异步 Stop/Close 通知器（仅 async 模式懒创建）
	stopNotifyQueueFull       atomic.Uint64                              // 终端槽/准入满累计计数
	stopNotifyDropped         atomic.Uint64                              // 非终态错误通知淘汰累计计数
	stopNotifyPanics          atomic.Uint64                              // 通知/OnClosed 回调 panic 累计计数
	stopCallbackWaitTimeout   atomic.Uint64                              // 准入等待与回调完成等待超时累计计数
	onConnectMu               sync.Mutex                                 // 保护 OnConnect 信号量惰性初始化
	onConnectSem              chan struct{}                              // OnConnect 有界并发信号量
	onConnectResidual         atomic.Int64                               // OnConnect 超时后仍阻塞的残留回调数
	onConnectCombined         atomic.Int64                               // OnConnect opt-in active+residual 合并配额计数
	onConnectTimeouts         atomic.Uint64                              // OnConnect 超时计数
	upgradeSemOnce            sync.Once                                  // 惰性初始化升级准入信号量（opt-in，仅配置正数时创建）
	upgradeSem                chan struct{}                              // 同时进入升级/未注册流程的有界并发信号量（nil 或容量 0 表示不限制）
	callbackControlMu         sync.Mutex                                 // 保护回调控制 Controller 惰性初始化/关闭标记
	callbackCtrl              atomic.Pointer[callbackcontrol.Controller] // 共享回调控制 Controller（仅 opt-in 启用时创建，原子读取快路径）
	callbackCtrlClosed        bool                                       // 回调控制 Controller 是否已请求关闭
	authMu                    sync.Mutex                                 // 保护 OnAuth 信号量惰性初始化
	authSem                   chan struct{}                              // OnAuth 有界并发信号量
	authResidual              atomic.Int64                               // OnAuth 超时后仍阻塞的残留回调数
	authCombined              atomic.Int64                               // OnAuth opt-in active+residual 合并配额计数
	authTimeouts              atomic.Uint64                              // OnAuth 超时计数
	spaceMgr                  atomic.Pointer[spaceManagerAdapter]        // B20 S2 SpaceManager 权威适配层（懒创建，指针表+诊断统计）
	spaceMgrCreateMu          sync.Mutex                                 // 串行化 spaceMgr 惰性创建
	spaceBroadcastInitMu      sync.Mutex                                 // 保护 spaceBroadcast 惰性创建
	spaceBroadcast            *spaceBroadcastHub                         // 空间异步广播 hub（启用且使用后懒创建）
	writerPoolMu              sync.Mutex                                 // 保护 writerPool 惰性创建/快照
	writerPool                *writerPoolScheduler                       // opt-in Server 级 writer 池（仅配置启用且首次使用时创建）
	writerPoolView            atomic.Pointer[writerPoolScheduler]        // writerPool 轻量只读视图（Stats 无锁快照）
	broadcastObs              broadcastObservations                      // 空间广播阶段耗时/扇出延迟观测原子计数（Stats 读取）
	tlsConfigMu               sync.Mutex                                 // 保护 tlsConfig
	tlsConfig                 *tls.Config                                // 自定义服务端 TLS 配置（SetTLSConfig 设置，优先于证书文件）
	tlsCertSlot               atomic.Pointer[tls.Certificate]            // 证书文件模式监听证书槽（热更新原子发布）
	tlsReloadMu               sync.Mutex                                 // 串行化证书重载与 watcher 文件签名状态
	tlsReloadSig              tlsFileSignature                           // 最近一次观测/加载的证书文件签名
	tlsReloadSigSet           bool                                       // tlsReloadSig 是否有效
	tlsReloadWatchers         atomic.Int32                               // 当前 watcher goroutine 数
	tlsReloadAttempts         atomic.Uint64                              // 实际加载证书文件尝试计数
	tlsReloadFailures         atomic.Uint64                              // 证书重载失败计数
	tlsReloadTicks            atomic.Uint64                              // watcher 已处理轮询 tick 计数
}

// taskLease 是某一代任务池的租约：安装新任务池时创建新代际并把旧租约标记
// retired，旧租约仍保留在登记表中进入 Stop 冻结释放与自调用识别。releaseOnce/
// releaseDone 保证同一租约底层 Pool.Release 恰好调用一次，超时重试只等待完成。
type taskLease struct {
	gen         uint64
	pool        *pool.Pool
	retired     bool
	releaseOnce sync.Once
	releaseDone chan struct{}
}

// startRelease 启动该租约对应任务池的异步释放；重复调用只等待同一次释放完成。
func (l *taskLease) startRelease() {
	l.releaseOnce.Do(func() {
		l.releaseDone = make(chan struct{})
		done := l.releaseDone
		go func() {
			l.pool.ReleaseContext(context.Background())
			close(done)
		}()
	})
}

// OnConnectHandle 是 OnConnect 回调函数类型。
type OnConnectHandle func(r *http.Request, c *Client) error

// OnErrorHandle 是错误回调函数类型。
type OnErrorHandle func(error)

// ServerOption 是服务端配置选项函数类型。
type ServerOption func(s *Server)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

// loggerOrDefault 获取服务器日志器；优先读取原子发布的配置结果，兼容手工构造直接设置 logger。
func (ws *Server) loggerOrDefault() *slog.Logger {
	if ws == nil {
		return slog.Default()
	}
	if logger := ws.loggerPtr.Load(); logger != nil {
		return logger
	}
	if ws.logger != nil {
		return ws.logger
	}
	return slog.Default()
}

// applyLogSampleConfig 在配置生效链中按 WSConfig.LogSample* 只包装一次日志器：
// 默认关闭时保持同一 logger 指针（零包装/零分配）；已识别为采样包装的复用原指针。
// 通过 loggerMu 与 logSampleApplied 保证并发调用仅生效一次，loggerPtr 提供并发安全读取。
func (ws *Server) applyLogSampleConfig(cfg *WSConfig) {
	if ws == nil {
		return
	}
	ws.loggerMu.Lock()
	defer ws.loggerMu.Unlock()
	if ws.logSampleApplied {
		return
	}
	base := ws.logger
	if base == nil {
		if logger := ws.loggerPtr.Load(); logger != nil {
			base = logger
		}
	}
	wrapped := wrapServerLogger(base, serverLogSampleConfig(cfg))
	if wrapped != nil {
		ws.loggerPtr.Store(wrapped)
	}
	ws.logger = wrapped
	ws.logSampleApplied = true
}

// serverLock 返回客户端/注册表域锁（兼容入口），ServerMutex 为 nil 时使用包级兜底锁。
// 空间注册表、addr 与心跳索引分别由 spacesMu/addrMu/heartbeatIndexMu 保护；
// 二进制处理器由 SetOnBinaryMessage/BindServer 原子快照发布（binaryHandler）。
func (ws *Server) serverLock() *sync.RWMutex {
	if ws != nil && ws.serverMutex != nil {
		return ws.serverMutex
	}
	return &fallbackServerMutex
}

// lc 返回绑定了 state 存储的生命周期状态机；外部直接原子写 state 也能被观测。
func (ws *Server) lc() *serverstate.Lifecycle {
	ws.lifecycle.BindState(&ws.state)
	return &ws.lifecycle
}

// stateValue 以兼容 int32 投影读取生命周期状态（经由 Lifecycle）。
func (ws *Server) stateValue() int32 {
	return int32(ws.lc().Load())
}

// stopResultError 返回最近一次 Stop 结果：StopState 为生产唯一权威；
// 仅在从未创建过 attempt 时回退到旧测试注入的兼容字段。
func (ws *Server) stopResultError() error {
	if ws.stopState.Attempts() == 0 {
		return ws.stopCompat.err
	}
	return ws.stopState.Error()
}

// GetSpaces 返回服务器空间注册表的独立只读快照 Map（与内部注册表无别名）；nil 安全。
// v2 起不再返回 live 指针：修改返回 Map 不会影响注册表；空间注册/删除请使用 JoinSpace/DeleteSpace。
func (ws *Server) GetSpaces() *Map[string, *Space] {
	if ws == nil {
		return nil
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return nil
	}
	out := NewMap[string, *Space]()
	spaces.Range(func(name string, space *Space) bool {
		out.Set(name, space)
		return true
	})
	ws.spacesMu.RUnlock()
	return out
}

// SetSpaces 已收紧为空操作兼容 shim：空间注册表由 spacesMu 保护的内部注册表与
// spacemanager.Manager 共同维护，不再允许通过替换 Map 指针绕过注册/成员不变量。
//
// Deprecated: 请使用 JoinSpace/DeleteSpace 维护空间注册表。
func (ws *Server) SetSpaces(spaces *Map[string, *Space]) {
	_ = spaces
}

// registeredSpace 在 spacesMu 读锁内查找已注册空间。
func (ws *Server) registeredSpace(spaceName string) (*Space, bool) {
	if ws == nil {
		return nil, false
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return nil, false
	}
	space, ok := spaces.Get(spaceName)
	ws.spacesMu.RUnlock()
	if !ok || space == nil {
		return nil, false
	}
	return space, true
}

// peekTask 返回当前任务池指针但不触发惰性创建；nil 安全，在 taskMu 下读取。
func (ws *Server) peekTask() *pool.Pool {
	if ws == nil {
		return nil
	}
	ws.taskMu.Lock()
	task := ws.task
	ws.taskMu.Unlock()
	return task
}

// GetTask 返回任务池指针；nil 安全。对未显式清空且处于 Created/Running 的正常 Server，
// 首次调用会基于当前配置惰性创建任务池（并发调用最多创建一个）；创建失败时记录错误日志并返回 nil。
// 处于 Stopping/Stopped 或未配置的 Server 不触发创建，返回现有任务池指针（若仍保留）或 nil。
// 显式调用 SetTaskChecked(nil) 清空后也会保持 nil，直到再次显式设置任务池。
func (ws *Server) GetTask() *pool.Pool {
	if ws == nil {
		return nil
	}
	task, _ := ws.ensureTaskPool()
	return task
}

// ensureTaskPool 返回当前任务池，必要时按当前配置快照惰性创建。
// 创建阶段只持有 taskCreateMu，不持有 taskMu/startMu/serverLock；最终绑定通过 startMu 与
// Stop 的状态迁移串行化，若期间进入 Stopping/Stopped、被显式清空或被 SetTaskChecked 覆盖则丢弃刚创建的池。
func (ws *Server) ensureTaskPool() (*pool.Pool, error) {
	ws.taskMu.Lock()
	task := ws.task
	explicit := ws.taskExplicit
	ws.taskMu.Unlock()
	if task != nil || explicit || ws.isStoppingOrStopped() {
		return task, nil
	}
	if ws.configSnapshot() == nil {
		return nil, nil
	}

	ws.taskCreateMu.Lock()
	defer ws.taskCreateMu.Unlock()
	ws.taskMu.Lock()
	task = ws.task
	explicit = ws.taskExplicit
	ws.taskMu.Unlock()
	if task != nil || explicit || ws.isStoppingOrStopped() {
		return task, nil
	}
	cfg := ws.configSnapshot()
	created, err := ws.newPool(poolOptionsFromConfig(cfg, ws.loggerOrDefault()))
	if err != nil {
		safeLogError(ws.loggerOrDefault(), "create task pool failed", "error", err)
		return nil, err
	}

	ws.startMu.Lock()
	if ws.isStoppingOrStopped() {
		ws.startMu.Unlock()
		if created != nil {
			created.ReleaseContext(context.Background())
		}
		return ws.peekTask(), nil
	}
	ws.taskMu.Lock()
	if ws.task != nil {
		existing := ws.task
		ws.taskMu.Unlock()
		ws.startMu.Unlock()
		if created != nil {
			created.ReleaseContext(context.Background())
		}
		return existing, nil
	}
	if ws.taskExplicit {
		ws.taskMu.Unlock()
		ws.startMu.Unlock()
		if created != nil {
			created.ReleaseContext(context.Background())
		}
		return nil, nil
	}
	ws.task = created
	ws.installTaskLeaseLocked(created)
	ws.taskMu.Unlock()
	ws.startMu.Unlock()
	return created, nil
}

// installTaskLeaseLocked 在 taskMu 下为任务池安装新代际租约并登记；旧租约保留为
// retired 以进入后续 Stop 的冻结释放集合与自调用 O(1) 识别。调用方必须持有 taskMu。
func (ws *Server) installTaskLeaseLocked(task *pool.Pool) *taskLease {
	if ws.taskLease != nil {
		ws.taskLease.retired = true
	}
	if task == nil {
		ws.taskLease = nil
		return nil
	}
	ws.taskGen++
	lease := &taskLease{gen: ws.taskGen, pool: task}
	ws.taskLeases = append(ws.taskLeases, lease)
	if ws.taskLeaseByPool == nil {
		ws.taskLeaseByPool = make(map[*pool.Pool]*taskLease)
	}
	ws.taskLeaseByPool[task] = lease
	ws.taskLease = lease
	return lease
}

// SetTaskChecked 是带状态校验的任务池设置器：仅允许在 Start 之前（Created 状态）设置，
// 允许 task 为 nil（清空任务池）。设置与 Start/Stop 的状态迁移通过 startMu 串行化，
// 运行期（Running/Stopping/Stopped）调用一律返回 *Error 且不替换当前任务池，
// 不再提供运行期静默换池入口（v2 / V2-12）。每次成功设置/清空都会安装或退休任务池
// 租约；Start 前多次设置产生的 retired 代际继续登记，Stop 会在冻结切点内等待并恰好
// 释放全部已登记池（按池去重），超时重试不重复释放。
//   - nil Server：返回 *Error（ErrorCategoryServer/ErrorCodeInvalidArgument）。
//   - Running：返回 *Error（ErrorCategoryServer/ErrorCodeState，包装 ErrServerAlreadyStarted）。
//   - Stopping/Stopped：返回 *Error（ErrorCategoryServer/ErrorCodeState，包装 ErrServerClosed）。
func (ws *Server) SetTaskChecked(task *pool.Pool) error {
	if ws == nil {
		return serverNilError()
	}
	ws.startMu.Lock()
	defer ws.startMu.Unlock()
	state := ws.stateValue()
	switch state {
	case serverStateCreated:
	case serverStateRunning:
		return NewError(ErrorCategoryServer, ErrorCodeState, "task pool can only be set before server start", ErrServerAlreadyStarted)
	case serverStateStopping:
		return NewError(ErrorCategoryServer, ErrorCodeState, "task pool cannot be changed while server is stopping", ErrServerClosed)
	default: // Stopped 或未知状态：拒绝换池
		return NewError(ErrorCategoryServer, ErrorCodeState, "task pool cannot be changed after server stopped", ErrServerClosed)
	}
	ws.taskMu.Lock()
	ws.task = task
	ws.taskExplicit = true
	ws.installTaskLeaseLocked(task)
	ws.taskMu.Unlock()
	return nil
}

// serverNilError 构造统一的 nil Server 参数错误。
func serverNilError() error {
	return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
}

// SubmitTask 使用当前任务池快照提交异步任务，委托 (*pool.Pool).SubmitGuarded，
// 因此任务收到的 context 携带本次任务的 TaskGuard 令牌：任务内调用 Server.Stop(taskCtx)
// 会被识别为同池自调用并返回 pool.ErrReleaseFromTask（不改变 Server 状态/指标）。
// 语义：
//   - nil Server：返回 *Error（ErrorCategoryServer/ErrorCodeInvalidArgument）。
//   - nil task：返回 pool.ErrNilTask。
//   - nil ctx：等价 context.Background()（由任务池 guarded API 规范化）。
//   - 任务池快照为 nil：返回 *Error（ErrorCategoryServer/ErrorCodeState）。
//   - Server 处于 Stopping/Stopped：返回 *Error（ErrorCategoryServer/ErrorCodeState，包装 ErrServerClosed）。
//   - 提交错误（ctx 取消、池已关闭、过载等）按任务池错误原样返回。
//
// 当前代际租约在 taskMu 下读取；Stop 在状态迁移前冻结全部已登记租约（含 retired）
// 并在 releaseTask 阶段等待/释放，先于 Stop 成功准入的任务会被等待收敛，
// Stop 后的提交按状态校验拒绝。
func (ws *Server) SubmitTask(ctx context.Context, task func(context.Context)) error {
	if ws == nil {
		return serverNilError()
	}
	if task == nil {
		return pool.ErrNilTask
	}
	lease, err := ws.snapshotTaskPool()
	if err != nil {
		return err
	}
	return lease.pool.SubmitGuarded(ctx, task)
}

// RunTask 使用当前任务池快照阻塞执行任务并返回任务结果，委托 (*pool.Pool).RunGuarded，
// 任务 context 同样携带 TaskGuard 令牌（任务内 Server.Stop(taskCtx) 返回 pool.ErrReleaseFromTask）。
// 参数/状态错误语义与 SubmitTask 一致；任务错误与 panic 错误（包装 pool.ErrTaskPanicked）
// 由任务池原样返回，ctx 取消按任务池 RunGuarded 语义返回。
func (ws *Server) RunTask(ctx context.Context, task func(context.Context) error) error {
	if ws == nil {
		return serverNilError()
	}
	if task == nil {
		return pool.ErrNilTask
	}
	lease, err := ws.snapshotTaskPool()
	if err != nil {
		return err
	}
	return lease.pool.RunGuarded(ctx, task)
}

// taskPoolStateError 构造任务池不可用时的状态错误：Stopping/Stopped 包装 ErrServerClosed，
// 其他状态（例如未配置且无法惰性创建）返回 task pool is nil。
func taskPoolStateError(state int32) error {
	switch state {
	case serverStateStopping:
		return NewError(ErrorCategoryServer, ErrorCodeState, "server is stopping", ErrServerClosed)
	case serverStateStopped:
		return NewError(ErrorCategoryServer, ErrorCodeState, "server is stopped", ErrServerClosed)
	default:
		return NewError(ErrorCategoryServer, ErrorCodeState, "task pool is nil", nil)
	}
}

// snapshotTaskPool 校验 Server 状态并在 taskMu 下获取当前任务池租约；需要时惰性
// 创建任务池，创建失败返回包装底层原因的 *Error（ErrorCategoryServer/ErrorCodeState）。
func (ws *Server) snapshotTaskPool() (*taskLease, error) {
	state := ws.stateValue()
	if state == serverStateStopping || state == serverStateStopped {
		return nil, taskPoolStateError(state)
	}
	if _, err := ws.ensureTaskPool(); err != nil {
		return nil, NewError(ErrorCategoryServer, ErrorCodeState, "task pool creation failed", err)
	}
	ws.taskMu.Lock()
	lease := ws.taskLease
	ws.taskMu.Unlock()
	if lease == nil || lease.pool == nil {
		return nil, taskPoolStateError(ws.stateValue())
	}
	return lease, nil
}

// configSnapshot 返回内部配置快照，手工构造 Server 时回退到导出 Config。
func (ws *Server) configSnapshot() *WSConfig {
	if ws == nil {
		return nil
	}
	if ws.cfg != nil {
		return ws.cfg
	}
	return ws.config
}

// httpIdleTimeoutFromConfig 计算 http.Server.IdleTimeout：-1 禁用返回 0，0 保留 60s 安全默认。
func httpIdleTimeoutFromConfig(cfg *WSConfig) time.Duration {
	if cfg == nil || cfg.IdleTimeout < 0 {
		return 0
	}
	if cfg.IdleTimeout > 0 {
		return time.Duration(cfg.IdleTimeout) * time.Second
	}
	return 60 * time.Second
}

// clientTimeoutFromConfig 计算 Client.TimeOut：<=0（含 -1 禁用）返回 0。
func clientTimeoutFromConfig(cfg *WSConfig) time.Duration {
	if cfg == nil || cfg.IdleTimeout <= 0 {
		return 0
	}
	return time.Duration(cfg.IdleTimeout) * time.Second
}

// nextConfigGeneration 返回全局递增的配置代次标识。
var configGenerationSeq atomic.Uint64

// 生成单调递增的内部配置代次，用于检测配置快照切换。
func nextConfigGeneration() uint64 {
	return configGenerationSeq.Add(1)
}

// configGeneration 返回当前 Server 配置快照的代次标识；手工构造（未经过
// applyConfigSnapshot）时按 Server 与当前 Config 指针惰性分配并缓存，配置指针
// 变化后视为新一代配置。nil 或未配置返回 0。
func (ws *Server) configGeneration() uint64 {
	if ws == nil {
		return 0
	}
	if ws.cfg != nil && ws.cfg.ConfigGeneration() != 0 {
		return ws.cfg.ConfigGeneration()
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return 0
	}
	if cfg.ConfigGeneration() != 0 {
		return cfg.ConfigGeneration()
	}
	ws.cfgGenMu.Lock()
	defer ws.cfgGenMu.Unlock()
	if ws.manualCfgPtr == cfg && ws.manualCfgGen != 0 {
		return ws.manualCfgGen
	}
	ws.manualCfgPtr = cfg
	ws.manualCfgGen = nextConfigGeneration()
	return ws.manualCfgGen
}

// applyConfigSnapshot 在 ServerOption 执行后重新规范化/校验 Server.Config 并生成新的内部快照，
// 同时同步受配置驱动的派生字段。创建完成后运行期再修改 Server.Config 不再影响内部快照。
func (ws *Server) applyConfigSnapshot() error {
	if ws == nil || ws.config == nil {
		return NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	normalized := ws.config.Clone()
	normalized.ApplyDefaults()
	if err := normalized.Validate(); err != nil {
		return err
	}
	normalized.SetConfigGeneration(nextConfigGeneration())
	ws.cfg = normalized
	ws.config = normalized.Clone()
	if parseSpaceManagerMode(normalized.SpaceManagerMode) != spaceManagerModeOff {
		ws.spaceAdapter()
	}
	ws.applyLogSampleConfig(normalized)
	ws.TimeOut = clientTimeoutFromConfig(normalized)
	ws.MaxConcurrentOnConnect = normalized.MaxConcurrentOnConnect
	if ws.MaxConcurrentOnConnect <= 0 {
		ws.MaxConcurrentOnConnect = defaultOnConnectConcurrency
	}
	if ws.HttpServer != nil {
		ws.HttpServer.Addr = normalized.Addr
		ws.HttpServer.IdleTimeout = httpIdleTimeoutFromConfig(normalized)
	}
	if isDefaultOriginChecker(ws.CheckOrigin) {
		if normalized.AllowAllOrigins {
			ws.CheckOrigin = allowAllOrigin
		} else {
			ws.CheckOrigin = checkSameOrigin
		}
	}
	return nil
}

// allowAllOrigin 默认允许所有来源的 CheckOrigin 实现。
func allowAllOrigin(*http.Request) bool { return true }

// isDefaultOriginChecker 判断 CheckOrigin 是否仍为框架默认实现（nil/同源/全放行）。
func isDefaultOriginChecker(fn func(*http.Request) bool) bool {
	if fn == nil {
		return true
	}
	p := reflect.ValueOf(fn).Pointer()
	return p == reflect.ValueOf(checkSameOrigin).Pointer() || p == reflect.ValueOf(allowAllOrigin).Pointer()
}

// checkSameOrigin 默认同源校验：无 Origin 头放行；存在时要求为合法 http/https/ws/wss
// 来源、非 "null"、Host 非空，并与请求 Host 在归一化默认端口后一致（忽略大小写）。
func checkSameOrigin(r *http.Request) bool {
	if r == nil {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(origin), "null") {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || u == nil || u.Opaque != "" || u.User != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "http", "https", "ws", "wss":
	default:
		return false
	}
	if u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return false
	}
	originHost := u.Hostname()
	if originHost == "" || r.Host == "" {
		return false
	}
	reqHost, reqPort, ok := splitRequestHost(r.Host)
	if !ok || reqHost == "" {
		return false
	}
	if !strings.EqualFold(originHost, reqHost) {
		return false
	}
	originPort := u.Port()
	defaultPort := defaultOriginPort(scheme)
	if originPort == "" {
		originPort = defaultPort
	}
	if reqPort == "" {
		return originPort == defaultPort
	}
	return originPort == reqPort
}

// defaultOriginPort 返回 scheme 对应默认端口。
func defaultOriginPort(scheme string) string {
	switch scheme {
	case "http", "ws":
		return "80"
	case "https", "wss":
		return "443"
	default:
		return ""
	}
}

// splitRequestHost 解析 r.Host，返回主机名与端口；非法 host 返回 false。
func splitRequestHost(hostport string) (string, string, bool) {
	if hostport == "" {
		return "", "", false
	}
	if host, port, err := net.SplitHostPort(hostport); err == nil {
		if host == "" || port == "" {
			return "", "", false
		}
		return host, port, true
	}
	// 无端口：可能是 host、[ipv6] 或裸 IPv6（r.Host 常规带方括号）。
	if strings.HasPrefix(hostport, "[") && strings.HasSuffix(hostport, "]") {
		host := strings.Trim(hostport, "[]")
		return host, "", host != ""
	}
	if strings.HasPrefix(hostport, "[") || strings.Contains(hostport, ":") {
		if ip, err := netip.ParseAddr(strings.Trim(hostport, "[]")); err == nil {
			return ip.String(), "", true
		}
		return "", "", false
	}
	return hostport, "", true
}

// handshakePrevalidateOK 是预校验 dummy Hijack 返回的哨兵文本：Upgrader 到达 Hijack
// 说明方法/头/Origin/Key 校验均已通过。
const handshakePrevalidateOK = "ws-handshake-prevalidate-passed"

// prevalidateWriter 仅用于借用 gorilla Upgrader 校验逻辑；Error 被替换为捕获钩子，
// 不会实际写响应；合法请求到达 Hijack 时返回哨兵错误以区分“校验通过”。
type prevalidateWriter struct{}

// Header 返回临时空头 map，仅满足 http.ResponseWriter 接口。
func (prevalidateWriter) Header() http.Header { return make(http.Header) }

// Write 吞掉预校验响应体写入并报告全部写入。
func (prevalidateWriter) Write(b []byte) (int, error) { return len(b), nil }

// WriteHeader 忽略预校验阶段的状态码写入。
func (prevalidateWriter) WriteHeader(int) {}

// Hijack 返回预校验哨兵错误，表示 Upgrader 已通过全部校验。
func (prevalidateWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, errors.New(handshakePrevalidateOK)
}

// prevalidateHandshake 复用 gorilla Upgrader 执行握手头/方法/Origin/Key 校验（不 Hijack）。
// 返回 status/reason；valid=true 表示全部校验通过。
func prevalidateHandshake(up websocket.Upgrader, r *http.Request) (status int, valid bool, reason error) {
	if r == nil {
		return http.StatusBadRequest, false, errors.New("nil request")
	}
	gotStatus := http.StatusBadRequest
	gotReason := errors.New("handshake prevalidation failed")
	pre := up
	pre.Error = func(_ http.ResponseWriter, _ *http.Request, st int, err error) {
		gotStatus = st
		gotReason = err
	}
	_, _ = pre.Upgrade(prevalidateWriter{}, r, nil)
	if gotReason != nil && gotReason.Error() == handshakePrevalidateOK {
		return 0, true, nil
	}
	return gotStatus, false, gotReason
}

// authTimeoutDuration 返回未认证连接的绝对认证超时（仅使用 AuthTimeoutSeconds）。
func (ws *Server) authTimeoutDuration() time.Duration {
	cfg := ws.configSnapshot()
	if cfg != nil && cfg.AuthTimeoutSeconds > 0 {
		return time.Duration(cfg.AuthTimeoutSeconds) * time.Second
	}
	return defaultAuthTimeout
}

// connectTimeoutDuration 返回 OnConnect 回调超时。
func (ws *Server) connectTimeoutDuration() time.Duration {
	cfg := ws.configSnapshot()
	if cfg != nil && cfg.ConnectTimeoutSeconds > 0 {
		return time.Duration(cfg.ConnectTimeoutSeconds) * time.Second
	}
	return 10 * time.Second
}

// isTLSConfigured 判断是否配置了 TLS/wss：自定义 tls.Config 优先，其次证书/私钥文件。
func (ws *Server) isTLSConfigured() bool {
	if ws.customTLSConfig() != nil {
		return true
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return false
	}
	return cfg.TLSCertFile != "" && cfg.TLSKeyFile != ""
}

// endpointScheme 根据 TLS/反代配置返回 ws 或 wss。
// TrustProxy 开启时仅当直连对端是可信代理（未显式配置 TrustedProxies 时默认仅回环）
// 才采信 X-Forwarded-Proto；支持多值/逗号列表并取最右非空值，非可信直连的 XFP 一律忽略。
func (ws *Server) endpointScheme(r *http.Request) string {
	if ws.isTLSConfigured() {
		return "wss"
	}
	if r != nil {
		if r.TLS != nil {
			return "wss"
		}
		cfg := ws.configSnapshot()
		if cfg != nil && cfg.TrustProxy {
			if !isTrustedProxyRequest(r, cfg) {
				return "ws"
			}
			if strings.EqualFold(forwardedProto(r.Header), "https") {
				return "wss"
			}
		}
	}
	return "ws"
}

// forwardedProto 解析 X-Forwarded-Proto，支持多值/逗号列表并取最靠近代理的值（最右非空）。
func forwardedProto(header http.Header) string {
	if header == nil {
		return ""
	}
	var values []string
	for _, line := range header.Values("X-Forwarded-Proto") {
		for _, part := range strings.Split(line, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				values = append(values, trimmed)
			}
		}
	}
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}

// isTrustedProxyRequest 判断请求直连对端是否为可信代理。
func isTrustedProxyRequest(r *http.Request, cfg *WSConfig) bool {
	if r == nil || cfg == nil || !cfg.TrustProxy {
		return false
	}
	direct := parseAddrHost(r.RemoteAddr)
	if !direct.IsValid() {
		return false
	}
	prefixes, ok := parseTrustedProxyPrefixesChecked(cfg)
	if !ok {
		// 配置解析失败 fail-closed：不信任任何代理，也不回退默认回环信任。
		return false
	}
	return isTrustedProxyAddr(direct, prefixes)
}

// nextClientID 生成客户端 ID，支持测试注入。
func (ws *Server) nextClientID() (int64, error) {
	if fn := ws.serverHooks.nextClientIDFn; fn != nil {
		return fn()
	}
	return ws.id.NextIDWithError()
}

// newClientUUID 生成客户端 UUID，支持测试注入。
func (ws *Server) newClientUUID() (string, error) {
	if fn := ws.serverHooks.newClientUUIDFn; fn != nil {
		return fn()
	}
	return idgen.NewUUIDStringWithError()
}

// newSnowflake 创建雪花 ID 生成器，支持测试注入。
func (ws *Server) newSnowflake(node int64) (*idgen.Snowflake, error) {
	if fn := ws.serverHooks.newSnowflakeFn; fn != nil {
		return fn(node)
	}
	return idgen.NewSnowflake(idgen.SnowflakeOptions{Node: node})
}

// newPool 创建任务池，支持测试注入。
func (ws *Server) newPool(opts pool.Options) (*pool.Pool, error) {
	if fn := ws.serverHooks.newPoolFn; fn != nil {
		return fn(opts)
	}
	return pool.New(opts)
}

// listen 创建 TCP/TLS 监听，支持测试注入。
func (ws *Server) listen(network, address string) (net.Listener, error) {
	if fn := ws.serverHooks.listenFn; fn != nil {
		return fn(network, address)
	}
	if tlsCfg := ws.customTLSConfig(); tlsCfg != nil {
		return tls.Listen(network, address, tlsCfg)
	}
	cfg := ws.configSnapshot()
	if cfg != nil && cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		tlsCfg, err := ws.fileTLSConfig(cfg)
		if err != nil {
			return nil, err
		}
		return tls.Listen(network, address, tlsCfg)
	}
	return net.Listen(network, address)
}

// checkHeartbeat 执行心跳检查，支持测试注入。
func (ws *Server) checkHeartbeat() error {
	if fn := ws.serverHooks.heartbeatCheckFn; fn != nil {
		return fn(ws)
	}
	return ws.CheckHeartbeat()
}

// reserveSharedFrameBudget 统一全局共享帧预算预留入口：测试注入 hook 优先，
// nil 时执行正常全局预算 CAS；热路径只在此处判空。
func (ws *Server) reserveSharedFrameBudget(size int64) (bool, bool) {
	if hook := ws.serverHooks.frameBudgetReserveHook; hook != nil {
		return hook(size)
	}
	return ws.reserveGlobalQueuedBytesCharged(size)
}

// logTimeFn 返回限频日志时间注入函数（nil 表示使用真实时间，由限频 helper 统一回退）。
func (ws *Server) logTimeFn() func() time.Time {
	return ws.serverHooks.logNow
}

// registryEpochValue 返回注册表变更代数：有 registry 时实时读取 owner，
// 仅无 registry 的遗留/手工路径回退本地原子计数。
func (ws *Server) registryEpochValue() uint64 {
	if reg := ws.registry; reg != nil {
		return reg.Epoch()
	}
	return ws.legacyRegistryEpoch.Load()
}

// isStoppingOrStopped 判断服务器是否正在停止或已停止。
func (ws *Server) isStoppingOrStopped() bool {
	if ws == nil {
		return false
	}
	state := ws.stateValue()
	return state == serverStateStopping || state == serverStateStopped
}

// parseTrustedProxyPrefixesChecked 解析可信代理列表并返回是否合法。
// 空配置返回 (nil, true)（由 isTrustedProxyAddr 按安全默认仅信任回环）；
// 解析失败返回 (nil, false)，调用方必须 fail-closed。
func parseTrustedProxyPrefixesChecked(cfg *WSConfig) ([]netip.Prefix, bool) {
	if cfg == nil || len(cfg.TrustedProxies) == 0 {
		return nil, true
	}
	prefixes, err := parseTrustedProxyPrefixes(cfg.TrustedProxies)
	if err != nil {
		return nil, false
	}
	return prefixes, true
}

// 判断地址是否命中可信代理前缀列表（IPv4/IPv6 映射已归一化）。
func isTrustedProxyAddr(addr netip.Addr, prefixes []netip.Prefix) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	if len(prefixes) == 0 {
		// 安全默认：未显式配置可信代理时仅信任回环代理。
		return addr.IsLoopback()
	}
	for _, prefix := range prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// 从 remoteAddr（ip:port 或裸 ip）提取可解析 IP，失败返回无效 Addr。
func parseAddrHost(remoteAddr string) netip.Addr {
	if remoteAddr == "" {
		return netip.Addr{}
	}
	host := remoteAddr
	if h, _, err := net.SplitHostPort(remoteAddr); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

// canonicalRemoteAddr 将可解析的 host:port 规范化为 net.JoinHostPort(canonical IP, port)：
// IPv4-mapped IPv6 归一化为 IPv4，IPv6 使用标准压缩形式并保留方括号；无法解析时保持原值。
func canonicalRemoteAddr(addr string) string {
	ip, port, ok := parseRemoteHostPort(addr)
	if !ok {
		return addr
	}
	return net.JoinHostPort(ip, port)
}

// resolveRemoteAddr 解析客户端有效地址与真实对端地址。
// v2 契约：真实对端与未改写有效地址统一为规范化 host:port（IPv4-mapped 归一化）；
// 命中可信代理 XFF 时有效地址为规范化裸 IP（规范化 IP 格式，无端口，因代理不携带客户端源端口）；
// 无法解析的输入保持原值用于诊断。
// TrustProxy 开启时仅当直连对端是可信代理（默认仅回环）才解析 XFF，
// 并从右向左跳过可信代理取首个不可信地址，避免信任伪造的最左元素。
func resolveRemoteAddr(r *http.Request, cfg *WSConfig) (effective string, realAddr string) {
	if r == nil {
		return "", ""
	}
	realAddr = canonicalRemoteAddr(r.RemoteAddr)
	effective = realAddr
	if cfg == nil || !cfg.TrustProxy {
		return effective, realAddr
	}
	direct := parseAddrHost(r.RemoteAddr)
	if !direct.IsValid() {
		return effective, realAddr
	}
	prefixes, ok := parseTrustedProxyPrefixesChecked(cfg)
	if !ok {
		return effective, realAddr
	}
	if !isTrustedProxyAddr(direct, prefixes) {
		return effective, realAddr
	}
	var values []string
	for _, header := range r.Header.Values("X-Forwarded-For") {
		for _, part := range strings.Split(header, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				values = append(values, trimmed)
			}
		}
	}
	if len(values) == 0 {
		return effective, realAddr
	}
	chain := make([]netip.Addr, 0, len(values))
	for _, value := range values {
		addr, err := netip.ParseAddr(value)
		if err != nil {
			// 任一地址非法则放弃整条链，避免绕过校验。
			return effective, realAddr
		}
		chain = append(chain, addr.Unmap())
	}
	for i := len(chain) - 1; i >= 0; i-- {
		if isTrustedProxyAddr(chain[i], prefixes) {
			continue
		}
		return chain[i].String(), realAddr
	}
	// 全链路均为可信代理时不得信任最左（易伪造）值：统一回退真实对端。
	return realAddr, realAddr
}

// registryCapacityFromConfig 返回注册表容量上限；nil/非正/超出平台配额范围按无限制处理。
func registryCapacityFromConfig(cfg *WSConfig) int {
	if cfg == nil || cfg.MaxConnections <= 0 || cfg.MaxConnections > internalregistry.MaxReservations {
		return 0
	}
	return cfg.MaxConnections
}

// ensureRegistryLocked 在 ServerMutex 写锁下惰性创建注册表；Epoch/token/Pending
// 均直接由 registry owner 实时提供，不再维护根包镜像。
func (ws *Server) ensureRegistryLocked(cfg *WSConfig) *internalregistry.Registry {
	if ws.registry == nil {
		reg, _ := internalregistry.New(registryCapacityFromConfig(cfg))
		ws.registry = reg
	}
	return ws.registry
}

// syncRegistryCapacityLocked 在 ServerMutex 写锁下把 MaxConnections 同步为 registry 容量。
func (ws *Server) syncRegistryCapacityLocked(reg *internalregistry.Registry, cfg *WSConfig) {
	_ = reg.SetMax(registryCapacityFromConfig(cfg))
}

// pendingConnectionsLocked 返回未决连接预留数量；registry 存在时以其为权威。
func (ws *Server) pendingConnectionsLocked() int {
	if ws.registry != nil {
		return ws.registry.Pending()
	}
	return ws.legacyPendingConns
}

// clientOwnerTag 将 *Client 指针身份映射为 registry owner 标签（保留 CAS 指针语义）。
func clientOwnerTag(c *Client) uint64 {
	if c == nil {
		return 0
	}
	return uint64(reflect.ValueOf(c).Pointer())
}

// reserveConn 兼容入口：原子预留连接配额并把凭证记入兼容队列，供无凭证释放回收。
func (ws *Server) reserveConn() error {
	_, err := ws.reserveConnLocked(true)
	return err
}

// reserveConnCredential 原子预留连接配额并返回贯穿 Upgrade->tryRegister 的凭证。
func (ws *Server) reserveConnCredential() (internalregistry.Reservation, error) {
	return ws.reserveConnLocked(false)
}

// reserveConnLocked 在 ServerMutex/state/MaxConnections 同一事务内通过 registry 预留配额。
func (ws *Server) reserveConnLocked(legacy bool) (internalregistry.Reservation, error) {
	lock := ws.serverLock()
	lock.Lock()
	defer lock.Unlock()
	if state := ws.stateValue(); state == serverStateStopping || state == serverStateStopped {
		return internalregistry.Reservation{}, ErrServerClosed
	}
	cfg := ws.configSnapshot()
	reg := ws.ensureRegistryLocked(cfg)
	ws.syncRegistryCapacityLocked(reg, cfg)
	total := ws.pendingConnectionsLocked()
	if ws.clients != nil {
		total += ws.clients.Len()
	}
	if cfg != nil && cfg.MaxConnections > 0 && total >= cfg.MaxConnections {
		return internalregistry.Reservation{}, ErrConnectionLimit
	}
	res, err := reg.Reserve()
	if err != nil {
		mapped := ErrConnectionLimit
		if errors.Is(err, internalregistry.ErrAdmissionClosed) {
			mapped = ErrServerClosed
		}
		return internalregistry.Reservation{}, mapped
	}
	if legacy {
		ws.connReservations = append(ws.connReservations, res)
	}
	ws.inFlight.add()
	return res, nil
}

// releaseConnReservation 释放兼容入口预留的凭证。
func (ws *Server) releaseConnReservation() {
	lock := ws.serverLock()
	lock.Lock()
	defer lock.Unlock()
	if ws.registry != nil && len(ws.connReservations) > 0 {
		last := len(ws.connReservations) - 1
		res := ws.connReservations[last]
		ws.connReservations = ws.connReservations[:last]
		ws.releaseConnReservationLocked(res)
		return
	}
	ws.releaseConnReservationLocked(internalregistry.Reservation{})
}

// releaseConnReservationCredential 按凭证释放 Upgrade 流程中尚未消费的预留。
func (ws *Server) releaseConnReservationCredential(res internalregistry.Reservation) {
	lock := ws.serverLock()
	lock.Lock()
	defer lock.Unlock()
	ws.releaseConnReservationLocked(res)
}

// releaseConnReservationLocked 在 ServerMutex 写锁下归还预留；registry 路径直接
// 释放 owner 凭证，遗留无 registry 路径才递减本地回退计数。
func (ws *Server) releaseConnReservationLocked(res internalregistry.Reservation) {
	if ws.registry != nil {
		_ = ws.registry.ReleaseReservation(res)
		return
	}
	if ws.legacyPendingConns > 0 {
		ws.legacyPendingConns--
	}
}

// safeBuildTransport 为请求构建 Transport 并注入上下文。
func (ws *Server) buildTransport(r *http.Request) *Transport {
	if r == nil {
		return nil
	}
	scheme := ws.endpointScheme(r)
	return newTransport(
		scheme+"://"+r.Host+r.URL.Path,
		r.Method+" "+r.URL.Path,
		r.Header.Clone(),
		nil,
		r,
		r.URL.Path,
	)
}

// ensureTransport 复用上下文中的 Transport，否则新建并注入请求上下文。
func (ws *Server) ensureTransport(r *http.Request) (*Transport, *http.Request) {
	if r == nil {
		return nil, nil
	}
	if tr, ok := FromServerContext(r.Context()); ok {
		if existing, ok := tr.(*Transport); ok && existing != nil {
			// 复用已有 Transport 时按当前请求刷新 RequestHeader/Endpoint/PathTemplate 与 request，
			// 保留自定义 operation 与 ReplyHeader（中间件改写请求后字段保持一致）。
			scheme := ws.endpointScheme(r)
			endpoint := scheme + "://" + r.Host + r.URL.Path
			pathTemplate := r.URL.Path
			defaultOperation := r.Method + " " + pathTemplate
			existing.RefreshHandshake(endpoint, pathTemplate, r.Header.Clone(), r, defaultOperation)
			return existing, r
		}
	}
	tr := ws.buildTransport(r)
	req := r.WithContext(NewServerContext(r.Context(), tr))
	tr.SetRequest(req)
	return tr, req
}

// invokeOnConnect 在超时与有界并发约束下执行 OnConnect 回调，panic 隔离并计入在途任务。
// 先校验请求再获取槽位；超时后释放在途记账与槽位并计入残留计数，仅在残留未超过上限时
// 允许新连接，避免不可控回调无限积累或永久耗尽槽位。
func (ws *Server) invokeOnConnect(r *http.Request, client *Client) error {
	if r == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "request is nil", nil)
	}
	sem, ok := ws.acquireOnConnectSlot()
	if !ok {
		return ErrOnConnectConcurrency
	}
	combined := ws.onConnectCombinedQuotaEnabled()
	timeout := ws.connectTimeoutDuration()
	ctx := r.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
		r = r.WithContext(ctx)
	}
	done := make(chan error, 1)
	ws.inFlight.add()
	var released atomic.Bool
	var mu sync.Mutex
	finished := false
	abandoned := false
	go func() {
		gid := ws.callbackGoroutines.enter()
		defer ws.callbackGoroutines.leave(gid)
		cbErr, panicErr := runUserCallbackErr(ws.loggerOrDefault(), "Server.OnConnect", func() error {
			return ws.OnConnect(r, client)
		})
		if panicErr != nil {
			cbErr = panicErr
		}
		mu.Lock()
		wasAbandoned := abandoned
		finished = true
		if wasAbandoned {
			ws.onConnectResidual.Add(-1)
			if combined {
				ws.onConnectCombined.Add(-1)
			}
		}
		mu.Unlock()
		if wasAbandoned {
			return
		}
		// 先释放槽位与在途计数再投递结果，保证调用方返回时资源已归还。
		ws.releaseOnConnectSlot(sem, &released)
		if combined {
			ws.onConnectCombined.Add(-1)
		}
		done <- cbErr
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		mu.Lock()
		if finished {
			// 回调已完成并提交结果（仅余释放/投递）：等待同一结果而非误报超时。
			mu.Unlock()
			return <-done
		}
		abandoned = true
		ws.onConnectTimeouts.Add(1)
		ws.onConnectResidual.Add(1)
		mu.Unlock()
		ws.releaseOnConnectSlot(sem, &released)
		return fmt.Errorf("on connect timeout: %w", ctx.Err())
	}
}

// releaseOnConnectSlot 幂等归还 OnConnect 并发槽位与在途计数（回调完成与超时分支二选一归还）。
func (ws *Server) releaseOnConnectSlot(sem chan struct{}, released *atomic.Bool) {
	if released.CompareAndSwap(false, true) {
		<-sem
		ws.inFlight.done()
	}
}

// acquireOnConnectSlot 尝试获取 OnConnect 并发槽位（Upgrade 已成功后的连接初始化阶段），
// 不阻塞调用；并发或残留回调达到上限时返回 false（由调用方记录日志并关闭已升级连接）。
func (ws *Server) acquireOnConnectSlot() (chan struct{}, bool) {
	sem, limit := ws.onConnectSemaphore()
	if ws.onConnectCombinedQuotaEnabled() {
		if !reserveCombinedCallbackQuota(&ws.onConnectCombined, limit) {
			return nil, false
		}
		select {
		case sem <- struct{}{}:
			return sem, true
		default:
			ws.onConnectCombined.Add(-1)
			return nil, false
		}
	}
	if ws.onConnectResidual.Load() >= int64(limit) {
		return nil, false
	}
	select {
	case sem <- struct{}{}:
		return sem, true
	default:
		return nil, false
	}
}

// onConnectCombinedQuotaEnabled 返回是否启用 OnConnect/OnAuth 的 active+residual 合并配额
// （默认开启；显式关闭配置回退旧的分开检查行为）。
func (ws *Server) onConnectCombinedQuotaEnabled() bool {
	cfg := ws.configSnapshot()
	return cfg != nil && cfg.OnConnectCombinedQuotaEnabled()
}

// reserveCombinedCallbackQuota 原子预留一个 active+residual 合并配额；
// 超过 limit 时回滚并返回 false。
func reserveCombinedCallbackQuota(counter *atomic.Int64, limit int) bool {
	if counter.Add(1) > int64(limit) {
		counter.Add(-1)
		return false
	}
	return true
}

// 惰性初始化并返回 OnConnect 并发信号量及其容量（<=0 时使用默认并发上限）。
func (ws *Server) onConnectSemaphore() (chan struct{}, int) {
	ws.onConnectMu.Lock()
	defer ws.onConnectMu.Unlock()
	if ws.onConnectSem == nil {
		limit := ws.MaxConcurrentOnConnect
		if limit <= 0 {
			limit = defaultOnConnectConcurrency
		}
		ws.onConnectSem = make(chan struct{}, limit)
	}
	return ws.onConnectSem, cap(ws.onConnectSem)
}

// acquireAuthSlot 尝试获取 OnAuth 并发槽位；残留超时回调达到上限时拒绝。
func (ws *Server) acquireAuthSlot() (chan struct{}, bool) {
	if ws == nil {
		return nil, false
	}
	ws.authMu.Lock()
	if ws.authSem == nil {
		limit := ws.MaxConcurrentOnConnect
		if limit <= 0 {
			limit = defaultOnConnectConcurrency
		}
		ws.authSem = make(chan struct{}, limit)
	}
	sem := ws.authSem
	limit := cap(sem)
	ws.authMu.Unlock()
	if ws.onConnectCombinedQuotaEnabled() {
		if !reserveCombinedCallbackQuota(&ws.authCombined, limit) {
			return nil, false
		}
		select {
		case sem <- struct{}{}:
			return sem, true
		default:
			ws.authCombined.Add(-1)
			return nil, false
		}
	}
	if ws.authResidual.Load() >= int64(limit) {
		return nil, false
	}
	select {
	case sem <- struct{}{}:
		return sem, true
	default:
		return nil, false
	}
}

// runServerCallback 在记录当前回调 goroutine 的情况下执行无返回值服务器用户回调。
func (ws *Server) runServerCallback(where string, fn func()) error {
	return ws.runServerCallbackWithGID(where, currentGoroutineID(), fn)
}

// runServerCallbackErr 在记录当前回调 goroutine 的情况下执行返回 error 的服务器用户回调。
func (ws *Server) runServerCallbackErr(where string, fn func() error) (error, error) {
	return ws.runServerCallbackErrWithGID(where, currentGoroutineID(), fn)
}

// runServerCallbackWithGID 使用调用方已缓存的 goroutine ID 记录回调上下文，避免热路径 runtime.Stack。
func (ws *Server) runServerCallbackWithGID(where string, gid uint64, fn func()) error {
	gid = ws.callbackGoroutines.add(gid)
	defer ws.callbackGoroutines.leave(gid)
	return runUserCallback(ws.loggerOrDefault(), where, fn)
}

// runServerCallbackErrWithGID 使用调用方已缓存的 goroutine ID 执行返回 error 的服务器用户回调。
func (ws *Server) runServerCallbackErrWithGID(where string, gid uint64, fn func() error) (error, error) {
	gid = ws.callbackGoroutines.add(gid)
	defer ws.callbackGoroutines.leave(gid)
	return runUserCallbackErr(ws.loggerOrDefault(), where, fn)
}

// inUserCallback 判断当前 goroutine 是否正在执行该服务器的用户回调。
func (ws *Server) inUserCallback() bool {
	return ws != nil && ws.callbackGoroutines.contains(currentGoroutineID())
}

// acquireUpgradeSlot 非阻塞尝试获取升级准入槽位（仅在 MaxConcurrentUpgrades > 0 时启用）。
// 返回 nil 且 ok=true 表示未配置限制（默认 0，行为完全不变）；达到上限时返回 ok=false，
// 由升级入口快速返回 503，不等待、不占用连接配额/OnHandshake。
func (ws *Server) acquireUpgradeSlot() (chan struct{}, bool) {
	if ws == nil {
		return nil, true
	}
	limit := 0
	if cfg := ws.configSnapshot(); cfg != nil {
		limit = cfg.MaxConcurrentUpgrades
	}
	if limit <= 0 {
		return nil, true
	}
	ws.upgradeSemOnce.Do(func() {
		ws.upgradeSem = make(chan struct{}, limit)
	})
	sem := ws.upgradeSem
	if sem == nil {
		return nil, true
	}
	select {
	case sem <- struct{}{}:
		return sem, true
	default:
		return nil, false
	}
}

// releaseUpgradeSlot 归还 acquireUpgradeSlot 获取的槽位；nil 槽位为无限制模式空操作。
func releaseUpgradeSlot(sem chan struct{}) {
	if sem != nil {
		<-sem
	}
}

// upgradeAdmissionPrecheck 非预留地检查 Server 状态与当前连接容量，用于在握手校验前
// 保留 stopped/connection-limit 的既有响应语义；不修改配额、inFlight 或 Transport。
func (ws *Server) upgradeAdmissionPrecheck() error {
	lock := ws.serverLock()
	lock.Lock()
	defer lock.Unlock()
	if state := ws.stateValue(); state == serverStateStopping || state == serverStateStopped {
		return ErrServerClosed
	}
	cfg := ws.configSnapshot()
	total := ws.pendingConnectionsLocked()
	if ws.clients != nil {
		total += ws.clients.Len()
	}
	if cfg != nil && cfg.MaxConnections > 0 && total >= cfg.MaxConnections {
		return ErrConnectionLimit
	}
	return nil
}

// upgrade http 升级为 websocket。
func (ws *Server) upgradeHTTP(w http.ResponseWriter, r *http.Request, setRequest func(*http.Request)) {
	var wsConn *websocket.Conn
	var client *Client
	var err error
	var reservation internalregistry.Reservation
	reserved := false
	inFlightAdded := false
	defer func() {
		if err := recover(); err != nil {
			args := []any{"error", err, "stack", string(debug.Stack())}
			safeLogError(ws.loggerOrDefault(), "upgrade panic recovered", appendClientTraceLogArgs(args, client)...)
			closeUpgradeConnection(client, wsConn)
			if wsConn == nil {
				writeHTTPString(w, http.StatusInternalServerError, "Internal server error")
			}
		}
		if reserved {
			ws.releaseConnReservationCredential(reservation)
		}
		if inFlightAdded {
			ws.inFlight.done()
		}
	}()

	if cfg := ws.configSnapshot(); cfg != nil && cfg.RequireTLS && !ws.requestSatisfiesTLS(r) {
		writeHTTPString(w, http.StatusForbidden, "tls required")
		return
	}
	if r == nil {
		writeHTTPString(w, http.StatusInternalServerError, "Internal server error")
		return
	}
	// 预检查状态/容量以保留既有响应语义，但不预留配额、不增加 inFlight。
	if err := ws.upgradeAdmissionPrecheck(); err != nil {
		if errors.Is(err, ErrConnectionLimit) {
			writeHTTPString(w, http.StatusServiceUnavailable, "connection limit reached")
		} else {
			writeHTTPString(w, http.StatusServiceUnavailable, "server stopped")
		}
		return
	}

	up := upgrader
	if ws.Upgrader != nil {
		up = *ws.Upgrader
	}
	if up.CheckOrigin == nil {
		if ws.CheckOrigin != nil {
			up.CheckOrigin = ws.CheckOrigin
		} else {
			up.CheckOrigin = checkSameOrigin
		}
	}

	// 先完成握手合法性预校验（方法/Connection/Upgrade/Sec-WebSocket-*/CheckOrigin），
	// 非法请求不占用配额/inFlight、不创建 Transport、不触发 OnHandshake。
	if r.Header.Get("Upgrade") == "" {
		writeHTTPString(w, http.StatusBadRequest, "")
		return
	}
	if status, ok, reason := prevalidateHandshake(up, r); !ok {
		if up.Error != nil {
			up.Error(w, r, status, reason)
		} else {
			w.Header().Set("Sec-Websocket-Version", "13")
			writeHTTPString(w, status, "")
		}
		return
	}

	// 握手预校验通过后再申请升级准入槽位：非法请求保持原有 4xx 语义且不占用槽位；
	// 槽位先于连接配额预留与 OnHandshake 获取，超限时快速 503 拒绝，不排队等待。
	upgradeSem, ok := ws.acquireUpgradeSlot()
	if !ok {
		w.Header().Set("Retry-After", "1")
		writeHTTPString(w, http.StatusServiceUnavailable, "upgrade concurrency limit reached")
		return
	}
	if upgradeSem != nil {
		defer releaseUpgradeSlot(upgradeSem)
	}

	reservation, err = ws.reserveConnCredential()
	if err != nil {
		if errors.Is(err, ErrConnectionLimit) {
			writeHTTPString(w, http.StatusServiceUnavailable, "connection limit reached")
		} else {
			writeHTTPString(w, http.StatusServiceUnavailable, "server stopped")
		}
		return
	}
	reserved = true
	inFlightAdded = true

	req := r
	// 确保 Transport 已注入上下文并复用同一 ReplyHeader map 作为握手响应头。
	tr, reqWithTransport := ws.ensureTransport(req)
	if tr != nil && reqWithTransport != nil {
		req = reqWithTransport
		if setRequest != nil {
			setRequest(req)
		}
	}
	var responseHeader http.Header
	if tr != nil {
		if ws.OnHandshake != nil {
			if err := ws.invokeOnHandshake(req, tr); err != nil {
				if errors.Is(err, callbackcontrol.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
					writeHTTPString(w, http.StatusGatewayTimeout, "handshake callback timeout")
				} else {
					writeHTTPString(w, http.StatusServiceUnavailable, "handshake callback rejected")
				}
				return
			}
		}
		responseHeader = tr.ReplyHeaderHTTP()
		tr.SetRequest(req)
	}

	// CheckOrigin 已在预校验阶段执行，最终 Upgrade 不再重复触发用户回调。
	up.CheckOrigin = allowAllOrigin
	// 升级连接
	wsConn, err = up.Upgrade(w, req, responseHeader)
	if err != nil {
		safeLogError(ws.loggerOrDefault(), "upgrade websocket failed", "error", err)
		return
	}

	cfg := ws.configSnapshot()
	if cfg != nil && cfg.MaxMessageSize > 0 {
		readLimit := cfg.MaxMessageSize
		if cfg.MalformedFramePolicy == "default" || cfg.MalformedFramePolicy == "lenient" {
			// 放宽 gorilla 读上限，让略超限帧进入 malformed 策略处理（strict 保持原上限）。
			readLimit += protocol.ReadLimitOverhead
		}
		wsConn.SetReadLimit(readLimit)
	}

	// 生成客户端标识，失败时关闭连接避免使用无效 ID 注册
	clientID, err := ws.nextClientID()
	if err != nil {
		safeLogError(ws.loggerOrDefault(), "generate client id failed", "error", err)
		_ = wsConn.Close()
		return
	}
	clientUUID, err := ws.newClientUUID()
	if err != nil {
		safeLogError(ws.loggerOrDefault(), "generate client uuid failed", "error", err)
		_ = wsConn.Close()
		return
	}

	// 初始化websocket客户端
	client = NewWebSocketClient(clientID, clientUUID, req.URL.Path, CLIENT_TYPE_UNKONE, wsConn, ws)
	client.WSServer = ws

	// 解析入站 traceparent（缺失/非法/不支持版本静默忽略，不影响升级）；在暴露给 OnConnect/注册前写入。
	client.setInboundTraceparent(req.Header.Get("Traceparent"))

	// 解析远程连接地址（可信代理校验）并写入 Identity owner 与兼容投影。
	addr, realAddr := resolveRemoteAddr(req, cfg)
	client.setIdentityLocation(addr, realAddr, req.URL.Path)

	// 触发连接事件（可配置超时，panic/错误路径会正确释放配额与在途计数）
	if ws.OnConnect != nil {
		if err := ws.invokeOnConnect(req, client); err != nil {
			args := []any{"error", err}
			safeLogError(ws.loggerOrDefault(), "on connect failed", appendClientTraceLogArgs(args, client)...)
			_ = client.closeInternal(false)
			return
		}
	}
	// OnConnect 成功返回后再设置绝对认证截止时间，避免合法慢 OnConnect 侵蚀认证预算。
	authDeadline := ws.heartbeatNow().wall.Add(ws.authTimeoutDuration())
	client.setAuthDeadline(authDeadline)
	if client.isAuth() {
		client.refreshReadDeadline(wsConn)
	} else {
		_ = wsConn.SetReadDeadline(client.authReadDeadline())
	}

	// 加锁检查并注册客户端；注册成功后消费配额，再在锁外启动读取协程。
	if !ws.tryRegisterClientCredential(client, reservation) {
		_ = client.closeInternal(false)
		return
	}
	reserved = false
	client.Listen()
}

// closeUpgradeConnection 在 Upgrade panic 后清理已创建的客户端或底层连接。
func closeUpgradeConnection(client *Client, wsConn *websocket.Conn) {
	if client != nil {
		_ = client.closeInternal(false)
		return
	}
	if wsConn != nil {
		_ = wsConn.Close()
	}
}

// tryRegisterClient 兼容入口：无显式预留凭证时自动复用兼容队列/直接注册。
func (ws *Server) tryRegisterClient(client *Client) bool {
	return ws.tryRegisterClientReserved(client, internalregistry.Reservation{}, false)
}

// tryRegisterClientCredential 使用 Upgrade 预留凭证在 ServerMutex 事务内完成注册。
func (ws *Server) tryRegisterClientCredential(client *Client, res internalregistry.Reservation) bool {
	return ws.tryRegisterClientReserved(client, res, true)
}

// tryRegisterClientReserved 在 ServerMutex 保护下完成状态/上限检查、registry 注册与 live Map 同步。
func (ws *Server) tryRegisterClientReserved(client *Client, res internalregistry.Reservation, hasReservation bool) bool {
	lock := ws.serverLock()
	lock.Lock()
	defer lock.Unlock()
	state := ws.stateValue()
	if ws.clients == nil || state == serverStateStopping || state == serverStateStopped {
		return false
	}
	if client == nil || client.isClosedStatus(client.getStatus()) {
		return false
	}
	cfg := ws.configSnapshot()
	reg := ws.ensureRegistryLocked(cfg)
	ws.syncRegistryCapacityLocked(reg, cfg)
	pending := ws.pendingConnectionsLocked()
	if cfg != nil && cfg.MaxConnections > 0 && ws.clients.Len()+pending > cfg.MaxConnections {
		return false
	}
	legacyPopped := false
	if !hasReservation {
		if n := len(ws.connReservations); n > 0 {
			res = ws.connReservations[n-1]
			ws.connReservations = ws.connReservations[:n-1]
			hasReservation = true
			legacyPopped = true
		}
	}
	nowInfo := ws.heartbeatNow()
	var resPtr *internalregistry.Reservation
	if hasReservation {
		resPtr = &res
	}
	token, err := ws.registerRegistryEntryLocked(client, resPtr, nowInfo)
	if err != nil {
		if legacyPopped {
			ws.connReservations = append(ws.connReservations, res)
		}
		return false
	}
	if !ws.clients.Insert(client.ID, client) {
		_, _ = reg.CompareAndDelete(client.ID, clientOwnerTag(client))
		if legacyPopped {
			if newRes, reserveErr := reg.Reserve(); reserveErr == nil {
				ws.connReservations = append(ws.connReservations, newRes)
			}
		}
		return false
	}
	// 注册成功后同步客户端 token 投影、心跳索引与 pending 计数（读取协程由 Upgrade 锁外启动）。
	client.connState.SetRegistrationToken(token)
	ws.addClientToIndexLocked(client, token, nowInfo.wall, nowInfo.rel)
	return true
}

// SetData 设置Map中存储的数据。
func (ws *Server) SetData(key any, value any) {
	if ws == nil || ws.data == nil || key == nil {
		return
	}
	strKey, ok := key.(string)
	if !ok {
		return
	}

	ws.data.Set(strKey, value)
}

// GetData 获取Map中存储的数据。
func (ws *Server) GetData(key any) any {
	if ws == nil || ws.data == nil || key == nil {
		return nil
	}
	strKey, ok := key.(string)
	if !ok {
		return nil
	}

	data, _ := ws.data.Get(strKey)
	return data
}

// reportError 安全地触发服务器错误事件；OnError panic 不会击穿 goroutine。
func (ws *Server) reportError(err error) {
	if ws == nil || err == nil {
		return
	}
	ws.reportErrorWithGID(err, currentGoroutineID())
}

// reportErrorWithGID 使用已缓存的 goroutine ID 触发服务器错误事件。
func (ws *Server) reportErrorWithGID(err error, gid uint64) {
	if ws == nil || err == nil {
		return
	}
	if handler := ws.OnError; handler != nil {
		_ = ws.runServerCallbackWithGID("Server.OnError", gid, func() {
			handler(err)
		})
		return
	}
	safeLogError(ws.loggerOrDefault(), "server error", "error", err)
}

// Addr 返回实际监听地址。
func (ws *Server) Addr() string {
	if ws == nil {
		return ""
	}
	ws.addrMu.RLock()
	defer ws.addrMu.RUnlock()
	return ws.addr
}

// Start 开始监听并启动心跳。
func (ws *Server) Start(ctx context.Context) error {
	return ws.start(ctx, false)
}

// StartHandlerOnly 启动 Server 生命周期（状态机、心跳、Stop/清理），但不绑定网络监听，
// 不启动内部 HttpServer.Serve 与 TLS 证书 watcher；Addr() 在 handler-only 模式保持空字符串，
// Endpoint() 返回状态错误（无监听端点）。
// 仍执行与 Start 相同的配置校验（含 Addr 非空、HttpServer 非空、TLS 证书文件校验）。
func (ws *Server) StartHandlerOnly(ctx context.Context) error {
	return ws.start(ctx, true)
}

// start 是 Start 与 StartHandlerOnly 的共享实现。handlerOnly=true 时跳过监听绑定、
// 内部 HttpServer.Serve goroutine 与 TLS 证书文件 watcher。
func (ws *Server) start(ctx context.Context, handlerOnly bool) error {
	if ws == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	if ctx == nil {
		ctx = ws.BaseContex
	}
	if ctx == nil {
		ctx = context.Background()
	}

	ws.startMu.Lock()
	defer ws.startMu.Unlock()

	lc := ws.lc()
	if lc.IsRunning() {
		return ErrServerAlreadyStarted
	}
	if lc.IsStoppingOrStopped() {
		return ErrServerClosed
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	if ws.cfg == nil {
		directMaxConc := ws.MaxConcurrentOnConnect
		directTimeout := ws.TimeOut
		// 手工构造 Server：规范化内部快照并同步 CheckOrigin/IdleTimeout/MaxConcurrent/TimeOut 等派生字段。
		if err := ws.applyConfigSnapshot(); err != nil {
			return err
		}
		if directMaxConc > 0 {
			ws.MaxConcurrentOnConnect = directMaxConc
		}
		if directTimeout > 0 {
			ws.TimeOut = directTimeout
		}
		cfg = ws.cfg
	} else if err := cfg.Validate(); err != nil {
		return err
	}
	ws.applyLogSampleConfig(cfg)
	if ws.HttpServer == nil {
		return NewError(ErrorCategoryServer, ErrorCodeState, "http server is nil", nil)
	}
	if ws.stopCh == nil {
		ws.stopCh = make(chan struct{})
	}
	if ws.wg == nil {
		ws.wg = new(sync.WaitGroup)
	}

	var ln net.Listener
	if !handlerOnly {
		// 同步绑定端口，确保启动错误能够返回
		var err error
		ln, err = ws.listen("tcp", cfg.Addr)
		if err != nil {
			return err
		}
	}
	lock := ws.serverLock()
	lock.Lock()
	ws.addrMu.Lock()
	if handlerOnly {
		ws.addr = ""
	} else {
		ws.addr = ln.Addr().String()
	}
	ws.addrMu.Unlock()
	if err := lc.Start(); err != nil {
		lock.Unlock()
		if !handlerOnly && ln != nil {
			_ = ln.Close()
			ws.addrMu.Lock()
			ws.addr = ""
			ws.addrMu.Unlock()
		}
		switch {
		case errors.Is(err, serverstate.ErrAlreadyStarted):
			return ErrServerAlreadyStarted
		case errors.Is(err, serverstate.ErrClosed):
			return ErrServerClosed
		default:
			return NewError(ErrorCategoryServer, ErrorCodeState, "server state invalid", err)
		}
	}
	lock.Unlock()
	ws.handlerOnly.Store(handlerOnly)
	faultpoint.Trigger(faultpoint.PointStateTransition)

	startupProfile := ws.startupPerformanceProfile()
	ws.loggerOrDefault().Info("server performance profile",
		append(startupProfile.logArgs(), logsample.KeepAttr())...)

	if !handlerOnly {
		ws.wg.Add(1)
		go func() {
			defer ws.wg.Done()
			ws.loggerOrDefault().Info("websocket server start", "addr", ws.Addr(), logsample.KeepAttr())
			if err := ws.HttpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				ws.reportError(err)
			}
		}()

		// 证书文件轮询热更新 watcher（仅 opt-in interval>0 且使用证书文件路径时启动）
		if ws.shouldWatchTLSCert(cfg) {
			ws.wg.Add(1)
			go func() {
				defer ws.wg.Done()
				ws.watchTLSCert(time.Duration(cfg.TLSReloadIntervalSeconds) * time.Second)
			}()
		}
	}

	// 判断是否启用心跳
	if ws.EnableHeartbeat {
		ws.wg.Add(1)
		go func() {
			defer ws.wg.Done()
			ws.heartbeat(ctx)
		}()
	}
	return nil
}

// Heartbeat 心跳监听。
func (ws *Server) Heartbeat() error {
	if ws == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	ws.heartbeat(ws.BaseContex)
	return nil
}

// heartbeat 心跳检测循环。
func (ws *Server) heartbeat(ctx context.Context) {
	if ctx == nil {
		ctx = ws.BaseContex
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// 休眠时间
	sleepTime := time.Second
	if cfg := ws.configSnapshot(); cfg != nil {
		if sleep := time.Duration(cfg.HeartbeatSleepTime) * time.Millisecond; sleep > 0 {
			sleepTime = sleep
		}
	}
	ticker := time.NewTicker(sleepTime)
	defer ticker.Stop()
	scope := &callbackScope{}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if ws.stopCh != nil {
			select {
			case <-ws.stopCh:
				return
			default:
			}
		}

		func() {
			// 错误恢复
			defer func() {
				if err := recover(); err != nil {
					panicErr := panicToError(err)
					safeLogError(ws.loggerOrDefault(), "[Heartbeat] panic recovered", "error", panicErr, "stack", string(debug.Stack()))
					ws.reportErrorWithGID(panicErr, scope.goroutineID())
				}
			}()

			if err := ws.checkHeartbeat(); err != nil {
				safeLogError(ws.loggerOrDefault(), "[Heartbeat] [CheckHeartbeat] err", "error", err)
			}
		}()

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-ws.stopCh:
			return
		}
	}
}

// heartbeatTarget 记录心跳扫描命中的注册表条目（key + 扫描时指针身份），后续操作前复核 owner。
type heartbeatTarget struct {
	id     int64
	client *Client
}

// CheckHeartbeat 检查心跳。
// 整个扫描/判定/计数/清理投递通过 heartbeatScanMu 串行（单飞），每次扫描只捕获一次 now；
// legacy 保持全表扫描，shadow 以 legacy 为权威并比对索引到期集合，index 按分片分桶时间轮
// 执行共享精确谓词并按 owner/token 校验后执行关闭/清理；关闭触发仍异步执行。
func (ws *Server) CheckHeartbeat() error {
	if ws == nil || ws.clients == nil {
		return NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server clients is nil", nil)
	}
	cfg := ws.configSnapshot()
	if cfg == nil {
		return NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	ws.heartbeatScanMu.Lock()
	defer ws.heartbeatScanMu.Unlock()
	scanStart := time.Now()
	defer func() {
		ws.heartbeatScans.Add(1)
		ws.heartbeatScanNanos.Store(time.Since(scanStart).Nanoseconds())
	}()
	ws.runHeartbeatScan(cfg)
	return nil
}

// cleanupClosedClientsBatchSize 限制单次 ServerMutex 写锁内清理的条目数，
// 避免大量关闭客户端一次性占用写锁阻塞注册/心跳事务。
const cleanupClosedClientsBatchSize = 64

// cleanupClosedClients 清理客户端注册表中已关闭/无效条目，确保 Stop/CheckHeartbeat
// 成功返回前不会遗留 nil 或 CLOSED 客户端；按扫描时的指针身份执行 CompareAndDelete。
// 扫描阶段仅持有读锁（不阻塞并发读路径），删除阶段按批持有写锁并在锁内复核 owner。
func (ws *Server) cleanupClosedClients() {
	if ws == nil || ws.clients == nil {
		return
	}
	lock := ws.serverLock()
	cleanupTargets := make([]heartbeatTarget, 0)
	lock.RLock()
	ws.clients.Range(func(id int64, c *Client) bool {
		if c == nil || c.getStatus() == CLOSED {
			cleanupTargets = append(cleanupTargets, heartbeatTarget{id: id, client: c})
		}
		return true
	})
	lock.RUnlock()
	for start := 0; start < len(cleanupTargets); start += cleanupClosedClientsBatchSize {
		end := start + cleanupClosedClientsBatchSize
		if end > len(cleanupTargets) {
			end = len(cleanupTargets)
		}
		lock.Lock()
		for _, target := range cleanupTargets[start:end] {
			ws.deleteClientOwnerLocked(target.id, target.client)
		}
		lock.Unlock()
	}
}

// 停止运行。
func waitGroupWithContext(ctx context.Context, wg *sync.WaitGroup) error {
	if wg == nil {
		return nil
	}
	if ctx == nil || ctx.Done() == nil {
		wg.Wait()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stopClientConcurrency 返回 Stop 关闭客户端并发数，<=0 使用默认值。
func (ws *Server) stopClientConcurrency() int {
	if ws != nil && ws.StopClientConcurrency > 0 {
		return ws.StopClientConcurrency
	}
	if ws != nil && ws.StopAdaptiveConcurrency {
		return adaptiveStopClientConcurrency(runtime.GOMAXPROCS(0))
	}
	return defaultStopClientCloseConcurrency
}

// adaptiveStopClientConcurrency 按 GOMAXPROCS*4 计算自适应关闭并发度并钳制到 [16, 64]。
func adaptiveStopClientConcurrency(procs int) int {
	concurrency := procs * 4
	if concurrency < defaultStopClientCloseConcurrency {
		return defaultStopClientCloseConcurrency
	}
	if concurrency > maxStopClientCloseConcurrency {
		return maxStopClientCloseConcurrency
	}
	return concurrency
}

// snapshotClients 获取当前客户端快照。
func (ws *Server) snapshotClients() []*Client {
	if ws.clients == nil {
		return nil
	}
	lock := ws.serverLock()
	lock.RLock()
	defer lock.RUnlock()
	clients := make([]*Client, 0)
	ws.clients.Range(func(_ int64, client *Client) bool {
		if client != nil {
			clients = append(clients, client)
		}
		return true
	})
	return clients
}

// markClosingClient 标记客户端已有 Stop 关闭 worker 负责，避免重试累积重复 worker；
// 返回 false 表示已有在途 worker（仅在 worker 真正退出后由 unmark 移除）。
func (ws *Server) markClosingClient(id int64) bool {
	ws.closingMu.Lock()
	defer ws.closingMu.Unlock()
	if ws.closingClients == nil {
		ws.closingClients = make(map[int64]*closingEntry)
	}
	if _, exists := ws.closingClients[id]; exists {
		return false
	}
	ws.closingClients[id] = &closingEntry{
		done:          make(chan struct{}),
		state:         closingClientQueued,
		hasStopWorker: true,
	}
	return true
}

// markClosingClientRunning 记录关闭 worker 已真正开始执行该客户端的关闭流程。
func (ws *Server) markClosingClientRunning(id int64) {
	ws.closingMu.Lock()
	defer ws.closingMu.Unlock()
	entry := ws.closingClients[id]
	if entry == nil {
		return
	}
	entry.state = closingClientRunning
	entry.startedAt = time.Now()
}

// 标记关闭 worker 已退出：未等待终端回调 finalize 的 admitted 条目保留到释放槽位，
// 否则删除条目并关闭 done 通知等待方。
func (ws *Server) unmarkClosingClient(id int64) {
	ws.closingMu.Lock()
	if entry, ok := ws.closingClients[id]; ok {
		entry.workerDone = true
		if entry.slotState == closingSlotAdmitted && !entry.finalized {
			// 终端回调仍由 notifier 持有槽位，保留条目与 done 直到 finalize 释放，
			// 避免等待方在结果提交前被唤醒。
			ws.closingMu.Unlock()
			return
		}
		delete(ws.closingClients, id)
		closeClosingEntryDoneLocked(entry)
	}
	ws.closingMu.Unlock()
}

// 返回指定客户端 closingEntry 的等待 channel；条目不存在时返回 nil（不创建占位）。
func (ws *Server) closingClientChannel(id int64) chan struct{} {
	ws.closingMu.Lock()
	defer ws.closingMu.Unlock()
	entry := ws.closingClients[id]
	if entry == nil {
		return nil
	}
	return entry.done
}

// 快照所有正在关闭客户端的等待 channel，供 Stop 统一等待。
func (ws *Server) closingClientChannels() []chan struct{} {
	ws.closingMu.Lock()
	defer ws.closingMu.Unlock()
	channels := make([]chan struct{}, 0, len(ws.closingClients))
	for _, entry := range ws.closingClients {
		if entry != nil {
			channels = append(channels, entry.done)
		}
	}
	return channels
}

// 记录（同 ID 覆盖写入）单客户端关闭聚合错误的非 nil 值。
func (ws *Server) recordClientCloseError(id int64, err error) {
	if err == nil {
		return
	}
	ws.closedErrMu.Lock()
	if ws.closedClientErrs == nil {
		ws.closedClientErrs = make(map[int64]error)
	}
	ws.closedClientErrs[id] = err
	ws.closedErrMu.Unlock()
}

// 按客户端 ID 升序返回已记录关闭错误的快照（不修改内部记录）。
func (ws *Server) clientCloseErrors() []error {
	ws.closedErrMu.Lock()
	ids := make([]int64, 0, len(ws.closedClientErrs))
	for id := range ws.closedClientErrs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	errs := make([]error, 0, len(ids))
	for _, id := range ids {
		errs = append(errs, ws.closedClientErrs[id])
	}
	ws.closedErrMu.Unlock()
	return errs
}

// waitDoneWithContext 等待通道关闭；通道完成返回 nil，ctx 取消返回 ctx.Err()。
func waitDoneWithContext(ctx context.Context, ch <-chan struct{}) error {
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 等待一组关闭 signal channel 或 ctx/超时返回。
func (ws *Server) waitChannels(ctx context.Context, channels []chan struct{}) error {
	for _, ch := range channels {
		if err := waitDoneWithContext(ctx, ch); err != nil {
			return err
		}
	}
	return nil
}

// closeClientForStopSync 执行单个客户端的同步 Stop 关闭流程：已有在途 worker 时等待其完成，
// 否则标记并转为 running，在 defer 中于 worker 退出后移除并关闭 done。
func (ws *Server) closeClientForStop(ctx context.Context, client *Client) error {
	if !ws.markClosingClient(client.ID) {
		if ch := ws.closingClientChannel(client.ID); ch != nil {
			return waitDoneWithContext(ctx, ch)
		}
		return nil
	}
	ws.markClosingClientRunning(client.ID)
	defer ws.unmarkClosingClient(client.ID)
	err := client.Close()
	if err != nil && client.closeDone != nil && (errors.Is(err, ErrCloseInProgress) || errors.Is(err, ErrCloseTimeout)) {
		err = waitDoneWithContext(ctx, client.closeDone)
	}
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		args := []any{"error", err}
		safeLogError(ws.loggerOrDefault(), "[Stop] close client error", appendClientTraceLogArgs(args, client)...)
		ws.recordClientCloseError(client.ID, err)
	}
	return nil
}

// closeClientForStopAsync 执行 async Stop 分支的单客户端资源关闭：准入/资源关闭/提交终态，
// 不等待用户 OnClosed，避免占用 StopClientConcurrency worker。
func (ws *Server) closeClientForStopAsync(ctx context.Context, cfg stopNotifyConfig, client *Client) error {
	if client == nil {
		return nil
	}
	for {
		if !ws.markClosingClient(client.ID) {
			entry := ws.closingEntryByID(client.ID)
			if entry != nil && entry.client == client && entry.slotState == closingSlotAdmitted && entry.outcome != nil {
				deadline := stopPerClientDeadline(ctx, cfg.timeout)
				return waitOutcomeResourceDone(ctx, entry.outcome, deadline, ws)
			}
			if entry == nil {
				return nil
			}
			ch := entry.done
			if ch == nil {
				return nil
			}
			if err := waitDoneWithContext(ctx, ch); err != nil {
				return err
			}
			if client.getStatus() == CLOSED {
				return ws.waitClientResourceReady(ctx, client, stopPerClientDeadline(ctx, cfg.timeout))
			}
			// 上一个 worker 可能因准入等待超时退出但未提交关闭；清理陈旧条目后带新预算重试。
			ws.closingMu.Lock()
			if cur := ws.closingClients[client.ID]; cur == entry && cur.slotState == closingSlotNone {
				delete(ws.closingClients, client.ID)
				closeClosingEntryDoneLocked(cur)
			}
			ws.closingMu.Unlock()
			continue
		}
		ws.markClosingClientRunning(client.ID)
		var err error
		func() {
			defer ws.unmarkClosingClient(client.ID)
			err = client.closeForStopAsync(ctx, cfg)
		}()
		if err != nil {
			args := []any{"error", err}
			safeLogError(ws.loggerOrDefault(), "[Stop] close client async error", appendClientTraceLogArgs(args, client)...)
		}
		return err
	}
}

// closeClients 有界并发关闭客户端，等待本轮 worker 与已有在途关闭 worker/closeDone；
// 返回的 clientErr 为单客户端关闭/OnClosed 业务错误聚合，fatalErr 为等待/校验失败错误。
func (ws *Server) closeClientsDetailed(ctx context.Context) (clientErr error, fatalErr error) {
	return ws.closeClientsDetailedWithConfig(ctx, normalizeStopNotifyConfig(ws.configSnapshot()))
}

// 按通知配置并发关闭全部客户端，返回客户端聚合错误与致命错误。
func (ws *Server) closeClientsDetailedWithConfig(ctx context.Context, cfg stopNotifyConfig) (clientErr error, fatalErr error) {
	if cfg.mode == "async" {
		return ws.closeClientsDetailedAsync(ctx, cfg)
	}
	return ws.closeClientsDetailedSync(ctx)
}

// 同步模式关闭客户端：按并发度调度并等待全部关闭完成。
func (ws *Server) closeClientsDetailedSync(ctx context.Context) (clientErr error, fatalErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	clients := ws.snapshotClients()
	closeStart := time.Now()
	defer func() {
		nanos := time.Since(closeStart).Nanoseconds()
		ws.metrics.SetStopCloseNanos(nanos)
		ws.metrics.SetStopStageNanos(stopStageCloseClients, nanos)
		remaining := int64(0)
		for _, client := range clients {
			if client != nil && !clientCloseFinished(client) {
				remaining++
			}
		}
		ws.metrics.SetStopRemainingClients(remaining)
	}()
	for _, client := range clients {
		ws.recordClientCloseError(client.ID, client.closeResult())
	}
	// 同时等待已从注册表移除但 worker 仍在关闭中的客户端（例如 OnClosed 阻塞）。
	pending := ws.closingClientChannels()
	toClose := clients
	if len(toClose) > 0 {
		workers := ws.stopClientConcurrency()
		if len(toClose) < workers {
			workers = len(toClose)
		}
		var next atomic.Int64
		for i := 0; i < workers; i++ {
			ws.closeTracker.add()
			go func() {
				defer ws.closeTracker.done()
				for {
					if ctx.Err() != nil {
						return
					}
					idx := int(next.Add(1) - 1)
					if idx >= len(toClose) {
						return
					}
					if ws.closeClientForStop(ctx, toClose[idx]) != nil {
						return
					}
				}
			}()
		}
	}

	if err := ws.waitChannels(ctx, pending); err != nil {
		return nil, err
	}
	if err := ws.closeTracker.wait(ctx); err != nil {
		return nil, err
	}
	// 成功必须与实际关闭状态绑定：等待超时已由上面返回 ctx 错误；此处校验真实未关闭/回调未完成。
	for _, client := range clients {
		if client.getStatus() != CLOSED {
			return nil, fmt.Errorf("stop: client %d not closed", client.ID)
		}
		if client.closeDone != nil {
			select {
			case <-client.closeDone:
			default:
				return nil, fmt.Errorf("stop: client %d close callback not finished", client.ID)
			}
		}
	}
	ws.cleanupClosedClients()
	// 聚合所有客户端的关闭结果（跨 Stop 重试保留），确保后续调用也能返回首个关闭业务错误。
	clientErr = errors.Join(ws.clientCloseErrors()...)
	return clientErr, nil
}

// closeClientsDetailedAsync 仅执行 async 分支的终端槽准入/资源关闭/终态提交，不等待用户 OnClosed。
// StopRemainingClients 在此分支按“资源未完成”保守统计（回调 pending 单独由 StopCallbacksPending 观测）。
func (ws *Server) closeClientsDetailedAsync(ctx context.Context, cfg stopNotifyConfig) (clientErr error, fatalErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	clients := ws.snapshotClients()
	closeStart := time.Now()
	defer func() {
		nanos := time.Since(closeStart).Nanoseconds()
		ws.metrics.SetStopCloseNanos(nanos)
		ws.metrics.SetStopStageNanos(stopStageCloseClients, nanos)
		remaining := int64(0)
		for _, client := range clients {
			if client != nil && !clientResourceFinished(client) {
				remaining++
			}
		}
		ws.metrics.SetStopRemainingClients(remaining)
	}()
	for _, client := range clients {
		ws.recordClientCloseError(client.ID, client.closeResult())
	}
	toClose := clients
	var firstFatal error
	var fatalMu sync.Mutex
	if len(toClose) > 0 {
		workers := ws.stopClientConcurrency()
		if len(toClose) < workers {
			workers = len(toClose)
		}
		var next atomic.Int64
		for i := 0; i < workers; i++ {
			ws.closeTracker.add()
			go func() {
				defer ws.closeTracker.done()
				for {
					if ctx.Err() != nil {
						return
					}
					idx := int(next.Add(1) - 1)
					if idx >= len(toClose) {
						return
					}
					if err := ws.closeClientForStopAsync(ctx, cfg, toClose[idx]); err != nil {
						fatalMu.Lock()
						if firstFatal == nil {
							firstFatal = err
						}
						fatalMu.Unlock()
						return
					}
				}
			}()
		}
	}
	if trackerErr := ws.closeTracker.wait(ctx); trackerErr != nil {
		ws.stopCallbackWaitTimeout.Add(1)
		return nil, joinPendingErrors(trackerErr)
	}
	fatalMu.Lock()
	err := firstFatal
	fatalMu.Unlock()
	if err != nil {
		return nil, err
	}
	// 等待已有在途/本轮准入的 closingEntry 资源完成（不使用 closeDone，避免等待用户回调）。
	for _, entry := range ws.pendingAdmittedEntries() {
		deadline := stopPerClientDeadline(ctx, cfg.timeout)
		if err := waitOutcomeResourceDone(ctx, entry.outcome, deadline, ws); err != nil {
			return nil, err
		}
	}
	for _, client := range clients {
		if client.getStatus() != CLOSED {
			return nil, fmt.Errorf("stop: client %d not closed", client.ID)
		}
	}
	ws.cleanupClosedClients()
	clientErr = errors.Join(ws.clientCloseErrors()...)
	return clientErr, nil
}

// 收集已准入终端槽、具备 outcome 且尚未 finalize 的 closingEntry 快照，按客户端 ID 排序。
func (ws *Server) pendingAdmittedEntries() []*closingEntry {
	ws.closingMu.Lock()
	defer ws.closingMu.Unlock()
	entries := make([]*closingEntry, 0, len(ws.closingClients))
	for _, entry := range ws.closingClients {
		if entry != nil && entry.slotState == closingSlotAdmitted && entry.outcome != nil && !entry.finalized {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].client.ID < entries[j].client.ID
	})
	return entries
}

// 返回客户端当前 closeOutcome 的资源清理完成 channel；无 outcome 或 nil 客户端返回 nil。
func clientResourceDoneChannel(c *Client) chan struct{} {
	if c == nil {
		return nil
	}
	if o := c.currentCloseOutcome(); o != nil {
		return o.resourceDone
	}
	return nil
}

// 判断客户端是否已进入 CLOSED 且其资源清理完成 channel 已关闭（无 outcome 视为完成）。
func clientResourceFinished(c *Client) bool {
	if c == nil || c.getStatus() != CLOSED {
		return false
	}
	ch := clientResourceDoneChannel(c)
	if ch == nil {
		return true
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// clientCloseFinished 判断单个客户端关闭及回调是否已完成，用于 Stop 剩余统计。
func clientCloseFinished(c *Client) bool {
	if c == nil || c.getStatus() != CLOSED {
		return false
	}
	if c.closeDone == nil {
		return true
	}
	select {
	case <-c.closeDone:
		return true
	default:
		return false
	}
}

// 使用当前配置快照关闭全部已注册客户端。
func (ws *Server) closeClients(ctx context.Context) error {
	clientErr, fatalErr := ws.closeClientsDetailed(ctx)
	if fatalErr != nil {
		return fatalErr
	}
	return clientErr
}

// waitGroup 等待后台 goroutine 排空，复用单个等待 goroutine 避免超时泄漏；
// 空间异步广播固定 worker 的退出也挂在同一阶段，复用 ctx 超时与跨 Stop 重试语义。
func (ws *Server) waitGroup(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ws.wg != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		ws.wgWaitOnce.Do(func() {
			ws.wgWaitDone = make(chan struct{})
			go func() {
				ws.wg.Wait()
				close(ws.wgWaitDone)
			}()
		})
		if ctx.Done() == nil {
			<-ws.wgWaitDone
		} else {
			select {
			case <-ws.wgWaitDone:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return ws.waitSpaceBroadcastWorkers(ctx)
}

// clearSpaces 在命名空间关系锁 + spacesMu 事务内标记删除并清空空间注册表，
// 随后在锁外清理广播与成员残留（Manager.DeleteSpace 已原子移除成员/父子链接/反向投影）。
func (ws *Server) clearSpaces() {
	if ws == nil {
		return
	}
	adapter := ws.spaceAdapter()
	adapter.relMu.Lock()
	ws.spacesMu.Lock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.Unlock()
		adapter.relMu.Unlock()
		return
	}
	type spaceEntry struct {
		name  string
		space *Space
	}
	entries := make([]spaceEntry, 0)
	spaces.Range(func(name string, space *Space) bool {
		entries = append(entries, spaceEntry{name: name, space: space})
		return true
	})
	for _, entry := range entries {
		if entry.space != nil {
			entry.space.markDeleted()
		}
	}
	for _, entry := range entries {
		spaces.Del(entry.name)
	}
	ws.spacesMu.Unlock()
	adapter.relMu.Unlock()
	for _, entry := range entries {
		ws.detachSpaceBroadcast(entry.space)
	}
	for _, entry := range entries {
		ws.cleanupSpaceMembersLocked(entry.space)
	}
	adapter.validateShadow(nil)
}

// cleanupSpaceMembersLocked 清理空间成员残留（基于 Manager 成员版本/身份原子删除，可安全在锁外调用）。
// 锁顺序：Client.rwMutex -> Space.spaceMutex -> adapter.mu -> Manager。
func (ws *Server) cleanupSpaceMembersLocked(space *Space) {
	if space == nil {
		return
	}
	members := space.snapshotMembers()
	for _, member := range members {
		space.removeMember(member.id, member.client, member.token)
	}
}

// freezeTaskLeases 在首次 Stop 状态迁移前冻结已登记租约集合（含 retired 代际）；
// 后续超时重试复用同一冻结快照，不吸收切点后安装的新租约。
func (ws *Server) freezeTaskLeases() {
	ws.taskMu.Lock()
	if !ws.taskFrozen {
		ws.taskFrozen = true
		// 手工构造/测试直接赋值 ws.task 时可能尚未登记租约；冻结切点前补登记，
		// 避免 Stop 释放集合漏掉当前任务池。
		if ws.task != nil && (ws.taskLease == nil || ws.taskLease.pool != ws.task) {
			ws.installTaskLeaseLocked(ws.task)
		}
		ws.taskFrozenLeases = append([]*taskLease(nil), ws.taskLeases...)
	}
	ws.taskMu.Unlock()
}

// releaseTaskLeases 启动并等待给定租约对应任务池释放，同时响应 ctx 取消/超时。
// 每个租约底层 Release 只启动一次（超时重试只等待既有完成）；相同池的重复租约
// 按池去重，保证旧池/当前池释放恰好一次。
func (ws *Server) releaseTaskLeases(ctx context.Context, leases []*taskLease) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	unique := make([]*taskLease, 0, len(leases))
	seen := make(map[*pool.Pool]struct{}, len(leases))
	for _, lease := range leases {
		if lease == nil || lease.pool == nil {
			continue
		}
		if _, ok := seen[lease.pool]; ok {
			continue
		}
		seen[lease.pool] = struct{}{}
		unique = append(unique, lease)
	}
	if len(unique) == 0 {
		return nil
	}
	for _, lease := range unique {
		lease.startRelease()
	}
	if ctx.Done() == nil {
		for _, lease := range unique {
			<-lease.releaseDone
		}
		return nil
	}
	for _, lease := range unique {
		select {
		case <-lease.releaseDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// releaseTask 释放当前 Server 全部已登记租约（或 Stop 已冻结切点内的租约）并等待收敛。
// 底层每个池 Release 只启动一次，失败/取消后可用新 ctx 重试等待。
func (ws *Server) releaseTask(ctx context.Context) error {
	if ws == nil {
		return nil
	}
	ws.taskMu.Lock()
	leases := append([]*taskLease(nil), ws.taskFrozenLeases...)
	if !ws.taskFrozen {
		leases = append([]*taskLease(nil), ws.taskLeases...)
	}
	ws.taskMu.Unlock()
	return ws.releaseTaskLeases(ctx, leases)
}

// releaseTaskWithTask 使用调用方传入的任务池快照释放任务池并等待已准入任务收敛。
// Stop 已建立冻结切点时释放切点内全部租约（含 retired，切点后新池不释放）；
// 否则释放登记表中该池对应租约，未登记池按临时单次租约处理。
func (ws *Server) releaseTaskWithTask(ctx context.Context, task *pool.Pool) error {
	ws.taskMu.Lock()
	if ws.taskFrozen {
		leases := append([]*taskLease(nil), ws.taskFrozenLeases...)
		ws.taskMu.Unlock()
		return ws.releaseTaskLeases(ctx, leases)
	}
	var leases []*taskLease
	for _, lease := range ws.taskLeases {
		if lease.pool == task {
			leases = append(leases, lease)
		}
	}
	if len(leases) == 0 && task != nil {
		lease := &taskLease{pool: task}
		ws.taskLeases = append(ws.taskLeases, lease)
		if ws.taskLeaseByPool == nil {
			ws.taskLeaseByPool = make(map[*pool.Pool]*taskLease)
		}
		ws.taskLeaseByPool[task] = lease
		leases = append(leases, lease)
	}
	ws.taskMu.Unlock()
	if len(leases) == 0 {
		return nil
	}
	return ws.releaseTaskLeases(ctx, leases)
}

// recordStopStageDuration 记录单个 Stop 阶段本次执行的耗时（纳秒）到 Metrics。
func (ws *Server) recordStopStageDuration(stage serverstate.Stage, started time.Time) {
	ws.metrics.SetStopStageNanos(stage, time.Since(started).Nanoseconds())
}

// setStopLastErrorStage 记录最近一次失败 attempt 的阶段名；成功后清空。
func (ws *Server) setStopLastErrorStage(stage string) {
	ws.stopState.SetLastErrorStage(stage)
}

// stopLastStage 返回受锁保护的最近失败阶段快照。
func (ws *Server) stopLastStage() string {
	return ws.stopState.LastErrorStage()
}

// clearStopLastErrorStage 清空最近失败阶段名（Stop 成功完成后调用）。
func (ws *Server) clearStopLastErrorStage() {
	ws.stopState.ClearLastErrorStage()
}

// stopStageDone 返回某阶段是否已成功完成并持久化（跨 Stop 重试跳过）。
func (ws *Server) stopStageDone(stage serverstate.Stage) bool {
	return ws.stopState.StageDone(stage)
}

// 持久化记录 Stop 阶段成功完成（跨重试跳过已完成阶段）。
func (ws *Server) markStopStageDone(stage serverstate.Stage) {
	ws.stopState.MarkStageDone(stage)
}

// waitCallbackDone 等待单个 admitted closingEntry 的 outcome.closeDone，受 min(notifyTimeout, ctx 剩余) 预算约束。
func (ws *Server) waitCallbackDone(ctx context.Context, ch <-chan struct{}, deadline time.Time) error {
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	default:
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
		if err := ctx.Err(); err != nil {
			ws.stopCallbackWaitTimeout.Add(1)
			return joinPendingErrors(err)
		}
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return ws.callbackWaitTimeoutError(ctx, deadline)
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-timer.C:
		return ws.callbackWaitTimeoutError(ctx, deadline)
	case <-ctxDone:
		ws.stopCallbackWaitTimeout.Add(1)
		return joinPendingErrors(ctx.Err())
	}
}

// 构造 Stop 回调等待超时错误并附带 ctx/超时原因。
func (ws *Server) callbackWaitTimeoutError(ctx context.Context, deadline time.Time) error {
	ws.stopCallbackWaitTimeout.Add(1)
	var ctxErr error
	if ctx != nil {
		ctxErr = ctx.Err()
		if ctxErr == nil && !deadline.IsZero() && !time.Now().Before(deadline) {
			if cd, ok := ctx.Deadline(); ok && !cd.After(deadline) {
				ctxErr = context.DeadlineExceeded
			}
		}
	}
	return joinPendingErrors(ctxErr)
}

// 等待 Stop 阶段已提交的异步关闭回调收敛并汇总错误。
func (ws *Server) drainStopCallbacks(ctx context.Context, cfg stopNotifyConfig) (clientErr error, fatalErr error) {
	if cfg.mode != "async" {
		return errors.Join(ws.clientCloseErrors()...), nil
	}
	for _, entry := range ws.pendingAdmittedEntries() {
		deadline := stopPerClientDeadline(ctx, cfg.timeout)
		if err := ws.waitCallbackDone(ctx, entry.outcome.closeDone, deadline); err != nil {
			return nil, err
		}
		if entry.client != nil {
			ws.recordClientCloseError(entry.client.ID, entry.client.closeResult())
		}
	}
	return errors.Join(ws.clientCloseErrors()...), nil
}

// stopAttemptWithTask 执行一次可重试的停止清理，releaseTask 阶段使用本次 attempt 的
// 任务池快照；等待/校验失败时不执行破坏性释放，单客户端关闭业务错误在清理全部完成后
// 以 *stopClientError 返回。
func (ws *Server) stopAttemptWithTask(ctx context.Context, task *pool.Pool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ws.metrics.RecordStopAttempt()
	stopStart := time.Now()
	defer func() {
		nanos := time.Since(stopStart).Nanoseconds()
		ws.metrics.SetStopTotalNanos(nanos)
	}()
	notifyCfg := normalizeStopNotifyConfig(ws.configSnapshot())
	// 阶段顺序：precheck → heartbeat → waitInFlight → closeClients → httpShutdown →
	// waitGroup → releaseTask → drainCallbacks → clearSpaces。
	precheckErr := ctx.Err()
	if !ws.stopStageDone(stopStageHeartbeat) {
		heartbeatStart := time.Now()
		ws.stopOnce.Do(func() {
			if ws.stopCh != nil {
				close(ws.stopCh)
			}
		})
		ws.closeCallbackController()
		ws.recordStopStageDuration(stopStageHeartbeat, heartbeatStart)
		ws.markStopStageDone(stopStageHeartbeat)
	}
	ws.beginSpaceBroadcastStop()
	if precheckErr != nil {
		ws.setStopLastErrorStage("precheck")
		return precheckErr
	}
	ws.markStopStageDone(stopStagePrecheck)
	// 等待 Upgrade/OnConnect 等未注册连接流程收敛，避免 Stop 后再产生副作用
	if !ws.stopStageDone(stopStageWaitInFlight) {
		inFlightStart := time.Now()
		err := ws.inFlight.wait(ctx)
		ws.recordStopStageDuration(stopStageWaitInFlight, inFlightStart)
		if err != nil {
			ws.setStopLastErrorStage("waitInFlight")
			return err
		}
		ws.markStopStageDone(stopStageWaitInFlight)
	}
	var clientErr error
	if !ws.stopStageDone(stopStageCloseClients) {
		var err error
		clientErr, err = ws.closeClientsDetailedWithConfig(ctx, notifyCfg)
		if err != nil {
			ws.setStopLastErrorStage("closeClients")
			return err
		}
		// 所有客户端关闭/排空与 writerDone 收敛后再有界 join writer 池，避免提前停池导致关闭排空无 worker。
		if err := ws.stopWriterPool(ctx); err != nil {
			ws.setStopLastErrorStage("closeClients")
			if clientErr != nil {
				return errors.Join(clientErr, err)
			}
			return err
		}
		ws.markStopStageDone(stopStageCloseClients)
	} else {
		clientErr = errors.Join(ws.clientCloseErrors()...)
	}

	if !ws.stopStageDone(stopStageHTTPShutdown) {
		if ws.HttpServer != nil {
			shutdownStart := time.Now()
			err := ws.HttpServer.Shutdown(ctx)
			ws.recordStopStageDuration(stopStageHTTPShutdown, shutdownStart)
			if err != nil {
				ws.setStopLastErrorStage("httpShutdown")
				return err
			}
		}
		ws.markStopStageDone(stopStageHTTPShutdown)
	}

	if !ws.stopStageDone(stopStageWaitGroup) {
		waitGroupStart := time.Now()
		err := ws.waitGroup(ctx)
		ws.recordStopStageDuration(stopStageWaitGroup, waitGroupStart)
		if err != nil {
			ws.setStopLastErrorStage("waitGroup")
			return err
		}
		ws.markStopStageDone(stopStageWaitGroup)
	}

	if !ws.stopStageDone(stopStageReleaseTask) {
		releaseTaskStart := time.Now()
		err := ws.releaseTaskWithTask(ctx, task)
		ws.recordStopStageDuration(stopStageReleaseTask, releaseTaskStart)
		if err != nil {
			ws.setStopLastErrorStage("releaseTask")
			return err
		}
		ws.markStopStageDone(stopStageReleaseTask)
	}

	if !ws.stopStageDone(stopStageDrainCallbacks) {
		drainClientErr, err := ws.drainStopCallbacks(ctx, notifyCfg)
		if err != nil {
			ws.setStopLastErrorStage("drainCallbacks")
			if clientErr != nil {
				return errors.Join(clientErr, err)
			}
			return err
		}
		if drainClientErr != nil {
			clientErr = drainClientErr
		}
		ws.markStopStageDone(stopStageDrainCallbacks)
	}

	if !ws.stopStageDone(stopStageClearSpaces) {
		clearSpacesStart := time.Now()
		ws.clearSpaces()
		ws.recordStopStageDuration(stopStageClearSpaces, clearSpacesStart)
		ws.markStopStageDone(stopStageClearSpaces)
	}
	ws.clearStopLastErrorStage()
	if clientErr != nil {
		return &stopClientError{err: clientErr}
	}
	return nil
}

// Stop 停止服务。ctx 为 nil 时使用 context.Background()（不再回退可能已取消的 BaseContex）；
// 无截止时间的 ctx 受 StopTimeout/内置默认超时约束，避免阻塞回调导致无限等待。
// 用户回调当前 goroutine 内重入返回 ErrStopFromCallback；通过 CallbackContext 获取并
// 传递给子 goroutine 的 ctx 在回调仍活跃期间同样返回 ErrStopFromCallback，回调返回后令牌
// 失效；未携带显式令牌的子 goroutine 无法识别来源，但同样受 ctx/StopTimeout 有界约束。
// 前置检测优先级：同池任务哨兵 ctx（pool.IsTaskContext）优先返回 pool.ErrReleaseFromTask，
// 其次才是回调重入/回调令牌返回 ErrStopFromCallback，之后才进入超时包装与状态迁移。
// 单客户端关闭业务错误会聚合返回，且清理完成后仍进入 stopped。
func (ws *Server) Stop(ctx context.Context) error {
	if ws == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Stop 前置自调用检测通过按池登记表 O(1) 识别全部已登记租约（含 retired 代际），
	// 不触发惰性创建；实际释放切点在下方 startMu 临界区（状态迁移前）冻结。
	task := ws.peekTask()
	if owner := pool.TaskContextPool(ctx); owner != nil {
		ws.taskMu.Lock()
		_, registered := ws.taskLeaseByPool[owner]
		ws.taskMu.Unlock()
		if registered {
			return pool.ErrReleaseFromTask
		}
	}
	if ws.inUserCallback() || ws.hasActiveCallbackContext(ctx) {
		return ErrStopFromCallback
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := ws.StopTimeout
		if timeout <= 0 {
			timeout = defaultServerStopTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	ws.startMu.Lock()
	lc := ws.lc()
	if lc.IsStopped() {
		err := ws.stopResultError()
		ws.startMu.Unlock()
		return err
	}
	// 仅兼容旧测试直接注入的 Stop 等待语义（生产不会进入该状态，始终以 StopState 为准）。
	if lc.Load() == serverstate.StateStopping && ws.stopCompat.running && !ws.stopState.Running() && ws.stopState.Attempts() == 0 {
		done := ws.stopCompat.done
		ws.startMu.Unlock()
		if done == nil {
			return nil
		}
		select {
		case <-done:
			ws.startMu.Lock()
			err := ws.stopResultError()
			ws.startMu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// 已有活动 attempt：并发 Stop 加入同一 attempt 等待结果（不递增计数/不改变状态）。
	if ws.stopState.Running() {
		attempt, _ := ws.stopState.Begin()
		ws.startMu.Unlock()
		return attempt.Wait(ctx)
	}
	// 在 startMu 下、状态迁移前冻结释放切点：与惰性任务池绑定串行化，已登记租约
	// （含 retired 旧代际）进入本次 Stop 释放，尚未绑定池则之后看到 Stopping 不会绑定。
	task = ws.peekTask()
	ws.freezeTaskLeases()
	lock := ws.serverLock()
	lock.Lock()
	if err := lc.BeginStop(); err != nil {
		lock.Unlock()
		ws.startMu.Unlock()
		return NewError(ErrorCategoryServer, ErrorCodeState, "server state invalid", err)
	}
	reg := ws.ensureRegistryLocked(ws.configSnapshot())
	reg.CloseAdmission()
	lock.Unlock()
	var attempt *serverstate.StopAttempt
	if ws.stopState.Attempts() == 0 {
		attempt, _ = ws.stopState.Begin()
	} else {
		attempt, _ = ws.stopState.Retry()
	}
	ws.startMu.Unlock()
	faultpoint.Trigger(faultpoint.PointStateTransition)

	resultErr := ws.stopAttemptWithTask(ctx, task)

	var clientErr *stopClientError
	// 仅当全部阶段（含 clearSpaces）完成时，错误才可判定为纯客户端业务错误；
	// 避免 Join 了 fatal 阶段错误（如 writer 池 Stop 超时）时被 errors.As 误判为已停止。
	completed := resultErr == nil || (ws.stopStageDone(stopStageClearSpaces) && errors.As(resultErr, &clientErr) && !errors.Is(resultErr, ErrStopCallbacksPending))
	if completed {
		notifyCfg := normalizeStopNotifyConfig(ws.configSnapshot())
		shutdownDeadline := time.Now().Add(notifyCfg.timeout)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(shutdownDeadline) {
			if time.Until(ctxDeadline) > 0 {
				shutdownDeadline = ctxDeadline
			}
		}
		ws.shutdownStopNotifier(shutdownDeadline)
	}
	ws.startMu.Lock()
	if completed {
		lock := ws.serverLock()
		lock.Lock()
		_ = lc.FinishStop()
		lock.Unlock()
	} else {
		_ = lc.StopFailed()
	}
	attempt.Complete(resultErr)
	ws.startMu.Unlock()
	if completed {
		faultpoint.Trigger(faultpoint.PointStateTransition)
	}
	return resultErr
}

// GetClientWithId 根据客户端ID获取客户端。
func (ws *Server) GetClientWithId(clientID int64) *Client { //nolint:revive // 保持公开方法名 GetClientWithId 兼容
	if ws == nil || ws.clients == nil {
		return nil
	}
	if client, isHave := ws.clients.Get(clientID); isHave {
		return client
	}

	return nil
}

// LookupClient 根据客户端ID获取客户端；不存在时返回包装 ErrClientNotFound 的错误。
// 旧 GetClientWithId 保持返回 nil 的兼容契约。
func (ws *Server) LookupClient(clientID int64) (*Client, error) {
	if ws == nil || ws.clients == nil {
		return nil, NewError(ErrorCategoryClient, ErrorCodeNotFound, "client not found", ErrClientNotFound)
	}
	client, isHave := ws.clients.Get(clientID)
	if !isHave || client == nil {
		return nil, NewError(ErrorCategoryClient, ErrorCodeNotFound, "client not found", ErrClientNotFound)
	}
	return client, nil
}

// GetClientStatus 获取客户端状态。
func (ws *Server) GetClientStatus(clientID int64) string {
	if ws == nil || ws.clients == nil {
		return "NO_CONN"
	}
	// 加读锁
	wedLock := ws.serverLock()
	wedLock.RLock()
	// 最后需要将读锁释放掉
	defer wedLock.RUnlock()

	client, isHave := ws.clients.Get(clientID)
	if !isHave || client == nil {
		return "NO_CONN"
	}
	status := client.getStatus()

	switch status {
	case NO_CONN:
		return "NO_CONN"
	case CONNECTED:
		return "CONNECTED"
	case CLOSEING:
		return "CLOSEING"
	case CLOSED:
		return "CLOSED"
	default:
		return "UNKNOWN"
	}
}

// Kind 通信协议。
func (ws *Server) Kind() Kind {
	return KindWebsocket
}

// Endpoint 返回服务端配置/监听基地址（不含请求 path，无请求上下文时的兼容入口）。
// v2 起请求感知端点统一使用 EndpointForRequest（结合 Host/TLS/可信代理 XFP）；
// 本方法保留给无请求上下文的监听基地址查询与自省场景。
func (ws *Server) Endpoint() (*url.URL, error) {
	if ws == nil || ws.configSnapshot() == nil {
		return nil, NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	if ws.handlerOnly.Load() {
		return nil, NewError(ErrorCategoryServer, ErrorCodeState, "server is handler-only and has no listening endpoint", nil)
	}
	addr := ws.Addr()
	if addr == "" {
		addr = ws.configSnapshot().Addr
	}
	return url.Parse(ws.endpointScheme(nil) + "://" + addr)
}

// EndpointForRequest 根据单次 HTTP 请求返回规范化端点 URL（scheme + host，无 query/fragment）。
// 与 Endpoint 的差异是会结合请求上下文感知直连 TLS 与可信代理 X-Forwarded-Proto；
// v2 契约推荐所有请求路径统一使用本方法（Transport.Endpoint 亦按请求生成 scheme://host+path）。
// nil Server 或未配置时返回与 Endpoint 相同的配置 nil *Error；r 为 nil 或 r.Host 为空时
// 回退到 Endpoint()；r.Host 非法导致 URL 解析失败时返回参数错误并包装底层解析错误。
func (ws *Server) EndpointForRequest(r *http.Request) (*url.URL, error) {
	if ws == nil || ws.configSnapshot() == nil {
		return nil, NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	if r == nil || r.Host == "" {
		return ws.Endpoint()
	}
	host := r.Host
	if addr, err := netip.ParseAddr(host); err == nil && addr.Is6() {
		host = "[" + host + "]"
	}
	u, err := url.Parse(ws.endpointScheme(r) + "://" + host)
	if err != nil {
		return nil, NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "invalid endpoint host", err)
	}
	u.RawQuery = ""
	u.Fragment = ""
	u.RawFragment = ""
	return u, nil
}

// 根据配置构造任务池选项（容量/预分配/重试窗口/日志器）。
func poolOptionsFromConfig(cfg *WSConfig, logger *slog.Logger) pool.Options {
	poolOpts := pool.Options{
		Size:   cfg.GoRoutineSize,
		Logger: logger,
	}
	if cfg.GoRoutineBlockSize > 0 {
		poolOpts.PreAlloc = true
		poolOpts.MaxBlockingTasks = cfg.GoRoutineBlockSize
	} else {
		poolOpts.Nonblocking = true
	}
	return poolOpts
}

// finishInit 完成 ID 生成器、启动选项与配置快照初始化；任务池不在构造时创建，
// 由 GetTask/SubmitTask/RunTask 在首次需要时基于最终配置快照惰性创建。
func (ws *Server) finishInit(start ServerOption, serverID int64, _ pool.Options) (*Server, error) {
	work, err := ws.newSnowflake(serverID)
	if err != nil {
		// 雪花数生成是必须的
		return nil, err
	}
	ws.id = work
	heartbeatBefore := ws.EnableHeartbeat
	maxConcBefore := ws.MaxConcurrentOnConnect
	timeoutBefore := ws.TimeOut
	if start != nil {
		var optionErr error
		func() {
			defer func() {
				if r := recover(); r != nil {
					optionErr = panicToError(r)
					safeLogPanic(ws.loggerOrDefault(), "ServerOption", r, debug.Stack())
				}
			}()
			start(ws)
		}()
		if optionErr != nil {
			return nil, optionErr
		}
	}
	maxConcAfter := ws.MaxConcurrentOnConnect
	timeoutAfter := ws.TimeOut
	heartbeatAfter := ws.EnableHeartbeat
	if ws.cfg != nil || ws.config != nil {
		if err := ws.applyConfigSnapshot(); err != nil {
			return nil, err
		}
		if maxConcAfter != maxConcBefore && maxConcAfter > 0 {
			ws.MaxConcurrentOnConnect = maxConcAfter
		}
		if timeoutAfter != timeoutBefore && timeoutAfter > 0 {
			ws.TimeOut = timeoutAfter
		}
		if heartbeatAfter == heartbeatBefore {
			ws.EnableHeartbeat = ws.cfg.EnableHeartbeat
		}
	}
	ws.initHeartbeatRuntimeState()
	return ws, nil
}

// NewServer 创建服务（不启动监听，需调用 Start）。
func NewServer(ctx context.Context, config *WSConfig, logger *slog.Logger, start ServerOption, connect OnConnectHandle) (*Server, error) {
	if config == nil {
		return nil, NewError(ErrorCategoryConfig, ConfigErrorCodeNil, "config is nil", ErrConfigInvalid)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if logger == nil {
		logger = slog.Default()
	}
	// 保存规范化内部配置快照，避免修改调用方配置产生副作用。
	normalized := config.Clone()
	normalized.ApplyDefaults()
	if err := normalized.Validate(); err != nil {
		return nil, err
	}
	publicConfig := normalized.Clone()
	// 超时时间设置
	timeOut := clientTimeoutFromConfig(normalized)
	clientsMap := NewShardedMap[int64, *Client](normalized.ServerClientsShards)
	clientRegistry, _ := internalregistry.New(registryCapacityFromConfig(normalized))

	wss := &Server{
		ID:              idgen.NewUUIDString(),      // 服务器ID
		BaseContex:      ctx,                        // 上下文
		clients:         clientsMap,                 // 客户端连接（opt-in 分片）
		registry:        clientRegistry,             // 客户端注册表单一 owner
		data:            NewMap[string, any](),      // 服务器端数据
		TimeOut:         timeOut,                    // 超时时间
		serverMutex:     new(sync.RWMutex),          // 服务器读写锁
		spaces:          NewMap[string, *Space](),   // 客户端空间
		EnableHeartbeat: normalized.EnableHeartbeat, // 是否启用心跳
		OnClosed: func(_ *Client) error {
			return nil
		}, // 关闭
		stopCh:                 make(chan struct{}),
		logger:                 logger,
		wg:                     new(sync.WaitGroup),
		cfg:                    normalized,
		MaxConcurrentOnConnect: normalized.MaxConcurrentOnConnect,
	}
	wss.OnAuth = func(c *Client, _ *[]byte) error {
		if c == nil {
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "client is nil", ErrClientClosed)
		}
		cfg := wss.configSnapshot()
		if cfg == nil || !cfg.DefaultAcceptAuth {
			return newClientErrorWithCause(CLIENT_ERROR_SEND_MESSAGE, "default auth rejected: configure OnAuth or enable default_accept_auth", ErrNotAuthenticated)
		}
		c.SetAuth(true)
		return nil
	}

	// 跨域检查
	wss.config = publicConfig
	if normalized.AllowAllOrigins {
		wss.CheckOrigin = allowAllOrigin
	} else {
		wss.CheckOrigin = checkSameOrigin
	}

	wss.OnConnect = connect
	// 默认 HTTP 入口为标准库 http.Handler（ServeHTTP）：GET / 升级、其余 404，
	// 并在分发前为请求注入 *Transport 上下文（等价原 gin 中间件效果）。
	wss.HttpServer = &http.Server{
		Addr:              normalized.Addr,
		Handler:           wss,
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    1 << 20,
		IdleTimeout:       httpIdleTimeoutFromConfig(normalized),
	}
	wss.OnError = func(err error) {
		wss.loggerOrDefault().Error("server error", "error", err)
	}

	wss.Upgrader = &websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}

	// 任务池不在此处急切创建：兼容任务池会在首次 GetTask/SubmitTask/RunTask 时基于最终配置惰性创建。
	return wss.finishInit(start, int64(normalized.ServerID), pool.Options{})
}

// reserveGlobalQueuedBytesCharged 预留全局排队字节预算并返回是否实际占用全局计数。
// 未启用全局预算（上限 <=0）或 size<=0 时不记账且返回 charged=false, reserved=true。
func (ws *Server) reserveGlobalQueuedBytesCharged(size int64) (charged bool, reserved bool) {
	if ws == nil || size <= 0 {
		return false, true
	}
	limit := int64(0)
	if cfg := ws.configSnapshot(); cfg != nil {
		limit = cfg.MaxTotalQueuedBytes
	}
	if limit <= 0 {
		return false, true
	}
	return ws.metrics.ReserveGlobalQueuedBytes(size, limit)
}

// reserveGlobalQueuedBytes 预留全局排队字节预算；0 上限表示不启用全局限制并跳过原子记账。
func (ws *Server) reserveGlobalQueuedBytes(size int64) bool {
	_, ok := ws.reserveGlobalQueuedBytesCharged(size)
	return ok
}

// releaseGlobalQueuedBytes 归还全局排队字节预算；未启用全局预算时跳过原子记账。
func (ws *Server) releaseGlobalQueuedBytes(size int64) {
	if ws == nil || size <= 0 {
		return
	}
	limit := int64(0)
	if cfg := ws.configSnapshot(); cfg != nil {
		limit = cfg.MaxTotalQueuedBytes
	}
	if limit <= 0 {
		return
	}
	ws.releaseGlobalChargedBytes(size)
}

// releaseGlobalChargedBytes 归还条目入队时实际占用的全局预算，不读取当前配置；
// 当前计数不足时记录异常且不修改计数，避免吞并并发合法预留。
func (ws *Server) releaseGlobalChargedBytes(size int64) {
	if ws == nil || size <= 0 {
		return
	}
	ws.metrics.ReleaseGlobalChargedBytes(size)
}

// GlobalQueuedBytes 返回当前全局排队字节占用，便于观测与测试。
func (ws *Server) GlobalQueuedBytes() int64 {
	if ws == nil {
		return 0
	}
	return ws.metrics.GlobalQueuedBytes()
}

// ServerStats 暴露服务器连接/队列/OnConnect 与 OnAuth 超时残留/关闭进度等轻量运行指标。
type ServerStats struct {
	// State 服务器生命周期状态值。
	State int32
	// Clients 当前已注册客户端数。
	Clients int
	// PendingConnections 正在握手/升级中尚未注册的连接数。
	PendingConnections int
	// Spaces 当前已注册空间数。
	Spaces int
	// GlobalQueuedBytes 当前全局排队字节占用。
	GlobalQueuedBytes int64
	// OnConnectActive 正在执行的 OnConnect 回调数。
	OnConnectActive int
	// OnConnectResidual OnConnect 超时后仍未退出的残留回调数。
	OnConnectResidual int64
	// OnConnectTimeouts OnConnect 回调超时次数。
	OnConnectTimeouts uint64
	// CallbackActive 回调控制器当前活跃回调数。
	CallbackActive int
	// CallbackResidual 回调控制器超时后残留回调数。
	CallbackResidual int
	// CallbackTimeouts 回调控制器超时次数。
	CallbackTimeouts uint64
	// CallbackAcquired 回调控制器累计获取并发槽次数。
	CallbackAcquired uint64
	// CallbackRejected 回调控制器因并发满拒绝次数。
	CallbackRejected uint64
	// AuthResidual OnAuth 超时后仍残留的回调数。
	AuthResidual int64
	// AuthTimeouts OnAuth 回调超时次数。
	AuthTimeouts uint64
	// ClosingClients 正在关闭流程中的客户端数。
	ClosingClients int
	// Stopping 是否处于停止中。
	Stopping bool
	// HeartbeatScans 心跳扫描次数。
	HeartbeatScans uint64
	// HeartbeatTimeouts 心跳超时关闭次数。
	HeartbeatTimeouts uint64
	// HeartbeatScanNanos 心跳扫描总耗时（纳秒）。
	HeartbeatScanNanos int64
	// HeartbeatCloseDispatch 心跳超时派发关闭次数。
	HeartbeatCloseDispatch uint64
	// StopCloseDurationNanos Stop 关闭客户端阶段耗时（纳秒）。
	StopCloseDurationNanos int64
	// StopDurationNanos Stop 总耗时（纳秒）。
	StopDurationNanos int64
	// StopRemainingClients Stop 结束时仍未关闭的客户端数。
	StopRemainingClients int
	// BudgetAnomalies 预算计数异常次数。
	BudgetAnomalies uint64
	// ForceSettledEntries 强制结算的队列条目数。
	ForceSettledEntries uint64
	// StopAttempts Stop 尝试次数。
	StopAttempts uint64
	// StopLastErrorStage 最近失败 attempt 的阶段名。
	StopLastErrorStage string
	// StopHeartbeatNanos Stop 心跳阶段耗时（纳秒）。
	StopHeartbeatNanos int64
	// StopInFlightNanos Stop 等待在途请求阶段耗时（纳秒）。
	StopInFlightNanos int64
	// StopHTTPShutdownNanos Stop 关闭 HTTP 服务阶段耗时（纳秒）。
	StopHTTPShutdownNanos int64
	// StopWaitGroupNanos Stop 等待后台任务阶段耗时（纳秒）。
	StopWaitGroupNanos int64
	// StopReleaseTaskNanos Stop 释放任务池阶段耗时（纳秒）。
	StopReleaseTaskNanos int64
	// StopClearSpacesNanos Stop 清理空间阶段耗时（纳秒）。
	StopClearSpacesNanos int64
	// ClosingClientsRunning 正在执行关闭流程的客户端数。
	ClosingClientsRunning int
	// ClosingClientsQueued 排队等待关闭的客户端数。
	ClosingClientsQueued int
	// BudgetMode 全局预算计费模式（"logical" 或 "single_charge"）。
	BudgetMode string
	// SharedFramesActive 当前活跃的共享广播帧数。
	SharedFramesActive int
	// SharedFrameBytes 当前共享广播帧占用字节数。
	SharedFrameBytes int64
	// FrameBudgetReserves 共享帧预算预留次数。
	FrameBudgetReserves uint64
	// FrameBudgetReleases 共享帧预算释放次数。
	FrameBudgetReleases uint64
	// HeartbeatScanMode 生效的心跳扫描模式。
	HeartbeatScanMode string
	// HeartbeatScanShards 生效的心跳索引分片数。
	HeartbeatScanShards int
	// HeartbeatIndexTracked 心跳索引跟踪的客户端数。
	HeartbeatIndexTracked int
	// HeartbeatIndexCompat 兼容心跳表中的客户端数。
	HeartbeatIndexCompat int
	// HeartbeatIndexBuckets 心跳索引分桶数。
	HeartbeatIndexBuckets int
	// HeartbeatIndexDue 心跳索引到期扫描次数。
	HeartbeatIndexDue uint64
	// HeartbeatIndexRearms 心跳索引重新挂载次数。
	HeartbeatIndexRearms uint64
	// HeartbeatIndexRebuilds 心跳索引重建次数。
	HeartbeatIndexRebuilds uint64
	// HeartbeatIndexFallbacks 心跳索引回退全量扫描次数。
	HeartbeatIndexFallbacks uint64
	// HeartbeatIndexStale 心跳索引过期条目数。
	HeartbeatIndexStale uint64
	// HeartbeatShadowChecks 心跳 shadow 模式比对次数。
	HeartbeatShadowChecks uint64
	// HeartbeatShadowMismatches 心跳 shadow 模式不一致次数。
	HeartbeatShadowMismatches uint64
	// HeartbeatIndexBlocked 心跳索引是否被阻塞/降级。
	HeartbeatIndexBlocked bool
	// HeartbeatShadowQualified shadow 模式是否满足晋升条件。
	HeartbeatShadowQualified bool
	// StopNotifyMode 停止通知模式（sync/async）。
	StopNotifyMode string
	// StopNotifyWorkers 停止通知 worker 数。
	StopNotifyWorkers int
	// StopNotifyQueueDepth 异步终端通知队列当前深度。
	StopNotifyQueueDepth int
	// StopNotifyQueueFull 终端通知队列满次数。
	StopNotifyQueueFull uint64
	// StopNotifyDropped 终端通知丢弃次数。
	StopNotifyDropped uint64
	// StopNotifyPanics 停止通知回调 panic 次数。
	StopNotifyPanics uint64
	// StopCallbacksPending 异步停止通知已占用的终端槽数。
	StopCallbacksPending int
	// StopCallbackWaitTimeout 等待终端回调超时次数。
	StopCallbackWaitTimeout uint64
	// SpaceBroadcastQueueDepth 异步空间广播活动任务数（队列深度）。
	SpaceBroadcastQueueDepth int
	// SpaceBroadcastQueueBytes 异步空间广播活动任务占用字节数。
	SpaceBroadcastQueueBytes int64
	// SpaceBroadcastActiveSpaces 异步空间广播活动空间 coordinator 数。
	SpaceBroadcastActiveSpaces int
	// SpaceBroadcastActiveTasks 异步空间广播活动任务数。
	SpaceBroadcastActiveTasks int
	// SpaceBroadcastEnqueued 异步空间广播累计入队任务数。
	SpaceBroadcastEnqueued uint64
	// SpaceBroadcastRejected 异步空间广播累计拒绝任务数。
	SpaceBroadcastRejected uint64
	// SpaceBroadcastQueueFull 异步空间广播因队列满拒绝次数。
	SpaceBroadcastQueueFull uint64
	// SpaceBroadcastCanceled 异步空间广播取消任务数。
	SpaceBroadcastCanceled uint64
	// SpaceBroadcastCompleted 异步空间广播完成任务数。
	SpaceBroadcastCompleted uint64
	// SpaceBroadcastFailed 异步空间广播失败任务数。
	SpaceBroadcastFailed uint64
	// SpaceBroadcastDeleted 异步空间广播因空间删除结束任务数。
	SpaceBroadcastDeleted uint64
	// SpaceBroadcastAuthActive 异步广播认证执行器活跃槽位数。
	SpaceBroadcastAuthActive int
	// SpaceBroadcastAuthResidual 异步广播超时后残留认证回调数。
	SpaceBroadcastAuthResidual int
	// SpaceBroadcastAuthTimeouts 异步广播认证回调超时次数。
	SpaceBroadcastAuthTimeouts uint64
	// SpaceBroadcastAuthCapacityExhausted 异步广播认证槽位耗尽次数。
	SpaceBroadcastAuthCapacityExhausted uint64
	// SpaceBroadcastAuthRejected 异步广播认证拒绝次数。
	SpaceBroadcastAuthRejected uint64
	// SpaceBroadcastQueueWaitNanos 异步广播任务队列等待总耗时（纳秒）。
	SpaceBroadcastQueueWaitNanos uint64
	// SpaceBroadcastQueueWaitMaxNanos 异步广播任务队列等待最大耗时（纳秒）。
	SpaceBroadcastQueueWaitMaxNanos int64
	// SpaceBroadcastSnapshotNanos 异步广播收件人快照总耗时（纳秒）。
	SpaceBroadcastSnapshotNanos uint64
	// SpaceBroadcastSnapshotMaxNanos 异步广播收件人快照最大耗时（纳秒）。
	SpaceBroadcastSnapshotMaxNanos int64
	// SpaceBroadcastFanoutNanos 异步广播分发总耗时（纳秒）。
	SpaceBroadcastFanoutNanos uint64
	// SpaceBroadcastFanoutMaxNanos 异步广播分发最大耗时（纳秒）。
	SpaceBroadcastFanoutMaxNanos int64
	// SpaceBroadcastWorkerQueueDepth 异步广播 worker 本地队列深度。
	SpaceBroadcastWorkerQueueDepth int
	// SpaceBroadcastBatches 异步广播累计处理批次数。
	SpaceBroadcastBatches uint64
	// SpaceBroadcastWorkerDrains 异步广播 worker 排空次数。
	SpaceBroadcastWorkerDrains uint64
	// SpaceBroadcastWorkerDrainedJobs 异步广播 worker 排空处理任务数。
	SpaceBroadcastWorkerDrainedJobs uint64
	// SpaceBroadcastBatchSize 异步广播 worker 批量大小。
	SpaceBroadcastBatchSize int
	// SpaceBroadcastSyncCalls 同步空间广播调用次数。
	SpaceBroadcastSyncCalls uint64
	// SpaceBroadcastSyncNanos 同步空间广播总耗时（纳秒）。
	SpaceBroadcastSyncNanos uint64
	// SpaceBroadcastSyncMaxNanos 同步空间广播最大耗时（纳秒）。
	SpaceBroadcastSyncMaxNanos int64
	// SpaceBroadcastSyncSnapshotNanos 同步空间广播快照总耗时（纳秒）。
	SpaceBroadcastSyncSnapshotNanos uint64
	// SpaceBroadcastSyncSnapshotMaxNanos 同步空间广播快照最大耗时（纳秒）。
	SpaceBroadcastSyncSnapshotMaxNanos int64
	// SpaceBroadcastSyncFanoutNanos 同步空间广播分发总耗时（纳秒）。
	SpaceBroadcastSyncFanoutNanos uint64
	// SpaceBroadcastSyncFanoutMaxNanos 同步空间广播分发最大耗时（纳秒）。
	SpaceBroadcastSyncFanoutMaxNanos int64
	// SpaceManagerMode 空间管理器模式字符串。
	SpaceManagerMode string
	// SpaceManagerShadowChecks 空间管理器 shadow 模式比对次数。
	SpaceManagerShadowChecks uint64
	// SpaceManagerShadowMismatches 空间管理器 shadow 模式不一致次数。
	SpaceManagerShadowMismatches uint64
	// WriterPoolMode writer 池运行模式（"pool" 或空）。
	WriterPoolMode string
	// WriterPoolEnabled 是否启用 writer 池。
	WriterPoolEnabled bool
	// WriterPoolWorkers writer 池固定 worker 数。
	WriterPoolWorkers int
	// WriterPoolBusyWorkers 当前忙碌的 worker 数。
	WriterPoolBusyWorkers int
	// WriterPoolPendingClients 等待写入的客户端数。
	WriterPoolPendingClients int
	// WriterPoolActiveClients 正在被 worker 处理的客户端数。
	WriterPoolActiveClients int
	// WriterPoolOverflowWorkers 当前溢出 worker 数。
	WriterPoolOverflowWorkers int
	// WriterPoolWakes worker 唤醒总次数。
	WriterPoolWakes uint64
	// WriterPoolCoalescedWakes 被合并的唤醒次数。
	WriterPoolCoalescedWakes uint64
	// WriterPoolWrites 写入总次数。
	WriterPoolWrites uint64
	// WriterPoolWriteNanos 写入总耗时（纳秒）。
	WriterPoolWriteNanos uint64
	// WriterPoolWriteMaxNanos 单次写入最大耗时（纳秒）。
	WriterPoolWriteMaxNanos int64
	// WriterPoolWriteP50Nanos 写入耗时 P50（纳秒）。
	WriterPoolWriteP50Nanos int64
	// WriterPoolWriteP95Nanos 写入耗时 P95（纳秒）。
	WriterPoolWriteP95Nanos int64
	// WriterPoolWriteP99Nanos 写入耗时 P99（纳秒）。
	WriterPoolWriteP99Nanos int64
	// WriterPoolWaitNanos 等待调度总耗时（纳秒）。
	WriterPoolWaitNanos uint64
	// WriterPoolWaitMaxNanos 单次等待调度最大耗时（纳秒）。
	WriterPoolWaitMaxNanos int64
	// WriterPoolWaitP50Nanos 等待调度耗时 P50（纳秒）。
	WriterPoolWaitP50Nanos int64
	// WriterPoolWaitP95Nanos 等待调度耗时 P95（纳秒）。
	WriterPoolWaitP95Nanos int64
	// WriterPoolWaitP99Nanos 等待调度耗时 P99（纳秒）。
	WriterPoolWaitP99Nanos int64
	// WriterPoolWriteErrors writer 池写入错误数。
	WriterPoolWriteErrors uint64
	// WriterPoolWriteCloseErrors 写入时连接关闭错误数。
	WriterPoolWriteCloseErrors uint64
	// WriterPoolWriteTimeouts writer 池写超时次数。
	WriterPoolWriteTimeouts uint64
	// WriterPoolPanics writer 池捕获 panic 次数。
	WriterPoolPanics uint64
	// WriterPoolDrainTimeouts 排空超时次数。
	WriterPoolDrainTimeouts uint64
	// WriterPoolForceClosed 强制关闭的连接数。
	WriterPoolForceClosed uint64
	// WriterPoolBatchRequeues 批次重新入队次数。
	WriterPoolBatchRequeues uint64
	// WriterPoolSlowWriters 慢写客户端数。
	WriterPoolSlowWriters uint64
}

// Stats 返回服务器运行指标快照；nil 安全。
func (ws *Server) Stats() ServerStats {
	if ws == nil {
		return ServerStats{}
	}
	stopMetrics := ws.metrics.Snapshot()
	stats := ServerStats{
		State:                     ws.stateValue(),
		GlobalQueuedBytes:         stopMetrics.GlobalQueuedBytes,
		OnConnectResidual:         ws.onConnectResidual.Load(),
		OnConnectTimeouts:         ws.onConnectTimeouts.Load(),
		AuthResidual:              ws.authResidual.Load(),
		AuthTimeouts:              ws.authTimeouts.Load(),
		HeartbeatScans:            ws.heartbeatScans.Load(),
		HeartbeatTimeouts:         ws.heartbeatTimeouts.Load(),
		HeartbeatScanNanos:        ws.heartbeatScanNanos.Load(),
		HeartbeatCloseDispatch:    ws.heartbeatCloseDispatch.Load(),
		StopCloseDurationNanos:    stopMetrics.StopCloseNanos,
		StopDurationNanos:         stopMetrics.StopTotalNanos,
		StopRemainingClients:      int(stopMetrics.StopRemaining),
		BudgetAnomalies:           stopMetrics.BudgetAnomalies,
		ForceSettledEntries:       stopMetrics.ForceSettledEntries,
		StopAttempts:              ws.stopState.Attempts(),
		StopLastErrorStage:        ws.stopLastStage(),
		StopHeartbeatNanos:        stopMetrics.StopStageNanos[serverstate.StageHeartbeat],
		StopInFlightNanos:         stopMetrics.StopStageNanos[serverstate.StageWaitInFlight],
		StopHTTPShutdownNanos:     stopMetrics.StopStageNanos[serverstate.StageHTTPShutdown],
		StopWaitGroupNanos:        stopMetrics.StopStageNanos[serverstate.StageWaitGroup],
		StopReleaseTaskNanos:      stopMetrics.StopStageNanos[serverstate.StageReleaseTask],
		StopClearSpacesNanos:      stopMetrics.StopStageNanos[serverstate.StageClearSpaces],
		BudgetMode:                "logical",
		SharedFramesActive:        int(stopMetrics.SharedFramesActive),
		SharedFrameBytes:          stopMetrics.SharedFrameBytes,
		FrameBudgetReserves:       stopMetrics.FrameBudgetReserves,
		FrameBudgetReleases:       stopMetrics.FrameBudgetReleases,
		HeartbeatIndexDue:         ws.heartbeatIndexDue.Load(),
		HeartbeatIndexRearms:      ws.heartbeatIndexRearms.Load(),
		HeartbeatIndexRebuilds:    ws.heartbeatIndexRebuilds.Load(),
		HeartbeatIndexFallbacks:   ws.heartbeatIndexFallbacks.Load(),
		HeartbeatIndexStale:       ws.heartbeatIndexStale.Load(),
		HeartbeatShadowChecks:     ws.heartbeatShadowChecks.Load(),
		HeartbeatShadowMismatches: ws.heartbeatShadowMismatches.Load(),
	}
	hbCfg := deriveHeartbeatConfig(ws.configSnapshot())
	stats.HeartbeatScanMode = hbCfg.mode
	stats.HeartbeatScanShards = hbCfg.fp.EffectiveShards
	stats.HeartbeatIndexBlocked = ws.heartbeatIndexBlockedSnapshot()
	stats.HeartbeatShadowQualified = ws.heartbeatShadowQualifiedSnapshot()
	notifyCfg := normalizeStopNotifyConfig(ws.configSnapshot())
	stats.StopNotifyMode = notifyCfg.mode
	stats.StopNotifyWorkers = notifyCfg.workers
	stats.StopNotifyPanics = ws.stopNotifyPanics.Load()
	if notifyCfg.mode == "async" {
		stats.StopNotifyQueueFull = ws.stopNotifyQueueFull.Load()
		stats.StopNotifyDropped = ws.stopNotifyDropped.Load()
		stats.StopCallbackWaitTimeout = ws.stopCallbackWaitTimeout.Load()
		if notify := ws.currentStopNotifier(); notify != nil {
			notify.mu.Lock()
			stats.StopNotifyQueueDepth = notify.terminalQueueDepthLocked()
			stats.StopCallbacksPending = notify.slotsInUse
			notify.mu.Unlock()
		}
	}
	if cfg := ws.configSnapshot(); cfg != nil && cfg.SharedPayloadSingleCharge {
		stats.BudgetMode = "single_charge"
	}
	lock := ws.serverLock()
	lock.RLock()
	ws.spacesMu.RLock()
	ws.heartbeatIndexMu.RLock()
	clients := ws.clients
	spaces := ws.spaces
	if clients != nil {
		stats.Clients = clients.Len()
	}
	if spaces != nil {
		stats.Spaces = spaces.Len()
	}
	if published := ws.heartbeatPublished.Load(); published != nil {
		if idx := published.idx; idx != nil {
			stats.HeartbeatIndexTracked = int(idx.tracked.Load())
			stats.HeartbeatIndexBuckets = int(idx.buckets.Load())
		}
		stats.HeartbeatIndexCompat = len(published.compat)
	}
	stats.PendingConnections = ws.pendingConnectionsLocked()
	stats.Stopping = ws.stateValue() == serverStateStopping
	ws.heartbeatIndexMu.RUnlock()
	ws.spacesMu.RUnlock()
	lock.RUnlock()
	ws.closingMu.Lock()
	stats.ClosingClients = len(ws.closingClients)
	for _, entry := range ws.closingClients {
		if entry == nil {
			continue
		}
		if entry.state == closingClientRunning {
			stats.ClosingClientsRunning++
		} else {
			stats.ClosingClientsQueued++
		}
	}
	ws.closingMu.Unlock()
	ws.onConnectMu.Lock()
	if ws.onConnectSem != nil {
		stats.OnConnectActive = len(ws.onConnectSem)
	}
	ws.onConnectMu.Unlock()
	ctrl := ws.callbackCtrl.Load()
	if ctrl != nil {
		cs := ctrl.Stats()
		stats.CallbackActive = cs.Active
		stats.CallbackResidual = cs.Residual
		stats.CallbackTimeouts = cs.Timeouts
		stats.CallbackAcquired = cs.Acquired
		stats.CallbackRejected = cs.Rejected
	}
	ws.fillSpaceBroadcastStats(&stats)
	if cfg := ws.configSnapshot(); cfg != nil && cfg.WriterPoolEnabled {
		stats.WriterPoolEnabled = true
		stats.WriterPoolMode = "pool"
		stats.WriterPoolWorkers = normalizeWriterPoolWorkers(cfg.WriterPoolWorkers)
	}
	if pool := ws.writerPoolView.Load(); pool != nil {
		ps := pool.snapshot()
		stats.WriterPoolEnabled = true
		stats.WriterPoolMode = "pool"
		stats.WriterPoolWorkers = ps.workers
		stats.WriterPoolBusyWorkers = ps.busyWorkers
		stats.WriterPoolPendingClients = ps.pendingClients
		stats.WriterPoolActiveClients = ps.activeClients
		stats.WriterPoolOverflowWorkers = ps.overflowWorkers
		stats.WriterPoolWakes = ps.wakes
		stats.WriterPoolCoalescedWakes = ps.coalesced
		stats.WriterPoolWrites = ps.writes
		stats.WriterPoolWriteNanos = ps.writeNanos
		stats.WriterPoolWriteMaxNanos = ps.writeMaxNanos
		stats.WriterPoolWriteP50Nanos = ps.writeP50Nanos
		stats.WriterPoolWriteP95Nanos = ps.writeP95Nanos
		stats.WriterPoolWriteP99Nanos = ps.writeP99Nanos
		stats.WriterPoolWaitNanos = ps.waitNanos
		stats.WriterPoolWaitMaxNanos = ps.waitMaxNanos
		stats.WriterPoolWaitP50Nanos = ps.waitP50Nanos
		stats.WriterPoolWaitP95Nanos = ps.waitP95Nanos
		stats.WriterPoolWaitP99Nanos = ps.waitP99Nanos
		stats.WriterPoolWriteErrors = ps.writeErrors
		stats.WriterPoolWriteCloseErrors = ps.writeCloseErrors
		stats.WriterPoolWriteTimeouts = ps.writeTimeouts
		stats.WriterPoolPanics = ps.panics
		stats.WriterPoolDrainTimeouts = ps.drainTimeouts
		stats.WriterPoolForceClosed = ps.forceClosed
		stats.WriterPoolBatchRequeues = ps.batchRequeues
		stats.WriterPoolSlowWriters = ps.slowWriters
	}
	stats.SpaceManagerMode = ws.spaceManagerMode().String()
	if a := ws.spaceMgr.Load(); a != nil {
		stats.SpaceManagerShadowChecks = a.checks.Load()
		stats.SpaceManagerShadowMismatches = a.mismatches.Load()
	}
	return stats
}

// GetSpace 获取客户端加入的空间。
func (ws *Server) GetSpace(spaceName string) *Space {
	if ws == nil {
		return nil
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return nil
	}
	space, _ := spaces.Get(spaceName)
	ws.spacesMu.RUnlock()
	return space
}

// LookupSpace 获取已注册空间；不存在时返回统一 *Error（category=space, code=not found,
// 包装 ErrSpaceNotFound），与 LookupClient/Space.LookupClient 错误模型一致。
func (ws *Server) LookupSpace(spaceName string) (*Space, error) {
	if ws == nil {
		return nil, NewError(ErrorCategorySpace, ErrorCodeNotFound, "space not found", ErrSpaceNotFound)
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return nil, NewError(ErrorCategorySpace, ErrorCodeNotFound, "space not found", ErrSpaceNotFound)
	}
	space, isHave := spaces.Get(spaceName)
	ws.spacesMu.RUnlock()
	if !isHave || space == nil {
		return nil, NewError(ErrorCategorySpace, ErrorCodeNotFound, "space not found", ErrSpaceNotFound)
	}
	return space, nil
}

// GetAllSpaceName 获取所有客户端名称。
func (ws *Server) GetAllSpaceName(_ string) []string {
	names := make([]string, 0)
	if ws == nil {
		return names
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return names
	}
	spaces.Range(func(spaceName string, _ *Space) bool {
		names = append(names, spaceName)
		return true
	})
	ws.spacesMu.RUnlock()

	return names
}

// GetSpaceClientsId 获取所有加入空间的客户端ID。
func (ws *Server) GetSpaceClientsId(spaceName string) []int64 { //nolint:revive // 保持公开方法名 GetSpaceClientsId 兼容
	if ws == nil {
		return make([]int64, 0)
	}
	ws.spacesMu.RLock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.RUnlock()
		return make([]int64, 0)
	}
	space, isHave := spaces.Get(spaceName)
	ws.spacesMu.RUnlock()
	if isHave && space != nil {
		return space.GetClientsId()
	}

	return make([]int64, 0)
}

// JoinSpace 将空间注册到 Server。
// 校验名称非空、唯一、所属 Server 唯一，且若设置了 FatherSpace 则父空间必须注册在同一 Server
// 且不成环；校验与注册在命名空间关系锁 + ServerMutex + SpaceMutex 同一锁域内完成，
// 空间与父子关系由 spacemanager.Manager 单一数据源持有。拒绝已删除空间以及正在停止/已停止的 Server。
func (ws *Server) JoinSpace(space *Space) error {
	adapter, err := ws.joinSpace(space)
	if err == nil && adapter != nil {
		adapter.validateShadow(nil)
	}
	return err
}

// joinSpace 在命名空间关系锁/spacesMu/SpaceMutex 内完成注册与 Manager 状态建立。
// 已归属 Server 的空间只锁目标 Server 关系锁（跨 Server 冲突时按命名空间顺序加锁所属 Server），
// 不触碰全局未注册命名空间 relMu；仅未注册空间持有 unreg.relMu，并在迁移出未注册命名空间后
// 立即释放，避免全局 relMu 跨越目标命名空间的注册事务。
func (ws *Server) joinSpace(space *Space) (*spaceManagerAdapter, error) {
	if ws == nil {
		return nil, NewError(ErrorCategoryServer, ErrorCodeInvalidArgument, "server is nil", nil)
	}
	if space == nil {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "invalid space", ErrSpaceNotFound)
	}

	adapter := ws.spaceAdapter()
	unreg := unregisteredSpaceAdapterForShadow()
	// 锁序：按命名空间稳定顺序嵌套关系锁 -> spacesMu -> SpaceMutex -> adapter.mu -> Manager；
	// 未注册空间命名空间始终排在 server 命名空间之前，等价于 unreg.relMu -> adapter.relMu。
	var first, second, ownerAdapter *spaceManagerAdapter
	lockOwner := space.ownerServer()
	switch {
	case lockOwner == nil:
		unreg.relMu.Lock()
		adapter.relMu.Lock()
		first, second, ownerAdapter = unreg, adapter, unreg
	case lockOwner == ws:
		adapter.relMu.Lock()
		first, ownerAdapter = adapter, adapter
	default:
		ownerAdapter = lockOwner.spaceAdapter()
		if adapter.namespace <= ownerAdapter.namespace {
			adapter.relMu.Lock()
			ownerAdapter.relMu.Lock()
			first, second = adapter, ownerAdapter
		} else {
			ownerAdapter.relMu.Lock()
			adapter.relMu.Lock()
			first, second = ownerAdapter, adapter
		}
	}
	if space.ownerServer() != lockOwner {
		if second != nil {
			second.relMu.Unlock()
		}
		first.relMu.Unlock()
		return ws.joinSpace(space)
	}
	lockedOwner := lockOwner
	unregLocked := lockedOwner == nil
	firstLocked := true
	defer func() {
		if second != nil {
			second.relMu.Unlock()
		}
		if firstLocked {
			first.relMu.Unlock()
		}
	}()
	ws.spacesMu.Lock()
	defer ws.spacesMu.Unlock()
	spaces := ws.spaces
	if spaces == nil {
		return nil, NewError(ErrorCategoryServer, ErrorCodeState, "server spaces is nil", nil)
	}
	if ws.isStoppingOrStopped() {
		return nil, ErrServerClosed
	}

	sMu := space.spaceLock()
	sMu.RLock()
	name := space.name
	deleted := space.deleted
	owner := space.owner
	sMu.RUnlock()
	if name == "" {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "invalid space", ErrSpaceNotFound)
	}
	if deleted {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space is deleted", ErrSpaceDeleted)
	}
	var father *Space
	switch {
	case owner == nil:
		father = unreg.parentSpace(name)
	case owner == ws:
		father = adapter.parentSpace(name)
	default:
		father = ownerAdapter.parentSpace(name)
	}
	if father != nil {
		if err := validateFatherRelationWithSpaces(space, father, ws, true, spaces); err != nil {
			return nil, err
		}
	}
	parentName := ""
	if father != nil {
		parentName = father.currentName()
	}

	sMu.Lock()
	defer sMu.Unlock()
	if _, isHave := spaces.Get(name); isHave {
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space already exists", ErrSpaceConflict)
	}
	if space.owner != nil {
		if space.owner != ws {
			return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space belongs to another server", ErrSpaceConflict)
		}
		return nil, newSpaceErrorWithCause(SPACE_ERROR_JOIN, "space already registered on server", ErrSpaceConflict)
	}
	migratedMembers, migratedClients := unreg.detachSpaceForRegister(space, name)
	// 先切换 owner 并释放全局未注册命名空间 relMu：后续未注册关系操作会经 owner 重试到目标
	// relMu，而目标命名空间注册/父子写入仍由本事务持有的 adapter.relMu + spacesMu + sMu 保护。
	space.owner = ws
	if unregLocked {
		unreg.relMu.Unlock()
		firstLocked = false
	}
	adapter.registerSpaceWithMembers(space, name, migratedMembers, migratedClients)
	if father != nil {
		adapter.setParent(space, name, father, parentName)
	}
	spaces.Insert(name, space)
	return adapter, nil
}

// spaceNotFoundError 构造统一的空间不存在错误。
func spaceNotFoundError() error {
	return NewError(ErrorCategorySpace, ErrorCodeNotFound, "space not create or join", ErrSpaceNotFound)
}

// DeleteSpace 删除空间并移除其中所有客户端。
// markDeleted、注册表删除与 Manager 墓碑/父子/成员清理在命名空间关系锁 + spacesMu 事务内完成；
// 成员反向投影与子空间父链接由 Manager.DeleteSpace 原子清理。并发 Join 在 markDeleted 后会被
// 空间生命周期检查拒绝，不会产生陈旧删除或遗漏成员。
func (ws *Server) DeleteSpace(spaceName string) error {
	if ws == nil {
		return spaceNotFoundError()
	}
	adapter := ws.spaceAdapter()
	adapter.relMu.Lock()
	ws.spacesMu.Lock()
	spaces := ws.spaces
	if spaces == nil {
		ws.spacesMu.Unlock()
		adapter.relMu.Unlock()
		return spaceNotFoundError()
	}
	if ws.isStoppingOrStopped() {
		ws.spacesMu.Unlock()
		adapter.relMu.Unlock()
		return ErrServerClosed
	}
	space, isHave := spaces.Get(spaceName)
	if !isHave || space == nil {
		ws.spacesMu.Unlock()
		adapter.relMu.Unlock()
		return spaceNotFoundError()
	}
	space.markDeleted()
	spaces.Del(spaceName)
	ws.spacesMu.Unlock()
	adapter.relMu.Unlock()
	// 锁外 detach 广播 coordinator：立即释放 MaxSpaces 名额并取消未决策任务，
	// 最终入队仍由 SpaceMutex 读锁与 deleted 标记线性化保证删除返回后不再成功入队。
	ws.detachSpaceBroadcast(space)
	// 成员清理移出关系锁/ServerMutex，避免大空间清理阻塞其他 Server 或无关操作。
	ws.cleanupSpaceMembersLocked(space)
	adapter.validateShadow(nil)
	return nil
}

// ExitSpace 退出空间。
func (ws *Server) ExitSpace(spaceName string, id int64) error {
	adapter, err := ws.exitSpace(spaceName, id)
	if err == nil && adapter != nil {
		adapter.validateShadow(nil)
	}
	return err
}

// exitSpace 在 spacesMu 内完成退出并返回需锁外比对的适配器。
func (ws *Server) exitSpace(spaceName string, id int64) (*spaceManagerAdapter, error) {
	if ws == nil {
		return nil, spaceNotFoundError()
	}
	ws.spacesMu.Lock()
	defer ws.spacesMu.Unlock()
	spaces := ws.spaces
	if spaces == nil {
		return nil, spaceNotFoundError()
	}
	if ws.isStoppingOrStopped() {
		return nil, ErrServerClosed
	}
	space, isHave := spaces.Get(spaceName)
	if !isHave || space == nil {
		return nil, spaceNotFoundError()
	}
	if client, _ := space.getClient(id); client != nil {
		if _, err := client.exitSpaceWithLock(spaceName); err == nil {
			return space.spaceAdapterFor(), nil
		}
	}
	if space.deleteClientNoValidate(id) {
		return space.spaceAdapterFor(), nil
	}
	return nil, nil
}

// SendAllSpace 发送给空间内的所有客户端信息。
// 契约：已停止 Server / 无效类型 / 空间不存在返回单项错误；参数校验先于成员遍历。
func (ws *Server) SendAllSpace(spaceName string, Type ClientMessageType, data any) []error {
	if ws == nil {
		return []error{spaceNotFoundError()}
	}
	if ws.isStoppingOrStopped() {
		return []error{ErrServerClosed}
	}
	if Type == 0 {
		return []error{ErrInvalidMessage}
	}
	space, ok := ws.registeredSpace(spaceName)
	if !ok {
		return []error{spaceNotFoundError()}
	}
	return space.sendAll(0, false, Type, data)
}

// SendAllSpaceBytesOwned 以 opt-in 所有权移交语义向空间内所有成员广播二进制原始消息。
// 契约与 Space.SendAllBytesOwned 一致（任何错误/无成员路径也恰好释放 onRelease 一次）；
// 与 SendAllSpace 一致不排除 ID=0 成员。
func (ws *Server) SendAllSpaceBytesOwned(spaceName string, data []byte, onRelease func()) []error {
	if ws == nil {
		abortOwnedCallback(onRelease)
		return []error{spaceNotFoundError()}
	}
	if ws.isStoppingOrStopped() {
		abortOwnedCallback(onRelease)
		return []error{ErrServerClosed}
	}
	space, ok := ws.registeredSpace(spaceName)
	if !ok {
		abortOwnedCallback(onRelease)
		return []error{spaceNotFoundError()}
	}
	return space.sendAllOwned(0, false, websocket.BinaryMessage, data, onRelease)
}

// SendAllSpaceTextOwned 以 opt-in 所有权移交语义向空间内所有成员广播文本原始消息。
// 契约与 SendAllSpaceBytesOwned 完全一致。
func (ws *Server) SendAllSpaceTextOwned(spaceName string, data []byte, onRelease func()) []error {
	if ws == nil {
		abortOwnedCallback(onRelease)
		return []error{spaceNotFoundError()}
	}
	if ws.isStoppingOrStopped() {
		abortOwnedCallback(onRelease)
		return []error{ErrServerClosed}
	}
	space, ok := ws.registeredSpace(spaceName)
	if !ok {
		abortOwnedCallback(onRelease)
		return []error{spaceNotFoundError()}
	}
	return space.sendAllOwned(0, false, websocket.TextMessage, data, onRelease)
}

// SendClient 发送给空间内的指定客户端信息（单播）。
func (ws *Server) SendClient(spaceName string, id int64, Type ClientMessageType, data any) error {
	if ws == nil {
		return spaceNotFoundError()
	}
	if ws.isStoppingOrStopped() {
		return ErrServerClosed
	}
	if Type == 0 {
		return ErrInvalidMessage
	}
	space, ok := ws.registeredSpace(spaceName)
	if !ok {
		return spaceNotFoundError()
	}
	return space.SendData(id, Type, data)
}
