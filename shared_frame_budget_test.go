package ws

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ==================== helpers ====================

func sfbServer(single bool, totalLimit, maxQueued int64) *Server {
	return &Server{
		cfg: &WSConfig{
			Addr:                      "x",
			MaxTotalQueuedBytes:       totalLimit,
			MaxQueuedBytes:            maxQueued,
			SendQueueSize:             128,
			SharedPayloadSingleCharge: single,
		},
		serverMutex: new(sync.RWMutex),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
	}
}

func sfbClient(id int64, srv *Server) *Client {
	c := NewWebSocketClient(id, fmt.Sprintf("sfb-%d", id), "/", PC_WEB, &websocket.Conn{}, srv)
	c.OnError = func(EventError, error) {}
	// 既有广播/预算/所有权测试围绕 v1 原始帧断言；显式固定 v1。
	setRootClientProtocol(c, "v1", false)
	// 阻止写协程启动，便于确定性检查队列条目与预算。
	c.sendOnce.Do(func() {})
	return c
}

func sfbJoinSpace(t *testing.T, name string, clients ...*Client) *Space {
	t.Helper()
	sp, err := NewSpace(name, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range clients {
		if err := sp.Join(c); err != nil {
			t.Fatalf("join %d: %v", c.ID, err)
		}
	}
	return sp
}

func sfbWaitCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		runtime.Gosched()
	}
}

// ==================== default path regression ====================

func TestSharedFrameBudgetDefaultLogicalRegression(t *testing.T) {
	srv := sfbServer(false, 4096, 4096)
	clients := []*Client{sfbClient(1, srv), sfbClient(2, srv), sfbClient(3, srv)}
	sp := sfbJoinSpace(t, "sfb-default", clients...)
	payload := []byte("payload-8!")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 0 {
		t.Fatalf("default broadcast errs = %v", errs)
	}
	wantTotal := int64(len(payload) * len(clients))
	if got := srv.GlobalQueuedBytes(); got != wantTotal {
		t.Fatalf("default GlobalQueuedBytes = %d, want %d", got, wantTotal)
	}
	for _, c := range clients {
		if got := c.Stats().QueuedBytes; got != int64(len(payload)) {
			t.Fatalf("client %d queued = %d, want %d", c.ID, got, len(payload))
		}
		msgs := testSendDrain(c, true)
		if len(msgs) != 1 {
			t.Fatalf("client %d msgs = %d", c.ID, len(msgs))
		}
		msg := msgs[0]
		if msg.frame != nil || !msg.globalCharged || msg.globalBytes != int64(len(payload)) || msg.globalServer != srv {
			t.Fatalf("default msg unexpected: %+v", msg)
		}
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global after drain = %d", got)
	}
	stats := srv.Stats()
	if stats.BudgetMode != "logical" || stats.SharedFramesActive != 0 || stats.SharedFrameBytes != 0 ||
		stats.FrameBudgetReserves != 0 || stats.FrameBudgetReleases != 0 || stats.BudgetAnomalies != 0 {
		t.Fatalf("default stats = %+v", stats)
	}
	for _, c := range clients {
		cs := c.Stats()
		if cs.QueuedBytes != 0 || cs.BudgetAnomalies != 0 || cs.ForceSettledEntries != 0 {
			t.Fatalf("client %d stats = %+v", c.ID, cs)
		}
	}
}

// ==================== opt-in single charge ====================

func TestSharedFrameBudgetSingleChargeCountsFrameOnce(t *testing.T) {
	srv := sfbServer(true, 4096, 4096)
	clients := []*Client{sfbClient(11, srv), sfbClient(12, srv), sfbClient(13, srv)}
	sp := sfbJoinSpace(t, "sfb-single", clients...)
	payload := []byte("shared-frame")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 0 {
		t.Fatalf("single-charge broadcast errs = %v", errs)
	}
	frameBytes := int64(len(payload))
	if got := srv.GlobalQueuedBytes(); got != frameBytes {
		t.Fatalf("opt-in GlobalQueuedBytes = %d, want %d", got, frameBytes)
	}
	stats := srv.Stats()
	if stats.BudgetMode != "single_charge" || stats.SharedFramesActive != 1 || stats.SharedFrameBytes != frameBytes ||
		stats.FrameBudgetReserves != 1 || stats.FrameBudgetReleases != 0 || stats.BudgetAnomalies != 0 || stats.ForceSettledEntries != 0 {
		t.Fatalf("opt-in active stats = %+v", stats)
	}
	seenClaims := map[uint64]bool{}
	msgs := make([]outboundMessage, 0, len(clients))
	for _, c := range clients {
		if got := c.Stats().QueuedBytes; got != frameBytes {
			t.Fatalf("client %d local queued = %d, want %d", c.ID, got, frameBytes)
		}
		msgs = append(msgs, testSendRecv(c))
	}
	for i, msg := range msgs {
		if msg.frame == nil || msg.globalCharged || msg.globalBytes != 0 || msg.globalServer != nil {
			t.Fatalf("msg[%d] frame/global fields = %+v", i, msg)
		}
		if msg.localBytes != frameBytes || msg.frameClaim >= uint64(len(clients)) || seenClaims[msg.frameClaim] {
			t.Fatalf("msg[%d] claim/local = %d/%d", i, msg.frameClaim, msg.localBytes)
		}
		seenClaims[msg.frameClaim] = true
		if msg.frame.owner != srv || msg.frame.configGen == 0 {
			t.Fatalf("frame owner/configGen = %v/%d", msg.frame.owner, msg.frame.configGen)
		}
		if string(msg.data) != string(payload) {
			t.Fatalf("msg[%d] payload mutated: %q", i, msg.data)
		}
	}
	// 逐条释放：最后一条释放前全局字节保持单次帧计费，最后一条归零并释放一次。
	for i := range clients {
		msg := msgs[i]
		clients[i].releaseMessageBudget(msg)
		if i < len(clients)-1 {
			if got := srv.GlobalQueuedBytes(); got != frameBytes {
				t.Fatalf("after release %d global = %d, want %d", i, got, frameBytes)
			}
			st := srv.Stats()
			if st.SharedFramesActive != 1 || st.FrameBudgetReleases != 0 {
				t.Fatalf("after release %d stats = %+v", i, st)
			}
		}
	}
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("after all releases global = %d", got)
	}
	stats = srv.Stats()
	if stats.SharedFramesActive != 0 || stats.SharedFrameBytes != 0 ||
		stats.FrameBudgetReserves != 1 || stats.FrameBudgetReleases != 1 || stats.BudgetAnomalies != 0 {
		t.Fatalf("after all releases stats = %+v", stats)
	}
	for _, c := range clients {
		cs := c.Stats()
		if cs.QueuedBytes != 0 || cs.BudgetAnomalies != 0 || cs.DroppedMessages != 0 {
			t.Fatalf("client %d stats after release = %+v", c.ID, cs)
		}
	}
	for i, msg := range msgs {
		if string(msg.data) != string(payload) {
			t.Fatalf("payload cleared after release: msg[%d]=%q", i, msg.data)
		}
	}
}

func TestSharedFrameBudgetLocalBudgetPerRecipient(t *testing.T) {
	// 单个收件人本地预算失败：不影响全局 frame 预留与其他收件人，逐收件人 dropped 计数。
	srv := sfbServer(true, 4096, 4096)
	small := sfbClient(21, srv)
	small.localBudget.SetLimit(4)
	normal1 := sfbClient(22, srv)
	normal2 := sfbClient(23, srv)
	sp := sfbJoinSpace(t, "sfb-local-mixed", small, normal1, normal2)
	payload := []byte("0123456789")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 1 {
		t.Fatalf("mixed local errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.ClientID() != small.ID ||
		rec.Category() != BroadcastErrorCategoryQueuedBytesExceeded || !errors.Is(errs[0], ErrQueuedBytesExceeded) {
		t.Fatalf("mixed local err = %#v", errs[0])
	}
	if small.Stats().DroppedMessages != 1 || normal1.Stats().DroppedMessages != 0 || normal2.Stats().DroppedMessages != 0 {
		t.Fatalf("dropped counts small=%d n1=%d n2=%d",
			small.Stats().DroppedMessages, normal1.Stats().DroppedMessages, normal2.Stats().DroppedMessages)
	}
	if small.Stats().QueuedBytes != 0 {
		t.Fatalf("small queued bytes = %d", small.Stats().QueuedBytes)
	}
	if got := srv.GlobalQueuedBytes(); got != int64(len(payload)) {
		t.Fatalf("global = %d, want %d", got, len(payload))
	}
	if st := srv.Stats(); st.FrameBudgetReserves != 1 || st.SharedFramesActive != 1 {
		t.Fatalf("stats = %+v", st)
	}
	// 普通收件人消息释放后全局归零。
	testSendDrain(normal1, true)
	if got := srv.GlobalQueuedBytes(); got != int64(len(payload)) {
		t.Fatalf("global after one normal release = %d", got)
	}
	testSendDrain(normal2, true)
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("global after all normal release = %d", got)
	}
	if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
		t.Fatalf("final stats = %+v", st)
	}

	// 全员本地预算失败：不触碰全局状态、不毒化 frame、无全局预留/释放。
	srvAll := sfbServer(true, 4096, 4096)
	allSmall1 := sfbClient(24, srvAll)
	allSmall2 := sfbClient(25, srvAll)
	allSmall1.localBudget.SetLimit(1)
	allSmall2.localBudget.SetLimit(1)
	spAll := sfbJoinSpace(t, "sfb-local-all", allSmall1, allSmall2)
	errs = spAll.SendAllBytes(0, &payload)
	if len(errs) != 2 {
		t.Fatalf("all local fail errs = %v", errs)
	}
	for _, err := range errs {
		if !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("all local fail err = %v", err)
		}
	}
	if srvAll.GlobalQueuedBytes() != 0 {
		t.Fatalf("all local fail global = %d", srvAll.GlobalQueuedBytes())
	}
	st := srvAll.Stats()
	if st.FrameBudgetReserves != 0 || st.FrameBudgetReleases != 0 || st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 {
		t.Fatalf("all local fail stats = %+v", st)
	}
	if allSmall1.Stats().DroppedMessages != 1 || allSmall2.Stats().DroppedMessages != 1 {
		t.Fatalf("all local fail dropped = %d/%d", allSmall1.Stats().DroppedMessages, allSmall2.Stats().DroppedMessages)
	}
	if allSmall1.Stats().BudgetAnomalies != 0 || allSmall2.Stats().BudgetAnomalies != 0 || srvAll.Stats().BudgetAnomalies != 0 {
		t.Fatal("all local fail recorded anomalies")
	}
}

func TestSharedFrameBudgetGlobalReserveFailureConsistentErrorAndSamples(t *testing.T) {
	const n = maxBroadcastErrorSamples + 6 // 70
	srv := sfbServer(true, 5, 4096)        // frame payload 10 > 5
	clients := make([]*Client, 0, n)
	for i := 0; i < n; i++ {
		clients = append(clients, sfbClient(int64(100+i), srv))
	}
	sp := sfbJoinSpace(t, "sfb-global-fail", clients...)
	payload := []byte("0123456789")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != maxBroadcastErrorSamples+1 {
		t.Fatalf("global fail errs len = %d, want %d", len(errs), maxBroadcastErrorSamples+1)
	}
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		var rec *BroadcastRecipientError
		if !errors.As(errs[i], &rec) || rec.Category() != BroadcastErrorCategoryQueuedBytesExceeded ||
			!errors.Is(errs[i], ErrQueuedBytesExceeded) || rec.Unwrap() != ErrQueuedBytesExceeded {
			t.Fatalf("sample %d = %#v", i, errs[i])
		}
	}
	if !strings.Contains(errs[maxBroadcastErrorSamples].Error(), "space broadcast: 6 more recipient errors omitted") {
		t.Fatalf("summary err = %v", errs[maxBroadcastErrorSamples])
	}
	for _, c := range clients {
		if c.Stats().DroppedMessages != 1 || c.Stats().QueuedBytes != 0 || c.Stats().BudgetAnomalies != 0 {
			t.Fatalf("client %d stats = %+v", c.ID, c.Stats())
		}
	}
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("global fail global = %d", srv.GlobalQueuedBytes())
	}
	st := srv.Stats()
	if st.FrameBudgetReserves != 0 || st.FrameBudgetReleases != 0 || st.SharedFramesActive != 0 ||
		st.SharedFrameBytes != 0 || st.BudgetAnomalies != 0 {
		t.Fatalf("global fail stats = %+v", st)
	}
}

func TestSharedFrameBudgetDeletedTailWithFailedFrame(t *testing.T) {
	srv := sfbServer(true, 5, 4096)
	c1 := sfbClient(31, srv)
	c2 := sfbClient(32, srv)
	sp := sfbJoinSpace(t, "sfb-deleted-tail", c1, c2)
	var calls atomic.Int32
	sp.SetSpaceAuth(func(*Client) bool {
		if calls.Add(1) == 2 {
			sp.markDeleted()
		}
		return true
	})
	sp.SetRecheckAuthOnSend(true)
	payload := []byte("0123456789")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 2 {
		t.Fatalf("deleted tail errs = %v", errs)
	}
	var rec *BroadcastRecipientError
	if !errors.As(errs[0], &rec) || rec.Category() != BroadcastErrorCategoryQueuedBytesExceeded ||
		!errors.Is(errs[0], ErrQueuedBytesExceeded) {
		t.Fatalf("first err = %#v", errs[0])
	}
	if !errors.Is(errs[1], ErrSpaceDeleted) {
		t.Fatalf("last err = %v, want ErrSpaceDeleted", errs[1])
	}
	var br *BroadcastRecipientError
	if errors.As(errs[1], &br) {
		t.Fatalf("deleted tail should not be wrapped: %#v", errs[1])
	}
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("deleted tail global = %d", srv.GlobalQueuedBytes())
	}
}

// ==================== bypass branches ====================

func TestSharedFrameBudgetBypassBranches(t *testing.T) {
	payload := []byte("12345678")

	// N=1：绕过 frameBudget，按旧逻辑单条计费。
	t.Run("n1", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		c := sfbClient(41, srv)
		sp := sfbJoinSpace(t, "sfb-n1", c)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		msg := testSendRecv(c)
		if msg.frame != nil || !msg.globalCharged || msg.globalBytes != int64(len(payload)) {
			t.Fatalf("n1 msg = %+v", msg)
		}
		if srv.GlobalQueuedBytes() != int64(len(payload)) {
			t.Fatalf("n1 global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 || st.SharedFramesActive != 0 {
			t.Fatalf("n1 stats = %+v", st)
		}
		c.releaseMessageBudget(msg)
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("n1 release global = %d", srv.GlobalQueuedBytes())
		}
	})

	// SendAll 排除自己后只剩 1 个收件人：同样 N=1 绕过。
	t.Run("exclude-self-n1", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		self := sfbClient(42, srv)
		other := sfbClient(43, srv)
		sp := sfbJoinSpace(t, "sfb-exclude-n1", self, other)
		if errs := sp.SendAll(self.ID, 100, "data"); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		if testSendLen(self) != 0 {
			t.Fatalf("self should be excluded")
		}
		msg := testSendRecv(other)
		if msg.frame != nil || !msg.globalCharged || msg.globalBytes != int64(len(msg.data)) {
			t.Fatalf("exclude-self msg = %+v", msg)
		}
		if srv.GlobalQueuedBytes() != int64(len(msg.data)) {
			t.Fatalf("exclude-self global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 {
			t.Fatalf("exclude-self stats = %+v", st)
		}
		other.releaseMessageBudget(msg)
	})

	// 0 字节帧：完全绕过状态机与预算。
	t.Run("zero-payload", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		c1 := sfbClient(44, srv)
		c2 := sfbClient(45, srv)
		sp := sfbJoinSpace(t, "sfb-zero", c1, c2)
		empty := []byte{}
		if errs := sp.SendAllBytes(0, &empty); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		for _, c := range []*Client{c1, c2} {
			msg := testSendRecv(c)
			if msg.frame != nil || msg.globalCharged || msg.localBytes != 0 {
				t.Fatalf("zero msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("zero global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 || st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 {
			t.Fatalf("zero stats = %+v", st)
		}
	})

	// 全局预算禁用：绕过 frameBudget，逻辑计费也不扣全局字节。
	t.Run("global-disabled", func(t *testing.T) {
		srv := sfbServer(true, 0, 4096)
		c1 := sfbClient(46, srv)
		c2 := sfbClient(47, srv)
		sp := sfbJoinSpace(t, "sfb-disabled", c1, c2)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		for _, c := range []*Client{c1, c2} {
			msg := testSendRecv(c)
			if msg.frame != nil || msg.globalCharged {
				t.Fatalf("disabled msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("disabled global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 || st.SharedFramesActive != 0 {
			t.Fatalf("disabled stats = %+v", st)
		}
	})

	// 混合 owner：整场回退逐条逻辑计费，不按 owner 分组、不混用口径。
	t.Run("mixed-owner", func(t *testing.T) {
		srv1 := sfbServer(true, 4096, 4096)
		srv2 := sfbServer(true, 4096, 4096)
		c1 := sfbClient(48, srv1)
		c2 := sfbClient(49, srv2)
		sp := sfbJoinSpace(t, "sfb-mixed-owner", c1, c2)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		for _, pair := range []struct {
			c   *Client
			srv *Server
		}{{c1, srv1}, {c2, srv2}} {
			msg := testSendRecv(pair.c)
			if msg.frame != nil || !msg.globalCharged || msg.globalServer != pair.srv || msg.globalBytes != int64(len(payload)) {
				t.Fatalf("mixed owner msg = %+v", msg)
			}
			if pair.srv.GlobalQueuedBytes() != int64(len(payload)) {
				t.Fatalf("mixed owner %p global = %d", pair.srv, pair.srv.GlobalQueuedBytes())
			}
			if st := pair.srv.Stats(); st.FrameBudgetReserves != 0 || st.SharedFramesActive != 0 {
				t.Fatalf("mixed owner stats = %+v", st)
			}
			pair.c.releaseMessageBudget(msg)
		}
	})

	// nil owner：整场回退逻辑计费。
	t.Run("nil-owner", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		c1 := sfbClient(50, srv)
		c2 := sfbClient(51, srv)
		c2.WSServer = nil
		sp := sfbJoinSpace(t, "sfb-nil-owner", c1, c2)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		msg1 := testSendRecv(c1)
		msg2 := testSendRecv(c2)
		if msg1.frame != nil || !msg1.globalCharged || msg2.frame != nil || msg2.globalCharged {
			t.Fatalf("nil owner msgs = %+v / %+v", msg1, msg2)
		}
		c1.releaseMessageBudget(msg1)
		c2.releaseMessageBudget(msg2)
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("nil owner global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 {
			t.Fatalf("nil owner stats = %+v", st)
		}
	})

	// 不同配置代次（同 Server 重建配置快照）：整场回退逻辑计费。
	t.Run("different-config-generation", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		c1 := sfbClient(52, srv)
		newCfg := srv.cfg.Clone()
		newCfg.SetConfigGeneration(0)
		srv.cfg = newCfg
		srv.config = newCfg.Clone()
		c2 := sfbClient(53, srv)
		sp := sfbJoinSpace(t, "sfb-diff-gen", c1, c2)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		for _, c := range []*Client{c1, c2} {
			msg := testSendRecv(c)
			if msg.frame != nil || !msg.globalCharged {
				t.Fatalf("diff gen msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("diff gen global = %d", got)
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 || st.BudgetMode != "single_charge" {
			t.Fatalf("diff gen stats = %+v", st)
		}
	})

	// 混合 sendCh==nil（同步直写）：整场回退逻辑；直写成员不占队列预算。
	t.Run("mixed-send-ch-nil", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		directConn, directPeer := spaceDesignNewWSPair(t)
		direct := NewWebSocketClient(54, "sfb-direct", "/", PC_WEB, directConn, srv)
		direct.OnError = func(EventError, error) {}
		testDisableSendQueue(direct)
		queued := sfbClient(55, srv)
		sp := sfbJoinSpace(t, "sfb-mixed-sendch", direct, queued)
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			t.Fatalf("errs = %v", errs)
		}
		mt, data := spaceDesignReadMessage(t, directPeer)
		if mt != websocket.BinaryMessage || string(data) != string(payload) {
			t.Fatalf("direct write = %d/%q", mt, data)
		}
		msg := testSendRecv(queued)
		if msg.frame != nil || !msg.globalCharged || msg.globalBytes != int64(len(payload)) {
			t.Fatalf("queued msg under mixed sendCh = %+v", msg)
		}
		if srv.GlobalQueuedBytes() != int64(len(payload)) {
			t.Fatalf("mixed sendCh global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 {
			t.Fatalf("mixed sendCh stats = %+v", st)
		}
		queued.releaseMessageBudget(msg)
		_ = directConn.Close()
	})
}

func TestSharedFrameBudgetEligibilityBranches(t *testing.T) {
	srvOn := sfbServer(true, 100, 100)
	genOn := srvOn.configGeneration()
	payloadLen := 8

	mustMember := func(c *Client) []spaceMember {
		return []spaceMember{{id: c.ID, client: c, token: 1}}
	}
	newCandidate := func(id int64, owner *Server, cfg *WSConfig) *Client {
		c := &Client{
			ID:       id,
			WSServer: owner,
			config:   cfg,
		}
		testSetSendQueue(c, 1)
		return c
	}
	validCfg := func(gen uint64) *WSConfig {
		return func() *WSConfig {
			c := &WSConfig{Addr: "x", SharedPayloadSingleCharge: true, MaxTotalQueuedBytes: 100}
			c.SetConfigGeneration(gen)
			return c
		}()
	}
	sp, _ := NewSpace("sfb-eligibility", nil)

	if got := sp.newSharedFrameBudget(nil, false, 0, 0); got != nil {
		t.Fatal("zero payload should bypass frame budget")
	}
	if got := sp.newSharedFrameBudget([]spaceMember{{id: 1}}, false, 0, payloadLen); got != nil {
		t.Fatal("nil client should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, validCfg(genOn))), true, 1, payloadLen); got != nil {
		t.Fatal("single excluded recipient should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, nil, validCfg(genOn))), false, 0, payloadLen); got != nil {
		t.Fatal("nil owner should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, nil)), false, 0, payloadLen); got != nil {
		t.Fatal("nil client config should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, func() *WSConfig {
		c := &WSConfig{SharedPayloadSingleCharge: false}
		c.SetConfigGeneration(genOn)
		return c
	}())), false, 0, payloadLen); got != nil {
		t.Fatal("non opt-in config should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, validCfg(0))), false, 0, payloadLen); got != nil {
		t.Fatal("zero config generation should not create frame budget")
	}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, validCfg(genOn+1))), false, 0, payloadLen); got != nil {
		t.Fatal("mismatched config generation should not create frame budget")
	}
	// owner 配置缺失 / 非 opt-in / 全局预算禁用。
	srvNoCfg := &Server{serverMutex: new(sync.RWMutex)}
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvNoCfg, validCfg(1))), false, 0, payloadLen); got != nil {
		t.Fatal("owner without config should not create frame budget")
	}
	srvOff := sfbServer(false, 100, 100)
	genOff := srvOff.configGeneration()
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOff, validCfg(genOff))), false, 0, payloadLen); got != nil {
		t.Fatal("owner config non opt-in should not create frame budget")
	}
	srvNoGlobal := sfbServer(true, 0, 100)
	genNoGlobal := srvNoGlobal.configGeneration()
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvNoGlobal, validCfg(genNoGlobal))), false, 0, payloadLen); got != nil {
		t.Fatal("owner without global budget should not create frame budget")
	}
	// sendCh==nil。
	nilSend := newCandidate(1, srvOn, validCfg(genOn))
	testDisableSendQueue(nilSend)
	if got := sp.newSharedFrameBudget(mustMember(nilSend), false, 0, payloadLen); got != nil {
		t.Fatal("sendCh nil should not create frame budget")
	}
	// 单收件人 N=1。
	if got := sp.newSharedFrameBudget(mustMember(newCandidate(1, srvOn, validCfg(genOn))), false, 0, payloadLen); got != nil {
		t.Fatal("N=1 should not create frame budget")
	}
	// 合法 N=2。
	c1 := newCandidate(1, srvOn, validCfg(genOn))
	c2 := newCandidate(2, srvOn, validCfg(genOn))
	frame := sp.newSharedFrameBudget([]spaceMember{{client: c1}, {client: c2}}, false, 0, payloadLen)
	if frame == nil || frame.owner != srvOn || frame.configGen != genOn || frame.claims.Capacity() != 2 {
		t.Fatalf("valid frame budget = %+v", frame)
	}
	frame.releaseBase()
}

// ==================== frameBudget unit state machine ====================

func TestFrameBudgetStateMachineUnit(t *testing.T) {
	// nil 防御分支。
	var nilF *frameBudget
	if nilF.tryStartReservation() {
		t.Fatal("nil tryStartReservation")
	}
	if err := nilF.reserveGlobal(1); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("nil reserveGlobal = %v", err)
	}
	if err := nilF.waitReady(nil, 0); err != nil {
		t.Fatalf("nil waitReady = %v", err)
	}
	if _, ok := nilF.acquireClaim(); ok {
		t.Fatal("nil acquireClaim")
	}
	nilF.releaseEntry(0)
	nilF.releaseBase()
	nilF.releaseRef()
	nilF.releaseGlobal()

	// owner nil：reserveGlobal 直接失败。
	fNoOwner := newFrameBudget(nil, 0, 1)
	if !fNoOwner.tryStartReservation() {
		t.Fatal("start reservation")
	}
	if err := fNoOwner.reserveGlobal(5); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("owner nil reserve = %v", err)
	}
	if st := frameBudgetState(fNoOwner.state.Load()); st != frameBudgetFailed {
		t.Fatalf("owner nil state = %d", st)
	}

	// 非 reserving 状态调用 finish 应保持无操作。
	fIdle := newFrameBudget(sfbServer(true, 10, 10), 1, 1)
	fIdle.finishReserved(5)
	fIdle.finishFailed(errors.New("ignored"))
	if st := frameBudgetState(fIdle.state.Load()); st != frameBudgetUnreserved {
		t.Fatalf("idle state changed: %d", st)
	}
	// waitResultError nil 回退。
	fIdle.mu.Lock()
	fIdle.state.Store(uint32(frameBudgetFailed))
	fIdle.err = nil
	fIdle.mu.Unlock()
	if err := fIdle.waitResultError(); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("waitResultError fallback = %v", err)
	}
	// finishFailed(nil) 使用默认错误。
	fNilErr := newFrameBudget(sfbServer(true, 10, 10), 1, 1)
	if !fNilErr.tryStartReservation() {
		t.Fatal("start reservation")
	}
	fNilErr.finishFailed(nil)
	if err := fNilErr.waitResultError(); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("finishFailed(nil) = %v", err)
	}
	if err := fNilErr.waitReady(nil, 0); err != nil {
		t.Fatalf("waitReady on settled = %v", err)
	}
	if err := fNilErr.waitReady(nil, 0); err != nil {
		t.Fatalf("waitReady on closed = %v", err)
	}

	// claim 位图：越界、重复释放、异常计数。
	srv := sfbServer(true, 100, 100)
	fClaims := newFrameBudget(srv, 1, 2)
	if fClaims.claims == nil || fClaims.claims.WordCount() != 1 {
		t.Fatalf("claims bitmap words = %d", fClaims.claims.WordCount())
	}
	if _, ok := fClaims.acquireClaim(); !ok {
		t.Fatal("first claim")
	}
	if _, ok := fClaims.acquireClaim(); !ok {
		t.Fatal("second claim")
	}
	if _, ok := fClaims.acquireClaim(); ok {
		t.Fatal("third claim should fail")
	}
	if srv.metrics.Snapshot().BudgetAnomalies != 1 {
		t.Fatalf("claim exhausted anomalies = %d", srv.metrics.Snapshot().BudgetAnomalies)
	}
	fClaims.releaseEntry(0)
	before := srv.metrics.Snapshot().BudgetAnomalies
	fClaims.releaseEntry(0)  // 重复释放
	fClaims.releaseEntry(99) // 非法索引
	fClaims.releaseEntry(^uint64(0))
	if srv.metrics.Snapshot().BudgetAnomalies != before+3 {
		t.Fatalf("duplicate/invalid release anomalies = %d, want %d", srv.metrics.Snapshot().BudgetAnomalies, before+3)
	}
	fClaims.releaseEntry(1)
	// 500 位以上 claim 覆盖多 word 计算分支。
	fBig := newFrameBudget(srv, 1, 130)
	for i := 0; i < 130; i++ {
		if _, ok := fBig.acquireClaim(); !ok {
			t.Fatalf("big claim %d failed", i)
		}
	}
	if fBig.claims.WordCount() != 3 {
		t.Fatalf("big claims words = %d", fBig.claims.WordCount())
	}
	for i := uint64(0); i < 130; i++ {
		fBig.releaseEntry(i)
	}
	fBig.releaseBase()
	// 二次基准释放与 refs<=0 防御。
	fDouble := newFrameBudget(srv, 1, 0)
	fDouble.releaseBase()
	before = srv.metrics.Snapshot().BudgetAnomalies
	fDouble.releaseBase()
	if srv.metrics.Snapshot().BudgetAnomalies != before+1 {
		t.Fatalf("double base release anomalies = %d, want %d", srv.metrics.Snapshot().BudgetAnomalies, before+1)
	}
	fDouble.refs.Store(0)
	before = srv.metrics.Snapshot().BudgetAnomalies
	fDouble.releaseRef()
	if srv.metrics.Snapshot().BudgetAnomalies != before+1 {
		t.Fatalf("ref underflow anomalies = %d, want %d", srv.metrics.Snapshot().BudgetAnomalies, before+1)
	}
	// 非 reserved 状态释放全局不产生计费；二次调用命中 released CAS 重复分支并计异常。
	relSrv := sfbServer(true, 10, 10)
	fRel := newFrameBudget(relSrv, 1, 1)
	fRel.mu.Lock()
	fRel.state.Store(uint32(frameBudgetReserved))
	fRel.bytes = 5
	fRel.mu.Unlock()
	fRel.releaseGlobal()
	if relSrv.metrics.Snapshot().FrameBudgetReleases != 1 || relSrv.GlobalQueuedBytes() != 0 {
		// 未真实预留时下界保护会计异常，但全局计数不得下溢。
		if relSrv.GlobalQueuedBytes() != 0 {
			t.Fatalf("releaseGlobal underflowed global: %d", relSrv.GlobalQueuedBytes())
		}
	}
	anomBefore := relSrv.metrics.Snapshot().BudgetAnomalies
	fRel.releaseGlobal()
	if relSrv.metrics.Snapshot().BudgetAnomalies != anomBefore+1 {
		t.Fatalf("second releaseGlobal anomaly = %d, want %d", relSrv.metrics.Snapshot().BudgetAnomalies, anomBefore+1)
	}
	// owner nil 的 reserved bytes>0 分支：不访问 owner 统计/释放。
	fNoOwnerRel := newFrameBudget(nil, 1, 1)
	fNoOwnerRel.mu.Lock()
	fNoOwnerRel.state.Store(uint32(frameBudgetReserved))
	fNoOwnerRel.bytes = 5
	fNoOwnerRel.mu.Unlock()
	fNoOwnerRel.releaseGlobal()
}

func TestFrameBudgetReserveSuccessAndFailureTransitions(t *testing.T) {
	srv := sfbServer(true, 100, 100)
	frame := newFrameBudget(srv, srv.configGeneration(), 2)
	if !frame.tryStartReservation() {
		t.Fatal("start")
	}
	if err := frame.reserveGlobal(30); err != nil {
		t.Fatalf("reserveGlobal: %v", err)
	}
	if srv.GlobalQueuedBytes() != 30 {
		t.Fatalf("global = %d", srv.GlobalQueuedBytes())
	}
	st := srv.Stats()
	if st.SharedFramesActive != 1 || st.SharedFrameBytes != 30 || st.FrameBudgetReserves != 1 || st.FrameBudgetReleases != 0 {
		t.Fatalf("reserved stats = %+v", st)
	}
	frame.releaseBase()
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("global after release = %d", srv.GlobalQueuedBytes())
	}
	st = srv.Stats()
	if st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 || st.FrameBudgetReserves != 1 ||
		st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
		t.Fatalf("released stats = %+v", st)
	}

	// charged=false,reserved=true：reserved 但零字节，不统计/不释放。
	srvZero := sfbServer(true, 100, 100)
	srvZero.frameBudgetReserveHook = func(int64) (bool, bool) { return false, true }
	fZero := newFrameBudget(srvZero, srvZero.configGeneration(), 1)
	if !fZero.tryStartReservation() {
		t.Fatal("start zero")
	}
	if err := fZero.reserveGlobal(10); err != nil {
		t.Fatalf("zero charged reserve = %v", err)
	}
	if st := srvZero.Stats(); st.FrameBudgetReserves != 0 || st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 {
		t.Fatalf("zero charged stats = %+v", st)
	}
	fZero.releaseBase()
	if st := srvZero.Stats(); st.FrameBudgetReleases != 0 || st.BudgetAnomalies != 0 {
		t.Fatalf("zero charged release stats = %+v", st)
	}

	// reserveGlobal 失败终态 + 等待者唤醒。
	srvFail := sfbServer(true, 10, 10)
	fFail := newFrameBudget(srvFail, srvFail.configGeneration(), 1)
	if !fFail.tryStartReservation() {
		t.Fatal("start fail")
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- fFail.waitReady(nil, time.Second) }()
	sfbWaitCondition(t, time.Second, func() bool {
		fFail.mu.Lock()
		ready := fFail.ready != nil
		fFail.mu.Unlock()
		return ready
	}, "waiter did not create ready channel")
	if err := fFail.reserveGlobal(20); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("reserve fail err = %v", err)
	}
	if err := <-waitDone; err != nil {
		t.Fatalf("waitReady after fail = %v", err)
	}
	if err := fFail.waitResultError(); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("waitResultError = %v", err)
	}
	fFail.releaseBase()

	// owner panic：defer/recover 收敛 failed(err) 并唤醒等待者。
	srvPanic := sfbServer(true, 100, 100)
	panicSentinel := errors.New("reserve boom")
	srvPanic.frameBudgetReserveHook = func(int64) (bool, bool) { panic(panicSentinel) }
	fPanic := newFrameBudget(srvPanic, srvPanic.configGeneration(), 1)
	if !fPanic.tryStartReservation() {
		t.Fatal("start panic")
	}
	panicWait := make(chan error, 1)
	go func() { panicWait <- fPanic.waitReady(nil, time.Second) }()
	sfbWaitCondition(t, time.Second, func() bool {
		fPanic.mu.Lock()
		ready := fPanic.ready != nil
		fPanic.mu.Unlock()
		return ready
	}, "panic waiter did not create ready channel")
	if err := fPanic.reserveGlobal(20); !errors.Is(err, panicSentinel) {
		t.Fatalf("panic reserve err = %v", err)
	}
	if err := <-panicWait; err != nil {
		t.Fatalf("waitReady after panic = %v", err)
	}
	if err := fPanic.waitResultError(); !errors.Is(err, panicSentinel) {
		t.Fatalf("panic waitResultError = %v", err)
	}
	fPanic.releaseBase()

	// 提前返回（Goexit 触发 defer recover=nil）收敛为 aborted 错误。
	srvAbort := sfbServer(true, 100, 100)
	srvAbort.frameBudgetReserveHook = func(int64) (bool, bool) {
		runtime.Goexit()
		return false, false
	}
	fAbort := newFrameBudget(srvAbort, srvAbort.configGeneration(), 1)
	if !fAbort.tryStartReservation() {
		t.Fatal("start abort")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fAbort.reserveGlobal(10)
	}()
	<-done
	if err := fAbort.waitResultError(); !errors.Is(err, errFrameBudgetReservationAborted) {
		t.Fatalf("abort waitResultError = %v", err)
	}
	fAbort.releaseBase()
}

func TestFrameBudgetWaitReadyContextAndTimeout(t *testing.T) {
	srv := sfbServer(true, 100, 100)
	f := newFrameBudget(srv, srv.configGeneration(), 1)
	if !f.tryStartReservation() {
		t.Fatal("start")
	}
	// timeout 分支。
	if err := f.waitReady(nil, 5*time.Millisecond); !errors.Is(err, errFrameBudgetWaitTimeout) {
		t.Fatalf("waitReady timeout = %v", err)
	}
	// ctx 取消分支。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := f.waitReady(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitReady canceled = %v", err)
	}
	// timeout<=0 且 ctx nil：由 owner 关闭 ready 唤醒。
	waitDone := make(chan error, 1)
	go func() { waitDone <- f.waitReady(nil, 0) }()
	sfbWaitCondition(t, time.Second, func() bool {
		f.mu.Lock()
		ready := f.ready != nil
		f.mu.Unlock()
		return ready
	}, "waitReady blocking waiter ready not created")
	f.finishFailed(errors.New("done"))
	if err := <-waitDone; err != nil {
		t.Fatalf("waitReady wake = %v", err)
	}
	// 状态已 settled 时立即返回（readyClosed 为 true 走首分支）。
	if err := f.waitReady(nil, time.Second); err != nil {
		t.Fatalf("waitReady settled = %v", err)
	}
	// 非 reserving/unreserved 状态且 readyClosed=false 时立即返回。
	f2 := newFrameBudget(srv, 1, 1)
	f2.state.Store(uint32(frameBudgetReserved))
	if err := f2.waitReady(nil, time.Second); err != nil {
		t.Fatalf("waitReady reserved state = %v", err)
	}
}

// ==================== concurrent reservation / waiter integration ====================

func TestSharedFrameBudgetConcurrentEntriesSingleReserve(t *testing.T) {
	srv := sfbServer(true, 4096, 4096)
	const n = 16
	clients := make([]*Client, 0, n)
	for i := 0; i < n; i++ {
		clients = append(clients, sfbClient(int64(200+i), srv))
	}
	sp := sfbJoinSpace(t, "sfb-concurrent-entries", clients...)
	members := sp.snapshotMembers()
	payload := []byte("concurrent")
	for iter := 0; iter < 20; iter++ {
		frame := newFrameBudget(srv, srv.configGeneration(), n)
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, n)
		for i, member := range members {
			_ = i
			wg.Add(1)
			go func(m spaceMember) {
				defer wg.Done()
				<-start
				errCh <- m.client.sendPreparedForSpaceFrame(sp, m.token, websocket.BinaryMessage, payload, false, frame)
			}(member)
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatalf("iter %d send err = %v", iter, err)
			}
		}
		frame.releaseBase()
		if got := srv.GlobalQueuedBytes(); got != int64(len(payload)) {
			t.Fatalf("iter %d global = %d, want %d", iter, got, len(payload))
		}
		if st := srv.Stats(); st.FrameBudgetReserves != uint64(iter+1) || st.SharedFramesActive != 1 ||
			st.SharedFrameBytes != int64(len(payload)) {
			t.Fatalf("iter %d stats = %+v", iter, st)
		}
		for _, c := range clients {
			msgs := testSendDrain(c, true)
			if len(msgs) != 1 {
				t.Fatalf("iter %d client %d msgs = %d", iter, c.ID, len(msgs))
			}
		}
		if got := srv.GlobalQueuedBytes(); got != 0 {
			t.Fatalf("iter %d global after drain = %d", iter, got)
		}
		if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != uint64(iter+1) ||
			st.BudgetAnomalies != 0 {
			t.Fatalf("iter %d final stats = %+v", iter, st)
		}
	}
}

func TestSharedFrameBudgetWaiterBlocksOutsideLockAndRevalidates(t *testing.T) {
	// manualReserving 构造已处于 reserving 的帧，启动 waiter 在锁外等待 ready。
	manualReserving := func(t *testing.T, waiter *Client, sp *Space, payload []byte) (*frameBudget, chan error, func()) {
		t.Helper()
		srv := waiter.WSServer
		frame := newFrameBudget(srv, srv.configGeneration(), 2)
		if !frame.tryStartReservation() {
			t.Fatal("start reservation")
		}
		members := sp.snapshotMembers()
		var wm spaceMember
		for _, m := range members {
			if m.client == waiter {
				wm = m
			}
		}
		done := make(chan error, 1)
		go func() {
			done <- waiter.sendPreparedForSpaceFrame(sp, wm.token, websocket.BinaryMessage, payload, false, frame)
		}()
		sfbWaitCondition(t, time.Second, func() bool {
			frame.mu.Lock()
			ready := frame.ready != nil
			frame.mu.Unlock()
			return ready
		}, "waiter did not wait on ready")
		if waiter.Stats().QueuedBytes != int64(len(payload)) {
			t.Fatalf("waiter local budget should be reserved while waiting: %d", waiter.Stats().QueuedBytes)
		}
		// 返回的 finish 模拟 owner 预留成功；调用方必须在唤醒 waiter 后释放 base。
		finish := func() {
			srv.reserveGlobalQueuedBytesCharged(int64(len(payload)))
			frame.finishReserved(int64(len(payload)))
		}
		return frame, done, finish
	}
	payload := []byte("12345678")

	// 正常唤醒：重新复核后 reserved 入队，成功入队持有帧引用。
	t.Run("reserved-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(300, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-ok", waiter)
		frame, done, finish := manualReserving(t, waiter, sp, payload)
		finish()
		if err := <-done; err != nil {
			t.Fatalf("waiter send err = %v", err)
		}
		frame.releaseBase()
		if got := srv.GlobalQueuedBytes(); got != int64(len(payload)) {
			t.Fatalf("reserved wake global = %d", got)
		}
		msgs := testSendDrain(waiter, true)
		if len(msgs) != 1 || msgs[0].frame != frame {
			t.Fatalf("reserved wake msgs = %+v", msgs)
		}
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("reserved wake global after drain = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
			t.Fatalf("reserved wake stats = %+v", st)
		}
	})

	// 唤醒后成员关系失效：释放等待期间保留的本地预留并静默跳过。
	t.Run("member-invalid-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(301, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-invalid", waiter)
		frame, done, _ := manualReserving(t, waiter, sp, payload)
		if err := sp.DeleteClient(waiter.ID); err != nil {
			t.Fatal(err)
		}
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, errSpaceMemberNotCurrent) {
			t.Fatalf("member invalid err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || testSendLen(waiter) != 0 {
			t.Fatalf("member invalid rollback stats=%+v/%d", waiter.Stats(), testSendLen(waiter))
		}
		if srv.GlobalQueuedBytes() != 0 || srv.Stats().BudgetAnomalies != 0 {
			t.Fatalf("member invalid server stats=%d/%+v", srv.GlobalQueuedBytes(), srv.Stats())
		}
	})

	// 唤醒后空间已删除。
	t.Run("space-deleted-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(302, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-deleted", waiter)
		frame, done, _ := manualReserving(t, waiter, sp, payload)
		sp.markDeleted()
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, errSpaceMemberNotCurrent) {
			t.Fatalf("space deleted err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || testSendLen(waiter) != 0 {
			t.Fatalf("space deleted rollback stats=%+v/%d", waiter.Stats(), testSendLen(waiter))
		}
	})

	// 唤醒后 requireAuth 当前态失败：释放本地预留并返回 ErrNotAuthenticated。
	t.Run("auth-false-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(303, srv)
		waiter.rwMutex.Lock()
		testSetClientAuth(waiter, true)
		waiter.rwMutex.Unlock()
		sp := sfbJoinSpace(t, "sfb-waiter-auth", waiter)
		frame := newFrameBudget(srv, srv.configGeneration(), 2)
		if !frame.tryStartReservation() {
			t.Fatal("start")
		}
		m := sp.snapshotMembers()
		done := make(chan error, 1)
		go func() {
			done <- waiter.sendPreparedForSpaceFrame(sp, m[0].token, websocket.BinaryMessage, payload, true, frame)
		}()
		sfbWaitCondition(t, time.Second, func() bool {
			frame.mu.Lock()
			ready := frame.ready != nil
			frame.mu.Unlock()
			return ready
		}, "auth waiter ready not created")
		waiter.rwMutex.Lock()
		testSetClientAuth(waiter, false)
		waiter.rwMutex.Unlock()
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, ErrNotAuthenticated) {
			t.Fatalf("waiter auth err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || waiter.Stats().DroppedMessages != 0 {
			t.Fatalf("auth waiter stats = %+v", waiter.Stats())
		}
	})

	// 唤醒后连接失效（Conn nil）：释放本地预留并返回 ErrClientClosed。
	t.Run("conn-nil-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(304, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-conn", waiter)
		frame, done, _ := manualReserving(t, waiter, sp, payload)
		waiter.rwMutex.Lock()
		testSetClientConn(waiter, nil)
		waiter.rwMutex.Unlock()
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, ErrClientClosed) {
			t.Fatalf("conn nil err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || waiter.Stats().DroppedMessages != 0 || testSendLen(waiter) != 0 {
			t.Fatalf("conn nil stats = %+v", waiter.Stats())
		}
	})

	// 唤醒后 asyncCloseStarted 置位：释放本地预留并静默跳过。
	t.Run("async-close-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(305, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-async", waiter)
		frame, done, _ := manualReserving(t, waiter, sp, payload)
		waiter.asyncCloseStarted.Store(true)
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, errSpaceMemberNotCurrent) {
			t.Fatalf("async close err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || testSendLen(waiter) != 0 {
			t.Fatalf("async close stats = %+v", waiter.Stats())
		}
	})

	// 唤醒后客户端状态 CLOSED：释放本地预留并静默跳过。
	t.Run("closed-status-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		waiter := sfbClient(306, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-closed", waiter)
		frame, done, _ := manualReserving(t, waiter, sp, payload)
		waiter.rwMutex.Lock()
		testSetClientStatus(waiter, CLOSED)
		waiter.rwMutex.Unlock()
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, errSpaceMemberNotCurrent) {
			t.Fatalf("closed status err = %v", err)
		}
		frame.releaseBase()
		if waiter.Stats().QueuedBytes != 0 || testSendLen(waiter) != 0 {
			t.Fatalf("closed status stats = %+v", waiter.Stats())
		}
	})

	// 唤醒后 owner 失败（failed 终态）：返回同一终端错误并释放本地预留。
	t.Run("failed-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 5, 4096)
		owner := sfbClient(310, srv)
		waiter := sfbClient(311, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-failed", owner, waiter)
		frame, done, _ := manualReserving(t, waiter, sp, []byte("0123456789"))
		// 额外验证其他条目也得到同一终端错误。
		members := sp.snapshotMembers()
		var om spaceMember
		for _, m := range members {
			if m.client == owner {
				om = m
			}
		}
		ownerErr := make(chan error, 1)
		go func() {
			ownerErr <- owner.sendPreparedForSpaceFrame(sp, om.token, websocket.BinaryMessage, []byte("0123456789"), false, frame)
		}()
		// 等待 owner 也看到 reserving 后进入等待，再以失败终态唤醒两者。
		sfbWaitCondition(t, time.Second, func() bool {
			return owner.Stats().QueuedBytes == 10
		}, "owner did not reserve local while waiting")
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("waiter failed err = %v", err)
		}
		if err := <-ownerErr; !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("owner failed err = %v", err)
		}
		frame.releaseBase()
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("failed global = %d", srv.GlobalQueuedBytes())
		}
		if owner.Stats().QueuedBytes != 0 || waiter.Stats().QueuedBytes != 0 {
			t.Fatalf("failed local leak owner=%d waiter=%d", owner.Stats().QueuedBytes, waiter.Stats().QueuedBytes)
		}
		if owner.Stats().DroppedMessages != 1 || waiter.Stats().DroppedMessages != 1 {
			t.Fatalf("failed dropped = %d/%d", owner.Stats().DroppedMessages, waiter.Stats().DroppedMessages)
		}
		if st := srv.Stats(); st.FrameBudgetReserves != 0 || st.FrameBudgetReleases != 0 || st.BudgetAnomalies != 0 {
			t.Fatalf("failed stats = %+v", st)
		}
	})
}

func TestSharedFrameBudgetWaiterTimeoutAndSendChNilBranches(t *testing.T) {
	// 等待超时：释放本地预留并上报内部超时错误。
	t.Run("wait-timeout", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		owner := sfbClient(320, srv)
		waiter := sfbClient(321, srv)
		sp := sfbJoinSpace(t, "sfb-waiter-timeout", owner, waiter)
		hookEntered := make(chan struct{})
		releaseHook := make(chan struct{})
		var once sync.Once
		srv.frameBudgetReserveHook = func(size int64) (bool, bool) {
			once.Do(func() { close(hookEntered) })
			<-releaseHook
			return srv.reserveGlobalQueuedBytesCharged(size)
		}
		frame := newFrameBudget(srv, srv.configGeneration(), 2)
		members := sp.snapshotMembers()
		var om, wm spaceMember
		for _, m := range members {
			if m.client == owner {
				om = m
			} else {
				wm = m
			}
		}
		ownerErr := make(chan error, 1)
		go func() {
			ownerErr <- owner.sendPreparedForSpaceFrame(sp, om.token, websocket.BinaryMessage, []byte("01234567"), false, frame)
		}()
		<-hookEntered
		start := time.Now()
		err := waiter.sendPreparedForSpaceFrame(sp, wm.token, websocket.BinaryMessage, []byte("01234567"), false, frame)
		if !errors.Is(err, errFrameBudgetWaitTimeout) {
			t.Fatalf("waiter timeout err = %v", err)
		}
		if time.Since(start) < frameBudgetWaitTimeout/2 {
			t.Fatalf("waiter returned too early: %v", time.Since(start))
		}
		if waiter.Stats().QueuedBytes != 0 || waiter.Stats().DroppedMessages != 1 {
			t.Fatalf("waiter timeout stats = %+v", waiter.Stats())
		}
		close(releaseHook)
		if err := <-ownerErr; err != nil {
			t.Fatalf("owner err = %v", err)
		}
		frame.releaseBase()
		testSendDrain(owner, true)
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("timeout global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.BudgetAnomalies != 0 || st.SharedFramesActive != 0 {
			t.Fatalf("timeout stats = %+v", st)
		}
	})

	// 唤醒后 sendCh==nil：释放本地预留并走直写。
	t.Run("sendch-nil-after-wake", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		owner := sfbClient(322, srv)
		conn, peer := spaceDesignNewWSPair(t)
		waiter := NewWebSocketClient(323, "sfb-waiter-direct", "/", PC_WEB, conn, srv)
		waiter.OnError = func(EventError, error) {}
		waiter.sendOnce.Do(func() {})
		sp := sfbJoinSpace(t, "sfb-waiter-sendch-nil", owner, waiter)
		hookEntered := make(chan struct{})
		releaseHook := make(chan struct{})
		var once sync.Once
		srv.frameBudgetReserveHook = func(size int64) (bool, bool) {
			once.Do(func() { close(hookEntered) })
			<-releaseHook
			return srv.reserveGlobalQueuedBytesCharged(size)
		}
		frame := newFrameBudget(srv, srv.configGeneration(), 2)
		members := sp.snapshotMembers()
		var om, wm spaceMember
		for _, m := range members {
			if m.client == owner {
				om = m
			} else {
				wm = m
			}
		}
		ownerErr := make(chan error, 1)
		go func() {
			ownerErr <- owner.sendPreparedForSpaceFrame(sp, om.token, websocket.BinaryMessage, []byte("direct!!"), false, frame)
		}()
		<-hookEntered
		waiterDone := make(chan error, 1)
		go func() {
			waiterDone <- waiter.sendPreparedForSpaceFrame(sp, wm.token, websocket.BinaryMessage, []byte("direct!!"), false, frame)
		}()
		sfbWaitCondition(t, time.Second, func() bool {
			frame.mu.Lock()
			ready := frame.ready != nil
			frame.mu.Unlock()
			return ready
		}, "sendch nil waiter ready not created")
		waiter.rwMutex.Lock()
		testDisableSendQueue(waiter)
		waiter.rwMutex.Unlock()
		close(releaseHook)
		if err := <-ownerErr; err != nil {
			t.Fatalf("owner err = %v", err)
		}
		if err := <-waiterDone; err != nil {
			t.Fatalf("waiter direct err = %v", err)
		}
		mt, data := spaceDesignReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(data) != "direct!!" {
			t.Fatalf("waiter direct write = %d/%q", mt, data)
		}
		if waiter.Stats().QueuedBytes != 0 {
			t.Fatalf("waiter local after direct = %d", waiter.Stats().QueuedBytes)
		}
		frame.releaseBase()
		testSendDrain(owner, true)
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("sendch nil global = %d", srv.GlobalQueuedBytes())
		}
		_ = conn.Close()
	})
}

func TestSharedFrameBudgetFinalLockValidationAndClaimErrors(t *testing.T) {
	payload := []byte("12345678")
	srv := sfbServer(true, 4096, 4096)
	baseClient := sfbClient(400, srv)
	sp := sfbJoinSpace(t, "sfb-validation", baseClient)
	members := sp.snapshotMembers()
	token := members[0].token

	// nil client / nil RWMutex。
	if err := (*Client)(nil).sendPreparedForSpaceFrame(sp, token, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("nil client err = %v", err)
	}
	noMutex := &Client{ID: 401}
	if err := noMutex.sendPreparedForSpaceFrame(sp, 0, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("nil mutex err = %v", err)
	}

	// asyncCloseStarted 预检。
	closed := sfbClient(402, srv)
	closed.asyncCloseStarted.Store(true)
	sp2 := sfbJoinSpace(t, "sfb-validation-async", closed)
	m2 := sp2.snapshotMembers()
	if err := closed.sendPreparedForSpaceFrame(sp2, m2[0].token, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("async close precheck err = %v", err)
	}

	// 状态 CLOSED（锁内检查）。
	statusClosed := sfbClient(403, srv)
	sp3 := sfbJoinSpace(t, "sfb-validation-closed", statusClosed)
	m3 := sp3.snapshotMembers()
	statusClosed.rwMutex.Lock()
	testSetClientStatus(statusClosed, CLOSED)
	statusClosed.rwMutex.Unlock()
	if err := statusClosed.sendPreparedForSpaceFrame(sp3, m3[0].token, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); !errors.Is(err, errSpaceMemberNotCurrent) {
		t.Fatalf("closed status err = %v", err)
	}

	// requireAuth 失败。
	unauth := sfbClient(404, srv)
	sp4 := sfbJoinSpace(t, "sfb-validation-auth", unauth)
	m4 := sp4.snapshotMembers()
	if err := unauth.sendPreparedForSpaceFrame(sp4, m4[0].token, websocket.BinaryMessage, payload, true, newFrameBudget(srv, 1, 1)); !errors.Is(err, ErrNotAuthenticated) {
		t.Fatalf("require auth err = %v", err)
	}

	// Conn nil（通过成员/权限后）。
	noConn := sfbClient(405, srv)
	sp5 := sfbJoinSpace(t, "sfb-validation-conn", noConn)
	m5 := sp5.snapshotMembers()
	noConn.rwMutex.Lock()
	testSetClientConn(noConn, nil)
	noConn.rwMutex.Unlock()
	if err := noConn.sendPreparedForSpaceFrame(sp5, m5[0].token, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("nil conn err = %v", err)
	}

	// sendCh nil 在本地预留前直接写（真实连接）。
	conn6, peer6 := spaceDesignNewWSPair(t)
	direct := NewWebSocketClient(406, "sfb-direct-pre", "/", PC_WEB, conn6, srv)
	direct.OnError = func(EventError, error) {}
	testDisableSendQueue(direct)
	sp6 := sfbJoinSpace(t, "sfb-validation-direct", direct)
	m6 := sp6.snapshotMembers()
	if err := direct.sendPreparedForSpaceFrame(sp6, m6[0].token, websocket.BinaryMessage, payload, false, newFrameBudget(srv, 1, 1)); err != nil {
		t.Fatalf("pre direct send err = %v", err)
	}
	mt, data := spaceDesignReadMessage(t, peer6)
	if mt != websocket.BinaryMessage || string(data) != string(payload) {
		t.Fatalf("pre direct write = %d/%q", mt, data)
	}
	_ = conn6.Close()

	// claim 耗尽：释放本地预留并计数。
	claimClient := sfbClient(407, srv)
	sp7 := sfbJoinSpace(t, "sfb-validation-claim", claimClient)
	m7 := sp7.snapshotMembers()
	fullFrame := newFrameBudget(srv, srv.configGeneration(), 0)
	// 强制 reserved 状态（零 claim 容量）。
	fullFrame.mu.Lock()
	fullFrame.state.Store(uint32(frameBudgetReserved))
	fullFrame.mu.Unlock()
	beforeAnom := srv.metrics.Snapshot().BudgetAnomalies
	err := claimClient.sendPreparedForSpaceFrame(sp7, m7[0].token, websocket.BinaryMessage, payload, false, fullFrame)
	if !errors.Is(err, errFrameBudgetClaimExhausted) {
		t.Fatalf("claim exhausted err = %v", err)
	}
	if claimClient.Stats().QueuedBytes != 0 || claimClient.Stats().DroppedMessages != 1 {
		t.Fatalf("claim exhausted client stats = %+v", claimClient.Stats())
	}
	if srv.metrics.Snapshot().BudgetAnomalies != beforeAnom+1 {
		t.Fatalf("claim exhausted anomalies = %d", srv.metrics.Snapshot().BudgetAnomalies)
	}
	fullFrame.releaseBase()

	// 非法状态值：走 default 分支释放本地预留并返回内部错误。
	badClient := sfbClient(408, srv)
	sp8 := sfbJoinSpace(t, "sfb-validation-badstate", badClient)
	m8 := sp8.snapshotMembers()
	badFrame := newFrameBudget(srv, srv.configGeneration(), 1)
	badFrame.state.Store(99)
	err = badClient.sendPreparedForSpaceFrame(sp8, m8[0].token, websocket.BinaryMessage, payload, false, badFrame)
	if !errors.Is(err, errFrameBudgetClaimExhausted) {
		t.Fatalf("bad state err = %v", err)
	}
	if badClient.Stats().QueuedBytes != 0 {
		t.Fatalf("bad state local leak = %d", badClient.Stats().QueuedBytes)
	}
	badFrame.releaseBase()

	// 本地预算失败分支：不触碰 frame 状态。
	localFull := sfbClient(409, srv)
	localFull.localBudget.SetLimit(1)
	sp9 := sfbJoinSpace(t, "sfb-validation-local", localFull)
	m9 := sp9.snapshotMembers()
	localFrame := newFrameBudget(srv, srv.configGeneration(), 1)
	err = localFull.sendPreparedForSpaceFrame(sp9, m9[0].token, websocket.BinaryMessage, payload, false, localFrame)
	if !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("local full err = %v", err)
	}
	if st := frameBudgetState(localFrame.state.Load()); st != frameBudgetUnreserved {
		t.Fatalf("local full poisoned frame state = %d", st)
	}
	localFrame.releaseBase()
}

func TestSharedFrameBudgetRecheckAuthAndDeleteRace(t *testing.T) {
	// RecheckAuthOnSend 路径下的单次计费与权限拒绝跳过。
	srv := sfbServer(true, 4096, 4096)
	c1 := sfbClient(450, srv)
	c2 := sfbClient(451, srv)
	sp := sfbJoinSpace(t, "sfb-recheck", c1, c2)
	sp.SetRecheckAuthOnSend(true)
	var calls atomic.Int32
	sp.SetSpaceAuth(func(c *Client) bool {
		if c.ID == c2.ID {
			calls.Add(1)
			return false
		}
		return true
	})
	payload := []byte("recheck!!")
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != 1 || !errors.Is(errs[0], ErrNotAuthenticated) {
		t.Fatalf("recheck errs = %v", errs)
	}
	if calls.Load() != 1 {
		t.Fatalf("recheck auth calls = %d", calls.Load())
	}
	msg := testSendRecv(c1)
	if msg.frame == nil || msg.globalCharged {
		t.Fatalf("recheck c1 msg = %+v", msg)
	}
	c1.releaseMessageBudget(msg)
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("recheck global = %d", srv.GlobalQueuedBytes())
	}
	if st := srv.Stats(); st.FrameBudgetReserves != 1 || st.FrameBudgetReleases != 1 || st.SharedFramesActive != 0 {
		t.Fatalf("recheck stats = %+v", st)
	}
}

// ==================== release / in-flight / panic / close integration ====================

func TestSharedFrameBudgetDuplicateReleaseAndClaimOwnership(t *testing.T) {
	srv := sfbServer(true, 4096, 4096)
	c1 := sfbClient(500, srv)
	c2 := sfbClient(501, srv)
	sp := sfbJoinSpace(t, "sfb-dup-release", c1, c2)
	payload := []byte("dupcheck")
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("errs = %v", errs)
	}
	msg1 := testSendRecv(c1)
	msg2 := testSendRecv(c2)
	frame := msg1.frame
	if frame == nil || frame != msg2.frame || msg1.frameClaim == msg2.frameClaim {
		t.Fatalf("expected shared frame with distinct claims: %+v / %+v", msg1, msg2)
	}
	c1.releaseMessageBudget(msg1)
	beforeClient := c1.Stats().BudgetAnomalies
	beforeServer := srv.Stats().BudgetAnomalies
	// 同一消息重复释放：本地与 frame claim 均不得二次扣减/释放。
	c1.releaseMessageBudget(msg1)
	if c1.Stats().BudgetAnomalies != beforeClient+1 || srv.Stats().BudgetAnomalies != beforeServer+1 {
		t.Fatalf("duplicate release anomalies client=%d server=%d",
			c1.Stats().BudgetAnomalies, srv.Stats().BudgetAnomalies)
	}
	if srv.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("duplicate release prematurely changed global = %d", srv.GlobalQueuedBytes())
	}
	if st := srv.Stats(); st.SharedFramesActive != 1 || st.FrameBudgetReleases != 0 {
		t.Fatalf("duplicate release active stats = %+v", st)
	}
	c2.releaseMessageBudget(msg2)
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("after final release global = %d", srv.GlobalQueuedBytes())
	}
	if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 {
		t.Fatalf("duplicate release final stats = %+v", st)
	}
}

func TestSharedFrameBudgetInFlightForceSettle(t *testing.T) {
	srv := sfbServer(true, 4096, 4096)
	c1 := sfbClient(510, srv)
	c2 := sfbClient(511, srv)
	sp := sfbJoinSpace(t, "sfb-inflight", c1, c2)
	payload := []byte("inflight")
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("errs = %v", errs)
	}
	msg1 := testSendRecv(c1)
	msg2 := testSendRecv(c2)
	if !c1.claimInFlight(msg1) {
		t.Fatal("claim in-flight failed")
	}
	if !c1.settleInFlightBudget() {
		t.Fatal("settle in-flight failed")
	}
	if c1.Stats().QueuedBytes != 0 || c1.Stats().ForceSettledEntries != 1 {
		t.Fatalf("c1 force settle stats = %+v", c1.Stats())
	}
	if srv.Stats().ForceSettledEntries != 1 {
		t.Fatalf("server force settled = %d", srv.Stats().ForceSettledEntries)
	}
	// 仍在其他收件人持有期间，全局单次计费保持。
	if srv.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("global after one force settle = %d", srv.GlobalQueuedBytes())
	}
	// 写协程后到释放为幂等 no-op。
	c1.finishInFlight()
	c1.finishInFlight()
	if c1.Stats().BudgetAnomalies != 0 || srv.Stats().BudgetAnomalies != 0 {
		t.Fatalf("late finish recorded anomalies client=%d server=%d",
			c1.Stats().BudgetAnomalies, srv.Stats().BudgetAnomalies)
	}
	if srv.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("global after late release = %d", srv.GlobalQueuedBytes())
	}
	if string(msg1.data) != string(payload) {
		t.Fatalf("in-flight payload mutated: %q", msg1.data)
	}
	c2.releaseMessageBudget(msg2)
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("global after c2 release = %d", srv.GlobalQueuedBytes())
	}
	if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 {
		t.Fatalf("inflight final stats = %+v", st)
	}
}

func TestSharedFrameBudgetWritePanicAndCloseRelease(t *testing.T) {
	// 写协程 panic：当前帧引用释放，其他收件人仍持有帧时不提前释放全局；payload 不被清零。
	srv := sfbServer(true, 4096, 4096)
	c1 := sfbClient(520, srv)
	c2 := sfbClient(521, srv)
	sp := sfbJoinSpace(t, "sfb-write-panic", c1, c2)
	payload := []byte("panic-frame")
	if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("errs = %v", errs)
	}
	msg2 := testSendRecv(c2)
	c1.rwMutex.Lock()
	testSetClientConn(c1, &websocket.Conn{}) // 触发 writeRaw panic
	testSetClientStatus(c1, CONNECTED)
	c1.rwMutex.Unlock()
	c1.writeLoop()
	if c1.Stats().QueuedBytes != 0 {
		t.Fatalf("c1 local after write panic = %d", c1.Stats().QueuedBytes)
	}
	if srv.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("global after c1 panic = %d, want %d", srv.GlobalQueuedBytes(), len(payload))
	}
	if st := srv.Stats(); st.SharedFramesActive != 1 || st.FrameBudgetReleases != 0 {
		t.Fatalf("panic active stats = %+v", st)
	}
	if string(msg2.data) != string(payload) {
		t.Fatalf("c2 payload cleared after c1 panic: %q", msg2.data)
	}
	c2.releaseMessageBudget(msg2)
	if srv.GlobalQueuedBytes() != 0 {
		t.Fatalf("global after c2 release = %d", srv.GlobalQueuedBytes())
	}
	if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
		t.Fatalf("panic final stats = %+v", st)
	}

	// Close 排空释放：两个客户端队列中消息在 Close 时释放，帧引用归零。
	srv2 := sfbServer(true, 4096, 4096)
	connA, _ := spaceDesignNewWSPair(t)
	connB, _ := spaceDesignNewWSPair(t)
	ca := NewWebSocketClient(522, "sfb-close-a", "/", PC_WEB, connA, srv2)
	cb := NewWebSocketClient(523, "sfb-close-b", "/", PC_WEB, connB, srv2)
	ca.OnError = func(EventError, error) {}
	cb.OnError = func(EventError, error) {}
	ca.sendOnce.Do(func() {})
	cb.sendOnce.Do(func() {})
	sp2 := sfbJoinSpace(t, "sfb-close-release", ca, cb)
	if errs := sp2.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("close errs = %v", errs)
	}
	if srv2.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("close pre global = %d", srv2.GlobalQueuedBytes())
	}
	if err := ca.Close(); err != nil {
		t.Fatalf("close ca: %v", err)
	}
	if ca.Stats().QueuedBytes != 0 {
		t.Fatalf("ca local after close = %d", ca.Stats().QueuedBytes)
	}
	if srv2.GlobalQueuedBytes() != int64(len(payload)) {
		t.Fatalf("global after ca close = %d", srv2.GlobalQueuedBytes())
	}
	if err := cb.Close(); err != nil {
		t.Fatalf("close cb: %v", err)
	}
	if srv2.GlobalQueuedBytes() != 0 || srv2.Stats().SharedFramesActive != 0 {
		t.Fatalf("after close all global=%d stats=%+v", srv2.GlobalQueuedBytes(), srv2.Stats())
	}
	if st := srv2.Stats(); st.FrameBudgetReserves != 1 || st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
		t.Fatalf("close stats = %+v", st)
	}
}

func TestSharedFrameBudgetConcurrentBroadcastAndClose(t *testing.T) {
	srv := sfbServer(true, 1<<20, 1<<20)
	srv.cfg.SendQueueSize = 512
	const nClients = 8
	const broadcasters = 8
	const perBroadcaster = 40
	clients := make([]*Client, 0, nClients)
	for i := 0; i < nClients; i++ {
		clients = append(clients, sfbClient(int64(600+i), srv))
	}
	sp := sfbJoinSpace(t, "sfb-race", clients...)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < broadcasters; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			payload := []byte(fmt.Sprintf("race-%03d", g))
			for i := 0; i < perBroadcaster; i++ {
				if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
					t.Errorf("broadcast %d/%d errs = %v", g, i, errs)
					return
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()
	// 队列容量足够大，所有 N*M 消息已入队；帧全局字节按物理帧计。
	frameSize := int64(len("race-000"))
	if got := srv.GlobalQueuedBytes(); got != frameSize*broadcasters*perBroadcaster {
		t.Fatalf("concurrent global = %d, want %d", got, frameSize*broadcasters*perBroadcaster)
	}
	if st := srv.Stats(); st.FrameBudgetReserves != uint64(broadcasters*perBroadcaster) ||
		st.SharedFramesActive != broadcasters*perBroadcaster {
		t.Fatalf("concurrent active stats = %+v", st)
	}
	// 并发排空释放所有条目（每个客户端独立排空）。
	var drainWg sync.WaitGroup
	for _, c := range clients {
		drainWg.Add(1)
		go func(c *Client) {
			defer drainWg.Done()
			testSendDrain(c, true)
		}(c)
	}
	drainWg.Wait()
	if got := srv.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("concurrent after drain global = %d", got)
	}
	st := srv.Stats()
	if st.SharedFramesActive != 0 || st.SharedFrameBytes != 0 ||
		st.FrameBudgetReserves != uint64(broadcasters*perBroadcaster) ||
		st.FrameBudgetReleases != uint64(broadcasters*perBroadcaster) ||
		st.BudgetAnomalies != 0 || st.ForceSettledEntries != 0 {
		t.Fatalf("concurrent final stats = %+v", st)
	}

	// 并发广播 + 客户端 Close：Close 排空该客户端条目，其余收件人释放后全局归零。
	srv2 := sfbServer(true, 1<<20, 1<<20)
	conns := make([]*websocket.Conn, nClients)
	closeClients := make([]*Client, 0, nClients)
	for i := 0; i < nClients; i++ {
		conn, _ := spaceDesignNewWSPair(t)
		conns[i] = conn
		c := NewWebSocketClient(int64(700+i), "sfb-race-close", "/", PC_WEB, conn, srv2)
		c.OnError = func(EventError, error) {}
		c.sendOnce.Do(func() {})
		c.localBudget.SetLimit(1 << 20)
		closeClients = append(closeClients, c)
	}
	// 保证队列容量足够：配置 SendQueueSize=128 足够 40*?条（每客户端 8*20=160 超 128），降低发送次数。
	const rounds = 20
	sp2 := sfbJoinSpace(t, "sfb-race-close-space", closeClients...)
	var bwg sync.WaitGroup
	bStart := make(chan struct{})
	for g := 0; g < 4; g++ {
		bwg.Add(1)
		go func(g int) {
			defer bwg.Done()
			<-bStart
			payload := []byte("raceclose")
			for i := 0; i < rounds; i++ {
				errs := sp2.SendAllBytes(0, &payload)
				for _, err := range errs {
					if errors.Is(err, ErrSendQueueFull) {
						continue
					}
					t.Errorf("close-race broadcast err = %v", err)
					return
				}
			}
		}(g)
	}
	close(bStart)
	for _, c := range closeClients {
		if err := c.Close(); err != nil {
			t.Errorf("close %d: %v", c.ID, err)
		}
	}
	bwg.Wait()
	for _, c := range closeClients {
		testSendDrain(c, true)
	}
	if got := srv2.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("close-race global = %d", got)
	}
	st2 := srv2.Stats()
	if st2.SharedFramesActive != 0 || st2.SharedFrameBytes != 0 ||
		st2.FrameBudgetReserves != st2.FrameBudgetReleases || st2.BudgetAnomalies != 0 {
		t.Fatalf("close-race stats = %+v", st2)
	}
	for _, c := range closeClients {
		if cs := c.Stats(); cs.QueuedBytes != 0 || cs.BudgetAnomalies != 0 {
			t.Fatalf("close-race client %d stats = %+v", c.ID, cs)
		}
	}
}

// ==================== benchmarks ====================

func benchmarkSpaceSharedFrameOptIn(b *testing.B, n int, single bool) {
	srv := sfbServer(single, 1<<30, 1<<30)
	srv.cfg.SendQueueSize = n + 16
	clients := make([]*Client, 0, n)
	for i := 0; i < n; i++ {
		c := NewWebSocketClient(int64(i+1), "sfb-bench", "/", PC_WEB, &websocket.Conn{}, srv)
		c.OnError = func(EventError, error) {}
		c.sendOnce.Do(func() {})
		clients = append(clients, c)
	}
	sp, err := NewSpace("sfb-bench", nil)
	if err != nil {
		b.Fatal(err)
	}
	for _, c := range clients {
		if err := sp.Join(c); err != nil {
			b.Fatal(err)
		}
	}
	payload := []byte("bench-payload")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
			b.Fatalf("broadcast errs = %v", errs)
		}
		for _, c := range clients {
			msg := testSendRecv(c)
			c.releaseMessageBudget(msg)
		}
	}
	b.StopTimer()
	if srv.GlobalQueuedBytes() != 0 {
		b.Fatalf("benchmark leaked global bytes: %d", srv.GlobalQueuedBytes())
	}
}

func BenchmarkSpaceSendAllLogicalEnqueue100(b *testing.B) {
	benchmarkSpaceSharedFrameOptIn(b, 100, false)
}

func BenchmarkSpaceSendAllSingleCharge100(b *testing.B) {
	benchmarkSpaceSharedFrameOptIn(b, 100, true)
}

func BenchmarkSpaceSendAllSingleCharge1000(b *testing.B) {
	benchmarkSpaceSharedFrameOptIn(b, 1000, true)
}

func TestSharedFrameBudgetCASFailureHookAndAdditionalBranches(t *testing.T) {
	// newFrameBudget 负 maxEntries 归零。
	if f := newFrameBudget(nil, 0, -3); f.claims.Capacity() != 0 || f.claims.WordCount() != 0 {
		t.Fatalf("negative maxEntries frame = %+v", f)
	}

	// CAS reserving 前交错：另一 goroutine 先进入 reserving，本 goroutine CAS 失败后重新读取状态。
	t.Run("cas-failure-observe-reserving", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		client := sfbClient(800, srv)
		sp := sfbJoinSpace(t, "sfb-cas-fail", client)
		m := sp.snapshotMembers()
		frame := newFrameBudget(srv, srv.configGeneration(), 1)
		loaded := make(chan struct{})
		release := make(chan struct{})
		frame.beforeReserveCAS = func() {
			close(loaded)
			<-release
		}
		done := make(chan error, 1)
		go func() {
			done <- client.sendPreparedForSpaceFrame(sp, m[0].token, websocket.BinaryMessage, []byte("12345678"), false, frame)
		}()
		<-loaded
		// 模拟并发条目赢得 CAS 并进入 reserving。
		if !frame.tryStartReservation() {
			t.Fatal("manual reserving CAS failed")
		}
		close(release)
		// 等待失败终态唤醒/返回。
		sfbWaitCondition(t, time.Second, func() bool {
			frame.mu.Lock()
			ready := frame.ready != nil
			frame.mu.Unlock()
			return ready
		}, "waiter ready not created")
		frame.finishFailed(ErrQueuedBytesExceeded)
		if err := <-done; !errors.Is(err, ErrQueuedBytesExceeded) {
			t.Fatalf("cas failure err = %v", err)
		}
		frame.releaseBase()
		if client.Stats().QueuedBytes != 0 || client.Stats().DroppedMessages != 1 {
			t.Fatalf("cas failure client stats = %+v", client.Stats())
		}
		if srv.GlobalQueuedBytes() != 0 || srv.Stats().BudgetAnomalies != 0 {
			t.Fatalf("cas failure server global/stats = %d/%+v", srv.GlobalQueuedBytes(), srv.Stats())
		}
	})

	// 首次写协程启动分支：真实连接下 frame 路径自动启动 writer 并完成预算释放。
	t.Run("writer-start", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		conn, peer := spaceDesignNewWSPair(t)
		client := NewWebSocketClient(801, "sfb-writer", "/", PC_WEB, conn, srv)
		client.OnError = func(EventError, error) {}
		defer func() { _ = client.Close(); _ = conn.Close() }()
		sp := sfbJoinSpace(t, "sfb-writer-start", client)
		m := sp.snapshotMembers()
		frame := newFrameBudget(srv, srv.configGeneration(), 1)
		payload := []byte("writer-frame")
		if err := client.sendPreparedForSpaceFrame(sp, m[0].token, websocket.BinaryMessage, payload, false, frame); err != nil {
			t.Fatalf("frame send err = %v", err)
		}
		frame.releaseBase()
		mt, data := spaceDesignReadMessage(t, peer)
		if mt != websocket.BinaryMessage || string(data) != string(payload) {
			t.Fatalf("writer read = %d/%q", mt, data)
		}
		sfbWaitCondition(t, 2*time.Second, func() bool {
			return client.Stats().QueuedBytes == 0 && srv.GlobalQueuedBytes() == 0
		}, "writer did not release frame budget")
		if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReserves != 1 ||
			st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
			t.Fatalf("writer stats = %+v", st)
		}
	})

	// 队列满：frame 引用回滚、本地释放、全局释放一次并计 dropped。
	t.Run("queue-full-rollback", func(t *testing.T) {
		srv := sfbServer(true, 4096, 4096)
		client := sfbClient(802, srv)
		sp := sfbJoinSpace(t, "sfb-queue-full", client)
		m := sp.snapshotMembers()
		// 替换为容量 1 的通道并放入占位条目占满队列。
		testSetSendQueue(client, 1)
		testFillSendQueue(client, 1)
		frame := newFrameBudget(srv, srv.configGeneration(), 1)
		err := client.sendPreparedForSpaceFrame(sp, m[0].token, websocket.BinaryMessage, []byte("fullframe"), false, frame)
		if !errors.Is(err, ErrSendQueueFull) {
			t.Fatalf("queue full frame err = %v", err)
		}
		frame.releaseBase()
		if client.Stats().QueuedBytes != 0 || client.Stats().DroppedMessages != 1 {
			t.Fatalf("queue full client stats = %+v", client.Stats())
		}
		if srv.GlobalQueuedBytes() != 0 {
			t.Fatalf("queue full global = %d", srv.GlobalQueuedBytes())
		}
		if st := srv.Stats(); st.SharedFramesActive != 0 || st.FrameBudgetReleases != 1 || st.BudgetAnomalies != 0 {
			t.Fatalf("queue full stats = %+v", st)
		}
		testSendRecv(client)
	})

	// nil 成员跳过、recheck 关闭成员跳过、文本路径。
	t.Run("broadcast-loop-branches", func(t *testing.T) {
		// nil 成员跳过（helper 与循环均跳过）。
		srv := sfbServer(true, 4096, 4096)
		c1 := sfbClient(803, srv)
		sp := sfbJoinSpace(t, "sfb-nil-member", c1)
		testSeedSpaceMemberAt(sp, 999, 1, nil)
		payload := []byte("textdata")
		if errs := sp.SendAllText(0, &payload); len(errs) != 0 {
			t.Fatalf("nil member errs = %v", errs)
		}
		msgs := testSendDrain(c1, true)
		if len(msgs) != 1 || msgs[0].messageType != websocket.TextMessage {
			t.Fatalf("text broadcast msgs = %+v", msgs)
		}

		// opt-in 文本共享帧（N=2）单次计费。
		srvText := sfbServer(true, 4096, 4096)
		ct1 := sfbClient(804, srvText)
		ct2 := sfbClient(805, srvText)
		spText := sfbJoinSpace(t, "sfb-text-frame", ct1, ct2)
		if errs := spText.SendAllText(0, &payload); len(errs) != 0 {
			t.Fatalf("text frame errs = %v", errs)
		}
		if srvText.GlobalQueuedBytes() != int64(len(payload)) {
			t.Fatalf("text frame global = %d", srvText.GlobalQueuedBytes())
		}
		for _, c := range []*Client{ct1, ct2} {
			msg := testSendRecv(c)
			if msg.frame == nil || msg.messageType != websocket.TextMessage {
				t.Fatalf("text frame msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}
		if srvText.GlobalQueuedBytes() != 0 {
			t.Fatalf("text frame global after drain = %d", srvText.GlobalQueuedBytes())
		}

		// 默认逻辑计费文本路径（无 recheck）。
		srvLog := sfbServer(false, 4096, 4096)
		cl1 := sfbClient(806, srvLog)
		cl2 := sfbClient(807, srvLog)
		spLog := sfbJoinSpace(t, "sfb-text-logical", cl1, cl2)
		if errs := spLog.SendAllText(0, &payload); len(errs) != 0 {
			t.Fatalf("text logical errs = %v", errs)
		}
		for _, c := range []*Client{cl1, cl2} {
			msg := testSendRecv(c)
			if msg.frame != nil || msg.messageType != websocket.TextMessage || !msg.globalCharged {
				t.Fatalf("text logical msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}

		// recheckAuth 下关闭成员静默跳过 + 默认逻辑文本路径。
		srvR := sfbServer(false, 4096, 4096)
		cr1 := sfbClient(808, srvR)
		cr2 := sfbClient(809, srvR)
		spR := sfbJoinSpace(t, "sfb-recheck-closed", cr1, cr2)
		cr2.rwMutex.Lock()
		testSetClientStatus(cr2, CLOSED)
		cr2.rwMutex.Unlock()
		spR.SetRecheckAuthOnSend(true)
		spR.SetSpaceAuth(func(*Client) bool { return true })
		if errs := spR.SendAllText(0, &payload); len(errs) != 0 {
			t.Fatalf("recheck closed errs = %v", errs)
		}
		msg := testSendRecv(cr1)
		if msg.frame != nil || msg.messageType != websocket.TextMessage {
			t.Fatalf("recheck closed msg = %+v", msg)
		}
		cr1.releaseMessageBudget(msg)

		// recheckAuth 下 opt-in 文本路径单次计费。
		srvRF := sfbServer(true, 4096, 4096)
		crf1 := sfbClient(810, srvRF)
		crf2 := sfbClient(811, srvRF)
		spRF := sfbJoinSpace(t, "sfb-recheck-frame", crf1, crf2)
		spRF.SetRecheckAuthOnSend(true)
		spRF.SetSpaceAuth(func(*Client) bool { return true })
		if errs := spRF.SendAllText(0, &payload); len(errs) != 0 {
			t.Fatalf("recheck frame errs = %v", errs)
		}
		if srvRF.GlobalQueuedBytes() != int64(len(payload)) {
			t.Fatalf("recheck frame global = %d", srvRF.GlobalQueuedBytes())
		}
		for _, c := range []*Client{crf1, crf2} {
			msg := testSendRecv(c)
			if msg.frame == nil || msg.messageType != websocket.TextMessage {
				t.Fatalf("recheck frame msg = %+v", msg)
			}
			c.releaseMessageBudget(msg)
		}
		if srvRF.GlobalQueuedBytes() != 0 {
			t.Fatalf("recheck frame global after drain = %d", srvRF.GlobalQueuedBytes())
		}
	})
}

func TestSharedFrameBudgetConfigGenerationBranches(t *testing.T) {
	if got := (*Server)(nil).configGeneration(); got != 0 {
		t.Fatalf("nil server generation = %d", got)
	}
	// ws.cfg 带显式代次。
	genSrv := &Server{cfg: func() *WSConfig { c := &WSConfig{Addr: "x"}; c.SetConfigGeneration(77); return c }(), serverMutex: new(sync.RWMutex)}
	if got := genSrv.configGeneration(); got != 77 {
		t.Fatalf("cfg generation = %d, want 77", got)
	}
	// 无 cfg、Config 自带代次。
	cfgSrv := &Server{config: func() *WSConfig { c := &WSConfig{Addr: "x"}; c.SetConfigGeneration(88); return c }(), serverMutex: new(sync.RWMutex)}
	if got := cfgSrv.configGeneration(); got != 88 {
		t.Fatalf("Config generation = %d, want 88", got)
	}
	// applyConfigSnapshot 生成新的非零代次并保留到 Clone。
	applySrv := &Server{config: &WSConfig{Addr: "x"}}
	if err := applySrv.applyConfigSnapshot(); err != nil {
		t.Fatalf("applyConfigSnapshot: %v", err)
	}
	gen1 := applySrv.configGeneration()
	if gen1 == 0 || applySrv.cfg.ConfigGeneration() != gen1 || applySrv.config.ConfigGeneration() != gen1 {
		t.Fatalf("applied generation = %d cfg=%d Config=%d", gen1, applySrv.cfg.ConfigGeneration(), applySrv.config.ConfigGeneration())
	}
	if err := applySrv.applyConfigSnapshot(); err != nil {
		t.Fatal(err)
	}
	if gen2 := applySrv.configGeneration(); gen2 == gen1 {
		t.Fatalf("reapplied generation did not change: %d", gen2)
	}
}
