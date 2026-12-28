package ws

import (
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// newSpacePerfBench 构造带 n 个成员的空间，成员直接写入底层 Map 以聚焦空间快照/广播路径。
func newSpacePerfBench(n int, status ClientStatus) *Space {
	s, _ := NewSpace("perf-bench", nil)
	for i := 0; i < n; i++ {
		c := &Client{ID: int64(i + 1), rwMutex: new(sync.RWMutex), spaceRefs: NewMap[string, *Space](), connState: testClientConnState(status, false, false, "")}
		testSeedSpaceMemberAt(s, c.ID, uint64(i+1), c)
	}
	return s
}

func benchmarkSpaceSnapshotMembers(b *testing.B, n int) {
	s := newSpacePerfBench(n, CONNECTED)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		members := s.snapshotMembers()
		if len(members) != n {
			b.Fatalf("members = %d, want %d", len(members), n)
		}
	}
}

func BenchmarkSpaceSnapshotMembers100(b *testing.B) {
	benchmarkSpaceSnapshotMembers(b, 100)
}

func BenchmarkSpaceSnapshotMembers1000(b *testing.B) {
	benchmarkSpaceSnapshotMembers(b, 1000)
}

func BenchmarkSpaceSnapshotMembers10000(b *testing.B) {
	benchmarkSpaceSnapshotMembers(b, 10000)
}

// benchmarkSpaceSendAll 使用关闭状态成员走广播的成员复核/跳过路径（enqueue 成功路径需要真实连接与写协程）。
func benchmarkSpaceSendAll(b *testing.B, n int) {
	s := newSpacePerfBench(n, CLOSED)
	payload := []byte("bench-payload")
	// 预热一次，复用空间成员快照缓冲后测量稳态广播开销。
	if errs := s.SendAllBytes(0, &payload); len(errs) != 0 {
		b.Fatalf("warmup broadcast errs = %v", errs)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if errs := s.SendAllBytes(0, &payload); len(errs) != 0 {
			b.Fatalf("broadcast errs = %v", errs)
		}
	}
}

func BenchmarkSpaceSendAllN(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			benchmarkSpaceSendAll(b, n)
		})
	}
}

func BenchmarkSpaceSendAll100(b *testing.B) {
	benchmarkSpaceSendAll(b, 100)
}

func BenchmarkSpaceSendAll1000(b *testing.B) {
	benchmarkSpaceSendAll(b, 1000)
}

func BenchmarkSpaceSendAll10000(b *testing.B) {
	benchmarkSpaceSendAll(b, 10000)
}

func TestSpacePerfSnapshotMembersIntoReuse(t *testing.T) {
	var nilSpace *Space
	if got := nilSpace.snapshotMembers(); got != nil {
		t.Fatalf("nil space snapshotMembers = %v", got)
	}
	if got := (&Space{}).snapshotMembers(); got != nil {
		t.Fatalf("nil clients snapshotMembers = %v", got)
	}
	sp := newSpacePerfBench(3, CONNECTED)
	buf := sp.snapshotMembersInto(make([]spaceMember, 0, 8))
	if len(buf) != 3 {
		t.Fatalf("snapshot len = %d, want 3", len(buf))
	}
	reused := sp.snapshotMembersInto(buf)
	if len(reused) != 3 || &reused[0] != &buf[0] {
		t.Fatalf("snapshotMembersInto did not reuse buffer: len=%d", len(reused))
	}
}

func TestSpacePerfBroadcastRecheckSemantics(t *testing.T) {
	payload := []byte("x")

	// RWMutex 为空等同于关闭成员，广播静默跳过。
	nilMutexSpace, _ := NewSpace("perf-nil-mutex", nil)
	testSeedSpaceMember(nilMutexSpace, 1, &Client{ID: 1, connState: testClientConnState(CONNECTED, false, false, "")})
	if errs := nilMutexSpace.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("nil mutex member errs = %v", errs)
	}

	// requireAuth 通过认证后进入发送；无连接客户端返回 ErrClientClosed 并聚合。
	authSpace, _ := NewSpace("perf-auth-ok", nil)
	authSpace.SetRequireAuth(true)
	authClient := &Client{ID: 2, rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, true, false, "")}
	testSeedSpaceMember(authSpace, authClient.ID, authClient)
	errs := authSpace.SendAllBytes(0, &payload)
	if len(errs) != 1 || !errors.Is(errs[0], ErrClientClosed) {
		t.Fatalf("authenticated no-conn broadcast errs = %v", errs)
	}

	// 权限回调期间关闭客户端：发送竞态错误静默跳过。
	var closeSpace *Space
	var closeArmed atomic.Bool
	closeSpace, _ = NewSpace("perf-close-race", nil)
	closeSpace.SetRequireAuth(false)
	closeSpace.SetRecheckAuthOnSend(true)
	closeClient := &Client{ID: 3, rwMutex: new(sync.RWMutex), spaceRefs: NewMap[string, *Space](), connState: testClientConnState(CONNECTED, true, false, "")}
	if err := closeSpace.Join(closeClient); err != nil {
		t.Fatal(err)
	}
	closeSpace.SetSpaceAuth(func(c *Client) bool {
		if closeArmed.Load() {
			supportSetStatus(c, CLOSED)
		}
		return true
	})
	closeArmed.Store(true)
	if errs := closeSpace.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("close during verify errs = %v", errs)
	}

	// 权限回调期间退出并重加入：成员版本变化，发送前复核静默跳过。
	var rejoinSpace *Space
	rejoinSpace, _ = NewSpace("perf-rejoin-race", nil)
	rejoinSpace.SetRequireAuth(false)
	rejoinSpace.SetRecheckAuthOnSend(true)
	rejoinClient := spaceRound2Client(44)
	if err := rejoinSpace.Join(rejoinClient); err != nil {
		t.Fatal(err)
	}
	var rejoinOnce atomic.Bool
	rejoinSpace.SetSpaceAuth(func(c *Client) bool {
		if rejoinOnce.CompareAndSwap(false, true) {
			_ = c.ExitSpace(rejoinSpace.GetName())
			_ = rejoinSpace.Join(c)
		}
		return true
	})
	if errs := rejoinSpace.SendAllBytes(0, &payload); len(errs) != 0 {
		t.Fatalf("rejoin during verify errs = %v", errs)
	}

	// 先处理的成员回调退出后续成员：后续成员在权限回调前即被复核跳过。
	crossSpace, _ := NewSpace("perf-cross-member", nil)
	clientA := spaceRound2Client(51)
	clientB := spaceRound2Client(52)
	if err := crossSpace.Join(clientA); err != nil {
		t.Fatal(err)
	}
	if err := crossSpace.Join(clientB); err != nil {
		t.Fatal(err)
	}
	tokenA := testSpaceToken(crossSpace, clientA.ID)
	tokenB := testSpaceToken(crossSpace, clientB.ID)
	crossSpace.SetRecheckAuthOnSend(true)
	authCalls := 0
	crossSpace.SetSpaceAuth(func(c *Client) bool {
		authCalls++
		if c == clientA {
			_ = clientA.ExitSpace(crossSpace.GetName())
			_ = clientB.ExitSpace(crossSpace.GetName())
		}
		return true
	})
	members := []spaceMember{
		{id: clientA.ID, client: clientA, token: tokenA},
		{id: clientB.ID, client: clientB, token: tokenB},
	}
	if errs := crossSpace.broadcastMembers(members, true, 0, crossSpace.sendPolicy(), false, payload); len(errs) != 0 {
		t.Fatalf("cross member exit errs = %v", errs)
	}
	if authCalls != 1 {
		t.Fatalf("auth calls = %d, want 1", authCalls)
	}
}

func TestSpacePerfBroadcastErrorsBounded(t *testing.T) {
	payload := []byte("x")
	total := maxBroadcastErrorSamples + 5
	sp, _ := NewSpace("perf-errors-bounded", nil)
	for i := 0; i < total; i++ {
		c := &Client{ID: int64(1000 + i), rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
		testSeedSpaceMember(sp, c.ID, c)
	}
	errs := sp.SendAllBytes(0, &payload)
	if len(errs) != maxBroadcastErrorSamples+1 {
		t.Fatalf("bounded errs len = %d, want %d", len(errs), maxBroadcastErrorSamples+1)
	}
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		if !errors.Is(errs[i], ErrClientClosed) {
			t.Fatalf("sample %d err = %v, want ErrClientClosed", i, errs[i])
		}
	}
	summary := errs[len(errs)-1]
	if !strings.Contains(summary.Error(), strconv.Itoa(total-maxBroadcastErrorSamples)) {
		t.Fatalf("summary err = %q, want omitted count", summary.Error())
	}

	exactSpace, _ := NewSpace("perf-errors-exact", nil)
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		c := &Client{ID: int64(2000 + i), rwMutex: new(sync.RWMutex), connState: testClientConnState(CONNECTED, false, false, "")}
		testSeedSpaceMember(exactSpace, c.ID, c)
	}
	exactErrs := exactSpace.SendAllBytes(0, &payload)
	if len(exactErrs) != maxBroadcastErrorSamples {
		t.Fatalf("exact errs len = %d, want %d", len(exactErrs), maxBroadcastErrorSamples)
	}
}

func TestSpacePerfConcurrentBroadcastBufferReuse(t *testing.T) {
	sp := newSpacePerfBench(64, CLOSED)
	payload := []byte("concurrent")
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if errs := sp.SendAllBytes(0, &payload); len(errs) != 0 {
					t.Errorf("concurrent broadcast errs = %v", errs)
					return
				}
			}
		}()
	}
	wg.Wait()
}
