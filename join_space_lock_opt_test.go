package ws

import (
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitJoinSpaceBlocked 等待存在 goroutine 阻塞在 joinSpace 的关系锁获取处（有界条件，无固定 sleep）。
func waitJoinSpaceBlocked(t *testing.T, msg string) {
	t.Helper()
	waitForCondition(t, 2*time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "(*Server).joinSpace") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, msg)
}

// TestJoinSpaceRegisteredSkipsUnregRelMu 验证已注册空间（重复 join / 跨 Server 冲突）不再获取
// 全局未注册命名空间 relMu，而新未注册空间仍在该全局锁上串行化并在释放后可完成注册。
func TestJoinSpaceRegisteredSkipsUnregRelMu(t *testing.T) {
	srvA := covManualServer()
	srvB := covManualServer()
	sp, err := NewSpace("pf12-registered-skip-unreg", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srvA.JoinSpace(sp); err != nil {
		t.Fatalf("initial JoinSpace: %v", err)
	}

	unreg := unregisteredSpaceAdapterForShadow()
	unreg.relMu.Lock()

	// 同 Server 重复 join 不应阻塞在 unreg.relMu。
	doneDup := make(chan error, 1)
	go func() { doneDup <- srvA.JoinSpace(sp) }()
	select {
	case err := <-doneDup:
		if err == nil {
			t.Fatal("duplicate JoinSpace should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("duplicate JoinSpace blocked on global unreg.relMu")
	}

	// 跨 Server 冲突也不应取全局 unreg.relMu。
	doneCross := make(chan error, 1)
	go func() { doneCross <- srvB.JoinSpace(sp) }()
	select {
	case err := <-doneCross:
		if err == nil {
			t.Fatal("cross-server JoinSpace should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cross-server JoinSpace blocked on global unreg.relMu")
	}

	// 未注册空间注册仍需要全局 unreg.relMu：锁持有期间必须保持阻塞。
	fresh, err := NewSpace("pf12-new-blocked-unreg", nil)
	if err != nil {
		t.Fatal(err)
	}
	doneFresh := make(chan error, 1)
	go func() { doneFresh <- srvB.JoinSpace(fresh) }()
	waitJoinSpaceBlocked(t, "new unregistered JoinSpace did not block on unreg.relMu")
	select {
	case err := <-doneFresh:
		t.Fatalf("new JoinSpace completed while unreg.relMu held: %v", err)
	default:
	}
	unreg.relMu.Unlock()
	select {
	case err := <-doneFresh:
		if err != nil {
			t.Fatalf("new JoinSpace after unlock: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("new JoinSpace did not complete after unreg.relMu unlock")
	}
	if srvB.GetSpace("pf12-new-blocked-unreg") != fresh {
		t.Fatal("fresh space not registered on target server")
	}
}

// TestJoinSpaceLockRetryOnOwnerChange 覆盖 joinSpace 加锁期间 owner 变化后的重试：
// nil -> 已注册、跨 Server owner -> 删除（owner 变 nil 且 deleted）、跨 Server owner -> 手动迁移为 nil，
// 同时覆盖目标/所属 Server 命名空间两种稳定加锁顺序。
func TestJoinSpaceLockRetryOnOwnerChange(t *testing.T) {
	// nil owner 加锁期间被直接设为当前 Server：重试后按已注册冲突拒绝。
	srv := covManualServer()
	sp, err := NewSpace("pf12-retry-unreg-to-owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	unreg := unregisteredSpaceAdapterForShadow()
	unreg.relMu.Lock()
	done := make(chan error, 1)
	go func() { done <- srv.JoinSpace(sp) }()
	waitJoinSpaceBlocked(t, "joinSpace did not block on unreg.relMu")
	sp.spaceMutex.Lock()
	sp.owner = srv
	sp.spaceMutex.Unlock()
	unreg.relMu.Unlock()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("JoinSpace with owner changed during lock should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("JoinSpace retry after owner change blocked")
	}

	// 选择两个 Server 命名空间，分别构造 owner Server 命名空间较小/较大两条路径。
	s1 := covManualServer()
	s2 := covManualServer()
	a1 := s1.spaceAdapter()
	a2 := s2.spaceAdapter()
	targetSmall, ownerLarge := s1, s2
	if a1.namespace > a2.namespace {
		targetSmall, ownerLarge = s2, s1
	}

	// owner 非 nil 且目标命名空间较小：join 先锁目标 relMu；owner 侧并发 DeleteSpace 将 owner 置 nil 且墓碑化。
	spDel, err := NewSpace("pf12-retry-owner-deleted", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ownerLarge.JoinSpace(spDel); err != nil {
		t.Fatalf("owner JoinSpace: %v", err)
	}
	targetAd := targetSmall.spaceAdapter()
	targetAd.relMu.Lock()
	doneDel := make(chan error, 1)
	go func() { doneDel <- targetSmall.JoinSpace(spDel) }()
	waitJoinSpaceBlocked(t, "cross-server JoinSpace did not block on target relMu")
	if err := ownerLarge.DeleteSpace(spDel.GetName()); err != nil {
		t.Fatalf("owner DeleteSpace: %v", err)
	}
	targetAd.relMu.Unlock()
	select {
	case err := <-doneDel:
		if err == nil {
			t.Fatal("JoinSpace of concurrently deleted space should fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("JoinSpace after concurrent delete blocked")
	}
	if targetSmall.GetSpace(spDel.GetName()) != nil {
		t.Fatal("deleted space should not be registered on target")
	}

	// owner 非 nil 且目标命名空间较大：join 先锁所属 Server relMu 再阻塞在目标 relMu；
	// owner 变 nil 后重试并按未注册空间迁移成功。
	targetLarge, ownerSmall := s1, s2
	if a1.namespace < a2.namespace {
		targetLarge, ownerSmall = s2, s1
	}
	spMove, err := NewSpace("pf12-retry-owner-nil-move", nil)
	if err != nil {
		t.Fatal(err)
	}
	spMove.spaceMutex.Lock()
	spMove.owner = ownerSmall
	spMove.spaceMutex.Unlock()
	targetTwoAd := targetLarge.spaceAdapter()
	targetTwoAd.relMu.Lock()
	doneMove := make(chan error, 1)
	go func() { doneMove <- targetLarge.JoinSpace(spMove) }()
	waitJoinSpaceBlocked(t, "cross-server JoinSpace did not block on larger target relMu")
	spMove.spaceMutex.Lock()
	spMove.owner = nil
	spMove.spaceMutex.Unlock()
	targetTwoAd.relMu.Unlock()
	select {
	case err := <-doneMove:
		if err != nil {
			t.Fatalf("JoinSpace retry after owner cleared: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("JoinSpace retry after owner cleared blocked")
	}
	if targetLarge.GetSpace(spMove.GetName()) != spMove {
		t.Fatal("retried space not registered on target")
	}
	if spMove.ownerServer() != targetLarge {
		t.Fatal("retried space owner not updated")
	}
}

// TestJoinSpaceConcurrentDuplicateWithFather 验证并发重复 join 只有一个成功，父空间关系与
// 成员迁移保持一致，随后并发 DeleteSpace/重复 join 不破坏删除与注册语义。
func TestJoinSpaceConcurrentDuplicateWithFather(t *testing.T) {
	srv := covManualServer()
	parent, err := NewSpace("pf12-concurrent-parent", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(parent); err != nil {
		t.Fatalf("parent JoinSpace: %v", err)
	}
	child, err := NewSpace("pf12-concurrent-child", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := child.SetFatherSpaceChecked(parent); err != nil {
		t.Fatalf("SetFatherSpaceChecked: %v", err)
	}
	client := spaceRound2Client(9701)
	if err := child.Join(client); err != nil {
		t.Fatalf("client Join: %v", err)
	}

	const workers = 8
	var start sync.WaitGroup
	start.Add(1)
	var wg sync.WaitGroup
	var success atomic.Int32
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start.Wait()
			results <- srv.JoinSpace(child)
		}()
	}
	start.Done()
	wg.Wait()
	close(results)
	for err := range results {
		if err == nil {
			success.Add(1)
		}
	}
	if got := success.Load(); got != 1 {
		t.Fatalf("concurrent JoinSpace successes = %d, want 1", got)
	}
	if srv.GetSpace(child.GetName()) != child {
		t.Fatal("child not registered")
	}
	if child.GetFatherSpace() != parent {
		t.Fatal("child father not preserved after concurrent join")
	}
	assertSpaceMembershipInvariants(t, srv, child)

	// 并发 DeleteSpace 与重复 JoinSpace：允许任意线性化次序，但结束后空间必须已删除且不可再注册。
	var raceWG sync.WaitGroup
	raceWG.Add(2)
	var deleteErr error
	joinResult := make(chan error, 1)
	go func() {
		defer raceWG.Done()
		deleteErr = srv.DeleteSpace(child.GetName())
	}()
	go func() {
		defer raceWG.Done()
		joinResult <- srv.JoinSpace(child)
	}()
	raceWG.Wait()
	if deleteErr != nil {
		t.Fatalf("DeleteSpace: %v", deleteErr)
	}
	if err := <-joinResult; err == nil {
		t.Fatal("rejoin of concurrently deleted space should fail")
	}
	if srv.GetSpace(child.GetName()) != nil || !child.isDeleted() {
		t.Fatal("deleted child still visible")
	}
	if child.GetFatherSpace() != nil {
		t.Fatal("deleted child father should be cleared")
	}
	assertSpaceMembershipInvariants(t, srv, child)
}
