package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/spacemanager"
)

func TestF4UnregisteredSameNameSpacesIndependent(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	sp1, err := NewSpace("same-dup", nil)
	if err != nil {
		t.Fatal(err)
	}
	sp2, err := NewSpace("same-dup", nil)
	if err != nil {
		t.Fatal(err)
	}
	c1 := spaceRound2Client(9101)
	c2 := spaceRound2Client(9102)
	if err := sp1.Join(c1); err != nil {
		t.Fatalf("sp1 join: %v", err)
	}
	if err := sp2.Join(c2); err != nil {
		t.Fatalf("sp2 join: %v", err)
	}
	if got := sp1.GetClients(); got == nil || got.Len() != 1 {
		t.Fatalf("sp1 clients = %v", got)
	}
	if got := sp2.GetClients(); got == nil || got.Len() != 1 {
		t.Fatalf("sp2 clients = %v", got)
	}
	if c1.GetSpace("same-dup") != sp1 || c2.GetSpace("same-dup") != sp2 {
		t.Fatal("same-name spaces crossed client reverse pointers")
	}
	// 删除其一不得清理另一同名空间的成员。
	sp2.markDeleted()
	if c1.GetSpace("same-dup") != sp1 || c1.GetSpace("same-dup") == nil {
		t.Fatal("deleting same-name space removed sibling membership")
	}
	if got := sp1.GetClients(); got == nil || got.Len() != 1 {
		t.Fatalf("sp1 clients after sibling delete = %v", got)
	}
	sp1.markDeleted()
}

func TestF4AdapterPointerTablesCleanup(t *testing.T) {
	a := newSpaceManagerAdapter("f4-clean")
	sp, err := NewSpace("clean-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := spaceRound2Client(9110)
	a.join(sp, "clean-room", c, 1)
	a.mu.RLock()
	spacesLen := len(a.spaces)
	indexLen := len(a.index)
	memberLen := len(a.memberClients)
	a.mu.RUnlock()
	if spacesLen != 1 || indexLen != 2 || memberLen != 1 {
		t.Fatalf("after join spaces=%d index=%d memberClients=%d", spacesLen, indexLen, memberLen)
	}
	if _, err := a.deleteSpace(sp, "clean-room"); err != nil {
		t.Fatal(err)
	}
	a.mu.RLock()
	spacesLen = len(a.spaces)
	indexLen = len(a.index)
	memberLen = len(a.memberClients)
	a.mu.RUnlock()
	if spacesLen != 0 || indexLen != 0 || memberLen != 0 {
		t.Fatalf("after delete spaces=%d index=%d memberClients=%d", spacesLen, indexLen, memberLen)
	}

	sp2, _ := NewSpace("clean-remove", nil)
	c2 := spaceRound2Client(9111)
	a.join(sp2, "clean-remove", c2, 3)
	if removed, _ := a.removeMemberFor(sp2, "clean-remove", c2.ID, c2, 3, true); !removed {
		t.Fatal("removeMemberFor failed")
	}
	a.mu.RLock()
	memberLen = len(a.memberClients)
	a.mu.RUnlock()
	if memberLen != 0 {
		t.Fatalf("memberClients=%d after member removal", memberLen)
	}
}

func TestF4ShadowModeOnlyValidates(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	managerSrv := newSpaceManagerShadowServer(t, "manager")
	spM, _ := NewSpace("f4-shadow-manager", nil)
	if err := managerSrv.JoinSpace(spM); err != nil {
		t.Fatal(err)
	}
	if spM.shadowEnabled() {
		t.Fatal("manager mode should not enable shadow validation")
	}
	spM.validateShadow()
	if a := managerSrv.spaceAdapter(); a.checks.Load() != 0 {
		t.Fatalf("manager mode checks=%d", a.checks.Load())
	}

	shadowSrv := newSpaceManagerShadowServer(t, "shadow")
	spS, _ := NewSpace("f4-shadow-shadow", nil)
	if err := shadowSrv.JoinSpace(spS); err != nil {
		t.Fatal(err)
	}
	if !spS.shadowEnabled() {
		t.Fatal("shadow mode should enable shadow validation")
	}
	spS.validateShadow()
	if a := shadowSrv.spaceAdapter(); a.checks.Load() == 0 {
		t.Fatal("shadow mode checks not incremented")
	}
}

func TestF4BlankSpaceNameRejected(t *testing.T) {
	if _, err := NewSpace("   ", nil); err == nil {
		t.Fatal("NewSpace should reject whitespace-only name")
	}
	sp, err := NewSpace("blank-ok", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := sp.Rename(" \t "); err == nil {
		t.Fatal("Rename should reject whitespace-only name")
	}
	raw := &Space{name: "   ", spaceMutex: new(sync.RWMutex)}
	if err := raw.Join(spaceRound2Client(9120)); err == nil {
		t.Fatal("Join should reject whitespace-only space name")
	}
	if err := mapSpaceManagerError(SPACE_ERROR_JOIN, spacemanager.ErrMemberExists); err == nil || err.Error() != "space already joined" {
		t.Fatalf("member exists mapping = %v", err)
	}
}

func TestF4OwnedAsyncNilOnRelease(t *testing.T) {
	var nilSrv *Server
	if _, err := nilSrv.SendAllSpaceBytesOwnedAsync(context.Background(), "x", []byte("d"), nil); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil server err=%v", err)
	}
	if _, err := nilSrv.SendAllSpaceTextOwnedAsync(context.Background(), "x", []byte("d"), nil); !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("nil server text err=%v", err)
	}

	srv := asyncTestServer(t, func(cfg *WSConfig) {
		cfg.SpaceBroadcastWorkers = 1
	})
	sp := asyncRegisterSpace(t, srv, "f4-owned-nil")
	c := asyncJoinClient(t, srv, sp, 9130)

	task, err := srv.SendAllSpaceBytesOwnedAsync(context.Background(), "f4-owned-nil", []byte("owned-nil"), nil)
	if err != nil {
		t.Fatalf("owned nil onRelease submit: %v", err)
	}
	if res, err := task.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("owned nil result=%+v err=%v", res, err)
	}
	msgs := ownedDrainMsgs(c)
	if len(msgs) != 1 || string(msgs[0].data) != "owned-nil" {
		t.Fatalf("owned nil msgs=%+v", msgs)
	}
	ownedCompleteQueuedMsg(c, msgs[0], nil)

	task2, err := srv.SendAllSpaceTextOwnedAsync(context.Background(), "f4-owned-nil", nil, nil)
	if err != nil {
		t.Fatalf("owned nil text submit: %v", err)
	}
	if res, err := task2.Wait(context.Background()); err != nil || res.Enqueued != 1 {
		t.Fatalf("owned nil text result=%+v err=%v", res, err)
	}
	msgs = ownedDrainMsgs(c)
	if len(msgs) != 1 || len(msgs[0].data) != 0 {
		t.Fatalf("owned nil text msgs=%+v", msgs)
	}
	ownedCompleteQueuedMsg(c, msgs[0], nil)
}

func TestF4StartWorkersStoppedAndConcurrentStopSubmit(t *testing.T) {
	h := &spaceBroadcastHub{cfg: spaceBroadcastConfig{workers: 2}}
	h.stoppingFlag.Store(true)
	h.mu.Lock()
	h.startWorkersLocked()
	done := h.workersDone
	running := h.workersRunning
	h.mu.Unlock()
	if running != 0 || h.started || done == nil {
		t.Fatalf("stopped startWorkersLocked running=%d started=%v done=%v", running, h.started, done)
	}
	select {
	case <-done:
	default:
		t.Fatal("stopped startWorkersLocked workersDone not closed")
	}

	srv := asyncTestServer(t, func(cfg *WSConfig) {
		cfg.SpaceBroadcastWorkers = 2
		cfg.SpaceBroadcastQueueSize = 128
	})
	sp := asyncRegisterSpace(t, srv, "f4-stop-race")
	asyncJoinClient(t, srv, sp, 9140)
	if h := srv.spaceBroadcastHubForUse(); h == nil {
		t.Fatal("hub nil")
	}
	var tasksMu sync.Mutex
	var tasks []*BroadcastTask
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := []byte("race")
			task, err := srv.SendAllSpaceBytesAsync(context.Background(), "f4-stop-race", &payload)
			if err == nil && task != nil {
				tasksMu.Lock()
				tasks = append(tasks, task)
				tasksMu.Unlock()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		srv.beginSpaceBroadcastStop()
	}()
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, task := range tasks {
		_, _ = task.Wait(ctx)
	}
	var accepted atomic.Int32
	tasksMu.Lock()
	accepted.Store(int32(len(tasks)))
	tasksMu.Unlock()
	_ = accepted.Load()
}
