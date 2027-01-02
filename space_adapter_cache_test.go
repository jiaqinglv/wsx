package ws

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// validateSpaceAdapterCacheInvariants 校验适配器最小指针缓存与 Manager 权威状态一致。
// 仅读取适配器/Manager 锁序内的状态（adapter.mu -> Manager），不获取客户端锁。
func validateSpaceAdapterCacheInvariants(a *spaceManagerAdapter) error {
	if a == nil || a.manager == nil {
		return nil
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	for sp, entry := range a.spaces {
		if sp == nil {
			return fmt.Errorf("nil space key registered in spaces")
		}
		if entry.name == "" || entry.key == "" {
			return fmt.Errorf("space %p has empty name/key: %+v", sp, entry)
		}
		if got := a.index[entry.key]; got != sp {
			return fmt.Errorf("index[%q]=%p, want %p", entry.key, got, sp)
		}
		if !a.manager.HasSpace(entry.key) {
			return fmt.Errorf("spaces entry %q missing in Manager", entry.key)
		}
	}
	for idxKey, sp := range a.index {
		if sp == nil {
			return fmt.Errorf("index[%q] nil pointer", idxKey)
		}
		entry, ok := a.spaces[sp]
		if !ok {
			return fmt.Errorf("index[%q] stale pointer %p", idxKey, sp)
		}
		if strings.HasPrefix(idxKey, "\x00name:") {
			if want := strings.TrimPrefix(idxKey, "\x00name:"); entry.name != want {
				return fmt.Errorf("name index %q points space named %q", idxKey, entry.name)
			}
			continue
		}
		if entry.key != idxKey {
			return fmt.Errorf("key index %q points space keyed %q", idxKey, entry.key)
		}
	}
	for key, clients := range a.memberClients {
		snap, ok := a.manager.SnapshotSpace(key)
		if len(clients) > 0 && !ok {
			return fmt.Errorf("memberClients stale space key %q", key)
		}
		for id, c := range clients {
			if !a.manager.HasMember(key, encodeManagerClientID(id)) {
				return fmt.Errorf("memberClients stale membership key=%q id=%d", key, id)
			}
			if c != nil && c.ID != id {
				return fmt.Errorf("memberClients key=%q id=%d pointer id=%d", key, id, c.ID)
			}
		}
		if ok {
			for _, m := range snap.Members {
				raw := decodeManagerClientID(m.ClientID)
				if c, exists := clients[raw]; exists && c != nil && c.ID != raw {
					return fmt.Errorf("member pointer mismatch key=%q raw=%d got %d", key, raw, c.ID)
				}
			}
		}
	}
	return nil
}

func mustValidateAdapterCache(t *testing.T, adapters ...*spaceManagerAdapter) {
	t.Helper()
	for _, a := range adapters {
		if err := validateSpaceAdapterCacheInvariants(a); err != nil {
			t.Fatalf("adapter cache invariant: %v", err)
		}
		if a != nil && a.manager != nil {
			if err := a.manager.Validate(); err != nil {
				t.Fatalf("manager invariant: %v", err)
			}
		}
	}
}

func TestSpaceAdapterUnregisteredMigrationCacheContract(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	srv := newSpaceManagerShadowServer(t, "shadow")
	unreg := unregisteredSpaceAdapterForShadow()
	sp, err := NewSpace("migrate-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	c1 := spaceRound2Client(1201)
	c2 := spaceRound2Client(1202)
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, unreg)
	beforeRenameToken := testSpaceToken(sp, c1.ID)
	if c1.GetSpace("migrate-room") != sp || c2.GetSpace("migrate-room") != sp {
		t.Fatal("unregistered reverse projection mismatch")
	}

	// 有成员时改名拒绝，缓存与 Manager 均不得变化。
	if err := sp.Rename("migrate-room-next"); err == nil {
		t.Fatal("rename non-empty unregistered space should fail")
	}
	mustValidateAdapterCache(t, unreg)
	if sp.MemberCount() != 2 {
		t.Fatalf("failed rename changed member count: %d", sp.MemberCount())
	}

	// 清空后改名：旧键/旧名称索引必须失效，新键/新名称索引生效。
	if err := c1.ExitSpace("migrate-room"); err != nil {
		t.Fatal(err)
	}
	if err := c2.ExitSpace("migrate-room"); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rename("migrate-room-next"); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, unreg)
	if unreg.manager.HasSpace(unreg.key("migrate-room")) || !unreg.manager.HasSpace(unreg.key("migrate-room-next")) {
		t.Fatal("unregistered rename manager keys mismatch")
	}
	unreg.mu.RLock()
	if unreg.index[unreg.key("migrate-room")] != nil || unreg.index[spaceIndexNameKey("migrate-room")] != nil {
		unreg.mu.RUnlock()
		t.Fatal("stale unregistered index after rename")
	}
	if got := unreg.index[unreg.key("migrate-room-next")]; got != sp {
		unreg.mu.RUnlock()
		t.Fatalf("new key index = %p, want %p", got, sp)
	}
	unreg.mu.RUnlock()

	// 重新加入后迁移到 Server 命名空间：成员、token、客户端指针与反向投影保持一致。
	if err := c1.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if err := c2.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	token1 := testSpaceToken(sp, c1.ID)
	if token1 <= beforeRenameToken {
		t.Fatalf("token not monotonic across unregistered lifecycle: %d -> %d", beforeRenameToken, token1)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	adapter := srv.spaceAdapter()
	mustValidateAdapterCache(t, unreg, adapter)
	if sp.ownerServer() != srv {
		t.Fatal("owner not migrated to target server")
	}
	if unreg.manager.HasSpace(unreg.key("migrate-room-next")) {
		t.Fatal("unregistered Manager still has migrated space")
	}
	if _, tomb := unreg.manager.Tombstone(unreg.key("migrate-room-next")); tomb {
		t.Fatal("detach must clear unregistered tombstone for migration")
	}
	unreg.mu.RLock()
	if _, exists := unreg.spaces[sp]; exists || len(unreg.memberClients[unreg.key("migrate-room-next")]) != 0 {
		unreg.mu.RUnlock()
		t.Fatal("unregistered pointer caches not cleaned after migration")
	}
	unreg.mu.RUnlock()
	if got := testSpaceToken(sp, c1.ID); got != token1 {
		t.Fatalf("migrated token = %d, want %d", got, token1)
	}
	if c1.GetSpace("migrate-room-next") != sp || c2.GetSpace("migrate-room-next") != sp {
		t.Fatal("client reverse projection lost after migration")
	}
	gotMembers := adapter.snapshotMembers("migrate-room-next")
	if len(gotMembers) != 2 || gotMembers[0].ClientID != c1.ID || gotMembers[1].ClientID != c2.ID {
		t.Fatalf("migrated members = %+v", gotMembers)
	}
	adapter.mu.RLock()
	pc1 := adapter.memberClients[adapter.key("migrate-room-next")][c1.ID]
	adapter.mu.RUnlock()
	if pc1 != c1 {
		t.Fatalf("migrated client pointer = %p, want %p", pc1, c1)
	}

	// 删除空间后全部指针缓存清理，客户端反向投影移除。
	if err := srv.DeleteSpace("migrate-room-next"); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, unreg, adapter)
	adapter.mu.RLock()
	if len(adapter.spaces) != 0 || len(adapter.index) != 0 || len(adapter.memberClients) != 0 {
		adapter.mu.RUnlock()
		t.Fatal("adapter pointer caches not cleaned after delete")
	}
	adapter.mu.RUnlock()
	if c1.GetSpace("migrate-room-next") != nil || c2.GetSpace("migrate-room-next") != nil {
		t.Fatal("deleted space retained in client reverse projection")
	}

	// 同名新代重建从干净缓存开始。
	reborn, err := NewSpace("migrate-room-next", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(reborn); err != nil {
		t.Fatal(err)
	}
	c3 := spaceRound2Client(1203)
	if err := c3.JoinSpace(reborn); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, adapter)
	if v := reborn.MemberVersion(); v != 1 {
		t.Fatalf("reborn version = %d, want 1", v)
	}
	if got := testSpaceToken(reborn, c3.ID); got != 1 {
		t.Fatalf("reborn token = %d, want 1", got)
	}
}

func TestSpaceAdapterSameNameCacheInvalidation(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	a := unregisteredSpaceAdapterForShadow()
	sp1, _ := NewSpace("dup", nil)
	sp2, _ := NewSpace("dup", nil)
	c1 := spaceRound2Client(1301)
	c2 := spaceRound2Client(1302)
	if err := sp1.Join(c1); err != nil {
		t.Fatal(err)
	}
	// 同名第二空间使用独立指针键；Join 后主名称索引指向最新空间。
	if err := sp2.Join(c2); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, a)
	if c1.GetSpace("dup") != sp1 || c2.GetSpace("dup") != sp2 {
		t.Fatal("same-name spaces crossed reverse links")
	}
	first := a.snapshotMembers("dup")
	if len(first) != 1 || first[0].ClientID != c2.ID {
		t.Fatalf("primary same-name members = %+v", first)
	}
	a.mu.RLock()
	key1 := a.spaces[sp1].key
	key2 := a.spaces[sp2].key
	a.mu.RUnlock()
	if key1 == key2 {
		t.Fatalf("same-name spaces share key %q", key1)
	}
	// 删除主指针后名称索引回退到存活候选，且另一同名空间成员不受影响。
	if _, err := a.deleteSpace(sp2, "dup"); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, a)
	a.mu.RLock()
	primary := a.index[spaceIndexNameKey("dup")]
	a.mu.RUnlock()
	if primary != sp1 {
		t.Fatalf("primary after deleting latest = %p, want %p", primary, sp1)
	}
	if got := a.snapshotMembers("dup"); len(got) != 1 || got[0].ClientID != c1.ID {
		t.Fatalf("remaining same-name members = %+v", got)
	}
	if c1.GetSpace("dup") != sp1 {
		t.Fatal("deleting sibling corrupted reverse projection")
	}
	// 同名冲突改名失败保持缓存不变。
	spOther, _ := NewSpace("other", nil)
	if err := spOther.Join(spaceRound2Client(1303)); err != nil {
		t.Fatal(err)
	}
	mustValidateAdapterCache(t, a)
	a.mu.RLock()
	before := len(a.spaces)
	a.mu.RUnlock()
	if err := sp1.Rename("dup"); err != nil {
		t.Fatalf("same-name rename should be idempotent: %v", err)
	}
	if err := a.rename(sp1, "dup", "other"); err == nil {
		t.Fatal("rename conflict should fail")
	}
	a.mu.RLock()
	if len(a.spaces) != before {
		a.mu.RUnlock()
		t.Fatalf("failed rename changed cache size: %d -> %d", before, len(a.spaces))
	}
	a.mu.RUnlock()
	mustValidateAdapterCache(t, a)
}

func TestSpaceAdapterConcurrentCacheInvariants(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	srv := newSpaceManagerShadowServer(t, "shadow")
	sp, err := NewSpace("concurrent-cache", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	adapter := srv.spaceAdapter()
	clients := make([]*Client, 6)
	for i := range clients {
		clients[i] = spaceRound2Client(int64(1400 + i))
		if err := clients[i].JoinSpace(sp); err != nil {
			t.Fatal(err)
		}
	}
	other, err := NewSpace("concurrent-rename", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(other); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	stopCheck := make(chan struct{})
	errCh := make(chan error, 16)
	report := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			<-start
			for i := 0; i < 25; i++ {
				if err := c.ExitSpace("concurrent-cache"); err != nil {
					report(err)
					return
				}
				if err := c.JoinSpace(sp); err != nil {
					report(err)
					return
				}
			}
		}(c)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 25; i++ {
			name := "concurrent-rename-a"
			if i%2 == 0 {
				name = "concurrent-rename-b"
			}
			if err := other.Rename(name); err != nil {
				report(err)
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 25; i++ {
			_ = sp.SnapshotMembers()
			_ = sp.MemberCount()
			_ = sp.MemberVersion()
		}
	}()
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		for {
			select {
			case <-stopCheck:
				return
			default:
			}
			if err := validateSpaceAdapterCacheInvariants(adapter); err != nil {
				report(err)
				return
			}
			runtime.Gosched()
		}
	}()
	close(start)
	wg.Wait()
	close(stopCheck)
	<-checkerDone
	select {
	case err := <-errCh:
		t.Fatalf("concurrent adapter cache error: %v", err)
	default:
	}
	mustValidateAdapterCache(t, adapter)
}

// validateManager 校验 Manager 内部成员/反向/父子/无环不变量。
func (a *spaceManagerAdapter) validateManager() error {
	return a.manager.Validate()
}

// clientSpacePointers 返回客户端反向指针投影中的空间指针集合；nil 安全。
func (a *spaceManagerAdapter) clientSpacePointers(c *Client, lockedClient *Client) []*Space {
	if c == nil || c.spaceRefs == nil {
		return nil
	}
	_ = lockedClient
	out := make([]*Space, 0, c.spaceRefs.Len())
	c.spaceRefs.Range(func(_ string, sp *Space) bool {
		if sp != nil {
			out = append(out, sp)
		}
		return true
	})
	return out
}

// sortedSpaceKeys 返回 Manager 中全部存活命名空间键（排序由 Manager 保证）。
func (a *spaceManagerAdapter) sortedSpaceKeys() []string {
	return a.manager.SpaceNames()
}
