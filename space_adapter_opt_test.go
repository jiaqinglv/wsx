package ws

import (
	"sync"
	"testing"
)

// TestPF12SpaceModeCacheModesAndInvalidation 覆盖模式缓存命中、nil 配置/接收者、
// 配置对象原地修改与配置快照替换后的失效语义。
func TestPF12SpaceModeCacheModesAndInvalidation(t *testing.T) {
	var nilSrv *Server
	if got := nilSrv.spaceManagerMode(); got != spaceManagerModeOff {
		t.Fatalf("nil server mode = %v", got)
	}

	cfg := &WSConfig{SpaceManagerMode: "shadow"}
	var nilAdapter *spaceManagerAdapter
	if got := nilAdapter.cachedMode(cfg); got != spaceManagerModeShadow {
		t.Fatalf("nil adapter cachedMode = %v", got)
	}
	if got := nilAdapter.cachedMode(nil); got != spaceManagerModeManager {
		t.Fatalf("nil adapter nil cfg mode = %v", got)
	}

	noCfg := &Server{}
	if got := noCfg.spaceManagerMode(); got != spaceManagerModeManager {
		t.Fatalf("nil config mode = %v", got)
	}

	srv := &Server{cfg: &WSConfig{SpaceManagerMode: "shadow"}}
	// 适配器尚未创建时走直接解析路径。
	if got := srv.spaceManagerMode(); got != spaceManagerModeShadow {
		t.Fatalf("pre-adapter mode = %v", got)
	}
	a := srv.spaceAdapter()
	if a == nil {
		t.Fatal("adapter is nil")
	}
	if got := a.cachedMode(nil); got != spaceManagerModeManager {
		t.Fatalf("adapter nil cfg mode = %v", got)
	}

	// 同一配置对象原地修改必须立即失效；重复读取命中缓存。
	for _, tc := range []struct {
		raw  string
		want spaceManagerMode
	}{
		{"off", spaceManagerModeOff},
		{"shadow", spaceManagerModeShadow},
		{"manager", spaceManagerModeManager},
		{"", spaceManagerModeManager},
		{"unknown", spaceManagerModeManager},
	} {
		srv.cfg.SpaceManagerMode = tc.raw
		for i := 0; i < 2; i++ {
			if got := srv.spaceManagerMode(); got != tc.want {
				t.Fatalf("in-place raw %q iter %d mode = %v, want %v", tc.raw, i, got, tc.want)
			}
		}
	}

	// 配置快照指针替换视为新代配置，缓存需重新解析。
	replaced := &WSConfig{SpaceManagerMode: "shadow"}
	srv.cfg = replaced
	if got := srv.spaceManagerMode(); got != spaceManagerModeShadow {
		t.Fatalf("replaced cfg mode = %v", got)
	}
	replaced.SpaceManagerMode = "off"
	if got := srv.spaceManagerMode(); got != spaceManagerModeOff {
		t.Fatalf("replaced+mutated cfg mode = %v", got)
	}

	// 适配器存在时配置变为 nil 仍返回默认 manager。
	srv.cfg = nil
	if got := srv.spaceManagerMode(); got != spaceManagerModeManager {
		t.Fatalf("cfg cleared mode = %v", got)
	}
}

// TestPF12SpaceValidateShadowCachedMode 验证单次空间锁快照与模式缓存下
// shadow 统计、enable 判断及动态模式切换行为保持不变。
func TestPF12SpaceValidateShadowCachedMode(t *testing.T) {
	resetSpaceManagerShadowGlobals()
	t.Cleanup(resetSpaceManagerShadowGlobals)

	srv := newSpaceManagerShadowServer(t, "shadow")
	sp, err := NewSpace("pf12-shadow-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	a := srv.spaceAdapter()
	base := a.checks.Load()
	if !sp.shadowEnabled() {
		t.Fatal("shadow mode should enable shadow validation")
	}
	sp.validateShadow()
	if got := a.checks.Load(); got != base+1 {
		t.Fatalf("shadow checks = %d, want %d", got, base+1)
	}
	if a.mismatches.Load() != 0 {
		t.Fatalf("shadow mismatches = %d", a.mismatches.Load())
	}

	// 动态切换为 manager 后不再累计 checks。
	srv.cfg.SpaceManagerMode = "manager"
	if sp.shadowEnabled() {
		t.Fatal("manager mode should disable shadow validation")
	}
	sp.validateShadow()
	if got := a.checks.Load(); got != base+1 {
		t.Fatalf("manager mode checks = %d, want %d", got, base+1)
	}

	// 配置对象替换回 shadow 后恢复。
	srv.cfg = &WSConfig{SpaceManagerMode: "shadow"}
	sp.validateShadow()
	if got := a.checks.Load(); got != base+2 {
		t.Fatalf("restored shadow checks = %d, want %d", got, base+2)
	}

	// 并发只读命中缓存，配合 -race 校验原子缓存无竞争。
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 32; j++ {
				if !sp.shadowEnabled() {
					t.Error("shadowEnabled became false during concurrent read")
				}
				sp.validateShadow()
				if got := srv.spaceManagerMode(); got != spaceManagerModeShadow {
					t.Errorf("concurrent mode = %v", got)
				}
			}
		}()
	}
	wg.Wait()
}

// TestPF12SpaceOwnerAndNameNil 覆盖新辅助函数的 nil 接收者分支。
func TestPF12SpaceOwnerAndNameNil(t *testing.T) {
	var nilSpace *Space
	owner, name := nilSpace.spaceOwnerAndName()
	if owner != nil || name != "" {
		t.Fatalf("nil space owner/name = (%v,%q)", owner, name)
	}
}
