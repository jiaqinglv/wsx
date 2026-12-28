package spacemanager

import "testing"

func TestCoverageWalkSpaceMembers(t *testing.T) {
	var nilM *Manager
	if _, ok := nilM.WalkSpaceMembers("s", nil); ok {
		t.Fatal("nil manager WalkSpaceMembers should report not found")
	}
	m := New()
	if _, ok := m.WalkSpaceMembers(" ", nil); ok {
		t.Fatal("blank key should report not found")
	}
	if _, ok := m.WalkSpaceMembers("missing", nil); ok {
		t.Fatal("missing space should report not found")
	}
	mustJoin(t, m, "s", 1, 11)
	mustJoin(t, m, "s", 2, 22)
	version, ok := m.WalkSpaceMembers("s", nil)
	if !ok || version != 2 {
		t.Fatalf("WalkSpaceMembers nil fn = %d,%v want 2,true", version, ok)
	}
	seen := map[int64]uint64{}
	version, ok = m.WalkSpaceMembers("s", func(id int64, token uint64) bool {
		seen[id] = token
		return true
	})
	if !ok || version != 2 || len(seen) != 2 || seen[1] != 11 || seen[2] != 22 {
		t.Fatalf("WalkSpaceMembers full = %d,%v seen=%v", version, ok, seen)
	}
	called := 0
	version, ok = m.WalkSpaceMembers("s", func(id int64, token uint64) bool {
		called++
		return false
	})
	if !ok || version != 2 || called != 1 {
		t.Fatalf("WalkSpaceMembers early stop = %d,%v called=%d", version, ok, called)
	}
}
