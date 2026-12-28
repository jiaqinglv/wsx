package lockgraph

import (
	"strings"
	"testing"
)

func TestFixF7ClosureInheritsHeldAndCrossFunctionPropagates(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "root.go", `package ws

import "sync"

type Box struct {
	mu    sync.Mutex
	inner sync.Mutex
}

func acquireInner(b *Box) {
	b.inner.Lock()
	b.inner.Unlock()
}

func use(b *Box) {
	b.mu.Lock()
	defer b.mu.Unlock()
	func() {
		b.inner.Lock()
		b.inner.Unlock()
	}()
	go func() {
		b.inner.Lock()
		b.inner.Unlock()
	}()
	acquireInner(b)
	b.unknownField()
	unknownFunc()
}
`)
	g, err := Scan(ScanConfig{Root: root, NonRecursiveDirs: []string{"."}})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	edges := edgeSet(g)
	if !edges[[2]string{"Box.mu", "Box.inner"}] {
		t.Fatalf("missing propagated/closure edge Box.mu -> Box.inner: %v", edges)
	}
	reasons := map[string]int{}
	for _, u := range g.Unresolved {
		if u.Action != "call" {
			continue
		}
		reasons[u.Reason]++
	}
	if reasons["unknown callee unknownFunc while holding locks"] == 0 {
		t.Fatalf("missing unknown callee unresolved: %+v", g.Unresolved)
	}
	if reasons["unknown lock summary for Box.unknownField while holding locks"] == 0 {
		t.Fatalf("missing unknown method unresolved: %+v", g.Unresolved)
	}
}

func TestFixF7CheckRequiresOrderCoverage(t *testing.T) {
	base := &Baseline{
		Version: Version,
		Order:   []string{"A"},
		Nodes:   []Node{{ID: "A"}, {ID: "B"}},
	}
	rep := Check(base, &Graph{Version: Version, Nodes: []Node{{ID: "A"}, {ID: "B"}}})
	found := false
	for _, is := range rep.Issues {
		if is.Kind == "invalid_baseline" && strings.Contains(is.Message, "order missing base node: B") {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing order coverage issue: %+v", rep.Issues)
	}
}
