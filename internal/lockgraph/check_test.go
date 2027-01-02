package lockgraph

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateBaselineAndTopoOrder(t *testing.T) {
	if b := GenerateBaseline(nil); b.Version != Version || len(b.Nodes) != 0 {
		t.Fatalf("nil baseline = %+v", b)
	}
	g := &Graph{
		Version: Version,
		Nodes: []Node{
			{ID: "B"}, {ID: "A"}, {ID: "A"}, {ID: ""},
		},
		Edges: []Edge{
			{From: "A", To: "B"},
			{From: "A", To: "A"},
			{From: "", To: "B"},
			{From: "B", To: "C"},
			{From: "A", To: "B"},
		},
	}
	b := GenerateBaseline(g)
	if len(b.Order) != 3 {
		t.Fatalf("order = %v", b.Order)
	}
	rank := map[string]int{}
	for i, id := range b.Order {
		rank[id] = i
	}
	if rank["A"] > rank["B"] || rank["B"] > rank["C"] {
		t.Fatalf("bad topo order: %v", b.Order)
	}
	cyc := GenerateBaseline(&Graph{
		Nodes: []Node{{ID: "A"}, {ID: "B"}, {ID: "C"}},
		Edges: []Edge{{From: "A", To: "B"}, {From: "B", To: "A"}},
	})
	if len(cyc.Order) != 3 || cyc.Order[0] != "C" {
		t.Fatalf("cycle order = %v", cyc.Order)
	}
}

func TestCheckOKAndIssues(t *testing.T) {
	if !(CheckReport{}).OK() {
		t.Fatal("empty report should be OK")
	}
	base := &Baseline{
		Version: Version,
		Order:   []string{"A", "B"},
		Nodes:   []Node{{ID: "A"}, {ID: "B"}},
		Edges:   []Edge{{From: "A", To: "B"}},
		Unresolved: []Unresolved{
			{File: "x.go", Line: 1, Function: "F", Expr: "x.Lock()", Action: "lock", Reason: "r"},
		},
	}
	cur := &Graph{
		Version: Version,
		Nodes:   []Node{{ID: "A"}, {ID: "B"}},
		Edges:   []Edge{{From: "A", To: "B"}},
		Unresolved: []Unresolved{
			{File: "x.go", Line: 10, Function: "F", Expr: "x.Lock()", Action: "lock", Reason: "r"},
		},
	}
	if rep := Check(base, cur); !rep.OK() {
		t.Fatalf("expected OK, got %+v", rep.Issues)
	}

	// Unregistered node/edge/unresolved + reverse edge + cycle.
	cur2 := &Graph{
		Version: Version,
		Nodes:   []Node{{ID: "A"}, {ID: "B"}, {ID: "C"}},
		Edges:   []Edge{{From: "A", To: "B"}, {From: "B", To: "A"}, {From: "B", To: "C"}},
		Unresolved: []Unresolved{
			{File: "x.go", Line: 1, Function: "F", Expr: "x.Lock()", Action: "lock", Reason: "r"},
			{File: "y.go", Line: 1, Function: "G", Expr: "y.Lock()", Action: "lock", Reason: "r"},
		},
	}
	rep := Check(base, cur2)
	kinds := map[string]bool{}
	for _, is := range rep.Issues {
		kinds[is.Kind] = true
	}
	for _, want := range []string{"unregistered_node", "unregistered_edge", "reverse_edge", "cycle", "unregistered_unresolved"} {
		if !kinds[want] {
			t.Errorf("missing issue kind %q: %+v", want, rep.Issues)
		}
	}
	if len(rep.Issues) < 5 {
		t.Fatalf("issues = %+v", rep.Issues)
	}

	// Stale baseline entries.
	cur3 := &Graph{Version: Version, Nodes: []Node{{ID: "A"}}}
	rep = Check(base, cur3)
	kinds = map[string]bool{}
	for _, is := range rep.Issues {
		kinds[is.Kind] = true
	}
	for _, want := range []string{"stale_node", "stale_edge", "stale_unresolved"} {
		if !kinds[want] {
			t.Errorf("missing issue kind %q: %+v", want, rep.Issues)
		}
	}
}

func TestCheckInvalidInputsAndExemptions(t *testing.T) {
	if rep := Check(nil, nil); len(rep.Issues) != 1 || rep.Issues[0].Kind != "invalid_baseline" {
		t.Fatalf("nil baseline: %+v", rep)
	}
	if rep := Check(&Baseline{Version: Version}, nil); len(rep.Issues) != 1 || rep.Issues[0].Kind != "invalid_baseline" {
		t.Fatalf("nil graph: %+v", rep)
	}
	base := &Baseline{
		Version: 0,
		Order:   []string{"", "A", "A", "Z"},
		Nodes:   []Node{{ID: "A"}},
		Exemptions: []Exemption{
			{Kind: "edge", From: "A", To: "B"}, // missing reason
			{Kind: "edge", From: "A", Reason: "r"},
			{Kind: "node", Reason: "r"},
			{Kind: "unresolved", Reason: "r", Owner: "team", Deadline: "2099-12-31"},
			{Kind: "bogus", Reason: "r"},
		},
	}
	rep := Check(base, &Graph{Version: Version, Nodes: []Node{{ID: "A"}}})
	if rep.OK() {
		t.Fatal("expected invalid baseline issues")
	}
	counts := map[string]int{}
	for _, is := range rep.Issues {
		counts[is.Kind]++
	}
	if counts["invalid_baseline"] < 4 {
		t.Errorf("invalid_baseline issues = %+v", rep.Issues)
	}
	if counts["invalid_exemption"] != 5 {
		t.Errorf("invalid_exemption = %d issues=%+v", counts["invalid_exemption"], rep.Issues)
	}

	// Valid exemptions suppress unregistered/stale/reverse/cycle/unresolved.
	base2 := &Baseline{
		Version: Version,
		Order:   []string{"A", "B", "D"},
		Nodes:   []Node{{ID: "A"}, {ID: "B"}, {ID: "D"}},
		Edges:   []Edge{{From: "A", To: "B"}},
		Unresolved: []Unresolved{
			{File: "old.go", Function: "Old", Expr: "o.Lock()", Action: "lock", Reason: "r"},
		},
		Exemptions: []Exemption{
			{Kind: "node", ID: "C", Reason: "new node"},
			{Kind: "node", ID: "D", Reason: "removed node"},
			{Kind: "edge", From: "B", To: "A", Reason: "allowed reverse"},
			{Kind: "edge", From: "A", To: "B", Reason: "stale edge"},
			{Kind: "unresolved", File: "old.go", Reason: "removed unresolved", Owner: "team", Deadline: "2099-12-31"},
			{Kind: "unresolved", Function: "NewF", Expr: "n.Lock()", Reason: "new unresolved", Owner: "team", Deadline: "2099-12-31"},
		},
	}
	cur := &Graph{
		Version: Version,
		Nodes:   []Node{{ID: "A"}, {ID: "B"}, {ID: "C"}},
		Edges:   []Edge{{From: "B", To: "A"}},
		Unresolved: []Unresolved{
			{File: "new.go", Function: "NewF", Expr: "n.Lock()", Action: "lock", Reason: "r"},
		},
	}
	if rep := Check(base2, cur); !rep.OK() {
		t.Fatalf("expected exemptions OK, got %+v", rep.Issues)
	} else if rep.UnresolvedAdded != 1 || rep.UnresolvedRemoved != 1 {
		t.Fatalf("unexpected trend counts: %+v", rep)
	}

	// Exemption matching rejects mismatched fields.
	ex := exemptionSet{unresolved: []Exemption{
		{File: "a.go", Function: "F", Expr: "e"},
	}}
	u := Unresolved{File: "b.go", Function: "G", Expr: "e"}
	if ex.unresolvedMatch(u) {
		t.Fatal("should not match mismatched file")
	}
	ex.unresolved = []Exemption{{Function: "F", Expr: "e"}}
	u = Unresolved{File: "b.go", Function: "G", Expr: "e"}
	if ex.unresolvedMatch(u) {
		t.Fatal("should not match mismatched function")
	}
	ex.unresolved = []Exemption{{Expr: "x"}}
	u = Unresolved{Expr: "e"}
	if ex.unresolvedMatch(u) {
		t.Fatal("should not match mismatched expr")
	}
	ex.unresolved = []Exemption{{Expr: "e"}}
	if !ex.unresolvedMatch(u) {
		t.Fatal("should match expr")
	}
}

func TestFindCycle(t *testing.T) {
	if c := findCycle(nil, nil); c != nil {
		t.Fatalf("empty cycle = %v", c)
	}
	edges := []Edge{
		{From: "A", To: "B"},
		{From: "B", To: "C"},
		{From: "C", To: "A"},
		{From: "A", To: "A"},
		{From: "", To: "B"},
		{From: "X", To: "Y"},
	}
	c := findCycle([]string{"A", "B", "C"}, edges)
	if len(c) != 4 || c[0] != "A" || c[3] != "A" {
		t.Fatalf("cycle = %v", c)
	}
	if c := findCycle([]string{"A", "B"}, []Edge{{From: "A", To: "B"}}); c != nil {
		t.Fatalf("acyclic = %v", c)
	}
}

func TestBaselineReadWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "graph.json")
	want := &Baseline{
		Version: Version,
		Order:   []string{"A"},
		Nodes:   []Node{{ID: "A", Kind: "field"}},
		Edges:   []Edge{{From: "A", To: "B"}},
	}
	if err := WriteBaseline(path, want); err != nil {
		t.Fatalf("WriteBaseline: %v", err)
	}
	got, err := ReadBaseline(path)
	if err != nil {
		t.Fatalf("ReadBaseline: %v", err)
	}
	if got.Version != Version || len(got.Nodes) != 1 || got.Nodes[0].ID != "A" {
		t.Fatalf("roundtrip = %+v", got)
	}
	if _, err := ReadBaseline(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("expected missing error")
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadBaseline(bad); err == nil {
		t.Fatal("expected parse error")
	}
	if err := WriteBaseline(dir, want); err == nil {
		t.Fatal("expected write error for directory")
	}
}

func TestCheckUnresolvedExemptionMetadataAndTrend(t *testing.T) {
	base := &Baseline{
		Version: Version,
		Unresolved: []Unresolved{
			{File: "old.go", Function: "Old", Expr: "o.Lock()", Action: "lock", Reason: "r"},
		},
		Exemptions: []Exemption{
			{Kind: "unresolved", File: "old.go", Reason: "missing owner", Deadline: "2099-12-31"},
			{Kind: "unresolved", File: "old.go", Reason: "missing deadline", Owner: "team"},
			{Kind: "unresolved", File: "old.go", Reason: "bad deadline", Owner: "team", Deadline: "2099/12/31"},
			{Kind: "unresolved", File: "old.go", Reason: "expired", Owner: "team", Deadline: "2000-01-01"},
		},
	}
	cur := &Graph{
		Version: Version,
		Unresolved: []Unresolved{
			{File: "new.go", Function: "NewF", Expr: "n.Lock()", Action: "lock", Reason: "r"},
		},
	}
	rep := Check(base, cur)
	counts := map[string]int{}
	for _, is := range rep.Issues {
		counts[is.Kind+"|"+is.Message]++
		if is.Kind == "invalid_exemption" && is.Message == "unresolved exemption requires owner" {
			counts["owner"]++
		}
		if is.Kind == "invalid_exemption" && is.Message == "unresolved exemption requires deadline (YYYY-MM-DD)" {
			counts["deadline"]++
		}
		if is.Kind == "invalid_exemption" && is.Message == "unresolved exemption deadline must be YYYY-MM-DD: 2099/12/31" {
			counts["format"]++
		}
		if is.Kind == "expired_exemption" {
			counts["expired"]++
		}
	}
	if counts["owner"] != 1 || counts["deadline"] != 1 || counts["format"] != 1 || counts["expired"] != 1 {
		t.Fatalf("missing exemption metadata issues: %+v", rep.Issues)
	}
	if rep.UnresolvedAdded != 1 || rep.UnresolvedRemoved != 1 {
		t.Fatalf("trend = %+v", rep)
	}
	// Explicit valid exemption accepts the new unresolved item.
	base.Unresolved = nil
	base.Exemptions = []Exemption{{
		Kind: "unresolved", Function: "NewF", Expr: "n.Lock()",
		Reason: "reviewed", Owner: "team", Deadline: "2099-12-31",
	}}
	if rep := Check(base, cur); !rep.OK() {
		t.Fatalf("expected exempted new unresolved OK, got %+v", rep.Issues)
	}
}
