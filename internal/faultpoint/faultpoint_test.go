//go:build !ws_faultinject

package faultpoint

import "testing"

func TestNoopAPI(t *testing.T) {
	points := []Point{
		PointStateTransition,
		PointEnqueueBefore,
		PointEnqueueAfter,
		PointBudgetReserve,
		PointBudgetRelease,
		PointClose,
		PointWorkerWake,
		PointQueueFull,
	}
	seen := make(map[Point]bool, len(points))
	for _, p := range points {
		if p == "" {
			t.Fatal("faultpoint constant must not be empty")
		}
		if seen[p] {
			t.Fatalf("duplicate faultpoint constant %q", p)
		}
		seen[p] = true
		Trigger(p)
	}

	called := false
	unregister := Register(PointClose, func() { called = true })
	if unregister == nil {
		t.Fatal("Register returned nil unregister func")
	}
	unregister()
	unregister()

	nilUnregister := Register(PointQueueFull, nil)
	if nilUnregister == nil {
		t.Fatal("Register(nil) returned nil unregister func")
	}
	nilUnregister()

	Trigger(PointClose)
	if called {
		t.Fatal("normal build must not execute registered hooks")
	}
}
