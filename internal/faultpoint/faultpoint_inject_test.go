//go:build ws_faultinject

package faultpoint

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestInjectRegisterTriggerUnregister(t *testing.T) {
	var got []string
	unregisterA := Register(PointClose, func() { got = append(got, "a") })
	unregisterB := Register(PointClose, func() { got = append(got, "b") })
	unregisterOther := Register(PointQueueFull, func() { got = append(got, "other") })
	defer unregisterB()
	defer unregisterOther()

	Trigger(PointClose)
	if fmt.Sprint(got) != "[a b]" {
		t.Fatalf("hooks fired in unexpected order: %v", got)
	}

	unregisterA()
	unregisterA() // idempotent
	got = nil
	Trigger(PointClose)
	if fmt.Sprint(got) != "[b]" {
		t.Fatalf("unregister did not remove hook: %v", got)
	}

	unregisterB()
	unregisterB()
	unregisterOther()
	got = nil
	Trigger(PointClose)
	Trigger(PointQueueFull)
	if len(got) != 0 {
		t.Fatalf("unregistered hooks still fired: %v", got)
	}
}

func TestInjectNilHookIgnored(t *testing.T) {
	unregister := Register(PointClose, nil)
	if unregister == nil {
		t.Fatal("Register(nil) returned nil unregister func")
	}
	unregister()
	unregister()
	Trigger(PointClose)
}

func TestInjectTriggerRunsHooksOutsideLock(t *testing.T) {
	var nested atomic.Int32
	unregisterOuter := Register(PointClose, func() {
		unregister := Register(PointQueueFull, func() { nested.Add(1) })
		defer unregister()
		Trigger(PointQueueFull)
	})
	defer unregisterOuter()
	Trigger(PointClose)
	if nested.Load() != 1 {
		t.Fatalf("nested trigger count = %d, want 1", nested.Load())
	}
}

func TestInjectConcurrentRegisterTrigger(t *testing.T) {
	const workers = 8
	const iterations = 100
	var fired atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				unregister := Register(PointWorkerWake, func() { fired.Add(1) })
				Trigger(PointWorkerWake)
				unregister()
				unregister()
			}
		}()
	}
	wg.Wait()
	Trigger(PointWorkerWake)
	if registry.count.Load() != 0 {
		t.Fatalf("registry hook count = %d, want 0", registry.count.Load())
	}
	if fired.Load() == 0 {
		t.Fatal("expected at least one hook invocation")
	}
}
