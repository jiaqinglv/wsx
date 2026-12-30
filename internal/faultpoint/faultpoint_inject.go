//go:build ws_faultinject

package faultpoint

import (
	"sync"
	"sync/atomic"
)

// registeredHook 是已注册故障钩子及其唯一 ID。
type registeredHook struct {
	id   uint64
	hook Hook
}

var registry = struct {
	mu      sync.RWMutex
	nextID  uint64
	byPoint map[Point][]registeredHook
	count   atomic.Int64
}{
	byPoint: make(map[Point][]registeredHook),
}

// Trigger invokes all hooks registered for p in registration order. The hook
// slice is copied under the read lock and invoked without holding any lock, so
// hooks may safely register or unregister hooks themselves.
func Trigger(p Point) {
	if registry.count.Load() == 0 {
		return
	}
	registry.mu.RLock()
	hooks := registry.byPoint[p]
	if len(hooks) == 0 {
		registry.mu.RUnlock()
		return
	}
	snapshot := make([]Hook, len(hooks))
	for i := range hooks {
		snapshot[i] = hooks[i].hook
	}
	registry.mu.RUnlock()
	for _, hook := range snapshot {
		hook()
	}
}

// Register adds hook for p and returns an idempotent unregister function.
// A nil hook is ignored and returns a no-op unregister function.
func Register(p Point, hook Hook) func() {
	if hook == nil {
		return func() {}
	}
	registry.mu.Lock()
	if registry.byPoint == nil {
		registry.byPoint = make(map[Point][]registeredHook)
	}
	registry.nextID++
	id := registry.nextID
	registry.byPoint[p] = append(registry.byPoint[p], registeredHook{id: id, hook: hook})
	registry.count.Add(1)
	registry.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			registry.mu.Lock()
			hooks := registry.byPoint[p]
			for i := range hooks {
				if hooks[i].id != id {
					continue
				}
				copy(hooks[i:], hooks[i+1:])
				hooks[len(hooks)-1] = registeredHook{}
				hooks = hooks[:len(hooks)-1]
				if len(hooks) == 0 {
					delete(registry.byPoint, p)
				} else {
					registry.byPoint[p] = hooks
				}
				registry.count.Add(-1)
				break
			}
			registry.mu.Unlock()
		})
	}
}
