// safe.go 保留根包回调保护包装、goroutine ID/预算下界辅助与 callbackScope/goroutineSet 状态；
// 底层通用实现位于 internal/safecall。

package ws

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/safecall"
)

// panicToError 将 panic 值转换为错误。
func panicToError(r any) error { return safecall.PanicToError(r) }

// safeLogPanic 安全记录 panic 信息并隔离日志器异常。
func safeLogPanic(logger *slog.Logger, where string, r any, stack []byte) {
	safecall.SafeLogPanic(logger, where, r, stack)
}

// safeLogError 安全记录错误日志并隔离日志器异常。
func safeLogError(logger *slog.Logger, msg string, args ...any) {
	safecall.SafeLogError(logger, msg, args...)
}

// runUserCallback 执行无返回值用户回调并隔离 panic。
func runUserCallback(logger *slog.Logger, where string, fn func()) error {
	return safecall.RunUserCallback(logger, where, fn)
}

// runUserCallbackErr 执行返回错误的用户回调并同时返回回调错误与 panic 错误。
func runUserCallbackErr(logger *slog.Logger, where string, fn func() error) (error, error) {
	return safecall.RunUserCallbackErr(logger, where, fn)
}

// runUserCallbackBool 执行返回布尔的用户回调并同时返回结果与 panic 错误。
func runUserCallbackBool(logger *slog.Logger, where string, fn func() bool) (bool, error) {
	return safecall.RunUserCallbackBool(logger, where, fn)
}

// currentGoroutineID 返回当前 goroutine 的 ID。
func currentGoroutineID() uint64 { return safecall.CurrentGoroutineID() }

// flightTracker 保留包内名称，实际实现位于 internal/safecall。
type flightTracker struct {
	inner safecall.FlightTracker
}

// add 增加在途任务计数。
func (t *flightTracker) add() { t.inner.Add() }

// done 减少在途任务计数。
func (t *flightTracker) done() { t.inner.Done() }

// wait 等待在途任务归零或上下文取消。
func (t *flightTracker) wait(ctx context.Context) error { return t.inner.Wait(ctx) }

// callbackScope 缓存单个长期 goroutine 的 goroutine ID，避免消息热路径回调反复调用 runtime.Stack。
// 每个 scope 由所属 goroutine 独占使用，首次解析后缓存；nil scope 回退为实时解析。
type callbackScope struct {
	gid atomic.Uint64
}

// goroutineID 返回当前长期 goroutine 的缓存 ID；首次调用解析一次，后续直接读取缓存。
func (s *callbackScope) goroutineID() uint64 {
	if s == nil {
		return currentGoroutineID()
	}
	if gid := s.gid.Load(); gid != 0 {
		return gid
	}
	gid := currentGoroutineID()
	s.gid.Store(gid)
	return gid
}

// goroutineSetShardCount 是 callback goroutine 集合的分片数（2 的幂）。
// 分片只影响锁竞争，不改变集合语义；同协程嵌套计数仍由所在分片的 map 维护。
const goroutineSetShardCount = 64

// goroutineSetShard 是 goroutine 集合的分片存储。
type goroutineSetShard struct {
	mu     sync.Mutex
	ids    map[uint64]int
	scopes map[uint64]callbackScopeStack
	seq    uint64
}

// callbackScopeStack 记录同一 goroutine 当前活跃回调调用链的 scope ID 栈。
// top 为内层（最近一次）回调调用 ID，nested 仅在同协程嵌套回调时分配，避免
// 热路径顶层回调额外切片分配；模板令牌通过 scope ID 区分不同回调调用，
// 避免回调返回后 goroutine ID 被后续回调复用时旧令牌复活。
type callbackScopeStack struct {
	top    uint64
	nested []uint64
}

// goroutineSet 记录当前处于指定执行上下文中的 goroutine ID（支持同协程嵌套计数）。
// 内部按 goroutine ID 分片降低高 QPS 消息回调热路径的全局锁竞争。
type goroutineSet struct {
	shards [goroutineSetShardCount]goroutineSetShard
	// active 为无锁活跃回调计数（enter/add 与 leave 配对维护），仅用于观测/诊断，
	// 不替代基于 GID 的精确 contains/activeScopeID 语义。
	active atomic.Int64
}

// shard 对 id 做简单混合后取分片，避免连续 goroutine ID 集中在同一分片。
func (g *goroutineSet) shard(id uint64) *goroutineSetShard {
	mixed := id ^ (id >> 12) ^ (id >> 24)
	return &g.shards[mixed&(goroutineSetShardCount-1)]
}

// enter 将当前 goroutine 加入集合并返回其 ID。
func (g *goroutineSet) enter() uint64 {
	return g.add(currentGoroutineID())
}

// add 记录指定 goroutine ID；解析失败得到的 0 不写入集合。
func (g *goroutineSet) add(id uint64) uint64 {
	if id == 0 {
		return 0
	}
	shard := g.shard(id)
	shard.mu.Lock()
	if shard.ids == nil {
		shard.ids = make(map[uint64]int)
		shard.scopes = make(map[uint64]callbackScopeStack)
	}
	shard.ids[id]++
	shard.seq++
	entry := shard.scopes[id]
	if entry.top != 0 {
		entry.nested = append(entry.nested, entry.top)
	}
	entry.top = shard.seq
	shard.scopes[id] = entry
	shard.mu.Unlock()
	g.active.Add(1)
	return id
}

// leave 从集合中移除指定 goroutine ID。
func (g *goroutineSet) leave(id uint64) {
	if id == 0 {
		return
	}
	shard := g.shard(id)
	shard.mu.Lock()
	if n := shard.ids[id]; n > 1 {
		shard.ids[id] = n - 1
		entry := shard.scopes[id]
		last := len(entry.nested) - 1
		if last >= 0 {
			entry.top = entry.nested[last]
			entry.nested = entry.nested[:last]
		}
		shard.scopes[id] = entry
	} else {
		delete(shard.ids, id)
		delete(shard.scopes, id)
	}
	shard.mu.Unlock()
	g.active.Add(-1)
}

// count 返回无锁活跃回调计数（嵌套回调按进入次数计数）；nil 安全返回 0。
func (g *goroutineSet) count() int64 {
	if g == nil {
		return 0
	}
	return g.active.Load()
}

// contains 判断集合是否包含指定 goroutine ID。
func (g *goroutineSet) contains(id uint64) bool {
	if id == 0 {
		return false
	}
	shard := g.shard(id)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	_, ok := shard.ids[id]
	return ok
}

// activeScopeID 返回指定 goroutine 当前活跃回调调用的 scope ID；不在回调中返回 0。
func (g *goroutineSet) activeScopeID(id uint64) uint64 {
	if id == 0 {
		return 0
	}
	shard := g.shard(id)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	return shard.scopes[id].top
}

// hasScopeID 判断指定 goroutine 的活跃回调调用链中是否仍包含 scopeID（含外层嵌套调用）。
func (g *goroutineSet) hasScopeID(id, scopeID uint64) bool {
	if id == 0 || scopeID == 0 {
		return false
	}
	shard := g.shard(id)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry := shard.scopes[id]
	if entry.top == scopeID {
		return true
	}
	for _, nested := range entry.nested {
		if nested == scopeID {
			return true
		}
	}
	return false
}
