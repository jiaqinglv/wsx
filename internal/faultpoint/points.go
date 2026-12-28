// Package faultpoint provides opt-in fault injection points for tests.
//
// Normal builds compile Trigger and Register to no-op inline functions with no
// shared state, so hot paths pay no overhead. Builds with the ws_faultinject
// tag enable a small concurrency-safe hook registry used by fault-injection
// tests. Hooks are invoked outside the registry lock.
package faultpoint

// Point identifies a fault injection point. Points are stable string constants
// so tests can refer to them without sharing mutable state.
type Point string

const (
	// PointStateTransition fires around lifecycle state transitions.
	PointStateTransition Point = "state_transition"
	// PointEnqueueBefore fires before an item is enqueued.
	PointEnqueueBefore Point = "enqueue_before"
	// PointEnqueueAfter fires after an item is enqueued.
	PointEnqueueAfter Point = "enqueue_after"
	// PointBudgetReserve fires around frame/queue budget reservation.
	PointBudgetReserve Point = "budget_reserve"
	// PointBudgetRelease fires around frame/queue budget release.
	PointBudgetRelease Point = "budget_release"
	// PointClose fires around close/stop cleanup.
	PointClose Point = "close"
	// PointWorkerWake fires when a background worker is woken.
	PointWorkerWake Point = "worker_wake"
	// PointQueueFull fires when a bounded queue rejects a full enqueue.
	PointQueueFull Point = "queue_full"
)

// Hook is a fault injection callback. Hooks must return quickly and must not
// call Trigger on the same Point recursively.
type Hook func()
