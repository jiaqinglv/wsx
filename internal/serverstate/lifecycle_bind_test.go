package serverstate

import (
	"sync/atomic"
	"testing"
)

func TestLifecycleBindState(t *testing.T) {
	var l Lifecycle
	if got := l.BindState(nil); got != &l {
		t.Fatal("BindState(nil) should return receiver")
	}
	if l.Load() != StateCreated {
		t.Fatalf("unbound state = %v, want Created", l.Load())
	}

	var external int32
	if got := l.BindState(&external); got != &l {
		t.Fatal("BindState should return receiver")
	}
	if err := l.Start(); err != nil {
		t.Fatalf("bound Start err = %v", err)
	}
	if external != int32(StateRunning) || l.Load() != StateRunning {
		t.Fatalf("bound Start external=%d load=%v, want Running", external, l.Load())
	}
	// 外部直接原子写入同一存储必须被 Lifecycle 观测。
	atomic.StoreInt32(&external, int32(StateStopping))
	if err := l.StopFailed(); err != nil {
		t.Fatalf("bound StopFailed err = %v", err)
	}
	if err := l.FinishStop(); err != nil {
		t.Fatalf("bound FinishStop err = %v", err)
	}
	if external != int32(StateStopped) || l.Load() != StateStopped {
		t.Fatalf("bound FinishStop external=%d load=%v, want Stopped", external, l.Load())
	}

	// 重复绑定保留首次绑定存储。
	var other int32 = int32(StateRunning)
	l.BindState(&other)
	if l.Load() != StateStopped || other != int32(StateRunning) {
		t.Fatalf("rebind changed binding: load=%v other=%d", l.Load(), other)
	}
}
