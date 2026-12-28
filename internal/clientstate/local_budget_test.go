package clientstate

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestLocalBudgetZeroValueAndLimit(t *testing.T) {
	var b LocalBudget
	if b.Limit() != 0 || b.Used() != 0 || b.Anomalies() != 0 {
		t.Fatalf("zero LocalBudget = limit:%d used:%d anomalies:%d", b.Limit(), b.Used(), b.Anomalies())
	}
	if !b.Reserve(7) || b.Used() != 7 {
		t.Fatalf("unlimited Reserve = used:%d", b.Used())
	}
	if !b.Reserve(0) || !b.Reserve(-3) || b.Used() != 7 {
		t.Fatalf("non-positive Reserve changed used:%d", b.Used())
	}
	b.Release(0)
	b.Release(-2)
	if b.Used() != 7 || b.Anomalies() != 0 {
		t.Fatalf("non-positive Release changed state: used=%d anomalies=%d", b.Used(), b.Anomalies())
	}
	b.Release(2)
	if b.Used() != 5 {
		t.Fatalf("valid Release used = %d, want 5", b.Used())
	}
	b.Release(10)
	if b.Used() != 5 || b.Anomalies() != 1 {
		t.Fatalf("underflow Release = used:%d anomalies:%d", b.Used(), b.Anomalies())
	}
	b.RecordAnomaly()
	if b.Anomalies() != 2 {
		t.Fatalf("RecordAnomaly = %d, want 2", b.Anomalies())
	}

	limited := &LocalBudget{}
	limited.SetLimit(10)
	if limited.Limit() != 10 {
		t.Fatalf("Limit = %d, want 10", limited.Limit())
	}
	if !limited.Reserve(6) || limited.Used() != 6 {
		t.Fatalf("Reserve 6 = used:%d", limited.Used())
	}
	if limited.Reserve(5) || limited.Used() != 6 || limited.Anomalies() != 0 {
		t.Fatalf("over-limit Reserve = used:%d anomalies:%d", limited.Used(), limited.Anomalies())
	}
	if !limited.Reserve(4) || limited.Used() != 10 {
		t.Fatalf("fill limit = used:%d", limited.Used())
	}
	if limited.Reserve(1) {
		t.Fatal("full limit Reserve should fail")
	}
	limited.Release(10)
	if limited.Used() != 0 || limited.Anomalies() != 0 {
		t.Fatalf("release all = used:%d anomalies:%d", limited.Used(), limited.Anomalies())
	}
}

func TestLocalBudgetConcurrentReserveRelease(t *testing.T) {
	b := &LocalBudget{}
	b.SetLimit(64)
	var acquired atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 32; j++ {
				if b.Reserve(1) {
					acquired.Add(1)
					b.Release(1)
				}
			}
		}()
	}
	wg.Wait()
	if b.Used() != 0 || b.Anomalies() != 0 {
		t.Fatalf("concurrent final = used:%d anomalies:%d", b.Used(), b.Anomalies())
	}
	if acquired.Load() == 0 {
		t.Fatal("concurrent Reserve never succeeded")
	}
}
