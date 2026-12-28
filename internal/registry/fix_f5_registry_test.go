package registry

import (
	"errors"
	"testing"
)

func TestF5RegisterCapacityCountsReservations(t *testing.T) {
	r := mustNew(t, 1)
	res, err := r.Reserve()
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if _, err := r.Register(1, 0); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("Register with pending reservation = %v, want ErrCapacityExceeded", err)
	}
	if r.Len() != 0 || r.Pending() != 1 {
		t.Fatalf("failed Register mutated state: len=%d pending=%d", r.Len(), r.Pending())
	}
	tok, err := r.RegisterReserved(1, 0, res)
	if err != nil {
		t.Fatalf("RegisterReserved with reservation: %v", err)
	}
	if r.Len() != 1 || r.Pending() != 0 {
		t.Fatalf("after reserved register: len=%d pending=%d", r.Len(), r.Pending())
	}
	if _, err := r.Reserve(); !errors.Is(err, ErrNoQuota) {
		t.Fatalf("Reserve at full capacity = %v, want ErrNoQuota", err)
	}
	if ok, err := r.Remove(1, tok); err != nil || !ok {
		t.Fatalf("Remove = (%v, %v)", ok, err)
	}
	if _, err := r.Reserve(); err != nil {
		t.Fatalf("Reserve after Remove: %v", err)
	}
}

func TestF5ReservedRegisterRespectsShrunkCapacity(t *testing.T) {
	r := mustNew(t, 0)
	res1, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	res2, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.SetMax(1); err != nil {
		t.Fatal(err)
	}
	// 占用（1 条目 + 2 预留 -> 消费后仍为 2）超过收缩后的容量。
	if _, err := r.RegisterReserved(1, 0, res1); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("RegisterReserved over shrunk capacity = %v, want ErrCapacityExceeded", err)
	}
	if r.Pending() != 2 {
		t.Fatalf("reservation lost on capacity rejection: pending=%d", r.Pending())
	}
	if !r.ReleaseReservation(res2) {
		t.Fatal("release res2 failed")
	}
	if _, err := r.RegisterReserved(1, 0, res1); err != nil {
		t.Fatalf("RegisterReserved after release: %v", err)
	}
}
