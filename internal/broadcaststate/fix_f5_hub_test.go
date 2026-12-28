package broadcaststate

import (
	"errors"
	"testing"
)

func TestF5ResetRejectsActiveAndResidualAuth(t *testing.T) {
	h := NewHub[int](Config{AuthWorkers: 2})
	if !h.TryAcquireAuthSlot() {
		t.Fatal("acquire auth slot failed")
	}
	if err := h.Reset(); !errors.Is(err, ErrHubActive) {
		t.Fatalf("Reset with active auth slot = %v, want ErrHubActive", err)
	}
	if st := h.Stats(); st.AuthActive != 1 {
		t.Fatalf("active auth slot lost after rejected Reset: %+v", st)
	}
	h.ReleaseAuthSlot()
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after auth release = %v", err)
	}

	h.AddAuthResidual()
	if err := h.Reset(); !errors.Is(err, ErrHubActive) {
		t.Fatalf("Reset with residual auth = %v, want ErrHubActive", err)
	}
	if st := h.Stats(); st.AuthResidual != 1 {
		t.Fatalf("residual auth lost after rejected Reset: %+v", st)
	}
	h.ReleaseAuthResidual()
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after residual release = %v", err)
	}
}

func TestF5FinalizeClearsUnsnapshottedSamples(t *testing.T) {
	h := NewHub[int](Config{MaxErrorSamples: 4})
	task, err := h.Submit(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	h.RecordOutcome(task, OutcomeFailed, 1, errors.New("boom"))
	h.RecordOutcome(task, OutcomeCanceled, 2, errors.New("canceled"))
	if !h.Complete(task) {
		t.Fatal("Complete failed")
	}
	res, _ := task.Result()
	if res.Failed != 0 || res.Canceled != 0 || res.Omitted != 0 || len(res.Samples) != 0 {
		t.Fatalf("unsnapshotted finalize result = %+v", res)
	}
}
