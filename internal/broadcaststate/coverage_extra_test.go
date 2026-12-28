package broadcaststate

import "testing"

func TestCoverageFinalizeNegativeOmittedClamped(t *testing.T) {
	h := NewHub[int](Config{MaxErrorSamples: 4})
	task, err := h.Submit(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	h.SetRecipients(task, 1)
	task.mu.Lock()
	task.samples = append(task.samples, RecipientSample{ClientID: 1})
	task.mu.Unlock()
	if !h.Complete(task) {
		t.Fatal("Complete failed")
	}
	res, _ := task.Result()
	if res.Omitted != 0 {
		t.Fatalf("Omitted = %d, want 0", res.Omitted)
	}
}
