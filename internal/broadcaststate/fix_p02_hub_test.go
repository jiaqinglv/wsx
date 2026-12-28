package broadcaststate

import (
	"errors"
	"testing"
)

func TestFixP02FinalizeSortsSamplesByClientID(t *testing.T) {
	h := NewHub[int](Config{MaxErrorSamples: 8})
	task, err := h.Submit(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	h.SetRecipients(task, 4)
	h.RecordOutcome(task, OutcomeFailed, 9, errors.New("i"))
	h.RecordOutcome(task, OutcomeFailed, 2, errors.New("b"))
	h.RecordOutcome(task, OutcomeCanceled, 7, nil)
	h.RecordOutcome(task, OutcomeDeleted, 1, nil)
	if !h.Complete(task) {
		t.Fatal("Complete failed")
	}
	res, _ := task.Result()
	want := []struct {
		id  int64
		err error
	}{
		{1, ErrSpaceDeleted},
		{2, nil},
		{7, ErrBroadcastCanceled},
		{9, nil},
	}
	if len(res.Samples) != len(want) {
		t.Fatalf("samples = %+v", res.Samples)
	}
	for i, w := range want {
		s := res.Samples[i]
		if s.ClientID != w.id || (w.err != nil && !errors.Is(s.Err, w.err)) {
			t.Fatalf("sample %d = %+v, want id=%d err=%v", i, s, w.id, w.err)
		}
	}

	// 超过内联小缓冲后仍受上限约束，Omitted 汇总正确，ID 升序输出。
	h2 := NewHub[int](Config{MaxErrorSamples: 6})
	task2, err := h2.Submit(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	h2.SetRecipients(task2, 8)
	for _, id := range []int64{80, 70, 60, 50, 40, 30, 20, 10} {
		h2.RecordOutcome(task2, OutcomeFailed, id, errors.New("boom"))
	}
	if !h2.Complete(task2) {
		t.Fatal("Complete2 failed")
	}
	res2, _ := task2.Result()
	if len(res2.Samples) != 6 || res2.Omitted != 2 || res2.Failed != 8 {
		t.Fatalf("limited result = %+v samples=%d", res2, len(res2.Samples))
	}
	for i, wantID := range []int64{30, 40, 50, 60, 70, 80} {
		if res2.Samples[i].ClientID != wantID {
			t.Fatalf("limited sample %d = %+v, want id=%d", i, res2.Samples[i], wantID)
		}
	}
}
