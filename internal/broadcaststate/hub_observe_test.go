package broadcaststate

import (
	"testing"
	"time"
)

func TestObservePhaseLatencyStatsAndReset(t *testing.T) {
	var nilHub *Hub[string]
	nilHub.RecordQueueWait(time.Second)
	nilHub.RecordSnapshot(time.Second)
	nilHub.RecordFanout(time.Second)
	nilHub.RecordBatch()
	nilHub.RecordBatchDrain(3)

	h := NewHub[string](Config{})
	if got := h.Stats(); got != (Stats{}) {
		t.Fatalf("initial stats not zero: %+v", got)
	}
	h.RecordQueueWait(5 * time.Millisecond)
	h.RecordQueueWait(2 * time.Millisecond)
	h.RecordQueueWait(-time.Second)
	h.RecordSnapshot(3 * time.Millisecond)
	h.RecordSnapshot(-time.Millisecond)
	h.RecordFanout(7 * time.Millisecond)
	h.RecordFanout(4 * time.Millisecond)
	h.RecordFanout(-time.Millisecond)
	h.RecordBatch()
	h.RecordBatch()
	h.RecordBatchDrain(4)
	h.RecordBatchDrain(1)
	h.RecordBatchDrain(0)
	st := h.Stats()
	if st.QueueWaitNanos != uint64(7*time.Millisecond) || st.QueueWaitMaxNanos != int64(5*time.Millisecond) {
		t.Fatalf("queue wait stats = %+v", st)
	}
	if st.SnapshotNanos != uint64(3*time.Millisecond) || st.SnapshotMaxNanos != int64(3*time.Millisecond) {
		t.Fatalf("snapshot stats = %+v", st)
	}
	if st.FanoutNanos != uint64(11*time.Millisecond) || st.FanoutMaxNanos != int64(7*time.Millisecond) {
		t.Fatalf("fanout stats = %+v", st)
	}
	if st.Batches != 2 || st.BatchDrains != 3 || st.BatchJobs != 6 {
		t.Fatalf("batch stats = %+v", st)
	}
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if got := h.Stats(); got != (Stats{}) {
		t.Fatalf("stats after reset = %+v", got)
	}
}
