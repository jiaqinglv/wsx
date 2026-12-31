package registry

import (
	"fmt"
	"sync"
	"testing"
)

// TestPF05SnapshotStateConcurrentReadConsistency 验证读路径在并发写入下返回
// 自身一致且排序的快照，并确认快照切片与注册表状态隔离。
func TestPF05SnapshotStateConcurrentReadConsistency(t *testing.T) {
	r := mustNew(t, 0)
	const initial = 32
	for i := 1; i <= initial; i++ {
		if _, err := r.Register(int64(i), 0); err != nil {
			t.Fatalf("Register(%d): %v", i, err)
		}
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				id := int64(base + i%initial)
				switch i % 3 {
				case 0:
					_, _ = r.Register(id, 0)
				case 1:
					_, _ = r.Lookup(id)
				default:
					_, _ = r.Remove(id, 0)
				}
				state := r.SnapshotState()
				for j := 1; j < len(state.Entries); j++ {
					if state.Entries[j-1].ID >= state.Entries[j].ID {
						errCh <- fmt.Errorf("entries not sorted: %d >= %d", state.Entries[j-1].ID, state.Entries[j].ID)
						return
					}
				}
				for j := 1; j < len(state.Pending); j++ {
					if state.Pending[j-1].Seq >= state.Pending[j].Seq {
						errCh <- fmt.Errorf("pending not sorted: %d >= %d", state.Pending[j-1].Seq, state.Pending[j].Seq)
						return
					}
				}
				_ = r.AdmissionClosed()
				_ = r.Capacity()
				_ = r.TokenSequence()
			}
		}(g*initial + 1)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	state := r.SnapshotState()
	for i := range state.Entries {
		state.Entries[i].ID = -1
	}
	for i := range state.Pending {
		state.Pending[i].Seq = 0
	}
	fresh := r.SnapshotState()
	for _, e := range fresh.Entries {
		if e.ID <= 0 {
			t.Fatalf("SnapshotState returned aliased entry: %+v", e)
		}
	}
}
