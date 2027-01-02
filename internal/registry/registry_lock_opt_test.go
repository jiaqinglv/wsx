package registry

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// TestRegistryLockOptTokenInUseConcurrentLifecycle 通过 start 屏障与有界循环验证
// TokenInUse 读锁快路径与 Register/RotateToken/CompareAndDelete 及只读观察者交织时
// 始终反映精确的 token 占用状态，无陈旧索引、竞态或漏计。
func TestRegistryLockOptTokenInUseConcurrentLifecycle(t *testing.T) {
	r := mustNew(t, 0)
	const (
		workers    = 8
		iterations = 40
	)

	start := make(chan struct{})
	stopReaders := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(workers)
	var writers sync.WaitGroup
	writers.Add(workers)
	errCh := make(chan error, workers+8)

	for w := 0; w < workers; w++ {
		go func(w int) {
			defer writers.Done()
			ready.Done()
			<-start
			for i := 0; i < iterations; i++ {
				seq := uint64(w*iterations + i + 1)
				id := int64(seq)
				owner := seq << 1
				token := 1_000_000 + seq
				rotated := 10_000_000 + seq
				unused := 20_000_000 + seq

				if got, err := r.RegisterOwned(id, token, owner); err != nil || got != token {
					errCh <- errors.New("register owned failed")
					return
				}
				if !r.TokenInUse(token) || r.TokenInUse(unused) {
					errCh <- errors.New("token occupancy mismatch after register")
					return
				}
				if got, err := r.RotateToken(id, token, rotated); err != nil || got != rotated {
					errCh <- errors.New("rotate token failed")
					return
				}
				if r.TokenInUse(token) || !r.TokenInUse(rotated) || r.TokenInUse(unused) {
					errCh <- errors.New("token occupancy mismatch after rotate")
					return
				}
				if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
					errCh <- errors.New("compare and delete failed")
					return
				}
				if r.TokenInUse(rotated) || r.TokenInUse(unused) {
					errCh <- errors.New("token occupancy mismatch after delete")
					return
				}
			}
		}(w)
	}

	var readers sync.WaitGroup
	for g := 0; g < 4; g++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				_ = r.Snapshot()
				state := r.SnapshotState()
				for i := 1; i < len(state.Entries); i++ {
					if state.Entries[i-1].ID >= state.Entries[i].ID {
						errCh <- errors.New("snapshot entries not sorted")
						return
					}
				}
				_ = r.Len()
				_ = r.Pending()
				_ = r.Epoch()
				_ = r.Capacity()
				_ = r.TokenSequence()
				_ = r.AdmissionClosed()
				_, _ = r.Lookup(1)
				_ = r.TokenInUse(1_000_001)
			}
		}()
	}

	ready.Wait()
	close(start)
	writers.Wait()
	close(stopReaders)
	readers.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if r.Len() != 0 || r.Pending() != 0 || len(r.tokens) != 0 {
		t.Fatalf("leaked state: len=%d pending=%d tokens=%d", r.Len(), r.Pending(), len(r.tokens))
	}
}

// TestRegistryLockOptTokenInUseZeroValueConcurrentInit 验证零值 Registry 的
// nil token 索引在并发 TokenInUse 调用下经排他锁惰性重建，且后续读锁快路径
// 与写入保持一致（使用 channel 屏障，无固定 sleep）。
func TestRegistryLockOptTokenInUseZeroValueConcurrentInit(t *testing.T) {
	const (
		rounds  = 16
		readers = 8
	)
	for round := 0; round < rounds; round++ {
		var zero Registry
		start := make(chan struct{})
		var ready sync.WaitGroup
		ready.Add(readers)
		var wg sync.WaitGroup
		wg.Add(readers)
		var falsePositives atomic.Int64
		for i := 0; i < readers; i++ {
			go func() {
				defer wg.Done()
				ready.Done()
				<-start
				if zero.TokenInUse(7) {
					falsePositives.Add(1)
				}
			}()
		}
		ready.Wait()
		close(start)
		wg.Wait()
		if falsePositives.Load() != 0 {
			t.Fatalf("round %d: zero registry reported token in use", round)
		}
		if _, err := zero.Register(1, 7); err != nil {
			t.Fatalf("round %d: register: %v", round, err)
		}
		if !zero.TokenInUse(7) {
			t.Fatalf("round %d: registered token not reported in use", round)
		}
		if ok, err := zero.Remove(1, 7); err != nil || !ok {
			t.Fatalf("round %d: remove = (%v, %v)", round, ok, err)
		}
		if zero.TokenInUse(7) {
			t.Fatalf("round %d: removed token still reported in use", round)
		}
	}
}
