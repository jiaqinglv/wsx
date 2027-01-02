package registry

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
)

// validateRegistryState 校验快照本身的确定性与 token 唯一性。
func validateRegistryState(state State) error {
	for i := 1; i < len(state.Entries); i++ {
		if state.Entries[i-1].ID >= state.Entries[i].ID {
			return fmt.Errorf("entries not strictly sorted: %d >= %d", state.Entries[i-1].ID, state.Entries[i].ID)
		}
	}
	seenTokens := make(map[uint64]int64, len(state.Entries))
	for _, e := range state.Entries {
		if prev, ok := seenTokens[e.Token]; ok {
			return fmt.Errorf("duplicate token %#x for IDs %d and %d", e.Token, prev, e.ID)
		}
		seenTokens[e.Token] = e.ID
	}
	for i := 1; i < len(state.Pending); i++ {
		if state.Pending[i-1].Seq >= state.Pending[i].Seq {
			return fmt.Errorf("pending not strictly sorted: %d >= %d", state.Pending[i-1].Seq, state.Pending[i].Seq)
		}
	}
	return nil
}

// TestRegistryMultiLockConcurrentInterleaving 以 start/stop channel 屏障交织注册、
// 预留/消费/释放、轮换、删除、Close/Reopen 与全部只读快照路径，验证多锁域下
// 事务原子性、token 索引一致性与快照确定性，无固定 sleep。
func TestRegistryMultiLockConcurrentInterleaving(t *testing.T) {
	r := mustNew(t, 0)
	const (
		writers    = 8
		observers  = 6
		iterations = 50
	)

	start := make(chan struct{})
	stopObservers := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(writers + 1)
	var active sync.WaitGroup
	active.Add(writers + 1)
	errCh := make(chan error, writers+1+observers)

	for w := 0; w < writers; w++ {
		go func(w int) {
			defer active.Done()
			ready.Done()
			<-start
			base := uint64(w+1) * 1_000_000
			for i := 0; i < iterations; i++ {
				seq := uint64(w*iterations + i + 1)
				id := int64(seq)
				owner := seq << 1
				token := base + uint64(i)*10 + 1
				rotated := base + uint64(i)*10 + 2
				unused := base + uint64(i)*10 + 3

				switch i % 3 {
				case 0:
					res, err := r.Reserve()
					if errors.Is(err, ErrAdmissionClosed) {
						continue
					}
					if err != nil {
						errCh <- fmt.Errorf("reserve: %w", err)
						return
					}
					tok, err := r.RegisterReservedOwned(id, token, owner, res)
					if errors.Is(err, ErrAdmissionClosed) {
						if !r.ReleaseReservation(res) {
							errCh <- errors.New("closed reservation not released")
							return
						}
						continue
					}
					if err != nil || tok != token {
						errCh <- fmt.Errorf("register reserved: tok=%d err=%w", tok, err)
						return
					}
					if !r.TokenInUse(token) || r.TokenInUse(unused) {
						errCh <- errors.New("token occupancy mismatch after reserved register")
						return
					}
					got, err := r.RotateToken(id, token, rotated)
					if err != nil || got != rotated {
						errCh <- fmt.Errorf("rotate token: got=%d err=%w", got, err)
						return
					}
					if r.TokenInUse(token) || !r.TokenInUse(rotated) {
						errCh <- errors.New("token occupancy mismatch after rotate")
						return
					}
					if r.ReleaseReservation(res) {
						errCh <- errors.New("consumed reservation released twice")
						return
					}
					ok, err := r.CompareAndDelete(id, owner)
					if err != nil || !ok {
						errCh <- fmt.Errorf("compare delete: ok=%v err=%w", ok, err)
						return
					}
					if r.TokenInUse(rotated) {
						errCh <- errors.New("token still in use after delete")
						return
					}
				case 1:
					tok, err := r.RegisterOwned(id, token, owner)
					if errors.Is(err, ErrAdmissionClosed) {
						continue
					}
					if err != nil || tok != token {
						errCh <- fmt.Errorf("register owned: tok=%d err=%w", tok, err)
						return
					}
					if !r.TokenInUse(token) || r.TokenInUse(unused) {
						errCh <- errors.New("token occupancy mismatch after register")
						return
					}
					ok, err := r.Remove(id, tok)
					if err != nil || !ok {
						errCh <- fmt.Errorf("remove: ok=%v err=%w", ok, err)
						return
					}
					if r.TokenInUse(token) {
						errCh <- errors.New("token still in use after remove")
						return
					}
				default:
					res, err := r.Reserve()
					if errors.Is(err, ErrAdmissionClosed) {
						continue
					}
					if err != nil {
						errCh <- fmt.Errorf("reserve release path: %w", err)
						return
					}
					if !r.ReleaseReservation(res) || r.ReleaseReservation(res) {
						errCh <- errors.New("reservation release result mismatch")
						return
					}
				}
			}
		}(w)
	}

	go func() {
		defer active.Done()
		ready.Done()
		<-start
		for i := 0; i < iterations; i++ {
			r.CloseAdmission()
			r.Reopen()
			runtime.Gosched()
		}
	}()

	var observersWG sync.WaitGroup
	for g := 0; g < observers; g++ {
		observersWG.Add(1)
		go func() {
			defer observersWG.Done()
			for {
				select {
				case <-stopObservers:
					return
				default:
				}
				snapshot := r.Snapshot()
				state := r.SnapshotState()
				if err := validateRegistryState(state); err != nil {
					errCh <- err
					return
				}
				for i := 1; i < len(snapshot); i++ {
					if snapshot[i-1].ID >= snapshot[i].ID {
						errCh <- errors.New("snapshot not sorted")
						return
					}
				}
				_, _ = r.Lookup(1)
				_ = r.Len()
				_ = r.Pending()
				_ = r.Epoch()
				_ = r.Capacity()
				_ = r.TokenSequence()
				_ = r.AdmissionClosed()
				_ = r.TokenInUse(1_000_001)
				runtime.Gosched()
			}
		}()
	}

	ready.Wait()
	close(start)
	active.Wait()
	close(stopObservers)
	observersWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if r.Len() != 0 || r.Pending() != 0 || r.AdmissionClosed() || r.TokenInUse(1_000_001) {
		t.Fatalf("leaked state: len=%d pending=%d closed=%v", r.Len(), r.Pending(), r.AdmissionClosed())
	}
}

// TestRegistryMultiLockCapacityAtomicConcurrent 在有限容量下并发交织预留、直接注册、
// 消费/释放预留，观察者持续用 SnapshotState 检查 len(Entries)+len(Pending) 不超过
// 容量上限且快照排序/唯一，验证 entries 与 reservations 跨锁域容量原子一致。
func TestRegistryMultiLockCapacityAtomicConcurrent(t *testing.T) {
	const (
		capacity   = 8
		writers    = 12
		observers  = 4
		iterations = 60
	)
	r := mustNew(t, capacity)
	start := make(chan struct{})
	stopObservers := make(chan struct{})
	var active sync.WaitGroup
	active.Add(writers)
	errCh := make(chan error, writers+observers)

	for w := 0; w < writers; w++ {
		go func(w int) {
			defer active.Done()
			<-start
			base := uint64(w+1) * 1_000_000
			for i := 0; i < iterations; i++ {
				seq := uint64(w*iterations + i + 1)
				id := int64(seq)
				owner := seq << 1
				token := base + uint64(i)*10 + 1
				switch i % 3 {
				case 0:
					res, err := r.Reserve()
					if errors.Is(err, ErrNoQuota) {
						runtime.Gosched()
						continue
					}
					if err != nil {
						errCh <- fmt.Errorf("reserve: %w", err)
						return
					}
					tok, err := r.RegisterReservedOwned(id, token, owner, res)
					if err != nil || tok != token {
						errCh <- fmt.Errorf("register reserved: tok=%d err=%w", tok, err)
						return
					}
					if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
						errCh <- fmt.Errorf("compare delete: ok=%v err=%w", ok, err)
						return
					}
				case 1:
					tok, err := r.RegisterOwned(id, token, owner)
					if errors.Is(err, ErrCapacityExceeded) {
						runtime.Gosched()
						continue
					}
					if err != nil || tok != token {
						errCh <- fmt.Errorf("register owned: tok=%d err=%w", tok, err)
						return
					}
					if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
						errCh <- fmt.Errorf("compare delete: ok=%v err=%w", ok, err)
						return
					}
				default:
					res, err := r.Reserve()
					if errors.Is(err, ErrNoQuota) {
						runtime.Gosched()
						continue
					}
					if err != nil {
						errCh <- fmt.Errorf("reserve release: %w", err)
						return
					}
					if !r.ReleaseReservation(res) {
						errCh <- errors.New("reservation release failed")
						return
					}
				}
			}
		}(w)
	}

	var observersWG sync.WaitGroup
	for g := 0; g < observers; g++ {
		observersWG.Add(1)
		go func() {
			defer observersWG.Done()
			for {
				select {
				case <-stopObservers:
					return
				default:
				}
				state := r.SnapshotState()
				if err := validateRegistryState(state); err != nil {
					errCh <- err
					return
				}
				if total := len(state.Entries) + len(state.Pending); total > capacity {
					errCh <- fmt.Errorf("capacity exceeded in snapshot: %d > %d", total, capacity)
					return
				}
				_ = r.Len()
				_ = r.Pending()
				_ = r.Epoch()
				_ = r.TokenSequence()
				runtime.Gosched()
			}
		}()
	}

	close(start)
	active.Wait()
	close(stopObservers)
	observersWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if r.Len() != 0 || r.Pending() != 0 || r.TokenSequence() != 0 {
		t.Fatalf("leaked capacity state: len=%d pending=%d seq=%d", r.Len(), r.Pending(), r.TokenSequence())
	}
}

// TestRegistryMultiLockZeroValueConcurrent 验证零值 Registry 在并发懒初始化
// entries/tokens/reservations 时的多锁域安全（含 TokenInUse 索引重建、预留线程）；
// 使用 start 屏障与有界循环，无固定 sleep。
func TestRegistryMultiLockZeroValueConcurrent(t *testing.T) {
	const (
		rounds     = 8
		workers    = 8
		iterations = 20
	)
	for round := 0; round < rounds; round++ {
		var r Registry
		start := make(chan struct{})
		var ready sync.WaitGroup
		ready.Add(workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			go func(w int) {
				defer wg.Done()
				ready.Done()
				<-start
				base := uint64(w+1) * 1_000_000
				for i := 0; i < iterations; i++ {
					seq := uint64(w*iterations + i + 1)
					id := int64(seq)
					owner := seq << 1
					token := base + uint64(i)*10 + 1
					rotated := base + uint64(i)*10 + 2
					if i == 0 {
						if r.TokenInUse(token) {
							errCh <- errors.New("zero registry reported token in use")
							return
						}
						_ = r.Pending()
						if err := validateRegistryState(r.SnapshotState()); err != nil {
							errCh <- err
							return
						}
					}
					res, err := r.Reserve()
					if err != nil {
						errCh <- fmt.Errorf("zero reserve: %w", err)
						return
					}
					tok, err := r.RegisterReservedOwned(id, token, owner, res)
					if err != nil || tok != token {
						errCh <- fmt.Errorf("zero register reserved: tok=%d err=%w", tok, err)
						return
					}
					if !r.TokenInUse(token) {
						errCh <- errors.New("zero registry token not indexed")
						return
					}
					got, err := r.RotateToken(id, token, rotated)
					if err != nil || got != rotated {
						errCh <- fmt.Errorf("zero rotate: got=%d err=%w", got, err)
						return
					}
					if r.TokenInUse(token) || !r.TokenInUse(rotated) {
						errCh <- errors.New("zero registry token occupancy mismatch")
						return
					}
					if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
						errCh <- fmt.Errorf("zero delete: ok=%v err=%w", ok, err)
						return
					}
					if r.TokenInUse(rotated) {
						errCh <- errors.New("zero registry leaked token")
						return
					}
				}
			}(w)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("round %d: %v", round, err)
		}
		if r.Len() != 0 || r.Pending() != 0 || len(r.tokens) != 0 {
			t.Fatalf("round %d leaked state: len=%d pending=%d tokens=%d", round, r.Len(), r.Pending(), len(r.tokens))
		}
	}
}

// TestRegistryMultiLockZeroValueReserveRelease 验证零值 Registry 预留/释放路径
// 对 nil entries/reservations 的惰性初始化。
func TestRegistryMultiLockZeroValueReserveRelease(t *testing.T) {
	var r Registry
	res, err := r.Reserve()
	if err != nil || res.Seq != 1 {
		t.Fatalf("zero Reserve = (%+v, %v)", res, err)
	}
	if r.Pending() != 1 {
		t.Fatalf("zero Pending = %d, want 1", r.Pending())
	}
	if !r.ReleaseReservation(res) {
		t.Fatal("zero ReleaseReservation = false")
	}
	if r.Pending() != 0 {
		t.Fatalf("zero Pending after release = %d", r.Pending())
	}
}
