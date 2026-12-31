package registry

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

// registrySnapshotModel 是测试脚本自己维护的期望状态（不含时间字段）。
type registrySnapshotModel struct {
	closed  bool
	entries []Entry
	pending []Reservation
}

// stripRegistrySnapshotTime 复制快照并清零时间字段，便于与脚本模型做精确比较。
func stripRegistrySnapshotTime(state State) registrySnapshotModel {
	entries := make([]Entry, len(state.Entries))
	for i, e := range state.Entries {
		entries[i] = Entry{ID: e.ID, Token: e.Token, Owner: e.Owner}
	}
	pending := append([]Reservation(nil), state.Pending...)
	if entries == nil {
		entries = []Entry{}
	}
	if pending == nil {
		pending = []Reservation{}
	}
	return registrySnapshotModel{closed: state.AdmissionClosed, entries: entries, pending: pending}
}

// TestRegistrySnapshotStateAtomicConsistencyUnderWrites 通过单写者模型与并发读者验证
// SnapshotState 的 Epoch/AdmissionClosed/Entries/Pending 必定来自同一个锁区间快照：
// 每个快照都与某个已记录代次对应的完整状态逐字段一致（排序、条目、预留与准入状态不能混合）。
func TestRegistrySnapshotStateAtomicConsistencyUnderWrites(t *testing.T) {
	r := mustNew(t, 0)
	model := registrySnapshotModel{entries: []Entry{}, pending: []Reservation{}}

	var modelMu sync.Mutex
	expected := make(map[uint64]registrySnapshotModel)
	expected[r.Epoch()] = model

	var writerWG sync.WaitGroup
	var writerErr error
	stopReaders := make(chan struct{})
	readerErr := make(chan error, 8)

	checkObservation := func(state State) error {
		modelMu.Lock()
		want, ok := expected[state.Epoch]
		modelMu.Unlock()
		if !ok {
			return errors.New("snapshot epoch has no recorded model state")
		}
		got := stripRegistrySnapshotTime(state)
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("snapshot fields are not from the same atomic state: epoch=%d got=%+v want=%+v", state.Epoch, got, want)
		}
		return nil
	}

	const readers = 4
	var readerWG sync.WaitGroup
	for i := 0; i < readers; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				state := r.SnapshotState()
				// Snapshot 自身必须始终排序且无重复。
				for j := 1; j < len(state.Entries); j++ {
					if state.Entries[j-1].ID >= state.Entries[j].ID {
						readerErr <- errors.New("entries not strictly sorted")
						return
					}
				}
				for j := 1; j < len(state.Pending); j++ {
					if state.Pending[j-1].Seq >= state.Pending[j].Seq {
						readerErr <- errors.New("pending not strictly sorted")
						return
					}
				}
				if err := checkObservation(state); err != nil {
					readerErr <- err
					return
				}
			}
		}()
	}

	record := func(apply func() error) error {
		modelMu.Lock()
		defer modelMu.Unlock()
		if err := apply(); err != nil {
			return err
		}
		entrySorted := append([]Entry(nil), model.entries...)
		sortEntries(entrySorted)
		if entrySorted == nil {
			entrySorted = []Entry{}
		}
		pendingSorted := append([]Reservation(nil), model.pending...)
		if pendingSorted == nil {
			pendingSorted = []Reservation{}
		}
		// 预留序号单调递增，插入顺序即升序；复制避免别名。
		expected[r.Epoch()] = registrySnapshotModel{
			closed:  model.closed,
			entries: entrySorted,
			pending: pendingSorted,
		}
		return nil
	}

	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		const cycles = 60
		for c := 0; c < cycles; c++ {
			base := int64(c) * 16
			tokenBase := uint64(c) * 16

			var res Reservation
			if err := record(func() error {
				var err error
				res, err = r.Reserve()
				if err != nil {
					return err
				}
				model.pending = append(model.pending, res)
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				tok, err := r.RegisterReservedOwned(base+1, tokenBase+1, uint64(base+1), res)
				if err != nil {
					return err
				}
				if tok != tokenBase+1 {
					return errors.New("reserved register token mismatch")
				}
				model.pending = model.pending[:len(model.pending)-1]
				model.entries = append(model.entries, Entry{ID: base + 1, Token: tok, Owner: uint64(base + 1)})
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				tok, err := r.RegisterOwned(base+2, tokenBase+2, uint64(base+2))
				if err != nil {
					return err
				}
				model.entries = append(model.entries, Entry{ID: base + 2, Token: tok, Owner: uint64(base + 2)})
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				ok, err := r.Remove(base+1, tokenBase+1)
				if err != nil || !ok {
					return errors.New("remove failed")
				}
				model.entries = removeEntryFromModel(model.entries, base+1)
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				ok, err := r.CompareAndDelete(base+2, uint64(base+2))
				if err != nil || !ok {
					return errors.New("compare and delete failed")
				}
				model.entries = removeEntryFromModel(model.entries, base+2)
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				if !r.CloseAdmission() {
					return errors.New("close admission did not transition")
				}
				model.closed = true
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				if _, err := r.Register(base+3, 0); !errors.Is(err, ErrAdmissionClosed) {
					return errors.New("closed admission did not reject register")
				}
				if !r.Reopen() {
					return errors.New("reopen did not transition")
				}
				model.closed = false
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			var temp Reservation
			if err := record(func() error {
				var err error
				temp, err = r.Reserve()
				if err != nil {
					return err
				}
				model.pending = append(model.pending, temp)
				return nil
			}); err != nil {
				writerErr = err
				return
			}
			if err := record(func() error {
				if !r.ReleaseReservation(temp) {
					return errors.New("release reservation failed")
				}
				model.pending = model.pending[:len(model.pending)-1]
				return nil
			}); err != nil {
				writerErr = err
				return
			}
		}
	}()

	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()
	if writerErr != nil {
		t.Fatalf("model write failed: %v", writerErr)
	}
	close(readerErr)
	for err := range readerErr {
		t.Fatal(err)
	}

	// 结束后的最终快照也必须与模型一致，且返回切片与内部状态隔离。
	final := r.SnapshotState()
	if err := checkObservation(final); err != nil {
		t.Fatalf("final snapshot: %v", err)
	}
	if len(final.Entries) != 0 || len(final.Pending) != 0 || final.AdmissionClosed {
		t.Fatalf("final snapshot not quiescent: %+v", final)
	}
}

func removeEntryFromModel(entries []Entry, id int64) []Entry {
	out := entries[:0]
	for _, e := range entries {
		if e.ID != id {
			out = append(out, e)
		}
	}
	return out
}

// TestRegistryRemoveCompareAndDeleteErrorPathsSideEffectFree 仅通过公开 API 验证：
// Remove/CompareAndDelete 的失败路径（非法 ID、ID 缺失、token/owner 不匹配）不改变
// Epoch、条目、准入状态、预留与 token 占用观察面；随后的成功删除仍能正常释放 token。
// 说明：公开构造路径（New/零值 Registry 首次写入）总会初始化 token 索引，因此
// “错误路径不主动修复缺失的 token 索引”本身在公开 API 上不可直接观测；这里固定可观测语义。
func TestRegistryRemoveCompareAndDeleteErrorPathsSideEffectFree(t *testing.T) {
	r := mustNew(t, 0)
	tok1, err := r.RegisterOwned(1, 101, 7)
	if err != nil {
		t.Fatalf("RegisterOwned(1): %v", err)
	}
	tok2, err := r.RegisterOwned(2, 102, 8)
	if err != nil {
		t.Fatalf("RegisterOwned(2): %v", err)
	}
	res, err := r.Reserve()
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	before := r.SnapshotState()

	type opResult struct {
		ok  bool
		err error
	}
	checks := []struct {
		name string
		call func() (bool, error)
		want error
	}{
		{name: "remove_invalid_id", call: func() (bool, error) { return r.Remove(0, tok1) }, want: ErrInvalidID},
		{name: "remove_missing_id", call: func() (bool, error) { return r.Remove(999, tok1) }, want: ErrEntryNotFound},
		{name: "remove_token_mismatch", call: func() (bool, error) { return r.Remove(1, 999) }, want: ErrTokenMismatch},
		{name: "compare_delete_invalid_id", call: func() (bool, error) { return r.CompareAndDelete(0, 7) }, want: ErrInvalidID},
		{name: "compare_delete_missing_id", call: func() (bool, error) { return r.CompareAndDelete(999, 7) }, want: ErrEntryNotFound},
		{name: "compare_delete_owner_mismatch", call: func() (bool, error) { return r.CompareAndDelete(1, 8) }, want: ErrOwnerMismatch},
		{name: "compare_delete_zero_owner", call: func() (bool, error) { return r.CompareRemove(1, 0) }, want: ErrOwnerMismatch},
	}
	for _, tc := range checks {
		t.Run(tc.name, func(t *testing.T) {
			ok, err := tc.call()
			if ok || !errors.Is(err, tc.want) {
				t.Fatalf("call = (%v, %v), want (false, %v)", ok, err, tc.want)
			}
			after := r.SnapshotState()
			if !reflect.DeepEqual(after, before) {
				t.Fatalf("failed call mutated snapshot:\n before=%+v\n after=%+v", before, after)
			}
			if r.Epoch() != before.Epoch || r.Len() != len(before.Entries) || r.Pending() != len(before.Pending) {
				t.Fatalf("failed call changed stored counts/epoch: epoch=%d len=%d pending=%d",
					r.Epoch(), r.Len(), r.Pending())
			}
			if !r.TokenInUse(tok1) || !r.TokenInUse(tok2) || r.TokenInUse(999) {
				t.Fatal("failed call corrupted token occupancy observation")
			}
			e1, ok1 := r.Lookup(1)
			e2, ok2 := r.Lookup(2)
			if !ok1 || !ok2 || e1.Token != tok1 || e1.Owner != 7 || e2.Token != tok2 || e2.Owner != 8 {
				t.Fatalf("failed call corrupted entries: e1=%+v ok=%v e2=%+v ok=%v", e1, ok1, e2, ok2)
			}
		})
	}

	// 失败路径之后成功删除必须正常释放各自 token，且预留保持不变。
	epochBefore := r.Epoch()
	ok, err := r.Remove(1, tok1)
	if !ok || err != nil {
		t.Fatalf("Remove valid = (%v, %v)", ok, err)
	}
	if r.Epoch() != epochBefore+1 {
		t.Fatalf("Epoch after Remove = %d, want %d", r.Epoch(), epochBefore+1)
	}
	if r.TokenInUse(tok1) || !r.TokenInUse(tok2) {
		t.Fatal("Remove did not release only the deleted token")
	}
	ok, err = r.CompareAndDelete(2, 8)
	if !ok || err != nil {
		t.Fatalf("CompareAndDelete valid = (%v, %v)", ok, err)
	}
	if r.TokenInUse(tok2) {
		t.Fatal("CompareAndDelete did not release token")
	}
	final := r.SnapshotState()
	if len(final.Entries) != 0 || len(final.Pending) != 1 || final.Pending[0] != res {
		t.Fatalf("final state unexpected: %+v", final)
	}
	if !r.ReleaseReservation(res) {
		t.Fatal("ReleaseReservation failed")
	}
	if r.Len() != 0 || r.Pending() != 0 || r.TokenInUse(tok1) || r.TokenInUse(tok2) {
		t.Fatal("registry not empty after cleanup")
	}
}
