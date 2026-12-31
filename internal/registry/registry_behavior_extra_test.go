package registry

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
)

type extraSnapshotModel struct {
	closed  bool
	entries []Entry
	pending []Reservation
}

func extraStripState(state State) extraSnapshotModel {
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
	return extraSnapshotModel{closed: state.AdmissionClosed, entries: entries, pending: pending}
}

func extraNormalizeModel(m extraSnapshotModel) extraSnapshotModel {
	entries := append([]Entry(nil), m.entries...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	pending := append([]Reservation(nil), m.pending...)
	sort.Slice(pending, func(i, j int) bool { return pending[i].Seq < pending[j].Seq })
	if entries == nil {
		entries = []Entry{}
	}
	if pending == nil {
		pending = []Reservation{}
	}
	return extraSnapshotModel{closed: m.closed, entries: entries, pending: pending}
}

type extraEntryKey struct {
	id    int64
	token uint64
	owner uint64
}

// TestRegistryBehaviorSnapshotStateAtomicWithTokenMutations extends atomic
// snapshot coverage to token rotation/rebuild, capacity changes, admission
// close/reopen, and concurrent Snapshot/SnapshotState readers.
func TestRegistryBehaviorSnapshotStateAtomicWithTokenMutations(t *testing.T) {
	r := mustNew(t, 0)
	model := extraSnapshotModel{entries: []Entry{}, pending: []Reservation{}}

	var modelMu sync.Mutex
	expected := make(map[uint64]extraSnapshotModel)
	history := make(map[int64]map[extraEntryKey]struct{})
	recordHistoryLocked := func() {
		for _, e := range model.entries {
			set := history[e.ID]
			if set == nil {
				set = make(map[extraEntryKey]struct{})
				history[e.ID] = set
			}
			set[extraEntryKey{id: e.ID, token: e.Token, owner: e.Owner}] = struct{}{}
		}
	}
	modelMu.Lock()
	expected[r.Epoch()] = extraNormalizeModel(model)
	recordHistoryLocked()
	modelMu.Unlock()

	var writerErr error
	record := func(apply func() error) bool {
		modelMu.Lock()
		defer modelMu.Unlock()
		if writerErr != nil {
			return false
		}
		if err := apply(); err != nil {
			writerErr = err
			return false
		}
		expected[r.Epoch()] = extraNormalizeModel(model)
		recordHistoryLocked()
		return true
	}

	checkObservation := func(state State) error {
		modelMu.Lock()
		want, ok := expected[state.Epoch]
		modelMu.Unlock()
		if !ok {
			return fmt.Errorf("snapshot epoch %d has no recorded model state", state.Epoch)
		}
		got := extraStripState(state)
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("snapshot fields not atomic: epoch=%d got=%+v want=%+v", state.Epoch, got, want)
		}
		return nil
	}

	stopReaders := make(chan struct{})
	readerErr := make(chan error, 8)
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
				snap := r.Snapshot()
				for j := 1; j < len(snap); j++ {
					if snap[j-1].ID >= snap[j].ID {
						readerErr <- errors.New("Snapshot entries not strictly sorted")
						return
					}
				}
				modelMu.Lock()
				for _, e := range snap {
					set := history[e.ID]
					key := extraEntryKey{id: e.ID, token: e.Token, owner: e.Owner}
					if set == nil {
						modelMu.Unlock()
						readerErr <- fmt.Errorf("snapshot entry has no committed history: %+v", e)
						return
					}
					if _, ok := set[key]; !ok {
						modelMu.Unlock()
						readerErr <- fmt.Errorf("snapshot entry mixed fields not from any committed state: %+v", e)
						return
					}
				}
				modelMu.Unlock()
			}
		}()
	}

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		var res1, res2, res3 Reservation
		var tok1, tok2, tok3 uint64
		nextSeq := uint64(0)

		if !record(func() error {
			var err error
			res1, err = r.Reserve()
			if err != nil {
				return err
			}
			model.pending = append(model.pending, res1)
			return nil
		}) {
			return
		}
		if !record(func() error {
			var err error
			tok1, err = r.RegisterReservedOwned(1, 0, 101, res1)
			if err != nil {
				return err
			}
			nextSeq = tok1 &^ TokenNamespaceBit
			model.pending = model.pending[:0]
			model.entries = append(model.entries, Entry{ID: 1, Token: tok1, Owner: 101})
			return nil
		}) {
			return
		}
		if !record(func() error {
			var err error
			tok2, err = r.RegisterOwned(2, 0, 102)
			if err != nil {
				return err
			}
			nextSeq = tok2 &^ TokenNamespaceBit
			model.entries = append(model.entries, Entry{ID: 2, Token: tok2, Owner: 102})
			return nil
		}) {
			return
		}
		if !record(func() error {
			tok, err := r.RotateToken(1, tok1, 777)
			if err != nil {
				return err
			}
			if tok != 777 {
				return fmt.Errorf("RotateToken returned %d, want 777", tok)
			}
			tok1 = tok
			for i := range model.entries {
				if model.entries[i].ID == 1 {
					model.entries[i].Token = tok
				}
			}
			return nil
		}) {
			return
		}
		if !record(func() error {
			n, err := r.RebuildTokens()
			if err != nil {
				return err
			}
			if n != 2 {
				return fmt.Errorf("RebuildTokens count = %d, want 2", n)
			}
			sorted := extraNormalizeModel(model).entries
			tokens := make(map[int64]uint64, len(sorted))
			for _, e := range sorted {
				nextSeq++
				tokens[e.ID] = nextSeq | TokenNamespaceBit
			}
			for i := range model.entries {
				model.entries[i].Token = tokens[model.entries[i].ID]
				switch model.entries[i].ID {
				case 1:
					tok1 = model.entries[i].Token
				case 2:
					tok2 = model.entries[i].Token
				}
			}
			return nil
		}) {
			return
		}
		if !record(func() error { return r.SetMax(4) }) {
			return
		}
		if !record(func() error {
			if !r.CloseAdmission() {
				return errors.New("CloseAdmission did not transition")
			}
			model.closed = true
			return nil
		}) {
			return
		}
		if !record(func() error {
			if _, err := r.RegisterOwned(99, 0, 0); !errors.Is(err, ErrAdmissionClosed) {
				return fmt.Errorf("closed RegisterOwned err = %v, want ErrAdmissionClosed", err)
			}
			return nil
		}) {
			return
		}
		if !record(func() error {
			if !r.Reopen() {
				return errors.New("Reopen did not transition")
			}
			model.closed = false
			return nil
		}) {
			return
		}
		if !record(func() error {
			var err error
			res2, err = r.Reserve()
			if err != nil {
				return err
			}
			model.pending = append(model.pending, res2)
			return nil
		}) {
			return
		}
		if !record(func() error {
			var err error
			tok3, err = r.RegisterReservedOwned(3, 0, 103, res2)
			if err != nil {
				return err
			}
			nextSeq = tok3 &^ TokenNamespaceBit
			model.pending = model.pending[:0]
			model.entries = append(model.entries, Entry{ID: 3, Token: tok3, Owner: 103})
			return nil
		}) {
			return
		}
		if !record(func() error {
			ok, err := r.CompareAndDelete(2, 102)
			if err != nil || !ok {
				return fmt.Errorf("CompareAndDelete(2) = (%v, %v)", ok, err)
			}
			out := model.entries[:0]
			for _, e := range model.entries {
				if e.ID != 2 {
					out = append(out, e)
				}
			}
			model.entries = out
			return nil
		}) {
			return
		}
		if !record(func() error {
			ok, err := r.Remove(3, tok3)
			if err != nil || !ok {
				return fmt.Errorf("Remove(3) = (%v, %v)", ok, err)
			}
			out := model.entries[:0]
			for _, e := range model.entries {
				if e.ID != 3 {
					out = append(out, e)
				}
			}
			model.entries = out
			return nil
		}) {
			return
		}
		if !record(func() error {
			var err error
			res3, err = r.Reserve()
			if err != nil {
				return err
			}
			model.pending = append(model.pending, res3)
			return nil
		}) {
			return
		}
		if !record(func() error {
			if !r.ReleaseReservation(res3) {
				return errors.New("ReleaseReservation failed")
			}
			model.pending = model.pending[:0]
			return nil
		}) {
			return
		}
		if !record(func() error {
			n, err := r.RebuildTokens()
			if err != nil {
				return err
			}
			if n != 1 {
				return fmt.Errorf("RebuildTokens single count = %d, want 1", n)
			}
			nextSeq++
			for i := range model.entries {
				if model.entries[i].ID == 1 {
					model.entries[i].Token = nextSeq | TokenNamespaceBit
					tok1 = model.entries[i].Token
				}
			}
			return nil
		}) {
			return
		}
		if !record(func() error {
			ok, err := r.Remove(1, tok1)
			if err != nil || !ok {
				return fmt.Errorf("Remove(1) = (%v, %v)", ok, err)
			}
			model.entries = model.entries[:0]
			return nil
		}) {
			return
		}
		if !record(func() error {
			if !r.CloseAdmission() {
				return errors.New("final CloseAdmission did not transition")
			}
			model.closed = true
			return nil
		}) {
			return
		}
	}()

	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()
	if writerErr != nil {
		t.Fatalf("writer model failure: %v", writerErr)
	}
	close(readerErr)
	for err := range readerErr {
		t.Fatal(err)
	}

	final := r.SnapshotState()
	if err := checkObservation(final); err != nil {
		t.Fatalf("final snapshot: %v", err)
	}
	if !final.AdmissionClosed || len(final.Entries) != 0 || len(final.Pending) != 0 {
		t.Fatalf("final registry state unexpected: %+v", final)
	}
}

// TestRegistryBehaviorCloseAdmissionSnapshotAndMutators verifies closed-admission
// blocking leaves state/epoch untouched while cleanup and token mutators remain
// usable, and snapshot slices stay isolated from caller mutation.
func TestRegistryBehaviorCloseAdmissionSnapshotAndMutators(t *testing.T) {
	r := mustNew(t, 0)
	tok1, err := r.RegisterOwned(1, 0, 0x11)
	if err != nil {
		t.Fatalf("RegisterOwned(1): %v", err)
	}
	tok2, err := r.RegisterOwned(2, 0, 0x22)
	if err != nil {
		t.Fatalf("RegisterOwned(2): %v", err)
	}
	res, err := r.Reserve()
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	epochBeforeClose := r.Epoch()
	if !r.CloseAdmission() {
		t.Fatal("CloseAdmission did not transition")
	}
	if r.CloseAdmission() {
		t.Fatal("second CloseAdmission unexpectedly transitioned")
	}
	if r.Epoch() != epochBeforeClose+1 {
		t.Fatalf("epoch after CloseAdmission = %d, want %d", r.Epoch(), epochBeforeClose+1)
	}
	closedState := r.SnapshotState()
	if !closedState.AdmissionClosed || len(closedState.Entries) != 2 || len(closedState.Pending) != 1 || closedState.Pending[0] != res {
		t.Fatalf("closed snapshot unexpected: %+v", closedState)
	}
	if closedState.Entries[0].ID != 1 || closedState.Entries[1].ID != 2 {
		t.Fatalf("closed snapshot entries not sorted: %+v", closedState.Entries)
	}

	// Snapshot isolation: caller mutations must not leak back.
	closedState.Entries[0].ID = -1
	closedState.Entries[0].Token = 0
	closedState.Pending[0].Seq = 0
	fresh := r.SnapshotState()
	if fresh.Entries[0].ID != 1 || fresh.Entries[0].Token != tok1 || fresh.Pending[0] != res {
		t.Fatalf("snapshot aliasing detected: %+v", fresh)
	}

	// Blocked admission operations must be side-effect free.
	epochClosed := r.Epoch()
	if _, err := r.Reserve(); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("closed Reserve err = %v", err)
	}
	if _, err := r.RegisterOwned(3, 0, 0x33); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("closed RegisterOwned err = %v", err)
	}
	if _, err := r.RegisterReservedOwned(3, 0, 0x33, res); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("closed RegisterReservedOwned err = %v", err)
	}
	afterBlocked := r.SnapshotState()
	if r.Epoch() != epochClosed || !reflect.DeepEqual(afterBlocked, fresh) {
		t.Fatalf("blocked calls mutated registry: epoch=%d state=%+v", r.Epoch(), afterBlocked)
	}

	// Mutators and cleanup remain available while admission is closed.
	rotated, err := r.RotateToken(1, tok1, 0)
	if err != nil {
		t.Fatalf("closed RotateToken: %v", err)
	}
	if rotated == tok1 || !r.TokenInUse(rotated) || r.TokenInUse(tok1) {
		t.Fatalf("token rotation while closed failed: old=%d new=%d", tok1, rotated)
	}
	if ok, err := r.Remove(2, tok2); err != nil || !ok {
		t.Fatalf("closed Remove(2) = (%v, %v)", ok, err)
	}
	if r.TokenInUse(tok2) {
		t.Fatal("closed Remove did not release token")
	}
	if n, err := r.RebuildTokens(); err != nil || n != 1 {
		t.Fatalf("closed RebuildTokens = (%d, %v), want (1, nil)", n, err)
	}
	if !r.ReleaseReservation(res) {
		t.Fatal("closed ReleaseReservation failed")
	}
	if r.AdmissionClosed() != true || r.Len() != 1 || r.Pending() != 0 {
		t.Fatalf("state after closed mutations: closed=%v len=%d pending=%d", r.AdmissionClosed(), r.Len(), r.Pending())
	}

	// Reopen restores admission and registration.
	epochBeforeReopen := r.Epoch()
	if !r.Reopen() {
		t.Fatal("Reopen did not transition")
	}
	if r.Reopen() {
		t.Fatal("second Reopen unexpectedly transitioned")
	}
	if r.Epoch() != epochBeforeReopen+1 {
		t.Fatalf("epoch after Reopen = %d, want %d", r.Epoch(), epochBeforeReopen+1)
	}
	if _, err := r.RegisterOwned(4, 0, 0x44); err != nil {
		t.Fatalf("Register after Reopen: %v", err)
	}
	final := r.SnapshotState()
	if final.AdmissionClosed || len(final.Entries) != 2 || r.Pending() != 0 {
		t.Fatalf("final state after reopen unexpected: %+v", final)
	}
}
