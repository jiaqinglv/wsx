package registry

import (
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func mustNew(t *testing.T, maxEntries int) *Registry {
	t.Helper()
	r, err := New(maxEntries)
	if err != nil {
		t.Fatalf("New(%d) error = %v", maxEntries, err)
	}
	return r
}

func TestNewValidation(t *testing.T) {
	for _, c := range []int{-1, MaxReservations + 1} {
		r, err := New(c)
		if !errors.Is(err, ErrInvalidCapacity) || r != nil {
			t.Fatalf("New(%d) = (%v, %v), want (nil, ErrInvalidCapacity)", c, r, err)
		}
	}
	for _, c := range []int{0, 1, 100} {
		r := mustNew(t, c)
		if r.Capacity() != c || r.Len() != 0 || r.Pending() != 0 || r.Epoch() != 0 {
			t.Fatalf("New(%d) initial state mismatch", c)
		}
	}
	if DefaultMaxCapacity != 0 {
		t.Fatal("DefaultMaxCapacity must be 0 (unlimited)")
	}
}

func TestNilRegistrySafety(t *testing.T) {
	var r *Registry
	if res, err := r.Reserve(); !errors.Is(err, ErrNoQuota) || res != (Reservation{}) {
		t.Fatalf("nil Reserve = (%v, %v)", res, err)
	}
	if r.ReleaseReservation(Reservation{Seq: 1}) {
		t.Fatal("nil ReleaseReservation = true")
	}
	if tok, err := r.Register(1, 0); !errors.Is(err, ErrInvalidID) || tok != 0 {
		t.Fatalf("nil Register = (%d, %v)", tok, err)
	}
	if tok, err := r.RegisterReserved(1, 0, Reservation{Seq: 1}); !errors.Is(err, ErrInvalidID) || tok != 0 {
		t.Fatalf("nil RegisterReserved = (%d, %v)", tok, err)
	}
	if ok, err := r.Remove(1, 1); !errors.Is(err, ErrInvalidID) || ok {
		t.Fatalf("nil Remove = (%v, %v)", ok, err)
	}
	if e, ok := r.Lookup(1); ok || e != (Entry{}) {
		t.Fatalf("nil Lookup = (%v, %v)", e, ok)
	}
	if r.Len() != 0 || r.Pending() != 0 || r.Capacity() != 0 || r.Epoch() != 0 {
		t.Fatal("nil query methods returned non-zero")
	}
	if err := r.SetMax(-1); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("nil SetMax(-1) = %v", err)
	}
	if err := r.SetMax(5); err != nil {
		t.Fatalf("nil SetMax(5) = %v", err)
	}
	if s := r.Snapshot(); s == nil || len(s) != 0 {
		t.Fatalf("nil Snapshot = %#v", s)
	}
}

func TestReserveReleaseAccounting(t *testing.T) {
	r := mustNew(t, 2)

	res1, err := r.Reserve()
	if err != nil {
		t.Fatalf("Reserve 1: %v", err)
	}
	if res1.Seq != 1 || r.Pending() != 1 || r.Epoch() != 1 {
		t.Fatalf("after reserve1: seq=%d pending=%d epoch=%d", res1.Seq, r.Pending(), r.Epoch())
	}
	res2, err := r.Reserve()
	if err != nil {
		t.Fatalf("Reserve 2: %v", err)
	}
	if res2.Seq != 2 || r.Pending() != 2 {
		t.Fatalf("after reserve2: seq=%d pending=%d", res2.Seq, r.Pending())
	}
	if _, err := r.Reserve(); !errors.Is(err, ErrNoQuota) {
		t.Fatalf("Reserve 3 = %v, want ErrNoQuota", err)
	}
	if !r.ReleaseReservation(res1) {
		t.Fatal("ReleaseReservation(res1) = false")
	}
	if r.ReleaseReservation(res1) {
		t.Fatal("double ReleaseReservation(res1) = true")
	}
	if r.Pending() != 1 {
		t.Fatalf("pending after release = %d, want 1", r.Pending())
	}
	if !r.ReleaseReservation(res2) {
		t.Fatal("ReleaseReservation(res2) = false")
	}
	// Zero / unknown reservation.
	if r.ReleaseReservation(Reservation{}) || r.ReleaseReservation(Reservation{Seq: 99}) {
		t.Fatal("unknown reservation released")
	}
	if r.Pending() != 0 {
		t.Fatalf("pending = %d, want 0", r.Pending())
	}

	// Reservation quota is shared with registered entries.
	if _, err := r.Register(1, 0); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := r.Register(2, 0); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := r.Reserve(); !errors.Is(err, ErrNoQuota) {
		t.Fatalf("Reserve at full capacity = %v, want ErrNoQuota", err)
	}
}

func TestReserveCapacityWithEntries(t *testing.T) {
	r := mustNew(t, 2)
	if _, err := r.Register(1, 0); err != nil {
		t.Fatal(err)
	}
	res, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reserve(); !errors.Is(err, ErrNoQuota) {
		t.Fatalf("Reserve over entry+pending = %v", err)
	}
	if r.Pending() != 1 {
		t.Fatalf("pending = %d", r.Pending())
	}
	if !r.ReleaseReservation(res) {
		t.Fatal("release failed")
	}
}

func TestReserveOverflowGuard(t *testing.T) {
	r := mustNew(t, 0)
	r.nextResSeq = uint64(MaxReservations) - 1
	if _, err := r.Reserve(); !errors.Is(err, ErrNoQuota) {
		t.Fatalf("Reserve overflow = %v, want ErrNoQuota", err)
	}
}

func TestRegisterValidationAndTokens(t *testing.T) {
	r := mustNew(t, 0)

	for _, id := range []int64{0, -1, -MaxID} {
		if tok, err := r.Register(id, 0); !errors.Is(err, ErrInvalidID) || tok != 0 {
			t.Fatalf("Register(%d) = (%d, %v), want ErrInvalidID", id, tok, err)
		}
	}

	tok1, err := r.Register(1, 0)
	if err != nil || tok1 != TokenNamespaceBit|1 {
		t.Fatalf("Register auto = (%#x, %v)", tok1, err)
	}
	tok2, err := r.Register(2, 0)
	if err != nil || tok2 != TokenNamespaceBit|2 || tok2 <= tok1 {
		t.Fatalf("Register auto2 = (%#x, %v)", tok2, err)
	}

	// Duplicate ID.
	if tok, err := r.Register(1, 0); !errors.Is(err, ErrDuplicateID) || tok != 0 {
		t.Fatalf("duplicate ID = (%d, %v)", tok, err)
	}

	// Explicit low token.
	low := uint64(42)
	tok3, err := r.Register(3, low)
	if err != nil || tok3 != low {
		t.Fatalf("Register explicit = (%#x, %v)", tok3, err)
	}
	// Explicit token collision.
	if _, err := r.Register(4, low); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("duplicate token = %v, want ErrTokenExhausted", err)
	}
	// Explicit high-bit token.
	high := TokenNamespaceBit | 99
	if tok, err := r.Register(4, high); err != nil || tok != high {
		t.Fatalf("Register high token = (%#x, %v)", tok, err)
	}
	if _, err := r.Register(5, high); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("duplicate high token = %v", err)
	}

	// Auto token colliding with explicit high-bit token at next sequence.
	r2 := mustNew(t, 0)
	if _, err := r2.Register(1, TokenNamespaceBit|1); err != nil {
		t.Fatal(err)
	}
	if _, err := r2.Register(2, 0); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("auto collision = %v, want ErrTokenExhausted", err)
	}

	// Auto sequence exhausted.
	r3 := mustNew(t, 0)
	r3.nextToken = TokenNamespaceBit - 1
	if _, err := r3.Register(1, 0); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("auto exhausted = %v, want ErrTokenExhausted", err)
	}
	if r3.Epoch() != 0 {
		t.Fatalf("epoch changed on failed register: %d", r3.Epoch())
	}
}

func TestRegisterCapacity(t *testing.T) {
	r := mustNew(t, 1)
	if _, err := r.Register(1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(2, 0); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("over capacity = %v, want ErrCapacityExceeded", err)
	}
	// Duplicate ID is checked before capacity.
	if _, err := r.Register(1, 0); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("duplicate over capacity = %v, want ErrDuplicateID", err)
	}
	// Capacity shrink keeps existing entries but blocks new ones.
	if err := r.SetMax(0); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(2, 0); err != nil {
		t.Fatalf("unlimited register = %v", err)
	}
}

func TestRegisterReserved(t *testing.T) {
	r := mustNew(t, 2)

	// Invalid IDs.
	for _, id := range []int64{0, -5, -MaxID} {
		if _, err := r.RegisterReserved(id, 0, Reservation{Seq: 1}); !errors.Is(err, ErrInvalidID) {
			t.Fatalf("RegisterReserved(%d) = %v, want ErrInvalidID", id, err)
		}
	}

	// Unknown reservation.
	if _, err := r.RegisterReserved(1, 0, Reservation{Seq: 77}); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("unknown reservation = %v", err)
	}
	if _, err := r.RegisterReserved(1, 0, Reservation{}); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("zero reservation = %v", err)
	}

	// Success with auto token consumes reservation.
	res1, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	tok1, err := r.RegisterReserved(1, 0, res1)
	if err != nil || tok1 != TokenNamespaceBit|1 {
		t.Fatalf("RegisterReserved auto = (%#x, %v)", tok1, err)
	}
	if r.Pending() != 0 || r.Len() != 1 {
		t.Fatalf("pending=%d len=%d", r.Pending(), r.Len())
	}
	// Reusing consumed reservation fails.
	if _, err := r.RegisterReserved(2, 0, res1); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("consumed reservation = %v", err)
	}

	// Duplicate ID keeps reservation alive for retry.
	res2, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.RegisterReserved(1, 0, res2); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("duplicate ID = %v", err)
	}
	if r.Pending() != 1 {
		t.Fatalf("reservation lost on failed register: pending=%d", r.Pending())
	}
	// Explicit token collision also keeps reservation.
	if _, err := r.RegisterReserved(2, TokenNamespaceBit|1, res2); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("token collision = %v", err)
	}
	if r.Pending() != 1 {
		t.Fatal("reservation lost on token collision")
	}
	// Retry succeeds with explicit token.
	tok2, err := r.RegisterReserved(2, 99, res2)
	if err != nil || tok2 != 99 {
		t.Fatalf("retry explicit = (%d, %v)", tok2, err)
	}

	// Capacity violation after SetMax shrink keeps reservation.
	r2 := mustNew(t, 0)
	res3, err := r2.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r2.Register(1, 0); err != nil {
		t.Fatal(err)
	}
	if err := r2.SetMax(1); err != nil {
		t.Fatal(err)
	}
	if _, err := r2.RegisterReserved(2, 0, res3); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("capacity exceeded = %v", err)
	}
	if r2.Pending() != 1 {
		t.Fatal("reservation lost on capacity failure")
	}
	if !r2.ReleaseReservation(res3) {
		t.Fatal("release after failed reserved register")
	}

	// Auto token exhausted.
	r3 := mustNew(t, 0)
	res4, err := r3.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	r3.nextToken = TokenNamespaceBit - 1
	if _, err := r3.RegisterReserved(1, 0, res4); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("reserved auto exhausted = %v", err)
	}
	if r3.Pending() != 1 {
		t.Fatal("reservation lost on token exhausted")
	}
	// Auto token colliding with explicit token.
	r4 := mustNew(t, 0)
	if _, err := r4.Register(1, TokenNamespaceBit|1); err != nil {
		t.Fatal(err)
	}
	res5, err := r4.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r4.RegisterReserved(2, 0, res5); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("reserved auto collision = %v", err)
	}
}

func TestRemoveAndABA(t *testing.T) {
	r := mustNew(t, 0)

	if ok, err := r.Remove(0, 0); !errors.Is(err, ErrInvalidID) || ok {
		t.Fatalf("Remove invalid = (%v, %v)", ok, err)
	}
	if ok, err := r.Remove(1, 0); !errors.Is(err, ErrEntryNotFound) || ok {
		t.Fatalf("Remove missing = (%v, %v)", ok, err)
	}
	tok1, err := r.Register(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := r.Remove(1, tok1^1); !errors.Is(err, ErrTokenMismatch) || ok {
		t.Fatalf("Remove mismatch = (%v, %v)", ok, err)
	}
	if r.Len() != 1 {
		t.Fatal("mismatch removed entry")
	}
	if ok, err := r.Remove(1, tok1); err != nil || !ok {
		t.Fatalf("Remove = (%v, %v)", ok, err)
	}
	if r.Len() != 0 {
		t.Fatal("entry still present")
	}
	// ABA: re-register same ID with new token; old token cannot remove it.
	tok2, err := r.Register(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if tok2 == tok1 {
		t.Fatal("token reused after removal")
	}
	if ok, err := r.Remove(1, tok1); !errors.Is(err, ErrTokenMismatch) || ok {
		t.Fatalf("stale remove = (%v, %v)", ok, err)
	}
	if _, ok := r.Lookup(1); !ok {
		t.Fatal("entry lost after stale remove")
	}

	// Invalid ID for lookup.
	if _, ok := r.Lookup(-1); ok {
		t.Fatal("Lookup negative id = true")
	}
	if _, ok := r.Lookup(2); ok {
		t.Fatal("Lookup missing = true")
	}
}

func TestLookupSnapshotEpoch(t *testing.T) {
	r := mustNew(t, 0)
	if s := r.Snapshot(); s == nil || len(s) != 0 {
		t.Fatalf("empty snapshot = %#v", s)
	}
	if _, ok := r.Lookup(1); ok {
		t.Fatal("lookup missing = true")
	}

	ids := []int64{5, 1, 3, 2, 4}
	wantTokens := make(map[int64]uint64)
	for _, id := range ids {
		tok, err := r.Register(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		wantTokens[id] = tok
	}
	snap := r.Snapshot()
	if len(snap) != len(ids) {
		t.Fatalf("snapshot len = %d", len(snap))
	}
	for i := range snap {
		if snap[i].ID != int64(i+1) {
			t.Fatalf("snapshot not sorted: %v", snap)
		}
		if snap[i].Token != wantTokens[snap[i].ID] {
			t.Fatalf("snapshot token mismatch: %+v", snap[i])
		}
		if snap[i].RegisteredAt.IsZero() {
			t.Fatalf("RegisteredAt zero: %+v", snap[i])
		}
	}
	// Snapshot is a copy: mutating it does not affect registry.
	snap[0].Token = 12345
	if e, ok := r.Lookup(1); !ok || e.Token != wantTokens[1] {
		t.Fatal("snapshot mutation leaked into registry")
	}
	// Lookup returns copy.
	e, ok := r.Lookup(1)
	if !ok || e.ID != 1 || e.Token != wantTokens[1] {
		t.Fatalf("Lookup = (%+v, %v)", e, ok)
	}

	ep := r.Epoch()
	if err := r.SetMax(10); err != nil {
		t.Fatal(err)
	}
	if r.Capacity() != 10 || r.Epoch() != ep+1 {
		t.Fatalf("SetMax change: cap=%d epoch=%d", r.Capacity(), r.Epoch())
	}
	ep = r.Epoch()
	if err := r.SetMax(10); err != nil {
		t.Fatal(err)
	}
	if r.Epoch() != ep {
		t.Fatal("SetMax same value bumped epoch")
	}
	if err := r.SetMax(-1); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("SetMax(-1) = %v", err)
	}
	if err := r.SetMax(MaxReservations + 1); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("SetMax(too large) = %v", err)
	}
	if r.Capacity() != 10 {
		t.Fatal("invalid SetMax changed capacity")
	}

	// Deterministic snapshot equality across calls.
	if !reflect.DeepEqual(r.Snapshot(), r.Snapshot()) {
		t.Fatal("snapshots differ")
	}
}

func TestConcurrentReserveRegisterRemoveCapacity(t *testing.T) {
	r := mustNew(t, 8)
	const workers = 16
	const iterations = 200

	var wg sync.WaitGroup
	var failures atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				id := int64(w*iterations + i + 1)

				res, err := r.Reserve()
				if err == nil {
					if _, err := r.RegisterReserved(id, 0, res); err == nil {
						tok, _ := r.Lookup(id)
						if tok.ID != id {
							failures.Add(1)
						}
						if _, err := r.Remove(id, tok.Token); err != nil {
							failures.Add(1)
						}
					} else {
						// Reservation still valid on failure.
						if !r.ReleaseReservation(res) {
							failures.Add(1)
						}
					}
				}

				// Direct register path with unique explicit token.
				explicitID := id + 1_000_000
				tok, err := r.Register(explicitID, uint64(explicitID))
				if err == nil {
					if _, err := r.Remove(explicitID, tok); err != nil {
						failures.Add(1)
					}
				}

				// Capacity changes and observers.
				if i%17 == 0 {
					if err := r.SetMax(4 + (i % 9)); err != nil {
						failures.Add(1)
					}
				}
				if i%13 == 0 {
					_ = r.Snapshot()
					_ = r.Len()
					_ = r.Pending()
					_ = r.Epoch()
				}
			}
		}(w)
	}

	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent failures = %d", failures.Load())
	}
	if r.Len() != 0 || r.Pending() != 0 {
		t.Fatalf("leaked state: len=%d pending=%d", r.Len(), r.Pending())
	}
}

func TestConcurrentQuotaInvariant(t *testing.T) {
	const maxCap = 4
	r := mustNew(t, maxCap)

	const workers = 12
	const iterations = 100
	var wg sync.WaitGroup
	var violated atomic.Bool

	check := func() {
		// Len and Pending are each observed under the registry lock; a
		// combined sum is not atomic across two calls, so bound each.
		if r.Len() > maxCap || r.Pending() > maxCap {
			violated.Store(true)
		}
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if res, err := r.Reserve(); err == nil {
					check()
					id := int64(w*iterations + i + 1)
					if tok, err := r.RegisterReserved(id, 0, res); err == nil {
						check()
						if _, err := r.Remove(id, tok); err != nil {
							violated.Store(true)
						}
					} else if !r.ReleaseReservation(res) {
						violated.Store(true)
					}
				} else {
					id := int64(w*iterations + i + 1)
					if tok, err := r.Register(id, 0); err == nil {
						check()
						if _, err := r.Remove(id, tok); err != nil {
							violated.Store(true)
						}
					}
				}
				check()
			}
		}(w)
	}

	wg.Wait()
	if violated.Load() {
		t.Fatal("quota invariant violated")
	}
	if r.Len() != 0 || r.Pending() != 0 {
		t.Fatalf("leaked state: len=%d pending=%d", r.Len(), r.Pending())
	}
}

func TestOwnerIdentityCompareDelete(t *testing.T) {
	r := mustNew(t, 0)
	if _, err := r.RegisterOwned(0, 0, 7); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("RegisterOwned invalid = %v", err)
	}
	tok, err := r.RegisterOwned(1, 0, 42)
	if err != nil {
		t.Fatalf("RegisterOwned = %v", err)
	}
	e, ok := r.Lookup(1)
	if !ok || e.Owner != 42 || e.Token != tok {
		t.Fatalf("Lookup after RegisterOwned = (%+v, %v)", e, ok)
	}
	if ok, err := r.CompareAndDelete(0, 42); !errors.Is(err, ErrInvalidID) || ok {
		t.Fatalf("CompareAndDelete invalid = (%v, %v)", ok, err)
	}
	if ok, err := r.CompareAndDelete(1, 41); !errors.Is(err, ErrOwnerMismatch) || ok {
		t.Fatalf("CompareAndDelete mismatch = (%v, %v)", ok, err)
	}
	if ok, err := r.CompareRemove(1, 42); err != nil || !ok {
		t.Fatalf("CompareRemove = (%v, %v)", ok, err)
	}
	if _, ok := r.Lookup(1); ok {
		t.Fatal("entry remains after CompareRemove")
	}
	if ok, err := r.CompareRemove(1, 42); !errors.Is(err, ErrEntryNotFound) || ok {
		t.Fatalf("CompareRemove missing = (%v, %v)", ok, err)
	}
	// Reserved registration with owner.
	res, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.RegisterReservedOwned(0, 0, 9, res); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("RegisterReservedOwned invalid = %v", err)
	}
	if _, err := r.RegisterReservedOwned(2, 0, 9, res); err != nil {
		t.Fatalf("RegisterReservedOwned = %v", err)
	}
	if e, ok := r.Lookup(2); !ok || e.Owner != 9 {
		t.Fatalf("owner after reserved = (%+v, %v)", e, ok)
	}
	// Default owner is zero.
	if _, err := r.Register(3, 0); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.CompareAndDelete(3, 0); err != nil || !ok {
		t.Fatalf("CompareAndDelete zero owner = (%v, %v)", ok, err)
	}
}

func TestAdmissionCloseReopen(t *testing.T) {
	r := mustNew(t, 2)
	if r.AdmissionClosed() {
		t.Fatal("new registry closed")
	}
	res, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(1, 0); err != nil {
		t.Fatal(err)
	}
	if !r.CloseAdmission() {
		t.Fatal("CloseAdmission = false")
	}
	if !r.AdmissionClosed() {
		t.Fatal("AdmissionClosed = false after close")
	}
	ep := r.Epoch()
	if r.CloseAdmission() {
		t.Fatal("second CloseAdmission = true")
	}
	if r.Epoch() != ep {
		t.Fatal("idempotent close bumped epoch")
	}
	if _, err := r.Reserve(); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("Reserve closed = %v", err)
	}
	if _, err := r.Register(2, 0); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("Register closed = %v", err)
	}
	if _, err := r.RegisterOwned(2, 0, 1); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("RegisterOwned closed = %v", err)
	}
	if _, err := r.RegisterReserved(2, 0, res); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("RegisterReserved closed = %v", err)
	}
	if r.Pending() != 1 {
		t.Fatal("closed rejected reservation lost")
	}
	// Existing entries can still be inspected/removed while closed.
	if _, ok := r.Lookup(1); !ok {
		t.Fatal("lookup failed while closed")
	}
	if ok, err := r.Remove(1, TokenNamespaceBit|1); err != nil || !ok {
		t.Fatalf("Remove while closed = (%v, %v)", ok, err)
	}
	if !r.Reopen() {
		t.Fatal("Reopen = false")
	}
	if r.Reopen() {
		t.Fatal("second Reopen = true")
	}
	if r.AdmissionClosed() {
		t.Fatal("still closed after reopen")
	}
	if _, err := r.RegisterReserved(2, 0, res); err != nil {
		t.Fatalf("RegisterReserved after reopen = %v", err)
	}
	if _, err := r.Reserve(); err != nil {
		t.Fatalf("Reserve after reopen = %v", err)
	}
	if r.Pending() != 1 || r.Len() != 1 {
		t.Fatalf("pending=%d len=%d", r.Pending(), r.Len())
	}
}

func TestSnapshotStateTokenInUseRotateRebuild(t *testing.T) {
	r := mustNew(t, 0)
	if s := r.SnapshotState(); s.Epoch != 0 || s.AdmissionClosed || len(s.Entries) != 0 || len(s.Pending) != 0 || s.Entries == nil || s.Pending == nil {
		t.Fatalf("empty state = %#v", s)
	}
	if r.TokenInUse(0) || r.TokenInUse(123) {
		t.Fatal("TokenInUse on empty registry = true")
	}
	if _, err := r.RotateToken(0, 0, 0); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("RotateToken invalid = %v", err)
	}
	if tok, err := r.RotateToken(1, 0, 0); !errors.Is(err, ErrEntryNotFound) || tok != 0 {
		t.Fatalf("RotateToken missing = (%d, %v)", tok, err)
	}
	if n, err := r.RebuildTokens(); n != 0 || err != nil {
		t.Fatalf("RebuildTokens empty = (%d, %v)", n, err)
	}

	tok1, err := r.RegisterOwned(1, 0, 11)
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := r.Register(2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(3, 100); err != nil {
		t.Fatal(err)
	}
	res1, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	res2, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if !r.TokenInUse(tok1) || !r.TokenInUse(100) {
		t.Fatal("TokenInUse existing = false")
	}
	// RotateToken mismatch.
	if _, err := r.RotateToken(1, tok2, 0); !errors.Is(err, ErrTokenMismatch) {
		t.Fatalf("RotateToken mismatch = %v", err)
	}
	// Explicit collision with other entry.
	if _, err := r.RotateToken(1, tok1, tok2); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("RotateToken collision = %v", err)
	}
	// Same token is no-op with no epoch bump.
	ep := r.Epoch()
	if tok, err := r.RotateToken(1, tok1, tok1); err != nil || tok != tok1 {
		t.Fatalf("RotateToken same = (%d, %v)", tok, err)
	}
	if r.Epoch() != ep {
		t.Fatal("RotateToken same bumped epoch")
	}
	// Auto rotate works while admission closed.
	if !r.CloseAdmission() {
		t.Fatal("close failed")
	}
	newTok, err := r.RotateToken(1, tok1, 0)
	if err != nil || newTok == tok1 || newTok&TokenNamespaceBit == 0 {
		t.Fatalf("RotateToken auto = (%#x, %v)", newTok, err)
	}
	if e, _ := r.Lookup(1); e.Token != newTok || e.Owner != 11 {
		t.Fatalf("Lookup after rotate = %+v", e)
	}
	// Explicit rotate.
	if tok, err := r.RotateToken(2, tok2, 500); err != nil || tok != 500 {
		t.Fatalf("RotateToken explicit = (%d, %v)", tok, err)
	}
	// Auto exhausted.
	r.nextToken = TokenNamespaceBit - 1
	if _, err := r.RotateToken(1, newTok, 0); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("RotateToken auto exhausted = %v", err)
	}
	// State snapshot captures epoch/admission/entries/pending deterministically.
	state := r.SnapshotState()
	if !state.AdmissionClosed || state.Epoch != r.Epoch() ||
		len(state.Entries) != 3 || len(state.Pending) != 2 ||
		state.Pending[0].Seq != res1.Seq || state.Pending[1].Seq != res2.Seq {
		t.Fatalf("state = %+v", state)
	}
	// State is a copy.
	state.Entries[0].Token = 1
	if e, _ := r.Lookup(1); e.Token != newTok {
		t.Fatal("state mutation leaked")
	}

	// RebuildTokens sequentially reallocates all tokens atomically.
	r2 := mustNew(t, 0)
	old := make(map[int64]uint64)
	for _, id := range []int64{3, 1, 2} {
		tok, err := r2.Register(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		old[id] = tok
	}
	ep = r2.Epoch()
	n, err := r2.RebuildTokens()
	if err != nil || n != 3 || r2.Epoch() != ep+1 {
		t.Fatalf("RebuildTokens = (%d, %v) epoch=%d", n, err, r2.Epoch())
	}
	seen := make(map[uint64]int64)
	for _, e := range r2.Snapshot() {
		if e.Token == old[e.ID] || e.Token&TokenNamespaceBit == 0 {
			t.Fatalf("token not rebuilt: %+v", e)
		}
		if prev, dup := seen[e.Token]; dup {
			t.Fatalf("duplicate token between %d and %d", prev, e.ID)
		}
		seen[e.Token] = e.ID
	}
	// Rebuild failure leaves state untouched when sequence would overflow.
	r3 := mustNew(t, 0)
	for _, id := range []int64{1, 2} {
		if _, err := r3.Register(id, 0); err != nil {
			t.Fatal(err)
		}
	}
	before := r3.Snapshot()
	ep = r3.Epoch()
	r3.nextToken = TokenNamespaceBit - 2
	if n, err := r3.RebuildTokens(); n != 0 || !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("RebuildTokens exhausted = (%d, %v)", n, err)
	}
	if r3.Epoch() != ep || !reflect.DeepEqual(r3.Snapshot(), before) {
		t.Fatal("failed rebuild mutated state")
	}
}

func TestNilRegistryExtendedSafety(t *testing.T) {
	var r *Registry
	if r.CloseAdmission() || r.Reopen() || r.AdmissionClosed() {
		t.Fatal("nil admission methods returned unexpected result")
	}
	if ok, err := r.CompareAndDelete(1, 0); !errors.Is(err, ErrInvalidID) || ok {
		t.Fatalf("nil CompareAndDelete = (%v, %v)", ok, err)
	}
	if ok, err := r.CompareRemove(1, 0); !errors.Is(err, ErrInvalidID) || ok {
		t.Fatalf("nil CompareRemove = (%v, %v)", ok, err)
	}
	if _, err := r.RegisterOwned(1, 0, 1); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("nil RegisterOwned = %v", err)
	}
	if _, err := r.RegisterReservedOwned(1, 0, 1, Reservation{Seq: 1}); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("nil RegisterReservedOwned = %v", err)
	}
	if _, err := r.RotateToken(1, 0, 0); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("nil RotateToken = %v", err)
	}
	if n, err := r.RebuildTokens(); n != 0 || err != nil {
		t.Fatalf("nil RebuildTokens = (%d, %v)", n, err)
	}
	if r.TokenInUse(1) {
		t.Fatal("nil TokenInUse = true")
	}
	if s := r.SnapshotState(); s.Entries == nil || len(s.Entries) != 0 || s.Pending == nil || len(s.Pending) != 0 {
		t.Fatalf("nil SnapshotState = %#v", s)
	}
}

func TestConcurrentAdmissionOwnerRotate(t *testing.T) {
	r := mustNew(t, 0)
	const workers = 12
	const iterations = 100
	var wg sync.WaitGroup
	var failures atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				id := int64(w*iterations + i + 1)
				owner := uint64(id) << 1
				if w%4 == 0 {
					r.CloseAdmission()
					r.Reopen()
				}
				if res, err := r.Reserve(); err == nil {
					if !r.ReleaseReservation(res) {
						failures.Add(1)
					}
				} else if !errors.Is(err, ErrAdmissionClosed) {
					failures.Add(1)
				}
				tok, err := r.RegisterOwned(id, 0, owner)
				if err != nil {
					if !errors.Is(err, ErrAdmissionClosed) {
						failures.Add(1)
					}
					continue
				}
				rotated, err := r.RotateToken(id, tok, 0)
				if err != nil {
					failures.Add(1)
					continue
				}
				if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
					failures.Add(1)
				}
				_ = rotated
				_ = r.SnapshotState()
				_ = r.TokenInUse(tok)
			}
		}(w)
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent failures = %d", failures.Load())
	}
	r.Reopen()
	if r.Len() != 0 || r.Pending() != 0 {
		t.Fatalf("leaked state: len=%d pending=%d", r.Len(), r.Pending())
	}
}

func TestTokenSequenceAndRebuildOrReset(t *testing.T) {
	var nilReg *Registry
	if nilReg.TokenSequence() != 0 {
		t.Fatal("nil TokenSequence != 0")
	}
	if n, err := nilReg.RebuildTokensOrReset(); n != 0 || err != nil {
		t.Fatalf("nil RebuildTokensOrReset = (%d, %v)", n, err)
	}
	r := mustNew(t, 0)
	if r.TokenSequence() != 0 {
		t.Fatal("empty TokenSequence != 0")
	}
	for _, id := range []int64{2, 1} {
		if _, err := r.Register(id, 0); err != nil {
			t.Fatal(err)
		}
	}
	if r.TokenSequence() != 2 {
		t.Fatalf("TokenSequence = %d, want 2", r.TokenSequence())
	}
	// Normal path reallocates from current sequence.
	ep := r.Epoch()
	if n, err := r.RebuildTokensOrReset(); err != nil || n != 2 || r.Epoch() != ep+1 {
		t.Fatalf("RebuildTokensOrReset normal = (%d, %v) epoch=%d", n, err, r.Epoch())
	}
	// Exhausted sequence falls back to reset and succeeds.
	r.nextToken = TokenNamespaceBit - 1
	ep = r.Epoch()
	n, err := r.RebuildTokensOrReset()
	if err != nil || n != 2 || r.Epoch() != ep+1 {
		t.Fatalf("RebuildTokensOrReset exhausted = (%d, %v) epoch=%d", n, err, r.Epoch())
	}
	if r.TokenSequence() != 2 {
		t.Fatalf("reset TokenSequence = %d, want 2", r.TokenSequence())
	}
	seen := map[uint64]bool{}
	for _, e := range r.Snapshot() {
		if e.Token&TokenNamespaceBit == 0 || seen[e.Token] {
			t.Fatalf("invalid reset token: %+v", e)
		}
		seen[e.Token] = true
	}
	// Empty reset path clears stale sequence.
	empty := mustNew(t, 0)
	empty.nextToken = 7
	ep = empty.Epoch()
	if n, err := empty.rebuildTokensLocked(true); err != nil || n != 0 || empty.TokenSequence() != 0 || empty.Epoch() != ep+1 {
		t.Fatalf("empty reset = (%d, %v) seq=%d epoch=%d", n, err, empty.TokenSequence(), empty.Epoch())
	}
}
