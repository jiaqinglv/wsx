package registry

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenIndexDuplicateAndExplicitConflict(t *testing.T) {
	r := mustNew(t, 0)
	tok, err := r.Register(1, 100)
	if err != nil || tok != 100 {
		t.Fatalf("Register = (%d, %v)", tok, err)
	}
	if _, err := r.Register(2, 100); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("duplicate explicit token = %v, want ErrTokenExhausted", err)
	}
	if r.Len() != 1 || !r.TokenInUse(100) {
		t.Fatalf("failed register mutated state: len=%d", r.Len())
	}
	if _, ok := r.Lookup(2); ok {
		t.Fatal("failed register inserted entry")
	}

	res, err := r.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.RegisterReserved(3, 100, res); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("reserved duplicate token = %v, want ErrTokenExhausted", err)
	}
	// Failed RegisterReserved must keep the reservation and not consume it.
	if r.Pending() != 1 || r.Len() != 1 {
		t.Fatalf("failed reserved register mutated state: pending=%d len=%d", r.Pending(), r.Len())
	}

	// Explicit token occupying the next auto-token slot collides with auto allocation.
	r2 := mustNew(t, 0)
	explicit := uint64(1) | TokenNamespaceBit
	if tok, err := r2.Register(10, explicit); err != nil || tok != explicit {
		t.Fatalf("Register explicit namespace token = (%d, %v)", tok, err)
	}
	if _, err := r2.Register(11, 0); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("auto token conflict = %v, want ErrTokenExhausted", err)
	}
	if _, ok := r2.Lookup(11); ok {
		t.Fatal("failed auto register inserted entry")
	}
	if _, err := r2.Remove(10, explicit); err != nil {
		t.Fatal(err)
	}
	if r2.TokenInUse(explicit) {
		t.Fatal("explicit token still in use after Remove")
	}
	auto, err := r2.Register(11, 0)
	if err != nil {
		t.Fatal(err)
	}
	if auto != (uint64(2) | TokenNamespaceBit) {
		t.Fatalf("auto token after conflict = %#x, want %#x", auto, uint64(2)|TokenNamespaceBit)
	}
}

func TestTokenIndexRotateRemoveAndCompareDelete(t *testing.T) {
	r := mustNew(t, 0)
	tok1, err := r.RegisterOwned(1, 0, 7)
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := r.RegisterOwned(2, 50, 8)
	if err != nil {
		t.Fatal(err)
	}

	// Collision and mismatch must leave both old tokens indexed.
	if _, err := r.RotateToken(1, tok1, tok2); !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("rotate collision = %v", err)
	}
	if _, err := r.RotateToken(1, tok2, 0); !errors.Is(err, ErrTokenMismatch) {
		t.Fatalf("rotate mismatch = %v", err)
	}
	if !r.TokenInUse(tok1) || !r.TokenInUse(50) {
		t.Fatal("failed rotate corrupted token index")
	}

	// Same-token rotate is a no-op and keeps occupancy.
	if got, err := r.RotateToken(1, tok1, tok1); err != nil || got != tok1 {
		t.Fatalf("rotate same = (%d, %v)", got, err)
	}
	if !r.TokenInUse(tok1) {
		t.Fatal("same-token rotate released token")
	}

	// Auto rotate releases old token and occupies new token.
	rotated, err := r.RotateToken(1, tok1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rotated == tok1 {
		t.Fatal("rotate returned old token")
	}
	if r.TokenInUse(tok1) {
		t.Fatal("old token still in use after RotateToken")
	}
	if !r.TokenInUse(rotated) {
		t.Fatal("new token not in use after RotateToken")
	}

	// Explicit rotate releases previous explicit token.
	const newExplicit = uint64(777)
	if got, err := r.RotateToken(2, 50, newExplicit); err != nil || got != newExplicit {
		t.Fatalf("explicit rotate = (%d, %v)", got, err)
	}
	if r.TokenInUse(50) || !r.TokenInUse(newExplicit) {
		t.Fatal("explicit rotate did not move token index")
	}

	// Remove releases token and rejects stale expected token.
	if _, err := r.Remove(1, tok1); !errors.Is(err, ErrTokenMismatch) {
		t.Fatalf("Remove stale token = %v", err)
	}
	if !r.TokenInUse(rotated) {
		t.Fatal("failed Remove released token")
	}
	if ok, err := r.Remove(1, rotated); err != nil || !ok {
		t.Fatalf("Remove = (%v, %v)", ok, err)
	}
	if r.TokenInUse(rotated) {
		t.Fatal("token still in use after Remove")
	}

	// CompareAndDelete releases token; failed owner check must not.
	if _, err := r.CompareAndDelete(2, 99); !errors.Is(err, ErrOwnerMismatch) {
		t.Fatalf("CompareAndDelete mismatch = %v", err)
	}
	if !r.TokenInUse(newExplicit) {
		t.Fatal("failed CompareAndDelete released token")
	}
	if ok, err := r.CompareAndDelete(2, 8); err != nil || !ok {
		t.Fatalf("CompareAndDelete = (%v, %v)", ok, err)
	}
	if r.TokenInUse(newExplicit) {
		t.Fatal("token still in use after CompareAndDelete")
	}
	if r.Len() != 0 || len(r.tokens) != 0 || r.TokenInUse(0) {
		t.Fatalf("registry not empty: len=%d index=%d", r.Len(), len(r.tokens))
	}
}

func TestTokenIndexRebuildResetAndZeroValue(t *testing.T) {
	r := mustNew(t, 0)
	oldTokens := make([]uint64, 0, 3)
	for _, id := range []int64{1, 2, 3} {
		tok, err := r.Register(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		oldTokens = append(oldTokens, tok)
	}
	if got, err := r.RotateToken(2, oldTokens[1], 900); err != nil || got != 900 {
		t.Fatalf("rotate explicit = (%d, %v)", got, err)
	}
	oldTokens[1] = 900

	// Exhausted sequence path: first attempt fails without touching index,
	// reset fallback reallocates all tokens and releases the old explicit token.
	r.nextToken = TokenNamespaceBit - 1
	before := r.Snapshot()
	if n, err := r.RebuildTokens(); n != 0 || !errors.Is(err, ErrTokenExhausted) {
		t.Fatalf("RebuildTokens exhausted = (%d, %v)", n, err)
	}
	for _, tok := range oldTokens {
		if !r.TokenInUse(tok) {
			t.Fatalf("failed rebuild released token %#x", tok)
		}
	}
	gotSnapshot := r.Snapshot()
	for i := range before {
		if before[i].ID != gotSnapshot[i].ID || before[i].Token != gotSnapshot[i].Token || before[i].Owner != gotSnapshot[i].Owner {
			t.Fatalf("failed rebuild mutated entry: before=%+v after=%+v", before[i], gotSnapshot[i])
		}
	}

	n, err := r.RebuildTokensOrReset()
	if err != nil || n != 3 {
		t.Fatalf("RebuildTokensOrReset = (%d, %v)", n, err)
	}
	newTokens := make(map[uint64]bool, 3)
	for _, e := range r.Snapshot() {
		if newTokens[e.Token] {
			t.Fatalf("duplicate token after rebuild: %#x", e.Token)
		}
		newTokens[e.Token] = true
		if !r.TokenInUse(e.Token) {
			t.Fatalf("rebuilt token %#x not in use", e.Token)
		}
		if r.tokens[e.Token] != e.ID {
			t.Fatalf("index mismatch: token %#x maps to %d, want %d", e.Token, r.tokens[e.Token], e.ID)
		}
	}
	for _, tok := range oldTokens {
		if r.TokenInUse(tok) && !newTokens[tok] {
			t.Fatalf("stale old token %#x still in use", tok)
		}
	}
	if len(r.tokens) != len(newTokens) {
		t.Fatalf("index size = %d, want %d", len(r.tokens), len(newTokens))
	}

	// Zero-value Registry with nil maps must not panic and must build index lazily.
	var zero Registry
	if zero.TokenInUse(1) || zero.Len() != 0 || zero.Pending() != 0 {
		t.Fatal("zero Registry query returned unexpected state")
	}
	tok, err := zero.Register(1, 42)
	if err != nil || tok != 42 || !zero.TokenInUse(42) {
		t.Fatalf("zero Registry Register = (%d, %v)", tok, err)
	}
	if _, err := zero.Remove(1, 42); err != nil {
		t.Fatal(err)
	}
	if zero.TokenInUse(42) {
		t.Fatal("zero Registry Remove left stale index")
	}

	// Hand-constructed entries map without token index: read/write must self-heal.
	manual := &Registry{entries: map[int64]Entry{1: {ID: 1, Token: 123}}}
	if !manual.TokenInUse(123) || manual.TokenInUse(124) {
		t.Fatal("manual Registry TokenInUse did not rebuild index")
	}
	if _, err := manual.Remove(1, 123); err != nil {
		t.Fatal(err)
	}
	if manual.TokenInUse(123) || len(manual.tokens) != 0 {
		t.Fatal("manual Registry Remove left stale index")
	}
}

func TestTokenIndexConcurrentRace(t *testing.T) {
	r := mustNew(t, 0)
	const workers = 16
	const iterations = 120
	var wg sync.WaitGroup
	var failures atomic.Int64

	// Concurrent duplicate explicit token: exactly one winner.
	var winners atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			if _, err := r.Register(int64(1000000+w), 12345); err == nil {
				winners.Add(1)
			} else if !errors.Is(err, ErrTokenExhausted) {
				failures.Add(1)
			}
		}(w)
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("duplicate token winners = %d, want 1", winners.Load())
	}
	if r.Snapshot()[0].ID < 1000000 || !r.TokenInUse(12345) {
		t.Fatal("winner state inconsistent")
	}
	if ok, err := r.Remove(r.Snapshot()[0].ID, 12345); err != nil || !ok {
		t.Fatalf("cleanup duplicate winner = (%v, %v)", ok, err)
	}
	if r.TokenInUse(12345) {
		t.Fatal("explicit token leaked after cleanup")
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				id := int64(w*iterations + i + 1)
				owner := uint64(id)<<1 + 1
				tok, err := r.RegisterOwned(id, 0, owner)
				if err != nil {
					failures.Add(1)
					continue
				}
				rotated, err := r.RotateToken(id, tok, 0)
				if err != nil {
					failures.Add(1)
					continue
				}
				if r.TokenInUse(tok) {
					failures.Add(1)
				}
				if !r.TokenInUse(rotated) {
					failures.Add(1)
				}
				if ok, err := r.CompareAndDelete(id, owner); err != nil || !ok {
					failures.Add(1)
					continue
				}
				if r.TokenInUse(rotated) {
					failures.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent failures = %d", failures.Load())
	}
	if r.Len() != 0 || len(r.tokens) != 0 {
		t.Fatalf("leaked state: len=%d index=%d", r.Len(), len(r.tokens))
	}
}

// naiveRegistry 是测试用线性扫描模型，只有在需要查询时遍历 entries，
// 用于与生产实现的 O(1) token 索引逐项对比。
type naiveRegistry struct {
	entries      map[int64]Entry
	reservations map[uint64]struct{}
	nextToken    uint64
	nextResSeq   uint64
	epoch        uint64
	closed       bool
	maxCapacity  int
}

func newNaiveRegistry(maxCapacity int) *naiveRegistry {
	return &naiveRegistry{
		entries:      make(map[int64]Entry),
		reservations: make(map[uint64]struct{}),
		maxCapacity:  maxCapacity,
	}
}

func (m *naiveRegistry) tokenInUseLocked(token uint64) bool {
	for _, e := range m.entries {
		if e.Token == token {
			return true
		}
	}
	return false
}

func (m *naiveRegistry) nextAutoTokenLocked() (uint64, bool) {
	if m.nextToken >= TokenNamespaceBit-1 {
		return 0, false
	}
	m.nextToken++
	return m.nextToken | TokenNamespaceBit, true
}

func (m *naiveRegistry) reserve() (Reservation, error) {
	if m.closed {
		return Reservation{}, ErrAdmissionClosed
	}
	if m.nextResSeq >= uint64(MaxReservations)-1 {
		return Reservation{}, ErrNoQuota
	}
	if m.maxCapacity > 0 && len(m.entries)+len(m.reservations) >= m.maxCapacity {
		return Reservation{}, ErrNoQuota
	}
	m.nextResSeq++
	m.reservations[m.nextResSeq] = struct{}{}
	m.epoch++
	return Reservation{Seq: m.nextResSeq}, nil
}

func (m *naiveRegistry) releaseReservation(res Reservation) bool {
	if _, ok := m.reservations[res.Seq]; !ok {
		return false
	}
	delete(m.reservations, res.Seq)
	m.epoch++
	return true
}

func (m *naiveRegistry) register(id int64, token, owner uint64) (uint64, error) {
	if !validID(id) {
		return 0, ErrInvalidID
	}
	if m.closed {
		return 0, ErrAdmissionClosed
	}
	if _, exists := m.entries[id]; exists {
		return 0, ErrDuplicateID
	}
	if m.maxCapacity > 0 && len(m.entries)+len(m.reservations) >= m.maxCapacity {
		return 0, ErrCapacityExceeded
	}
	resolved := token
	if resolved == 0 {
		auto, ok := m.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	if m.tokenInUseLocked(resolved) {
		return 0, ErrTokenExhausted
	}
	m.entries[id] = Entry{ID: id, Token: resolved, Owner: owner}
	m.epoch++
	return resolved, nil
}

func (m *naiveRegistry) registerReserved(id int64, token, owner uint64, res Reservation) (uint64, error) {
	if !validID(id) {
		return 0, ErrInvalidID
	}
	if m.closed {
		return 0, ErrAdmissionClosed
	}
	if _, ok := m.reservations[res.Seq]; !ok {
		return 0, ErrReservationNotFound
	}
	if m.maxCapacity > 0 && len(m.entries)+len(m.reservations)-1 >= m.maxCapacity {
		return 0, ErrCapacityExceeded
	}
	if _, exists := m.entries[id]; exists {
		return 0, ErrDuplicateID
	}
	resolved := token
	if resolved == 0 {
		auto, ok := m.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	if m.tokenInUseLocked(resolved) {
		return 0, ErrTokenExhausted
	}
	delete(m.reservations, res.Seq)
	m.entries[id] = Entry{ID: id, Token: resolved, Owner: owner}
	m.epoch++
	return resolved, nil
}

func (m *naiveRegistry) remove(id int64, expectedToken uint64) (bool, error) {
	if !validID(id) {
		return false, ErrInvalidID
	}
	e, ok := m.entries[id]
	if !ok {
		return false, ErrEntryNotFound
	}
	if e.Token != expectedToken {
		return false, ErrTokenMismatch
	}
	delete(m.entries, id)
	m.epoch++
	return true, nil
}

func (m *naiveRegistry) compareAndDelete(id int64, expectedOwner uint64) (bool, error) {
	if !validID(id) {
		return false, ErrInvalidID
	}
	e, ok := m.entries[id]
	if !ok {
		return false, ErrEntryNotFound
	}
	if e.Owner != expectedOwner {
		return false, ErrOwnerMismatch
	}
	delete(m.entries, id)
	m.epoch++
	return true, nil
}

func (m *naiveRegistry) rotateToken(id int64, expectedToken, newToken uint64) (uint64, error) {
	if !validID(id) {
		return 0, ErrInvalidID
	}
	e, ok := m.entries[id]
	if !ok {
		return 0, ErrEntryNotFound
	}
	if e.Token != expectedToken {
		return 0, ErrTokenMismatch
	}
	resolved := newToken
	if resolved == 0 {
		auto, ok := m.nextAutoTokenLocked()
		if !ok {
			return 0, ErrTokenExhausted
		}
		resolved = auto
	}
	for otherID, other := range m.entries {
		if otherID != id && other.Token == resolved {
			return 0, ErrTokenExhausted
		}
	}
	if resolved == e.Token {
		return resolved, nil
	}
	e.Token = resolved
	m.entries[id] = e
	m.epoch++
	return resolved, nil
}

func (m *naiveRegistry) rebuildTokens(reset bool) (int, error) {
	if len(m.entries) == 0 {
		if reset && m.nextToken != 0 {
			m.nextToken = 0
			m.epoch++
		}
		return 0, nil
	}
	ids := make([]int64, 0, len(m.entries))
	for id := range m.entries {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	next := m.nextToken
	if reset {
		next = 0
	}
	tokens := make([]uint64, len(ids))
	for i := range ids {
		if next >= TokenNamespaceBit-1 {
			return 0, ErrTokenExhausted
		}
		next++
		tokens[i] = next | TokenNamespaceBit
	}
	for i, id := range ids {
		e := m.entries[id]
		e.Token = tokens[i]
		m.entries[id] = e
	}
	m.nextToken = next
	m.epoch++
	return len(ids), nil
}

func (m *naiveRegistry) setMax(maxCapacity int) error {
	if err := validateCapacity(maxCapacity); err != nil {
		return err
	}
	if m.maxCapacity != maxCapacity {
		m.maxCapacity = maxCapacity
		m.epoch++
	}
	return nil
}

func verifyAgainstNaive(t *testing.T, r *Registry, m *naiveRegistry, candidates map[uint64]bool) {
	t.Helper()
	if r.Len() != len(m.entries) {
		t.Fatalf("Len = %d, naive = %d", r.Len(), len(m.entries))
	}
	if r.Pending() != len(m.reservations) {
		t.Fatalf("Pending = %d, naive = %d", r.Pending(), len(m.reservations))
	}
	if r.Epoch() != m.epoch {
		t.Fatalf("Epoch = %d, naive = %d", r.Epoch(), m.epoch)
	}
	got := r.Snapshot()
	if len(got) != len(m.entries) {
		t.Fatalf("Snapshot len = %d, naive = %d", len(got), len(m.entries))
	}
	for _, e := range got {
		want, ok := m.entries[e.ID]
		if !ok || want.Token != e.Token || want.Owner != e.Owner {
			t.Fatalf("Snapshot entry = %+v, naive = %+v (ok=%v)", e, want, ok)
		}
		if r.tokens[e.Token] != e.ID {
			t.Fatalf("index[%#x] = %d, want %d", e.Token, r.tokens[e.Token], e.ID)
		}
	}
	if len(r.tokens) != len(m.entries) {
		t.Fatalf("token index size = %d, entries = %d", len(r.tokens), len(m.entries))
	}
	naiveSet := make(map[uint64]bool, len(m.entries))
	for _, e := range m.entries {
		naiveSet[e.Token] = true
	}
	for tok := range candidates {
		if inUse := r.TokenInUse(tok); inUse != naiveSet[tok] {
			t.Fatalf("TokenInUse(%#x) = %v, naive linear scan = %v", tok, inUse, naiveSet[tok])
		}
	}
	if r.TokenInUse(0) {
		t.Fatal("TokenInUse(0) = true")
	}
}

func TestTokenIndexRandomizedAgainstNaive(t *testing.T) {
	rng := rand.New(rand.NewSource(20261227))
	r, err := New(0)
	if err != nil {
		t.Fatal(err)
	}
	m := newNaiveRegistry(0)
	candidates := map[uint64]bool{}
	for i := uint64(1); i <= 64; i++ {
		candidates[i] = true
		candidates[i|TokenNamespaceBit] = true
	}
	var pending []Reservation
	const idSpace = 120
	const ops = 3000

	pickID := func() int64 { return int64(rng.Intn(idSpace) + 1) }
	pickToken := func() uint64 {
		switch rng.Intn(6) {
		case 0:
			return 0
		case 1, 2:
			return uint64(rng.Intn(64) + 1)
		default:
			return uint64(rng.Intn(64)+1) | TokenNamespaceBit
		}
	}
	randomEntry := func() (int64, Entry, bool) {
		if len(m.entries) == 0 {
			return 0, Entry{}, false
		}
		ids := make([]int64, 0, len(m.entries))
		for id := range m.entries {
			ids = append(ids, id)
		}
		id := ids[rng.Intn(len(ids))]
		return id, m.entries[id], true
	}

	for step := 0; step < ops; step++ {
		switch rng.Intn(12) {
		case 0, 1:
			id := pickID()
			token := pickToken()
			owner := uint64(rng.Intn(8))
			gotTok, gotErr := r.RegisterOwned(id, token, owner)
			wantTok, wantErr := m.register(id, token, owner)
			if gotTok != wantTok || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d RegisterOwned(%d,%#x): got (%#x,%v) want (%#x,%v)", step, id, token, gotTok, gotErr, wantTok, wantErr)
			}
			candidates[gotTok] = true
		case 2:
			gotRes, gotErr := r.Reserve()
			wantRes, wantErr := m.reserve()
			if gotRes != wantRes || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d Reserve: got (%+v,%v) want (%+v,%v)", step, gotRes, gotErr, wantRes, wantErr)
			}
			if gotErr == nil {
				pending = append(pending, gotRes)
			}
		case 3:
			if len(pending) > 0 {
				idx := rng.Intn(len(pending))
				res := pending[idx]
				id := pickID()
				token := pickToken()
				owner := uint64(rng.Intn(8))
				gotTok, gotErr := r.RegisterReservedOwned(id, token, owner, res)
				wantTok, wantErr := m.registerReserved(id, token, owner, res)
				if gotTok != wantTok || !errors.Is(gotErr, wantErr) {
					t.Fatalf("step %d RegisterReserved:%d: got (%#x,%v) want (%#x,%v)", step, id, gotTok, gotErr, wantTok, wantErr)
				}
				candidates[gotTok] = true
				if gotErr == nil {
					pending = append(pending[:idx], pending[idx+1:]...)
				}
			}
		case 4:
			if len(pending) > 0 {
				idx := rng.Intn(len(pending))
				res := pending[idx]
				got := r.ReleaseReservation(res)
				want := m.releaseReservation(res)
				if got != want {
					t.Fatalf("step %d ReleaseReservation(%+v) = %v, want %v", step, res, got, want)
				}
				if got {
					pending = append(pending[:idx], pending[idx+1:]...)
				}
			}
		case 5:
			id := pickID()
			expected := pickToken()
			if rng.Intn(2) == 0 {
				if eid, e, ok := randomEntry(); ok {
					id, expected = eid, e.Token
				}
			}
			got, gotErr := r.Remove(id, expected)
			want, wantErr := m.remove(id, expected)
			if got != want || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d Remove(%d,%#x): got (%v,%v) want (%v,%v)", step, id, expected, got, gotErr, want, wantErr)
			}
		case 6:
			id := pickID()
			expectedOwner := uint64(rng.Intn(8))
			if rng.Intn(3) == 0 {
				if eid, e, ok := randomEntry(); ok {
					id, expectedOwner = eid, e.Owner
				}
			}
			got, gotErr := r.CompareAndDelete(id, expectedOwner)
			want, wantErr := m.compareAndDelete(id, expectedOwner)
			if got != want || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d CompareAndDelete(%d,%d): got (%v,%v) want (%v,%v)", step, id, expectedOwner, got, gotErr, want, wantErr)
			}
		case 7, 8:
			id := pickID()
			expected := pickToken()
			if rng.Intn(2) == 0 {
				if eid, e, ok := randomEntry(); ok {
					id, expected = eid, e.Token
				}
			}
			newToken := pickToken()
			gotTok, gotErr := r.RotateToken(id, expected, newToken)
			wantTok, wantErr := m.rotateToken(id, expected, newToken)
			if gotTok != wantTok || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d RotateToken(%d,%#x,%#x): got (%#x,%v) want (%#x,%v)", step, id, expected, newToken, gotTok, gotErr, wantTok, wantErr)
			}
			candidates[gotTok] = true
		case 9:
			gotN, gotErr := r.RebuildTokensOrReset()
			wantN, wantErr := m.rebuildTokensOrReset()
			if gotN != wantN || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d RebuildTokensOrReset: got (%d,%v) want (%d,%v)", step, gotN, gotErr, wantN, wantErr)
			}
		case 10:
			if rng.Intn(3) == 0 {
				near := uint64(TokenNamespaceBit - uint64(rng.Intn(4)+1))
				r.nextToken = near
				m.nextToken = near
			}
			gotN, gotErr := r.RebuildTokens()
			wantN, wantErr := m.rebuildTokens(false)
			if gotN != wantN || !errors.Is(gotErr, wantErr) {
				t.Fatalf("step %d RebuildTokens: got (%d,%v) want (%d,%v)", step, gotN, gotErr, wantN, wantErr)
			}
		case 11:
			if rng.Intn(2) == 0 {
				got := r.CloseAdmission()
				want := !m.closed
				if got != want {
					t.Fatalf("step %d CloseAdmission = %v, want %v", step, got, want)
				}
				if got {
					m.closed = true
					m.epoch++
				}
			} else if rng.Intn(2) == 0 {
				got := r.Reopen()
				want := m.closed
				if got != want {
					t.Fatalf("step %d Reopen = %v, want %v", step, got, want)
				}
				if got {
					m.closed = false
					m.epoch++
				}
			} else {
				capLimit := rng.Intn(40)
				if gotErr, wantErr := r.SetMax(capLimit), m.setMax(capLimit); !errors.Is(gotErr, wantErr) {
					t.Fatalf("step %d SetMax = %v, want %v", step, gotErr, wantErr)
				}
			}
		}
		for _, e := range m.entries {
			candidates[e.Token] = true
		}
		verifyAgainstNaive(t, r, m, candidates)
	}
}

func (m *naiveRegistry) rebuildTokensOrReset() (int, error) {
	n, err := m.rebuildTokens(false)
	if err == nil {
		return n, nil
	}
	return m.rebuildTokens(true)
}

func BenchmarkRegistryRegisterReserved(b *testing.B) {
	for _, size := range []int{10000, 50000} {
		b.Run(fmt.Sprintf("n=%d", size), func(b *testing.B) {
			b.ReportAllocs()
			var total int64
			start := time.Now()
			for i := 0; i < b.N; i++ {
				r, err := New(0)
				if err != nil {
					b.Fatal(err)
				}
				for j := 1; j <= size; j++ {
					res, err := r.Reserve()
					if err != nil {
						b.Fatal(err)
					}
					if _, err := r.RegisterReserved(int64(j), 0, res); err != nil {
						b.Fatal(err)
					}
				}
				total += int64(size)
			}
			elapsed := time.Since(start)
			b.ReportMetric(float64(total)/elapsed.Seconds(), "regs/s")
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(total), "ns/reg")
		})
	}
}
