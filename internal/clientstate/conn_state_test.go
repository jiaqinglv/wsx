package clientstate

import (
	"sync"
	"testing"
	"time"
)

func TestConnStateNilReceiver(t *testing.T) {
	var s *ConnState
	if s.Status() != ConnClosed {
		t.Fatalf("nil Status = %v, want ConnClosed", s.Status())
	}
	if s.IsClosingOrClosed() {
		t.Fatal("nil IsClosingOrClosed should be false")
	}
	if s.HasConn() {
		t.Fatal("nil HasConn should be false")
	}
	if s.SetConn(true) || s.SetConn(false) {
		t.Fatal("nil SetConn should be false")
	}
	if s.SetStatus(ConnConnected) {
		t.Fatal("nil SetStatus should be false")
	}
	if s.MarkClosing() || s.MarkClosed() {
		t.Fatal("nil MarkClosing/MarkClosed should be false")
	}
	if s.Name() != "" || s.SetName("x") {
		t.Fatal("nil Name/SetName mismatch")
	}
	if s.IsAuth() || s.AuthEpoch() != 0 || s.SetAuth(true) || s.SetAuth(false) {
		t.Fatal("nil auth accessors mismatch")
	}
	if s.SetAuthAt(true, time.Now(), 0, false) || s.SetAuthAt(false, time.Now(), 0, false) {
		t.Fatal("nil SetAuthAt should be false")
	}
	if s.SetAuthDeadline(time.Now(), 1, true) {
		t.Fatal("nil SetAuthDeadline should be false")
	}
	if got := s.EnsureAuthDeadline(time.Now(), 1, true); !got.IsZero() {
		t.Fatalf("nil EnsureAuthDeadline = %v", got)
	}
	if deadline, ok := s.AuthDeadline(); !deadline.IsZero() || ok {
		t.Fatalf("nil AuthDeadline = %v/%v", deadline, ok)
	}
	if s.AuthDeadlineExceeded(time.Now(), 0, false) {
		t.Fatal("nil AuthDeadlineExceeded should be false")
	}
	s.UpdateHeartbeat(time.Now(), 1, true)
	s.SetHeartbeatTime(time.Now())
	if !s.HeartbeatTime().IsZero() || s.LastSeenUnixNano() != 0 || s.LastSeenMonoRel() != 0 {
		t.Fatal("nil heartbeat accessors mismatch")
	}
	s.UpdateLastSeen(time.Now(), 1, true)
	s.SetLastSeenUnixNano(1)
	s.SetLastSeenMonoRel(1)
	if rel, ok := s.AuthDeadlineMonoRel(); rel != 0 || ok {
		t.Fatal("nil AuthDeadlineMonoRel mismatch")
	}
	s.SetAuthDeadlineMono(1, true)
	s.SetConnectMonoRel(1)
	if s.ConnectMonoRel() != 0 {
		t.Fatal("nil ConnectMonoRel should be 0")
	}
	s.SetRegistrationToken(1)
	if s.RegistrationToken() != 0 {
		t.Fatal("nil RegistrationToken should be 0")
	}
	if got := s.Snapshot(); got != (ConnSnapshot{Status: ConnClosed}) {
		t.Fatalf("nil Snapshot = %+v", got)
	}
}

func TestConnStateZeroValue(t *testing.T) {
	var s ConnState
	var nilState *ConnState
	if nilState.ForceStatus(ConnConnected) {
		t.Fatal("nil ForceStatus should be false")
	}
	if s.Status() != ConnNoConn || s.IsClosingOrClosed() || s.HasConn() {
		t.Fatalf("zero status = %v closed=%v conn=%v", s.Status(), s.IsClosingOrClosed(), s.HasConn())
	}
	if s.Name() != "" || s.IsAuth() || s.AuthEpoch() != 0 {
		t.Fatal("zero identity/auth mismatch")
	}
	if !s.HeartbeatTime().IsZero() || s.LastSeenUnixNano() != 0 || s.LastSeenMonoRel() != 0 ||
		s.ConnectMonoRel() != 0 || s.RegistrationToken() != 0 {
		t.Fatal("zero projections mismatch")
	}
	if deadline, ok := s.AuthDeadline(); !deadline.IsZero() || ok {
		t.Fatalf("zero AuthDeadline = %v/%v", deadline, ok)
	}
	if s.AuthDeadlineExceeded(time.Now(), 0, false) {
		t.Fatal("zero AuthDeadlineExceeded should be false")
	}
	if got := s.Snapshot(); got != (ConnSnapshot{}) {
		t.Fatalf("zero Snapshot = %+v", got)
	}
	if !s.MarkClosing() || s.Status() != ConnClosing || !s.IsClosingOrClosed() {
		t.Fatalf("zero MarkClosing = %v status=%v", s.Status(), s.IsClosingOrClosed())
	}
	if s.MarkClosing() {
		t.Fatal("second MarkClosing should be false")
	}
	if !s.ForceStatus(ConnConnected) || s.Status() != ConnConnected {
		t.Fatalf("ForceStatus backward = %v", s.Status())
	}
}

func TestConnStateStatusTransitions(t *testing.T) {
	if ConnNoConn.IsClosed() || ConnConnected.IsClosed() || !ConnClosing.IsClosed() || !ConnClosed.IsClosed() {
		t.Fatal("ConnStatus.IsClosed mismatch")
	}
	s := NewConnState(ConnConnected, "alice", true)
	if s.Status() != ConnConnected || s.Name() != "alice" || !s.HasConn() {
		t.Fatalf("constructor state = %v/%q/%v", s.Status(), s.Name(), s.HasConn())
	}
	if !s.SetConn(false) || s.HasConn() {
		t.Fatal("SetConn(false) failed")
	}
	if !s.SetConn(true) || !s.HasConn() {
		t.Fatal("SetConn(true) failed")
	}
	if s.SetStatus(ConnStatus(-1)) || s.SetStatus(ConnStatus(ConnClosed+1)) {
		t.Fatal("invalid SetStatus should be false")
	}
	if s.SetStatus(ConnConnected) {
		t.Fatal("same-state SetStatus should be false")
	}
	if s.SetStatus(ConnNoConn) {
		t.Fatal("backward SetStatus should be false")
	}
	if !s.SetStatus(ConnClosing) || s.Status() != ConnClosing || !s.IsClosingOrClosed() {
		t.Fatal("forward SetStatus failed")
	}
	if s.SetConn(false) {
		t.Fatal("SetConn on closing should be rejected")
	}
	if !s.HasConn() {
		t.Fatal("SetConn reject should not change HasConn")
	}
	if s.MarkClosing() {
		t.Fatal("MarkClosing on closing should be false")
	}
	if !s.SetStatus(ConnClosed) || s.Status() != ConnClosed || s.HasConn() {
		t.Fatal("SetStatus(ConnClosed) should clear HasConn")
	}
	if s.SetStatus(ConnConnected) || s.SetStatus(ConnClosing) || s.MarkClosing() {
		t.Fatal("closed state must be irreversible")
	}
	if s.SetConn(true) {
		t.Fatal("SetConn after closed should be rejected")
	}
	if s.MarkClosed() {
		t.Fatal("MarkClosed on closed should be false")
	}

	s2 := NewConnState(ConnConnected, "bob", true)
	if !s2.MarkClosed() || s2.Status() != ConnClosed || s2.HasConn() || !s2.IsClosingOrClosed() {
		t.Fatal("MarkClosed transition failed")
	}
	if s2.MarkClosed() {
		t.Fatal("second MarkClosed should be false")
	}
	s3 := NewConnState(ConnClosed, "closed-with-conn", true)
	if s3.MarkClosed() {
		t.Fatal("MarkClosed on pre-closed should be false")
	}
	if s3.HasConn() {
		t.Fatal("MarkClosed should clear HasConn even when already closed")
	}
	if !s3.SetName("renamed") || s3.Name() != "renamed" {
		t.Fatal("SetName failed")
	}
}

func TestConnStateAuthAndDeadlines(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	s := NewConnState(ConnConnected, "n", true)
	if s.IsAuth() || s.AuthEpoch() != 0 {
		t.Fatal("initial auth state mismatch")
	}
	if !s.SetAuth(true) || !s.IsAuth() || s.AuthEpoch() != 1 {
		t.Fatal("SetAuth(true) failed")
	}
	if !s.SetAuth(false) || s.IsAuth() || s.AuthEpoch() != 2 {
		t.Fatal("SetAuth(false) failed")
	}
	if !s.SetAuthAt(true, now, 0, false) || !s.IsAuth() || s.AuthEpoch() != 3 {
		t.Fatal("SetAuthAt without deadline failed")
	}
	if !s.SetAuthAt(false, now, 0, false) || s.IsAuth() || s.AuthEpoch() != 4 {
		t.Fatal("SetAuthAt(false) failed")
	}

	if s.SetAuthDeadline(time.Time{}, 1, true) {
		t.Fatal("zero deadline should be ignored")
	}
	if got := s.EnsureAuthDeadline(time.Time{}, 1, true); !got.IsZero() {
		t.Fatalf("zero EnsureAuthDeadline = %v", got)
	}
	deadline := now.Add(time.Minute)
	if !s.SetAuthDeadline(deadline, 1000, false) {
		t.Fatal("SetAuthDeadline failed")
	}
	if got, ok := s.AuthDeadline(); !ok || !got.Equal(deadline) {
		t.Fatalf("AuthDeadline = %v/%v, want %v", got, ok, deadline)
	}
	if s.AuthDeadlineExceeded(deadline.Add(-time.Nanosecond), 0, false) {
		t.Fatal("before absolute deadline should not exceed")
	}
	if !s.AuthDeadlineExceeded(deadline, 0, false) {
		t.Fatal("at absolute deadline should exceed")
	}
	if !s.AuthDeadlineExceeded(deadline.Add(time.Nanosecond), 0, false) {
		t.Fatal("after absolute deadline should exceed")
	}
	if !s.SetAuthAt(true, deadline.Add(-time.Second), 0, false) || !s.IsAuth() || s.AuthEpoch() != 5 {
		t.Fatal("SetAuthAt before deadline failed")
	}
	if s.SetAuthAt(true, deadline, 0, false) {
		t.Fatal("SetAuthAt at deadline should be rejected")
	}
	if !s.SetAuth(false) || s.AuthEpoch() != 6 {
		t.Fatal("SetAuth(false) after deadline should still apply")
	}
	if s.SetAuthAt(true, deadline, 0, false) || s.IsAuth() || s.AuthEpoch() != 6 {
		t.Fatal("rejected SetAuthAt changed state/epoch")
	}

	// 单调投影优先于绝对时间比较。
	m := NewConnState(ConnConnected, "", true)
	if !m.SetAuthDeadline(deadline, 500, true) {
		t.Fatal("SetAuthDeadline mono failed")
	}
	if m.AuthDeadlineExceeded(time.Time{}, 499, true) {
		t.Fatal("mono 499 should be before 500")
	}
	if !m.AuthDeadlineExceeded(time.Time{}, 500, true) {
		t.Fatal("mono 500 should reach deadline")
	}
	// hasMono=false 时回退到绝对时间比较。
	if !m.AuthDeadlineExceeded(deadline, 0, false) {
		t.Fatal("fallback absolute compare should reach deadline")
	}
	if m.AuthDeadlineExceeded(deadline.Add(-time.Second), 0, false) {
		t.Fatal("fallback absolute compare before deadline should not exceed")
	}
	if m.SetAuthAt(true, time.Time{}, 500, true) {
		t.Fatal("SetAuthAt with mono deadline reached should be rejected")
	}
	if !m.SetAuthAt(true, time.Time{}, 499, true) || !m.IsAuth() {
		t.Fatal("SetAuthAt with mono before deadline failed")
	}

	// EnsureAuthDeadline 首次固定，后续不续期。
	e := NewConnState(ConnConnected, "", true)
	firstDeadline := now.Add(30 * time.Second)
	if got := e.EnsureAuthDeadline(firstDeadline, 77, true); !got.Equal(firstDeadline) {
		t.Fatalf("EnsureAuthDeadline first = %v, want %v", got, firstDeadline)
	}
	if got := e.EnsureAuthDeadline(now.Add(time.Hour), 99, true); !got.Equal(firstDeadline) {
		t.Fatalf("EnsureAuthDeadline second = %v, want fixed %v", got, firstDeadline)
	}
	snap := e.Snapshot()
	if !snap.HasAuthDeadline || !snap.AuthDeadline.Equal(firstDeadline) ||
		!snap.AuthDeadlineMonoSet || snap.AuthDeadlineMonoRel != 77 {
		t.Fatalf("EnsureAuthDeadline snapshot = %+v", snap)
	}
	e2 := NewConnState(ConnConnected, "", true)
	secondDeadline := now.Add(45 * time.Second)
	if got := e2.EnsureAuthDeadline(secondDeadline, 10, false); !got.Equal(secondDeadline) {
		t.Fatalf("EnsureAuthDeadline no-mono = %v", got)
	}
	if e2.Snapshot().AuthDeadlineMonoSet {
		t.Fatal("no-mono EnsureAuthDeadline set mono flag")
	}

	// 关闭中/已关闭拒绝认证写入。
	closing := NewConnState(ConnClosing, "", false)
	closing.SetAuthDeadline(deadline, 0, false)
	if closing.SetAuth(true) || closing.SetAuthAt(true, now, 0, false) {
		t.Fatal("closing state should reject auth=true")
	}
	if !closing.SetAuth(false) || !closing.SetAuthAt(false, now, 0, false) {
		t.Fatal("closing state should allow auth=false")
	}
	closed := NewConnState(ConnClosed, "", false)
	if closed.SetAuth(true) || closed.SetAuthAt(true, now, 0, false) {
		t.Fatal("closed state should reject auth=true")
	}
	if !closed.SetAuth(false) || closed.AuthEpoch() != 1 {
		t.Fatal("closed state auth=false should apply and bump epoch")
	}
	if !closed.SetAuthAt(false, now, 0, false) || closed.AuthEpoch() != 2 {
		t.Fatal("closed state SetAuthAt(false) should apply")
	}
}

func TestConnStateHeartbeatAndSnapshot(t *testing.T) {
	now := time.Unix(1700000000, 12345).UTC()
	later := now.Add(5 * time.Second)
	deadline := now.Add(time.Minute)
	s := NewConnState(ConnConnected, "alice", true)
	s.UpdateHeartbeat(now, 123, true)
	if !s.HeartbeatTime().Equal(now) || s.LastSeenUnixNano() != now.UnixNano() || s.LastSeenMonoRel() != 123 {
		t.Fatalf("heartbeat first update = %v/%d/%d", s.HeartbeatTime(), s.LastSeenUnixNano(), s.LastSeenMonoRel())
	}
	s.UpdateHeartbeat(later, 456, false)
	if !s.HeartbeatTime().Equal(later) || s.LastSeenUnixNano() != later.UnixNano() || s.LastSeenMonoRel() != 123 {
		t.Fatalf("heartbeat second update = %v/%d/%d", s.HeartbeatTime(), s.LastSeenUnixNano(), s.LastSeenMonoRel())
	}
	s.SetConnectMonoRel(42)
	if s.ConnectMonoRel() != 42 {
		t.Fatalf("ConnectMonoRel = %d", s.ConnectMonoRel())
	}
	s.SetRegistrationToken(9)
	if s.RegistrationToken() != 9 {
		t.Fatalf("RegistrationToken = %d", s.RegistrationToken())
	}
	if !s.SetAuth(true) {
		t.Fatal("SetAuth failed")
	}
	if !s.SetAuthDeadline(deadline, 321, true) {
		t.Fatal("SetAuthDeadline failed")
	}
	snap := s.Snapshot()
	want := ConnSnapshot{
		Name:                "alice",
		Status:              ConnConnected,
		IsAuth:              true,
		HasConn:             true,
		HeartbeatTime:       later,
		LastSeenUnixNano:    later.UnixNano(),
		LastSeenMonoRel:     123,
		ConnectMonoRel:      42,
		AuthEpoch:           1,
		RegistrationToken:   9,
		AuthDeadline:        deadline,
		HasAuthDeadline:     true,
		AuthDeadlineMonoRel: 321,
		AuthDeadlineMonoSet: true,
	}
	if snap.Status != want.Status || snap.Name != want.Name || snap.IsAuth != want.IsAuth ||
		snap.HasConn != want.HasConn || !snap.HeartbeatTime.Equal(want.HeartbeatTime) ||
		snap.LastSeenUnixNano != want.LastSeenUnixNano || snap.LastSeenMonoRel != want.LastSeenMonoRel ||
		snap.ConnectMonoRel != want.ConnectMonoRel || snap.AuthEpoch != want.AuthEpoch ||
		snap.RegistrationToken != want.RegistrationToken || !snap.AuthDeadline.Equal(want.AuthDeadline) ||
		snap.HasAuthDeadline != want.HasAuthDeadline || snap.AuthDeadlineMonoRel != want.AuthDeadlineMonoRel ||
		snap.AuthDeadlineMonoSet != want.AuthDeadlineMonoSet {
		t.Fatalf("Snapshot = %+v, want %+v", snap, want)
	}
	// 无截止时间快照分支。
	noDeadline := NewConnState(ConnConnected, "", false).Snapshot()
	if noDeadline.HasAuthDeadline || !noDeadline.AuthDeadline.IsZero() {
		t.Fatalf("no-deadline snapshot = %+v", noDeadline)
	}
}

func TestConnStateConcurrentAccess(t *testing.T) {
	s := NewConnState(ConnConnected, "start", true)
	now := time.Unix(1700000000, 0)
	deadline := now.Add(time.Hour)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ts := now.Add(time.Duration(j) * time.Second)
				s.UpdateHeartbeat(ts, int64(j), j%2 == 0)
				s.SetConnectMonoRel(int64(j))
				s.SetRegistrationToken(uint64(j + 1))
				s.SetName("worker")
				s.SetConn(j%2 == 0)
				s.SetAuth(j%2 == 0)
				s.SetAuthAt(j%3 == 0, ts, int64(j), true)
				s.SetAuthDeadline(deadline, int64(j), true)
				s.EnsureAuthDeadline(deadline, int64(j), true)
				_ = s.Status()
				_ = s.IsClosingOrClosed()
				_ = s.HasConn()
				_ = s.Name()
				_ = s.IsAuth()
				_ = s.AuthEpoch()
				_ = s.HeartbeatTime()
				_ = s.LastSeenUnixNano()
				_ = s.LastSeenMonoRel()
				_ = s.ConnectMonoRel()
				_ = s.RegistrationToken()
				_, _ = s.AuthDeadline()
				_ = s.AuthDeadlineExceeded(ts, int64(j), j%2 == 0)
				_ = s.Snapshot()
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 100; j++ {
			s.MarkClosing()
			s.SetStatus(ConnConnected)
			if j == 99 {
				s.MarkClosed()
			}
		}
	}()
	wg.Wait()
	if got, ok := s.AuthDeadline(); !ok || !got.Equal(deadline) {
		t.Fatalf("concurrent AuthDeadline = %v/%v", got, ok)
	}
	if s.Status() != ConnClosed && s.Status() != ConnClosing && s.Status() != ConnConnected {
		t.Fatalf("unexpected final status %v", s.Status())
	}
}

func TestConnStateConcurrentEnsureDeadline(t *testing.T) {
	s := NewConnState(ConnConnected, "", true)
	now := time.Unix(1700000000, 0)
	want := now.Add(time.Hour)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			got := s.EnsureAuthDeadline(want.Add(time.Duration(i)*time.Second), int64(i), i%2 == 0)
			if got.IsZero() {
				t.Error("EnsureAuthDeadline returned zero")
			}
		}(i)
	}
	wg.Wait()
	got, ok := s.AuthDeadline()
	if !ok || got.Before(want) || got.After(want.Add(15*time.Second)) {
		t.Fatalf("concurrent EnsureAuthDeadline = %v/%v", got, ok)
	}
}

func BenchmarkConnStateSnapshot(b *testing.B) {
	s := NewConnState(ConnConnected, "bench", true)
	s.UpdateHeartbeat(time.Unix(1700000000, 0), 1, true)
	s.SetAuthDeadline(time.Unix(1800000000, 0), 2, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Snapshot()
	}
}

func TestConnStateLastSeenAndDeadlineMonoProjection(t *testing.T) {
	s := NewConnState(ConnConnected, "a", true)
	now := time.Unix(1000, 123)
	s.UpdateLastSeen(now, 777, true)
	if got := s.LastSeenUnixNano(); got != now.UnixNano() {
		t.Fatalf("LastSeenUnixNano = %d, want %d", got, now.UnixNano())
	}
	if got := s.LastSeenMonoRel(); got != 777 {
		t.Fatalf("LastSeenMonoRel = %d, want 777", got)
	}
	if !s.HeartbeatTime().IsZero() {
		t.Fatal("UpdateLastSeen must not update HeartbeatTime")
	}
	hb := time.Unix(3000, 0)
	s.SetHeartbeatTime(hb)
	if s.HeartbeatTime() != hb {
		t.Fatalf("SetHeartbeatTime = %v, want %v", s.HeartbeatTime(), hb)
	}
	if s.LastSeenUnixNano() != now.UnixNano() {
		t.Fatal("SetHeartbeatTime must not update LastSeen")
	}
	s.SetLastSeenUnixNano(42)
	s.SetLastSeenMonoRel(43)
	if s.LastSeenUnixNano() != 42 || s.LastSeenMonoRel() != 43 {
		t.Fatal("SetLastSeen projections mismatch")
	}
	// hasMono=false 不覆盖单调投影。
	s.UpdateLastSeen(time.Unix(2000, 0), 999, false)
	if s.LastSeenUnixNano() != time.Unix(2000, 0).UnixNano() || s.LastSeenMonoRel() != 43 {
		t.Fatalf("UpdateLastSeen hasMono=false mismatch: %d/%d", s.LastSeenUnixNano(), s.LastSeenMonoRel())
	}
	s.SetAuthDeadlineMono(55, false)
	if rel, ok := s.AuthDeadlineMonoRel(); rel != 0 || ok {
		t.Fatalf("SetAuthDeadlineMono(false) = %d/%v", rel, ok)
	}
	s.SetAuthDeadlineMono(66, true)
	if rel, ok := s.AuthDeadlineMonoRel(); rel != 66 || !ok {
		t.Fatalf("SetAuthDeadlineMono(true) = %d/%v", rel, ok)
	}
}
