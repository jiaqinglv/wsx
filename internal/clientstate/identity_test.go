package clientstate

import (
	"sync"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestIdentityNilAndZero(t *testing.T) {
	var nilID *Identity
	if got := nilID.Snapshot(); got != (IdentityFields{}) {
		t.Fatalf("nil Snapshot = %+v", got)
	}
	if nilID.ID() != 0 || nilID.Type() != 0 || nilID.Path() != "" || nilID.RemoteAddr() != "" ||
		nilID.RealRemoteAddr() != "" || !nilID.ConnectTime().IsZero() ||
		nilID.TraceID() != "" || nilID.SpanID() != "" || nilID.TraceFlags() != 0 {
		t.Fatal("nil Identity getters mismatch")
	}
	var zero Identity
	if got := zero.Snapshot(); got != (IdentityFields{}) {
		t.Fatalf("zero Snapshot = %+v", got)
	}
	if (&zero).ID() != 0 || (&zero).Type() != 0 || (&zero).Path() != "" || (&zero).RemoteAddr() != "" ||
		(&zero).RealRemoteAddr() != "" || !(&zero).ConnectTime().IsZero() ||
		(&zero).TraceID() != "" || (&zero).SpanID() != "" || (&zero).TraceFlags() != 0 {
		t.Fatal("zero Identity getters mismatch")
	}
}

func TestIdentityFieldsAndCopy(t *testing.T) {
	now := time.Unix(1700000000, 123).UTC()
	fields := IdentityFields{
		ID:             42,
		Type:           protocol.PC_WEB,
		Path:           "/ws",
		RemoteAddr:     "10.0.0.1:9000",
		RealRemoteAddr: "10.0.0.1:9001",
		ConnectTime:    now,
		TraceID:        "trace-id",
		SpanID:         "span-id",
		TraceFlags:     1,
	}
	id := NewIdentity(fields)
	if id.ID() != 42 || id.Type() != protocol.PC_WEB || id.Path() != "/ws" ||
		id.RemoteAddr() != "10.0.0.1:9000" || id.RealRemoteAddr() != "10.0.0.1:9001" ||
		!id.ConnectTime().Equal(now) || id.TraceID() != "trace-id" ||
		id.SpanID() != "span-id" || id.TraceFlags() != 1 {
		t.Fatalf("Identity getters mismatch: %+v", id.Snapshot())
	}
	snap := id.Snapshot()
	if snap != fields {
		t.Fatalf("Snapshot = %+v, want %+v", snap, fields)
	}
	// 修改原始 fields 与返回快照都不影响不可变 Identity。
	fields.Path = "/mutated"
	snap.Path = "/mutated-snap"
	if id.Path() != "/ws" || id.Snapshot().Path != "/ws" {
		t.Fatalf("Identity mutated via external copy: %q / %q", id.Path(), id.Snapshot().Path)
	}
}

func TestIdentityConcurrentRead(t *testing.T) {
	id := NewIdentity(IdentityFields{
		ID:             7,
		Type:           protocol.PHONE,
		Path:           "/c",
		RemoteAddr:     "127.0.0.1:1",
		RealRemoteAddr: "127.0.0.2:2",
		ConnectTime:    time.Unix(123, 456),
		TraceID:        "t",
		SpanID:         "s",
		TraceFlags:     2,
	})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if id.ID() != 7 || id.Type() != protocol.PHONE || id.Path() != "/c" ||
					id.RemoteAddr() != "127.0.0.1:1" || id.RealRemoteAddr() != "127.0.0.2:2" ||
					id.ConnectTime() != time.Unix(123, 456) || id.TraceID() != "t" ||
					id.SpanID() != "s" || id.TraceFlags() != 2 {
					t.Error("concurrent Identity read mismatch")
					return
				}
				_ = id.Snapshot()
			}
		}()
	}
	wg.Wait()
}

func BenchmarkIdentitySnapshot(b *testing.B) {
	id := NewIdentity(IdentityFields{ID: 1, Path: "/bench"})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = id.Snapshot()
	}
}
