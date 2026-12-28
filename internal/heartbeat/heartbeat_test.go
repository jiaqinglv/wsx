package heartbeat

import (
	"math"
	"testing"
	"time"
)

func TestPureHelpers(t *testing.T) {
	if NormalizeMode("") != "legacy" || NormalizeMode("legacy") != "legacy" ||
		NormalizeMode("shadow") != "shadow" || NormalizeMode("index") != "index" || NormalizeMode("bad") != "legacy" {
		t.Fatal("NormalizeMode mismatch")
	}
	if ShardsValid(0) || ShardsValid(3) || ShardsValid(512) || !ShardsValid(1) || !ShardsValid(256) {
		t.Fatal("ShardsValid mismatch")
	}
	if SecondsToNanos(-1) != 0 || SecondsToNanos(math.MaxInt) != math.MaxInt64 || SecondsToNanos(1) != int64(time.Second) {
		t.Fatal("SecondsToNanos mismatch")
	}
	if MillisecondsToNanos(0) != 0 || MillisecondsToNanos(math.MaxInt) != math.MaxInt64 || MillisecondsToNanos(2) != int64(2*time.Millisecond) {
		t.Fatal("MillisecondsToNanos mismatch")
	}
	if MinInt64(1, 2) != 1 || MinInt64(2, 1) != 1 || MaxInt64(1, 2) != 2 || MaxInt64(2, 1) != 2 {
		t.Fatal("min/max mismatch")
	}
	if CeilDivInt64(0, 256) != 0 || CeilDivInt64(-1, 256) != 0 || CeilDivInt64(257, 256) != 2 {
		t.Fatal("CeilDivInt64 mismatch")
	}
	if a, ok := SafeAddInt64(math.MaxInt64, 1); ok || a != 0 {
		t.Fatalf("max overflow = %d,%v", a, ok)
	}
	if a, ok := SafeAddInt64(math.MinInt64, -1); ok || a != 0 {
		t.Fatalf("min overflow = %d,%v", a, ok)
	}
	if a, ok := SafeAddInt64(1, 2); !ok || a != 3 {
		t.Fatalf("normal add = %d,%v", a, ok)
	}
	if FloorDiv(-1, 10) != -1 || FloorDiv(10, 10) != 1 || FloorDiv(5, 0) != 0 || FloorDiv(-1, 0) != 0 {
		t.Fatal("FloorDiv mismatch")
	}
	diff := SetDiff(map[int64]struct{}{1: {}, 2: {}}, map[int64]struct{}{2: {}, 3: {}})
	if len(diff) != 2 {
		t.Fatalf("SetDiff = %v", diff)
	}
	if _, ok := diff[1]; !ok {
		t.Fatalf("SetDiff missing 1: %v", diff)
	}
	if _, ok := diff[3]; !ok {
		t.Fatalf("SetDiff missing 3: %v", diff)
	}
}

func TestDeriveFingerprint(t *testing.T) {
	fp, valid := Derive(0, 0, 0, 0)
	if !valid || fp.EffectiveShards != DefaultShards || fp.EffectiveTickNs != int64(DefaultTick) ||
		fp.HeartbeatTimeout != int64(DefaultTimeout) || fp.AuthTimeout != int64(DefaultAuthTimeout) {
		t.Fatalf("default derive = %+v valid=%v", fp, valid)
	}
	fp, valid = Derive(1000, 5, 10, 4)
	if !valid || fp.EffectiveShards != 4 || fp.HeartbeatTimeout != int64(5*time.Second) ||
		fp.AuthTimeout != int64(10*time.Second) || fp.MinTimeoutNs != int64(5*time.Second) ||
		fp.MaxTimeoutNs != int64(10*time.Second) || fp.BucketWidthNs <= 0 {
		t.Fatalf("custom derive = %+v valid=%v", fp, valid)
	}
	fp, valid = Derive(1, 100, 1, 3)
	if valid || fp.EffectiveShards != DefaultShards {
		t.Fatalf("invalid shards derive = %+v valid=%v", fp, valid)
	}
}
