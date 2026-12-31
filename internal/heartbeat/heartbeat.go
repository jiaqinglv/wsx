// Package heartbeat 提供心跳扫描的纯配置派生与时间/数学辅助。
package heartbeat

import (
	"math"
	"time"
)

// 心跳默认参数与分桶下界/上限。
const (
	DefaultTick        = time.Second
	DefaultTimeout     = 5 * time.Second
	DefaultAuthTimeout = 10 * time.Second
	DefaultShards      = 64
	MinBucketWidth     = time.Millisecond
	MaxScanShards      = 256
	MinCalibInterval   = 60 * time.Second
)

// Fingerprint 是心跳运行时配置指纹（任一字段变化都会触发参数重载）。
type Fingerprint struct {
	RawSleep         int   // 原始心跳扫描间隔（毫秒）
	RawHeartbeatSec  int   // 原始心跳超时（秒）
	RawAuthSec       int   // 原始认证超时（秒）
	RawShards        int   // 原始分片数
	EffectiveShards  int   // 归一化后的有效分片数
	EffectiveTickNs  int64 // 有效扫描间隔（纳秒）
	HeartbeatTimeout int64 // 有效心跳超时（纳秒）
	AuthTimeout      int64 // 有效认证超时（纳秒）
	MinTimeoutNs     int64 // 两类超时较小值
	MaxTimeoutNs     int64 // 两类超时较大值
	BucketWidthNs    int64 // 时间轮桶宽（纳秒）
}

// NormalizeMode 归一化扫描模式，未知值回退 legacy。
func NormalizeMode(mode string) string {
	switch mode {
	case "", "legacy":
		return "legacy"
	case "shadow":
		return "shadow"
	case "index":
		return "index"
	default:
		return "legacy"
	}
}

// ShardsValid 校验分片数是否为 [1, MaxScanShards] 内的 2 的幂。
func ShardsValid(n int) bool {
	return n >= 1 && n <= MaxScanShards && n&(n-1) == 0
}

// SecondsToNanos 将秒转为纳秒，非正值返回 0，溢出封顶 MaxInt64。
func SecondsToNanos(sec int) int64 {
	if sec <= 0 {
		return 0
	}
	if int64(sec) > math.MaxInt64/int64(time.Second) {
		return math.MaxInt64
	}
	return int64(sec) * int64(time.Second)
}

// MillisecondsToNanos 将毫秒转为纳秒，非正值返回 0，溢出封顶 MaxInt64。
func MillisecondsToNanos(ms int) int64 {
	if ms <= 0 {
		return 0
	}
	if int64(ms) > math.MaxInt64/int64(time.Millisecond) {
		return math.MaxInt64
	}
	return int64(ms) * int64(time.Millisecond)
}

// MinInt64 返回较小值。
func MinInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// MaxInt64 返回较大值。
func MaxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// CeilDivInt64 返回向上整除结果，非正被除数返回 0。
func CeilDivInt64(a, b int64) int64 {
	if a <= 0 {
		return 0
	}
	return (a-1)/b + 1
}

// SafeAddInt64 返回安全加法结果；溢出时返回 (0, false)。
func SafeAddInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

// FloorDiv 返回向下整除结果，b <= 0 时返回 0。
func FloorDiv(a, b int64) int64 {
	if b <= 0 {
		return 0
	}
	q := a / b
	r := a % b
	if r != 0 && ((r < 0) != (b < 0)) {
		q--
	}
	return q
}

// SetDiff 返回 a 与 b 的对称差（仅出现在其中一个集合的元素）。
func SetDiff(a, b map[int64]struct{}) map[int64]struct{} {
	diff := make(map[int64]struct{}, len(a)+len(b))
	for id := range a {
		if _, ok := b[id]; !ok {
			diff[id] = struct{}{}
		}
	}
	for id := range b {
		if _, ok := a[id]; !ok {
			diff[id] = struct{}{}
		}
	}
	return diff
}

// Derive 根据原始配置值派生指纹与分片有效性。
func Derive(rawSleep, rawHB, rawAuth, rawShards int) (Fingerprint, bool) {
	effectiveTick := MillisecondsToNanos(rawSleep)
	if effectiveTick <= 0 {
		effectiveTick = int64(DefaultTick)
	}
	hbTimeout := SecondsToNanos(rawHB)
	if hbTimeout <= 0 {
		hbTimeout = int64(DefaultTimeout)
	}
	authTimeout := SecondsToNanos(rawAuth)
	if authTimeout <= 0 {
		authTimeout = int64(DefaultAuthTimeout)
	}
	shards := rawShards
	if shards == 0 {
		shards = DefaultShards
	}
	validShards := ShardsValid(shards)
	if !validShards {
		shards = DefaultShards
	}
	minTimeout := MinInt64(hbTimeout, authTimeout)
	maxTimeout := MaxInt64(hbTimeout, authTimeout)
	quarter := MaxInt64(minTimeout/4, int64(MinBucketWidth))
	base := MinInt64(effectiveTick, quarter)
	ceilMax := CeilDivInt64(maxTimeout, MaxScanShards)
	width := MaxInt64(int64(MinBucketWidth), MaxInt64(base, ceilMax))
	return Fingerprint{
		RawSleep:         rawSleep,
		RawHeartbeatSec:  rawHB,
		RawAuthSec:       rawAuth,
		RawShards:        rawShards,
		EffectiveShards:  shards,
		EffectiveTickNs:  effectiveTick,
		HeartbeatTimeout: hbTimeout,
		AuthTimeout:      authTimeout,
		MinTimeoutNs:     minTimeout,
		MaxTimeoutNs:     maxTimeout,
		BucketWidthNs:    width,
	}, validShards
}
