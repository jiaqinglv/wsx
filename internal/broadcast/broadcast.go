// Package broadcast 提供空间异步广播的纯配置归一化、分片 hash 与 context 快照辅助。
package broadcast

import (
	"context"
	"time"

	"github.com/jiaqinglv/wsx/internal/safecall"
)

// 空间异步广播配置的默认值与合法上限。
//
// 归一化规则：对应配置字段为 0（或未显式配置）时使用 Default*；显式配置必须落在
// [1, Max*] 区间，超过上限按 Max* 钳制。SpaceBroadcastAsyncEnabled 默认 false，
// 关闭时不创建 hub/worker/队列，也不产生异步广播统计。
//
// 各字段含义（默认值 → 合法上限）：
//   - SpaceBroadcastWorkers：固定广播 worker/最终入队分片数；4 → 64。
//   - SpaceBroadcastQueueSize：同时接纳的未完成广播任务数上限；1024 → 65536。
//   - SpaceBroadcastQueueBytes：所有活动任务 payload 预占字节上限；64MiB → 1GiB。
//   - SpaceBroadcastMaxSpaces：同时存在的活动 Space coordinator 数上限；64 → 1024。
//   - SpaceBroadcastMaxErrorSamples：BroadcastResult.Samples 保留的错误样本数上限；64 → 1024。
//   - SpaceBroadcastAuthWorkers：7b 固定认证回调槽位数（同时最多运行的认证回调数）；4 → 64。
//   - SpaceBroadcastAuthTimeoutSeconds：单次认证回调超时秒数；2s → 60s。
const (
	// DefaultWorkers 是默认广播 worker/分片数；配置为 0 时生效。
	DefaultWorkers = 4
	// DefaultQueueSize 是默认最大活动广播任务数；配置为 0 时生效。
	DefaultQueueSize = 1024
	// DefaultQueueBytes 是默认任务 payload 总字节上限（64MiB）；配置为 0 时生效。
	DefaultQueueBytes = int64(64 * 1024 * 1024)
	// DefaultMaxSpaces 是默认最大活动 Space coordinator 数；配置为 0 时生效。
	DefaultMaxSpaces = 64
	// DefaultMaxSamples 是默认结果错误样本上限；配置为 0 时生效。
	DefaultMaxSamples = 64
	// DefaultAuthWorkers 是默认异步认证执行器固定槽位数；配置为 0 时生效。
	DefaultAuthWorkers = 4
	// DefaultAuthTimeout 是默认单次认证回调超时秒数；配置为 0 时生效。
	DefaultAuthTimeout = 2
	// MaxWorkers 是 SpaceBroadcastWorkers 的合法上限（显式范围 1..64）。
	MaxWorkers = 64
	// MaxQueueSize 是 SpaceBroadcastQueueSize 的合法上限（显式范围 1..65536）。
	MaxQueueSize = 65536
	// MaxQueueBytes 是 SpaceBroadcastQueueBytes 的合法上限（显式范围 1..1GiB）。
	MaxQueueBytes = int64(1024 * 1024 * 1024)
	// MaxMaxSpaces 是 SpaceBroadcastMaxSpaces 的合法上限（显式范围 1..1024）。
	MaxMaxSpaces = 1024
	// MaxMaxErrorSamples 是 SpaceBroadcastMaxErrorSamples 的合法上限（显式范围 1..1024）。
	MaxMaxErrorSamples = 1024
	// MaxAuthWorkers 是 SpaceBroadcastAuthWorkers 的合法上限（显式范围 1..64）。
	MaxAuthWorkers = 64
	// MaxAuthTimeoutSeconds 是 SpaceBroadcastAuthTimeoutSeconds 的合法上限（显式范围 1..60 秒）。
	MaxAuthTimeoutSeconds = 60
	// DefaultBatchSize 是 worker 每次从分片队列批量取出任务数的默认值（1 = 关闭批处理）。
	DefaultBatchSize = 1
	// MaxBatchSize 是 worker 批处理单次取出任务数的上限，避免单次长时间独占队列。
	MaxBatchSize = 64
)

// Config 为归一化后的空间异步广播配置。
type Config struct {
	Workers         int           // 广播 worker/分片数
	QueueSize       int           // 最大活动广播任务数
	QueueBytes      int64         // 任务 payload 总字节上限
	MaxSpaces       int           // 最大活动空间 coordinator 数
	MaxErrorSamples int           // 结果错误样本上限
	AuthWorkers     int           // 异步认证执行器固定槽位数
	AuthTimeout     time.Duration // 单次异步认证回调超时
}

// NormalizeConfig 将原始配置值归一化为有效值（非正值使用默认，超上限钳制）。
func NormalizeConfig(workers, queueSize int, queueBytes int64, maxSpaces, maxErrorSamples, authWorkers, authTimeoutSeconds int) Config {
	out := Config{
		Workers:         DefaultWorkers,
		QueueSize:       DefaultQueueSize,
		QueueBytes:      DefaultQueueBytes,
		MaxSpaces:       DefaultMaxSpaces,
		MaxErrorSamples: DefaultMaxSamples,
		AuthWorkers:     DefaultAuthWorkers,
		AuthTimeout:     time.Duration(DefaultAuthTimeout) * time.Second,
	}
	// 每项仅在显式配置正数时覆盖默认值，并钳制到合法上限。
	if workers > 0 {
		w := workers
		if w > MaxWorkers {
			w = MaxWorkers
		}
		out.Workers = w
	}
	if queueSize > 0 {
		q := queueSize
		if q > MaxQueueSize {
			q = MaxQueueSize
		}
		out.QueueSize = q
	}
	if queueBytes > 0 {
		b := queueBytes
		if b > MaxQueueBytes {
			b = MaxQueueBytes
		}
		out.QueueBytes = b
	}
	if maxSpaces > 0 {
		n := maxSpaces
		if n > MaxMaxSpaces {
			n = MaxMaxSpaces
		}
		out.MaxSpaces = n
	}
	if maxErrorSamples > 0 {
		n := maxErrorSamples
		if n > MaxMaxErrorSamples {
			n = MaxMaxErrorSamples
		}
		out.MaxErrorSamples = n
	}
	if authWorkers > 0 {
		n := authWorkers
		if n > MaxAuthWorkers {
			n = MaxAuthWorkers
		}
		out.AuthWorkers = n
	}
	if authTimeoutSeconds > 0 {
		n := authTimeoutSeconds
		if n > MaxAuthTimeoutSeconds {
			n = MaxAuthTimeoutSeconds
		}
		out.AuthTimeout = time.Duration(n) * time.Second
	}
	return out
}

// NormalizeBatchSize 将 worker 批处理大小归一化为 [DefaultBatchSize, MaxBatchSize]：
// 非正值回退默认 1（关闭批处理），超过上限按上限钳制。
func NormalizeBatchSize(size int) int {
	if size <= 0 {
		return DefaultBatchSize
	}
	if size > MaxBatchSize {
		return MaxBatchSize
	}
	return size
}

// ShardForClient 按客户端 ID 稳定散列到 [0, shards) 分片。
func ShardForClient(id int64, shards int) int {
	if shards <= 1 {
		return 0
	}
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	v := uint64(id)
	for i := 0; i < 8; i++ {
		h ^= v & 0xff
		h *= prime64
		v >>= 8
	}
	// splitmix64 混合后取非负模。
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return int(h % uint64(shards))
}

// SnapshotContextErr 安全读取 ctx.Err()，隔离 ctx 实现 panic。
func SnapshotContextErr(ctx context.Context) (err error, panicErr error) {
	if ctx == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = nil
			panicErr = safecall.PanicToError(r)
		}
	}()
	return ctx.Err(), nil
}
