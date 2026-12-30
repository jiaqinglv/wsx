// Copyright (c) 2020 go-kratos
//
// Provenance: upstream source is unverified and unconfirmed; maintained as
// local project code per NOTICE (the earlier claim of porting from
// github.com/go-kratos/kratos-layout/internal/pkg/idgen at commit b136184 was
// withdrawn because that commit/tree could not be verified upstream).
// Licensed under the MIT License; see the repository LICENSE and NOTICE files.
// If a later audit verifies upstream provenance, record it in this header and
// NOTICE before asserting any specific upstream commit/tag/checksum.

package idgen

import (
	"errors"
	"strconv"
	"sync"
	"time"
)

// defaultEpochMillis 是默认纪元（2010-11-04T01:42:54Z）。
const defaultEpochMillis int64 = 1288834974657

const (
	nodeBits     = 10
	stepBits     = 12
	nodeMax      = (1 << nodeBits) - 1
	stepMask     = (1 << stepBits) - 1
	timeShift    = nodeBits + stepBits
	maxTimestamp = (1 << 41) - 1
	// maxClockRollbackMillis 是允许等待的最大时钟回拨毫秒数。超过该阈值时
	// 不再无限等待，而是由 NextIDWithError 返回 ErrClockRollback。
	maxClockRollbackMillis int64 = 5000
)

var (
	// ErrClockRollback 表示系统时钟回拨超过允许阈值。
	ErrClockRollback = errors.New("snowflake: clock moved backwards beyond tolerance")
	// ErrTimestampOutOfRange 表示当前时间戳超出雪花 ID 的时间位宽范围。
	ErrTimestampOutOfRange = errors.New("snowflake: timestamp out of range")
)

// SnowflakeOptions 配置雪花 ID 生成器。
type SnowflakeOptions struct {
	// Node 是 [0, 1023] 范围内的唯一 worker id，每个实例必须使用不同值。
	Node int64
	// EpochMillis 覆盖自 Unix 纪元起算的自定义纪元毫秒时间戳，0 表示使用
	// 默认值。
	EpochMillis int64
}

// Snowflake 生成单调递增的 64 位 ID，可安全并发使用。
type Snowflake struct {
	mu                sync.Mutex
	node              int64
	epoch             int64
	last              int64
	step              int64
	nowMillis         func() int64
	sleepFunc         func(time.Duration)
	maxRollbackMillis int64
}

// NewSnowflake 创建绑定到指定 node 的生成器。
func NewSnowflake(opts SnowflakeOptions) (*Snowflake, error) {
	return newSnowflakeWithClock(opts, func() int64 { return time.Now().UnixMilli() })
}

// newSnowflakeWithClock 以指定毫秒时钟创建并校验 Snowflake 生成器。
func newSnowflakeWithClock(opts SnowflakeOptions, nowMillis func() int64) (*Snowflake, error) {
	if opts.Node < 0 || opts.Node > nodeMax {
		return nil, errors.New("snowflake: node must be in [0, 1023]")
	}
	if opts.EpochMillis < 0 {
		return nil, errors.New("snowflake: epoch must not be negative")
	}
	epoch := defaultEpochMillis
	if opts.EpochMillis > 0 {
		epoch = opts.EpochMillis
	}
	now := nowMillis()
	if epoch > now {
		return nil, errors.New("snowflake: epoch must not be in the future")
	}
	if now-epoch > maxTimestamp {
		return nil, errors.New("snowflake: epoch is too far in the past")
	}
	return &Snowflake{
		node:              opts.Node,
		epoch:             epoch,
		nowMillis:         nowMillis,
		sleepFunc:         time.Sleep,
		maxRollbackMillis: maxClockRollbackMillis,
	}, nil
}

// NextID 返回下一个雪花 ID。时钟回拨或序号耗尽时会在锁外短暂等待后重试；
// 回拨超过阈值或时间戳越界时返回 0。合法 ID 始终为正数，因此 0 可明确
// 识别为失败。需要区分错误原因时使用 NextIDWithError。
func (s *Snowflake) NextID() int64 {
	id, err := s.NextIDWithError()
	if err != nil {
		return 0
	}
	return id
}

// NextIDWithError 返回下一个雪花 ID。等待时钟追赶时不持有互斥锁，避免阻塞
// 其他调用；时钟回拨超过允许阈值或时间戳超出位宽时返回错误。所有成功返回
// 的 ID 都严格大于 0，即使 EpochMillis 等于当前时间且 Node 为 0 也是如此。
func (s *Snowflake) NextIDWithError() (int64, error) {
	maxRollback := s.maxRollbackMillis
	if maxRollback <= 0 {
		maxRollback = maxClockRollbackMillis
	}
	var waited int64
	for {
		s.mu.Lock()
		now := s.nowMillis()
		target := s.epoch
		if s.last > target {
			target = s.last
		}
		if now < target {
			wait := target - now
			// 累计本调用内的等待预算：持续偏慢/停滞的时钟不得永久 sleep。
			if wait > maxRollback || waited > maxRollback-wait {
				s.mu.Unlock()
				return 0, ErrClockRollback
			}
			waited += wait
			s.mu.Unlock()
			s.sleepFunc(time.Duration(wait) * time.Millisecond)
			continue
		}
		delta := now - s.epoch
		if delta < 0 || delta > maxTimestamp {
			s.mu.Unlock()
			return 0, ErrTimestampOutOfRange
		}
		if now == s.last {
			step := (s.step + 1) & stepMask
			if step == 0 {
				s.mu.Unlock()
				s.sleepFunc(time.Millisecond)
				continue
			}
			s.step = step
			s.last = now
			id := ((now - s.epoch) << timeShift) | (s.node << stepBits) | s.step
			s.mu.Unlock()
			return id, nil
		}
		s.step = 0
		s.last = now
		id := ((now - s.epoch) << timeShift) | (s.node << stepBits) | s.step
		if id == 0 {
			// delta 与 node 均为 0 时 step 0 会得到 0；跳到 step 1 保证
			// 合法 ID 永不为 0，使 0 专门表示错误。
			s.step = 1
			id = 1
		}
		s.mu.Unlock()
		return id, nil
	}
}

// NextIDString 返回字符串形式的下一个雪花 ID；生成失败时返回 "0"
// （合法 ID 始终为正数，因此 "0" 仅表示错误）。
func (s *Snowflake) NextIDString() string {
	return strconv.FormatInt(s.NextID(), 10)
}
