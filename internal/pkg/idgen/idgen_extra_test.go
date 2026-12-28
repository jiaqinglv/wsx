// Copyright (c) 2020 go-kratos
//
// Ported from github.com/go-kratos/kratos-layout/internal/pkg/idgen
// (local upstream snapshot commit b136184, synced 2026-12-19).
// Licensed under the MIT License; see the repository LICENSE and NOTICE files.
// Upstream synchronization is manual: when updating, update this header and
// NOTICE with the upstream commit/date.

package idgen

import (
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestSnowflakeEpochValidation(t *testing.T) {
	now := time.Now().UnixMilli()
	if _, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: now + 60_000}); err == nil {
		t.Fatal("NewSnowflake(future epoch) expected error")
	}
	if _, err := newSnowflakeWithClock(SnowflakeOptions{Node: 1, EpochMillis: 1}, func() int64 {
		return maxTimestamp + 100
	}); err == nil {
		t.Fatal("NewSnowflake(epoch too far in past) expected error")
	}
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1023})
	if err != nil {
		t.Fatalf("NewSnowflake(max node) error = %v", err)
	}
	if id := sf.NextID(); id <= 0 {
		t.Fatalf("NextID() = %d, want positive", id)
	}
}

func TestSnowflakeClockRollbackAndWait(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	fakeNow := epoch - 5
	sf.nowMillis = func() int64 { return fakeNow }
	sf.sleepFunc = func(d time.Duration) { fakeNow += int64(d / time.Millisecond) }

	// Clock before epoch waits until epoch; timestamp delta must never be negative.
	id := sf.NextID()
	if id != (1 << stepBits) {
		t.Fatalf("NextID() before epoch = %d, want %d", id, int64(1)<<stepBits)
	}

	fakeNow = epoch + 10
	id2 := sf.NextID()
	want2 := (int64(10) << timeShift) | (1 << stepBits)
	if id2 != want2 {
		t.Fatalf("NextID() = %d, want %d", id2, want2)
	}

	// Clock moves backwards; NextID waits until last timestamp and advances step.
	fakeNow = epoch + 5
	id3 := sf.NextID()
	if id3 <= id2 {
		t.Fatalf("NextID() after rollback = %d, want > %d", id3, id2)
	}
	if got := (id3 >> timeShift) + epoch; got != epoch+10 {
		t.Fatalf("rollback timestamp = %d, want %d", got, epoch+10)
	}
	if id3&stepMask != 1 {
		t.Fatalf("rollback step = %d, want 1", id3&stepMask)
	}
}

func TestSnowflakeSequenceOverflowWaits(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 2, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	fakeNow := epoch + 100
	sf.nowMillis = func() int64 { return fakeNow }
	sf.sleepFunc = func(d time.Duration) { fakeNow += int64(d / time.Millisecond) }

	seen := make(map[int64]struct{}, (1<<stepBits)+5)
	var prev int64
	for range (1 << stepBits) + 5 {
		id := sf.NextID()
		if id <= prev {
			t.Fatalf("NextID() = %d, want > %d", id, prev)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NextID() duplicate %d", id)
		}
		seen[id] = struct{}{}
		prev = id
	}
	if fakeNow != epoch+101 {
		t.Fatalf("fakeNow = %d, want %d", fakeNow, epoch+101)
	}
}

func TestUUIDEntropyFailure(t *testing.T) {
	failGenerate := func() (uuid.UUID, error) {
		return uuid.Nil, errors.New("entropy failed")
	}
	if _, err := newUUIDWithError(failGenerate); err == nil {
		t.Fatal("newUUIDWithError() error = nil")
	}
	if id := newUUID(failGenerate); id != uuid.Nil {
		t.Fatalf("newUUID() = %v, want Nil", id)
	}
	if _, err := newUUIDStringWithError(failGenerate); err == nil {
		t.Fatal("newUUIDStringWithError() error = nil")
	}
	if got := newUUIDString(failGenerate); got != "" {
		t.Fatalf("newUUIDString() = %q, want empty string", got)
	}
	if s, err := NewUUIDStringWithError(); err != nil || s == "" {
		t.Fatalf("NewUUIDStringWithError() = %q, %v", s, err)
	}
}

func TestSnowflakeRollbackThresholdAndRange(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}

	// Rollback before epoch beyond tolerance returns an error without sleeping.
	sf.nowMillis = func() int64 { return epoch - maxClockRollbackMillis - 1 }
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrClockRollback) {
		t.Fatalf("NextIDWithError(before epoch) = %d, %v; want 0, ErrClockRollback", id, err)
	}
	if id := sf.NextID(); id != 0 {
		t.Fatalf("NextID(before epoch) = %d, want 0", id)
	}
	if got := sf.NextIDString(); got != "0" {
		t.Fatalf("NextIDString(before epoch) = %q, want 0", got)
	}

	// Rollback behind last generated timestamp beyond tolerance returns an error.
	var now atomic.Int64
	now.Store(epoch + 10000)
	sf.nowMillis = now.Load
	if id, err := sf.NextIDWithError(); err != nil || id <= 0 {
		t.Fatalf("NextIDWithError() = %d, %v", id, err)
	}
	now.Store(epoch + 10000 - maxClockRollbackMillis - 1)
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrClockRollback) {
		t.Fatalf("NextIDWithError(rollback) = %d, %v; want 0, ErrClockRollback", id, err)
	}

	// Timestamp delta exceeding the 41-bit range is rejected at runtime.
	now.Store(epoch + maxTimestamp + 1)
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrTimestampOutOfRange) {
		t.Fatalf("NextIDWithError(out of range) = %d, %v; want 0, ErrTimestampOutOfRange", id, err)
	}
	// Overflowing delta also maps to ErrTimestampOutOfRange.
	sf.epoch = -1
	now.Store(math.MaxInt64)
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrTimestampOutOfRange) {
		t.Fatalf("NextIDWithError(overflow) = %d, %v; want 0, ErrTimestampOutOfRange", id, err)
	}
}

func TestSnowflakeRollbackWaitsWithoutHoldingLock(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	var now atomic.Int64
	now.Store(epoch + 10)
	sf.nowMillis = now.Load
	if _, err := sf.NextIDWithError(); err != nil {
		t.Fatalf("NextIDWithError() error = %v", err)
	}
	now.Store(epoch + 5)
	started := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	sf.sleepFunc = func(d time.Duration) {
		if once.CompareAndSwap(false, true) {
			close(started)
		}
		<-release
		now.Add(int64(d / time.Millisecond))
	}
	type result struct {
		id  int64
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, err := sf.NextIDWithError()
		done <- result{id, err}
	}()
	<-started
	locked := make(chan struct{})
	go func() {
		sf.mu.Lock()
		sf.mu.Unlock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-time.After(2 * time.Second):
		t.Fatal("NextIDWithError held mutex while waiting for clock rollback")
	}
	close(release)
	select {
	case r := <-done:
		if r.err != nil || r.id <= 0 {
			t.Fatalf("NextIDWithError() = %d, %v", r.id, r.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NextIDWithError did not complete")
	}
}

func TestSnowflakeDirectStructUsesDefaultRollbackTolerance(t *testing.T) {
	epoch := int64(1700000000000)
	fakeNow := epoch - 1
	sf := &Snowflake{
		node:      1,
		epoch:     epoch,
		nowMillis: func() int64 { return fakeNow },
		sleepFunc: func(d time.Duration) { fakeNow += int64(d / time.Millisecond) },
	}
	id, err := sf.NextIDWithError()
	if err != nil || id != (1<<stepBits) {
		t.Fatalf("NextIDWithError() = %d, %v", id, err)
	}
}

func TestSnowflakeNonZeroIDAtEpochBoundary(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 0, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	sf.nowMillis = func() int64 { return epoch }
	sf.sleepFunc = func(time.Duration) {}

	id1, err := sf.NextIDWithError()
	if err != nil || id1 != 1 {
		t.Fatalf("NextIDWithError(first) = %d, %v; want 1, nil", id1, err)
	}
	id2, err := sf.NextIDWithError()
	if err != nil || id2 != 2 {
		t.Fatalf("NextIDWithError(second) = %d, %v; want 2, nil", id2, err)
	}
	if id := sf.NextID(); id <= id2 {
		t.Fatalf("NextID() = %d, want > %d", id, id2)
	}
	if got := sf.NextIDString(); got == "0" || got == "" {
		t.Fatalf("NextIDString() = %q, want positive", got)
	}
}

func TestSnowflakeBoundaryRollbackAndMaxTimestamp(t *testing.T) {
	epoch := int64(1700000000000)
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: epoch})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	fakeNow := epoch + 10
	sf.nowMillis = func() int64 { return fakeNow }
	sf.sleepFunc = func(d time.Duration) { fakeNow += int64(d / time.Millisecond) }
	if _, err := sf.NextIDWithError(); err != nil {
		t.Fatalf("NextIDWithError(initial) error = %v", err)
	}
	// 回拨恰好等于阈值允许等待并恢复，不返回错误。
	fakeNow = epoch + 10 - maxClockRollbackMillis
	if id, err := sf.NextIDWithError(); err != nil || id <= 0 {
		t.Fatalf("NextIDWithError(exact rollback threshold) = %d, %v", id, err)
	}
	if fakeNow != epoch+10 {
		t.Fatalf("fakeNow = %d, want %d", fakeNow, epoch+10)
	}
	// 回拨超过阈值一个毫秒立即返回错误。
	fakeNow = epoch + 10 - maxClockRollbackMillis - 1
	if id, err := sf.NextIDWithError(); id != 0 || !errors.Is(err, ErrClockRollback) {
		t.Fatalf("NextIDWithError(over threshold) = %d, %v; want 0, ErrClockRollback", id, err)
	}
	// 恰好等于最大时间位宽偏移是合法值。
	fakeNow = epoch + maxTimestamp
	id, err := sf.NextIDWithError()
	if err != nil || id <= 0 {
		t.Fatalf("NextIDWithError(max timestamp) = %d, %v", id, err)
	}
	if got := (id >> timeShift) + epoch; got != epoch+maxTimestamp {
		t.Fatalf("decoded timestamp = %d, want %d", got, epoch+maxTimestamp)
	}
}
