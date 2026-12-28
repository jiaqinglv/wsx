// Copyright (c) 2020 go-kratos
//
// Ported from github.com/go-kratos/kratos-layout/internal/pkg/idgen
// (local upstream snapshot commit b136184, synced 2026-12-19).
// Licensed under the MIT License; see the repository LICENSE and NOTICE files.
// Upstream synchronization is manual: when updating, update this header and
// NOTICE with the upstream commit/date.

package idgen

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNewUUID(t *testing.T) {
	if withErr, err := NewUUIDWithError(); err != nil || withErr == uuid.Nil {
		t.Fatalf("NewUUIDWithError() = %v, %v", withErr, err)
	}
	id := NewUUID()
	if id == uuid.Nil {
		t.Fatal("NewUUID() returned Nil")
	}
	if id.Version() != 7 {
		t.Fatalf("NewUUID() version = %d, want 7", id.Version())
	}
	if parsed, err := uuid.Parse(NewUUIDString()); err != nil || parsed == uuid.Nil {
		t.Fatalf("NewUUIDString() produced unparseable id: %v", err)
	}
}

func TestSnowflakeConcurrentUnique(t *testing.T) {
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}

	const (
		workers       = 16
		idsPerWorker  = 1000
		expectedTotal = workers * idsPerWorker
	)
	results := make([][]int64, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			ids := make([]int64, idsPerWorker)
			<-start
			for i := range ids {
				ids[i] = sf.NextID()
			}
			results[worker] = ids
		}(w)
	}
	close(start)
	wg.Wait()

	seen := make(map[int64]struct{}, expectedTotal)
	for _, ids := range results {
		for _, id := range ids {
			if id <= 0 {
				t.Fatalf("NextID() = %d, want positive", id)
			}
			if _, dup := seen[id]; dup {
				t.Fatalf("NextID() returned duplicate %d under concurrency", id)
			}
			seen[id] = struct{}{}
		}
	}
	if len(seen) != expectedTotal {
		t.Fatalf("generated %d unique ids, want %d", len(seen), expectedTotal)
	}
}

func TestSnowflakeUniqueAndIncreasing(t *testing.T) {
	sf, err := NewSnowflake(SnowflakeOptions{Node: 1})
	if err != nil {
		t.Fatalf("NewSnowflake() error = %v", err)
	}
	seen := make(map[int64]struct{}, 100)
	var prev int64
	for range 100 {
		id := sf.NextID()
		if id <= prev {
			t.Fatalf("NextID() = %d, want greater than previous %d", id, prev)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NextID() returned duplicate %d", id)
		}
		seen[id] = struct{}{}
		prev = id
	}
	if _, err := NewSnowflake(SnowflakeOptions{Node: -1}); err == nil {
		t.Fatal("NewSnowflake(negative node) expected error")
	}
}

func TestSnowflakeEpochAndString(t *testing.T) {
	sf, err := NewSnowflake(SnowflakeOptions{Node: 2, EpochMillis: 1700000000000})
	if err != nil {
		t.Fatalf("NewSnowflake(custom epoch) error = %v", err)
	}
	text := sf.NextIDString()
	if text == "" {
		t.Fatal("NextIDString() returned an empty string")
	}
	if id := sf.NextID(); id <= 0 {
		t.Fatalf("NextID() = %d, want positive", id)
	}

	if _, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: -1}); err == nil {
		t.Fatal("NewSnowflake(negative epoch) expected error")
	}
	if _, err := NewSnowflake(SnowflakeOptions{Node: 1024}); err == nil {
		t.Fatal("NewSnowflake(node out of range) expected error")
	}
}

func TestSnowflakeEpochIsolation(t *testing.T) {
	now := time.Now().UnixMilli()
	customEpoch := now - 2000
	custom, err := NewSnowflake(SnowflakeOptions{Node: 1, EpochMillis: customEpoch})
	if err != nil {
		t.Fatalf("NewSnowflake(custom) error = %v", err)
	}
	def, err := NewSnowflake(SnowflakeOptions{Node: 2})
	if err != nil {
		t.Fatalf("NewSnowflake(default) error = %v", err)
	}
	customTS := (custom.NextID() >> 22) + customEpoch
	defTS := (def.NextID() >> 22) + defaultEpochMillis
	if diff := customTS - now; diff < -5000 || diff > 5000 {
		t.Fatalf("custom epoch timestamp = %d, now = %d", customTS, now)
	}
	if diff := defTS - now; diff < -5000 || diff > 5000 {
		t.Fatalf("default epoch contaminated by custom epoch: %d, now = %d", defTS, now)
	}
}

func TestSnowflakeConcurrentCreation(t *testing.T) {
	now := time.Now().UnixMilli()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			opts := SnowflakeOptions{Node: int64(i % 1024)}
			if i%2 == 0 {
				opts.EpochMillis = now - 1000
			}
			sf, err := NewSnowflake(opts)
			if err != nil {
				t.Errorf("NewSnowflake() error = %v", err)
				return
			}
			if id := sf.NextID(); id <= 0 {
				t.Errorf("NextID() = %d", id)
			}
		}(i)
	}
	wg.Wait()
}
