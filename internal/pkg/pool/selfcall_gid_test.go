package pool

import (
	"context"
	"errors"
	"testing"
	"time"
)

// 编译期锁定 v2 Pool API 契约：旧 Submit/SubmitContext/Run/Release/
// ReleaseTimeout/Tune 已移除，调用方统一迁移到以下 guarded/context API。
var (
	_ func(*Pool, context.Context, func(context.Context)) error              = (*Pool).SubmitGuarded
	_ func(*Pool, context.Context, func(context.Context) error) error        = (*Pool).RunGuarded
	_ func(*Pool, context.Context) error                                     = (*Pool).ReleaseContext
	_ func(*Pool, context.Context, time.Duration) error                      = (*Pool).ReleaseTimeoutContext
	_ func(*Pool, context.Context, int) error                                = (*Pool).TuneContext
	_ func(*ShardedPool, context.Context, func(context.Context)) error       = (*ShardedPool).SubmitGuarded
	_ func(*ShardedPool, context.Context, func(context.Context) error) error = (*ShardedPool).RunGuarded
	_ func(*ShardedPool, context.Context) error                              = (*ShardedPool).ReleaseContext
	_ func(*ShardedPool, context.Context, time.Duration) error               = (*ShardedPool).ReleaseTimeoutContext
	_ func(*ShardedPool, context.Context, int) error                         = (*ShardedPool).TuneContext
)

func TestLegacySelfCallDetectionDefaultDisabled(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if p.opts.LegacySelfCallDetection {
		t.Fatal("LegacySelfCallDetection default = true, want false")
	}
	if err := p.TuneContext(context.Background(), 3); err != nil {
		t.Fatalf("external TuneContext err = %v", err)
	}
	if got := p.Cap(); got != 3 {
		t.Fatalf("Cap after external TuneContext = %d, want 3", got)
	}
	if err := p.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("external ReleaseContext err = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("pool not closed by external ReleaseContext")
	}

	sp, err := NewShardedPool(Options{Size: 2, Logger: discardLogger()}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := sp.TuneContext(context.Background(), 3); err != nil {
		t.Fatalf("sharded external TuneContext err = %v", err)
	}
	if got := sp.Stats().Cap; got != 6 {
		t.Fatalf("sharded Cap after external TuneContext = %d, want 6", got)
	}
	if err := sp.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("sharded external ReleaseContext err = %v", err)
	}
	if !sp.Stats().Closed {
		t.Fatal("sharded pool not closed by external ReleaseContext")
	}
}

func TestLegacySelfCallDetectionTrueIsNoOpAndGuardedStillBlocks(t *testing.T) {
	p, err := New(Options{Size: 2, Logger: discardLogger(), LegacySelfCallDetection: true})
	if err != nil {
		t.Fatal(err)
	}
	var releaseErr, releaseTimeoutErr, tuneErr error
	if err := p.RunGuarded(context.Background(), func(ctx context.Context) error {
		releaseErr = p.ReleaseContext(ctx)
		releaseTimeoutErr = p.ReleaseTimeoutContext(ctx, time.Second)
		tuneErr = p.TuneContext(ctx, 5)
		return nil
	}); err != nil {
		t.Fatalf("RunGuarded err = %v", err)
	}
	if !errors.Is(releaseErr, ErrReleaseFromTask) {
		t.Fatalf("ReleaseContext(ctx) err = %v, want ErrReleaseFromTask", releaseErr)
	}
	if !errors.Is(releaseTimeoutErr, ErrReleaseFromTask) {
		t.Fatalf("ReleaseTimeoutContext(ctx) err = %v, want ErrReleaseFromTask", releaseTimeoutErr)
	}
	if !errors.Is(tuneErr, ErrTuneFromTask) {
		t.Fatalf("TuneContext(ctx) err = %v, want ErrTuneFromTask", tuneErr)
	}
	if p.IsClosed() || p.Cap() != 2 || p.Stats().Release != 0 {
		t.Fatalf("self-call mutated pool: closed=%v cap=%d release=%d", p.IsClosed(), p.Cap(), p.Stats().Release)
	}
	if err := p.TuneContext(context.Background(), 4); err != nil {
		t.Fatalf("external TuneContext err = %v", err)
	}
	if got := p.Cap(); got != 4 {
		t.Fatalf("Cap after external TuneContext = %d, want 4", got)
	}
	if err := p.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("external ReleaseContext err = %v", err)
	}
	if !p.IsClosed() {
		t.Fatal("pool not closed by external ReleaseContext")
	}

	sp, err := NewShardedPool(Options{Size: 2, Logger: discardLogger(), LegacySelfCallDetection: true}, 2)
	if err != nil {
		t.Fatal(err)
	}
	var shardedReleaseErr, shardedReleaseTimeoutErr, shardedTuneErr error
	if err := sp.RunGuarded(context.Background(), func(ctx context.Context) error {
		shardedReleaseErr = sp.ReleaseContext(ctx)
		shardedReleaseTimeoutErr = sp.ReleaseTimeoutContext(ctx, time.Second)
		shardedTuneErr = sp.TuneContext(ctx, 1)
		return nil
	}); err != nil {
		t.Fatalf("sharded RunGuarded err = %v", err)
	}
	if !errors.Is(shardedReleaseErr, ErrReleaseFromTask) {
		t.Fatalf("sharded ReleaseContext(ctx) err = %v, want ErrReleaseFromTask", shardedReleaseErr)
	}
	if !errors.Is(shardedReleaseTimeoutErr, ErrReleaseFromTask) {
		t.Fatalf("sharded ReleaseTimeoutContext(ctx) err = %v, want ErrReleaseFromTask", shardedReleaseTimeoutErr)
	}
	if !errors.Is(shardedTuneErr, ErrTuneFromTask) {
		t.Fatalf("sharded TuneContext(ctx) err = %v, want ErrTuneFromTask", shardedTuneErr)
	}
	if sp.Stats().Closed || sp.Stats().Cap != 4 || sp.Stats().Release != 0 {
		t.Fatalf("sharded self-call mutated pool: %+v", sp.Stats())
	}
	if err := sp.TuneContext(context.Background(), 3); err != nil {
		t.Fatalf("sharded external TuneContext err = %v", err)
	}
	if got := sp.Stats().Cap; got != 6 {
		t.Fatalf("sharded Cap after external TuneContext = %d, want 6", got)
	}
	if err := sp.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("sharded external ReleaseContext err = %v", err)
	}
	if !sp.Stats().Closed {
		t.Fatal("sharded pool not closed by external ReleaseContext")
	}
}
