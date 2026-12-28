package broadcast

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNormalizeConfig(t *testing.T) {
	def := NormalizeConfig(0, 0, 0, 0, 0, 0, 0)
	if def.Workers != 4 || def.QueueSize != 1024 || def.QueueBytes != 64*1024*1024 ||
		def.MaxSpaces != 64 || def.MaxErrorSamples != 64 || def.AuthWorkers != 4 || def.AuthTimeout != 2*time.Second {
		t.Fatalf("defaults=%+v", def)
	}
	custom := NormalizeConfig(8, 2048, 1<<20, 128, 32, 2, 3)
	if custom.Workers != 8 || custom.QueueSize != 2048 || custom.QueueBytes != 1<<20 ||
		custom.MaxSpaces != 128 || custom.MaxErrorSamples != 32 || custom.AuthWorkers != 2 || custom.AuthTimeout != 3*time.Second {
		t.Fatalf("custom=%+v", custom)
	}
	clamped := NormalizeConfig(100, 1<<30, int64(1)<<40, 1<<30, 1<<30, 100, 100)
	if clamped.Workers != MaxWorkers || clamped.QueueSize != MaxQueueSize || clamped.QueueBytes != MaxQueueBytes ||
		clamped.MaxSpaces != MaxMaxSpaces || clamped.MaxErrorSamples != MaxMaxErrorSamples ||
		clamped.AuthWorkers != MaxAuthWorkers || clamped.AuthTimeout != time.Duration(MaxAuthTimeoutSeconds)*time.Second {
		t.Fatalf("clamped=%+v", clamped)
	}
}

func TestNormalizeBatchSize(t *testing.T) {
	if got := NormalizeBatchSize(0); got != DefaultBatchSize {
		t.Fatalf("zero batch size = %d, want %d", got, DefaultBatchSize)
	}
	if got := NormalizeBatchSize(-3); got != DefaultBatchSize {
		t.Fatalf("negative batch size = %d, want %d", got, DefaultBatchSize)
	}
	if got := NormalizeBatchSize(8); got != 8 {
		t.Fatalf("batch size 8 = %d", got)
	}
	if got := NormalizeBatchSize(MaxBatchSize + 10); got != MaxBatchSize {
		t.Fatalf("clamped batch size = %d, want %d", got, MaxBatchSize)
	}
}

func TestShardForClient(t *testing.T) {
	if ShardForClient(1, 0) != 0 || ShardForClient(1, 1) != 0 {
		t.Fatal("shards <= 1 should return 0")
	}
	if got := ShardForClient(42, 8); got < 0 || got >= 8 {
		t.Fatalf("shard out of range: %d", got)
	}
}

type panicCtx struct{ context.Context }

func (panicCtx) Err() error { panic("ctx panic") }

func TestSnapshotContextErr(t *testing.T) {
	if err, perr := SnapshotContextErr(nil); err != nil || perr != nil {
		t.Fatalf("nil ctx = %v/%v", err, perr)
	}
	if err, perr := SnapshotContextErr(context.Background()); err != nil || perr != nil {
		t.Fatalf("background ctx = %v/%v", err, perr)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err, perr := SnapshotContextErr(canceled); !errors.Is(err, context.Canceled) || perr != nil {
		t.Fatalf("canceled ctx = %v/%v", err, perr)
	}
	if err, perr := SnapshotContextErr(panicCtx{Context: context.Background()}); err != nil || perr == nil {
		t.Fatalf("panic ctx = %v/%v", err, perr)
	}
}
