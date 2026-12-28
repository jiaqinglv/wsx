package pool

import (
	"context"
	"testing"
)

func TestPoolTaskContextPoolBranches(t *testing.T) {
	if TaskContextPool(nil) != nil { //nolint:staticcheck
		t.Fatal("TaskContextPool(nil) != nil")
	}
	if TaskContextPool(context.Background()) != nil {
		t.Fatal("TaskContextPool(Background) != nil")
	}
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.ReleaseContext(context.Background())

	zeroGuard := &taskGuard{pool: p, id: 0}
	zeroGuard.active.Store(true)
	zeroCtx := context.WithValue(context.Background(), taskGuardContextKey{}, zeroGuard)
	if TaskContextPool(zeroCtx) != nil {
		t.Fatal("TaskContextPool(zero-id guard) != nil")
	}

	escaped := make(chan context.Context, 1)
	if err := p.RunGuarded(context.Background(), func(ctx context.Context) error {
		if _, ok := ctx.Value(taskGuardContextKey{}).(*taskGuard); !ok {
			return context.Canceled
		}
		if got := TaskContextPool(ctx); got != p {
			t.Fatalf("TaskContextPool(active ctx) = %p, want %p", got, p)
		}
		escaped <- ctx
		return nil
	}); err != nil {
		t.Fatalf("RunGuarded: %v", err)
	}
	if TaskContextPool(<-escaped) != nil {
		t.Fatal("TaskContextPool(escaped ctx) != nil after task end")
	}
}
