package pool

import (
	"context"
	"errors"
	"testing"

	"github.com/panjf2000/ants/v2"
)

func TestCov100PoolEdgeBranches(t *testing.T) {
	// submit 中返回过载后检测到池已关闭。
	var p *Pool
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error {
		p.closeAdmission()
		return ants.ErrPoolOverload
	}
	var err error
	p, err = newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("Submit closed during overload err = %v", err)
	}
	p.ReleaseContext(context.Background())

	// Tune 在关闭状态下直接返回。
	p2, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	p2.ReleaseContext(context.Background())
	p2.TuneContext(context.Background(), 4)

	// waitActive 在 ctx 取消分支返回取消错误（active 仍非零）。
	p3, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	p3.mu.Lock()
	p3.active = 1
	p3.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p3.waitActive(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitActive(canceled active>0) err = %v, want context.Canceled", err)
	}
	p3.mu.Lock()
	p3.active = 0
	p3.mu.Unlock()
	p3.ReleaseContext(context.Background())

	// ReleaseTimeout(timeout<=0) 分支。
	p4, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := p4.ReleaseTimeoutContext(context.Background(), 0); err != nil {
		t.Fatalf("ReleaseTimeout(0) err = %v", err)
	}
}
