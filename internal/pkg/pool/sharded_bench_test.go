package pool

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkShardedPoolSubmit(b *testing.B) {
	for _, shards := range []int{1, 2, 8, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			p, err := NewShardedPool(Options{Size: 4, Logger: discardLogger()}, shards)
			if err != nil {
				b.Fatal(err)
			}
			defer p.ReleaseTimeoutContext(context.Background(), time.Second)
			done := make(chan struct{}, 1)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := p.SubmitGuarded(context.Background(), func(context.Context) {
					select {
					case done <- struct{}{}:
					default:
					}
				}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			_ = done
		})
	}
}
