package jack

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkLRUGetHitNoTTL(b *testing.B) {
	c := NewLRU[int, int](1024, LRUWithTTL[int, int](0))
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(i & 1023)
	}
}

func BenchmarkLRUGetHitWithTTL(b *testing.B) {
	c := NewLRU[int, int](1024, LRUWithTTL[int, int](time.Minute))
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(i & 1023)
	}
}

func BenchmarkLRUGetMiss(b *testing.B) {
	c := NewLRU[int, int](1024)
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(-1)
	}
}

// BenchmarkLRUPutEviction keeps the cache full so every insert evicts.
func BenchmarkLRUPutEviction(b *testing.B) {
	c := NewLRU[int, int](1024)
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Put(i+1024, i)
	}
}

func BenchmarkLRUGetOrLoadHit(b *testing.B) {
	c := NewLRU[int, int](1024)
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}
	load := func(context.Context) (int, error) { return 0, nil }
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _ = c.GetOrLoad(ctx, i&1023, load)
	}
}

func BenchmarkLRUGetParallel(b *testing.B) {
	c := NewLRU[int, int](4096)
	for i := 0; i < 4096; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Get(i & 4095)
			i++
		}
	})
}

func BenchmarkLRUCollectMetrics(b *testing.B) {
	c := NewLRU[int, int](1024)
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.CollectMetrics(func(MetricSample) {})
	}
}

// BenchmarkLRUChurn measures a tight loop mixing hits and misses, the pattern
// that makes unconditional per-operation instrumentation expensive.
func BenchmarkLRUChurn(b *testing.B) {
	for _, keys := range []int{64, 1024} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			c := NewLRU[int, int](keys)
			for i := 0; i < keys; i++ {
				c.Put(i, i)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok := c.Get(i % keys); !ok {
					c.Put(i%keys, i)
				}
			}
		})
	}
}
