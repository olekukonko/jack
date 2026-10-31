package jack

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLRUPutGetDelete(t *testing.T) {
	c := NewLRU[string, int](2)

	if _, ok := c.Get("missing"); ok {
		t.Fatal("expected a miss on an empty cache")
	}
	if evicted := c.Put("a", 1); evicted {
		t.Fatal("the first insert must not evict")
	}
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("expected 1, got %d (ok=%v)", v, ok)
	}
	if !c.Has("a") {
		t.Fatal("expected Has to report the key")
	}

	if !c.Delete("a") {
		t.Fatal("expected Delete to report the key")
	}
	if c.Delete("a") {
		t.Fatal("expected the second Delete to report false")
	}
	if c.Len() != 0 {
		t.Fatalf("expected an empty cache, got %d entries", c.Len())
	}
}

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	var evicted []string
	c := NewLRU[string, int](2, LRUWithOnEvict[string, int](
		func(k string, v int, why EvictReason) {
			evicted = append(evicted, k+":"+why.String())
		}))

	c.Put("a", 1)
	c.Put("b", 2)
	c.Get("a") // a becomes most recently used

	if got := c.Put("c", 3); !got {
		t.Fatal("expected the insert to evict")
	}

	if _, ok := c.Get("b"); ok {
		t.Fatal("expected b to be evicted as least recently used")
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("expected a to survive")
	}
	if _, ok := c.Get("c"); !ok {
		t.Fatal("expected c to be present")
	}
	if len(evicted) != 1 || evicted[0] != "b:lru" {
		t.Fatalf("expected [b:lru], got %v", evicted)
	}
	if got := c.Metrics().Evictions.Load(); got != 1 {
		t.Fatalf("expected 1 eviction, got %d", got)
	}
}

func TestLRUUpdateDoesNotEvict(t *testing.T) {
	c := NewLRU[string, int](2)
	c.Put("a", 1)
	c.Put("b", 2)

	if evicted := c.Put("a", 10); evicted {
		t.Fatal("updating an existing key must not evict")
	}
	if v, _ := c.Get("a"); v != 10 {
		t.Fatalf("expected the updated value 10, got %d", v)
	}
	if got := c.Len(); got != 2 {
		t.Fatalf("expected 2 entries, got %d", got)
	}
	if got := c.Metrics().Inserts.Load(); got != 2 {
		t.Fatalf("expected 2 inserts, got %d", got)
	}
}

func TestLRUPeekDoesNotPromote(t *testing.T) {
	c := NewLRU[string, int](2)
	c.Put("a", 1)
	c.Put("b", 2)

	if v, ok := c.Peek("a"); !ok || v != 1 {
		t.Fatalf("expected 1, got %d (ok=%v)", v, ok)
	}
	c.Put("c", 3) // should still evict a, because Peek did not refresh it

	if _, ok := c.Get("a"); ok {
		t.Fatal("expected Peek not to protect a from eviction")
	}
	if _, ok := c.Get("b"); !ok {
		t.Fatal("expected b to survive")
	}
}

func TestLRUTTLExpiry(t *testing.T) {
	var reasons []EvictReason
	c := NewLRU[string, int](10,
		LRUWithTTL[string, int](20*time.Millisecond),
		LRUWithOnEvict[string, int](func(_ string, _ int, why EvictReason) {
			reasons = append(reasons, why)
		}),
	)

	c.Put("a", 1)
	if _, ok := c.Get("a"); !ok {
		t.Fatal("expected the fresh entry to be present")
	}

	time.Sleep(40 * time.Millisecond)

	if _, ok := c.Get("a"); ok {
		t.Fatal("expected the entry to expire")
	}
	if got := c.Metrics().Expirations.Load(); got != 1 {
		t.Fatalf("expected 1 expiration, got %d", got)
	}
	if len(reasons) != 1 || reasons[0] != EvictTTL {
		t.Fatalf("expected an EvictTTL callback, got %v", reasons)
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("expected the expired entry to be removed, got %d", got)
	}

	// Peek must also expire entries.
	c.Put("b", 2)
	time.Sleep(40 * time.Millisecond)
	if _, ok := c.Peek("b"); ok {
		t.Fatal("expected Peek to report the expired entry as missing")
	}
}

// TestLRUEvictCallbackRunsOutsideLock is the important behavioural guarantee:
// a callback may call back into the cache without deadlocking.
func TestLRUEvictCallbackRunsOutsideLock(t *testing.T) {
	var calls atomic.Int32
	var c *LRU[string, int]

	c = NewLRU[string, int](1, LRUWithOnEvict[string, int](func(k string, _ int, _ EvictReason) {
		calls.Add(1)
		_ = c.Len()      // would deadlock if invoked under the lock
		_ = c.Keys()     // ditto
		c.Delete("none") // ditto
	}))

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Put("a", 1)
		c.Put("b", 2) // evicts a -> callback runs
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("eviction callback deadlocked on the cache lock")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 callback, got %d", got)
	}
}

func TestLRUDeleteAndClearReasons(t *testing.T) {
	var reasons []string
	c := NewLRU[string, int](10, LRUWithOnEvict[string, int](
		func(k string, _ int, why EvictReason) { reasons = append(reasons, k+":"+why.String()) }))

	c.Put("a", 1)
	c.Delete("a")
	if len(reasons) != 1 || reasons[0] != "a:deleted" {
		t.Fatalf("expected [a:deleted], got %v", reasons)
	}
	if got := c.Metrics().Deletes.Load(); got != 1 {
		t.Fatalf("expected 1 delete, got %d", got)
	}

	reasons = nil
	c.Put("b", 2)
	c.Put("c", 3)
	c.Clear()
	if len(reasons) != 2 {
		t.Fatalf("expected 2 clear callbacks, got %v", reasons)
	}
	for _, r := range reasons {
		if r[len(r)-7:] != "cleared" {
			t.Fatalf("expected cleared reasons, got %v", reasons)
		}
	}
	if c.Len() != 0 {
		t.Fatalf("expected an empty cache after Clear, got %d", c.Len())
	}
}

func TestLRUKeysRangeAndCapacity(t *testing.T) {
	c := NewLRU[string, int](3)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)
	c.Get("a") // a, c, b from most to least recent

	if got := c.Keys(); len(got) != 3 || got[0] != "a" || got[2] != "b" {
		t.Fatalf("expected [a c b], got %v", got)
	}
	if got := c.Cap(); got != 3 {
		t.Fatalf("expected capacity 3, got %d", got)
	}

	var seen []string
	c.Range(func(k string, v int) bool {
		seen = append(seen, k)
		return len(seen) < 2 // stop early
	})
	if len(seen) != 2 || seen[0] != "a" || seen[1] != "c" {
		t.Fatalf("expected [a c], got %v", seen)
	}

	// A non-positive capacity is treated as 1.
	if got := NewLRU[string, int](0).Cap(); got != 1 {
		t.Fatalf("expected capacity floor of 1, got %d", got)
	}
	one := NewLRU[string, int](0)
	one.Put("x", 1)
	if evicted := one.Put("y", 2); !evicted {
		t.Fatal("expected the single-slot cache to evict")
	}
}

func TestLRUMetrics(t *testing.T) {
	c := NewLRU[string, int](2)
	c.Put("a", 1)
	c.Get("a")
	c.Get("a")
	c.Get("missing")

	m := c.Metrics()
	if got := m.Hits.Load(); got != 2 {
		t.Fatalf("expected 2 hits, got %d", got)
	}
	if got := m.Misses.Load(); got != 1 {
		t.Fatalf("expected 1 miss, got %d", got)
	}
	if got := m.Inserts.Load(); got != 1 {
		t.Fatalf("expected 1 insert, got %d", got)
	}
}

func TestEvictReasonString(t *testing.T) {
	cases := map[EvictReason]string{
		EvictLRU:        "lru",
		EvictTTL:        "ttl",
		EvictDeleted:    "deleted",
		EvictCleared:    "cleared",
		EvictReason(99): "unknown",
	}
	for reason, want := range cases {
		if got := reason.String(); got != want {
			t.Fatalf("EvictReason(%d).String() = %q, want %q", reason, got, want)
		}
	}
}

func TestLRUConcurrentAccess(t *testing.T) {
	var evictions atomic.Int64
	c := NewLRU[int, int](64, LRUWithOnEvict[int, int](
		func(int, int, EvictReason) { evictions.Add(1) }))

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				key := (g*500 + i) % 256
				c.Put(key, i)
				c.Get(key)
				c.Peek(key)
				_ = c.Has(key)
				if i%50 == 0 {
					c.Delete(key)
				}
				_ = c.Len()
				_ = c.Keys()
				c.Range(func(int, int) bool { return true })
			}
		}(g)
	}
	wg.Wait()

	if got := c.Len(); got > c.Cap() {
		t.Fatalf("cache exceeded capacity: %d > %d", got, c.Cap())
	}
	// Everything inserted beyond capacity must have been accounted for.
	if evictions.Load() == 0 && c.Metrics().Evictions.Load() == 0 {
		t.Fatal("expected capacity evictions under a 256-key workload in a 64-slot cache")
	}
}

func BenchmarkLRUGet(b *testing.B) {
	c := NewLRU[int, int](1024)
	for i := 0; i < 1024; i++ {
		c.Put(i, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(i & 1023)
	}
}

func BenchmarkLRUPut(b *testing.B) {
	c := NewLRU[int, int](1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Put(i&1023, i)
	}
}

func TestLRUGetOrLoadCachesResult(t *testing.T) {
	c := NewLRU[string, int](4)
	var calls atomic.Int32
	load := func(context.Context) (int, error) {
		calls.Add(1)
		return 42, nil
	}

	v, hit, err := c.GetOrLoad(context.Background(), "k", load)
	if err != nil || hit || v != 42 {
		t.Fatalf("expected a fresh load, got v=%d hit=%v err=%v", v, hit, err)
	}

	v, hit, err = c.GetOrLoad(context.Background(), "k", load)
	if err != nil || !hit || v != 42 {
		t.Fatalf("expected a cache hit, got v=%d hit=%v err=%v", v, hit, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected the loader to run once, got %d", got)
	}
	if got := c.Metrics().Loads.Load(); got != 1 {
		t.Fatalf("expected Loads=1, got %d", got)
	}
}

// TestLRUGetOrLoadCoalescesConcurrentCallers verifies the singleflight property.
func TestLRUGetOrLoadCoalescesConcurrentCallers(t *testing.T) {
	c := NewLRU[string, int](4)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	load := func(context.Context) (int, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return 7, nil
	}

	const callers = 8
	var wg sync.WaitGroup
	results := make([]int, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, _, err := c.GetOrLoad(context.Background(), "key", load)
			if err != nil {
				t.Errorf("GetOrLoad: %v", err)
			}
			results[i] = v
		}(i)
	}

	<-started
	waitForCondition(t, time.Second, func() bool {
		return c.Metrics().LoadCoalesced.Load() >= callers-1
	}, "expected waiters to join the in-flight load")
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected exactly one load, got %d", got)
	}
	for i, v := range results {
		if v != 7 {
			t.Fatalf("caller %d got %d, want 7", i, v)
		}
	}
}

func TestLRUGetOrLoadErrorIsNotCached(t *testing.T) {
	c := NewLRU[string, int](4)
	wantErr := errors.New("load failed")

	if _, _, err := c.GetOrLoad(context.Background(), "k", func(context.Context) (int, error) {
		return 0, wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
	if _, ok := c.Get("k"); ok {
		t.Fatal("a failed load must not be cached")
	}
	if got := c.Metrics().LoadErrors.Load(); got != 1 {
		t.Fatalf("expected LoadErrors=1, got %d", got)
	}

	// The next call retries the loader.
	v, hit, err := c.GetOrLoad(context.Background(), "k", func(context.Context) (int, error) { return 5, nil })
	if err != nil || hit || v != 5 {
		t.Fatalf("expected a successful reload, got v=%d hit=%v err=%v", v, hit, err)
	}
	if _, ok := c.Get("k"); !ok {
		t.Fatal("expected the successful value to be cached")
	}
}

func TestLRUGetOrLoadWaiterHonoursContext(t *testing.T) {
	c := NewLRU[string, int](4)
	started := make(chan struct{})
	release := make(chan struct{})

	go func() {
		_, _, _ = c.GetOrLoad(context.Background(), "k", func(context.Context) (int, error) {
			close(started)
			<-release
			return 1, nil
		})
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) {
		t.Error("a waiter must not run the loader")
		return 2, nil
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	close(release)
}

func TestLRUGetOrLoadRecoversPanics(t *testing.T) {
	c := NewLRU[string, int](4)

	_, _, err := c.GetOrLoad(context.Background(), "k", func(context.Context) (int, error) {
		panic("loader exploded")
	})
	cp, ok := err.(*CaughtPanic)
	if !ok || cp.Value != "loader exploded" {
		t.Fatalf("expected a CaughtPanic, got %T: %v", err, err)
	}

	// The in-flight entry must be cleared so later calls can proceed.
	v, _, err := c.GetOrLoad(context.Background(), "k", func(context.Context) (int, error) { return 3, nil })
	if err != nil || v != 3 {
		t.Fatalf("expected the cache to recover, got v=%d err=%v", v, err)
	}
}

func TestLRUGetOrLoadNilLoaderAndContext(t *testing.T) {
	c := NewLRU[string, int](1)
	if _, _, err := c.GetOrLoad(context.Background(), "k", nil); !errors.Is(err, ErrLRUNilLoader) {
		t.Fatalf("expected ErrLRUNilLoader, got %v", err)
	}
	// A nil context behaves like context.Background().
	if _, _, err := c.GetOrLoad(nil, "k", func(context.Context) (int, error) { return 1, nil }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestLRUGetOrLoadCancelledContext makes sure an already-cancelled caller does
// not start a load whose result nobody can use.
func TestLRUGetOrLoadCancelledContext(t *testing.T) {
	c := NewLRU[string, int](4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var calls atomic.Int32
	_, hit, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) {
		calls.Add(1)
		return 1, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if hit {
		t.Fatal("expected a cache miss")
	}
	if calls.Load() != 0 {
		t.Fatalf("expected the loader not to run, got %d calls", calls.Load())
	}
	if _, ok := c.Get("k"); ok {
		t.Fatal("expected nothing to be cached")
	}
}

// TestLRUPutAtCapacityEvictsExactlyOne guards the single-victim fast path: a
// cache never shrinks below its capacity, so each insert evicts at most one
// entry and Put has to report it.
func TestLRUPutAtCapacityEvictsExactlyOne(t *testing.T) {
	var evicted []EvictReason
	c := NewLRU[int, int](2, LRUWithOnEvict[int, int](
		func(_ int, _ int, reason EvictReason) { evicted = append(evicted, reason) }))

	c.Put(1, 1)
	c.Put(2, 2)
	if got := c.Put(3, 3); !got {
		t.Fatal("expected the insert at capacity to evict")
	}
	if len(evicted) != 1 || evicted[0] != EvictLRU {
		t.Fatalf("expected exactly one LRU eviction, got %v", evicted)
	}
	if c.Len() != 2 || c.Cap() != 2 {
		t.Fatalf("expected the cache to stay at capacity, got len=%d cap=%d", c.Len(), c.Cap())
	}
}
