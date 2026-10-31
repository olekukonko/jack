package jack

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// ErrLRUNilLoader is returned by GetOrLoad when no loader is supplied.
var ErrLRUNilLoader = errors.New("jack: lru loader is nil")

// EvictReason explains why an entry left an LRU cache.
type EvictReason int

const (
	// EvictLRU means the entry was the least recently used one when the cache
	// was full.
	EvictLRU EvictReason = iota
	// EvictTTL means the entry outlived its TTL and was removed lazily on access.
	EvictTTL
	// EvictDeleted means the caller removed the entry with Delete.
	EvictDeleted
	// EvictCleared means the cache was emptied with Clear.
	EvictCleared
)

// String returns a human-readable label for the eviction reason.
func (r EvictReason) String() string {
	switch r {
	case EvictLRU:
		return "lru"
	case EvictTTL:
		return "ttl"
	case EvictDeleted:
		return "deleted"
	case EvictCleared:
		return "cleared"
	default:
		return "unknown"
	}
}

// LRUMetrics tracks cache activity.
type LRUMetrics struct {
	Hits          atomic.Uint64
	Misses        atomic.Uint64
	Inserts       atomic.Uint64
	Evictions     atomic.Uint64 // capacity-driven removals
	Expirations   atomic.Uint64 // TTL-driven removals
	Deletes       atomic.Uint64 // explicit removals
	Loads         atomic.Uint64 // GetOrLoad calls that executed the loader
	LoadErrors    atomic.Uint64 // loader failures
	LoadCoalesced atomic.Uint64 // waiters that joined an in-flight load
}

// LRUOption configures an LRU cache.
type LRUOption[K comparable, V any] func(*lruConfig[K, V])

type lruConfig[K comparable, V any] struct {
	onEvict func(key K, val V, reason EvictReason)
	ttl     time.Duration
}

// LRUWithOnEvict registers a callback invoked whenever an entry leaves the cache
// (capacity, TTL, Delete or Clear). The callback runs after the cache lock is
// released, so it may safely call back into the cache.
func LRUWithOnEvict[K comparable, V any](fn func(key K, val V, reason EvictReason)) LRUOption[K, V] {
	return func(c *lruConfig[K, V]) { c.onEvict = fn }
}

// LRUWithTTL expires entries after ttl. Expiry is lazy: an expired entry is
// removed the next time it is read, or when the cache is otherwise touched.
// Len() and Keys() may therefore report entries that are already stale; use
// Peek/Get when freshness matters. Non-positive values disable TTL.
func LRUWithTTL[K comparable, V any](ttl time.Duration) LRUOption[K, V] {
	return func(c *lruConfig[K, V]) { c.ttl = ttl }
}

// lruEntry is a node of the intrusive recency list. Keeping the links inside the
// entry (instead of container/list) turns every insert into a single allocation
// instead of two, which matters on the hot path of a cache.
type lruEntry[K comparable, V any] struct {
	key    K
	val    V
	expiry time.Time // zero when the cache has no TTL
	prev   *lruEntry[K, V]
	next   *lruEntry[K, V]
}

// pendingEvict carries an entry out of the locked region so callbacks can run
// without the cache lock held.
type pendingEvict[K comparable, V any] struct {
	key    K
	val    V
	reason EvictReason
}

// LRU is a bounded, thread-safe least-recently-used cache with optional TTL and
// eviction callbacks.
//
// Capacity is a hard bound: when a new key would exceed it, the least recently
// used entry is evicted. Unlike a TTL-only store (see Reaper), memory is bounded
// even if keys are never touched again, which makes it suitable for hot-path
// caches in long-running services.
//
// Reads mutate the recency list, so they serialise on a single mutex: this is a
// small, predictable cache, not a sharded one. If profiling shows lock
// contention in your workload, partition the keyspace across several LRUs (or
// use KeyedLocker to serialise per key) instead of expecting one instance to
// scale linearly with cores.
//
//	var cache = jack.NewLRU[string, *User](10_000,
//		jack.LRUWithTTL[string, *User](5*time.Minute),
//		jack.LRUWithOnEvict[string, *User](func(k string, v *User, why jack.EvictReason) {
//			log.Debug("evict", k, why)
//		}),
//	)
//
//	v, ok := cache.Get("user:42")
type LRU[K comparable, V any] struct {
	mu       sync.Mutex
	capacity int
	ttl      time.Duration
	onEvict  func(K, V, EvictReason)
	head     *lruEntry[K, V] // most recently used
	tail     *lruEntry[K, V] // least recently used
	size     int
	items    map[K]*lruEntry[K, V]
	inflight map[K]*lruLoad[V]
	metrics  *LRUMetrics
}

// lruLoad tracks one in-flight loader so concurrent GetOrLoad callers for the
// same key share a single execution.
type lruLoad[V any] struct {
	done chan struct{}
	val  V
	err  error
}

// NewLRU creates a cache holding at most capacity entries.
// A non-positive capacity is treated as 1.
func NewLRU[K comparable, V any](capacity int, opts ...LRUOption[K, V]) *LRU[K, V] {
	if capacity <= 0 {
		capacity = 1
	}
	cfg := lruConfig[K, V]{}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &LRU[K, V]{
		capacity: capacity,
		ttl:      cfg.ttl,
		onEvict:  cfg.onEvict,
		items:    make(map[K]*lruEntry[K, V], capacity),
		metrics:  &LRUMetrics{},
	}
}

// Metrics returns the cache's activity counters.
func (c *LRU[K, V]) Metrics() *LRUMetrics { return c.metrics }

// Cap returns the maximum number of entries the cache will hold.
func (c *LRU[K, V]) Cap() int { return c.capacity }

// Len returns the number of entries currently stored, including any entries
// whose TTL has elapsed but which have not been read since.
func (c *LRU[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

// Get returns the value for key and marks it as most recently used.
func (c *LRU[K, V]) Get(key K) (V, bool) {
	var zero V
	c.mu.Lock()
	entry, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		c.metrics.Misses.Add(1)
		return zero, false
	}
	if c.staleLocked(entry) {
		evicted := c.removeLocked(entry, EvictTTL)
		c.mu.Unlock()
		c.metrics.Expirations.Add(1)
		c.metrics.Misses.Add(1)
		c.fireOne(evicted)
		return zero, false
	}
	c.moveToFrontLocked(entry)
	val := entry.val
	c.mu.Unlock()
	c.metrics.Hits.Add(1)
	return val, true
}

// Peek returns the value for key without changing its recency or residency.
// Expired entries are reported as missing (and removed).
func (c *LRU[K, V]) Peek(key K) (V, bool) {
	var zero V
	c.mu.Lock()
	entry, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		c.metrics.Misses.Add(1)
		return zero, false
	}
	if c.staleLocked(entry) {
		evicted := c.removeLocked(entry, EvictTTL)
		c.mu.Unlock()
		c.metrics.Expirations.Add(1)
		c.metrics.Misses.Add(1)
		c.fireOne(evicted)
		return zero, false
	}
	val := entry.val
	c.mu.Unlock()
	c.metrics.Hits.Add(1)
	return val, true
}

// Has reports whether key is present and fresh, without affecting recency.
func (c *LRU[K, V]) Has(key K) bool {
	_, ok := c.Peek(key)
	return ok
}

// Put stores val under key, marking it most recently used, and returns true if
// the insertion forced an eviction. Updating an existing key never evicts.
func (c *LRU[K, V]) Put(key K, val V) bool {
	c.mu.Lock()
	if entry, ok := c.items[key]; ok {
		entry.val = val
		entry.expiry = c.expiryLocked()
		c.moveToFrontLocked(entry)
		c.mu.Unlock()
		return false
	}

	entry := &lruEntry[K, V]{key: key, val: val}
	if c.ttl > 0 {
		entry.expiry = time.Now().Add(c.ttl)
	}
	c.items[key] = entry
	c.pushFrontLocked(entry)
	c.metrics.Inserts.Add(1)

	// Capacity never grows, so at most one entry can be evicted per insert; keep
	// the victim on the stack instead of allocating a slice per Put.
	var victim pendingEvict[K, V]
	evicted := false
	if c.size > c.capacity && c.tail != nil {
		victim = c.removeLocked(c.tail, EvictLRU)
		evicted = true
		c.metrics.Evictions.Add(1)
	}
	c.mu.Unlock()

	if evicted {
		c.fireOne(victim)
	}
	return evicted
}

// Delete removes key and reports whether it was present.
func (c *LRU[K, V]) Delete(key K) bool {
	c.mu.Lock()
	entry, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		return false
	}
	evicted := c.removeLocked(entry, EvictDeleted)
	c.mu.Unlock()

	c.metrics.Deletes.Add(1)
	c.fireOne(evicted)
	return true
}

// Clear removes every entry.
func (c *LRU[K, V]) Clear() {
	c.mu.Lock()
	evicted := make([]pendingEvict[K, V], 0, c.size)
	for e := c.head; e != nil; e = e.next {
		evicted = append(evicted, pendingEvict[K, V]{key: e.key, val: e.val, reason: EvictCleared})
	}
	c.head, c.tail, c.size = nil, nil, 0
	c.items = make(map[K]*lruEntry[K, V], c.capacity)
	c.mu.Unlock()

	c.fire(evicted)
}

// Keys returns the cached keys ordered from most to least recently used.
func (c *LRU[K, V]) Keys() []K {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]K, 0, c.size)
	for e := c.head; e != nil; e = e.next {
		out = append(out, e.key)
	}
	return out
}

// Range calls fn for each entry from most to least recently used.
// Iteration stops early when fn returns false. fn runs with the cache unlocked,
// so it may call back into the cache.
func (c *LRU[K, V]) Range(fn func(key K, val V) bool) {
	type pair struct {
		key K
		val V
	}

	c.mu.Lock()
	snapshot := make([]pair, 0, c.size)
	for e := c.head; e != nil; e = e.next {
		snapshot = append(snapshot, pair{key: e.key, val: e.val})
	}
	c.mu.Unlock()

	for _, p := range snapshot {
		if !fn(p.key, p.val) {
			return
		}
	}
}

// expiryLocked returns the absolute expiry for a new entry, or the zero time.
// It only reads the clock when a TTL is configured.
func (c *LRU[K, V]) expiryLocked() time.Time {
	if c.ttl <= 0 {
		return time.Time{}
	}
	return time.Now().Add(c.ttl)
}

// staleLocked reports whether entry has outlived its TTL. Caller holds the lock.
func (c *LRU[K, V]) staleLocked(entry *lruEntry[K, V]) bool {
	return c.ttl > 0 && !entry.expiry.IsZero() && time.Now().After(entry.expiry)
}

// removeLocked unlinks entry and returns the eviction record. Caller holds the lock.
func (c *LRU[K, V]) removeLocked(entry *lruEntry[K, V], reason EvictReason) pendingEvict[K, V] {
	c.unlinkLocked(entry)
	delete(c.items, entry.key)
	return pendingEvict[K, V]{key: entry.key, val: entry.val, reason: reason}
}

// pushFrontLocked inserts entry as the most recently used one. Caller holds the lock.
func (c *LRU[K, V]) pushFrontLocked(entry *lruEntry[K, V]) {
	entry.prev, entry.next = nil, c.head
	if c.head != nil {
		c.head.prev = entry
	} else {
		c.tail = entry
	}
	c.head = entry
	c.size++
}

// moveToFrontLocked marks entry as the most recently used one. Caller holds the lock.
func (c *LRU[K, V]) moveToFrontLocked(entry *lruEntry[K, V]) {
	if c.head == entry {
		return
	}
	c.unlinkLocked(entry)
	entry.prev, entry.next = nil, c.head
	c.head.prev = entry
	c.head = entry
	c.size++
}

// unlinkLocked removes entry from the recency list. Caller holds the lock.
func (c *LRU[K, V]) unlinkLocked(entry *lruEntry[K, V]) {
	if entry.prev != nil {
		entry.prev.next = entry.next
	} else {
		c.head = entry.next
	}
	if entry.next != nil {
		entry.next.prev = entry.prev
	} else {
		c.tail = entry.prev
	}
	entry.prev, entry.next = nil, nil
	c.size--
}

// fireOne invokes the eviction callback outside the cache lock.
func (c *LRU[K, V]) fireOne(evicted pendingEvict[K, V]) {
	if c.onEvict != nil {
		c.onEvict(evicted.key, evicted.val, evicted.reason)
	}
}

// fire invokes the eviction callback outside the cache lock.
func (c *LRU[K, V]) fire(evicted []pendingEvict[K, V]) {
	if c.onEvict == nil {
		return
	}
	for _, e := range evicted {
		c.onEvict(e.key, e.val, e.reason)
	}
}

// GetOrLoad returns the cached value for key, or calls load exactly once for
// concurrent callers and caches the successful result.
//
// The second result reports whether the value came from the cache. Waiters share
// the loader's outcome: if it fails, every waiter receives the same error and
// nothing is cached. The loader runs without the cache lock held, so it may
// perform slow I/O; each waiter's ctx only bounds its own wait.
//
//	v, hit, err := cache.GetOrLoad(ctx, "user:42", func(ctx context.Context) (*User, error) {
//		return repo.Load(ctx, 42)
//	})
func (c *LRU[K, V]) GetOrLoad(ctx context.Context, key K, load func(context.Context) (V, error)) (V, bool, error) {
	var zero V
	if load == nil {
		return zero, false, ErrLRUNilLoader
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Fast path: a fresh cached entry.
	if v, ok := c.Get(key); ok {
		return v, true, nil
	}

	c.mu.Lock()
	if c.inflight == nil {
		c.inflight = make(map[K]*lruLoad[V])
	}
	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		c.metrics.LoadCoalesced.Add(1)
		select {
		case <-call.done:
			return call.val, false, call.err
		case <-ctx.Done():
			return zero, false, ctx.Err()
		}
	}

	// Re-check the cache under the lock: another goroutine may have finished a
	// load between the fast path and here, which would otherwise load twice.
	if entry, ok := c.items[key]; ok && !c.staleLocked(entry) {
		c.moveToFrontLocked(entry)
		val := entry.val
		c.mu.Unlock()
		c.metrics.Hits.Add(1)
		return val, true, nil
	}

	// Registering an in-flight load for an already-cancelled caller would make
	// the loader run for a result nobody can use.
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		return zero, false, err
	}

	call := &lruLoad[V]{done: make(chan struct{})}
	c.inflight[key] = call
	c.mu.Unlock()

	c.metrics.Loads.Add(1)
	val, err := c.runLoader(ctx, load)
	if err != nil {
		c.metrics.LoadErrors.Add(1)
	}

	// Cache first, then drop the in-flight marker: a caller that arrives in
	// between finds the cached value instead of starting a second load.
	if err == nil {
		c.Put(key, val)
	}

	c.mu.Lock()
	delete(c.inflight, key)
	c.mu.Unlock()

	call.val, call.err = val, err
	close(call.done)
	return val, false, err
}

// runLoader executes load with panic recovery so a panicking loader cannot leave
// an in-flight entry behind forever.
func (c *LRU[K, V]) runLoader(ctx context.Context, load func(context.Context) (V, error)) (val V, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &CaughtPanic{Value: r, Stack: debug.Stack()}
		}
	}()
	return load(ctx)
}
