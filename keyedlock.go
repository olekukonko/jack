package jack

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

// defaultKeyedStripes is the number of lock stripes used when none is given.
// A power of two keeps the index computation a single mask operation.
const defaultKeyedStripes = 256

// KeyedLockerMetrics is a snapshot of a KeyedLocker's counters.
//
// Unlike the other *Metrics types in this package, the counters live per lock
// stripe (so keys that hash to different stripes never share a cache line) and
// are summed when Metrics is called. The returned values describe the moment of
// the call; they do not update afterwards.
type KeyedLockerMetrics struct {
	Locks             atomic.Uint64 // successful acquisitions
	Unlocks           atomic.Uint64 // releases
	Contended         atomic.Uint64 // acquisitions that had to wait
	Rejected          atomic.Uint64 // TryLock failures or cancelled waits
	UnbalancedUnlocks atomic.Uint64 // unlocks of an already-free stripe
}

// keyedStripePad keeps each stripe's counters on their own cache line. Without
// it, a tight loop of Lock/Unlock on independent keys serialises on the shared
// metric cache line instead of scaling with cores (measured: ~3x slower).
const keyedStripePad = 64

// keyedStripe is one lock stripe: an independent token channel plus its own
// counters.
type keyedStripe struct {
	free chan struct{} // capacity 1; a token means "free"

	locks      atomic.Uint64
	unlocks    atomic.Uint64
	contended  atomic.Uint64
	rejected   atomic.Uint64
	unbalanced atomic.Uint64

	_ [keyedStripePad - 8 - 5*8]byte
}

// KeyedLockerOption configures a KeyedLocker.
type KeyedLockerOption func(*keyedLockerConfig)

type keyedLockerConfig struct {
	stripes int
}

// KeyedLockerWithStripes sets the number of lock stripes (rounded up to the
// next power of two). More stripes reduce false sharing between unrelated keys
// at the cost of memory: each stripe is a channel plus its own cache-line of
// counters, so budget roughly 100 bytes per stripe. Non-positive values are
// ignored.
func KeyedLockerWithStripes(n int) KeyedLockerOption {
	return func(c *keyedLockerConfig) {
		if n > 0 {
			c.stripes = n
		}
	}
}

// KeyedLocker provides mutual exclusion per key using a fixed set of stripes.
//
// It solves the "mutex per key" problem (per-user serialisation, cache-stampede
// control, per-account ordering) without an ever-growing map of mutexes: keys
// are hashed onto N stripes, so memory is O(stripes) regardless of how many
// distinct keys are seen. Two keys that hash to the same stripe are serialised
// unnecessarily — size the stripe count for the concurrency you expect.
//
// Unlike sync.Mutex, acquisition can wait on a context, which makes it usable on
// request paths:
//
//	var locks = jack.NewKeyedLocker()
//
//	if err := locks.DoCtx(ctx, "account:"+id, func() error {
//		return chargeAccount(id)
//	}); err != nil {
//		return err
//	}
//
// The zero value is ready to use and behaves like NewKeyedLocker().
type KeyedLocker struct {
	once    sync.Once
	stripes []keyedStripe
	mask    uint64
}

// NewKeyedLocker creates a keyed locker with defaultKeyedStripes stripes.
func NewKeyedLocker(opts ...KeyedLockerOption) *KeyedLocker {
	cfg := keyedLockerConfig{stripes: defaultKeyedStripes}
	for _, opt := range opts {
		opt(&cfg)
	}
	l := &KeyedLocker{}
	l.init(cfg.stripes)
	return l
}

// init builds the stripes exactly once, which makes concurrent use of a zero
// value safe.
func (l *KeyedLocker) init(stripes int) {
	l.once.Do(func() {
		n := nextPowerOfTwo(stripes)
		l.stripes = make([]keyedStripe, n)
		for i := range l.stripes {
			ch := make(chan struct{}, 1)
			ch <- struct{}{} // token present == free
			l.stripes[i].free = ch
		}
		l.mask = uint64(n - 1)
	})
}

// Metrics returns a snapshot of the locker's counters.
func (l *KeyedLocker) Metrics() *KeyedLockerMetrics {
	l.init(defaultKeyedStripes)
	snap := &KeyedLockerMetrics{}
	for i := range l.stripes {
		s := &l.stripes[i]
		snap.Locks.Add(s.locks.Load())
		snap.Unlocks.Add(s.unlocks.Load())
		snap.Contended.Add(s.contended.Load())
		snap.Rejected.Add(s.rejected.Load())
		snap.UnbalancedUnlocks.Add(s.unbalanced.Load())
	}
	return snap
}

// Stripes returns the number of lock stripes (always a power of two).
func (l *KeyedLocker) Stripes() int {
	l.init(defaultKeyedStripes)
	return len(l.stripes)
}

// stripeFor maps a key onto its stripe.
func (l *KeyedLocker) stripeFor(key string) *keyedStripe {
	return &l.stripes[xxhash.Sum64String(key)&l.mask]
}

// Lock acquires the stripe for key, blocking until it is free.
func (l *KeyedLocker) Lock(key string) {
	l.init(defaultKeyedStripes)
	s := l.stripeFor(key)
	select {
	case <-s.free:
		s.locks.Add(1)
		return
	default:
	}
	s.contended.Add(1)
	<-s.free
	s.locks.Add(1)
}

// TryLock acquires the stripe for key without blocking. It reports whether the
// lock was taken; on success the caller must call Unlock.
func (l *KeyedLocker) TryLock(key string) bool {
	l.init(defaultKeyedStripes)
	s := l.stripeFor(key)
	select {
	case <-s.free:
		s.locks.Add(1)
		return true
	default:
		s.rejected.Add(1)
		return false
	}
}

// LockCtx acquires the stripe for key, giving up when ctx is done.
// It returns ctx.Err() if the lock could not be acquired; a nil ctx is treated
// as context.Background(). An already-cancelled context fails immediately, even
// if the stripe happens to be free.
func (l *KeyedLocker) LockCtx(ctx context.Context, key string) error {
	l.init(defaultKeyedStripes)
	if ctx == nil {
		ctx = context.Background()
	}
	s := l.stripeFor(key)
	if err := ctx.Err(); err != nil {
		s.rejected.Add(1)
		return err
	}

	select {
	case <-s.free:
		s.locks.Add(1)
		return nil
	default:
	}
	s.contended.Add(1)
	select {
	case <-s.free:
		s.locks.Add(1)
		return nil
	case <-ctx.Done():
		s.rejected.Add(1)
		return ctx.Err()
	}
}

// Unlock releases the stripe for key.
// Unlocking a key whose stripe is already free is a no-op and is counted in
// Metrics().UnbalancedUnlocks; it never blocks, so a double Unlock cannot wedge
// the caller (unlike a sync.Mutex, which panics).
func (l *KeyedLocker) Unlock(key string) {
	l.init(defaultKeyedStripes)
	s := l.stripeFor(key)
	select {
	case s.free <- struct{}{}:
		s.unlocks.Add(1)
	default:
		s.unbalanced.Add(1)
	}
}

// Do runs fn while holding the stripe for key. Panics propagate after the lock
// is released, matching Safely.Do.
func (l *KeyedLocker) Do(key string, fn func()) {
	l.Lock(key)
	defer l.Unlock(key)
	fn()
}

// DoErr runs fn while holding the stripe for key and returns its error.
func (l *KeyedLocker) DoErr(key string, fn func() error) error {
	l.Lock(key)
	defer l.Unlock(key)
	return fn()
}

// DoCtx acquires the stripe for key (respecting ctx) and runs fn.
// When ctx is already done, fn is not called and ctx.Err() is returned.
func (l *KeyedLocker) DoCtx(ctx context.Context, key string, fn func() error) error {
	if err := l.LockCtx(ctx, key); err != nil {
		return err
	}
	defer l.Unlock(key)
	return fn()
}

// nextPowerOfTwo returns the smallest power of two >= n, with a floor of 1.
func nextPowerOfTwo(n int) int {
	if n < 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}
