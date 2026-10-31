package jack

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

// TestKeyedStripeCacheLineSize pins the padding assumption: stripes are meant to
// sit on separate cache lines so independent keys do not fight over counters.
func TestKeyedStripeCacheLineSize(t *testing.T) {
	if got := unsafe.Sizeof(keyedStripe{}); got != keyedStripePad {
		t.Fatalf("keyedStripe is %d bytes, want %d", got, keyedStripePad)
	}
}

func TestKeyedLockerSerialisesSameKey(t *testing.T) {
	var l KeyedLocker
	var active, maxActive atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.Do("account:1", func() {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				active.Add(-1)
			})
		}()
	}
	wg.Wait()

	if got := maxActive.Load(); got > 1 {
		t.Fatalf("expected at most 1 holder per key, saw %d", got)
	}
	if got := l.Metrics().Locks.Load(); got != 32 {
		t.Fatalf("expected 32 acquisitions, got %d", got)
	}
	if got := l.Metrics().Unlocks.Load(); got != 32 {
		t.Fatalf("expected 32 releases, got %d", got)
	}
}

func TestKeyedLockerDistinctKeysRunConcurrently(t *testing.T) {
	l := NewKeyedLocker()

	// Find two keys that map to different stripes.
	var keyA, keyB string
	for i := 0; i < 100; i++ {
		a := "key-a-" + itoaForTest(i)
		b := "key-b-" + itoaForTest(i)
		if l.stripeFor(a) != l.stripeFor(b) {
			keyA, keyB = a, b
			break
		}
	}
	if keyA == "" {
		t.Fatal("could not find two keys on different stripes")
	}

	bothHeld := make(chan struct{})
	started := make(chan struct{}, 2)

	go l.Do(keyA, func() {
		started <- struct{}{}
		<-bothHeld // wait until the other key is also locked
	})
	go l.Do(keyB, func() {
		started <- struct{}{}
	})

	<-started
	<-started // both critical sections run at the same time
	close(bothHeld)
}

func TestKeyedLockerTryLock(t *testing.T) {
	l := NewKeyedLocker()
	l.Lock("k")

	if l.TryLock("k") {
		t.Fatal("expected TryLock to fail while the same key is held")
	}
	if got := l.Metrics().Rejected.Load(); got != 1 {
		t.Fatalf("expected 1 rejection, got %d", got)
	}

	l.Unlock("k")
	if !l.TryLock("k") {
		t.Fatal("expected TryLock to succeed after release")
	}
	l.Unlock("k")
}

func TestKeyedLockerLockCtx(t *testing.T) {
	l := NewKeyedLocker()
	l.Lock("busy")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	if err := l.LockCtx(ctx, "busy"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatal("LockCtx returned before the deadline elapsed")
	}
	l.Unlock("busy")

	// A cancelled context never acquires.
	cancelled, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if err := l.LockCtx(cancelled, "free"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// A nil context behaves like context.Background().
	if err := l.LockCtx(nil, "free"); err != nil {
		t.Fatalf("expected nil error for a nil context, got %v", err)
	}
	l.Unlock("free")
}

func TestKeyedLockerDoHelpers(t *testing.T) {
	var l KeyedLocker

	ran := false
	l.Do("a", func() { ran = true })
	if !ran {
		t.Fatal("expected Do to run the function")
	}

	wantErr := errors.New("boom")
	if err := l.DoErr("b", func() error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}

	if err := l.DoCtx(context.Background(), "c", func() error { return nil }); err != nil {
		t.Fatalf("DoCtx: %v", err)
	}

	// All locks must be released: the stripes accept a token again.
	for _, key := range []string{"a", "b", "c"} {
		if !l.TryLock(key) {
			t.Fatalf("stripe for %q was not released", key)
		}
		l.Unlock(key)
	}

	// DoCtx must not run fn when the context is already done.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if err := l.DoCtx(ctx, "d", func() error { called = true; return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if called {
		t.Fatal("fn must not run when the context is cancelled")
	}
}

func TestKeyedLockerUnbalancedUnlockDoesNotBlock(t *testing.T) {
	var l KeyedLocker

	done := make(chan struct{})
	go func() {
		l.Unlock("never-locked")
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Unlock blocked on an already-free stripe")
	}
	if got := l.Metrics().UnbalancedUnlocks.Load(); got != 1 {
		t.Fatalf("expected 1 unbalanced unlock, got %d", got)
	}

	// The stripe is still usable.
	if !l.TryLock("never-locked") {
		t.Fatal("expected the stripe to remain lockable")
	}
	l.Unlock("never-locked")
}

func TestKeyedLockerStripes(t *testing.T) {
	if got := NewKeyedLocker().Stripes(); got != defaultKeyedStripes {
		t.Fatalf("expected %d default stripes, got %d", defaultKeyedStripes, got)
	}
	if got := NewKeyedLocker(KeyedLockerWithStripes(100)).Stripes(); got != 128 {
		t.Fatalf("expected 100 stripes to round up to 128, got %d", got)
	}
	if got := NewKeyedLocker(KeyedLockerWithStripes(0)).Stripes(); got != defaultKeyedStripes {
		t.Fatalf("expected non-positive stripes to be ignored, got %d", got)
	}
	if got := NewKeyedLocker(KeyedLockerWithStripes(1)).Stripes(); got != 1 {
		t.Fatalf("expected 1 stripe, got %d", got)
	}

	// A single stripe must serialise every key.
	single := NewKeyedLocker(KeyedLockerWithStripes(1))
	single.Lock("x")
	if single.TryLock("y") {
		t.Fatal("expected a single stripe to block a different key")
	}
	single.Unlock("x")

	// The zero value is usable and concurrent-safe.
	var zero KeyedLocker
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			zero.Do("shared", func() { time.Sleep(time.Microsecond) })
		}()
	}
	wg.Wait()
	if got := zero.Metrics().Locks.Load(); got != 8 {
		t.Fatalf("expected 8 acquisitions on the zero value, got %d", got)
	}
}

func TestKeyedLockerContentionMetrics(t *testing.T) {
	l := NewKeyedLocker()
	l.Lock("k")

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		l.Lock("k") // must block and be counted as contended
		l.Unlock("k")
	}()

	waitForCondition(t, time.Second, func() bool { return l.Metrics().Contended.Load() >= 1 },
		"expected at least one contended acquisition")
	l.Unlock("k")
	wg.Wait()

	if got := l.Metrics().Locks.Load(); got != 2 {
		t.Fatalf("expected 2 acquisitions, got %d", got)
	}
}

func BenchmarkKeyedLockerParallel(b *testing.B) {
	l := NewKeyedLocker()
	keys := make([]string, 128)
	for i := range keys {
		keys[i] = "key-" + itoaForTest(i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := keys[i&127]
			i++
			l.Lock(key)
			l.Unlock(key)
		}
	})
}
