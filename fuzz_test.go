package jack

import (
	"context"
	"errors"
	"testing"
	"time"
)

// FuzzHashRingGet checks that lookups never panic and always return a member of
// the ring.
func FuzzHashRingGet(f *testing.F) {
	f.Add("key", "a", "b")
	f.Add("", "", "")
	f.Add("user:42", "node-1", "")
	f.Add("\x00", "a", "a")

	f.Fuzz(func(t *testing.T, key, a, b string) {
		r := NewHashRing()
		r.Add(a, b)

		node, ok := r.Get(key)
		if !ok {
			if a != "" || b != "" {
				t.Fatalf("expected a node for key %q with %q/%q", key, a, b)
			}
			return
		}
		if node != a && node != b {
			t.Fatalf("Get returned %q, which is not a ring member (%q, %q)", node, a, b)
		}

		nodes := r.GetN(key, 2)
		if len(nodes) == 0 || nodes[0] != node {
			t.Fatalf("GetN first element %v does not match Get %q", nodes, node)
		}
	})
}

// FuzzLRUCapacity checks the hard capacity bound and that reads never panic for
// arbitrary operation sequences.
func FuzzLRUCapacity(f *testing.F) {
	f.Add(uint8(0), "k", 1)
	f.Add(uint8(1), "", -1)
	f.Add(uint8(2), "key", 42)
	f.Add(uint8(3), "key", 0)

	f.Fuzz(func(t *testing.T, op uint8, key string, val int) {
		c := NewLRU[string, int](4)
		for i := 0; i < 8; i++ {
			switch (op + uint8(i)) % 5 {
			case 0:
				c.Put(key, val+i)
			case 1:
				c.Get(key)
			case 2:
				c.Peek(key)
			case 3:
				c.Delete(key)
			case 4:
				if _, _, err := c.GetOrLoad(context.Background(), key, func(context.Context) (int, error) {
					return val, nil
				}); err != nil {
					t.Fatalf("GetOrLoad: %v", err)
				}
			}
			if got, capacity := c.Len(), c.Cap(); got > capacity {
				t.Fatalf("capacity violated: %d > %d", got, capacity)
			}
		}
	})
}

// FuzzPipelineStages checks that arbitrary stage combinations terminate, never
// panic, and never run the terminal more than once per Do unless a stage
// deliberately repeats it.
func FuzzPipelineStages(f *testing.F) {
	f.Add(uint8(0))
	f.Add(uint8(1))
	f.Add(uint8(2))
	f.Add(uint8(3))

	f.Fuzz(func(t *testing.T, ops uint8) {
		stages := make([]Stage, 0, 4)
		if ops&1 != 0 {
			stages = append(stages, TimeoutStage(time.Millisecond))
		}
		if ops&2 != 0 {
			stages = append(stages, func(ctx context.Context, next func(context.Context) error) error {
				return next(ctx)
			})
		}
		if ops&4 != 0 {
			stages = append(stages, func(context.Context, func(context.Context) error) error {
				return ErrThrottled
			})
		}
		if ops&8 != 0 {
			stages = append(stages, func(ctx context.Context, next func(context.Context) error) error {
				return next(nil) // nil context must be tolerated
			})
		}

		p := NewPipeline(stages...)
		var calls int
		err := p.Do(context.Background(), func(context.Context) error {
			calls++
			return nil
		})

		if ops&4 != 0 {
			if !errors.Is(err, ErrThrottled) {
				t.Fatalf("expected ErrThrottled, got %v", err)
			}
			if calls != 0 {
				t.Fatalf("terminal ran %d times despite the short-circuit", calls)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if calls != 1 {
			t.Fatalf("expected exactly one terminal call, got %d", calls)
		}
	})
}

// FuzzKeyedLockerLockUnlock exercises unbalanced lock/unlock sequences; the
// locker must never block or panic.
func FuzzKeyedLockerLockUnlock(f *testing.F) {
	f.Add("key", uint8(0))
	f.Add("", uint8(1))
	f.Add("a/b", uint8(2))

	f.Fuzz(func(t *testing.T, key string, ops uint8) {
		var l KeyedLocker
		held := false
		for i := 0; i < 4; i++ {
			switch (ops + uint8(i)) % 3 {
			case 0:
				if !held {
					l.Lock(key)
					held = true
				}
			case 1:
				l.Unlock(key) // may be unbalanced, which must never block
				held = false
			case 2:
				if !held && l.TryLock(key) {
					held = true
				}
			}
		}
		if held {
			l.Unlock(key)
		}
		if !l.TryLock(key) {
			t.Fatal("expected the stripe to be lockable after draining")
		}
		l.Unlock(key)
	})
}
