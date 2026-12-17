package jack

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestSemaphoreAcquireGrantVsCancelNoLeak reproduces the slot-leak bug this
// file exists to guard: when a slot handoff to a waiter races that waiter's
// context cancellation, the caller may observe ctx.Err() for a slot it
// already owns. Before the queueMu-serialized grant protocol (see
// Semaphore.Acquire/Release), every such race leaked one slot, draining
// capacity to zero and deadlocking all later Acquires.
func TestSemaphoreAcquireGrantVsCancelNoLeak(t *testing.T) {
	const (
		capacity    = 4
		iterations  = 100
		holders     = capacity
		cancelsIter = 16
	)
	s := NewSemaphore(capacity)

	for iter := 0; iter < iterations; iter++ {
		var wg sync.WaitGroup

		// Holders: bounded acquire/release cycles against the live slots.
		for i := 0; i < holders; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					if err := s.Acquire(context.Background(), PriorityMedium); err != nil {
						return
					}
					s.Release()
				}
			}()
		}

		// Cancellers: queue waiters whose contexts die immediately — the
		// grant-vs-cancel race window. A granted canceller releases; a
		// cancelled one never consumed a slot.
		for i := 0; i < cancelsIter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithCancel(context.Background())
				go cancel()
				if err := s.Acquire(ctx, PriorityMedium); err != nil {
					return
				}
				s.Release()
			}()
		}

		wg.Wait()

		// Invariant: every granted slot was released, and no cancelled
		// waiter consumed one — capacity must be fully restored.
		if got := s.Available(); got != capacity {
			time.Sleep(50 * time.Millisecond)
			if got = s.Available(); got != capacity {
				t.Fatalf("slot leak at iteration %d: Available()=%d, want %d", iter, got, capacity)
			}
		}
	}
}
