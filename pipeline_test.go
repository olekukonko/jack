package jack

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recordingStage appends a label before and after delegating.
func recordingStage(order *[]string, label string) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		*order = append(*order, label)
		err := next(ctx)
		*order = append(*order, label+"-done")
		return err
	}
}

func TestPipelineOrderAndNilStages(t *testing.T) {
	var order []string
	p := NewPipeline(
		recordingStage(&order, "a"),
		nil, // ignored
		recordingStage(&order, "b"),
	)
	if got := p.Len(); got != 2 {
		t.Fatalf("expected 2 stages, got %d", got)
	}

	err := p.Do(context.Background(), func(context.Context) error {
		order = append(order, "terminal")
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{"a", "b", "terminal", "b-done", "a-done"}
	if len(order) != len(want) {
		t.Fatalf("expected %v, got %v", want, order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, order)
		}
	}
}

func TestPipelineShortCircuit(t *testing.T) {
	terminalCalled := false
	p := NewPipeline(
		recordingStage(new([]string), "before"),
		func(context.Context, func(context.Context) error) error { return ErrThrottled },
	)

	err := p.Do(context.Background(), func(context.Context) error {
		terminalCalled = true
		return nil
	})
	if !errors.Is(err, ErrThrottled) {
		t.Fatalf("expected ErrThrottled, got %v", err)
	}
	if terminalCalled {
		t.Fatal("terminal must not run when a stage short-circuits")
	}
}

func TestPipelineEmptyAndNil(t *testing.T) {
	if err := NewPipeline().Do(context.Background(), nil); !errors.Is(err, ErrPipelineNoTerminal) {
		t.Fatalf("expected ErrPipelineNoTerminal, got %v", err)
	}

	var nilPipe *Pipeline
	if got := nilPipe.Len(); got != 0 {
		t.Fatalf("expected 0 stages on a nil pipeline, got %d", got)
	}
	if err := nilPipe.Do(nil, func(ctx context.Context) error {
		if ctx == nil {
			t.Error("expected a non-nil context")
		}
		return nil
	}); err != nil {
		t.Fatalf("expected the terminal to run directly, got %v", err)
	}

	// An empty pipeline is a pass-through.
	called := false
	if err := NewPipeline().Do(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("expected the terminal to run, err=%v called=%v", err, called)
	}
}

func TestPipelineAppendIsImmutable(t *testing.T) {
	base := NewPipeline(recordingStage(new([]string), "a"))
	extended := base.Append(nil, recordingStage(new([]string), "b"))

	if base.Len() != 1 {
		t.Fatalf("Append must not mutate the receiver, got %d stages", base.Len())
	}
	if extended.Len() != 2 {
		t.Fatalf("expected 2 stages on the extended pipeline, got %d", extended.Len())
	}

	// Append on a nil pipeline is valid.
	if got := (*Pipeline)(nil).Append(recordingStage(new([]string), "x")).Len(); got != 1 {
		t.Fatalf("expected 1 stage, got %d", got)
	}
}

// TestPipelineStageMayCallNextTwice documents that a stage may repeat the
// remainder of the pipeline; RetryStage depends on it.
func TestPipelineStageMayCallNextTwice(t *testing.T) {
	p := NewPipeline(func(ctx context.Context, next func(context.Context) error) error {
		if err := next(ctx); err != nil {
			return err
		}
		return next(ctx)
	})

	var calls atomic.Int32
	err := p.Do(context.Background(), func(context.Context) error {
		calls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected the remainder to run twice, got %d", got)
	}
}

func TestPipelineContextReplacement(t *testing.T) {
	type ctxKey struct{}

	p := NewPipeline(func(ctx context.Context, next func(context.Context) error) error {
		return next(context.WithValue(ctx, ctxKey{}, "injected"))
	})

	if err := p.Do(context.Background(), func(ctx context.Context) error {
		if got := ctx.Value(ctxKey{}); got != "injected" {
			t.Errorf("expected the stage context downstream, got %v", got)
		}
		return nil
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// A stage passing a nil context must not break the chain.
	p = NewPipeline(func(ctx context.Context, next func(context.Context) error) error {
		return next(nil)
	})
	if err := p.Do(context.Background(), func(ctx context.Context) error {
		if ctx == nil {
			t.Error("expected the previous context to be kept")
		}
		return nil
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPipelineConcurrentUse(t *testing.T) {
	var calls atomic.Int32
	p := NewPipeline(
		TimeoutStage(time.Second),
		func(ctx context.Context, next func(context.Context) error) error { return next(ctx) },
	)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := p.Do(context.Background(), func(context.Context) error {
				calls.Add(1)
				return nil
			})
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := calls.Load(); got != 16 {
		t.Fatalf("expected 16 terminal calls, got %d", got)
	}
}

func TestPipelineStagesWithComponents(t *testing.T) {
	breaker := NewBreaker("pipe", BreakerWithThreshold(2), BreakerWithOpenTimeout(time.Hour))
	sem := NewSemaphore(2)
	throttle := NewThrottle(priorityCount)
	limiter := NewRateLimiter(1000, 10)
	retry := NewRetry(
		RetryWithMaxAttempts(3),
		RetryWithBaseDelay(time.Millisecond),
		RetryWithMaxDelay(2*time.Millisecond),
	)

	p := NewPipeline(
		BreakerStage(breaker),
		SemaphoreStage(sem, PriorityHigh),
		ThrottleStage(throttle, PriorityHigh),
		RateLimiterStage(limiter, PriorityHigh),
		RetryStage(retry),
	)
	if got := p.Len(); got != 5 {
		t.Fatalf("expected 5 stages, got %d", got)
	}

	var calls atomic.Int32
	if err := p.Do(context.Background(), func(context.Context) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 call, got %d", got)
	}
	if got := sem.Available(); got != 2 {
		t.Fatalf("expected the semaphore slot to be released, available=%d", got)
	}
	if got := breaker.Metrics().Successes.Load(); got != 1 {
		t.Fatalf("expected the breaker to record a success, got %d", got)
	}
	if got := limiter.Metrics().TokensConsumed.Load(); got != 1 {
		t.Fatalf("expected one consumed token, got %d", got)
	}
}

func TestPipelineBreakerShortCircuitsWhenOpen(t *testing.T) {
	breaker := NewBreaker("open", BreakerWithThreshold(1), BreakerWithOpenTimeout(time.Hour))
	p := NewPipeline(BreakerStage(breaker))

	_ = p.Do(context.Background(), func(context.Context) error { return errors.New("upstream down") })

	terminalCalled := false
	err := p.Do(context.Background(), func(context.Context) error {
		terminalCalled = true
		return nil
	})
	if !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("expected ErrBreakerOpen, got %v", err)
	}
	if terminalCalled {
		t.Fatal("terminal must not run while the circuit is open")
	}
}

func TestPipelineThrottleSheds(t *testing.T) {
	throttle := NewThrottle(priorityCount)
	throttle.Close() // closed throttles reject everything

	p := NewPipeline(ThrottleStage(throttle, PriorityLow))
	terminalCalled := false
	err := p.Do(context.Background(), func(context.Context) error {
		terminalCalled = true
		return nil
	})
	if !errors.Is(err, ErrThrottled) {
		t.Fatalf("expected ErrThrottled, got %v", err)
	}
	if terminalCalled {
		t.Fatal("terminal must not run when throttled")
	}
}

func TestPipelineRetryStageRetriesRemainder(t *testing.T) {
	retry := NewRetry(
		RetryWithMaxAttempts(3),
		RetryWithBaseDelay(time.Millisecond),
		RetryWithMaxDelay(time.Millisecond),
	)
	p := NewPipeline(RetryStage(retry))

	var attempts atomic.Int32
	err := p.Do(context.Background(), func(context.Context) error {
		if attempts.Add(1) < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected the retry to recover, got %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
}

func TestPipelineTimeoutStage(t *testing.T) {
	p := NewPipeline(TimeoutStage(20 * time.Millisecond))
	err := p.Do(context.Background(), func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return nil
		}
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	// A non-positive timeout is a no-op.
	if err := NewPipeline(TimeoutStage(0)).Do(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPipelineNilComponentsPassThrough(t *testing.T) {
	p := NewPipeline(
		BreakerStage(nil),
		BulkheadStage(nil, "p", PriorityHigh),
		SemaphoreStage(nil, PriorityHigh),
		RateLimiterStage(nil, PriorityHigh),
		AdaptiveStage(nil, PriorityHigh),
		ThrottleStage(nil, PriorityHigh),
		RetryStage(nil),
	)
	called := false
	if err := p.Do(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("expected pass-through behaviour, err=%v called=%v", err, called)
	}
}

func TestPipelineSemaphoreAndBulkheadLimit(t *testing.T) {
	sem := NewSemaphore(1)
	bh := NewBulkhead(BulkheadWithPartition("p", 1))

	for name, pipe := range map[string]*Pipeline{
		"semaphore": NewPipeline(SemaphoreStage(sem, PriorityHigh)),
		"bulkhead":  NewPipeline(BulkheadStage(bh, "p", PriorityHigh)),
	} {
		t.Run(name, func(t *testing.T) {
			var inFlight, maxSeen atomic.Int32
			var wg sync.WaitGroup
			for i := 0; i < 6; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := pipe.Do(context.Background(), func(context.Context) error {
						cur := inFlight.Add(1)
						for {
							prev := maxSeen.Load()
							if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
								break
							}
						}
						time.Sleep(2 * time.Millisecond)
						inFlight.Add(-1)
						return nil
					})
					if err != nil {
						t.Errorf("unexpected error: %v", err)
					}
				}()
			}
			wg.Wait()
			if got := maxSeen.Load(); got > 1 {
				t.Fatalf("expected at most 1 concurrent execution, saw %d", got)
			}
		})
	}
	bh.Close()
}

func BenchmarkPipelineDo(b *testing.B) {
	pass := func(ctx context.Context, next func(context.Context) error) error { return next(ctx) }
	p := NewPipeline(pass, pass, pass, pass)
	terminal := func(context.Context) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Do(context.Background(), terminal); err != nil {
			b.Fatal(err)
		}
	}
}
