package jack

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetrySuccessFirstAttempt(t *testing.T) {
	p := NewRetry()
	err := p.Do(context.Background(), func(context.Context) error { return nil })
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if p.Metrics().Attempts.Load() != 1 {
		t.Fatalf("expected 1 attempt, got %d", p.Metrics().Attempts.Load())
	}
}

func TestRetrySuccessAfterRetries(t *testing.T) {
	p := NewRetry(
		RetryWithMaxAttempts(5),
		RetryWithBaseDelay(0),
	)
	var calls atomic.Int32
	err := p.Do(context.Background(), func(context.Context) error {
		if calls.Add(1) < 3 {
			return errUpstream
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 calls, got %d", calls.Load())
	}
}

func TestRetryExhausted(t *testing.T) {
	p := NewRetry(
		RetryWithMaxAttempts(3),
		RetryWithBaseDelay(0),
	)
	err := p.Do(context.Background(), func(context.Context) error { return errUpstream })
	if !errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("expected ErrRetryExhausted, got %v", err)
	}
	if !errors.Is(err, errUpstream) {
		t.Fatalf("expected wrapped errUpstream in chain")
	}
	if p.Metrics().Failures.Load() != 1 {
		t.Fatalf("expected 1 failure metric, got %d", p.Metrics().Failures.Load())
	}
}

func TestRetryContextCancellation(t *testing.T) {
	p := NewRetry(RetryWithBaseDelay(50 * time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	err := p.Do(ctx, func(context.Context) error { return errUpstream })
	if err == nil {
		t.Fatal("expected error from context cancellation")
	}
}

func TestRetryPermanentError(t *testing.T) {
	permanent := errors.New("permanent")
	p := NewRetry(
		RetryWithMaxAttempts(5),
		RetryWithBaseDelay(0),
		RetryWithRetryIf(func(err error) bool { return !errors.Is(err, permanent) }),
	)
	var calls atomic.Int32
	err := p.Do(context.Background(), func(context.Context) error {
		calls.Add(1)
		return permanent
	})
	if err != permanent {
		t.Fatalf("expected permanent error returned directly, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 call (no retry), got %d", calls.Load())
	}
}

func TestRetryOnRetryCallback(t *testing.T) {
	var attempts []int
	p := NewRetry(
		RetryWithMaxAttempts(3),
		RetryWithBaseDelay(0),
		RetryWithOnRetry(func(attempt int, _ error) {
			attempts = append(attempts, attempt)
		}),
	)
	p.Do(context.Background(), func(context.Context) error { return errUpstream }) //nolint:errcheck
	if len(attempts) != 2 {
		t.Fatalf("expected 2 onRetry callbacks, got %d", len(attempts))
	}
}

func TestRetryJitter(t *testing.T) {
	p := NewRetry(
		RetryWithBaseDelay(10*time.Millisecond),
		RetryWithMaxDelay(50*time.Millisecond),
		RetryWithJitter(true),
		RetryWithMaxAttempts(2),
	)
	start := time.Now()
	p.Do(context.Background(), func(context.Context) error { return errUpstream }) //nolint:errcheck
	elapsed := time.Since(start)
	// With jitter the delay is in [0, 10ms], so total should be well under 50ms.
	if elapsed > 100*time.Millisecond {
		t.Fatalf("jitter delay too long: %v", elapsed)
	}
}

func TestRetryMetrics(t *testing.T) {
	p := NewRetry(RetryWithMaxAttempts(3), RetryWithBaseDelay(0))
	p.Do(context.Background(), func(context.Context) error { return nil })         //nolint:errcheck
	p.Do(context.Background(), func(context.Context) error { return errUpstream }) //nolint:errcheck

	m := p.Metrics()
	if m.Successes.Load() != 1 {
		t.Fatalf("expected 1 success, got %d", m.Successes.Load())
	}
	if m.Failures.Load() != 1 {
		t.Fatalf("expected 1 failure, got %d", m.Failures.Load())
	}
}

func TestRetryNoJitter(t *testing.T) {
	p := NewRetry(
		RetryWithBaseDelay(1*time.Millisecond),
		RetryWithJitter(false),
		RetryWithMaxAttempts(2),
	)
	start := time.Now()
	p.Do(context.Background(), func(context.Context) error { return errUpstream }) //nolint:errcheck
	if time.Since(start) < time.Millisecond {
		t.Fatal("expected at least 1ms delay without jitter")
	}
}

// TestRetryUsesSharedBackoff verifies Retry and Backoff share one policy, so a
// service does not end up with two different retry cadences.
func TestRetryUsesSharedBackoff(t *testing.T) {
	bo := NewBackoff(
		BackoffWithBase(5*time.Millisecond),
		BackoffWithMax(20*time.Millisecond),
	)
	p := NewRetry(RetryWithBackoff(bo), RetryWithMaxAttempts(4))
	for attempt := 0; attempt < 6; attempt++ {
		if got, want := p.delay(attempt), bo.Delay(attempt); got != want {
			t.Fatalf("delay(%d) = %v, want the shared backoff's %v", attempt, got, want)
		}
	}

	// A Retry built from the legacy options still produces an exponential
	// sequence, capped by RetryWithMaxDelay.
	legacy := NewRetry(
		RetryWithBaseDelay(10*time.Millisecond),
		RetryWithMaxDelay(25*time.Millisecond),
		RetryWithMultiplier(2),
		RetryWithJitter(false),
	)
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 25 * time.Millisecond, 25 * time.Millisecond}
	for attempt, exp := range want {
		if got := legacy.delay(attempt); got != exp {
			t.Fatalf("delay(%d) = %v, want %v", attempt, got, exp)
		}
	}
}

// TestRetryDelayOverflow covers the arithmetic bug that a naive float
// implementation has: once math.Pow saturates, converting to time.Duration can
// produce a negative wait and turn retries into a busy loop.
func TestRetryDelayOverflow(t *testing.T) {
	p := NewRetry(
		RetryWithBaseDelay(time.Second),
		RetryWithMaxDelay(30*time.Second),
		RetryWithMultiplier(10),
		RetryWithJitter(false),
	)
	for _, attempt := range []int{19, 20, 100, 1000} {
		if got := p.delay(attempt); got != 30*time.Second {
			t.Fatalf("delay(%d) = %v, want the 30s cap", attempt, got)
		}
	}
}

func TestRetryNilContextAndFunc(t *testing.T) {
	p := NewRetry(RetryWithBaseDelay(0))
	if err := p.Do(context.Background(), nil); !errors.Is(err, ErrRetryNilFunc) {
		t.Fatalf("expected ErrRetryNilFunc, got %v", err)
	}
	//nolint:staticcheck // a nil context is documented to behave like Background.
	if err := p.Do(nil, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected a nil context to behave like Background, got %v", err)
	}
}

func TestRetryCancelledContextStopsImmediately(t *testing.T) {
	p := NewRetry(RetryWithBaseDelay(0), RetryWithMaxAttempts(5))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var calls atomic.Int32
	err := p.Do(ctx, func(context.Context) error {
		calls.Add(1)
		return errUpstream
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("expected no attempts with a cancelled context, got %d", calls.Load())
	}
}

// TestRetryStopsWaitingOnCancel makes sure a cancelled context does not keep a
// timer armed for the full backoff delay.
func TestRetryStopsWaitingOnCancel(t *testing.T) {
	p := NewRetry(RetryWithBaseDelay(time.Hour), RetryWithJitter(false), RetryWithMaxAttempts(2))
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := p.Do(ctx, func(context.Context) error { return errUpstream })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("retry kept waiting for the backoff after cancellation: %v", elapsed)
	}
}
