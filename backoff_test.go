package jack

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBackoffGrowsAndCaps(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(10*time.Millisecond),
		BackoffWithMax(50*time.Millisecond),
	)

	cases := map[int]time.Duration{
		0:   10 * time.Millisecond,
		1:   20 * time.Millisecond,
		2:   40 * time.Millisecond,
		3:   50 * time.Millisecond, // capped
		100: 50 * time.Millisecond, // capped, no overflow
		-5:  10 * time.Millisecond, // treated as attempt 0
	}
	for attempt, want := range cases {
		if got := b.Delay(attempt); got != want {
			t.Fatalf("Delay(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestBackoffDefaults(t *testing.T) {
	b := NewBackoff()
	if got := b.Delay(0); got != 100*time.Millisecond {
		t.Fatalf("expected the default base of 100ms, got %v", got)
	}
	if got := b.Delay(1); got != 200*time.Millisecond {
		t.Fatalf("expected 200ms for attempt 1, got %v", got)
	}
	if got := b.Delay(1000); got != 30*time.Second {
		t.Fatalf("expected the default cap of 30s, got %v", got)
	}
}

func TestBackoffMultiplier(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(10*time.Millisecond),
		BackoffWithMultiplier(3),
		BackoffWithMax(time.Minute),
	)
	if got := b.Delay(2); got != 90*time.Millisecond {
		t.Fatalf("expected 90ms, got %v", got)
	}
	// A multiplier of 1 means "constant delay": useful for fixed-interval polls.
	fixed := NewBackoff(BackoffWithBase(10*time.Millisecond), BackoffWithMultiplier(1))
	if got := fixed.Delay(5); got != 10*time.Millisecond {
		t.Fatalf("expected a constant 10ms delay, got %v", got)
	}
	// Multipliers below 1 (a shrinking delay) are ignored.
	shrinking := NewBackoff(BackoffWithBase(10*time.Millisecond), BackoffWithMultiplier(0.5))
	if got := shrinking.Delay(1); got != 20*time.Millisecond {
		t.Fatalf("expected the default multiplier, got %v", got)
	}
}

// TestBackoffIsExponential pins the actual growth sequence, so a regression in
// the exponential term (rather than the cap or jitter) is visible.
func TestBackoffIsExponential(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(time.Millisecond),
		BackoffWithMax(time.Hour),
		BackoffWithMultiplier(2),
	)
	want := []time.Duration{
		1 * time.Millisecond, // 1ms × 2^0
		2 * time.Millisecond,
		4 * time.Millisecond,
		8 * time.Millisecond,
		16 * time.Millisecond,
		32 * time.Millisecond,
	}
	for attempt, exp := range want {
		if got := b.Delay(attempt); got != exp {
			t.Fatalf("Delay(%d) = %v, want %v", attempt, got, exp)
		}
	}

	// And a non-power-of-two multiplier.
	three := NewBackoff(
		BackoffWithBase(time.Millisecond),
		BackoffWithMax(time.Hour),
		BackoffWithMultiplier(3),
	)
	for attempt, exp := range []time.Duration{1, 3, 9, 27} {
		if got := three.Delay(attempt); got != exp*time.Millisecond {
			t.Fatalf("Delay(%d) = %v, want %v", attempt, got, exp*time.Millisecond)
		}
	}
}

// TestBackoffNeverOverflows covers the case that makes naive float maths turn
// into a busy loop: an attempt count large enough for math.Pow to saturate.
func TestBackoffNeverOverflows(t *testing.T) {
	for _, multiplier := range []float64{2, 10, 1000} {
		b := NewBackoff(
			BackoffWithBase(time.Second),
			BackoffWithMax(30*time.Second),
			BackoffWithMultiplier(multiplier),
		)
		for _, attempt := range []int{62, 63, 64, 100, 1000, 1 << 20} {
			got := b.Delay(attempt)
			if got != 30*time.Second {
				t.Fatalf("multiplier=%v Delay(%d) = %v, want the 30s cap", multiplier, attempt, got)
			}
		}
	}

	// Without jitter and without a usable cap the result must still be positive.
	unbounded := &Backoff{base: time.Second, multiplier: 10}
	if got := unbounded.Delay(100); got <= 0 {
		t.Fatalf("expected a positive delay, got %v", got)
	}
}

func TestBackoffJitterBounds(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(100*time.Millisecond),
		BackoffWithJitter(0.2),
	)
	for i := 0; i < 200; i++ {
		got := b.Delay(0)
		if got < 80*time.Millisecond || got > 120*time.Millisecond {
			t.Fatalf("jittered delay %v outside ±20%% of 100ms", got)
		}
	}

	// Out-of-range jitter values are ignored.
	if got := NewBackoff(BackoffWithBase(time.Second), BackoffWithJitter(1.5)).Delay(0); got != time.Second {
		t.Fatalf("expected jitter to be ignored, got %v", got)
	}
	if got := NewBackoff(BackoffWithBase(time.Second), BackoffWithJitter(-1)).Delay(0); got != time.Second {
		t.Fatalf("expected negative jitter to be ignored, got %v", got)
	}
}

func TestBackoffInvalidOptionsIgnored(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(-time.Second),
		BackoffWithMax(-time.Second),
	)
	if got := b.Delay(0); got != 100*time.Millisecond {
		t.Fatalf("expected the default base, got %v", got)
	}
	if got := b.Delay(1000); got != 30*time.Second {
		t.Fatalf("expected the default cap, got %v", got)
	}
}

func TestNilBackoff(t *testing.T) {
	var b *Backoff
	if got := b.Delay(3); got != 0 {
		t.Fatalf("expected 0 for a nil backoff, got %v", got)
	}
}

func TestSleepBackoff(t *testing.T) {
	if err := SleepBackoff(context.Background(), 0); err != nil {
		t.Fatalf("expected a non-positive delay to return immediately, got %v", err)
	}
	if err := SleepBackoff(nil, time.Millisecond); err != nil {
		t.Fatalf("expected a nil context to behave like Background, got %v", err)
	}

	start := time.Now()
	if err := SleepBackoff(context.Background(), 20*time.Millisecond); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("expected to sleep at least 20ms, slept %v", elapsed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := SleepBackoff(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestBackoffFullJitterBounds(t *testing.T) {
	// Full jitter draws from [0, delay]; nothing may exceed the base delay in
	// the first attempt, and the cap is still hard at every attempt.
	b := NewBackoff(
		BackoffWithBase(100*time.Millisecond),
		BackoffWithMax(time.Second),
		BackoffWithFullJitter(true),
	)
	var sawSmall, sawLarge bool
	for i := 0; i < 500; i++ {
		got := b.Delay(0)
		if got < 0 || got > 100*time.Millisecond {
			t.Fatalf("full jitter delay %v outside [0, 100ms]", got)
		}
		if got < 25*time.Millisecond {
			sawSmall = true
		}
		if got > 75*time.Millisecond {
			sawLarge = true
		}
		if capped := b.Delay(64); capped > time.Second {
			t.Fatalf("full jitter exceeded the cap: %v", capped)
		}
	}
	if !sawSmall || !sawLarge {
		t.Fatal("expected full jitter to spread delays across the whole range")
	}
}

// TestBackoffJitterNeverExceedsCap pins the documented hard cap: ±ratio jitter
// applied to a capped delay must not push the result above max.
func TestBackoffJitterNeverExceedsCap(t *testing.T) {
	b := NewBackoff(
		BackoffWithBase(10*time.Millisecond),
		BackoffWithMax(20*time.Millisecond),
		BackoffWithJitter(0.5),
	)
	for i := 0; i < 500; i++ {
		if got := b.Delay(10); got > 20*time.Millisecond {
			t.Fatalf("jittered delay %v exceeded the 20ms cap", got)
		}
	}
}

// TestBackoffZeroBase documents that a zero base disables waiting (used by Retry
// when RetryWithBaseDelay(0) is requested).
func TestBackoffZeroBase(t *testing.T) {
	b := NewBackoff(BackoffWithBase(0))
	if got := b.Delay(3); got != 0 {
		t.Fatalf("expected no delay with a zero base, got %v", got)
	}
}

func TestBackoffNilOption(t *testing.T) {
	var nilOpt BackoffOption
	b := NewBackoff(nilOpt, BackoffWithBase(time.Second))
	if got := b.Delay(0); got != time.Second {
		t.Fatalf("expected a nil option to be ignored, got %v", got)
	}
}

func TestBackoffConcurrentUse(t *testing.T) {
	b := NewBackoff(BackoffWithBase(time.Millisecond), BackoffWithJitter(0.5))
	done := make(chan struct{})
	for i := 0; i < 16; i++ {
		go func(attempt int) {
			defer func() { done <- struct{}{} }()
			if got := b.Delay(attempt); got <= 0 {
				t.Errorf("expected a positive delay, got %v", got)
			}
		}(i % 5)
	}
	for i := 0; i < 16; i++ {
		<-done
	}
}
