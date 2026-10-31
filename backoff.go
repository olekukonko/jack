package jack

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

// Defaults for a Backoff built with NewBackoff and no options.
const (
	defaultBackoffBase       = 100 * time.Millisecond
	defaultBackoffMax        = 30 * time.Second
	defaultBackoffMultiplier = 2.0
)

// BackoffOption configures a Backoff.
type BackoffOption func(*backoffConfig)

type backoffConfig struct {
	base       time.Duration
	max        time.Duration
	multiplier float64
	jitter     float64
	fullJitter bool
}

// BackoffWithBase sets the delay used for attempt 0 (default 100ms).
// Zero disables waiting; negative values are ignored.
func BackoffWithBase(d time.Duration) BackoffOption {
	return func(c *backoffConfig) {
		if d >= 0 {
			c.base = d
		}
	}
}

// BackoffWithMax sets the hard cap for the returned delay (default 30s).
// Jitter is applied inside the cap, so the result never exceeds it.
// Non-positive values are ignored.
func BackoffWithMax(d time.Duration) BackoffOption {
	return func(c *backoffConfig) {
		if d > 0 {
			c.max = d
		}
	}
}

// BackoffWithMultiplier sets the growth factor per attempt (default 2.0).
// A value of 1 produces a constant delay; values below 1 are ignored.
func BackoffWithMultiplier(m float64) BackoffOption {
	return func(c *backoffConfig) {
		if m >= 1 {
			c.multiplier = m
		}
	}
}

// BackoffWithJitter spreads each delay by ±ratio (0 disables jitter, 0.2 means
// ±20%). Jitter prevents retry storms from synchronising across processes, but
// keeps a floor of (1-ratio)×delay: a client that just failed still waits.
// Values outside [0, 1) are ignored. See BackoffWithFullJitter for the variant
// that can spread all the way down to zero.
func BackoffWithJitter(ratio float64) BackoffOption {
	return func(c *backoffConfig) {
		if ratio >= 0 && ratio < 1 {
			c.jitter = ratio
		}
	}
}

// BackoffWithFullJitter selects the "full jitter" strategy: each delay is drawn
// uniformly from [0, cappedDelay] instead of being spread around it. This is the
// variant recommended for retried network calls (it decorrelates clients most
// aggressively), and it is what Retry uses by default. It takes precedence over
// BackoffWithJitter.
func BackoffWithFullJitter(enabled bool) BackoffOption {
	return func(c *backoffConfig) { c.fullJitter = enabled }
}

// Backoff computes exponential backoff delays with optional jitter.
//
// It is stateless and safe for concurrent use: callers pass the attempt index
// (0-based), which makes it usable inside request handlers without shared state.
//
//	backoff := jack.NewBackoff(
//		jack.BackoffWithBase(50*time.Millisecond),
//		jack.BackoffWithMax(2*time.Second),
//		jack.BackoffWithFullJitter(true),
//	)
//	for attempt := 0; ; attempt++ {
//		if err := call(); err == nil {
//			return nil
//		} else if waitErr := jack.SleepBackoff(ctx, backoff.Delay(attempt)); waitErr != nil {
//			return waitErr
//		}
//	}
type Backoff struct {
	base       time.Duration
	max        time.Duration
	multiplier float64
	jitter     float64
	fullJitter bool
}

// NewBackoff creates a Backoff. Defaults: 100ms base, 30s cap, 2.0 multiplier,
// no jitter.
func NewBackoff(opts ...BackoffOption) *Backoff {
	cfg := backoffConfig{
		base:       defaultBackoffBase,
		max:        defaultBackoffMax,
		multiplier: defaultBackoffMultiplier,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Backoff{
		base:       cfg.base,
		max:        cfg.max,
		multiplier: cfg.multiplier,
		jitter:     cfg.jitter,
		fullJitter: cfg.fullJitter,
	}
}

// Delay returns the wait before attempt (0-based):
//
//	base × multiplier^attempt, capped at max, then jittered
//
// The growth is exponential: with the defaults, attempts 0..5 yield 100ms,
// 200ms, 400ms, 800ms, 1.6s and 3.2s. The cap is hard: the returned value is
// always in [0, max], even with jitter, so callers can rely on it to bound
// latency. Negative attempts are treated as 0. The result is never negative and
// Delay allocates nothing, so it is safe in tight retry loops.
func (b *Backoff) Delay(attempt int) time.Duration {
	if b == nil {
		return 0
	}
	if attempt < 0 {
		attempt = 0
	}

	d := exponentialDelay(b.base, b.max, b.multiplier, attempt)
	if d <= 0 {
		return 0
	}

	switch {
	case b.fullJitter:
		// Uniform in [0, d]: the "full jitter" strategy.
		d = time.Duration(rand.Float64() * float64(d))
	case b.jitter > 0:
		// ±ratio around d.
		delta := float64(d) * b.jitter
		d = time.Duration(float64(d) - delta + rand.Float64()*2*delta)
	}

	// Jitter may push the delay past the cap; for absurd durations the float
	// arithmetic above can also round negative.
	if d < 0 {
		return 0
	}
	if b.max > 0 && d > b.max {
		return b.max
	}
	return d
}

// exponentialDelay returns min(base × multiplier^attempt, max) without ever
// overflowing time.Duration or producing a non-finite value.
//
// The naive implementation — float64(base) * math.Pow(multiplier, attempt), then
// convert — breaks down for large attempt counts: math.Pow saturates to +Inf and
// converting +Inf or NaN to time.Duration yields an implementation-defined,
// usually negative value. Callers turn that into "no wait at all", producing a
// busy retry loop exactly when the system is already overloaded. Clamping in
// float space before the conversion avoids that.
func exponentialDelay(base, max time.Duration, multiplier float64, attempt int) time.Duration {
	if base <= 0 {
		return 0
	}
	if max > 0 && base >= max {
		return max
	}
	if attempt == 0 || multiplier <= 1 {
		return base
	}

	d := float64(base) * math.Pow(multiplier, float64(attempt))
	switch {
	case math.IsNaN(d), math.IsInf(d, 1), d >= float64(math.MaxInt64):
		if max > 0 {
			return max
		}
		return time.Duration(math.MaxInt64)
	}
	out := time.Duration(d)
	if max > 0 && out > max {
		return max
	}
	return out
}

// SleepBackoff waits for d, returning early with ctx.Err() if the context is
// done. A non-positive duration returns nil immediately.
func SleepBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
