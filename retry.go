package jack

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

var (
	ErrRetryExhausted = errors.New("retry attempts exhausted")
	// ErrRetryNilFunc is returned by Do when no function is supplied.
	ErrRetryNilFunc = errors.New("jack: retry function is nil")
)

// RetryMetrics tracks retry operational statistics.
type RetryMetrics struct {
	Attempts  atomic.Uint64 // total individual calls (including first)
	Successes atomic.Uint64 // calls that ultimately succeeded
	Failures  atomic.Uint64 // calls that exhausted all retries
	Timeouts  atomic.Uint64 // attempts abandoned due to context deadline
}

// RetryOption configures a Retry.
type RetryOption func(*Retry)

// RetryWithMaxAttempts sets the total number of attempts (initial + retries).
// Default is 3.
func RetryWithMaxAttempts(n int) RetryOption {
	return func(p *Retry) {
		if n > 0 {
			p.maxAttempts = n
		}
	}
}

// RetryWithBaseDelay sets the initial delay before the first retry (default 100ms).
func RetryWithBaseDelay(d time.Duration) RetryOption {
	return func(p *Retry) {
		if d >= 0 {
			p.baseDelay = d
		}
	}
}

// RetryWithMaxDelay caps the backoff delay (default 30s).
func RetryWithMaxDelay(d time.Duration) RetryOption {
	return func(p *Retry) {
		if d > 0 {
			p.maxDelay = d
		}
	}
}

// RetryWithMultiplier sets the exponential backoff multiplier (default 2.0).
func RetryWithMultiplier(m float64) RetryOption {
	return func(p *Retry) {
		if m >= 1 {
			p.multiplier = m
		}
	}
}

// RetryWithJitter enables full jitter on the backoff delay (default true).
// Full jitter randomises each delay in [0, computed_delay] to spread load.
func RetryWithJitter(enabled bool) RetryOption {
	return func(p *Retry) { p.jitter = enabled }
}

// RetryWithBackoff replaces the delay calculation with a shared Backoff, so a
// service can use one policy for both manual retry loops and Retry.Do. The
// policy's jitter strategy is used as-is (its cap still applies).
func RetryWithBackoff(b *Backoff) RetryOption {
	return func(p *Retry) {
		if b != nil {
			p.backoff = b
		}
	}
}

// RetryWithRetryIf replaces the default retry predicate.
// By default all non-nil errors are retried. Supply a custom function to skip
// retrying on permanent errors (e.g. 404, validation failures).
func RetryWithRetryIf(fn func(error) bool) RetryOption {
	return func(p *Retry) {
		if fn != nil {
			p.retryIf = fn
		}
	}
}

// RetryWithOnRetry registers a callback invoked before each retry with the
// attempt number (1-based) and the error that triggered the retry.
func RetryWithOnRetry(fn func(attempt int, err error)) RetryOption {
	return func(p *Retry) { p.onRetry = fn }
}

// Retry defines how retries are performed. Create one once and reuse it
// across many Do / DoCtx calls — it is safe for concurrent use.
type Retry struct {
	maxAttempts int
	baseDelay   time.Duration // folded into backoff at construction
	maxDelay    time.Duration // folded into backoff at construction
	multiplier  float64       // folded into backoff at construction
	jitter      bool          // folded into backoff at construction
	backoff     *Backoff
	retryIf     func(error) bool
	onRetry     func(attempt int, err error)
	metrics     *RetryMetrics
}

// NewRetry constructs a Retry with sensible defaults.
func NewRetry(opts ...RetryOption) *Retry {
	p := &Retry{
		maxAttempts: 3,
		baseDelay:   defaultBackoffBase,
		maxDelay:    defaultBackoffMax,
		multiplier:  defaultBackoffMultiplier,
		jitter:      true,
		retryIf:     func(err error) bool { return err != nil },
		metrics:     &RetryMetrics{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.backoff == nil {
		p.backoff = p.buildBackoff()
	}
	return p
}

// buildBackoff translates the legacy delay options into a Backoff.
func (p *Retry) buildBackoff() *Backoff {
	opts := []BackoffOption{
		BackoffWithBase(p.baseDelay),
		BackoffWithMax(p.maxDelay),
	}
	if p.multiplier >= 1 {
		opts = append(opts, BackoffWithMultiplier(p.multiplier))
	}
	if p.jitter {
		opts = append(opts, BackoffWithFullJitter(true))
	}
	return NewBackoff(opts...)
}

// Metrics returns the policy's operational metrics.
func (p *Retry) Metrics() *RetryMetrics { return p.metrics }

// Do executes fn according to the policy, retrying on retryable errors.
// The provided context governs the total deadline; each individual attempt
// also respects context cancellation. A nil context behaves like
// context.Background().
// Returns the last error wrapped in ErrRetryExhausted if all attempts fail.
func (p *Retry) Do(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return ErrRetryNilFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// A Retry built as a zero value should still work: fall back to the
	// package defaults instead of dereferencing nil fields.
	maxAttempts := p.maxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	m := p.metrics
	if m == nil {
		m = &RetryMetrics{}
	}
	retryIf := p.retryIf
	if retryIf == nil {
		retryIf = func(err error) bool { return err != nil }
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			m.Timeouts.Add(1)
			return err
		}

		m.Attempts.Add(1)
		lastErr = fn(ctx)

		if lastErr == nil {
			m.Successes.Add(1)
			return nil
		}

		if isTimeout(lastErr) {
			m.Timeouts.Add(1)
		}

		if !retryIf(lastErr) {
			m.Failures.Add(1)
			return lastErr
		}

		if attempt == maxAttempts-1 {
			break
		}

		delay := p.delay(attempt)
		if p.onRetry != nil {
			p.onRetry(attempt+1, lastErr)
		}

		if !waitRetry(ctx, delay) {
			m.Timeouts.Add(1)
			return ctx.Err()
		}
	}

	m.Failures.Add(1)
	return errors.Join(ErrRetryExhausted, lastErr)
}

// waitRetry waits for d, or reports false when ctx finishes first. It uses one
// timer per call and stops it, unlike time.After in a loop, which keeps a timer
// armed for up to maxDelay after a cancelled call and shows up as memory growth
// under load.
func waitRetry(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// delay computes the backoff duration for a given attempt index (0-based).
func (p *Retry) delay(attempt int) time.Duration {
	if p.backoff == nil {
		return 0
	}
	return p.backoff.Delay(attempt)
}
