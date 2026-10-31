package jack

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrThrottled is returned by ThrottleStage when the throttle sheds a call.
	ErrThrottled = errors.New("jack: throttled")
	// ErrPipelineNoTerminal is returned when a Pipeline is executed without an
	// operation.
	ErrPipelineNoTerminal = errors.New("jack: pipeline has no terminal function")
)

// Stage is one step of a Pipeline.
//
// A stage receives the current context and a next function that invokes the rest
// of the pipeline (ending in the terminal operation). It may call next zero times
// to short-circuit the request, once to continue, or several times to repeat the
// remainder — RetryStage relies on that to re-attempt the downstream calls.
// Stages may pass a derived context to next (for example a timeout) and may
// inspect the error returned by the remainder.
type Stage func(ctx context.Context, next func(ctx context.Context) error) error

// Pipeline composes stages into a single reusable call path, so admission
// control, resilience and retry policy can be declared once and shared:
//
//	var pipe = jack.NewPipeline(
//		jack.BreakerStage(breaker),
//		jack.BulkheadStage(bulkhead, "payments", jack.PriorityHigh),
//		jack.ThrottleStage(throttle, jack.PriorityHigh),
//		jack.RateLimiterStage(limiter, jack.PriorityHigh),
//		jack.RetryStage(retry),
//	)
//
//	err := pipe.Do(ctx, func(ctx context.Context) error {
//		return client.Charge(ctx, req)
//	})
//
// Stages run in the order given, outermost first. A Pipeline is immutable and
// safe for concurrent use; Append returns a new pipeline.
type Pipeline struct {
	stages []Stage
}

// NewPipeline builds a pipeline from stages. Nil stages are ignored.
func NewPipeline(stages ...Stage) *Pipeline {
	out := make([]Stage, 0, len(stages))
	for _, s := range stages {
		if s != nil {
			out = append(out, s)
		}
	}
	return &Pipeline{stages: out}
}

// Len returns the number of stages.
func (p *Pipeline) Len() int {
	if p == nil {
		return 0
	}
	return len(p.stages)
}

// Append returns a new Pipeline with more stages appended; the receiver is
// unchanged, so pipelines can be shared safely.
func (p *Pipeline) Append(stages ...Stage) *Pipeline {
	combined := make([]Stage, 0, p.Len()+len(stages))
	if p != nil {
		combined = append(combined, p.stages...)
	}
	for _, s := range stages {
		if s != nil {
			combined = append(combined, s)
		}
	}
	return &Pipeline{stages: combined}
}

// Do runs the pipeline with fn as the terminal operation.
func (p *Pipeline) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	if fn == nil {
		return ErrPipelineNoTerminal
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || len(p.stages) == 0 {
		return fn(ctx)
	}
	return p.run(ctx, 0, fn)
}

// run executes stage i and lets it continue with run(i+1).
func (p *Pipeline) run(ctx context.Context, i int, fn func(ctx context.Context) error) error {
	if i >= len(p.stages) {
		return fn(ctx)
	}

	next := func(nextCtx context.Context) error {
		if nextCtx == nil {
			nextCtx = ctx
		}
		return p.run(nextCtx, i+1, fn)
	}
	return p.stages[i](ctx, next)
}

// stages for the built-in components

// BreakerStage rejects calls while the circuit is open and records the outcome.
func BreakerStage(b *Breaker) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if b == nil {
			return next(ctx)
		}
		return b.Call(ctx, next)
	}
}

// BulkheadStage caps concurrency for the given partition before continuing.
func BulkheadStage(b *Bulkhead, partition string, p Priority) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if b == nil {
			return next(ctx)
		}
		return b.Call(ctx, partition, p, next)
	}
}

// SemaphoreStage bounds concurrent executions by acquiring and releasing a slot.
func SemaphoreStage(s *Semaphore, p Priority) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if s == nil {
			return next(ctx)
		}
		if err := s.Acquire(ctx, p); err != nil {
			return err
		}
		defer s.Release()
		return next(ctx)
	}
}

// RateLimiterStage waits for a token, then continues. Tokens are consumed: they
// are not returned when the pipeline completes, which is the point of a rate
// limiter.
func RateLimiterStage(rl *RateLimiter, p Priority) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if rl == nil {
			return next(ctx)
		}
		if err := rl.Acquire(ctx, p); err != nil {
			return err
		}
		return next(ctx)
	}
}

// AdaptiveStage runs the remainder under an AdaptiveLimiter, which grows and
// shrinks its concurrency limit based on observed latencies.
func AdaptiveStage(a *AdaptiveLimiter, p Priority) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if a == nil {
			return next(ctx)
		}
		return a.Call(ctx, p, next)
	}
}

// ThrottleStage sheds calls locally with ErrThrottled when the throttle is
// applying backpressure for the given priority.
func ThrottleStage(t *Throttle, p Priority) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if t == nil {
			return next(ctx)
		}
		if !t.Allow(p) {
			return ErrThrottled
		}
		return next(ctx)
	}
}

// RetryStage retries the remainder of the pipeline according to the retry policy.
func RetryStage(r *Retry) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if r == nil {
			return next(ctx)
		}
		return r.Do(ctx, next)
	}
}

// TimeoutStage bounds the remainder of the pipeline with a deadline.
// A non-positive duration is a no-op.
func TimeoutStage(d time.Duration) Stage {
	return func(ctx context.Context, next func(context.Context) error) error {
		if d <= 0 {
			return next(ctx)
		}
		stageCtx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		return next(stageCtx)
	}
}
