// Package jack is a toolkit of composable concurrency and resilience
// primitives for Go services: worker pools, backpressure, rate limiting,
// circuit breaking, hedging, graceful shutdown, leases and consistent hashing.
//
// # Design principles
//
//   - Context first. Blocking operations take a context.Context and return its
//     error instead of leaking goroutines or blocking forever.
//   - Bounded by default. Every queue, pool and limiter has a capacity and
//     fails fast (or sheds load) instead of growing without limit.
//   - Cheap fast paths. Semaphore.TryAcquire, RateLimiter.Allow, PLocalCounter
//     and HashRing.Get are lock-free (atomics only); Pool.Submit takes a shared
//     read lock solely to make channel close safe. Slow paths queue per
//     priority so high-priority work is served first.
//   - Panics are values. Callbacks run through recovery and surface panics as
//     *CaughtPanic, so a panicking handler cannot take a worker (or a process)
//     down silently.
//   - Observable. Every component exposes atomic metrics; see Metrics on each
//     type and WritePrometheus for exposition.
//
// # Building blocks
//
// Execution: Pool, Queue, Runner, Group, Go, Async/Future, Routines, Looper,
// Scheduler.
//
// Backpressure and admission: Semaphore, RateLimiter (token bucket with
// Reservation), Throttle, AdaptiveLimiter, Bulkhead, Queue.
//
// Resilience: Breaker, Retry, Hedger, Leaser (leases over Semaphore), Latch,
// Gate, Flight, OnceGroup, Pipeline (composed stages), Backoff.
//
// Data and batching: Coalescer, Accumulator, Debouncer, Reaper (TTL),
// Lifetime (timed callbacks), Observable, PLocal, LRU (bounded cache),
// HashRing (consistent hashing).
//
// Lifecycle: Shutdown (ordered cleanup), Doctor/Patient (health checks),
// Safely (context-aware mutex), KeyedLocker (per-key mutex), Helpers (Wait,
// Execute, Repeat, Parallel).
//
// # Composition
//
// Primitives are designed to be layered. A typical request path narrows from
// cheap rejection to expensive work:
//
//	Queue → Breaker → Bulkhead → AdaptiveLimiter → Throttle
//	      → RateLimiter → Hedger → Retry → upstream
//
// The outermost stage fails fastest, so overloaded systems shed work before
// spending resources on it.
//
// # Errors
//
// Sentinel errors are exported per component (ErrPoolClosed, ErrQueueFull,
// ErrBreakerOpen, ErrRateLimiterClosed, ErrLeaseExpired, …) and are safe to
// compare with errors.Is. Retry wraps the final error with ErrRetryExhausted.
//
// # Observability
//
// Each component exposes a typed *Metrics struct built from atomics, so it can
// be read from any goroutine without locking. Implement MetricsCollector (or
// use MetricsFunc) and pass collectors to WritePrometheus to expose them to a
// Prometheus-compatible scraper without adding a dependency. Cumulative totals
// are exported as counters and state values as gauges; two collectors exposing
// the same series produce an error rather than a body a scraper would reject
// (use WithName to tell instances apart).
//
// The counters are incremented on the operation path, so they are kept cheap:
// atomics only, per stripe where a component is striped (KeyedLocker sums them
// when Metrics is called). The exposition path sorts and renders each series
// once per scrape instead of inside the sort comparator.
package jack
