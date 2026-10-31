package jack

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreakerNameAndStateStrings(t *testing.T) {
	b := NewBreaker("payments", BreakerWithThreshold(3))
	if b.Name() != "payments" {
		t.Fatalf("expected name payments, got %q", b.Name())
	}

	cases := map[BreakerState]string{
		BreakerClosed:    "closed",
		BreakerOpen:      "open",
		BreakerHalfOpen:  "half-open",
		BreakerState(42): "unknown",
	}
	for state, want := range cases {
		if got := state.String(); got != want {
			t.Fatalf("BreakerState(%d).String() = %q, want %q", state, got, want)
		}
	}
}

func TestBulkheadOptionsAndPartitions(t *testing.T) {
	b := NewBulkhead(
		BulkheadWithPartition("db", 2),
		BulkheadWithDefaultCapacity(1),
		BulkheadWithSemaphoreOptions(SemaphoreWithMaxSojourn(100*time.Millisecond)),
	)
	defer b.Close()

	if got := b.Available("db"); got != 2 {
		t.Fatalf("expected 2 available in db, got %d", got)
	}
	if parts := b.Partitions(); len(parts) != 1 || parts[0] != "db" {
		t.Fatalf("expected [db], got %v", parts)
	}

	if err := b.Call(context.Background(), "db", PriorityHigh, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Call: %v", err)
	}
	if m := b.Metrics("db"); m == nil || m.AcquiredFast.Load() == 0 {
		t.Fatalf("expected acquisition metrics for db, got %+v", m)
	}

	// Auto-created partitions use the default capacity.
	if err := b.Call(context.Background(), "cache", PriorityHigh, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Call on auto partition: %v", err)
	}
	if got := b.Available("cache"); got != 1 {
		t.Fatalf("expected default capacity 1, got %d", got)
	}

	b.AddPartition("queue", 3)
	if got := b.Available("queue"); got != 3 {
		t.Fatalf("expected 3 available in queue, got %d", got)
	}
}

func TestFlightDoAndInFlight(t *testing.T) {
	collector := newEventCollector()
	obs := NewObservable[Event](1)
	defer obs.Shutdown()
	obs.Add(collector)

	f := NewFlight(FlightWithObservable(obs))

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		_, _ = f.Do("key", func() (interface{}, error) {
			close(started)
			<-release
			return "value", nil
		})
	}()

	<-started
	if !f.InFlight("key") {
		t.Fatal("expected the key to be in flight")
	}

	close(release)
	<-done
	if f.InFlight("key") {
		t.Fatal("expected the key to be cleared after completion")
	}

	waitForCondition(t, time.Second,
		func() bool { return len(collector.findEvents("key", "flight_done")) == 1 },
		"expected a flight_done event")
}

func TestHedgerOfMetrics(t *testing.T) {
	h := NewHedgerOf[int]()
	if h.Metrics() == nil {
		t.Fatal("expected metrics")
	}
	got, err := h.Do(context.Background(), func(context.Context) (int, error) { return 7, nil })
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if got != 7 {
		t.Fatalf("expected 7, got %v", got)
	}
	if n := h.Metrics().Requests.Load(); n != 1 {
		t.Fatalf("expected 1 request, got %d", n)
	}
}

func TestDebouncerStopAndIsPending(t *testing.T) {
	pool := NewPool(1)
	defer func() { _ = pool.Shutdown(time.Second) }()

	var ran atomic.Int32
	d := NewDebouncer(WithDebounceDelay(20*time.Millisecond), WithDebouncerPool(pool))

	d.Do(func() { ran.Add(1) })
	if !d.IsPending() {
		t.Fatal("expected a pending call after Do")
	}

	d.Stop()
	if d.IsPending() {
		t.Fatal("expected no pending calls after Stop")
	}

	d.Do(func() { ran.Add(1) })
	time.Sleep(60 * time.Millisecond)
	if got := ran.Load(); got != 0 {
		t.Fatalf("expected nothing to run after Stop, got %d executions", got)
	}
}

func TestCoalescerMetricsAndObservable(t *testing.T) {
	collector := newEventCollector()
	obs := NewObservable[Event](1)
	defer obs.Shutdown()
	obs.Add(collector)

	c := NewCoalescer(func([]interface{}) error { return nil }, 2, time.Second, CoalescerWithObservable(obs))

	c.Add(1) //nolint:errcheck
	if err := c.Add(2); err != nil {
		t.Fatalf("add: %v", err)
	}

	waitForCondition(t, time.Second,
		func() bool { return len(collector.findEvents("", "coalescer_flush")) == 1 },
		"expected a coalescer_flush event")

	m := c.Metrics()
	if m == nil {
		t.Fatal("expected metrics")
	}
	if got := m.Items.Load(); got != 2 {
		t.Fatalf("expected 2 items, got %d", got)
	}
	if got := m.Batches.Load(); got != 1 {
		t.Fatalf("expected 1 batch, got %d", got)
	}
}

func TestAdaptiveSmoothingOption(t *testing.T) {
	a := NewAdaptiveLimiter(AdaptiveWithSmoothingFactor(0.5))
	if a.smoothing != 0.5 {
		t.Fatalf("expected smoothing 0.5, got %v", a.smoothing)
	}
	if a.smoothing == 0 {
		t.Fatal("expected a non-zero default smoothing factor")
	}

	// Out-of-range values must be ignored rather than applied.
	if got := NewAdaptiveLimiter(AdaptiveWithSmoothingFactor(2)).smoothing; got == 2 {
		t.Fatal("expected smoothing factor > 1 to be ignored")
	}
	if got := NewAdaptiveLimiter(AdaptiveWithSmoothingFactor(0)).smoothing; got == 0 {
		t.Fatal("expected smoothing factor <= 0 to be ignored")
	}
}

// TestWaitAnyLargeSlice exercises the n > 8 futures path (reflect.Select).
func TestWaitAnyLargeSlice(t *testing.T) {
	futures := make([]*Future[int], 12)
	for i := range futures {
		idx := i
		futures[i] = Async(func() (int, error) {
			if idx == 7 {
				return 700, nil
			}
			time.Sleep(60 * time.Millisecond)
			return idx, nil
		})
	}

	index, val, err := WaitAny(futures...)
	if err != nil {
		t.Fatalf("WaitAny: %v", err)
	}
	if index != 7 || val != 700 {
		t.Fatalf("expected index 7 value 700, got index %d value %d", index, val)
	}
	for _, f := range futures {
		_, _ = f.Await()
	}
}

func TestWorkerLogger(t *testing.T) {
	w := newWorker(3, make(chan job), &sync.WaitGroup{}, nil, nil)
	if w.logger == nil {
		t.Fatal("expected a default worker logger")
	}
	if got := w.Logger(logger); got != w {
		t.Fatal("Logger must return the worker for chaining")
	}
	w.Logger(nil) // nil is ignored
	if w.logger == nil {
		t.Fatal("expected the logger to survive a nil override")
	}
}

func TestDoctorOptions(t *testing.T) {
	pool := NewPool(1)
	d := NewDoctor(
		DoctorWithPool(pool),
		DoctorWithGlobalTimeout(2*time.Second),
		DoctorWithMaxConcurrent(5),
		DoctorWithVerbose(true),
		DoctorWithLogger(logger),
		DoctorWithObservable(nil), // nil is ignored
	)
	defer d.StopAll(time.Second)

	if d.globalTimeout != 2*time.Second {
		t.Fatalf("expected global timeout 2s, got %v", d.globalTimeout)
	}
	if d.maxConcurrent != 5 {
		t.Fatalf("expected max concurrent 5, got %d", d.maxConcurrent)
	}
	if !d.verbose.Load() {
		t.Fatal("expected verbose mode")
	}
	if d.logger == nil {
		t.Fatal("expected a logger")
	}
	if d.Metrics() == nil {
		t.Fatal("expected doctor metrics")
	}
}
