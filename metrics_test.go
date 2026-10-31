package jack

import (
	"context"
	"strings"
	"testing"
	"time"
)

// collectAll gathers samples from collectors into a map keyed by name+labels.
func collectAll(t *testing.T, collectors ...MetricsCollector) map[string]MetricSample {
	t.Helper()
	out := make(map[string]MetricSample)
	for _, c := range collectors {
		c.CollectMetrics(func(s MetricSample) {
			key := s.Name + labelKey(s.Labels)
			if _, dup := out[key]; dup {
				t.Fatalf("duplicate sample %q", key)
			}
			out[key] = s
		})
	}
	return out
}

func TestWritePrometheusFormat(t *testing.T) {
	src := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "test_counter", Help: "A counter", Value: 5, Labels: map[string]string{"kind": "b"}})
		sink(MetricSample{Name: "test_counter", Help: "A counter", Value: 3, Labels: map[string]string{"kind": "a", "zone": "z1"}})
	})

	var b strings.Builder
	if err := WritePrometheus(&b, src); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}

	want := "# HELP test_counter A counter\n" +
		"# TYPE test_counter gauge\n" +
		"test_counter{kind=\"a\",zone=\"z1\"} 3\n" +
		"test_counter{kind=\"b\"} 5\n"
	if got := b.String(); got != want {
		t.Fatalf("unexpected exposition:\n got: %q\nwant: %q", got, want)
	}
}

func TestWritePrometheusEmptyAndNil(t *testing.T) {
	var b strings.Builder
	if err := WritePrometheus(&b, nil, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if b.Len() != 0 {
		t.Fatalf("expected no output, got %q", b.String())
	}

	if err := WritePrometheus(nil, nil); err == nil {
		t.Fatal("expected an error for a nil writer")
	}

	// Empty names are dropped instead of producing invalid exposition.
	empty := MetricsFunc(func(sink MetricSink) { sink(MetricSample{Name: ""}) })
	b.Reset()
	if err := WritePrometheus(&b, empty); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if b.Len() != 0 {
		t.Fatalf("expected no output for an empty metric name, got %q", b.String())
	}
}

func TestWritePrometheusPrefixAndSanitising(t *testing.T) {
	src := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "weird-name.with spaces", Help: "multi\nline", Value: 1, Labels: map[string]string{"la bel": "va\"lue"}})
	})

	var b strings.Builder
	if err := WritePrometheusWithPrefix(&b, "jack", src); err != nil {
		t.Fatalf("WritePrometheusWithPrefix: %v", err)
	}
	out := b.String()
	if !strings.Contains(out, "jack_weird_name_with_spaces{la_bel=\"va\\\"lue\"} 1") {
		t.Fatalf("unexpected exposition:\n%s", out)
	}
	if !strings.Contains(out, "# HELP jack_weird_name_with_spaces multi\\nline") {
		t.Fatalf("expected escaped help text, got:\n%s", out)
	}
	if !strings.Contains(out, "# TYPE jack_weird_name_with_spaces gauge") {
		t.Fatalf("expected a TYPE line, got:\n%s", out)
	}
}

func TestWithNameAndMergeCollectors(t *testing.T) {
	a := MetricsFunc(func(sink MetricSink) { sink(MetricSample{Name: "x", Value: 1}) })
	b := MetricsFunc(func(sink MetricSink) { sink(MetricSample{Name: "y", Value: 2}) })

	samples := collectAll(t,
		WithName("api", a),
		MergeCollectors(WithName("batch", b), nil),
	)

	if got, ok := samples[`xname=api;`]; !ok || got.Value != 1 || got.Labels["name"] != "api" {
		t.Fatalf("expected x labelled name=api, got %+v (present=%v)", got, ok)
	}
	if got, ok := samples[`yname=batch;`]; !ok || got.Value != 2 {
		t.Fatalf("expected y labelled name=batch, got %+v (present=%v)", got, ok)
	}

	// An empty name must not add a label.
	if got := collectAll(t, WithName("", a))[`x`]; got.Labels != nil {
		t.Fatalf("expected no labels for an empty name, got %v", got.Labels)
	}
}

// TestWritePrometheusCounterType checks that cumulative totals are exposed as
// counters (so rate() handles restarts) while state values stay gauges.
func TestWritePrometheusCounterType(t *testing.T) {
	src := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "requests_total", Help: "Requests", Type: MetricCounter, Value: 9})
		sink(MetricSample{Name: "in_flight", Help: "In flight", Value: 3})
	})

	var b strings.Builder
	if err := WritePrometheus(&b, src); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := b.String()
	if !strings.Contains(out, "# TYPE requests_total counter\n") {
		t.Fatalf("expected a counter TYPE line, got:\n%s", out)
	}
	if !strings.Contains(out, "# TYPE in_flight gauge\n") {
		t.Fatalf("expected a gauge TYPE line, got:\n%s", out)
	}
}

// TestWritePrometheusDuplicateSeries makes sure two collectors exposing the same
// series fail loudly instead of emitting a body Prometheus rejects at scrape
// time ("duplicate sample for timestamp").
func TestWritePrometheusDuplicateSeries(t *testing.T) {
	a := MetricsFunc(func(sink MetricSink) { sink(MetricSample{Name: "x", Value: 1}) })
	b := MetricsFunc(func(sink MetricSink) { sink(MetricSample{Name: "x", Value: 2}) })

	var buf strings.Builder
	err := WritePrometheus(&buf, a, b)
	if err == nil {
		t.Fatalf("expected a duplicate-series error, got output %q", buf.String())
	}
	if !strings.Contains(err.Error(), "duplicate series") || !strings.Contains(err.Error(), "WithName") {
		t.Fatalf("expected a helpful duplicate-series error, got %v", err)
	}

	// Labelling the collectors resolves the conflict.
	buf.Reset()
	if err := WritePrometheus(&buf, WithName("a", a), WithName("b", b)); err != nil {
		t.Fatalf("unexpected error with distinct names: %v", err)
	}
}

// TestWritersShareSeriesKeys guards the sort: two samples of the same metric with
// different labels must not be treated as duplicates.
func TestWritersShareSeriesKeys(t *testing.T) {
	src := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "x", Labels: map[string]string{"k": "1"}, Value: 1})
		sink(MetricSample{Name: "x", Labels: map[string]string{"k": "2"}, Value: 2})
	})
	var buf strings.Builder
	if err := WritePrometheus(&buf, src); err != nil {
		t.Fatalf("unexpected duplicate detection for distinct labels: %v", err)
	}
}

// TestWritePrometheusTypeConflict: a metric cannot be both a counter and a gauge
// in one exposition, so mixed collectors must fail loudly.
func TestWritePrometheusTypeConflict(t *testing.T) {
	a := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "x", Labels: map[string]string{"k": "1"}, Type: MetricCounter, Value: 1})
	})
	b := MetricsFunc(func(sink MetricSink) {
		sink(MetricSample{Name: "x", Labels: map[string]string{"k": "2"}, Value: 2})
	})

	var buf strings.Builder
	err := WritePrometheus(&buf, a, b)
	if err == nil {
		t.Fatalf("expected a type-conflict error, got %q", buf.String())
	}
	if !strings.Contains(err.Error(), "both counter and gauge") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCollectMetricsNilReceivers(t *testing.T) {
	sink := func(MetricSample) {}

	(*Pool)(nil).CollectMetrics(sink)
	(*Queue)(nil).CollectMetrics(sink)
	(*Semaphore)(nil).CollectMetrics(sink)
	(*RateLimiter)(nil).CollectMetrics(sink)
	(*Breaker)(nil).CollectMetrics(sink)
	(*AdaptiveLimiter)(nil).CollectMetrics(sink)
	(*Bulkhead)(nil).CollectMetrics(sink)
	(*Flight)(nil).CollectMetrics(sink)
	(*Leaser)(nil).CollectMetrics(sink)
	(*Reaper)(nil).CollectMetrics(sink)
	(*Lifetime)(nil).CollectMetrics(sink)
	(*Routines)(nil).CollectMetrics(sink)
	(*Accumulator)(nil).CollectMetrics(sink)
	(*Coalescer)(nil).CollectMetrics(sink)
	(*Throttle)(nil).CollectMetrics(sink)
	(*HashRing)(nil).CollectMetrics(sink)
	(*Doctor)(nil).CollectMetrics(sink)
	(*KeyedLocker)(nil).CollectMetrics(sink)
	(*LRU[string, int])(nil).CollectMetrics(sink)

	// Nil sinks must be tolerated too.
	NewPool(1).CollectMetrics(nil)
	NewHashRing().CollectMetrics(nil)
}

// TestCollectorsReportLiveValues exercises every collector against a live
// component and checks a representative sample from each.
func TestCollectorsReportLiveValues(t *testing.T) {
	pool := NewPool(1)
	if err := pool.Submit(Func(func() error { return nil })); err != nil {
		t.Fatalf("submit: %v", err)
	}
	_ = pool.Shutdown(time.Second)

	q := NewQueue(func(context.Context, any) error { return nil }, QueueWithWorkers(1))
	if err := q.Enqueue(PriorityHigh, 1); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	q.Close()

	sem := NewSemaphore(2)
	if sem.TryAcquire(PriorityHigh) {
		sem.Release()
	}
	sem.Close()

	rl := NewRateLimiter(10, 5)
	rl.Allow(PriorityHigh)
	rl.Close()

	br := NewBreaker("b", BreakerWithThreshold(1))
	_ = br.Call(context.Background(), func(context.Context) error { return nil })

	al := NewAdaptiveLimiter()
	_ = al.Call(context.Background(), PriorityHigh, func(context.Context) error { return nil })

	bh := NewBulkhead(BulkheadWithPartition("p", 2))
	_ = bh.Call(context.Background(), "p", PriorityHigh, func(context.Context) error { return nil })
	bh.Close()

	fl := NewFlight()
	if _, err := fl.Do("k", func() (interface{}, error) { return 1, nil }); err != nil {
		t.Fatalf("flight: %v", err)
	}

	lm := NewLeaser(NewSemaphore(1))
	lease, err := lm.Acquire(context.Background(), "id", PriorityHigh, time.Hour)
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	_ = lease.Release()
	lm.Close()

	rp := NewReaper(time.Hour, ReaperWithHandler(func(context.Context, string) {}))
	rp.Touch("x")
	rp.Stop()

	lt := NewLifetime()
	lt.ScheduleTimed(context.Background(), "t", func(context.Context, string) {}, time.Hour)
	lt.StopAll()

	rt := NewRoutines()
	rt.Spawn("w", func(context.Context) error { return nil })
	rt.Stop()

	acc := NewAccumulator(func([]any) error { return nil })
	if err := acc.Add(1); err != nil {
		t.Fatalf("accumulator add: %v", err)
	}
	_ = acc.Close()

	co := NewCoalescer(func([]interface{}) error { return nil }, 10, time.Hour)
	if err := co.Add(1); err != nil {
		t.Fatalf("coalescer add: %v", err)
	}
	_ = co.Close()

	th := NewThrottle(priorityCount)
	th.Allow(PriorityHigh)

	ring := NewHashRing()
	ring.Add("a", "b", "c")

	locks := NewKeyedLocker()
	locks.Do("k", func() {})
	cache := NewLRU[string, int](4)
	cache.Put("a", 1)
	cache.Get("a")
	cache.Get("missing")
	if _, _, err := cache.GetOrLoad(context.Background(), "b", func(context.Context) (int, error) {
		return 2, nil
	}); err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}

	doc := NewDoctor(DoctorWithPool(NewPool(1)))
	defer doc.StopAll(time.Second)

	samples := collectAll(t, pool, q, sem, rl, br, al, bh, fl, lm, rp, lt, rt, acc, co, th, ring, locks, cache, doc)

	checks := []struct {
		key  string
		want int64
	}{
		{"pool_tasks_submitted", 1},
		{"queue_enqueued", 1},
		{"semaphore_capacity", 2},
		{"ratelimiter_tokens_consumed", 1},
		{"ratelimiter_burst", 5},
		{"breaker_successes", 1},
		{"adaptive_acquired", 1},
		{"bulkhead_capacitypartition=p;", 2},
		{"flight_leaders", 1},
		{"leaser_released", 1},
		{"reaper_touch_calls", 1},
		{"lifetime_schedule_calls", 1},
		{"routines_spawned", 1},
		{"accumulator_items_added", 1},
		{"coalescer_items", 1},
		{"throttle_requests_total", 1},
		{"throttle_rejection_probabilitypriority=low;", 0},
		{"hashring_nodes", 3},
		{"hashring_replicas", int64(defaultRingReplicas)},
		{"keyedlocker_locks", 1},
		{"keyedlocker_stripes", int64(defaultKeyedStripes)},
		{"lru_hits", 1},
		{"lru_misses", 2}, // "missing" + the GetOrLoad cache probe
		{"lru_size", 2},
		{"lru_capacity", 4},
		{"lru_loads", 1},
		{"doctor_checks_total", 0},
	}
	for _, c := range checks {
		got, ok := samples[c.key]
		if !ok {
			t.Fatalf("missing sample %q (have %d samples)", c.key, len(samples))
		}
		if got.Value != c.want {
			t.Fatalf("%s = %d, want %d", c.key, got.Value, c.want)
		}
		if got.Help == "" {
			t.Fatalf("%s is missing help text", c.key)
		}
	}

	// The ring exposes one series per physical node in the log as well.
	if len(samples) < 60 {
		t.Fatalf("expected a rich metric set, got only %d samples", len(samples))
	}
}
