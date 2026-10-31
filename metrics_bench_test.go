package jack

import (
	"fmt"
	"io"
	"testing"
)

// benchmarkCollector emits n labelled samples, mirroring a component with many
// per-partition series.
func benchmarkCollector(n int) MetricsCollector {
	return MetricsFunc(func(sink MetricSink) {
		for i := 0; i < n; i++ {
			sink(MetricSample{
				Name:   "bench_requests",
				Help:   "Benchmark series",
				Labels: map[string]string{"partition": fmt.Sprintf("p%d", i), "zone": "eu-west-1"},
				Value:  int64(i),
			})
			sink(MetricSample{
				Name:   "bench_latency_ns",
				Help:   "Benchmark latency",
				Labels: map[string]string{"partition": fmt.Sprintf("p%d", i)},
				Value:  int64(i * 100),
			})
		}
	})
}

func BenchmarkWritePrometheus(b *testing.B) {
	for _, collectors := range []int{1, 5, 20} {
		b.Run(fmt.Sprintf("collectors=%d", collectors), func(b *testing.B) {
			srcs := make([]MetricsCollector, collectors)
			for i := range srcs {
				srcs[i] = WithName(fmt.Sprintf("c%d", i), benchmarkCollector(10)) // 20 samples each
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := WritePrometheus(io.Discard, srcs...); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestScrapeAllocs is a guard for the exposition path: rendering a series must
// cost a small constant number of allocations. The previous implementation
// rebuilt and re-sorted label keys inside the sort comparator, which cost ~77
// allocations per sample.
func TestScrapeAllocs(t *testing.T) {
	samples := make([]MetricSample, 0, 40)
	for i := 0; i < 20; i++ {
		samples = append(samples,
			MetricSample{
				Name:   "bench_requests",
				Help:   "Benchmark series",
				Labels: map[string]string{"partition": fmt.Sprintf("p%d", i), "zone": "eu-west-1"},
				Value:  int64(i),
			},
			MetricSample{
				Name:   "bench_latency_ns",
				Help:   "Benchmark latency",
				Labels: map[string]string{"partition": fmt.Sprintf("p%d", i)},
				Value:  int64(i * 100),
			},
		)
	}
	src := MetricsFunc(func(sink MetricSink) {
		for _, s := range samples {
			sink(s)
		}
	})

	allocs := testing.AllocsPerRun(50, func() {
		if err := WritePrometheus(io.Discard, src); err != nil {
			t.Fatalf("WritePrometheus: %v", err)
		}
	})
	if perSeries := allocs / float64(len(samples)); perSeries > 5 {
		t.Fatalf("%.0f allocations for %d series (%.1f per series), expected a small constant",
			allocs, len(samples), perSeries)
	}
}
