package jack

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
)

// MetricType is the Prometheus type of a sample. It controls the "# TYPE" line
// so scrapers can apply the right rate/reset semantics: counters are treated as
// monotonically increasing and reset on restart, gauges are not.
type MetricType int

const (
	// MetricGauge is the zero value: a value that can go up and down.
	MetricGauge MetricType = iota
	// MetricCounter is a value that only increases (until the process restarts).
	MetricCounter
)

// String returns the Prometheus type name.
func (t MetricType) String() string {
	if t == MetricCounter {
		return "counter"
	}
	return "gauge"
}

// MetricSample is a single numeric observation produced by a component.
type MetricSample struct {
	// Name is the metric name (e.g. "tasks_completed"). WritePrometheus
	// sanitises it to [a-zA-Z0-9_:].
	Name string
	// Help is the optional help text emitted as "# HELP".
	Help string
	// Labels are optional key/value pairs emitted as {k="v"} in sorted order.
	Labels map[string]string
	// Type selects the "# TYPE" line. The zero value is MetricGauge; the
	// built-in collectors mark their cumulative totals as MetricCounter.
	Type MetricType
	// Value is the current value. Samples carry signed 64-bit values, so a
	// uint64 counter is exposed as int64 and would only become negative after
	// more than 2^63 events.
	Value int64
}

// MetricSink receives samples during a collection pass.
type MetricSink func(MetricSample)

// MetricsCollector exposes component metrics to an external monitoring system.
// Implementations must be safe for concurrent use and must not block.
type MetricsCollector interface {
	CollectMetrics(sink MetricSink)
}

// MetricsFunc adapts a plain function to MetricsCollector.
type MetricsFunc func(MetricSink)

// CollectMetrics implements MetricsCollector.
func (f MetricsFunc) CollectMetrics(sink MetricSink) { f(sink) }

// WritePrometheus writes the collected samples in Prometheus text exposition
// format (version 0.0.4). No third-party dependency is required, so the output
// can be scraped by Prometheus, VictoriaMetrics, the OTel collector, or
// anything else that understands the format.
//
//	if err := jack.WritePrometheus(w,
//		jack.WithName("api", pool),
//		jack.WithName("api", queue),
//	); err != nil {
//		return err
//	}
//
// Output is deterministic: samples are sorted by name and then by label set,
// and each metric name is described once with # HELP / # TYPE.
func WritePrometheus(w io.Writer, collectors ...MetricsCollector) error {
	return WritePrometheusWithPrefix(w, "", collectors...)
}

// WritePrometheusWithPrefix is WritePrometheus with every metric name prefixed
// (prefix "jack" turns "pool_tasks_completed" into "jack_pool_tasks_completed").
// An empty prefix is a no-op.
//
// Two collectors that emit the same series (same name and labels) result in an
// error rather than output Prometheus would reject at scrape time; disambiguate
// them with WithName.
func WritePrometheusWithPrefix(w io.Writer, prefix string, collectors ...MetricsCollector) error {
	if w == nil {
		return errors.New("jack: WritePrometheus: nil writer")
	}
	prefix = sanitiseMetricName(prefix)

	series := make([]metricSeries, 0, 16*len(collectors))
	sink := func(s MetricSample) {
		if s.Name == "" {
			return
		}
		series = append(series, newMetricSeries(prefix, s))
	}
	for _, c := range collectors {
		if c != nil {
			c.CollectMetrics(sink)
		}
	}

	// Sorting by (name, labels) gives the deterministic exposition order and
	// puts duplicate series next to each other. Both fields are pre-rendered, so
	// the comparator only compares strings.
	sort.Slice(series, func(i, j int) bool {
		if series[i].name != series[j].name {
			return series[i].name < series[j].name
		}
		return series[i].labels < series[j].labels
	})

	var b strings.Builder
	b.Grow(len(series) * 48)
	described := make(map[string]MetricType, len(series))
	for i := range series {
		s := &series[i]
		if i > 0 && s.name == series[i-1].name && s.labels == series[i-1].labels {
			return fmt.Errorf("jack: WritePrometheus: duplicate series %s%s; give each collector a unique name with WithName",
				s.name, s.labels)
		}
		if prev, done := described[s.name]; done {
			if prev != s.typ {
				return fmt.Errorf("jack: WritePrometheus: metric %s is exposed as both %s and %s",
					s.name, prev, s.typ)
			}
		} else {
			described[s.name] = s.typ
			help := s.help
			if help == "" {
				help = s.name
			}
			b.WriteString("# HELP ")
			b.WriteString(s.name)
			b.WriteByte(' ')
			b.WriteString(sanitiseHelp(help))
			b.WriteString("\n# TYPE ")
			b.WriteString(s.name)
			b.WriteByte(' ')
			b.WriteString(s.typ.String())
			b.WriteByte('\n')
		}
		b.WriteString(s.name)
		b.WriteString(s.labels)
		b.WriteByte(' ')
		b.WriteString(strconv.FormatInt(s.value, 10))
		b.WriteByte('\n')
	}

	_, err := io.WriteString(w, b.String())
	return err
}

// metricSeries is a sample with its name and label block already sanitised and
// rendered, so sorting and writing never repeat that work.
type metricSeries struct {
	name   string
	labels string // rendered {"k"="v",...} block, or "" when unlabelled
	help   string
	typ    MetricType
	value  int64
}

// newMetricSeries sanitises a sample once, up front.
func newMetricSeries(prefix string, s MetricSample) metricSeries {
	name := s.Name
	if !validMetricName(name) {
		name = sanitiseMetricName(name)
	}
	if prefix != "" {
		name = prefix + "_" + name
	}
	return metricSeries{
		name:   name,
		labels: renderLabels(s.Labels),
		help:   s.Help,
		typ:    s.Type,
		value:  s.Value,
	}
}

// renderLabels renders a label set as a sorted, escaped Prometheus block.
func renderLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.Grow(2 + len(keys)*16)
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(sanitiseMetricName(k))
		b.WriteString(`="`)
		b.WriteString(sanitiseLabelValue(labels[k]))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// WithName attaches a name label to a collector so several instances of the
// same component type can be exposed side by side:
//
//	jack.WritePrometheus(w,
//		jack.WithName("api", apiPool),
//		jack.WithName("batch", batchPool),
//	)
//
// The name is applied as the "name" label rather than as a prefix, so metric
// names stay stable: pool_tasks_completed{name="api"}.
func WithName(name string, c MetricsCollector) MetricsCollector {
	return MetricsFunc(func(sink MetricSink) {
		if c == nil {
			return
		}
		c.CollectMetrics(func(s MetricSample) {
			if name == "" {
				sink(s)
				return
			}
			labels := make(map[string]string, len(s.Labels)+1)
			for k, v := range s.Labels {
				labels[k] = v
			}
			labels["name"] = name
			sink(MetricSample{Name: s.Name, Help: s.Help, Labels: labels, Type: s.Type, Value: s.Value})
		})
	})
}

// MergeCollectors combines collectors into one; use it to build a per-service
// registry.
func MergeCollectors(collectors ...MetricsCollector) MetricsCollector {
	return MetricsFunc(func(sink MetricSink) {
		for _, c := range collectors {
			if c != nil {
				c.CollectMetrics(sink)
			}
		}
	})
}

// validMetricName reports whether s is already a legal Prometheus metric or
// label name, which lets the common case skip sanitising (and its allocation).
func validMetricName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_', c == ':':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// sanitiseMetricName replaces characters that are invalid in a Prometheus
// metric or label name with underscores. Names that are already valid are
// returned unchanged without allocating.
func sanitiseMetricName(s string) string {
	if validMetricName(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_', r == ':':
			b.WriteRune(r)
		case r >= '0' && r <= '9' && i > 0:
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// sanitiseHelp keeps help text on a single line and escapes backslashes.
func sanitiseHelp(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	return strings.ReplaceAll(s, "\n", "\\n")
}

// sanitiseLabelValue escapes the characters Prometheus requires.
func sanitiseLabelValue(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "\"", "\\\"")
	return strings.ReplaceAll(s, "\n", "\\n")
}

// sortedLabels returns the label set as sorted key/value pairs.
func sortedLabels(labels map[string]string) [][2]string {
	out := make([][2]string, 0, len(labels))
	for k, v := range labels {
		out = append(out, [2]string{sanitiseMetricName(k), v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}

// labelKey builds a stable sort key for a label set.
func labelKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	var b strings.Builder
	for _, kv := range sortedLabels(labels) {
		b.WriteString(kv[0])
		b.WriteByte('=')
		b.WriteString(kv[1])
		b.WriteByte(';')
	}
	return b.String()
}
