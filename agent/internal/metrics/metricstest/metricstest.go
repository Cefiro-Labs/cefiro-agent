// Package metricstest reads the metrics the agent serves, for tests: a
// collector on a private registry, and the process-wide registry for the
// families that have no collector (errors, panics, drops).
package metricstest

import (
	"sort"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// Gatherer reads the families of one registry.
type Gatherer struct {
	t testing.TB
	g prometheus.Gatherer
}

// Series is one series as served: its labels and, by kind, its value or its
// histogram count and sum.
type Series struct {
	Labels map[string]string
	Value  float64 // counter or gauge value
	Count  uint64  // histogram observations
	Sum    float64 // histogram sum
}

// New returns a collector registered on a private registry and a Gatherer
// over that registry.
func New(t testing.TB) (*metrics.Collector, *Gatherer) {
	t.Helper()
	reg := prometheus.NewRegistry()
	collector, err := metrics.NewCollector(reg)
	if err != nil {
		t.Fatalf("metrics.NewCollector: %v", err)
	}
	return collector, &Gatherer{t: t, g: reg}
}

// Default returns a Gatherer over the process-wide registry, where
// cefiro_storage_agent_errors_total, cefiro_storage_agent_panics_total and
// cefiro_storage_agent_data_dropped_total live. They accumulate across a test binary:
// read a delta (a value before and after), not an absolute.
func Default(t testing.TB) *Gatherer {
	return &Gatherer{t: t, g: prometheus.DefaultGatherer}
}

// Gather returns every family served.
func (g *Gatherer) Gather() []*dto.MetricFamily {
	g.t.Helper()
	families, err := g.g.Gather()
	if err != nil {
		g.t.Fatalf("gather: %v", err)
	}
	return families
}

// Series lists the series of the family name whose labels include every
// key/value pair given (labels is key, value, key, value...), ordered by
// their label values. A family or series that is not served yields none.
func (g *Gatherer) Series(name string, labels ...string) []Series {
	g.t.Helper()
	if len(labels)%2 != 0 {
		g.t.Fatalf("metricstest: labels of %s must be key/value pairs", name)
	}
	var out []Series
	for _, f := range g.Gather() {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			s := Series{Labels: map[string]string{}}
			for _, l := range m.GetLabel() {
				s.Labels[l.GetName()] = l.GetValue()
			}
			if !includes(s.Labels, labels) {
				continue
			}
			switch {
			case m.GetCounter() != nil:
				s.Value = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				s.Value = m.GetGauge().GetValue()
			case m.GetHistogram() != nil:
				s.Count = m.GetHistogram().GetSampleCount()
				s.Sum = m.GetHistogram().GetSampleSum()
			}
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return key(out[i].Labels) < key(out[j].Labels) })
	return out
}

func includes(have map[string]string, pairs []string) bool {
	for i := 0; i < len(pairs); i += 2 {
		if v, ok := have[pairs[i]]; !ok || v != pairs[i+1] {
			return false
		}
	}
	return true
}

func key(labels map[string]string) string {
	names := make([]string, 0, len(labels))
	for n := range labels {
		names = append(names, n)
	}
	sort.Strings(names)
	var k string
	for _, n := range names {
		k += n + "=" + labels[n] + "\xff"
	}
	return k
}

// Counter is the sum of the counter family name over the series that include
// the given labels (key, value, ...); zero when none is served.
func (g *Gatherer) Counter(name string, labels ...string) float64 {
	g.t.Helper()
	var total float64
	for _, s := range g.Series(name, labels...) {
		total += s.Value
	}
	return total
}

// Gauge is the value of the gauge family name for the series that includes the
// given labels; ok is false when none is served. With several matches it is
// their sum.
func (g *Gatherer) Gauge(name string, labels ...string) (value float64, ok bool) {
	g.t.Helper()
	series := g.Series(name, labels...)
	for _, s := range series {
		value += s.Value
	}
	return value, len(series) > 0
}

// Histogram is the observation count and sum of the histogram family name over
// the series that include the given labels; zero when none is served.
func (g *Gatherer) Histogram(name string, labels ...string) (count uint64, sum float64) {
	g.t.Helper()
	for _, s := range g.Series(name, labels...) {
		count += s.Count
		sum += s.Sum
	}
	return count, sum
}

// By sums the counter or gauge family name per value of the label label, over
// the series that include the given labels. A series without the label counts
// under "".
func (g *Gatherer) By(name, label string, labels ...string) map[string]float64 {
	g.t.Helper()
	out := map[string]float64{}
	for _, s := range g.Series(name, labels...) {
		out[s.Labels[label]] += s.Value
	}
	return out
}

// Delta is the increase of a counter family since Watch. The families of the
// process-wide registry (errors, panics, drops) accumulate across a test
// binary, so a test reads what it added, not the total.
type Delta struct {
	g      *Gatherer
	name   string
	before []Series
}

// Watch snapshots the counter family name for later Added calls.
func (g *Gatherer) Watch(name string) *Delta {
	g.t.Helper()
	return &Delta{g: g, name: name, before: g.Series(name)}
}

// Added is how much the series that include the given labels (key, value, ...)
// grew since Watch.
func (d *Delta) Added(labels ...string) float64 {
	d.g.t.Helper()
	var before float64
	for _, s := range d.before {
		if includes(s.Labels, labels) {
			before += s.Value
		}
	}
	return d.g.Counter(d.name, labels...) - before
}
