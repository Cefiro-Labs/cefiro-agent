package metrics

import (
	"slices"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// gaugeSet is a gauge family that reports what was last stored for each label
// combination. A GaugeVec cannot replace it: it cannot enumerate its label
// values, which the namespace pruning (retain) and the watcher balance (add
// deletes a series at zero) need. Hold it by pointer.
type gaugeSet struct {
	desc *prometheus.Desc
	mu   sync.Mutex
	vals map[string]gaugeSeries
}

type gaugeSeries struct {
	labels []string
	value  float64
}

func newGaugeSet(name, help string, labelNames []string) *gaugeSet {
	return &gaugeSet{desc: prometheus.NewDesc(name, help, labelNames, nil)}
}

// seriesKey joins label values with a byte that cannot occur in UTF-8 text.
func seriesKey(labels []string) string { return strings.Join(labels, "\xff") }

// Describe implements prometheus.Collector.
func (g *gaugeSet) Describe(ch chan<- *prometheus.Desc) { ch <- g.desc }

// Collect implements prometheus.Collector.
func (g *gaugeSet) Collect(ch chan<- prometheus.Metric) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range g.vals {
		ch <- prometheus.MustNewConstMetric(g.desc, prometheus.GaugeValue, s.value, s.labels...)
	}
}

// set stores the latest value of the series with these label values.
func (g *gaugeSet) set(v float64, labels ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.vals == nil {
		g.vals = make(map[string]gaugeSeries)
	}
	g.vals[seriesKey(labels)] = gaugeSeries{labels: slices.Clone(labels), value: v}
}

// add moves a series' balance by delta. A balance at or below zero deletes the
// series, so no zero-valued series is kept for every label combination ever
// seen. Overlapping watcher generations share a balance until each owner
// records its matching decrement.
func (g *gaugeSet) add(delta float64, labels ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := seriesKey(labels)
	count := g.vals[key].value + delta
	if count <= 0 {
		delete(g.vals, key)
		if len(g.vals) == 0 {
			g.vals = nil
		}
		return
	}
	if g.vals == nil {
		g.vals = make(map[string]gaugeSeries)
	}
	g.vals[key] = gaugeSeries{labels: slices.Clone(labels), value: count}
}

// retain removes the series whose label at index labelIndex is not in keep, so
// the next scrape omits them instead of continually publishing stale state.
func (g *gaugeSet) retain(labelIndex int, keep map[string]struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for key, s := range g.vals {
		if _, ok := keep[s.labels[labelIndex]]; !ok {
			delete(g.vals, key)
		}
	}
	if len(g.vals) == 0 {
		g.vals = nil
	}
}
