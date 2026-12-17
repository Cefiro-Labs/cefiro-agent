package core

import (
	"maps"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// resetMetrics clears global metric vars and sync.Once so tests can re-register with a fresh registry.
func resetMetrics() {
	metricsOnce = sync.Once{}
	eventsCounter = nil
	watchersActive = nil
	eventSendLatency = nil
	fullScanDuration = nil
}

// histogramSeries is the one series of a discovery histogram family with
// labels, read from reg.
func histogramSeries(t *testing.T, reg *prometheus.Registry, family string, labels map[string]string) *dto.Histogram {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != family {
			continue
		}
		if len(mf.GetMetric()) != 1 {
			t.Fatalf("%s: got %d series, want 1", family, len(mf.GetMetric()))
		}
		m := mf.GetMetric()[0]
		got := map[string]string{}
		for _, l := range m.GetLabel() {
			got[l.GetName()] = l.GetValue()
		}
		if !maps.Equal(got, labels) {
			t.Fatalf("%s: labels %v, want %v", family, got, labels)
		}
		return m.GetHistogram()
	}
	t.Fatalf("%s not gathered", family)
	return nil
}

// ObserveEventSend adds one sample, under its type and result, to
// cefiro_storage_agent_discover_event_send_seconds.
func TestEventSendLatencyHistogram(t *testing.T) {
	resetMetrics()
	reg := prometheus.NewRegistry()
	EnsureMetricsRegistered(reg)
	ObserveEventSend("added", "ok", 0.01)
	h := histogramSeries(t, reg, "cefiro_storage_agent_discover_event_send_seconds", map[string]string{"type": "added", "result": "ok"})
	if h.GetSampleCount() != 1 || h.GetSampleSum() != 0.01 {
		t.Fatalf("event send histogram: count %d sum %v, want one sample of 0.01", h.GetSampleCount(), h.GetSampleSum())
	}
}

// ObserveFullScan adds one sample, under its result, to
// cefiro_storage_agent_discover_full_scan_seconds.
func TestFullScanDurationHistogram(t *testing.T) {
	resetMetrics()
	reg := prometheus.NewRegistry()
	EnsureMetricsRegistered(reg)
	ObserveFullScan("ok", 0.2)
	h := histogramSeries(t, reg, "cefiro_storage_agent_discover_full_scan_seconds", map[string]string{"result": "ok"})
	if h.GetSampleCount() != 1 || h.GetSampleSum() != 0.2 {
		t.Fatalf("full scan histogram: count %d sum %v, want one sample of 0.2", h.GetSampleCount(), h.GetSampleSum())
	}
}

// TestQueueDepthGauge reads the queue depth from its source at each scrape:
// the newest source wins, an older one's unset leaves it in place, and with
// no source the gauge reads 0.
func TestQueueDepthGauge(t *testing.T) {
	resetMetrics()
	reg := prometheus.NewRegistry()
	EnsureMetricsRegistered(reg)
	gauge := func() float64 {
		t.Helper()
		mfs, err := reg.Gather()
		if err != nil {
			t.Fatalf("gather failed: %v", err)
		}
		for _, mf := range mfs {
			if mf.GetName() == "cefiro_storage_agent_discover_queue_depth" && len(mf.Metric) == 1 && mf.Metric[0].Gauge != nil {
				return mf.Metric[0].Gauge.GetValue()
			}
		}
		t.Fatalf("queue depth gauge not found")
		return 0
	}

	depth := 7
	unsetOld := SetQueueDepthSource(func() int { return depth })
	if got := gauge(); got != 7 {
		t.Fatalf("queue depth = %v, want 7", got)
	}
	depth = 3
	if got := gauge(); got != 3 {
		t.Fatalf("queue depth = %v, want 3 (read at scrape time)", got)
	}
	unsetNew := SetQueueDepthSource(func() int { return 5 })
	unsetOld()
	if got := gauge(); got != 5 {
		t.Fatalf("queue depth = %v, want 5: an older source's unset must not clear the newer one", got)
	}
	unsetNew()
	if got := gauge(); got != 0 {
		t.Fatalf("queue depth = %v, want 0 without a source", got)
	}
}

// AddWatcher moves cefiro_storage_agent_discover_watchers_active: up by the delta
// while a watch is served, back down when it ends.
func TestAddWatcherMovesTheWatchersActiveGauge(t *testing.T) {
	resetMetrics()
	reg := prometheus.NewRegistry()
	EnsureMetricsRegistered(reg)
	value := func() float64 {
		mfs, err := reg.Gather()
		if err != nil {
			t.Fatalf("gather failed: %v", err)
		}
		for _, mf := range mfs {
			if mf.GetName() == "cefiro_storage_agent_discover_watchers_active" && len(mf.Metric) == 1 {
				return mf.Metric[0].Gauge.GetValue()
			}
		}
		t.Fatal("watchers_active gauge is not exported")
		return -1
	}
	if got := value(); got != 0 {
		t.Fatalf("before any watch the gauge reads %v, want 0", got)
	}
	AddWatcher(1)
	AddWatcher(1)
	if got := value(); got != 2 {
		t.Fatalf("with two watches served the gauge reads %v, want 2", got)
	}
	AddWatcher(-1)
	AddWatcher(-1)
	if got := value(); got != 0 {
		t.Fatalf("after both ended the gauge reads %v, want 0", got)
	}
}

// Spec: docs/specs/agent-metrics.md criterion 1. Discovery registers plain
// Prometheus collectors; they follow the agent's naming convention.
func TestDiscoverMetricsFollowTheConvention(t *testing.T) {
	resetMetrics()
	reg := prometheus.NewRegistry()
	EnsureMetricsRegistered(reg)
	CountDelivered(EventSourceWatch, &ChangeSet{Updated: []ResourceChange{{}}})
	ObserveEventSend("added", "ok", 0)
	ObserveFullScan("ok", 0)
	IncFullScanSourceFailure("inventory")
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}
	kinds := map[dto.MetricType]metrics.Kind{dto.MetricType_COUNTER: metrics.KindCounter, dto.MetricType_GAUGE: metrics.KindGauge, dto.MetricType_HISTOGRAM: metrics.KindHistogram}
	if len(mfs) != 6 {
		t.Fatalf("got %d discovery families, want 6", len(mfs))
	}
	for _, mf := range mfs {
		if err := metrics.ValidateName(mf.GetName(), kinds[mf.GetType()]); err != nil {
			t.Error(err)
		}
	}
}
