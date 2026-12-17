package core

import (
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// Discovery metrics follow docs/specs/agent-metrics.md:
// cefiro_storage_agent_discover_<name>. Dropped events are counted in the agent-wide
// cefiro_storage_agent_data_dropped_total{subsystem="discover"}.

var (
	metricsOnce      sync.Once
	eventsCounter    *prometheus.CounterVec
	watchersActive   prometheus.Gauge
	eventSendLatency prometheus.ObserverVec
	fullScanDuration prometheus.ObserverVec

	fullScanSourceFailures *prometheus.CounterVec

	// queueDepthSource is what cefiro_storage_agent_discover_queue_depth reads at
	// each scrape (SetQueueDepthSource); nil reads 0.
	queueDepthSource atomic.Pointer[func() int]
)

// SetQueueDepthSource makes depth the reading of
// cefiro_storage_agent_discover_queue_depth, taken at each scrape. The returned unset
// clears it while it is still the source, so a stopping discoverer cannot
// clear the one that replaced it; without a source the gauge reads 0.
func SetQueueDepthSource(depth func() int) (unset func()) {
	source := &depth
	queueDepthSource.Store(source)
	return func() { queueDepthSource.CompareAndSwap(source, nil) }
}

func queueDepth() float64 {
	if depth := queueDepthSource.Load(); depth != nil {
		return float64((*depth)())
	}
	return 0
}

// IncFullScanSourceFailure counts one failed full-scan source.
func IncFullScanSourceFailure(source string) {
	if fullScanSourceFailures != nil {
		fullScanSourceFailures.WithLabelValues(source).Inc()
	}
}

// EnsureMetricsRegistered registers metrics idempotently.
func EnsureMetricsRegistered(reg prometheus.Registerer) {
	metricsOnce.Do(func() {
		eventsCounter = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "events_total", Help: "Resource changes the discoverer delivered to reporting, by source (scan, watch, events, command) and change type."}, []string{"source", "type"})
		watchersActive = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "watchers_active", Help: "Active Kubernetes resource watches."})
		queueDepthGauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "queue_depth", Help: "Change sets waiting in the discoverer's change channel."}, queueDepth)
		buckets := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}
		eventSendLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "event_send_seconds", Help: "Latency of sending change events to channel", Buckets: buckets}, []string{"type", "result"})
		// Full scans run for seconds-to-minutes; the event-send buckets above top
		// out at 5s and would put every real scan in +Inf.
		fullScanDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "full_scan_seconds", Help: "Duration of full scans", Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120}}, []string{"result"})
		// One series per full-scan source (a fixed set of literals in runFullScan).
		// A source failing on every scan suppresses every trailer; full_scan_seconds
		// only says "partial", this names the culprit.
		fullScanSourceFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "cefiro_storage_agent", Subsystem: "discover", Name: "full_scan_source_failures_total", Help: "Full-scan sources that failed and made the scan partial (no completion trailer)."}, []string{"source"})
		reg.MustRegister(eventsCounter, watchersActive, queueDepthGauge, eventSendLatency, fullScanDuration, fullScanSourceFailures)
	})
}

// Sources of cefiro_storage_agent_discover_events_total: where a delivered change set
// came from.
const (
	// EventSourceScan is a full-scan or capacity census batch.
	EventSourceScan = "scan"
	// EventSourceWatch is a watch upsert or deletion.
	EventSourceWatch = "watch"
	// EventSourceEvents is a Kubernetes Events timeline batch.
	EventSourceEvents = "events"
	// EventSourceCommand is the echo of a write the agent made.
	EventSourceCommand = "command"
)

// CountDelivered adds the resource changes of cs, which the change channel
// accepted, to cefiro_storage_agent_discover_events_total by source and change type:
// one per row, so a scan batch of N adds N and a deletion that ships two
// kinds adds two. A set that never reaches the channel adds nothing; it is
// counted as a drop.
func CountDelivered(source string, cs *ChangeSet) {
	if eventsCounter == nil || cs == nil {
		return
	}
	for changeType, n := range map[string]int{ChangeTypeAdded: len(cs.Added), ChangeTypeUpdated: len(cs.Updated), ChangeTypeDeleted: len(cs.Deleted)} {
		if n > 0 {
			eventsCounter.WithLabelValues(source, changeType).Add(float64(n))
		}
	}
}

// IncDropped counts one discovery change set dropped for reason r.
func IncDropped(r string) {
	metrics.CountDrop(metrics.DropDiscover, r)
}

// AddWatcher adds or removes active watchers
func AddWatcher(delta float64) {
	if watchersActive != nil {
		watchersActive.Add(delta)
	}
}

// ObserveEventSend records event send latency
func ObserveEventSend(t, result string, seconds float64) {
	if eventSendLatency != nil {
		eventSendLatency.WithLabelValues(t, result).Observe(seconds)
	}
}

// ObserveFullScan records full scan duration
func ObserveFullScan(result string, seconds float64) {
	if fullScanDuration != nil {
		fullScanDuration.WithLabelValues(result).Observe(seconds)
	}
}
