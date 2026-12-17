package metrics

import (
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Subsystems of cefiro_storage_agent_data_dropped_total.
const (
	DropDiscover  = "discover"
	DropReporting = "reporting"
	DropCommand   = "command"
	DropTelemetry = "telemetry"
	DropScraper   = "scraper"
	DropLogtail   = "logtail"
	DropCeph      = "ceph"
	DropExport    = "export"
)

// dropOther replaces any subsystem or reason outside dropReasons, so the
// family's series stay bounded by this table.
const dropOther = "other"

// dropReasons is the declared vocabulary of the drop counter
// (docs/specs/agent-metrics.md#drop-sites). A new drop site adds its reason
// here and to that table.
var dropReasons = map[string][]string{
	DropDiscover:  {"stopping", "timeout", "events_timeout", "census_unavailable"},
	DropReporting: {"queue_full", "queue_byte_limit", "send_failed", "cycle_poisoned", "unconvertible", "not_running", "rados_unconvertible", "conversion_panic", "superseded", "policy_rejected"},
	DropCommand:   {"result_queue_saturated", "stopping", "delivery_failed", "pong_queue_full", "no_channel"},
	DropTelemetry: {"queue_full", "send_failed"},
	DropScraper:   {"exemplar_unsupported", "native_histogram_unsupported", "scrape_oversized", "scrape_sample_limit", "inflight_budget", "queue_full", "telemetry_queue_full"},
	DropLogtail:   {"capacity_policy_rejected", "rotated_unread", "outage_gap"},
	DropExport:    {"queue_full", "backend_rejected", "backend_unavailable"},
	DropCeph:      {"buffer_full", "update_coalesced", "census_osd_set_changed", "census_unavailable", "snapshot_walk_incomplete", "rbd_namespaces_incomplete", "fs_subvolume_groups_incomplete"},
}

// dropLogInterval bounds how often LogDrop warns about one subsystem/reason
// pair.
const dropLogInterval = time.Minute

var (
	dataDropped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cefiro_storage_agent_data_dropped_total",
		Help: "Data the agent dropped instead of delivering (change sets, metric and log batches, command results, notifications), by subsystem and reason.",
	}, []string{"subsystem", "reason"})

	dropLogMu   sync.Mutex
	dropLogLast = map[[2]string]time.Time{}
	dropNow     = time.Now
)

func init() {
	prometheus.MustRegister(dataDropped)
}

func boundDropLabels(subsystem, reason string) (string, string) {
	reasons, ok := dropReasons[subsystem]
	if !ok {
		return dropOther, dropOther
	}
	for _, r := range reasons {
		if r == reason {
			return subsystem, reason
		}
	}
	return subsystem, dropOther
}

// DropCounter returns the series of cefiro_storage_agent_data_dropped_total for
// subsystem and reason, mapping undeclared values to "other".
func DropCounter(subsystem, reason string) prometheus.Counter {
	subsystem, reason = boundDropLabels(subsystem, reason)
	return dataDropped.WithLabelValues(subsystem, reason)
}

// CountDrop counts one dropped item. A drop that can repeat every few seconds
// is logged through LogDrop instead, which counts it too.
func CountDrop(subsystem, reason string) {
	DropCounter(subsystem, reason).Inc()
}

// dropLogSuffix ends the Warn LogDrop writes, so the reader knows the next
// drops are not logged at Warn but are still counted.
const dropLogSuffix = "; further drops are counted in cefiro_storage_agent_data_dropped_total and warned at most once a minute"

// LogDrop counts one dropped item and logs msg with args: at Warn, with
// dropLogSuffix, at most once per dropLogInterval for each subsystem and
// reason, and at Debug otherwise, so a drop that repeats every flush cannot
// flood the log while every one is still counted
// (docs/specs/agent-metrics.md criterion 7).
func LogDrop(logger *slog.Logger, subsystem, reason, msg string, args ...any) {
	CountDrop(subsystem, reason)
	if dueDropWarn(subsystem, reason) {
		logger.Warn(msg+dropLogSuffix, args...)
		return
	}
	logger.Debug(msg, args...)
}

// dueDropWarn reports whether the pair's last Warn is at least
// dropLogInterval old, and if so starts its next interval.
func dueDropWarn(subsystem, reason string) bool {
	key := [2]string{}
	key[0], key[1] = boundDropLabels(subsystem, reason)
	now := dropNow()
	dropLogMu.Lock()
	defer dropLogMu.Unlock()
	if last, seen := dropLogLast[key]; seen && now.Sub(last) < dropLogInterval {
		return false
	}
	dropLogLast[key] = now
	return true
}
