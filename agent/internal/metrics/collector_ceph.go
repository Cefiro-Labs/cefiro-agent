// Recording methods of the ceph subsystem.

package metrics

import "context"

// RecordCephWatcherActive increments/decrements the number of active Ceph watchers
func (c *Collector) RecordCephWatcherActive(_ context.Context, namespace, kind string, delta int64) {
	c.cephWatchers.add(float64(delta), namespace, kind)
}

// RetainCephNamespaces drops current-state readings for namespaces no longer
// monitored, including namespaces removed before their first connectivity reading.
// Event counters/histograms are historical and retain their accumulated values.
// Active watcher balances instead expire when their owners record the matching
// decrement: a removed namespace may still have a watcher finishing teardown.
func (c *Collector) RetainCephNamespaces(namespaces []string) {
	current := make(map[string]struct{}, len(namespaces))
	for _, namespace := range namespaces {
		current[namespace] = struct{}{}
	}
	c.cephConnectivity.retain(0, current)
	c.cephLastUpdate.retain(0, current)
}

// RecordCephParseError records a parsing error for Ceph-related resources
func (c *Collector) RecordCephParseError(_ context.Context, kind, namespace, reason string) {
	c.cephParseErrors.WithLabelValues(kind, namespace, reason).Inc()
}

// RecordCephConnInfoUpdate increments the counter for Ceph connection info updates
func (c *Collector) RecordCephConnInfoUpdate(_ context.Context, namespace string) {
	c.cephConnInfoUpdates.WithLabelValues(namespace).Inc()
}

// RecordCephLastUpdate records the unix timestamp of last connection info update (served as a gauge)
func (c *Collector) RecordCephLastUpdate(_ context.Context, namespace string, unixSeconds float64) {
	c.cephLastUpdate.set(unixSeconds, namespace)
}

// RecordCephConnectivityAttempt records a collect's connectivity reading by result
func (c *Collector) RecordCephConnectivityAttempt(_ context.Context, namespace, result string) {
	c.cephConnectivityAttempts.WithLabelValues(namespace, result).Inc()
}

// RecordCephConnectivityStatus records the current status (1=reachable, 0=unreachable; served as a gauge)
func (c *Collector) RecordCephConnectivityStatus(_ context.Context, namespace string, up bool) {
	value := 0.0
	if up {
		value = 1
	}
	c.cephConnectivity.set(value, namespace)
}

// RecordCephConnectivityLatency records the round trip of a collect's first
// answered command (seconds)
func (c *Collector) RecordCephConnectivityLatency(_ context.Context, namespace string, seconds float64) {
	c.cephConnectivityLatency.WithLabelValues(namespace).Observe(seconds)
}
