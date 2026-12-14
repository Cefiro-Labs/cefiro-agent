// Recording methods of the connection subsystem and its monitor.

package metrics

import "context"

// RecordConnectionAttempt records connection attempts
func (c *Collector) RecordConnectionAttempt(_ context.Context, endpoint, protocol, result string) {
	c.connectionAttempts.WithLabelValues(endpoint, protocol, result).Inc()
}

// RecordHeartbeat counts one heartbeat sent to the platform.
func (c *Collector) RecordHeartbeat(_ context.Context) {
	c.heartbeatsTotal.WithLabelValues().Inc()
}

// RecordHeartbeatFailure counts one heartbeat that failed to send.
func (c *Collector) RecordHeartbeatFailure(_ context.Context) {
	c.heartbeatFailures.WithLabelValues().Inc()
}

// RecordSendFailure counts one command stream send that failed.
func (c *Collector) RecordSendFailure(_ context.Context) {
	c.sendFailures.WithLabelValues().Inc()
}

// RecordConnectionStateChange counts one stream connection state change seen
// by the connection monitor.
func (c *Collector) RecordConnectionStateChange(_ context.Context) {
	c.connectionStateChanges.WithLabelValues().Inc()
}

// RecordConnectionMonitorHealthCheck records a health check performed by ConnectionMonitor
func (c *Collector) RecordConnectionMonitorHealthCheck(_ context.Context, result string) {
	c.connectionMonitorHealthChecks.WithLabelValues(result).Inc()
}

// RecordConnectionMonitorRebootTrigger records a reboot trigger by ConnectionMonitor
func (c *Collector) RecordConnectionMonitorRebootTrigger(_ context.Context, reason string) {
	c.connectionMonitorRebootTriggers.WithLabelValues(reason).Inc()
}

// RecordConnectionMonitorServiceState records the current state of a service monitored by ConnectionMonitor (served as a gauge)
func (c *Collector) RecordConnectionMonitorServiceState(_ context.Context, service string, connected bool) {
	value := 0.0
	if connected {
		value = 1
	}
	c.connMonServiceState.set(value, service)
}

// RecordConnectionMonitorFailureCount records the current failure count for a service (served as a gauge)
func (c *Collector) RecordConnectionMonitorFailureCount(_ context.Context, service string, count int64) {
	c.connMonFailureCount.set(float64(count), service)
}
