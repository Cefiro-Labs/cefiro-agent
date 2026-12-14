// Recording methods of the reporting, retry and health subsystems.

package metrics

import "context"

// RecordChangeQueueLength records the current length of the change reporting queue (served as a gauge)
func (c *Collector) RecordChangeQueueLength(_ context.Context, length int64) {
	c.changeQueueLength.set(float64(length))
}

// RecordReportState uses a fixed set of labels; no message IDs enter metrics.
func (c *Collector) RecordReportState(lastAck, pendingSince int64) {
	c.reportState.set(float64(lastAck), "last_ack_unix_seconds")
	c.reportState.set(float64(pendingSince), "pending_since_unix_seconds")
}

// RecordRetryDelay records the backoff delay applied before a retry attempt;
// the histogram's _count counts the retries begun.
func (c *Collector) RecordRetryDelay(_ context.Context, operation string, seconds float64) {
	c.retryDelay.WithLabelValues(operation).Observe(seconds)
}

// RecordHealthCheckFailure counts one health check that was not healthy.
// check is a registered checker name, a fixed set.
func (c *Collector) RecordHealthCheckFailure(_ context.Context, check string) {
	c.healthCheckFailures.WithLabelValues(check).Inc()
}
