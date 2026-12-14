// Recording methods of the command subsystem.

package metrics

import (
	"context"
	"time"
)

// RecordCommand times one processed command under payload_type and outcome
// (both closed vocabularies); the histogram's _count counts the commands.
func (c *Collector) RecordCommand(_ context.Context, payloadType, outcome string, elapsed time.Duration) {
	c.commandDuration.WithLabelValues(payloadType, outcome).Observe(elapsed.Seconds())
}

// RecordCommandHandlerAbandoned counts one command handler still running at
// the agent's handler bound, under type (the command's payload type).
func (c *Collector) RecordCommandHandlerAbandoned(_ context.Context, payloadType string) {
	c.commandHandlersAbandoned.WithLabelValues(payloadType).Inc()
}

// RecordCommandLegacyWrite counts one Kubernetes write received as a legacy
// payload instead of its generic form, under payload_type.
func (c *Collector) RecordCommandLegacyWrite(_ context.Context, payloadType string) {
	c.commandLegacyWrites.WithLabelValues(payloadType).Inc()
}
