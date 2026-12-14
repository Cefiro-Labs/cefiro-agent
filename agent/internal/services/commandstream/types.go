package commandstream

import (
	"time"
)

// Constants for command stream configuration
const (
	// DefaultHeartbeatInterval is the interval for sending heartbeats when the
	// configuration gives none: the configured default (heartbeat_interval).
	DefaultHeartbeatInterval = 30 * time.Second

	// DefaultCommandChannelBuffer is the default buffer size for command channel
	DefaultCommandChannelBuffer = 10

	// DefaultResultChannelBuffer is the default buffer size for result channel
	DefaultResultChannelBuffer = 10

	// DefaultControlResultBuffer sizes the control reply queue (pongs and
	// saturation answers). The stream reader answers a command the full
	// processor queue refuses at once, so a burst can queue many answers in an
	// instant; a full control queue retires the stream. It holds an answer for
	// every command the API may have pending (AGENT_MAX_PENDING_COMMANDS, 100 by
	// default), and the answers are small.
	DefaultControlResultBuffer = 100

	// DefaultTelemetryChannelBuffer sizes the telemetry (scraped metrics /
	// nodefs) channel. Larger than the result buffer because telemetry arrives
	// in bursts (a scrape round), and losing an entry costs a datapoint, not a
	// command timeout.
	DefaultTelemetryChannelBuffer = 64

	// MaxConsecutiveHeartbeatFailures is the number of consecutive heartbeat
	// failures after which the stream manager is told (NotifySendFailure), which
	// decides whether the send side is wedged
	MaxConsecutiveHeartbeatFailures = 2

	// MaxHeartbeatAgeMultiplier is the multiplier for heartbeat interval to
	// determine max age before a stream is considered unhealthy. 3 matches the
	// server's ~90s liveness assumption (3 × 30s) and is used by
	// StreamManager.IsStreamHealthy.
	MaxHeartbeatAgeMultiplier = 3
)

// CommandIDs for special commands
const (
	CommandIDHeartbeat = "heartbeat"
)
