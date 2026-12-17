package main

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: agent-self-termination.md criterion 2. The connection monitor's
// reboot reaches exit 3 through the callback NewAgent installs, driven past
// its threshold, never through a copy of it: a callback that only cancelled
// the run would exit 0 like a SIGTERM, and a missing one would leave the
// watchdog off.
func TestConnectionMonitorRebootExitsThreeThroughWiring(t *testing.T) {
	a := newTestAgent(t, withConfig(func(cfg *config.Config) {
		cfg.ConnectionMonitor.Enabled = true
		cfg.ConnectionMonitor.HealthCheckInterval = 10 * time.Millisecond
		cfg.ConnectionMonitor.FailureThreshold = 1
		cfg.ConnectionMonitor.RebootCooldownPeriod = time.Nanosecond
	}))
	ctx := a.serviceContext()
	// Neither stream ever came up (nothing started them). The monitor reads
	// both services itself: its first check observes them, which is not a
	// failure, and the next one counts one, the threshold.
	require.NoError(t, a.connectionMonitor.Start(ctx))
	t.Cleanup(func() { _ = a.connectionMonitor.StopContext(context.Background()) })
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("monitor did not request restart")
	}
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
	exit := a.requestedExit()
	require.NotNil(t, exit)
	assert.Equal(t, exitCodeRestart, exit.code)
	assert.Equal(t, exitConnectionMonitorReboot, exit.reason)
}
