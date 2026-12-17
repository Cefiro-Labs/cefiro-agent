package main

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
)

// Spec: agent-commands.md criterion 19 and the agent-metrics inventory.
// cefiro_storage_agent_command_duration_seconds times commands only, under exactly
// payload_type and outcome. The agent also recorded each component stop
// (command="component_stop", component, result) and its own shutdown
// (command="agent_shutdown", result) there, once the metrics server had
// stopped, so no scrape ever read them.
func TestCommandDurationRecordsOnlyCommands(t *testing.T) {
	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	cfg.ShutdownTimeout = 10 * time.Second
	var gatherer *metricstest.Gatherer
	deps := cloneAgentDependencies(defaultAgentDependencies())
	deps.agentNewMetricsCollector = func() (*metrics.Collector, error) {
		var collector *metrics.Collector
		collector, gatherer = metricstest.New(t)
		return collector, nil
	}
	a, err := newAgentWithDependencies(cfg, logger, &fakeTokenManager{}, restCfg, typed, deps)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, a.orchestrator.StartAll(ctx))
	require.NoError(t, a.Shutdown(ctx))

	for _, series := range gatherer.Series("cefiro_storage_agent_command_duration_seconds") {
		t.Errorf("a full shutdown that ran no command recorded a command duration: %v", series.Labels)
	}
}
