package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-metrics.md criterion 1: a name off the convention is
// refused when the family is created, before it can reach the endpoint.
func TestMetricBuilderRefusesOffConventionNames(t *testing.T) {
	for name, build := range map[string]func(b *builder){
		"an off-convention counter":    func(b *builder) { b.counter("agent_commands_total", "desc") },
		"a histogram not in seconds":   func(b *builder) { b.histogram("cefiro_storage_agent_command_duration_ms", "desc") },
		"an off-convention gauge":      func(b *builder) { b.gauge("agent_goroutines", "desc", "gauge") },
		"a gauge ending in _total":     func(b *builder) { b.gauge("cefiro_storage_agent_ceph_conninfo_last_update_total", "desc", "gauge") },
		"a counter without its suffix": func(b *builder) { b.counter("cefiro_storage_agent_command_processed", "desc") },
	} {
		reg := prometheus.NewRegistry()
		b := &builder{reg: reg}
		build(b)
		require.Error(t, b.err, name)
		gathered, err := reg.Gather()
		require.NoError(t, err)
		assert.Empty(t, gathered, "%s reached the registry", name)
	}
}

// The builder keeps its first error and registers nothing after it.
func TestMetricBuilderStopsAtTheFirstError(t *testing.T) {
	reg := prometheus.NewRegistry()
	b := &builder{reg: reg}
	b.counter("agent_commands_total", "desc")
	first := b.err
	require.Error(t, first)
	b.counter("cefiro_storage_agent_command_handlers_abandoned_total", "desc").WithLabelValues().Inc()
	assert.Equal(t, first, b.err)
	assert.Empty(t, b.families)
	gathered, err := reg.Gather()
	require.NoError(t, err)
	assert.Empty(t, gathered)
}
