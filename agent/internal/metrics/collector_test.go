package metrics_test

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// A second collector on the same registry is refused with the registry's own
// error and leaves the first one working: production builds one collector on
// the default registry, and a test that needs another uses a private registry.
func TestNewCollectorRefusesASecondOneOnTheSameRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	first, err := metrics.NewCollector(reg)
	require.NoError(t, err)

	_, err = metrics.NewCollector(reg)
	var already prometheus.AlreadyRegisteredError
	require.ErrorAs(t, err, &already)

	ctx := context.Background()
	first.RecordChangeQueueLength(ctx, 9)
	gathered, err := reg.Gather()
	require.NoError(t, err)
	assert.NotEmpty(t, gathered, "the first collector still serves its families")
}

// A reading recorded through a Record* method is served by the registry the
// collector was built on.
func TestCollectorServesWhatIsRecorded(t *testing.T) {
	c, g := metricstest.New(t)
	c.RecordChangeQueueLength(context.Background(), 9)
	value, ok := g.Gauge("cefiro_storage_agent_reporting_queue_depth")
	assert.True(t, ok, "the unlabelled change queue gauge is exported")
	assert.Equal(t, 9.0, value)
}

// Spec: docs/specs/agent-metrics.md criterion 25. The command duration
// and the Ceph connectivity round trip resolve values below 5 s, keeping every
// default bound; the retry delay keeps the default bounds alone.
func TestDurationHistogramsResolveBelowFiveSeconds(t *testing.T) {
	reg := prometheus.NewRegistry()
	c, err := metrics.NewCollector(reg)
	require.NoError(t, err)
	ctx := context.Background()
	c.RecordCommand(ctx, "x", "success", 10*time.Millisecond)
	c.RecordCephConnectivityLatency(ctx, "x", 0.3)
	c.RecordRetryDelay(ctx, "x", 0.3)

	bounds := func(name string) (map[float64]uint64, []float64) {
		gathered, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range gathered {
			if f.GetName() != name {
				continue
			}
			counts := map[float64]uint64{}
			var les []float64
			for _, b := range f.GetMetric()[0].GetHistogram().GetBucket() {
				counts[b.GetUpperBound()] = b.GetCumulativeCount()
				les = append(les, b.GetUpperBound())
			}
			return counts, les
		}
		t.Fatalf("%s is not served", name)
		return nil, nil
	}
	fine := []float64{0, 0.005, 0.025, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}
	command, les := bounds("cefiro_storage_agent_command_duration_seconds")
	assert.Equal(t, fine, les)
	assert.Equal(t, uint64(0), command[0.005])
	assert.Equal(t, uint64(1), command[0.025], "10 ms falls under 25 ms")
	connectivity, les := bounds("cefiro_storage_agent_ceph_connectivity_latency_seconds")
	assert.Equal(t, fine, les)
	assert.Equal(t, uint64(0), connectivity[0.25])
	assert.Equal(t, uint64(1), connectivity[0.5], "300 ms falls under 500 ms")
	_, les = bounds("cefiro_storage_agent_retry_delay_seconds")
	assert.Equal(t, []float64{0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}, les, "other families keep the default bounds")
}
