package metrics_test

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// Point-in-time metrics must serve the LATEST recorded value (gauge
// semantics), not the running sum of every reading.
func TestCollector_GaugeSemantics(t *testing.T) { // NOSONAR -- cohesive protocol/orchestration contract keeps its invariants aligned.
	c, g := metricstest.New(t)
	ctx := context.Background()

	// Record twice: a sum would give 150 / 3_400_000_000 / 2.
	c.RecordConnectionMonitorFailureCount(ctx, "command_stream", 100)
	c.RecordConnectionMonitorFailureCount(ctx, "command_stream", 50)
	c.RecordCephLastUpdate(ctx, "rook-ceph", 1_700_000_000)
	c.RecordCephLastUpdate(ctx, "rook-ceph", 1_700_000_100)
	c.RecordCephConnectivityStatus(ctx, "rook-ceph", true)
	c.RecordCephConnectivityStatus(ctx, "rook-ceph", true) // stays 1, not 2

	c.RecordChangeQueueLength(ctx, 9)
	c.RecordChangeQueueLength(ctx, 4)
	c.RecordConnectionMonitorServiceState(ctx, "command_stream", true)
	c.RecordConnectionMonitorServiceState(ctx, "command_stream", true)
	c.RecordReportState(10, 20)
	c.RecordReportState(11, 21)

	for name, want := range map[string]float64{
		"cefiro_storage_agent_reporting_queue_depth":                       4,
		"cefiro_storage_agent_connection_service_up":                       1,
		"cefiro_storage_agent_connection_service_consecutive_failures":     50,
		"cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds": 1_700_000_100,
		"cefiro_storage_agent_ceph_connectivity_up":                        1,
	} {
		if got, ok := g.Gauge(name); !ok || got != want {
			t.Errorf("%s = %v (served %v), want gauge value %v (latest)", name, got, ok, want)
		}
	}
	for state, want := range map[string]float64{"last_ack_unix_seconds": 11, "pending_since_unix_seconds": 21} {
		if got, ok := g.Gauge("cefiro_storage_agent_reporting_state", "state", state); !ok || got != want {
			t.Errorf("reporting_state{state=%s} = %v (served %v), want %v", state, got, ok, want)
		}
	}
}
