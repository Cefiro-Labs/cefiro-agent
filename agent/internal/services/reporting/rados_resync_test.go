package reporting

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/stretchr/testify/require"
)

func clusterStatusChange() cephcontract.CephResourceChange {
	return cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook", Payload: []byte(`{"health":"HEALTH_OK"}`), ChangeType: "UPDATED"}
}

// Spec: agent-kinds-and-outbox criterion 27. A RADOS change that could not be
// queued asks the collector for a fresh collection, but not more than once per
// interval: when the queue stays full, every resync would fail the same way.
func TestRadosResyncAfterDroppedChangesIsRateLimited(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	defer func() { svc.running = false; _ = svc.StopContext(context.Background()) }()
	qp := svc.queueProcessor
	now := time.Now()
	qp.clock = func() time.Time { return now }
	qp.queuedBytes.Store(int64(queueByteBudget))
	resyncs := 0
	svc.radosResync = func() { resyncs++ }
	for i := 0; i < 5; i++ {
		svc.ReportRadosChange(clusterStatusChange())
	}
	require.Equal(t, 1, resyncs)
	now = now.Add(radosResyncMinInterval)
	svc.ReportRadosChange(clusterStatusChange())
	require.Equal(t, 2, resyncs)
}
