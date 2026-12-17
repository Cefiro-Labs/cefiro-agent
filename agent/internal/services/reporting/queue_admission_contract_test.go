package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestQueueByteExhaustionPoisonsOnlyLostFullScanAndPreservesReservation(t *testing.T) {
	for _, scan := range []string{"full", "event", "rados:full"} {
		t.Run(scan, func(t *testing.T) {
			qp := testQueueProcessor(4)
			mc, err := metrics.NewCollector(prometheus.NewRegistry())
			require.NoError(t, err)
			qp.metrics = mc
			qp.queuedBytes.Store(int64(queueByteBudget))
			cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{ScanType: scan}, Added: []*v1.ResourceChange{nil, {}, {Identifier: &v1.ResourceIdentifier{Kind: "Pod", Name: "pod"}}}}
			err = qp.EnqueueChangeSet(context.Background(), cs, time.Second)
			require.ErrorContains(t, err, "queue byte budget exceeded")
			require.Equal(t, scan == "full", qp.poisoned.Load())
			require.EqualValues(t, queueByteBudget, qp.queuedBytes.Load())
			require.Empty(t, qp.changesQueue)
			qp.queuedBytes.Store(0)
			require.NoError(t, qp.EnqueueChangeSet(context.Background(), cs, time.Second))
			require.Same(t, cs, <-qp.changesQueue)
		})
	}
}
