package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestReportRadosChangePreservesObservationTime(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	observed := time.Now().Add(-time.Hour).UTC()
	svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook-ceph", Payload: []byte(`{"health":{"status":"HEALTH_WARN"}}`), CollectedAt: observed})
	require.Len(t, svc.queueProcessor.changesQueue, 1)
	queued := <-svc.queueProcessor.changesQueue
	require.Equal(t, observed, queued.Metadata.ScanTime.AsTime())
}

func TestOSDMissingFlagsDoNotBecomeDown(t *testing.T) {
	for _, payload := range []string{
		`{"osds":[{"osd":6,"up":1,"in":1},{"osd":7,"in":1}]}`,
		`{"osds":[{"osd":7,"up":1}]}`,
		`{"osds":[{"osd":7,"state":[]}]}`,
		`{"osds":[{"osd":7,"up":2,"in":1,"state":["up","in"]}]}`,
		`{"osds":[{"osd":7,"up":null,"in":1}]}`,
	} {
		cs, err := testConverters().BuildChangeSetFromRadosChange(CephResourceChange{Resource: "osd_dump", Namespace: "rook-ceph", Payload: []byte(payload)})
		require.Error(t, err, payload)
		require.Nil(t, cs, "neither aggregate nor granular payload can publish invented status")
	}
}
