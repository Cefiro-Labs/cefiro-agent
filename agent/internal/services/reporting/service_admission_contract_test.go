package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"bytes"
	"context"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"log/slog"
	"testing"
	"time"
)

func TestReportingPublicTriggersFollowServiceLifecycle(t *testing.T) {
	stream := &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: stream})
	require.Empty(t, svc.TrackedScope().Rook)
	gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster", "metadata": map[string]any{"name": "ceph", "namespace": "rook", "resourceVersion": "7"}}}
	require.False(t, svc.NotifyResourcePatched(gvk, obj))
	require.NoError(t, svc.Start())
	defer func() { _ = svc.StopContext(context.Background()) }()
	// The discoverer starts in the background once the stream is up.
	require.Eventually(t, svc.TriggerFullScan, 5*time.Second, 10*time.Millisecond)
	require.True(t, svc.NotifyResourcePatched(gvk, obj))
	require.NoError(t, svc.StopContext(context.Background()))
	require.False(t, svc.NotifyResourcePatched(gvk, obj))
	require.False(t, svc.TriggerFullScan())
	drops := metricstest.Default(t).Watch("cefiro_storage_agent_data_dropped_total")
	svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "cluster_status"})
	require.EqualValues(t, 1, drops.Added("subsystem", "reporting", "reason", "not_running"), "a RADOS change after Stop is dropped and counted")
	require.Empty(t, (&Service{}).TrackedScope())
}
func TestFailedRadosEnqueueRequestsFreshCollection(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	svc.queueProcessor.queuedBytes.Store(int64(queueByteBudget))
	called := 0
	svc.radosResync = func() { called++ }
	svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook", Payload: []byte(`{"health":"HEALTH_OK"}`), ChangeType: "UPDATED"})
	require.Equal(t, 1, called)
	require.Empty(t, svc.queueProcessor.changesQueue)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	svc.handleStreamErrorContext(ctx, context.Canceled)
	require.True(t, svc.IsRunning(), "a retired stream callback cannot stop the current service")
	svc.running = false
	require.NoError(t, svc.StopContext(context.Background()))
}

// Spec: docs/specs/agent-kinds-and-outbox.md, criterion 65. A RADOS change
// that reaches the service before it first ran is quiet (Debug) and no counted
// drop, since the first up re-requests everything; the same change after the
// service ran and stopped running is a Warn and counted as not_running.
func TestRadosChangeBeforeFirstRunIsQuietAndNotCounted(t *testing.T) {
	var buf bytes.Buffer
	svc := testReportingService(t)
	svc.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	drops := metricstest.Default(t).Watch("cefiro_storage_agent_data_dropped_total")
	change := cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook-ceph"}

	svc.ReportRadosChange(change)
	require.Contains(t, buf.String(), "level=DEBUG")
	require.NotContains(t, buf.String(), "level=WARN")
	require.EqualValues(t, 0, drops.Added("subsystem", "reporting", "reason", "not_running"), "a change before the first run is not a drop")

	buf.Reset()
	svc.everRan.Store(true)
	svc.ReportRadosChange(change)
	require.Contains(t, buf.String(), "level=WARN")
	require.EqualValues(t, 1, drops.Added("subsystem", "reporting", "reason", "not_running"))
}
