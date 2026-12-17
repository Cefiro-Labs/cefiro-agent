package reporting

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: agent-kinds-and-outbox criterion 45. Reporting health has two parts:
// transport health (a connected stream with a live reader), which is all the
// connection monitor's reboot decision reads, and delivery health, which
// readiness reads and which adds the receipts and the oversized marks. A
// delivery fault degrades delivery health and leaves transport health alone.
func TestOversizedSetDegradesDeliveryHealth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}})
		svc.running = true
		defer func() { assert.NoError(t, svc.StopContext(t.Context())) }()
		svc.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond}, Attempts: 1, Metrics: svc.metrics}
		require.True(t, recoverInline(svc))
		require.True(t, svc.IsTransportHealthy())
		require.True(t, svc.IsHealthy(), "a connected stream with nothing pending is healthy")

		qp := svc.queueProcessor
		set := func(kind string) *v1.ChangeSet {
			return &v1.ChangeSet{
				Metadata: &v1.ChangeMetadata{ScanType: "rados:full"},
				Updated:  []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: kind, Namespace: "rook-ceph"}}},
			}
		}
		degraded := func(what string) {
			t.Helper()
			require.False(t, svc.IsHealthy(), "%s degrades delivery health", what)
			require.True(t, svc.IsTransportHealthy(), "%s leaves transport health alone, so the watchdog never reboots for it", what)
		}

		qp.recordOversizedResources(set("ceph_pg_inventory"), changewire.MaxTransferBytes+1)
		degraded("a set larger than the largest transfer")
		require.NoError(t, qp.EnqueueChangeSet(t.Context(), set("ceph_osd_dump"), time.Second))
		synctest.Wait()
		degraded("the mark outlasting a set of another kind")
		require.NoError(t, qp.EnqueueChangeSet(t.Context(), set("ceph_pg_inventory"), time.Second))
		synctest.Wait()
		require.True(t, svc.IsHealthy(), "a set of the same namespace and kind that fits clears the mark")

		qp.recordOversizedResources(set("ceph_pg_inventory"), changewire.MaxTransferBytes+1)
		degraded("an oversized mark")
		require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}))
		require.True(t, svc.IsHealthy(), "a negotiation answer clears every mark")

		stalled := time.Now().Add(-receiptStallLimit - time.Second)
		qp.awaitingSince.Store(&stalled)
		degraded("a receipt awaited for more than 30 s")
		qp.awaitingSince.Store(nil)
		require.True(t, svc.IsHealthy())
	})
}

// Spec: agent-connection.md criterion 91. The API ends the report stream with
// a planned renewal: while its reconnector reopens it, for MinStableUp from
// the renewal, its transport counts as healthy (readiness and the connection
// monitor read it); a reopen that has not come by then does not.
func TestStreamsReopeningAfterAPlannedRenewalStayHealthy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}})
		svc.running = true
		defer func() { assert.NoError(t, svc.StopContext(t.Context())) }()
		svc.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond}, Attempts: 1, Metrics: svc.metrics}
		require.True(t, recoverInline(svc))
		time.Sleep(svc.reconnector.MinStableUp) // stably up
		require.True(t, svc.IsTransportHealthy())
		require.Zero(t, svc.DownSince())

		// The reopen is held, so the stream stays down.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		svc.reconnector.Launch = func(fn func()) bool { go fn(); return true }
		svc.reconnector.Reestablish = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		svc.handleStreamErrorContext(ctx, agentwire.RenewalRequired())
		synctest.Wait()
		require.True(t, svc.reconnector.IsReconnecting())
		require.True(t, svc.IsTransportHealthy(), "reopening after a planned renewal")
		require.Zero(t, svc.DownSince(), "a planned renewal opens no down period")
		time.Sleep(svc.reconnector.MinStableUp)
		require.False(t, svc.IsTransportHealthy(), "not reopened within MinStableUp")
		require.False(t, svc.DownSince().IsZero())
		cancel()
		synctest.Wait()
	})
}
