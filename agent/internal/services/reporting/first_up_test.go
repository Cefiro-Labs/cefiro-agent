package reporting

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// gatedObserver is countingObserver whose StorageClass listings wait for gate
// while it is open (non-nil and not closed): the scan that reaches them is
// still running.
type gatedObserver struct {
	countingObserver
	gate chan struct{}
}

func (g *gatedObserver) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "StorageClass" && g.gate != nil {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.countingObserver.ListResources(ctx, gvk, opts)
}

// countingStarts counts the discoverer's "Starting event-based discoverer"
// records.
type countingStarts struct {
	slog.Handler
	starts *atomic.Int32
}

func (h countingStarts) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "Starting event-based discoverer" {
		h.starts.Add(1)
	}
	return nil
}
func (countingStarts) Enabled(context.Context, slog.Level) bool { return true }
func (h countingStarts) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h countingStarts) WithGroup(string) slog.Handler          { return h }

// discoveryFixture is a reporting service whose discoverer lists through rm
// and counts its starts.
func discoveryFixture(t *testing.T, client *flakyReportClient, rm kube.ResourceObserver) (*Service, *atomic.Int32) {
	t.Helper()
	svc := testReportingServiceWithClient(t, nil, reportingRuntime{settleDelay: time.Millisecond, handshakeTimeout: time.Second})
	svc.streamManager = testStreamMgr(client, time.Second)
	starts := &atomic.Int32{}
	svc.discoverer = eventbased.NewEventBasedCephDiscoverer(rm, slog.New(countingStarts{Handler: slog.DiscardHandler, starts: starts}),
		config.DiscoveryConfig{ChangeBufferSize: 10, FullScanInterval: time.Hour, EventSendTimeout: time.Second})
	return svc, starts
}

// Spec: docs/specs/agent-connection.md, Lifecycle step 5 and criterion 53. The
// discoverer starts once, in the background, the first time the report stream
// is up: Start returns without waiting for its initial full scan, and a
// later reconnection queues a scan instead of starting it again. When Start's
// first open fails, the reconnector's first successful round starts it. The
// discoverer used to start inside Start, which waited for the initial scan.
func TestDiscovererStartsOnceOnFirstUp(t *testing.T) {
	t.Run("first open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &gatedObserver{countingObserver: countingObserver{lists: map[string]int{}}, gate: make(chan struct{})}
			client := &flakyReportClient{mockAgentCommandClient: mockAgentCommandClient{stream: &mockReportChangesStream{}}}
			svc, starts := discoveryFixture(t, client, rm)
			defer func() { require.NoError(t, svc.StopContext(context.Background())) }()

			require.NoError(t, svc.Start())
			synctest.Wait() // the initial scan is parked on the gate
			require.True(t, svc.IsRunning(), "the service runs once its stream is up")
			require.EqualValues(t, 1, starts.Load(), "the discoverer started in the background")
			require.False(t, svc.TriggerFullScan(), "its initial scan is still running")

			close(rm.gate)
			time.Sleep(time.Minute)
			synctest.Wait()
			require.True(t, svc.TriggerFullScan(), "the discoverer runs once its initial scan ended")
			time.Sleep(time.Minute)
			synctest.Wait()
			scans := rm.listed("StorageClass")

			require.NoError(t, svc.reconnect())
			time.Sleep(time.Minute)
			synctest.Wait()
			require.EqualValues(t, 1, starts.Load(), "a reconnection does not start the discoverer again")
			require.Equal(t, scans+1, rm.listed("StorageClass"), "a reconnection queues one full scan")
		})
	})

	t.Run("first open fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &gatedObserver{countingObserver: countingObserver{lists: map[string]int{}}}
			client := &flakyReportClient{mockAgentCommandClient: mockAgentCommandClient{stream: &mockReportChangesStream{}}, fails: 2}
			svc, starts := discoveryFixture(t, client, rm)
			defer func() { require.NoError(t, svc.StopContext(context.Background())) }()

			require.NoError(t, svc.Start())
			require.Zero(t, starts.Load(), "no discoverer before the stream is up")
			time.Sleep(time.Minute)
			synctest.Wait()
			require.True(t, svc.IsRunning())
			require.EqualValues(t, 3, client.calls.Load())
			require.EqualValues(t, 1, starts.Load(), "the reconnector's first successful round started it, once")
			require.Positive(t, rm.listed("StorageClass"), "the initial scan ran")
		})
	})
}
