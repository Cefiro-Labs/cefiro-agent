package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// discoverSeries reads one series of a discovery family from the registry
// the agent's /metrics serves: a counter's value or a histogram's sample
// count, 0 while the series does not exist.
func discoverSeries(t *testing.T, family string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
	series:
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if want, ok := labels[l.GetName()]; ok && want != l.GetValue() {
					continue series
				}
			}
			if h := m.GetHistogram(); h != nil {
				return float64(h.GetSampleCount())
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func delivered(t *testing.T, source, changeType string) float64 {
	return discoverSeries(t, "cefiro_storage_agent_discover_events_total", map[string]string{"source": source, "type": changeType})
}

func rows(n int) []core.ResourceChange {
	out := make([]core.ResourceChange, n)
	for i := range out {
		out[i] = core.ResourceChange{Identifier: core.ResourceIdentifier{Kind: "CephBlockPool", Name: "pool", Namespace: "rook-ceph"}}
	}
	return out
}

// Spec: docs/specs/agent-metrics.md criterion 11. One increment is one
// resource change the change channel accepted, under the path it came
// from: a scan batch adds its rows, a deletion that ships two kinds adds
// two, an Events batch adds its events, an echo adds one. A set that never
// reaches the channel adds nothing.
func TestEventsTotalCountsDeliveredRows(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
		ChangeBufferSize: 8,
		EventSendTimeout: time.Millisecond,
	})
	ctx := context.Background()
	step := func(source, changeType string, want float64, deliver func()) {
		t.Helper()
		before := delivered(t, source, changeType)
		deliver()
		require.Equal(t, before+want, delivered(t, source, changeType), "%s/%s", source, changeType)
	}

	step(core.EventSourceScan, core.ChangeTypeUpdated, 3, func() {
		require.NoError(t, d.emitScanChangeSet(ctx, &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full"}, Updated: rows(3)}))
	})
	step(core.EventSourceWatch, core.ChangeTypeDeleted, 2, func() {
		require.True(t, d.sendEvent(ctx, &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "event"}, Deleted: rows(2)}, core.ChangeTypeDeleted, "deletion", core.EventSourceWatch))
	})
	step(core.EventSourceEvents, core.ChangeTypeAdded, 2, func() {
		batch := newEventBatch()
		batch.changes = append(batch.changes, EventResourceChange(k8sEvent("a", "2026-07-17T10:00:00Z")), EventResourceChange(k8sEvent("b", "2026-07-17T10:00:01Z")))
		require.True(t, d.flushEventChanges(ctx, batch))
	})
	markRunning(d)
	step(core.EventSourceCommand, core.ChangeTypeUpdated, 1, func() {
		obj := &unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "patched", "namespace": "rook-ceph"}}}
		require.True(t, d.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj))
	})

	for len(d.changeChannel) < cap(d.changeChannel) {
		d.changeChannel <- &core.ChangeSet{}
	}
	step(core.EventSourceWatch, core.ChangeTypeUpdated, 0, func() {
		require.False(t, d.sendEvent(ctx, &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "event"}, Updated: rows(1)}, core.ChangeTypeUpdated, "change", core.EventSourceWatch))
	})
}

func fullScans(t *testing.T, result string) float64 {
	return discoverSeries(t, "cefiro_storage_agent_discover_full_scan_seconds", map[string]string{"result": result})
}

// Spec: docs/specs/agent-metrics.md criterion 11. The initial scan, the
// first and usually the longest, is a full scan like the periodic ones:
// observed with its result, ok, partial (out of budget) or error (stopped).
// It runs alone here: Start would also run the periodic worker, whose scans
// observe themselves.
func TestInitialScanIsObserved(t *testing.T) {
	for _, tc := range []struct {
		result string
		d      func() *EventBasedCephDiscoverer
		stopIn time.Duration // when the discoverer's context ends; 0 never
		fails  bool
	}{
		{"ok", func() *EventBasedCephDiscoverer {
			return NewEventBasedCephDiscoverer(censusClusterRM(), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
				ChangeBufferSize: 16,
				FullScanInterval: time.Hour,
			})
		}, 0, false},
		{"partial", func() *EventBasedCephDiscoverer { return undrainedDiscoverer(censusClusterRM()) }, 0, false},
		{"error", func() *EventBasedCephDiscoverer { return undrainedDiscoverer(censusClusterRM()) }, 10 * time.Second, true},
	} {
		t.Run(tc.result, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := tc.d()
				ctx, cancel := context.WithCancel(context.Background())
				defer func() { cancel(); d.wg.Wait() }() // the watchers the scan started
				if tc.stopIn > 0 {
					time.AfterFunc(tc.stopIn, cancel)
				}
				before := fullScans(t, tc.result)
				err := d.streamingFullScan(ctx, true)
				require.Equal(t, tc.fails, err != nil, "initial scan error: %v", err)
				require.Equal(t, before+1, fullScans(t, tc.result))
			})
		})
	}
}
