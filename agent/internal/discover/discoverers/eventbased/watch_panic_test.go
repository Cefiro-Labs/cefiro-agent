package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// panicReader watches cefiro_storage_agent_panics_total, the family metrics.CountPanic
// adds to; panicsCounted reads what a test added to one of its series.
func panicReader(t *testing.T) *metricstest.Delta {
	t.Helper()
	return metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
}

// panicsCounted reads cefiro_storage_agent_panics_total{component,operation}.
func panicsCounted(_ *testing.T, panics *metricstest.Delta, component, operation string) int64 {
	return int64(panics.Added("component", component, "operation", operation))
}

// Spec: docs/specs/watch-events.md, Invariants. consumeWatcher moves the
// resume point past an event before processWatchEvent handles it, so the watch
// never replays an event whose handler panicked. The recovered panic queues
// the reconciling full scan instead, and is counted. Each case makes the
// handler panic deterministically by closing the change channel it sends its
// row or its deletion to.
func TestWatcherHandlerPanicQueuesFullScan(t *testing.T) {
	reader := panicReader(t)
	pvc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]interface{}{"name": "data", "namespace": "app"},
		"spec":     map[string]interface{}{"storageClassName": "ceph-rbd"},
	}}
	cases := []struct {
		what   string
		gvk    schema.GroupVersionKind
		event  watch.Event
		poison func(d *EventBasedCephDiscoverer)
	}{
		{
			what:   "upsert",
			gvk:    schema.GroupVersionKind{Version: "v1", Kind: "Pod"},
			event:  watch.Event{Type: watch.Modified, Object: &unstructured.Unstructured{Object: map[string]interface{}{"kind": "Pod", "metadata": map[string]interface{}{"name": "rook-ceph-mon-a", "namespace": "rook-ceph"}}}},
			poison: func(d *EventBasedCephDiscoverer) { close(d.changeChannel) },
		},
		{
			what:   "deletion",
			gvk:    schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"},
			event:  watch.Event{Type: watch.Deleted, Object: pvc},
			poison: func(d *EventBasedCephDiscoverer) { close(d.changeChannel) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.what, func(t *testing.T) {
			d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			d.setStorageClasses(map[string]bool{"StorageClass/ceph-rbd": true}) // the claim is Ceph-backed
			tc.poison(d)
			before := panicsCounted(t, reader, "discover", "watch_"+tc.gvk.Kind)

			require.NotPanics(t, func() { d.processWatchEvent(context.Background(), d.logger, tc.gvk, tc.event, false) })

			require.Equal(t, 1, queuedScans(d), "a watch event whose handler panicked is lost to the watch; it must queue the reconciling scan")
			require.Equal(t, before+1, panicsCounted(t, reader, "discover", "watch_"+tc.gvk.Kind))
		})
	}
}
