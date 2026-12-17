package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Watch deletions spec criterion 1: a watch's DELETED emits one
// ScanType="event" ChangeSet whose deletion names the object under the
// identity the full scan stores it as, with TotalChanges equal to the number
// of deletions. Nothing suppresses a repeated DELETED: each one is its own
// ChangeSet. TestCSICRDeletionUsesStoredKind covers the re-tagged CSI kinds.
func TestWatchDeletionEmitsOneEventChangeSet(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
	obj := unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": gvk.GroupVersion().String(), "kind": gvk.Kind,
		"metadata": map[string]interface{}{"name": "deltest", "namespace": "rook-ceph", "resourceVersion": "1"},
	}}
	logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(&fakeObserver{items: map[string][]unstructured.Unstructured{gvk.Kind: {obj}}}, logger, config.DiscoveryConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); d.wg.Wait() }) // the workload watchers the scan starts

	var stored []core.ResourceIdentifier
	scanOnce(t, ctx, d, func(cs *core.ChangeSet) error {
		for _, c := range cs.Updated {
			if c.Identifier.Name == obj.GetName() {
				stored = append(stored, c.Identifier)
			}
		}
		return nil
	})
	require.Len(t, stored, 1, "the full scan stores the object once")

	for _, delivery := range []string{"first", "repeated"} {
		d.handleResourceDeletion(context.Background(), gvk, &obj)
		sets := drainChanges(d)
		require.Len(t, sets, 1, "%s DELETED: one ChangeSet", delivery)
		cs := sets[0]
		require.Equal(t, "event", cs.Metadata.ScanType)
		require.Empty(t, cs.Added)
		require.Empty(t, cs.Updated)
		require.Len(t, cs.Deleted, 1)
		require.Equal(t, len(cs.Deleted), cs.Metadata.TotalChanges)
		require.Equal(t, core.ChangeTypeDeleted, cs.Deleted[0].ChangeType)
		require.Equal(t, stored[0], cs.Deleted[0].Identifier, "%s DELETED names the stored row", delivery)
	}
}
