package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// A label- or field-filtered watch also delivers DELETED, with the object's
// last state, when the object merely stops matching the selector: dropping
// app=rook-ceph-operator from the Rook operator Deployment makes that
// selector's watcher report it deleted although it still runs. Such a
// DELETED queues the reconciling scan and deletes nothing; the unfiltered
// per-namespace watcher reports a real deletion, rows and all.
func TestFilteredWatchDeletedEmitsNoDeletion(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	cases := []struct {
		what, namespace, label, field string
		wantDeleted                   []string
	}{
		{what: "label-filtered operator watcher", label: "app=rook-ceph-operator"},
		{what: "field-filtered watcher", field: "metadata.name=rook-ceph-operator"},
		{what: "unfiltered per-namespace watcher", namespace: "rook-ceph",
			wantDeleted: []string{"RookOperator rook-ceph/rook-ceph-operator", "Deployment rook-ceph/rook-ceph-operator"}},
	}
	for _, tc := range cases {
		t.Run(tc.what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fw := watch.NewFakeWithChanSize(1, false)
				rm := &watchScriptRM{script: []func() (watch.Interface, error){
					func() (watch.Interface, error) { return fw, nil },
				}}
				d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
					config.DiscoveryConfig{WatchInitialDelay: time.Second, WatchMaxDelay: 2 * time.Second})
				ctx, cancel := context.WithCancel(context.Background())
				defer func() { cancel(); d.wg.Wait() }()
				d.wg.Add(1)
				go d.startResourceWatcher(ctx, gvk, tc.namespace, tc.label, tc.field)
				synctest.Wait()
				require.Equal(t, 1, queuedScans(d), "a watch from now queues its reconciling scan")

				fw.Delete(deployment("rook-ceph-operator", "rook-ceph", map[string]interface{}{"operator": "rook", "app": "rook-ceph-operator"}))
				synctest.Wait()

				var deleted []string
				for _, cs := range drainChanges(d) {
					for _, ch := range cs.Deleted {
						deleted = append(deleted, ch.Identifier.Kind+" "+ch.Identifier.Namespace+"/"+ch.Identifier.Name)
					}
				}
				require.ElementsMatch(t, tc.wantDeleted, deleted)
				require.Equal(t, 1, queuedScans(d), "the DELETED queues a full scan")
			})
		})
	}
}

// The ceph-csi-operator label watchers are cluster-wide, so they also report
// Deployments that are no operator, in namespaces the agent does not track.
// No scan reports such a Deployment: a row for it would come and go between
// its events and the stale sweep, so its event emits none. A scan may still
// derive state from it (a CSI Driver's plugin readiness is read in the
// Driver's namespace, which need not be tracked), so it queues one. In a
// tracked namespace the same Deployment upserts its row, as the
// per-namespace watcher's event does.
func TestDeploymentOutsideTrackedNamespacesQueuesScanOnly(t *testing.T) {
	d := newDeletionTestDiscoverer(t)
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	gvk := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	labels := map[string]interface{}{"app.kubernetes.io/part-of": "ceph-csi-operator"}
	for _, ev := range []watch.EventType{watch.Added, watch.Modified} {
		eventStep(t, d, gvk, deployment("rbd.csi.ceph.com-ctrlplugin", "ceph-csi-drivers", labels), ev, true, "a Deployment outside the tracked namespaces")
		eventStep(t, d, gvk, deployment("csi-rbdplugin-provisioner", "rook-ceph", labels), ev, false, "a Deployment of a tracked namespace")
	}
}
