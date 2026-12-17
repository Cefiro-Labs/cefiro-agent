package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func newRetentionDiscoverer(rm *fakeObserver) *EventBasedCephDiscoverer {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	return NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 4})
}

// A successful, empty Events listing means every retained event expired: the
// namespace must not keep the keys and stamps of the previous listing.
func TestScanEvents_EmptyListDropsNamespaceHistory(t *testing.T) {
	rm := &fakeObserver{}
	d := newRetentionDiscoverer(rm)
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	rm.set("Event", k8sEvent("spike", "2026-07-17T10:00:00Z"))
	d.scanEvents(context.Background())
	require.Len(t, drainEventNames(t, d), 1)
	require.Len(t, d.eventDelivery["rook-ceph"], 1)

	rm.set("Event")
	d.scanEvents(context.Background())
	assert.NotContains(t, d.eventDelivery, "rook-ceph", "an empty successful list leaves no history")
}

// With no Rook namespace left in scope nothing is scanned, and the history of
// the previous scope goes with it.
func TestScanEvents_NoRookNamespaceClearsHistory(t *testing.T) {
	d := newRetentionDiscoverer(&fakeObserver{})
	d.eventDelivery = map[string]map[string]time.Time{"rook-ceph": {"old": time.Now()}}

	d.scanEvents(context.Background())

	assert.Empty(t, d.eventDelivery)
}

// A namespace that stops being watched must not keep its workload listing
// versions; global and active-namespace ones stay.
func TestEnsureWorkloadWatchers_ForgetsRetiredNamespaceListings(t *testing.T) {
	d := newRetentionDiscoverer(&fakeObserver{})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); d.wg.Wait() }()

	podKey := func(ns string) listingKey { return listingKey{kind: "Pod", namespace: ns} }
	depKey := func(ns string) listingKey { return listingKey{group: "apps", kind: "Deployment", namespace: ns} }
	global := listingKey{group: "apps", kind: "Deployment"}
	other := listingKey{kind: "PersistentVolumeClaim", namespace: "gone"}
	d.listingVersions = map[listingKey]string{
		podKey("live"): "1", depKey("live"): "1", global: "1", other: "1",
	}
	d.setRookNamespaces(map[string]struct{}{"live": {}, "gone": {}})
	d.publishListings(&listingRecorder{versions: map[listingKey]string{podKey("gone"): "2", depKey("gone"): "2"}})

	for i := 0; i < 3; i++ { // rotate a namespace in and out
		d.setRookNamespaces(map[string]struct{}{"live": {}})
		d.ensureWorkloadWatchers(ctx)
		d.setRookNamespaces(map[string]struct{}{"live": {}, "gone": {}})
		d.publishListings(&listingRecorder{versions: map[listingKey]string{podKey("gone"): "3"}})
		d.ensureWorkloadWatchers(ctx)
	}
	d.setRookNamespaces(map[string]struct{}{"live": {}})
	d.ensureWorkloadWatchers(ctx)

	d.listingMu.Lock()
	defer d.listingMu.Unlock()
	assert.NotContains(t, d.listingVersions, podKey("gone"))
	assert.NotContains(t, d.listingVersions, depKey("gone"))
	assert.Contains(t, d.listingVersions, podKey("live"))
	assert.Contains(t, d.listingVersions, depKey("live"))
	assert.Contains(t, d.listingVersions, global)
	assert.Contains(t, d.listingVersions, other, "only workload kinds follow the workload watchers")
}

// Workloads of another provider living in the CSI operator's namespace are not
// the Ceph-CSI fleet: a foreign DaemonSet at 0/3 must not degrade a healthy one.
func TestScanCSIHealth_IgnoresForeignPluginWorkloads(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment": {
			csiDeployment("rbd-provisioner", 2, 2, 2, ""),
			csiDeployment("other-vendor-provisioner", 2, 0, 2, ""),
		},
		"DaemonSet": {
			csiDaemonSet("csi-rbdplugin", 3, 3),
			csiDaemonSet("other-vendor-nodeplugin", 0, 3),
			csiDaemonSet("vendor-nfsplugin", 0, 3),
			csiDaemonSet("backup-rbd-nodeplugin", 0, 3),
		},
	}}
	d := newRetentionDiscoverer(rm)
	got := d.scanCSIHealth("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
	assert.Equal(t, map[string]interface{}{"status": "Healthy"}, got)
}

func TestCSIControllerAndNodeReadinessCannotOverwriteOneAnother(t *testing.T) {
	const driver = "rbd.csi.ceph.com"
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment": {csiDeployment(driver+"-ctrlplugin", 2, 0, 2, "")},
		"DaemonSet":  {csiDaemonSet(driver+"-ctrlplugin", 2, 2), csiDaemonSet(driver+"-nodeplugin", 2, 2)},
	}}
	d := newRetentionDiscoverer(rm)
	r, err := d.csiWorkloadReadiness("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
	assert.NoError(t, err)
	assert.Equal(t, "Degraded", csiDriverHealth(r, driver))
	delete(rm.items, "Deployment")
	r, err = d.csiWorkloadReadiness("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
	assert.NoError(t, err)
	assert.Empty(t, csiDriverHealth(r, driver))
}

// A workload is Ceph-CSI's by its own identity as well as by name: the Driver
// CR owner of an operator-managed fleet.
func TestScanCSIHealth_CountsOperatorOwnedDriverWorkloads(t *testing.T) {
	owned := func(u unstructured.Unstructured) unstructured.Unstructured {
		u.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "csi.ceph.io/v1", Kind: "Driver", Name: "x", UID: "u"}})
		return u
	}
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment": {owned(csiDeployment("drv-ctrlplugin", 1, 1, 1, ""))},
		"DaemonSet":  {owned(csiDaemonSet("drv-nodeplugin", 0, 3))},
	}}
	d := newRetentionDiscoverer(rm)
	got := d.scanCSIHealth("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
	assert.Equal(t, map[string]interface{}{"status": "Degraded"}, got)
}

// The deletion names the incarnation it saw, so the API removes only that one.
func TestWatchDeletionCarriesTheDeletedUID(t *testing.T) {
	d := newDeletionTestDiscoverer(t)
	obj := deployment("rook-ceph-mgr-a", "rook-ceph", nil)
	obj.SetUID("uid-A")
	d.handleResourceDeletion(context.Background(), schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, obj)

	cs := <-d.GetChanges()
	require.Len(t, cs.Deleted, 1)
	assert.Equal(t, map[string]interface{}{"metadata": map[string]interface{}{"uid": "uid-A"}}, cs.Deleted[0].Data)
}
