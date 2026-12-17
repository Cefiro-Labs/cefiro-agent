package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// confirmingRM reports every ceph.rook.io, objectbucket.io, objectstorage.k8s.io and csi.ceph.io kind as unknown to
// discovery (CRDNotFoundError), the way cached discovery does while an HA
// apiserver restart drops those groups from /apis, and answers the absence
// check with confirmErr (nil = the CRD really is absent).
type confirmingRM struct {
	fakeObserver
	confirmErr error
	mu         sync.Mutex
	confirmed  []string
}

func (c *confirmingRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Group == rookCephAPIGroup || gvk.Group == cephCSIAPIGroup || gvk.Group == objectBucketAPIGroup || gvk.Group == objectStorageAPIGroup {
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no match")}
	}
	return &unstructured.UnstructuredList{}, nil
}

func (c *confirmingRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	c.mu.Lock()
	c.confirmed = append(c.confirmed, gvk.Kind)
	c.mu.Unlock()
	return c.confirmErr
}

func runScanCollect(t *testing.T, rm kube.ResourceObserver) (*EventBasedCephDiscoverer, []*core.ChangeSet, bool) {
	t.Helper()
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	var sets []*core.ChangeSet
	partial := scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		sets = append(sets, cs)
		return nil
	})
	return d, sets, partial
}

func hasTrailer(sets []*core.ChangeSet) bool {
	for _, cs := range sets {
		if cs.Metadata.IsFinalBatch {
			return true
		}
	}
	return false
}

// Cached discovery missing a CRD group is not proof the kind is absent: during
// an HA apiserver restart /apis can briefly omit it. When the CRD itself cannot
// be confirmed absent, the scan is partial: no trailer, so the API's stale sweep
// cannot delete the live CephCluster and CephBlockPool rows.
func TestFullScan_UnconfirmedCRDAbsenceIsPartial(t *testing.T) {
	rm := &confirmingRM{confirmErr: errors.New("CRD cephclusters.ceph.rook.io exists but its kind is not discoverable")}
	d, sets, partial := runScanCollect(t, rm)

	assert.False(t, hasTrailer(sets), "an unconfirmed absence must suppress the trailer")
	assert.True(t, partial)
	assert.Nil(t, d.getRookNamespaces(), "an unconfirmed CephCluster absence must not publish a narrowed Rook namespace set")
	assert.Contains(t, rm.confirmed, "CephCluster")
	assert.Contains(t, rm.confirmed, "Driver", "the ceph-csi-operator kinds are confirmed too")
	assert.Contains(t, rm.confirmed, "ObjectBucketClaim", "the objectbucket.io kinds are confirmed too")
}

// A CRD that is confirmed absent is still an absence, not a partial: the
// completion signal is owed (liveness, the complement of the test above).
func TestFullScan_ConfirmedCRDAbsenceKeepsTheTrailer(t *testing.T) {
	rm := &confirmingRM{}
	_, sets, partial := runScanCollect(t, rm)

	assert.True(t, hasTrailer(sets))
	assert.False(t, partial)
	assert.ElementsMatch(t, []string{"CephCluster", "CephBlockPool", "CephFilesystem", "CephObjectStore", "ObjectBucketClaim", "ObjectBucket",
		"CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification", "CephObjectRealm", "CephObjectZoneGroup", "CephObjectZone", "CephObjectStoreAccount", "CephCOSIDriver",
		"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup", "CephClient", "CephRBDMirror", "CephFilesystemMirror",
		"BucketClaim", "Bucket", "BucketAccess", "BucketClass", "BucketAccessClass", "CephConnection", "ClientProfile", "ClientProfileMapping", "Driver", "OperatorConfig"}, rm.confirmed)
}

// A built-in kind cannot be uninstalled: a mapping miss for Deployments is a
// broken discovery, never an empty cluster.
func TestWorkloadIndex_BuiltInKindMissIsAFailure(t *testing.T) {
	rm := &fakeObserver{noCRD: map[string]bool{"Deployment": true}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	idx := newWorkloadIndex(context.Background(), d, nil)

	_, err := idx.operatorDeployments()
	require.Error(t, err)
}

// noConfirmerRM is a reader with no direct CRD read of its own, such as a
// decorator around the resource manager: discovery does not know the snapshot
// kinds, and its absence check cannot confirm anything.
type noConfirmerRM struct{ fakeObserver }

func (*noConfirmerRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Group == snapshotAPIGroup {
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no match")}
	}
	return &unstructured.UnstructuredList{}, nil
}

func (*noConfirmerRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return errors.New("no direct CRD read")
}

// A reader that cannot read the CRD cannot prove the kind is absent. Trusting
// the discovery miss would emit the trailer and let the API sweep every live
// VolumeSnapshot row, so the absence fails closed: the scan is partial. The
// read port carries the check (kube.ResourceObserver embeds
// kube.KindAbsenceConfirmer), so a reader cannot skip it by not having it.
func TestFullScan_ReaderWithoutConfirmerFailsClosed(t *testing.T) {
	var _ kube.KindAbsenceConfirmer = kube.ResourceObserver(nil)

	_, sets, partial := runScanCollect(t, &noConfirmerRM{})
	assert.False(t, hasTrailer(sets), "an unprovable absence must suppress the trailer")
	assert.True(t, partial)
}

// ConfirmKindAbsent reads the CRD by a plural guessed from the kind. A wrong
// guess finds no CRD and "confirms" a live kind absent, so every CRD kind the
// scan lists or watches must map to its real CRD name.
func TestScannedCRDKindsResolveToTheirCRDName(t *testing.T) {
	want := map[string]string{
		"CephCluster":                  "cephclusters.ceph.rook.io",
		"CephBlockPool":                "cephblockpools.ceph.rook.io",
		"CephFilesystem":               "cephfilesystems.ceph.rook.io",
		"CephObjectStore":              "cephobjectstores.ceph.rook.io",
		"ObjectBucketClaim":            "objectbucketclaims.objectbucket.io",
		"ObjectBucket":                 "objectbuckets.objectbucket.io",
		"CephObjectStoreUser":          "cephobjectstoreusers.ceph.rook.io",
		"CephBucketTopic":              "cephbuckettopics.ceph.rook.io",
		"CephBucketNotification":       "cephbucketnotifications.ceph.rook.io",
		"CephObjectRealm":              "cephobjectrealms.ceph.rook.io",
		"CephObjectZoneGroup":          "cephobjectzonegroups.ceph.rook.io",
		"CephObjectZone":               "cephobjectzones.ceph.rook.io",
		"CephObjectStoreAccount":       "cephobjectstoreaccounts.ceph.rook.io",
		"CephCOSIDriver":               "cephcosidrivers.ceph.rook.io",
		"CephBlockPoolRadosNamespace":  "cephblockpoolradosnamespaces.ceph.rook.io",
		"CephFilesystemSubVolumeGroup": "cephfilesystemsubvolumegroups.ceph.rook.io",
		"CephClient":                   "cephclients.ceph.rook.io",
		"CephRBDMirror":                "cephrbdmirrors.ceph.rook.io",
		"CephFilesystemMirror":         "cephfilesystemmirrors.ceph.rook.io",
		"BucketClaim":                  "bucketclaims.objectstorage.k8s.io",
		"Bucket":                       "buckets.objectstorage.k8s.io",
		"BucketAccess":                 "bucketaccesses.objectstorage.k8s.io",
		"BucketClass":                  "bucketclasses.objectstorage.k8s.io",
		"BucketAccessClass":            "bucketaccessclasses.objectstorage.k8s.io",
		"VolumeSnapshotClass":          "volumesnapshotclasses.snapshot.storage.k8s.io",
		"VolumeSnapshot":               "volumesnapshots.snapshot.storage.k8s.io",
		"VolumeSnapshotContent":        "volumesnapshotcontents.snapshot.storage.k8s.io",
		"VolumeGroupSnapshotClass":     "volumegroupsnapshotclasses.groupsnapshot.storage.k8s.io",
		"VolumeGroupSnapshot":          "volumegroupsnapshots.groupsnapshot.storage.k8s.io",
		"VolumeGroupSnapshotContent":   "volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io",
		"CephConnection":               "cephconnections.csi.ceph.io",
		"ClientProfile":                "clientprofiles.csi.ceph.io",
		"Driver":                       "drivers.csi.ceph.io",
		"OperatorConfig":               "operatorconfigs.csi.ceph.io",
		// Mirroring failover (mirroring-failover criterion 1).
		"ClientProfileMapping":   "clientprofilemappings.csi.ceph.io",
		"VolumeReplicationClass": "volumereplicationclasses.replication.storage.openshift.io",
		"VolumeReplication":      "volumereplications.replication.storage.openshift.io",
		"NetworkFence":           "networkfences.csiaddons.openshift.io",
		"CSIAddonsNode":          "csiaddonsnodes.csiaddons.openshift.io",
	}
	seen := map[string]bool{}
	for _, target := range watchTargets() {
		if kube.IsBuiltinGroup(target.gvk.Group) {
			continue
		}
		name, ok := want[target.gvk.Kind]
		require.True(t, ok, "CRD kind %s has no expected CRD name: add it", target.gvk.Kind)
		assert.Equal(t, name, kube.CRDName(target.gvk), target.gvk.Kind)
		seen[target.gvk.Kind] = true
	}
	assert.Len(t, seen, len(want), "every expected CRD kind is still scanned or watched")
}
