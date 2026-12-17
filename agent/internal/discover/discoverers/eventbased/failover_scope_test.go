package eventbased

import (
	"slices"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func failoverObj(kind, namespace, name string, spec map[string]interface{}) unstructured.Unstructured {
	o := universeObject(kind, namespace, name, nil)
	o.Object["spec"] = spec
	return o
}

const (
	rbdDriver   = "rook-ceph.rbd.csi.ceph.com"
	bareDriver  = "rbd.csi.ceph.com"
	otherDriver = "other.csi.example.com"
)

// reportedFailover is the kind/name of every object of mirroring failover's
// kinds in a full scan's sets.
func reportedFailover(sets []*core.ChangeSet) []string {
	var out []string
	for _, cs := range sets {
		for _, group := range [][]core.ResourceChange{cs.Added, cs.Updated} {
			for _, c := range group {
				if failoverScopedKind(c.Identifier.Kind) {
					out = append(out, c.Identifier.Kind+"/"+c.Identifier.Namespace+"/"+c.Identifier.Name)
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

// Criterion 1 and agent-data-scope: the full scan reports the five kinds of
// mirroring failover only when they belong to the Ceph-CSI RBD driver, and
// publishes the scope its watch path decides by.
func TestFullScanReportsFailoverKindsOnlyOfTheRBDDriver(t *testing.T) {
	obs := &fakeObserver{}
	obs.set(volumeReplicationClassKind,
		failoverObj(volumeReplicationClassKind, "", "rbd", map[string]interface{}{"provisioner": rbdDriver}),
		failoverObj(volumeReplicationClassKind, "", "other", map[string]interface{}{"provisioner": otherDriver}))
	obs.set(volumeReplicationKind,
		failoverObj(volumeReplicationKind, "app", "mine", map[string]interface{}{"volumeReplicationClass": "rbd"}),
		failoverObj(volumeReplicationKind, "app", "theirs", map[string]interface{}{"volumeReplicationClass": "other"}),
		failoverObj(volumeReplicationKind, "app", "ghost", map[string]interface{}{"volumeReplicationClass": "unknown"}),
		failoverObj(volumeReplicationKind, "app", "classless", map[string]interface{}{}))
	obs.set(networkFenceClassKind, failoverObj(networkFenceClassKind, "", "fence-class", map[string]interface{}{"provisioner": rbdDriver}))
	obs.set(networkFenceKind,
		failoverObj(networkFenceKind, "", "by-driver", map[string]interface{}{"driver": rbdDriver}),
		failoverObj(networkFenceKind, "", "by-class", map[string]interface{}{"networkFenceClassName": "fence-class"}),
		failoverObj(networkFenceKind, "", "other-driver", map[string]interface{}{"driver": otherDriver}),
		failoverObj(networkFenceKind, "", "bare", map[string]interface{}{}))
	obs.set(csiAddonsNodeKind,
		failoverObj(csiAddonsNodeKind, "rook-ceph", "ours", map[string]interface{}{"driver": map[string]interface{}{"name": rbdDriver}}),
		failoverObj(csiAddonsNodeKind, "rook-ceph", "theirs", map[string]interface{}{"driver": map[string]interface{}{"name": otherDriver}}))
	obs.set("Driver", universeObject("Driver", "rook-ceph", rbdDriver, nil))
	obs.set(clientProfileMappingKind,
		failoverObj(clientProfileMappingKind, "rook-ceph", "cefiro-aaaaaaaa-bbbbbbbb", map[string]interface{}{}),
		failoverObj(clientProfileMappingKind, "foreign", "theirs", map[string]interface{}{}))

	d, sets, partial := runScanCollect(t, obs)
	require.False(t, partial)
	require.Equal(t, []string{
		"CSIAddonsNode/rook-ceph/ours",
		"ClientProfileMapping/rook-ceph/cefiro-aaaaaaaa-bbbbbbbb",
		"NetworkFence//by-class",
		"NetworkFence//by-driver",
		"VolumeReplication/app/mine",
		"VolumeReplicationClass//rbd",
	}, reportedFailover(sets))

	// The scope the scan published decides the watch path the same way.
	scope := d.getFailoverScope()
	require.True(t, scope.published)
	in, decided := scope.decide(volumeReplicationKind, failoverObj(volumeReplicationKind, "app", "new", map[string]interface{}{"volumeReplicationClass": "rbd"}).Object)
	require.True(t, in && decided)
	in, decided = scope.decide(volumeReplicationKind, failoverObj(volumeReplicationKind, "app", "new", map[string]interface{}{"volumeReplicationClass": "unknown"}).Object)
	require.False(t, in)
	require.False(t, decided, "a class no scan has seen decides nothing")
}

// A class whose listing failed keeps the classes published for it, so a
// transient failure never narrows what the watch path ships.
func TestAFailedClassListingKeepsThePublishedFailoverClasses(t *testing.T) {
	prev := newFailoverScope()
	prev.classes[volumeReplicationClassKind+"/rbd"] = true
	prev.classes[networkFenceClassKind+"/fence"] = true
	prev.driverNamespaces["rook-ceph"] = true
	seen := newFailoverScope()
	seen.classes[networkFenceClassKind+"/fresh"] = true

	next := nextFailoverScope(prev, seen, map[string]bool{networkFenceClassKind: true}, false)
	require.True(t, next.classes[volumeReplicationClassKind+"/rbd"], "the replication classes were not listed: kept")
	require.True(t, next.classes[networkFenceClassKind+"/fresh"])
	require.NotContains(t, next.classes, networkFenceClassKind+"/fence", "the fence classes were listed: replaced")
	require.True(t, next.driverNamespaces["rook-ceph"], "the Drivers were not read: kept")
}

// Criterion 1 for a cluster without the CRDs: nothing reported, no error, no
// partial scan once the absence is confirmed (TestFullScan_ConfirmedCRDAbsenceKeepsTheTrailer
// holds the trailer; here the kinds are simply empty).
func TestAClusterWithoutTheFailoverCRDsReportsNone(t *testing.T) {
	_, sets, partial := runScanCollect(t, &fakeObserver{})
	require.False(t, partial)
	require.Empty(t, reportedFailover(sets))
	require.True(t, hasTrailer(sets))
}

// A deletion of an object that is not the RBD driver's ships nothing, and one
// the scope cannot decide queues the scan that settles it.
func TestFailoverDeletionsOfOtherDriversShipNothing(t *testing.T) {
	d := newCatalogDiscoverer()
	markRunning(d)
	publishUniverseClasses(d)
	theirs := failoverObj(volumeReplicationKind, "app", "theirs", map[string]interface{}{"volumeReplicationClass": "other-class"})
	d.handleResourceDeletion(t.Context(), schema.GroupVersionKind{Group: replicationAPIGroup, Version: "v1alpha1", Kind: volumeReplicationKind}, &theirs)
	require.Equal(t, 1, queuedScans(d), "a class no scan has seen queues a scan")
	require.Empty(t, drainChanges(d))
}

// A Driver that leaves the operator prefix empty is named "rbd.csi.ceph.com": its replication classes, fences and
// the objects that name them are still the RBD driver's, on the scan and on the watch path.
func TestFailoverScopeKeepsTheCanonicalRBDDriver(t *testing.T) {
	obs := &fakeObserver{}
	obs.set(volumeReplicationClassKind,
		failoverObj(volumeReplicationClassKind, "", "rbd", map[string]interface{}{"provisioner": bareDriver}),
		failoverObj(volumeReplicationClassKind, "", "lookalike", map[string]interface{}{"provisioner": "foorbd.csi.ceph.com"}))
	obs.set(volumeReplicationKind,
		failoverObj(volumeReplicationKind, "app", "mine", map[string]interface{}{"volumeReplicationClass": "rbd"}),
		failoverObj(volumeReplicationKind, "app", "theirs", map[string]interface{}{"volumeReplicationClass": "lookalike"}))
	obs.set(networkFenceKind,
		failoverObj(networkFenceKind, "", "by-driver", map[string]interface{}{"driver": bareDriver}))

	d, sets, partial := runScanCollect(t, obs)
	require.False(t, partial)
	require.Equal(t, []string{
		"NetworkFence//by-driver",
		"VolumeReplication/app/mine",
		"VolumeReplicationClass//rbd",
	}, reportedFailover(sets))
	in, decided := d.getFailoverScope().decide(volumeReplicationClassKind, failoverObj(volumeReplicationClassKind, "", "new", map[string]interface{}{"provisioner": bareDriver}).Object)
	require.True(t, in && decided)
}
