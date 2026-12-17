package eventbased

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// outcome is what one watch event must do: whether it queues a full scan,
// and what it emits: the object's own row, its deletion, or nothing ("").
type outcome struct {
	scan  bool
	emits string
}

func TestCephCRRelistPrunesOnlyCompleteKindsAndKeepsWatchChanges(t *testing.T) {
	const kind = "CephCluster"
	d := &EventBasedCephDiscoverer{}
	missing := universeObject(kind, "rook", "gone", nil)
	changed := universeObject(kind, "rook", "changed", nil)
	deleted := universeObject(kind, "rook", "deleted", nil)
	listed := universeObject(kind, "rook", "listed", nil)
	other := universeObject("CephFilesystem", "rook", "fs", nil)
	d.observeCephCR(kind, &missing)
	d.observeCephCR(other.GetKind(), &other)

	partial := d.beginCRListing(kind)
	partial.listed[listed.GetUID()] = crBaseline(kind, &listed)
	d.finishCRListing(partial, false)
	require.Contains(t, d.cephCRStates, missing.GetUID())
	require.NotContains(t, d.cephCRStates, listed.GetUID())

	l := d.beginCRListing(kind)
	for _, obj := range []unstructured.Unstructured{changed, deleted, listed} {
		l.listed[obj.GetUID()] = crBaseline(kind, &obj)
	}
	changed.SetGeneration(17)
	d.observeCephCR(kind, &changed)
	d.forgetCephCR(kind, &deleted)
	d.finishCRListing(l, true)
	require.NotContains(t, d.cephCRStates, missing.GetUID())
	require.NotContains(t, d.cephCRStates, deleted.GetUID())
	require.Equal(t, int64(17), d.cephCRStates[changed.GetUID()].generation)
	require.Contains(t, d.cephCRStates, other.GetUID())
	require.Contains(t, d.cephCRStates, listed.GetUID())
}

var (
	emitsRow        = outcome{emits: "row"}
	scansOnly       = outcome{scan: true}
	rowAndScan      = outcome{scan: true, emits: "row"}
	deletionAndScan = outcome{scan: true, emits: "deletion"}
	deletionOnly    = outcome{emits: "deletion"}
	// nothing is an event about an object outside the data scope: a Pod,
	// Deployment or DaemonSet that is no workload of the Ceph stack
	// (agent-data-scope).
	nothing = outcome{}
)

// policyCase is one object a watcher delivers, in one discoverer state, and
// what each event type about it must do when the change buffer has room.
type policyCase struct {
	name                     string
	state                    func(d *EventBasedCephDiscoverer, obj *unstructured.Unstructured)
	labels                   map[string]interface{}
	added, modified, deleted outcome
}

func trackRookCeph(d *EventBasedCephDiscoverer, _ *unstructured.Unstructured) {
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
}

func publishClasses(ceph bool) func(*EventBasedCephDiscoverer, *unstructured.Unstructured) {
	return func(d *EventBasedCephDiscoverer, _ *unstructured.Unstructured) {
		d.setStorageClasses(map[string]bool{"StorageClass/ceph": ceph, "VolumeSnapshotClass/ceph": ceph, "VolumeGroupSnapshotClass/ceph": ceph, bucketClassKind + "/ceph": ceph})
	}
}

// failoverState publishes the failover scope a scan would (the classes and Driver
// namespaces fn adds) and gives the delivered object the spec it names.
func failoverState(spec map[string]interface{}, fn func(*failoverScope)) func(*EventBasedCephDiscoverer, *unstructured.Unstructured) {
	return func(d *EventBasedCephDiscoverer, obj *unstructured.Unstructured) {
		obj.Object["spec"] = spec
		seen := newFailoverScope()
		if fn != nil {
			fn(&seen)
		}
		d.publishFailoverScope(seen, map[string]bool{volumeReplicationClassKind: true, networkFenceClassKind: true}, true)
	}
}

// specWatchPolicy is the watch event table of the spec (watch-events
// criteria 3, 4 and 8; scan-cycle criterion 24; agent-data-scope for the
// workloads outside the Ceph stack), written out independently of
// watchEventPolicies: changing what a kind's events do means changing both.
// A filtered watcher delivers only the first case of its kind (the operator
// ConfigMap, or an operator Deployment its selector matches), and its DELETED
// only queues a scan whatever the kind (criterion 7); TestWatchEventPolicyTable
// applies both rules itself.
func specWatchPolicy() map[schema.GroupKind][]policyCase {
	ordinary := []policyCase{{name: "object", added: emitsRow, modified: emitsRow, deleted: deletionAndScan}}
	cephCR := []policyCase{
		{name: "added or materially changed", added: scansOnly, modified: scansOnly, deleted: deletionAndScan},
		{name: "status heartbeat", state: func(d *EventBasedCephDiscoverer, obj *unstructured.Unstructured) { d.observeCephCR(obj.GetKind(), obj) },
			added: scansOnly, modified: emitsRow, deleted: deletionAndScan},
	}
	claim := []policyCase{
		{name: "Ceph class", state: publishClasses(true), added: rowAndScan, modified: emitsRow, deleted: deletionAndScan},
		{name: "class not seen", added: rowAndScan, modified: emitsRow, deleted: deletionAndScan},
		{name: "known non-Ceph class", state: publishClasses(false), added: emitsRow, modified: emitsRow, deleted: deletionOnly},
	}
	// A claim or snapshot is reported only when Ceph-backed
	// (agent-data-scope criterion 8): one whose class is not known yet queues
	// the scan that decides it, and one of a known other class does nothing.
	scopedClaim := []policyCase{
		{name: "Ceph class", state: publishClasses(true), added: rowAndScan, modified: emitsRow, deleted: deletionAndScan},
		{name: "class not seen", added: scansOnly, modified: nothing, deleted: scansOnly},
		{name: "known non-Ceph class", state: publishClasses(false), added: nothing, modified: nothing, deleted: nothing},
	}
	// A class's ADDED queues the scan that publishes it, which decides the
	// claims created before it (agent-data-scope criterion 8).
	claimClass := []policyCase{{name: "class", added: rowAndScan, modified: emitsRow, deleted: deletionAndScan}}
	csiCR := []policyCase{{name: "csi.ceph.io CR", added: scansOnly, modified: scansOnly, deleted: deletionAndScan}}
	// Mirroring failover's kinds are reported only when they belong to the
	// Ceph-CSI RBD driver (criterion 1): an object the published scope cannot
	// decide yet queues the scan that decides it, one of another driver does nothing.
	rbd := map[string]interface{}{"provisioner": "rook-ceph.rbd.csi.ceph.com"}
	other := map[string]interface{}{"provisioner": "other.csi.example.com"}
	failoverClass := []policyCase{
		{name: "RBD class", state: failoverState(rbd, nil), added: rowAndScan, modified: emitsRow, deleted: deletionAndScan},
		{name: "class of another driver", state: failoverState(other, nil), added: nothing, modified: nothing, deleted: nothing},
	}
	replication := func(class string) map[string]interface{} {
		return map[string]interface{}{"volumeReplicationClass": class}
	}
	failoverReplication := []policyCase{
		{name: "RBD class", state: failoverState(replication("rbd"), func(s *failoverScope) { s.classes[volumeReplicationClassKind+"/rbd"] = true }),
			added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
		{name: "class not seen", state: failoverState(replication("new"), nil), added: scansOnly, modified: nothing, deleted: scansOnly},
		{name: "class of another driver", state: failoverState(replication("other"), func(s *failoverScope) { s.classes[volumeReplicationClassKind+"/other"] = false }),
			added: nothing, modified: nothing, deleted: nothing},
		{name: "no scan published", added: scansOnly, modified: nothing, deleted: scansOnly},
	}
	failoverFence := []policyCase{
		{name: "RBD driver", state: failoverState(map[string]interface{}{"driver": "rook-ceph.rbd.csi.ceph.com"}, nil), added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
		{name: "class of the RBD driver", state: failoverState(map[string]interface{}{"networkFenceClassName": "fence"}, func(s *failoverScope) { s.classes[networkFenceClassKind+"/fence"] = true }),
			added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
		{name: "class not seen", state: failoverState(map[string]interface{}{"networkFenceClassName": "new"}, nil), added: scansOnly, modified: nothing, deleted: scansOnly},
		{name: "another driver", state: failoverState(map[string]interface{}{"driver": "other.csi.example.com"}, nil), added: nothing, modified: nothing, deleted: nothing},
	}
	failoverNode := []policyCase{
		{name: "Ceph-CSI driver", state: failoverState(map[string]interface{}{"driver": map[string]interface{}{"name": "rook-ceph.rbd.csi.ceph.com"}}, nil), added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
		{name: "another driver", state: failoverState(map[string]interface{}{"driver": map[string]interface{}{"name": "other.csi.example.com"}}, nil), added: nothing, modified: nothing, deleted: nothing},
	}
	failoverMapping := []policyCase{
		{name: "namespace of a Driver", state: failoverState(map[string]interface{}{}, func(s *failoverScope) { s.driverNamespaces["rook-ceph"] = true }), added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
		{name: "namespace without a Driver", state: failoverState(map[string]interface{}{}, nil), added: nothing, modified: nothing, deleted: nothing},
	}
	return map[schema.GroupKind][]policyCase{
		{Group: rookCephAPIGroup, Kind: "CephCluster"}:                     cephCR,
		{Group: rookCephAPIGroup, Kind: "CephBlockPool"}:                   cephCR,
		{Group: rookCephAPIGroup, Kind: "CephFilesystem"}:                  cephCR,
		{Group: rookCephAPIGroup, Kind: "CephObjectStore"}:                 cephCR,
		{Group: "storage.k8s.io", Kind: "StorageClass"}:                    claimClass,
		{Group: snapshotAPIGroup, Kind: "VolumeSnapshotClass"}:             claimClass,
		{Group: snapshotAPIGroup, Kind: "VolumeSnapshot"}:                  scopedClaim,
		{Group: snapshotAPIGroup, Kind: "VolumeSnapshotContent"}:           ordinary,
		{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshotClass"}:   claimClass,
		{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshot"}:        scopedClaim,
		{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshotContent"}: ordinary,
		{Group: "", Kind: "PersistentVolumeClaim"}:                         scopedClaim,
		{Group: objectBucketAPIGroup, Kind: "ObjectBucketClaim"}:           claim,
		{Group: objectBucketAPIGroup, Kind: "ObjectBucket"}:                ordinary,
		// Object storage wave 2a (object-storage criterion 134): the ObjectBucket class.
		{Group: rookCephAPIGroup, Kind: "CephObjectStoreUser"}:          ordinary,
		{Group: rookCephAPIGroup, Kind: "CephBucketTopic"}:              ordinary,
		{Group: rookCephAPIGroup, Kind: "CephBucketNotification"}:       ordinary,
		{Group: rookCephAPIGroup, Kind: "CephObjectRealm"}:              ordinary,
		{Group: rookCephAPIGroup, Kind: "CephObjectZoneGroup"}:          ordinary,
		{Group: rookCephAPIGroup, Kind: "CephObjectZone"}:               ordinary,
		{Group: rookCephAPIGroup, Kind: "CephObjectStoreAccount"}:       ordinary,
		{Group: rookCephAPIGroup, Kind: "CephCOSIDriver"}:               ordinary,
		{Group: rookCephAPIGroup, Kind: "CephBlockPoolRadosNamespace"}:  ordinary,
		{Group: rookCephAPIGroup, Kind: "CephFilesystemSubVolumeGroup"}: ordinary,
		{Group: rookCephAPIGroup, Kind: "CephClient"}:                   ordinary,
		{Group: rookCephAPIGroup, Kind: "CephRBDMirror"}:                ordinary,
		{Group: rookCephAPIGroup, Kind: "CephFilesystemMirror"}:         ordinary,
		{Group: replicationAPIGroup, Kind: volumeReplicationClassKind}:  failoverClass,
		{Group: replicationAPIGroup, Kind: volumeReplicationKind}:       failoverReplication,
		{Group: csiAddonsAPIGroup, Kind: networkFenceKind}:              failoverFence,
		{Group: csiAddonsAPIGroup, Kind: csiAddonsNodeKind}:             failoverNode,
		{Group: cephCSIAPIGroup, Kind: clientProfileMappingKind}:        failoverMapping,
		{Group: objectStorageAPIGroup, Kind: "BucketClaim"}:             ordinary,
		{Group: objectStorageAPIGroup, Kind: "Bucket"}:                  ordinary,
		{Group: objectStorageAPIGroup, Kind: "BucketAccess"}:            ordinary,
		{Group: objectStorageAPIGroup, Kind: "BucketClass"}:             ordinary,
		{Group: objectStorageAPIGroup, Kind: "BucketAccessClass"}:       ordinary,
		{Group: "", Kind: "ConfigMap"}:                                  ordinary,
		{Group: cephCSIAPIGroup, Kind: "CephConnection"}:                csiCR,
		{Group: cephCSIAPIGroup, Kind: "ClientProfile"}:                 csiCR,
		{Group: cephCSIAPIGroup, Kind: "Driver"}:                        csiCR,
		{Group: cephCSIAPIGroup, Kind: "OperatorConfig"}:                csiCR,
		{Group: "apps", Kind: "Deployment"}: {
			{name: "operator", state: trackRookCeph, labels: map[string]interface{}{"operator": "rook"}, added: scansOnly, modified: scansOnly, deleted: deletionAndScan},
			{name: "Ceph workload in a tracked namespace", state: trackRookCeph, labels: cephDaemonLabels(), added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
			{name: "Ceph workload outside the tracked namespaces", labels: cephDaemonLabels(), added: scansOnly, modified: scansOnly, deleted: deletionAndScan},
			{name: "another workload", state: trackRookCeph, labels: map[string]interface{}{}, added: nothing, modified: nothing, deleted: nothing},
		},
		{Group: "apps", Kind: "DaemonSet"}: {
			{name: "Ceph workload", state: trackRookCeph, labels: cephDaemonLabels(), added: emitsRow, modified: emitsRow, deleted: deletionAndScan},
			{name: "another workload", state: trackRookCeph, labels: map[string]interface{}{}, added: nothing, modified: nothing, deleted: nothing},
		},
		{Group: "", Kind: "Pod"}: {
			{name: "Ceph pod", state: trackRookCeph, labels: cephDaemonLabels(), added: emitsRow, modified: emitsRow, deleted: deletionOnly},
			{name: "another pod", state: trackRookCeph, labels: map[string]interface{}{}, added: nothing, modified: nothing, deleted: nothing},
		},
		// Every Node, reduced to its maintenance fields (node-maintenance
		// criterion 42); nothing the scan derives depends on one.
		{Group: "", Kind: "Node"}: {{name: "node", added: emitsRow, modified: emitsRow, deleted: deletionOnly}},
	}
}

// policyWatcher is one watcher the agent runs: a static one (watchTargets) or
// a per-namespace workload watcher (workloadWatchGVKs).
type policyWatcher struct {
	gvk      schema.GroupVersionKind
	labels   map[string]interface{}
	name     string
	filtered bool
}

func policyWatchers() []policyWatcher {
	var out []policyWatcher
	for _, target := range watchTargets() {
		w := policyWatcher{gvk: target.gvk, labels: map[string]interface{}{}, name: strings.ToLower(target.gvk.Kind), filtered: target.labelSelector != "" || target.fieldSelector != ""}
		for _, term := range strings.Split(target.labelSelector, ",") {
			if k, v, ok := strings.Cut(term, "="); ok {
				w.labels[k] = v
			}
		}
		if strings.Contains(target.labelSelector, "ceph-csi") {
			w.name = "ceph-csi-controller-manager"
		}
		if name, ok := strings.CutPrefix(target.fieldSelector, "metadata.name="); ok {
			w.name = name
		}
		out = append(out, w)
	}
	for _, gvk := range workloadWatchGVKs {
		out = append(out, policyWatcher{gvk: gvk, name: "workload"})
	}
	return out
}

// observeEvent delivers one event to a fresh discoverer and reports what it
// did. bufferFull fills the one-slot change buffer first, so whatever the
// event emits is dropped there.
func observeEvent(t *testing.T, w policyWatcher, c policyCase, ev watch.EventType, bufferFull bool) outcome {
	t.Helper()
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: time.Millisecond, ChangeBufferSize: 1})
	labels := w.labels
	if !w.filtered && c.labels != nil {
		labels = c.labels
	}
	obj := universeObject(w.gvk.Kind, "rook-ceph", w.name, labels)
	obj.Object["spec"] = map[string]interface{}{"storageClassName": "ceph", "volumeSnapshotClassName": "ceph", "volumeGroupSnapshotClassName": "ceph"}
	if c.state != nil {
		c.state(d, &obj)
	}
	occupant := &core.ChangeSet{}
	if bufferFull {
		d.changeChannel <- occupant
	}
	d.processWatchEvent(context.Background(), d.logger, w.gvk, watch.Event{Type: ev, Object: &obj}, w.filtered)

	got := outcome{scan: queuedScans(d) == 1}
	for _, cs := range drainChanges(d) {
		if cs == occupant {
			continue
		}
		require.Empty(t, got.emits, "one ChangeSet per event")
		require.Equal(t, "event", cs.Metadata.ScanType)
		require.Empty(t, cs.Added)
		switch {
		case len(cs.Updated) == 1 && len(cs.Deleted) == 0:
			got.emits = "row"
			require.Equal(t, 1, cs.Metadata.TotalChanges)
			require.Equal(t, core.ResourceIdentifier{Kind: w.gvk.Kind, Name: w.name, Namespace: "rook-ceph"}, cs.Updated[0].Identifier)
		case len(cs.Deleted) > 0 && len(cs.Updated) == 0:
			got.emits = "deletion"
			require.Equal(t, len(cs.Deleted), cs.Metadata.TotalChanges)
			for _, change := range cs.Deleted {
				require.Equal(t, core.ChangeTypeDeleted, change.ChangeType)
				require.Equal(t, w.name, change.Identifier.Name)
				require.Equal(t, "rook-ceph", change.Identifier.Namespace)
			}
		default:
			t.Fatalf("unexpected ChangeSet: %d updated, %d deleted", len(cs.Updated), len(cs.Deleted))
		}
	}
	return got
}

// Spec: watch-events criteria 3, 4, 7 and 8; scan-cycle-stale-cleanup
// criteria 22 and 24. For every watcher the agent runs, every event type, and
// a change buffer with room or full, the event queues a scan and emits
// exactly what the spec's table says. Every watched kind has an entry in the
// spec's table and in watchEventPolicies, and neither lists a kind no watcher
// delivers.
func TestWatchEventPolicyTable(t *testing.T) {
	spec := specWatchPolicy()
	watched := map[schema.GroupKind]bool{}
	for _, w := range policyWatchers() {
		watched[w.gvk.GroupKind()] = true
	}
	require.ElementsMatch(t, slices.Collect(maps.Keys(watched)), slices.Collect(maps.Keys(spec)), "the spec's table and the watchers")
	require.ElementsMatch(t, slices.Collect(maps.Keys(watched)), slices.Collect(maps.Keys(watchEventPolicies)), "watchEventPolicies and the watchers")

	for _, w := range policyWatchers() {
		cases := spec[w.gvk.GroupKind()]
		if w.filtered {
			cases = cases[:1]
		}
		for _, c := range cases {
			want := map[watch.EventType]outcome{watch.Added: c.added, watch.Modified: c.modified, watch.Deleted: c.deleted}
			if w.filtered {
				want[watch.Deleted] = scansOnly
			}
			for _, ev := range []watch.EventType{watch.Added, watch.Modified, watch.Deleted} {
				name := w.gvk.Kind + "/" + c.name + "/" + string(ev)
				if w.filtered {
					name += "/filtered"
				}
				t.Run(name, func(t *testing.T) {
					require.Equal(t, want[ev], observeEvent(t, w, c, ev, false), "change buffer with room")
					dropped := scansOnly
					if want[ev] == nothing {
						dropped = nothing // nothing was sent, so nothing was dropped
					}
					require.Equal(t, dropped, observeEvent(t, w, c, ev, true), "an event dropped at a full change buffer queues a scan and emits nothing")
				})
			}
		}
	}
}
