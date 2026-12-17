package eventbased

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Storage allowlist publication (scan-cycle spec, criterion 25;
// agent-data-scope spec, criterion 7; agent-log-access spec, criterion 18).

// storageEvents is one Event per "Kind:objectName" entry of each namespace,
// about that object.
func storageEvents(byNamespace map[string][]string) []unstructured.Unstructured {
	var items []unstructured.Unstructured
	for ns, specs := range byNamespace {
		for _, spec := range specs {
			kind, name, _ := strings.Cut(spec, ":")
			items = append(items, unstructured.Unstructured{Object: map[string]interface{}{
				"metadata":       map[string]interface{}{"name": ns + "-" + kind + "-" + name, "namespace": ns},
				"involvedObject": map[string]interface{}{"kind": kind, "name": name},
			}})
		}
	}
	return items
}

func storageObject(kind, namespace, name string, fields map[string]interface{}) unstructured.Unstructured {
	obj := map[string]interface{}{"kind": kind, "metadata": map[string]interface{}{"name": name, "namespace": namespace}}
	for k, v := range fields {
		obj[k] = v
	}
	return unstructured.Unstructured{Object: obj}
}

func cephStorageClass(name string) unstructured.Unstructured {
	return storageObject("StorageClass", "", name, map[string]interface{}{"provisioner": "rook-ceph.rbd.csi.ceph.com"})
}

func cephSnapshotClass(name string) unstructured.Unstructured {
	return storageObject("VolumeSnapshotClass", "", name, map[string]interface{}{"driver": "rook-ceph.rbd.csi.ceph.com"})
}

func cephClaim(namespace, name, volume string) unstructured.Unstructured {
	return storageObject("PersistentVolumeClaim", namespace, name, map[string]interface{}{
		"spec": map[string]interface{}{"storageClassName": "ceph-rbd", "volumeName": volume},
	})
}

func cephSnapshot(namespace, name, content string) unstructured.Unstructured {
	return storageObject("VolumeSnapshot", namespace, name, map[string]interface{}{
		"spec":   map[string]interface{}{"volumeSnapshotClassName": "ceph-snap"},
		"status": map[string]interface{}{"boundVolumeSnapshotContentName": content},
	})
}

func newStorageScanDiscoverer(rm *fakeObserver) *EventBasedCephDiscoverer {
	return NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 8})
}

// scanStorage runs one full scan and reports whether it emitted its trailer.
func scanStorage(t *testing.T, d *EventBasedCephDiscoverer) bool {
	t.Helper()
	complete := false
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		complete = complete || cs.Metadata.IsFinalBatch
		return nil
	})
	return complete
}

// storageNamespaces is the namespaces of the published Ceph-backed claims,
// sorted: the on-demand scopes' storage namespaces.
func storageNamespaces(d *EventBasedCephDiscoverer) []string {
	return slices.Sorted(maps.Keys(d.TrackedScope().Claims))
}

// allowlistEntries flattens the published allowlist to sorted "ns/Kind/name".
func allowlistEntries(d *EventBasedCephDiscoverer) []string {
	var out []string
	for ns, names := range d.getStorageNamespaces() {
		for name := range names {
			out = append(out, ns+"/"+name)
		}
	}
	slices.Sort(out)
	return out
}

// A source that does not feed the allowlist (here the operator ConfigMap, or
// a group-snapshot kind the agent may not list) makes every scan partial. The
// allowlist and the on-demand log scope it feeds must still be published and
// refreshed: a deleted claim leaves them at the next scan that listed claims.
func TestStorageAllowlistSurvivesUnrelatedSourceFailure(t *testing.T) {
	for name, failure := range map[string]map[string]error{
		"operator ConfigMap unavailable": {"ConfigMap": errors.New("apiserver timeout")},
		"VolumeGroupSnapshot forbidden": {"VolumeGroupSnapshot": apierrors.NewForbidden(
			schema.GroupResource{Group: groupSnapshotAPIGroup, Resource: "volumegroupsnapshots"}, "", errors.New("RBAC"))},
	} {
		t.Run(name, func(t *testing.T) {
			rm := &fakeObserver{listErr: failure, items: map[string][]unstructured.Unstructured{
				"StorageClass":          {cephStorageClass("ceph-rbd")},
				"PersistentVolumeClaim": {cephClaim("app", "a", "pv-a"), cephClaim("old-app", "gone-soon", "pv-g")},
			}}
			d := newStorageScanDiscoverer(rm)
			require.False(t, scanStorage(t, d), "the fixture's unrelated failure makes the scan partial")
			require.Equal(t, []string{"app/PersistentVolumeClaim/a", "old-app/PersistentVolumeClaim/gone-soon"}, allowlistEntries(d))
			require.ElementsMatch(t, []string{"app", "old-app"}, storageNamespaces(d))

			rm.items["PersistentVolumeClaim"] = []unstructured.Unstructured{cephClaim("app", "b", "pv-b")}
			require.False(t, scanStorage(t, d))
			require.Equal(t, []string{"app/PersistentVolumeClaim/b"}, allowlistEntries(d), "the claims listing completed, so its entries are this scan's")
			require.Equal(t, []string{"app"}, storageNamespaces(d), "a namespace whose Ceph claims were deleted leaves the log scope")
		})
	}
}

// failingPagesRM fails every listing of kind after its first page, as an
// apiserver does when a continued page times out.
type failingPagesRM struct {
	*fakeObserver
	kind string
}

func (f *failingPagesRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == f.kind && opts.Continue != "" {
		return nil, errors.New("apiserver timeout on a continued page")
	}
	return f.fakeObserver.ListResources(ctx, gvk, opts)
}

// Spec: agent-data-scope criterion 7; scan-cycle-stale-cleanup criterion 25.
// The allowlist is what the last scan confirmed (OD-P1). A kind whose listing
// fails narrows to what the scan read before the failure, and keeps none of
// its previous entries even though those objects may still exist: their
// events stop leaving the cluster, and a namespace left without a confirmed
// claim leaves the on-demand log scope. A class kind whose listing fails
// confirms nothing classified through it, while its published classes stay
// for the watch path. The kinds that did list are this scan's.
func TestPartialScanNarrowsStorageAllowlist(t *testing.T) {
	claims := make([]unstructured.Unstructured, 0, fullScanPageLimit+1)
	for i := 0; i <= fullScanPageLimit; i++ {
		claims = append(claims, cephClaim("app", fmt.Sprintf("c-%03d", i), ""))
	}
	claims = append(claims, cephClaim("other-app", "last", ""))
	rm := &fakeObserver{listErr: map[string]error{}, items: map[string][]unstructured.Unstructured{
		"CephCluster":           {storageObject("CephCluster", "rook-ceph", "ceph", nil)},
		"StorageClass":          {cephStorageClass("ceph-rbd")},
		"VolumeSnapshotClass":   {cephSnapshotClass("ceph-snap")},
		"PersistentVolumeClaim": claims,
		"VolumeSnapshot":        {cephSnapshot("app", "s1", "c1")},
	}}
	d := newStorageScanDiscoverer(rm)
	require.True(t, scanStorage(t, d))
	require.Len(t, allowlistEntries(d), len(claims)+2)
	require.ElementsMatch(t, []string{"app", "other-app"}, storageNamespaces(d))

	// The claims listing fails on its second page: only the first page's
	// claims stay; "c-500" and "other-app/last" are gone although they still
	// exist, and so is other-app from the log scope.
	pages := &failingPagesRM{fakeObserver: rm, kind: "PersistentVolumeClaim"}
	d.resourceManager = pages
	require.False(t, scanStorage(t, d))
	entries := allowlistEntries(d)
	require.Len(t, entries, fullScanPageLimit+2, "the first page's claims, the snapshot and its content")
	require.Contains(t, entries, "app/PersistentVolumeClaim/c-000")
	require.NotContains(t, entries, fmt.Sprintf("app/PersistentVolumeClaim/c-%03d", fullScanPageLimit))
	require.NotContains(t, entries, "other-app/PersistentVolumeClaim/last")
	require.Equal(t, []string{"app"}, storageNamespaces(d))

	// Its events no longer ship; a claim this scan confirmed still does.
	rm.set("Event", storageEvents(map[string][]string{
		"other-app": {"PersistentVolumeClaim:last"},
		"app":       {"PersistentVolumeClaim:c-000"},
	})...)
	drain(d)
	d.scanEvents(context.Background())
	got := involved(drain(d))
	require.True(t, got["app/PersistentVolumeClaim/c-000"])
	require.False(t, got["other-app/PersistentVolumeClaim/last"], "an unconfirmed claim's events must not ship")

	// The claims listing fails outright: no claim is confirmed; the snapshots,
	// which did list, are this scan's.
	d.resourceManager = rm
	rm.listErr["PersistentVolumeClaim"] = errors.New("apiserver timeout")
	rm.set("VolumeSnapshot", cephSnapshot("app", "s2", "c2"))
	require.False(t, scanStorage(t, d))
	require.Equal(t, []string{"app/VolumeSnapshot/s2", "default/VolumeSnapshotContent/c2"}, allowlistEntries(d))
	require.Empty(t, storageNamespaces(d))

	// Both class listings fail: nothing classified through them is confirmed,
	// and the published classes stay as the last listing of each left them.
	delete(rm.listErr, "PersistentVolumeClaim")
	rm.listErr["StorageClass"] = errors.New("apiserver timeout")
	rm.listErr["VolumeSnapshotClass"] = errors.New("apiserver timeout")
	require.False(t, scanStorage(t, d))
	require.Empty(t, allowlistEntries(d))
	require.Equal(t, map[string]bool{"StorageClass/ceph-rbd": true, "BucketStorageClass/ceph-rbd": false, "VolumeSnapshotClass/ceph-snap": true}, d.getStorageClasses())

	// Everything lists again: everything is this scan's.
	clear(rm.listErr)
	rm.set("PersistentVolumeClaim", cephClaim("app", "b", ""))
	require.True(t, scanStorage(t, d))
	require.Equal(t, []string{"app/PersistentVolumeClaim/b", "app/VolumeSnapshot/s2", "default/VolumeSnapshotContent/c2"}, allowlistEntries(d))
}

// OD-B28: no PersistentVolume event leaves the cluster. A Ceph claim's own
// events still ship; its bound volume is not allowlisted, and a PV event is
// dropped even if a stale allowlist named it.
func TestPersistentVolumeEventsDoNotShip(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"CephCluster":           {storageObject("CephCluster", "rook-ceph", "ceph", nil)},
		"StorageClass":          {cephStorageClass("ceph-rbd")},
		"PersistentVolumeClaim": {cephClaim("app", "data", "pvc-123")},
		"Event": storageEvents(map[string][]string{
			"rook-ceph": {"Pod:mon-a"},
			"app":       {"PersistentVolumeClaim:data"},
			"default":   {"PersistentVolume:pvc-123"},
		}),
	}}
	d := newStorageScanDiscoverer(rm)
	require.True(t, scanStorage(t, d))
	require.Equal(t, []string{"app/PersistentVolumeClaim/data"}, allowlistEntries(d), "a claim's bound volume is not allowlisted")
	drain(d)

	d.scanEvents(context.Background())
	got := involved(drain(d))
	require.True(t, got["app/PersistentVolumeClaim/data"], "the Ceph claim's own events still ship")
	require.False(t, got["default/PersistentVolume/pvc-123"], "a PersistentVolume event must not ship")

	pvEvent := map[string]interface{}{"involvedObject": map[string]interface{}{"kind": "PersistentVolume", "name": "pvc-123"}}
	require.False(t, isStorageEvent(pvEvent, allow("PersistentVolume/pvc-123")), "PersistentVolume is not a storage event kind")
}

// Spec: scan-cycle-stale-cleanup criterion 25. The scan builds the allowlist
// in one pass over scannedKinds, which works only while each storage object
// kind is listed after its class kind: reordered, the scan would see every
// object before its class and allowlist nothing. Every allowlist source, its
// class kind and its bound content kind are scanned, the class first; walked
// in scannedKinds order, an object of a Ceph class is allowlisted; and every
// kind the collector allowlists is an allowlist source, so the per-kind
// publication carries it.
func TestEveryCollectedStorageKindIsScanned(t *testing.T) {
	position := map[string]int{}
	for i, k := range scannedKinds {
		position[k.Kind] = i
	}
	ceph := "rook-ceph.rbd.csi.ceph.com"
	class := map[string]interface{}{"metadata": map[string]interface{}{"name": "ceph"}, "provisioner": ceph, "driver": ceph}
	object := map[string]interface{}{
		"metadata": map[string]interface{}{"name": "data", "namespace": "app"},
		"spec": map[string]interface{}{
			"storageClassName": "ceph", "volumeSnapshotClassName": "ceph", "volumeGroupSnapshotClassName": "ceph",
		},
	}
	sources := map[string]bool{}
	for _, src := range storageAllowlistSources {
		sources[src.kind] = true
		t.Run(src.kind, func(t *testing.T) {
			objectAt, objectScanned := position[src.kind]
			require.True(t, objectScanned, "%s is not scanned", src.kind)
			// A source with no class kind (the Rook user, topic and notification
			// kinds of object-storage criterion 136) is allowlisted by its group.
			if src.classKind != "" {
				classAt, classScanned := position[scannedClassKind(src.classKind)]
				require.True(t, classScanned, "class kind %s is not scanned", src.classKind)
				require.Less(t, classAt, objectAt, "%s must be listed before %s", src.classKind, src.kind)
			}
			if src.content != "" {
				_, contentScanned := position[src.content]
				require.True(t, contentScanned, "bound content kind %s is not scanned", src.content)
			}
			classes, noted := map[string]bool{}, map[string]bool{}
			note := func(namespace, name, _ string) { noted[namespace+"/"+name] = true }
			for _, k := range scannedKinds {
				switch k.Kind {
				case scannedClassKind(src.classKind):
					class := maps.Clone(class)
					if src.classKind == bucketClassKind {
						class["provisioner"] = "ceph.rook.io/bucket"
					}
					collectCephStorageObject(k.Kind, class, classes, note)
				case src.kind:
					collectCephStorageObject(k.Kind, object, classes, note)
				}
			}
			require.True(t, noted["app/"+src.kind+"/data"], "an object of a Ceph %s is not allowlisted: %v", src.classKind, noted)
		})
	}
	everyClass := map[string]bool{}
	for _, k := range scannedKinds {
		everyClass[k.Kind+"/ceph"] = true
	}
	for _, k := range scannedKinds {
		noted := false
		collectCephStorageObject(k.Kind, object, everyClass, func(string, string, string) { noted = true })
		require.False(t, noted && !sources[k.Kind], "the collector allowlists %s, which no allowlist source publishes", k.Kind)
	}
}

// oversizedClusterRM serves a CephCluster larger than one full-scan batch, so
// the scan's first data batch is emitted while the CephCluster listing is
// consumed, before any storage kind is listed.
type oversizedClusterRM struct{ *fakeObserver }

func (o *oversizedClusterRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list, err := o.fakeObserver.ListResources(ctx, gvk, opts)
	if err == nil && gvk.Kind == "CephCluster" {
		list = list.DeepCopy()
		list.Items[0].Object["spec"] = map[string]interface{}{"blob": strings.Repeat("x", maxFullScanBatchBytes)}
	}
	return list, err
}

// stalledClaimsRM is a claims listing that outlasts the scan's read budget,
// and listings that fail once their context ended, like the apiserver
// client's.
type stalledClaimsRM struct{ *fakeObserver }

func (s *stalledClaimsRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "PersistentVolumeClaim" {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.fakeObserver.ListResources(ctx, gvk, opts)
}

// Spec: agent-data-scope criterion 7; scan-cycle-stale-cleanup criterion 25.
// A scan cut short (a batch could not be sent, its read budget ended or the
// discoverer stopped: scan-cycle criterion 17) fails no listing on its own: a
// kind whose listing the cut skipped or stopped keeps the entries published
// for it and for the contents bound to its objects, while a kind that listed
// to its end before the cut is this scan's. A report stream that reconnects
// mid-scan therefore never stops a claim's events, its pods' log reads or the
// read scope of its namespace until the next complete scan.
func TestCutScanKeepsTheAllowlistOfTheKindsItDidNotList(t *testing.T) {
	rm := &fakeObserver{listErr: map[string]error{}, items: map[string][]unstructured.Unstructured{
		"CephCluster":           {storageObject("CephCluster", "rook-ceph", "ceph", nil)},
		"StorageClass":          {cephStorageClass("ceph-rbd")},
		"VolumeSnapshotClass":   {cephSnapshotClass("ceph-snap")},
		"PersistentVolumeClaim": {cephClaim("app", "data", "pv-data")},
		"VolumeSnapshot":        {cephSnapshot("app", "s1", "c1")},
	}}
	// A budget shorter than a page's own 30 s, so the budget ends first.
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 8, FullScanTimeout: 10 * time.Second})
	require.True(t, scanStorage(t, d))
	confirmed := []string{"app/PersistentVolumeClaim/data", "app/VolumeSnapshot/s1", "default/VolumeSnapshotContent/c1"}
	require.Equal(t, confirmed, allowlistEntries(d))

	// The first batch cannot be sent: the CephCluster listing is stopped and
	// every later source skipped. Nothing was listed, nothing narrows.
	d.resourceManager = &oversizedClusterRM{fakeObserver: rm}
	gone := errors.New("report stream gone")
	_, err := d.runFullScan(context.Background(), func(cs *core.ChangeSet) error {
		if cs.Metadata.ScanType == "full" {
			return gone
		}
		return nil
	})
	require.ErrorIs(t, err, gone)
	require.Equal(t, confirmed, allowlistEntries(d))
	require.Equal(t, []string{"app"}, storageNamespaces(d))

	// The read budget ends in the claims listing: the snapshots listed to
	// their end before it and are this scan's (s1 deleted, s2 new); the
	// claims keep their published entry.
	rm.set("VolumeSnapshot", cephSnapshot("app", "s2", "c2"))
	synctest.Test(t, func(t *testing.T) {
		d.resourceManager = &stalledClaimsRM{fakeObserver: rm}
		ctx, cancel := context.WithTimeout(t.Context(), d.scanBudget())
		defer cancel()
		require.True(t, scanOnce(t, ctx, d, func(*core.ChangeSet) error { return nil }), "a cut scan is partial")
	})
	require.Equal(t, []string{"app/PersistentVolumeClaim/data", "app/VolumeSnapshot/s2", "default/VolumeSnapshotContent/c2"}, allowlistEntries(d))

	// A claims listing that fails on its own still narrows (criterion 7).
	d.resourceManager = rm
	rm.listErr["PersistentVolumeClaim"] = errors.New("apiserver timeout")
	require.False(t, scanStorage(t, d))
	require.Equal(t, []string{"app/VolumeSnapshot/s2", "default/VolumeSnapshotContent/c2"}, allowlistEntries(d))
	require.Empty(t, storageNamespaces(d))
}
