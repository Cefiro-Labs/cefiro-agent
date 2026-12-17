package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"log/slog"
	"testing"
)

func TestStorageEventRequiresExpectedAPIGroupAsWellAsName(t *testing.T) {
	for kind, apiVersion := range map[string]string{"PersistentVolumeClaim": "v1", "VolumeSnapshot": "snapshot.storage.k8s.io/v1", "VolumeSnapshotContent": "snapshot.storage.k8s.io/v1", "VolumeGroupSnapshot": "groupsnapshot.storage.k8s.io/v1beta1", "VolumeGroupSnapshotContent": "groupsnapshot.storage.k8s.io/v1beta1"} {
		t.Run(kind, func(t *testing.T) {
			allowed := map[string]string{kind + "/owned": ""}
			for _, version := range []string{apiVersion, "foreign.example/v1"} {
				obj := map[string]any{"involvedObject": map[string]any{"kind": kind, "name": "owned", "apiVersion": version}}
				require.Equal(t, version == apiVersion, isStorageEvent(obj, allowed))
			}
		})
	}
}

// agent-data-scope criterion 4 (identity): an Event about a name of the
// allowlist ships only when it is not about another incarnation of it. An
// Event whose involvedObject.uid is set and differs from the entry's UID does
// not ship; one without a UID, or against an entry the scan could not give one
// (a content bound to a snapshot), keeps the kind-and-name rule.
func TestStorageEventIdentityFollowsTheObjectsUID(t *testing.T) {
	for _, tc := range []struct {
		name, kind, apiVersion, eventUID, entryUID string
		ships                                      bool
	}{
		{"same uid", "PersistentVolumeClaim", "v1", "uid-1", "uid-1", true},
		{"recreated under the name", "PersistentVolumeClaim", "v1", "uid-2", "uid-1", false},
		{"event without a uid", "PersistentVolumeClaim", "v1", "", "uid-1", true},
		{"entry without a uid", "VolumeSnapshotContent", "snapshot.storage.k8s.io/v1", "uid-2", "", true},
		{"snapshot reused under the name", "VolumeSnapshot", "snapshot.storage.k8s.io/v1", "uid-2", "uid-1", false},
		{"bucket claim reused under the name", "ObjectBucketClaim", "objectbucket.io/v1alpha1", "uid-2", "uid-1", false},
		{"rook user reused under the name", "CephObjectStoreUser", "ceph.rook.io/v1", "uid-2", "uid-1", false},
		// No apiVersion: a grouped kind cannot be told from a same-kind object of a
		// foreign group, so only the entry's own UID vouches for it.
		{"no apiVersion, no uid, core claim", "PersistentVolumeClaim", "", "", "uid-1", true},
		{"no apiVersion, no uid, grouped kind", "VolumeSnapshot", "", "", "uid-1", false},
		{"no apiVersion, other uid, grouped kind", "ObjectBucketClaim", "", "uid-2", "uid-1", false},
		{"no apiVersion, entry's uid, grouped kind", "ObjectBucketClaim", "", "uid-1", "uid-1", true},
		{"no apiVersion, uid against an entry without one", "CephBucketTopic", "", "uid-1", "", false},
		{"foreign group, entry's uid", "VolumeSnapshot", "foreign.example/v1", "uid-1", "uid-1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			involved := map[string]any{"kind": tc.kind, "name": "owned"}
			if tc.apiVersion != "" {
				involved["apiVersion"] = tc.apiVersion
			}
			if tc.eventUID != "" {
				involved["uid"] = tc.eventUID
			}
			allowed := map[string]string{tc.kind + "/owned": tc.entryUID}
			require.Equal(t, tc.ships, isStorageEvent(map[string]any{"involvedObject": involved}, allowed))
		})
	}
}

// A Ceph-backed claim `db` is on the allowlist; it is deleted and recreated as
// `db` on a foreign class before the next scan publishes. The new claim's
// Events (the provisioner's messages name nodes and host paths) must not ship
// from the stale allowlist, the retained Events of the old claim and a
// reference-less Event still do, and the allowlist the scan builds carries the
// UID the object listed with.
func TestRecreatedClaimEventsDoNotShipFromAStaleAllowlist(t *testing.T) {
	classes := map[string]bool{}
	entries := map[string]string{}
	note := func(_, name, uid string) { entries[name] = uid }
	collectCephStorageObject("StorageClass", map[string]any{"metadata": map[string]any{"name": "ceph-rbd"}, "provisioner": "rbd.csi.ceph.com"}, classes, note)
	collectCephStorageObject("PersistentVolumeClaim", map[string]any{
		"metadata": map[string]any{"name": "db", "namespace": "app", "uid": "uid-old"},
		"spec":     map[string]any{"storageClassName": "ceph-rbd"},
	}, classes, note)
	require.Equal(t, map[string]string{"PersistentVolumeClaim/db": "uid-old"}, entries)

	event := func(name, uid string) unstructured.Unstructured {
		involved := map[string]any{"kind": "PersistentVolumeClaim", "name": "db", "apiVersion": "v1"}
		if uid != "" {
			involved["uid"] = uid
		}
		return unstructured.Unstructured{Object: map[string]any{
			"metadata":       map[string]any{"name": name, "namespace": "app"},
			"involvedObject": involved,
		}}
	}
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": {event("old-incarnation", "uid-old"), event("new-incarnation", "uid-new"), event("no-uid", "")}}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 8})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(map[string]map[string]string{"app": entries})

	d.scanEvents(context.Background())

	shipped := map[string]bool{}
	for _, cs := range drain(d) {
		for _, c := range cs.Added {
			shipped[c.Identifier.Name] = true
		}
	}
	require.Equal(t, map[string]bool{"old-incarnation": true, "no-uid": true}, shipped)
}

// A kind the scan's cut skipped keeps its published entries with their UIDs,
// or the claim recreated before the next complete scan would lose the check.
func TestCutScanKeepsTheUIDOfTheEntriesItKeeps(t *testing.T) {
	prev := map[string]map[string]string{"app": {"PersistentVolumeClaim/db": "uid-1", "VolumeSnapshot/s": "uid-2"}}
	kept := keepCutStorageObjects(map[string]map[string]string{}, prev, map[string]bool{"PersistentVolumeClaim": true})
	require.Equal(t, map[string]map[string]string{"app": {"PersistentVolumeClaim/db": "uid-1"}}, kept)
}

// A claim recreated under the same name and read before the cut keeps the new UID.
func TestCutScanDoesNotRestoreTheUIDOfARecreatedClaim(t *testing.T) {
	prev := map[string]map[string]string{"app": {"PersistentVolumeClaim/db": "uid-old", "PersistentVolumeClaim/gone": "uid-3"}}
	read := map[string]map[string]string{"app": {"PersistentVolumeClaim/db": "uid-new"}}
	kept := keepCutStorageObjects(read, prev, map[string]bool{"PersistentVolumeClaim": true})
	require.Equal(t, map[string]map[string]string{"app": {"PersistentVolumeClaim/db": "uid-new", "PersistentVolumeClaim/gone": "uid-3"}}, kept)
}

type contractPagedResources struct {
	fakeObserver
	pages   []*unstructured.UnstructuredList
	options []kube.ListOptions
}

func (r *contractPagedResources) ListResources(_ context.Context, _ schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.options = append(r.options, opts)
	return r.pages[len(r.options)-1], nil
}
func TestResourcePageWalkRequiresAdvancingTokensAndCompletePages(t *testing.T) {
	for _, scenario := range []string{"complete", "nil page", "repeated token"} {
		t.Run(scenario, func(t *testing.T) {
			first := &unstructured.UnstructuredList{}
			first.SetContinue("next")
			second := &unstructured.UnstructuredList{}
			if scenario == "nil page" {
				second = nil
			}
			if scenario == "repeated token" {
				second.SetContinue("next")
			}
			rm := &contractPagedResources{pages: []*unstructured.UnstructuredList{first, second}}
			d := &EventBasedCephDiscoverer{resourceManager: rm}
			seen := 0
			err := d.forEachResourcePage(context.Background(), nil, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, kube.ListOptions{}, func(*unstructured.UnstructuredList) error { seen++; return nil })
			if scenario == "complete" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Len(t, rm.options, 2)
			require.Equal(t, "next", rm.options[1].Continue)
			require.True(t, rm.options[1].SinglePage)
			require.EqualValues(t, fullScanPageLimit, rm.options[1].Limit)
			if scenario == "nil page" {
				require.Equal(t, 1, seen)
			} else {
				require.Equal(t, 2, seen)
			}
		})
	}
}

// Scan-cycle criterion 33: a continue token that comes back after other
// pages (a→b→a) fails the walk, so the scan is partial. The walk compared
// each token with the previous one only, so a cycling cursor re-listed and
// re-emitted its pages until the scan deadline, or, as here, until the cycle
// happened to end, and the scan published a trailer over duplicated pages.
func TestResourcePageWalkRefusesACyclingCursor(t *testing.T) {
	page := func(name, next string) *unstructured.UnstructuredList {
		list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name}}}}}
		list.SetContinue(next)
		return list
	}
	rm := &contractPagedResources{pages: []*unstructured.UnstructuredList{page("p1", "a"), page("p2", "b"), page("p3", "a"), page("p4", "")}}
	d := &EventBasedCephDiscoverer{resourceManager: rm}
	var seen []string
	err := d.forEachResourcePage(context.Background(), nil, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, kube.ListOptions{}, func(list *unstructured.UnstructuredList) error {
		for _, item := range list.Items {
			seen = append(seen, item.GetName())
		}
		return nil
	})
	require.ErrorContains(t, err, "continue token")
	require.Len(t, rm.options, 3, "the cursor that came back is not followed")
	require.Equal(t, []string{"", "a", "b"}, []string{rm.options[0].Continue, rm.options[1].Continue, rm.options[2].Continue})
	require.Equal(t, []string{"p1", "p2", "p3"}, seen)
}
