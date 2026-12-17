package eventbased

import (
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// NotifyResourcePatched must carry the patched object's full data. Emitting an
// empty-data Updated change is destructive: the API upsert merges the incoming
// document over the stored row, so an empty body wipes the resource's spec/
// metadata down to the preserved _cefiro/status subtrees.
func TestNotifyResourcePatched_CarriesData(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{EventSendTimeout: 200 * time.Millisecond})

	markRunning(d) // NotifyResourcePatched is a no-op unless the discoverer is running

	gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPool"}
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1",
		"kind":       "CephBlockPool",
		"metadata":   map[string]interface{}{"name": "pool-a", "namespace": "rook-ceph", "resourceVersion": "7"},
		"spec":       map[string]interface{}{"replicated": map[string]interface{}{"size": int64(3)}},
	}}

	if !d.NotifyResourcePatched(gvk, obj) {
		t.Fatal("expected NotifyResourcePatched to queue the change")
	}

	select {
	case cs := <-d.GetChanges():
		if cs.Metadata.ScanType != "command" || cs.Metadata.TotalChanges != 1 {
			t.Fatalf("an echo is one command change, got ScanType %q with %d changes", cs.Metadata.ScanType, cs.Metadata.TotalChanges)
		}
		if len(cs.Updated) != 1 {
			t.Fatalf("expected 1 updated change, got %d", len(cs.Updated))
		}
		ch := cs.Updated[0]
		data, ok := ch.Data.(map[string]interface{})
		if !ok || data == nil {
			t.Fatalf("Data must be a populated map, not empty (empty body would wipe the resource server-side); got %T", ch.Data)
		}
		if _, ok := data["spec"]; !ok {
			t.Fatalf("patched spec must be carried through, got keys %v", keysOf(data))
		}
		if ch.ResourceVersion != "7" {
			t.Fatalf("resourceVersion must be carried, got %q", ch.ResourceVersion)
		}
		if _, ok := data["_cefiro"]; !ok {
			t.Fatal("_cefiro enrichment must be attached for every echoed kind")
		}
		// Byte-identical to the document a watch event of the object ships.
		if !reflect.DeepEqual(data, d.enrichData(obj.Object, nil)) {
			t.Fatalf("the echo's document differs from the watch path's:\n%v\n%v", data, d.enrichData(obj.Object, nil))
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for the command changeset")
	}
}

func keysOf(m map[string]interface{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// Removing the last finalizer of an object already marked for deletion
// deletes it within that request, and Kubernetes still answers 200 with the
// final body: a deletionTimestamp, no grace period left and no finalizers (the
// VolumeSnapshotContent force path). That object no longer exists. Echoed,
// the API would upsert it as a command change, which is not
// resourceVersion-guarded and clears the watch deletion's tombstone, so a
// ghost Terminating row would come back. It is not echoed; a full scan is
// queued instead. A terminating object that keeps a finalizer still exists
// and is echoed as before, and so is a Pod still in its deletion grace
// period: the apiserver deletes during an update only an object whose grace
// period is absent or 0.
func TestPatchEchoSkipsObjectDeletedByThePatch(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotContent"}
	content := func(grace interface{}, finalizers ...interface{}) *unstructured.Unstructured {
		meta := map[string]interface{}{"name": "snapcontent-1", "uid": "uid-1", "resourceVersion": "210", "deletionTimestamp": "2026-10-06T10:00:00Z"}
		if grace != nil {
			meta["deletionGracePeriodSeconds"] = grace
		}
		if len(finalizers) > 0 {
			meta["finalizers"] = finalizers
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshotContent", "metadata": meta,
		}}
	}
	d := newCatalogDiscoverer()
	markRunning(d)
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	for _, grace := range []interface{}{int64(0), nil} {
		require.True(t, d.NotifyResourcePatched(gvk, content(grace)), "the change is handled")
		require.Empty(t, drainChanges(d), "an object the patch deleted is not echoed (grace %v)", grace)
		require.Equal(t, 1, queuedScans(d), "a full scan reconciles it instead")
	}

	echoed := func(gvk schema.GroupVersionKind, obj *unstructured.Unstructured, what string) {
		t.Helper()
		require.True(t, d.NotifyResourcePatched(gvk, obj))
		sets := drainChanges(d)
		require.Len(t, sets, 1, "%s is echoed", what)
		require.Equal(t, "command", sets[0].Metadata.ScanType)
		require.Len(t, sets[0].Updated, 1)
		require.Zero(t, queuedScans(d))
	}
	echoed(gvk, content(int64(0), "snapshot.storage.kubernetes.io/volumesnapshotcontent-bound-protection"), "a terminating object that keeps a finalizer")
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]interface{}{"name": "rook-ceph-mgr-a-0", "namespace": "rook-ceph", "uid": "uid-2", "resourceVersion": "211",
			"deletionTimestamp": "2026-10-06T10:00:30Z", "deletionGracePeriodSeconds": int64(30)},
	}}
	echoed(schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, pod, "a Pod in its deletion grace period")
}

// Only the operator's ConfigMap is echoed; any other a command patched is not reported (agent-data-scope criterion 9).
func TestNotifyResourcePatched_EchoesOnlyTheOperatorConfigMap(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: 200 * time.Millisecond})
	markRunning(d)
	configMap := func(name string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": name, "namespace": "rook-ceph", "resourceVersion": "3"},
			"data":     map[string]interface{}{"k": "v"},
		}}
	}
	require.True(t, d.NotifyResourcePatched(configMapGVK, configMap("somebody-elses-config")))
	select {
	case cs := <-d.GetChanges():
		t.Fatalf("a foreign ConfigMap must not be echoed, got %d changes", len(cs.Updated))
	case <-time.After(100 * time.Millisecond):
	}

	require.True(t, d.NotifyResourcePatched(configMapGVK, configMap(operatorConfigName)))
	select {
	case cs := <-d.GetChanges():
		require.Len(t, cs.Updated, 1)
	case <-time.After(2 * time.Second):
		t.Fatal("the operator ConfigMap must be echoed")
	}
}
