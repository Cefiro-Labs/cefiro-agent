package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

func deployment(name, ns string, labels map[string]interface{}) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": ns}
	if labels != nil {
		meta["labels"] = labels
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta,
	}}
}

// expectDeleted asserts the next emitted ChangeSet carries exactly one
// deletion with the given identity, in the shape watch-events criterion 1
// gives every watch deletion: ScanType "event", TotalChanges = its deletions.
func expectDeleted(t *testing.T, d *EventBasedCephDiscoverer, kind, name, ns string) {
	t.Helper()
	select {
	case cs := <-d.GetChanges():
		if len(cs.Deleted) != 1 {
			t.Fatalf("expected 1 deleted resource, got %d", len(cs.Deleted))
		}
		if cs.Metadata.ScanType != "event" || cs.Metadata.TotalChanges != len(cs.Deleted) {
			t.Fatalf("a watch deletion is ScanType \"event\" with TotalChanges = its deletions, got %q with %d", cs.Metadata.ScanType, cs.Metadata.TotalChanges)
		}
		id := cs.Deleted[0].Identifier
		if id.Kind != kind || id.Name != name || id.Namespace != ns {
			t.Fatalf("expected DELETED %s %s/%s, got %s %s/%s", kind, ns, name, id.Kind, id.Namespace, id.Name)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timeout waiting for DELETED %s %s/%s", kind, ns, name)
	}
}

// expectDeletedIDs asserts the next emitted ChangeSet carries exactly these
// deletions, as "Kind ns/name", in any order.
func expectDeletedIDs(t *testing.T, d *EventBasedCephDiscoverer, want ...string) {
	t.Helper()
	select {
	case cs := <-d.GetChanges():
		got := make([]string, 0, len(cs.Deleted))
		for _, ch := range cs.Deleted {
			got = append(got, ch.Identifier.Kind+" "+ch.Identifier.Namespace+"/"+ch.Identifier.Name)
		}
		assert.ElementsMatch(t, want, got)
		assert.Equal(t, "event", cs.Metadata.ScanType)
		assert.Equal(t, len(cs.Deleted), cs.Metadata.TotalChanges)
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timeout waiting for deletions %v", want)
	}
}

func newDeletionTestDiscoverer(t *testing.T) *EventBasedCephDiscoverer {
	logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
	return NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{})
}

func TestDeploymentDeletionEmitsVirtualKind(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}

	t.Run("rook operator labels → RookOperator", func(t *testing.T) {
		for _, labels := range []map[string]interface{}{
			{"operator": "rook"},
			{"app": "rook-ceph-operator"},
			{"app.kubernetes.io/name": "rook-ceph-operator"},
			{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"},
		} {
			d := newDeletionTestDiscoverer(t)
			d.handleResourceDeletion(context.Background(), gvk, deployment("rook-ceph-operator", "rook-ceph", labels))
			expectDeletedIDs(t, d, "RookOperator rook-ceph/rook-ceph-operator", "Deployment rook-ceph/rook-ceph-operator")
		}
	})

	t.Run("ceph-csi controller-manager name → CSIOperator, even with rook labels", func(t *testing.T) {
		d := newDeletionTestDiscoverer(t)
		d.handleResourceDeletion(context.Background(), gvk, deployment("ceph-csi-controller-manager", "rook-ceph",
			map[string]interface{}{"operator": "rook"}))
		expectDeletedIDs(t, d, "CSIOperator rook-ceph/ceph-csi-controller-manager", "Deployment rook-ceph/ceph-csi-controller-manager")
	})

	t.Run("plain Ceph workload Deployment emits its own deletion (plus reconciling scan)", func(t *testing.T) {
		d := newDeletionTestDiscoverer(t)
		d.handleResourceDeletion(context.Background(), gvk, deployment("rook-ceph-mgr-a", "rook-ceph", nil))
		expectDeleted(t, d, "Deployment", "rook-ceph-mgr-a", "rook-ceph")
		select {
		case <-d.fullScanTrigger:
		default:
			t.Fatal("expected a full scan to be triggered")
		}
	})
}

// The full scan ships an operator Deployment twice: re-tagged as its virtual
// kind and as a plain Deployment workload row (scanWorkloads). Its deletion
// must remove both, in one ChangeSet, or the workload row lingers until the
// stale sweep.
func TestOperatorDeploymentDeletionAlsoDeletesWorkloadRow(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	d := newDeletionTestDiscoverer(t)
	d.handleResourceDeletion(context.Background(), gvk, deployment("rook-ceph-operator", "rook-ceph", map[string]interface{}{"app": "rook-ceph-operator"}))
	expectDeletedIDs(t, d, "RookOperator rook-ceph/rook-ceph-operator", "Deployment rook-ceph/rook-ceph-operator")
	select {
	case <-d.fullScanTrigger:
	default:
		t.Fatal("an operator deletion still queues the reconciling scan")
	}
}

// A Pod deletion skips the full scan only when it reached the change buffer.
// A dropped one (buffer full past the send timeout) would leave the row until
// the next periodic scan, so it queues a scan instead.
func TestDroppedPodDeletionTriggersFullScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: 10 * time.Millisecond})
	d.changeChannel <- &core.ChangeSet{} // the buffer is full
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]interface{}{"name": "rook-ceph-osd-0-abc", "namespace": "rook-ceph"},
	}}
	d.handleResourceDeletion(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, pod)
	select {
	case <-d.fullScanTrigger:
	default:
		t.Fatal("a dropped Pod deletion must queue a full scan")
	}
}

// Pod deletions are routine churn (rollouts, jobs): they must emit their own
// deletion row but never trigger a full scan — that would put scans back on
// the continuous treadmill the event min-gap exists to prevent.
func TestPodDeletionEmitsWithoutFullScan(t *testing.T) {
	d := newDeletionTestDiscoverer(t)
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]interface{}{"name": "rook-ceph-osd-0-abc", "namespace": "rook-ceph"},
	}}
	d.handleResourceDeletion(context.Background(), schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}, pod)
	expectDeleted(t, d, "Pod", "rook-ceph-osd-0-abc", "rook-ceph")
	select {
	case <-d.fullScanTrigger:
		t.Fatal("Pod deletion must not trigger a full scan")
	default:
	}
}

func TestCSICRDeletionUsesStoredKind(t *testing.T) {
	cases := []struct{ gvkKind, wantKind string }{
		{"Driver", "CSIDriver"},
		{"OperatorConfig", "CSIOperatorConfig"},
		{"CephConnection", "CephConnection"},
		{"ClientProfile", "ClientProfile"},
	}
	for _, tc := range cases {
		d := newDeletionTestDiscoverer(t)
		gvk := schema.GroupVersionKind{Group: "csi.ceph.io", Version: "v1", Kind: tc.gvkKind}
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "csi.ceph.io/v1", "kind": tc.gvkKind,
			"metadata": map[string]interface{}{"name": "obj1", "namespace": "rook-ceph"},
		}}
		d.handleResourceDeletion(context.Background(), gvk, obj)
		expectDeleted(t, d, tc.wantKind, "obj1", "rook-ceph")
	}
}

func TestCSICREventTriggersFullScanOnly(t *testing.T) {
	d := newDeletionTestDiscoverer(t)
	gvk := schema.GroupVersionKind{Group: "csi.ceph.io", Version: "v1", Kind: "Driver"}
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "csi.ceph.io/v1", "kind": "Driver",
		"metadata": map[string]interface{}{"name": "rbd.csi.ceph.com", "namespace": "rook-ceph"},
	}}
	d.processResourceEvent(context.Background(), gvk, obj, watch.Modified)
	select {
	case cs := <-d.GetChanges():
		t.Fatalf("csi.ceph.io events must not emit incremental changes (enrichment lives in the full scan), got %+v", cs)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case <-d.fullScanTrigger:
	default:
		t.Fatal("expected a full scan to be triggered")
	}
}

// Watches resume from their last resourceVersion, so a reconnect no longer
// re-lists: a change dropped at the buffer must queue a scan itself.
func TestDroppedChangeEventTriggersFullScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: 10 * time.Millisecond})
	d.changeChannel <- &core.ChangeSet{} // the buffer is full
	pvc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]interface{}{"name": "data", "namespace": "tenant", "resourceVersion": "42"},
		"spec":     map[string]interface{}{"storageClassName": universeClass},
	}}
	publishUniverseClasses(d)
	d.processResourceEvent(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, pvc, watch.Modified)
	select {
	case <-d.fullScanTrigger:
	default:
		t.Fatal("a dropped change event must queue a full scan")
	}
}
