package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"context"
	"io"
	"log/slog"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// A newly created PVC/VolumeSnapshot is absent from the last scan's storage
// allowlist, so its ProvisioningFailed events would not ship until the next
// periodic scan (up to 5 minutes) — the exact window a user spends looking at a
// Pending PVC. ADDED triggers a scan; MODIFIED must not (that is where the churn
// is), and the resource row is emitted either way.
func TestProcessResourceEvent_NewStorageObjectTriggersScan(t *testing.T) {
	pvc := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "data", "namespace": "app", "resourceVersion": "1"},
		"spec":     map[string]interface{}{"storageClassName": universeClass},
	}}

	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	publishUniverseClasses(d)

	d.processResourceEvent(context.Background(), pvc, obj, watch.Modified)
	select {
	case <-d.fullScanTrigger:
		t.Fatal("a PVC Modified event must not trigger a full scan (status churn)")
	default:
	}

	d.processResourceEvent(context.Background(), pvc, obj, watch.Added)
	select {
	case <-d.fullScanTrigger:
	default:
		t.Fatal("a new PVC must trigger a full scan so the event-scan allowlist picks it up")
	}

	if n := len(d.GetChanges()); n != 2 {
		t.Fatalf("both events must still emit their resource row, got %d change sets", n)
	}
}
