package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// eventScopeRM records the namespaces it was asked to list Events in, and returns
// one Event per requested namespace so the emitted ChangeSet is observable.
type eventScopeRM struct {
	fakeObserver
	mu      sync.Mutex
	eventNS []string // namespaces ListResources was called with for Event
}

func (r *eventScopeRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind != "Event" {
		return &unstructured.UnstructuredList{}, nil
	}
	r.mu.Lock()
	r.eventNS = append(r.eventNS, opts.Namespace)
	r.mu.Unlock()
	item := unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Event",
		"metadata": map[string]interface{}{"name": "ev", "namespace": opts.Namespace, "resourceVersion": "1"},
	}}
	return &unstructured.UnstructuredList{Items: []unstructured.Unstructured{item}}, nil
}

func (r *eventScopeRM) listedNamespaces() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.eventNS...)
}

// TestScanEvents_SkipsWhenNoRookNamespaces verifies the event scan does NOT scrape
// events cluster-wide before a full scan has recorded a Rook namespace — that
// would ship every tenant's events to the SaaS.
func TestScanEvents_SkipsWhenNoRookNamespaces(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	rm := &eventScopeRM{}
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 4})

	d.scanEvents(context.Background())

	if got := rm.listedNamespaces(); len(got) != 0 {
		t.Fatalf("expected no event listing when no Rook namespaces are known, got calls for %v", got)
	}
	select {
	case cs := <-d.GetChanges():
		t.Fatalf("expected no ChangeSet emitted, got one with %d events", len(cs.Added))
	default:
	}
}

// TestScanEvents_ScopedToRookNamespaces verifies the event scan lists events only
// in the namespaces the last full scan recorded, not cluster-wide. With no
// Ceph-backed storage object recorded anywhere, that is the Rook namespaces
// alone — "default" earns its place only when a cluster-scoped companion of ours
// (a PV, a VolumeSnapshotContent) was recorded there.
func TestScanEvents_ScopedToRookNamespaces(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	rm := &eventScopeRM{}
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 4})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	d.scanEvents(context.Background())

	got := rm.listedNamespaces()
	if len(got) != 1 || got[0] != "rook-ceph" {
		t.Fatalf("expected events listed only in [rook-ceph], got %v", got)
	}
	select {
	case cs := <-d.GetChanges():
		if len(cs.Added) != 1 {
			t.Fatalf("expected 1 event in the ChangeSet, got %d", len(cs.Added))
		}
	case <-time.After(time.Second):
		t.Fatal("expected a ChangeSet with the scoped events, got none")
	}
}
