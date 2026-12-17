package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func k8sEvent(name, lastTimestamp string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Event",
		"metadata":      map[string]interface{}{"name": name, "namespace": "rook-ceph", "resourceVersion": "1"},
		"lastTimestamp": lastTimestamp,
	}}
}

func drainEventNames(t *testing.T, d *EventBasedCephDiscoverer) []string {
	t.Helper()
	select {
	case cs := <-d.GetChanges():
		names := make([]string, 0, len(cs.Added))
		for _, c := range cs.Added {
			names = append(names, c.Identifier.Name)
		}
		return names
	case <-time.After(time.Second):
		return nil
	}
}

// Retained events remain eligible across scans, including after newer arrivals.
func TestScanEvents_ReplaysRetainedEvents(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	rm := &fakeObserver{} // the Events scanEvents lists, replaced by each test step
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 4})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	rm.set("Event",
		k8sEvent("old", "2026-07-17T10:00:00Z"),
		k8sEvent("boundary", "2026-07-17T10:05:00Z"),
	)

	// Cycle 1: everything ships (seed).
	d.scanEvents(context.Background())
	if names := drainEventNames(t, d); len(names) != 2 {
		t.Fatalf("first cycle must seed all events, got %v", names)
	}

	// Cycle 2: replay the same retained list.
	d.scanEvents(context.Background())
	names := drainEventNames(t, d)
	if len(names) != 2 {
		t.Fatalf("second cycle must replay retained events until acknowledged, got %v", names)
	}

	// Cycle 3: a new event joins the retained list.
	rm.set("Event",
		k8sEvent("old", "2026-07-17T10:00:00Z"),
		k8sEvent("boundary", "2026-07-17T10:05:00Z"),
		k8sEvent("new", "2026-07-17T10:10:00Z"),
	)
	d.scanEvents(context.Background())
	names = drainEventNames(t, d)
	if len(names) != 3 {
		t.Fatalf("third cycle must prioritize the new event and replay retained events, got %v", names)
	}

	// Cycle 4: older retained events remain eligible.
	d.scanEvents(context.Background())
	names = drainEventNames(t, d)
	if len(names) != 3 {
		t.Fatalf("fourth cycle must replay retained events, got %v", names)
	}
}

// An event whose batch never reached the change channel was not delivered: it
// keeps its undelivered (zero) stamp, so the next scan sends it first instead of
// ranking it behind every event that really shipped.
func TestScanEvents_FailedFlushDoesNotStampDelivery(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	rm := &fakeObserver{} // the Events scanEvents lists, replaced by each test step
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: 10 * time.Millisecond})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	rm.set("Event", k8sEvent("lost", "2026-07-17T10:00:00Z"))
	key := eventDeliveryKey(k8sEvent("lost", "2026-07-17T10:00:00Z"))

	d.changeChannel <- EventChangeSet(nil) // the channel is full: the flush times out
	d.scanEvents(context.Background())
	if stamp := d.eventDelivery["rook-ceph"][key]; !stamp.IsZero() {
		t.Fatalf("an event whose send failed was stamped delivered at %v", stamp)
	}

	<-d.GetChanges()
	d.scanEvents(context.Background())
	if names := drainEventNames(t, d); len(names) != 1 || names[0] != "lost" {
		t.Fatalf("the undelivered event must ship on the next scan, got %v", names)
	}
	if d.eventDelivery["rook-ceph"][key].IsZero() {
		t.Fatal("a delivered event must be stamped")
	}
}

// Delivery history must not grow forever. Ephemeral namespaces (per-PR/CI) would
// otherwise leave one entry each behind for the process lifetime.
func TestScanEvents_PrunesDeliveryHistoryForNamespacesOutOfScope(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{ChangeBufferSize: 4})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.eventDelivery = map[string]map[string]time.Time{"gone-ns": {"old": time.Now()}}

	d.scanEvents(context.Background())

	if _, ok := d.eventDelivery["gone-ns"]; ok {
		t.Fatal("a namespace that left the scope must not keep its delivery history")
	}
}
