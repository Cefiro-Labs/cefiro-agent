package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"sort"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// goldenEvents is a 20,000-Event cluster with what makes the ranking hard: a
// tenant namespace whose allowlist keeps one Event in three (two allowlisted
// claims, a foreign claim, and a Pod that shares an allowlisted claim's name),
// a Rook namespace whose Events all ship, many Events per timestamp, Events
// with no time at all.
func goldenEvents() []unstructured.Unstructured {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	involved := []struct{ kind, name string }{
		{"PersistentVolumeClaim", "data-0"},
		{"PersistentVolumeClaim", "foreign"},
		{"Pod", "data-0"},
		{"PersistentVolumeClaim", "data-1"},
		{"PersistentVolumeClaim", "data-0"},
		{"Pod", "web-1"},
	}
	var items []unstructured.Unstructured
	for i := 0; i < 20000; i++ {
		ns, inv := "app", involved[i%len(involved)]
		if i%5 == 0 {
			ns, inv = "rook-ceph", struct{ kind, name string }{"Pod", fmt.Sprintf("rook-ceph-osd-%d", i%7)}
		}
		obj := map[string]interface{}{
			"apiVersion":     "v1",
			"kind":           "Event",
			"metadata":       map[string]interface{}{"name": fmt.Sprintf("e-%d", i), "namespace": ns, "uid": fmt.Sprintf("uid-%d", i), "resourceVersion": "7"},
			"involvedObject": map[string]interface{}{"kind": inv.kind, "name": inv.name},
		}
		if i%53 != 0 { // every 53rd Event carries no time and ranks as the oldest
			obj["lastTimestamp"] = base.Add(time.Duration((i*7919)%1500) * time.Minute).Format(time.RFC3339)
		}
		items = append(items, unstructured.Unstructured{Object: obj})
	}
	return items
}

// rankByFullSort is the Events scan as it was before it paged (a88fe57f): it
// filtered the namespace's whole listing, sorted it stably by delivery stamp
// and then event time, and sent the first eventScanLimit.
func rankByFullSort(items []unstructured.Unstructured, namespace string, allowed map[string]string, previous map[string]time.Time) []string {
	var kept []unstructured.Unstructured
	for _, it := range items {
		if it.GetNamespace() == namespace && (allowed == nil || isStorageEvent(it.Object, allowed)) {
			kept = append(kept, it)
		}
	}
	sort.SliceStable(kept, func(a, b int) bool {
		da, db := previous[eventDeliveryKey(kept[a])], previous[eventDeliveryKey(kept[b])]
		if !da.Equal(db) {
			return da.Before(db)
		}
		return eventTimestamp(kept[a].Object).Before(eventTimestamp(kept[b].Object))
	})
	names := make([]string, 0, eventScanLimit)
	for _, it := range kept[:min(len(kept), eventScanLimit)] {
		names = append(names, it.GetName())
	}
	return names
}

// TestEventsScanShipsSameEventsAsAFullSort: the paged scan with its bounded
// heap (agent-kinds-and-outbox criterion 28) sends, per namespace and in
// order, exactly the Events the full sort it replaced sent, on the first scan
// and on the scans after it, whose delivery stamps rotate what goes first.
func TestEventsScanShipsSameEventsAsAFullSort(t *testing.T) {
	items := goldenEvents()
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": items}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	allowed := allow("PersistentVolumeClaim/data-0", "PersistentVolumeClaim/data-1")
	d.updateScope(func(s *scanScope) { s.storageObjects = map[string]map[string]string{"app": allowed} })
	scope := map[string]map[string]string{"app": allowed, "rook-ceph": nil}

	// Earlier scans delivered some of the tenant's Events, at a few stamps.
	d.eventDelivery = map[string]map[string]time.Time{"app": {}}
	for i, it := range items {
		if it.GetNamespace() == "app" && i%3 == 0 {
			d.eventDelivery["app"][eventDeliveryKey(it)] = time.Date(2026, 2, 1, i%4, 0, 0, 0, time.UTC)
		}
	}

	for scan := 1; scan <= 3; scan++ {
		want := map[string][]string{}
		for ns, allowedHere := range scope {
			want[ns] = rankByFullSort(items, ns, allowedHere, maps.Clone(d.eventDelivery[ns]))
		}

		d.scanEvents(context.Background())

		got := map[string][]string{}
		for _, cs := range drain(d) {
			for _, c := range cs.Added {
				got[c.Identifier.Namespace] = append(got[c.Identifier.Namespace], c.Identifier.Name)
			}
		}
		for ns := range scope {
			if len(want[ns]) != eventScanLimit {
				t.Fatalf("scan %d: the fixture gives %s only %d Events to send, want a full cap of %d", scan, ns, len(want[ns]), eventScanLimit)
			}
			if fmt.Sprint(got[ns]) != fmt.Sprint(want[ns]) {
				t.Fatalf("scan %d: %s sent %d Events that differ from the full sort's %d\ngot  %v\nwant %v", scan, ns, len(got[ns]), len(want[ns]), got[ns], want[ns])
			}
		}
	}
}
