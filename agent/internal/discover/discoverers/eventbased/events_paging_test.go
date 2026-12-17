package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"testing"
	"time"
	"weak"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// pagedEventsRM serves one namespace's events page by page, as the apiserver
// does, and tracks every event it served with a weak pointer, so it can count
// how many the scan still holds each time it asks for the next page.
type pagedEventsRM struct {
	fakeObserver
	total     int
	served    []weak.Pointer[[64]byte]
	maxHeld   int
	wholeList bool
}

// pagedEventTime spreads the events' times out of listing order, so the scan
// must replace events it kept from earlier pages with older ones it meets later.
func pagedEventTime(i, total int) time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration((i*7919)%total) * time.Minute)
}

func (m *pagedEventsRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind != "Event" {
		return &unstructured.UnstructuredList{}, nil
	}
	runtime.GC()
	held := 0
	for _, event := range m.served {
		if event.Value() != nil {
			held++
		}
	}
	m.maxHeld = max(m.maxHeld, held)

	start, _ := strconv.Atoi(opts.Continue)
	end := m.total
	if opts.SinglePage && opts.Limit > 0 {
		end = min(start+int(opts.Limit), m.total)
	} else {
		m.wholeList = true
	}
	list := &unstructured.UnstructuredList{}
	for i := start; i < end; i++ {
		marker := new([64]byte)
		m.served = append(m.served, weak.Make(marker))
		list.Items = append(list.Items, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "Event",
			"metadata":      map[string]interface{}{"name": fmt.Sprintf("e-%d", i), "namespace": opts.Namespace, "uid": fmt.Sprintf("uid-%d", i), "resourceVersion": "1"},
			"lastTimestamp": pagedEventTime(i, m.total).Format(time.RFC3339),
			"marker":        marker,
		}})
	}
	if end < m.total {
		list.SetContinue(strconv.Itoa(end))
	}
	return list, nil
}

// ConfirmKindAbsent: this fake serves Events only and has no CRD read, so it
// never confirms an absence (kube.ResourceObserver, scan-cycle criterion 19).
func (m *pagedEventsRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

// The scan reads a namespace's events page by page and keeps only the events
// it will send (criterion 28): it held a namespace's whole listing, up to
// 64 MiB of it, to send at most eventScanLimit events. What it sends is
// unchanged: the oldest undelivered events, oldest first.
func TestEventScanKeepsOnlyReportedEventsWhilePaging(t *testing.T) {
	const total = 6 * fullScanPageLimit
	rm := &pagedEventsRM{total: total}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	d.scanEvents(context.Background())

	if rm.wholeList {
		t.Fatal("the scan asked for every page of the namespace's events at once")
	}
	if len(rm.served) != total {
		t.Fatalf("the scan read %d of the %d events", len(rm.served), total)
	}
	// Between pages, the scan holds the events it keeps and at most the page
	// it just read.
	if limit := eventScanLimit + fullScanPageLimit; rm.maxHeld > limit {
		t.Fatalf("the scan held %d events between pages, more than the %d it may keep plus one page", rm.maxHeld, limit)
	}

	var sent []string
	for _, cs := range drain(d) {
		for _, c := range cs.Added {
			sent = append(sent, c.Identifier.Name)
		}
	}
	// Event i's time is (i*7919)%total minutes past the base, and 7919 is
	// prime to total: the k-th oldest event is the i with (i*7919)%total == k.
	byAge := make([]string, total)
	for i := 0; i < total; i++ {
		byAge[(i*7919)%total] = fmt.Sprintf("e-%d", i)
	}
	want := byAge[:eventScanLimit]
	if fmt.Sprint(sent) != fmt.Sprint(want) {
		t.Fatalf("the scan sent %d events, want the %d oldest in order\ngot  %v\nwant %v", len(sent), eventScanLimit, sent, want)
	}
}
