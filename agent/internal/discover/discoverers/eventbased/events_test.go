package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The event scan lists the tracked namespace's Events at once and on every
// tick of the full-scan interval, and its loop ends with its context.
func TestRunPeriodicEventScan_TickerFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeObserver{}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{FullScanInterval: 5 * time.Millisecond})
		d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); d.runPeriodicEventScan(ctx) }()
		<-ctx.Done()
		synctest.Wait()
		select {
		case <-done:
		default:
			require.Fail(t, "the event scan loop did not end with its context")
		}
		require.GreaterOrEqual(t, rm.listCount("Event"), 8, "one scan at once and one per 5 ms tick within 40 ms")
	})
}

// eventListRM serves eventScanLimit+10 distinct Events in rook-ceph, or fails
// every Event listing.
func eventListRM(fail bool) *fakeObserver {
	if fail {
		return &fakeObserver{listErr: map[string]error{"Event": errors.New("list failed")}}
	}
	items := make([]unstructured.Unstructured, eventScanLimit+10)
	for i := range items {
		items[i] = unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": fmt.Sprintf("e-%d", i), "namespace": "rook-ceph", "resourceVersion": "1"},
		}}
	}
	return &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": items}}
}

// stopAfterListingRM serves its listings and stops the discoverer's run once
// a listing served its last page.
type stopAfterListingRM struct {
	*fakeObserver
	stop context.CancelFunc
}

func (s *stopAfterListingRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list, err := s.fakeObserver.ListResources(ctx, gvk, opts)
	if err == nil && list.GetContinue() == "" {
		s.stop()
	}
	return list, err
}

// A scan whose send cannot happen (the buffer is full and the discoverer
// stopped after the listing) stamps no event delivered: the next scan still
// ranks each one as never delivered.
func TestScanEvents_StopDuringEmit(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	d := NewEventBasedCephDiscoverer(&stopAfterListingRM{fakeObserver: eventListRM(false), stop: stop}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: time.Hour, ChangeBufferSize: 1})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.changeChannel <- &core.ChangeSet{}
	d.scanEvents(ctx)

	retained := d.eventDelivery["rook-ceph"]
	require.Len(t, retained, eventScanLimit+10, "the scan listed every event")
	for key, at := range retained {
		require.True(t, at.IsZero(), "%s stamped delivered by a send that never happened", key)
	}
	require.Len(t, d.changeChannel, 1, "only the placeholder is buffered")
}

// A failed listing ships no events; a namespace listing more than
// eventScanLimit events ships exactly eventScanLimit of them.
func TestScanEvents_ListErrorAndCap(t *testing.T) {
	d := NewEventBasedCephDiscoverer(eventListRM(true), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.scanEvents(context.Background())
	require.Empty(t, drainChanges(d), "a failed listing ships nothing")

	d = NewEventBasedCephDiscoverer(eventListRM(false), slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.scanEvents(context.Background())
	shipped := 0
	for _, cs := range drainChanges(d) {
		shipped += len(cs.Added)
	}
	require.Equal(t, eventScanLimit, shipped)
}

// failListRM fails every CephCluster listing.
func failListRM() *fakeObserver {
	return &fakeObserver{listErr: map[string]error{"CephCluster": errors.New("list boom")}}
}

// A live events.k8s.io series is as recent as its last observation, not its
// eventTime (the first occurrence); an old-style event keeps lastTimestamp.
func TestEventTimestampPrefersSeriesLastObserved(t *testing.T) {
	series := map[string]interface{}{
		"count": nil, "firstTimestamp": nil, "lastTimestamp": nil,
		"eventTime": "2026-10-05T10:00:00.000000Z",
		"series":    map[string]interface{}{"count": int64(42), "lastObservedTime": "2026-10-05T12:00:00.000000Z"},
		"metadata":  map[string]interface{}{"creationTimestamp": "2026-10-05T10:00:00Z"},
	}
	if got, want := eventTimestamp(series), time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("series event: eventTimestamp = %v, want %v", got, want)
	}
	old := map[string]interface{}{
		"count": int64(3), "firstTimestamp": "2026-10-05T09:00:00Z", "lastTimestamp": "2026-10-05T11:00:00Z",
		"eventTime": nil,
		"metadata":  map[string]interface{}{"creationTimestamp": "2026-10-05T09:00:00Z"},
	}
	if got, want := eventTimestamp(old), time.Date(2026, 10, 5, 11, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("old-style event: eventTimestamp = %v, want %v", got, want)
	}
}
