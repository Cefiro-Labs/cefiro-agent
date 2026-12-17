package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// scriptedWatchRM records every watch request and hands out a fresh fake watch
// per connection, or the next scripted error.
type scriptedWatchRM struct {
	fakeObserver
	mu       sync.Mutex
	opts     []kube.ListOptions
	watchers []*watch.FakeWatcher
	errs     []error
}

func (s *scriptedWatchRM) WatchResources(_ context.Context, _ schema.GroupVersionKind, opts kube.ListOptions) (watch.Interface, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opts = append(s.opts, opts)
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		if err != nil {
			return nil, err
		}
	}
	w := watch.NewFake()
	s.watchers = append(s.watchers, w)
	return w, nil
}

func (s *scriptedWatchRM) last() (kube.ListOptions, *watch.FakeWatcher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var w *watch.FakeWatcher
	if len(s.watchers) > 0 {
		w = s.watchers[len(s.watchers)-1]
	}
	return s.opts[len(s.opts)-1], w
}

func (s *scriptedWatchRM) connects() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opts)
}

var pvcGVK = schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}

func pvcAt(rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]interface{}{"name": "data", "namespace": "app", "resourceVersion": rv},
	}}
}

func bookmarkAt(rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "PersistentVolumeClaim",
		"metadata": map[string]interface{}{"resourceVersion": rv},
	}}
}

// watcherHarness runs one resource watcher inside a synctest bubble. Scan
// triggers are counted by draining the (size-1, coalescing) trigger channel
// after every step, so each count is the scans that step queued; the scan loop
// and its min gap are not involved.
type watcherHarness struct {
	t  *testing.T
	rm *scriptedWatchRM
	d  *EventBasedCephDiscoverer
}

func newWatcherHarness(t *testing.T, rm *scriptedWatchRM) *watcherHarness {
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	return &watcherHarness{t: t, rm: rm, d: d}
}

func (h *watcherHarness) start(ctx context.Context) {
	h.d.wg.Add(1)
	go h.d.startResourceWatcher(ctx, pvcGVK, "", "", "")
	synctest.Wait()
}

// scans returns how many full scans were queued since the last call.
func (h *watcherHarness) scans() int {
	synctest.Wait()
	n := 0
	for {
		select {
		case <-h.d.fullScanTrigger:
			n++
		default:
			return n
		}
	}
}

// drop ends the current watch the way the apiserver does at its timeout and
// waits until the watcher has reconnected.
func (h *watcherHarness) drop() {
	before := h.rm.connects()
	_, w := h.rm.last()
	w.Stop()
	h.waitReconnect(before)
}

func (h *watcherHarness) waitReconnect(before int) {
	h.t.Helper()
	// The watches here end at once on the fake clock, so the reconnect backoff
	// doubles toward its 60 s cap (plus jitter); allow several cap periods.
	for i := 0; i < 600 && h.rm.connects() <= before; i++ {
		time.Sleep(time.Second) // fake clock: advances past the reconnect backoff
		synctest.Wait()
	}
	require.Greater(h.t, h.rm.connects(), before, "the watcher must reconnect")
}

// A watch that starts from "now" misses whatever changed since the kind was
// last listed. With no scan listing to resume from, the FIRST connection
// queues a reconciling scan too, not only a reconnect.
func TestWatcherFirstConnectTriggersFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &scriptedWatchRM{}
		h := newWatcherHarness(t, rm)
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); h.d.wg.Wait() }()

		h.start(ctx)
		opts, _ := rm.last()
		assert.True(t, opts.StartFromNow)
		assert.Empty(t, opts.ResourceVersion)
		assert.Equal(t, 1, h.scans(), "the first watch connection with no covering listing must queue a full scan")
	})
}

// A watcher whose kind the preceding scan listed completely starts at that
// listing's resourceVersion: nothing between the listing and the watch can be
// missed, so no scan is queued.
func TestWatcherFirstConnectResumesFromScanListing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &scriptedWatchRM{}
		h := newWatcherHarness(t, rm)
		rec := newListingRecorder()
		rec.note(pvcGVK, kube.ListOptions{}, "100")
		h.d.publishListings(rec)
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); h.d.wg.Wait() }()

		h.start(ctx)
		opts, _ := rm.last()
		assert.Equal(t, "100", opts.ResourceVersion)
		assert.False(t, opts.StartFromNow)
		assert.True(t, opts.AllowWatchBookmarks)
		assert.Zero(t, h.scans(), "a covered first connection must not queue a scan")
	})
}

// Every connection that cannot resume queues exactly one scan: a reconnect
// after a 410 Expired error event, a reconnect whose version is unknown (the
// watch opened from "now" delivered nothing), and a resume the apiserver
// refuses with 410 Expired at the watch call. Deleting the reconnect trigger
// fails this test.
func TestWatcherReconnectTriggersFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &scriptedWatchRM{}
		h := newWatcherHarness(t, rm)
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); h.d.wg.Wait() }()

		h.start(ctx)
		require.Equal(t, 1, h.scans(), "first connection from now")

		// An event, then the apiserver's 410: the version is compacted away.
		_, w := rm.last()
		w.Modify(pvcAt("5"))
		before := rm.connects()
		w.Error(&metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired, Message: "too old resource version"})
		h.waitReconnect(before)
		opts, _ := rm.last()
		assert.True(t, opts.StartFromNow, "an expired version is not resumed")
		assert.Empty(t, opts.ResourceVersion)
		assert.Equal(t, 1, h.scans(), "one scan for the expired reconnect")

		// The watch from now delivered nothing and its start version is
		// unknown: the reconnect cannot resume either.
		h.drop()
		opts, _ = rm.last()
		assert.Empty(t, opts.ResourceVersion)
		assert.Equal(t, 1, h.scans(), "one scan for the unresumable reconnect")

		// A version is known now, but the resume is refused with 410 Gone.
		_, w = rm.last()
		w.Modify(pvcAt("9"))
		rm.mu.Lock()
		rm.errs = []error{apierrors.NewResourceExpired("too old resource version: 9")}
		rm.mu.Unlock()
		before = rm.connects()
		w.Stop()
		h.waitReconnect(before + 1) // the refused resume, then the retry
		opts, _ = rm.last()
		assert.True(t, opts.StartFromNow)
		assert.Empty(t, opts.ResourceVersion)
		rm.mu.Lock()
		assert.Equal(t, "9", rm.opts[len(rm.opts)-2].ResourceVersion, "the resume was attempted first")
		rm.mu.Unlock()
		assert.Equal(t, 1, h.scans(), "one scan after the refused resume")
	})
}

// A reconnect that resumes from the last delivered version (an event or a
// bookmark) misses nothing and queues no scan, however often it happens.
func TestWatcherReconnectResumesWithoutFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &scriptedWatchRM{}
		h := newWatcherHarness(t, rm)
		rec := newListingRecorder()
		rec.note(pvcGVK, kube.ListOptions{}, "100")
		h.d.publishListings(rec)
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); h.d.wg.Wait() }()

		h.start(ctx)
		require.Zero(t, h.scans())

		_, w := rm.last()
		w.Modify(pvcAt("150"))
		w.Action(watch.Bookmark, bookmarkAt("180"))
		h.drop()
		opts, _ := rm.last()
		assert.Equal(t, "180", opts.ResourceVersion, "resume from the last bookmark")
		assert.True(t, opts.AllowWatchBookmarks)
		assert.Zero(t, h.scans(), "a resumed reconnect queues no scan")

		// A quiet watch keeps the version it resumed from.
		h.drop()
		opts, _ = rm.last()
		assert.Equal(t, "180", opts.ResourceVersion)
		assert.Zero(t, h.scans())
	})
}

// versionedListRM serves every listing at resourceVersion "7", with one
// CephCluster in rook-ceph, and refuses one kind.
func versionedListRM(forbidden string) *fakeObserver {
	return &fakeObserver{
		items: map[string][]unstructured.Unstructured{"CephCluster": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "prod", "namespace": "rook-ceph", "resourceVersion": "3"},
		}}}},
		listErr:         map[string]error{forbidden: apierrors.NewForbidden(schema.GroupResource{Resource: forbidden}, "", nil)},
		resourceVersion: "7",
	}
}

// The scan publishes the version of every listing it completed and emitted,
// for the watchers to start from; a listing that failed covers nothing, and a
// scan whose batches could not be emitted publishes nothing.
func TestFullScan_PublishesCompletedListingsForWatchResume(t *testing.T) {
	rm := versionedListRM("VolumeSnapshot")
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil })

	cephCluster := schema.GroupVersionKind{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCluster"}
	configMap := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	podGVK := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
	assert.Equal(t, "7", d.coveringListingVersion(cephCluster, "", "", ""))
	assert.Equal(t, "7", d.coveringListingVersion(podGVK, "rook-ceph", "", ""), "the namespace's Pod listing covers its workload watcher")
	assert.Equal(t, "7", d.coveringListingVersion(deploymentGVK, "", "app=rook-ceph-operator", ""), "the cluster-wide walk covers a selector watch")
	assert.Equal(t, "7", d.coveringListingVersion(configMap, "", "", "metadata.name=rook-ceph-operator-config"))
	assert.Empty(t, d.coveringListingVersion(configMap, "", "", ""), "a selected listing does not cover an unselected watch")
	assert.Empty(t, d.coveringListingVersion(schema.GroupVersionKind{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshot"}, "", "", ""), "a failed listing covers nothing")
	assert.Empty(t, d.coveringListingVersion(podGVK, "tenant", "", ""))

	broken := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	_, err := broken.runFullScan(context.Background(), func(*core.ChangeSet) error { return context.DeadlineExceeded })
	require.Error(t, err)
	assert.Empty(t, broken.coveringListingVersion(cephCluster, "", "", ""), "batches that never left cover nothing")
}
