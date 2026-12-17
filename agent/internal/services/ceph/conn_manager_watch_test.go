package ceph

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

type fakeWatcher struct {
	ch   chan watch.Event
	once sync.Once
}

func newFakeWatcher(ctx context.Context) *fakeWatcher {
	fw := &fakeWatcher{ch: make(chan watch.Event, 10)}
	go func() {
		<-ctx.Done()
		fw.Stop()
	}()
	return fw
}

func (f *fakeWatcher) Stop()                          { f.once.Do(func() { close(f.ch) }) }
func (f *fakeWatcher) ResultChan() <-chan watch.Event { return f.ch }
func (f *fakeWatcher) Send(ev watch.Event)            { f.ch <- ev }

// ---- fake resource manager ----

// noAbsenceProof is the absence check of kube.ResourceObserver for fakes
// with no CRD read: they never confirm a kind absent.
type noAbsenceProof struct{}

func (noAbsenceProof) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

type fakeRM struct {
	noAbsenceProof
	mu sync.Mutex

	secretWatchCalls  map[string]int
	configWatchCalls  map[string]int
	clusterWatchCalls int

	secretWatcher map[string]*fakeWatcher
	configWatcher map[string]*fakeWatcher
}

func newFakeRM() *fakeRM {
	return &fakeRM{
		secretWatchCalls: make(map[string]int),
		configWatchCalls: make(map[string]int),
		secretWatcher:    make(map[string]*fakeWatcher),
		configWatcher:    make(map[string]*fakeWatcher),
	}
}

// fakeRookCluster is fakeRM's one CephCluster, in namespace "rook".
func fakeRookCluster() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1",
		"kind":       "CephCluster",
		"metadata": map[string]interface{}{
			"name":      "rook-ceph",
			"namespace": "rook",
		},
	}}
}

func (f *fakeRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	// Return one CephCluster in namespace "rook" to trigger namespace watchers
	if gvk.Group == "ceph.rook.io" && gvk.Kind == "CephCluster" {
		return &unstructured.UnstructuredList{Items: []unstructured.Unstructured{*fakeRookCluster()}}, nil
	}
	list := &unstructured.UnstructuredList{}
	list.SetResourceVersion("100")
	return list, nil
}

func (f *fakeRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	if gvk.Group == "" && gvk.Kind == "Secret" {
		fw := newFakeWatcher(ctx)
		f.mu.Lock()
		f.secretWatchCalls[options.Namespace]++
		f.secretWatcher[options.Namespace] = fw
		f.mu.Unlock()
		return fw, nil
	}
	if gvk.Group == "" && gvk.Kind == "ConfigMap" {
		fw := newFakeWatcher(ctx)
		f.mu.Lock()
		f.configWatchCalls[options.Namespace]++
		f.configWatcher[options.Namespace] = fw
		f.mu.Unlock()
		return fw, nil
	}
	if gvk.Group == "ceph.rook.io" && gvk.Kind == "CephCluster" {
		// Like the apiserver, a new watch replays ADDED for the cluster.
		fw := newFakeWatcher(ctx)
		fw.Send(watch.Event{Type: watch.Added, Object: fakeRookCluster()})
		f.mu.Lock()
		f.clusterWatchCalls++
		f.mu.Unlock()
		return fw, nil
	}
	return newFakeWatcher(ctx), nil
}

// ---- tests ----

func waitFor(cond func() bool) bool {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

func TestCephConnManager_WatchersReconnectOnClose(t *testing.T) {
	deps := newTestDependencies()

	frm := newFakeRM()
	mgr := newTestConnManager(deps, frm, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start error: %v", err)
	}
	defer mgr.Stop(context.Background())

	// Expect initial watchers created for namespace "rook"
	ok := waitFor(func() bool {
		frm.mu.Lock()
		defer frm.mu.Unlock()
		return frm.secretWatchCalls["rook"] >= 1 && frm.configWatchCalls["rook"] >= 1
	})
	if !ok {
		t.Fatalf("initial watchers were not created")
	}

	// Close both watchers to force restart
	frm.mu.Lock()
	sec := frm.secretWatcher["rook"]
	cm := frm.configWatcher["rook"]
	frm.mu.Unlock()
	if sec == nil || cm == nil {
		t.Fatalf("watchers not found in fake")
	}
	sec.Stop()
	cm.Stop()

	// Expect new watchers to be created
	ok = waitFor(func() bool {
		frm.mu.Lock()
		defer frm.mu.Unlock()
		return frm.secretWatchCalls["rook"] >= 2 && frm.configWatchCalls["rook"] >= 2
	})
	if !ok {
		frm.mu.Lock()
		swc := frm.secretWatchCalls["rook"]
		cwc := frm.configWatchCalls["rook"]
		frm.mu.Unlock()
		t.Fatalf("expected reconnection, got secret=%d configmap=%d", swc, cwc)
	}
}

// blockingListRM parks every list until release is closed, ignoring the
// caller's context, like a native call that does not honour cancellation.
type blockingListRM struct {
	noAbsenceProof
	entered chan struct{}
	release chan struct{}
	lists   atomic.Int32
}

func (b *blockingListRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if b.lists.Add(1) == 1 {
		close(b.entered)
	}
	<-b.release
	return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("not found")}
}

func (b *blockingListRM) WatchResources(ctx context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	return newFakeWatcher(ctx), nil
}

// The manager is single-use (agent-connection criterion 39): a Start after
// Stop is refused, also while the stopped run still drains. A repeated Stop
// joins the same run (TestSecondStopJoinsSameDrain).
func TestCephConnManagerStartAfterStopFails(t *testing.T) {
	rm := &blockingListRM{entered: make(chan struct{}), release: make(chan struct{})}
	mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
	require.NoError(t, mgr.Start(context.Background()))
	require.NoError(t, mgr.Start(context.Background()), "a repeated Start while running is a no-op")
	awaitCephTest(t, rm.entered)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, mgr.Stop(ctx), context.DeadlineExceeded, "the blocked bootstrap outlives the first Stop")
	require.ErrorIs(t, mgr.Start(context.Background()), errStopped, "no Start while the stopped run drains")

	close(rm.release)
	require.NoError(t, mgr.Stop(context.Background()))
	require.ErrorIs(t, mgr.Start(context.Background()), errStopped, "a drained manager stays stopped")
	require.EqualValues(t, 1, rm.lists.Load(), "a refused Start runs no bootstrap")
}

// A Stop before Start returns nil and still refuses a later Start: the
// ordered shutdown can stop a Ceph service its group never started.
func TestCephServicesStopBeforeStartRefusesStart(t *testing.T) {
	mgr := newTestConnManager(newTestDependencies(), newFakeRM(), quietLogger())
	require.NoError(t, mgr.Stop(context.Background()))
	require.ErrorIs(t, mgr.Start(context.Background()), errStopped)

	ac := NewCephAutoCollector(mgr, collectorFor(mgr, nil, time.Second), nil, time.Hour, 1)
	require.NoError(t, ac.Stop(context.Background()))
	require.ErrorIs(t, ac.Start(context.Background()), errStopped)
}

// TestCephConnManager_PodNudgeDebounce guards that a burst of pod events
// collapses into exactly one collector notify per debounce window.
func TestCephConnManager_PodNudgeDebounce(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, newFakeRM(), slog.Default())
	mgr.podNudgeDelay = 200 * time.Millisecond

	// The burst arms one debounce timer: pending nudges coalesce anyway, so
	// the timer is what shows the burst notifies once.
	mgr.nudgeCollect(context.Background(), "rook")
	mgr.mu.Lock()
	armed := mgr.podNudges["rook"]
	mgr.mu.Unlock()
	for i := 1; i < 20; i++ {
		mgr.nudgeCollect(context.Background(), "rook")
	}
	mgr.mu.Lock()
	require.Same(t, armed, mgr.podNudges["rook"], "the burst armed one debounce timer")
	mgr.mu.Unlock()

	select {
	case <-mgr.Updates():
		require.Equal(t, []string{"rook"}, mgr.takeUpdates())
	case <-time.After(2 * time.Second):
		t.Fatal("expected a debounced notify, got none")
	}

	select {
	case <-mgr.Updates():
		t.Fatalf("burst produced a second notify for %v", mgr.takeUpdates())
	case <-time.After(400 * time.Millisecond):
	}
}
