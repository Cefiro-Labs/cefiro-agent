package ceph

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// CephCluster watch events drive a namespace's tracking: Added records the
// cluster's presence and name and starts the namespace watchers; Deleted of
// the last cluster tears all three down. An event without an object is
// skipped and the watch keeps going.
func TestCephConnManager_WatchCephClustersEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &controlledClusterRM{fakeRM: *newFakeRM()}
		mgr := newTestConnManager(newTestDependencies(), rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		mgr.mu.Lock()
		mgr.runCtx = ctx
		mgr.mu.Unlock()

		mgr.wg.Add(1)
		done := make(chan struct{})
		go func() {
			mgr.watchCephClusters(ctx)
			close(done)
		}()
		synctest.Wait()
		require.NotNil(t, rm.getClusterWatcher(), "cluster watcher not started")

		tracked := func() (presence []string, conn *CephConnInfo, watching bool) {
			mgr.mu.RLock()
			defer mgr.mu.RUnlock()
			for key := range mgr.nsCephClusters["rook"] {
				presence = append(presence, key)
			}
			if info := mgr.conns["rook"]; info != nil {
				cpy := *info
				conn = &cpy
			}
			_, watching = mgr.nsWatchers["rook"]
			return presence, conn, watching
		}

		cluster := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "ceph.rook.io/v1",
			"kind":       "CephCluster",
			"metadata": map[string]interface{}{
				"name": "rook-ceph", "namespace": "rook", "uid": "uid-1",
			},
			"spec": map[string]interface{}{"external": map[string]interface{}{"enable": false}},
		}}
		rm.getClusterWatcher().Send(watch.Event{Type: watch.Added, Object: nil})
		rm.getClusterWatcher().Send(watch.Event{Type: watch.Added, Object: cluster})
		synctest.Wait()
		presence, conn, watching := tracked()
		assert.Equal(t, []string{"uid-1"}, presence, "Added records the cluster's presence")
		require.NotNil(t, conn, "Added caches the namespace")
		assert.Equal(t, "rook-ceph", conn.ClusterName)
		assert.True(t, watching, "Added starts the namespace watchers")

		rm.getClusterWatcher().Send(watch.Event{Type: watch.Deleted, Object: cluster.DeepCopy()})
		synctest.Wait()
		presence, conn, watching = tracked()
		assert.Empty(t, presence, "Deleted of the last cluster drops the presence")
		assert.Nil(t, conn, "Deleted of the last cluster drops the connection material")
		assert.False(t, watching, "Deleted of the last cluster stops the namespace watchers")

		cancel()
		<-done
	})
}

// A CephCluster deleted while the cluster watch was down is never reported as
// Deleted, so the presence set has to be reconciled against a fresh list on
// every (re)connect. Without the prune the namespace lingered forever and every
// collect cycle burned a doomed librados connect against it. And because the
// teardown is asynchronous, an already-queued Secret/ConfigMap event must not
// be able to resurrect the entry behind the prune's back.
func TestCephConnManager_PruneNamespacesDropsVanishedCluster(t *testing.T) {
	deps := newTestDependencies()

	// fakeRM lists a CephCluster in "rook" only.
	mgr := newTestConnManager(deps, newFakeRM(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.runCtx = ctx

	mgr.addCephClusterPresence("rook", "uid-live")
	mgr.addCephClusterPresence("gone-ns", "uid-dead")
	mgr.updateMonHosts(context.Background(), "gone-ns", []string{"10.0.0.1:6789"})
	mgr.updateCreds(context.Background(), "gone-ns", "client.admin", "AQABCD==")
	if _, ok := mgr.GetConnInfo("gone-ns"); !ok {
		t.Fatal("precondition: gone-ns should hold connection material")
	}

	mgr.pruneNamespaces(ctx)

	if _, ok := mgr.GetConnInfo("gone-ns"); ok {
		t.Fatal("a namespace with no CephCluster left must be pruned")
	}
	mgr.mu.RLock()
	_, stillPresent := mgr.nsCephClusters["gone-ns"]
	_, liveKept := mgr.nsCephClusters["rook"]
	mgr.mu.RUnlock()
	if stillPresent {
		t.Fatal("presence set still holds the dead namespace")
	}
	if !liveKept {
		t.Fatal("prune wrongly dropped a namespace that still has a CephCluster")
	}

	// A Secret event queued behind the teardown must not recreate the entry.
	mgr.updateCreds(context.Background(), "gone-ns", "client.admin", "AQABCD==")
	if _, ok := mgr.GetConnInfo("gone-ns"); ok {
		t.Fatal("a late event resurrected a pruned namespace")
	}
}

// Connection material without presence must not outlive a prune: if any path
// left a namespace only in m.conns, Namespaces() would hand it to the
// auto-collector forever (60s of budget per cycle on a doomed Connect) and
// readiness would stay Degraded for the life of the pod.
func TestCephConnManager_PruneNamespacesDropsConnOnlyNamespace(t *testing.T) {
	deps := newTestDependencies()

	// fakeRM lists a CephCluster in "rook" only.
	mgr := newTestConnManager(deps, newFakeRM(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.runCtx = ctx

	mgr.addCephClusterPresence("orphan-ns", "uid-dead")
	mgr.updateMonHosts(context.Background(), "orphan-ns", []string{"10.0.0.1:6789"})
	mgr.updateCreds(context.Background(), "orphan-ns", "client.admin", "AQABCD==")
	if _, ok := mgr.GetConnInfo("orphan-ns"); !ok {
		t.Fatal("precondition: orphan-ns should hold connection material")
	}
	// Connection material kept, presence set gone.
	mgr.mu.Lock()
	mgr.nsCephClusters = make(map[string]map[string]struct{})
	mgr.mu.Unlock()

	mgr.pruneNamespaces(ctx)

	if _, ok := mgr.GetConnInfo("orphan-ns"); ok {
		t.Fatal("a namespace surviving only in m.conns must be pruned")
	}
	for _, ns := range mgr.Namespaces() {
		if ns == "orphan-ns" {
			t.Fatal("Namespaces() still hands the dead namespace to the collector")
		}
	}
}

// Presence comes from the CephCluster watch alone (criterion 1): its replay of
// ADDED on every (re)connect, and the re-list that prunes before it reads.
// Bootstrap lists CephClusters once, to find the CRD, and seeds nothing
// itself; a re-list that fails leaves the replay to track every namespace.
func TestCephConnManager_BootstrapTracksNamespacesFromTheWatchReplay(t *testing.T) {
	for name, failRelist := range map[string]bool{"re-list succeeds": false, "re-list fails": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rm := &relistFailingRM{presenceRM: newPresenceRM(), fail: failRelist}
				rm.live["rook-ceph"] = map[string]bool{"uid-1": true}
				mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				require.NoError(t, mgr.Start(ctx))
				defer func() { require.NoError(t, mgr.Stop(context.Background())) }()
				synctest.Wait()

				require.Equal(t, []string{"rook-ceph"}, mgr.Namespaces())
				mgr.mu.RLock()
				_, present := mgr.nsCephClusters["rook-ceph"]["uid-1"]
				_, watching := mgr.nsWatchers["rook-ceph"]
				mgr.mu.RUnlock()
				require.True(t, present, "the replayed ADDED records the cluster")
				require.True(t, watching, "and starts the namespace's watches")
				require.EqualValues(t, 2, rm.clusterLists.Load(), "one list finds the CRD and one re-list prunes")
			})
		})
	}
}

type crdAbsentRM struct {
	noAbsenceProof
	attempts atomic.Int64 // written by the bootstrap goroutine, read by tests
}

func (c *crdAbsentRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	c.attempts.Add(1)
	return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("not found")}
}

func (c *crdAbsentRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	return newFakeWatcher(ctx), nil
}

// cephManagerReadings are the manager's series as the agent exports them:
// the open watches (cefiro_storage_agent_ceph_watchers_active, summed over namespaces
// and kinds), the parse errors by "kind/reason" and the material updates.
type cephManagerReadings struct {
	watchersActive int64
	parseErrors    map[string]int64
	connUpdates    int64
}

func readCephManagerMetrics(t *testing.T, g *metricstest.Gatherer) cephManagerReadings {
	t.Helper()
	got := cephManagerReadings{parseErrors: map[string]int64{}}
	got.watchersActive = int64(g.Counter("cefiro_storage_agent_ceph_watchers_active"))
	got.connUpdates = int64(g.Counter("cefiro_storage_agent_ceph_conninfo_updates_total"))
	for _, s := range g.Series("cefiro_storage_agent_ceph_parse_errors_total") {
		got.parseErrors[s.Labels["kind"]+"/"+s.Labels["reason"]] += int64(s.Value)
	}
	return got
}

func newClusterEventRM(opts func(*clusterEventRM)) *clusterEventRM {
	rm := &clusterEventRM{}
	rm.fakeRM = *newFakeRM()
	if opts != nil {
		opts(rm)
	}
	return rm
}

type clusterEventRM struct {
	fakeRM
	listErr            error
	failAllWatches     bool
	failSecretWatch    bool
	failClusterOnce    bool
	failPodWatch       bool
	failConfigMapWatch bool
}

func (c *clusterEventRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if c.listErr != nil && gvk.Kind == "CephCluster" {
		return nil, c.listErr
	}
	return c.fakeRM.ListResources(ctx, gvk, options)
}

func (c *clusterEventRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	if c.failAllWatches {
		return nil, errors.New("watch failed")
	}
	if c.failClusterOnce && gvk.Kind == "CephCluster" {
		c.failClusterOnce = false
		return nil, errors.New("watch failed once")
	}
	if c.failSecretWatch && gvk.Kind == "Secret" {
		return nil, errors.New("secret watch failed")
	}
	if c.failPodWatch && gvk.Kind == "Pod" {
		return nil, errors.New("pod watch failed")
	}
	if c.failConfigMapWatch && gvk.Kind == "ConfigMap" {
		return nil, errors.New("configmap watch failed")
	}
	return c.fakeRM.WatchResources(ctx, gvk, options)
}

type controlledClusterRM struct {
	fakeRM
	clusterWatcher *fakeWatcher
}

func (c *controlledClusterRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	if gvk.Group == "ceph.rook.io" && gvk.Kind == "CephCluster" {
		w := newFakeWatcher(ctx)
		c.mu.Lock()
		c.clusterWatcher = w
		c.mu.Unlock()
		return w, nil
	}
	return c.fakeRM.WatchResources(ctx, gvk, options)
}

// getClusterWatcher reads clusterWatcher under the lock; WatchResources runs in
// the watch goroutine while tests read it, so both sides must synchronize.
func (c *controlledClusterRM) getClusterWatcher() *fakeWatcher {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clusterWatcher
}

// relistFailingRM serves presenceRM's cluster and counts the CephCluster
// lists; with fail, every list after the first one fails.
type relistFailingRM struct {
	*presenceRM
	fail         bool
	clusterLists atomic.Int32
}

func (r *relistFailingRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "CephCluster" && r.clusterLists.Add(1) > 1 && r.fail {
		return nil, errors.New("CephCluster re-list failed")
	}
	return r.presenceRM.ListResources(ctx, gvk, options)
}
