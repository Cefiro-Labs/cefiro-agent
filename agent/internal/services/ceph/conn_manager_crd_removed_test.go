package ceph

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// logRecorder keeps every record logged through it.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (r *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec)
	return nil
}
func (r *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *logRecorder) WithGroup(string) slog.Handler      { return r }

// count returns how many records at level mention msg ("" = any message).
func (r *logRecorder) count(level slog.Level, msg string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, rec := range r.records {
		if rec.Level == level && (msg == "" || rec.Message == msg) {
			n++
		}
	}
	return n
}

// crdRemovedRM is a cluster whose CephCluster CRD was removed: the kind is
// unknown to discovery, and the absence check answers confirmErr (nil = the
// CRD is confirmed absent). Namespace watches open normally.
type crdRemovedRM struct {
	confirmErr     error
	clusterWatches atomic.Int32
}

func (c *crdRemovedRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "CephCluster" {
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no matches for kind")}
	}
	list := &unstructured.UnstructuredList{}
	list.SetResourceVersion("100")
	return list, nil
}

func (c *crdRemovedRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	if gvk.Kind == "CephCluster" {
		c.clusterWatches.Add(1)
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no matches for kind")}
	}
	return newFakeWatcher(ctx), nil
}

func (c *crdRemovedRM) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	return c.confirmErr
}

// startTrackedNamespace gives mgr one Ceph namespace with presence, running
// namespace watchers and complete connection material.
func startTrackedNamespace(t *testing.T, mgr *CephConnManager, ns string) {
	t.Helper()
	mgr.addCephClusterPresence(ns, "uid-"+ns)
	mgr.ensureNamespaceWatchers(ns)
	mgr.updateMonHosts(context.Background(), ns, []string{"10.0.0.1:6789"})
	mgr.updateCreds(context.Background(), ns, "client.admin", "AQABCD==")
	_, ok := mgr.GetConnInfo(ns)
	require.True(t, ok, "precondition: %s holds connection material", ns)
}

// Once Rook's CRDs are removed (operator uninstall), no CephCluster can exist.
// The CephCluster watch then fails with CRDNotFound on every attempt. When the
// CRD is confirmed absent, the manager drops every namespace at once
// (watchers, presence, connection material), logs it once at Info, and
// re-checks every crdRecheckInterval like bootstrap, without a Warn per
// backoff step. A discovery miss whose CRD is not confirmed absent stays a
// transient watch error: the namespaces are kept and the watch backs off.
func TestWatchCephClustersTearsDownWhenCRDRemoved(t *testing.T) {
	t.Run("confirmed absent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &logRecorder{}
			rm := &crdRemovedRM{}
			mgr := newTestConnManager(newTestDependencies(), rm, slog.New(rec))
			ctx, cancel := context.WithCancel(context.Background())
			mgr.runCtx = ctx
			startTrackedNamespace(t, mgr, "rook")
			synctest.Wait()

			mgr.wg.Add(1)
			go mgr.watchCephClusters(ctx)
			time.Sleep(time.Second)
			synctest.Wait()

			require.Empty(t, mgr.Namespaces(), "no namespace is handed to the collector")
			mgr.mu.RLock()
			require.Empty(t, mgr.nsCephClusters, "presence is cleared")
			require.Empty(t, mgr.nsWatchers, "namespace watchers are stopped")
			mgr.mu.RUnlock()
			require.EqualValues(t, 1, rm.clusterWatches.Load())

			time.Sleep(crdRecheckInterval - 2*time.Second)
			synctest.Wait()
			require.EqualValues(t, 1, rm.clusterWatches.Load(), "no re-check before crdRecheckInterval")
			time.Sleep(2 * time.Second)
			synctest.Wait()
			require.EqualValues(t, 2, rm.clusterWatches.Load(), "re-checked after crdRecheckInterval")
			time.Sleep(crdRecheckInterval)
			synctest.Wait()
			require.EqualValues(t, 3, rm.clusterWatches.Load())

			require.Equal(t, 1, rec.count(slog.LevelInfo, msgCephClusterCRDRemoved), "the removal is logged once")
			require.Zero(t, rec.count(slog.LevelWarn, ""), "a removed CRD is no watch failure")

			cancel()
			mgr.wg.Wait()
		})
	})

	t.Run("not confirmed absent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &logRecorder{}
			rm := &crdRemovedRM{confirmErr: errors.New("CRD cephclusters.ceph.rook.io exists but discovery does not serve it yet")}
			mgr := newTestConnManager(newTestDependencies(), rm, slog.New(rec))
			ctx, cancel := context.WithCancel(context.Background())
			mgr.runCtx = ctx
			startTrackedNamespace(t, mgr, "rook")
			synctest.Wait()

			mgr.wg.Add(1)
			go mgr.watchCephClusters(ctx)
			time.Sleep(10 * time.Second)
			synctest.Wait()

			require.Equal(t, []string{"rook"}, mgr.Namespaces(), "an unproven absence keeps the namespace")
			require.Greater(t, rm.clusterWatches.Load(), int32(1), "the watch retries on its backoff")
			require.Positive(t, rec.count(slog.LevelWarn, ""))
			require.Zero(t, rec.count(slog.LevelInfo, msgCephClusterCRDRemoved))

			cancel()
			mgr.wg.Wait()
		})
	})
}
