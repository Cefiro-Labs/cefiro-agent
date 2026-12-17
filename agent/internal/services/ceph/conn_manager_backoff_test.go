package ceph

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// hotLoopRM returns a CephCluster watcher whose channel is already closed, so the
// watch ends instantly. It counts how many times watchCephClusters re-establishes.
type hotLoopRM struct {
	*fakeRM
	clusterCalls atomic.Int32
}

func (h *hotLoopRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	if gvk.Group == "ceph.rook.io" && gvk.Kind == "CephCluster" {
		h.clusterCalls.Add(1)
		fw := newFakeWatcher(ctx)
		fw.Stop() // close immediately → the event loop ends at once (~0 lifetime)
		return fw, nil
	}
	return newFakeWatcher(ctx), nil
}

// TestWatchCephClustersBacksOffOnImmediateClose verifies the cluster-watch loop
// does not hot-loop when the watch connects then closes instantly. Without the
// reconnection-pacing guard it would re-establish as fast as the CPU allows
// (thousands of WatchResources calls in 300ms); with it the first immediate
// close triggers a multi-second backoff. On synctest's fake clock the 300ms
// hold exactly one attempt.
func TestWatchCephClustersBacksOffOnImmediateClose(t *testing.T) {
	synctest.Test(t, testWatchCephClustersBacksOffOnImmediateClose)
}

func testWatchCephClustersBacksOffOnImmediateClose(t *testing.T) {
	deps := newTestDependencies()

	rm := &hotLoopRM{fakeRM: newFakeRM()}
	mgr := newTestConnManager(deps, rm, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	mgr.runCtx = ctx
	mgr.wg.Add(1)
	go mgr.watchCephClusters(ctx)

	time.Sleep(300 * time.Millisecond)
	cancel()
	mgr.wg.Wait()

	if n := rm.clusterCalls.Load(); n != 1 {
		t.Fatalf("expected exactly one watch attempt within the first 2s backoff step, got %d", n)
	}
}
