package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

type observedWorkloadWatch struct {
	ctx context.Context
	gvk schema.GroupVersionKind
	w   *watch.RaceFreeFakeWatcher
}

type lifetimeWatchRM struct {
	fakeObserver
	opened chan observedWorkloadWatch
}

func (f *lifetimeWatchRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	w := watch.NewRaceFreeFake()
	f.opened <- observedWorkloadWatch{ctx, gvk, w}
	return w, nil
}

func TestWorkloadWatchesSurviveScansAndFollowNamespaceLifetime(t *testing.T) {
	rm := &lifetimeWatchRM{fakeObserver: fakeObserver{items: prodClusterItems()}, opened: make(chan observedWorkloadWatch, 8)}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: 20 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); d.wg.Wait() })
	require.NoError(t, d.streamingFullScan(ctx, false))
	watches := make([]observedWorkloadWatch, 0, len(workloadWatchGVKs))
	for range workloadWatchGVKs {
		select {
		case w := <-rm.opened:
			watches = append(watches, w)
		case <-time.After(time.Second):
			t.Fatal("workload watcher did not start")
		}
	}
	require.NoError(t, d.streamingFullScan(ctx, false))
	require.Empty(t, rm.opened, "a new scan must reuse the live watchers")
	for _, w := range watches {
		require.NoError(t, w.ctx.Err(), "finishing scans must not cancel workload watches")
		if w.gvk.Kind == "Pod" {
			w.w.Modify(&unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": "v1", "kind": "Pod", "metadata": map[string]interface{}{
					"name": "rook-ceph-mon-after-scan", "namespace": "rook-ceph", "resourceVersion": "2",
				},
			}})
		}
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	found := false
	for !found {
		select {
		case cs := <-d.GetChanges():
			for _, change := range cs.Updated {
				found = found || change.Identifier.Name == "rook-ceph-mon-after-scan"
			}
		case <-timer.C:
			t.Fatal("post-scan Pod event was not delivered")
		}
	}
	d.setRookNamespaces(map[string]struct{}{})
	d.ensureWorkloadWatchers(ctx)
	for _, w := range watches {
		require.ErrorIs(t, w.ctx.Err(), context.Canceled)
	}
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.ensureWorkloadWatchers(ctx)
	for range workloadWatchGVKs {
		select {
		case w := <-rm.opened:
			require.NoError(t, w.ctx.Err(), "re-added namespace must own a fresh watcher")
		case <-time.After(time.Second):
			t.Fatal("re-added namespace was left without watchers")
		}
	}
}

type lateWatchRM struct {
	fakeObserver
	calls                  atomic.Int32
	entered, release       chan struct{}
	retired, replacement   *watch.RaceFreeFakeWatcher
	panicOnRetiredResponse bool
}

func (f *lateWatchRM) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	if f.calls.Add(1) == 1 {
		close(f.entered)
		<-f.release
		if f.panicOnRetiredResponse {
			panic("retired watch failed to open")
		}
		return f.retired, nil
	}
	return f.replacement, nil
}

// A watcher whose context ended while its watch call was in flight (Stop, or
// its namespace left the tracked set) must not keep, count or use the watch
// that call returns late, nor disturb the watcher that replaced it: the late
// watch is stopped at once, the gauge counts only the replacement, and it
// balances once the replacement ends. The call may also panic instead.
func TestRetiredWatchCannotEvictReplacement(t *testing.T) {
	for _, panicOnResponse := range []bool{false, true} {
		t.Run(map[bool]string{false: "late_open", true: "panic"}[panicOnResponse], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rm := &lateWatchRM{fakeObserver: fakeObserver{items: prodClusterItems()}, entered: make(chan struct{}), release: make(chan struct{}), retired: watch.NewRaceFreeFake(), replacement: watch.NewRaceFreeFake(), panicOnRetiredResponse: panicOnResponse}
				d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
				oldCtx, cancelOld := context.WithCancel(t.Context())
				newCtx, cancelNew := context.WithCancel(t.Context())
				gvk := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
				before := activeWatches(t)

				d.wg.Add(1)
				go d.startResourceWatcher(oldCtx, gvk, "rook-ceph", "", "")
				<-rm.entered
				cancelOld()
				d.wg.Add(1)
				go d.startResourceWatcher(newCtx, gvk, "rook-ceph", "", "")
				synctest.Wait()
				require.Equal(t, before+1, activeWatches(t), "the replacement is served")

				close(rm.release)
				synctest.Wait()
				require.Equal(t, !panicOnResponse, rm.retired.IsStopped(), "the late watch is stopped at once")
				require.False(t, rm.replacement.IsStopped(), "the replacement keeps running")
				require.Equal(t, before+1, activeWatches(t), "the late watch is never counted")

				cancelNew()
				d.wg.Wait()
				require.True(t, rm.replacement.IsStopped())
				require.Equal(t, before, activeWatches(t), "the gauge balances")
			})
		})
	}
}

func TestFailedDiscoveryStartRetiresItsWorkersAndCanRetry(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, d.Start(ctx), context.Canceled)
	require.False(t, d.running.Load())
	require.Nil(t, d.fullScanTicker)
	require.NoError(t, d.Start(context.Background()))
	t.Cleanup(d.Stop)
	require.True(t, d.running.Load())
}
