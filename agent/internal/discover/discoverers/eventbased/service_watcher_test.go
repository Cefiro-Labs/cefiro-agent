package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// requireBackoffGaps asserts the spacing of a watcher's attempts in fake time:
// the wait after the n-th failure starts at initial, doubles up to maximum and
// is jittered down by at most a quarter (retry.JitterDelay), so a watcher never
// hot-loops and never waits past its ceiling.
func requireBackoffGaps(t *testing.T, times []time.Time, initial, maximum time.Duration) {
	t.Helper()
	require.GreaterOrEqual(t, len(times), 3, "need at least two gaps")
	ceiling := initial
	for i := 1; i < len(times); i++ {
		gap := times[i].Sub(times[i-1])
		require.LessOrEqual(t, gap, ceiling, "wait %d is past its ceiling", i)
		require.GreaterOrEqual(t, gap, ceiling*3/4, "wait %d is shorter than the jittered backoff", i)
		ceiling = min(ceiling*2, maximum)
	}
}

func TestStartResourceWatcher_AllEventBranches(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "pool", "namespace": "rook-ceph", "resourceVersion": "9"},
	}}

	t.Run("watch error reconnects", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &watchScriptRM{
				events: []watch.Event{
					{Type: watch.Added, Object: obj},
					{Type: watch.Deleted, Object: obj},
					// Real ERROR events arrive as *metav1.Status (the dynamic client's
					// decoder resolves v1.Status via its typed scheme), NOT as
					// unstructured — the handler must reconnect on this exact shape.
					{Type: watch.Error, Object: &metav1.Status{Status: "Failure", Reason: metav1.StatusReasonExpired, Message: "too old resource version"}},
				},
			}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
				config.DiscoveryConfig{WatchInitialDelay: time.Millisecond, WatchMaxDelay: 2 * time.Millisecond})
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()
			d.wg.Add(1)
			go d.startResourceWatcher(ctx, schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPool"}, "", "", "")
			<-ctx.Done()
			d.wg.Wait()
			if rm.attempts.Load() < 2 {
				t.Fatalf("expected reconnect after watch.Error, got %d attempts", rm.attempts.Load())
			}
			// The Expired error discarded the resume point: the reconnection starts
			// from now, not from the version of the Added event (9), and queues the
			// full scan that reconciles the gap.
			require.True(t, rm.options[1].StartFromNow)
			require.Empty(t, rm.options[1].ResourceVersion)
			require.Equal(t, 1, queuedScans(d), "triggers coalesce into one queued scan")
		})
	})

	t.Run("nil and non-unstructured events are skipped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// A Pod event emits its own row (a Ceph CR's Added queues a scan
			// instead), so the one valid event is observable as one ChangeSet.
			pod := &unstructured.Unstructured{Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "rook-ceph-mon-a", "namespace": "rook-ceph", "resourceVersion": "9"},
			}}
			rm := &watchScriptRM{
				events: []watch.Event{
					{Type: watch.Added, Object: nil},
					{Type: watch.Modified, Object: &metav1.Status{Status: "Failure"}},
					{Type: watch.Added, Object: pod},
				},
			}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
				config.DiscoveryConfig{WatchInitialDelay: time.Millisecond, WatchMaxDelay: 2 * time.Millisecond})
			ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
			defer cancel()
			d.wg.Add(1)
			go d.startResourceWatcher(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, "rook-ceph", "", "")
			<-ctx.Done()
			d.wg.Wait()
			sets := drainChanges(d)
			if len(sets) != 1 || len(sets[0].Updated) != 1 || sets[0].Updated[0].Identifier != (core.ResourceIdentifier{Kind: "Pod", Name: "rook-ceph-mon-a", Namespace: "rook-ceph"}) {
				t.Fatalf("expected one ChangeSet carrying the valid Pod, got %d sets: %+v", len(sets), sets)
			}
		})
	})

	t.Run("non-CRD watch error retries until cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &watchScriptRM{
				script: []func() (watch.Interface, error){
					func() (watch.Interface, error) { return nil, errors.New("apiserver unavailable") },
					func() (watch.Interface, error) { return nil, errors.New("still down") },
				},
			}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
				config.DiscoveryConfig{WatchInitialDelay: 5 * time.Millisecond, WatchMaxDelay: 10 * time.Millisecond})
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			d.wg.Add(1)
			go d.startResourceWatcher(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, "", "", "")
			<-ctx.Done()
			d.wg.Wait()
			if rm.attempts.Load() < 2 {
				t.Fatalf("expected retry after watch error, got %d attempts", rm.attempts.Load())
			}
			// Two failures, then watches that live to the end: the gaps of the
			// failures follow the backoff, and nothing hot-loops.
			require.LessOrEqual(t, rm.attempts.Load(), int32(10))
			requireBackoffGaps(t, rm.times[:3], 5*time.Millisecond, 10*time.Millisecond)
		})
	})

	t.Run("ctx cancelled during watch retry wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &watchScriptRM{
				script: []func() (watch.Interface, error){
					func() (watch.Interface, error) { return nil, errors.New("apiserver unavailable") },
				},
			}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
				config.DiscoveryConfig{WatchInitialDelay: 50 * time.Millisecond, WatchMaxDelay: 50 * time.Millisecond})
			ctx, cancel := context.WithCancel(context.Background())
			d.wg.Add(1)
			go d.startResourceWatcher(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, "", "", "")
			time.Sleep(5 * time.Millisecond)
			cancel()
			d.wg.Wait()
		})
	})
}

func TestStartResourceWatcher_CRDRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &crdRetryRM{}
		var logs syncBuffer
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(&logs, nil)), config.DiscoveryConfig{
			WatchInitialDelay: 5 * time.Millisecond,
			WatchMaxDelay:     20 * time.Millisecond,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		d.wg.Add(1)
		go d.startResourceWatcher(ctx, schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}, "", "", "")
		<-ctx.Done()
		d.wg.Wait()
		if rm.n.Load() < 2 {
			t.Fatalf("expected CRD retry, got %d attempts", rm.n.Load())
		}
		// Waits double from 5 ms to the 20 ms ceiling, jittered down by a quarter
		// at most: 150 ms holds at most a dozen attempts, so it never hot-loops.
		require.LessOrEqual(t, rm.n.Load(), int32(12))
		require.NotContains(t, logs.String(), "level=ERROR", "a CRD that is not installed yet is retried quietly")
	})
}

// activeWatches is cefiro_storage_agent_discover_watchers_active as a scrape reads it.
func activeWatches(t *testing.T) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == "cefiro_storage_agent_discover_watchers_active" {
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("cefiro_storage_agent_discover_watchers_active is not registered")
	return 0
}

// openedWatchesRM records every watch it opens; none ever emits.
type openedWatchesRM struct {
	fakeObserver
	mu     sync.Mutex
	opened []*watch.RaceFreeFakeWatcher
}

func (o *openedWatchesRM) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	w := watch.NewRaceFreeFake()
	o.opened = append(o.opened, w)
	return w, nil
}

func (o *openedWatchesRM) watches() []*watch.RaceFreeFakeWatcher {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]*watch.RaceFreeFakeWatcher(nil), o.opened...)
}

// Stop returns only after every watcher goroutine ended, and each one stopped
// its own watch on the way out: no registry stops them for it. The gauge of
// established watches counts each one while it runs and returns to where it
// was. The synctest bubble fails the test if Stop leaves any goroutine of the
// discoverer behind.
func TestStopLeavesNoWatcherGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &openedWatchesRM{fakeObserver: fakeObserver{items: prodClusterItems()}}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Hour})
		before := activeWatches(t)
		require.NoError(t, d.Start(t.Context()))
		synctest.Wait() // every watcher connected and waits for events
		opened := rm.watches()
		require.Len(t, opened, len(watchTargets())+len(workloadWatchGVKs), "the static watchers and rook-ceph's workload watchers")
		require.Equal(t, before+float64(len(opened)), activeWatches(t))

		d.Stop()
		for _, w := range opened {
			require.True(t, w.IsStopped(), "every watch is stopped by the goroutine that served it")
		}
		require.Equal(t, before, activeWatches(t), "the gauge balances")
	})
}
