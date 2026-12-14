package ceph

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/watch"
)

// Criterion 8 (ceph-connection-and-collection): each of a namespace's watches
// has its own lifetime. The apiserver closing the Pod watch reconnects the
// Pod watch alone, at once after a long session, and neither restarts (so
// replays) the Secret and ConfigMap watches nor stops them reading.
func TestPodWatchEndDoesNotRestartSecretWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		rm := newPresenceRM()
		rm.live[ns] = map[string]bool{"uid-1": true}
		mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, mgr.Start(ctx))
		defer func() { require.NoError(t, mgr.Stop(context.Background())) }()
		synctest.Wait()
		opened := func() map[string]int {
			rm.mu.Lock()
			defer rm.mu.Unlock()
			n := map[string]int{}
			for _, w := range rm.watches {
				if w.opts.Namespace == ns {
					n[w.kind]++
				}
			}
			return n
		}
		require.Equal(t, map[string]int{"Secret": 1, "ConfigMap": 1, "Pod": 1}, opened())
		rm.mu.Lock()
		secret, pod := rm.nsWatch[ns]["Secret"], rm.nsWatch[ns]["Pod"]
		rm.mu.Unlock()

		time.Sleep(time.Hour)
		pod.Stop()
		synctest.Wait()
		require.Equal(t, map[string]int{"Secret": 1, "ConfigMap": 1, "Pod": 2}, opened(), "only the Pod watch reconnects, at once")
		secret.Send(watch.Event{Type: watch.Modified, Object: monSecretObject(ns)})
		synctest.Wait()
		info, ok := mgr.GetConnInfo(ns)
		require.True(t, ok)
		require.Equal(t, "client.admin", info.Username, "the Secret watch still reads")
	})
}

// Criterion 8: a namespace watch that cannot be opened retries on its own
// backoff and keeps none of the others from opening and reading: they open
// once and stay open. Each open watch counts as active until it ends, and
// every count is undone.
func TestNamespaceWatchesOpenIndependently(t *testing.T) {
	for name, tc := range map[string]struct {
		configure func(*clusterEventRM)
		active    int
	}{
		"every watch fails":         {func(rm *clusterEventRM) { rm.failAllWatches = true }, 0},
		"the ConfigMap watch fails": {func(rm *clusterEventRM) { rm.failConfigMapWatch = true }, 2},
		"the Pod watch fails":       {func(rm *clusterEventRM) { rm.failPodWatch = true }, 2},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rm := newClusterEventRM(tc.configure)
				mc, reader := newReaderCollector(t)
				mgr := newTestConnManager(newTestDependencies(), rm, quietLogger(), WithCephMetricsCollector(mc))
				active := func() int64 { return readCephManagerMetrics(t, reader).watchersActive }
				ctx, cancel := context.WithCancel(context.Background())
				mgr.wg.Add(1)
				done := make(chan struct{})
				go func() {
					defer close(done)
					mgr.runNamespaceWatchers(ctx, "rook")
				}()
				stop := func() {
					cancel()
					<-done
				}
				defer stop()
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				require.EqualValues(t, tc.active, active(), "the watches that opened are active")
				rm.mu.Lock()
				secretOpens := rm.secretWatchCalls["rook"]
				rm.mu.Unlock()
				if tc.active > 0 {
					require.Equal(t, 1, secretOpens, "the Secret watch opened once and was never restarted")
				}
				stop()
				require.Zero(t, active(), "every active count is undone")
			})
		})
	}
}

// Criterion 8: every watch loop (watchLoop, shared by the CephCluster watch
// and a namespace's watches) grows its backoff on failed opens and on
// sessions shorter than the first step, and a longer session reconnects at
// once and resets it. Opens fail three times (waits of 2, 4 and 8 s), a
// session lasts 5 s, shorter than the 16 s the backoff reached, and the next
// one ends at once.
func TestWatchLoopResetsAfterALongSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestConnManager(newTestDependencies(), nil, quietLogger())
		mgr.dependencies.jitter = func(d time.Duration) time.Duration { return d }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		start := time.Now()
		var opens []time.Duration
		sessions := []time.Duration{5 * time.Second, 0}
		done := make(chan struct{})
		go func() {
			defer close(done)
			mgr.watchLoop(ctx, watchSession{
				kind: "Test",
				open: func(context.Context) (watch.Interface, error) {
					opens = append(opens, time.Since(start))
					if len(opens) <= 3 {
						return nil, errors.New("refused")
					}
					if len(opens) == 6 {
						cancel()
					}
					return watch.NewFake(), nil
				},
				consume: func(ctx context.Context, _ watch.Interface) {
					if len(sessions) == 0 {
						<-ctx.Done()
						return
					}
					time.Sleep(sessions[0])
					sessions = sessions[1:]
				},
			})
		}()
		<-done
		require.Equal(t, []time.Duration{0, 2 * time.Second, 6 * time.Second, 14 * time.Second, 19 * time.Second, 21 * time.Second}, opens,
			"after the 5 s session the loop reopens at once; the next, ended at once, waits the first step again")
	})
}
