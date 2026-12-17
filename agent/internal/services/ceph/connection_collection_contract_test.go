package ceph

// Tests for docs/specs/ceph-connection-and-collection.md. Each names the
// criterion it proves.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// presenceRM is a cluster for the presence model. It lists and watches
// CephClusters from its live set, replaying ADDED for every live one on each
// new watch as the apiserver does, serves the per-namespace Secret, ConfigMap
// and Pod watches, and records every list and watch with its options.
type presenceRM struct {
	noAbsenceProof
	mu      sync.Mutex
	live    map[string]map[string]bool // namespace -> CephCluster UIDs
	listErr error
	cluster *fakeWatcher
	nsWatch map[string]map[string]*fakeWatcher // namespace -> kind -> current watch
	lists   []recordedRead
	watches []recordedRead
}

type recordedRead struct {
	kind string
	opts kube.ListOptions
}

func newPresenceRM() *presenceRM {
	return &presenceRM{live: map[string]map[string]bool{}, nsWatch: map[string]map[string]*fakeWatcher{}}
}

func cephClusterObject(ns, uid string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster"}}
	obj.SetNamespace(ns)
	obj.SetName("cluster-" + uid)
	obj.SetUID(types.UID(uid))
	return obj
}

// openWatcher is a fakeWatcher with room for a whole replay, closed with ctx.
func openWatcher(ctx context.Context) *fakeWatcher {
	w := &fakeWatcher{ch: make(chan watch.Event, 256)}
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return w
}

func (r *presenceRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lists = append(r.lists, recordedRead{gvk.Kind, opts})
	list := &unstructured.UnstructuredList{}
	list.SetResourceVersion("100")
	if gvk.Kind != "CephCluster" {
		return list, nil
	}
	if r.listErr != nil {
		return nil, r.listErr
	}
	for _, ns := range slices.Sorted(maps.Keys(r.live)) {
		for _, uid := range slices.Sorted(maps.Keys(r.live[ns])) {
			list.Items = append(list.Items, *cephClusterObject(ns, uid))
		}
	}
	return list, nil
}

func (r *presenceRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (watch.Interface, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.watches = append(r.watches, recordedRead{gvk.Kind, opts})
	w := openWatcher(ctx)
	if gvk.Kind == "CephCluster" {
		for _, ns := range slices.Sorted(maps.Keys(r.live)) {
			for _, uid := range slices.Sorted(maps.Keys(r.live[ns])) {
				w.Send(watch.Event{Type: watch.Added, Object: cephClusterObject(ns, uid)})
			}
		}
		r.cluster = w
		return w, nil
	}
	if r.nsWatch[opts.Namespace] == nil {
		r.nsWatch[opts.Namespace] = map[string]*fakeWatcher{}
	}
	r.nsWatch[opts.Namespace][gvk.Kind] = w
	return w, nil
}

// requireSelectedReads checks every read the manager made: CephClusters
// listed and watched cluster-wide, and per namespace only the single mon
// Secret and endpoints ConfigMap (field-selected by name, as the chart grants
// the Secret) and the Rook daemon Pods (by label).
func (r *presenceRM) requireSelectedReads(t *testing.T) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, read := range r.lists {
		switch read.kind {
		case "CephCluster":
			require.Empty(t, read.opts.Namespace)
		case "Secret":
			// The by-name reconciliation that opens each watch session.
			require.Equal(t, monSecretSelector, read.opts.FieldSelector, "the mon Secret is listed by name: %+v", read)
		case "ConfigMap":
			require.Equal(t, monEndpointsSelector, read.opts.FieldSelector, "the endpoints ConfigMap is listed by name: %+v", read)
		default:
			require.Failf(t, "unexpected list", "%+v", read)
		}
	}
	for _, read := range r.watches {
		switch read.kind {
		case "CephCluster":
			require.Equal(t, kube.ListOptions{}, read.opts, "CephClusters are watched cluster-wide, unfiltered")
		case "Secret":
			require.NotEmpty(t, read.opts.Namespace)
			require.Equal(t, "metadata.name=rook-ceph-mon", read.opts.FieldSelector, "the Secret watch selects the mon Secret alone")
			require.Empty(t, read.opts.LabelSelector)
		case "ConfigMap":
			require.NotEmpty(t, read.opts.Namespace)
			require.Equal(t, "metadata.name=rook-ceph-mon-endpoints", read.opts.FieldSelector)
			require.Empty(t, read.opts.LabelSelector)
		case "Pod":
			require.NotEmpty(t, read.opts.Namespace)
			require.Equal(t, "rook_cluster", read.opts.LabelSelector)
			require.Empty(t, read.opts.FieldSelector)
		default:
			t.Fatalf("unexpected watch of %s: %+v", read.kind, read.opts)
		}
	}
}

func monSecretObject(ns string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "rook-ceph-mon", "namespace": ns},
		"data":     map[string]any{"ceph-username": b64("client.admin"), "ceph-secret": b64("AQABCD==")},
	}}
}

func monEndpointsObject(ns, data string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "rook-ceph-mon-endpoints", "namespace": ns},
		"data":     map[string]any{"data": data},
	}}
}

// Criteria 1 and 3: a model of CephCluster presence. Random sequences of
// CephCluster events, events the watch lost, re-lists after the watch
// reconnects (some of which fail), connection-material events and late
// material events that race a teardown. After every step the namespaces the
// manager monitors, watches and holds material for are exactly those with a
// CephCluster the manager was told about, and every Kubernetes read it made
// was field- or label-selected.
func TestConnectionOnlyForNamespaceWithLiveCephCluster(t *testing.T) {
	namespaces := []string{"ns-a", "ns-b", "ns-c"}
	// covered counts the cases the sequences reached, so a model that stops
	// reaching one fails instead of passing vacuously.
	covered := map[string]int{}
	defer func() {
		for _, c := range []string{"teardown by the last DELETED", "shared namespace kept", "teardown by a re-list", "failed re-list", "late material ignored"} {
			require.Positive(t, covered[c], "no sequence reached %q", c)
		}
	}()
	for seed := range uint64(24) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 0x5eed))
				rm := newPresenceRM()
				mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				require.NoError(t, mgr.Start(ctx))
				defer func() { require.NoError(t, mgr.Stop(context.Background())) }()
				synctest.Wait()

				told := map[string]map[string]bool{} // what the manager was told
				monitored := func() []string {
					var out []string
					for ns, uids := range told {
						if len(uids) > 0 {
							out = append(out, ns)
						}
					}
					slices.Sort(out)
					return out
				}
				relist := func(listErr error) {
					rm.mu.Lock()
					rm.listErr = listErr
					current := rm.cluster
					rm.mu.Unlock()
					current.Stop()
					// The watch reconnects after its backoff (at most 60 s),
					// re-lists for the prune and replays ADDED.
					time.Sleep(2 * time.Minute)
					synctest.Wait()
					rm.mu.Lock()
					rm.listErr = nil
					before := len(monitored())
					if listErr == nil {
						told = map[string]map[string]bool{}
					} else {
						covered["failed re-list"]++
					}
					for ns, uids := range rm.live {
						for uid := range uids {
							if told[ns] == nil {
								told[ns] = map[string]bool{}
							}
							told[ns][uid] = true
						}
					}
					rm.mu.Unlock()
					if len(monitored()) < before {
						covered["teardown by a re-list"]++
					}
				}
				send := func(ev watch.Event) {
					rm.mu.Lock()
					w := rm.cluster
					rm.mu.Unlock()
					w.Send(ev)
				}
				nsWatch := func(ns, kind string) *fakeWatcher {
					rm.mu.Lock()
					defer rm.mu.Unlock()
					return rm.nsWatch[ns][kind]
				}

				for step := range 60 {
					ns := namespaces[rng.IntN(len(namespaces))]
					uid := fmt.Sprintf("%s-%d", ns, rng.IntN(2))
					live := len(told[ns]) > 0
					action := rng.IntN(9)
					switch action {
					case 0, 1: // ADDED, a replay of a known one included
						rm.mu.Lock()
						if rm.live[ns] == nil {
							rm.live[ns] = map[string]bool{}
						}
						rm.live[ns][uid] = true
						rm.mu.Unlock()
						if told[ns] == nil {
							told[ns] = map[string]bool{}
						}
						told[ns][uid] = true
						send(watch.Event{Type: watch.Added, Object: cephClusterObject(ns, uid)})
					case 2: // DELETED, of a cluster that may already be gone
						rm.mu.Lock()
						delete(rm.live[ns], uid)
						rm.mu.Unlock()
						had := len(told[ns])
						delete(told[ns], uid)
						switch {
						case had > 0 && len(told[ns]) == 0:
							covered["teardown by the last DELETED"]++
						case len(told[ns]) > 0 && len(told[ns]) < had:
							covered["shared namespace kept"]++
						}
						send(watch.Event{Type: watch.Deleted, Object: cephClusterObject(ns, uid)})
					case 3: // a DELETED the watch lost
						rm.mu.Lock()
						delete(rm.live[ns], uid)
						rm.mu.Unlock()
					case 4: // an ADDED the watch lost
						rm.mu.Lock()
						if rm.live[ns] == nil {
							rm.live[ns] = map[string]bool{}
						}
						rm.live[ns][uid] = true
						rm.mu.Unlock()
					case 5:
						relist(nil)
					case 6:
						relist(errors.New("apiserver unavailable"))
					case 7: // connection material through the namespace's watches
						if !live {
							continue
						}
						nsWatch(ns, "Secret").Send(watch.Event{Type: watch.Added, Object: monSecretObject(ns)})
						nsWatch(ns, "ConfigMap").Send(watch.Event{Type: watch.Added, Object: monEndpointsObject(ns, "10.0.0.1:6789")})
					case 8: // a material event queued behind the namespace's teardown
						if live {
							continue
						}
						covered["late material ignored"]++
						mgr.updateCreds(context.Background(), ns, "client.admin", "AQABCD==")
						mgr.updateMonHosts(context.Background(), ns, []string{"10.0.0.1:6789"})
					}
					synctest.Wait()

					want := monitored()
					got := mgr.Namespaces()
					slices.Sort(got)
					require.ElementsMatch(t, want, got, "step %d (action %d on %s): monitored namespaces", step, action, ns)
					mgr.mu.RLock()
					watched := slices.Sorted(maps.Keys(mgr.nsWatchers))
					present := map[string]map[string]bool{}
					for n, uids := range mgr.nsCephClusters {
						present[n] = map[string]bool{}
						for u := range uids {
							present[n][u] = true
						}
					}
					mgr.mu.RUnlock()
					require.ElementsMatch(t, want, watched, "step %d: watched namespaces", step)
					for _, n := range namespaces {
						if len(told[n]) == 0 {
							require.NotContains(t, present, n, "step %d: presence of a namespace with no CephCluster", step)
							_, ok := mgr.GetConnInfo(n)
							require.False(t, ok, "step %d: material for %s, which hosts no CephCluster", step, n)
							continue
						}
						require.Equal(t, told[n], present[n], "step %d: CephCluster identities of %s", step, n)
					}
				}
				rm.requireSelectedReads(t)
			})
		})
	}
}

// runEvents feeds one event to a namespace event loop through a fake watch
// that ends after it.
func runEvents(loop func(context.Context, string, watch.Interface), ns string, events ...watch.Event) {
	w := watch.NewRaceFreeFake()
	for _, ev := range events {
		w.Action(ev.Type, ev.Object)
	}
	w.Stop()
	loop(context.Background(), ns, w)
}

// Criteria 5 and 15: material that cannot be used (a deleted or unparsable
// Secret, deleted endpoints or endpoints without a monitor) leaves the
// namespace monitored but not collectable. The event nudges no collect, the
// parse error is counted, and the periodic collect skips it without a failed
// collect or a dial. A nudge that does not look at the material (a daemon Pod
// event, a Rook CR patch) still runs a collect through the collector's run
// loop: it fails with "no Ceph connection material" at Warn, dials nothing,
// drops the cached connection and leaves the resync owed; the diagnostic
// collect fails the same way. The periodic pass and each failed collect read
// it unreachable (not_ready, criterion 12). Usable material again makes it
// collectable with one nudge and a fresh connection, which reads it
// reachable.
func TestUnusableMaterialIsNotCollectable(t *testing.T) {
	const ns = "rook-ceph"
	secret := func(data map[string]any) *unstructured.Unstructured {
		obj := monSecretObject(ns)
		obj.Object["data"] = data
		return obj
	}
	for _, tc := range []struct {
		name   string
		spoil  func(*CephConnManager)
		reason string
	}{
		{"Secret deleted", func(m *CephConnManager) {
			runEvents(m.runSecretEvents, ns, watch.Event{Type: watch.Deleted, Object: monSecretObject(ns)})
		}, ""},
		{"Secret value not base64", func(m *CephConnManager) {
			runEvents(m.runSecretEvents, ns, watch.Event{Type: watch.Modified, Object: secret(map[string]any{"ceph-username": b64("client.admin"), "ceph-secret": "!!!"})})
		}, "secret/parse_failed"},
		{"Secret without its key", func(m *CephConnManager) {
			runEvents(m.runSecretEvents, ns, watch.Event{Type: watch.Modified, Object: secret(map[string]any{"ceph-username": b64("client.admin")})})
		}, "secret/parse_failed"},
		{"Secret with an empty user", func(m *CephConnManager) {
			runEvents(m.runSecretEvents, ns, watch.Event{Type: watch.Modified, Object: secret(map[string]any{"ceph-username": b64(" "), "ceph-secret": b64("AQABCD==")})})
		}, "secret/parse_failed"},
		{"endpoints deleted", func(m *CephConnManager) {
			runEvents(m.runConfigMapEvents, ns, watch.Event{Type: watch.Deleted, Object: monEndpointsObject(ns, "10.0.0.1:6789")})
		}, ""},
		{"endpoints without a monitor", func(m *CephConnManager) {
			runEvents(m.runConfigMapEvents, ns, watch.Event{Type: watch.Modified, Object: monEndpointsObject(ns, " , ")})
		}, "configmap/empty_mon_endpoints"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				collector, mgr, connects, closes, _ := newConnCacheHarness(t, ns)
				t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
				mgr.logger, collector.logger = quietLogger(), quietLogger()
				var reader *metricstest.Gatherer
				mgr.mc, reader = newReaderCollector(t)
				mgr.addCephClusterPresence(ns, "uid-1")
				_, err := collector.Collect(ctx, ns)
				require.NoError(t, err)
				require.EqualValues(t, 1, connects.Load())
				require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 1}, collector.Connectivity().Snapshot())

				tc.spoil(mgr)
				require.Contains(t, mgr.Namespaces(), ns, "a namespace that hosts a CephCluster stays monitored")
				require.NotContains(t, mgr.CollectableNamespaces(), ns)
				require.Empty(t, mgr.takeUpdates(), "unusable material nudges no collect")
				if parseErrors := readCephManagerMetrics(t, reader).parseErrors; tc.reason != "" {
					require.Equal(t, map[string]int64{tc.reason: 1}, parseErrors)
				} else {
					require.Empty(t, parseErrors)
				}

				var logs bytes.Buffer
				auto := NewCephAutoCollector(mgr, collector, slog.New(slog.NewJSONHandler(&logs, nil)), time.Minute, 512)
				failedCollects := func() int {
					return strings.Count(logs.String(), `"level":"WARN","msg":"error collecting ceph state"`)
				}
				auto.ForceFullRescan()
				auto.collectAll(ctx)
				require.Empty(t, drainChanges(auto), "the periodic collect skips it")
				require.Zero(t, failedCollects(), "which is not a failed collect")
				require.EqualValues(t, 1, connects.Load(), "nothing dials it")
				require.Zero(t, closes.Load())
				require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 0}, collector.Connectivity().Snapshot(), "the periodic pass reads it unreachable")

				// A daemon Pod event, then a Rook CR patch, nudge a collect
				// without looking at the material.
				runCtx, stopRun := context.WithCancel(ctx)
				auto.updates = mgr.Updates()
				ran := make(chan struct{})
				go func() {
					defer close(ran)
					auto.run(runCtx)
				}()
				pods := openWatcher(runCtx)
				go mgr.runPodEvents(runCtx, ns, pods)
				pod := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "rook-ceph-mon-a-0", "namespace": ns}}}
				pods.Send(watch.Event{Type: watch.Modified, Object: pod})
				time.Sleep(mgr.podNudgeDelay)
				synctest.Wait()
				require.Equal(t, 1, failedCollects(), "the Pod event's nudged collect fails")
				require.Equal(t, 1, strings.Count(logs.String(), "no Ceph connection material for namespace: "+ns))
				require.EqualValues(t, 1, closes.Load(), "and drops the cached connection")
				mgr.RefreshAfterMutation(ns)
				synctest.Wait()
				require.Equal(t, 2, failedCollects(), "so does the Rook CR patch's")
				stopRun()
				<-ran
				require.EqualValues(t, 1, connects.Load(), "the nudged collects dial nothing")
				require.EqualValues(t, 1, closes.Load())
				require.True(t, auto.resyncOwed(ns), "the namespace keeps owing its resync")
				require.Empty(t, drainChanges(auto))

				_, err = collector.Collect(ctx, ns)
				require.ErrorContains(t, err, "no Ceph connection material", "the diagnostic collect fails too")

				require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 0}, collector.Connectivity().Snapshot(), "and so do the failed collects")

				runEvents(mgr.runSecretEvents, ns, watch.Event{Type: watch.Modified, Object: monSecretObject(ns)})
				nudges := len(mgr.takeUpdates())
				runEvents(mgr.runConfigMapEvents, ns, watch.Event{Type: watch.Modified, Object: monEndpointsObject(ns, "10.0.0.1:6789")})
				nudges += len(mgr.takeUpdates())
				require.Equal(t, []string{ns}, mgr.CollectableNamespaces())
				require.Equal(t, 1, nudges, "usable material again nudges one collect")
				_, err = collector.Collect(ctx, ns)
				require.NoError(t, err)
				require.EqualValues(t, 2, connects.Load(), "and the collect dials it again")
				require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 1}, collector.Connectivity().Snapshot(), "which reads it reachable")
			})
		})
	}
}

// Criteria 6 and 7: the connection manager and the collector read the same
// definition of a material change: the sorted monitor hosts, the user, the
// key or the cluster name. For every combination, the manager logs a change
// once per event at Info and counts it, nudges a collect, and the next collect
// redials, exactly when one of them differs; a replay or a reordered endpoint
// list does none of it. No log line carries the key.
func TestMaterialChangeHasOneDefinition(t *testing.T) {
	const ns = "rook-ceph"
	const changedMsg = `"msg":"Ceph connection material changed"`
	base := struct{ endpoints, user, key, cluster string }{"a=10.0.0.1:6789,b=10.0.0.2:6789", "client.admin", "AQABCDoldkey==", "rook-ceph"}
	for mask := range 32 {
		hosts, user, key, cluster, reorder := mask&1 != 0, mask&2 != 0, mask&4 != 0, mask&8 != 0, mask&16 != 0
		if hosts && reorder {
			continue
		}
		name := fmt.Sprintf("hosts=%v user=%v key=%v cluster=%v reorder=%v", hosts, user, key, cluster, reorder)
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			collector, mgr, connects, closes, _ := newConnCacheHarness(t, ns)
			t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
			mgr.logger, collector.logger = logger, logger
			var reader *metricstest.Gatherer
			mgr.mc, reader = newReaderCollector(t)
			mgr.mu.Lock()
			delete(mgr.conns, ns)
			mgr.mu.Unlock()
			mgr.addCephClusterPresence(ns, "uid-1")
			// apply sends the three events and counts the nudges each one made.
			nudges := 0
			apply := func(endpoints, user, key, cluster string) {
				for _, event := range []func(){
					func() { mgr.updateMonHosts(ctx, ns, parseMonEndpoints(monEndpointsObject(ns, endpoints))) },
					func() { mgr.updateCreds(ctx, ns, user, key) },
					func() { mgr.updateClusterName(ctx, ns, cluster) },
				} {
					event()
					nudges += len(mgr.takeUpdates())
				}
			}
			apply(base.endpoints, base.user, base.key, base.cluster)
			_, err := collector.Collect(ctx, ns)
			require.NoError(t, err)
			nudges = 0
			logs.Reset()
			updatesBefore := readCephManagerMetrics(t, reader).connUpdates
			require.EqualValues(t, 1, connects.Load())

			next := base
			switch {
			case hosts:
				next.endpoints = "a=10.0.0.1:6789,c=10.0.0.3:6789"
			case reorder:
				next.endpoints = "b=10.0.0.2:6789,a=10.0.0.1:6789"
			}
			if user {
				next.user = "client.rook"
			}
			if key {
				next.key = "AQABCDnewkey=="
			}
			if cluster {
				next.cluster = "other-cluster"
			}
			apply(next.endpoints, next.user, next.key, next.cluster)
			_, err = collector.Collect(ctx, ns)
			require.NoError(t, err)

			changed := hosts || user || key || cluster
			events := 0
			for _, field := range []bool{hosts, user || key, cluster} {
				if field {
					events++
				}
			}
			require.Equal(t, events, strings.Count(logs.String(), changedMsg), "one Info line per event that changed the material")
			require.EqualValues(t, events, readCephManagerMetrics(t, reader).connUpdates-updatesBefore, "one count per event that changed the material")
			require.Equal(t, events, nudges, "one nudge per event that changed the material")
			redialed := connects.Load() == 2
			require.Equal(t, changed, redialed, "the collector redials exactly when the material changed")
			require.Equal(t, changed, closes.Load() == 1)
			for _, secret := range []string{base.key, next.key} {
				require.NotContains(t, logs.String(), secret, "a log line carries the key")
			}
		})
	}
}

// Criterion 14: daemon Pod events coalesce per namespace. A burst arms one
// nudge per namespace, delivered 2 s after the burst's first event; one
// namespace's burst neither suppresses nor delays another's; an event after
// the nudge arms the next one; and a namespace torn down before its nudge
// fires gets none.
func TestNudgesCoalescePerNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestConnManager(newTestDependencies(), nil, quietLogger())
		require.Equal(t, 2*time.Second, mgr.podNudgeDelay)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		watchers := map[string]*fakeWatcher{}
		for _, ns := range []string{"ns-a", "ns-b"} {
			watchers[ns] = openWatcher(ctx)
			go mgr.runPodEvents(ctx, ns, watchers[ns])
		}
		pod := func(ns string) watch.Event {
			obj := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "rook-ceph-osd-0", "namespace": ns}}}
			return watch.Event{Type: watch.Modified, Object: obj}
		}
		nudged := func() []string {
			synctest.Wait()
			return mgr.takeUpdates()
		}

		// Bursts in both namespaces over 1 s, ns-b starting 500 ms later.
		start := time.Now()
		for i := range 3 {
			watchers["ns-a"].Send(pod("ns-a"))
			if i > 0 {
				watchers["ns-b"].Send(pod("ns-b"))
				watchers["ns-b"].Send(pod("ns-b"))
			}
			time.Sleep(500 * time.Millisecond)
		}
		time.Sleep(2*time.Second - time.Since(start) - time.Nanosecond)
		require.Empty(t, nudged(), "no nudge before 2 s")
		time.Sleep(time.Nanosecond)
		require.Equal(t, []string{"ns-a"}, nudged(), "one nudge for ns-a's burst")
		time.Sleep(500 * time.Millisecond)
		require.Equal(t, []string{"ns-b"}, nudged(), "one nudge for ns-b's burst, 2 s after its first event")

		// An event after the nudge arms the next one.
		watchers["ns-a"].Send(pod("ns-a"))
		time.Sleep(2 * time.Second)
		require.Equal(t, []string{"ns-a"}, nudged())

		// A namespace torn down before its nudge fires gets none.
		watchers["ns-b"].Send(pod("ns-b"))
		synctest.Wait()
		mgr.stopNamespaceWatchers("ns-b")
		time.Sleep(time.Minute)
		require.Empty(t, nudged())
		require.Empty(t, mgr.podNudges)
	})
}

// Criterion 23 (inventory): a full scan in which every read succeeded emits
// exactly one change for every resource of agentwire's RADOS table, one whole
// generation for the PG inventory, and nothing outside the table; tagged
// "_refresh" when the resource did not change since it was last queued. An
// incremental collect of an unchanged cluster emits nothing.
func TestFullScanEmitsExactlyOneChangePerRadosResource(t *testing.T) {
	ctx := context.Background()
	fsid := uuid.NewString()
	collector, client := censusHarness(t, osdDumpJSON(100, fsid, map[int]string{0: uuid.NewString(), 1: uuid.NewString()}))
	mock := client.mockCephClient
	mock.monByPrefix["status"] = []byte(fmt.Sprintf(`{"fsid":%q}`, fsid))
	mock.monByPrefix["fsid"] = fsidReply(fsid)
	mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"active+clean","acting":[0,1],"up":[0,1]},{"pgid":"1.1","state":"active+clean","acting":[1,0],"up":[1,0]}]}`)
	mock.monByPrefix["progress json"] = []byte(`{"events":[]}`)
	mock.rbdInv = &RBDPoolInventory{Pool: "rbd"}
	require.True(t, collector.walkSnapshots(ctx, "ns-a"), "the walk publishes an inventory for the collects to ship")
	require.True(t, collector.observeMirroring(ctx, "ns-a"), "the mirroring loop publishes an observation for the collects to ship")
	auto := NewCephAutoCollector(mgrOf(collector), collector, quietLogger(), time.Minute, 512)

	check := func(t *testing.T, changes []CephResourceChange, scanType string) {
		t.Helper()
		got := map[string][]CephResourceChange{}
		for _, ch := range changes {
			got[ch.Resource] = append(got[ch.Resource], ch)
		}
		for _, r := range agentwire.RadosResources() {
			emitted := got[r.Name]
			delete(got, r.Name)
			if r.Separate {
				require.NotEmpty(t, emitted, "%s: the PG inventory is emitted", r.Name)
				var first struct {
					Generation string `json:"generation"`
					Parts      int    `json:"parts"`
				}
				require.NoError(t, json.Unmarshal(emitted[0].Payload, &first))
				require.Len(t, emitted, first.Parts, "%s: one whole generation", r.Name)
				for _, part := range emitted {
					require.Contains(t, string(part.Payload), first.Generation)
					require.Equal(t, scanType, part.ScanType, r.Name)
				}
				continue
			}
			require.Len(t, emitted, 1, "%s: exactly one change", r.Name)
			require.Equal(t, scanType, emitted[0].ScanType, r.Name)
			require.Equal(t, "UPDATED", emitted[0].ChangeType, r.Name)
		}
		require.Empty(t, got, "a change for a resource outside the RADOS table")
	}

	auto.collectNamespace(ctx, "ns-a")
	check(t, drainChanges(auto), "full_ceph")
	auto.collectNamespace(ctx, "ns-a")
	require.Empty(t, drainChanges(auto), "an incremental collect of an unchanged cluster emits nothing")
	auto.ForceFullRescan()
	auto.collectNamespace(ctx, "ns-a")
	check(t, drainChanges(auto), "full_ceph_refresh")
}
