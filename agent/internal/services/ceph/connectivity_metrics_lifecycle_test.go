package ceph

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

func assertCurrentNamespaceReadings(t *testing.T, g *metricstest.Gatherer, wantNamespace string) {
	t.Helper()
	wantCount := 0
	if wantNamespace != "" {
		wantCount = 1
	}
	for _, name := range []string{"cefiro_storage_agent_ceph_connectivity_up", "cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds"} {
		series := g.Series(name)
		for _, s := range series {
			if wantNamespace == "" || s.Labels["namespace"] != wantNamespace {
				t.Errorf("%s exports stale namespace %q, want %q", name, s.Labels["namespace"], wantNamespace)
			}
		}
		if len(series) != wantCount {
			t.Errorf("%s has %d current namespace readings, want %d", name, len(series), wantCount)
		}
	}
}

// Spec: ceph-connection-and-collection.md criterion 12. The periodic pass
// removes the current-state series and the reading of every namespace that
// is no longer monitored, a namespace that never had a reading included, and
// readiness counts only monitored namespaces before it runs.
func TestConnectivityMetricsPruneRemovedAndNeverCheckedNamespaces(t *testing.T) {
	ctx := context.Background()
	collector, g := metricstest.New(t)
	deps := newTestDependencies()
	deps.clientFactory = func(info CephConnInfo) CephClient { return newMockCephClient(info).withDefaultCollectResponses() }
	mgr := mgrWithConnInfoDeps(deps, readyConnInfo("live"))
	state := collectorFor(mgr, quietLogger(), time.Minute, WithConnectivityMetrics(collector))
	t.Cleanup(func() { _ = state.CloseConnections(ctx) })
	auto := NewCephAutoCollector(mgr, state, quietLogger(), time.Hour, 64)
	state.connectivity.up["gone"] = true
	collector.RecordCephConnectivityStatus(ctx, "gone", true)
	collector.RecordCephLastUpdate(ctx, "gone", 123)
	collector.RecordCephLastUpdate(ctx, "never-checked", 123)
	collector.RecordCephLastUpdate(ctx, "live", 456)
	auto.collectAll(ctx)
	assertCurrentNamespaceReadings(t, g, "live")

	mgr.mu.Lock()
	delete(mgr.conns, "live")
	mgr.mu.Unlock()
	// Readiness must not count a removed namespace while waiting for the next
	// periodic pass to reconcile its stored metrics/results.
	if snapshot := state.Connectivity().Snapshot(); snapshot.Monitored != 0 || snapshot.Connected != 0 {
		t.Fatalf("snapshot counted a namespace that is no longer monitored: %+v", snapshot)
	}
	auto.collectAll(ctx)
	assertCurrentNamespaceReadings(t, g, "")
}

// hookedClient runs a hook before its Connect, each MonCommand or each RBD
// pool inventory, then delegates.
type hookedClient struct {
	CephClient
	onConnect, onCommand, onRBD func()
}

func (c *hookedClient) Connect(ctx context.Context) error {
	if c.onConnect != nil {
		c.onConnect()
	}
	return c.CephClient.Connect(ctx)
}

func (c *hookedClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	if c.onCommand != nil {
		c.onCommand()
	}
	return c.CephClient.MonCommand(ctx, args)
}

func (c *hookedClient) RBDPoolInventory(ctx context.Context, pool string) (*RBDPoolInventory, error) {
	if c.onRBD != nil {
		c.onRBD()
	}
	return c.CephClient.RBDPoolInventory(ctx, pool)
}

// Spec: ceph-connection-and-collection.md criterion 12. A namespace removed
// while its collect runs keeps no reading and no current-state series once
// the pass is over: removed before the reading, it gets none; removed after
// it (in the RBD inventory, which follows the reading), the pass's closing
// retain drops it.
func TestConnectivityReadingDoesNotRestoreRemovedNamespace(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook func(c *hookedClient, remove func())
	}{
		{"removed in the dial", func(c *hookedClient, remove func()) { c.onConnect = remove }},
		{"removed after the reading", func(c *hookedClient, remove func()) { c.onRBD = remove }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			collector, g := metricstest.New(t)
			const ns = "gone-during-collect"
			deps := newTestDependencies()
			mgr := mgrWithConnInfoDeps(deps, readyConnInfo(ns))
			deps.clientFactory = func(info CephConnInfo) CephClient {
				c := &hookedClient{CephClient: newMockCephClient(info).withDefaultCollectResponses()}
				tc.hook(c, func() {
					mgr.mu.Lock()
					delete(mgr.conns, info.Namespace)
					mgr.mu.Unlock()
				})
				return c
			}
			state := collectorFor(mgr, quietLogger(), time.Minute, WithConnectivityMetrics(collector))
			t.Cleanup(func() { _ = state.CloseConnections(ctx) })
			collector.RecordCephLastUpdate(ctx, ns, 123)
			NewCephAutoCollector(mgr, state, quietLogger(), time.Hour, 64).collectAll(ctx)
			assertCurrentNamespaceReadings(t, g, "")
			if _, recorded := reading(state.Connectivity(), ns); recorded {
				t.Fatal("a late reading restored a removed namespace")
			}
			if snapshot := state.Connectivity().Snapshot(); snapshot.Monitored != 0 || snapshot.Connected != 0 {
				t.Fatalf("late connectivity result restored a removed namespace: %+v", snapshot)
			}
		})
	}
}
