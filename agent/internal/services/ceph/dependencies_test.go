package ceph

import (
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
)

// testDependencies are a manager's timing fields plus the client factory the
// test wires into the executor and the collector built over that manager
// (adminFor, collectorFor): production wires them in cmd/server.
type testDependencies struct {
	*managerDependencies
	clientFactory ClientFactory
}

func newTestDependencies() *testDependencies {
	return &testDependencies{managerDependencies: newManagerDependencies()}
}

// testWiring is what adminFor and collectorFor share for one manager: its
// factory and the snapshot epochs of its executor and collector.
type testWiring struct {
	deps   *testDependencies
	epochs *SnapshotEpochs
}

var testWirings sync.Map // *CephConnManager -> *testWiring

func newTestConnManager(deps *testDependencies, rm kube.ResourceObserver, logger *slog.Logger, opts ...CephConnManagerOption) *CephConnManager {
	m := NewCephConnManager(rm, logger, opts...)
	m.dependencies = deps.managerDependencies
	testWirings.Store(m, &testWiring{deps: deps, epochs: NewSnapshotEpochs()})
	return m
}

func wiringOf(m *CephConnManager) *testWiring {
	if m == nil {
		m = newTestConnManager(newTestDependencies(), nil, nil)
	}
	w, _ := testWirings.LoadOrStore(m, &testWiring{deps: newTestDependencies(), epochs: NewSnapshotEpochs()})
	return w.(*testWiring)
}

// factoryOf is the manager's test factory, read when a client is built so a
// test may set it after building the manager. Unset, it builds no client.
func factoryOf(m *CephConnManager) ClientFactory {
	w := wiringOf(m)
	return func(info CephConnInfo) CephAdminClient {
		if w.deps.clientFactory == nil {
			return nil
		}
		return w.deps.clientFactory(info)
	}
}

func epochsOf(m *CephConnManager) *SnapshotEpochs { return wiringOf(m).epochs }

// adminFor is the admin executor over mgr's material and nudges.
func adminFor(mgr *CephConnManager) *AdminExecutor {
	return NewAdminExecutor(mgr, factoryOf(mgr), mgr, epochsOf(mgr))
}

// collectorFor is the state collector over mgr's material; a nil mgr is a
// manager that knows no namespace.
func collectorFor(mgr *CephConnManager, logger *slog.Logger, timeout time.Duration, opts ...CephStateCollectorOption) *CephStateCollector {
	if mgr == nil {
		mgr = newTestConnManager(newTestDependencies(), nil, nil)
	}
	var nodes NodeLister
	if mgr.rm != nil {
		nodes = mgr.rm
	}
	c := NewCephStateCollector(mgr, nodes, factoryOf(mgr), epochsOf(mgr), logger, timeout, opts...)
	collectorManagers.Store(c, mgr)
	return c
}

var collectorManagers sync.Map // *CephStateCollector -> *CephConnManager

// mgrOf is the manager a collectorFor collector reads.
func mgrOf(c *CephStateCollector) *CephConnManager {
	m, _ := collectorManagers.Load(c)
	return m.(*CephConnManager)
}
