package ceph

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

func TestNewCephStateCollector_Defaults(t *testing.T) {
	c := collectorFor(nil, nil, 0)
	if c.timeout != 15*time.Second {
		t.Fatalf("expected default timeout 15s, got %v", c.timeout)
	}
}

// Collect must run on the budget it was constructed with, and cmd/server builds
// it with CephCollectionBudget. This used to come from the (now deleted)
// TimeoutManager's OperationMetricsCollection entry while the constructor's
// timeout sat inert at HealthChecks.Timeout (~10s); handing that ~10s back to
// Collect is the documented regression — one slow mon zeroes the whole cycle.
func TestCephStateCollector_Collect_UsesCollectionBudget(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }

	c := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), CephCollectionBudget)
	if _, err := c.Collect(context.Background(), "rook-ceph"); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	deadline, ok := mock.connectDeadline()
	if !ok {
		t.Fatal("Collect ran without a deadline")
	}
	if remaining := time.Until(deadline); remaining < CephCollectionBudget-5*time.Second {
		t.Fatalf("Collect budget %v, want ~%v (a HealthChecks.Timeout-sized budget is the regression)", remaining, CephCollectionBudget)
	}
}

// A resource whose read succeeded is stored verbatim (criterion 23 of
// ceph-connection-and-collection); `ceph service dump` is read from the
// manager as an optional verbatim collector row (object-storage criterion
// 144).
func TestCephStateCollector_Collect_StoresReadsVerbatim(t *testing.T) {
	devices := `[{"devid":"ata_INTEL_1","daemons":["osd.2"],"location":[{"host":"n1","dev":"sdb"}],"life_expectancy_min":"2026-08-01T00:00:00Z"}]`
	serviceDump := `{"epoch":12,"services":{"rgw":{"daemons":{"summary":"","4374":{"gid":4374,"metadata":{"id":"my-store.a"}}}}}}`
	for _, tc := range []struct {
		name, prefix, payload string
		field                 func(CephStateSnapshot) []byte
	}{
		{"device_health", "device ls", devices, func(s CephStateSnapshot) []byte { return s.DeviceHealth }},
		{"service_dump", "service dump", serviceDump, func(s CephStateSnapshot) []byte { return s.ServiceDump }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps := newTestDependencies()
			info := readyConnInfo("rook-ceph")
			mock := newMockCephClient(info).withDefaultCollectResponses()
			mock.monByPrefix[tc.prefix] = []byte(tc.payload)
			deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

			collector := collectorFor(mgrWithConnInfoDeps(deps, info), nil, time.Minute)
			snap, err := collector.Collect(context.Background(), "rook-ceph")
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if got := string(tc.field(snap)); got != tc.payload {
				t.Fatalf("%s payload not stored verbatim, got %s", tc.name, got)
			}
		})
	}
}

func TestCephStateCollector_Collect_NoConnectionMaterial(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, nil, nil)
	collector := collectorFor(mgr, nil, time.Second)
	_, err := collector.Collect(context.Background(), "missing")
	if !errors.Is(err, errNoConnMaterial) {
		t.Fatalf("a namespace without material must fail as errNoConnMaterial, got %v", err)
	}
}

func TestCephStateCollector_Collect_ConnectError(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info)
	mock.connectErr = errors.New("boom")
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, nil, time.Second)
	_, err := collector.Collect(context.Background(), "rook-ceph")
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("a failed dial must fail the collect with the dial's error, got %v", err)
	}
}

func TestCephStateCollector_Collect_PoolListingWithoutDetail(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.monByPrefix["osd pool ls"] = []byte(`["replicapool","rbd"]`)
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, nil, time.Minute)
	snap, err := collector.Collect(context.Background(), "rook-ceph")
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(snap.Pools) != 0 {
		t.Fatalf("names-only pool listing should be discarded, got %s", snap.Pools)
	}
}

func TestCephStateCollector_Collect_NonFatalErrors(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	for _, r := range agentwire.RadosResources() {
		if r.Mgr {
			mock.monErrByPrefix[r.Prefix] = errors.New("mgr down")
		}
	}
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, nil, time.Minute)
	snap, err := collector.Collect(context.Background(), "rook-ceph")
	if err != nil {
		t.Fatalf("non-fatal mgr errors should not abort collect: %v", err)
	}
	if len(snap.BalancerStatus) != 0 {
		t.Fatal("non-fatal mgr error should clear balancer_status")
	}
}
