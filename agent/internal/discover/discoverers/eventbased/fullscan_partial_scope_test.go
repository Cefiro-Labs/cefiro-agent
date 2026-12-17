package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// prodClusterItems is a cluster holding one CephCluster, prod in rook-ceph.
func prodClusterItems() map[string][]unstructured.Unstructured {
	return map[string][]unstructured.Unstructured{"CephCluster": {{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "prod", "namespace": "rook-ceph", "resourceVersion": "1"},
	}}}}
}

// fakeRMForbiddenKind serves one CephCluster and returns 403 for one unrelated
// kind — the shape of a cluster whose ClusterRole was never re-applied after an
// upgrade (groupsnapshot.storage.k8s.io stays Forbidden forever).
func fakeRMForbiddenKind(forbiddenKind string) *fakeObserver {
	return &fakeObserver{
		items:   prodClusterItems(),
		listErr: map[string]error{forbiddenKind: apierrors.NewForbidden(schema.GroupResource{Resource: forbiddenKind}, "", nil)},
	}
}

// A scan made partial by a source that does NOT feed the Rook namespace set must
// still publish that set. It is the input to the K8s event scan, the
// per-namespace workload watchers and logtail; when every scan is partial (a
// permanently Forbidden kind), gating publication on the whole scan left all
// three with nothing forever, on an agent still reporting "online".
func TestPartialScan_StillPublishesRookNamespaces(t *testing.T) {
	rm := fakeRMForbiddenKind("VolumeGroupSnapshot")
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute, WatchInitialDelay: 10 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		d.wg.Wait() // the workload watchers started below are ctx-scoped
	}()

	final := false
	_, err := d.runFullScan(ctx, func(cs *core.ChangeSet) error {
		if cs.Metadata.IsFinalBatch {
			final = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("a Forbidden kind is a partial scan, not an error: %v", err)
	}
	if final {
		t.Fatal("a partial scan must NOT emit the completion signal")
	}

	got := d.getRookNamespaces()
	if len(got) != 1 || got[0] != "rook-ceph" {
		t.Fatalf("rook namespaces = %v, want [rook-ceph] — an unrelated partial source must not starve the event scan/watchers", got)
	}
}

// The other half of the contract: when a source that DOES feed the namespace
// set fails, the set is not narrowed by the stale or empty result. The
// CephCluster listing is one such source; the Deployment walk both operator
// scans read is the other two.
func TestPartialScan_ForbiddenCephClusterDoesNotNarrowNamespaces(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failed string
		err    error
	}{
		{"CephCluster forbidden", "CephCluster", apierrors.NewForbidden(schema.GroupResource{Resource: "cephclusters"}, "", nil)},
		{"operator Deployment walk fails", "Deployment", errors.New("apiserver timeout")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := &fakeObserver{items: prodClusterItems(), listErr: map[string]error{tc.failed: tc.err}}
			logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
			d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})
			d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}, "csi-system": {}})

			scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil })
			if got := slices.Sorted(slices.Values(d.getRookNamespaces())); !slices.Equal(got, []string{"csi-system", "rook-ceph"}) {
				t.Fatalf("rook namespaces = %v, want the previous [csi-system rook-ceph] kept", got)
			}
		})
	}
}

// Spec: scan-cycle-stale-cleanup criterion 28. The tracked namespace set is
// the namespaces of the CephClusters, the Rook operators and the CSI
// operators the evidence admits (agent-data-scope), and nothing else: a plain
// Deployment's namespace does not enter it.
func TestRookNamespaceSetComesFromClustersAndOperators(t *testing.T) {
	rm := &fakeObserver{items: prodClusterItems()}
	rm.items["Deployment"] = []unstructured.Unstructured{
		signedOperator(rookDeployment("rook-ceph-operator", "rook-operator", "uid-op", "1", map[string]string{"app": "rook-ceph-operator"}),
			"docker.io/rook/ceph:v1.20.7", "rook-ceph-system"),
		rookDeployment("ceph-csi-controller-manager", "csi-system", "uid-csi", "1", nil),
		rookDeployment("web", "tenant", "uid-web", "1", nil),
	}
	rm.items["Driver"] = []unstructured.Unstructured{universeObject("Driver", "csi-system", "rbd.csi.ceph.com", nil)}
	rm.items["ClusterRoleBinding"] = []unstructured.Unstructured{clusterRoleBinding("rook-ceph-global", "rook-operator/rook-ceph-system")}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		d.wg.Wait() // the workload watchers the published set starts
	}()
	scanOnce(t, ctx, d, func(*core.ChangeSet) error { return nil })
	if got := slices.Sorted(slices.Values(d.getRookNamespaces())); !slices.Equal(got, []string{"csi-system", "rook-ceph", "rook-operator"}) {
		t.Fatalf("rook namespaces = %v, want the cluster's and both operators' namespaces only", got)
	}
}

// A Forbidden kind makes the scan partial like any failed source, so it must be
// counted like one too: otherwise a permanently revoked grant suppresses every
// trailer while cefiro_storage_agent_discover_full_scan_source_failures_total stays flat.
func TestFullScan_ForbiddenKindIsCountedAsSourceFailure(t *testing.T) {
	rm := fakeRMForbiddenKind("VolumeGroupSnapshot")
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	before := sourceFailures(t, "VolumeGroupSnapshot")

	if !scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil }) {
		t.Fatal("a Forbidden kind must make the scan partial")
	}
	if got := sourceFailures(t, "VolumeGroupSnapshot"); got != before+1 {
		t.Fatalf("source failures for the forbidden kind = %v, want %v", got, before+1)
	}
}

// Spec: scan-cycle-stale-cleanup criterion 17. A kind the scan does not list
// on its own is counted under the source that reads it: a 403 on a
// csi.ceph.io kind counts once under its CSI source, never under the kind,
// and makes the scan partial like any other failed source.
func TestForbiddenCSIKindCountedUnderItsSource(t *testing.T) {
	for kind, source := range map[string]string{
		"CephConnection": "csi client profiles",
		"ClientProfile":  "csi client profiles",
		"Driver":         "csi drivers",
		"OperatorConfig": "csi drivers",
	} {
		t.Run(kind, func(t *testing.T) {
			d := NewEventBasedCephDiscoverer(fakeRMForbiddenKind(kind), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			ctx, cancel := context.WithCancel(context.Background())
			defer func() { cancel(); d.wg.Wait() }() // the workload watchers of rook-ceph
			before := sourceFailureSnapshot(t)
			beforeKind := sourceFailures(t, kind)

			require.True(t, scanOnce(t, ctx, d, func(*core.ChangeSet) error { return nil }), "a Forbidden %s makes the scan partial", kind)
			for counted, n := range before {
				want := n
				if counted == source {
					want++
				}
				require.InDelta(t, want, sourceFailures(t, counted), 0.001, "source %q", counted)
			}
			require.InDelta(t, beforeKind, sourceFailures(t, kind), 0.001, "a %s failure is not counted under the kind", kind)
		})
	}
}
