package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// A scan cut short (scan-cycle spec, criteria 17 and 18).

// fullScanSources is every source label runFullScan counts failures under.
func fullScanSources() []string {
	sources := make([]string, 0, len(scannedKinds)+8)
	for _, k := range scannedKinds {
		switch k.Kind {
		case clientProfileMappingKind:
			continue // listed after the Driver CRs
		case networkFenceKind:
			sources = append(sources, networkFenceClassKind) // classifies the fences, read first
		}
		sources = append(sources, k.Kind)
	}
	return append(sources, "csi drivers", clientProfileMappingKind, "rook operators", "csi operators", "rook configmaps", "csi client profiles", "workloads")
}

// The scan's sources are a table: their failure labels and their order are
// unchanged, and which of them gate the Rook namespace set and the workload
// index's listings is data on each entry. The order carries three rules: the
// scanned kinds first (classes before the objects that name them), the
// CephClusters and the csi.ceph.io CRs before the operator scans they are
// evidence for (agent-data-scope), and the workloads, which read the
// namespace set, after the three sources that feed it.
func TestFullScanSourcesInOrder(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	var names, gating, reporting []string
	for _, src := range (&scanRun{d: d}).scanSources() {
		names = append(names, src.name)
		if src.gatesNamespaces {
			gating = append(gating, src.name)
		}
		if src.reportsIndex {
			reporting = append(reporting, src.name)
		}
	}
	require.Equal(t, fullScanSources(), names)
	require.Equal(t, []string{"CephCluster", "rook operators", "csi operators"}, gating)
	require.Equal(t, []string{"rook operators", "csi operators", "workloads"}, reporting)
	require.Equal(t, "workloads", names[len(names)-1], "the workloads read the namespace set the others feed")
	require.Less(t, slices.Index(names, "csi drivers"), slices.Index(names, "rook operators"), "the CSI CRs are evidence for the operators")
}

func sourceFailureSnapshot(t *testing.T) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, source := range append(fullScanSources(), scanDeadlineSource) {
		out[source] = sourceFailures(t, source)
	}
	return out
}

// requireCountedOnlyTheCut checks that, since before, no source was counted
// as failed and the cut was counted once.
func requireCountedOnlyTheCut(t *testing.T, before map[string]float64) {
	t.Helper()
	for _, source := range fullScanSources() {
		assert.InDelta(t, before[source], sourceFailures(t, source), 0.001, "source %q did not fail; the scan was cut", source)
	}
	assert.InDelta(t, before[scanDeadlineSource]+1, sourceFailures(t, scanDeadlineSource), 0.001, "the cut counts once")
}

// bigClusterRM is universeRM with a CephCluster larger than one full-scan
// batch, so the scan's first data batch is emitted while the CephCluster
// listing is consumed.
type bigClusterRM struct{ universeRM }

func (b *bigClusterRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list, err := b.universeRM.ListResources(ctx, gvk, opts)
	if err == nil && gvk.Kind == "CephCluster" {
		list.Items[0].Object["spec"] = map[string]interface{}{"blob": strings.Repeat("x", maxFullScanBatchBytes)}
	}
	return list, err
}

// Once a batch cannot be emitted no later batch can be either: the scan stops
// there, returns the emit error, and counts the cut once instead of a failure
// of the source whose listing was being emitted and of every source after it.
func TestEmitFailureDoesNotCountLaterSources(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&bigClusterRM{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	before := sourceFailureSnapshot(t)
	gone := errors.New("report stream gone")
	_, err := d.runFullScan(context.Background(), func(cs *core.ChangeSet) error {
		if cs.Metadata.ScanType == "full" {
			return gone
		}
		return nil
	})
	require.ErrorIs(t, err, gone)
	requireCountedOnlyTheCut(t, before)
}

// deadlineRM is universeRM whose PersistentVolumeClaim listing outlasts the
// scan's read budget, and whose listings fail once their context has ended,
// like the apiserver client's.
type deadlineRM struct{ universeRM }

func (r *deadlineRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "PersistentVolumeClaim" {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.universeRM.ListResources(ctx, gvk, opts)
}

// A scan whose read budget ends mid-listing is partial, counted once as
// source="scan_deadline": neither the source that was listing nor the ones
// it never reached are blamed.
func TestScanDeadlineCountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(&deadlineRM{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanTimeout: 10 * time.Second})
		before := sourceFailureSnapshot(t)
		final := false
		ctx, cancel := context.WithTimeout(t.Context(), d.scanBudget())
		defer cancel()
		partial := scanOnce(t, ctx, d, func(cs *core.ChangeSet) error {
			final = final || cs.Metadata.IsFinalBatch
			return nil
		})
		require.False(t, final, "a scan cut by its budget is partial")
		require.True(t, partial)
		requireCountedOnlyTheCut(t, before)
	})
}

// A scan stopped by the discoverer's shutdown is partial and counts nothing.
func TestScanCancelledByStopCountsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(&deadlineRM{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanTimeout: time.Hour})
		before := sourceFailureSnapshot(t)
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(time.Second)
			cancel()
		}()
		require.True(t, scanOnce(t, ctx, d, func(*core.ChangeSet) error { return nil }))
		for _, source := range append(fullScanSources(), scanDeadlineSource) {
			assert.InDelta(t, before[source], sourceFailures(t, source), 0.001, "a stopped scan counts no failure (%s)", source)
		}
	})
}

// monEndpointsDownRM lists CephConnection and ClientProfile at version "7"
// but cannot read the mon-endpoints ConfigMaps that attribute them.
type monEndpointsDownRM struct{ scriptedWatchRM }

func (m *monEndpointsDownRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "ConfigMap" && opts.FieldSelector == "metadata.name=rook-ceph-mon-endpoints" {
		return nil, errors.New("apiserver timeout")
	}
	list := &unstructured.UnstructuredList{}
	list.SetResourceVersion("7")
	switch gvk.Kind {
	case "CephConnection", "ClientProfile":
		list.Items = []unstructured.Unstructured{{Object: map[string]interface{}{
			"kind": gvk.Kind, "metadata": map[string]interface{}{"name": "c", "namespace": "rook-ceph", "resourceVersion": "5"},
		}}}
	}
	return list, nil
}

// A listing covers a watch only when its source succeeded: a source that
// listed a kind and then failed before its objects reached the batcher
// leaves that kind's watcher to start from now and queue the reconciling
// scan, instead of resuming past rows that were never sent.
func TestFailedSourceListingIsNotPublished(t *testing.T) {
	t.Run("CSI profiles listed but mon-endpoints failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rm := &monEndpointsDownRM{}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			require.True(t, scanOnce(t, t.Context(), d, func(*core.ChangeSet) error { return nil }))
			configMap := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
			require.Equal(t, "7", d.coveringListingVersion(configMap, "", "", "metadata.name=rook-ceph-operator-config"), "a source that succeeded still publishes its listing")
			queuedScans(d)

			ctx, cancel := context.WithCancel(t.Context())
			defer func() { cancel(); d.wg.Wait() }()
			d.wg.Add(1)
			go d.startResourceWatcher(ctx, schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: "v1", Kind: "CephConnection"}, "", "", "")
			synctest.Wait()
			opts, _ := rm.last()
			assert.True(t, opts.StartFromNow, "the CephConnection listing of the failed source covers nothing")
			assert.Empty(t, opts.ResourceVersion)
			assert.Equal(t, 1, queuedScans(d), "the watcher's first connection must queue a scan")
		})
	})

	// The operator scans and the workloads share one Deployment walk and the
	// per-namespace Deployment and DaemonSet listings. Those cover their
	// watchers only when every source reporting their objects succeeded.
	t.Run("workloads failed", func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(versionedListRM("Pod"), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
		require.True(t, scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil }))
		assert.Equal(t, "7", d.coveringListingVersion(schema.GroupVersionKind{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCluster"}, "", "", ""))
		assert.Empty(t, d.coveringListingVersion(deploymentGVK, "", "app=rook-ceph-operator", ""), "the walk covers nothing when a source reporting it failed")
		assert.Empty(t, d.coveringListingVersion(deploymentGVK, "rook-ceph", "", ""))
		assert.Empty(t, d.coveringListingVersion(daemonSetGVK, "rook-ceph", "", ""))
	})
}
