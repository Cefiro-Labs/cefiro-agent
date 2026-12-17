package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// largeClusterRM models a cluster whose cluster-wide Deployment listing is
// larger than kube.MaxPagedListBytes, with the real ResourceManager's list
// contract: SinglePage serves one Limit-sized page with a continue token, while
// an accumulate-all-pages call fails once the retained bytes cross the budget
// (kube.listAllPages). Every unrelated Deployment shares one 1 MiB annotation
// string, so the fixture itself stays cheap in memory.
type largeClusterRM struct {
	fakeObserver
	mu          sync.Mutex
	deployments []unstructured.Unstructured
	daemonSets  []unstructured.Unstructured
	pods        []unstructured.Unstructured
	clusters    []unstructured.Unstructured
	listCalls   map[string]int
}

func newLargeClusterRM(t *testing.T) *largeClusterRM {
	t.Helper()
	blob := strings.Repeat("x", 1<<20)
	rm := &largeClusterRM{listCalls: map[string]int{}}
	// Over the byte budget, and over one page, so the walk really pages.
	unrelated := max(kube.MaxPagedListBytes/(1<<20)+16, fullScanPageLimit+16)
	for i := 0; i < unrelated; i++ {
		rm.deployments = append(rm.deployments, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]interface{}{
				"name": fmt.Sprintf("app-%03d", i), "namespace": fmt.Sprintf("tenant-%03d", i),
				"annotations": map[string]interface{}{"blob": blob},
			},
		}})
	}
	rm.deployments = append(rm.deployments,
		rookDeployment("rook-ceph-operator", "rook-ceph", "uid-op", "1", map[string]string{"app": "rook-ceph-operator"}),
		unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]interface{}{"name": "csi-rbdplugin-provisioner", "namespace": "rook-ceph"},
		}},
	)
	rm.daemonSets = []unstructured.Unstructured{
		{Object: map[string]interface{}{"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": map[string]interface{}{"name": "csi-rbdplugin", "namespace": "rook-ceph"}}},
		{Object: map[string]interface{}{"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": map[string]interface{}{"name": "fluentd", "namespace": "logging", "annotations": map[string]interface{}{"blob": blob}}}},
	}
	rm.pods = []unstructured.Unstructured{
		{Object: map[string]interface{}{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]interface{}{"name": "rook-ceph-mon-a", "namespace": "rook-ceph"}}},
	}
	rm.clusters = []unstructured.Unstructured{
		{Object: map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster", "metadata": map[string]interface{}{"name": "rook-ceph", "namespace": "rook-ceph"}}},
	}
	return rm
}

func (r *largeClusterRM) calls(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listCalls[key]
}

func (r *largeClusterRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.mu.Lock()
	r.listCalls[gvk.Kind+"/"+opts.Namespace]++
	r.mu.Unlock()
	var source []unstructured.Unstructured
	switch gvk.Kind {
	case "Deployment":
		source = r.deployments
	case "DaemonSet":
		source = r.daemonSets
	case "Pod":
		source = r.pods
	case "CephCluster":
		source = r.clusters
	default:
		return &unstructured.UnstructuredList{}, nil
	}
	var items []unstructured.Unstructured
	for _, it := range source {
		if opts.Namespace == "" || it.GetNamespace() == opts.Namespace {
			items = append(items, it)
		}
	}
	if !opts.SinglePage {
		used := 0
		for i := range items {
			used += kube.EstimateJSONBytes(items[i].Object) + 256
		}
		if used > kube.MaxPagedListBytes {
			return nil, fmt.Errorf("list of %s exceeded the %d-byte budget; use streaming pages", gvk, kube.MaxPagedListBytes)
		}
		return &unstructured.UnstructuredList{Items: items}, nil
	}
	start := 0
	if opts.Continue != "" {
		start, _ = strconv.Atoi(opts.Continue)
	}
	limit := int(opts.Limit)
	if limit <= 0 {
		limit = len(items)
	}
	end := min(start+limit, len(items))
	page := &unstructured.UnstructuredList{Items: items[start:end]}
	if end < len(items) {
		page.SetContinue(strconv.Itoa(end))
	}
	return page, nil
}

// A cluster whose Deployments exceed the paged-list budget must still complete
// its full scan: the operators are found, the Rook namespace is published, the
// workload read model ships, and the bound trailer is emitted. Before the fix
// the index held the whole cluster-wide listing in memory, the budget aborted
// it, and every scan on such a cluster was partial forever (no trailer, no stale
// cleanup, no Rook namespaces for the event scan, watchers or logtail).
func TestFullScan_ClusterWideWorkloadsBeyondListBudgetStillComplete(t *testing.T) {
	rm := newLargeClusterRM(t)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})

	var sets []*core.ChangeSet
	partial := scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		sets = append(sets, cs)
		return nil
	})
	require.False(t, partial, "an over-budget cluster-wide listing must not make the scan partial")
	require.NotEmpty(t, sets)
	assert.True(t, sets[len(sets)-1].Metadata.IsFinalBatch, "the complete scan must end with its trailer")
	assert.Equal(t, []string{"rook-ceph"}, d.getRookNamespaces())

	kinds := map[string][]string{}
	for _, cs := range sets {
		for _, ch := range cs.Updated {
			kinds[ch.Identifier.Kind] = append(kinds[ch.Identifier.Kind], ch.Identifier.Namespace+"/"+ch.Identifier.Name)
		}
	}
	assert.Equal(t, []string{"rook-ceph/rook-ceph-operator"}, kinds["RookOperator"])
	assert.ElementsMatch(t, []string{"rook-ceph/rook-ceph-operator", "rook-ceph/csi-rbdplugin-provisioner"}, kinds["Deployment"],
		"only the tracked namespace's Deployments ship, never a tenant's")
	assert.Equal(t, []string{"rook-ceph/csi-rbdplugin"}, kinds["DaemonSet"])
	assert.Equal(t, []string{"rook-ceph/rook-ceph-mon-a"}, kinds["Pod"])
}

// Spec: scan-cycle-stale-cleanup criterion 16. No source of a full scan
// lists DaemonSets or Pods cluster-wide: they are listed only per tracked
// namespace, so the fixture's DaemonSets and Pods outside rook-ceph never
// reach the agent, however small they are.
func TestFullScanNeverListsWorkloadsClusterWide(t *testing.T) {
	rm := newLargeClusterRM(t)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
	require.False(t, scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil }))
	assert.Zero(t, rm.calls("DaemonSet/"), "DaemonSets are never listed cluster-wide")
	assert.Zero(t, rm.calls("Pod/"), "Pods are never listed cluster-wide")
	assert.Positive(t, rm.calls("DaemonSet/rook-ceph"), "the tracked namespace's DaemonSets are listed")
	assert.Positive(t, rm.calls("Pod/rook-ceph"), "the tracked namespace's Pods are listed")
}

// One tracked namespace whose Pods alone exceed the paged-list budget must not
// make every scan partial: the namespace's Pods are streamed page by page into
// the batcher, never accumulated in one listing, and the trailer still comes.
func TestFullScan_NamespacePodsBeyondListBudgetStillComplete(t *testing.T) {
	rm := newLargeClusterRM(t)
	blob := strings.Repeat("p", 1<<20)
	many := max(kube.MaxPagedListBytes/(1<<20)+16, fullScanPageLimit+16)
	want := []string{"rook-ceph/rook-ceph-mon-a"}
	for i := 0; i < many; i++ {
		name := fmt.Sprintf("rook-ceph-osd-%04d", i)
		rm.pods = append(rm.pods, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]interface{}{"name": name, "namespace": "rook-ceph", "annotations": map[string]interface{}{"blob": blob}},
		}})
		want = append(want, "rook-ceph/"+name)
	}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})

	var pods []string
	final := false
	partial := scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		final = final || cs.Metadata.IsFinalBatch
		for _, ch := range cs.Updated {
			if ch.Identifier.Kind == "Pod" {
				pods = append(pods, ch.Identifier.Namespace+"/"+ch.Identifier.Name)
			}
		}
		return nil
	})
	require.False(t, partial, "an over-budget namespace Pod inventory must not make the scan partial")
	assert.True(t, final, "the complete scan must end with its trailer")
	assert.ElementsMatch(t, want, pods, "every Pod of the tracked namespace ships exactly once")
	assert.Greater(t, rm.calls("Pod/rook-ceph"), 1, "the namespace's Pods are paged")
}

// The index keeps only what its callers use: the operator candidates from the
// cluster-wide stream, and per-namespace listings fetched for tracked
// namespaces. An unrelated tenant Deployment is never retained.
func TestWorkloadIndex_RetainsOnlyOperatorCandidates(t *testing.T) {
	rm := newLargeClusterRM(t)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	idx := newWorkloadIndex(context.Background(), d, nil)

	ops, err := idx.operatorDeployments()
	require.NoError(t, err)
	require.Len(t, ops, 1)
	assert.Equal(t, "rook-ceph-operator", ops[0].GetName())
	assert.Equal(t, len(rm.deployments), idx.deploymentsScanned, "every Deployment is streamed once")
	assert.Greater(t, rm.calls("Deployment/"), 1, "the cluster-wide listing is paged")

	deps, err := idx.deploymentsIn("rook-ceph")
	require.NoError(t, err)
	assert.Len(t, deps, 2)
	sets, err := idx.daemonSetsIn("rook-ceph")
	require.NoError(t, err)
	assert.Len(t, sets, 1)
	assert.Zero(t, rm.calls("DaemonSet/"), "DaemonSets are never listed cluster-wide")
}

func sourceFailures(t *testing.T, source string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() != "cefiro_storage_agent_discover_full_scan_source_failures_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "source" && l.GetValue() == source {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// When a source still fails (here the operator walk), the scan is partial and
// the failure is counted per source, so a trailer that never comes is visible
// in metrics and not only in agent logs. The walk both operator scans read is
// counted once, under the first.
func TestFullScan_SourceFailureIsCountedPerSource(t *testing.T) {
	rm := &fakeObserver{listErr: map[string]error{"Deployment": context.DeadlineExceeded}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	before := sourceFailures(t, "rook operators")
	beforeCSI := sourceFailures(t, "csi operators")

	require.True(t, scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil }))
	assert.InDelta(t, before+1, sourceFailures(t, "rook operators"), 0.001)
	assert.InDelta(t, beforeCSI, sourceFailures(t, "csi operators"), 0.001, "the shared walk's failure counts once")
}
