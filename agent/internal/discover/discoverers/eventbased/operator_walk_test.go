package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// operatorFixtureDeployment is a Deployment with a spec, so a listing that
// returns it whole is told apart from a metadata-only one.
func operatorFixtureDeployment(namespace, name string, labels map[string]string) unstructured.Unstructured {
	obj := rookDeployment(name, namespace, "uid-"+namespace+"-"+name, "1", labels)
	obj.Object["spec"] = map[string]interface{}{"replicas": int64(1), "template": map[string]interface{}{"metadata": map[string]interface{}{"labels": map[string]interface{}{"app": name}}}}
	return obj
}

// randomOperatorFixture is a cluster's Deployments in the order an apiserver
// lists them (by namespace, then name), drawn from the names and label
// variants the operator classification tells apart: both CSI operator names, a
// foreign vendor's controller-manager, every Rook operator label variant, a
// lone part-of label that is no variant, and plain workloads.
func randomOperatorFixture(rng *rand.Rand) []unstructured.Unstructured {
	names := []string{"rook-ceph-operator", "ceph-csi-controller-manager", "ceph-csi-operator-controller-manager", "foo-csi-controller-manager", "csi-rbdplugin-provisioner", "web", "api", "worker"}
	labelSets := []map[string]string{
		nil,
		{"operator": "rook"},
		{"app": "rook-ceph-operator"},
		{"app.kubernetes.io/name": "rook-ceph-operator"},
		{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"},
		{"app.kubernetes.io/part-of": "rook-ceph"},
		{"app": "web"},
	}
	var items []unstructured.Unstructured
	for n := 0; n < 1+rng.IntN(6); n++ {
		namespace := fmt.Sprintf("ns-%d", n)
		for _, i := range rng.Perm(len(names))[:rng.IntN(len(names)+1)] {
			items = append(items, operatorFixtureDeployment(namespace, names[i], labelSets[rng.IntN(len(labelSets))]))
		}
	}
	sort.Slice(items, func(a, b int) bool {
		if items[a].GetNamespace() != items[b].GetNamespace() {
			return items[a].GetNamespace() < items[b].GetNamespace()
		}
		return items[a].GetName() < items[b].GetName()
	})
	return items
}

// TestOperatorDetectionFromMetadataMatchesFullObjects: the operator
// candidates found from a metadata-only walk and their namespaces' listings
// are the very objects, in the same order, that classifying the full
// cluster-wide listing found (scan-cycle criteria 16 and 26), on clusters
// drawn at random.
func TestOperatorDetectionFromMetadataMatchesFullObjects(t *testing.T) {
	for seed := uint64(0); seed < 300; seed++ {
		items := randomOperatorFixture(rand.New(rand.NewPCG(seed, 31)))
		var want []unstructured.Unstructured
		for i := range items {
			if isOperatorCandidate(&items[i]) {
				want = append(want, items[i])
			}
		}

		rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": items}}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
		got, err := newWorkloadIndex(context.Background(), d, nil).operatorDeployments()
		require.NoError(t, err, "seed %d", seed)
		require.Equal(t, want, got, "seed %d: the candidates differ from the full listing's", seed)
	}
}

// listingCall is one ListResources call: kind, namespace and whether it asked
// for metadata only.
type listingCall struct {
	kind, namespace string
	metadataOnly    bool
}

// recordingListRM records every listing the scan makes.
type recordingListRM struct {
	fakeObserver
	mu    sync.Mutex
	calls []listingCall
}

func (r *recordingListRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.mu.Lock()
	r.calls = append(r.calls, listingCall{kind: gvk.Kind, namespace: opts.Namespace, metadataOnly: opts.MetadataOnly})
	r.mu.Unlock()
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

// TestScanFetchesFullObjectsOnlyForCandidateNamespaces: the full scan walks
// the cluster's Deployments as metadata only and lists whole Deployments only
// in the namespaces that hold an operator candidate (here also the tracked
// ones), so no tenant's Deployment spec, template or status reaches the agent
// (discovery-fullscan#20). The operators still ship as full objects.
func TestScanFetchesFullObjectsOnlyForCandidateNamespaces(t *testing.T) {
	deployments := []unstructured.Unstructured{
		operatorFixtureDeployment("ceph-csi", "ceph-csi-controller-manager", nil),
		operatorFixtureDeployment("rook-ceph", "csi-rbdplugin-provisioner", nil),
		operatorFixtureDeployment("rook-ceph", "rook-ceph-operator", map[string]string{"app": "rook-ceph-operator"}),
		operatorFixtureDeployment("tenant-a", "web", map[string]string{"app.kubernetes.io/part-of": "rook-ceph"}),
		operatorFixtureDeployment("tenant-b", "foo-csi-controller-manager", nil),
	}
	rm := &recordingListRM{fakeObserver: fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment":  deployments,
		"CephCluster": {{Object: map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster", "metadata": map[string]interface{}{"name": "rook-ceph", "namespace": "rook-ceph"}}}},
		// The CSI operator's evidence (agent-data-scope): an OperatorConfig CR
		// in its namespace.
		"OperatorConfig": {{Object: map[string]interface{}{"apiVersion": "csi.ceph.io/v1", "kind": "OperatorConfig", "metadata": map[string]interface{}{"name": "ceph-csi-operator-config", "namespace": "ceph-csi"}}}},
	}}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})

	shipped := map[string]map[string]interface{}{}
	partial := scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		for _, c := range cs.Updated {
			if c.Identifier.Kind == "RookOperator" || c.Identifier.Kind == "CSIOperator" {
				shipped[c.Identifier.Kind+" "+c.Identifier.Namespace+"/"+c.Identifier.Name] = changeData(t, c)
			}
		}
		return nil
	})
	require.False(t, partial)

	clusterWide, fullIn := 0, map[string]bool{}
	for _, c := range rm.calls {
		if c.kind != "Deployment" {
			continue
		}
		if c.namespace == "" {
			clusterWide++
			assert.True(t, c.metadataOnly, "the cluster-wide Deployment walk must list metadata only")
			continue
		}
		assert.False(t, c.metadataOnly, "a namespace's Deployments are listed whole")
		fullIn[c.namespace] = true
	}
	assert.Positive(t, clusterWide, "the operators are found by one cluster-wide walk")
	assert.Equal(t, map[string]bool{"ceph-csi": true, "rook-ceph": true}, fullIn,
		"whole Deployments are listed only where an operator candidate is")

	require.Len(t, shipped, 2)
	for key, data := range shipped {
		assert.Contains(t, data, "spec", "%s ships its full object", key)
	}
	assert.Contains(t, shipped, "RookOperator rook-ceph/rook-ceph-operator")
	assert.Contains(t, shipped, "CSIOperator ceph-csi/ceph-csi-controller-manager")
}

// A candidate's namespace whose listing fails fails both operator scans, as a
// failed walk does: the snapshot would otherwise lack a live operator, and
// its complete trailer would let the stale sweep delete the operator's row.
func TestOperatorScansFailWhenACandidateNamespaceCannotBeListed(t *testing.T) {
	rm := &namespaceFailingRM{
		fakeObserver: fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": {
			operatorFixtureDeployment("rook-ceph", "rook-ceph-operator", map[string]string{"app": "rook-ceph-operator"}),
		}}},
		failNamespace: "rook-ceph",
	}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	_, err := newWorkloadIndex(context.Background(), d, nil).operatorDeployments()
	require.ErrorContains(t, err, `listing the operator candidates in "rook-ceph"`)
	require.True(t, scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil }), "the scan is partial")
}

// namespaceFailingRM fails every whole Deployment listing of one namespace.
type namespaceFailingRM struct {
	fakeObserver
	failNamespace string
}

func (r *namespaceFailingRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "Deployment" && opts.Namespace == r.failNamespace {
		return nil, fmt.Errorf("listing Deployments in %s: connection reset", opts.Namespace)
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}
