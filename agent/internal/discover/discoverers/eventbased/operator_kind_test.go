package eventbased

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// operatorScanRM serves the universe fixture with the given Deployments in
// place of its own, filtered by namespace like the apiserver.
type operatorScanRM struct {
	universeRM
	deployments []*unstructured.Unstructured
}

func (r *operatorScanRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind != "Deployment" {
		return r.universeRM.ListResources(ctx, gvk, opts)
	}
	list := &unstructured.UnstructuredList{}
	for _, dep := range r.deployments {
		if opts.Namespace == "" || dep.GetNamespace() == opts.Namespace {
			list.Items = append(list.Items, *dep.DeepCopy())
		}
	}
	return list, nil
}

// operatorCases are Deployments of the tracked namespace rook-ceph and the
// rows the agent keeps for each: an operator under its one virtual kind plus
// its plain Deployment row, any other Deployment under its plain row only.
var operatorCases = []struct {
	what   string
	name   string
	labels map[string]interface{}
	kind   string
}{
	{"Rook operator (operator=rook)", "rook-ceph-operator", map[string]interface{}{"operator": "rook"}, "RookOperator"},
	{"Rook operator (app)", "rook-ceph-operator", map[string]interface{}{"app": "rook-ceph-operator"}, "RookOperator"},
	{"Rook operator (app.kubernetes.io/name)", "rook-ceph-operator", map[string]interface{}{"app.kubernetes.io/name": "rook-ceph-operator"}, "RookOperator"},
	{"Rook operator (component and part-of)", "rook-ceph-operator", map[string]interface{}{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"}, "RookOperator"},
	{"ceph-csi controller-manager", "ceph-csi-controller-manager", nil, "CSIOperator"},
	{"ceph-csi controller-manager with a Rook label", "ceph-csi-controller-manager", map[string]interface{}{"operator": "rook"}, "CSIOperator"},
	{"upstream ceph-csi controller-manager with Rook's component labels", "ceph-csi-operator-controller-manager", map[string]interface{}{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"}, "CSIOperator"},
	{"workload Deployment", "rook-ceph-mgr-a", nil, ""},
	{"workload Deployment with half a Rook selector", "rook-ceph-mgr-a", map[string]interface{}{"app.kubernetes.io/component": "operator"}, ""},
}

// The full scan and the watch deletion classify an operator Deployment alike:
// the rows a scan stores for it are exactly the rows its deletion removes, so
// none waits for the stale sweep. A ceph-csi controller-manager that also
// carries a Rook label is a CSIOperator only, never also a RookOperator.
func TestOperatorKindIsTheSameForScanAndDeletion(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	for _, tc := range operatorCases {
		t.Run(tc.what, func(t *testing.T) {
			obj := deployment(tc.name, "rook-ceph", tc.labels)
			want := []string{"Deployment"}
			if tc.kind != "" {
				want = append(want, tc.kind)
			}
			slices.Sort(want)

			d := NewEventBasedCephDiscoverer(&operatorScanRM{deployments: []*unstructured.Unstructured{obj}},
				slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: 50 * time.Millisecond, ChangeBufferSize: 256})
			var sets []*core.ChangeSet
			scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
				sets = append(sets, cs)
				return nil
			})
			require.True(t, sets[len(sets)-1].Metadata.IsFinalBatch, "the fixture must yield a complete scan")
			scanned := map[string]bool{}
			for _, cs := range sets {
				for _, ch := range cs.Updated {
					if ch.Identifier.Name == tc.name && ch.Identifier.Namespace == "rook-ceph" {
						scanned[ch.Identifier.Kind] = true
					}
				}
			}
			require.Equal(t, want, slices.Sorted(maps.Keys(scanned)), "rows the full scan stores")

			d.handleResourceDeletion(context.Background(), gvk, obj)
			deleted := map[string]bool{}
			for _, cs := range drainChanges(d) {
				for _, ch := range cs.Deleted {
					deleted[ch.Identifier.Kind] = true
				}
			}
			require.Equal(t, want, slices.Sorted(maps.Keys(deleted)), "rows the watch deletion removes")
		})
	}
}

// operatorKind answers one kind per Deployment, CSI first: a ceph-csi
// controller-manager by name whatever its labels, else a Rook operator by any
// full label variant, else no operator. The operator walk keeps exactly the
// Deployments it classifies.
func TestOperatorKindIsExclusiveAndCSIFirst(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]interface{}
		want   string
	}{
		{"rook-ceph-operator", map[string]interface{}{"operator": "rook"}, "RookOperator"},
		{"rook-ceph-operator", map[string]interface{}{"app": "rook-ceph-operator"}, "RookOperator"},
		{"rook-ceph-operator", map[string]interface{}{"app.kubernetes.io/name": "rook-ceph-operator"}, "RookOperator"},
		{"rook-ceph-operator", map[string]interface{}{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"}, "RookOperator"},
		{"rook-ceph-operator", map[string]interface{}{"app.kubernetes.io/component": "operator"}, ""},
		{"rook-ceph-operator", nil, ""},
		{"ceph-csi-controller-manager", nil, "CSIOperator"},
		{"ceph-csi-operator-controller-manager", nil, "CSIOperator"},
		{"ceph-csi-controller-manager", map[string]interface{}{"operator": "rook"}, "CSIOperator"},
		{"ceph-csi-operator-controller-manager", map[string]interface{}{"app.kubernetes.io/component": "operator", "app.kubernetes.io/part-of": "rook-ceph"}, "CSIOperator"},
		{"foo-csi-controller-manager", nil, ""},
		{"foo-csi-controller-manager", map[string]interface{}{"operator": "rook"}, "RookOperator"},
		{"csi-rbdplugin-provisioner", map[string]interface{}{"app.kubernetes.io/part-of": "ceph-csi-operator"}, ""},
	}
	for _, tc := range cases {
		obj := deployment(tc.name, "rook-ceph", tc.labels)
		require.Equal(t, tc.want, operatorKind(obj), "%s %v", tc.name, tc.labels)
		require.Equal(t, tc.want != "", isOperatorCandidate(obj), "%s %v", tc.name, tc.labels)
	}
}
