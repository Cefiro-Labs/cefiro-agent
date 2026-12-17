package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// A namespace enters the tracked set only with corroborated evidence
// (agent-data-scope criterion 11, OD-H1).

// signedOperator is a copy of obj with the pod template an operator runs:
// image under account, and a selector on its app label.
func signedOperator(obj unstructured.Unstructured, image, account string) unstructured.Unstructured {
	obj = *obj.DeepCopy()
	app := map[string]interface{}{"app": obj.GetName()}
	obj.Object["spec"] = map[string]interface{}{
		"selector": map[string]interface{}{"matchLabels": app},
		"template": map[string]interface{}{
			"metadata": map[string]interface{}{"labels": app},
			"spec": map[string]interface{}{
				"serviceAccountName": account,
				"containers":         []interface{}{map[string]interface{}{"name": "operator", "image": image}},
			},
		},
	}
	return obj
}

// clusterRoleBinding is a ClusterRoleBinding of name that binds each
// subject, "namespace/ServiceAccount".
func clusterRoleBinding(name string, subjects ...string) unstructured.Unstructured {
	list := make([]interface{}, 0, len(subjects))
	for _, s := range subjects {
		namespace, account, _ := strings.Cut(s, "/")
		list = append(list, map[string]interface{}{"kind": "ServiceAccount", "name": account, "namespace": namespace})
	}
	obj := universeObject("ClusterRoleBinding", "", name, nil)
	obj.Object["subjects"] = list
	obj.Object["roleRef"] = map[string]interface{}{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": name}
	return obj
}

// evidenceResult is what one evidenceScan saw: the reported rows by
// "Kind namespace/name", the tracked namespaces, the operator-only ones and
// whether the scan was partial.
type evidenceResult struct {
	rows    map[string]bool
	tracked []string
	only    map[string][]labels.Selector
	partial bool
}

// evidenceScan runs one full scan of a cluster of items, after publishing
// tracked as a previous scan would, and returns the reported rows by
// "Kind namespace/name", the tracked namespaces and the operator-only ones.
func evidenceScan(t *testing.T, items map[string][]unstructured.Unstructured, listErr map[string]error, tracked ...string) (map[string]bool, []string, map[string][]labels.Selector) {
	t.Helper()
	res := evidenceScanResult(t, items, listErr, tracked...)
	return res.rows, res.tracked, res.only
}

// evidenceScanResult is evidenceScan, with whether the scan was partial.
func evidenceScanResult(t *testing.T, items map[string][]unstructured.Unstructured, listErr map[string]error, tracked ...string) evidenceResult {
	t.Helper()
	d := NewEventBasedCephDiscoverer(&fakeObserver{items: items, listErr: listErr}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	if len(tracked) > 0 {
		set := map[string]struct{}{}
		for _, ns := range tracked {
			set[ns] = struct{}{}
		}
		d.setRookNamespaces(set)
	}
	rows := map[string]bool{}
	partial, err := d.runFullScan(context.Background(), func(cs *core.ChangeSet) error {
		for _, c := range cs.Updated {
			rows[c.Identifier.Kind+" "+c.Identifier.Namespace+"/"+c.Identifier.Name] = true
		}
		return nil
	})
	require.NoError(t, err)
	scope := d.TrackedScope()
	return evidenceResult{rows: rows, tracked: slices.Sorted(slices.Values(scope.Rook)), only: scope.OperatorOnly, partial: partial}
}

func cephClusterIn(namespace string) unstructured.Unstructured {
	return universeObject("CephCluster", namespace, "ceph", nil)
}

// Spec: agent-data-scope criterion 11. A Deployment that matches a Rook
// operator label variant, alone, is no operator: anyone who may create a
// Deployment in payments could otherwise make it tracked and ship its Pods,
// Deployments, DaemonSets and Events. The operator's image and ServiceAccount,
// which that someone writes too, are not enough either, alone or together; a
// CephCluster in the namespace is, and so is the full signature with a
// ClusterRoleBinding of that ServiceAccount of payments.
func TestLabelOnlyDeploymentDoesNotTrackNamespace(t *testing.T) {
	rookImage, rookAccount := "docker.io/rook/ceph:v1.20.7", "rook-ceph-system"
	forged := func(labels map[string]string) unstructured.Unstructured {
		return operatorFixtureDeployment("payments", "tools", labels)
	}
	for _, variant := range rookOperatorSelectors {
		variantLabels, err := labels.ConvertSelectorToLabelsMap(variant)
		require.NoError(t, err)
		rows, tracked, _ := evidenceScan(t, map[string][]unstructured.Unstructured{
			"Deployment": {forged(variantLabels)},
			"Pod":        {universeObject("Pod", "payments", "rook-ceph-tools-0", cephDaemonLabels())},
		}, nil)
		require.Empty(t, tracked, "label %s", variant)
		require.False(t, rows["RookOperator payments/tools"], "label %s: no operator row", variant)
		require.False(t, rows["Pod payments/rook-ceph-tools-0"], "label %s: nothing of payments is reported", variant)
	}

	signed := signedOperator(forged(map[string]string{"operator": "rook"}), "registry.example.com/mirror/rook/ceph:v1.20.7@sha256:abc", rookAccount)
	for name, tc := range map[string]struct {
		dep      unstructured.Unstructured
		cluster  bool
		bindings []unstructured.Unstructured
		tracked  bool
	}{
		"image without the ServiceAccount": {dep: signedOperator(forged(map[string]string{"operator": "rook"}), rookImage, "default"),
			bindings: []unstructured.Unstructured{clusterRoleBinding("default-view", "payments/default")}},
		"ServiceAccount without the image": {dep: signedOperator(forged(map[string]string{"operator": "rook"}), "docker.io/library/busybox:1", rookAccount),
			bindings: []unstructured.Unstructured{clusterRoleBinding("rook-ceph-global", "payments/"+rookAccount)}},
		"another repository's ceph image": {dep: signedOperator(forged(map[string]string{"operator": "rook"}), "quay.io/someone/ceph:v1", rookAccount),
			bindings: []unstructured.Unstructured{clusterRoleBinding("rook-ceph-global", "payments/"+rookAccount)}},
		"image and ServiceAccount, no ClusterRoleBinding": {dep: signed},
		"a ClusterRoleBinding of that ServiceAccount elsewhere": {dep: signed,
			bindings: []unstructured.Unstructured{clusterRoleBinding("rook-ceph-global", "rook-ceph/"+rookAccount)}},
		"a ClusterRoleBinding of another ServiceAccount of payments": {dep: signed,
			bindings: []unstructured.Unstructured{clusterRoleBinding("payments-view", "payments/default")}},
		"image, ServiceAccount and a ClusterRoleBinding of it": {dep: signed, tracked: true,
			bindings: []unstructured.Unstructured{clusterRoleBinding("rook-ceph-global", "rook-ceph/"+rookAccount, "payments/"+rookAccount)}},
		"a CephCluster in the namespace": {dep: forged(map[string]string{"operator": "rook"}), cluster: true, tracked: true},
	} {
		t.Run(name, func(t *testing.T) {
			items := map[string][]unstructured.Unstructured{"Deployment": {tc.dep}, "ClusterRoleBinding": tc.bindings}
			if tc.cluster {
				items["CephCluster"] = []unstructured.Unstructured{cephClusterIn("payments")}
			}
			rows, tracked, _ := evidenceScan(t, items, nil)
			require.Equal(t, tc.tracked, slices.Contains(tracked, "payments"))
			require.Equal(t, tc.tracked, rows["RookOperator payments/tools"])
		})
	}
}

// Spec: agent-data-scope criterion 11. Whoever may create
// a Deployment in payments writes every field of it: the Rook operator's
// labels, its image and its ServiceAccount name, and a selector over another
// team's pods. The apiserver checks neither that the ServiceAccount exists
// nor that the pods run, so this forged operator carries the whole signature
// and still tracks nothing: no ClusterRoleBinding binds rook-ceph-system of
// payments, and a RoleBinding, which a namespace admin can create, is not
// read. Nothing of payments is reported, and no read scope or log scope
// opens there.
func TestForgedOperatorSignatureDoesNotTrackNamespace(t *testing.T) {
	forged := signedOperator(operatorFixtureDeployment("payments", "rook-ceph-operator", map[string]string{"app": "rook-ceph-operator"}),
		"docker.io/rook/ceph:v1.20.7", "rook-ceph-system")
	forged.Object["spec"].(map[string]interface{})["selector"] = map[string]interface{}{"matchLabels": map[string]interface{}{"team": "billing"}}
	roleBinding := universeObject("RoleBinding", "payments", "rook-ceph-system", nil)
	roleBinding.Object["subjects"] = []interface{}{map[string]interface{}{"kind": "ServiceAccount", "name": "rook-ceph-system", "namespace": "payments"}}
	items := map[string][]unstructured.Unstructured{
		"Deployment":         {forged},
		"Pod":                {universeObject("Pod", "payments", "rook-ceph-operator-0", map[string]interface{}{"app": "rook-ceph-operator", "team": "billing"})},
		"RoleBinding":        {roleBinding},
		"ClusterRoleBinding": {clusterRoleBinding("rook-ceph-global", "rook-ceph/rook-ceph-system")},
		"CephCluster":        {cephClusterIn("rook-ceph")},
	}
	res := evidenceScanResult(t, items, nil)
	require.False(t, res.partial)
	require.Equal(t, []string{"rook-ceph"}, res.tracked)
	require.Empty(t, res.only)
	for row := range res.rows {
		require.NotContains(t, row, " payments/", "nothing of payments is reported")
	}
}

// Spec: agent-data-scope criterion 11. An agent the chart did not grant the
// ClusterRoleBinding read (rbac.operatorInstall.enabled=false) has no binding
// evidence: the signed operator outside a CephCluster's namespace is not
// admitted and the scan stays complete. Any other failure of that read fails
// the operator scans: the scan is partial and the tracked set keeps its
// published value.
func TestUnreadableOperatorBindings(t *testing.T) {
	signed := signedOperator(operatorFixtureDeployment("rook-operator", "rook-ceph-operator", map[string]string{"operator": "rook"}),
		"docker.io/rook/ceph:v1.20.7", "rook-ceph-system")
	items := map[string][]unstructured.Unstructured{
		"Deployment":         {signed},
		"ClusterRoleBinding": {clusterRoleBinding("rook-ceph-global", "rook-operator/rook-ceph-system")},
		"CephCluster":        {cephClusterIn("rook-ceph")},
	}

	forbidden := map[string]error{"ClusterRoleBinding": apierrors.NewForbidden(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "clusterrolebindings"}, "", nil)}
	res := evidenceScanResult(t, items, forbidden, "rook-ceph", "rook-operator")
	require.False(t, res.partial, "a missing grant is no evidence, not a failed source")
	require.Equal(t, []string{"rook-ceph"}, res.tracked)
	require.False(t, res.rows["RookOperator rook-operator/rook-ceph-operator"])

	failed := map[string]error{"ClusterRoleBinding": errors.New("apiserver timeout")}
	res = evidenceScanResult(t, items, failed, "rook-ceph", "rook-operator")
	require.True(t, res.partial)
	require.Equal(t, []string{"rook-ceph", "rook-operator"}, res.tracked, "a failed read never narrows the tracked set")
	require.False(t, res.rows["RookOperator rook-operator/rook-ceph-operator"])

	res = evidenceScanResult(t, items, nil)
	require.False(t, res.partial)
	require.Equal(t, []string{"rook-ceph", "rook-operator"}, res.tracked)
	require.True(t, res.rows["RookOperator rook-operator/rook-ceph-operator"])
}

// Spec: agent-data-scope criterion 11. The ceph-csi controller-manager name
// rule tracks nothing by itself: the namespace needs a csi.ceph.io Driver or
// OperatorConfig CR, a CephCluster, or the operator's image under a ceph-csi
// ServiceAccount that a ClusterRoleBinding binds.
func TestCSINameRuleNeedsDriverCR(t *testing.T) {
	forged := operatorFixtureDeployment("payments", "tools-ceph-csi-controller-manager", nil)
	for name, tc := range map[string]struct {
		items   map[string][]unstructured.Unstructured
		tracked bool
	}{
		"name alone": {items: map[string][]unstructured.Unstructured{"Deployment": {forged}}},
		"a Driver CR elsewhere": {items: map[string][]unstructured.Unstructured{"Deployment": {forged},
			"Driver": {universeObject("Driver", "ceph-csi", "rbd.csi.ceph.com", nil)}}},
		"a Driver CR": {tracked: true, items: map[string][]unstructured.Unstructured{"Deployment": {forged},
			"Driver": {universeObject("Driver", "payments", "nfs.csi.ceph.com", nil)}}},
		"an OperatorConfig CR": {tracked: true, items: map[string][]unstructured.Unstructured{"Deployment": {forged},
			"OperatorConfig": {universeObject("OperatorConfig", "payments", "ceph-csi-operator-config", nil)}}},
		"a CephCluster": {tracked: true, items: map[string][]unstructured.Unstructured{"Deployment": {forged},
			"CephCluster": {cephClusterIn("payments")}}},
		"the operator's image and ServiceAccount": {items: map[string][]unstructured.Unstructured{
			"Deployment": {signedOperator(forged, "quay.io/cephcsi/ceph-csi-operator:v1.0.5", "ceph-csi")}}},
		"the operator's image and a ClusterRoleBinding of its ServiceAccount": {tracked: true, items: map[string][]unstructured.Unstructured{
			"Deployment":         {signedOperator(forged, "quay.io/cephcsi/ceph-csi-operator:v1.0.5", "ceph-csi")},
			"ClusterRoleBinding": {clusterRoleBinding("ceph-csi-manager-rolebinding", "payments/ceph-csi")}}},
		"the image under another, bound ServiceAccount": {items: map[string][]unstructured.Unstructured{
			"Deployment":         {signedOperator(forged, "quay.io/cephcsi/ceph-csi-operator:v1.0.5", "default")},
			"ClusterRoleBinding": {clusterRoleBinding("default-view", "payments/default")}}},
	} {
		t.Run(name, func(t *testing.T) {
			rows, tracked, _ := evidenceScan(t, tc.items, nil)
			require.Equal(t, tc.tracked, slices.Contains(tracked, "payments"), "tracked %v", tracked)
			require.Equal(t, tc.tracked, rows["CSIOperator payments/tools-ceph-csi-controller-manager"])
		})
	}
}

// Spec: agent-data-scope criterion 12 (OD-H1). A namespace only an admitted
// operator makes tracked is operator-only: it is published with the
// selectors of its operators' Deployments, which on-demand log reads there
// are limited to. A namespace with a CephCluster or a ceph-csi CR is not.
func TestOperatorOnlyNamespaceScope(t *testing.T) {
	rookOp := signedOperator(operatorFixtureDeployment("rook-operator", "rook-ceph-operator", map[string]string{"operator": "rook"}),
		"docker.io/rook/ceph:v1.20.7", "rook-ceph-system")
	csiOp := signedOperator(operatorFixtureDeployment("csi-operator", "ceph-csi-controller-manager", nil),
		"quay.io/cephcsi/ceph-csi-operator:v1.0.5", "ceph-csi")
	clusterOp := signedOperator(operatorFixtureDeployment("rook-ceph", "rook-ceph-operator", map[string]string{"operator": "rook"}),
		"docker.io/rook/ceph:v1.20.7", "rook-ceph-system")
	driverOp := operatorFixtureDeployment("ceph-csi", "ceph-csi-controller-manager", nil)
	_, tracked, only := evidenceScan(t, map[string][]unstructured.Unstructured{
		"Deployment":         {rookOp, csiOp, clusterOp, driverOp},
		"CephCluster":        {cephClusterIn("rook-ceph")},
		"Driver":             {universeObject("Driver", "ceph-csi", "rbd.csi.ceph.com", nil)},
		"ClusterRoleBinding": {clusterRoleBinding("rook-ceph-global", "rook-operator/rook-ceph-system"), clusterRoleBinding("ceph-csi-manager-rolebinding", "csi-operator/ceph-csi")},
	}, nil)
	require.Equal(t, []string{"ceph-csi", "csi-operator", "rook-ceph", "rook-operator"}, tracked)
	require.Equal(t, []string{"csi-operator", "rook-operator"}, slices.Sorted(maps.Keys(only)))

	selects := func(ns string, podLabels map[string]string) bool {
		for _, sel := range only[ns] {
			if sel.Matches(labels.Set(podLabels)) {
				return true
			}
		}
		return false
	}
	require.True(t, selects("rook-operator", map[string]string{"app": "rook-ceph-operator", "pod-template-hash": "x"}))
	require.False(t, selects("rook-operator", map[string]string{"app": "rook-ceph-tools"}), "another pod of an operator-only namespace")
	require.True(t, selects("csi-operator", map[string]string{"app": "ceph-csi-controller-manager"}))
	require.False(t, selects("csi-operator", map[string]string{"app": "rook-ceph-operator"}))
}

// Spec: agent-data-scope criterion 11. When the csi.ceph.io CRs cannot be
// read, a CSI operator that needs them as evidence leaves its namespace as
// the last scan published it: a tracked one stays (a failed source never
// narrows the set), an untracked one is not added (nothing is tracked without
// evidence), and the other namespaces are published as decided.
func TestUnreadableCSIEvidenceKeepsNamespaceMembership(t *testing.T) {
	items := map[string][]unstructured.Unstructured{
		"Deployment":  {operatorFixtureDeployment("csi-system", "ceph-csi-controller-manager", nil)},
		"CephCluster": {cephClusterIn("rook-ceph")},
	}
	failure := map[string]error{"Driver": errors.New("apiserver timeout")}

	rows, tracked, _ := evidenceScan(t, items, failure, "rook-ceph", "csi-system")
	require.Equal(t, []string{"csi-system", "rook-ceph"}, tracked, "a tracked namespace whose evidence could not be read stays")
	require.False(t, rows["CSIOperator csi-system/ceph-csi-controller-manager"], "an undecided operator is not reported")

	_, tracked, _ = evidenceScan(t, items, failure)
	require.Equal(t, []string{"rook-ceph"}, tracked, "an untracked one is not added")
}

// Spec: agent-data-scope criterion 14 (Concurrency). The read and log scopes
// are built from one published scope: while scans publish in turn a
// namespace tracked as operator-only and one tracked as a Ceph namespace,
// every read sees operator-only exactly the tracked namespace its own scan
// made so. Read as separate values, a publication in between could show the
// operator-only namespace tracked with no operator selectors, which opens
// all of its Ceph-labelled pods to on-demand log reads.
func TestTrackedScopeIsOneSnapshot(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	operatorScan := func() {
		d.publishTrackedNamespaces(map[string]struct{}{"operators": {}}, map[string][]labels.Selector{"operators": {labels.Everything()}}, nil)
	}
	cephScan := func() { d.publishTrackedNamespaces(map[string]struct{}{"rook-ceph": {}}, nil, nil) }
	operatorScan()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20000; i++ {
			cephScan()
			operatorScan()
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		scope := d.TrackedScope()
		_, operatorOnly := scope.OperatorOnly["operators"]
		require.Equal(t, slices.Contains(scope.Rook, "operators"), operatorOnly, "tracked %v, operator-only %v", scope.Rook, slices.Collect(maps.Keys(scope.OperatorOnly)))
	}
}
