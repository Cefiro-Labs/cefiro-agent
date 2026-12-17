package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/capacity"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// optionalGroups are the API groups discovery can run without
// (docs/specs/agent-connection.md, criterion 29): snapshots, group snapshots
// the CSI-Addons replication and fence kinds, and the ceph-csi-operator CRs. A denied read of their kinds only warns at
// startup; their scan sources then fail, so every full scan stays partial.
var optionalGroups = map[string]bool{snapshotAPIGroup: true, groupSnapshotAPIGroup: true, cephCSIAPIGroup: true,
	replicationAPIGroup: true, csiAddonsAPIGroup: true}

// configMapGVK and monEndpointsSelector are scanCSIProfiles' listing of each
// Rook cluster's rook-ceph-mon-endpoints ConfigMap, selected by name (it
// carries no labels). It is read, never reported. operatorConfigSelector is
// the one ConfigMap the agent reports, rook-ceph-operator-config, which the
// full scan lists and a watcher watches by that name alone
// (docs/specs/agent-data-scope.md).
var (
	configMapGVK           = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"}
	monEndpointsSelector   = "metadata.name=rook-ceph-mon-endpoints"
	operatorConfigSelector = "metadata.name=" + operatorConfigName
)

// operatorConfigName is the one ConfigMap the agent reports.
const operatorConfigName = "rook-ceph-operator-config"

// RequiredAccess is the Kubernetes access discovery reads with, for the
// pre-flight, derived from what it lists and watches: list on every kind the
// full scan lists (scannedKinds, the CSI profile scan's mon-endpoints
// ConfigMaps, the capacity census), list and watch on every watched kind
// (watchTargets, workloadWatchGVKs), list on Events, and get on CRDs, which
// confirms that a CRD kind is absent. A field selector on one name becomes a
// named review, as the chart grants it. The ClusterRoleBinding read that
// corroborates an operator (workloadIndex.operatorAccountBound) is not
// declared: the chart grants it only with operator installation, and without
// it the scan goes on complete, with that evidence missing.
func RequiredAccess() []kube.Access {
	var out []kube.Access
	read := func(gvk schema.GroupVersionKind, fieldSelector string, verbs ...string) {
		out = append(out, kube.ReadAccess(gvk, fieldSelector, optionalGroups[gvk.Group], verbs...)...)
	}
	for _, gvk := range scannedKinds {
		read(gvk, "", "list")
	}
	// The fence classes are listed to classify the fences, never reported.
	read(networkFenceClassGVK, "", "list")
	for _, t := range watchTargets() {
		read(t.gvk, t.fieldSelector, "list", "watch")
	}
	for _, gvk := range workloadWatchGVKs {
		read(gvk, "", "list", "watch")
	}
	read(eventGVK, "", "list")
	read(configMapGVK, monEndpointsSelector, "list")
	out = append(out, capacity.ClustersAccess()...)
	return append(out, kube.ConfirmAbsenceAccess)
}
