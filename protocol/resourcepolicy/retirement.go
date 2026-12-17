package resourcepolicy

import (
	"encoding/json"
	"net"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// The retirement of an unrecoverable Ceph cluster (docs/specs/cluster-retirement.md):
// the one finalizer patch the write scope admits outside the recovery kinds,
// and the two live proofs the API and the agent both judge with.

// RetirementMonSelector selects the monitor Pods of a Rook cluster in its namespace.
const RetirementMonSelector = "app=rook-ceph-mon"

// RetirementMonLabel is the label of RetirementMonSelector, for a reader that filters a namespace's Pods itself.
const (
	RetirementMonLabel      = "app"
	RetirementMonLabelValue = "rook-ceph-mon"
)

// rookStatusFailure starts the message Rook's status check writes into
// status.ceph.details when it cannot reach the monitors.
const rookStatusFailure = "failed to get status"

const objectBucketFinalizer = "objectbucket.io/finalizer"

// RookDisasterProtectionFinalizer is the finalizer Rook puts on the monitors'
// ConfigMap and Secret so a CephCluster deleted by mistake can be restored.
const RookDisasterProtectionFinalizer = "ceph.rook.io/disaster-protection"

// The two objects of a cluster's namespace that carry it, by name.
const (
	MonEndpointsConfigMapName = "rook-ceph-mon-endpoints"
	MonSecretName             = "rook-ceph-mon" //nolint:gosec // the name of Rook's monitor Secret, not a credential
)

// monCleanupObjects are the core objects a retirement releases, by kind and name.
var monCleanupObjects = map[groupKind]string{
	{coreGroup, "ConfigMap"}: MonEndpointsConfigMapName,
	{coreGroup, "Secret"}:    MonSecretName,
}

// RetirementMonitorObject reports whether name is the monitors' object of
// that core kind (the ConfigMap of the endpoints, the Secret of the keyring).
func RetirementMonitorObject(group, kind, name string) bool {
	want, ok := monCleanupObjects[groupKind{group, kind}]
	return ok && want == name
}

// MonitorSecretProbe reports whether a list request is the one Secret read an
// agent serves: the existence probe of the monitors' Secret in a namespace no
// command is kept out of. The agent answers metadata only (name, namespace,
// uid, deletionTimestamp, finalizers), never a byte of data.
func MonitorSecretProbe(group, kind, namespace, exactName string, scope CommandScope) bool {
	return group == coreGroup && kind == "Secret" && exactName == MonSecretName && namespace != "" && !scope.ReservedNamespace(namespace)
}

// retirementRookKinds are the ceph.rook.io kinds whose Rook finalizer a
// retirement may remove, in the order a retirement removes them. The bucket
// claims and their ObjectBuckets sit between the store's users and the store.
// A CephClient is the last dependent: Rook holds it for the cluster alone.
var retirementRookKinds = []string{
	agentwire.CephBlockPoolRadosNamespaceKind, agentwire.CephFilesystemSubVolumeGroupKind,
	agentwire.CephObjectStoreUserKind, agentwire.CephObjectStoreKind, agentwire.CephRBDMirrorKind,
	agentwire.CephFilesystemKind, agentwire.CephBlockPoolKind, agentwire.CephClientKind, agentwire.CephClusterKind,
}

// retirementGatedDeleteKinds are the kinds only a retirement deletes: no
// delete route sends a guarded delete of a CephRBDMirror, of a CephClient or
// of an ObjectBucket. The write scope admits their guarded delete and the
// agent runs it only behind the live gate that proves their cluster dead
// (docs/specs/kubernetes-writes.md, criterion 88). A CephClient has no other
// write at all: deleting one of a living cluster makes Rook remove its cephx
// user (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 109).
var retirementGatedDeleteKinds = kindSet(
	groupKind{rookGroup, agentwire.CephRBDMirrorKind},
	groupKind{rookGroup, agentwire.CephClientKind},
	groupKind{objectBucketGroup, agentwire.ObjectBucketKind},
	groupKind{csiGroup, agentwire.CephConnectionKind},
	groupKind{csiGroup, agentwire.ClientProfileKind},
)

// retirementClusterScopedKinds are the retirement kinds that have no
// namespace: the ObjectBucket a bucket claim is bound to.
var retirementClusterScopedKinds = kindSet(groupKind{objectBucketGroup, agentwire.ObjectBucketKind})

// RetirementKind is one kind a retirement removes.
type RetirementKind struct{ Group, Version, Kind string }

// RetirementKinds lists the kinds a retirement removes, in removal order: the
// dependents first, the CephCluster last.
func RetirementKinds() []RetirementKind {
	out := make([]RetirementKind, 0, len(retirementRookKinds)+2)
	for _, kind := range retirementRookKinds {
		if kind == agentwire.CephObjectStoreKind {
			out = append(out,
				RetirementKind{Group: objectBucketGroup, Version: "v1alpha1", Kind: agentwire.ObjectBucketClaimKind},
				RetirementKind{Group: objectBucketGroup, Version: "v1alpha1", Kind: agentwire.ObjectBucketKind})
		}
		out = append(out, RetirementKind{Group: rookGroup, Version: "v1", Kind: kind})
	}
	return out
}

// RetirementGatedDelete reports whether a guarded delete of group and kind is
// one only a retirement sends, which the agent runs behind its live gate.
func RetirementGatedDelete(group, kind string) bool {
	return retirementGatedDeleteKinds[groupKind{group, kind}]
}

// RetirementClusterScoped reports whether the retirement kind has no namespace.
func RetirementClusterScoped(group, kind string) bool {
	return retirementClusterScopedKinds[groupKind{group, kind}]
}

// RetirementFinalizer names the one finalizer a retirement may remove from an
// object of group and kind: Rook's own (<kind in lower case>.ceph.rook.io),
// or the bucket provisioner's on a claim and on its ObjectBucket. Any other
// kind has none.
func RetirementFinalizer(group, kind string) (string, bool) {
	switch group {
	case rookGroup:
		for _, known := range retirementRookKinds {
			if kind == known {
				return strings.ToLower(kind) + "." + rookGroup, true
			}
		}
	case objectBucketGroup:
		if kind == agentwire.ObjectBucketClaimKind || kind == agentwire.ObjectBucketKind {
			return objectBucketFinalizer, true
		}
	}
	return "", false
}

// RetirementFinalizerFor is RetirementFinalizer for the object named name: it
// also knows the disaster-protection finalizer of the monitors' ConfigMap and
// Secret, and those two only by their names.
func RetirementFinalizerFor(group, kind, name string) (string, bool) {
	if RetirementMonitorObject(group, kind, name) {
		return RookDisasterProtectionFinalizer, true
	}
	if group == coreGroup {
		return "", false
	}
	return RetirementFinalizer(group, kind)
}

// retirementFinalizerPatchAdmitted reports whether a patch is the retirement
// finalizer removal of one named object the scope may reach: an object of a
// namespace no command is kept out of, or, for the kind without one, an
// object that names none.
func retirementFinalizerPatchAdmitted(group, kind, namespace, name, patchType, data string, scope CommandScope) bool {
	if _, retirement := ParseRetirementFinalizerPatch(group, kind, name, patchType, data); !retirement || name == "" {
		return false
	}
	if RetirementClusterScoped(group, kind) {
		return namespace == ""
	}
	return namespace != "" && !scope.ReservedNamespace(namespace)
}

// RetirementFinalizerRemoval is what a retirement finalizer patch does: on the
// object of UID, remove Finalizer, found at Index of metadata.finalizers.
type RetirementFinalizerRemoval struct {
	UID       string
	Index     int
	Finalizer string
}

// RetirementFinalizerPatch is the canonical JSON patch of a removal: a test of
// the UID, a test of the finalizer at its index and the remove of that index.
// Kubernetes applies the three or none.
func RetirementFinalizerPatch(r RetirementFinalizerRemoval) string {
	uid, _ := json.Marshal(r.UID)
	finalizer, _ := json.Marshal(r.Finalizer)
	path := "/metadata/finalizers/" + strconv.Itoa(r.Index)
	return EncodeJSONPatch([]JSONPatchOperation{
		{Op: "test", Path: "/metadata/uid", Value: uid},
		{Op: "test", Path: path, Value: finalizer},
		{Op: "remove", Path: path},
	})
}

// ParseRetirementFinalizerPatch reads a patch of group, kind and name as a
// retirement finalizer removal. It is one only in the exact shape of
// RetirementFinalizerPatch, for a kind that has a retirement finalizer and
// with that finalizer: the write scope admits no other patch that removes a
// finalizer from these kinds, and the agent runs every patch this reads
// behind its live gate (docs/specs/kubernetes-writes.md, criterion 88).
func ParseRetirementFinalizerPatch(group, kind, name, patchType, data string) (RetirementFinalizerRemoval, bool) {
	var none RetirementFinalizerRemoval
	want, known := RetirementFinalizerFor(group, kind, name)
	if !known || patchType != "json" {
		return none, false
	}
	ops, err := DecodeJSONPatch(data)
	if err != nil || len(ops) != 3 {
		return none, false
	}
	if ops[0].Op != "test" || ops[0].Path != "/metadata/uid" || ops[1].Op != "test" || ops[2].Op != "remove" || ops[1].Path != ops[2].Path {
		return none, false
	}
	rawIndex, ok := strings.CutPrefix(ops[1].Path, "/metadata/finalizers/")
	index, err := strconv.Atoi(rawIndex)
	if !ok || err != nil || index < 0 || strconv.Itoa(index) != rawIndex {
		return none, false
	}
	var uid, finalizer string
	if json.Unmarshal(ops[0].Value, &uid) != nil || json.Unmarshal(ops[1].Value, &finalizer) != nil || uid == "" || finalizer != want {
		return none, false
	}
	return RetirementFinalizerRemoval{UID: uid, Index: index, Finalizer: finalizer}, true
}

// ExternalCephCluster reports whether a CephCluster object consumes a Ceph
// that runs elsewhere (spec.external.enable): it has no monitor Pods of its
// own, so their absence proves nothing, and it is never retired.
func ExternalCephCluster(cluster map[string]any) bool {
	spec, _ := cluster["spec"].(map[string]any)
	external, _ := spec["external"].(map[string]any)
	return external["enable"] == true
}

// RookCannotReachCeph reports whether a live CephCluster's own status says
// Rook cannot reach Ceph: status.ceph.health is HEALTH_ERR and one message of
// status.ceph.details starts with Rook's "failed to get status". It returns
// that message. Any other status, a missing one included, is not the proof.
func RookCannotReachCeph(cluster map[string]any) (string, bool) {
	status, _ := cluster["status"].(map[string]any)
	ceph, _ := status["ceph"].(map[string]any)
	if ceph["health"] != "HEALTH_ERR" {
		return "", false
	}
	details, _ := ceph["details"].(map[string]any)
	for _, raw := range details {
		detail, _ := raw.(map[string]any)
		if message, _ := detail["message"].(string); strings.HasPrefix(strings.ToLower(strings.TrimSpace(message)), rookStatusFailure) {
			return message, true
		}
	}
	return "", false
}

// RunningMonPods names the Pods among pods that are a Rook monitor
// (app=rook-ceph-mon) of namespace with status.phase Running. A retirement
// needs none.
func RunningMonPods(pods []map[string]any, namespace string) []string {
	var running []string
	for _, pod := range MonObjects(pods, namespace) {
		if status, _ := pod["status"].(map[string]any); status["phase"] == "Running" {
			name, _ := pod["metadata"].(map[string]any)["name"].(string)
			running = append(running, name)
		}
	}
	return running
}

// MonObjects are the objects among objects that carry the monitor label
// (app=rook-ceph-mon) in namespace: the monitor Pods of a list of Pods, the
// monitor Deployments of a list of Deployments.
func MonObjects(objects []map[string]any, namespace string) []map[string]any {
	var mons []map[string]any
	for _, object := range objects {
		metadata, _ := object["metadata"].(map[string]any)
		labels, _ := metadata["labels"].(map[string]any)
		if metadata["namespace"] == namespace && labels[RetirementMonLabel] == RetirementMonLabelValue {
			mons = append(mons, object)
		}
	}
	return mons
}

// RetirementCSIKind reports whether kind is one of the two ceph-csi-operator
// kinds Rook leaves behind for a cluster (a CephConnection named after the
// cluster's namespace and the ClientProfiles that name it): a retirement
// deletes them behind the same live gate as every other cluster object, and
// attributes them by the cluster's monitors (docs/specs/cluster-retirement.md,
// D6). ClientProfileMappings, Drivers and the OperatorConfig are never theirs.
func RetirementCSIKind(group, kind string) bool {
	return group == csiGroup && (kind == agentwire.CephConnectionKind || kind == agentwire.ClientProfileKind)
}

// AddrHost strips the port from a monitor address, tolerating bare hosts and
// IPv6 brackets. Ports legitimately differ across sources (msgr1 6789 against
// msgr2 3300), so cluster matching compares hosts only.
func AddrHost(addr string) string {
	if h, _, err := net.SplitHostPort(addr); err == nil {
		return h
	}
	return strings.Trim(addr, "[]")
}

// MonEndpointHosts parses the data of a rook-ceph-mon-endpoints ConfigMap
// ("a=10.0.0.1:6789,b=10.0.0.2:6789") into the set of monitor hosts.
func MonEndpointHosts(endpoints string) map[string]struct{} {
	hosts := make(map[string]struct{})
	for _, part := range strings.Split(endpoints, ",") {
		if _, addr, ok := strings.Cut(part, "="); ok {
			if h := AddrHost(strings.TrimSpace(addr)); h != "" {
				hosts[h] = struct{}{}
			}
		}
	}
	return hosts
}

// CSIConnectionOfCluster reports whether a CephConnection is the one Rook made
// for the cluster of clusterNamespace: it is named after that namespace and
// every monitor it lists is a host of the cluster's rook-ceph-mon-endpoints
// (endpointsData). A name alone, or monitors alone, attribute nothing: a hand
// made connection may carry the name, and two clusters may share hosts.
func CSIConnectionOfCluster(connection map[string]any, clusterNamespace, endpointsData string) bool {
	metadata, _ := connection["metadata"].(map[string]any)
	if name, _ := metadata["name"].(string); clusterNamespace == "" || name != clusterNamespace {
		return false
	}
	spec, _ := connection["spec"].(map[string]any)
	monitors, _ := spec["monitors"].([]any)
	hosts := MonEndpointHosts(endpointsData)
	if len(monitors) == 0 || len(hosts) == 0 {
		return false
	}
	for _, raw := range monitors {
		addr, _ := raw.(string)
		if _, ok := hosts[AddrHost(strings.TrimSpace(addr))]; !ok {
			return false
		}
	}
	return true
}

// CSIProfileOfConnection reports whether a ClientProfile names the
// CephConnection (spec.cephConnectionRef.name) in the connection's namespace.
func CSIProfileOfConnection(profile, connection map[string]any) bool {
	pm, _ := profile["metadata"].(map[string]any)
	cm, _ := connection["metadata"].(map[string]any)
	spec, _ := profile["spec"].(map[string]any)
	ref, _ := spec["cephConnectionRef"].(map[string]any)
	refName, _ := ref["name"].(string)
	profileNamespace, _ := pm["namespace"].(string)
	connectionNamespace, _ := cm["namespace"].(string)
	connectionName, _ := cm["name"].(string)
	return refName != "" && refName == connectionName && profileNamespace == connectionNamespace
}

// CSIVolumeNamesProfile reports whether a PersistentVolume is a ceph-csi one
// whose clusterID is the ClientProfile's name: the volume still reaches Ceph
// through that profile.
func CSIVolumeNamesProfile(volume map[string]any, profileName string) bool {
	spec, _ := volume["spec"].(map[string]any)
	csi, _ := spec["csi"].(map[string]any)
	driver, _ := csi["driver"].(string)
	attributes, _ := csi["volumeAttributes"].(map[string]any)
	clusterID, _ := attributes["clusterID"].(string)
	return profileName != "" && strings.HasSuffix(driver, ".csi.ceph.com") && clusterID == profileName
}
