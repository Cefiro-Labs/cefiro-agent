package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// RetirementTerminatingGrace is how long an object must have been Terminating
// before the agent takes Rook's finalizer off it: Rook gets its chance to
// finalize the object first (docs/specs/cluster-retirement.md, criterion 12).
const RetirementTerminatingGrace = 5 * time.Second

// retireNow is the clock of the Terminating grace; a test replaces it.
var retireNow = time.Now

var (
	retireClusterGVK = schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
	retirePodGVK     = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
	retireClassGVK   = schema.GroupVersionKind{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}
)

// HandleRetireFinalizer runs a retirement finalizer patch: the removal of
// Rook's own finalizer from one Terminating object of an unrecoverable Ceph
// cluster. The write scope admitted the patch by its shape alone, so every
// precondition is proven here, from the cluster and not from the command: the
// object is the one named (UID), has been Terminating for the grace and holds
// that finalizer at that index, and the CephCluster it hangs from is the only
// one of its namespace, is not external, carries Rook's failed status and has
// no monitor Pod Running. A proof that does not hold is refused with
// mutation_not_started and nothing is patched. A patch Kubernetes refuses
// because the object changed after it was read is sent again, after reading
// and proving everything again, RetirementFinalizerAttempts times in all
// (docs/specs/cluster-retirement.md, criteria 12 and 13).
func HandleRetireFinalizer(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.UpdateResourceRequest, removal resourcepolicy.RetirementFinalizerRemoval) *pb.CommandResult {
	res := &pb.UpdateResourceResponse{}
	answer := func(notStarted bool) *pb.CommandResult {
		return &pb.CommandResult{CommandId: cmdID, MutationNotStarted: notStarted, Payload: &pb.CommandResult_UpdateResourceResponse{UpdateResourceResponse: res}}
	}
	refuse := func(refusal string) *pb.CommandResult {
		res.Error = "retirement refused: " + refusal
		return answer(true)
	}
	if req == nil || req.GetName() == "" || (req.GetNamespace() == "") != resourcepolicy.RetirementClusterScoped(req.GetGroup(), req.GetKind()) {
		return refuse("the patch names no object")
	}
	if req.GetDryRun() {
		return refuse("a finalizer removal has no dry run")
	}
	gvk := schema.GroupVersionKind{Group: req.GetGroup(), Version: req.GetApiVersion(), Kind: req.GetKind()}
	// raced is the last patch Kubernetes refused because the object changed,
	// and seen the resourceVersion that patch tested.
	var raced error
	seen := ""
	for attempt := 1; ; attempt++ {
		target, refusal := retireFinalizerTarget(ctx, rm, gvk, req, removal)
		if refusal != "" {
			return refuse(refusal)
		}
		if raced != nil && target.GetResourceVersion() == seen {
			// The object is as the refused patch saw it: the refusal was not a race.
			res.Error = raced.Error()
			return answer(writeNotStarted(raced))
		}
		seen = target.GetResourceVersion()
		patch, err := retireFinalizerPatch(removal, seen)
		if err != nil {
			return refuse("cannot encode the patch: " + err.Error())
		}
		updated, err := rm.PatchResource(ctx, gvk, req.GetNamespace(), req.GetName(), patch, types.JSONPatchType)
		if err == nil {
			res.JsonOutput = retireOutput(updated)
			return answer(false)
		}
		if attempt >= RetirementFinalizerAttempts || !retirePatchRaced(err) {
			res.Error = err.Error()
			return answer(writeNotStarted(err))
		}
		raced = err
	}
}

// RetirementFinalizerAttempts is how many times the agent sends a retirement
// finalizer patch that Kubernetes refuses because the object changed: Rook
// keeps writing the status of a Terminating object, so the resourceVersion
// the patch tests can be old by the time it arrives.
const RetirementFinalizerAttempts = 3

// retirePatchRaced reports a patch Kubernetes refused as a conflict or as a
// failed JSON patch test (422): what a changed resourceVersion answers.
func retirePatchRaced(err error) bool {
	return k8serrors.IsConflict(err) || k8serrors.IsInvalid(err)
}

// retireFinalizerTarget reads the object of a finalizer removal and proves
// every precondition on it, live. The refusal is empty when all hold.
func retireFinalizerTarget(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, req *pb.UpdateResourceRequest, removal resourcepolicy.RetirementFinalizerRemoval) (*unstructured.Unstructured, string) {
	monitor := resourcepolicy.RetirementMonitorObject(gvk.Group, gvk.Kind, req.GetName())
	target, refusal := retireTargetOf(ctx, rm, gvk, req.GetNamespace(), req.GetName(), removal.UID, monitor)
	if refusal != "" {
		return nil, refusal
	}
	if monitor {
		return retireMonitorTarget(ctx, rm, gvk, target, removal)
	}
	deleted := target.GetDeletionTimestamp()
	if deleted == nil {
		return nil, fmt.Sprintf("not_terminating: %s %s/%s is not being deleted; delete it first", gvk.Kind, req.GetNamespace(), req.GetName())
	}
	if retireNow().Sub(deleted.Time) < RetirementTerminatingGrace {
		return nil, fmt.Sprintf("terminating_too_recently: %s %s/%s has been Terminating for less than %s", gvk.Kind, req.GetNamespace(), req.GetName(), RetirementTerminatingGrace)
	}
	finalizers := target.GetFinalizers()
	if removal.Index >= len(finalizers) || finalizers[removal.Index] != removal.Finalizer {
		return nil, fmt.Sprintf("finalizer_moved: %s is not finalizer %d of %s %s/%s", removal.Finalizer, removal.Index, gvk.Kind, req.GetNamespace(), req.GetName())
	}
	if err := retireProveDead(ctx, rm, gvk, target); err != nil {
		return nil, err.Error()
	}
	return target, ""
}

// retireOutput is the patched object as the answer carries it.
func retireOutput(updated *unstructured.Unstructured) string {
	if updated == nil || updated.GetAPIVersion() == "v1" {
		// A ConfigMap or Secret of the monitors: the answer to the patch holds
		// its data (the keyring among it), which never leaves the agent.
		return ""
	}
	raw, err := json.Marshal(updated.Object)
	if err != nil {
		return ""
	}
	return string(raw)
}

// retireFinalizerPatch is the removal pinned to what was just read: the UID,
// the resourceVersion and the finalizer at its index. Kubernetes applies all
// of it or nothing.
func retireFinalizerPatch(removal resourcepolicy.RetirementFinalizerRemoval, resourceVersion string) ([]byte, error) {
	path := fmt.Sprintf("/metadata/finalizers/%d", removal.Index)
	return json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": removal.UID},
		{"op": "test", "path": "/metadata/resourceVersion", "value": resourceVersion},
		{"op": "test", "path": path, "value": removal.Finalizer},
		{"op": "remove", "path": path},
	})
}

// HandleRetireDelete runs the guarded delete of a kind only a retirement
// deletes (a CephRBDMirror, an ObjectBucket). No delete route sends one, so
// the agent proves, live, what the retirement rests on before it deletes: the
// object is the one named (UID) and the CephCluster it hangs from is proven
// dead as for a finalizer removal. A proof that does not hold is refused with
// mutation_not_started and nothing is deleted
// (docs/specs/cluster-retirement.md, criterion 12).
func HandleRetireDelete(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.GuardedDeleteResourceRequest) *pb.CommandResult {
	refuse := func(format string, args ...any) *pb.CommandResult {
		return &pb.CommandResult{CommandId: cmdID, MutationNotStarted: true, Payload: &pb.CommandResult_DeleteResourceResponse{
			DeleteResourceResponse: &pb.DeleteResourceResponse{Error: "retirement refused: " + fmt.Sprintf(format, args...)}}}
	}
	resource := req.GetResource()
	if resource == nil || resource.GetName() == "" || req.GetExpectedUid() == "" ||
		(resource.GetNamespace() == "") != resourcepolicy.RetirementClusterScoped(resource.GetGroup(), resource.GetKind()) {
		return refuse("the delete names no object or no UID")
	}
	if resource.GetForce() {
		return refuse("a retirement never forces a delete")
	}
	gvk := schema.GroupVersionKind{Group: resource.GetGroup(), Version: resource.GetApiVersion(), Kind: resource.GetKind()}
	target, refusal := retireTarget(ctx, rm, gvk, resource.GetNamespace(), resource.GetName(), req.GetExpectedUid())
	if refusal != "" {
		return refuse("%s", refusal)
	}
	if target == nil { // retireTarget answers a refusal whenever it has no object; this keeps the proof explicit.
		return refuse("cannot read %s %s", gvk.Kind, resource.GetName())
	}
	if resourcepolicy.RetirementCSIKind(gvk.Group, gvk.Kind) {
		if err := retireProveCSI(ctx, rm, gvk, target); err != nil {
			return refuse("%v", err)
		}
		return HandleGuardedDeleteResource(ctx, cmdID, rm, req)
	}
	if err := retireProveDead(ctx, rm, gvk, target); err != nil {
		return refuse("%v", err)
	}
	return HandleGuardedDeleteResource(ctx, cmdID, rm, req)
}

// retireTarget reads the object a retirement write names and holds it to the
// UID the plan listed. The refusal is empty when it is that object.
func retireTarget(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, namespace, name, uid string) (*unstructured.Unstructured, string) {
	return retireTargetOf(ctx, rm, gvk, namespace, name, uid, false)
}

// retireTargetOf is retireTarget; metadataOnly reads the object's metadata and
// nothing else (the monitors' Secret is never read whole).
func retireTargetOf(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, namespace, name, uid string, metadataOnly bool) (*unstructured.Unstructured, string) {
	at := name
	if namespace != "" {
		at = namespace + "/" + name
	}
	target, found, err := retireGetOf(ctx, rm, gvk, namespace, name, metadataOnly)
	switch {
	case err != nil:
		return nil, fmt.Sprintf("cannot read %s %s: %v", gvk.Kind, at, err)
	case !found:
		return nil, fmt.Sprintf("object_gone: %s %s no longer exists", gvk.Kind, at)
	case string(target.GetUID()) != uid:
		return nil, fmt.Sprintf("object_replaced: %s %s is another object than the one reviewed", gvk.Kind, at)
	}
	return target, ""
}

// retireProveDead proves, live, that the CephCluster target hangs from is
// unrecoverable as far as Kubernetes can show it.
func retireProveDead(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, target *unstructured.Unstructured) error {
	clusterNamespace, err := retireClusterNamespace(ctx, rm, gvk, target)
	if err != nil {
		return err
	}
	return retireProveClusterDead(ctx, rm, clusterNamespace, gvk, target, false)
}

// retireGet reads one object by name; namespace is empty for a kind that has none.
func retireGet(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, namespace, name string) (*unstructured.Unstructured, bool, error) {
	return retireGetOf(ctx, rm, gvk, namespace, name, false)
}

// retireGetOf is retireGet; metadataOnly asks the apiserver for the metadata alone.
func retireGetOf(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, namespace, name string, metadataOnly bool) (*unstructured.Unstructured, bool, error) {
	list, err := rm.ListResources(ctx, gvk, kube.ListOptions{Namespace: namespace, FieldSelector: "metadata.name=" + name, MetadataOnly: metadataOnly})
	if err != nil {
		return nil, false, err
	}
	if list != nil {
		for i := range list.Items {
			if list.Items[i].GetName() == name && list.Items[i].GetNamespace() == namespace {
				return &list.Items[i], true, nil
			}
		}
	}
	return nil, false, nil
}

// retireClusterNamespace is the namespace of the CephCluster target hangs
// from: its own for a Rook object, and for a bucket claim or its ObjectBucket
// the objectStoreNamespace their bucket StorageClass names. One whose class is
// gone, is no Rook bucket class or names no namespace hangs from no cluster
// the agent can prove dead.
func retireClusterNamespace(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, target *unstructured.Unstructured) (string, error) {
	if gvk.Group == retireClusterGVK.Group {
		return target.GetNamespace(), nil
	}
	className, _, _ := unstructured.NestedString(target.Object, "spec", "storageClassName")
	if className == "" {
		return "", fmt.Errorf("claim_unattributed: %s %s names no StorageClass", gvk.Kind, target.GetName())
	}
	classes, err := rm.ListResources(ctx, retireClassGVK, kube.ListOptions{FieldSelector: "metadata.name=" + className})
	if err != nil {
		return "", fmt.Errorf("cannot read StorageClass %s: %w", className, err)
	}
	if classes != nil {
		for i := range classes.Items {
			class := &classes.Items[i]
			if class.GetName() != className {
				continue
			}
			provisioner, _, _ := unstructured.NestedString(class.Object, "provisioner")
			namespace, _, _ := unstructured.NestedString(class.Object, "parameters", "objectStoreNamespace")
			if namespace != "" && retireBucketProvisioner(provisioner) {
				return namespace, nil
			}
			return "", fmt.Errorf("claim_unattributed: StorageClass %s is no Rook bucket class that names its cluster's namespace", className)
		}
	}
	return "", fmt.Errorf("claim_unattributed: StorageClass %s does not exist", className)
}

// retireBucketProvisioner reports whether a StorageClass provisioner is a Rook
// bucket provisioner: "ceph.rook.io/bucket", or a name ending in
// ".ceph.rook.io/bucket". It is the API's objectstorage.IsBucketProvisioner,
// which this module cannot import.
func retireBucketProvisioner(provisioner string) bool {
	const bucket = "ceph.rook.io/bucket"
	return provisioner == bucket || strings.HasSuffix(provisioner, "."+bucket)
}

// retireProveClusterDead proves, live, that the Ceph cluster of namespace is
// unrecoverable as far as Kubernetes can show it.
//
// requireTerminating adds that the namespace's only CephCluster has been
// Terminating for at least RetirementTerminatingGrace: the cleanup objects of a
// retirement are taken only while the cluster's own delete is under way, which
// is what tells a dead cluster from one deleted by mistake
// (docs/specs/cluster-retirement.md, D2).
func retireProveClusterDead(ctx context.Context, rm kube.CommandResourceManager, namespace string, gvk schema.GroupVersionKind, target *unstructured.Unstructured, requireTerminating bool) error {
	clusters, err := rm.ListResources(ctx, retireClusterGVK, kube.ListOptions{Namespace: namespace})
	if err != nil {
		return fmt.Errorf("cannot read the CephCluster of %s: %w", namespace, err)
	}
	if clusters == nil || len(clusters.Items) != 1 {
		count := 0
		if clusters != nil {
			count = len(clusters.Items)
		}
		return fmt.Errorf("namespace_shared: namespace %s holds %d CephClusters, not one", namespace, count)
	}
	cluster := &clusters.Items[0]
	if gvk == retireClusterGVK && cluster.GetUID() != target.GetUID() {
		return fmt.Errorf("object_replaced: the CephCluster of %s is another object than the one reviewed", namespace)
	}
	if requireTerminating {
		deleted := cluster.GetDeletionTimestamp()
		if deleted == nil {
			return fmt.Errorf("cluster_not_terminating: CephCluster %s/%s is not being deleted; its delete comes first", namespace, cluster.GetName())
		}
		if retireNow().Sub(deleted.Time) < RetirementTerminatingGrace {
			return fmt.Errorf("terminating_too_recently: CephCluster %s/%s has been Terminating for less than %s", namespace, cluster.GetName(), RetirementTerminatingGrace)
		}
	}
	if resourcepolicy.ExternalCephCluster(cluster.Object) {
		return fmt.Errorf("external_cluster: CephCluster %s/%s is external", namespace, cluster.GetName())
	}
	if _, unreachable := resourcepolicy.RookCannotReachCeph(cluster.Object); !unreachable {
		return fmt.Errorf("rook_reaches_ceph: the status of CephCluster %s/%s does not say Rook cannot reach Ceph", namespace, cluster.GetName())
	}
	pods, err := rm.ListResources(ctx, retirePodGVK, kube.ListOptions{Namespace: namespace, LabelSelector: resourcepolicy.RetirementMonSelector})
	if err != nil {
		return fmt.Errorf("cannot read the monitor Pods of %s: %w", namespace, err)
	}
	var items []map[string]any
	if pods != nil {
		for i := range pods.Items {
			items = append(items, pods.Items[i].Object)
		}
	}
	if running := resourcepolicy.RunningMonPods(items, namespace); len(running) > 0 {
		return fmt.Errorf("mon_running: monitor Pod %s of %s is Running", running[0], namespace)
	}
	return nil
}
