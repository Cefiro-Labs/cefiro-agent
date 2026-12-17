package resourcepolicy

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	kyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// ErrOutsideCommandScope marks a Kubernetes write that no command may make,
// whatever the API sent. The agent refuses it before any Kubernetes call, so a
// compromised or faulty API cannot use the agent's RBAC beyond what Cefiro's
// own features send (docs/specs/kubernetes-writes.md, "Agent write scope").
var ErrOutsideCommandScope = errors.New("outside the agent's command write scope")

// CommandScope is what the scope check needs to know about the agent.
type CommandScope struct {
	// AgentNamespace is the agent's own release namespace. Empty when unknown
	// (the API does not know it); system namespaces are refused regardless.
	AgentNamespace string
}

// systemNamespaces are never written by a command.
var systemNamespaces = map[string]bool{"kube-system": true, "kube-public": true, "kube-node-lease": true}

// ReservedNamespace reports whether no command may write in namespace: a
// Kubernetes system namespace or the agent's own release namespace (where its
// Role may create privileged mount-maintenance Pods and keeps its journal).
func (s CommandScope) ReservedNamespace(namespace string) bool {
	if systemNamespaces[namespace] {
		return true
	}
	return s.AgentNamespace != "" && namespace == s.AgentNamespace
}

type groupKind struct{ group, kind string }

func kindSet(kinds ...groupKind) map[groupKind]bool {
	set := make(map[groupKind]bool, len(kinds))
	for _, gk := range kinds {
		set[gk] = true
	}
	return set
}

const (
	coreGroup         = ""
	appsGroup         = "apps"
	rbacGroup         = "rbac.authorization.k8s.io"
	rookGroup         = "ceph.rook.io"
	csiGroup          = "csi.ceph.io"
	storageGroup      = "storage.k8s.io"
	snapshotGroup     = "snapshot.storage.k8s.io"
	groupSnapshot     = "groupsnapshot.storage.k8s.io"
	objectBucketGroup = "objectbucket.io"
)

// Kinds the current API's dedicated features write, per payload. The spec's
// inventory lists the sender of each one; a kind not listed here is refused.
var (
	// apply_yaml_request and create_yaml_request: the Rook, ceph-csi operator,
	// driver and snapshot-controller bundles, and the wizards.
	commandManifestKinds = kindSet(
		groupKind{coreGroup, "Namespace"}, groupKind{coreGroup, "ServiceAccount"}, groupKind{coreGroup, "ConfigMap"},
		groupKind{coreGroup, agentwire.PersistentVolumeClaimKind},
		groupKind{appsGroup, "Deployment"},
		groupKind{"apiextensions.k8s.io", "CustomResourceDefinition"},
		groupKind{rbacGroup, "ClusterRole"}, groupKind{rbacGroup, "ClusterRoleBinding"},
		groupKind{rbacGroup, "Role"}, groupKind{rbacGroup, "RoleBinding"},
		groupKind{csiGroup, "Driver"}, groupKind{csiGroup, "OperatorConfig"},
		groupKind{rookGroup, agentwire.CephClusterKind}, groupKind{rookGroup, agentwire.CephBlockPoolKind}, groupKind{rookGroup, agentwire.CephFilesystemKind}, groupKind{rookGroup, agentwire.CephObjectStoreKind},
		groupKind{storageGroup, agentwire.StorageClassKind},
		groupKind{snapshotGroup, agentwire.VolumeSnapshotClassKind}, groupKind{snapshotGroup, agentwire.VolumeSnapshotKind},
		groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotClassKind}, groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotKind},
		groupKind{rookGroup, agentwire.CephObjectStoreUserKind}, groupKind{rookGroup, agentwire.CephBucketTopicKind}, groupKind{rookGroup, agentwire.CephBucketNotificationKind},
		groupKind{rookGroup, agentwire.CephObjectRealmKind}, groupKind{rookGroup, agentwire.CephObjectZoneGroupKind}, groupKind{rookGroup, agentwire.CephObjectZoneKind},
		groupKind{rookGroup, agentwire.CephBlockPoolRadosNamespaceKind}, groupKind{rookGroup, agentwire.CephFilesystemSubVolumeGroupKind},
		groupKind{rookGroup, agentwire.CephRBDMirrorKind},
		groupKind{objectBucketGroup, agentwire.ObjectBucketClaimKind},
	)
	// update_resource_request: agent-scoped PATCH routes, Rook and CSI operator
	// settings, CSI driver and operator configuration, cluster values and
	// CephX settings, filesystem data pools, cluster cleanup arming, wizard
	// pre-patches.
	commandPatchKinds = kindSet(
		groupKind{coreGroup, "ConfigMap"}, groupKind{coreGroup, agentwire.PersistentVolumeClaimKind}, groupKind{coreGroup, "PersistentVolume"},
		groupKind{appsGroup, "Deployment"},
		groupKind{csiGroup, "Driver"}, groupKind{csiGroup, "OperatorConfig"},
		groupKind{rookGroup, agentwire.CephClusterKind}, groupKind{rookGroup, agentwire.CephBlockPoolKind}, groupKind{rookGroup, agentwire.CephFilesystemKind}, groupKind{rookGroup, agentwire.CephObjectStoreKind},
		groupKind{storageGroup, agentwire.StorageClassKind},
		groupKind{snapshotGroup, agentwire.VolumeSnapshotClassKind}, groupKind{snapshotGroup, agentwire.VolumeSnapshotKind}, groupKind{snapshotGroup, agentwire.VolumeSnapshotContentKind},
		groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotClassKind}, groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotKind},
		groupKind{rookGroup, agentwire.CephObjectStoreUserKind}, groupKind{rookGroup, agentwire.CephBucketTopicKind}, groupKind{rookGroup, agentwire.CephBucketNotificationKind},
		groupKind{rookGroup, agentwire.CephObjectRealmKind}, groupKind{rookGroup, agentwire.CephObjectZoneGroupKind}, groupKind{rookGroup, agentwire.CephObjectZoneKind},
		groupKind{rookGroup, agentwire.CephBlockPoolRadosNamespaceKind}, groupKind{rookGroup, agentwire.CephFilesystemSubVolumeGroupKind},
		groupKind{rookGroup, agentwire.CephRBDMirrorKind},
		groupKind{objectBucketGroup, agentwire.ObjectBucketClaimKind},
	)
	// Only these dedicated recovery adapters may remove finalizers by patch;
	// the API runs live ownership and dependency gates before sending them.
	finalizerRecoveryKinds = kindSet(groupKind{coreGroup, "PersistentVolume"}, groupKind{snapshotGroup, agentwire.VolumeSnapshotContentKind})
	// delete_resource_request: the PersistentVolume endpoint, for an agent
	// without pv-delete-if-uid-v1 and from an API older than the pinned
	// PersistentVolume delete (the version window's compatibility branches).
	nameOnlyDeleteKinds = kindSet(groupKind{coreGroup, "PersistentVolume"})
	// delete_resource_if_uid_request: operator and CSI teardown, agent-scoped
	// deletes, CephCluster cleanup, the forced Pod delete and the
	// PersistentVolume endpoint (pinned to the UID its live gate read).
	guardedDeleteKinds = kindSet(
		groupKind{coreGroup, "Pod"}, groupKind{coreGroup, "ServiceAccount"}, groupKind{coreGroup, agentwire.PersistentVolumeClaimKind},
		groupKind{coreGroup, "PersistentVolume"},
		groupKind{appsGroup, "Deployment"},
		groupKind{rbacGroup, "ClusterRole"}, groupKind{rbacGroup, "ClusterRoleBinding"},
		groupKind{rbacGroup, "Role"}, groupKind{rbacGroup, "RoleBinding"},
		groupKind{csiGroup, "Driver"}, groupKind{csiGroup, "OperatorConfig"},
		groupKind{storageGroup, agentwire.CSIDriverKind}, groupKind{storageGroup, agentwire.StorageClassKind},
		groupKind{rookGroup, agentwire.CephClusterKind}, groupKind{rookGroup, agentwire.CephBlockPoolKind}, groupKind{rookGroup, agentwire.CephFilesystemKind}, groupKind{rookGroup, agentwire.CephObjectStoreKind},
		groupKind{snapshotGroup, agentwire.VolumeSnapshotClassKind}, groupKind{snapshotGroup, agentwire.VolumeSnapshotKind}, groupKind{snapshotGroup, agentwire.VolumeSnapshotContentKind},
		groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotClassKind}, groupKind{groupSnapshot, agentwire.VolumeGroupSnapshotKind},
		groupKind{rookGroup, agentwire.CephObjectStoreUserKind}, groupKind{rookGroup, agentwire.CephBucketTopicKind}, groupKind{rookGroup, agentwire.CephBucketNotificationKind},
		groupKind{rookGroup, agentwire.CephObjectRealmKind}, groupKind{rookGroup, agentwire.CephObjectZoneGroupKind}, groupKind{rookGroup, agentwire.CephObjectZoneKind},
		groupKind{rookGroup, agentwire.CephBlockPoolRadosNamespaceKind}, groupKind{rookGroup, agentwire.CephFilesystemSubVolumeGroupKind},
		groupKind{objectBucketGroup, agentwire.ObjectBucketClaimKind},
	)
)

// ValidateCommandScope checks every Kubernetes write payload against the
// agent's write scope. The agent calls it before any handler; the API calls
// it before dispatch with an empty scope. A legacy payload and the generic
// payload that replaces it reduce to the same Write (KubernetesWrite) and get
// the same check: one function per effect. Restart gets the namespace rule,
// and mount and node maintenance pass: they write their journal only in the
// agent's own namespace and cordon and evict from their own code, bounded by
// their own specs (node maintenance evicts in every namespace, as a drain
// must: docs/specs/node-maintenance.md, D3). Reads, Ceph and internal
// payloads pass. Any other payload, one with a Kubernetes effect and no rule
// here or one of unknown effect, is refused, so a new write payload cannot
// reach a handler before it gets a rule (docs/specs/kubernetes-writes.md,
// criterion 61).
func ValidateCommandScope(cmd *v1.Command, scope CommandScope) error {
	if w, ok := KubernetesWrite(cmd); ok {
		return validateWriteScope(w, scope)
	}
	switch payload := cmd.GetPayload().(type) {
	case *v1.Command_RestartResourceRequest:
		return validateNamespaceScope(payload.RestartResourceRequest.GetNamespace(), scope)
	case *v1.Command_MirrorPeeringRequest:
		// Mirror peering writes only its peer Secret and the destination pool
		// from its own code, bounded by docs/specs/mirroring.md; its writes
		// stay out of the reserved namespaces like a restart's.
		if mirroring.IsMutation(payload.MirrorPeeringRequest.GetAction()) {
			return validateNamespaceScope(payload.MirrorPeeringRequest.GetNamespace(), scope)
		}
		return nil
	case *v1.Command_MirrorFailoverRequest:
		// Failover writes replications, recovered volumes and claims, and a fence
		// from its own code, bounded by docs/specs/mirroring-failover.md
		// (criterion 36); a mutation's namespace is never a reserved one.
		if failover.IsMutation(payload.MirrorFailoverRequest.GetAction()) {
			return validateNamespaceScope(payload.MirrorFailoverRequest.GetNamespace(), scope)
		}
		return nil
	case *v1.Command_CephxMountMaintenanceRequest, *v1.Command_NodeMaintenanceRequest:
		return nil
	}
	switch commandpolicy.Classify(cmd) {
	case commandpolicy.Read, commandpolicy.Ceph, commandpolicy.Internal:
		return nil
	}
	return fmt.Errorf("payload %s has no write-scope rule: %w", commandpolicy.PayloadType(cmd), ErrOutsideCommandScope)
}

func validateWriteScope(w Write, scope CommandScope) error {
	if w.Origin != originEditor && w.Origin != originFeature {
		return fmt.Errorf("unknown write origin %d: %w", w.Origin, ErrOutsideCommandScope)
	}
	switch w.Effect {
	case EffectApply, EffectCreate:
		return validateManifestWrite(w, scope)
	case EffectPatch:
		return validatePatchWrite(w, scope)
	default:
		return validateDeleteWrite(w, scope)
	}
}

// validateManifestWrite is the scope of an apply or a create. A feature
// manifest holds to the inventory kinds; an editor manifest to the generic
// rules, and is never create-only.
func validateManifestWrite(w Write, scope CommandScope) error {
	if w.Origin == originFeature {
		if w.Effect == EffectCreate && adminUserManifestAllowed(w.Manifest, scope) {
			return nil
		}
		return ValidateCommandManifest(w.Manifest, scope)
	}
	if w.Effect == EffectCreate {
		return fmt.Errorf("an editor manifest is never create-only: %w", ErrOutsideCommandScope)
	}
	return validateGenericManifestScope(w.Manifest, scope)
}

// validatePatchWrite is the scope of a patch: the inventory kinds and the
// finalizer rule for a feature, no RBAC kind for the editor, and no
// host-access field for either.
func validatePatchWrite(w Write, scope CommandScope) error {
	r := w.Patch
	if w.Origin == originFeature {
		return ValidateCommandPatch(r.GetGroup(), r.GetKind(), r.GetNamespace(), r.GetName(), r.GetPatchType(), r.GetPatchData(), scope)
	}
	if r.GetGroup() == rbacGroup {
		return fmt.Errorf("generic patch of %s: %w", describeKind(r.GetGroup(), r.GetKind()), ErrOutsideCommandScope)
	}
	if err := validatePatchEncoding(r.GetPatchType(), r.GetPatchData()); err != nil {
		return err
	}
	if err := validatePatchHostAccess(r.GetGroup(), r.GetKind(), r.GetPatchData()); err != nil {
		return err
	}
	if err := validatePatchTopicURI(r.GetGroup(), r.GetKind(), r.GetPatchData()); err != nil {
		return err
	}
	if err := validatePatchForceDeletion(r.GetGroup(), r.GetPatchData()); err != nil {
		return err
	}
	if err := validatePatchAdminOperations(r.GetGroup(), r.GetKind(), r.GetName(), r.GetPatchType(), r.GetPatchData(), scope); err != nil {
		return err
	}
	return validateObjectScope(r.GetGroup(), r.GetKind(), r.GetNamespace(), r.GetName(), scope)
}

// validateDeleteWrite is the scope of a delete. A feature delete pinned to a
// UID holds to the guarded inventory (force only for a Pod), one by name to
// PersistentVolumes; an editor delete names its object, is never forced or
// pinned, and never removes built-in RBAC.
func validateDeleteWrite(w Write, scope CommandScope) error {
	r := w.Delete
	if w.Origin == originFeature {
		if r == nil {
			return fmt.Errorf("guarded deletion names no resource: %w", ErrOutsideCommandScope)
		}
		if w.Guarded {
			return ValidateCommandGuardedDelete(r.GetGroup(), r.GetKind(), r.GetNamespace(), r.GetName(), r.GetForce(), scope)
		}
		return ValidateCommandNameOnlyDelete(r.GetGroup(), r.GetKind(), r.GetNamespace(), r.GetForce(), scope)
	}
	if w.Guarded {
		return fmt.Errorf("an editor deletion is never pinned to an identity: %w", ErrOutsideCommandScope)
	}
	if err := editorDeleteForce(r); err != nil {
		return err
	}
	if err := validateProtectedRBACName(r.GetGroup(), r.GetKind(), r.GetName()); err != nil {
		return err
	}
	return validateObjectScope(r.GetGroup(), r.GetKind(), r.GetNamespace(), r.GetName(), scope)
}

// editorDeleteForce refuses an editor delete that names no object or forces
// finalizer removal. Force is sent only as a feature's guarded Pod delete,
// pinned to the identity the inventory recorded.
func editorDeleteForce(r *v1.DeleteResourceRequest) error {
	if r == nil || r.GetForce() {
		return fmt.Errorf("generic deletion cannot force finalizer removal: %w", ErrOutsideCommandScope)
	}
	return nil
}

func validateNamespaceScope(namespace string, scope CommandScope) error {
	if scope.ReservedNamespace(namespace) {
		return fmt.Errorf("namespace %q is reserved: %w", namespace, ErrOutsideCommandScope)
	}
	return nil
}

// validateObjectScope refuses an object in a reserved namespace, and a
// Namespace object that is itself reserved. Any group's "Namespace" counts:
// the agent's bundle defaulting must never be steered by a look-alike kind.
func validateObjectScope(group, kind, namespace, name string, scope CommandScope) error {
	if isKind(kind, "Namespace") {
		return validateNamespaceScope(name, scope)
	}
	return validateNamespaceScope(namespace, scope)
}

// ValidateCommandPatch is the scope of update_resource_request; name is the
// patch target's name (the store a CephObjectStore patch may mark).
func ValidateCommandPatch(group, kind, namespace, name, patchType, data string, scope CommandScope) error {
	gk := groupKind{group, kind}
	if !commandPatchKinds[gk] {
		// An ObjectBucket and a CephClient are patched by nothing but the
		// retirement of their cluster, in the one shape below (criterion 88).
		if retirementFinalizerPatchAdmitted(group, kind, namespace, name, patchType, data, scope) {
			return nil
		}
		return fmt.Errorf("patch of %s: %w", describeKind(group, kind), ErrOutsideCommandScope)
	}
	if adminUserCapsPatchAllowed(group, kind, namespace, name, patchType, data, scope) {
		return nil
	}
	if err := validateNamespaceScope(namespace, scope); err != nil {
		return err
	}
	// Even the recovery kinds, which the API gates live, are judged in one
	// reading: their API-side field allowlist judged that one.
	if err := validatePatchEncoding(patchType, data); err != nil {
		return err
	}
	if err := validatePatchHostAccess(group, kind, data); err != nil {
		return err
	}
	if err := validatePatchTopicURI(group, kind, data); err != nil {
		return err
	}
	if err := validatePatchForceDeletion(group, data); err != nil {
		return err
	}
	if err := validatePatchAdminOperations(group, kind, name, patchType, data, scope); err != nil {
		return err
	}
	if finalizerRecoveryKinds[gk] {
		return nil
	}
	// The retirement of an unrecoverable cluster removes Rook's own finalizer
	// from one Terminating object, in one exact shape; the agent runs it only
	// behind its live gate (criterion 88, docs/specs/cluster-retirement.md).
	if retirementFinalizerPatchAdmitted(group, kind, namespace, name, patchType, data, scope) {
		return nil
	}
	if err := ValidateFinalizerPatch(patchType, data); err != nil {
		return fmt.Errorf("%w (%w)", err, ErrOutsideCommandScope)
	}
	return nil
}

// ValidateCommandNameOnlyDelete is the scope of delete_resource_request.
func ValidateCommandNameOnlyDelete(group, kind, namespace string, force bool, scope CommandScope) error {
	if force {
		return fmt.Errorf("a name-only deletion cannot force finalizer removal: %w", ErrOutsideCommandScope)
	}
	if !nameOnlyDeleteKinds[groupKind{group, kind}] {
		return fmt.Errorf("name-only deletion of %s: %w", describeKind(group, kind), ErrOutsideCommandScope)
	}
	return validateNamespaceScope(namespace, scope)
}

// ValidateCommandGuardedDelete is the scope of delete_resource_if_uid_request.
func ValidateCommandGuardedDelete(group, kind, namespace, name string, force bool, scope CommandScope) error {
	// The kinds only a retirement deletes are admitted here and run by the
	// agent behind the live gate that proves their cluster dead (criterion 88).
	if !guardedDeleteKinds[groupKind{group, kind}] && !RetirementGatedDelete(group, kind) {
		return fmt.Errorf("deletion of %s: %w", describeKind(group, kind), ErrOutsideCommandScope)
	}
	if err := validateProtectedRBACName(group, kind, name); err != nil {
		return err
	}
	if force && (group != coreGroup || !isKind(kind, "Pod")) {
		return fmt.Errorf("forced deletion of %s: %w", describeKind(group, kind), ErrOutsideCommandScope)
	}
	if adminUserDeleteAllowed(group, kind, namespace, name, force, scope) {
		return nil
	}
	return validateNamespaceScope(namespace, scope)
}

// ValidateCommandManifest is the scope of apply_yaml_request and
// create_yaml_request: every document (never a List) must be a listed kind
// outside the reserved namespaces, declare no finalizers, bind roles only
// to ServiceAccounts, and run no Pod with host access.
func ValidateCommandManifest(manifest string, scope CommandScope) error {
	docs, err := manifestDocuments(manifest)
	if err != nil {
		return err
	}
	defs := manifestDefinitionsOf(docs)
	return eachDocument(docs, func(obj map[string]any) error {
		group, kind, err := objectKind(obj)
		if err != nil {
			return err
		}
		if group == coreGroup && isKind(kind, "Pod") {
			return fmt.Errorf("a command never creates a Pod: %w", ErrOutsideCommandScope)
		}
		if !commandManifestKinds[groupKind{group, kind}] {
			return fmt.Errorf("manifest of %s: %w", describeKind(group, kind), ErrOutsideCommandScope)
		}
		if err := validateForceDeletionManifest(obj, group); err != nil {
			return err
		}
		if err := validateDocumentNamespace(obj, group, kind, scope); err != nil {
			return err
		}
		metadata, _ := obj["metadata"].(map[string]any)
		if _, exists := metadata["finalizers"]; exists {
			return fmt.Errorf("manifest declares finalizers: %w", ErrOutsideCommandScope)
		}
		if group == rbacGroup {
			if err := validateRBACDocument(obj, kind, defs, scope); err != nil {
				return err
			}
		}
		return validateWorkloadDocument(obj, group, kind, defs)
	})
}

// validateGenericManifestScope adds the command scope to the generic policy:
// no Pod, no reserved namespace, no workload with host access, and the same
// RBAC rules as a legacy manifest.
func validateGenericManifestScope(manifest string, scope CommandScope) error {
	docs, err := manifestDocuments(manifest)
	if err != nil {
		return err
	}
	defs := manifestDefinitionsOf(docs)
	return eachDocument(docs, func(obj map[string]any) error {
		group, kind, err := objectKind(obj)
		if err != nil {
			return err
		}
		if group == coreGroup && isKind(kind, "Pod") {
			return fmt.Errorf("a command never creates a Pod: %w", ErrOutsideCommandScope)
		}
		if err := validateForceDeletionManifest(obj, group); err != nil {
			return err
		}
		if err := validateDocumentNamespace(obj, group, kind, scope); err != nil {
			return err
		}
		if group == rbacGroup {
			if err := validateRBACDocument(obj, kind, defs, scope); err != nil {
				return err
			}
		}
		return validateWorkloadDocument(obj, group, kind, defs)
	})
}

// manifestDefinitions is what a manifest defines for its own bindings and
// workloads to reference.
type manifestDefinitions struct {
	defaultNS string
	roles     map[string]bool
	accounts  map[string]bool
}

func manifestDefinitionsOf(docs []map[string]any) manifestDefinitions {
	defaultNS := manifestDefaultNamespace(docs)
	return manifestDefinitions{
		defaultNS: defaultNS,
		roles:     definedRoles(docs, defaultNS),
		accounts:  definedServiceAccounts(docs, defaultNS),
	}
}

// definedRoles lists the ClusterRoles and Roles a manifest defines with
// rules, by kind, namespace (Roles) and name: a binding may only reference one
// of them, never a role that already exists in the cluster (such as the
// agent's own operator-install role).
func definedRoles(docs []map[string]any, defaultNS string) map[string]bool {
	roles := map[string]bool{}
	for _, obj := range docs {
		group, kind, err := objectKind(obj)
		if err != nil || group != rbacGroup || (!isKind(kind, "ClusterRole") && !isKind(kind, "Role")) {
			continue
		}
		// A role without rules does not define it: the agent applies with
		// server-side apply and no force, so a rules-less document over an
		// existing role leaves that role's rules in place, and a binding to
		// it would borrow them.
		if rules, _ := obj["rules"].([]any); len(rules) == 0 {
			continue
		}
		metadata, _ := obj["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		if isKind(kind, "Role") {
			// A Role is namespaced: a RoleBinding in another namespace
			// names that namespace's Role of the same name.
			roles[roleKey(kind, documentNamespace(obj, defaultNS), name)] = true
			continue
		}
		roles[roleKey(kind, "", name)] = true
	}
	return roles
}

func roleKey(kind, namespace, name string) string {
	return canonicalKind(kind, "ClusterRole", "Role") + "/" + namespace + "/" + name
}

// manifestDefaultNamespace mirrors the agent's bundle defaulting: a
// namespaced document without a namespace lands in the manifest's single core
// Namespace, and stays namespace-less when there is none or several.
func manifestDefaultNamespace(docs []map[string]any) string {
	defaultNS := ""
	count := 0
	for _, obj := range docs {
		group, kind, err := objectKind(obj)
		if err != nil || group != coreGroup || !isKind(kind, "Namespace") {
			continue
		}
		count++
		metadata, _ := obj["metadata"].(map[string]any)
		defaultNS, _ = metadata["name"].(string)
	}
	if count != 1 {
		return ""
	}
	return defaultNS
}

// documentNamespace is a namespaced document's namespace after the agent's
// defaulting.
func documentNamespace(obj map[string]any, defaultNS string) string {
	metadata, _ := obj["metadata"].(map[string]any)
	if namespace, _ := metadata["namespace"].(string); namespace != "" {
		return namespace
	}
	return defaultNS
}

// definedServiceAccounts lists the ServiceAccounts a manifest defines, by
// namespace and name: a workload in it may run only as one of them or as
// "default", never as an account the manifest does not declare (such as the
// Rook operator's rook-ceph-system).
func definedServiceAccounts(docs []map[string]any, defaultNS string) map[string]bool {
	accounts := map[string]bool{}
	for _, obj := range docs {
		group, kind, err := objectKind(obj)
		if err != nil || group != coreGroup || !isKind(kind, "ServiceAccount") {
			continue
		}
		metadata, _ := obj["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		accounts[documentNamespace(obj, defaultNS)+"/"+name] = true
	}
	return accounts
}

// protectedRBACName reports a built-in role or binding name.
func protectedRBACName(name string) bool {
	return builtinRoles[name] || name == "view" || strings.HasPrefix(name, "system:")
}

// validateProtectedRBACName refuses deleting built-in RBAC objects, which a
// compromised API could find (and their UIDs) through ordinary reads.
func validateProtectedRBACName(group, kind, name string) error {
	if group == rbacGroup && protectedRBACName(name) {
		return fmt.Errorf("deletion of built-in %s %q: %w", kind, name, ErrOutsideCommandScope)
	}
	return nil
}

// validatePatchEncoding refuses a patch the strict decoders refuse: it has
// more than one reading, so no rule of the scope could judge the one
// Kubernetes applies. The agent sends Kubernetes the canonical re-encoding of
// what passes (docs/specs/kubernetes-writes.md, criteria 49 and 50).
func validatePatchEncoding(patchType, data string) error {
	if _, err := CanonicalPatch(patchType, data); err != nil {
		return fmt.Errorf("%w (%w)", err, ErrOutsideCommandScope)
	}
	return nil
}

// validateWorkloadDocument refuses a workload whose Pods would get host
// access: host namespaces, hostPath volumes, privileged containers or added
// capabilities. That is the step from a command to root on a node. It also
// refuses a workload that runs as a ServiceAccount the manifest does not
// define (other than "default"): that would borrow the RBAC of an existing
// account, such as the Rook operator's.
func validateWorkloadDocument(obj map[string]any, group, kind string, defs manifestDefinitions) error {
	path, workload := podSpecPath(group, kind)
	if !workload {
		if err := validateBucketTopicDocument(obj, group, kind); err != nil {
			return err
		}
		return validateObjectStoreDocument(obj, group, kind)
	}
	var spec any = obj
	for _, key := range path {
		parent, _ := spec.(map[string]any)
		spec = parent[key]
	}
	podSpec, _ := spec.(map[string]any)
	if err := ValidatePodSpecHostAccess(podSpec); err != nil {
		return fmt.Errorf("%s: %w", kind, err)
	}
	namespace := documentNamespace(obj, defs.defaultNS)
	for _, field := range []string{"serviceAccountName", "serviceAccount"} {
		raw, exists := podSpec[field]
		if !exists || raw == nil {
			continue
		}
		account, ok := raw.(string)
		if !ok {
			return fmt.Errorf("%s: invalid %s: %w", kind, field, ErrOutsideCommandScope)
		}
		if account == "" || account == "default" || defs.accounts[namespace+"/"+account] {
			continue
		}
		return fmt.Errorf("%s runs as ServiceAccount %q, which the manifest does not define: %w", kind, account, ErrOutsideCommandScope)
	}
	return nil
}

// ValidatePodSpecHostAccess refuses a Pod spec with host access.
func ValidatePodSpecHostAccess(podSpec map[string]any) error {
	for _, field := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		if podSpec[field] == true {
			return fmt.Errorf("%s: %w", field, ErrOutsideCommandScope)
		}
	}
	if hostProcess(podSpec) {
		return fmt.Errorf("hostProcess (Windows): %w", ErrOutsideCommandScope)
	}
	volumes, _ := podSpec["volumes"].([]any)
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		if _, exists := volume["hostPath"]; exists {
			return fmt.Errorf("hostPath volume: %w", ErrOutsideCommandScope)
		}
	}
	for _, field := range []string{"containers", "initContainers", "ephemeralContainers"} {
		containers, _ := podSpec[field].([]any)
		for _, raw := range containers {
			container, _ := raw.(map[string]any)
			security, _ := container["securityContext"].(map[string]any)
			if security["privileged"] == true || hostProcess(container) {
				return fmt.Errorf("privileged container: %w", ErrOutsideCommandScope)
			}
			capabilities, _ := security["capabilities"].(map[string]any)
			if len(stringList(capabilities["add"])) > 0 {
				return fmt.Errorf("added container capabilities: %w", ErrOutsideCommandScope)
			}
		}
	}
	return nil
}

func objectKind(obj map[string]any) (string, string, error) {
	kind, _ := obj["kind"].(string)
	apiVersion, _ := obj["apiVersion"].(string)
	if kind == "" || apiVersion == "" {
		return "", "", fmt.Errorf("kind and apiVersion are required")
	}
	group := ""
	if slash := strings.IndexByte(apiVersion, '/'); slash >= 0 {
		group = apiVersion[:slash]
	}
	return group, kind, nil
}

// hostProcess reports securityContext.windowsOptions.hostProcess on a Pod
// spec or a container.
func hostProcess(holder map[string]any) bool {
	security, _ := holder["securityContext"].(map[string]any)
	windows, _ := security["windowsOptions"].(map[string]any)
	return windows["hostProcess"] == true
}

// manifestDocuments decodes every object of a manifest. A document of kind
// List, of any group, is refused: the agent never applies one, nor unpacks
// its items (ErrListManifest). A manifest without objects is refused.
func manifestDocuments(manifest string) ([]map[string]any, error) {
	var docs []map[string]any
	err := DecodeManifest(manifest, func(obj map[string]any) error {
		if kind, _ := obj["kind"].(string); isKind(kind, "List") {
			return fmt.Errorf("%w: %w", ErrListManifest, ErrOutsideCommandScope)
		}
		docs = append(docs, obj)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("manifest contains no resources")
	}
	return docs, nil
}

// DecodeManifest calls visit with every non-empty document of a manifest, in
// order, as the write scope reads it: k8s.io/apimachinery's YAML-or-JSON
// decoder, which the agent applies with too. It stops at the first document
// that does not decode ("invalid manifest") and at the first error visit
// returns, which it returns unchanged. Another gate that reads a manifest
// the agent applies decodes it here, so that it judges the documents the
// agent applies (docs/specs/kubernetes-writes.md, criterion 60).
func DecodeManifest(manifest string, visit func(map[string]any) error) error {
	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(manifest), 4096)
	for {
		var obj map[string]any
		err := decoder.Decode(&obj)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("invalid manifest: %w", err)
		}
		if len(obj) == 0 {
			continue
		}
		if err := visit(obj); err != nil {
			return err
		}
	}
}

func eachDocument(docs []map[string]any, check func(map[string]any) error) error {
	for _, obj := range docs {
		if err := check(obj); err != nil {
			return err
		}
	}
	return nil
}

func stringList(value any) []string {
	items, _ := value.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok {
			out = append(out, text)
		}
	}
	return out
}

func describeKind(group, kind string) string {
	if group == "" {
		return kind
	}
	return kind + "." + group
}
