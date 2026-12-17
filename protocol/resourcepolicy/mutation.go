package resourcepolicy

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/usererror"
	"bytes"
	"encoding/json"
	"io"
	kyaml "k8s.io/apimachinery/pkg/util/yaml"
	"strings"
)

var ErrManagedMutation = usererror.New("operation requires a dedicated management API")

// ErrListManifest refuses a manifest document of kind List, of any group, in
// a manifest sent to an agent. The agent applies each document as one object
// and never unpacks a List's items, so a List could only fail there; the
// editor's policy on the agent (RefuseListManifest) and the write scope refuse
// it before any request instead (docs/specs/kubernetes-writes.md, criterion
// 58). A GitOps plan is not dispatched: it expands a core v1 List into its
// items.
var ErrListManifest = usererror.New("a manifest document of kind List is not supported; send its items as separate documents")

// These resources have dedicated mutation APIs which check upgrade safety,
// retained data and dependent resources. Generic passthrough must not bypass them.
func RequiresManagedMutation(group, kind string) bool {
	if group == "ceph.rook.io" && (isKind(kind, agentwire.CephClusterKind) || isKind(kind, agentwire.CephObjectStoreKind)) {
		return true
	}
	// The block pool and filesystem PATCH routes hold the mirroring,
	// force-annotation, data pool and pool name gates; an editor apply or
	// patch would skip them (docs/specs/rados-namespaces-and-subvolume-groups.md,
	// criterion 116). Their deletions keep the messages of ValidateGenericDeletion.
	if group == "ceph.rook.io" && (isKind(kind, agentwire.CephBlockPoolKind) || isKind(kind, agentwire.CephFilesystemKind)) {
		return true
	}
	// The dedicated object bucket routes hold the purge_data guard, the
	// quota-key allowlist and the store dependents check; a generic write
	// would skip them (docs/specs/object-storage.md).
	// The identity routes hold the allowlists, the topic credential rule and
	// the dependents gates (docs/specs/object-storage.md, criterion 186).
	if group == "ceph.rook.io" && (isKind(kind, agentwire.CephObjectStoreUserKind) || isKind(kind, agentwire.CephBucketTopicKind) || isKind(kind, agentwire.CephBucketNotificationKind) ||
		isKind(kind, agentwire.CephObjectRealmKind) || isKind(kind, agentwire.CephObjectZoneGroupKind) || isKind(kind, agentwire.CephObjectZoneKind) ||
		isKind(kind, agentwire.CephBlockPoolRadosNamespaceKind) || isKind(kind, agentwire.CephFilesystemSubVolumeGroupKind) ||
		isKind(kind, agentwire.CephClientKind)) {
		return true
	}
	if group == "objectbucket.io" && isKind(kind, agentwire.ObjectBucketClaimKind) {
		return true
	}
	if group == "" && isKind(kind, "PersistentVolume") {
		return true
	}
	return group == "snapshot.storage.k8s.io" && isKind(kind, agentwire.VolumeSnapshotContentKind) || group == "groupsnapshot.storage.k8s.io" && isKind(kind, agentwire.VolumeGroupSnapshotContentKind)
}

// ValidateGenericMutation, and so ValidateGenericPatch, which starts with it,
// first require a target of one exact spelling (ErrInvalidTarget, criterion 90).
func ValidateGenericMutation(group, kind string) error {
	if err := validateGroupKind(group, kind); err != nil {
		return err
	}
	if RequiresManagedMutation(group, kind) {
		return usererror.Errorf("%s: %w", kind, ErrManagedMutation)
	}
	return nil
}

// ValidateGenericDeletion also protects containers whose deletion cascades to
// resources guarded by dedicated APIs. Creation and ordinary configuration of
// namespaces/CRDs remain available to installation workflows.
func ValidateGenericDeletion(group, kind string) error {
	if err := validateGroupKind(group, kind); err != nil {
		return err
	}
	if (group == "" && isKind(kind, "Namespace")) || (group == "apiextensions.k8s.io" && isKind(kind, "CustomResourceDefinition")) {
		return usererror.Errorf("%s deletion can remove managed dependent resources: %w", kind, ErrManagedMutation)
	}
	// CSI configuration is owned by the operator/driver APIs, which refuse while
	// dependents are live and delete with UID preconditions. Removing it here
	// would detach every volume the driver serves.
	if group == "csi.ceph.io" || (group == "storage.k8s.io" && isKind(kind, agentwire.CSIDriverKind)) {
		return usererror.Errorf("%s deletion is managed by the CSI operator API: %w", kind, ErrManagedMutation)
	}
	// The block pool delete route holds the object-store check (a pool a store
	// uses, or one that holds rgw objects, is not deleted) and the UID pin;
	// Rook deletes the pool once it holds no RBD image, so a name-only delete
	// here would skip both (docs/specs/object-storage.md, criterion 264).
	if group == "ceph.rook.io" && isKind(kind, agentwire.CephBlockPoolKind) {
		return usererror.Errorf("%s deletion is managed by the block pool API: %w", kind, ErrManagedMutation)
	}
	// The filesystem delete route holds the subvolume group, CephFS claim and
	// force-annotation gates and the UID pin (docs/specs/rados-namespaces-and-subvolume-groups.md,
	// criteria 65 and 73); a name-only delete here would skip them.
	if group == "ceph.rook.io" && isKind(kind, agentwire.CephFilesystemKind) {
		return usererror.Errorf("%s deletion is managed by the filesystem API: %w", kind, ErrManagedMutation)
	}
	// Deleting a CephClient makes Rook remove its cephx user (auth del), and
	// Cefiro has no gate for that (docs/specs/rados-namespaces-and-subvolume-groups.md, D8).
	if group == "ceph.rook.io" && isKind(kind, agentwire.CephClientKind) {
		return usererror.Errorf("%s deletion removes its cephx user and has no dedicated API: %w", kind, ErrManagedMutation)
	}
	// The class routes hold the typed name and the dependents answer of a
	// StorageClass delete and the enabled-policy refusal of a
	// VolumeSnapshotClass delete (docs/specs/api-mutation-routes.md, criteria
	// 74 and 75); a name-only delete here would skip both.
	// The core group has no class: a class kind there is the spelling of a
	// request aimed at one by its api_version, and is refused like the class.
	if ((group == "storage.k8s.io" || group == "") && isKind(kind, agentwire.StorageClassKind)) || ((group == "snapshot.storage.k8s.io" || group == "") && isKind(kind, agentwire.VolumeSnapshotClassKind)) {
		return usererror.Errorf("%s deletion is managed by the class API: %w", kind, ErrManagedMutation)
	}
	return ValidateGenericMutation(group, kind)
}

func ValidateGenericPatch(group, kind, patchType, data string) error { // NOSONAR -- cohesive query/orchestration contract; splitting would obscure argument and failure invariants.
	if err := ValidateGenericMutation(group, kind); err != nil {
		return err
	}
	return ValidateFinalizerPatch(patchType, data)
}

// ValidateFinalizerPatch rejects patches which could remove controller safety
// finalizers. Dedicated recovery endpoints may use their own live ownership
// checks; ordinary resource editors must share the generic endpoint boundary.
// It judges the strictly decoded patch (DecodeJSONPatch, DecodePatchObject),
// which is what Kubernetes applies; a patch with another reading is refused.
func ValidateFinalizerPatch(patchType, data string) error {
	if patchType == "json" {
		ops, err := DecodeJSONPatch(data)
		if err != nil {
			return usererror.Errorf("invalid JSON patch: %w", err)
		}
		if len(ops) == 0 {
			return usererror.Errorf("invalid JSON patch: no operations")
		}
		// "" is the whole document: replacing or moving it drops the finalizers.
		protected := func(path string) bool {
			return path == "" || path == "/metadata" || path == "/metadata/finalizers" || strings.HasPrefix(path, "/metadata/finalizers/")
		}
		for _, op := range ops {
			if op.Op != "test" && (protected(op.Path) || (op.Op == "move" && protected(op.From))) {
				return usererror.Errorf("finalizers: %w", ErrManagedMutation)
			}
		}
		return nil
	}
	patch, err := DecodePatchObject(data)
	if err != nil {
		return usererror.Errorf("patch must be a JSON object: %w", err)
	}
	for key := range patch {
		if strings.HasPrefix(key, "$") {
			return usererror.Errorf("root strategic directive: %w", ErrManagedMutation)
		}
	}
	if metadata, exists := patch["metadata"]; exists {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(metadata, &fields); err != nil || fields == nil {
			return usererror.Errorf("metadata replacement: %w", ErrManagedMutation)
		}
		for key := range fields {
			if strings.HasPrefix(key, "$") {
				return usererror.Errorf("metadata strategic directive: %w", ErrManagedMutation)
			}
		}
		if _, exists := fields["finalizers"]; exists {
			return usererror.Errorf("finalizers: %w", ErrManagedMutation)
		}
	}
	return nil
}

// ValidateGenericManifest is the generic policy for a manifest: every
// document, and every item of a List at any depth, must name its kind and
// apiVersion, be a kind the generic policy admits and declare no finalizers.
// A List is judged whole because a GitOps plan expands it into its items
// (docs/operations/gitops.md); a manifest an agent runs must also hold no
// List (RefuseListManifest). Only the agent's editor policy calls it
// (ValidateEditorWrite) since OD-6 retired the API's generic apply route.
func ValidateGenericManifest(manifest string) error {
	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(manifest), 4096)
	count := 0
	for {
		var obj map[string]any
		err := decoder.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			return usererror.Errorf("invalid manifest: %w", err)
		}
		if len(obj) == 0 {
			continue
		}
		count++
		if err := validateManifestObject(obj); err != nil {
			return err
		}
	}
	if count == 0 {
		return usererror.Errorf("manifest contains no resources")
	}
	return nil
}

// RefuseListManifest refuses a manifest that holds a document of kind List,
// of any group, named or not, at any position (ErrListManifest). The agent's
// editor policy calls it (ValidateEditorWrite); since OD-6 retired the
// generic apply route, no API route does (docs/specs/kubernetes-writes.md,
// criterion 58).
func RefuseListManifest(manifest string) error {
	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(manifest), 4096)
	for {
		var obj map[string]any
		err := decoder.Decode(&obj)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return usererror.Errorf("invalid manifest: %w", err)
		}
		if kind, _ := obj["kind"].(string); isKind(kind, "List") {
			return ErrListManifest
		}
	}
}

func validateManifestObject(obj map[string]any) error {
	kind, _ := obj["kind"].(string)
	apiVersion, _ := obj["apiVersion"].(string)
	if isKind(kind, "List") {
		items, ok := obj["items"].([]any)
		if !ok {
			return usererror.Errorf("invalid resource: List must contain resource objects")
		}
		for _, item := range items {
			child, ok := item.(map[string]any)
			if !ok {
				return usererror.Errorf("invalid List item")
			}
			if err := validateManifestObject(child); err != nil {
				return err
			}
		}
		return nil
	}
	group := ""
	if slash := strings.IndexByte(apiVersion, '/'); slash >= 0 {
		group = apiVersion[:slash]
	}
	if kind == "" || apiVersion == "" {
		return usererror.Errorf("kind and apiVersion are required")
	}
	if err := ValidateGenericMutation(group, kind); err != nil {
		return err
	}
	if metadata, ok := obj["metadata"].(map[string]any); ok {
		if _, exists := metadata["finalizers"]; exists {
			return usererror.Errorf("finalizers: %w", ErrManagedMutation)
		}
	}
	return nil
}
