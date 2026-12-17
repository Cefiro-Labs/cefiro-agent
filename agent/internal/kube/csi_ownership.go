package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/csiownership"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

// bindCreatedCSIOwnership only receives successful Create responses from this
// command. A later GET by name could select somebody else's replacement, so it
// must never be used to infer the created UID. Metadata patches test both UID
// and resourceVersion, and use a separate SSA manager from manifest upgrades.
func (rm *ResourceManager) bindCreatedCSIOwnership(ctx context.Context, created []*unstructured.Unstructured, results []AppliedResource) {
	owners := createdCSIDriverOwners(created)
	// A partial create is already uncertain. Do not declare ownership for an
	// incomplete installation; retain it for reconciliation with the command
	// log. Each auxiliary it created says so on its own result, so none reads
	// as an owned, applied document (docs/specs/kubernetes-writes.md,
	// criterion 6).
	partial := slices.ContainsFunc(results, func(result AppliedResource) bool { return result.Error != "" })
	for i, obj := range created {
		if obj == nil {
			continue
		}
		token := obj.GetLabels()[csiownership.InstallationLabel]
		if token == "" || !csiownership.IsAuxiliary(obj.GroupVersionKind().Group, obj.GetKind()) {
			continue
		}
		if partial {
			if results[i].Error == "" {
				markUnowned(&results[i], "created CSI resource ownership not established: bundle incomplete")
			}
			continue
		}
		owner, ok := owners[token]
		if !ok || owner.UID == "" || owner.Namespace == "" || owner.Name == "" || obj.GetUID() == "" || obj.GetResourceVersion() == "" || (obj.GetNamespace() != "" && obj.GetNamespace() != owner.Namespace) {
			markUnowned(&results[i], "created CSI resource ownership could not be established")
			continue
		}
		if err := rm.markCSIOwnership(ctx, obj, owner); err != nil {
			markUnowned(&results[i], fmt.Sprintf("created CSI resource ownership is unconfirmed: %v", err))
		}
	}
}

// createdCSIDriverOwners maps each installation token to the csi.ceph.io
// Driver this command created with it; a token two created Drivers carry maps
// to no owner.
func createdCSIDriverOwners(created []*unstructured.Unstructured) map[string]csiownership.Owner {
	owners := map[string]csiownership.Owner{}
	for _, obj := range created {
		if obj == nil {
			continue
		}
		token := obj.GetLabels()[csiownership.InstallationLabel]
		if token == "" || obj.GroupVersionKind().Group != "csi.ceph.io" || obj.GetKind() != "Driver" {
			continue
		}
		if _, exists := owners[token]; exists {
			owners[token] = csiownership.Owner{}
		} else {
			owners[token] = csiownership.Owner{Namespace: obj.GetNamespace(), Name: obj.GetName(), UID: string(obj.GetUID())}
		}
	}
	return owners
}

// markUnowned records that an auxiliary's ownership was not established: it
// does not read as an owned, applied document.
func markUnowned(result *AppliedResource, reason string) {
	result.Error = reason
	result.Operation = ""
	result.Unowned = true
}

// markCSIOwnership writes the owner annotation and the driver UID label on an
// auxiliary the command created, pinned to the exact Create result (UID and
// resourceVersion), so concurrently added metadata is never replaced.
func (rm *ResourceManager) markCSIOwnership(ctx context.Context, obj *unstructured.Unstructured, owner csiownership.Owner) error {
	encoded, _ := json.Marshal(owner)
	// Copy complete metadata maps from the exact Create result, with a version
	// test preventing accidental replacement of concurrently added metadata.
	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[csiownership.OwnerAnnotation] = string(encoded)
	labels := obj.GetLabels()
	labels[csiownership.DriverUIDLabel] = owner.UID
	patch, err := pinnedPatch(string(obj.GetUID()), obj.GetResourceVersion(),
		map[string]any{"op": "add", "path": "/metadata/annotations", "value": annotations},
		map[string]any{"op": "add", "path": "/metadata/labels", "value": labels},
	)
	if err != nil {
		return err
	}
	var resource dynamic.ResourceInterface
	if resource, err = rm.getManifestObjectInterface(ctx, obj.GroupVersionKind(), obj.GetNamespace()); err != nil {
		return err
	}
	_, err = resource.Patch(ctx, obj.GetName(), types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: "cefiro-csi-ownership"})
	return err
}
