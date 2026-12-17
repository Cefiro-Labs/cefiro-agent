package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// PatchNotifier fast-paths a persisted patch into the reporting stream
// without waiting for the next full discovery scan. It returns false when
// nothing took the change (the discoverer is not active).
type PatchNotifier func(gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool

// HandleUpdateResource handles resource update requests via patches.
// Soporta JSON Patch, Strategic Merge Patch y Merge Patch.
// notifier is optional (nil notifies nothing): if present, the change is fast-pathed to the reporting stream.
func HandleUpdateResource(ctx context.Context, cmdID string, rm kube.CommandResourceManager, notifier PatchNotifier, req *pb.UpdateResourceRequest) *pb.CommandResult {
	return handleUpdate(ctx, cmdID, rm, notifier, req, false)
}

// HandleEditorUpdateResource is HandleUpdateResource for the generic editor:
// the patch, dry-run included, is recorded under the editor's own field
// manager, never as Cefiro's features (docs/specs/kubernetes-writes.md,
// criterion 29).
func HandleEditorUpdateResource(ctx context.Context, cmdID string, rm kube.CommandResourceManager, notifier PatchNotifier, req *pb.UpdateResourceRequest) *pb.CommandResult {
	return handleUpdate(ctx, cmdID, rm, notifier, req, true)
}

func handleUpdate(ctx context.Context, cmdID string, rm kube.CommandResourceManager, notifier PatchNotifier, req *pb.UpdateResourceRequest, editor bool) *pb.CommandResult { // NOSONAR -- cohesive contract/test double keeps explicit branch and interface semantics.
	res := &pb.UpdateResourceResponse{}
	notStarted := true
	// Every exit wraps the same res; the branches below differ only in what they
	// set on it.
	reply := func() *pb.CommandResult {
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: notStarted && res.Error != "",
			Payload:            &pb.CommandResult_UpdateResourceResponse{UpdateResourceResponse: res},
		}
	}
	// A nil inner message would panic here; the per-command recover swallows it
	// and the API-side command hangs. Return a clean error result instead.
	if req == nil {
		res.Error = "request cannot be nil"
		return reply()
	}
	gvk := schema.GroupVersionKind{Group: req.Group, Version: req.ApiVersion, Kind: req.Kind}

	// Validar campos requeridos
	if req.Name == "" {
		res.Error = "Resource name is required for update operations"
		return reply()
	}

	if req.PatchData == "" {
		res.Error = "Patch data is required for update operations"
		return reply()
	}

	// Determine the patch type
	var patchType types.PatchType
	switch req.PatchType {
	case "json":
		patchType = types.JSONPatchType
	case "merge":
		patchType = types.MergePatchType
	case "strategic", "":
		// Strategic merge patch is the default
		patchType = types.StrategicMergePatchType
	default:
		res.Error = "Invalid patch type. Supported types: 'json', 'merge', 'strategic'"
		return reply()
	}

	// Kubernetes gets the canonical re-encoding of the patch the write scope
	// judged, never the bytes received; a patch with more than one reading
	// has none (docs/specs/kubernetes-writes.md, criteria 49 and 50).
	canonical, err := resourcepolicy.CanonicalPatch(req.PatchType, req.PatchData)
	if err != nil {
		res.Error = "Invalid patch data: " + err.Error()
		return reply()
	}

	// Run the patch. For dry-run (preview/diff) we use PatchResourceDryRun:
	// nothing is persisted and the would-be object is returned so the API can
	// compute the diff.
	patch := rm.PatchResource
	switch {
	case editor:
		patch = func(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, data []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
			return rm.PatchEditorResource(ctx, gvk, namespace, name, data, patchType, req.DryRun)
		}
	case req.DryRun:
		patch = rm.PatchResourceDryRun
	}
	notStarted = false
	updatedObj, err := patch(ctx, gvk, req.Namespace, req.Name, []byte(canonical), patchType)
	if typed := kindNotInstalledResult(cmdID, err); typed != nil {
		return typed
	}
	if err != nil {
		if !editor && req.Group == "ceph.rook.io" && req.Kind == agentwire.CephObjectStoreUserKind && strings.HasSuffix(req.Name, rgwadmin.AdminUserSuffix) && resourcepolicy.GuardedAdminCapsBody(canonical) && adminUserChanged(err) {
			return &pb.CommandResult{CommandId: cmdID, MutationNotStarted: true, Payload: &pb.CommandResult_ErrorResponse{ErrorResponse: &pb.ErrorResponse{Code: pb.AdminCapsPreconditionCode, Error: "The recorded admin user changed"}}}
		}
		res.Error = err.Error()
		notStarted = req.DryRun || writeNotStarted(err)
	} else {
		// Notify the change immediately to speed it up in the reporting
		// stream — except on dry-run, where nothing was persisted.
		if !req.DryRun && notifier != nil {
			if !notifier(gvk, updatedObj) {
				slog.WarnContext(ctx, "patch notifier returned false — discoverer not active, event may be delayed",
					// "gvk_version", not "version": the default logger binds "version"
					// as a base attr, so this would be a duplicate key with a
					// different value.
					"group", gvk.Group, "gvk_version", gvk.Version, "kind", gvk.Kind,
					"name", req.Name, "namespace", req.Namespace)
			}
		}

		jsonBytes, jsonErr := json.Marshal(updatedObj.Object)
		if jsonErr != nil {
			res.Error = "Failed to marshal updated resource: " + jsonErr.Error()
		} else {
			res.JsonOutput = string(jsonBytes)
		}
	}

	return reply()
}

func adminUserChanged(err error) bool {
	if k8serrors.IsConflict(err) || k8serrors.IsNotFound(err) {
		return true
	}
	var status k8serrors.APIStatus
	if !k8serrors.IsInvalid(err) || !errors.As(err, &status) || status.Status().Details == nil {
		return false
	}
	for _, cause := range status.Status().Details.Causes {
		if cause.Field == "metadata.uid" || cause.Field == "metadata.resourceVersion" {
			return true
		}
	}
	return false
}
