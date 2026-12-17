package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// HandleRestartResource handles restart requests for workloads (Deployment, DaemonSet, StatefulSet)
// by applying a strategic merge patch to set the kubectl.kubernetes.io/restartedAt annotation
// This function now uses the dedicated RestartResourceRequest type
// restartableKinds are the workload types a rollout restart applies to.
// Package-level: it is constant, and it was rebuilt on every restart command.
var restartableKinds = map[string]bool{
	"Deployment":  true,
	"DaemonSet":   true,
	"StatefulSet": true,
}

func HandleRestartResource(ctx context.Context, cmdID string, req *pb.RestartResourceRequest, resourceManager kube.CommandResourceManager, logger *slog.Logger) *pb.CommandResult {
	return restartResource(ctx, cmdID, req, resourceManager, logger, "", "")
}

func restartResource(ctx context.Context, cmdID string, req *pb.RestartResourceRequest, resourceManager kube.CommandResourceManager, logger *slog.Logger, uid, versionAtInspection string) *pb.CommandResult {
	if req == nil {
		return MutationRejected(cmdID, "request cannot be nil")
	}

	logger.Info("handling restart resource request",
		"group", req.GetGroup(),
		"apiVersion", req.GetApiVersion(),
		"kind", req.GetKind(),
		"namespace", req.GetNamespace(),
		"name", req.GetName(),
	)

	// Validate required fields
	if req.GetKind() == "" || req.GetName() == "" {
		return MutationRejected(cmdID, "kind and name are required")
	}

	if !restartableKinds[req.GetKind()] {
		return MutationRejected(cmdID, fmt.Sprintf("restart not supported for kind: %s", req.GetKind()))
	}
	// The restartable kinds are the apps/v1 workloads. A same-named kind in
	// another group (a CRD called Deployment) is not one. Empty means apps/v1,
	// as the API fills it.
	group, version := req.GetGroup(), req.GetApiVersion()
	if group == "" {
		group = "apps"
	}
	if version == "" {
		version = "v1"
	}
	if group != "apps" || version != "v1" {
		return MutationRejected(cmdID, fmt.Sprintf("restart supports only apps/v1 workloads, not %s/%s", group, version))
	}

	// Create the restart annotation patch
	restartTime := time.Now().UTC().Format(time.RFC3339Nano)
	patch := map[string]interface{}{
		"spec": map[string]interface{}{
			"template": map[string]interface{}{
				"metadata": map[string]interface{}{
					"annotations": map[string]interface{}{
						"kubectl.kubernetes.io/restartedAt": restartTime,
						"cefiro.io/restart-operation":       cmdID,
					},
				},
			},
		},
	}

	if uid != "" {
		patch["metadata"] = map[string]interface{}{"uid": uid, "resourceVersion": versionAtInspection}
	}

	// Nested maps of strings: json.Marshal cannot fail on them.
	patchBytes, _ := json.Marshal(patch)

	// Create GroupVersionKind for the resource
	gvk := schema.GroupVersionKind{Group: group, Version: version, Kind: req.GetKind()}

	// Apply the patch using ResourceManager. A refused PATCH is a write
	// request, so it answers in the restart's own response, flagged when the
	// refusal proves nothing changed; a flagged ErrorResponse comes only
	// before any write request (docs/specs/agent-mutation-lifecycle.md,
	// criterion 50).
	_, patchErr := resourceManager.PatchResource(ctx, gvk, req.GetNamespace(), req.GetName(), patchBytes, types.StrategicMergePatchType)
	if patchErr != nil {
		logger.Error("failed to restart resource", "error", patchErr, "kind", req.GetKind(), "name", req.GetName(), "namespace", req.GetNamespace())
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: writeNotStarted(patchErr),
			Payload: &pb.CommandResult_RestartResourceResponse{
				RestartResourceResponse: &pb.RestartResourceResponse{
					Error: fmt.Sprintf("failed to restart %s/%s: %v", req.GetKind(), req.GetName(), patchErr),
				},
			},
		}
	}

	logger.Info("successfully restarted resource",
		"kind", req.GetKind(),
		"name", req.GetName(),
		"namespace", req.GetNamespace(),
		"restartedAt", restartTime,
	)

	return &pb.CommandResult{
		CommandId: cmdID,
		Payload: &pb.CommandResult_RestartResourceResponse{
			RestartResourceResponse: &pb.RestartResourceResponse{
				Message: fmt.Sprintf("Successfully restarted %s/%s in namespace %s at %s", req.GetKind(), req.GetName(), req.GetNamespace(), restartTime),
			},
		},
	}
}
